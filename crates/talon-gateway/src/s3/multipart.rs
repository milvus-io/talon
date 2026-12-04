use super::*;

#[derive(Clone)]
pub(super) struct MultipartBinding {
    pub(super) object: ObjectId,
    pub(super) principal: AuthenticatedPrincipal,
    pub(super) decision: EffectiveDecision,
    pub(super) touched: Instant,
}

#[derive(Default)]
struct MultipartRegistryState {
    uploads: HashMap<String, MultipartBinding>,
    reservations: usize,
}

pub(super) struct MultipartRegistry {
    state: Mutex<MultipartRegistryState>,
    max_uploads: usize,
    ttl: Duration,
}

impl MultipartRegistry {
    pub(super) fn new(max_uploads: usize, ttl: Duration) -> Self {
        Self {
            state: Mutex::new(MultipartRegistryState::default()),
            max_uploads,
            ttl,
        }
    }

    pub(super) fn reserve(&self, now: Instant) -> bool {
        let mut state = self.state.lock().unwrap();
        self.prune_locked(&mut state, now);
        if state.uploads.len().saturating_add(state.reservations) >= self.max_uploads {
            return false;
        }
        state.reservations += 1;
        true
    }

    pub(super) fn cancel_reservation(&self) {
        let mut state = self.state.lock().unwrap();
        state.reservations = state.reservations.saturating_sub(1);
    }

    pub(super) fn publish(&self, upload_id: String, binding: MultipartBinding) -> bool {
        let mut state = self.state.lock().unwrap();
        state.reservations = state.reservations.saturating_sub(1);
        if state.uploads.contains_key(&upload_id) {
            return false;
        }
        state.uploads.insert(upload_id, binding);
        true
    }

    pub(super) fn authorize(
        &self,
        upload_id: &str,
        object: &ObjectId,
        principal: &AuthenticatedPrincipal,
        decision: EffectiveDecision,
        now: Instant,
    ) -> bool {
        let mut state = self.state.lock().unwrap();
        self.prune_locked(&mut state, now);
        let Some(binding) = state.uploads.get_mut(upload_id) else {
            return false;
        };
        if binding.object != *object
            || binding.principal != *principal
            || binding.decision != decision
        {
            return false;
        }
        binding.touched = now;
        true
    }

    pub(super) fn remove(&self, upload_id: &str) {
        self.state.lock().unwrap().uploads.remove(upload_id);
    }

    fn prune_locked(&self, state: &mut MultipartRegistryState, now: Instant) {
        state
            .uploads
            .retain(|_, binding| now.saturating_duration_since(binding.touched) <= self.ttl);
    }
}

impl S3Adapter {
    pub(super) async fn multipart(
        &self,
        object: ObjectId,
        operation: MultipartOperation,
        request: Request,
        context: &GatewayRequestContext,
    ) -> Result<GatewayResponse, S3RequestError> {
        let principal = multipart_principal(&request)?;
        let decision = cache_decision(request.headers())?;
        if matches!(operation, MultipartOperation::Create) {
            return self
                .create_multipart(object, request.headers(), principal, decision, context)
                .await;
        }
        let upload_id = operation
            .upload_id()
            .expect("non-create multipart operation has an upload ID");
        if !self
            .uploads
            .authorize(upload_id, &object, &principal, decision, Instant::now())
        {
            return Err(S3RequestError::no_such_upload());
        }
        match operation {
            MultipartOperation::Create => unreachable!(),
            MultipartOperation::UploadPart {
                part_number,
                copy,
                upload_id,
            } => {
                self.upload_part(object, upload_id, part_number, copy, request, context)
                    .await
            }
            MultipartOperation::ListParts {
                upload_id,
                part_number_marker,
                max_parts,
            } => {
                self.list_parts(object, upload_id, part_number_marker, max_parts, context)
                    .await
            }
            MultipartOperation::Complete { upload_id } => {
                self.complete_multipart(object, upload_id, request, context)
                    .await
            }
            MultipartOperation::Abort { upload_id } => {
                self.abort_multipart(object, upload_id, context).await
            }
        }
    }

    async fn create_multipart(
        &self,
        object: ObjectId,
        headers: &HeaderMap,
        principal: AuthenticatedPrincipal,
        decision: EffectiveDecision,
        context: &GatewayRequestContext,
    ) -> Result<GatewayResponse, S3RequestError> {
        if !self.uploads.reserve(Instant::now()) {
            return Err(S3RequestError::multipart_capacity());
        }
        let headers = match mutation_headers(headers, false) {
            Ok(headers) => headers,
            Err(error) => {
                self.uploads.cancel_reservation();
                return Err(error);
            }
        };
        let response = match self
            .origin
            .multipart(S3MultipartRequest {
                method: Method::Post,
                object: &object,
                query: "uploads=",
                headers: &headers,
            })
            .await
        {
            Ok(response) => response,
            Err(_) => {
                self.uploads.cancel_reservation();
                return Err(S3RequestError::indeterminate_commit());
            }
        };
        if !response.is_success() {
            self.uploads.cancel_reservation();
            return Ok(raw_response(
                response,
                GatewayOperation::Write,
                Some(GatewayTarget::Object(object)),
                context,
            ));
        }
        let upload_id = std::str::from_utf8(&response.body)
            .ok()
            .and_then(|xml| talon_backend::xml::element(xml, "UploadId"))
            .map(talon_backend::xml::unescape)
            .filter(|upload_id| !upload_id.is_empty() && upload_id.len() <= 2048);
        let Some(upload_id) = upload_id else {
            self.uploads.cancel_reservation();
            return Err(S3RequestError::indeterminate_commit());
        };
        let published = self.uploads.publish(
            upload_id,
            MultipartBinding {
                object: object.clone(),
                principal,
                decision,
                touched: Instant::now(),
            },
        );
        if !published {
            return Err(S3RequestError::indeterminate_commit());
        }
        Ok(raw_response(
            response,
            GatewayOperation::Write,
            Some(GatewayTarget::Object(object)),
            context,
        ))
    }

    async fn upload_part(
        &self,
        object: ObjectId,
        upload_id: String,
        part_number: u16,
        copy: bool,
        request: Request,
        context: &GatewayRequestContext,
    ) -> Result<GatewayResponse, S3RequestError> {
        let query = MultipartOperation::UploadPart {
            upload_id,
            part_number,
            copy,
        }
        .query();
        if copy {
            let headers = mutation_headers(request.headers(), true)?;
            let response = self
                .origin
                .multipart(S3MultipartRequest {
                    method: Method::Put,
                    object: &object,
                    query: &query,
                    headers: &headers,
                })
                .await
                .map_err(|_| S3RequestError::indeterminate_commit())?;
            let failed = copy_response_failed(&response);
            let mut response = raw_response(
                response,
                GatewayOperation::Write,
                Some(GatewayTarget::Object(object)),
                context,
            );
            if failed && response.response.status().is_success() {
                response.outcome = GatewayOutcome::Failed;
                response.failure = Some(FailureReason::Origin);
            }
            return Ok(response);
        }
        let (headers, body) = prepare_write_body(request).await?;
        let len = body.len();
        let response = match body {
            WriteBody::Stream {
                body,
                len,
                payload_hash,
            } => {
                self.origin
                    .multipart_body(
                        S3MultipartRequest {
                            method: Method::Put,
                            object: &object,
                            query: &query,
                            headers: &headers,
                        },
                        body,
                        len,
                        &payload_hash,
                    )
                    .await
            }
            WriteBody::Spool { spool, len, hash } => {
                self.origin
                    .multipart_file(
                        S3MultipartRequest {
                            method: Method::Put,
                            object: &object,
                            query: &query,
                            headers: &headers,
                        },
                        spool.path(),
                        len,
                        &hash,
                    )
                    .await
            }
        }
        .map_err(|_| S3RequestError::indeterminate_commit())?;
        let mut response = raw_response(
            response,
            GatewayOperation::Write,
            Some(GatewayTarget::Object(object)),
            context,
        );
        response.requested_bytes = len;
        Ok(response)
    }

    async fn list_parts(
        &self,
        object: ObjectId,
        upload_id: String,
        part_number_marker: Option<u16>,
        max_parts: u16,
        context: &GatewayRequestContext,
    ) -> Result<GatewayResponse, S3RequestError> {
        let query = MultipartOperation::ListParts {
            upload_id,
            part_number_marker,
            max_parts,
        }
        .query();
        let response = self
            .origin
            .multipart(S3MultipartRequest {
                method: Method::Get,
                object: &object,
                query: &query,
                headers: &[],
            })
            .await
            .map_err(S3RequestError::origin_unavailable)?;
        Ok(raw_response(
            response,
            GatewayOperation::List,
            Some(GatewayTarget::Object(object)),
            context,
        ))
    }

    async fn complete_multipart(
        &self,
        object: ObjectId,
        upload_id: String,
        request: Request,
        context: &GatewayRequestContext,
    ) -> Result<GatewayResponse, S3RequestError> {
        let query = MultipartOperation::Complete {
            upload_id: upload_id.clone(),
        }
        .query();
        let len = single_content_length(request.headers())?;
        let payload_hash = payload_declaration(&request)?;
        let headers = mutation_headers(request.headers(), false)?;
        let body = request.into_body().into_data_stream();
        let response = if payload_hash == "UNSIGNED-PAYLOAD" {
            let body = body.map(|chunk| chunk.map_err(|error| error.to_string()));
            self.origin
                .multipart_body(
                    S3MultipartRequest {
                        method: Method::Post,
                        object: &object,
                        query: &query,
                        headers: &headers,
                    },
                    Box::pin(body),
                    len,
                    &payload_hash,
                )
                .await
        } else {
            let (spool, actual_hash) = spool_and_hash(body, len).await?;
            if actual_hash != payload_hash {
                return Err(S3RequestError::invalid(
                    "XAmzContentSHA256Mismatch",
                    "The provided payload hash does not match the request body",
                ));
            }
            self.origin
                .multipart_file(
                    S3MultipartRequest {
                        method: Method::Post,
                        object: &object,
                        query: &query,
                        headers: &headers,
                    },
                    spool.path(),
                    len,
                    &actual_hash,
                )
                .await
        }
        .map_err(|_| S3RequestError::indeterminate_commit())?;
        let embedded_error = copy_response_failed(&response);
        if (response.is_success() && !embedded_error) || response.status == 404 {
            self.uploads.remove(&upload_id);
        }
        if response.is_success() && !embedded_error {
            if let Some(cache) = &self.cache {
                let _ = cache.invalidate_object(&object);
            }
        }
        let mut response = raw_response(
            response,
            GatewayOperation::Write,
            Some(GatewayTarget::Object(object)),
            context,
        );
        response.requested_bytes = len;
        if embedded_error && response.response.status().is_success() {
            response.outcome = GatewayOutcome::Failed;
            response.failure = Some(FailureReason::Origin);
        }
        Ok(response)
    }

    async fn abort_multipart(
        &self,
        object: ObjectId,
        upload_id: String,
        context: &GatewayRequestContext,
    ) -> Result<GatewayResponse, S3RequestError> {
        let query = MultipartOperation::Abort {
            upload_id: upload_id.clone(),
        }
        .query();
        let response = self
            .origin
            .multipart(S3MultipartRequest {
                method: Method::Delete,
                object: &object,
                query: &query,
                headers: &[],
            })
            .await
            .map_err(|_| S3RequestError::indeterminate_commit())?;
        if response.is_success() || response.status == 404 {
            self.uploads.remove(&upload_id);
        }
        Ok(raw_response(
            response,
            GatewayOperation::Delete,
            Some(GatewayTarget::Object(object)),
            context,
        ))
    }
}
