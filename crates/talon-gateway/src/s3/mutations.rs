use super::reads::conditional_headers;
use super::*;

/// Translate a reader refusal into the S3 error the client sees.
fn delete_xml_error(error: DeleteXmlError) -> S3RequestError {
    match error {
        DeleteXmlError::Malformed(reason) => S3RequestError::invalid("MalformedXML", reason),
        DeleteXmlError::UnsupportedEntry => S3RequestError::invalid(
            "NotImplemented",
            "versioned or conditional DeleteObjects entries are not supported",
        ),
        DeleteXmlError::KeyTooLong => S3RequestError::invalid(
            "KeyTooLongError",
            "the object key is longer than 1024 bytes",
        ),
    }
}

impl S3Adapter {
    pub(super) async fn put(
        &self,
        object: ObjectId,
        request: Request,
        context: &GatewayRequestContext,
    ) -> Result<GatewayResponse, S3RequestError> {
        if copy_source(request.headers())?.is_some() {
            return self.copy(object, request.headers(), context).await;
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
                    .put_body(&object, &headers, body, len, &payload_hash)
                    .await
            }
            WriteBody::Spool { spool, len, hash } => {
                self.origin
                    .put_file(&object, &headers, spool.path(), len, &hash)
                    .await
            }
        }
        .map_err(|_| S3RequestError::indeterminate_commit())?;
        if response.is_success() {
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
        Ok(response)
    }

    pub(super) async fn copy(
        &self,
        object: ObjectId,
        headers: &HeaderMap,
        context: &GatewayRequestContext,
    ) -> Result<GatewayResponse, S3RequestError> {
        let headers = mutation_headers(headers, true)?;
        let response = self
            .origin
            .copy(&object, &headers)
            .await
            .map_err(|_| S3RequestError::indeterminate_commit())?;
        let failed = copy_response_failed(&response);
        if !failed {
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
        if failed && response.response.status().is_success() {
            response.outcome = GatewayOutcome::Failed;
            response.failure = Some(FailureReason::Origin);
        }
        Ok(response)
    }

    pub(super) async fn delete(
        &self,
        object: ObjectId,
        headers: &HeaderMap,
        context: &GatewayRequestContext,
    ) -> Result<GatewayResponse, S3RequestError> {
        let conditions = conditional_headers(headers)?;
        let response = self
            .origin
            .delete(&object, &conditions)
            .await
            .map_err(|_| S3RequestError::indeterminate_commit())?;
        if response.is_success() || response.status == 404 {
            if let Some(cache) = &self.cache {
                let _ = cache.invalidate_object(&object);
            }
        }
        Ok(raw_response(
            response,
            GatewayOperation::Delete,
            Some(GatewayTarget::Object(object)),
            context,
        ))
    }

    /// Batch DeleteObjects. The XML body is parsed so every named key is
    /// authorized against the per-request policy snapshot before dispatch,
    /// then the body passes through unchanged so client checksums stay
    /// valid; a confirmed origin outcome invalidates every requested key
    /// because quiet-mode responses omit the per-key results.
    pub(super) async fn delete_objects(
        &self,
        bucket: String,
        request: Request,
        context: &GatewayRequestContext,
    ) -> Result<GatewayResponse, S3RequestError> {
        // Absent exactly when no policy is installed, which is also when the
        // runtime skips its own check; see `RequestedPrefix::Any`, whose
        // weakened pre-dispatch check this loop is what discharges.
        let authorization = request.extensions().get::<RequestAuthorization>().cloned();
        let len = single_content_length(request.headers())?;
        if len > MAX_DELETE_OBJECTS_BODY_BYTES {
            return Err(S3RequestError::invalid(
                "MaxMessageLengthExceeded",
                "the DeleteObjects request body is too large",
            ));
        }
        let payload_hash = payload_declaration(&request)?;
        let headers = mutation_headers(request.headers(), false)?;
        let body = collect_body(request.into_body().into_data_stream(), len).await?;
        if payload_hash != "UNSIGNED-PAYLOAD" {
            let actual_hash = format!("{:x}", Sha256::digest(&body));
            if actual_hash != payload_hash {
                return Err(S3RequestError::invalid(
                    "XAmzContentSHA256Mismatch",
                    "The provided payload hash does not match the request body",
                ));
            }
        }
        let keys = parse_delete_objects(&body).map_err(delete_xml_error)?;
        if let Some(authorization) = authorization {
            for key in &keys {
                let access = GatewayAccess {
                    operation: GatewayOperation::Delete,
                    provider_account: None,
                    target: GatewayTarget::Object(ObjectId::new(
                        Backend::S3,
                        bucket.clone(),
                        key.clone(),
                    )),
                    additional: Vec::new(),
                };
                if !authorization.allows(&access, "policy_denied_object") {
                    return Err(S3RequestError::access_denied());
                }
            }
        }
        let response = self
            .origin
            .delete_objects(&bucket, &headers, Bytes::from(body))
            .await
            .map_err(|_| S3RequestError::indeterminate_commit())?;
        if response.is_success() || response.status == 404 {
            for key in &keys {
                if let Some(cache) = &self.cache {
                    let _ = cache.invalidate_object(&ObjectId::new(
                        Backend::S3,
                        bucket.clone(),
                        key.clone(),
                    ));
                }
            }
        }
        let mut response = raw_response(
            response,
            GatewayOperation::Delete,
            Some(GatewayTarget::NamespaceBodyObjects {
                backend: Backend::S3,
                namespace: bucket,
            }),
            context,
        );
        response.requested_bytes = len;
        Ok(response)
    }
}
