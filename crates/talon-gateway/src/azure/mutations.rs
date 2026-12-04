use super::*;

#[derive(Clone)]
struct BlockBinding {
    principal: AuthenticatedPrincipal,
    decision: EffectiveDecision,
    touched: Instant,
}

pub(super) struct BlockRegistry {
    bindings: Mutex<HashMap<ObjectId, BlockBinding>>,
    max_bindings: usize,
    ttl: Duration,
}

impl BlockRegistry {
    pub(super) fn new(max_bindings: usize, ttl: Duration) -> Self {
        Self {
            bindings: Mutex::new(HashMap::new()),
            max_bindings,
            ttl,
        }
    }

    pub(super) fn bind_or_authorize(
        &self,
        object: &ObjectId,
        principal: &AuthenticatedPrincipal,
        decision: EffectiveDecision,
        now: Instant,
    ) -> bool {
        let mut bindings = self.bindings.lock().unwrap();
        bindings.retain(|_, binding| now.saturating_duration_since(binding.touched) <= self.ttl);
        if let Some(binding) = bindings.get_mut(object) {
            if binding.principal != *principal || binding.decision != decision {
                return false;
            }
            binding.touched = now;
            return true;
        }
        if bindings.len() >= self.max_bindings {
            return false;
        }
        bindings.insert(
            object.clone(),
            BlockBinding {
                principal: principal.clone(),
                decision,
                touched: now,
            },
        );
        true
    }

    pub(super) fn authorize(
        &self,
        object: &ObjectId,
        principal: &AuthenticatedPrincipal,
        decision: EffectiveDecision,
        now: Instant,
    ) -> bool {
        let mut bindings = self.bindings.lock().unwrap();
        bindings.retain(|_, binding| now.saturating_duration_since(binding.touched) <= self.ttl);
        let Some(binding) = bindings.get_mut(object) else {
            return false;
        };
        if binding.principal != *principal || binding.decision != decision {
            return false;
        }
        binding.touched = now;
        true
    }

    pub(super) fn remove(&self, object: &ObjectId) {
        self.bindings.lock().unwrap().remove(object);
    }
}

impl AzureBlobAdapter {
    pub(super) async fn put_block(
        &self,
        object: ObjectId,
        block_id: String,
        source: Option<ObjectId>,
        request: Request,
        context: &GatewayRequestContext,
    ) -> Result<GatewayResponse, AzureRequestError> {
        let principal = block_principal(&request)?;
        let decision = block_cache_decision(request.headers())?;
        let mutation = AzureMutation::PutBlock {
            block_id: block_id.clone(),
            source: source.clone(),
        };
        let headers = mutation_headers(request.headers(), &mutation)?;
        let len = if source.is_some() {
            require_empty_body(request.headers())?;
            None
        } else {
            Some(single_content_length(request.headers())?)
        };
        if !self
            .blocks
            .bind_or_authorize(&object, &principal, decision, Instant::now())
        {
            return Err(AzureRequestError::block_binding());
        }
        let query = format!("comp=block&blockid={}", encode_query_value(&block_id));
        let response = if let Some(source) = source {
            self.origin
                .put_block_from_url(&object, &source, &query, &headers)
                .await
        } else {
            let len = len.expect("Put Block body length was validated");
            let body = request
                .into_body()
                .into_data_stream()
                .map(|chunk| chunk.map_err(|error| error.to_string()));
            self.origin
                .put_block_body(&object, &query, &headers, Box::pin(body), len)
                .await
        }
        .map_err(AzureRequestError::mutation_failed)?;
        Ok(raw_buffered_response(
            response,
            GatewayOperation::Write,
            GatewayRoute::Origin,
            Some(GatewayTarget::Object(object)),
            context,
        ))
    }

    pub(super) async fn put_block_list(
        &self,
        object: ObjectId,
        request: Request,
        context: &GatewayRequestContext,
    ) -> Result<GatewayResponse, AzureRequestError> {
        let principal = block_principal(&request)?;
        let decision = block_cache_decision(request.headers())?;
        if !self
            .blocks
            .authorize(&object, &principal, decision, Instant::now())
        {
            return Err(AzureRequestError::block_binding());
        }
        let len = single_content_length(request.headers())?;
        let headers = mutation_headers(request.headers(), &AzureMutation::PutBlockList)?;
        let body = request
            .into_body()
            .into_data_stream()
            .map(|chunk| chunk.map_err(|error| error.to_string()));
        let response = self
            .origin
            .put_block_body(&object, "comp=blocklist", &headers, Box::pin(body), len)
            .await
            .map_err(AzureRequestError::mutation_failed)?;
        if response.is_success() {
            self.blocks.remove(&object);
            if let Some(cache) = &self.cache {
                let _ = cache.invalidate_object(&object);
            }
        }
        Ok(raw_buffered_response(
            response,
            GatewayOperation::Write,
            GatewayRoute::Origin,
            Some(GatewayTarget::Object(object)),
            context,
        ))
    }

    pub(super) async fn get_block_list(
        &self,
        object: ObjectId,
        kind: BlockListKind,
        request: Request,
        context: &GatewayRequestContext,
    ) -> Result<GatewayResponse, AzureRequestError> {
        if kind != BlockListKind::Committed {
            let principal = block_principal(&request)?;
            let decision = block_cache_decision(request.headers())?;
            if !self
                .blocks
                .authorize(&object, &principal, decision, Instant::now())
            {
                return Err(AzureRequestError::block_binding());
            }
        }
        require_empty_body(request.headers())?;
        let mutation = AzureMutation::GetBlockList { kind };
        let headers = mutation_headers(request.headers(), &mutation)?;
        let query = format!("comp=blocklist&blocklisttype={}", kind.as_str());
        let response = self
            .origin
            .get_block_list(&object, &query, &headers)
            .await
            .map_err(AzureRequestError::origin_unavailable)?;
        Ok(raw_buffered_response(
            response,
            GatewayOperation::Read,
            GatewayRoute::Origin,
            Some(GatewayTarget::Object(object)),
            context,
        ))
    }

    pub(super) async fn put(
        &self,
        object: ObjectId,
        request: Request,
        context: &GatewayRequestContext,
    ) -> Result<GatewayResponse, AzureRequestError> {
        let len = single_content_length(request.headers())?;
        let headers = mutation_headers(request.headers(), &AzureMutation::PutBlob)?;
        let body = request
            .into_body()
            .into_data_stream()
            .map(|chunk| chunk.map_err(|error| error.to_string()));
        let response = self
            .origin
            .put_body(&object, &headers, Box::pin(body), len)
            .await
            .map_err(AzureRequestError::mutation_failed)?;
        if response.is_success() {
            if let Some(cache) = &self.cache {
                let _ = cache.invalidate_object(&object);
            }
        }
        let mut response = raw_buffered_response(
            response,
            GatewayOperation::Write,
            GatewayRoute::Origin,
            Some(GatewayTarget::Object(object)),
            context,
        );
        response.requested_bytes = len;
        Ok(response)
    }

    pub(super) async fn copy(
        &self,
        destination: ObjectId,
        source: ObjectId,
        headers: &HeaderMap,
        context: &GatewayRequestContext,
    ) -> Result<GatewayResponse, AzureRequestError> {
        require_empty_body(headers)?;
        let headers = mutation_headers(
            headers,
            &AzureMutation::Copy {
                source: source.clone(),
            },
        )?;
        let response = self
            .origin
            .copy(&destination, &source, &headers)
            .await
            .map_err(AzureRequestError::mutation_failed)?;
        if response.is_success() {
            if let Some(cache) = &self.cache {
                let _ = cache.invalidate_object(&destination);
            }
        }
        Ok(raw_buffered_response(
            response,
            GatewayOperation::Write,
            GatewayRoute::Origin,
            Some(GatewayTarget::Object(destination)),
            context,
        ))
    }

    pub(super) async fn put_subresource(
        &self,
        object: ObjectId,
        query: &str,
        headers: &HeaderMap,
        context: &GatewayRequestContext,
    ) -> Result<GatewayResponse, AzureRequestError> {
        require_empty_body(headers)?;
        let mutation = if query == "comp=metadata" {
            AzureMutation::SetMetadata
        } else {
            AzureMutation::SetProperties
        };
        let headers = mutation_headers(headers, &mutation)?;
        let response = self
            .origin
            .put_subresource(&object, query, &headers)
            .await
            .map_err(AzureRequestError::mutation_failed)?;
        if response.is_success() {
            if let Some(cache) = &self.cache {
                let _ = cache.invalidate_object(&object);
            }
        }
        Ok(raw_buffered_response(
            response,
            GatewayOperation::Write,
            GatewayRoute::Origin,
            Some(GatewayTarget::Object(object)),
            context,
        ))
    }

    pub(super) async fn delete(
        &self,
        object: ObjectId,
        headers: &HeaderMap,
        context: &GatewayRequestContext,
    ) -> Result<GatewayResponse, AzureRequestError> {
        require_empty_body(headers)?;
        let headers = mutation_headers(headers, &AzureMutation::Delete)?;
        let response = self
            .origin
            .delete(&object, &headers)
            .await
            .map_err(AzureRequestError::mutation_failed)?;
        if response.is_success() || response.status == 404 {
            if let Some(cache) = &self.cache {
                let _ = cache.invalidate_object(&object);
            }
        }
        Ok(raw_buffered_response(
            response,
            GatewayOperation::Delete,
            GatewayRoute::Origin,
            Some(GatewayTarget::Object(object)),
            context,
        ))
    }
}
