use super::*;

pub(super) fn conditional_headers(
    headers: &HeaderMap,
) -> Result<Vec<(String, String)>, S3RequestError> {
    const NAMES: [&str; 4] = [
        "if-match",
        "if-none-match",
        "if-modified-since",
        "if-unmodified-since",
    ];
    let mut conditions = Vec::new();
    for name in NAMES {
        if let Some(value) = headers.get(name) {
            let value = value.to_str().map_err(|_| {
                S3RequestError::invalid("InvalidArgument", format!("{name} is not ASCII"))
            })?;
            conditions.push((name.to_string(), value.to_string()));
        }
    }
    Ok(conditions)
}

pub(super) fn requested_range(
    headers: &HeaderMap,
    object_size: u64,
) -> Result<Option<(u64, u64)>, S3RequestError> {
    headers
        .get(header::RANGE)
        .map(|value| byte_range(value, object_size))
        .transpose()
        .map_err(|error| match error {
            RangeError::NonAscii => {
                S3RequestError::invalid("InvalidArgument", "Range is not ASCII")
            }
            _ => S3RequestError::invalid_range(object_size),
        })
}

fn if_range_matches(headers: &HeaderMap, metadata: &HttpResponse, etag: &str) -> bool {
    let Some(value) = headers
        .get(header::IF_RANGE)
        .and_then(|value| value.to_str().ok())
    else {
        return true;
    };
    if value.starts_with('"') || value.starts_with("W/") {
        return !value.starts_with("W/") && value.trim_matches('"') == etag;
    }
    let (Ok(condition), Some(last_modified)) = (
        httpdate::parse_http_date(value),
        metadata.header("last-modified"),
    ) else {
        return false;
    };
    httpdate::parse_http_date(last_modified)
        .map(|modified| modified <= condition)
        .unwrap_or(false)
}

impl S3Adapter {
    pub(super) async fn head(
        &self,
        object: ObjectId,
        headers: &HeaderMap,
        context: &GatewayRequestContext,
    ) -> Result<GatewayResponse, S3RequestError> {
        let conditions = conditional_headers(headers)?;
        let response = self
            .origin
            .head(&object, &conditions)
            .await
            .map_err(S3RequestError::origin_unavailable)?;
        Ok(raw_response(
            response,
            GatewayOperation::Stat,
            Some(GatewayTarget::Object(object)),
            context,
        ))
    }

    pub(super) async fn head_bucket(
        &self,
        bucket: String,
        context: &GatewayRequestContext,
    ) -> Result<GatewayResponse, S3RequestError> {
        let mut response = self
            .origin
            .head_bucket(&bucket)
            .await
            .map_err(S3RequestError::origin_unavailable)?;
        // The origin's real bucket region must not leak: SDKs that resolve a
        // signing region from this header would re-sign for the origin's
        // region and then fail this gateway's SigV4 scope check.
        response
            .headers
            .retain(|(name, _)| !name.eq_ignore_ascii_case("x-amz-bucket-region"));
        response
            .headers
            .push(("x-amz-bucket-region".into(), self.config.region.clone()));
        Ok(raw_response(
            response,
            GatewayOperation::Probe,
            Some(GatewayTarget::Namespace {
                backend: Backend::S3,
                namespace: bucket,
                prefix: None,
            }),
            context,
        ))
    }

    /// Answer `GetBucketLocation` locally. Clients ask this to learn the
    /// region for their SigV4 credential scope, and requests to this gateway
    /// must be signed with the gateway's configured region, which can differ
    /// from the origin bucket's real region.
    pub(super) fn bucket_location(
        &self,
        bucket: String,
        context: &GatewayRequestContext,
    ) -> GatewayResponse {
        let constraint = if self.config.region == "us-east-1" {
            ""
        } else {
            self.config.region.as_str()
        };
        let body = format!(
            "<?xml version=\"1.0\" encoding=\"UTF-8\"?><LocationConstraint xmlns=\"http://s3.amazonaws.com/doc/2006-03-01/\">{}</LocationConstraint>",
            xml_escape(constraint),
        );
        let mut response = (StatusCode::OK, Body::from(body)).into_response();
        response.headers_mut().insert(
            header::CONTENT_TYPE,
            HeaderValue::from_static("application/xml"),
        );
        stamp_gateway_headers(response.headers_mut(), &context.request_id);
        GatewayResponse {
            response,
            operation: GatewayOperation::Probe,
            target: Some(GatewayTarget::Namespace {
                backend: Backend::S3,
                namespace: bucket,
                prefix: None,
            }),
            route: GatewayRoute::None,
            outcome: GatewayOutcome::Complete,
            failure: None,
            requested_bytes: 0,
            cache_bytes: 0,
            origin_bytes: 0,
        }
    }

    pub(super) async fn list(
        &self,
        bucket: String,
        query: S3Query,
        context: &GatewayRequestContext,
    ) -> Result<GatewayResponse, S3RequestError> {
        let max_keys = query.max_keys()?;
        let response = self
            .origin
            .list(S3ListRequest {
                bucket: &bucket,
                prefix: query.prefix.as_deref().unwrap_or(""),
                delimiter: query.delimiter.as_deref(),
                continuation_token: query.continuation_token.as_deref(),
                max_keys,
                encoding_type: query.encoding_type.as_deref(),
                fetch_owner: query.fetch_owner,
            })
            .await
            .map_err(S3RequestError::origin_unavailable)?;
        Ok(raw_response(
            response,
            GatewayOperation::List,
            Some(GatewayTarget::Namespace {
                backend: Backend::S3,
                namespace: bucket,
                prefix: query.prefix,
            }),
            context,
        ))
    }

    /// ListObjects (V1): the listing dialect of the AWS C++ SDK's
    /// `ListObjectsRequest`. The origin's V1 response body passes back
    /// unchanged, including `Marker`/`NextMarker` pagination.
    pub(super) async fn list_v1(
        &self,
        bucket: String,
        query: S3Query,
        context: &GatewayRequestContext,
    ) -> Result<GatewayResponse, S3RequestError> {
        let max_keys = query.max_keys()?;
        let response = self
            .origin
            .list_v1(
                &bucket,
                query.prefix.as_deref().unwrap_or(""),
                query.delimiter.as_deref(),
                query.marker.as_deref(),
                max_keys,
                query.encoding_type.as_deref(),
            )
            .await
            .map_err(S3RequestError::origin_unavailable)?;
        Ok(raw_response(
            response,
            GatewayOperation::List,
            Some(GatewayTarget::Namespace {
                backend: Backend::S3,
                namespace: bucket,
                prefix: query.prefix,
            }),
            context,
        ))
    }

    pub(super) async fn get(
        &self,
        object: ObjectId,
        headers: &HeaderMap,
        context: &GatewayRequestContext,
    ) -> Result<GatewayResponse, S3RequestError> {
        if !self.cache_ready() {
            return Err(cache_error(CacheReadError::Unavailable(
                "no serving cache workers".into(),
            )));
        }
        let conditions = conditional_headers(headers)?;
        let metadata = self
            .origin
            .head(&object, &conditions)
            .await
            .map_err(S3RequestError::origin_unavailable)?;
        if metadata.status == 404 {
            return Err(S3RequestError::not_found());
        }
        if metadata.status == 412 {
            return Err(S3RequestError::precondition_failed());
        }
        if !(200..300).contains(&metadata.status) {
            return Ok(raw_response(
                metadata,
                GatewayOperation::Read,
                Some(GatewayTarget::Object(object)),
                context,
            ));
        }
        let size = required_u64_header(&metadata, "content-length")?;
        let etag = required_header(&metadata, "etag")?
            .trim_matches('"')
            .to_string();
        let version = Version::new(etag.clone());
        let mut range = requested_range(headers, size)?;
        if !if_range_matches(headers, &metadata, &etag) {
            range = None;
        }
        let (offset, len) = match range {
            Some((start, end)) => (start, end - start + 1),
            None => (0, size),
        };
        let route = self.config.default_route;
        if route == GatewayRoute::Origin {
            return self
                .origin_get(object, range, conditions, metadata, route, context)
                .await;
        }

        let mut cache = match self
            .cache
            .as_ref()
            .expect("cache route has a cache client")
            .stream(S3CacheRequest {
                object: &object,
                version: &version,
                object_size: size,
                offset,
                len,
                block_size: self.config.block_size,
                chunk_size: self.config.transfer_chunk_bytes,
            }) {
            Ok(cache) => cache,
            Err(error) if error.fallback_eligible() && route == GatewayRoute::Cache => {
                return self
                    .origin_get(
                        object,
                        range,
                        origin_conditions(&conditions, &etag),
                        metadata,
                        GatewayRoute::Cache,
                        context,
                    )
                    .await
                    .map(|mut response| {
                        response.outcome = GatewayOutcome::Fallback;
                        response
                    });
            }
            Err(error) => return Err(cache_error(error)),
        };
        match cache.next().await {
            Some(Ok(first)) => {
                let body = futures::stream::once(async move { Ok(first) }).chain(cache);
                Ok(read_response(
                    object,
                    metadata,
                    range,
                    Body::from_stream(body),
                    ReadAccounting {
                        route,
                        outcome: GatewayOutcome::Complete,
                        requested_bytes: len,
                        cache_bytes: len,
                        origin_bytes: 0,
                    },
                    context,
                ))
            }
            None if len == 0 => Ok(read_response(
                object,
                metadata,
                range,
                Body::empty(),
                ReadAccounting {
                    route,
                    outcome: GatewayOutcome::Complete,
                    requested_bytes: 0,
                    cache_bytes: 0,
                    origin_bytes: 0,
                },
                context,
            )),
            Some(Err(error)) if error.fallback_eligible() && route == GatewayRoute::Cache => self
                .origin_get(
                    object,
                    range,
                    origin_conditions(&conditions, &etag),
                    metadata,
                    GatewayRoute::Cache,
                    context,
                )
                .await
                .map(|mut response| {
                    response.outcome = GatewayOutcome::Fallback;
                    response
                }),
            Some(Err(error)) => Err(cache_error(error)),
            None => Err(S3RequestError::internal(
                "cache stream ended before producing the requested bytes",
            )),
        }
    }

    async fn origin_get(
        &self,
        object: ObjectId,
        range: Option<(u64, u64)>,
        conditions: Vec<(String, String)>,
        metadata: HttpResponse,
        route: GatewayRoute,
        context: &GatewayRequestContext,
    ) -> Result<GatewayResponse, S3RequestError> {
        let response = self
            .origin
            .get(&object, range, &conditions)
            .await
            .map_err(S3RequestError::origin_unavailable)?;
        if !response.is_success() {
            return raw_streaming_response(
                response,
                GatewayOperation::Read,
                Some(GatewayTarget::Object(object)),
                context,
            )
            .await;
        }
        if range.is_some() && response.status != 206 {
            return Err(S3RequestError::internal(format!(
                "origin returned HTTP {} for a ranged GET",
                response.status
            )));
        }
        if range.is_none() && response.status != 200 {
            return Err(S3RequestError::internal(format!(
                "origin returned HTTP {} for a whole GET",
                response.status
            )));
        }
        let len = match range {
            Some((start, end)) => end - start + 1,
            None => required_u64_header(&metadata, "content-length")?,
        };
        let response_metadata = merge_get_metadata(metadata, &response.headers);
        let body = response
            .body
            .map(|chunk| chunk.map_err(std::io::Error::other));
        Ok(read_response(
            object,
            response_metadata,
            range,
            Body::from_stream(body),
            ReadAccounting {
                route,
                outcome: GatewayOutcome::Bypass,
                requested_bytes: len,
                cache_bytes: 0,
                origin_bytes: len,
            },
            context,
        ))
    }
}
