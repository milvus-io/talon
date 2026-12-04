use super::*;

fn conditional_headers(headers: &HeaderMap) -> Result<Vec<(String, String)>, AzureRequestError> {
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
                AzureRequestError::invalid(
                    "InvalidHeaderValue",
                    format!("{name} is not a valid HTTP header value"),
                )
            })?;
            conditions.push((name.to_string(), value.to_string()));
        }
    }
    Ok(conditions)
}

pub(super) fn requested_range(
    headers: &HeaderMap,
    object_size: u64,
) -> Result<Option<(u64, u64)>, AzureRequestError> {
    headers
        .get("x-ms-range")
        .or_else(|| headers.get(header::RANGE))
        .map(|value| byte_range(value, object_size))
        .transpose()
        .map_err(|error| match error {
            RangeError::NonAscii => {
                AzureRequestError::invalid("InvalidHeaderValue", "range header is not ASCII")
            }
            RangeError::Multiple => AzureRequestError::invalid(
                "MultipleConditionHeadersNotSupported",
                "multiple byte ranges are not supported",
            ),
            RangeError::Unit => {
                AzureRequestError::invalid("InvalidHeaderValue", "range unit must be bytes")
            }
            RangeError::Malformed => {
                AzureRequestError::invalid("InvalidHeaderValue", "malformed byte range")
            }
            RangeError::Unsatisfiable => AzureRequestError::invalid_range(object_size),
        })
}

fn if_range_matches(
    headers: &HeaderMap,
    metadata: &HttpResponse,
    etag: &str,
) -> Result<bool, AzureRequestError> {
    let Some(value) = headers.get(header::IF_RANGE) else {
        return Ok(true);
    };
    let value = value
        .to_str()
        .map_err(|_| AzureRequestError::invalid("InvalidHeaderValue", "If-Range is not ASCII"))?;
    if value.starts_with('"') || value.starts_with("W/") {
        return Ok(!value.starts_with("W/") && value.trim_matches('"') == etag);
    }
    let Ok(condition_date) = httpdate::parse_http_date(value) else {
        return Ok(false);
    };
    let Some(last_modified) = metadata.header("last-modified") else {
        return Ok(false);
    };
    Ok(httpdate::parse_http_date(last_modified)
        .map(|modified| modified <= condition_date)
        .unwrap_or(false))
}

impl AzureBlobAdapter {
    pub(super) async fn head(
        &self,
        object: ObjectId,
        headers: &HeaderMap,
        context: &GatewayRequestContext,
    ) -> Result<GatewayResponse, AzureRequestError> {
        let conditions = conditional_headers(headers)?;
        let response = self
            .origin
            .head(&object, &conditions)
            .await
            .map_err(AzureRequestError::origin_unavailable)?;
        Ok(raw_buffered_response(
            response,
            GatewayOperation::Stat,
            GatewayRoute::Origin,
            Some(GatewayTarget::Object(object)),
            context,
        ))
    }

    pub(super) async fn list(
        &self,
        container: String,
        query: AzureQuery,
        context: &GatewayRequestContext,
    ) -> Result<GatewayResponse, AzureRequestError> {
        let max_results = query.max_results()?;
        let response = self
            .origin
            .list(
                &container,
                query.prefix.as_deref().unwrap_or(""),
                query.delimiter.as_deref(),
                query.marker.as_deref(),
                max_results,
            )
            .await
            .map_err(AzureRequestError::origin_unavailable)?;
        Ok(raw_buffered_response(
            response,
            GatewayOperation::List,
            GatewayRoute::Origin,
            Some(GatewayTarget::Namespace {
                backend: Backend::Azure,
                namespace: container,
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
    ) -> Result<GatewayResponse, AzureRequestError> {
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
            .map_err(AzureRequestError::origin_unavailable)?;
        if !(200..300).contains(&metadata.status) {
            return Ok(raw_buffered_response(
                metadata,
                GatewayOperation::Read,
                GatewayRoute::Origin,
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
        if !if_range_matches(headers, &metadata, &etag)? {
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
            .stream(AzureCacheRequest {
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
        let first = cache.next().await;
        match first {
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
            None => Err(AzureRequestError::internal(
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
    ) -> Result<GatewayResponse, AzureRequestError> {
        let response = self
            .origin
            .get(&object, range, &conditions)
            .await
            .map_err(AzureRequestError::origin_unavailable)?;
        if !response.is_success() {
            return raw_streaming_response(
                response,
                GatewayOperation::Read,
                GatewayRoute::Origin,
                Some(GatewayTarget::Object(object)),
                context,
            )
            .await;
        }
        let response_status = response.status;
        if range.is_some() && response_status != 206 {
            return Err(AzureRequestError::internal(format!(
                "origin returned HTTP {response_status} for a ranged GET"
            )));
        }
        if range.is_none() && response_status != 200 {
            return Err(AzureRequestError::internal(format!(
                "origin returned HTTP {response_status} for a whole GET"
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
