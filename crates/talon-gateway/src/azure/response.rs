use super::*;

pub(super) fn required_header<'a>(
    response: &'a HttpResponse,
    name: &str,
) -> Result<&'a str, AzureRequestError> {
    response
        .header(name)
        .filter(|value| !value.is_empty())
        .ok_or_else(|| AzureRequestError::internal(format!("origin response omitted {name}")))
}

pub(super) fn required_u64_header(
    response: &HttpResponse,
    name: &str,
) -> Result<u64, AzureRequestError> {
    required_header(response, name)?
        .parse::<u64>()
        .map_err(|_| AzureRequestError::internal(format!("origin returned invalid {name}")))
}

pub(super) struct ReadAccounting {
    pub(super) route: GatewayRoute,
    pub(super) outcome: GatewayOutcome,
    pub(super) requested_bytes: u64,
    pub(super) cache_bytes: u64,
    pub(super) origin_bytes: u64,
}

pub(super) fn read_response(
    object: ObjectId,
    metadata: HttpResponse,
    range: Option<(u64, u64)>,
    body: Body,
    accounting: ReadAccounting,
    context: &GatewayRequestContext,
) -> GatewayResponse {
    let status = if range.is_some() {
        StatusCode::PARTIAL_CONTENT
    } else {
        StatusCode::OK
    };
    let mut response = Response::new(body);
    *response.status_mut() = status;
    copy_origin_headers(&metadata.headers, response.headers_mut());
    let content_length = range.map_or_else(
        || metadata.header("content-length").unwrap_or("0").to_string(),
        |(start, end)| {
            response.headers_mut().insert(
                header::CONTENT_RANGE,
                HeaderValue::from_str(&format!(
                    "bytes {start}-{end}/{}",
                    metadata.header("content-length").unwrap_or("0")
                ))
                .expect("numeric content range is a header value"),
            );
            (end - start + 1).to_string()
        },
    );
    response.headers_mut().insert(
        header::CONTENT_LENGTH,
        HeaderValue::from_str(&content_length).expect("numeric length is a header value"),
    );
    response
        .headers_mut()
        .insert(header::ACCEPT_RANGES, HeaderValue::from_static("bytes"));
    stamp_gateway_headers(response.headers_mut(), &context.request_id);
    GatewayResponse {
        response,
        operation: GatewayOperation::Read,
        target: Some(GatewayTarget::Object(object)),
        route: accounting.route,
        outcome: accounting.outcome,
        failure: None,
        requested_bytes: accounting.requested_bytes,
        cache_bytes: accounting.cache_bytes,
        origin_bytes: accounting.origin_bytes,
    }
}

pub(super) fn raw_buffered_response(
    origin: HttpResponse,
    operation: GatewayOperation,
    route: GatewayRoute,
    target: Option<GatewayTarget>,
    context: &GatewayRequestContext,
) -> GatewayResponse {
    let status = StatusCode::from_u16(origin.status).unwrap_or(StatusCode::BAD_GATEWAY);
    let body_len = origin.body.len() as u64;
    let content_length = origin.header("content-length").map(str::to_owned);
    let mut response = Response::new(Body::from(origin.body));
    *response.status_mut() = status;
    copy_origin_headers(&origin.headers, response.headers_mut());
    if let Some(value) = content_length.and_then(|value| HeaderValue::from_str(&value).ok()) {
        response.headers_mut().insert(header::CONTENT_LENGTH, value);
    }
    stamp_gateway_headers(response.headers_mut(), &context.request_id);
    GatewayResponse {
        response,
        operation,
        target,
        route,
        outcome: if status.is_success() {
            GatewayOutcome::Complete
        } else {
            GatewayOutcome::Failed
        },
        failure: failure_for_status(status),
        requested_bytes: 0,
        cache_bytes: 0,
        origin_bytes: body_len,
    }
}

pub(super) async fn raw_streaming_response(
    mut origin: HttpStreamResponse,
    operation: GatewayOperation,
    route: GatewayRoute,
    target: Option<GatewayTarget>,
    context: &GatewayRequestContext,
) -> Result<GatewayResponse, AzureRequestError> {
    let mut bytes = Vec::new();
    while let Some(chunk) = origin.body.next().await {
        let chunk = chunk.map_err(AzureRequestError::origin_unavailable)?;
        if bytes.len().saturating_add(chunk.len()) > MAX_ERROR_BODY_BYTES {
            return Err(AzureRequestError::internal(
                "origin error response exceeded the bounded error body limit",
            ));
        }
        bytes.extend_from_slice(&chunk);
    }
    Ok(raw_buffered_response(
        HttpResponse {
            status: origin.status,
            headers: origin.headers,
            body: Bytes::from(bytes),
        },
        operation,
        route,
        target,
        context,
    ))
}

fn copy_origin_headers(headers: &[(String, String)], output: &mut HeaderMap) {
    for (name, value) in headers {
        if is_hop_by_hop(name)
            || name.eq_ignore_ascii_case("content-length")
            || name.eq_ignore_ascii_case("content-range")
            || name.eq_ignore_ascii_case("x-ms-request-id")
        {
            continue;
        }
        let (Ok(name), Ok(value)) = (
            HeaderName::from_bytes(name.as_bytes()),
            HeaderValue::from_str(value),
        ) else {
            continue;
        };
        output.append(name, value);
    }
}

pub(super) fn merge_get_metadata(
    mut metadata: HttpResponse,
    get_headers: &[(String, String)],
) -> HttpResponse {
    let mut merged = Vec::with_capacity(metadata.headers.len() + get_headers.len());
    for (name, value) in get_headers {
        if !name.eq_ignore_ascii_case("content-length")
            && !name.eq_ignore_ascii_case("content-range")
        {
            merged.push((name.clone(), value.clone()));
        }
    }
    for (name, value) in metadata.headers.drain(..) {
        if name.eq_ignore_ascii_case("content-length")
            || !merged
                .iter()
                .any(|(existing, _)| existing.eq_ignore_ascii_case(&name))
        {
            merged.push((name, value));
        }
    }
    metadata.headers = merged;
    metadata
}

fn is_hop_by_hop(name: &str) -> bool {
    matches!(
        name.to_ascii_lowercase().as_str(),
        "connection"
            | "keep-alive"
            | "proxy-authenticate"
            | "proxy-authorization"
            | "te"
            | "trailer"
            | "transfer-encoding"
            | "upgrade"
    )
}

fn stamp_gateway_headers(headers: &mut HeaderMap, request_id: &str) {
    if let Ok(value) = HeaderValue::from_str(request_id) {
        headers.insert("x-ms-request-id", value);
    }
    headers.insert("x-ms-version", HeaderValue::from_static(AZURE_API_VERSION));
}

fn failure_for_status(status: StatusCode) -> Option<FailureReason> {
    match status {
        StatusCode::NOT_MODIFIED => None,
        status if status.is_success() => None,
        StatusCode::BAD_REQUEST | StatusCode::RANGE_NOT_SATISFIABLE => {
            Some(FailureReason::InvalidRequest)
        }
        StatusCode::UNAUTHORIZED => Some(FailureReason::Authentication),
        StatusCode::FORBIDDEN => Some(FailureReason::Authorization),
        StatusCode::NOT_FOUND => Some(FailureReason::NotFound),
        StatusCode::PRECONDITION_FAILED => Some(FailureReason::Precondition),
        StatusCode::REQUEST_TIMEOUT | StatusCode::GATEWAY_TIMEOUT => Some(FailureReason::Timeout),
        StatusCode::METHOD_NOT_ALLOWED | StatusCode::NOT_IMPLEMENTED => {
            Some(FailureReason::Unsupported)
        }
        _ => Some(FailureReason::Origin),
    }
}

#[derive(Debug)]
pub(super) struct AzureRequestError {
    pub(super) status: StatusCode,
    pub(super) code: &'static str,
    pub(super) message: String,
    pub(super) failure: FailureReason,
    pub(super) content_range: Option<String>,
    pub(super) indeterminate_commit: bool,
}

impl AzureRequestError {
    pub(super) fn invalid(code: &'static str, message: impl Into<String>) -> Self {
        Self {
            status: StatusCode::BAD_REQUEST,
            code,
            message: message.into(),
            failure: FailureReason::InvalidRequest,
            content_range: None,
            indeterminate_commit: false,
        }
    }

    pub(super) fn invalid_range(size: u64) -> Self {
        Self {
            status: StatusCode::RANGE_NOT_SATISFIABLE,
            code: "InvalidRange",
            message: "the requested range is not satisfiable".into(),
            failure: FailureReason::InvalidRequest,
            content_range: Some(format!("bytes */{size}")),
            indeterminate_commit: false,
        }
    }

    pub(super) fn origin_unavailable(message: impl Into<String>) -> Self {
        let _ = message.into();
        Self {
            status: StatusCode::SERVICE_UNAVAILABLE,
            code: "ServerBusy",
            message: "the storage service is temporarily unavailable".into(),
            failure: FailureReason::Origin,
            content_range: None,
            indeterminate_commit: false,
        }
    }

    pub(super) fn indeterminate_commit() -> Self {
        Self {
            status: StatusCode::INTERNAL_SERVER_ERROR,
            code: "InternalError",
            message: "the mutation result is indeterminate; inspect the blob before retrying"
                .into(),
            failure: FailureReason::Origin,
            content_range: None,
            indeterminate_commit: true,
        }
    }

    pub(super) fn mutation_failed(error: HttpMutationError) -> Self {
        match error {
            HttpMutationError::BeforeDispatch(message) => Self::origin_unavailable(message),
            HttpMutationError::Unconfirmed(_) => Self::indeterminate_commit(),
        }
    }

    pub(super) fn unsupported(message: impl Into<String>) -> Self {
        Self {
            status: StatusCode::NOT_IMPLEMENTED,
            code: "UnsupportedHttpVerb",
            message: message.into(),
            failure: FailureReason::Unsupported,
            content_range: None,
            indeterminate_commit: false,
        }
    }

    pub(super) fn block_binding() -> Self {
        Self {
            status: StatusCode::CONFLICT,
            code: "BlockListUnavailable",
            message: "the block staging context is unavailable".into(),
            failure: FailureReason::Precondition,
            content_range: None,
            indeterminate_commit: false,
        }
    }

    pub(super) fn internal(message: impl Into<String>) -> Self {
        Self {
            status: StatusCode::INTERNAL_SERVER_ERROR,
            code: "InternalError",
            message: message.into(),
            failure: FailureReason::Internal,
            content_range: None,
            indeterminate_commit: false,
        }
    }
}

pub(super) fn cache_error(error: CacheReadError) -> AzureRequestError {
    match error {
        CacheReadError::InvalidRequest(message) => {
            AzureRequestError::invalid("InvalidRange", message)
        }
        CacheReadError::NotFound(message) => AzureRequestError {
            status: StatusCode::NOT_FOUND,
            code: "BlobNotFound",
            message,
            failure: FailureReason::NotFound,
            content_range: None,
            indeterminate_commit: false,
        },
        CacheReadError::VersionMismatch(message) => AzureRequestError {
            status: StatusCode::PRECONDITION_FAILED,
            code: "ConditionNotMet",
            message,
            failure: FailureReason::Precondition,
            content_range: None,
            indeterminate_commit: false,
        },
        CacheReadError::CacheMiss(message) => AzureRequestError {
            status: StatusCode::NOT_FOUND,
            code: "BlobNotFound",
            message,
            failure: FailureReason::CacheUnavailable,
            content_range: None,
            indeterminate_commit: false,
        },
        CacheReadError::Timeout(message) => AzureRequestError {
            status: StatusCode::GATEWAY_TIMEOUT,
            code: "OperationTimedOut",
            message,
            failure: FailureReason::Timeout,
            content_range: None,
            indeterminate_commit: false,
        },
        CacheReadError::Unavailable(message) => AzureRequestError {
            status: StatusCode::SERVICE_UNAVAILABLE,
            code: "ServerBusy",
            message,
            failure: FailureReason::CacheUnavailable,
            content_range: None,
            indeterminate_commit: false,
        },
        CacheReadError::Origin(message) => AzureRequestError::origin_unavailable(message),
        CacheReadError::RateLimited(message) => AzureRequestError {
            status: StatusCode::SERVICE_UNAVAILABLE,
            code: "ServerBusy",
            message,
            failure: FailureReason::RateLimited,
            content_range: None,
            indeterminate_commit: false,
        },
        CacheReadError::Protocol(message)
        | CacheReadError::Internal(message)
        | CacheReadError::Unknown(message) => AzureRequestError::internal(message),
    }
}

pub(super) fn error_response(error: AzureRequestError, request_id: &str) -> GatewayResponse {
    let body = format!(
        "<?xml version=\"1.0\" encoding=\"utf-8\"?><Error><Code>{}</Code><Message>{}</Message><RequestId>{}</RequestId></Error>",
        xml_escape(error.code),
        xml_escape(&error.message),
        xml_escape(request_id),
    );
    let mut response = (error.status, Body::from(body)).into_response();
    response.headers_mut().insert(
        header::CONTENT_TYPE,
        HeaderValue::from_static("application/xml"),
    );
    response
        .headers_mut()
        .insert("x-ms-error-code", HeaderValue::from_static(error.code));
    if let Some(content_range) = error.content_range {
        if let Ok(value) = HeaderValue::from_str(&content_range) {
            response.headers_mut().insert(header::CONTENT_RANGE, value);
        }
    }
    if error.indeterminate_commit {
        response.headers_mut().insert(
            "x-talon-commit-state",
            HeaderValue::from_static("indeterminate"),
        );
    }
    stamp_gateway_headers(response.headers_mut(), request_id);
    GatewayResponse {
        response,
        operation: GatewayOperation::Unsupported,
        target: None,
        route: GatewayRoute::None,
        outcome: GatewayOutcome::Failed,
        failure: Some(error.failure),
        requested_bytes: 0,
        cache_bytes: 0,
        origin_bytes: 0,
    }
}

fn xml_escape(value: &str) -> String {
    value
        .replace('&', "&amp;")
        .replace('<', "&lt;")
        .replace('>', "&gt;")
        .replace('"', "&quot;")
        .replace('\'', "&apos;")
}
