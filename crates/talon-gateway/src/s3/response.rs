use super::*;

pub(super) fn required_header<'a>(
    response: &'a HttpResponse,
    name: &str,
) -> Result<&'a str, S3RequestError> {
    response
        .header(name)
        .filter(|value| !value.is_empty())
        .ok_or_else(|| S3RequestError::internal(format!("origin response omitted {name}")))
}

pub(super) fn required_u64_header(
    response: &HttpResponse,
    name: &str,
) -> Result<u64, S3RequestError> {
    required_header(response, name)?
        .parse::<u64>()
        .map_err(|_| S3RequestError::internal(format!("origin returned invalid {name}")))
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
    let mut response = Response::new(body);
    *response.status_mut() = if range.is_some() {
        StatusCode::PARTIAL_CONTENT
    } else {
        StatusCode::OK
    };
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

pub(super) fn raw_response(
    origin: HttpResponse,
    operation: GatewayOperation,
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
        route: GatewayRoute::Origin,
        outcome: if status.is_success() || status == StatusCode::NOT_MODIFIED {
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

pub(super) fn copy_response_failed(response: &HttpResponse) -> bool {
    if !response.is_success() {
        return true;
    }
    std::str::from_utf8(&response.body)
        .ok()
        .and_then(|xml| talon_backend::xml::element(xml, "Error"))
        .is_some()
}

pub(super) async fn raw_streaming_response(
    mut origin: HttpStreamResponse,
    operation: GatewayOperation,
    target: Option<GatewayTarget>,
    context: &GatewayRequestContext,
) -> Result<GatewayResponse, S3RequestError> {
    let mut bytes = Vec::new();
    while let Some(chunk) = origin.body.next().await {
        let chunk = chunk.map_err(S3RequestError::origin_unavailable)?;
        if bytes.len().saturating_add(chunk.len()) > MAX_ERROR_BODY_BYTES {
            return Err(S3RequestError::internal(
                "origin error response exceeded the bounded limit",
            ));
        }
        bytes.extend_from_slice(&chunk);
    }
    Ok(raw_response(
        HttpResponse {
            status: origin.status,
            headers: origin.headers,
            body: Bytes::from(bytes),
        },
        operation,
        target,
        context,
    ))
}

fn copy_origin_headers(headers: &[(String, String)], output: &mut HeaderMap) {
    for (name, value) in headers {
        if is_hop_by_hop(name)
            || name.eq_ignore_ascii_case("content-length")
            || name.eq_ignore_ascii_case("content-range")
            || name.eq_ignore_ascii_case("x-amz-request-id")
            || name.eq_ignore_ascii_case("x-amz-id-2")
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

pub(super) fn stamp_gateway_headers(headers: &mut HeaderMap, request_id: &str) {
    if let Ok(value) = HeaderValue::from_str(request_id) {
        headers.insert("x-amz-request-id", value.clone());
        headers.insert("x-amz-id-2", value);
    }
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
pub(super) struct S3RequestError {
    pub(super) status: StatusCode,
    pub(super) code: &'static str,
    pub(super) message: String,
    pub(super) failure: FailureReason,
    pub(super) content_range: Option<String>,
    pub(super) indeterminate_commit: bool,
}

impl S3RequestError {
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
            message: "The requested range is not satisfiable".into(),
            failure: FailureReason::InvalidRequest,
            content_range: Some(format!("bytes */{size}")),
            indeterminate_commit: false,
        }
    }

    pub(super) fn not_found() -> Self {
        Self {
            status: StatusCode::NOT_FOUND,
            code: "NoSuchKey",
            message: "The specified key does not exist".into(),
            failure: FailureReason::NotFound,
            content_range: None,
            indeterminate_commit: false,
        }
    }

    pub(super) fn no_such_upload() -> Self {
        Self {
            status: StatusCode::NOT_FOUND,
            code: "NoSuchUpload",
            message: "The specified multipart upload does not exist".into(),
            failure: FailureReason::NotFound,
            content_range: None,
            indeterminate_commit: false,
        }
    }

    pub(super) fn access_denied() -> Self {
        Self {
            status: StatusCode::FORBIDDEN,
            code: "AccessDenied",
            message: "Access Denied".into(),
            failure: FailureReason::Authorization,
            content_range: None,
            indeterminate_commit: false,
        }
    }

    pub(super) fn multipart_capacity() -> Self {
        Self {
            status: StatusCode::SERVICE_UNAVAILABLE,
            code: "ServiceUnavailable",
            message: "Multipart upload capacity is temporarily exhausted".into(),
            failure: FailureReason::Internal,
            content_range: None,
            indeterminate_commit: false,
        }
    }

    pub(super) fn precondition_failed() -> Self {
        Self {
            status: StatusCode::PRECONDITION_FAILED,
            code: "PreconditionFailed",
            message: "At least one precondition failed".into(),
            failure: FailureReason::Precondition,
            content_range: None,
            indeterminate_commit: false,
        }
    }

    pub(super) fn origin_unavailable(message: impl Into<String>) -> Self {
        let _ = message.into();
        Self {
            status: StatusCode::SERVICE_UNAVAILABLE,
            code: "ServiceUnavailable",
            message: "Please reduce your request rate".into(),
            failure: FailureReason::Origin,
            content_range: None,
            indeterminate_commit: false,
        }
    }

    pub(super) fn indeterminate_commit() -> Self {
        Self {
            status: StatusCode::INTERNAL_SERVER_ERROR,
            code: "InternalError",
            message: "The mutation result is indeterminate; inspect the object before retrying"
                .into(),
            failure: FailureReason::Origin,
            content_range: None,
            indeterminate_commit: true,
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

pub(super) fn cache_error(error: CacheReadError) -> S3RequestError {
    match error {
        CacheReadError::InvalidRequest(message) => S3RequestError::invalid("InvalidRange", message),
        CacheReadError::NotFound(message) | CacheReadError::CacheMiss(message) => S3RequestError {
            status: StatusCode::NOT_FOUND,
            code: "NoSuchKey",
            message,
            failure: FailureReason::NotFound,
            content_range: None,
            indeterminate_commit: false,
        },
        CacheReadError::VersionMismatch(message) => S3RequestError {
            status: StatusCode::PRECONDITION_FAILED,
            code: "PreconditionFailed",
            message,
            failure: FailureReason::Precondition,
            content_range: None,
            indeterminate_commit: false,
        },
        CacheReadError::Timeout(message) => S3RequestError {
            status: StatusCode::GATEWAY_TIMEOUT,
            code: "RequestTimeout",
            message,
            failure: FailureReason::Timeout,
            content_range: None,
            indeterminate_commit: false,
        },
        CacheReadError::Unavailable(message) => S3RequestError {
            status: StatusCode::SERVICE_UNAVAILABLE,
            code: "ServiceUnavailable",
            message,
            failure: FailureReason::CacheUnavailable,
            content_range: None,
            indeterminate_commit: false,
        },
        CacheReadError::Origin(message) => S3RequestError::origin_unavailable(message),
        CacheReadError::RateLimited(message) => S3RequestError {
            status: StatusCode::SERVICE_UNAVAILABLE,
            code: "SlowDown",
            message,
            failure: FailureReason::RateLimited,
            content_range: None,
            indeterminate_commit: false,
        },
        CacheReadError::Protocol(message)
        | CacheReadError::Internal(message)
        | CacheReadError::Unknown(message) => S3RequestError::internal(message),
    }
}

pub(super) fn error_response(error: S3RequestError, request_id: &str) -> GatewayResponse {
    let body = format!(
        "<?xml version=\"1.0\" encoding=\"UTF-8\"?><Error><Code>{}</Code><Message>{}</Message><RequestId>{}</RequestId><HostId>{}</HostId></Error>",
        xml_escape(error.code),
        xml_escape(&error.message),
        xml_escape(request_id),
        xml_escape(request_id),
    );
    let mut response = (error.status, Body::from(body)).into_response();
    response.headers_mut().insert(
        header::CONTENT_TYPE,
        HeaderValue::from_static("application/xml"),
    );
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

pub(super) fn xml_escape(value: &str) -> String {
    value
        .replace('&', "&amp;")
        .replace('<', "&lt;")
        .replace('>', "&gt;")
        .replace('"', "&quot;")
        .replace('\'', "&apos;")
}
