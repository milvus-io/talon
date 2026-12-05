use super::*;

/// Normalize an S3 ETag into a [`Version`] (strip surrounding quotes).
pub(super) fn etag_to_version(etag: &str) -> Version {
    Version::new(etag.trim_matches('"').to_string())
}

tokio::task_local! {
    static READ_DIAGNOSTIC: std::cell::RefCell<Option<String>>;
}

/// Collect the diagnostic for one origin read without changing its error type.
/// Each operation owns its scope, including when several reads poll concurrently.
pub async fn capture_read_diagnostic<T>(
    read: impl std::future::Future<Output = Result<T>>,
) -> std::result::Result<T, (Error, Option<String>)> {
    READ_DIAGNOSTIC
        .scope(std::cell::RefCell::default(), async {
            read.await
                .map_err(|error| (error, READ_DIAGNOSTIC.with(std::cell::RefCell::take)))
        })
        .await
}

pub(super) fn record_read_diagnostic(diagnostic: impl FnOnce() -> String) {
    let _ = READ_DIAGNOSTIC.try_with(|slot| *slot.borrow_mut() = Some(diagnostic()));
}

pub(super) fn diagnostic_token(value: &str) -> Option<&str> {
    (!value.is_empty()
        && value.len() <= 128
        && value
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_' | b'.')))
    .then_some(value)
}

pub(crate) fn error_response_details(response: &HttpResponse) -> (Option<&str>, Option<&str>) {
    // HEAD often has no body. Prefer headers and only parse small XML error bodies.
    let xml = (!response.is_success() && response.body.len() <= 16 * 1024)
        .then(|| std::str::from_utf8(&response.body).ok())
        .flatten();
    let code = response
        .header("x-amz-error-code")
        .and_then(diagnostic_token)
        .or_else(|| {
            xml.and_then(|body| crate::xml::element(body, "Code"))
                .and_then(diagnostic_token)
        });
    let request_id = response
        .header("x-amz-request-id")
        .and_then(diagnostic_token)
        .or_else(|| {
            xml.and_then(|body| crate::xml::element(body, "RequestId"))
                .and_then(diagnostic_token)
        });
    (code, request_id)
}

pub(super) fn response_diagnostic(operation: &str, response: &HttpResponse) -> String {
    let mut message = format!("S3 {operation} -> HTTP {}", response.status);
    let (code, request_id) = error_response_details(response);
    for (field, value) in [(" s3_error_code=", code), (" s3_request_id=", request_id)] {
        if let Some(value) = value {
            message.push_str(field);
            message.push_str(value);
        }
    }
    message
}

pub(super) fn response_error(
    operation: &str,
    response: &HttpResponse,
    source: Option<Error>,
) -> Error {
    if let Some(error) = source {
        record_read_diagnostic(|| response_diagnostic(operation, response));
        return error;
    }
    let diagnostic = response_diagnostic(operation, response);
    record_read_diagnostic(|| diagnostic.clone());
    Error::Backend(diagnostic)
}

pub(super) fn validation_error(operation: &str, response: &HttpResponse, reason: String) -> Error {
    record_read_diagnostic(|| format!("{} ({reason})", response_diagnostic(operation, response)));
    Error::Backend(reason)
}
