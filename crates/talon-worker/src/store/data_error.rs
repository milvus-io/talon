//! Data-plane failure logging and classification shared by both worker runtimes.

use std::borrow::Cow;
use std::fmt;
use std::future::Future;

use talon_core::{Error, RequestId};
use talon_transport::{
    codec, data, encode_typed_error, ControlMessage, DataErrorCode, DataPlaneError, FrameHeader,
    MsgType,
};

/// Log a locally composed reason. Error text in replies can contain object paths
/// or credentials and must stay out of the log.
pub(crate) fn log_request_failure(header: &FrameHeader, code: DataErrorCode, reason: &str) {
    tracing::warn!(
        req = %RequestId(header.request_id),
        operation = ?header.msg_type,
        error_code = ?code,
        reason,
        "worker request failed"
    );
}

pub(crate) fn encode_data_failure(
    header: &FrameHeader,
    code: DataErrorCode,
    reason: &str,
    message: impl Into<String>,
) -> Vec<u8> {
    log_request_failure(header, code, reason);
    encode_typed_error(header.request_id, code, message)
}

pub(crate) fn encode_legacy_failure(
    header: &FrameHeader,
    code: DataErrorCode,
    reason: &str,
    message: &str,
) -> Vec<u8> {
    log_request_failure(header, code, reason);
    data::encode_error(header.request_id, message)
}

pub(crate) fn range_error(
    header: &FrameHeader,
    request: &data::RangeRequest,
    object_size: Option<u64>,
) -> Option<String> {
    let Some(end) = request.offset.checked_add(request.len) else {
        return Some(format!(
            "range offset {} plus length {} overflows u64",
            request.offset, request.len
        ));
    };
    if matches!(
        header.msg_type,
        MsgType::GetExactRange | MsgType::GetExactRangeNamespace
    ) && request.len > talon_core::MAX_EXACT_READ_LEN
    {
        return Some(format!(
            "range length {} exceeds the 1 MiB exact-read limit",
            request.len
        ));
    }
    object_size
        .filter(|size| end > *size)
        .map(|size| format!("range end {end} exceeds object size {size}"))
}

pub(crate) fn control_operation(message: &ControlMessage) -> &'static str {
    match message {
        ControlMessage::LoadBlock { .. } => "LoadBlock",
        ControlMessage::BatchLoad { .. } => "BatchLoad",
        ControlMessage::StatObject { .. } => "StatObject",
        ControlMessage::ListObjects { .. } => "ListObjects",
        _ => "Control",
    }
}

/// Log one failed control response, including partial failures in a batch.
pub(crate) fn log_control_failure(
    header: &FrameHeader,
    operation: &'static str,
    reply: &ControlMessage,
    diagnostic: Option<&str>,
) -> bool {
    let (code, reason, failed_assignments, first_failed_index) = match reply {
        ControlMessage::ControlFailure { code, message } => (
            Some(*code),
            control_failure_reason(operation, Some(message)),
            None,
            None,
        ),
        ControlMessage::Ack { ok: false, detail } => (
            None,
            control_failure_reason(operation, detail.as_deref()),
            None,
            None,
        ),
        ControlMessage::BatchLoadResult { failures } if !failures.is_empty() => {
            // Bound the log size independently of the number of assignments.
            let first = &failures[0];
            (
                None,
                "block prewarm failed",
                Some(failures.len()),
                Some(first.index),
            )
        }
        _ => return false,
    };
    tracing::warn!(
        req = %RequestId(header.request_id),
        operation = %operation,
        error_code = code.map(tracing::field::debug),
        failed_assignments,
        first_failed_index,
        reason = diagnostic.unwrap_or(reason),
        "worker request failed"
    );
    true
}

fn control_failure_reason(operation: &str, message: Option<&str>) -> &'static str {
    match message {
        Some("worker is not ready") => "worker is not ready",
        Some("worker load capacity exhausted; retry later") => "worker load capacity exhausted",
        Some("invalid batch load count") => "invalid batch load count",
        _ => match operation {
            "StatObject" => "object stat failed",
            "ListObjects" => "object listing failed",
            "LoadBlock" | "BatchLoad" => "block prewarm failed",
            _ => "unsupported control request",
        },
    }
}

fn origin_failure_reason(message: &str) -> Option<&str> {
    let message = message.strip_prefix("backend error: ").unwrap_or(message);
    if let Some((_, status)) = message.rsplit_once(" -> ") {
        if status
            .strip_prefix("HTTP ")
            .and_then(|value| value.parse::<u16>().ok())
            .is_some_and(|value| (100..=599).contains(&value))
        {
            return Some(status);
        }
    }
    if message.starts_with("request timed out after ") {
        return Some("origin request timed out");
    }
    if let Some(reason) = talon_backend::http::transport_failure_reason(message) {
        return Some(reason);
    }
    let reason = message.strip_prefix("initial broker credential fetch failed: ")?;
    if matches!(
        reason,
        "broker request timed out"
            | "broker transport failed"
            | "broker reported failure"
            | "broker response is not valid JSON"
            | "broker response is missing credentials"
            | "broker credentials are expired"
    ) || reason
        .strip_prefix("broker returned HTTP status ")
        .and_then(|status| status.parse::<u16>().ok())
        .is_some_and(|status| (100..=599).contains(&status))
    {
        return Some(message);
    }
    Some("initial broker credential fetch failed: invalid credentials response")
}

fn backend_failure_reason(error: &Error) -> Option<&str> {
    match error {
        Error::Backend(message) => origin_failure_reason(message),
        Error::NotFound(_) => Some("object not found"),
        Error::VersionMismatch { .. } => Some("source object version changed"),
        _ => None,
    }
}

#[derive(Debug)]
struct OriginDiagnostic {
    client_message: String,
    reason: String,
}

impl fmt::Display for OriginDiagnostic {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(&self.client_message)
    }
}

/// Preserve the caller's error mapping and attach the origin diagnostic separately.
pub(crate) async fn origin_result<T>(
    operation: impl Future<Output = talon_core::Result<T>>,
    map_error: impl FnOnce(Error) -> anyhow::Error,
) -> anyhow::Result<T> {
    talon_backend::s3::capture_read_diagnostic(operation)
        .await
        .map_err(|(error, diagnostic)| {
            let reason = diagnostic.or_else(|| backend_failure_reason(&error).map(str::to_owned));
            let error = map_error(error);
            match reason {
                Some(reason) => {
                    let client_message = error.to_string();
                    error.context(OriginDiagnostic {
                        client_message,
                        reason,
                    })
                }
                None => error,
            }
        })
}

pub(crate) fn origin_diagnostic(error: &anyhow::Error) -> Option<&str> {
    error
        .downcast_ref::<OriginDiagnostic>()
        .map(|context| context.reason.as_str())
        .or_else(|| {
            error
                .downcast_ref::<Error>()
                .and_then(backend_failure_reason)
        })
}

pub(crate) fn encode_invalid_control_request(
    header: &FrameHeader,
    payload: &[u8],
    error: codec::CodecError,
) -> Result<Vec<u8>, codec::CodecError> {
    log_request_failure(
        header,
        DataErrorCode::InvalidRequest,
        "invalid control request encoding",
    );
    let schema =
        codec::request_schema(header, payload).unwrap_or(codec::MIN_CONTROL_SCHEMA_VERSION);
    let reply = codec::encode_reply_for_schema(
        header.request_id,
        ControlMessage::Ack {
            ok: false,
            detail: Some(format!("bad control message: {error}")),
        },
        schema,
    )?;
    Ok(talon_transport::envelope::response_version(
        reply,
        header.version,
    ))
}

/// Preserve the request's reply contract when namespace or credential resolution fails.
pub(crate) fn encode_request_error(
    header: &FrameHeader,
    payload: &[u8],
    error: DataPlaneError,
) -> Result<Vec<u8>, codec::CodecError> {
    let reason = origin_failure_reason(&error.message).unwrap_or(match error.code {
        DataErrorCode::Unavailable if error.message == "worker is not ready" => {
            "worker is not ready"
        }
        DataErrorCode::InvalidRequest => "invalid namespace or credential request metadata",
        DataErrorCode::Origin => "origin credential binding failed",
        _ => "namespace or credential initialization failed",
    });
    let frame = if header.msg_type == MsgType::Control {
        let decoded = codec::decode_request_parts(header, payload);
        let operation = decoded
            .as_ref()
            .map_or("Control", |(_, message, _)| control_operation(message));
        let schema = decoded
            .as_ref()
            .map(|(schema, _, _)| *schema)
            .unwrap_or_else(|_| {
                codec::request_schema(header, payload).unwrap_or(codec::MIN_CONTROL_SCHEMA_VERSION)
            });
        tracing::warn!(
            req = %RequestId(header.request_id),
            operation = %operation,
            error_code = ?error.code,
            reason,
            "worker request initialization failed"
        );
        let reply = match decoded {
            Ok((_, ControlMessage::StatObject { .. } | ControlMessage::ListObjects { .. }, _)) => {
                ControlMessage::ControlFailure {
                    code: error.code,
                    message: error.message,
                }
            }
            // LOAD clients consume failed acknowledgements, including batch failures.
            _ => ControlMessage::Ack {
                ok: false,
                detail: Some(error.message),
            },
        };
        codec::encode_reply_for_schema(header.request_id, reply, schema)?
    } else {
        log_request_failure(header, error.code, reason);
        encode_typed_error(header.request_id, error.code, error.message)
    };
    Ok(talon_transport::envelope::response_version(
        frame,
        header.version,
    ))
}

/// Preserve cache-miss semantics across the native and portable file engines.
pub(crate) fn cache_read_error(error: std::io::Error, label: String) -> Error {
    if error.kind() == std::io::ErrorKind::NotFound {
        Error::NotFound(label)
    } else {
        error.into()
    }
}

/// Marker returned when a cache-only request is not fully resident.
#[derive(Debug)]
pub(crate) struct CacheMiss;

impl std::fmt::Display for CacheMiss {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str("requested range is not fully resident")
    }
}

impl std::error::Error for CacheMiss {}

pub(crate) fn failure_diagnostic(error: &anyhow::Error) -> Option<String> {
    if let Some(reason) = origin_diagnostic(error) {
        return Some(reason.to_owned());
    }
    error
        .chain()
        .find_map(|cause| {
            cause.downcast_ref::<std::io::Error>().or_else(|| {
                if let Some(Error::Io(io)) = cause.downcast_ref::<Error>() {
                    Some(io)
                } else {
                    None
                }
            })
        })
        .map(|io| format!("I/O failure ({:?})", io.kind()))
}

/// Describe runtime failures using typed causes without rendering their text.
pub(crate) fn runtime_failure_reason(
    error: &anyhow::Error,
    code: DataErrorCode,
) -> Cow<'static, str> {
    if let Some(reason) = failure_diagnostic(error) {
        return Cow::Owned(reason);
    }
    match code {
        DataErrorCode::CacheMiss => "requested range is not fully resident",
        DataErrorCode::NotFound => "object not found",
        DataErrorCode::Timeout => "request timed out",
        DataErrorCode::Unavailable => "worker or upstream service unavailable",
        DataErrorCode::VersionMismatch => "source object version changed",
        DataErrorCode::Origin => "origin access failed",
        _ => "worker could not complete the operation",
    }
    .into()
}

/// Encode an error returned by [`crate::WorkerRuntime`] for a range request.
pub(crate) fn encode_runtime_error(request_id: u32, error: &anyhow::Error) -> Vec<u8> {
    let code = classify(error);
    talon_telemetry::outcome(if code == DataErrorCode::CacheMiss {
        "cache_miss"
    } else {
        "error"
    });
    encode_typed_error(request_id, code, error.to_string())
}

pub(crate) fn classify(error: &anyhow::Error) -> DataErrorCode {
    if error.downcast_ref::<CacheMiss>().is_some() {
        return DataErrorCode::CacheMiss;
    }
    if let Some(error) = error.downcast_ref::<Error>() {
        return match error {
            Error::NotFound(_) => DataErrorCode::NotFound,
            Error::NodeUnavailable(_) => DataErrorCode::Unavailable,
            Error::Backend(_) => DataErrorCode::Origin,
            Error::VersionMismatch { .. } => DataErrorCode::VersionMismatch,
            Error::Io(error) if error.kind() == std::io::ErrorKind::TimedOut => {
                DataErrorCode::Timeout
            }
            Error::Io(_) => DataErrorCode::Unavailable,
            Error::Unsupported(_) | Error::Serialization(_) | Error::Other(_) => {
                DataErrorCode::Internal
            }
        };
    }
    if let Some(error) = error.downcast_ref::<std::io::Error>() {
        return if error.kind() == std::io::ErrorKind::TimedOut {
            DataErrorCode::Timeout
        } else {
            DataErrorCode::Unavailable
        };
    }
    DataErrorCode::Internal
}

#[cfg(test)]
mod tests {
    use super::*;
    use talon_transport::{decode_error_payload, FrameHeader, HEADER_LEN};

    fn encoded_code(error: anyhow::Error) -> DataErrorCode {
        let frame = encode_runtime_error(1, &error);
        let header = FrameHeader::decode(&frame).unwrap();
        decode_error_payload(&frame[HEADER_LEN..HEADER_LEN + header.length as usize]).code
    }

    #[test]
    fn core_failures_have_stable_codes() {
        assert_eq!(encoded_code(CacheMiss.into()), DataErrorCode::CacheMiss);
        assert_eq!(
            encoded_code(Error::NotFound("x".into()).into()),
            DataErrorCode::NotFound
        );
        assert_eq!(
            encoded_code(
                Error::VersionMismatch {
                    expected: "a".into(),
                    found: "b".into(),
                }
                .into()
            ),
            DataErrorCode::VersionMismatch
        );
        assert_eq!(
            encoded_code(Error::Backend("origin failed".into()).into()),
            DataErrorCode::Origin
        );
    }

    #[test]
    fn timeout_is_distinct_from_other_io() {
        assert_eq!(
            encoded_code(std::io::Error::new(std::io::ErrorKind::TimedOut, "slow").into()),
            DataErrorCode::Timeout
        );
        assert_eq!(
            encoded_code(std::io::Error::new(std::io::ErrorKind::ConnectionReset, "reset").into()),
            DataErrorCode::Unavailable
        );
    }

    #[test]
    fn request_initialization_failure_echoes_the_control_schema_and_raw_framing() {
        for schema in [6u16, 7] {
            let request = ControlMessage::ListObjects {
                prefix: "s3/data/models".into(),
            };
            let mut frame = codec::encode_for_schema(17, &request, schema).unwrap();
            talon_transport::envelope::encode_namespace(
                &mut frame,
                &talon_core::NamespaceId::named("acme"),
            )
            .unwrap();
            let header = FrameHeader::decode(&frame).unwrap();
            let error = DataPlaneError {
                code: DataErrorCode::Unavailable,
                message: "worker is not ready".into(),
            };
            let reply = encode_request_error(&header, &frame[HEADER_LEN..], error).unwrap();
            let header = FrameHeader::decode(&reply).unwrap();
            assert_eq!((header.version, header.request_id), (3, 17));
            assert!(matches!(
                codec::decode_reply_parts(&header, &reply[HEADER_LEN..], schema).unwrap(),
                ControlMessage::ControlFailure {
                    code: DataErrorCode::Unavailable,
                    ..
                }
            ));
        }
    }

    #[test]
    fn control_failure_only_logs_validated_origin_diagnostics() {
        let logs = tempfile::NamedTempFile::new().unwrap();
        let subscriber = tracing_subscriber::fmt()
            .with_writer(std::sync::Arc::new(logs.reopen().unwrap()))
            .with_max_level(tracing::Level::INFO)
            .with_ansi(false)
            .finish();
        let reply = ControlMessage::ControlFailure {
            code: DataErrorCode::Origin,
            message: "stat private-bucket/private-object?sig=private-signature: backend error: S3 HEAD -> HTTP 403 s3_request_id=origin-123".into(),
        };
        let frame = codec::encode(17, &reply).unwrap();
        let header = FrameHeader::decode(&frame).unwrap();
        let error = anyhow::anyhow!("stat failed").context(OriginDiagnostic {
            client_message: "stat failed".into(),
            reason: "S3 HEAD -> HTTP 404 s3_request_id=trusted-origin-123".into(),
        });
        let next_header = FrameHeader {
            request_id: 18,
            ..header
        };
        tracing::subscriber::with_default(subscriber, || {
            assert!(log_control_failure(&header, "StatObject", &reply, None));
            assert!(log_control_failure(
                &next_header,
                "StatObject",
                &reply,
                origin_diagnostic(&error),
            ));
        });
        let logs = std::fs::read_to_string(logs.path()).unwrap();
        let lines: Vec<_> = logs.lines().collect();
        assert_eq!(lines.len(), 2, "{logs}");
        assert!(lines[0].contains("req=00000011") && lines[0].contains("object stat failed"));
        assert!(!lines[0].contains("s3_request_id"), "{logs}");
        assert!(lines[1].contains("req=00000012") && lines[1].contains("WARN"));
        assert!(lines[1].contains("S3 HEAD -> HTTP 404 s3_request_id=trusted-origin-123"));
        assert!(!logs.contains("private"), "{logs}");
    }

    #[tokio::test]
    async fn origin_context_preserves_the_requested_error_mapping() {
        let not_found = || async { Err::<(), _>(Error::NotFound("private-key".into())) };
        let range = origin_result(not_found(), anyhow::Error::new)
            .await
            .unwrap_err();
        assert_eq!(classify(&range), DataErrorCode::NotFound);
        assert_eq!(range.to_string(), "object not found: private-key");
        let stat = origin_result(not_found(), |error| {
            anyhow::anyhow!("stat object (HEAD): {error}")
        })
        .await
        .unwrap_err();
        assert_eq!(classify(&stat), DataErrorCode::Internal);
        assert_eq!(
            stat.to_string(),
            "stat object (HEAD): object not found: private-key"
        );
        assert_eq!(origin_diagnostic(&stat), Some("object not found"));
    }
}
