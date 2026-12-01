//! Data-plane connection handling on the Tokio fallback path.
//!
//! This is the readiness-based counterpart to [`uring_conn`](crate::uring_conn).
//! It serves the identical protocol — same frames, same limits, same error
//! semantics — over Tokio's `TcpStream`, and is selected when io_uring is
//! unavailable (old kernel, seccomp) or when `TALON_WORKER_FORCE_TOKIO_DATA_PLANE`
//! is set. io_uring is the default since #299.
//!
//! # Why this path pays for sendfile
//!
//! A Tokio `TcpStream` is non-blocking, so a blocking `sendfile(2)` on it would
//! spuriously `EAGAIN`. The `sendfile_payload` helper therefore round-trips the
//! socket out of and back into the runtime on **every transfer**: `into_std`,
//! `set_nonblocking(false)`, move to the blocking pool, move back,
//! `set_nonblocking(true)`, `from_std`. The ring path needs none of that (see the
//! module docs on `uring_conn`), which is a large part of why it is the default.
//!
//! Keeping the two side by side as sibling modules — rather than one in the
//! library and one inline in `main.rs` — is deliberate: the protocol handling
//! must stay behaviourally identical between them, and divergence is easier to
//! spot when they are structurally parallel.

use std::sync::Arc;
use std::time::Instant;

use talon_core::{NamespaceId, RequestId, Version};
use talon_transport::data;
use talon_transport::frame::{MsgType, HEADER_LEN};
use talon_transport::{codec, ControlMessage, DataErrorCode, FrameHeader};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncSeekExt, AsyncWriteExt};
use tokio::net::TcpStream;

use crate::data_error::{
    classify, control_operation, encode_data_failure, encode_legacy_failure, encode_runtime_error,
    failure_diagnostic, log_control_failure, log_request_failure, origin_diagnostic, range_error,
    runtime_failure_reason,
};
use crate::{send_file_range, ServeOutcome, WorkerObservability, WorkerRuntime, DEFAULT_CHUNK};

// Source version and its caller-supplied total length.
type PinnedVersion = (Version, u64);

/// Decode origin-backed coordinates, the optional exact version, and namespace.
fn decode_range_with_namespace(
    header: &FrameHeader,
    payload: &[u8],
) -> Result<
    (
        FrameHeader,
        data::RangeRequest,
        Option<PinnedVersion>,
        NamespaceId,
    ),
    talon_transport::DataError,
> {
    let mut full = Vec::with_capacity(HEADER_LEN + payload.len());
    full.extend_from_slice(&header.encode());
    full.extend_from_slice(payload);
    match header.msg_type {
        MsgType::GetRange => {
            let (frame, request) = data::decode_request(&full)?;
            Ok((frame, request, None, NamespaceId::Unattributed))
        }
        MsgType::GetRangeNamespace => {
            let (frame, scoped) = data::decode_namespace_request(&full)?;
            Ok((frame, scoped.request, None, scoped.namespace))
        }
        MsgType::GetVersionedRange | MsgType::GetExactRange => {
            let (frame, versioned) = if header.msg_type == MsgType::GetExactRange {
                data::decode_exact_request(&full)?
            } else {
                data::decode_versioned_request(&full)?
            };
            Ok((
                frame,
                versioned.request,
                Some((versioned.version, versioned.object_len)),
                NamespaceId::Unattributed,
            ))
        }
        MsgType::GetVersionedRangeNamespace | MsgType::GetExactRangeNamespace => {
            let (frame, scoped) = if header.msg_type == MsgType::GetExactRangeNamespace {
                data::decode_exact_namespace_request(&full)?
            } else {
                data::decode_versioned_namespace_request(&full)?
            };
            Ok((
                frame,
                scoped.request.request,
                Some((scoped.request.version, scoped.request.object_len)),
                scoped.namespace,
            ))
        }
        other => Err(talon_transport::DataError::NotGetRange(other)),
    }
}

/// Decode a `GetCachedRange` or `GetCachedRangeNamespace` frame into its cache-only
/// request and the namespace it declared (`Unattributed` for a plain
/// `GetCachedRange`).
fn decode_cached_range_with_namespace(
    header: &FrameHeader,
    payload: &[u8],
) -> Result<(FrameHeader, data::CachedRangeRequest, NamespaceId), talon_transport::DataError> {
    let mut full = Vec::with_capacity(HEADER_LEN + payload.len());
    full.extend_from_slice(&header.encode());
    full.extend_from_slice(payload);
    if header.msg_type == MsgType::GetCachedRangeNamespace {
        let (frame, scoped) = data::decode_cached_namespace_request(&full)?;
        Ok((frame, scoped.request, scoped.namespace))
    } else {
        let (frame, req) = data::decode_cached_request(&full)?;
        Ok((frame, req, NamespaceId::Unattributed))
    }
}

/// Serve data-plane range and cache-only probe requests until EOF.
pub async fn handle_conn(
    mut stream: TcpStream,
    worker: Arc<WorkerRuntime>,
    observability: Arc<WorkerObservability>,
) -> anyhow::Result<()> {
    let stopped = observability.shutdown().stopped();
    tokio::pin!(stopped);
    let _active_connection = observability.metrics().track_connection();
    loop {
        let request_started = Instant::now();
        // Read one frame with a per-type size cap enforced BEFORE allocation and
        // a read timeout, so a peer cannot pin a 320 MiB buffer by advertising a
        // huge length and stalling (issue #111).
        let (header, payload) = match tokio::select! {
            biased;
            _ = &mut stopped => return Ok(()),
            frame = talon_transport::read_frame(&mut stream, talon_transport::DEFAULT_READ_TIMEOUT) => frame,
        } {
            Ok(frame) => frame,
            Err(talon_transport::ReadFrameError::Eof) => return Ok(()),
            Err(talon_transport::ReadFrameError::Timeout) => {
                tracing::debug!("worker: connection read timed out");
                return Ok(());
            }
            Err(e) => return Err(anyhow::anyhow!(e)),
        };

        // The connection owns this request until its response finishes. A stop
        // racing after this load is safe: shutdown joins the connection.
        if observability.shutdown().is_stopped() {
            return Ok(());
        }
        let (metadata, _) =
            talon_transport::envelope::decode(&header, &payload).inspect_err(|_| {
                log_request_failure(
                    &header,
                    DataErrorCode::InvalidRequest,
                    "invalid request envelope",
                );
                observability
                    .metrics()
                    .record_request_error(request_started.elapsed());
            })?;
        let operation =
            talon_telemetry::Operation::server(metadata.context.as_ref(), metadata.read_id);
        operation.text("talon.runtime", "tokio");
        match talon_backend::http::WORKER_REQUEST_ID
            .scope(
                Some(RequestId(header.request_id)),
                operation.scope(handle_request(
                    stream,
                    &header,
                    &payload,
                    &worker,
                    &observability,
                    request_started,
                )),
            )
            .await
        {
            Ok(Some(returned)) => {
                operation.outcome("success");
                stream = returned;
            }
            Ok(None) => {
                operation.outcome("closed");
                return Ok(());
            }
            Err(error) => {
                operation.outcome("error");
                return Err(error);
            }
        }
    }
}

async fn handle_request(
    mut stream: TcpStream,
    header: &FrameHeader,
    payload: &[u8],
    worker: &Arc<WorkerRuntime>,
    observability: &Arc<WorkerObservability>,
    request_started: Instant,
) -> anyhow::Result<Option<TcpStream>> {
    let response_version = header.version;
    let selected = match worker.for_request(header, payload).await {
        Ok(selected) => selected,
        Err(error) => {
            talon_telemetry::outcome("error");
            observability
                .metrics()
                .record_request_error(request_started.elapsed());
            let error = crate::data_error::encode_request_error(header, payload, error)?;
            stream.write_all(&error).await?;
            stream.flush().await?;
            // Raw PUT bodies may follow; close instead of interpreting them as a frame.
            return Ok(None);
        }
    };
    let worker = &selected;

    // A write (Put) or delete (Delete) is handled here and loops; only a
    // GetRange falls through to the read-serve path below.
    if header.msg_type == MsgType::Put {
        handle_put(
            &mut stream,
            header,
            payload,
            worker,
            observability,
            request_started,
        )
        .await?;
        return Ok(Some(stream));
    }
    if header.msg_type == MsgType::AdmitCachedBlock {
        if !handle_cached_block_admission(
            &mut stream,
            header,
            payload,
            worker,
            observability,
            request_started,
        )
        .await?
        {
            return Ok(None);
        }
        return Ok(Some(stream));
    }
    if header.msg_type == MsgType::Delete {
        handle_delete(
            &mut stream,
            header,
            payload,
            worker,
            observability,
            request_started,
        )
        .await?;
        return Ok(Some(stream));
    }

    // A Control frame on the data plane carries StatObject (#318). Clients
    // already hold a data-plane connection, and only a worker has backend
    // credentials, so answering here avoids a second connection and avoids
    // giving the coordinator backend access.
    if header.msg_type == MsgType::Control {
        handle_control_frame(
            &mut stream,
            header,
            payload,
            worker,
            observability,
            request_started,
        )
        .await?;
        return Ok(Some(stream));
    }
    if header.msg_type == MsgType::GetCachedRange
        || header.msg_type == MsgType::GetCachedRangeNamespace
    {
        handle_cached_range(
            &mut stream,
            header,
            payload,
            worker,
            observability,
            request_started,
        )
        .await?;
        return Ok(Some(stream));
    }

    // Type check BEFORE any per-request work; a data listener only serves
    // GetRange (plus the Put/Delete/Control handled above); other frames are
    // capped tightly by read_frame.
    if !matches!(
        header.msg_type,
        MsgType::GetRange
            | MsgType::GetRangeNamespace
            | MsgType::GetVersionedRange
            | MsgType::GetVersionedRangeNamespace
            | MsgType::GetExactRange
            | MsgType::GetExactRangeNamespace
    ) {
        let mut err = encode_data_failure(
            header,
            DataErrorCode::InvalidRequest,
            "unsupported data-plane operation",
            "worker only serves GetRange/Put/Delete/StatObject/ListObjects",
        );
        err[2] = response_version;
        talon_telemetry::outcome("error");
        stream.write_all(&err).await?;
        stream.flush().await?;
        observability
            .metrics()
            .record_request_error(request_started.elapsed());
        return Ok(Some(stream));
    }

    let (h, req, expected_version, namespace) = match decode_range_with_namespace(header, payload) {
        Ok(v) => v,
        Err(e) => {
            let mut err = encode_data_failure(
                header,
                DataErrorCode::InvalidRequest,
                "invalid range request encoding",
                format!("bad request: {e}"),
            );
            err[2] = response_version;
            talon_telemetry::outcome("error");
            stream.write_all(&err).await?;
            stream.flush().await?;
            observability
                .metrics()
                .record_request_error(request_started.elapsed());
            return Ok(Some(stream));
        }
    };

    // The declared namespace is attacker-controlled on the unauthenticated data
    // plane; reject an empty or over-long name before it is used as a cell
    // key or telemetry label. `Unattributed` always validates.
    if let Err(e) = namespace.validate() {
        let mut err = encode_data_failure(
            &h,
            DataErrorCode::InvalidRequest,
            "invalid namespace",
            format!("invalid namespace: {e}"),
        );
        err[2] = response_version;
        talon_telemetry::outcome("error");
        stream.write_all(&err).await?;
        stream.flush().await?;
        observability
            .metrics()
            .record_request_error(request_started.elapsed());
        return Ok(Some(stream));
    }

    if !observability.is_ready() {
        let mut err = encode_data_failure(
            &h,
            DataErrorCode::Unavailable,
            "worker is not ready",
            "worker is not ready",
        );
        err[2] = response_version;
        talon_telemetry::outcome("error");
        stream.write_all(&err).await?;
        stream.flush().await?;
        observability
            .metrics()
            .record_request_error(request_started.elapsed());
        return Ok(Some(stream));
    }

    let object_size = expected_version.as_ref().map(|(_, size)| *size);
    if let Some(error) = range_error(&h, &req, object_size) {
        let mut err =
            encode_data_failure(&h, DataErrorCode::InvalidRequest, &error, error.as_str());
        err[2] = response_version;
        talon_telemetry::outcome("error");
        stream.write_all(&err).await?;
        stream.flush().await?;
        observability
            .metrics()
            .record_request_error(request_started.elapsed());
        return Ok(Some(stream));
    }

    if expected_version
        .as_ref()
        .is_some_and(|(version, _)| version.0.trim().is_empty())
    {
        let mut err = encode_data_failure(
            &h,
            DataErrorCode::InvalidRequest,
            "version-pinned range request has an empty source version",
            "version-pinned range request has an empty source version",
        );
        err[2] = response_version;
        talon_telemetry::outcome("error");
        stream.write_all(&err).await?;
        stream.flush().await?;
        observability
            .metrics()
            .record_request_error(request_started.elapsed());
        return Ok(Some(stream));
    }

    if let Err(throttled) = worker.rate_limiter().admit(worker.namespace(), req.len) {
        let reason = format!(
            "namespace rate limit exceeded on {}; retry after {} ms",
            throttled.metric.label(),
            throttled.retry_after.as_millis()
        );
        let mut err = encode_data_failure(&h, DataErrorCode::RateLimited, &reason, reason.as_str());
        err[2] = response_version;
        talon_telemetry::outcome("error");
        stream.write_all(&err).await?;
        stream.flush().await?;
        observability
            .metrics()
            .record_rate_limited(throttled.metric);
        return Ok(Some(stream));
    }

    let outcome = match expected_version.as_ref() {
        Some((version, size))
            if matches!(
                h.msg_type,
                MsgType::GetExactRange | MsgType::GetExactRangeNamespace
            ) =>
        {
            worker.serve_exact(&req, version, *size).await
        }
        Some((version, size)) => worker.serve_versioned(&req, version, *size).await,
        None => worker.serve(&req).await,
    };
    match outcome {
        Ok(ServeOutcome::Sendfile(handle)) => {
            // Zero-copy hit: write the frame header async, then stream the
            // block file's fd straight into the socket with sendfile(2) on
            // the blocking pool. The header's advertised length equals the
            // handle length, so a short read can never desync the client.
            let len = handle.len;
            let mut hdr = data::response_header_ok(h.request_id, len as u32);
            hdr[2] = response_version;
            stream.write_all(&hdr).await?;
            stream.flush().await?;
            match sendfile_payload(stream, handle).await {
                Ok(returned) => {
                    stream = returned;
                    talon_telemetry::record("talon.response.bytes", len);
                    observability
                        .metrics()
                        .record_request_success(len, request_started.elapsed());
                }
                Err(error) => {
                    // The header is already on the wire, so we cannot send an
                    // error frame; the connection is desynced. Drop it.
                    observability
                        .metrics()
                        .record_request_error(request_started.elapsed());
                    return Err(error);
                }
            }
        }
        Ok(ServeOutcome::SendfileMany(handles)) => {
            // Cross-page zero-copy: one `sendfile` per page file, all on
            // the blocking pool. The advertised length is the sum of the
            // segments, so a short send can never desync the client
            // silently — it surfaces as an error and drops the connection.
            let len: u64 = handles.iter().map(|h| h.len).sum();
            let mut hdr = data::response_header_ok(h.request_id, len as u32);
            hdr[2] = response_version;
            stream.write_all(&hdr).await?;
            stream.flush().await?;
            match sendfile_many_payload(stream, handles).await {
                Ok(returned) => {
                    stream = returned;
                    talon_telemetry::record("talon.response.bytes", len);
                    observability
                        .metrics()
                        .record_request_success(len, request_started.elapsed());
                }
                Err(error) => {
                    observability
                        .metrics()
                        .record_request_error(request_started.elapsed());
                    return Err(error);
                }
            }
        }
        Ok(ServeOutcome::Bytes(bytes)) => {
            let mut hdr = data::response_header_ok(h.request_id, bytes.len() as u32);
            hdr[2] = response_version;
            stream.write_all(&hdr).await?;
            stream.write_all(&bytes).await?;
            stream.flush().await?;
            talon_telemetry::record("talon.response.bytes", bytes.len() as u64);
            observability
                .metrics()
                .record_request_success(bytes.len() as u64, request_started.elapsed());
        }
        Err(e) => {
            let code = classify(&e);
            tracing::warn!(
                req = %RequestId(h.request_id),
                operation = ?h.msg_type,
                error_code = ?code,
                offset = req.offset,
                len = req.len,
                reason = %runtime_failure_reason(&e, code),
                "serving range failed"
            );
            let mut err = encode_runtime_error(h.request_id, &e);
            err[2] = response_version;
            talon_telemetry::outcome("error");
            stream.write_all(&err).await?;
            stream.flush().await?;
            observability
                .metrics()
                .record_request_error(request_started.elapsed());
        }
    }
    Ok(Some(stream))
}

async fn handle_cached_block_admission(
    stream: &mut TcpStream,
    header: &FrameHeader,
    payload: &[u8],
    worker: &Arc<WorkerRuntime>,
    observability: &Arc<WorkerObservability>,
    request_started: Instant,
) -> anyhow::Result<bool> {
    let response_version = header.version;
    let mut full = Vec::with_capacity(HEADER_LEN + payload.len());
    full.extend_from_slice(&header.encode());
    full.extend_from_slice(payload);
    let (h, req) = match data::decode_cached_block_put_header(&full) {
        Ok(value) => value,
        Err(error) => {
            let mut reply = encode_data_failure(
                header,
                DataErrorCode::InvalidRequest,
                "invalid cache admission request encoding",
                format!("bad cache admission: {error}"),
            );
            reply[2] = response_version;
            if talon_transport::Flags(u16::from_be_bytes([reply[4], reply[5]]))
                .contains(talon_transport::Flags::ERROR)
            {
                talon_telemetry::outcome("error");
            }
            stream.write_all(&reply).await?;
            stream.flush().await?;
            observability
                .metrics()
                .record_request_error(request_started.elapsed());
            return Ok(false);
        }
    };
    if !observability.is_ready() {
        let mut reply = encode_data_failure(
            &h,
            DataErrorCode::Unavailable,
            "worker is not ready",
            "worker is not ready",
        );
        reply[2] = response_version;
        if talon_transport::Flags(u16::from_be_bytes([reply[4], reply[5]]))
            .contains(talon_transport::Flags::ERROR)
        {
            talon_telemetry::outcome("error");
        }
        stream.write_all(&reply).await?;
        stream.flush().await?;
        observability
            .metrics()
            .record_request_error(request_started.elapsed());
        return Ok(false);
    }
    if let Err(error) = worker.validate_cached_block_admission(&req) {
        let mut reply = encode_data_failure(
            &h,
            DataErrorCode::InvalidRequest,
            "invalid cache admission parameters",
            error.to_string(),
        );
        reply[2] = response_version;
        if talon_transport::Flags(u16::from_be_bytes([reply[4], reply[5]]))
            .contains(talon_transport::Flags::ERROR)
        {
            talon_telemetry::outcome("error");
        }
        stream.write_all(&reply).await?;
        stream.flush().await?;
        observability
            .metrics()
            .record_request_error(request_started.elapsed());
        return Ok(false);
    }

    let body_len = usize::try_from(req.body_len)
        .map_err(|_| anyhow::anyhow!("cache admission body length is not representable"))?;
    let mut body = vec![0_u8; body_len];
    stream.read_exact(&mut body).await?;
    match worker
        .admit_cached_block(&req, bytes::Bytes::from(body))
        .await
    {
        Ok(()) => {
            let mut reply = data::response_header_ok(h.request_id, 0);
            reply[2] = response_version;
            stream.write_all(&reply).await?;
            stream.flush().await?;
            observability
                .metrics()
                .record_request_success(req.body_len, request_started.elapsed());
        }
        Err(error) => {
            let code = classify(&error);
            log_request_failure(&h, code, &runtime_failure_reason(&error, code));
            let mut reply = encode_runtime_error(h.request_id, &error);
            reply[2] = response_version;
            stream.write_all(&reply).await?;
            stream.flush().await?;
            observability
                .metrics()
                .record_request_error(request_started.elapsed());
        }
    }
    Ok(true)
}

async fn handle_cached_range(
    stream: &mut TcpStream,
    header: &FrameHeader,
    payload: &[u8],
    worker: &WorkerRuntime,
    observability: &WorkerObservability,
    request_started: Instant,
) -> std::io::Result<()> {
    let response_version = header.version;
    let (decoded, request, namespace) = match decode_cached_range_with_namespace(header, payload) {
        Ok(value) => value,
        Err(error) => {
            let mut reply = encode_data_failure(
                header,
                DataErrorCode::InvalidRequest,
                "invalid cache-only request encoding",
                format!("bad cache-only request: {error}"),
            );
            reply[2] = response_version;
            if talon_transport::Flags(u16::from_be_bytes([reply[4], reply[5]]))
                .contains(talon_transport::Flags::ERROR)
            {
                talon_telemetry::outcome("error");
            }
            stream.write_all(&reply).await?;
            stream.flush().await?;
            observability
                .metrics()
                .record_request_error(request_started.elapsed());
            return Ok(());
        }
    };
    if let Err(error) = namespace.validate() {
        let mut reply = encode_data_failure(
            &decoded,
            DataErrorCode::InvalidRequest,
            "invalid namespace",
            format!("invalid namespace: {error}"),
        );
        reply[2] = response_version;
        if talon_transport::Flags(u16::from_be_bytes([reply[4], reply[5]]))
            .contains(talon_transport::Flags::ERROR)
        {
            talon_telemetry::outcome("error");
        }
        stream.write_all(&reply).await?;
        stream.flush().await?;
        observability
            .metrics()
            .record_request_error(request_started.elapsed());
        return Ok(());
    }
    if !observability.is_ready() {
        let mut reply = encode_data_failure(
            &decoded,
            DataErrorCode::Unavailable,
            "worker is not ready",
            "worker is not ready",
        );
        reply[2] = response_version;
        if talon_transport::Flags(u16::from_be_bytes([reply[4], reply[5]]))
            .contains(talon_transport::Flags::ERROR)
        {
            talon_telemetry::outcome("error");
        }
        stream.write_all(&reply).await?;
        stream.flush().await?;
        observability
            .metrics()
            .record_request_error(request_started.elapsed());
        return Ok(());
    }
    if request.offset.checked_add(request.len).is_none() {
        let mut reply = encode_data_failure(
            &decoded,
            DataErrorCode::InvalidRequest,
            "range offset+len overflows u64",
            "range offset+len overflows u64",
        );
        reply[2] = response_version;
        if talon_transport::Flags(u16::from_be_bytes([reply[4], reply[5]]))
            .contains(talon_transport::Flags::ERROR)
        {
            talon_telemetry::outcome("error");
        }
        stream.write_all(&reply).await?;
        stream.flush().await?;
        observability
            .metrics()
            .record_request_error(request_started.elapsed());
        return Ok(());
    }
    // Meter the cache-only read too, so a resident-version read cannot escape
    // the namespace's read_iops / read_throughput limits (a plain GetCachedRange
    // without namespace metadata is charged to the default namespace).
    if let Err(throttled) = worker.rate_limiter().admit(worker.namespace(), request.len) {
        let reason = format!(
            "namespace rate limit exceeded on {}; retry after {} ms",
            throttled.metric.label(),
            throttled.retry_after.as_millis()
        );
        let mut reply = encode_data_failure(
            &decoded,
            DataErrorCode::RateLimited,
            &reason,
            reason.as_str(),
        );
        reply[2] = response_version;
        if talon_transport::Flags(u16::from_be_bytes([reply[4], reply[5]]))
            .contains(talon_transport::Flags::ERROR)
        {
            talon_telemetry::outcome("error");
        }
        stream.write_all(&reply).await?;
        stream.flush().await?;
        observability
            .metrics()
            .record_rate_limited(throttled.metric);
        return Ok(());
    }
    match worker.serve_cached(&request).await {
        Ok(bytes) => {
            let mut reply = data::response_header_ok(decoded.request_id, bytes.len() as u32);
            reply[2] = response_version;
            if talon_transport::Flags(u16::from_be_bytes([reply[4], reply[5]]))
                .contains(talon_transport::Flags::ERROR)
            {
                talon_telemetry::outcome("error");
            }
            stream.write_all(&reply).await?;
            stream.write_all(&bytes).await?;
            stream.flush().await?;
            talon_telemetry::record("talon.response.bytes", bytes.len() as u64);
            observability
                .metrics()
                .record_request_success(bytes.len() as u64, request_started.elapsed());
        }
        Err(error) => {
            let code = classify(&error);
            log_request_failure(&decoded, code, &runtime_failure_reason(&error, code));
            let mut reply = encode_runtime_error(decoded.request_id, &error);
            reply[2] = response_version;
            if talon_transport::Flags(u16::from_be_bytes([reply[4], reply[5]]))
                .contains(talon_transport::Flags::ERROR)
            {
                talon_telemetry::outcome("error");
            }
            stream.write_all(&reply).await?;
            stream.flush().await?;
            observability
                .metrics()
                .record_request_error(request_started.elapsed());
        }
    }
    Ok(())
}

/// Handle a `Control` frame on the data plane.
///
/// Serves metadata requests and version-pinned block prewarm. Only workers
/// hold backend credentials; load acknowledgements follow cache completion.
/// Unsupported messages receive an explicit rejection.
async fn handle_control_frame(
    stream: &mut TcpStream,
    header: &FrameHeader,
    payload: &[u8],
    worker: &Arc<WorkerRuntime>,
    observability: &Arc<WorkerObservability>,
    request_started: Instant,
) -> anyhow::Result<()> {
    let response_version = header.version;
    let mut full = Vec::with_capacity(HEADER_LEN + payload.len());
    full.extend_from_slice(&header.encode());
    full.extend_from_slice(payload);

    let (h, message) = match codec::decode_request(&full) {
        Ok(v) => v,
        Err(e) => {
            log_request_failure(
                header,
                DataErrorCode::InvalidRequest,
                "invalid control request encoding",
            );
            let mut reply = codec::encode(
                header.request_id,
                &ControlMessage::Ack {
                    ok: false,
                    detail: Some(format!("bad control message: {e}")),
                },
            )?;
            reply[2] = response_version;
            if talon_transport::Flags(u16::from_be_bytes([reply[4], reply[5]]))
                .contains(talon_transport::Flags::ERROR)
            {
                talon_telemetry::outcome("error");
            }
            stream.write_all(&reply).await?;
            stream.flush().await?;
            observability
                .metrics()
                .record_request_error(request_started.elapsed());
            return Ok(());
        }
    };

    let operation = control_operation(&message);
    let mut diagnostic = None;
    let reply = match message {
        ControlMessage::LoadBlock { block, len } => {
            if !observability.is_ready() {
                ControlMessage::Ack {
                    ok: false,
                    detail: Some("worker is not ready".into()),
                }
            } else {
                match worker.load_block(&block, len).await {
                    Ok(()) => ControlMessage::Ack { ok: true, detail: None },
                    Err(error) => {
                        diagnostic = failure_diagnostic(&error);
                        ControlMessage::Ack {
                            ok: false,
                            detail: Some(error.to_string()),
                        }
                    }
                }
            }
        }
        ControlMessage::BatchLoad { blocks } => {
            if !observability.is_ready() {
                ControlMessage::Ack {
                    ok: false,
                    detail: Some("worker is not ready".into()),
                }
            } else {
                match worker.batch_load_with_diagnostic(&blocks).await {
                    Ok((failures, first_diagnostic)) => {
                        diagnostic = first_diagnostic;
                        ControlMessage::BatchLoadResult { failures }
                    }
                    Err(error) => ControlMessage::Ack {
                        ok: false,
                        detail: Some(error.to_string()),
                    },
                }
            }
        }
        ControlMessage::StatObject { object } => {
            if !observability.is_ready() {
                talon_transport::ControlMessage::ControlFailure {
                    code: talon_transport::DataErrorCode::Unavailable,
                    message: "worker is not ready".into(),
                }
            } else {
                match worker.stat_object(&object).await {
                    Ok(stat) => ControlMessage::ObjectStat {
                        size: stat.len,
                        version: stat.version.as_str().to_string(),
                    },
                    Err(error) => {
                        diagnostic = origin_diagnostic(&error).map(str::to_owned);
                        talon_transport::ControlMessage::ControlFailure {
                            code: crate::data_error::classify(&error),
                            message: error.to_string(),
                        }
                    }
                }
            }
        }
        ControlMessage::ListObjects { prefix } => {
            if !observability.is_ready() {
                talon_transport::ControlMessage::ControlFailure {
                    code: talon_transport::DataErrorCode::Unavailable,
                    message: "worker is not ready".into(),
                }
            } else {
                match worker.list_objects(&prefix).await {
                    Ok(entries) => ControlMessage::ObjectList {
                        entries: entries
                            .into_iter()
                            .map(|(path, size)| talon_transport::ObjectEntry { path, size })
                            .collect(),
                    },
                    Err(error) => {
                        diagnostic = origin_diagnostic(&error).map(str::to_owned);
                        talon_transport::ControlMessage::ControlFailure {
                            code: crate::data_error::classify(&error),
                            message: error.to_string(),
                        }
                    }
                }
            }
        }
        other => ControlMessage::Ack {
            ok: false,
            detail: Some(format!(
                "worker serves only StatObject/ListObjects/LoadBlock/BatchLoad on the data plane, got {other:?}"
            )),
        },
    };

    let is_error = log_control_failure(&h, operation, &reply, diagnostic.as_deref());
    let mut buf = codec::encode(h.request_id, &reply)?;
    buf[2] = response_version;
    stream.write_all(&buf).await?;
    stream.flush().await?;
    if is_error {
        talon_telemetry::outcome("error");
        observability
            .metrics()
            .record_request_error(request_started.elapsed());
    } else {
        observability
            .metrics()
            .record_request_success(0, request_started.elapsed());
    }
    Ok(())
}

/// Handle a `Put` frame: read the whole object body, write it through to the
/// backend, and cache it (#229).
///
/// The frame `payload` is the small bincode [`PutRequest`] header; the raw object
/// bytes (`body_len` of them) follow on the stream, so we read exactly that many
/// into memory (v1 objects are single-block) and hand them to
/// [`WorkerRuntime::write_object`], which PUTs to the origin then caches the
/// bytes. Replies OK with the committed version, or an `ERROR` frame.
async fn handle_put(
    stream: &mut TcpStream,
    header: &FrameHeader,
    payload: &[u8],
    worker: &Arc<WorkerRuntime>,
    observability: &Arc<WorkerObservability>,
    request_started: Instant,
) -> anyhow::Result<()> {
    let response_version = header.version;
    let mut full = Vec::with_capacity(HEADER_LEN + payload.len());
    full.extend_from_slice(&header.encode());
    full.extend_from_slice(payload);
    let (h, req) = match data::decode_put_header(&full) {
        Ok(v) => v,
        Err(e) => {
            let mut err = encode_legacy_failure(
                header,
                DataErrorCode::InvalidRequest,
                "invalid put request encoding",
                &format!("bad put: {e}"),
            );
            err[2] = response_version;
            talon_telemetry::outcome("error");
            stream.write_all(&err).await?;
            stream.flush().await?;
            observability
                .metrics()
                .record_request_error(request_started.elapsed());
            return Ok(());
        }
    };
    if !observability.is_ready() {
        let mut err = encode_legacy_failure(
            &h,
            DataErrorCode::Unavailable,
            "worker is not ready",
            "worker is not ready",
        );
        err[2] = response_version;
        talon_telemetry::outcome("error");
        stream.write_all(&err).await?;
        stream.flush().await?;
        observability
            .metrics()
            .record_request_error(request_started.elapsed());
        return Ok(());
    }
    let write_result = if req.body_len <= worker.max_inline_write_bytes() {
        let body_len = usize::try_from(req.body_len)
            .map_err(|_| anyhow::anyhow!("PUT body length is not representable"))?;
        let mut body = vec![0u8; body_len];
        stream.read_exact(&mut body).await?;
        worker
            .write_object(&req.object, bytes::Bytes::from(body))
            .await
    } else {
        let staged = worker.staging_file()?;
        let file = staged.reopen()?;
        let mut file = tokio::fs::File::from_std(file);
        let mut remaining = req.body_len;
        let mut buffer = vec![0u8; 8 * 1024 * 1024];
        while remaining > 0 {
            let count = remaining.min(buffer.len() as u64) as usize;
            stream.read_exact(&mut buffer[..count]).await?;
            if buffer[..count].iter().all(|byte| *byte == 0) {
                file.seek(std::io::SeekFrom::Current(count as i64)).await?;
            } else {
                file.write_all(&buffer[..count]).await?;
            }
            remaining -= count as u64;
        }
        file.set_len(req.body_len).await?;
        file.flush().await?;
        worker
            .write_object_file(&req.object, staged.path(), req.body_len)
            .await
    };
    match write_result {
        Ok(version) => {
            // Reply OK; the body carries the committed version so the client can
            // record read-after-write consistency.
            let vbytes = version.as_str().as_bytes();
            let mut hdr = data::response_header_ok(h.request_id, vbytes.len() as u32);
            hdr[2] = response_version;
            stream.write_all(&hdr).await?;
            stream.write_all(vbytes).await?;
            stream.flush().await?;
            observability
                .metrics()
                .record_request_success(req.body_len, request_started.elapsed());
        }
        Err(error) => {
            let code = classify(&error);
            let mut err = encode_legacy_failure(
                &h,
                code,
                &runtime_failure_reason(&error, code),
                &error.to_string(),
            );
            err[2] = response_version;
            talon_telemetry::outcome("error");
            stream.write_all(&err).await?;
            stream.flush().await?;
            observability
                .metrics()
                .record_request_error(request_started.elapsed());
        }
    }
    Ok(())
}

/// Handle a `Delete` frame: delete the object at the backend and evict locally.
async fn handle_delete(
    stream: &mut TcpStream,
    header: &FrameHeader,
    payload: &[u8],
    worker: &Arc<WorkerRuntime>,
    observability: &Arc<WorkerObservability>,
    request_started: Instant,
) -> anyhow::Result<()> {
    let response_version = header.version;
    let mut full = Vec::with_capacity(HEADER_LEN + payload.len());
    full.extend_from_slice(&header.encode());
    full.extend_from_slice(payload);
    let (h, req) = match data::decode_delete(&full) {
        Ok(v) => v,
        Err(e) => {
            let mut err = encode_legacy_failure(
                header,
                DataErrorCode::InvalidRequest,
                "invalid delete request encoding",
                &format!("bad delete: {e}"),
            );
            err[2] = response_version;
            talon_telemetry::outcome("error");
            stream.write_all(&err).await?;
            stream.flush().await?;
            observability
                .metrics()
                .record_request_error(request_started.elapsed());
            return Ok(());
        }
    };
    if !observability.is_ready() {
        let mut err = encode_legacy_failure(
            &h,
            DataErrorCode::Unavailable,
            "worker is not ready",
            "worker is not ready",
        );
        err[2] = response_version;
        talon_telemetry::outcome("error");
        stream.write_all(&err).await?;
        stream.flush().await?;
        observability
            .metrics()
            .record_request_error(request_started.elapsed());
        return Ok(());
    }
    match worker.delete_object(&req.object).await {
        Ok(()) => {
            let mut hdr = data::response_header_ok(h.request_id, 0);
            hdr[2] = response_version;
            stream.write_all(&hdr).await?;
            stream.flush().await?;
            observability
                .metrics()
                .record_request_success(0, request_started.elapsed());
        }
        Err(error) => {
            let code = classify(&error);
            let mut err = encode_legacy_failure(
                &h,
                code,
                &runtime_failure_reason(&error, code),
                &error.to_string(),
            );
            err[2] = response_version;
            talon_telemetry::outcome("error");
            stream.write_all(&err).await?;
            stream.flush().await?;
            observability
                .metrics()
                .record_request_error(request_started.elapsed());
        }
    }
    Ok(())
}

/// Stream a resident block's bytes to the client with `sendfile(2)`.
///
/// `sendfile` is blocking and Linux-specific, and the tokio [`TcpStream`] is
/// non-blocking (a blocking `sendfile` on it would spuriously `EAGAIN`). So we
/// take the stream out of tokio ([`into_std`]), put the socket in blocking mode,
/// run the chunked [`send_file_range`] loop on the blocking helper pool
/// ([`spawn_blocking`]) — never on the async reactor, per DESIGN.md — then
/// restore non-blocking mode and hand the stream back for the next request.
///
/// [`into_std`]: tokio::net::TcpStream::into_std
/// [`spawn_blocking`]: tokio::task::spawn_blocking
/// Send N page segments with one `sendfile` each, in order.
///
/// The cross-page analogue of [`sendfile_payload`]: pages of a paged block live
/// in separate files, so a spanning read is N contiguous runs rather than one.
/// N `sendfile` calls still keep the payload out of userspace.
async fn sendfile_many_payload(
    stream: TcpStream,
    handles: Vec<talon_core::BlockHandle>,
) -> anyhow::Result<TcpStream> {
    talon_telemetry::observe("talon.response.send", "internal", async {
        let expected: u64 = handles.iter().map(|h| h.len).sum();
        let std_stream = stream.into_std()?;
        std_stream.set_nonblocking(false)?;
        let (std_stream, result) = tokio::task::spawn_blocking(move || {
            let mut sent_total = 0u64;
            let mut res = Ok(());
            for h in &handles {
                if h.len == 0 {
                    continue;
                }
                match send_file_range(&std_stream, &h.fd, h.offset, h.len, DEFAULT_CHUNK) {
                    Ok(sent) => {
                        sent_total += sent;
                        if sent != h.len {
                            // EOF inside this segment. Stop rather than letting a
                            // later page slide into the gap and serve corrupt bytes.
                            break;
                        }
                    }
                    Err(e) => {
                        res = Err(e);
                        break;
                    }
                }
            }
            (std_stream, res.map(|()| sent_total))
        })
        .await?;
        // Restore non-blocking mode before any early return: tokio refuses to
        // register a blocking fd, so bailing first would poison the socket.
        std_stream.set_nonblocking(true)?;
        let sent = result?;
        if sent != expected {
            anyhow::bail!(
                "sendfile short read: sent {sent} of {expected} bytes; page file truncated"
            );
        }
        Ok(TcpStream::from_std(std_stream)?)
    })
    .await
}

async fn sendfile_payload(
    stream: TcpStream,
    handle: talon_core::BlockHandle,
) -> anyhow::Result<TcpStream> {
    talon_telemetry::observe("talon.response.send", "internal", async {
        let std_stream = stream.into_std()?;
        std_stream.set_nonblocking(false)?;
        let (std_stream, result) = tokio::task::spawn_blocking(move || {
            let res = send_file_range(
                &std_stream,
                &handle.fd,
                handle.offset,
                handle.len,
                DEFAULT_CHUNK,
            );
            (std_stream, res)
        })
        .await?;
        let sent = result?;
        if sent != handle.len {
            // sendfile hit EOF before the advertised length: the block file is
            // shorter than the index claimed. The header already promised `len`
            // bytes, so the connection is desynced — surface an error to drop it.
            anyhow::bail!(
                "sendfile short read: sent {sent} of {} bytes; block file truncated",
                handle.len
            );
        }
        std_stream.set_nonblocking(true)?;
        Ok(TcpStream::from_std(std_stream)?)
    })
    .await
}

/// Read one framed control message (header + payload). `Ok(None)` on clean EOF.
pub async fn read_control<S>(stream: &mut S) -> anyhow::Result<Option<ControlMessage>>
where
    S: AsyncRead + Unpin,
{
    let mut header_buf = [0u8; HEADER_LEN];
    match stream.read_exact(&mut header_buf).await {
        Ok(_) => {}
        Err(e) if e.kind() == std::io::ErrorKind::UnexpectedEof => return Ok(None),
        Err(e) => return Err(e.into()),
    }
    let header = FrameHeader::decode(&header_buf)?;
    let mut payload = vec![0u8; header.length as usize];
    stream.read_exact(&mut payload).await?;
    let mut full = Vec::with_capacity(HEADER_LEN + payload.len());
    full.extend_from_slice(&header_buf);
    full.extend_from_slice(&payload);
    let (_h, msg) = codec::decode_request(&full)?;
    Ok(Some(msg))
}
