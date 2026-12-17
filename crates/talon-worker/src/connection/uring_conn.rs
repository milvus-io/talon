//! Data-plane connection handling on an io_uring ring (#285).
//!
//! This is the completion-based counterpart to the Tokio `handle_conn` in
//! `main.rs`. It serves the identical protocol — same frames, same limits, same
//! error semantics — over monoio's owned-buffer I/O.
//!
//! # Ring-owned zero-copy sends
//!
//! Resident ranges travel file → pipe → socket without a user-space send pool.
//! The connection's ring submits file reads with IORING_OP_SPLICE, then drains
//! the ready pipe with nonblocking splice(2). EAGAIN waits on ring writability.
//! Linux may dispatch the file operation to kernel io-wq. Each connection owns
//! a lazily created pipe pair, drained before reuse; explicit file offsets
//! allow concurrent requests to share immutable cache descriptors.
//!
//! # What is preserved exactly
//!
//! - per-message-type payload caps enforced *before* allocation, and read
//!   timeouts (#111) — via [`talon_transport::uring::read_frame`];
//! - `GetRange`/`GetCachedRange`/`AdmitCachedBlock`/`Put`/`Delete` dispatch,
//!   with any other type rejected before per-request work is done;
//! - readiness gating, so an unready worker returns an error frame rather than
//!   serving;
//! - the desync rule: once a response header promising `len` bytes is on the
//!   wire, a short transfer cannot be reported as an error frame, so the
//!   connection is dropped instead.
//!
//! # A Tokio context is still required on the ring thread
//!
//! Native origin mode keeps LOAD scheduling, HTTP/TLS, writes and index
//! publication on this connection's ring. The ring server installs a
//! `talon_uring::LocalRing` scope and drains its detached mutations at shutdown.
//! Tokio context is still needed for DNS, first-time namespace initialization,
//! maintenance/eviction, streamed uploads and the portable origin mode. Entering
//! a Tokio handle does not move a Monoio future onto Tokio's scheduler.

use std::io::{Seek, Write};
use std::sync::Arc;
use std::time::Instant;

use monoio::net::TcpStream;
use talon_core::{BlockHandle, NamespaceId, RequestId, Version};
use talon_transport::data;
use talon_transport::frame::{FrameHeader, MsgType, HEADER_LEN};
use talon_transport::uring::{write_all, write_all_buf, BufferedFrameReader};
use talon_transport::DataErrorCode;

use crate::admin::observability::WorkerObservability;
use crate::runtime::{ServeOutcome, Worker, WorkerRuntime};
use crate::store::data_error::{
    classify, control_operation, encode_data_failure, encode_legacy_failure, encode_runtime_error,
    failure_diagnostic, log_control_failure, log_request_failure, origin_diagnostic, range_error,
    runtime_failure_reason,
};
use monoio::io::splice::splice_file_to_pipe;
use monoio::net::unix::{new_pipe, Pipe};

/// Serve one accepted data-plane connection until EOF or a fatal error.
pub async fn handle_conn(
    mut stream: TcpStream,
    worker: Arc<Worker>,
    observability: Arc<WorkerObservability>,
) -> anyhow::Result<()> {
    let stopped = observability.shutdown().stopped();
    tokio::pin!(stopped);
    let _active_connection = observability.metrics().track_connection();
    // One buffered reader per connection. A client that pipelines costs a single
    // `recv` for the whole batch instead of two ring operations per request; a
    // client that does not is unaffected beyond a copy.
    let mut reader = BufferedFrameReader::new();
    let mut send_pipe = None;
    loop {
        let (header, payload) = match tokio::select! {
            biased;
            _ = &mut stopped => return Ok(()),
            frame = reader.next_frame(&mut stream, talon_transport::DEFAULT_READ_TIMEOUT) => frame,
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
        let request_started = Instant::now();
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
        operation.text("talon.runtime", "uring");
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
                    &mut reader,
                    &mut send_pipe,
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

#[allow(clippy::too_many_arguments)]
async fn handle_request(
    mut stream: TcpStream,
    header: &FrameHeader,
    payload: &[u8],
    worker: &Worker,
    observability: &Arc<WorkerObservability>,
    request_started: Instant,
    reader: &mut BufferedFrameReader,
    send_pipe: &mut Option<(Pipe, Pipe)>,
) -> anyhow::Result<Option<TcpStream>> {
    let response_version = header.version;
    if !observability.is_ready() {
        let reply = crate::store::data_error::encode_request_error(
            header,
            payload,
            talon_transport::DataPlaneError {
                code: DataErrorCode::Unavailable,
                message: "worker is not ready".into(),
            },
        )?;
        write_all(&mut stream, reply).await?;
        talon_telemetry::outcome("error");
        observability
            .metrics()
            .record_request_error(request_started.elapsed());
        // Bytes following a rejected write header belong to its body.
        return Ok(
            (!matches!(header.msg_type, MsgType::Put | MsgType::AdmitCachedBlock))
                .then_some(stream),
        );
    }
    let selected = match worker.for_request(header, payload).await {
        Ok(selected) => selected,
        Err(error) => {
            talon_telemetry::outcome("error");
            observability
                .metrics()
                .record_request_error(request_started.elapsed());
            let error = crate::store::data_error::encode_request_error(header, payload, error)?;
            write_all(&mut stream, error).await?;
            // Raw PUT bodies may follow; close instead of interpreting them as a frame.
            return Ok(None);
        }
    };
    let worker = &selected;

    match header.msg_type {
        MsgType::Put => {
            handle_put(
                &mut stream,
                reader,
                header,
                payload,
                worker,
                observability,
                request_started,
            )
            .await?;
            return Ok(Some(stream));
        }
        MsgType::AdmitCachedBlock => {
            if !handle_cached_block_admission(
                &mut stream,
                reader,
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
        MsgType::Delete => {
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
        // A Control frame on the data plane carries StatObject (#318):
        // clients already hold this connection, and only a worker has the
        // backend credentials to resolve a version.
        MsgType::Control => {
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
        MsgType::GetCachedRange | MsgType::GetCachedRangeNamespace => {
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
        MsgType::GetRange
        | MsgType::GetRangeNamespace
        | MsgType::GetVersionedRange
        | MsgType::GetVersionedRangeNamespace
        | MsgType::GetExactRange
        | MsgType::GetExactRangeNamespace => {}
        // A data listener serves only GetRange/Put/Delete; anything else is
        // rejected before any per-request work.
        _ => {
            let mut err = encode_data_failure(
                header,
                DataErrorCode::InvalidRequest,
                "unsupported data-plane operation",
                "worker only serves GetRange/Put/Delete/StatObject/ListObjects",
            );
            err[2] = response_version;
            talon_telemetry::outcome("error");
            write_all(&mut stream, err).await?;
            observability
                .metrics()
                .record_request_error(request_started.elapsed());
            return Ok(Some(stream));
        }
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
            write_all(&mut stream, err).await?;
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
        write_all(&mut stream, err).await?;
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
        write_all(&mut stream, err).await?;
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
        write_all(&mut stream, err).await?;
        observability
            .metrics()
            .record_request_error(request_started.elapsed());
        return Ok(Some(stream));
    }

    if let Err(throttled) = worker.admit_read(req.len) {
        let reason = format!(
            "namespace rate limit exceeded on {}; retry after {} ms",
            throttled.metric.label(),
            throttled.retry_after.as_millis()
        );
        let mut err = encode_data_failure(&h, DataErrorCode::RateLimited, &reason, reason.as_str());
        err[2] = response_version;
        talon_telemetry::outcome("error");
        write_all(&mut stream, err).await?;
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
            let len = handle.len;
            let mut hdr = data::response_header_ok(h.request_id, len as u32).to_vec();
            hdr[2] = response_version;
            match splice_payload(&mut stream, hdr, std::slice::from_ref(&handle), send_pipe).await {
                Ok(()) => observability
                    .metrics()
                    .record_request_success(len, request_started.elapsed()),
                Err(error) => {
                    // The header is already on the wire, so an error frame
                    // would be read as payload. The connection is desynced;
                    // drop it.
                    observability
                        .metrics()
                        .record_request_error(request_started.elapsed());
                    return Err(error);
                }
            }
        }
        Ok(ServeOutcome::SendfileMany(handles)) => {
            let len: u64 = handles.iter().map(|h| h.len).sum();
            let mut hdr = data::response_header_ok(h.request_id, len as u32).to_vec();
            hdr[2] = response_version;
            match splice_payload(&mut stream, hdr, &handles, send_pipe).await {
                Ok(()) => observability
                    .metrics()
                    .record_request_success(len, request_started.elapsed()),
                Err(error) => {
                    // Header already on the wire; the connection is desynced.
                    observability
                        .metrics()
                        .record_request_error(request_started.elapsed());
                    return Err(error);
                }
            }
        }
        Ok(ServeOutcome::Bytes(bytes)) => {
            let mut hdr = data::response_header_ok(h.request_id, bytes.len() as u32).to_vec();
            hdr[2] = response_version;
            write_all(&mut stream, hdr).await?;
            let n = bytes.len() as u64;
            // `bytes` is already refcounted and monoio can submit it
            // directly, so hand it to the ring rather than copying it into
            // a fresh Vec.
            write_all_buf(&mut stream, bytes).await?;
            observability
                .metrics()
                .record_request_success(n, request_started.elapsed());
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
            write_all(&mut stream, err).await?;
            observability
                .metrics()
                .record_request_error(request_started.elapsed());
        }
    }
    Ok(Some(stream))
}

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
    let buf = rejoin(header, payload);
    match header.msg_type {
        MsgType::GetRange => {
            let (frame, request) = data::decode_request(&buf)?;
            Ok((frame, request, None, NamespaceId::Unattributed))
        }
        MsgType::GetRangeNamespace => {
            let (frame, scoped) = data::decode_namespace_request(&buf)?;
            Ok((frame, scoped.request, None, scoped.namespace))
        }
        MsgType::GetVersionedRange | MsgType::GetExactRange => {
            let (frame, versioned) = if header.msg_type == MsgType::GetExactRange {
                data::decode_exact_request(&buf)?
            } else {
                data::decode_versioned_request(&buf)?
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
                data::decode_exact_namespace_request(&buf)?
            } else {
                data::decode_versioned_namespace_request(&buf)?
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
    let buf = rejoin(header, payload);
    if header.msg_type == MsgType::GetCachedRangeNamespace {
        let (frame, scoped) = data::decode_cached_namespace_request(&buf)?;
        Ok((frame, scoped.request, scoped.namespace))
    } else {
        let (frame, req) = data::decode_cached_request(&buf)?;
        Ok((frame, req, NamespaceId::Unattributed))
    }
}

async fn handle_cached_block_admission(
    stream: &mut TcpStream,
    reader: &mut BufferedFrameReader,
    header: &FrameHeader,
    payload: &[u8],
    worker: &Arc<WorkerRuntime>,
    observability: &Arc<WorkerObservability>,
    request_started: Instant,
) -> anyhow::Result<bool> {
    let response_version = header.version;
    let (h, req) = match data::decode_cached_block_put_header(&rejoin(header, payload)) {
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
            write_all(
                stream,
                talon_transport::envelope::response_version(reply, response_version),
            )
            .await?;
            observability
                .metrics()
                .record_request_error(request_started.elapsed());
            return Ok(false);
        }
    };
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
        write_all(stream, reply).await?;
        observability
            .metrics()
            .record_request_error(request_started.elapsed());
        return Ok(false);
    }

    let body_len = usize::try_from(req.body_len)
        .map_err(|_| anyhow::anyhow!("cache admission body length is not representable"))?;
    let body = reader
        .read_exact_bytes(stream, body_len, talon_transport::DEFAULT_READ_TIMEOUT)
        .await?;
    match worker
        .admit_cached_block(&req, bytes::Bytes::from(body))
        .await
    {
        Ok(()) => {
            let mut reply = data::response_header_ok(h.request_id, 0).to_vec();
            reply[2] = response_version;
            write_all(stream, reply).await?;
            observability
                .metrics()
                .record_request_success(req.body_len, request_started.elapsed());
        }
        Err(error) => {
            let code = classify(&error);
            log_request_failure(&h, code, &runtime_failure_reason(&error, code));
            let mut reply = encode_runtime_error(h.request_id, &error);
            reply[2] = response_version;
            write_all(stream, reply).await?;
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
            write_all(
                stream,
                talon_transport::envelope::response_version(reply, response_version),
            )
            .await?;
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
        write_all(stream, reply).await?;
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
        write_all(stream, reply).await?;
        observability
            .metrics()
            .record_request_error(request_started.elapsed());
        return Ok(());
    }
    // Meter the cache-only read too, so a resident-version read cannot escape
    // the namespace's read_iops / read_throughput limits (a plain GetCachedRange
    // without namespace metadata is charged to the default namespace).
    if let Err(throttled) = worker.admit_read(request.len) {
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
        write_all(stream, reply).await?;
        observability
            .metrics()
            .record_rate_limited(throttled.metric);
        return Ok(());
    }
    match worker.serve_cached(&request).await {
        Ok(bytes) => {
            let mut header = data::response_header_ok(decoded.request_id, bytes.len() as u32);
            header[2] = response_version;
            write_all(stream, header.to_vec()).await?;
            let len = bytes.len() as u64;
            write_all(stream, bytes.to_vec()).await?;
            talon_telemetry::record("talon.response.bytes", len);
            observability
                .metrics()
                .record_request_success(len, request_started.elapsed());
        }
        Err(error) => {
            let code = classify(&error);
            log_request_failure(&decoded, code, &runtime_failure_reason(&error, code));
            write_all(
                stream,
                talon_transport::envelope::response_version(
                    encode_runtime_error(decoded.request_id, &error),
                    response_version,
                ),
            )
            .await?;
            observability
                .metrics()
                .record_request_error(request_started.elapsed());
        }
    }
    Ok(())
}

/// Rebuild the contiguous `header || payload` buffer the `data` decoders expect.
fn rejoin(header: &FrameHeader, payload: &[u8]) -> Vec<u8> {
    let mut full = Vec::with_capacity(HEADER_LEN + payload.len());
    full.extend_from_slice(&header.encode());
    full.extend_from_slice(payload);
    full
}

/// Send a response through this connection's ring, retaining descriptors in
/// submitted operations through completion. On any error the caller closes
/// the connection (and pipe), because the advertised frame is incomplete.
async fn splice_payload(
    stream: &mut TcpStream,
    header: Vec<u8>,
    handles: &[BlockHandle],
    pipe: &mut Option<(Pipe, Pipe)>,
) -> anyhow::Result<()> {
    talon_telemetry::observe("talon.response.send", "internal", async {
        if pipe.is_none() {
            // SPLICE_F_NONBLOCK only covers the pipe. Linux splice_to_socket
            // derives MSG_DONTWAIT from the socket's O_NONBLOCK flag; without
            // it a slow peer could block the ring thread.
            use std::os::fd::AsRawFd;
            let fd = stream.as_raw_fd();
            // SAFETY: stream owns this live fd throughout both fcntl calls.
            let flags = unsafe { libc::fcntl(fd, libc::F_GETFL) };
            if flags < 0 || unsafe { libc::fcntl(fd, libc::F_SETFL, flags | libc::O_NONBLOCK) } < 0
            {
                return Err(std::io::Error::last_os_error().into());
            }
            *pipe = Some(new_pipe()?);
        }
        let (read_pipe, write_pipe) = pipe.as_mut().expect("initialized pipe");
        let mut header = Some(header);
        for handle in handles {
            let mut offset = handle.offset;
            let mut remaining = handle.len;
            while remaining > 0 {
                // The pipe may accept less than requested. Drain exactly that
                // completion before refilling, so neither leg waits on us.
                let fill = async {
                    loop {
                        match splice_file_to_pipe(
                            handle.fd.clone(),
                            offset,
                            write_pipe,
                            remaining.min(1 << 20) as u32,
                        )
                        .await
                        {
                            Err(e) if e.kind() == std::io::ErrorKind::Interrupted => continue,
                            result => break result.map_err(anyhow::Error::from),
                        }
                    }
                };
                let loaded = if let Some(header) = header.take() {
                    // Header send and the first file read are independent. Queue
                    // both before waiting; only drain the pipe after the header
                    // has completed, preserving wire order on this socket.
                    let (_, loaded) = futures::try_join!(send_splice_header(stream, header), fill)?;
                    loaded
                } else {
                    fill.await?
                };
                anyhow::ensure!(loaded != 0, "splice short read: cache file truncated");
                let mut pending = loaded;
                while pending > 0 {
                    match try_drain_pipe(read_pipe, stream, pending) {
                        Ok(0) => anyhow::bail!("splice write made no progress"),
                        Ok(sent) => pending -= sent,
                        Err(e) if e.kind() == std::io::ErrorKind::Interrupted => continue,
                        Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => {
                            stream.writable(false).await?;
                        }
                        Err(e) => return Err(e.into()),
                    }
                }
                offset = offset
                    .checked_add(u64::from(loaded))
                    .ok_or_else(|| anyhow::anyhow!("splice offset overflow"))?;
                remaining -= u64::from(loaded);
            }
        }
        if let Some(header) = header {
            // Empty payloads have no splice that could flush MSG_MORE.
            write_all(stream, header).await?;
        }
        Ok(())
    })
    .await
}

/// Only drain pages already read into this connection's private pipe.
/// Both pipe and socket use nonblocking semantics; EAGAIN is handled by the
/// ring's writable poll. Cached files must remain immutable while serving.
fn try_drain_pipe(pipe: &Pipe, socket: &TcpStream, len: u32) -> std::io::Result<u32> {
    use std::os::fd::AsRawFd;
    // SAFETY: both descriptors are borrowed and remain live for this syscall;
    // null offsets are required for a pipe and socket.
    let sent = unsafe {
        libc::splice(
            pipe.as_raw_fd(),
            std::ptr::null_mut(),
            socket.as_raw_fd(),
            std::ptr::null_mut(),
            len as usize,
            libc::SPLICE_F_MOVE | libc::SPLICE_F_NONBLOCK,
        )
    };
    if sent < 0 {
        Err(std::io::Error::last_os_error())
    } else {
        Ok(sent as u32)
    }
}

/// Coalesce the frame header with the following splice payload.
async fn send_splice_header(stream: &mut TcpStream, mut header: Vec<u8>) -> anyhow::Result<()> {
    use monoio::buf::IoBuf;
    let mut offset = 0;
    while offset < header.len() {
        let (sent, buffer) = stream.send_more(header.slice(offset..)).await?;
        anyhow::ensure!(sent > 0, "response header write made no progress");
        header = buffer.into_inner();
        offset += sent;
    }
    Ok(())
}

/// Handle a `Control` frame on the data plane.
///
/// Serves metadata and block prewarm. Mirrors the Tokio path's semantics
/// exactly — the two data planes must not diverge in what they answer, only in
/// how they move bytes.
async fn handle_control_frame(
    stream: &mut TcpStream,
    header: &FrameHeader,
    payload: &[u8],
    worker: &Arc<WorkerRuntime>,
    observability: &Arc<WorkerObservability>,
    request_started: Instant,
) -> anyhow::Result<()> {
    let response_version = header.version;
    let (schema, message, _) = match talon_transport::codec::decode_request_parts(header, payload) {
        Ok(v) => v,
        Err(e) => {
            let reply =
                crate::store::data_error::encode_invalid_control_request(header, payload, e)?;
            write_all(stream, reply).await?;
            observability
                .metrics()
                .record_request_error(request_started.elapsed());
            return Ok(());
        }
    };

    let operation = control_operation(&message);
    let mut diagnostic = None;
    let reply = match message {
        talon_transport::ControlMessage::LoadBlock { block, len } => {
                match worker.load_block(&block, len).await {
                    Ok(()) => talon_transport::ControlMessage::Ack { ok: true, detail: None },
                    Err(error) => {
                        diagnostic = failure_diagnostic(&error);
                        talon_transport::ControlMessage::Ack {
                            ok: false,
                            detail: Some(error.to_string()),
                        }
                    }
                }
        }
        talon_transport::ControlMessage::BatchLoad { blocks } => {
                match worker.batch_load_with_diagnostic(&blocks).await {
                    Ok((failures, first_diagnostic)) => {
                        diagnostic = first_diagnostic;
                        talon_transport::ControlMessage::BatchLoadResult { failures }
                    }
                    Err(error) => talon_transport::ControlMessage::Ack {
                        ok: false,
                        detail: Some(error.to_string()),
                    },
                }
        }
        talon_transport::ControlMessage::StatObject { object } => {
                match worker.stat_object(&object).await {
                    Ok(stat) => talon_transport::ControlMessage::ObjectStat {
                        size: stat.len,
                        version: stat.version.as_str().to_string(),
                    },
                    Err(error) => {
                        diagnostic = origin_diagnostic(&error).map(str::to_owned);
                        talon_transport::ControlMessage::ControlFailure {
                            code: crate::store::data_error::classify(&error),
                            message: error.to_string(),
                        }
                    }
                }
        }
        talon_transport::ControlMessage::ListObjects { prefix } => {
                match worker.list_objects(&prefix).await {
                    Ok(entries) => talon_transport::ControlMessage::ObjectList {
                        entries: entries
                            .into_iter()
                            .map(|(path, size)| talon_transport::ObjectEntry { path, size })
                            .collect(),
                    },
                    Err(error) => {
                        diagnostic = origin_diagnostic(&error).map(str::to_owned);
                        talon_transport::ControlMessage::ControlFailure {
                            code: crate::store::data_error::classify(&error),
                            message: error.to_string(),
                        }
                    }
                }
        }
        other => talon_transport::ControlMessage::Ack {
            ok: false,
            detail: Some(format!(
                "worker serves only StatObject/ListObjects/LoadBlock/BatchLoad on the data plane, got {other:?}"
            )),
        },
    };

    let is_error = log_control_failure(header, operation, &reply, diagnostic.as_deref());
    let buf = talon_transport::envelope::response_version(
        talon_transport::codec::encode_reply_for_schema(header.request_id, reply, schema)?,
        response_version,
    );
    write_all(stream, buf).await?;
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

/// Handle a `Put`: read the object body off the wire, write through to the
/// backend, cache it, and reply with the committed version.
async fn handle_put(
    stream: &mut TcpStream,
    reader: &mut BufferedFrameReader,
    header: &FrameHeader,
    payload: &[u8],
    worker: &Arc<WorkerRuntime>,
    observability: &Arc<WorkerObservability>,
    request_started: Instant,
) -> anyhow::Result<()> {
    let response_version = header.version;
    let (h, req) = match data::decode_put_header(&rejoin(header, payload)) {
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
            write_all(stream, err).await?;
            observability
                .metrics()
                .record_request_error(request_started.elapsed());
            return Ok(());
        }
    };

    // The body is unframed and follows the header directly, so it must be read
    // through `reader`: while batching, the reader may already hold some or all
    // of these bytes, and going to the socket would skip them and store a
    // corrupt object.
    let write_result = if req.body_len <= worker.max_inline_write_bytes() {
        let body_len = usize::try_from(req.body_len)
            .map_err(|_| anyhow::anyhow!("PUT body length is not representable"))?;
        let body = reader
            .read_exact_bytes(stream, body_len, talon_transport::DEFAULT_READ_TIMEOUT)
            .await?;
        worker
            .write_object(&req.object, bytes::Bytes::from(body))
            .await
    } else {
        let staged = worker.staging_file()?;
        let mut file = staged.reopen()?;
        let mut remaining = req.body_len;
        while remaining > 0 {
            let chunk_len = remaining.min(8 * 1024 * 1024) as usize;
            let chunk = reader
                .read_exact_bytes(stream, chunk_len, talon_transport::DEFAULT_READ_TIMEOUT)
                .await?;
            if chunk.iter().all(|byte| *byte == 0) {
                file.seek(std::io::SeekFrom::Current(chunk_len as i64))?;
            } else {
                file.write_all(&chunk)?;
            }
            remaining -= chunk_len as u64;
        }
        file.set_len(req.body_len)?;
        file.flush()?;
        worker
            .write_object_file(&req.object, staged.path(), req.body_len)
            .await
    };

    match write_result {
        Ok(version) => {
            let vbytes = version.as_str().as_bytes().to_vec();
            let mut hdr = data::response_header_ok(h.request_id, vbytes.len() as u32).to_vec();
            hdr[2] = response_version;
            write_all(stream, hdr).await?;
            write_all(stream, vbytes).await?;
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
            write_all(stream, err).await?;
            observability
                .metrics()
                .record_request_error(request_started.elapsed());
        }
    }
    Ok(())
}

/// Handle a `Delete`: delete at the backend and evict locally.
async fn handle_delete(
    stream: &mut TcpStream,
    header: &FrameHeader,
    payload: &[u8],
    worker: &Arc<WorkerRuntime>,
    observability: &Arc<WorkerObservability>,
    request_started: Instant,
) -> anyhow::Result<()> {
    let response_version = header.version;
    let (h, req) = match data::decode_delete(&rejoin(header, payload)) {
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
            write_all(stream, err).await?;
            observability
                .metrics()
                .record_request_error(request_started.elapsed());
            return Ok(());
        }
    };
    match worker.delete_object(&req.object).await {
        Ok(()) => {
            let mut hdr = data::response_header_ok(h.request_id, 0).to_vec();
            hdr[2] = response_version;
            write_all(stream, hdr).await?;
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
            write_all(stream, err).await?;
            observability
                .metrics()
                .record_request_error(request_started.elapsed());
        }
    }
    Ok(())
}

/// Adapts [`handle_conn`] to the ring runtime's [`crate::uring_serve::RingHandler`]
/// trait. Connection admission belongs to the server accept loop; this handler
/// owns only protocol state.
#[derive(Clone)]
pub struct RingConnHandler {
    worker: Arc<Worker>,
    observability: Arc<WorkerObservability>,
}

impl RingConnHandler {
    /// Build a protocol handler for an already-admitted connection.
    pub fn new(worker: Arc<Worker>, observability: Arc<WorkerObservability>) -> Self {
        Self {
            worker,
            observability,
        }
    }
}

impl crate::uring_serve::RingHandler for RingConnHandler {
    fn begin_shutdown(&self) {
        self.worker.default_runtime().stop_background_heads();
        self.observability.begin_shutdown();
    }
    fn listening(&self) {
        self.worker.default_runtime().start_background_heads();
        self.observability.readiness().set_store_ready(true);
    }

    async fn handle(&self, stream: TcpStream) -> anyhow::Result<()> {
        handle_conn(
            stream,
            Arc::clone(&self.worker),
            Arc::clone(&self.observability),
        )
        .await
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{BlockIndex, InFlightLoads, WholeBlockStore};
    use async_trait::async_trait;
    use bytes::Bytes;
    use monoio::io::{AsyncReadRentExt, AsyncWriteRentExt};
    use std::collections::HashMap;
    use std::sync::Mutex;
    use talon_core::{
        BackendStore, BlockId, NodeId, NodeInfo, NodeRole, ObjectId, ObjectStat, Result, Version,
    };
    use talon_transport::data::{
        encode_cached_block_put_header, encode_delete, encode_put_header, encode_request,
        encode_versioned_request, CachedBlockPutRequest, CachedRangeRequest, DeleteRequest,
        PutRequest, RangeRequest, VersionedRangeRequest,
    };
    use talon_transport::Flags;

    fn tmp_root(tag: &str) -> std::path::PathBuf {
        let n = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        std::env::temp_dir().join(format!("talon-uring-conn-{tag}-{}-{n}", std::process::id()))
    }

    /// Deterministic ramp bytes so a range's expected content is computable.
    struct RampBackend;

    #[async_trait]
    impl BackendStore for RampBackend {
        async fn fetch_range(&self, _o: &ObjectId, offset: u64, len: u64) -> Result<Bytes> {
            Ok(Bytes::from(
                (0..len)
                    .map(|i| ((offset + i) % 251) as u8)
                    .collect::<Vec<u8>>(),
            ))
        }
        async fn fetch_range_if_match(
            &self,
            object: &ObjectId,
            offset: u64,
            len: u64,
            if_match: Option<&Version>,
        ) -> Result<Bytes> {
            if let Some(expected) = if_match {
                if expected.as_str() != "v1" {
                    return Err(talon_core::Error::VersionMismatch {
                        expected: expected.0.clone(),
                        found: "v1".into(),
                    });
                }
            }
            self.fetch_range(object, offset, len).await
        }
        async fn head(&self, _o: &ObjectId) -> Result<ObjectStat> {
            Ok(ObjectStat {
                len: u64::MAX,
                version: Version::new("v1"),
            })
        }
    }

    /// Stores whole-object PUTs so a write-through can be read back.
    #[derive(Default)]
    struct StoringBackend {
        objects: Mutex<HashMap<String, Bytes>>,
        deleted: Mutex<Vec<String>>,
    }

    #[async_trait]
    impl BackendStore for StoringBackend {
        async fn fetch_range(&self, o: &ObjectId, offset: u64, len: u64) -> Result<Bytes> {
            let objs = self.objects.lock().unwrap();
            let full = objs
                .get(&o.to_path())
                .cloned()
                .unwrap_or_else(|| Bytes::from_static(b""));
            let start = (offset as usize).min(full.len());
            let end = (start + len as usize).min(full.len());
            Ok(full.slice(start..end))
        }
        async fn fetch_range_if_match(
            &self,
            object: &ObjectId,
            offset: u64,
            len: u64,
            if_match: Option<&Version>,
        ) -> Result<Bytes> {
            if let Some(expected) = if_match {
                if expected.as_str() != "v1" {
                    return Err(talon_core::Error::VersionMismatch {
                        expected: expected.0.clone(),
                        found: "v1".into(),
                    });
                }
            }
            self.fetch_range(object, offset, len).await
        }
        async fn head(&self, o: &ObjectId) -> Result<ObjectStat> {
            let objs = self.objects.lock().unwrap();
            let len = objs.get(&o.to_path()).map(|b| b.len()).unwrap_or(0) as u64;
            Ok(ObjectStat {
                len,
                version: Version::new("v1"),
            })
        }
        async fn put(&self, o: &ObjectId, body: Bytes) -> Result<Version> {
            self.objects.lock().unwrap().insert(o.to_path(), body);
            Ok(Version::new("v2"))
        }
        async fn delete(&self, o: &ObjectId) -> Result<()> {
            self.objects.lock().unwrap().remove(&o.to_path());
            self.deleted.lock().unwrap().push(o.to_path());
            Ok(())
        }
    }

    fn build(
        root: &std::path::Path,
        backend: Arc<dyn BackendStore>,
        block_size: u32,
    ) -> (Arc<WorkerRuntime>, Arc<WorkerObservability>) {
        build_runtime(root, backend, block_size, None)
    }

    fn build_runtime(
        root: &std::path::Path,
        backend: Arc<dyn BackendStore>,
        block_size: u32,
        paged: Option<crate::PagedBlockStore>,
    ) -> (Arc<WorkerRuntime>, Arc<WorkerObservability>) {
        let index = Arc::new(BlockIndex::new());
        let inflight = Arc::new(InFlightLoads::new());
        let node = NodeInfo {
            id: NodeId::new("w"),
            address: "127.0.0.1:7001".into(),
            role: NodeRole::Worker,
        };
        let obs = Arc::new(
            WorkerObservability::new(
                "c".into(),
                node,
                "127.0.0.1:8001".into(),
                1024,
                Arc::clone(&index),
                Arc::clone(&inflight),
            )
            .unwrap(),
        );
        obs.readiness().set_backend_ready(true);
        obs.readiness().set_store_ready(true);
        obs.readiness().set_control_registered(true);
        let worker = Arc::new(WorkerRuntime::new_with_l1(
            WholeBlockStore::open(root).unwrap(),
            paged,
            index,
            inflight,
            backend,
            block_size,
            0,
            0,
            0,
            obs.metrics().clone(),
        ));
        (worker, obs)
    }

    #[test]
    fn exact_range_decoder_preserves_the_operation_and_namespace() {
        let request = data::VersionedRangeRequest {
            request: RangeRequest {
                object: ObjectId::new(talon_core::Backend::S3, "b", "k"),
                offset: 19,
                len: 23,
            },
            version: Version::new("v1"),
            object_len: 100,
        };
        for scoped in [false, true] {
            let frame = if scoped {
                data::encode_exact_namespace_request(
                    7,
                    &data::NamespaceScopedVersionedRange {
                        namespace: NamespaceId::named("a"),
                        request: request.clone(),
                    },
                )
                .unwrap()
            } else {
                data::encode_exact_request(7, &request).unwrap()
            };
            let header = FrameHeader::decode(&frame).unwrap();
            let (decoded, range, pinned, namespace) =
                decode_range_with_namespace(&header, &frame[HEADER_LEN..]).unwrap();
            assert_eq!(decoded.msg_type, header.msg_type);
            assert_eq!(range, request.request);
            assert_eq!(pinned, Some((request.version.clone(), 100)));
            assert_eq!(
                namespace,
                if scoped {
                    NamespaceId::named("a")
                } else {
                    NamespaceId::Unattributed
                }
            );
        }
    }

    /// Drive `fut` on an io_uring ring with a Tokio context entered.
    ///
    /// `WorkerRuntime` reaches Tokio internally — `block_store` runs its
    /// filesystem I/O on `tokio::task::spawn_blocking` (#115), and parts of the
    /// miss path use Tokio timers and sync primitives. A bare monoio ring has
    /// no Tokio reactor, so those calls panic with "there is no reactor
    /// running". Entering a Tokio handle on the ring thread makes both
    /// available, which is what the production runtime does too.
    fn run<F: std::future::Future>(fut: F) -> F::Output {
        let tokio_rt = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .enable_all()
            .build()
            .expect("tokio runtime");
        let _guard = tokio_rt.enter();
        monoio::RuntimeBuilder::<monoio::IoUringDriver>::new()
            .with_iowq_max_workers(1, 1)
            .enable_timer()
            .build()
            .expect("io_uring runtime")
            .block_on(fut)
    }

    /// Read one framed response: header then exactly `length` body bytes.
    async fn read_response(c: &mut TcpStream) -> (FrameHeader, Vec<u8>) {
        let (r, hdr) = c.read_exact(vec![0u8; HEADER_LEN]).await;
        r.unwrap();
        let header = FrameHeader::decode(&hdr).unwrap();
        let body = if header.length > 0 {
            let (r, b) = c.read_exact(vec![0u8; header.length as usize]).await;
            r.unwrap();
            b
        } else {
            Vec::new()
        };
        (header, body)
    }

    async fn assert_idle_wait_excluded(
        addr: std::net::SocketAddr,
        obs: &WorkerObservability,
        served: impl std::future::Future<Output = ()>,
    ) {
        use std::time::Duration;

        let duration_sum = |count| {
            let metrics = obs.metrics().render();
            let expected = format!("talon_worker_request_duration_seconds_count {count}");
            assert!(metrics.lines().any(|line| line == expected));
            metrics
                .lines()
                .find_map(|line| line.strip_prefix("talon_worker_request_duration_seconds_sum "))
                .unwrap()
                .parse::<f64>()
                .unwrap()
        };
        let request = RangeRequest {
            object: ObjectId::new(talon_core::Backend::Azure, "c", "obj"),
            offset: 0,
            len: 4,
        };
        let mut client = TcpStream::connect(addr).await.unwrap();
        let mut round_trip = async |id| {
            let frame = encode_request(id, &request).unwrap();
            client.write_all(frame).await.0.unwrap();
            let (header, _) = read_response(&mut client).await;
            assert_eq!(header.request_id, id);
            assert!(!header.flags.contains(Flags::ERROR));
        };
        round_trip(1).await;
        // Tokio can still be finishing the write when the client reads it.
        monoio::time::timeout(Duration::from_secs(2), async {
            while !obs
                .metrics()
                .render()
                .contains("talon_worker_request_duration_seconds_count 1")
            {
                monoio::time::sleep(Duration::from_millis(1)).await;
            }
        })
        .await
        .unwrap();
        monoio::time::sleep(Duration::from_millis(50)).await;
        let first = duration_sum(1);

        // Bound server time by the entire second round trip, including EOF and
        // handler completion so the response write has been accounted for.
        let start = Instant::now();
        round_trip(2).await;
        drop(client);
        served.await;
        let elapsed = start.elapsed().as_secs_f64();
        let second = duration_sum(2) - first;
        assert!(second > 0.0 && second <= elapsed, "{second}s vs {elapsed}s");
    }

    #[test]
    fn tokio_conn_excludes_idle_wait() {
        let root = tempfile::tempdir().unwrap();
        run(async {
            let (runtime, obs) = build(root.path(), Arc::new(RampBackend), 16);
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let addr = listener.local_addr().unwrap();
            let server_obs = obs.clone();
            let task = tokio::spawn(async move {
                let (stream, _) = listener.accept().await.unwrap();
                crate::tokio_conn::handle_conn(stream, Worker::standalone(runtime), server_obs)
                    .await
                    .unwrap();
            });
            assert_idle_wait_excluded(addr, &obs, async { task.await.unwrap() }).await;
        });
    }

    #[test]
    fn uring_conn_excludes_idle_wait() {
        let root = tempfile::tempdir().unwrap();
        run(async {
            let (runtime, obs) = build(root.path(), Arc::new(RampBackend), 16);
            let listener = monoio::net::TcpListener::bind("127.0.0.1:0").unwrap();
            let addr = listener.local_addr().unwrap();
            let server_obs = obs.clone();
            let task = monoio::spawn(async move {
                let (stream, _) = listener.accept().await.unwrap();
                handle_conn(stream, Worker::standalone(runtime), server_obs)
                    .await
                    .unwrap();
            });
            assert_idle_wait_excluded(addr, &obs, task).await;
        });
    }

    #[test]
    fn tokio_and_uring_control_replies_echo_each_schema() {
        use talon_transport::codec::{self, ControlMessage};

        let root = tempfile::tempdir().unwrap();
        run(async {
            let (runtime, obs) = build(root.path(), Arc::new(RampBackend), 16);
            let worker = Worker::standalone(runtime);
            let tokio_listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let tokio_addr = tokio_listener.local_addr().unwrap();
            let tokio_worker = Arc::clone(&worker);
            let tokio_obs = Arc::clone(&obs);
            let tokio_task = tokio::spawn(async move {
                let (stream, _) = tokio_listener.accept().await.unwrap();
                super::super::tokio_conn::handle_conn(stream, tokio_worker, tokio_obs)
                    .await
                    .unwrap();
            });

            let uring_listener = monoio::net::TcpListener::bind("127.0.0.1:0").unwrap();
            let uring_addr = uring_listener.local_addr().unwrap();
            let uring_task = monoio::spawn(async move {
                let (stream, _) = uring_listener.accept().await.unwrap();
                handle_conn(stream, worker, obs).await.unwrap();
            });

            let stat = ControlMessage::StatObject {
                object: ObjectId::new(talon_core::Backend::Azure, "c", "obj"),
            };
            for addr in [tokio_addr, uring_addr] {
                let mut client = TcpStream::connect(addr).await.unwrap();
                for (id, schema) in [(1, 6), (2, 7)] {
                    let mut request = codec::encode_for_schema(id, &stat, schema).unwrap();
                    talon_transport::envelope::encode_namespace(
                        &mut request,
                        &NamespaceId::default(),
                    )
                    .unwrap();
                    client.write_all(request).await.0.unwrap();
                    let (header, payload) = read_response(&mut client).await;
                    assert_eq!((header.request_id, header.version), (id, 3));
                    assert_eq!(
                        codec::decode_reply_parts(&header, &payload, schema).unwrap(),
                        ControlMessage::ObjectStat {
                            size: u64::MAX,
                            version: "v1".into()
                        }
                    );
                }
            }
            tokio_task.await.unwrap();
            uring_task.await;
        });
    }

    fn splice_test_file(len: usize) -> Arc<std::os::fd::OwnedFd> {
        let mut file = tempfile::tempfile().unwrap();
        let body: Vec<u8> = (0..len).map(|i| (i % 251) as u8).collect();
        file.write_all(&body).unwrap();
        file.seek(std::io::SeekFrom::Start(17)).unwrap();
        Arc::new(file.into())
    }

    #[test]
    fn splice_shared_fd_offsets_and_reused_pipe_are_byte_exact() {
        use std::os::fd::AsRawFd;
        let file = splice_test_file(2 << 20);
        run(async {
            let listener = monoio::net::TcpListener::bind("127.0.0.1:0").unwrap();
            let addr = listener.local_addr().unwrap();
            let shared = file.clone();
            let server = monoio::spawn(async move {
                let mut tasks = Vec::new();
                for client in 0..4 {
                    let (mut stream, _) = listener.accept().await.unwrap();
                    let fd = shared.clone();
                    tasks.push(monoio::spawn(async move {
                        let mut pipe = None;
                        for round in 0..8 {
                            let offset = 31 + client * 997 + round * 8191;
                            let handles = [
                                BlockHandle {
                                    fd: fd.clone(),
                                    offset: 0,
                                    len: 0,
                                },
                                BlockHandle {
                                    fd: fd.clone(),
                                    offset,
                                    len: 131_111,
                                },
                                BlockHandle {
                                    fd: fd.clone(),
                                    offset: offset + 199_999,
                                    len: 70_003,
                                },
                            ];
                            let header = offset.to_le_bytes().to_vec();
                            splice_payload(&mut stream, header, &handles, &mut pipe)
                                .await
                                .unwrap();
                        }
                        splice_payload(&mut stream, vec![7; 8], &[], &mut pipe)
                            .await
                            .unwrap();
                    }));
                }
                for task in tasks {
                    task.await;
                }
            });
            let mut clients = Vec::new();
            // Connect sequentially, then read concurrently so accepted order is known.
            for _ in 0..4 {
                clients.push(TcpStream::connect(addr).await.unwrap());
            }
            let readers = clients.into_iter().map(|mut client| async move {
                for _ in 0..8 {
                    let (result, header) = client.read_exact(vec![0; 8]).await;
                    result.unwrap();
                    let offset = u64::from_le_bytes(header.try_into().unwrap());
                    let (result, body) = client.read_exact(vec![0; 201_114]).await;
                    result.unwrap();
                    let expected: Vec<_> = (offset..offset + 131_111)
                        .chain(offset + 199_999..offset + 270_002)
                        .map(|i| (i % 251) as u8)
                        .collect();
                    assert_eq!(body, expected);
                }
                let (result, empty_header) = client.read_exact(vec![0; 8]).await;
                result.unwrap();
                assert_eq!(empty_header, vec![7; 8]);
            });
            futures::future::join_all(readers).await;
            server.await;
        });
        // SAFETY: the test owns a live descriptor; SEEK_CUR only reads its position.
        assert_eq!(
            unsafe { libc::lseek(file.as_raw_fd(), 0, libc::SEEK_CUR) },
            17
        );
        assert_eq!(Arc::strong_count(&file), 1);
    }

    #[test]
    fn splice_eof_and_peer_disconnect_fail_without_a_helper_pool() {
        run(async {
            for truncated in [true, false] {
                let listener = monoio::net::TcpListener::bind("127.0.0.1:0").unwrap();
                let addr = listener.local_addr().unwrap();
                let file = splice_test_file(if truncated { 4 } else { 4 << 20 });
                let task = monoio::spawn(async move {
                    let (mut stream, _) = listener.accept().await.unwrap();
                    let handle = BlockHandle {
                        fd: file,
                        offset: 0,
                        len: 8 << 20,
                    };
                    let mut pipe = None;
                    assert!(splice_payload(&mut stream, vec![1], &[handle], &mut pipe)
                        .await
                        .is_err());
                });
                let mut client = TcpStream::connect(addr).await.unwrap();
                let (r, _) = client.read_exact(vec![0; 1]).await;
                r.unwrap();
                if truncated {
                    let (r, _) = client.read_exact(vec![0; 4]).await;
                    r.unwrap();
                }
                drop(client);
                monoio::time::timeout(std::time::Duration::from_secs(3), task)
                    .await
                    .unwrap();
            }
        });
    }

    #[test]
    fn cancelled_file_splice_retains_fd_until_the_ring_reaps_completion() {
        let file = splice_test_file(2 << 20);
        run(async {
            let (read_pipe, mut write_pipe) = new_pipe().unwrap();
            let loaded = splice_file_to_pipe(file.clone(), 0, &mut write_pipe, 1 << 20)
                .await
                .unwrap();
            assert!(loaded > 0);
            // A full pipe with no consumer keeps the second operation pending.
            let mut pending = Box::pin(splice_file_to_pipe(
                file.clone(),
                0,
                &mut write_pipe,
                1 << 20,
            ));
            assert!(futures::poll!(&mut pending).is_pending());
            drop(pending);
            // Cancellation has been queued, but no CQE has been consumed yet.
            assert_eq!(Arc::strong_count(&file), 2);
            drop(read_pipe);
            drop(write_pipe);
            for _ in 0..100 {
                if Arc::strong_count(&file) == 1 {
                    break;
                }
                monoio::time::sleep(std::time::Duration::from_millis(10)).await;
            }
            assert_eq!(Arc::strong_count(&file), 1);
        });
    }

    #[test]
    fn cancelling_a_backpressured_splice_releases_its_descriptors() {
        use std::os::fd::AsRawFd;
        let file = splice_test_file(8 << 20);
        run(async {
            let listener = monoio::net::TcpListener::bind("127.0.0.1:0").unwrap();
            let addr = listener.local_addr().unwrap();
            let fd = file.clone();
            let task = monoio::spawn(async move {
                let (mut stream, _) = listener.accept().await.unwrap();
                let size: libc::c_int = 4096;
                // SAFETY: valid socket and correctly sized integer option.
                assert_eq!(
                    unsafe {
                        libc::setsockopt(
                            stream.as_raw_fd(),
                            libc::SOL_SOCKET,
                            libc::SO_SNDBUF,
                            (&size as *const libc::c_int).cast(),
                            std::mem::size_of_val(&size) as libc::socklen_t,
                        )
                    },
                    0
                );
                let handle = BlockHandle {
                    fd,
                    offset: 0,
                    len: 8 << 20,
                };
                let mut pipe = None;
                // The timeout can fire only if this ring remains schedulable
                // while the peer deliberately does not consume the payload.
                let result = monoio::time::timeout(
                    std::time::Duration::from_millis(50),
                    splice_payload(&mut stream, vec![1], &[handle], &mut pipe),
                )
                .await;
                assert!(result.is_err());
            });
            let mut client = TcpStream::connect(addr).await.unwrap();
            let (r, _) = client.read_exact(vec![0; 1]).await;
            r.unwrap();
            monoio::time::timeout(std::time::Duration::from_secs(3), task)
                .await
                .unwrap();
            drop(client);
            // Drive cancellation CQEs before checking that operation ownership
            // has been released. Closing the connection never reuses its pipe.
            for _ in 0..100 {
                if Arc::strong_count(&file) == 1 {
                    break;
                }
                monoio::time::sleep(std::time::Duration::from_millis(10)).await;
            }
            assert_eq!(Arc::strong_count(&file), 1);
        });
    }

    /// Slow readers must not monopolize a ring's finite io-wq budget.
    #[test]
    fn backpressured_peers_do_not_starve_another_splice() {
        use std::os::fd::AsRawFd;
        run(async {
            let listener = monoio::net::TcpListener::bind("127.0.0.1:0").unwrap();
            let addr = listener.local_addr().unwrap();
            let file = splice_test_file(8 << 20);
            let server = monoio::spawn(async move {
                let mut tasks = Vec::new();
                for index in 0..7 {
                    let (mut stream, _) = listener.accept().await.unwrap();
                    let fd = file.clone();
                    tasks.push(monoio::spawn(async move {
                        let size: libc::c_int = 4096;
                        // SAFETY: live socket and correctly sized integer option.
                        assert_eq!(
                            unsafe {
                                libc::setsockopt(
                                    stream.as_raw_fd(),
                                    libc::SOL_SOCKET,
                                    libc::SO_SNDBUF,
                                    (&size as *const libc::c_int).cast(),
                                    std::mem::size_of_val(&size) as libc::socklen_t,
                                )
                            },
                            0
                        );
                        let len = if index == 6 { 32768 } else { 8 << 20 };
                        let mut pipe = None;
                        let handle = BlockHandle { fd, offset: 0, len };
                        let result =
                            splice_payload(&mut stream, vec![1], &[handle], &mut pipe).await;
                        if index == 6 {
                            result.unwrap();
                        }
                    }));
                }
                for task in tasks {
                    task.await;
                }
            });
            let mut stalled = Vec::new();
            for _ in 0..6 {
                let mut peer = TcpStream::connect(addr).await.unwrap();
                let (result, _) = monoio::time::timeout(
                    std::time::Duration::from_secs(2),
                    peer.read_exact(vec![0; 1]),
                )
                .await
                .expect("a stalled reader monopolized the io-wq budget");
                result.unwrap();
                stalled.push(peer);
            }
            monoio::time::sleep(std::time::Duration::from_millis(100)).await;
            let mut fast = TcpStream::connect(addr).await.unwrap();
            let (result, bytes) = monoio::time::timeout(
                std::time::Duration::from_secs(2),
                fast.read_exact(vec![0; 32769]),
            )
            .await
            .expect("slow peers starved a ready peer with one io-wq worker per class");
            result.unwrap();
            assert_eq!(bytes[0], 1);
            assert!(bytes[1..]
                .iter()
                .enumerate()
                .all(|(i, value)| *value == (i % 251) as u8));
            drop(stalled);
            drop(fast);
            monoio::time::timeout(std::time::Duration::from_secs(3), server)
                .await
                .unwrap();
        });
    }

    /// The core guarantee: a miss (Bytes path) and a subsequent hit (sendfile
    /// path) return byte-identical ranges. This mirrors the Tokio test in
    /// main.rs assertion-for-assertion, so any divergence between the two data
    /// planes shows up here.
    #[test]
    fn serves_a_hit_via_sendfile_byte_exact() {
        let root = tmp_root("hit");
        run(async {
            let (worker, obs) = build(&root, Arc::new(RampBackend), 16);
            let l = monoio::net::TcpListener::bind("127.0.0.1:0").unwrap();
            let addr = l.local_addr().unwrap();
            monoio::spawn(async move {
                let (s, _) = l.accept().await.unwrap();
                let _ = handle_conn(s, Worker::standalone(worker), obs).await;
            });

            let obj = ObjectId::new(talon_core::Backend::Azure, "c", "obj");
            let req = RangeRequest {
                object: obj,
                offset: 3,
                len: 8,
            };
            let expected: Vec<u8> = (0..8u64).map(|i| ((3 + i) % 251) as u8).collect();
            let mut c = TcpStream::connect(addr).await.unwrap();

            // First is a miss (Bytes), second a resident hit (sendfile).
            for pass in 0..2 {
                let wire = if pass == 0 {
                    encode_request(0, &req).unwrap()
                } else {
                    encode_versioned_request(
                        0,
                        &VersionedRangeRequest {
                            request: req.clone(),
                            version: Version::new("v1"),
                            object_len: u64::MAX,
                        },
                    )
                    .unwrap()
                };
                let (r, _) = c.write_all(wire).await;
                r.unwrap();
                let (header, body) = read_response(&mut c).await;
                assert!(
                    !header.flags.contains(Flags::ERROR),
                    "pass {pass}: worker returned an error frame"
                );
                assert_eq!(body, expected, "pass {pass}: range bytes must match");
            }
        });
        std::fs::remove_dir_all(root).ok();
    }

    #[test]
    fn v2_miss_hit_and_v1_share_connection_without_changing_raw_response() {
        let root = tmp_root("v2");
        run(async {
            let (worker, obs) = build(&root, Arc::new(RampBackend), 16);
            let listener = monoio::net::TcpListener::bind("127.0.0.1:0").unwrap();
            let addr = listener.local_addr().unwrap();
            monoio::spawn(async move {
                let (stream, _) = listener.accept().await.unwrap();
                handle_conn(stream, Worker::standalone(worker), obs)
                    .await
                    .unwrap();
            });
            let req = RangeRequest {
                object: ObjectId::new(talon_core::Backend::Azure, "c", "v2"),
                offset: 3,
                len: 8,
            };
            let parent = talon_telemetry::TraceContext::from_w3c(
                "00-11111111111111111111111111111111-2222222222222222-01",
                None,
            )
            .unwrap();
            let mut client = TcpStream::connect(addr).await.unwrap();
            for version in [2, 2, 1] {
                let mut request = if version == 2 {
                    encode_versioned_request(
                        42,
                        &VersionedRangeRequest {
                            request: req.clone(),
                            version: Version::new("v1"),
                            object_len: u64::MAX,
                        },
                    )
                    .unwrap()
                } else {
                    encode_request(42, &req).unwrap()
                };
                if version == 2 {
                    talon_transport::envelope::encode(&mut request, Some(&parent), None).unwrap();
                }
                client.write_all(request).await.0.unwrap();
                let (header, body) = read_response(&mut client).await;
                assert_eq!(header.version, version);
                assert_eq!(header.request_id, 42);
                assert!(!header.flags.contains(Flags::ERROR));
                assert_eq!(body, (3..11).collect::<Vec<u8>>());
            }
        });
        std::fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn sized_paged_cold_read_needs_no_head() {
        struct NoHeadBackend;
        #[async_trait]
        impl BackendStore for NoHeadBackend {
            async fn head(&self, _: &ObjectId) -> Result<ObjectStat> {
                panic!("sized cold reads must not HEAD");
            }
            async fn fetch_range(&self, object: &ObjectId, offset: u64, len: u64) -> Result<Bytes> {
                RampBackend.fetch_range(object, offset, len).await
            }
            async fn fetch_range_if_match(
                &self,
                object: &ObjectId,
                offset: u64,
                len: u64,
                version: Option<&Version>,
            ) -> Result<Bytes> {
                assert_eq!(version, Some(&Version::new("v1")));
                assert!(offset + len <= 21, "last page must stop at supplied EOF");
                self.fetch_range(object, offset, len).await
            }
        }
        let root = tmp_root("sized-paged");
        run(async {
            let (worker, obs) = build_paged(&root, Arc::new(NoHeadBackend), 16, 4);
            let listener = monoio::net::TcpListener::bind("127.0.0.1:0").unwrap();
            let addr = listener.local_addr().unwrap();
            monoio::spawn(async move {
                let (socket, _) = listener.accept().await.unwrap();
                handle_conn(socket, Worker::standalone(worker), obs)
                    .await
                    .unwrap();
            });
            let mut socket = TcpStream::connect(addr).await.unwrap();
            for namespace in [false, true] {
                let request = VersionedRangeRequest {
                    request: RangeRequest {
                        object: ObjectId::new(
                            talon_core::Backend::Azure,
                            "c",
                            format!("cold-{namespace}"),
                        ),
                        offset: 1,
                        len: 20,
                    },
                    version: Version::new("v1"),
                    object_len: 21,
                };
                let frame = if namespace {
                    data::encode_versioned_namespace_request(
                        1,
                        &data::NamespaceScopedVersionedRange {
                            namespace: NamespaceId::default(),
                            request,
                        },
                    )
                    .unwrap()
                } else {
                    data::encode_versioned_request(1, &request).unwrap()
                };
                socket.write_all(frame).await.0.unwrap();
                let (header, body) = read_response(&mut socket).await;
                assert!(!header.flags.contains(Flags::ERROR));
                assert_eq!(body, (1..21).collect::<Vec<u8>>());
            }
        });
        std::fs::remove_dir_all(root).unwrap();
    }

    /// A paged build for cross-page wire tests.
    fn build_paged(
        root: &std::path::Path,
        backend: Arc<dyn BackendStore>,
        block_size: u32,
        page_size: u32,
    ) -> (Arc<WorkerRuntime>, Arc<WorkerObservability>) {
        build_runtime(
            &root.join("whole"),
            backend,
            block_size,
            Some(crate::PagedBlockStore::open(root.join("paged"), page_size).unwrap()),
        )
    }

    /// The cross-page guarantee, end to end over a real socket: a miss (byte
    /// path) and a subsequent resident hit (N `sendfile` calls) must return
    /// byte-identical ranges. A bug in segment ordering, offset clipping, or
    /// short-send handling shows up here as wrong bytes on the wire — which
    /// unit tests over handles alone cannot catch.
    #[test]
    fn serves_a_cross_page_hit_via_multi_sendfile_byte_exact() {
        let root = tmp_root("xpage");
        run(async {
            // 16-byte pages inside a 64-byte block: a 40-byte read from offset
            // 5 spans pages 0..=2 with partial pages at both ends.
            let (worker, obs) = build_paged(&root, Arc::new(RampBackend), 64, 16);
            let worker = Arc::new(
                Arc::try_unwrap(worker)
                    .unwrap_or_else(|_| panic!("sole owner"))
                    .with_page_gc(crate::page_gc::PageGcConfig {
                        tti_ms: 1,
                        checkpoint_interval_ms: 1,
                        ..Default::default()
                    })
                    .unwrap(),
            );
            let retained = worker.clone();
            let l = monoio::net::TcpListener::bind("127.0.0.1:0").unwrap();
            let addr = l.local_addr().unwrap();
            monoio::spawn(async move {
                let (s, _) = l.accept().await.unwrap();
                let _ = handle_conn(s, Worker::standalone(worker), obs).await;
            });

            let obj = ObjectId::new(talon_core::Backend::Azure, "c", "obj");
            let req = RangeRequest {
                object: obj,
                offset: 5,
                len: 40,
            };
            let expected: Vec<u8> = (0..40u64).map(|i| ((5 + i) % 251) as u8).collect();
            let mut c = TcpStream::connect(addr).await.unwrap();

            for pass in 0..3 {
                if pass == 2 {
                    tokio::time::sleep(std::time::Duration::from_millis(5)).await;
                    assert_eq!(retained.gc_once().await.bytes, 48);
                    assert_eq!(retained.resident_bytes(), 0);
                }
                let (r, _) = c.write_all(encode_request(0, &req).unwrap()).await;
                r.unwrap();
                let (header, body) = read_response(&mut c).await;
                assert!(
                    !header.flags.contains(Flags::ERROR),
                    "pass {pass}: worker returned an error frame"
                );
                assert_eq!(
                    header.length as usize,
                    expected.len(),
                    "pass {pass}: advertised length must equal the request"
                );
                assert_eq!(body, expected, "pass {pass}: cross-page bytes must match");
            }
        });
        std::fs::remove_dir_all(root).ok();
    }

    #[test]
    fn admits_a_complete_block_through_the_ring_handler() {
        let root = tmp_root("admit");
        run(async {
            let (worker, obs) = build(&root, Arc::new(RampBackend), 8);
            let retained = Arc::clone(&worker);
            let listener = monoio::net::TcpListener::bind("127.0.0.1:0").unwrap();
            let address = listener.local_addr().unwrap();
            monoio::spawn(async move {
                let (stream, _) = listener.accept().await.unwrap();
                let _ = handle_conn(stream, Worker::standalone(worker), obs).await;
            });
            let object = ObjectId::new(talon_core::Backend::Azure, "c", "admitted");
            let request = CachedBlockPutRequest {
                block: BlockId::new(object.clone(), 0, 8, Version::new("origin-v2")),
                object_len: 8,
                body_len: 8,
            };
            let mut client = TcpStream::connect(address).await.unwrap();
            let mut wire = encode_cached_block_put_header(7, &request).unwrap();
            wire.extend_from_slice(b"gateway!");
            let (result, _) = client.write_all(wire).await;
            result.unwrap();
            let (reply, body) = read_response(&mut client).await;
            assert!(!reply.flags.contains(Flags::ERROR));
            assert!(body.is_empty());
            assert_eq!(
                retained
                    .serve_cached(&CachedRangeRequest {
                        object,
                        version: Version::new("origin-v2"),
                        offset: 0,
                        len: 8,
                    })
                    .await
                    .unwrap(),
                Bytes::from_static(b"gateway!")
            );
        });
        std::fs::remove_dir_all(root).ok();
    }

    /// A range spanning more than one chunk exercises the sendfile loop rather
    /// than a single syscall.
    #[test]
    fn sendfile_streams_a_multi_chunk_range() {
        let root = tmp_root("multi");
        run(async {
            let (worker, obs) = build(&root, Arc::new(RampBackend), 1 << 20);
            let l = monoio::net::TcpListener::bind("127.0.0.1:0").unwrap();
            let addr = l.local_addr().unwrap();
            monoio::spawn(async move {
                let (s, _) = l.accept().await.unwrap();
                let _ = handle_conn(s, Worker::standalone(worker), obs).await;
            });

            let obj = ObjectId::new(talon_core::Backend::Azure, "c", "big");
            let len = 300 * 1024u64;
            let req = RangeRequest {
                object: obj,
                offset: 0,
                len,
            };
            let expected: Vec<u8> = (0..len).map(|i| (i % 251) as u8).collect();
            let mut c = TcpStream::connect(addr).await.unwrap();
            for _ in 0..2 {
                let (r, _) = c.write_all(encode_request(0, &req).unwrap()).await;
                r.unwrap();
                let (header, body) = read_response(&mut c).await;
                assert!(!header.flags.contains(Flags::ERROR));
                assert_eq!(body.len(), len as usize);
                assert_eq!(body, expected);
            }
        });
        std::fs::remove_dir_all(root).ok();
    }

    /// A frame type the data plane does not serve is rejected with an error
    /// frame, and the connection stays usable for the next request.
    #[test]
    fn rejects_unsupported_frame_type_and_keeps_serving() {
        let root = tmp_root("badtype");
        run(async {
            let (worker, obs) = build(&root, Arc::new(RampBackend), 16);
            let l = monoio::net::TcpListener::bind("127.0.0.1:0").unwrap();
            let addr = l.local_addr().unwrap();
            monoio::spawn(async move {
                let (s, _) = l.accept().await.unwrap();
                let _ = handle_conn(s, Worker::standalone(worker), obs).await;
            });

            let mut c = TcpStream::connect(addr).await.unwrap();
            // A Ping is valid on the wire but not served by the data plane.
            let ping = FrameHeader::new(MsgType::Ping, 1, 0).encode().to_vec();
            let (r, _) = c.write_all(ping).await;
            r.unwrap();
            let (header, _) = read_response(&mut c).await;
            assert!(header.flags.contains(Flags::ERROR));

            // The connection must still serve a valid request afterwards.
            let obj = ObjectId::new(talon_core::Backend::Azure, "c", "obj");
            let req = RangeRequest {
                object: obj,
                offset: 0,
                len: 4,
            };
            let (r, _) = c.write_all(encode_request(2, &req).unwrap()).await;
            r.unwrap();
            let (header, body) = read_response(&mut c).await;
            assert!(!header.flags.contains(Flags::ERROR));
            assert_eq!(body, vec![0, 1, 2, 3]);
        });
        std::fs::remove_dir_all(root).ok();
    }

    /// Write-through: a Put stores at the backend and the bytes read back.
    #[test]
    fn put_writes_through_and_reads_back() {
        let root = tmp_root("put");
        run(async {
            let backend = Arc::new(StoringBackend::default());
            let (worker, obs) = build(
                &root,
                Arc::clone(&backend) as Arc<dyn BackendStore>,
                1 << 20,
            );
            let l = monoio::net::TcpListener::bind("127.0.0.1:0").unwrap();
            let addr = l.local_addr().unwrap();
            monoio::spawn(async move {
                let (s, _) = l.accept().await.unwrap();
                let _ = handle_conn(s, Worker::standalone(worker), obs).await;
            });

            let obj = ObjectId::new(talon_core::Backend::Azure, "c", "written");
            let body = b"hello uring data plane".to_vec();
            let mut c = TcpStream::connect(addr).await.unwrap();

            let put = encode_put_header(
                1,
                &PutRequest {
                    object: obj.clone(),
                    body_len: body.len() as u64,
                },
            )
            .unwrap();
            let (r, _) = c.write_all(put).await;
            r.unwrap();
            let (r, _) = c.write_all(body.clone()).await;
            r.unwrap();
            let (header, version) = read_response(&mut c).await;
            assert!(!header.flags.contains(Flags::ERROR));
            assert_eq!(String::from_utf8(version).unwrap(), "v2");

            // Read the object back through the same connection.
            let req = RangeRequest {
                object: obj.clone(),
                offset: 0,
                len: body.len() as u64,
            };
            let (r, _) = c.write_all(encode_request(2, &req).unwrap()).await;
            r.unwrap();
            let (header, got) = read_response(&mut c).await;
            assert!(!header.flags.contains(Flags::ERROR));
            assert_eq!(got, body);
        });
        std::fs::remove_dir_all(root).ok();
    }

    #[test]
    fn delete_removes_the_object() {
        let root = tmp_root("del");
        run(async {
            let backend = Arc::new(StoringBackend::default());
            let (worker, obs) = build(
                &root,
                Arc::clone(&backend) as Arc<dyn BackendStore>,
                1 << 20,
            );
            let l = monoio::net::TcpListener::bind("127.0.0.1:0").unwrap();
            let addr = l.local_addr().unwrap();
            monoio::spawn(async move {
                let (s, _) = l.accept().await.unwrap();
                let _ = handle_conn(s, Worker::standalone(worker), obs).await;
            });

            let obj = ObjectId::new(talon_core::Backend::Azure, "c", "doomed");
            let mut c = TcpStream::connect(addr).await.unwrap();
            let put = encode_put_header(
                1,
                &PutRequest {
                    object: obj.clone(),
                    body_len: 3,
                },
            )
            .unwrap();
            let (r, _) = c.write_all(put).await;
            r.unwrap();
            let (r, _) = c.write_all(b"abc".to_vec()).await;
            r.unwrap();
            let _ = read_response(&mut c).await;

            let (r, _) = c
                .write_all(
                    encode_delete(
                        2,
                        &DeleteRequest {
                            object: obj.clone(),
                        },
                    )
                    .unwrap(),
                )
                .await;
            r.unwrap();
            let (header, _) = read_response(&mut c).await;
            assert!(!header.flags.contains(Flags::ERROR));
            assert_eq!(backend.deleted.lock().unwrap().len(), 1);
        });
        std::fs::remove_dir_all(root).ok();
    }

    /// An unready worker refuses to serve rather than returning stale or empty
    /// data.
    #[test]
    fn unready_worker_returns_an_error_frame() {
        let root = tmp_root("unready");
        run(async {
            let (worker, obs) = build(&root, Arc::new(RampBackend), 16);
            obs.readiness().set_backend_ready(false);
            let l = monoio::net::TcpListener::bind("127.0.0.1:0").unwrap();
            let addr = l.local_addr().unwrap();
            monoio::spawn(async move {
                let (s, _) = l.accept().await.unwrap();
                let _ = handle_conn(s, Worker::standalone(worker), obs).await;
            });

            let obj = ObjectId::new(talon_core::Backend::Azure, "c", "obj");
            let req = RangeRequest {
                object: obj,
                offset: 0,
                len: 4,
            };
            let mut c = TcpStream::connect(addr).await.unwrap();
            let (r, _) = c.write_all(encode_request(0, &req).unwrap()).await;
            r.unwrap();
            let (header, _) = read_response(&mut c).await;
            assert!(header.flags.contains(Flags::ERROR));
        });
        std::fs::remove_dir_all(root).ok();
    }

    /// A clean disconnect ends the loop without an error.
    #[test]
    fn clean_disconnect_ends_the_connection() {
        let root = tmp_root("eof");
        run(async {
            let (worker, obs) = build(&root, Arc::new(RampBackend), 16);
            let l = monoio::net::TcpListener::bind("127.0.0.1:0").unwrap();
            let addr = l.local_addr().unwrap();
            let served = monoio::spawn(async move {
                let (s, _) = l.accept().await.unwrap();
                handle_conn(s, Worker::standalone(worker), obs).await
            });
            let c = TcpStream::connect(addr).await.unwrap();
            drop(c);
            assert!(served.await.is_ok());
        });
        std::fs::remove_dir_all(root).ok();
    }

    /// The RingConnHandler serves real traffic through the ring runtime — the
    /// wiring main.rs uses.
    #[test]
    fn ring_handler_serves_through_the_ring_runtime() {
        use crate::uring_serve::serve;
        let root = tmp_root("ringwire");
        let tokio_rt = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .enable_all()
            .build()
            .unwrap();
        let (worker, obs) = {
            let _g = tokio_rt.enter();
            build(&root, Arc::new(RampBackend), 16)
        };

        // Reserve then release a port so the rings can SO_REUSEPORT bind it.
        let probe = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = probe.local_addr().unwrap().to_string();
        drop(probe);

        let admission = crate::ConnectionAdmission::new(8, obs.metrics().clone());
        let handler = RingConnHandler::new(Worker::standalone(worker), obs);
        let handle = tokio_rt.handle().clone();
        let serve_addr = addr.clone();
        std::thread::spawn(move || {
            let _ = serve(serve_addr, 2, admission, handler, handle);
        });

        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
        while std::net::TcpStream::connect(&addr).is_err() {
            assert!(std::time::Instant::now() < deadline, "rings never bound");
            std::thread::sleep(std::time::Duration::from_millis(50));
        }

        // Drive a real request/response with a plain std client, proving a
        // Tokio-side client interoperates with the ring data plane unchanged.
        use std::io::{Read, Write};
        let obj = ObjectId::new(talon_core::Backend::Azure, "c", "obj");
        let req = RangeRequest {
            object: obj,
            offset: 3,
            len: 8,
        };
        let expected: Vec<u8> = (0..8u64).map(|i| ((3 + i) % 251) as u8).collect();
        let mut c = std::net::TcpStream::connect(&addr).unwrap();
        c.write_all(&encode_request(0, &req).unwrap()).unwrap();
        let mut hdr = [0u8; HEADER_LEN];
        c.read_exact(&mut hdr).unwrap();
        let header = FrameHeader::decode(&hdr).unwrap();
        assert!(!header.flags.contains(Flags::ERROR));
        let mut body = vec![0u8; header.length as usize];
        c.read_exact(&mut body).unwrap();
        assert_eq!(body, expected);

        std::fs::remove_dir_all(root).ok();
    }
}
