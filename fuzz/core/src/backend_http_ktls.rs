//! L1 fuzz target for `talon-backend` Monoio HTTP/1.1 framing and kTLS receive-span / checksum invariants.

use std::cell::RefCell;
use std::io::{self, Write as _};
use std::num::NonZeroUsize;

use bytes::Bytes;
use monoio::buf::{IoBuf, IoBufMut, IoVecBuf, IoVecBufMut};
use monoio::io::{AsyncReadRent, AsyncWriteRent};
use monoio::BufResult;
use talon_backend::http::{fuzz_parse_content_range, range_body};
use talon_backend::monoio_client::body::{self, OriginIo};
use talon_backend::monoio_client::ktls_checksum_response;
use talon_uring::{DirectIoAlignment, Download};
use xxhash_rust::xxh3::xxh3_64;

const MAX_FUZZ_BYTES: usize = 512 * 1024;
const RECEIVE_WINDOW: usize = 128 * 1024;
const NEXT_RESPONSE_SENTINEL: &[u8] = b"NEXT_HTTP_RESPONSE_SENTINEL";

thread_local! {
    static TOKIO_RT: RefCell<tokio::runtime::Runtime> = RefCell::new(
        tokio::runtime::Builder::new_current_thread()
            .build()
            .expect("current-thread tokio runtime for fuzz target")
    );
}

struct ScriptedKtlsOrigin {
    wire: Vec<u8>,
    cursor: usize,
    fragments: Vec<usize>,
    read_index: usize,
    reads: Vec<(usize, usize, usize)>,
}

impl ScriptedKtlsOrigin {
    fn new(wire: Vec<u8>, fragments: Vec<usize>) -> Self {
        let fragments = if fragments.is_empty() {
            vec![7, 16_384, 243, 60_013, 1]
        } else {
            fragments
        };
        Self {
            wire,
            cursor: 0,
            fragments,
            read_index: 0,
            reads: Vec::new(),
        }
    }
}

impl AsyncReadRent for ScriptedKtlsOrigin {
    async fn read<T: IoBufMut>(&mut self, mut buffer: T) -> BufResult<usize, T> {
        let capacity = buffer.bytes_total();
        let frag = self.fragments[self.read_index % self.fragments.len()].max(1);
        self.read_index += 1;
        let available = self.wire.len().saturating_sub(self.cursor);
        let n = capacity.min(frag).min(available);
        self.reads.push((self.cursor, capacity, n));
        if n > 0 {
            let destination = buffer.write_ptr();
            // SAFETY: destination owns `capacity >= n` writable bytes disjoint from `self.wire`.
            unsafe {
                self.wire[self.cursor..self.cursor + n]
                    .as_ptr()
                    .copy_to_nonoverlapping(destination, n);
                buffer.set_init(n);
            }
            self.cursor += n;
        }
        (Ok(n), buffer)
    }

    async fn readv<T: IoVecBufMut>(&mut self, buffer: T) -> BufResult<usize, T> {
        (Err(io::ErrorKind::Unsupported.into()), buffer)
    }
}

impl AsyncWriteRent for ScriptedKtlsOrigin {
    async fn write<T: IoBuf>(&mut self, buffer: T) -> BufResult<usize, T> {
        (Err(io::ErrorKind::Unsupported.into()), buffer)
    }

    async fn writev<T: IoVecBuf>(&mut self, buffer: T) -> BufResult<usize, T> {
        (Err(io::ErrorKind::Unsupported.into()), buffer)
    }

    async fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }

    async fn shutdown(&mut self) -> io::Result<()> {
        Ok(())
    }
}

impl OriginIo for ScriptedKtlsOrigin {
    async fn line(&mut self, output: &mut Vec<u8>, limit: usize) -> io::Result<()> {
        let rest = &self.wire[self.cursor..];
        let Some(pos) = rest.iter().position(|&b| b == b'\n') else {
            return Err(io::ErrorKind::UnexpectedEof.into());
        };
        let take = pos + 1;
        if take > limit.saturating_sub(output.len()) {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "HTTP line limit",
            ));
        }
        output.extend_from_slice(&rest[..take]);
        self.cursor += take;
        Ok(())
    }

    fn checksum_response(offset: u64, len: usize, response: &http::response::Parts) -> bool {
        ktls_checksum_response(offset, len, response)
    }
}

/// Exercise Monoio HTTP/1.1 framing, `Content-Range` parsing, and kTLS receive-span / checksum invariants.
pub fn fuzz(data: &[u8]) {
    if data.len() > MAX_FUZZ_BYTES {
        return;
    }

    // 1. Direct Content-Range and range_body validation on raw input.
    if let Ok(text) = std::str::from_utf8(data) {
        let _ = fuzz_parse_content_range(text);
        if data.len() >= 4 {
            let status = if data[0] & 1 == 0 { 206 } else { 200 };
            let offset = u64::from(data[1]);
            let len = u64::from(data[2]).max(1);
            let _ = range_body(
                status,
                Bytes::copy_from_slice(data),
                offset,
                len,
                Some(text),
            );
        }
    }

    let Some((&mode, rest)) = data.split_first() else {
        return;
    };

    TOKIO_RT.with(|rt| {
        let rt = rt.borrow();
        match mode % 2 {
            0 => rt.block_on(exercise_raw_http_response(rest)),
            _ => rt.block_on(exercise_structured_ktls_framing(rest)),
        }
    });
}

async fn exercise_raw_http_response(input: &[u8]) {
    if input.len() < 4 {
        return;
    }
    let offset = u64::from(input[0]);
    let page_size = match input[1] % 4 {
        0 => 4,
        1 => 64,
        2 => 4096,
        _ => 32 * 1024,
    };
    let requested_len = usize::from(u16::from_le_bytes([input[2], input[3]])).max(1);
    let raw_wire = &input[4..];

    let wire = raw_wire.to_vec();
    let fragments = vec![1, 3, 17, 1024, 16_384];
    let mut origin = ScriptedKtlsOrigin::new(wire, fragments);
    let Ok(parts) = body::head(&mut origin).await else {
        return;
    };

    let eligible = ktls_checksum_response(offset, requested_len, &parts);
    let checksum_range = eligible.then_some((offset, requested_len));
    let capture = Download::capture_paged(
        None,
        offset,
        requested_len,
        NonZeroUsize::new(page_size).expect("nonzero page size"),
        async {
            let download = Download::current().expect("active paged download");
            body::payload(
                &mut origin,
                &parts.headers,
                Some(requested_len),
                Some(&download),
                checksum_range,
            )
            .await
        },
    )
    .await;

    if let Ok(payload) = capture {
        // kTLS receive-capacity invariant: every checksummed read must stay <= 128 KiB.
        if eligible {
            for &(_, capacity, _) in &origin.reads {
                assert!(
                    capacity <= RECEIVE_WINDOW,
                    "kTLS receive window exceeded 128 KiB cap: {capacity}"
                );
            }
        }
        // Checksum invariant: exact full-length eligible captures hash every page identically;
        // short or ineligible captures must not expose fabricated checksums.
        if !payload.is_empty() {
            let first_len = payload.len().min(page_size);
            let first_page = payload.slice(0..first_len);
            let expected = (eligible && payload.len() == requested_len)
                .then(|| xxh3_64(&payload[..first_len]));
            assert_eq!(first_page.page_checksum(offset, first_len as u64), expected);
        }
    }
}

async fn exercise_structured_ktls_framing(input: &[u8]) {
    if input.len() < 8 {
        return;
    }
    let chunked = input[0] & 1 != 0;
    let status = if input[0] & 2 != 0 { 206u16 } else { 200u16 };
    let aligned = input[0] & 4 != 0;
    let add_trailer = input[0] & 8 != 0;
    let offset = if status == 200 {
        0
    } else {
        u64::from(input[1]) * 17
    };
    let page_size = match input[2] % 4 {
        0 => 4,
        1 => 64,
        2 => 4096,
        _ => 32 * 1024,
    };
    let frag_count = usize::from(input[3] % 6).max(1);
    let mut cursor = 4usize;
    let mut fragments = Vec::with_capacity(frag_count);
    for _ in 0..frag_count {
        if cursor >= input.len() {
            break;
        }
        let f = match input[cursor] % 8 {
            0 => 1,
            1 => 2,
            2 => 3,
            3 => 7,
            4 => 64,
            5 => 16_384,
            6 => 60_013,
            _ => 128 * 1024,
        };
        fragments.push(f);
        cursor += 1;
    }

    let body_bytes = &input[cursor..];
    if body_bytes.is_empty() {
        return;
    }
    let body_len = body_bytes.len();
    let mut wire = Vec::new();
    let mut spans = Vec::new();

    if status == 206 {
        let end = offset + body_len as u64 - 1;
        let total = end + 1 + u64::from(input[1]);
        write!(
            wire,
            "HTTP/1.1 206 Partial Content\r\nContent-Range: bytes {offset}-{end}/{total}\r\n"
        )
        .unwrap();
    } else {
        write!(wire, "HTTP/1.1 200 OK\r\n").unwrap();
    }

    if chunked {
        write!(wire, "Transfer-Encoding: chunked\r\n\r\n").unwrap();
        let mut written = 0usize;
        let mut idx = 0usize;
        while written < body_len {
            let remaining = body_len - written;
            let step = if idx < 8 {
                usize::from(body_bytes[idx % body_len]).max(1)
            } else {
                remaining
            }
            .min(remaining);
            if idx & 1 == 0 {
                write!(wire, "{step:x};ext=1\r\n").unwrap();
            } else {
                write!(wire, "{step:x}\r\n").unwrap();
            }
            let start = wire.len();
            wire.extend_from_slice(&body_bytes[written..written + step]);
            spans.push((start..start + step, written));
            wire.extend_from_slice(b"\r\n");
            written += step;
            idx += 1;
        }
        if add_trailer {
            wire.extend_from_slice(b"0\r\nX-Checksum-Test: ok\r\n\r\n");
        } else {
            wire.extend_from_slice(b"0\r\n\r\n");
        }
    } else {
        write!(wire, "Content-Length: {body_len}\r\n\r\n").unwrap();
        let start = wire.len();
        wire.extend_from_slice(body_bytes);
        spans.push((start..start + body_len, 0));
    }

    let wire_end = wire.len();
    wire.extend_from_slice(NEXT_RESPONSE_SENTINEL);

    let mut origin = ScriptedKtlsOrigin::new(wire, fragments);
    let parts = body::head(&mut origin)
        .await
        .expect("structured HTTP response head must parse");
    assert!(ktls_checksum_response(offset, body_len, &parts));

    let alignment = aligned.then(|| DirectIoAlignment::new(4096, 4096).unwrap());
    let payload = Download::capture_paged(
        alignment,
        offset,
        body_len,
        NonZeroUsize::new(page_size).expect("nonzero page size"),
        async {
            let download = Download::current().expect("active download");
            body::payload(
                &mut origin,
                &parts.headers,
                Some(body_len),
                Some(&download),
                Some((offset, body_len)),
            )
            .await
        },
    )
    .await
    .expect("structured kTLS HTTP body must decode");

    // Invariant 1: exact bytes decoded and trailing pipelined response untouched.
    assert_eq!(&payload[..], body_bytes);
    assert_eq!(origin.cursor, wire_end);
    if aligned {
        assert_eq!(payload.as_ptr() as usize % 4096, 0);
    }

    // Invariant 2: every payload receive iovec capacity is bounded by current HTTP span and 128 KiB.
    for &(start, capacity, _) in &origin.reads {
        if let Some((span, _)) = spans.iter().find(|(span, _)| span.contains(&start)) {
            assert_eq!(
                capacity,
                (span.end - start).min(RECEIVE_WINDOW),
                "kTLS receive capacity must never cross HTTP chunk/body boundary or 128 KiB cap"
            );
        }
    }

    // Invariant 3: every logical page has exact XXH3 streaming checksum.
    for (i, page) in body_bytes.chunks(page_size).enumerate() {
        let start = i * page_size;
        assert_eq!(
            payload
                .slice(start..start + page.len())
                .page_checksum(offset + start as u64, page.len() as u64),
            Some(xxh3_64(page))
        );
    }
}
