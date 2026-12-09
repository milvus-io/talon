//! Decode framing separately so downloaded payload lands in its final allocation.
use bytes::Bytes;
use monoio::{
    buf::IoBufMut,
    io::{AsyncReadRent, AsyncReadRentExt, AsyncWriteRent},
};
use monoio_codec::{Decoded, Decoder};
use monoio_http::h1::codec::decoder::ResponseHeadDecoder;
use std::{future::Future, io, ops::Range};
use talon_uring::{AlignedBuf, Download, PageChecksums};

pub(super) trait OriginIo: AsyncReadRent + AsyncWriteRent {
    fn line(&mut self, output: &mut Vec<u8>, limit: usize) -> impl Future<Output = io::Result<()>>;

    fn page_checksums(
        _download: &Download,
        _offset: u64,
        _len: usize,
        _response: &http::response::Parts,
    ) -> Option<Box<PageChecksums>> {
        None
    }
}
impl OriginIo for super::tls::TlsStream {
    async fn line(&mut self, output: &mut Vec<u8>, limit: usize) -> io::Result<()> {
        super::tls::TlsStream::line(self, output, limit).await
    }
}
impl OriginIo for monoio::net::TcpStream {
    async fn line(&mut self, output: &mut Vec<u8>, limit: usize) -> io::Result<()> {
        use std::os::fd::AsRawFd;
        loop {
            // Peek only to delimit headers/framing. Consume exactly that prefix;
            // never copy peeked payload into the download allocation. EAGAIN
            // waits on the native ring, just like the data plane's pipe drain.
            let mut peek = [0_u8; 1024];
            let n = unsafe {
                libc::recv(
                    self.as_raw_fd(),
                    peek.as_mut_ptr().cast(),
                    peek.len(),
                    libc::MSG_PEEK | libc::MSG_DONTWAIT,
                )
            };
            if n < 0 {
                let error = io::Error::last_os_error();
                match error.kind() {
                    io::ErrorKind::Interrupted => continue,
                    io::ErrorKind::WouldBlock => {
                        self.readable(false).await?;
                        continue;
                    }
                    _ => return Err(error),
                }
            }
            if n == 0 {
                return Err(io::ErrorKind::UnexpectedEof.into());
            }
            let end = peek[..n as usize].iter().position(|byte| *byte == b'\n');
            let take = end.map_or(n as usize, |end| end + 1);
            if take > limit.saturating_sub(output.len()) {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    "HTTP line limit",
                ));
            }
            let start = output.len();
            output.resize(start + take, 0);
            let buffer = std::mem::take(output).slice_mut(start..start + take);
            let (result, consumed) = self.read_exact(buffer).await;
            *output = consumed.into_inner();
            result?;
            if end.is_some() {
                return Ok(());
            }
        }
    }
}

pub(super) async fn head<IO: OriginIo>(io: &mut IO) -> Result<http::response::Parts, String> {
    let mut header = Vec::new();
    loop {
        io.line(&mut header, 32768)
            .await
            .map_err(|_| "origin HTTP header truncated or too large")?;
        if header.ends_with(b"\r\n\r\n") {
            break;
        }
    }
    let mut header = Bytes::from(header)
        .try_into_mut()
        .expect("header allocation has a single owner");
    match ResponseHeadDecoder
        .decode(&mut header)
        .map_err(|_| "invalid origin HTTP header")?
    {
        Decoded::Some(parts) => Ok(parts),
        _ => Err("incomplete origin HTTP header".into()),
    }
}

pub(super) async fn payload<IO: OriginIo>(
    io: &mut IO,
    headers: &http::HeaderMap,
    bound: Option<usize>,
    download: Option<&Download>,
    mut checksums: Option<Box<PageChecksums>>,
) -> Result<Bytes, String> {
    let alignment = download
        .map(|d| d.alignment())
        .unwrap_or(talon_uring::DirectIoAlignment::new(1, 1).unwrap());
    let freeze = |buffer: AlignedBuf, len, checksums| match download {
        Some(download) => download.finish_body(buffer, len, checksums),
        None => buffer.freeze(len).into_bytes(),
    };
    if let Some(length) = headers.get(http::header::CONTENT_LENGTH) {
        let len: usize = length
            .to_str()
            .map_err(|_| "invalid Content-Length")?
            .parse()
            .map_err(|_| "invalid Content-Length")?;
        if bound.is_some_and(|bound| len > bound) {
            return Err("origin body exceeds requested range".into());
        }
        let buffer = AlignedBuf::new(len, alignment).map_err(|e| e.to_string())?;
        let buffer = if let Some(checksums) = &mut checksums {
            read_paged_span(io, buffer, 0..len, checksums).await?
        } else {
            let (result, buffer) = io.read_exact(buffer).await;
            result.map_err(|_| "origin HTTP body truncated or invalid")?;
            buffer
        };
        return Ok(freeze(buffer, len, checksums));
    }
    let encodings: Vec<_> = headers
        .get_all(http::header::TRANSFER_ENCODING)
        .iter()
        .collect();
    if encodings.len() != 1
        || encodings[0]
            .to_str()
            .map_or(true, |v| !v.trim().eq_ignore_ascii_case("chunked"))
    {
        return Err("origin response requires Content-Length or chunked framing".into());
    }
    // Range requests give the capacity in advance, including chunked responses.
    // Chunk boundaries only change where we read into this single allocation.
    let mut buffer = bound
        .map(|len| AlignedBuf::new(len, alignment))
        .transpose()
        .map_err(|e| e.to_string())?;
    let mut unbounded = Vec::new();
    let mut written = 0usize;
    loop {
        let mut line = Vec::new();
        io.line(&mut line, 1024)
            .await
            .map_err(|_| "invalid origin chunk header")?;
        let line = line
            .strip_suffix(b"\r\n")
            .ok_or("invalid origin chunk terminator")?;
        let size = line.split(|b| *b == b';').next().unwrap_or_default();
        if size.is_empty() || !size.iter().all(u8::is_ascii_hexdigit) {
            return Err("invalid origin chunk size".into());
        }
        let size = usize::from_str_radix(
            std::str::from_utf8(size).map_err(|_| "invalid chunk size")?,
            16,
        )
        .map_err(|_| "chunk size overflow")?;
        if size == 0 {
            // Consume bounded trailers before reusing this connection.
            let mut trailers = Vec::new();
            loop {
                let start = trailers.len();
                io.line(&mut trailers, 32768)
                    .await
                    .map_err(|_| "invalid origin trailers")?;
                let line = &trailers[start..];
                if line == b"\r\n" {
                    break;
                }
                if !line.ends_with(b"\r\n") || !line.contains(&b':') {
                    return Err("invalid origin trailer".into());
                }
            }
            return Ok(match buffer {
                Some(buffer) => freeze(buffer, written, checksums),
                None => Bytes::from(unbounded),
            });
        }
        let end = written
            .checked_add(size)
            .ok_or("origin chunked body too large")?;
        if let Some(owned) = buffer.take() {
            if end > bound.expect("bounded buffer") {
                return Err("origin body exceeds requested range".into());
            }
            buffer = Some(if let Some(checksums) = &mut checksums {
                read_paged_span(io, owned, written..end, checksums).await?
            } else {
                let (result, slice) = io.read_exact(owned.slice_mut(written..end)).await;
                result.map_err(|_| "origin HTTP body truncated or invalid")?;
                slice.into_inner()
            });
        } else {
            // Non-Range APIs (e.g. listings) retain their growable-body contract.
            unbounded
                .try_reserve(size)
                .map_err(|_| "origin body allocation failed")?;
            unbounded.resize(end, 0);
            let (result, chunk) = io.read_exact(unbounded.slice_mut(written..end)).await;
            unbounded = chunk.into_inner();
            result.map_err(|_| "origin HTTP body truncated or invalid")?;
        }
        let (result, end_line) = io.read_exact(vec![0; 2]).await;
        result.map_err(|_| "origin HTTP chunk truncated")?;
        if end_line != b"\r\n" {
            return Err("invalid origin chunk terminator".into());
        }
        written = end;
    }
}

async fn read_paged_span<IO: OriginIo>(
    io: &mut IO,
    mut buffer: AlignedBuf,
    span: Range<usize>,
    checksums: &mut PageChecksums,
) -> Result<AlignedBuf, String> {
    const RECEIVE_WINDOW: usize = 128 * 1024;
    let mut cursor = span.start;
    while cursor < span.end {
        // Leave room for whole 16 KiB TLS records while the HTTP span permits
        // it. Short suffixes may be buffered by kTLS. Reading further could
        // consume chunk framing or bytes belonging to the next HTTP response.
        let capacity = (span.end - cursor).min(RECEIVE_WINDOW);
        let (result, owner) = io.read(buffer.slice_mut(cursor..cursor + capacity)).await;
        buffer = owner.into_inner();
        let n = result.map_err(|_| "origin HTTP body truncated or invalid")?;
        if n == 0 || n > capacity {
            return Err("origin HTTP body truncated or invalid".into());
        }
        checksums.update(&buffer.as_ref()[cursor..cursor + n]);
        cursor += n;
    }
    Ok(buffer)
}

#[cfg(test)]
mod tests {
    use super::*;
    use monoio::buf::{IoBuf, IoVecBuf, IoVecBufMut};
    use monoio::BufResult;
    use std::{io::Write, num::NonZeroUsize};
    use xxhash_rust::xxh3::xxh3_64;

    #[derive(Default)]
    struct ScriptedOrigin {
        wire: Vec<u8>,
        cursor: usize,
        reads: Vec<(usize, usize, usize, usize)>,
    }

    impl AsyncReadRent for ScriptedOrigin {
        async fn read<T: IoBufMut>(&mut self, mut buffer: T) -> BufResult<usize, T> {
            let capacity = buffer.bytes_total();
            let fragments = [7, 16_384, 243, 60_013, 1];
            let n = capacity
                .min(fragments[self.reads.len() % fragments.len()])
                .min(self.wire.len() - self.cursor);
            let destination = buffer.write_ptr();
            self.reads
                .push((self.cursor, capacity, n, destination as usize));
            // SAFETY: the destination owns capacity bytes and the slices are disjoint.
            unsafe {
                self.wire[self.cursor..self.cursor + n]
                    .as_ptr()
                    .copy_to_nonoverlapping(destination, n);
                buffer.set_init(n);
            }
            self.cursor += n;
            (Ok(n), buffer)
        }

        async fn readv<T: IoVecBufMut>(&mut self, _: T) -> BufResult<usize, T> {
            unreachable!()
        }
    }

    impl AsyncWriteRent for ScriptedOrigin {
        async fn write<T: IoBuf>(&mut self, _: T) -> BufResult<usize, T> {
            unreachable!()
        }

        async fn writev<T: IoVecBuf>(&mut self, _: T) -> BufResult<usize, T> {
            unreachable!()
        }

        async fn flush(&mut self) -> io::Result<()> {
            unreachable!()
        }

        async fn shutdown(&mut self) -> io::Result<()> {
            unreachable!()
        }
    }

    impl OriginIo for ScriptedOrigin {
        async fn line(&mut self, output: &mut Vec<u8>, limit: usize) -> io::Result<()> {
            let rest = &self.wire[self.cursor..];
            let end = rest
                .iter()
                .position(|&c| c == b'\n')
                .ok_or(io::ErrorKind::UnexpectedEof)?
                + 1;
            assert!(output.len() + end <= limit);
            output.extend_from_slice(&rest[..end]);
            self.cursor += end;
            Ok(())
        }
    }

    #[tokio::test]
    async fn paged_reads_use_bounded_windows_and_hash_every_fragment() {
        const PAGE: usize = 32 * 1024;
        const OFFSET: u64 = 43_236;
        let data: Vec<_> = (0..9 * PAGE + 13_000).map(|i| (i % 251) as u8).collect();
        for chunked in [false, true] {
            let mut origin = ScriptedOrigin::default();
            let mut spans = Vec::new();
            let mut headers = http::HeaderMap::new();
            if chunked {
                headers.insert(http::header::TRANSFER_ENCODING, "chunked".parse().unwrap());
                let mut written = 0;
                for len in [3, 150_321, 17, data.len() - 150_341] {
                    write!(origin.wire, "{len:x};test=1\r\n").unwrap();
                    let start = origin.wire.len();
                    origin.wire.extend_from_slice(&data[written..written + len]);
                    spans.push((start..start + len, written));
                    origin.wire.extend_from_slice(b"\r\n");
                    written += len;
                }
                origin
                    .wire
                    .extend_from_slice(b"0\r\nX-Test: trailer\r\n\r\n");
            } else {
                headers.insert(
                    http::header::CONTENT_LENGTH,
                    data.len().to_string().parse().unwrap(),
                );
                origin.wire.extend_from_slice(&data);
                spans.push((0..data.len(), 0));
            }
            let wire_end = origin.wire.len();
            origin.wire.extend_from_slice(b"next response");
            let alignment = talon_uring::DirectIoAlignment::new(4096, 4096).unwrap();
            let body = Download::capture_paged(
                Some(alignment),
                OFFSET,
                data.len(),
                NonZeroUsize::new(PAGE).unwrap(),
                async {
                    let download = Download::current().unwrap();
                    let checksums = download.page_checksums(OFFSET, data.len(), OFFSET);
                    payload(
                        &mut origin,
                        &headers,
                        Some(data.len()),
                        Some(&download),
                        checksums,
                    )
                    .await
                },
            )
            .await
            .unwrap();
            assert_eq!(origin.cursor, wire_end);
            assert_eq!(&body[..], data);
            assert_eq!(body.as_ptr() as usize % 4096, 0);
            let mut windows = Vec::new();
            for (start, capacity, n, ptr) in origin.reads {
                if let Some((span, written)) = spans.iter().find(|(span, _)| span.contains(&start))
                {
                    assert_eq!(capacity, (span.end - start).min(128 * 1024));
                    assert_eq!(ptr, body.as_ptr() as usize + written + start - span.start);
                    windows.push((capacity, n));
                }
            }
            assert!(windows
                .iter()
                .any(|&(capacity, n)| capacity == 128 * 1024 && n < capacity));
            assert!(windows.iter().any(|&(capacity, _)| capacity < 16 * 1024));
            for (i, page) in data.chunks(PAGE).enumerate() {
                let start = i * PAGE;
                assert_eq!(
                    body.slice(start..start + page.len())
                        .page_checksum(OFFSET + start as u64),
                    Some(xxh3_64(page))
                );
            }
        }
    }

    #[tokio::test]
    async fn paged_body_failure_drops_attempt_before_retry() {
        let mut headers = http::HeaderMap::new();
        headers.insert(http::header::TRANSFER_ENCODING, "chunked".parse().unwrap());
        let body = Download::capture_paged(None, 0, 8, NonZeroUsize::new(4).unwrap(), async {
            let download = Download::current().unwrap();
            let mut bad = ScriptedOrigin {
                wire: b"8\r\nold-databad delimiter".to_vec(),
                ..Default::default()
            };
            let checksums = download.page_checksums(0, 8, 0);
            assert_eq!(
                payload(&mut bad, &headers, Some(8), Some(&download), checksums)
                    .await
                    .unwrap_err(),
                "invalid origin chunk terminator"
            );
            let mut retry = ScriptedOrigin {
                wire: b"8\r\nnew-data\r\n0\r\n\r\n".to_vec(),
                ..Default::default()
            };
            let checksums = download.page_checksums(0, 8, 0);
            payload(&mut retry, &headers, Some(8), Some(&download), checksums).await
        })
        .await
        .unwrap();
        assert_eq!(&body[..], b"new-data");
        assert_eq!(body.slice(0..4).page_checksum(0), Some(xxh3_64(b"new-")));
        assert_eq!(body.slice(4..8).page_checksum(4), Some(xxh3_64(b"data")));
    }
}
