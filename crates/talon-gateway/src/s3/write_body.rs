use super::*;

/// A write body prepared for one origin request.
pub(super) enum WriteBody {
    /// Streamed to the origin as `UNSIGNED-PAYLOAD` (a plain unsigned body, or
    /// an aws-chunked body already decoded to its payload).
    Stream {
        body: HttpRequestBody,
        len: u64,
        payload_hash: String,
    },
    /// A declared-SHA-256 body spooled and verified before dispatch.
    Spool {
        spool: tempfile::NamedTempFile,
        len: u64,
        hash: String,
    },
}

impl WriteBody {
    pub(super) fn len(&self) -> u64 {
        match self {
            Self::Stream { len, .. } | Self::Spool { len, .. } => *len,
        }
    }
}

/// Resolve the sanitized origin headers and forwardable body for a PutObject or
/// UploadPart request, covering all three payload declarations: plain
/// `UNSIGNED-PAYLOAD` (streamed), a hex SHA-256 (spooled and verified), and
/// `STREAMING-UNSIGNED-PAYLOAD-TRAILER` (aws-chunked framing decoded to its
/// payload, then streamed as `UNSIGNED-PAYLOAD`).
pub(super) async fn prepare_write_body(
    request: Request,
) -> Result<(Vec<(String, String)>, WriteBody), S3RequestError> {
    let payload_hash = payload_declaration(&request)?;
    if payload_hash == super::s3_auth::STREAMING_UNSIGNED_TRAILER {
        let len = decoded_content_length(request.headers())?;
        let algorithm = declared_trailer_algorithm(request.headers())?;
        let headers = strip_aws_chunked_encoding(mutation_headers(request.headers(), false)?);
        let raw = request
            .into_body()
            .into_data_stream()
            .map(|chunk| chunk.map_err(|error| error.to_string()));
        // Decode and verify into a spool: the trailer checksum arrives after
        // the payload, so the whole body is verified before the origin is
        // dispatched. A length or checksum mismatch fails closed here as a 4xx
        // rather than a partial object at the origin.
        let decoded = super::aws_chunked::decode_aws_chunked(raw, len, algorithm);
        let spool = spool_decoded(decoded, len).await?;
        return Ok((
            headers,
            WriteBody::Spool {
                spool,
                len,
                hash: "UNSIGNED-PAYLOAD".into(),
            },
        ));
    }
    let len = single_content_length(request.headers())?;
    let headers = mutation_headers(request.headers(), false)?;
    if payload_hash == "UNSIGNED-PAYLOAD" {
        let body = request
            .into_body()
            .into_data_stream()
            .map(|chunk| chunk.map_err(|error| error.to_string()));
        Ok((
            headers,
            WriteBody::Stream {
                body: Box::pin(body),
                len,
                payload_hash,
            },
        ))
    } else {
        let body = request.into_body().into_data_stream();
        let (spool, actual_hash) = spool_and_hash(body, len).await?;
        if actual_hash != payload_hash {
            return Err(S3RequestError::invalid(
                "XAmzContentSHA256Mismatch",
                "The provided payload hash does not match the request body",
            ));
        }
        Ok((
            headers,
            WriteBody::Spool {
                spool,
                len,
                hash: actual_hash,
            },
        ))
    }
}

/// Read the authoritative decoded length of an aws-chunked body. It replaces
/// `Content-Length`, which the framing removes, so a missing value is refused
/// rather than guessed, and a duplicated one is refused just like
/// `Content-Length` itself.
fn decoded_content_length(headers: &HeaderMap) -> Result<u64, S3RequestError> {
    let mut values = headers.get_all("x-amz-decoded-content-length").iter();
    let value = values.next().ok_or_else(|| {
        S3RequestError::invalid(
            "MissingContentLength",
            "x-amz-decoded-content-length is required for an aws-chunked body",
        )
    })?;
    if values.next().is_some() {
        return Err(S3RequestError::invalid(
            "InvalidArgument",
            "x-amz-decoded-content-length must occur exactly once",
        ));
    }
    value
        .to_str()
        .ok()
        .and_then(|value| value.parse::<u64>().ok())
        .ok_or_else(|| {
            S3RequestError::invalid("InvalidArgument", "x-amz-decoded-content-length is invalid")
        })
}

/// Resolve the checksum algorithm the client promised in `x-amz-trailer`.
/// `None` means the body carries no trailer checksum. A declared algorithm the
/// gateway cannot compute is rejected before dispatch rather than skipped.
fn declared_trailer_algorithm(
    headers: &HeaderMap,
) -> Result<Option<super::aws_chunked::ChecksumAlgorithm>, S3RequestError> {
    let Some(value) = headers.get("x-amz-trailer") else {
        return Ok(None);
    };
    let name = value
        .to_str()
        .map_err(|_| S3RequestError::invalid("InvalidArgument", "x-amz-trailer is invalid"))?;
    // aws-chunked declares exactly one trailer for the flexible checksum.
    match super::aws_chunked::ChecksumAlgorithm::from_trailer_name(name) {
        Some(algorithm) => Ok(Some(algorithm)),
        None => Err(S3RequestError::invalid(
            "InvalidRequest",
            "the declared aws-chunked trailer checksum is not supported",
        )),
    }
}

/// Consume a decoded aws-chunked stream into a spool file, mapping decode and
/// verification failures to S3 client errors so they are rejected before the
/// origin is dispatched.
async fn spool_decoded<S>(
    mut decoded: S,
    expected_len: u64,
) -> Result<tempfile::NamedTempFile, S3RequestError>
where
    S: Stream<Item = Result<Bytes, super::aws_chunked::ChunkDecodeError>> + Unpin,
{
    use super::aws_chunked::ChunkDecodeError;
    let spool = tempfile::NamedTempFile::new()
        .map_err(|_| S3RequestError::internal("could not create upload spool"))?;
    let file = spool
        .reopen()
        .map_err(|_| S3RequestError::internal("could not open upload spool"))?;
    let mut file = tokio::fs::File::from_std(file);
    let mut received = 0u64;
    while let Some(chunk) = decoded.next().await {
        let chunk = chunk.map_err(|error| match error {
            ChunkDecodeError::ChecksumMismatch => S3RequestError::invalid(
                "BadDigest",
                "The aws-chunked trailer checksum did not match the payload",
            ),
            ChunkDecodeError::LengthMismatch { .. } | ChunkDecodeError::MissingChecksum => {
                S3RequestError::invalid(
                    "IncompleteBody",
                    "The aws-chunked body did not match its declared length or checksum",
                )
            }
            ChunkDecodeError::Malformed(_) | ChunkDecodeError::Source(_) => {
                S3RequestError::invalid("InvalidArgument", "The aws-chunked body is malformed")
            }
        })?;
        received = received.saturating_add(chunk.len() as u64);
        file.write_all(&chunk)
            .await
            .map_err(|_| S3RequestError::internal("could not spool upload body"))?;
    }
    debug_assert_eq!(
        received, expected_len,
        "decoder enforces the decoded length"
    );
    let _ = expected_len;
    file.flush()
        .await
        .map_err(|_| S3RequestError::internal("could not flush upload spool"))?;
    Ok(spool)
}

/// Remove the `aws-chunked` token from a forwarded `content-encoding` header so
/// the origin is not told the decoded payload is still chunk-framed. Any other
/// encodings (a real object `content-encoding`) are preserved.
pub(super) fn strip_aws_chunked_encoding(headers: Vec<(String, String)>) -> Vec<(String, String)> {
    headers
        .into_iter()
        .filter_map(|(name, value)| {
            if !name.eq_ignore_ascii_case("content-encoding") {
                return Some((name, value));
            }
            let kept: Vec<&str> = value
                .split(',')
                .map(str::trim)
                .filter(|token| !token.eq_ignore_ascii_case("aws-chunked") && !token.is_empty())
                .collect();
            if kept.is_empty() {
                None
            } else {
                Some((name, kept.join(",")))
            }
        })
        .collect()
}

/// The Content-Length contract every request-body drain enforces: no chunk may
/// push the total past the declared length, the counter may not overflow, and
/// a body that ends early is incomplete. Written once because both drains
/// below are security-adjacent — a correction to one must not miss the other.
struct LengthGuard {
    expected: u64,
    received: u64,
}

impl LengthGuard {
    fn new(expected: u64) -> Self {
        Self {
            expected,
            received: 0,
        }
    }

    fn accept(&mut self, chunk_len: usize) -> Result<(), S3RequestError> {
        self.received = self.received.checked_add(chunk_len as u64).ok_or_else(|| {
            S3RequestError::invalid("InvalidArgument", "request body is too large")
        })?;
        if self.received > self.expected {
            return Err(S3RequestError::invalid(
                "InvalidArgument",
                "request body exceeds Content-Length",
            ));
        }
        Ok(())
    }

    fn finish(&self) -> Result<(), S3RequestError> {
        if self.received != self.expected {
            return Err(S3RequestError::invalid(
                "IncompleteBody",
                "request body is shorter than Content-Length",
            ));
        }
        Ok(())
    }
}

pub(super) fn body_chunk_error() -> S3RequestError {
    S3RequestError::invalid("IncompleteBody", "The request body could not be read")
}

pub(super) async fn spool_and_hash<S>(
    mut body: S,
    expected_len: u64,
) -> Result<(tempfile::NamedTempFile, String), S3RequestError>
where
    S: Stream<Item = Result<Bytes, axum::Error>> + Unpin,
{
    let spool = tempfile::NamedTempFile::new()
        .map_err(|_| S3RequestError::internal("could not create upload spool"))?;
    let file = spool
        .reopen()
        .map_err(|_| S3RequestError::internal("could not open upload spool"))?;
    let mut file = tokio::fs::File::from_std(file);
    let mut hasher = Sha256::new();
    let mut length = LengthGuard::new(expected_len);
    while let Some(chunk) = body.next().await {
        let chunk = chunk.map_err(|_| body_chunk_error())?;
        length.accept(chunk.len())?;
        hasher.update(&chunk);
        file.write_all(&chunk)
            .await
            .map_err(|_| S3RequestError::internal("could not spool upload body"))?;
    }
    length.finish()?;
    file.flush()
        .await
        .map_err(|_| S3RequestError::internal("could not flush upload spool"))?;
    Ok((spool, format!("{:x}", hasher.finalize())))
}

/// Collect a small request body into memory, enforcing the declared
/// Content-Length exactly. Used for bodies the gateway must parse before
/// dispatch (DeleteObjects); the runtime body limit bounds them from above.
pub(super) async fn collect_body<S>(
    mut body: S,
    expected_len: u64,
) -> Result<Vec<u8>, S3RequestError>
where
    S: Stream<Item = Result<Bytes, axum::Error>> + Unpin,
{
    let mut collected = Vec::new();
    let mut length = LengthGuard::new(expected_len);
    while let Some(chunk) = body.next().await {
        let chunk = chunk.map_err(|_| body_chunk_error())?;
        length.accept(chunk.len())?;
        collected.extend_from_slice(&chunk);
    }
    length.finish()?;
    Ok(collected)
}
