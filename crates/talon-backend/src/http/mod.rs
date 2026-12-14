//! Minimal HTTP abstraction for backend stores.
//!
//! Backend implementations ([`crate::s3`] etc.) issue ranged GETs and HEADs
//! against an object-store REST endpoint. To keep the crate dependency-light and
//! **offline-testable**, they are generic over this [`HttpClient`] trait rather
//! than bound to a concrete HTTP library: production wires a real client
//! (reqwest/hyper), tests inject a mock that returns canned responses and
//! asserts on the constructed [`HttpRequest`].

pub mod delay;
mod dns;
pub mod endpoint;
pub mod reqwest_client;

use async_trait::async_trait;
use bytes::Bytes;
use futures::Stream;
use rustls::pki_types::pem::PemObject;
use rustls::pki_types::CertificateDer;
use std::path::Path;
use std::pin::Pin;
use talon_core::RequestId;

/// Load and validate additional PEM-encoded CA root certificates from `path`.
///
/// Rejects unreadable files, malformed PEM blocks, malformed X.509 DER payloads,
/// and files containing zero certificates so misconfigured trust bundles fail
/// fast with the bundle path, certificate index, and parse cause rather than
/// surfacing a generic HTTP client builder error later.
pub(crate) fn load_ca_certificates_from_path(
    path: &Path,
) -> Result<Vec<CertificateDer<'static>>, String> {
    let iter = CertificateDer::pem_file_iter(path)
        .map_err(|err| format!("failed to open CA bundle {}: {err}", path.display()))?;
    let mut certs = Vec::new();
    let mut validator = rustls::RootCertStore::empty();
    for (idx, item) in iter.enumerate() {
        let cert = item.map_err(|err| {
            format!(
                "invalid PEM certificate #{idx} in {}: {err}",
                path.display()
            )
        })?;
        validator.add(cert.clone()).map_err(|err| {
            format!(
                "invalid DER certificate #{idx} in {}: {err}",
                path.display()
            )
        })?;
        certs.push(cert);
    }
    if certs.is_empty() {
        return Err(format!(
            "CA bundle {} contains no PEM certificates",
            path.display()
        ));
    }
    Ok(certs)
}

/// Load extra PEM root certificates configured via standard `SSL_CERT_FILE`.
pub(crate) fn load_env_ca_certificates() -> Result<Vec<CertificateDer<'static>>, String> {
    let Some(path) = std::env::var_os("SSL_CERT_FILE") else {
        return Ok(Vec::new());
    };
    if path.is_empty() {
        return Ok(Vec::new());
    }
    load_ca_certificates_from_path(Path::new(&path))
}

tokio::task_local! {
    /// The Worker frame ID, scoped to a request and its origin operations.
    pub static WORKER_REQUEST_ID: Option<RequestId>;
}

/// Return the frame ID for an origin operation initiated by a Worker request.
pub fn worker_request_id() -> Option<RequestId> {
    WORKER_REQUEST_ID.try_with(|id| *id).ok().flatten()
}

/// Return a log-safe reason for a recognized origin transport failure.
pub fn transport_failure_reason(error: &str) -> Option<&str> {
    matches!(
        error,
        "origin DNS lookup failed"
            | "origin TCP connect failed"
            | "origin TLS handshake/certificate verification failed"
            | "origin HTTP write failed"
    )
    .then_some(error)
}

/// An HTTP method (only the verbs the backends need).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Method {
    /// GET, used for ranged object reads.
    Get,
    /// HEAD, used to fetch size + etag without the body.
    Head,
    /// PUT, used to upload a whole object (write-through, #226).
    Put,
    /// POST, used for multipart create and completion requests.
    Post,
    /// DELETE, used to remove an object.
    Delete,
}

/// An outgoing HTTP request built by a backend.
#[derive(Clone, PartialEq, Eq)]
pub struct HttpRequest {
    /// Request method.
    pub method: Method,
    /// Fully-qualified URL.
    pub url: String,
    /// Header name/value pairs (in insertion order).
    pub headers: Vec<(String, String)>,
    /// Request body. Empty for GET/HEAD/DELETE; carries the object bytes for PUT.
    pub body: bytes::Bytes,
}

impl std::fmt::Debug for HttpRequest {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let url = self.url.split_once('?').map_or_else(
            || self.url.clone(),
            |(base, _)| format!("{base}?[REDACTED]"),
        );
        let header_names = self
            .headers
            .iter()
            .map(|(name, _)| name.as_str())
            .collect::<Vec<_>>();
        formatter
            .debug_struct("HttpRequest")
            .field("method", &self.method)
            .field("url", &url)
            .field("header_names", &header_names)
            .field("body_len", &self.body.len())
            .finish()
    }
}

impl HttpRequest {
    /// Build a request with no body (GET/HEAD/DELETE).
    pub fn new(method: Method, url: String, headers: Vec<(String, String)>) -> Self {
        Self {
            method,
            url,
            headers,
            body: bytes::Bytes::new(),
        }
    }

    /// Build a request carrying a body (PUT).
    pub fn with_body(
        method: Method,
        url: String,
        headers: Vec<(String, String)>,
        body: bytes::Bytes,
    ) -> Self {
        Self {
            method,
            url,
            headers,
            body,
        }
    }

    /// Look up the first header value with a case-insensitive name match.
    pub fn header(&self, name: &str) -> Option<&str> {
        self.headers
            .iter()
            .find(|(k, _)| k.eq_ignore_ascii_case(name))
            .map(|(_, v)| v.as_str())
    }
}

/// An HTTP response returned to a backend.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HttpResponse {
    /// HTTP status code.
    pub status: u16,
    /// Response headers.
    pub headers: Vec<(String, String)>,
    /// Response body (empty for HEAD).
    pub body: bytes::Bytes,
}

/// Streaming HTTP response used when buffering an object body is not allowed.
pub struct HttpStreamResponse {
    /// HTTP status code.
    pub status: u16,
    /// Response headers.
    pub headers: Vec<(String, String)>,
    /// Demand-driven response body chunks.
    pub body: Pin<Box<dyn Stream<Item = Result<Bytes, String>> + Send>>,
}

/// Single-use, demand-driven outgoing request body.
pub type HttpRequestBody = Pin<Box<dyn Stream<Item = Result<Bytes, String>> + Send>>;

impl HttpStreamResponse {
    /// Look up the first response header value (case-insensitive).
    pub fn header(&self, name: &str) -> Option<&str> {
        self.headers
            .iter()
            .find(|(key, _)| key.eq_ignore_ascii_case(name))
            .map(|(_, value)| value.as_str())
    }

    /// Whether the status is in the 2xx range.
    pub fn is_success(&self) -> bool {
        (200..300).contains(&self.status)
    }
}

impl HttpResponse {
    /// Look up the first response header value (case-insensitive).
    pub fn header(&self, name: &str) -> Option<&str> {
        self.headers
            .iter()
            .find(|(k, _)| k.eq_ignore_ascii_case(name))
            .map(|(_, v)| v.as_str())
    }

    /// Whether the status is in the 2xx range.
    pub fn is_success(&self) -> bool {
        (200..300).contains(&self.status)
    }
}

/// Extract the bytes for a ranged GET of `[offset, offset+len)` from a response,
/// correcting for servers that ignore the `Range` header (issues #117, #161).
///
/// - **206 Partial Content**: the body is the requested range. `content_range`
///   (the `Content-Range` header, if any) is validated to start at `offset`, so
///   a server that returns 206 but ignores the offset is rejected. A body whose
///   length equals `len` is accepted; a *longer* body is rejected. A *shorter*
///   body is accepted only when `Content-Range` shows it is the tail of the
///   object (`end == total-1` and `offset+got == total`) — i.e. the requested
///   range legitimately ran past EOF (the last block of an object whose size is
///   not a multiple of the block size). Without that evidence a short 206 is a
///   truncated read and is rejected.
/// - **200 OK**: the server ignored `Range` and returned the **whole object**.
///   We slice the full body at `[offset, offset+len)` (clamped at EOF) so the
///   caller always receives exactly the requested window rather than the object
///   head.
///
/// Any other status is the caller's responsibility (404/errors handled there);
/// this is only invoked for 200/206.
/// Errors describe the validation failure without embedding raw response headers.
pub fn range_body(
    status: u16,
    body: bytes::Bytes,
    offset: u64,
    len: u64,
    content_range: Option<&str>,
) -> Result<bytes::Bytes, String> {
    match status {
        206 => {
            // If the server sent Content-Range, verify it starts at the offset
            // we asked for. A server that returns 206 but ignores the offset
            // (bytes [0,len) instead of [offset,offset+len)) would otherwise be
            // cached as the requested window — silent corruption.
            let parsed = content_range.map(parse_content_range).transpose()?;
            if let Some(ContentRange { start, .. }) = parsed {
                if start != offset {
                    return Err(format!(
                        "ranged GET returned 206 Content-Range starting at {start}, expected {offset}"
                    ));
                }
            }
            let got = body.len() as u64;
            if got == len {
                return Ok(body);
            }
            if got > len {
                // More bytes than requested — the server misbehaved; trimming
                // could hide a range mismatch, so reject rather than guess.
                return Err(format!(
                    "ranged GET returned 206 with {got} bytes, more than the requested {len}"
                ));
            }
            // Short body: acceptable only if it is the tail of the object (the
            // requested range legitimately extends past EOF, e.g. the last block
            // of an object whose size is not a multiple of the block size). We
            // trust that when Content-Range reports the response reaches the last
            // byte of the object (end == total-1). Without Content-Range we
            // cannot distinguish EOF from a truncated read, so reject.
            match parsed {
                Some(ContentRange {
                    end,
                    total: Some(total),
                    ..
                }) if end.checked_add(1) == Some(total)
                    && offset.checked_add(got) == Some(total) =>
                {
                    Ok(body)
                }
                _ => Err(format!(
                    "ranged GET returned 206 with {got} bytes, expected {len} \
                     (not an object-end short read)"
                )),
            }
        }
        200 => {
            // Whole object returned; slice out the requested window.
            let start = usize::try_from(offset)
                .unwrap_or(usize::MAX)
                .min(body.len());
            let end = offset
                .checked_add(len)
                .and_then(|e| usize::try_from(e).ok())
                .unwrap_or(usize::MAX)
                .min(body.len());
            Ok(body.slice(start..end))
        }
        other => Err(format!("range_body called with unexpected status {other}")),
    }
}

/// A parsed `Content-Range: bytes <start>-<end>/<total>` header (RFC 7233).
pub(crate) struct ContentRange {
    pub(crate) start: u64,
    pub(crate) end: u64,
    /// The object's total length, or `None` if the server sent `*`.
    total: Option<u64>,
}

/// Parse a `Content-Range` response header value. Accepts `bytes 0-99/1234` and
/// `bytes 0-99/*`; rejects anything else.
pub(crate) fn parse_content_range(value: &str) -> Result<ContentRange, String> {
    let malformed = || "malformed Content-Range".to_owned();
    let rest = value.trim().strip_prefix("bytes ").ok_or_else(malformed)?;
    let (range, total) = rest.split_once('/').ok_or_else(malformed)?;
    let (start, end) = range.split_once('-').ok_or_else(malformed)?;
    let start = start.trim().parse::<u64>().map_err(|_| malformed())?;
    let end = end.trim().parse::<u64>().map_err(|_| malformed())?;
    if end < start {
        return Err(malformed());
    }
    let total = match total.trim() {
        "*" => None,
        t => Some(t.parse::<u64>().map_err(|_| malformed())?),
    };
    Ok(ContentRange { start, end, total })
}

/// Parse an HTTP `Content-Range` header into `(start, end, total)` for fuzzing.
#[cfg(feature = "fuzzing")]
pub fn fuzz_parse_content_range(value: &str) -> Result<(u64, u64, Option<u64>), String> {
    let range = parse_content_range(value)?;
    Ok((range.start, range.end, range.total))
}

/// Whether a mutation failed before dispatch or could have reached the origin.
#[derive(Debug, thiserror::Error)]
pub enum HttpMutationError {
    /// The origin request was never dispatched.
    #[error("{0}")]
    BeforeDispatch(String),
    /// The transport could not confirm the outcome of the request.
    #[error("{0}")]
    Unconfirmed(String),
}

/// An async HTTP transport a backend uses to talk to its origin store.
#[async_trait]
pub trait HttpClient: Send + Sync {
    /// Execute `req` and return the response, or an error string on transport
    /// failure (DNS/connect/timeout).
    async fn execute(&self, req: HttpRequest) -> Result<HttpResponse, String>;

    /// Execute an origin mutation and preserve known pre-dispatch failures.
    async fn execute_mutation(&self, req: HttpRequest) -> Result<HttpResponse, HttpMutationError> {
        self.execute(req)
            .await
            .map_err(HttpMutationError::Unconfirmed)
    }

    /// Execute without buffering the response body.
    ///
    /// The compatibility default converts an existing buffered implementation
    /// into one chunk. Network clients must override this for object gateways.
    async fn execute_stream(&self, req: HttpRequest) -> Result<HttpStreamResponse, String> {
        let response = self.execute(req).await?;
        Ok(HttpStreamResponse {
            status: response.status,
            headers: response.headers,
            body: Box::pin(futures::stream::once(async move { Ok(response.body) })),
        })
    }

    /// Execute a request whose body is streamed from `path`.
    ///
    /// Implementations must send exactly `len` bytes with bounded memory. The
    /// default rejects the operation instead of reading the complete file.
    async fn execute_file(
        &self,
        req: HttpRequest,
        path: &Path,
        len: u64,
    ) -> Result<HttpResponse, String> {
        let _ = (req, path, len);
        Err("HTTP client does not support streamed file bodies".to_string())
    }

    /// Execute a request with a single-use streaming body.
    ///
    /// Implementations must not retry or eagerly collect `body`. Exactly `len`
    /// bytes must be forwarded before the origin response is accepted.
    async fn execute_body(
        &self,
        req: HttpRequest,
        body: HttpRequestBody,
        len: u64,
    ) -> Result<HttpResponse, String> {
        let _ = (req, body, len);
        Err("HTTP client does not support streamed request bodies".to_string())
    }

    /// Execute a single-use mutation body and preserve known pre-dispatch failures.
    async fn execute_mutation_body(
        &self,
        req: HttpRequest,
        body: HttpRequestBody,
        len: u64,
    ) -> Result<HttpResponse, HttpMutationError> {
        self.execute_body(req, body, len)
            .await
            .map_err(HttpMutationError::Unconfirmed)
    }
}

#[cfg(test)]
mod tests {
    use super::range_body;
    use bytes::Bytes;

    #[test]
    fn partial_206_is_trusted_when_full_length() {
        let body = Bytes::from(vec![7u8; 100]);
        let out = range_body(206, body.clone(), 256, 100, None).unwrap();
        assert_eq!(out, body);
    }

    #[test]
    fn short_206_without_content_range_is_rejected() {
        // A 206 shorter than requested, with no Content-Range to prove it's the
        // object tail, is a truncated read and must be rejected.
        let body = Bytes::from(vec![7u8; 50]);
        assert!(range_body(206, body, 0, 100, None).is_err());
    }

    #[test]
    fn short_206_at_object_end_is_accepted() {
        // Last block of a 300-byte object: request [256, 512) (len 256) but only
        // 44 bytes remain. A compliant server answers 206 with Content-Range
        // bytes 256-299/300 and 44 bytes — this must be accepted, not rejected
        // (issue #161: previously the last block of every non-aligned object
        // failed on range-honoring stores).
        let body = Bytes::from(vec![9u8; 44]);
        let out = range_body(206, body.clone(), 256, 256, Some("bytes 256-299/300")).unwrap();
        assert_eq!(out, body);
    }

    #[test]
    fn short_206_not_at_object_end_is_rejected() {
        // A short 206 whose Content-Range does NOT reach the object end is a
        // genuine truncated read.
        let body = Bytes::from(vec![9u8; 50]);
        assert!(range_body(206, body, 0, 100, Some("bytes 0-49/1000")).is_err());
    }

    #[test]
    fn over_long_206_is_rejected() {
        let body = Bytes::from(vec![9u8; 150]);
        assert!(range_body(206, body, 0, 100, Some("bytes 0-149/1000")).is_err());
    }

    #[test]
    fn offset_ignoring_206_is_rejected() {
        // Server returned 206 but the range starts at 0, not the requested 256.
        let body = Bytes::from(vec![9u8; 100]);
        assert!(range_body(206, body, 256, 100, Some("bytes 0-99/1000")).is_err());
    }

    #[test]
    fn honored_206_with_matching_content_range_is_accepted() {
        let body = Bytes::from(vec![9u8; 100]);
        let out = range_body(206, body.clone(), 256, 100, Some("bytes 256-355/1000")).unwrap();
        assert_eq!(out, body);
    }

    #[test]
    fn malformed_content_range_is_rejected() {
        let body = Bytes::from(vec![9u8; 100]);
        let error = range_body(206, body, 256, 100, Some("not-a-range?sig=private")).unwrap_err();
        assert_eq!(error, "malformed Content-Range");
    }

    #[test]
    fn content_range_with_unknown_total_short_read_is_rejected() {
        // total == "*" means we can't prove EOF, so a short body is rejected.
        let body = Bytes::from(vec![9u8; 50]);
        assert!(range_body(206, body, 0, 100, Some("bytes 0-49/*")).is_err());
    }

    #[test]
    fn whole_object_200_is_sliced_to_the_requested_window() {
        // Server ignored Range and returned a 300-byte whole object; a request
        // for [100, 200) must yield bytes 100..200, not the object head.
        let object: Vec<u8> = (0..255u8).cycle().take(300).collect();
        let body = Bytes::from(object.clone());
        let out = range_body(200, body, 100, 100, None).unwrap();
        assert_eq!(out.len(), 100);
        assert_eq!(&out[..], &object[100..200]);
    }

    #[test]
    fn whole_object_200_final_block_clamps_at_eof() {
        // Requested window runs past the object end; return what remains.
        let object: Vec<u8> = (0..255u8).cycle().take(300).collect();
        let body = Bytes::from(object.clone());
        let out = range_body(200, body, 256, 256, None).unwrap();
        assert_eq!(&out[..], &object[256..300]);
    }

    #[test]
    fn whole_object_200_offset_past_eof_is_empty() {
        let body = Bytes::from(vec![1u8; 100]);
        let out = range_body(200, body, 500, 100, None).unwrap();
        assert!(out.is_empty());
    }

    #[test]
    fn ca_bundle_loader_rejects_missing_empty_and_malformed_pem() {
        let dir = tempfile::tempdir().unwrap();
        let missing = dir.path().join("missing.pem");
        assert!(super::load_ca_certificates_from_path(&missing).is_err());

        let empty = dir.path().join("empty.pem");
        std::fs::write(&empty, b"").unwrap();
        assert!(super::load_ca_certificates_from_path(&empty).is_err());

        let malformed = dir.path().join("malformed.pem");
        std::fs::write(
            &malformed,
            b"-----BEGIN CERTIFICATE-----\n@@@not-base64@@@\n-----END CERTIFICATE-----\n",
        )
        .unwrap();
        assert!(super::load_ca_certificates_from_path(&malformed).is_err());
    }

    const TEST_VALID_CA_PEM: &str = "\
-----BEGIN CERTIFICATE-----
MIIBhTCCASugAwIBAgIUTFxa3m03Ac+1rz4AzYG0OWr0xsgwCgYIKoZIzj0EAwIw
GDEWMBQGA1UEAwwNdGFsb24tdGVzdC1jYTAeFw0yNjEyMTQxMDAzNDdaFw0zNjEy
MTExMDAzNDdaMBgxFjAUBgNVBAMMDXRhbG9uLXRlc3QtY2EwWTATBgcqhkjOPQIB
BggqhkjOPQMBBwNCAATtAOiSSJAxUTfpeZbxr3hB8ecf2HISW2neJ4S0O/5ucfbZ
dlAtBKBofJREv5eiBM6Z503VQb4kbw9Cs4HR85qpo1MwUTAdBgNVHQ4EFgQU2Ayq
bTBsPSQH+KS5ySsZ+776OK8wHwYDVR0jBBgwFoAU2AyqbTBsPSQH+KS5ySsZ+776
OK8wDwYDVR0TAQH/BAUwAwEB/zAKBggqhkjOPQQDAgNIADBFAiEArkvIeuvhpcYb
6pjbtsJq+I2F4K+3M70/rEKkyAvChwkCICKrnoybM54X8cYW0IBLcK8r1ajQjSl4
23y11YD+NxW+
-----END CERTIFICATE-----
";

    #[test]
    fn ca_bundle_loader_parses_valid_pem_certificate() {
        let dir = tempfile::tempdir().unwrap();
        let pem_path = dir.path().join("ca.pem");
        std::fs::write(&pem_path, TEST_VALID_CA_PEM).unwrap();
        let certs = super::load_ca_certificates_from_path(&pem_path).unwrap();
        assert_eq!(certs.len(), 1);
        let reqwest_cert = reqwest::Certificate::from_der(certs[0].as_ref()).unwrap();
        reqwest::Client::builder()
            .add_root_certificate(reqwest_cert)
            .build()
            .expect("validated CA certificate must build reqwest client cleanly");
    }

    #[test]
    fn ca_bundle_loader_rejects_malformed_der_with_path_index_and_cause() {
        let dir = tempfile::tempdir().unwrap();

        // Valid PEM base64 wrapping truncated/malformed DER bytes at index #0.
        let bad_single = dir.path().join("bad-der.pem");
        std::fs::write(
            &bad_single,
            b"-----BEGIN CERTIFICATE-----\nMIIB\n-----END CERTIFICATE-----\n",
        )
        .unwrap();
        let err = super::load_ca_certificates_from_path(&bad_single).unwrap_err();
        assert!(
            err.contains(&bad_single.display().to_string()),
            "error must include CA bundle path: {err}"
        );
        assert!(
            err.contains("#0"),
            "error must include failing certificate index #0: {err}"
        );
        assert!(
            err.contains("DER") && !err.ends_with(": "),
            "error must include DER validation cause: {err}"
        );

        // Valid CA at #0 followed by malformed DER at #1.
        let bad_second = dir.path().join("bad-second-der.pem");
        std::fs::write(
            &bad_second,
            format!(
                "{TEST_VALID_CA_PEM}-----BEGIN CERTIFICATE-----\nMIIB\n-----END CERTIFICATE-----\n"
            ),
        )
        .unwrap();
        let err2 = super::load_ca_certificates_from_path(&bad_second).unwrap_err();
        assert!(
            err2.contains(&bad_second.display().to_string()),
            "error must include CA bundle path: {err2}"
        );
        assert!(
            err2.contains("#1"),
            "error must include failing certificate index #1: {err2}"
        );
    }
}
