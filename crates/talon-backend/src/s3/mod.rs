//! S3 (and S3-compatible) [`BackendStore`] implementation.
//!
//! Fetches block/page ranges via S3 **ranged GET** and object metadata via
//! **HEAD**, mapping the ETag to a [`Version`] so a source update invalidates
//! the cache key. The store is generic over an [`HttpClient`] so request
//! construction, range-header formatting, endpoint/vhost URL building, and
//! response parsing are all unit-testable without network access; a real client
//! is injected in production.
//!
//! Service-authenticated requests use AWS Signature v4 (see [`crate::sigv4`]).
//! Explicit request-scoped entry points instead preserve an origin-issued
//! presigned query and never consult [`S3Credentials`]. Endpoints are
//! configurable so MinIO/Ceph and other S3-compatible stores work.

use std::io::{Read, Take};
use std::path::{Path, PathBuf};
use std::sync::Arc;

use async_trait::async_trait;
use sha2::{Digest, Sha256};
use talon_core::{
    BackendStore, Error, ListPage, ListedObject, ObjectId, ObjectStat, Result, Version,
};

pub use crate::credentials::S3Credentials;
use crate::http::{
    HttpClient, HttpRequest, HttpRequestBody, HttpResponse, HttpStreamResponse, Method,
};

mod diagnostics;
mod raw;
#[cfg(test)]
mod tests;

pub use diagnostics::capture_read_diagnostic;
pub(crate) use diagnostics::error_response_details;
use diagnostics::{
    etag_to_version, record_read_diagnostic, response_diagnostic, response_error, validation_error,
};

/// Validated S3 multipart request metadata supplied by a protocol adapter.
#[derive(Clone, Copy)]
pub struct S3MultipartRequest<'a> {
    /// Origin method for the multipart operation.
    pub method: Method,
    /// Canonical destination object.
    pub object: &'a ObjectId,
    /// Percent-encoded multipart query without the leading question mark.
    pub query: &'a str,
    /// Sanitized provider headers to sign and forward.
    pub headers: &'a [(String, String)],
}

/// One ListObjectsV2 page request.
#[derive(Debug, Clone, Copy)]
pub struct S3ListRequest<'a> {
    /// Bucket to list.
    pub bucket: &'a str,
    /// Key prefix, empty for the whole bucket.
    pub prefix: &'a str,
    /// Grouping delimiter.
    pub delimiter: Option<&'a str>,
    /// Token from the previous page.
    pub continuation_token: Option<&'a str>,
    /// Page size, capped at 1000.
    pub max_keys: u32,
    /// Encoding of the keys in the response.
    pub encoding_type: Option<&'a str>,
    /// Whether the response names each object's owner. `None` leaves the
    /// parameter out.
    pub fetch_owner: Option<bool>,
}

/// Percent-encode a query value.
///
/// The URL is signed after this, and SigV4 canonicalizes the query itself, so
/// this only has to produce a valid URL. `/` is escaped because a listing
/// prefix contains slashes and an unescaped one would change the request path.
fn encode_query_value(s: &str) -> String {
    let mut out = String::with_capacity(s.len());
    for &b in s.as_bytes() {
        match b {
            b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'-' | b'_' | b'.' | b'~' => {
                out.push(b as char)
            }
            _ => out.push_str(&format!("%{b:02X}")),
        }
    }
    out
}

/// S3 credentials + endpoint configuration.
#[derive(Debug, Clone)]
pub struct S3Config {
    /// Region (e.g. `us-east-1`).
    pub region: String,
    /// Endpoint host, e.g. `s3.us-east-1.amazonaws.com` or a MinIO host.
    pub endpoint: String,
    /// Use path-style (`endpoint/bucket/key`) instead of virtual-host style
    /// (`bucket.endpoint/key`). Required by most S3-compatible stores.
    pub path_style: bool,
    /// `https` when true, `http` otherwise.
    pub tls: bool,
}

impl S3Config {
    /// A default AWS-style config for a region.
    pub fn aws(region: impl Into<String>) -> Self {
        let region = region.into();
        let suffix = if region.starts_with("cn-") {
            "amazonaws.com.cn"
        } else {
            "amazonaws.com"
        };
        let endpoint = format!("s3.{region}.{suffix}");
        Self {
            region,
            endpoint,
            path_style: false,
            tls: true,
        }
    }
}

/// An origin-issued S3 presigned query, preserved byte-for-byte after an
/// optional leading `?`.
#[derive(Clone, PartialEq, Eq)]
pub struct S3PresignedQuery(String);

impl S3PresignedQuery {
    /// Validate the credential shape without verifying its signature.
    pub fn new(raw: impl Into<String>) -> std::result::Result<Self, String> {
        let raw = raw.into();
        let query = raw.strip_prefix('?').unwrap_or(&raw);
        if query.is_empty()
            || query.contains('#')
            || query.bytes().any(|byte| byte.is_ascii_control())
        {
            return Err("S3 presigned query credential is malformed".into());
        }
        for required in [
            "X-Amz-Algorithm",
            "X-Amz-Credential",
            "X-Amz-Date",
            "X-Amz-Expires",
            "X-Amz-SignedHeaders",
            "X-Amz-Signature",
        ] {
            if !url::form_urlencoded::parse(query.as_bytes()).any(|(key, _)| key == required) {
                return Err("S3 presigned query credential is incomplete".into());
            }
        }
        Ok(Self(query.to_owned()))
    }

    /// Access the exact raw query for origin request construction.
    pub fn expose_secret(&self) -> &str {
        &self.0
    }
}

impl std::fmt::Debug for S3PresignedQuery {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str("S3PresignedQuery([REDACTED])")
    }
}

/// An S3 `BackendStore` over a pluggable HTTP client.
pub struct S3Backend {
    config: S3Config,
    credentials: Arc<dyn crate::credentials::ProvideS3Credentials>,
    http: Arc<dyn HttpClient>,
}

impl S3Backend {
    /// Construct a backend from config, fixed credentials, and an HTTP client.
    pub fn new(config: S3Config, creds: S3Credentials, http: Arc<dyn HttpClient>) -> Self {
        Self::with_credentials_provider(
            config,
            Arc::new(crate::credentials::StaticS3Credentials::new(creds)),
            http,
        )
    }

    /// Construct a backend whose credentials come from a snapshot provider
    /// (static or background-refreshed workload identity).
    pub fn with_credentials_provider(
        config: S3Config,
        credentials: Arc<dyn crate::credentials::ProvideS3Credentials>,
        http: Arc<dyn HttpClient>,
    ) -> Self {
        Self {
            config,
            credentials,
            http,
        }
    }

    /// Build the object URL for `obj` (scheme + host + key), honoring
    /// path-style vs virtual-host style.
    pub fn object_url(&self, obj: &ObjectId) -> String {
        let scheme = if self.config.tls { "https" } else { "http" };
        let key = obj.object_path.trim_start_matches('/');
        if self.config.path_style {
            format!("{scheme}://{}/{}/{}", self.config.endpoint, obj.bucket, key)
        } else {
            format!("{scheme}://{}.{}/{}", obj.bucket, self.config.endpoint, key)
        }
    }

    /// Build the bucket URL (no key), used by listing and bucket sub-resources.
    ///
    /// Both styles end in a path segment, like [`Self::object_url`]: virtual-host
    /// addressing puts the bucket in the host, leaving the root path, which must
    /// still be written. Callers append `?query`, and a URL whose authority ran
    /// straight into `?` would carry the query into the signed `Host` header.
    pub fn bucket_url(&self, bucket: &str) -> String {
        let scheme = if self.config.tls { "https" } else { "http" };
        if self.config.path_style {
            format!("{scheme}://{}/{bucket}", self.config.endpoint)
        } else {
            format!("{scheme}://{bucket}.{}/", self.config.endpoint)
        }
    }

    /// Parse a `ListObjectsV2` response body.
    ///
    /// `<Contents>` blocks are isolated before reading `<Key>`/`<Size>`, so a
    /// record's fields cannot be paired with a neighbour's. Keys are unescaped:
    /// a key containing `&` arrives as `&amp;` and would otherwise name a
    /// different object.
    pub fn parse_list_response(body: &str) -> Result<ListPage> {
        Self::parse_list_response_with_diagnostic(body, |_| {})
    }

    fn parse_list_response_with_diagnostic(
        body: &str,
        record_failure: impl Fn(&'static str),
    ) -> Result<ListPage> {
        let objects = crate::xml::blocks(body, "Contents")
            .into_iter()
            .map(|record| {
                let key = crate::xml::element(record, "Key")
                    .map(crate::xml::unescape)
                    .ok_or_else(|| {
                        let reason = "S3 listing entry has no <Key>";
                        record_failure(reason);
                        Error::Backend(reason.into())
                    })?;
                let size = crate::xml::element(record, "Size")
                    .and_then(|v| v.trim().parse::<u64>().ok())
                    .ok_or_else(|| {
                        record_failure("S3 listing entry has no usable <Size>");
                        Error::Backend(format!("S3 listing entry {key} has no usable <Size>"))
                    })?;
                Ok(ListedObject { key, size })
            })
            .collect::<Result<Vec<_>>>()?;

        // Only trust the continuation token when IsTruncated says there is
        // more; S3 may echo a token on the final page.
        let truncated = crate::xml::element(body, "IsTruncated")
            .map(|v| v.trim().eq_ignore_ascii_case("true"))
            .unwrap_or(false);
        let next = if truncated {
            crate::xml::element(body, "NextContinuationToken")
                .map(crate::xml::unescape)
                .filter(|t| !t.is_empty())
        } else {
            None
        };
        Ok(ListPage { objects, next })
    }

    /// Format an HTTP `Range` header value for `[offset, offset+len)`.
    ///
    /// `len` must be `> 0` (callers guard this in `fetch_range`). A zero or
    /// overflowing `len` is clamped with checked arithmetic so this public
    /// helper can never underflow/overflow into a bogus `bytes=` range (#167):
    /// a zero `len` yields the single byte at `offset`, and an overflowing end
    /// saturates at `u64::MAX`.
    pub fn range_header(offset: u64, len: u64) -> String {
        // Inclusive end = offset + len - 1, guarded against under/overflow: a
        // zero len yields the single byte at `offset`, and an overflowing end
        // saturates at u64::MAX.
        let span = len.saturating_sub(1);
        let end = offset.saturating_add(span);
        format!("bytes={offset}-{end}")
    }

    /// Build the ranged GET request for a fetch (exposed for testing).
    ///
    /// When `if_match` is set, adds an `If-Match` header so the origin returns
    /// `412 Precondition Failed` if the object was overwritten since the version
    /// was resolved (issue #163).
    pub fn build_get(&self, obj: &ObjectId, offset: u64, len: u64) -> HttpRequest {
        self.build_get_if_match(obj, offset, len, None)
    }

    /// Build the ranged GET request with an optional `If-Match` precondition.
    pub fn build_get_if_match(
        &self,
        obj: &ObjectId,
        offset: u64,
        len: u64,
        if_match: Option<&Version>,
    ) -> HttpRequest {
        self.get_request(obj, offset, len, if_match, self.session_headers())
    }

    fn get_request(
        &self,
        obj: &ObjectId,
        offset: u64,
        len: u64,
        if_match: Option<&Version>,
        session_headers: Vec<(String, String)>,
    ) -> HttpRequest {
        let mut headers = vec![("Range".to_string(), Self::range_header(offset, len))];
        headers.extend(session_headers);
        if let Some(version) = if_match {
            // S3 echoes the ETag with surrounding quotes; send it quoted.
            headers.push(("If-Match".to_string(), format!("\"{}\"", version.as_str())));
        }
        HttpRequest {
            method: Method::Get,
            url: self.object_url(obj),
            headers,
            body: bytes::Bytes::new(),
        }
    }

    /// Build the HEAD request for a stat (exposed for testing).
    pub fn build_head(&self, obj: &ObjectId) -> HttpRequest {
        HttpRequest::new(Method::Head, self.object_url(obj), self.session_headers())
    }

    /// Build the whole-object PUT request (exposed for testing).
    ///
    /// When `if_match` is set, adds an `If-Match` header so the origin rejects the
    /// write with `412` if the object changed since it was read (#226).
    pub fn build_put(
        &self,
        obj: &ObjectId,
        body: bytes::Bytes,
        if_match: Option<&Version>,
    ) -> HttpRequest {
        self.put_request(obj, body, if_match, self.session_headers())
    }

    /// Build the DELETE request (exposed for testing).
    pub fn build_delete(&self, obj: &ObjectId) -> HttpRequest {
        HttpRequest::new(Method::Delete, self.object_url(obj), self.session_headers())
    }

    fn put_request(
        &self,
        obj: &ObjectId,
        body: bytes::Bytes,
        if_match: Option<&Version>,
        session_headers: Vec<(String, String)>,
    ) -> HttpRequest {
        let mut headers = vec![("Content-Length".to_string(), body.len().to_string())];
        headers.extend(session_headers);
        if let Some(version) = if_match {
            headers.push(("If-Match".to_string(), format!("\"{}\"", version.as_str())));
        }
        HttpRequest::with_body(Method::Put, self.object_url(obj), headers, body)
    }

    /// Prepare credentials before building the request or hashing a file. The
    /// unsigned request uses no credential snapshot. SigV4 stamps the session
    /// token and signs with one snapshot taken after any asynchronous hashing.
    async fn prepare_and_sign(
        &self,
        payload: PayloadHash<'_>,
        build: impl FnOnce() -> HttpRequest,
    ) -> std::result::Result<HttpRequest, String> {
        self.credentials.prepare().await?;
        let file_hash;
        let payload_hash = match payload {
            PayloadHash::Buffered => None,
            PayloadHash::Precomputed(hash) => Some(hash),
            PayloadHash::File { path, len } => {
                let path = path.to_path_buf();
                file_hash = tokio::task::spawn_blocking(move || hash_file(path, len))
                    .await
                    .map_err(|error| format!("S3 payload hashing task failed: {error}"))??;
                Some(file_hash.as_str())
            }
        };
        let mut request = build();
        let date = crate::sigv4::AmzDate::from_system_time(std::time::SystemTime::now());
        let creds = self.credentials.current();
        let region = &self.config.region;
        match payload_hash {
            Some(hash) => crate::sigv4::sign_request_with_payload_hash(
                &mut request,
                &creds,
                region,
                "s3",
                &date,
                hash,
            ),
            None => crate::sigv4::sign_request(&mut request, &creds, region, "s3", &date),
        }
        Ok(request)
    }

    fn session_headers(&self) -> Vec<(String, String)> {
        self.credentials
            .current()
            .session_token
            .as_ref()
            .map(|token| vec![("x-amz-security-token".to_string(), token.clone())])
            .unwrap_or_default()
    }
    fn build_streamed_put(&self, obj: &ObjectId, len: u64) -> HttpRequest {
        HttpRequest::new(
            Method::Put,
            self.object_url(obj),
            vec![("Content-Length".to_string(), len.to_string())],
        )
    }
}

enum PayloadHash<'a> {
    Buffered,
    Precomputed(&'a str),
    File { path: &'a Path, len: u64 },
}

fn hash_file(path: PathBuf, len: u64) -> std::result::Result<String, String> {
    let file = std::fs::File::open(&path)
        .map_err(|error| format!("open {} for hashing: {error}", path.display()))?;
    let mut reader: Take<std::fs::File> = file.take(len);
    let mut hasher = Sha256::new();
    let mut buffer = vec![0u8; 1024 * 1024];
    let mut read_len = 0u64;
    loop {
        let count = reader
            .read(&mut buffer)
            .map_err(|error| format!("hash {}: {error}", path.display()))?;
        if count == 0 {
            break;
        }
        hasher.update(&buffer[..count]);
        read_len += count as u64;
    }
    if read_len != len {
        return Err(format!(
            "{} ended after {read_len} bytes while hashing {len} bytes",
            path.display()
        ));
    }
    Ok(format!("{:x}", hasher.finalize()))
}

#[async_trait]
impl BackendStore for S3Backend {
    async fn fetch_range(&self, obj: &ObjectId, offset: u64, len: u64) -> Result<bytes::Bytes> {
        self.fetch_range_if_match(obj, offset, len, None).await
    }

    async fn fetch_range_if_match(
        &self,
        obj: &ObjectId,
        offset: u64,
        len: u64,
        if_match: Option<&Version>,
    ) -> Result<bytes::Bytes> {
        if len == 0 {
            return Ok(bytes::Bytes::new());
        }
        let req = self
            .prepare_and_sign(PayloadHash::Buffered, || {
                self.get_request(obj, offset, len, if_match, Vec::new())
            })
            .await
            .map_err(Error::Backend)?;
        let mut resp = self.http.execute(req).await.map_err(Error::Backend)?;
        // 206 (range honored) or 200 (server ignored Range, returned the whole
        // object). `range_body` yields exactly the requested window in both
        // cases, validates the 206 Content-Range, and accepts an object-end
        // short 206 (issues #117, #161).
        if resp.status == 206 || resp.status == 200 {
            let body = std::mem::take(&mut resp.body);
            crate::http::range_body(resp.status, body, offset, len, resp.header("content-range"))
                .map_err(|reason| validation_error("GET", &resp, reason))
        } else {
            let source = match resp.status {
                404 => Some(Error::NotFound(obj.to_path())),
                // An overwrite invalidated the If-Match precondition (#163).
                412 => Some(Error::VersionMismatch {
                    expected: if_match.map(|v| v.0.clone()).unwrap_or_default(),
                    found: resp
                        .header("etag")
                        .map(|e| e.trim_matches('"').to_string())
                        .unwrap_or_default(),
                }),
                _ => None,
            };
            Err(response_error("GET", &resp, source))
        }
    }

    async fn list_objects(
        &self,
        bucket: &str,
        prefix: &str,
        cursor: Option<&str>,
        max_keys: u32,
    ) -> Result<ListPage> {
        let req = self
            .prepare_and_sign(PayloadHash::Buffered, || {
                // S3 caps a page at 1000 regardless of what is asked, so clamping here
                // keeps the request honest rather than relying on the service to
                // silently reduce it.
                let max_keys = max_keys.clamp(1, 1000);
                let mut query = format!("list-type=2&max-keys={max_keys}");
                if !prefix.is_empty() {
                    query.push_str(&format!("&prefix={}", encode_query_value(prefix)));
                }
                if let Some(token) = cursor {
                    query.push_str(&format!(
                        "&continuation-token={}",
                        encode_query_value(token)
                    ));
                }
                let url = format!("{}?{query}", self.bucket_url(bucket));
                HttpRequest::new(Method::Get, url, Vec::new())
            })
            .await
            .map_err(Error::Backend)?;
        let resp = self.http.execute(req).await.map_err(Error::Backend)?;
        if !resp.is_success() {
            let source = (resp.status == 404).then(|| Error::NotFound(bucket.to_string()));
            return Err(response_error("LIST", &resp, source));
        }
        let body = std::str::from_utf8(&resp.body).map_err(|error| {
            validation_error(
                "LIST",
                &resp,
                format!("S3 listing body is not UTF-8: {error}"),
            )
        })?;
        Self::parse_list_response_with_diagnostic(body, |reason| {
            record_read_diagnostic(|| format!("{} ({reason})", response_diagnostic("LIST", &resp)));
        })
    }

    async fn head(&self, obj: &ObjectId) -> Result<ObjectStat> {
        let req = self
            .prepare_and_sign(PayloadHash::Buffered, || {
                HttpRequest::new(Method::Head, self.object_url(obj), Vec::new())
            })
            .await
            .map_err(Error::Backend)?;
        let resp = self.http.execute(req).await.map_err(Error::Backend)?;
        if !resp.is_success() {
            let source = (resp.status == 404).then(|| Error::NotFound(obj.to_path()));
            return Err(response_error("HEAD", &resp, source));
        }
        let len = resp
            .header("content-length")
            .and_then(|v| v.parse::<u64>().ok())
            .ok_or_else(|| {
                validation_error(
                    "HEAD",
                    &resp,
                    "S3 HEAD missing/invalid Content-Length".into(),
                )
            })?;
        let version = resp
            .header("etag")
            .map(etag_to_version)
            .filter(|v| !v.0.trim().is_empty())
            .ok_or_else(|| {
                record_read_diagnostic(|| {
                    format!(
                        "{} (S3 HEAD returned no usable ETag)",
                        response_diagnostic("HEAD", &resp)
                    )
                });
                Error::Backend(format!(
                    "S3 HEAD {} returned no usable ETag; refusing to cache without a version",
                    obj.to_path()
                ))
            })?;
        Ok(ObjectStat { len, version })
    }

    async fn put(&self, obj: &ObjectId, body: bytes::Bytes) -> Result<Version> {
        self.put_if_match(obj, body, None).await
    }

    async fn put_if_match(
        &self,
        obj: &ObjectId,
        body: bytes::Bytes,
        if_match: Option<&Version>,
    ) -> Result<Version> {
        let req = self
            .prepare_and_sign(PayloadHash::Buffered, || {
                self.put_request(obj, body, if_match, Vec::new())
            })
            .await
            .map_err(Error::Backend)?;
        let resp = self.http.execute(req).await.map_err(Error::Backend)?;
        if resp.status == 412 {
            // The If-Match precondition failed: the object changed since it was
            // read (#226). Report the new ETag if present.
            return Err(Error::VersionMismatch {
                expected: if_match.map(|v| v.0.clone()).unwrap_or_default(),
                found: resp
                    .header("etag")
                    .map(|e| e.trim_matches('"').to_string())
                    .unwrap_or_default(),
            });
        }
        if !resp.is_success() {
            return Err(Error::Backend(format!(
                "S3 PUT {} -> HTTP {}",
                obj.to_path(),
                resp.status
            )));
        }
        // The PUT response's ETag is the committed object version. Fall back to a
        // HEAD only if the PUT response didn't carry one.
        match resp
            .header("etag")
            .map(etag_to_version)
            .filter(|v| !v.0.trim().is_empty())
        {
            Some(version) => Ok(version),
            None => Ok(self.head(obj).await?.version),
        }
    }

    async fn put_file(&self, obj: &ObjectId, path: &Path, len: u64) -> Result<Version> {
        let request = self
            .prepare_and_sign(PayloadHash::File { path, len }, || {
                self.build_streamed_put(obj, len)
            })
            .await
            .map_err(Error::Backend)?;
        let resp = self
            .http
            .execute_file(request, path, len)
            .await
            .map_err(Error::Backend)?;
        if !resp.is_success() {
            return Err(Error::Backend(format!(
                "S3 streamed PUT {} -> HTTP {}",
                obj.to_path(),
                resp.status
            )));
        }
        match resp
            .header("etag")
            .map(etag_to_version)
            .filter(|version| !version.0.trim().is_empty())
        {
            Some(version) => Ok(version),
            None => Ok(self.head(obj).await?.version),
        }
    }

    async fn delete(&self, obj: &ObjectId) -> Result<()> {
        let req = self
            .prepare_and_sign(PayloadHash::Buffered, || {
                HttpRequest::new(Method::Delete, self.object_url(obj), Vec::new())
            })
            .await
            .map_err(Error::Backend)?;
        let resp = self.http.execute(req).await.map_err(Error::Backend)?;
        // 2xx or 404 are both success (delete is idempotent).
        if resp.is_success() || resp.status == 404 {
            Ok(())
        } else {
            Err(Error::Backend(format!(
                "S3 DELETE {} -> HTTP {}",
                obj.to_path(),
                resp.status
            )))
        }
    }
}
