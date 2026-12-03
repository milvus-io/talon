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

    /// Execute a raw metadata request while forwarding only validated
    /// conditional headers supplied by a protocol adapter.
    pub async fn execute_head_raw(
        &self,
        obj: &ObjectId,
        conditions: &[(String, String)],
    ) -> std::result::Result<HttpResponse, String> {
        let request = self
            .prepare_and_sign(PayloadHash::Buffered, || {
                HttpRequest::new(Method::Head, self.object_url(obj), conditions.to_vec())
            })
            .await?;
        self.http.execute(request).await
    }

    /// Execute a raw bucket existence probe (`HEAD /<bucket>`).
    ///
    /// The origin stays authoritative: its 200/404/403 status passes back
    /// unchanged so a client can distinguish a missing bucket from a denied
    /// one.
    pub async fn execute_head_bucket_raw(
        &self,
        bucket: &str,
    ) -> std::result::Result<HttpResponse, String> {
        let request = self
            .prepare_and_sign(PayloadHash::Buffered, || {
                HttpRequest::new(Method::Head, self.bucket_url(bucket), Vec::new())
            })
            .await?;
        self.http.execute(request).await
    }

    /// Execute a whole or ranged GET without buffering its response body.
    pub async fn execute_get_stream_raw(
        &self,
        obj: &ObjectId,
        range: Option<(u64, u64)>,
        conditions: &[(String, String)],
    ) -> std::result::Result<HttpStreamResponse, String> {
        let request = self
            .prepare_and_sign(PayloadHash::Buffered, || {
                let mut headers = Vec::new();
                if let Some((start, end)) = range {
                    headers.push(("range".into(), format!("bytes={start}-{end}")));
                }
                headers.extend_from_slice(conditions);
                HttpRequest::new(Method::Get, self.object_url(obj), headers)
            })
            .await?;
        self.http.execute_stream(request).await
    }

    fn presigned_object_request(
        &self,
        method: Method,
        obj: &ObjectId,
        credential: &S3PresignedQuery,
        headers: &[(String, String)],
    ) -> HttpRequest {
        HttpRequest::new(
            method,
            format!("{}?{}", self.object_url(obj), credential.expose_secret()),
            headers.to_vec(),
        )
    }

    /// Execute a bodyless object request using only the supplied presigned
    /// query. Configured service credentials are not added or used.
    pub async fn execute_presigned_raw(
        &self,
        method: Method,
        obj: &ObjectId,
        credential: &S3PresignedQuery,
        headers: &[(String, String)],
    ) -> std::result::Result<HttpResponse, String> {
        self.http
            .execute(self.presigned_object_request(method, obj, credential, headers))
            .await
    }

    /// Execute a streaming object request using only the supplied presigned
    /// query.
    pub async fn execute_presigned_stream_raw(
        &self,
        method: Method,
        obj: &ObjectId,
        credential: &S3PresignedQuery,
        headers: &[(String, String)],
    ) -> std::result::Result<HttpStreamResponse, String> {
        self.http
            .execute_stream(self.presigned_object_request(method, obj, credential, headers))
            .await
    }

    /// Execute a single-use request body using only the supplied presigned
    /// query.
    pub async fn execute_presigned_body_raw(
        &self,
        method: Method,
        obj: &ObjectId,
        credential: &S3PresignedQuery,
        headers: &[(String, String)],
        body: HttpRequestBody,
        len: u64,
    ) -> std::result::Result<HttpResponse, String> {
        self.http
            .execute_body(
                self.presigned_object_request(method, obj, credential, headers),
                body,
                len,
            )
            .await
    }

    /// Execute a staged request body using only the supplied presigned query.
    pub async fn execute_presigned_file_raw(
        &self,
        method: Method,
        obj: &ObjectId,
        credential: &S3PresignedQuery,
        headers: &[(String, String)],
        path: &Path,
        len: u64,
    ) -> std::result::Result<HttpResponse, String> {
        self.http
            .execute_file(
                self.presigned_object_request(method, obj, credential, headers),
                path,
                len,
            )
            .await
    }

    /// Execute a bucket-scoped request, such as ListObjectsV2, preserving the
    /// client's complete presigned query byte-for-byte.
    pub async fn execute_presigned_bucket_raw(
        &self,
        method: Method,
        bucket: &str,
        credential: &S3PresignedQuery,
        headers: &[(String, String)],
    ) -> std::result::Result<HttpResponse, String> {
        self.http
            .execute(HttpRequest::new(
                method,
                format!("{}?{}", self.bucket_url(bucket), credential.expose_secret()),
                headers.to_vec(),
            ))
            .await
    }

    /// Execute one raw ListObjectsV2 page.
    pub async fn execute_list_raw(
        &self,
        bucket: &str,
        prefix: &str,
        delimiter: Option<&str>,
        continuation_token: Option<&str>,
        max_keys: u32,
        encoding_type: Option<&str>,
    ) -> std::result::Result<HttpResponse, String> {
        let request = self
            .prepare_and_sign(PayloadHash::Buffered, || {
                let mut query = format!("list-type=2&max-keys={}", max_keys.min(1000));
                if !prefix.is_empty() {
                    query.push_str("&prefix=");
                    query.push_str(&encode_query_value(prefix));
                }
                if let Some(delimiter) = delimiter {
                    query.push_str("&delimiter=");
                    query.push_str(&encode_query_value(delimiter));
                }
                if let Some(token) = continuation_token {
                    query.push_str("&continuation-token=");
                    query.push_str(&encode_query_value(token));
                }
                if let Some(encoding_type) = encoding_type {
                    query.push_str("&encoding-type=");
                    query.push_str(&encode_query_value(encoding_type));
                }
                HttpRequest::new(
                    Method::Get,
                    format!("{}?{query}", self.bucket_url(bucket)),
                    Vec::new(),
                )
            })
            .await?;
        self.http.execute(request).await
    }

    /// Execute one raw ListObjects (V1) page. The V1 response body
    /// (`ListBucketResult` with `Marker`/`NextMarker` pagination) passes back
    /// unchanged; the origin already speaks V1 so nothing is translated.
    pub async fn execute_list_v1_raw(
        &self,
        bucket: &str,
        prefix: &str,
        delimiter: Option<&str>,
        marker: Option<&str>,
        max_keys: u32,
        encoding_type: Option<&str>,
    ) -> std::result::Result<HttpResponse, String> {
        let request = self
            .prepare_and_sign(PayloadHash::Buffered, || {
                let mut query = format!("max-keys={}", max_keys.min(1000));
                if !prefix.is_empty() {
                    query.push_str("&prefix=");
                    query.push_str(&encode_query_value(prefix));
                }
                if let Some(delimiter) = delimiter {
                    query.push_str("&delimiter=");
                    query.push_str(&encode_query_value(delimiter));
                }
                if let Some(marker) = marker {
                    query.push_str("&marker=");
                    query.push_str(&encode_query_value(marker));
                }
                if let Some(encoding_type) = encoding_type {
                    query.push_str("&encoding-type=");
                    query.push_str(&encode_query_value(encoding_type));
                }
                HttpRequest::new(
                    Method::Get,
                    format!("{}?{query}", self.bucket_url(bucket)),
                    Vec::new(),
                )
            })
            .await?;
        self.http.execute(request).await
    }

    /// Execute a single-use streaming PUT. The payload declaration is signed
    /// by the scoped origin credential and the body is never retried here.
    pub async fn execute_put_body_raw(
        &self,
        obj: &ObjectId,
        headers: &[(String, String)],
        body: HttpRequestBody,
        len: u64,
        payload_hash: &str,
    ) -> std::result::Result<HttpResponse, String> {
        let request = self
            .prepare_and_sign(PayloadHash::Precomputed(payload_hash), || {
                let mut request = self.build_streamed_put(obj, len);
                request.headers.extend_from_slice(headers);
                request
            })
            .await?;
        self.http.execute_body(request, body, len).await
    }

    /// Execute a PUT from a verified spool file without buffering it in memory.
    pub async fn execute_put_file_raw(
        &self,
        obj: &ObjectId,
        headers: &[(String, String)],
        path: &Path,
        len: u64,
        payload_hash: &str,
    ) -> std::result::Result<HttpResponse, String> {
        let request = self
            .prepare_and_sign(PayloadHash::Precomputed(payload_hash), || {
                let mut request = self.build_streamed_put(obj, len);
                request.headers.extend_from_slice(headers);
                request
            })
            .await?;
        self.http.execute_file(request, path, len).await
    }

    /// Execute CopyObject. `headers` contains only adapter-validated copy and
    /// metadata headers; incoming client credentials are never accepted here.
    pub async fn execute_copy_raw(
        &self,
        obj: &ObjectId,
        headers: &[(String, String)],
    ) -> std::result::Result<HttpResponse, String> {
        let request = self
            .prepare_and_sign(PayloadHash::Buffered, || {
                let mut request = self.build_streamed_put(obj, 0);
                request.headers.extend_from_slice(headers);
                request
            })
            .await?;
        self.http.execute(request).await
    }

    /// Execute an idempotent raw object DELETE with validated conditions.
    pub async fn execute_delete_raw(
        &self,
        obj: &ObjectId,
        conditions: &[(String, String)],
    ) -> std::result::Result<HttpResponse, String> {
        let request = self
            .prepare_and_sign(PayloadHash::Buffered, || {
                HttpRequest::new(Method::Delete, self.object_url(obj), conditions.to_vec())
            })
            .await?;
        self.http.execute(request).await
    }

    /// Execute a batch DeleteObjects (`POST /{bucket}?delete`) with an
    /// adapter-validated XML body. `headers` carries only sanitized client
    /// headers such as `content-md5`; the origin's per-key Deleted/Error
    /// result passes back unchanged.
    pub async fn execute_delete_objects_raw(
        &self,
        bucket: &str,
        headers: &[(String, String)],
        body: bytes::Bytes,
    ) -> std::result::Result<HttpResponse, String> {
        let request = self
            .prepare_and_sign(PayloadHash::Buffered, || {
                let mut request = HttpRequest::with_body(
                    Method::Post,
                    format!("{}?delete=", self.bucket_url(bucket)),
                    Vec::new(),
                    body,
                );
                request
                    .headers
                    .push(("content-length".into(), request.body.len().to_string()));
                request.headers.extend_from_slice(headers);
                request
            })
            .await?;
        self.http.execute(request).await
    }

    /// Execute a bodyless multipart request with an adapter-validated query.
    pub async fn execute_multipart_raw(
        &self,
        request: S3MultipartRequest<'_>,
    ) -> std::result::Result<HttpResponse, String> {
        let outgoing = self
            .prepare_and_sign(PayloadHash::Buffered, || {
                let mut outgoing = HttpRequest::new(
                    request.method,
                    format!("{}?{}", self.object_url(request.object), request.query),
                    Vec::new(),
                );
                outgoing.headers.extend_from_slice(request.headers);
                outgoing
            })
            .await?;
        self.http.execute(outgoing).await
    }

    /// Execute a single-use multipart request body without implicit replay.
    pub async fn execute_multipart_body_raw(
        &self,
        request: S3MultipartRequest<'_>,
        body: HttpRequestBody,
        len: u64,
        payload_hash: &str,
    ) -> std::result::Result<HttpResponse, String> {
        let outgoing = self
            .prepare_and_sign(PayloadHash::Precomputed(payload_hash), || {
                let mut outgoing = HttpRequest::new(
                    request.method,
                    format!("{}?{}", self.object_url(request.object), request.query),
                    Vec::new(),
                );
                outgoing
                    .headers
                    .push(("content-length".into(), len.to_string()));
                outgoing.headers.extend_from_slice(request.headers);
                outgoing
            })
            .await?;
        self.http.execute_body(outgoing, body, len).await
    }

    /// Execute a multipart request from a verified spool file.
    pub async fn execute_multipart_file_raw(
        &self,
        request: S3MultipartRequest<'_>,
        path: &Path,
        len: u64,
        payload_hash: &str,
    ) -> std::result::Result<HttpResponse, String> {
        let outgoing = self
            .prepare_and_sign(PayloadHash::Precomputed(payload_hash), || {
                let mut outgoing = HttpRequest::new(
                    request.method,
                    format!("{}?{}", self.object_url(request.object), request.query),
                    Vec::new(),
                );
                outgoing
                    .headers
                    .push(("content-length".into(), len.to_string()));
                outgoing.headers.extend_from_slice(request.headers);
                outgoing
            })
            .await?;
        self.http.execute_file(outgoing, path, len).await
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

/// Normalize an S3 ETag into a [`Version`] (strip surrounding quotes).
fn etag_to_version(etag: &str) -> Version {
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

fn record_read_diagnostic(diagnostic: impl FnOnce() -> String) {
    let _ = READ_DIAGNOSTIC.try_with(|slot| *slot.borrow_mut() = Some(diagnostic()));
}

fn diagnostic_token(value: &str) -> Option<&str> {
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

fn response_diagnostic(operation: &str, response: &HttpResponse) -> String {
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

fn response_error(operation: &str, response: &HttpResponse, source: Option<Error>) -> Error {
    if let Some(error) = source {
        record_read_diagnostic(|| response_diagnostic(operation, response));
        return error;
    }
    let diagnostic = response_diagnostic(operation, response);
    record_read_diagnostic(|| diagnostic.clone());
    Error::Backend(diagnostic)
}

fn validation_error(operation: &str, response: &HttpResponse, reason: String) -> Error {
    record_read_diagnostic(|| format!("{} ({reason})", response_diagnostic(operation, response)));
    Error::Backend(reason)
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

#[cfg(test)]
mod tests {
    use super::*;
    use crate::http::HttpResponse;
    use std::sync::Mutex;
    use talon_core::Backend;

    #[test]
    fn presigned_query_preserves_raw_value_and_redacts_secrets() {
        let credential = S3PresignedQuery::new(
            "?X-Amz-Algorithm=AWS4-HMAC-SHA256&X-Amz-Credential=a%2Fb&X-Amz-Date=d&X-Amz-Expires=60&X-Amz-SignedHeaders=host&X-Amz-Signature=secret",
        )
        .unwrap();
        assert!(credential.expose_secret().contains("a%2Fb"));
        assert_eq!(format!("{credential:?}"), "S3PresignedQuery([REDACTED])");
        assert!(!format!("{credential:?}").contains("secret"));

        let error = S3PresignedQuery::new("X-Amz-Signature=secret").unwrap_err();
        assert!(!error.contains("secret"));
    }

    /// A mock client that records the last request and returns a canned response.
    struct MockHttp {
        last: Mutex<Option<HttpRequest>>,
        last_file: Mutex<Option<(HttpRequest, PathBuf, u64)>>,
        last_body: Mutex<Option<(HttpRequest, Vec<u8>, u64)>>,
        response: HttpResponse,
    }

    impl MockHttp {
        fn new(response: HttpResponse) -> Arc<Self> {
            Arc::new(Self {
                last: Mutex::new(None),
                last_file: Mutex::new(None),
                last_body: Mutex::new(None),
                response,
            })
        }
    }

    #[async_trait]
    impl HttpClient for MockHttp {
        async fn execute(&self, req: HttpRequest) -> std::result::Result<HttpResponse, String> {
            *self.last.lock().unwrap() = Some(req);
            Ok(self.response.clone())
        }

        async fn execute_file(
            &self,
            req: HttpRequest,
            path: &Path,
            len: u64,
        ) -> std::result::Result<HttpResponse, String> {
            *self.last_file.lock().unwrap() = Some((req, path.to_path_buf(), len));
            Ok(self.response.clone())
        }

        async fn execute_body(
            &self,
            req: HttpRequest,
            mut body: HttpRequestBody,
            len: u64,
        ) -> std::result::Result<HttpResponse, String> {
            use futures::StreamExt as _;
            let mut bytes = Vec::new();
            while let Some(chunk) = body.next().await {
                bytes.extend_from_slice(&chunk?);
            }
            *self.last_body.lock().unwrap() = Some((req, bytes, len));
            Ok(self.response.clone())
        }
    }

    fn creds() -> S3Credentials {
        S3Credentials {
            access_key_id: "AKIA".into(),
            secret_access_key: "secret".into(),
            session_token: None,
        }
    }

    fn obj() -> ObjectId {
        ObjectId::new(Backend::S3, "my-bucket", "data/checkpoint.bin")
    }

    fn presigned() -> S3PresignedQuery {
        S3PresignedQuery::new(
            "X-Amz-Algorithm=AWS4-HMAC-SHA256&X-Amz-Credential=client%2Fscope&X-Amz-Date=20260810T000000Z&X-Amz-Expires=60&X-Amz-SignedHeaders=host&X-Amz-Signature=CLIENTSECRET",
        )
        .unwrap()
    }

    #[tokio::test]
    async fn service_requests_prepare_and_sign_with_one_snapshot() {
        use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

        #[derive(Default)]
        struct Provider {
            ready: AtomicBool,
            snapshots: AtomicUsize,
        }

        #[async_trait]
        impl crate::credentials::ProvideS3Credentials for Provider {
            fn current(&self) -> Arc<S3Credentials> {
                assert!(self.ready.load(Ordering::Relaxed));
                let snapshot = self.snapshots.fetch_add(1, Ordering::Relaxed);
                Arc::new(S3Credentials {
                    access_key_id: format!("KEY{snapshot}"),
                    session_token: Some(format!("TOKEN{snapshot}")),
                    ..creds()
                })
            }

            async fn prepare(&self) -> std::result::Result<(), String> {
                assert!(!self.ready.swap(true, Ordering::Relaxed));
                Ok(())
            }
        }

        let http = MockHttp::new(HttpResponse {
            status: 200,
            headers: Vec::new(),
            body: bytes::Bytes::new(),
        });
        let provider = Arc::new(Provider::default());
        let backend = S3Backend::with_credentials_provider(
            S3Config::aws("us-east-1"),
            provider.clone(),
            http.clone(),
        );
        backend.execute_head_raw(&obj(), &[]).await.unwrap();
        let request = http.last.lock().unwrap().take().unwrap();
        assert_eq!(provider.snapshots.load(Ordering::Relaxed), 1);
        assert_eq!(request.header("x-amz-security-token"), Some("TOKEN0"));
        assert!(request
            .header("authorization")
            .unwrap()
            .contains("Credential=KEY0/"));
    }

    #[tokio::test]
    async fn staged_put_returns_credential_failure_before_hashing() {
        struct FailingProvider;
        #[async_trait]
        impl crate::credentials::ProvideS3Credentials for FailingProvider {
            fn current(&self) -> Arc<S3Credentials> {
                panic!("failed preparation cannot use a credential snapshot");
            }

            async fn prepare(&self) -> std::result::Result<(), String> {
                Err("prepare failed".into())
            }
        }
        let http = MockHttp::new(HttpResponse {
            status: 200,
            headers: Vec::new(),
            body: bytes::Bytes::new(),
        });
        let backend = S3Backend::with_credentials_provider(
            S3Config::aws("us-east-1"),
            Arc::new(FailingProvider),
            http.clone(),
        );
        let directory = tempfile::tempdir().unwrap();
        let missing = directory.path().join("missing");
        assert!(matches!(
            backend.put_file(&obj(), &missing, 1).await,
            Err(Error::Backend(message)) if message == "prepare failed"
        ));
        assert!(http.last_file.lock().unwrap().is_none());
    }

    #[tokio::test]
    async fn presigned_execution_preserves_query_and_never_uses_service_credentials() {
        let http = MockHttp::new(HttpResponse {
            status: 200,
            headers: Vec::new(),
            body: bytes::Bytes::new(),
        });
        let backend = S3Backend::new(
            S3Config {
                region: "us-east-1".into(),
                endpoint: "localhost:9000".into(),
                path_style: true,
                tls: false,
            },
            S3Credentials {
                access_key_id: "SERVICE".into(),
                secret_access_key: "SERVICESECRET".into(),
                session_token: Some("SERVICETOKEN".into()),
            },
            http.clone(),
        );
        let credential = presigned();
        backend
            .execute_presigned_raw(
                Method::Head,
                &obj(),
                &credential,
                &[("if-match".into(), "\"etag\"".into())],
            )
            .await
            .unwrap();
        let request = http.last.lock().unwrap().take().unwrap();
        assert_eq!(
            request.url,
            format!(
                "http://localhost:9000/my-bucket/data/checkpoint.bin?{}",
                credential.expose_secret()
            )
        );
        assert_eq!(request.header("if-match"), Some("\"etag\""));
        assert!(request.header("authorization").is_none());
        assert!(request.header("x-amz-security-token").is_none());
        let debug = format!("{request:?}");
        assert!(!debug.contains("SERVICESECRET"));
        assert!(!debug.contains("CLIENTSECRET"));
        assert!(!debug.contains("etag"));

        backend
            .execute_presigned_bucket_raw(Method::Get, "my-bucket", &credential, &[])
            .await
            .unwrap();
        let request = http.last.lock().unwrap().take().unwrap();
        assert_eq!(
            request.url,
            format!(
                "http://localhost:9000/my-bucket?{}",
                credential.expose_secret()
            )
        );
    }

    #[tokio::test]
    async fn head_bucket_probe_targets_the_bucket_url_and_signs_with_service_credentials() {
        let http = MockHttp::new(HttpResponse {
            status: 404,
            headers: Vec::new(),
            body: bytes::Bytes::new(),
        });
        let backend = S3Backend::new(
            S3Config {
                region: "us-east-1".into(),
                endpoint: "minio:9000".into(),
                path_style: true,
                tls: false,
            },
            S3Credentials {
                access_key_id: "SERVICE".into(),
                secret_access_key: "SERVICESECRET".into(),
                session_token: Some("SERVICETOKEN".into()),
            },
            http.clone(),
        );
        let response = backend.execute_head_bucket_raw("my-bucket").await.unwrap();
        assert_eq!(response.status, 404, "the origin status passes through");
        let request = http.last.lock().unwrap().take().unwrap();
        assert_eq!(request.method, Method::Head);
        assert_eq!(request.url, "http://minio:9000/my-bucket");
        assert!(request
            .header("authorization")
            .is_some_and(|value| value.starts_with("AWS4-HMAC-SHA256")));
        assert_eq!(request.header("x-amz-security-token"), Some("SERVICETOKEN"));
    }

    #[tokio::test]
    async fn list_v1_targets_the_bucket_url_without_a_list_type() {
        let http = MockHttp::new(HttpResponse {
            status: 200,
            headers: Vec::new(),
            body: bytes::Bytes::new(),
        });
        let backend = S3Backend::new(
            S3Config {
                region: "us-east-1".into(),
                endpoint: "minio:9000".into(),
                path_style: true,
                tls: false,
            },
            creds(),
            http.clone(),
        );
        backend
            .execute_list_v1_raw(
                "my-bucket",
                "gateway/a b",
                None,
                Some("start/key"),
                2000,
                None,
            )
            .await
            .unwrap();
        let request = http.last.lock().unwrap().take().unwrap();
        assert_eq!(request.method, Method::Get);
        assert_eq!(
            request.url,
            "http://minio:9000/my-bucket?max-keys=1000&prefix=gateway%2Fa%20b&marker=start%2Fkey",
            "V1 pages carry no list-type and clamp max-keys"
        );
        assert!(request
            .header("authorization")
            .is_some_and(|value| value.starts_with("AWS4-HMAC-SHA256")));
    }

    #[tokio::test]
    async fn virtual_host_bucket_requests_sign_the_bare_authority() {
        // Virtual-host addressing leaves the bucket URL with no path segment of
        // its own. Without the root path the appended `?query` runs straight
        // into the authority, and the signer -- which splits the host off at the
        // first `/` -- would carry the whole query into the signed `Host`
        // header, so the origin resolves a bucket name that does not exist.
        let http = MockHttp::new(HttpResponse {
            status: 200,
            headers: Vec::new(),
            body: bytes::Bytes::new(),
        });
        let backend = S3Backend::new(
            S3Config {
                region: "us-west-2".into(),
                endpoint: "s3.us-west-2.amazonaws.com".into(),
                path_style: false,
                tls: true,
            },
            creds(),
            http.clone(),
        );
        backend
            .execute_list_v1_raw("my-bucket", "prefix/", None, None, 1000, None)
            .await
            .unwrap();
        let request = http.last.lock().unwrap().take().unwrap();
        assert_eq!(
            request.url,
            "https://my-bucket.s3.us-west-2.amazonaws.com/?max-keys=1000&prefix=prefix%2F",
            "the bucket URL keeps its root path so the query stays out of the authority"
        );
        assert_eq!(
            request.header("host"),
            Some("my-bucket.s3.us-west-2.amazonaws.com"),
            "the signed Host is the authority alone"
        );
    }

    #[tokio::test]
    async fn delete_objects_posts_the_bucket_delete_sub_resource() {
        let http = MockHttp::new(HttpResponse {
            status: 200,
            headers: Vec::new(),
            body: bytes::Bytes::new(),
        });
        let backend = S3Backend::new(
            S3Config {
                region: "us-east-1".into(),
                endpoint: "minio:9000".into(),
                path_style: true,
                tls: false,
            },
            creds(),
            http.clone(),
        );
        let body = bytes::Bytes::from_static(b"<Delete><Object><Key>a</Key></Object></Delete>");
        backend
            .execute_delete_objects_raw(
                "my-bucket",
                &[("content-md5".into(), "3ZG9/9OGCkoTBd6aa5jXbg==".into())],
                body.clone(),
            )
            .await
            .unwrap();
        let request = http.last.lock().unwrap().take().unwrap();
        assert_eq!(request.method, Method::Post);
        assert_eq!(request.url, "http://minio:9000/my-bucket?delete=");
        assert_eq!(request.body, body);
        assert_eq!(request.header("content-length"), Some("46"));
        assert_eq!(
            request.header("content-md5"),
            Some("3ZG9/9OGCkoTBd6aa5jXbg==")
        );
        assert!(
            request.header("x-amz-content-sha256").is_some_and(|value| {
                value.len() == 64 && value.bytes().all(|byte| byte.is_ascii_hexdigit())
            }),
            "buffered bodies sign their real payload hash"
        );
        assert!(request
            .header("authorization")
            .is_some_and(|value| value.starts_with("AWS4-HMAC-SHA256")));
    }

    #[test]
    fn range_header_is_inclusive() {
        assert_eq!(S3Backend::range_header(0, 100), "bytes=0-99");
        assert_eq!(S3Backend::range_header(256, 256), "bytes=256-511");
    }

    #[test]
    fn range_header_clamps_zero_and_overflow() {
        // len == 0 must not underflow (would panic in debug / wrap in release).
        assert_eq!(S3Backend::range_header(10, 0), "bytes=10-10");
        // offset + len overflowing u64 saturates the inclusive end at u64::MAX
        // instead of wrapping to a bogus small range (#167).
        assert_eq!(
            S3Backend::range_header(u64::MAX - 1, u64::MAX),
            format!("bytes={}-{}", u64::MAX - 1, u64::MAX)
        );
    }

    #[test]
    fn url_building_vhost_and_path_style() {
        let http = MockHttp::new(HttpResponse {
            status: 200,
            headers: vec![],
            body: bytes::Bytes::new(),
        });
        let vhost = S3Backend::new(S3Config::aws("us-east-1"), creds(), http.clone());
        assert_eq!(
            vhost.object_url(&obj()),
            "https://my-bucket.s3.us-east-1.amazonaws.com/data/checkpoint.bin"
        );

        let mut cfg = S3Config::aws("us-east-1");
        cfg.path_style = true;
        cfg.tls = false;
        cfg.endpoint = "minio:9000".into();
        let path = S3Backend::new(cfg, creds(), http);
        assert_eq!(
            path.object_url(&obj()),
            "http://minio:9000/my-bucket/data/checkpoint.bin"
        );
    }

    #[tokio::test]
    async fn raw_list_v2_encodes_and_signs_gateway_parameters() {
        let http = MockHttp::new(HttpResponse {
            status: 200,
            headers: vec![],
            body: bytes::Bytes::new(),
        });
        let mut config = S3Config::aws("us-east-1");
        config.path_style = true;
        config.tls = false;
        config.endpoint = "localhost:4566".into();
        let s3 = S3Backend::new(config, creds(), http.clone());

        s3.execute_list_raw(
            "my-bucket",
            "a/b",
            Some("/"),
            Some("next token"),
            7,
            Some("url"),
        )
        .await
        .unwrap();

        let request = http.last.lock().unwrap().clone().unwrap();
        assert_eq!(request.method, Method::Get);
        assert_eq!(
            request.url,
            "http://localhost:4566/my-bucket?list-type=2&max-keys=7&prefix=a%2Fb&delimiter=%2F&continuation-token=next%20token&encoding-type=url"
        );
        assert!(request.header("authorization").is_some());
    }

    #[tokio::test]
    async fn fetch_range_returns_body_on_206() {
        let http = MockHttp::new(HttpResponse {
            status: 206,
            headers: vec![],
            body: bytes::Bytes::from_static(b"partial-bytes"),
        });
        let s3 = S3Backend::new(S3Config::aws("us-east-1"), creds(), http.clone());
        let got = s3.fetch_range(&obj(), 10, 13).await.unwrap();
        assert_eq!(got, bytes::Bytes::from_static(b"partial-bytes"));
        // The request carried the right Range header + method.
        let req = http.last.lock().unwrap().clone().unwrap();
        assert_eq!(req.method, Method::Get);
        assert_eq!(req.header("Range"), Some("bytes=10-22"));
    }

    #[tokio::test]
    async fn fetch_range_slices_whole_object_on_200() {
        // A range-ignoring store/proxy returns HTTP 200 + the whole object; the
        // backend must slice out the requested window rather than caching the
        // object head under a non-zero-offset block (issue #117).
        let object: Vec<u8> = (0..255u8).cycle().take(600).collect();
        let http = MockHttp::new(HttpResponse {
            status: 200,
            headers: vec![],
            body: bytes::Bytes::from(object.clone()),
        });
        let s3 = S3Backend::new(S3Config::aws("us-east-1"), creds(), http);
        let got = s3.fetch_range(&obj(), 256, 256).await.unwrap();
        assert_eq!(&got[..], &object[256..512]);
    }

    #[tokio::test]
    async fn fetch_range_preserves_safe_s3_diagnostics() {
        let http = MockHttp::new(HttpResponse {
            status: 403,
            headers: vec![("X-Amz-Request-Id".into(), "S3-request-123".into())],
            body: bytes::Bytes::from_static(
                b"<Error><Code>AccessDenied</Code><Message>private-response</Message></Error>",
            ),
        });
        let s3 = S3Backend::new(S3Config::aws("us-east-1"), creds(), http);
        let object = ObjectId::new(Backend::S3, "private-bucket", "private-object?sig=secret");
        let (error, diagnostic) = capture_read_diagnostic(s3.fetch_range(&object, 0, 8))
            .await
            .unwrap_err();
        assert!(matches!(error, Error::Backend(_)));
        assert_eq!(
            diagnostic.as_deref(),
            Some("S3 GET -> HTTP 403 s3_error_code=AccessDenied s3_request_id=S3-request-123")
        );
        assert!(diagnostic_token("https://host?sig=private").is_none());
    }

    #[tokio::test]
    async fn fetch_range_maps_404_to_notfound() {
        let http = MockHttp::new(HttpResponse {
            status: 404,
            headers: vec![("X-Amz-Request-Id".into(), "missing-123".into())],
            body: bytes::Bytes::new(),
        });
        let s3 = S3Backend::new(S3Config::aws("us-east-1"), creds(), http);
        let (error, diagnostic) = capture_read_diagnostic(s3.fetch_range(&obj(), 0, 8))
            .await
            .unwrap_err();
        assert!(matches!(error, Error::NotFound(_)));
        assert_eq!(
            diagnostic.as_deref(),
            Some("S3 GET -> HTTP 404 s3_request_id=missing-123")
        );
    }

    #[tokio::test]
    async fn range_validation_diagnostic_keeps_the_actual_and_expected_offsets() {
        let http = MockHttp::new(HttpResponse {
            status: 206,
            headers: vec![
                ("Content-Range".into(), "bytes 0-7/16".into()),
                ("X-Amz-Request-Id".into(), "range-123".into()),
            ],
            body: bytes::Bytes::from_static(b"abcdefgh"),
        });
        let s3 = S3Backend::new(S3Config::aws("us-east-1"), creds(), http);
        let (error, diagnostic) = capture_read_diagnostic(s3.fetch_range(&obj(), 8, 8))
            .await
            .unwrap_err();
        assert!(matches!(error, Error::Backend(_)));
        assert_eq!(
            diagnostic.as_deref(),
            Some("S3 GET -> HTTP 206 s3_request_id=range-123 (ranged GET returned 206 Content-Range starting at 0, expected 8)")
        );
    }

    #[tokio::test]
    async fn concurrent_read_diagnostics_are_isolated() {
        let read = |request_id: &'static str| {
            capture_read_diagnostic(async move {
                let response = HttpResponse {
                    status: 404,
                    headers: vec![("X-Amz-Request-Id".into(), request_id.into())],
                    body: bytes::Bytes::new(),
                };
                let error = response_error("HEAD", &response, Some(Error::NotFound("key".into())));
                tokio::task::yield_now().await;
                Err::<(), _>(error)
            })
        };
        let (first, second) = tokio::join!(read("first"), read("second"));
        assert_eq!(
            first.unwrap_err().1.as_deref(),
            Some("S3 HEAD -> HTTP 404 s3_request_id=first")
        );
        assert_eq!(
            second.unwrap_err().1.as_deref(),
            Some("S3 HEAD -> HTTP 404 s3_request_id=second")
        );
    }

    #[tokio::test]
    async fn fetch_range_if_match_sends_quoted_precondition() {
        let http = MockHttp::new(HttpResponse {
            status: 206,
            headers: vec![],
            body: bytes::Bytes::from_static(b"partial-bytes"),
        });
        let s3 = S3Backend::new(S3Config::aws("us-east-1"), creds(), http.clone());
        let _ = s3
            .fetch_range_if_match(&obj(), 10, 13, Some(&Version::new("abc123")))
            .await
            .unwrap();
        let req = http.last.lock().unwrap().clone().unwrap();
        // S3 expects the ETag quoted in If-Match.
        assert_eq!(req.header("If-Match"), Some("\"abc123\""));
    }

    #[tokio::test]
    async fn fetch_range_maps_412_to_version_mismatch() {
        // The If-Match precondition failed: the object was overwritten since the
        // version was resolved (issue #163). The new ETag rides on the response.
        let http = MockHttp::new(HttpResponse {
            status: 412,
            headers: vec![
                ("ETag".into(), "\"v2\"".into()),
                ("X-Amz-Request-Id".into(), "version-123".into()),
            ],
            body: bytes::Bytes::new(),
        });
        let s3 = S3Backend::new(S3Config::aws("us-east-1"), creds(), http);
        let (error, diagnostic) = capture_read_diagnostic(s3.fetch_range_if_match(
            &obj(),
            0,
            8,
            Some(&Version::new("v1")),
        ))
        .await
        .unwrap_err();
        match error {
            Error::VersionMismatch { expected, found } => {
                assert_eq!(expected, "v1");
                assert_eq!(found, "v2");
            }
            other => panic!("expected VersionMismatch, got {other:?}"),
        }
        assert_eq!(
            diagnostic.as_deref(),
            Some("S3 GET -> HTTP 412 s3_request_id=version-123")
        );
    }

    #[tokio::test]
    async fn head_parses_len_and_etag() {
        let http = MockHttp::new(HttpResponse {
            status: 200,
            headers: vec![
                ("Content-Length".into(), "4096".into()),
                ("ETag".into(), "\"abc123\"".into()),
            ],
            body: bytes::Bytes::new(),
        });
        let s3 = S3Backend::new(S3Config::aws("us-east-1"), creds(), http);
        let stat = s3.head(&obj()).await.unwrap();
        assert_eq!(stat.len, 4096);
        // ETag quotes are stripped so it round-trips as a clean version token.
        assert_eq!(stat.version, Version::new("abc123"));
    }

    #[tokio::test]
    async fn head_missing_content_length_errors() {
        let http = MockHttp::new(HttpResponse {
            status: 200,
            headers: vec![("ETag".into(), "\"x\"".into())],
            body: bytes::Bytes::new(),
        });
        let s3 = S3Backend::new(S3Config::aws("us-east-1"), creds(), http);
        assert!(matches!(s3.head(&obj()).await, Err(Error::Backend(_))));
    }

    #[tokio::test]
    async fn head_missing_or_empty_etag_errors_not_empty_version() {
        // No ETag at all -> error (an empty version would collapse all object
        // generations onto one cache key and serve stale data, issue #160).
        let http = MockHttp::new(HttpResponse {
            status: 200,
            headers: vec![("Content-Length".into(), "4096".into())],
            body: bytes::Bytes::new(),
        });
        let s3 = S3Backend::new(S3Config::aws("us-east-1"), creds(), http.clone());
        assert!(matches!(s3.head(&obj()).await, Err(Error::Backend(_))));

        // A present-but-empty ETag is likewise refused.
        let http = MockHttp::new(HttpResponse {
            status: 200,
            headers: vec![
                ("Content-Length".into(), "4096".into()),
                ("ETag".into(), "\"\"".into()),
            ],
            body: bytes::Bytes::new(),
        });
        let s3 = S3Backend::new(S3Config::aws("us-east-1"), creds(), http);
        assert!(matches!(s3.head(&obj()).await, Err(Error::Backend(_))));
    }

    #[tokio::test]
    async fn session_token_header_is_attached() {
        let http = MockHttp::new(HttpResponse {
            status: 206,
            headers: vec![],
            body: bytes::Bytes::from_static(b"12345678"),
        });
        let mut c = creds();
        c.session_token = Some("token123".into());
        let s3 = S3Backend::new(S3Config::aws("us-east-1"), c, http.clone());
        let _ = s3.fetch_range(&obj(), 0, 8).await.unwrap();
        let req = http.last.lock().unwrap().clone().unwrap();
        assert_eq!(req.header("x-amz-security-token"), Some("token123"));
    }

    #[tokio::test]
    async fn put_sends_body_and_returns_committed_version() {
        let http = MockHttp::new(HttpResponse {
            status: 200,
            headers: vec![("ETag".into(), "\"newetag\"".into())],
            body: bytes::Bytes::new(),
        });
        let s3 = S3Backend::new(S3Config::aws("us-east-1"), creds(), http.clone());
        let body = bytes::Bytes::from_static(b"hello object");
        let version = s3.put(&obj(), body.clone()).await.unwrap();
        // Committed version is parsed from the PUT response ETag (quotes stripped).
        assert_eq!(version, Version::new("newetag"));
        let req = http.last.lock().unwrap().clone().unwrap();
        assert_eq!(req.method, Method::Put);
        assert_eq!(req.body, body);
        assert_eq!(req.header("Content-Length"), Some("12"));
    }

    #[tokio::test]
    async fn put_file_streams_signed_body_and_returns_committed_version() {
        let http = MockHttp::new(HttpResponse {
            status: 200,
            headers: vec![("ETag".into(), "\"stream-etag\"".into())],
            body: bytes::Bytes::new(),
        });
        let s3 = S3Backend::new(S3Config::aws("us-east-1"), creds(), http.clone());
        let mut staged = tempfile::NamedTempFile::new().unwrap();
        std::io::Write::write_all(&mut staged, b"sparse-stream-body").unwrap();

        let version = s3.put_file(&obj(), staged.path(), 18).await.unwrap();

        assert_eq!(version, Version::new("stream-etag"));
        let (req, path, len) = http.last_file.lock().unwrap().clone().unwrap();
        assert_eq!(path, staged.path());
        assert_eq!(len, 18);
        assert_eq!(req.method, Method::Put);
        assert!(req.body.is_empty());
        assert_eq!(req.header("Content-Length"), Some("18"));
        assert!(req.header("Authorization").is_some());
        assert_eq!(
            req.header("x-amz-content-sha256"),
            Some("324d3410a4267a26d985db5fb545b6df76b89c53268056ff4eacbb719bdec330")
        );
    }

    #[tokio::test]
    async fn put_if_match_sends_precondition_and_maps_412() {
        let http = MockHttp::new(HttpResponse {
            status: 412,
            headers: vec![("ETag".into(), "\"v2\"".into())],
            body: bytes::Bytes::new(),
        });
        let s3 = S3Backend::new(S3Config::aws("us-east-1"), creds(), http.clone());
        match s3
            .put_if_match(
                &obj(),
                bytes::Bytes::from_static(b"x"),
                Some(&Version::new("v1")),
            )
            .await
        {
            Err(Error::VersionMismatch { expected, found }) => {
                assert_eq!(expected, "v1");
                assert_eq!(found, "v2");
            }
            other => panic!("expected VersionMismatch, got {other:?}"),
        }
        let req = http.last.lock().unwrap().clone().unwrap();
        assert_eq!(req.header("If-Match"), Some("\"v1\""));
    }

    #[tokio::test]
    async fn delete_sends_delete_and_is_idempotent() {
        // 2xx -> Ok.
        let http = MockHttp::new(HttpResponse {
            status: 204,
            headers: vec![],
            body: bytes::Bytes::new(),
        });
        let s3 = S3Backend::new(S3Config::aws("us-east-1"), creds(), http.clone());
        s3.delete(&obj()).await.unwrap();
        assert_eq!(
            http.last.lock().unwrap().clone().unwrap().method,
            Method::Delete
        );

        // 404 -> also Ok (idempotent).
        let http404 = MockHttp::new(HttpResponse {
            status: 404,
            headers: vec![],
            body: bytes::Bytes::new(),
        });
        let s3 = S3Backend::new(S3Config::aws("us-east-1"), creds(), http404);
        s3.delete(&obj()).await.unwrap();
    }

    /// A real ListObjectsV2 body, abbreviated. Parsing must pair each key with
    /// its own size rather than reading fields document-wide.
    const LIST_BODY: &str = r#"<?xml version="1.0" encoding="UTF-8"?>
<ListBucketResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/">
  <Name>bucket</Name>
  <Prefix>data/</Prefix>
  <KeyCount>2</KeyCount>
  <MaxKeys>1000</MaxKeys>
  <IsTruncated>false</IsTruncated>
  <Contents>
    <Key>data/a.parquet</Key>
    <LastModified>2026-01-01T00:00:00.000Z</LastModified>
    <ETag>&quot;abc&quot;</ETag>
    <Size>1048576</Size>
    <StorageClass>STANDARD</StorageClass>
  </Contents>
  <Contents>
    <Key>data/b.parquet</Key>
    <LastModified>2026-01-02T00:00:00.000Z</LastModified>
    <ETag>&quot;def&quot;</ETag>
    <Size>42</Size>
    <StorageClass>STANDARD</StorageClass>
  </Contents>
</ListBucketResult>"#;

    #[test]
    fn list_parses_keys_and_sizes_pairwise() {
        let page = S3Backend::parse_list_response(LIST_BODY).unwrap();
        assert_eq!(page.objects.len(), 2);
        assert_eq!(page.objects[0].key, "data/a.parquet");
        assert_eq!(page.objects[0].size, 1_048_576);
        assert_eq!(page.objects[1].key, "data/b.parquet");
        assert_eq!(page.objects[1].size, 42);
        assert_eq!(page.next, None, "IsTruncated=false means no more pages");
    }

    /// A truncated listing must surface its continuation token, or the caller
    /// silently sees only the first page of a large prefix.
    #[test]
    fn list_returns_the_continuation_token_when_truncated() {
        let body = r#"<ListBucketResult>
  <IsTruncated>true</IsTruncated>
  <NextContinuationToken>1PagE2Tok</NextContinuationToken>
  <Contents><Key>a</Key><Size>1</Size></Contents>
</ListBucketResult>"#;
        let page = S3Backend::parse_list_response(body).unwrap();
        assert_eq!(page.next.as_deref(), Some("1PagE2Tok"));
    }

    /// S3 may echo a token on the final page; trusting it without checking
    /// IsTruncated causes an extra round trip and, worse, a caller that never
    /// terminates if the service keeps echoing it.
    #[test]
    fn list_ignores_a_token_when_not_truncated() {
        let body = r#"<ListBucketResult>
  <IsTruncated>false</IsTruncated>
  <NextContinuationToken>stale</NextContinuationToken>
  <Contents><Key>a</Key><Size>1</Size></Contents>
</ListBucketResult>"#;
        let page = S3Backend::parse_list_response(body).unwrap();
        assert_eq!(page.next, None);
    }

    /// Keys legitimately contain `&`, which arrives escaped. Leaving it escaped
    /// names an object that does not exist.
    #[test]
    fn list_unescapes_keys() {
        let body = r#"<ListBucketResult><IsTruncated>false</IsTruncated>
  <Contents><Key>a&amp;b/c.bin</Key><Size>7</Size></Contents></ListBucketResult>"#;
        let page = S3Backend::parse_list_response(body).unwrap();
        assert_eq!(page.objects[0].key, "a&b/c.bin");
    }

    #[test]
    fn list_of_an_empty_prefix_is_an_empty_page_not_an_error() {
        let body = r#"<ListBucketResult><IsTruncated>false</IsTruncated><KeyCount>0</KeyCount></ListBucketResult>"#;
        let page = S3Backend::parse_list_response(body).unwrap();
        assert!(page.objects.is_empty());
        assert_eq!(page.next, None);
    }

    /// An entry missing its size is a malformed response, not a zero-byte
    /// object — reporting it as zero would make a reader believe the object is
    /// empty.
    #[test]
    fn list_rejects_an_entry_without_a_size() {
        let body = r#"<ListBucketResult><IsTruncated>false</IsTruncated>
  <Contents><Key>a</Key></Contents></ListBucketResult>"#;
        assert!(S3Backend::parse_list_response(body).is_err());
    }

    #[tokio::test]
    async fn list_validation_keeps_request_id_and_safe_reason() {
        for (body, reason) in [
            (
                bytes::Bytes::from_static(&[0xff]),
                "S3 listing body is not UTF-8",
            ),
            (
                bytes::Bytes::from_static(b"<Contents><Size>1</Size></Contents>"),
                "S3 listing entry has no <Key>",
            ),
            (
                bytes::Bytes::from_static(b"<Contents><Key>private-object</Key></Contents>"),
                "S3 listing entry has no usable <Size>",
            ),
        ] {
            let http = MockHttp::new(HttpResponse {
                status: 200,
                headers: vec![("X-Amz-Request-Id".into(), "list-123".into())],
                body,
            });
            let backend = S3Backend::new(S3Config::aws("us-east-1"), creds(), http);
            let (error, diagnostic) =
                capture_read_diagnostic(backend.list_objects("bucket", "", None, 1000))
                    .await
                    .unwrap_err();
            assert!(matches!(error, Error::Backend(_)));
            let diagnostic = diagnostic.unwrap();
            assert!(diagnostic.contains("S3 LIST -> HTTP 200 s3_request_id=list-123"));
            assert!(diagnostic.contains(reason), "{diagnostic}");
            assert!(!diagnostic.contains("private-object"), "{diagnostic}");
        }
    }

    #[tokio::test]
    async fn list_request_carries_query_and_is_signed() {
        let http = MockHttp::new(HttpResponse {
            status: 200,
            headers: vec![],
            body: bytes::Bytes::from_static(LIST_BODY.as_bytes()),
        });
        let backend = S3Backend::new(S3Config::aws("us-east-1"), creds(), http.clone());
        let page = backend
            .list_objects("bucket", "data/", None, 1000)
            .await
            .unwrap();
        assert_eq!(page.objects.len(), 2);

        let req = http.last.lock().unwrap().clone().unwrap();
        assert!(req.url.contains("list-type=2"), "url: {}", req.url);
        assert!(
            req.url.contains("prefix=data%2F"),
            "prefix must be encoded: {}",
            req.url
        );
        assert!(
            req.headers
                .iter()
                .any(|(k, _)| k.eq_ignore_ascii_case("authorization")),
            "listing must be signed"
        );
    }

    /// max_keys above S3's ceiling is clamped rather than sent verbatim, so a
    /// caller cannot ask for an unbounded page.
    #[tokio::test]
    async fn list_clamps_max_keys_to_the_service_maximum() {
        let http = MockHttp::new(HttpResponse {
            status: 200,
            headers: vec![],
            body: bytes::Bytes::from_static(LIST_BODY.as_bytes()),
        });
        let backend = S3Backend::new(S3Config::aws("us-east-1"), creds(), http.clone());
        backend
            .list_objects("bucket", "", None, 100_000)
            .await
            .unwrap();
        let req = http.last.lock().unwrap().clone().unwrap();
        assert!(req.url.contains("max-keys=1000"), "url: {}", req.url);
    }

    #[tokio::test]
    async fn raw_streamed_put_is_resigned_and_preserves_metadata() {
        let http = MockHttp::new(HttpResponse {
            status: 200,
            headers: vec![("etag".into(), "\"v2\"".into())],
            body: bytes::Bytes::new(),
        });
        let backend = S3Backend::new(S3Config::aws("us-east-1"), creds(), http.clone());
        let body = futures::stream::iter([Ok(bytes::Bytes::from_static(b"abc"))]);
        backend
            .execute_put_body_raw(
                &obj(),
                &[("x-amz-meta-owner".into(), "team-a".into())],
                Box::pin(body),
                3,
                "UNSIGNED-PAYLOAD",
            )
            .await
            .unwrap();

        let (request, body, len) = http.last_body.lock().unwrap().clone().unwrap();
        assert_eq!(body, b"abc");
        assert_eq!(len, 3);
        assert_eq!(
            request.header("x-amz-content-sha256"),
            Some("UNSIGNED-PAYLOAD")
        );
        assert_eq!(request.header("x-amz-meta-owner"), Some("team-a"));
        let authorization = request.header("authorization").unwrap();
        assert!(authorization.contains("x-amz-meta-owner"));
    }

    #[tokio::test]
    async fn copy_source_is_signed_with_origin_credentials() {
        let http = MockHttp::new(HttpResponse {
            status: 200,
            headers: Vec::new(),
            body: bytes::Bytes::new(),
        });
        let backend = S3Backend::new(S3Config::aws("us-east-1"), creds(), http.clone());
        backend
            .execute_copy_raw(
                &obj(),
                &[("x-amz-copy-source".into(), "/source/key".into())],
            )
            .await
            .unwrap();
        let request = http.last.lock().unwrap().clone().unwrap();
        assert_eq!(request.header("x-amz-copy-source"), Some("/source/key"));
        assert!(request
            .header("authorization")
            .unwrap()
            .contains("x-amz-copy-source"));
    }

    #[tokio::test]
    async fn multipart_post_query_and_body_are_resigned() {
        let http = MockHttp::new(HttpResponse {
            status: 200,
            headers: Vec::new(),
            body: bytes::Bytes::new(),
        });
        let backend = S3Backend::new(S3Config::aws("us-east-1"), creds(), http.clone());
        let body = futures::stream::iter([Ok(bytes::Bytes::from_static(b"<Complete/>"))]);
        backend
            .execute_multipart_body_raw(
                S3MultipartRequest {
                    method: Method::Post,
                    object: &obj(),
                    query: "uploadId=opaque%2Fid",
                    headers: &[("x-amz-meta-operation".into(), "complete".into())],
                },
                Box::pin(body),
                11,
                "UNSIGNED-PAYLOAD",
            )
            .await
            .unwrap();

        let (request, body, len) = http.last_body.lock().unwrap().clone().unwrap();
        assert_eq!(request.method, Method::Post);
        assert!(request.url.ends_with("?uploadId=opaque%2Fid"));
        assert_eq!(body, b"<Complete/>");
        assert_eq!(len, 11);
        assert_eq!(
            request.header("x-amz-content-sha256"),
            Some("UNSIGNED-PAYLOAD")
        );
        assert!(request
            .header("authorization")
            .unwrap()
            .contains("x-amz-meta-operation"));
    }
}
