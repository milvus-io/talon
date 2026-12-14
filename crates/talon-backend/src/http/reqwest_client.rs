//! A concrete [`HttpClient`] backed by [`reqwest`] (rustls TLS).
//!
//! The backends ([`AzureBackend`](crate::AzureBackend) etc.) are generic over
//! [`HttpClient`] so they stay offline-testable with a mock; this is the real
//! networked implementation wired in production. It performs a ranged GET or a
//! HEAD over HTTPS and maps the response into the crate's transport-agnostic
//! [`HttpResponse`].
//!
//! Only the pieces the backends need are implemented (GET/HEAD, request headers,
//! status + response headers + body). Auth is expected to be baked into the URL
//! (e.g. an Azure SAS query string) or carried in `HttpRequest::headers`; this
//! client does no signing of its own.

use async_trait::async_trait;
use futures::StreamExt;
use std::path::Path;
use tokio::io::AsyncReadExt;
use tokio_util::io::ReaderStream;

use crate::http::{
    HttpClient, HttpMutationError, HttpRequest, HttpRequestBody, HttpResponse, HttpStreamResponse,
    Method,
};

/// Cap on establishing a TCP+TLS connection. Independent of transfer size, so a
/// slow connect always indicates a fault rather than a large object.
const CONNECT_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(10);

/// Last-resort ceiling on a whole request. Sized well above any deadline the
/// retry decorator would compute so it never fires first in normal operation.
const REQUEST_BACKSTOP_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(300);

/// How long an idle pooled connection is kept before being dropped.
const POOL_IDLE_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(90);

/// A `reqwest`-backed HTTP client.
pub struct ReqwestClient {
    inner: reqwest::Client,
}

impl ReqwestClient {
    /// Build a client with sensible pooled defaults.
    ///
    /// The timeouts here are a **backstop for undecorated use**, not the primary
    /// deadline. [`RetryingHttpClient`](crate::retry::RetryingHttpClient) owns
    /// the real per-attempt deadline, which scales with transfer size; the flat
    /// ceiling below is deliberately far larger so it never preempts that
    /// calculation, and exists only so a bare `ReqwestClient` cannot hang
    /// forever on a wedged origin. `connect_timeout` is separate and short:
    /// establishing a connection is size-independent, so a slow connect is
    /// always a fault.
    pub fn new() -> Self {
        let inner = reqwest::Client::builder()
            .dns_resolver(super::dns::DnsResolver::shared())
            .connect_timeout(CONNECT_TIMEOUT)
            .timeout(REQUEST_BACKSTOP_TIMEOUT)
            .pool_idle_timeout(POOL_IDLE_TIMEOUT)
            .build()
            // The builder only fails if the TLS backend cannot initialize, which
            // is a process-level fault; fall back so construction stays infallible.
            .unwrap_or_else(|_| reqwest::Client::new());
        Self { inner }
    }

    /// Build a client that also trusts PEM root certificates from `SSL_CERT_FILE`
    /// when configured, failing fast if the configured bundle cannot be loaded.
    pub fn from_env() -> Result<Self, String> {
        let extra_roots = super::load_env_ca_certificates()?;
        let mut builder = reqwest::Client::builder()
            .dns_resolver(super::dns::DnsResolver::shared())
            .connect_timeout(CONNECT_TIMEOUT)
            .timeout(REQUEST_BACKSTOP_TIMEOUT)
            .pool_idle_timeout(POOL_IDLE_TIMEOUT);
        for cert in extra_roots {
            let parsed = reqwest::Certificate::from_der(cert.as_ref())
                .map_err(|err| format!("invalid CA certificate in SSL_CERT_FILE: {err}"))?;
            builder = builder.add_root_certificate(parsed);
        }
        let inner = builder
            .build()
            .map_err(|err| format!("reqwest client initialization failed: {err}"))?;
        Ok(Self { inner })
    }

    /// Build over a pre-configured [`reqwest::Client`] (timeouts, proxies, etc.).
    pub fn with_client(inner: reqwest::Client) -> Self {
        Self { inner }
    }
}

impl Default for ReqwestClient {
    fn default() -> Self {
        Self::new()
    }
}

#[async_trait]
impl HttpClient for ReqwestClient {
    async fn execute(&self, req: HttpRequest) -> Result<HttpResponse, String> {
        self.execute_mutation(req)
            .await
            .map_err(|error| error.to_string())
    }

    async fn execute_mutation(&self, req: HttpRequest) -> Result<HttpResponse, HttpMutationError> {
        let operation = talon_telemetry::Operation::new(
            "HTTP attempt",
            "client",
            talon_telemetry::TraceParent::Inherit,
        );
        operation.text(
            "http.request.method",
            match req.method {
                Method::Get => "GET",
                Method::Head => "HEAD",
                Method::Put => "PUT",
                Method::Post => "POST",
                Method::Delete => "DELETE",
            },
        );
        // reqwest may redirect or transparently retry. This is execute-level,
        // not a claim that exactly one physical send reached the origin.
        operation.text("talon.http.attempt_boundary", "reqwest.execute");
        let result = operation
            .scope(async {
                let method = match req.method {
                    Method::Get => reqwest::Method::GET,
                    Method::Head => reqwest::Method::HEAD,
                    Method::Put => reqwest::Method::PUT,
                    Method::Post => reqwest::Method::POST,
                    Method::Delete => reqwest::Method::DELETE,
                };
                let mut builder = self.inner.request(method, &req.url);
                for (k, v) in &req.headers {
                    builder = builder.header(k.as_str(), v.as_str());
                }
                if !req.body.is_empty() {
                    builder = builder.body(req.body.clone());
                }
                let request = build_origin_request(builder)?;
                let started = operation.is_recording().then(std::time::Instant::now);
                let mut resp = self
                    .inner
                    .execute(request)
                    .await
                    .map_err(unconfirmed_mutation)?;
                if let Some(started) = started {
                    operation.record(
                        "talon.http.headers_wait_us",
                        started.elapsed().as_micros() as u64,
                    );
                }
                operation.record("http.response.status_code", resp.status().as_u16() as u64);
                let status = resp.status().as_u16();
                let headers = resp
                    .headers()
                    .iter()
                    .map(|(k, v)| (k.as_str().to_string(), v.to_str().unwrap_or("").to_string()))
                    .collect();
                let body = if operation.is_recording() {
                    let mut body = bytes::BytesMut::new();
                    while let Some(chunk) = resp.chunk().await.map_err(unconfirmed_mutation)? {
                        body.extend_from_slice(&chunk);
                        operation.record("talon.origin.body_bytes", body.len() as u64);
                    }
                    body.freeze()
                } else {
                    resp.bytes().await.map_err(unconfirmed_mutation)?
                };
                Ok(HttpResponse {
                    status,
                    headers,
                    body,
                })
            })
            .await;
        operation.outcome(match &result {
            Ok(response) if response.status >= 400 => "http_error",
            Ok(_) => "success",
            Err(_) => "error",
        });
        result
    }

    async fn execute_stream(&self, req: HttpRequest) -> Result<HttpStreamResponse, String> {
        let operation = talon_telemetry::Operation::new(
            "HTTP attempt",
            "client",
            talon_telemetry::TraceParent::Inherit,
        );

        operation.text(
            "http.request.method",
            match req.method {
                Method::Get => "GET",
                Method::Head => "HEAD",
                Method::Put => "PUT",
                Method::Post => "POST",
                Method::Delete => "DELETE",
            },
        );
        operation.text("talon.http.attempt_boundary", "reqwest.execute");
        let method = match req.method {
            Method::Get => reqwest::Method::GET,
            Method::Head => reqwest::Method::HEAD,
            Method::Put => reqwest::Method::PUT,
            Method::Post => reqwest::Method::POST,
            Method::Delete => reqwest::Method::DELETE,
        };
        let mut builder = self.inner.request(method, &req.url);
        for (key, value) in &req.headers {
            builder = builder.header(key.as_str(), value.as_str());
        }
        if !req.body.is_empty() {
            builder = builder.body(req.body.clone());
        }
        let started = operation.is_recording().then(std::time::Instant::now);
        let response = match operation.scope(builder.send()).await {
            Ok(response) => response,
            Err(error) => {
                operation.outcome(if error.is_timeout() {
                    "timeout"
                } else {
                    "error"
                });
                return Err(sanitize_error(error));
            }
        };
        if let Some(started) = started {
            operation.record(
                "talon.http.headers_wait_us",
                started.elapsed().as_micros() as u64,
            );
        }
        operation.record(
            "http.response.status_code",
            response.status().as_u16() as u64,
        );
        let status = response.status().as_u16();
        let headers = response
            .headers()
            .iter()
            .map(|(key, value)| {
                (
                    key.as_str().to_string(),
                    value.to_str().unwrap_or("").to_string(),
                )
            })
            .collect();
        let body = response
            .bytes_stream()
            .map(|chunk| chunk.map_err(sanitize_error));
        Ok(HttpStreamResponse {
            status,
            headers,
            body: if operation.is_recording() {
                Box::pin(ObservedBody {
                    inner: Box::pin(body),
                    operation,
                    bytes: 0,
                    http_error: status >= 400,
                })
            } else {
                Box::pin(body)
            },
        })
    }

    async fn execute_file(
        &self,
        req: HttpRequest,
        path: &Path,
        len: u64,
    ) -> Result<HttpResponse, String> {
        let method = match req.method {
            Method::Get => reqwest::Method::GET,
            Method::Head => reqwest::Method::HEAD,
            Method::Put => reqwest::Method::PUT,
            Method::Post => reqwest::Method::POST,
            Method::Delete => reqwest::Method::DELETE,
        };
        let mut builder = self.inner.request(method, &req.url);
        for (k, v) in &req.headers {
            builder = builder.header(k.as_str(), v.as_str());
        }
        let file = tokio::fs::File::open(path)
            .await
            .map_err(|error| format!("open streamed request body: {error}"))?;
        let actual_len = file
            .metadata()
            .await
            .map_err(|error| format!("stat streamed request body: {error}"))?
            .len();
        if actual_len < len {
            return Err(format!(
                "streamed request body is {actual_len} bytes, expected at least {len}"
            ));
        }
        let stream = ReaderStream::new(file.take(len));
        builder = builder.body(reqwest::Body::wrap_stream(stream));
        let resp = builder.send().await.map_err(sanitize_error)?;
        let status = resp.status().as_u16();
        let headers = resp
            .headers()
            .iter()
            .map(|(k, v)| (k.as_str().to_string(), v.to_str().unwrap_or("").to_string()))
            .collect();
        let body = resp.bytes().await.map_err(sanitize_error)?;
        Ok(HttpResponse {
            status,
            headers,
            body,
        })
    }

    async fn execute_body(
        &self,
        req: HttpRequest,
        body: HttpRequestBody,
        len: u64,
    ) -> Result<HttpResponse, String> {
        self.execute_mutation_body(req, body, len)
            .await
            .map_err(|error| error.to_string())
    }

    async fn execute_mutation_body(
        &self,
        req: HttpRequest,
        body: HttpRequestBody,
        len: u64,
    ) -> Result<HttpResponse, HttpMutationError> {
        let method = match req.method {
            Method::Get => reqwest::Method::GET,
            Method::Head => reqwest::Method::HEAD,
            Method::Put => reqwest::Method::PUT,
            Method::Post => reqwest::Method::POST,
            Method::Delete => reqwest::Method::DELETE,
        };
        let mut builder = self.inner.request(method, &req.url);
        for (key, value) in &req.headers {
            if key.eq_ignore_ascii_case(reqwest::header::CONTENT_LENGTH.as_str()) {
                continue;
            }
            builder = builder.header(key.as_str(), value.as_str());
        }
        let forwarded = body.map(|chunk| chunk.map_err(std::io::Error::other));
        builder = builder
            .header(reqwest::header::CONTENT_LENGTH, len)
            .body(reqwest::Body::wrap_stream(forwarded));
        let request = build_origin_request(builder)?;
        let response = self
            .inner
            .execute(request)
            .await
            .map_err(unconfirmed_mutation)?;
        let status = response.status().as_u16();
        let headers = response
            .headers()
            .iter()
            .map(|(key, value)| {
                (
                    key.as_str().to_string(),
                    value.to_str().unwrap_or("").to_string(),
                )
            })
            .collect();
        let body = response.bytes().await.map_err(unconfirmed_mutation)?;
        Ok(HttpResponse {
            status,
            headers,
            body,
        })
    }
}

fn build_origin_request(
    builder: reqwest::RequestBuilder,
) -> Result<reqwest::Request, HttpMutationError> {
    let request = builder
        .build()
        .map_err(|error| HttpMutationError::BeforeDispatch(sanitize_error(error)))?;
    if !matches!(request.url().scheme(), "http" | "https") {
        return Err(HttpMutationError::BeforeDispatch(
            "origin URL must use HTTP or HTTPS".into(),
        ));
    }
    Ok(request)
}

fn unconfirmed_mutation(error: reqwest::Error) -> HttpMutationError {
    HttpMutationError::Unconfirmed(sanitize_error(error))
}

struct ObservedBody {
    inner: std::pin::Pin<Box<dyn futures::Stream<Item = Result<bytes::Bytes, String>> + Send>>,
    operation: talon_telemetry::Operation,
    bytes: u64,
    http_error: bool,
}
impl futures::Stream for ObservedBody {
    type Item = Result<bytes::Bytes, String>;
    fn poll_next(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Option<Self::Item>> {
        let this = &mut *self;
        let result = this
            .operation
            .in_scope(|| this.inner.as_mut().poll_next(cx));
        match &result {
            std::task::Poll::Ready(Some(Ok(chunk))) => {
                self.bytes += chunk.len() as u64;
                self.operation.record("talon.origin.body_bytes", self.bytes);
            }
            std::task::Poll::Ready(Some(Err(_))) => self.operation.outcome("error"),
            std::task::Poll::Ready(None) => self.operation.outcome(if self.http_error {
                "http_error"
            } else {
                "success"
            }),
            _ => {}
        }
        result
    }
}

/// Stringify a `reqwest::Error` **without its URL**.
///
/// `reqwest::Error`'s `Display` embeds the request URL, and the backend URL can
/// carry an Azure SAS token (or other query-string credential). This error is
/// returned verbatim to a credential-less client over the data plane, so a
/// transport-layer failure (DNS/TLS/connect/timeout) must never leak the
/// SAS-bearing URL. `without_url()` strips it before stringifying (issue #116).
fn sanitize_error(error: reqwest::Error) -> String {
    error.without_url().to_string()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::http::HttpRequest;
    use tokio::io::AsyncWriteExt as _;

    #[tokio::test]
    async fn malformed_mutation_headers_fail_before_dispatch() {
        let client = ReqwestClient::new();
        let request = HttpRequest::new(
            Method::Put,
            "http://127.0.0.1:1/blob".into(),
            vec![("authorization".into(), "Bearer invalid\r\n".into())],
        );
        assert!(matches!(
            client.execute_mutation(request.clone()).await,
            Err(HttpMutationError::BeforeDispatch(_))
        ));
        let body =
            futures::stream::poll_fn(|_| panic!("invalid request must not consume its body"));
        assert!(matches!(
            client
                .execute_mutation_body(request, Box::pin(body), 4)
                .await,
            Err(HttpMutationError::BeforeDispatch(_))
        ));
    }

    #[tokio::test]
    async fn transport_error_does_not_leak_sas_url() {
        // A connect failure to a URL carrying a SAS-like query string must not
        // surface that URL (and thus the token) in the returned error string.
        let secret = "sig=SUPERSECRETsignature123&se=2030-01-01";
        let url = format!("https://nonexistent-host.invalid.example/container/blob.bin?{secret}");
        let client = ReqwestClient::new();
        let err = client
            .execute(HttpRequest {
                method: Method::Get,
                url,
                headers: Vec::new(),
                body: bytes::Bytes::new(),
            })
            .await
            .expect_err("request to an unresolvable host must fail");
        assert!(
            !err.contains("SUPERSECRETsignature123"),
            "error leaked the SAS token: {err}"
        );
        assert!(
            !err.contains("nonexistent-host.invalid.example"),
            "error leaked the URL: {err}"
        );
    }

    #[tokio::test]
    async fn streamed_body_sends_exactly_one_trusted_content_length() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let server = tokio::spawn(async move {
            let (mut stream, _) = listener.accept().await.unwrap();
            let mut request = Vec::new();
            let mut buffer = [0_u8; 1024];
            while !request.windows(4).any(|window| window == b"\r\n\r\n") {
                let read = stream.read(&mut buffer).await.unwrap();
                assert!(read > 0);
                request.extend_from_slice(&buffer[..read]);
            }
            stream
                .write_all(b"HTTP/1.1 201 Created\r\nContent-Length: 0\r\n\r\n")
                .await
                .unwrap();
            request
        });
        let client = ReqwestClient::new();
        let body = Box::pin(futures::stream::once(async {
            Ok(bytes::Bytes::from_static(b"body"))
        }));

        let response = client
            .execute_body(
                HttpRequest {
                    method: Method::Put,
                    url: format!("http://localhost:{}/object", address.port()),
                    headers: vec![("Content-Length".into(), "999".into())],
                    body: bytes::Bytes::new(),
                },
                body,
                4,
            )
            .await
            .unwrap();

        assert_eq!(response.status, 201);
        let request = String::from_utf8(server.await.unwrap()).unwrap();
        let content_lengths = request
            .lines()
            .filter(|line| line.to_ascii_lowercase().starts_with("content-length:"))
            .collect::<Vec<_>>();
        assert_eq!(content_lengths, ["content-length: 4"]);
    }
}
