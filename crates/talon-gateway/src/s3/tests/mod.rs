use super::*;
use crate::s3_delete_xml::MAX_DELETE_OBJECTS_KEYS;
use axum::body::to_bytes;
use std::collections::VecDeque;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::Mutex;

mod bucket;
mod mutations;
mod reads;

type ListRequest = (String, String, Option<String>, Option<String>, u32);

struct MockCache {
    response: Result<Vec<Bytes>, CacheReadError>,
}

impl S3Cache for MockCache {
    fn stream(&self, _request: S3CacheRequest<'_>) -> Result<CacheStream, CacheReadError> {
        match &self.response {
            Ok(chunks) => Ok(Box::pin(futures::stream::iter(
                chunks.clone().into_iter().map(Ok),
            ))),
            Err(CacheReadError::Unavailable(message)) => {
                Err(CacheReadError::Unavailable(message.clone()))
            }
            Err(CacheReadError::Timeout(message)) => Err(CacheReadError::Timeout(message.clone())),
            Err(CacheReadError::Protocol(message)) => {
                Err(CacheReadError::Protocol(message.clone()))
            }
            _ => unreachable!("test cache response"),
        }
    }
}

struct DropSignal(Arc<AtomicBool>);

impl Drop for DropSignal {
    fn drop(&mut self) {
        self.0.store(true, Ordering::SeqCst);
    }
}

struct DemandCache {
    polls: Arc<AtomicUsize>,
    dropped: Arc<AtomicBool>,
}

impl DemandCache {
    fn new() -> Arc<Self> {
        Arc::new(Self {
            polls: Arc::new(AtomicUsize::new(0)),
            dropped: Arc::new(AtomicBool::new(false)),
        })
    }
}

impl S3Cache for DemandCache {
    fn stream(&self, _request: S3CacheRequest<'_>) -> Result<CacheStream, CacheReadError> {
        let chunks = VecDeque::from([Bytes::from_static(b"abc"), Bytes::from_static(b"def")]);
        let polls = Arc::clone(&self.polls);
        let guard = DropSignal(Arc::clone(&self.dropped));
        Ok(Box::pin(futures::stream::unfold(
            (chunks, guard),
            move |(mut chunks, guard)| {
                let polls = Arc::clone(&polls);
                async move {
                    polls.fetch_add(1, Ordering::SeqCst);
                    chunks.pop_front().map(|chunk| (Ok(chunk), (chunks, guard)))
                }
            },
        )))
    }
}

struct MockOrigin {
    lists: Mutex<Vec<ListRequest>>,
}

struct MutationCache {
    invalidations: AtomicUsize,
}

impl S3Cache for MutationCache {
    fn stream(&self, _request: S3CacheRequest<'_>) -> Result<CacheStream, CacheReadError> {
        unreachable!("mutation tests do not read")
    }

    fn invalidate_object(&self, _object: &ObjectId) -> usize {
        self.invalidations.fetch_add(1, Ordering::SeqCst);
        1
    }
}

struct MutationOrigin {
    response: Mutex<Result<HttpResponse, String>>,
    calls: AtomicUsize,
    body: Mutex<Vec<u8>>,
    headers: Mutex<Vec<(String, String)>>,
}

type MultipartCall = (Method, String, Vec<(String, String)>, Vec<u8>);

struct MultipartOrigin {
    responses: Mutex<VecDeque<Result<HttpResponse, String>>>,
    calls: Mutex<Vec<MultipartCall>>,
}

impl MultipartOrigin {
    fn new(responses: impl IntoIterator<Item = Result<HttpResponse, String>>) -> Arc<Self> {
        Arc::new(Self {
            responses: Mutex::new(responses.into_iter().collect()),
            calls: Mutex::new(Vec::new()),
        })
    }

    fn response(&self) -> Result<HttpResponse, String> {
        self.responses
            .lock()
            .unwrap()
            .pop_front()
            .expect("multipart test provided one response per origin call")
    }
}

struct StallingMutationOrigin;

#[async_trait]
impl S3Origin for StallingMutationOrigin {
    async fn head(
        &self,
        _object: &ObjectId,
        _conditions: &[(String, String)],
    ) -> Result<HttpResponse, String> {
        unreachable!("mutation test does not stat")
    }

    async fn get(
        &self,
        _object: &ObjectId,
        _range: Option<(u64, u64)>,
        _conditions: &[(String, String)],
    ) -> Result<HttpStreamResponse, String> {
        unreachable!("mutation test does not read")
    }

    async fn list(
        &self,
        _bucket: &str,
        _prefix: &str,
        _delimiter: Option<&str>,
        _continuation_token: Option<&str>,
        _max_keys: u32,
        _encoding_type: Option<&str>,
    ) -> Result<HttpResponse, String> {
        unreachable!("mutation test does not list")
    }

    async fn put_body(
        &self,
        _object: &ObjectId,
        _headers: &[(String, String)],
        mut body: HttpRequestBody,
        _len: u64,
        _payload_hash: &str,
    ) -> Result<HttpResponse, String> {
        let _ = body.next().await;
        futures::future::pending().await
    }
}

impl MutationOrigin {
    fn new(response: Result<HttpResponse, String>) -> Arc<Self> {
        Arc::new(Self {
            response: Mutex::new(response),
            calls: AtomicUsize::new(0),
            body: Mutex::new(Vec::new()),
            headers: Mutex::new(Vec::new()),
        })
    }

    fn response(&self) -> Result<HttpResponse, String> {
        self.response.lock().unwrap().clone()
    }
}

#[async_trait]
impl S3Origin for MutationOrigin {
    async fn head(
        &self,
        _object: &ObjectId,
        _conditions: &[(String, String)],
    ) -> Result<HttpResponse, String> {
        unreachable!("mutation tests do not stat")
    }

    async fn get(
        &self,
        _object: &ObjectId,
        _range: Option<(u64, u64)>,
        _conditions: &[(String, String)],
    ) -> Result<HttpStreamResponse, String> {
        unreachable!("mutation tests do not read")
    }

    async fn list(
        &self,
        _bucket: &str,
        _prefix: &str,
        _delimiter: Option<&str>,
        _continuation_token: Option<&str>,
        _max_keys: u32,
        _encoding_type: Option<&str>,
    ) -> Result<HttpResponse, String> {
        unreachable!("mutation tests do not list")
    }

    async fn put_body(
        &self,
        _object: &ObjectId,
        headers: &[(String, String)],
        mut body: HttpRequestBody,
        _len: u64,
        _payload_hash: &str,
    ) -> Result<HttpResponse, String> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        *self.headers.lock().unwrap() = headers.to_vec();
        while let Some(chunk) = body.next().await {
            self.body.lock().unwrap().extend_from_slice(&chunk?);
        }
        self.response()
    }

    async fn put_file(
        &self,
        _object: &ObjectId,
        headers: &[(String, String)],
        path: &std::path::Path,
        _len: u64,
        _payload_hash: &str,
    ) -> Result<HttpResponse, String> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        *self.headers.lock().unwrap() = headers.to_vec();
        *self.body.lock().unwrap() = tokio::fs::read(path).await.map_err(|e| e.to_string())?;
        self.response()
    }

    async fn copy(
        &self,
        _object: &ObjectId,
        headers: &[(String, String)],
    ) -> Result<HttpResponse, String> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        *self.headers.lock().unwrap() = headers.to_vec();
        self.response()
    }

    async fn delete(
        &self,
        _object: &ObjectId,
        conditions: &[(String, String)],
    ) -> Result<HttpResponse, String> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        *self.headers.lock().unwrap() = conditions.to_vec();
        self.response()
    }

    async fn delete_objects(
        &self,
        _bucket: &str,
        headers: &[(String, String)],
        body: Bytes,
    ) -> Result<HttpResponse, String> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        *self.headers.lock().unwrap() = headers.to_vec();
        *self.body.lock().unwrap() = body.to_vec();
        self.response()
    }
}

#[async_trait]
impl S3Origin for MultipartOrigin {
    async fn head(
        &self,
        _object: &ObjectId,
        _conditions: &[(String, String)],
    ) -> Result<HttpResponse, String> {
        unreachable!("multipart tests do not stat")
    }

    async fn get(
        &self,
        _object: &ObjectId,
        _range: Option<(u64, u64)>,
        _conditions: &[(String, String)],
    ) -> Result<HttpStreamResponse, String> {
        unreachable!("multipart tests do not read objects")
    }

    async fn list(
        &self,
        _bucket: &str,
        _prefix: &str,
        _delimiter: Option<&str>,
        _continuation_token: Option<&str>,
        _max_keys: u32,
        _encoding_type: Option<&str>,
    ) -> Result<HttpResponse, String> {
        unreachable!("multipart tests do not list objects")
    }

    async fn multipart(&self, request: S3MultipartRequest<'_>) -> Result<HttpResponse, String> {
        self.calls.lock().unwrap().push((
            request.method,
            request.query.into(),
            request.headers.to_vec(),
            Vec::new(),
        ));
        self.response()
    }

    async fn multipart_body(
        &self,
        request: S3MultipartRequest<'_>,
        mut body: HttpRequestBody,
        _len: u64,
        _payload_hash: &str,
    ) -> Result<HttpResponse, String> {
        let mut bytes = Vec::new();
        while let Some(chunk) = body.next().await {
            bytes.extend_from_slice(&chunk?);
        }
        self.calls.lock().unwrap().push((
            request.method,
            request.query.into(),
            request.headers.to_vec(),
            bytes,
        ));
        self.response()
    }

    async fn multipart_file(
        &self,
        request: S3MultipartRequest<'_>,
        path: &std::path::Path,
        _len: u64,
        _payload_hash: &str,
    ) -> Result<HttpResponse, String> {
        let bytes = tokio::fs::read(path)
            .await
            .map_err(|error| error.to_string())?;
        self.calls.lock().unwrap().push((
            request.method,
            request.query.into(),
            request.headers.to_vec(),
            bytes,
        ));
        self.response()
    }
}

fn mutation_adapter(cache: Arc<MutationCache>, origin: Arc<MutationOrigin>) -> S3Adapter {
    S3Adapter::new(S3AdapterConfig::path_style("localhost"), cache, origin).unwrap()
}

impl MockOrigin {
    fn new() -> Arc<Self> {
        Arc::new(Self {
            lists: Mutex::new(Vec::new()),
        })
    }
}

#[async_trait]
impl S3Origin for MockOrigin {
    async fn head(
        &self,
        _object: &ObjectId,
        _conditions: &[(String, String)],
    ) -> Result<HttpResponse, String> {
        Ok(HttpResponse {
            status: 200,
            headers: vec![
                ("content-length".into(), "6".into()),
                ("etag".into(), "\"v1\"".into()),
                (
                    "last-modified".into(),
                    "Sun, 06 Nov 1994 08:49:37 GMT".into(),
                ),
            ],
            body: Bytes::new(),
        })
    }

    async fn get(
        &self,
        _object: &ObjectId,
        range: Option<(u64, u64)>,
        _conditions: &[(String, String)],
    ) -> Result<HttpStreamResponse, String> {
        let bytes = match range {
            Some((start, end)) => {
                Bytes::from_static(b"abcdef").slice(start as usize..=end as usize)
            }
            None => Bytes::from_static(b"abcdef"),
        };
        Ok(HttpStreamResponse {
            status: if range.is_some() { 206 } else { 200 },
            headers: Vec::new(),
            body: Box::pin(futures::stream::once(async move { Ok(bytes) })),
        })
    }

    async fn list(
        &self,
        bucket: &str,
        prefix: &str,
        delimiter: Option<&str>,
        continuation_token: Option<&str>,
        max_keys: u32,
        _encoding_type: Option<&str>,
    ) -> Result<HttpResponse, String> {
        self.lists.lock().unwrap().push((
            bucket.into(),
            prefix.into(),
            delimiter.map(str::to_string),
            continuation_token.map(str::to_string),
            max_keys,
        ));
        Ok(HttpResponse {
            status: 200,
            headers: vec![("content-type".into(), "application/xml".into())],
            body: Bytes::from_static(b"<ListBucketResult/>"),
        })
    }
}

struct UnavailableOrigin;

#[async_trait]
impl S3Origin for UnavailableOrigin {
    async fn head(
        &self,
        _object: &ObjectId,
        _conditions: &[(String, String)],
    ) -> Result<HttpResponse, String> {
        Err("connect failed at https://s3.example/?secret=credential".into())
    }

    async fn get(
        &self,
        _object: &ObjectId,
        _range: Option<(u64, u64)>,
        _conditions: &[(String, String)],
    ) -> Result<HttpStreamResponse, String> {
        unreachable!("HEAD failure must stop GET dispatch")
    }

    async fn list(
        &self,
        _bucket: &str,
        _prefix: &str,
        _delimiter: Option<&str>,
        _continuation_token: Option<&str>,
        _max_keys: u32,
        _encoding_type: Option<&str>,
    ) -> Result<HttpResponse, String> {
        unreachable!("test only dispatches object reads")
    }
}

fn adapter(cache: MockCache, origin: Arc<MockOrigin>) -> S3Adapter {
    S3Adapter::new(
        S3AdapterConfig::path_style("localhost"),
        Arc::new(cache),
        origin,
    )
    .unwrap()
}

fn request(method: axum::http::Method, uri: &str) -> Request {
    Request::builder()
        .method(method)
        .uri(uri)
        .header(header::HOST, "localhost")
        .body(Body::empty())
        .unwrap()
}

fn authenticated_request(method: &str, uri: &str, body: Body) -> Request {
    let mut request = Request::builder()
        .method(method)
        .uri(uri)
        .header(header::HOST, "localhost")
        .body(body)
        .unwrap();
    request
        .extensions_mut()
        .insert(AuthenticatedPrincipal::new("multipart-user", "account-a"));
    request
}

fn context() -> GatewayRequestContext {
    GatewayRequestContext {
        request_id: "00000000-0000-4000-8000-000000000001".into(),
        started: std::time::Instant::now(),
    }
}
#[test]
fn parses_path_and_virtual_host_targets() {
    let path = request(axum::http::Method::GET, "/bucket/a%20b/c");
    let parsed = parse_target(&path, &S3AdapterConfig::path_style("localhost")).unwrap();
    assert_eq!(parsed.bucket, "bucket");
    assert_eq!(parsed.key.as_deref(), Some("a b/c"));

    let virtual_request = Request::builder()
        .uri("/key")
        .header(header::HOST, "bucket.s3.us-east-1.amazonaws.com")
        .body(Body::empty())
        .unwrap();
    let parsed = parse_target(&virtual_request, &S3AdapterConfig::aws("us-east-1")).unwrap();
    assert_eq!(parsed.bucket, "bucket");
    assert_eq!(parsed.key.as_deref(), Some("key"));
    assert_eq!(
        S3Query::parse(Some("list-type=2&max-keys=0"))
            .unwrap()
            .max_keys()
            .unwrap(),
        0
    );
}

#[test]
fn parses_only_supported_multipart_shapes() {
    let upload = S3Query::parse(Some("partNumber=7&uploadId=id%2Ftoken"))
        .unwrap()
        .multipart_operation(&axum::http::Method::PUT, false)
        .unwrap()
        .unwrap();
    assert_eq!(
        upload.query(),
        "partNumber=7&uploadId=id%2Ftoken",
        "opaque upload IDs are decoded once and safely re-encoded"
    );
    assert!(S3Query::parse(Some("uploadId=a&uploadId=b")).is_err());
    assert!(S3Query::parse(Some("partNumber=0&uploadId=id"))
        .unwrap()
        .multipart_operation(&axum::http::Method::PUT, false)
        .is_err());
    assert!(S3Query::parse(Some("uploads=&uploadId=id"))
        .unwrap()
        .multipart_operation(&axum::http::Method::POST, false)
        .is_err());
}
