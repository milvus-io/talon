use super::*;
use std::collections::VecDeque;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::Mutex;

use axum::body::to_bytes;

type GetRequest = (Option<(u64, u64)>, Vec<(String, String)>);
type ListRequest = (String, String, Option<String>, Option<String>, u32);

#[derive(Clone)]
enum CacheBehavior {
    Data(Vec<Bytes>),
    Unavailable,
    Timeout,
}

struct MockCache {
    behavior: CacheBehavior,
    request: Mutex<Option<(ObjectId, Version, u64, u64)>>,
}

impl MockCache {
    fn data(chunks: &[&'static [u8]]) -> Arc<Self> {
        Arc::new(Self {
            behavior: CacheBehavior::Data(
                chunks
                    .iter()
                    .map(|chunk| Bytes::from_static(chunk))
                    .collect(),
            ),
            request: Mutex::new(None),
        })
    }

    fn unavailable() -> Arc<Self> {
        Arc::new(Self {
            behavior: CacheBehavior::Unavailable,
            request: Mutex::new(None),
        })
    }

    fn timeout() -> Arc<Self> {
        Arc::new(Self {
            behavior: CacheBehavior::Timeout,
            request: Mutex::new(None),
        })
    }
}

impl AzureCache for MockCache {
    fn stream(&self, request: AzureCacheRequest<'_>) -> Result<CacheStream, CacheReadError> {
        *self.request.lock().unwrap() = Some((
            request.object.clone(),
            request.version.clone(),
            request.offset,
            request.len,
        ));
        match &self.behavior {
            CacheBehavior::Data(chunks) => Ok(Box::pin(futures::stream::iter(
                chunks.clone().into_iter().map(Ok),
            ))),
            CacheBehavior::Unavailable => Err(CacheReadError::Unavailable("down".into())),
            CacheBehavior::Timeout => Err(CacheReadError::Timeout("slow worker".into())),
        }
    }
}

struct MockOrigin {
    head_response: HttpResponse,
    list_response: HttpResponse,
    get_status: u16,
    get_headers: Vec<(String, String)>,
    get_chunks: Vec<Bytes>,
    head_conditions: Mutex<Vec<(String, String)>>,
    get_request: Mutex<Option<GetRequest>>,
    list_request: Mutex<Option<ListRequest>>,
    get_polls: Arc<AtomicUsize>,
    get_dropped: Arc<AtomicBool>,
}

impl MockOrigin {
    fn object(body: &[&'static [u8]]) -> Arc<Self> {
        Arc::new(Self {
            head_response: HttpResponse {
                status: 200,
                headers: vec![
                    ("Content-Length".into(), "6".into()),
                    ("ETag".into(), "\"v1\"".into()),
                    ("Content-Type".into(), "text/plain".into()),
                    (
                        "Last-Modified".into(),
                        "Sun, 06 Nov 1994 08:49:37 GMT".into(),
                    ),
                    ("x-ms-blob-type".into(), "BlockBlob".into()),
                ],
                body: Bytes::new(),
            },
            list_response: HttpResponse {
                status: 200,
                headers: vec![("Content-Type".into(), "application/xml".into())],
                body: Bytes::from_static(b"<EnumerationResults/>"),
            },
            get_status: 200,
            get_headers: vec![("Content-Type".into(), "application/custom".into())],
            get_chunks: body.iter().map(|chunk| Bytes::from_static(chunk)).collect(),
            head_conditions: Mutex::new(Vec::new()),
            get_request: Mutex::new(None),
            list_request: Mutex::new(None),
            get_polls: Arc::new(AtomicUsize::new(0)),
            get_dropped: Arc::new(AtomicBool::new(false)),
        })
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

impl AzureCache for DemandCache {
    fn stream(&self, _request: AzureCacheRequest<'_>) -> Result<CacheStream, CacheReadError> {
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

#[async_trait]
impl AzureOrigin for MockOrigin {
    async fn head(
        &self,
        _object: &ObjectId,
        conditions: &[(String, String)],
    ) -> Result<HttpResponse, String> {
        *self.head_conditions.lock().unwrap() = conditions.to_vec();
        Ok(self.head_response.clone())
    }

    async fn get(
        &self,
        _object: &ObjectId,
        range: Option<(u64, u64)>,
        conditions: &[(String, String)],
    ) -> Result<HttpStreamResponse, String> {
        *self.get_request.lock().unwrap() = Some((range, conditions.to_vec()));
        let chunks = VecDeque::from(self.get_chunks.clone());
        let polls = Arc::clone(&self.get_polls);
        let guard = DropSignal(Arc::clone(&self.get_dropped));
        let body = futures::stream::unfold((chunks, guard), move |(mut chunks, guard)| {
            let polls = Arc::clone(&polls);
            async move {
                polls.fetch_add(1, Ordering::SeqCst);
                chunks.pop_front().map(|chunk| (Ok(chunk), (chunks, guard)))
            }
        });
        Ok(HttpStreamResponse {
            status: self.get_status,
            headers: self.get_headers.clone(),
            body: Box::pin(body),
        })
    }

    async fn list(
        &self,
        container: &str,
        prefix: &str,
        delimiter: Option<&str>,
        marker: Option<&str>,
        max_results: u32,
    ) -> Result<HttpResponse, String> {
        *self.list_request.lock().unwrap() = Some((
            container.to_string(),
            prefix.to_string(),
            delimiter.map(str::to_owned),
            marker.map(str::to_owned),
            max_results,
        ));
        Ok(self.list_response.clone())
    }
}

struct UnavailableOrigin;

#[async_trait]
impl AzureOrigin for UnavailableOrigin {
    async fn head(
        &self,
        _object: &ObjectId,
        _conditions: &[(String, String)],
    ) -> Result<HttpResponse, String> {
        Err("connect failed at https://account.example/?sig=secret".into())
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
        _container: &str,
        _prefix: &str,
        _delimiter: Option<&str>,
        _marker: Option<&str>,
        _max_results: u32,
    ) -> Result<HttpResponse, String> {
        unreachable!("test only dispatches object reads")
    }
}

#[derive(Default)]
struct TrackingCache {
    invalidated: Mutex<Vec<ObjectId>>,
}

impl AzureCache for TrackingCache {
    fn stream(&self, _request: AzureCacheRequest<'_>) -> Result<CacheStream, CacheReadError> {
        unreachable!("mutation tests do not read from cache")
    }

    fn invalidate_object(&self, object: &ObjectId) -> usize {
        self.invalidated.lock().unwrap().push(object.clone());
        1
    }
}

type MutationRecord = (ObjectId, Vec<(String, String)>);
type CopyRecord = (ObjectId, ObjectId, Vec<(String, String)>);
type SubresourceRecord = (ObjectId, String, Vec<(String, String)>);

struct MutationOrigin {
    put_status: u16,
    copy_status: u16,
    subresource_status: u16,
    delete_status: u16,
    put_transport_error: bool,
    put: Mutex<Option<MutationRecord>>,
    put_body: Mutex<Vec<u8>>,
    copy: Mutex<Option<CopyRecord>>,
    subresources: Mutex<Vec<SubresourceRecord>>,
    delete: Mutex<Option<MutationRecord>>,
}

impl MutationOrigin {
    fn new() -> Arc<Self> {
        Arc::new(Self {
            put_status: 201,
            copy_status: 202,
            subresource_status: 200,
            delete_status: 202,
            put_transport_error: false,
            put: Mutex::new(None),
            put_body: Mutex::new(Vec::new()),
            copy: Mutex::new(None),
            subresources: Mutex::new(Vec::new()),
            delete: Mutex::new(None),
        })
    }

    fn response(status: u16) -> HttpResponse {
        HttpResponse {
            status,
            headers: Vec::new(),
            body: Bytes::new(),
        }
    }

    fn with_put_result(status: u16, transport_error: bool) -> Arc<Self> {
        let mut origin = Self::new();
        let inner = Arc::get_mut(&mut origin).unwrap();
        inner.put_status = status;
        inner.put_transport_error = transport_error;
        origin
    }

    fn with_delete_status(status: u16) -> Arc<Self> {
        let mut origin = Self::new();
        Arc::get_mut(&mut origin).unwrap().delete_status = status;
        origin
    }
}

#[async_trait]
impl AzureOrigin for MutationOrigin {
    async fn head(
        &self,
        _object: &ObjectId,
        _conditions: &[(String, String)],
    ) -> Result<HttpResponse, String> {
        unreachable!("mutation tests do not issue HEAD")
    }

    async fn get(
        &self,
        _object: &ObjectId,
        _range: Option<(u64, u64)>,
        _conditions: &[(String, String)],
    ) -> Result<HttpStreamResponse, String> {
        unreachable!("mutation tests do not issue GET")
    }

    async fn list(
        &self,
        _container: &str,
        _prefix: &str,
        _delimiter: Option<&str>,
        _marker: Option<&str>,
        _max_results: u32,
    ) -> Result<HttpResponse, String> {
        unreachable!("mutation tests do not issue LIST")
    }

    async fn put_body(
        &self,
        object: &ObjectId,
        headers: &[(String, String)],
        mut body: HttpRequestBody,
        _len: u64,
    ) -> Result<HttpResponse, HttpMutationError> {
        *self.put.lock().unwrap() = Some((object.clone(), headers.to_vec()));
        if self.put_transport_error {
            return Err(HttpMutationError::Unconfirmed(
                "connection lost after dispatch".into(),
            ));
        }
        let mut bytes = Vec::new();
        while let Some(chunk) = body.next().await {
            bytes.extend_from_slice(&chunk.map_err(HttpMutationError::Unconfirmed)?);
        }
        *self.put_body.lock().unwrap() = bytes;
        Ok(Self::response(self.put_status))
    }

    async fn copy(
        &self,
        destination: &ObjectId,
        source: &ObjectId,
        headers: &[(String, String)],
    ) -> Result<HttpResponse, HttpMutationError> {
        *self.copy.lock().unwrap() = Some((destination.clone(), source.clone(), headers.to_vec()));
        Ok(Self::response(self.copy_status))
    }

    async fn put_subresource(
        &self,
        object: &ObjectId,
        query: &str,
        headers: &[(String, String)],
    ) -> Result<HttpResponse, HttpMutationError> {
        self.subresources.lock().unwrap().push((
            object.clone(),
            query.to_string(),
            headers.to_vec(),
        ));
        Ok(Self::response(self.subresource_status))
    }

    async fn delete(
        &self,
        object: &ObjectId,
        headers: &[(String, String)],
    ) -> Result<HttpResponse, HttpMutationError> {
        *self.delete.lock().unwrap() = Some((object.clone(), headers.to_vec()));
        Ok(Self::response(self.delete_status))
    }
}

fn context() -> GatewayRequestContext {
    GatewayRequestContext {
        request_id: "00112233-4455-4677-8899-aabbccddeeff".into(),
        started: std::time::Instant::now(),
    }
}

fn request(method: axum::http::Method, uri: &str) -> Request {
    Request::builder()
        .method(method)
        .uri(uri)
        .header(header::HOST, "acct.blob.core.windows.net")
        .body(Body::empty())
        .unwrap()
}

fn body_request(method: axum::http::Method, uri: &str, body: &'static [u8]) -> Request {
    Request::builder()
        .method(method)
        .uri(uri)
        .header(header::HOST, "acct.blob.core.windows.net")
        .header(header::CONTENT_LENGTH, body.len())
        .body(Body::from(body))
        .unwrap()
}

fn adapter(
    mut config: AzureAdapterConfig,
    cache: Arc<dyn AzureCache>,
    origin: Arc<dyn AzureOrigin>,
) -> AzureBlobAdapter {
    config.block_size = 4;
    config.transfer_chunk_bytes = 2;
    AzureBlobAdapter::new(config, cache, origin).unwrap()
}

#[test]
fn virtual_host_and_path_style_targets_decode_without_normalizing_slashes() {
    let virtual_request = request(axum::http::Method::GET, "/container/dir%2Fpart/blob%20name");
    let target = parse_target(&virtual_request, &AzureAdapterConfig::public_cloud("acct")).unwrap();
    assert_eq!(target.container, "container");
    assert_eq!(target.blob.as_deref(), Some("dir/part/blob name"));

    let path_request = Request::builder()
        .uri("/devstoreaccount1/container/a%2Fb")
        .header(header::HOST, "127.0.0.1:10000")
        .body(Body::empty())
        .unwrap();
    let target = parse_target(
        &path_request,
        &AzureAdapterConfig::path_style("devstoreaccount1"),
    )
    .unwrap();
    assert_eq!(target.container, "container");
    assert_eq!(target.blob.as_deref(), Some("a/b"));
}

#[test]
fn malformed_encoding_and_cross_account_hosts_are_rejected() {
    let malformed = request(axum::http::Method::GET, "/container/bad%2");
    assert!(parse_target(&malformed, &AzureAdapterConfig::public_cloud("acct")).is_err());
    let other = Request::builder()
        .uri("/container/blob")
        .header(header::HOST, "other.blob.core.windows.net")
        .body(Body::empty())
        .unwrap();
    assert!(parse_target(&other, &AzureAdapterConfig::public_cloud("acct")).is_err());
    assert!(AzureQuery::parse(Some("prefix=bad%XX")).is_err());
}

#[test]
fn ranges_cover_closed_open_suffix_and_invalid_forms() {
    let mut headers = HeaderMap::new();
    headers.insert(header::RANGE, HeaderValue::from_static("bytes=2-20"));
    assert_eq!(requested_range(&headers, 10).unwrap(), Some((2, 9)));
    headers.insert(header::RANGE, HeaderValue::from_static("bytes=3-"));
    assert_eq!(requested_range(&headers, 10).unwrap(), Some((3, 9)));
    headers.insert(header::RANGE, HeaderValue::from_static("bytes=-4"));
    assert_eq!(requested_range(&headers, 10).unwrap(), Some((6, 9)));
    headers.insert(header::RANGE, HeaderValue::from_static("bytes=10-"));
    assert_eq!(
        requested_range(&headers, 10).unwrap_err().status,
        StatusCode::RANGE_NOT_SATISFIABLE
    );
    headers.insert(header::RANGE, HeaderValue::from_static("bytes=0-1,3-4"));
    assert!(requested_range(&headers, 10).is_err());

    headers.insert("x-ms-range", HeaderValue::from_static("bytes=-20"));
    assert_eq!(requested_range(&headers, 10).unwrap(), Some((0, 9)));
    headers.insert(header::RANGE, HeaderValue::from_static("bytes=0-1"));
    headers.insert("x-ms-range", HeaderValue::from_static("items=0-1"));
    let error = requested_range(&headers, 10).unwrap_err();
    assert_eq!(error.status, StatusCode::BAD_REQUEST);
    assert_eq!(error.code, "InvalidHeaderValue");
    assert_eq!(error.message, "range unit must be bytes");
}

#[tokio::test]
async fn ranged_cache_read_uses_authoritative_metadata_and_streams_exact_bytes() {
    let cache = MockCache::data(&[b"bc", b"de"]);
    let origin = MockOrigin::object(&[]);
    let adapter = adapter(
        AzureAdapterConfig::public_cloud("acct"),
        cache.clone(),
        origin.clone(),
    );
    let mut request = request(axum::http::Method::GET, "/container/blob");
    request
        .headers_mut()
        .insert(header::RANGE, HeaderValue::from_static("bytes=1-4"));
    request
        .headers_mut()
        .insert(header::IF_MATCH, HeaderValue::from_static("\"v1\""));
    let response = adapter.handle(request, context()).await;
    assert_eq!(response.response.status(), StatusCode::PARTIAL_CONTENT);
    assert_eq!(response.response.headers()[header::CONTENT_LENGTH], "4");
    assert_eq!(
        response.response.headers()[header::CONTENT_RANGE],
        "bytes 1-4/6"
    );
    assert_eq!(
        response.response.headers()[header::CONTENT_TYPE],
        "text/plain"
    );
    assert_eq!(response.route, GatewayRoute::Cache);
    assert!(origin.get_request.lock().unwrap().is_none());
    assert_eq!(
        cache
            .request
            .lock()
            .unwrap()
            .as_ref()
            .map(|value| (value.2, value.3)),
        Some((1, 4))
    );
    assert_eq!(
        origin.head_conditions.lock().unwrap().as_slice(),
        &[("if-match".to_string(), "\"v1\"".to_string())]
    );
    let body = to_bytes(response.response.into_body(), 16).await.unwrap();
    assert_eq!(&body[..], b"bcde");
}

#[tokio::test]
async fn infrastructure_failure_falls_back_to_demand_driven_origin_stream() {
    let cache = MockCache::unavailable();
    let origin = MockOrigin::object(&[b"abc", b"def"]);
    let adapter = adapter(
        AzureAdapterConfig::public_cloud("acct"),
        cache,
        origin.clone(),
    );
    let response = adapter
        .handle(
            request(axum::http::Method::GET, "/container/blob"),
            context(),
        )
        .await;
    assert_eq!(response.outcome, GatewayOutcome::Fallback);
    assert_eq!(origin.get_polls.load(Ordering::SeqCst), 0);
    assert_eq!(
        response.response.headers()[header::CONTENT_TYPE],
        "application/custom"
    );
    let mut body = response.response.into_body().into_data_stream();
    assert_eq!(
        body.next().await.unwrap().unwrap(),
        Bytes::from_static(b"abc")
    );
    assert_eq!(origin.get_polls.load(Ordering::SeqCst), 1);
    drop(body);
    assert!(origin.get_dropped.load(Ordering::SeqCst));
    let request = origin.get_request.lock().unwrap();
    let (_, conditions) = request.as_ref().unwrap();
    assert!(conditions
        .iter()
        .any(|(name, value)| name == "if-match" && value == "\"v1\""));
}

#[tokio::test]
async fn cache_timeout_is_eligible_for_origin_fallback() {
    let origin = MockOrigin::object(&[b"abc", b"def"]);
    let response = adapter(
        AzureAdapterConfig::public_cloud("acct"),
        MockCache::timeout(),
        origin,
    )
    .handle(
        request(axum::http::Method::GET, "/container/blob"),
        context(),
    )
    .await;

    assert_eq!(response.response.status(), StatusCode::OK);
    assert_eq!(response.outcome, GatewayOutcome::Fallback);
}

#[tokio::test]
async fn cache_stream_respects_backpressure_and_cancellation() {
    let cache = DemandCache::new();
    let response = adapter(
        AzureAdapterConfig::public_cloud("acct"),
        Arc::clone(&cache) as Arc<dyn AzureCache>,
        MockOrigin::object(&[]),
    )
    .handle(
        request(axum::http::Method::GET, "/container/blob"),
        context(),
    )
    .await;

    assert_eq!(cache.polls.load(Ordering::SeqCst), 1);
    tokio::task::yield_now().await;
    assert_eq!(cache.polls.load(Ordering::SeqCst), 1);
    let mut body = response.response.into_body().into_data_stream();
    assert_eq!(
        body.next().await.unwrap().unwrap(),
        Bytes::from_static(b"abc")
    );
    assert_eq!(cache.polls.load(Ordering::SeqCst), 1);
    drop(body);
    assert!(cache.dropped.load(Ordering::SeqCst));
}

#[tokio::test]
async fn origin_outage_returns_a_sanitized_azure_error() {
    let response = adapter(
        AzureAdapterConfig::public_cloud("acct"),
        MockCache::data(&[]),
        Arc::new(UnavailableOrigin),
    )
    .handle(
        request(axum::http::Method::GET, "/container/blob"),
        context(),
    )
    .await;

    assert_eq!(response.response.status(), StatusCode::SERVICE_UNAVAILABLE);
    assert_eq!(response.response.headers()["x-ms-error-code"], "ServerBusy");
    let body = to_bytes(response.response.into_body(), 4096).await.unwrap();
    assert!(!body.windows(6).any(|window| window == b"secret"));
    assert!(!body.windows(4).any(|window| window == b"sig="));
}

#[tokio::test]
async fn head_preserves_content_length_and_list_forwards_pagination() {
    let cache = MockCache::data(&[]);
    let origin = MockOrigin::object(&[]);
    let adapter = adapter(
        AzureAdapterConfig::public_cloud("acct"),
        cache,
        origin.clone(),
    );
    let head = adapter
        .handle(
            request(axum::http::Method::HEAD, "/container/blob"),
            context(),
        )
        .await;
    assert_eq!(head.response.headers()[header::CONTENT_LENGTH], "6");
    assert_eq!(
        head.response.headers()["x-ms-request-id"],
        "00112233-4455-4677-8899-aabbccddeeff"
    );

    let list = adapter
        .handle(
            request(
                axum::http::Method::GET,
                "/container?restype=container&comp=list&prefix=a%2Fb&delimiter=%2F&marker=next&maxresults=7",
            ),
            context(),
        )
        .await;
    assert_eq!(list.response.status(), StatusCode::OK);
    assert_eq!(
        *origin.list_request.lock().unwrap(),
        Some((
            "container".into(),
            "a/b".into(),
            Some("/".into()),
            Some("next".into()),
            7,
        ))
    );
}

#[tokio::test]
async fn invalid_range_is_an_azure_xml_error_without_origin_get() {
    let cache = MockCache::data(&[]);
    let origin = MockOrigin::object(&[]);
    let adapter = adapter(
        AzureAdapterConfig::public_cloud("acct"),
        cache,
        origin.clone(),
    );
    let mut request = request(axum::http::Method::GET, "/container/blob");
    request
        .headers_mut()
        .insert(header::RANGE, HeaderValue::from_static("bytes=9-"));
    let response = adapter.handle(request, context()).await;
    assert_eq!(
        response.response.status(),
        StatusCode::RANGE_NOT_SATISFIABLE
    );
    assert_eq!(
        response.response.headers()["x-ms-error-code"],
        "InvalidRange"
    );
    assert_eq!(
        response.response.headers()[header::CONTENT_RANGE],
        "bytes */6"
    );
    let body = to_bytes(response.response.into_body(), 4096).await.unwrap();
    assert!(body.windows(20).any(|part| part == b"<Code>InvalidRange</"));
    assert!(origin.get_request.lock().unwrap().is_none());
}

#[tokio::test]
async fn ranged_origin_read_rejects_a_whole_object_response() {
    let cache = MockCache::data(&[]);
    let origin = MockOrigin::object(&[b"abcdef"]);
    let mut config = AzureAdapterConfig::public_cloud("acct");
    config.default_route = GatewayRoute::Origin;
    let adapter = adapter(config, cache, origin);
    let mut request = request(axum::http::Method::GET, "/container/blob");
    request
        .headers_mut()
        .insert(header::RANGE, HeaderValue::from_static("bytes=1-3"));

    let response = adapter.handle(request, context()).await;

    assert_eq!(
        response.response.status(),
        StatusCode::INTERNAL_SERVER_ERROR
    );
    assert_eq!(response.outcome, GatewayOutcome::Failed);
}

#[test]
fn copy_operations_require_write_on_destination_and_read_on_source() {
    let adapter = adapter(
        AzureAdapterConfig::public_cloud("acct"),
        Arc::new(TrackingCache::default()),
        MutationOrigin::new(),
    );
    let mut copy = request(axum::http::Method::PUT, "/dest/copied.bin");
    copy.headers_mut().insert(
        "x-ms-copy-source",
        HeaderValue::from_static("https://acct.blob.core.windows.net/source/original.bin"),
    );

    let mut block = request(
        axum::http::Method::PUT,
        "/dest/copied.bin?comp=block&blockid=YQ%3D%3D",
    );
    block.headers_mut().insert(
        "x-ms-copy-source",
        HeaderValue::from_static("https://acct.blob.core.windows.net/source/original.bin"),
    );

    for request in [&copy, &block] {
        let access = adapter.classify_access(request).unwrap();
        assert_eq!(access.operation, GatewayOperation::Write);
        assert_eq!(
            access.target,
            GatewayTarget::Object(ObjectId::new(Backend::Azure, "dest", "copied.bin"))
        );
        assert_eq!(access.additional.len(), 1);
        assert_eq!(access.additional[0].operation, GatewayOperation::Read);
        assert_eq!(
            access.additional[0].target,
            GatewayTarget::Object(ObjectId::new(Backend::Azure, "source", "original.bin"))
        );
    }
}

#[test]
fn block_queries_reject_duplicate_ids_and_preserve_decoded_bytes() {
    assert!(AzureQuery::parse(Some("comp=block&blockid=YQ%3D%3D&blockid=Yg%3D%3D")).is_err());
    let query = AzureQuery::parse(Some("comp=block&blockid=YStiLw%3D%3D")).unwrap();
    let request = request(
        axum::http::Method::PUT,
        "/c/blob?comp=block&blockid=YStiLw%3D%3D",
    );
    let mutation = classify_mutation(&request, &query, &AzureAdapterConfig::public_cloud("acct"))
        .unwrap()
        .unwrap();
    assert!(
        matches!(mutation, AzureMutation::PutBlock { block_id, source: None } if block_id == "YStiLw==")
    );
}

#[test]
fn copy_rejects_credentials_and_cross_account_sources_before_dispatch() {
    let adapter = adapter(
        AzureAdapterConfig::public_cloud("acct"),
        Arc::new(TrackingCache::default()),
        MutationOrigin::new(),
    );
    for source in [
        "https://acct.blob.core.windows.net/source/blob?sig=secret",
        "https://other.blob.core.windows.net/source/blob",
        "https://attacker.invalid/acct/source/blob",
    ] {
        let mut request = request(axum::http::Method::PUT, "/dest/blob");
        request
            .headers_mut()
            .insert("x-ms-copy-source", HeaderValue::from_str(source).unwrap());
        let error = adapter.classify_access(&request).unwrap_err();
        assert_eq!(error.code, "CopySourceNotSupported");
    }
}

#[tokio::test]
async fn mutations_reject_transfer_encoded_bodies_before_origin_dispatch() {
    let origin = MutationOrigin::new();
    let adapter = adapter(
        AzureAdapterConfig::public_cloud("acct"),
        Arc::new(TrackingCache::default()),
        Arc::clone(&origin) as Arc<dyn AzureOrigin>,
    );
    let mut put = request(axum::http::Method::PUT, "/container/blob");
    put.headers_mut()
        .insert("x-ms-blob-type", HeaderValue::from_static("BlockBlob"));
    put.headers_mut().insert(
        header::TRANSFER_ENCODING,
        HeaderValue::from_static("chunked"),
    );

    let response = adapter.handle(put, context()).await;

    assert_eq!(response.response.status(), StatusCode::BAD_REQUEST);
    assert!(origin.put.lock().unwrap().is_none());

    let mut delete = request(axum::http::Method::DELETE, "/container/blob");
    delete.headers_mut().insert(
        header::TRANSFER_ENCODING,
        HeaderValue::from_static("chunked"),
    );
    let response = adapter.handle(delete, context()).await;
    assert_eq!(response.response.status(), StatusCode::BAD_REQUEST);
    assert!(origin.delete.lock().unwrap().is_none());
}

#[tokio::test]
async fn put_streams_once_forwards_only_allowed_headers_and_invalidates_on_success() {
    let cache = Arc::new(TrackingCache::default());
    let origin = MutationOrigin::new();
    let adapter = adapter(
        AzureAdapterConfig::public_cloud("acct"),
        Arc::clone(&cache) as Arc<dyn AzureCache>,
        Arc::clone(&origin) as Arc<dyn AzureOrigin>,
    );
    let mut request = body_request(axum::http::Method::PUT, "/container/blob", b"streamed-body");
    for (name, value) in [
        ("x-ms-blob-type", "BlockBlob"),
        ("content-type", "application/custom"),
        ("x-ms-meta-owner", "talon"),
        ("if-none-match", "*"),
        ("authorization", "SharedKey attacker:secret"),
        ("x-ms-date", "Sun, 06 Nov 1994 08:49:37 GMT"),
        ("x-ms-version", "2099-01-01"),
    ] {
        request.headers_mut().insert(
            HeaderName::from_static(name),
            HeaderValue::from_static(value),
        );
    }

    let response = adapter.handle(request, context()).await;

    assert_eq!(response.response.status(), StatusCode::CREATED);
    assert_eq!(*origin.put_body.lock().unwrap(), b"streamed-body");
    let put = origin.put.lock().unwrap();
    let headers = &put.as_ref().unwrap().1;
    assert!(headers
        .iter()
        .any(|item| item == &("content-type".into(), "application/custom".into())));
    assert!(headers
        .iter()
        .any(|item| item == &("x-ms-meta-owner".into(), "talon".into())));
    assert!(headers
        .iter()
        .any(|item| item == &("if-none-match".into(), "*".into())));
    assert!(!headers.iter().any(|(name, _)| matches!(
        name.as_str(),
        "authorization" | "x-ms-date" | "x-ms-version" | "x-ms-blob-type"
    )));
    assert_eq!(cache.invalidated.lock().unwrap().len(), 1);
}

#[tokio::test]
async fn failed_and_indeterminate_puts_do_not_invalidate_cache() {
    for (status, transport_error, expected_status, indeterminate) in [
        (412, false, StatusCode::PRECONDITION_FAILED, false),
        (201, true, StatusCode::INTERNAL_SERVER_ERROR, true),
    ] {
        let cache = Arc::new(TrackingCache::default());
        let origin = MutationOrigin::with_put_result(status, transport_error);
        let adapter = adapter(
            AzureAdapterConfig::public_cloud("acct"),
            Arc::clone(&cache) as Arc<dyn AzureCache>,
            origin,
        );
        let mut request = body_request(axum::http::Method::PUT, "/container/blob", b"data");
        request
            .headers_mut()
            .insert("x-ms-blob-type", HeaderValue::from_static("BlockBlob"));

        let response = adapter.handle(request, context()).await;

        assert_eq!(response.response.status(), expected_status);
        assert_eq!(
            response
                .response
                .headers()
                .get("x-talon-commit-state")
                .is_some(),
            indeterminate
        );
        assert!(cache.invalidated.lock().unwrap().is_empty());
    }
}

#[derive(Default)]
struct LostMutationResponse(Mutex<Vec<talon_backend::HttpRequest>>);

#[async_trait]
impl talon_backend::HttpClient for LostMutationResponse {
    async fn execute(&self, request: talon_backend::HttpRequest) -> Result<HttpResponse, String> {
        self.0.lock().unwrap().push(request);
        Err("connection lost after dispatch".into())
    }

    async fn execute_body(
        &self,
        mut request: talon_backend::HttpRequest,
        mut body: HttpRequestBody,
        len: u64,
    ) -> Result<HttpResponse, String> {
        let mut bytes = bytes::BytesMut::new();
        while let Some(chunk) = body.next().await {
            bytes.extend_from_slice(&chunk?);
        }
        assert_eq!(bytes.len() as u64, len);
        request.body = bytes.freeze();
        self.execute(request).await
    }
}

#[tokio::test]
async fn azure_backend_distinguishes_signing_failure_from_lost_mutation_response() {
    use axum::http::Method as HttpMethod;

    for (key, dispatched) in [("invalid-base64!", false), ("c2VjcmV0", true)] {
        let http = Arc::new(LostMutationResponse::default());
        let origin = Arc::new(AzureBackend::with_shared_key(
            talon_backend::AzureConfig::new("acct"),
            key,
            http.clone(),
        ));
        let cache = Arc::new(TrackingCache::default());
        let adapter = adapter(
            AzureAdapterConfig::public_cloud("acct"),
            cache.clone(),
            origin,
        );
        let mut put = body_request(HttpMethod::PUT, "/c/blob", b"data");
        put.headers_mut()
            .insert("x-ms-blob-type", HeaderValue::from_static("BlockBlob"));
        let copy_source = HeaderValue::from_static("https://acct.blob.core.windows.net/c/src");
        let mut copy = request(HttpMethod::PUT, "/c/blob");
        copy.headers_mut()
            .insert("x-ms-copy-source", copy_source.clone());
        let mut block_from_url = request(HttpMethod::PUT, "/c/blob?comp=block&blockid=Yg%3D%3D");
        block_from_url
            .headers_mut()
            .insert("x-ms-copy-source", copy_source);

        for (index, mutation) in [
            put,
            copy,
            request(HttpMethod::PUT, "/c/blob?comp=metadata"),
            request(HttpMethod::PUT, "/c/blob?comp=properties"),
            request(HttpMethod::DELETE, "/c/blob"),
            body_request(
                HttpMethod::PUT,
                "/c/blob?comp=block&blockid=YQ%3D%3D",
                b"block",
            ),
            block_from_url,
            body_request(HttpMethod::PUT, "/c/blob?comp=blocklist", b"<BlockList/>"),
        ]
        .into_iter()
        .enumerate()
        {
            let response = adapter
                .handle(authenticated(mutation, "client"), context())
                .await
                .response;
            assert_eq!(
                response.status(),
                if dispatched {
                    StatusCode::INTERNAL_SERVER_ERROR
                } else {
                    StatusCode::SERVICE_UNAVAILABLE
                },
                "mutation {index}",
            );
            assert_eq!(
                response.headers().get("x-talon-commit-state"),
                dispatched.then_some(&HeaderValue::from_static("indeterminate")),
                "mutation {index}",
            );
            let requests = http.0.lock().unwrap();
            assert_eq!(requests.len(), if dispatched { index + 1 } else { 0 });
            if dispatched {
                assert!(requests[index]
                    .header("authorization")
                    .unwrap()
                    .starts_with("SharedKey acct:"));
            }
        }
        assert!(cache.invalidated.lock().unwrap().is_empty());
    }
}

#[tokio::test]
async fn copy_metadata_properties_and_delete_dispatch_canonical_operations() {
    let cache = Arc::new(TrackingCache::default());
    let origin = MutationOrigin::new();
    let adapter = adapter(
        AzureAdapterConfig::public_cloud("acct"),
        Arc::clone(&cache) as Arc<dyn AzureCache>,
        Arc::clone(&origin) as Arc<dyn AzureOrigin>,
    );

    let mut copy = request(axum::http::Method::PUT, "/dest/copied.bin");
    copy.headers_mut().insert(
        "x-ms-copy-source",
        HeaderValue::from_static("https://acct.blob.core.windows.net/source/original.bin"),
    );
    copy.headers_mut().insert(
        header::AUTHORIZATION,
        HeaderValue::from_static("SharedKey attacker:secret"),
    );
    assert_eq!(
        adapter.handle(copy, context()).await.response.status(),
        StatusCode::ACCEPTED
    );
    {
        let copy = origin.copy.lock().unwrap();
        let (_, source, headers) = copy.as_ref().unwrap();
        assert_eq!(
            source,
            &ObjectId::new(Backend::Azure, "source", "original.bin")
        );
        assert!(!headers
            .iter()
            .any(|(name, _)| name == "authorization" || name == "x-ms-copy-source"));
    }

    let mut metadata = request(axum::http::Method::PUT, "/dest/copied.bin?comp=metadata");
    metadata
        .headers_mut()
        .insert("x-ms-meta-owner", HeaderValue::from_static("talon"));
    assert_eq!(
        adapter.handle(metadata, context()).await.response.status(),
        StatusCode::OK
    );
    let mut properties = request(axum::http::Method::PUT, "/dest/copied.bin?comp=properties");
    properties.headers_mut().insert(
        "x-ms-blob-content-type",
        HeaderValue::from_static("application/octet-stream"),
    );
    assert_eq!(
        adapter
            .handle(properties, context())
            .await
            .response
            .status(),
        StatusCode::OK
    );
    {
        let subresources = origin.subresources.lock().unwrap();
        assert_eq!(subresources[0].1, "comp=metadata");
        assert_eq!(subresources[1].1, "comp=properties");
    }

    assert_eq!(
        adapter
            .handle(
                request(axum::http::Method::DELETE, "/dest/copied.bin"),
                context()
            )
            .await
            .response
            .status(),
        StatusCode::ACCEPTED
    );
    assert_eq!(cache.invalidated.lock().unwrap().len(), 4);
}

#[tokio::test]
async fn delete_not_found_confirms_absence_and_invalidates_cache() {
    let cache = Arc::new(TrackingCache::default());
    let adapter = adapter(
        AzureAdapterConfig::public_cloud("acct"),
        Arc::clone(&cache) as Arc<dyn AzureCache>,
        MutationOrigin::with_delete_status(404),
    );

    let response = adapter
        .handle(
            request(axum::http::Method::DELETE, "/container/missing"),
            context(),
        )
        .await;

    assert_eq!(response.response.status(), StatusCode::NOT_FOUND);
    assert_eq!(cache.invalidated.lock().unwrap().len(), 1);
}

struct BlockOrigin {
    calls: Mutex<Vec<(String, Vec<u8>)>>,
    commit_status: Mutex<u16>,
}

impl BlockOrigin {
    fn new(commit_status: u16) -> Arc<Self> {
        Arc::new(Self {
            calls: Mutex::new(Vec::new()),
            commit_status: Mutex::new(commit_status),
        })
    }
}

#[async_trait]
impl AzureOrigin for BlockOrigin {
    async fn head(&self, _: &ObjectId, _: &[(String, String)]) -> Result<HttpResponse, String> {
        unreachable!()
    }
    async fn get(
        &self,
        _: &ObjectId,
        _: Option<(u64, u64)>,
        _: &[(String, String)],
    ) -> Result<HttpStreamResponse, String> {
        unreachable!()
    }
    async fn list(
        &self,
        _: &str,
        _: &str,
        _: Option<&str>,
        _: Option<&str>,
        _: u32,
    ) -> Result<HttpResponse, String> {
        unreachable!()
    }

    async fn put_block_body(
        &self,
        _: &ObjectId,
        query: &str,
        _: &[(String, String)],
        mut body: HttpRequestBody,
        _: u64,
    ) -> Result<HttpResponse, HttpMutationError> {
        let mut bytes = Vec::new();
        while let Some(chunk) = body.next().await {
            bytes.extend_from_slice(&chunk.map_err(HttpMutationError::Unconfirmed)?);
        }
        self.calls.lock().unwrap().push((query.into(), bytes));
        let status = if query == "comp=blocklist" {
            *self.commit_status.lock().unwrap()
        } else {
            201
        };
        Ok(MutationOrigin::response(status))
    }

    async fn get_block_list(
        &self,
        _: &ObjectId,
        query: &str,
        _: &[(String, String)],
    ) -> Result<HttpResponse, String> {
        self.calls.lock().unwrap().push((query.into(), Vec::new()));
        Ok(HttpResponse {
            status: 200,
            headers: vec![("content-type".into(), "application/xml".into())],
            body: Bytes::from_static(b"<BlockList/>"),
        })
    }
}

fn authenticated(mut request: Request, id: &str) -> Request {
    request
        .extensions_mut()
        .insert(AuthenticatedPrincipal::new(id, "acct"));
    request
}

#[test]
fn block_registry_is_bounded_expires_and_matches_binding() {
    let registry = BlockRegistry::new(1, Duration::from_secs(5));
    let first = ObjectId::new(Backend::Azure, "c", "first");
    let second = ObjectId::new(Backend::Azure, "c", "second");
    let principal = AuthenticatedPrincipal::new("client", "acct");
    let now = Instant::now();
    assert!(registry.bind_or_authorize(&first, &principal, EffectiveDecision::default(), now));
    assert!(!registry.bind_or_authorize(
        &first,
        &AuthenticatedPrincipal::new("other", "acct"),
        EffectiveDecision::default(),
        now
    ));
    assert!(!registry.authorize(&first, &principal, EffectiveDecision::ORIGIN_ONLY, now));
    assert!(!registry.bind_or_authorize(&second, &principal, EffectiveDecision::default(), now));
    assert!(registry.bind_or_authorize(
        &second,
        &principal,
        EffectiveDecision::default(),
        now + Duration::from_secs(6)
    ));
}

#[tokio::test]
async fn block_commit_preserves_body_and_only_success_removes_binding() {
    let cache = Arc::new(TrackingCache::default());
    let origin = BlockOrigin::new(400);
    let adapter = adapter(
        AzureAdapterConfig::public_cloud("acct"),
        Arc::clone(&cache) as Arc<dyn AzureCache>,
        Arc::clone(&origin) as Arc<dyn AzureOrigin>,
    );
    let stage = authenticated(
        body_request(
            axum::http::Method::PUT,
            "/c/blob?comp=block&blockid=YStiLw%3D%3D",
            b"block",
        ),
        "client",
    );
    assert_eq!(
        adapter.handle(stage, context()).await.response.status(),
        StatusCode::CREATED
    );

    let xml = b"<?xml version=\"1.0\"?><BlockList><Latest>YStiLw==</Latest></BlockList>";
    let failed = authenticated(
        body_request(axum::http::Method::PUT, "/c/blob?comp=blocklist", xml),
        "client",
    );
    assert_eq!(
        adapter.handle(failed, context()).await.response.status(),
        StatusCode::BAD_REQUEST
    );
    assert!(cache.invalidated.lock().unwrap().is_empty());

    *origin.commit_status.lock().unwrap() = 201;
    let committed = authenticated(
        body_request(axum::http::Method::PUT, "/c/blob?comp=blocklist", xml),
        "client",
    );
    assert_eq!(
        adapter.handle(committed, context()).await.response.status(),
        StatusCode::CREATED
    );
    assert_eq!(cache.invalidated.lock().unwrap().len(), 1);
    {
        let calls = origin.calls.lock().unwrap();
        assert_eq!(calls[0].0, "comp=block&blockid=YStiLw%3D%3D");
        assert_eq!(calls[1].1, xml);
        assert_eq!(calls[2].1, xml);
    }

    let repeated = authenticated(
        body_request(axum::http::Method::PUT, "/c/blob?comp=blocklist", xml),
        "client",
    );
    assert_eq!(
        adapter.handle(repeated, context()).await.response.status(),
        StatusCode::CONFLICT
    );
}

#[tokio::test]
async fn uncommitted_list_requires_binding_but_committed_list_does_not() {
    let origin = BlockOrigin::new(201);
    let adapter = adapter(
        AzureAdapterConfig::public_cloud("acct"),
        Arc::new(TrackingCache::default()),
        origin,
    );
    let committed = request(
        axum::http::Method::GET,
        "/c/blob?comp=blocklist&blocklisttype=committed",
    );
    assert_eq!(
        adapter.handle(committed, context()).await.response.status(),
        StatusCode::OK
    );
    let uncommitted = authenticated(
        request(
            axum::http::Method::GET,
            "/c/blob?comp=blocklist&blocklisttype=uncommitted",
        ),
        "client",
    );
    assert_eq!(
        adapter
            .handle(uncommitted, context())
            .await
            .response
            .status(),
        StatusCode::CONFLICT
    );
}
