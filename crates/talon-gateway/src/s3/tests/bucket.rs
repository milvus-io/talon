use super::*;

type V1ListRequest = (String, String, Option<String>, Option<String>, u32);

struct BucketOrigin {
    responses: Mutex<VecDeque<Result<HttpResponse, String>>>,
    buckets: Mutex<Vec<String>>,
    v1_lists: Mutex<Vec<V1ListRequest>>,
}

impl BucketOrigin {
    fn new(responses: impl IntoIterator<Item = Result<HttpResponse, String>>) -> Arc<Self> {
        Arc::new(Self {
            responses: Mutex::new(responses.into_iter().collect()),
            buckets: Mutex::new(Vec::new()),
            v1_lists: Mutex::new(Vec::new()),
        })
    }

    fn next_response(&self) -> Result<HttpResponse, String> {
        self.responses
            .lock()
            .unwrap()
            .pop_front()
            .expect("bucket probe test provided one response per call")
    }
}

#[async_trait]
impl S3Origin for BucketOrigin {
    async fn head(
        &self,
        _object: &ObjectId,
        _conditions: &[(String, String)],
    ) -> Result<HttpResponse, String> {
        unreachable!("bucket probe tests do not stat objects")
    }

    async fn get(
        &self,
        _object: &ObjectId,
        _range: Option<(u64, u64)>,
        _conditions: &[(String, String)],
    ) -> Result<HttpStreamResponse, String> {
        unreachable!("bucket probe tests do not read objects")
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
        unreachable!("bucket probe tests do not list")
    }

    async fn head_bucket(&self, bucket: &str) -> Result<HttpResponse, String> {
        self.buckets.lock().unwrap().push(bucket.to_string());
        self.next_response()
    }

    async fn list_v1(
        &self,
        bucket: &str,
        prefix: &str,
        delimiter: Option<&str>,
        marker: Option<&str>,
        max_keys: u32,
        _encoding_type: Option<&str>,
    ) -> Result<HttpResponse, String> {
        self.v1_lists.lock().unwrap().push((
            bucket.to_string(),
            prefix.to_string(),
            delimiter.map(str::to_string),
            marker.map(str::to_string),
            max_keys,
        ));
        self.next_response()
    }
}

fn bucket_probe_adapter(origin: Arc<BucketOrigin>, region: &str) -> S3Adapter {
    let mut config = S3AdapterConfig::path_style("localhost");
    config.region = region.into();
    S3Adapter::new(
        config,
        Arc::new(MockCache {
            response: Ok(vec![]),
        }),
        origin,
    )
    .unwrap()
}

#[test]
fn bucket_probes_classify_as_namespace_probe() {
    let adapter = bucket_probe_adapter(BucketOrigin::new([]), "us-east-1");
    for probe in [
        request(axum::http::Method::HEAD, "/bucket"),
        request(axum::http::Method::GET, "/bucket?location="),
    ] {
        let access = adapter.classify_access(&probe).unwrap();
        assert_eq!(access.operation, GatewayOperation::Probe);
        assert_eq!(
            access.target,
            GatewayTarget::Namespace {
                backend: Backend::S3,
                namespace: "bucket".into(),
                prefix: None,
            }
        );
    }
    let list = adapter
        .classify_access(&request(axum::http::Method::GET, "/bucket?list-type=2"))
        .unwrap();
    assert_eq!(list.operation, GatewayOperation::List);
    let v1 = adapter
        .classify_access(&request(axum::http::Method::GET, "/bucket?prefix=a/"))
        .unwrap();
    assert_eq!(v1.operation, GatewayOperation::List);
    assert_eq!(
        v1.target,
        GatewayTarget::Namespace {
            backend: Backend::S3,
            namespace: "bucket".into(),
            prefix: Some("a/".into()),
        }
    );
    let bare = adapter
        .classify_access(&request(axum::http::Method::GET, "/bucket"))
        .unwrap();
    assert_eq!(bare.operation, GatewayOperation::List);
    assert_eq!(
        bare.target,
        GatewayTarget::Namespace {
            backend: Backend::S3,
            namespace: "bucket".into(),
            prefix: None,
        },
        "a bare bucket GET is a whole-bucket V1 listing"
    );
    assert!(
        adapter
            .classify_access(&request(axum::http::Method::PUT, "/bucket"))
            .is_err(),
        "bucket-level mutations stay rejected"
    );
    assert!(S3Query::parse(Some("location=&location=")).is_err());
}

#[test]
fn bucket_sub_resources_are_rejected_not_approximated() {
    let adapter = bucket_probe_adapter(BucketOrigin::new([]), "us-east-1");
    for (uri, code) in [
        ("/bucket?uploads=", "NotImplemented"),
        ("/bucket?versions", "NotImplemented"),
        ("/bucket?acl", "NotImplemented"),
        ("/bucket?delete=", "NotImplemented"),
        ("/bucket?list-type=3", "InvalidArgument"),
    ] {
        let error = adapter
            .classify_access(&request(axum::http::Method::GET, uri))
            .unwrap_err();
        assert_eq!(error.code, code, "{uri} must not become a V1 listing");
    }
}

fn delete_objects_xml(keys: &[&str]) -> String {
    let mut body = String::from("<Delete>");
    for key in keys {
        body.push_str("<Object><Key>");
        body.push_str(key);
        body.push_str("</Key></Object>");
    }
    body.push_str("</Delete>");
    body
}

fn batch_delete_request(uri: &str, body: &str, headers: &[(&str, &str)]) -> Request {
    let mut builder = Request::builder()
        .method("POST")
        .uri(uri)
        .header(header::HOST, "localhost")
        .header(header::CONTENT_LENGTH, body.len().to_string());
    for (name, value) in headers {
        builder = builder.header(*name, *value);
    }
    let mut request = builder.body(Body::from(body.to_string())).unwrap();
    request
        .extensions_mut()
        .insert(AuthenticatedPrincipal::new("multipart-user", "account-a"));
    request
}

async fn expect_request_error(adapter: &S3Adapter, request: Request) -> S3RequestError {
    match adapter.handle_request(request, &context()).await {
        Ok(_) => panic!("the request must fail"),
        Err(error) => error,
    }
}

/// The capability `adapter_handler` binds for one request, without the
/// runtime's metrics and audit sink.
fn batch_delete_authorization(prefix: Option<&str>) -> RequestAuthorization {
    crate::AuthorizationPolicy::new(vec![crate::AuthorizationGrant {
        id: "batch-deleter".into(),
        principal: "multipart-user".into(),
        protocol: ProviderProtocol::S3,
        provider_account: "account-a".into(),
        namespace: "bucket".into(),
        prefix: prefix.map(str::to_string),
        operations: vec![GatewayOperation::Delete],
    }])
    .unwrap()
    .bind(
        AuthenticatedPrincipal::new("multipart-user", "account-a"),
        ProviderProtocol::S3,
        "test-request",
    )
}

#[test]
fn batch_delete_classifies_as_a_body_object_namespace_delete() {
    let adapter = bucket_probe_adapter(BucketOrigin::new([]), "us-east-1");
    for uri in ["/bucket?delete=", "/bucket?delete"] {
        let access = adapter
            .classify_access(&request(axum::http::Method::POST, uri))
            .unwrap();
        assert_eq!(access.operation, GatewayOperation::Delete);
        assert_eq!(
            access.target,
            GatewayTarget::NamespaceBodyObjects {
                backend: Backend::S3,
                namespace: "bucket".into(),
            }
        );
        assert!(access.additional.is_empty());
    }
    for (method, uri, code) in [
        (
            axum::http::Method::POST,
            "/bucket?delete=1",
            "InvalidRequest",
        ),
        (
            axum::http::Method::POST,
            "/bucket?delete=&uploads=",
            "InvalidRequest",
        ),
        (
            axum::http::Method::POST,
            "/bucket?delete=&prefix=a/",
            "InvalidRequest",
        ),
        (
            axum::http::Method::POST,
            "/bucket/key?delete=",
            "InvalidRequest",
        ),
        (
            axum::http::Method::DELETE,
            "/bucket/key?delete=",
            "InvalidRequest",
        ),
    ] {
        let error = adapter.classify_access(&request(method, uri)).unwrap_err();
        assert_eq!(error.code, code, "{uri} must not be reinterpreted");
    }
}

#[tokio::test]
async fn batch_delete_forwards_the_body_and_invalidates_every_key() {
    let cache = Arc::new(MutationCache {
        invalidations: AtomicUsize::new(0),
    });
    let origin = MutationOrigin::new(Ok(HttpResponse {
        status: 200,
        headers: vec![("content-type".into(), "application/xml".into())],
        body: Bytes::from_static(
            b"<DeleteResult><Deleted><Key>logs/a</Key></Deleted></DeleteResult>",
        ),
    }));
    let adapter = mutation_adapter(Arc::clone(&cache), Arc::clone(&origin));
    let body = delete_objects_xml(&["logs/a", "logs/b"]);
    let request = batch_delete_request(
        "/bucket?delete=",
        &body,
        &[
            ("content-md5", "3ZG9/9OGCkoTBd6aa5jXbg=="),
            ("authorization", "AWS4-HMAC-SHA256 client-material"),
        ],
    );
    let response = adapter.handle_request(request, &context()).await.unwrap();
    assert_eq!(response.response.status(), StatusCode::OK);
    assert_eq!(response.operation, GatewayOperation::Delete);
    assert_eq!(response.requested_bytes, body.len() as u64);
    assert_eq!(*origin.body.lock().unwrap(), body.as_bytes());
    let headers = origin.headers.lock().unwrap().clone();
    assert!(
        headers
            .iter()
            .any(|(name, value)| name == "content-md5" && value == "3ZG9/9OGCkoTBd6aa5jXbg=="),
        "the client checksum travels with the unmodified body"
    );
    assert!(
        headers.iter().all(|(name, _)| name != "authorization"),
        "client credentials never reach the origin"
    );
    assert_eq!(
        cache.invalidations.load(Ordering::SeqCst),
        2,
        "confirmed outcomes invalidate every requested key, not the \
             response echo, because quiet mode omits it"
    );
    let bytes = to_bytes(response.response.into_body(), usize::MAX)
        .await
        .unwrap();
    assert!(String::from_utf8(bytes.to_vec())
        .unwrap()
        .contains("<DeleteResult>"));
}

#[tokio::test]
async fn batch_delete_authorizes_every_key_before_dispatch() {
    let cache = Arc::new(MutationCache {
        invalidations: AtomicUsize::new(0),
    });
    let origin = MutationOrigin::new(Ok(HttpResponse {
        status: 200,
        headers: Vec::new(),
        body: Bytes::from_static(b"<DeleteResult/>"),
    }));
    let adapter = mutation_adapter(Arc::clone(&cache), Arc::clone(&origin));

    let body = delete_objects_xml(&["tenant/a", "other/b"]);
    let mut request = batch_delete_request("/bucket?delete=", &body, &[]);
    request
        .extensions_mut()
        .insert(batch_delete_authorization(Some("tenant/")));
    let error = expect_request_error(&adapter, request).await;
    assert_eq!(error.code, "AccessDenied");
    assert_eq!(
        origin.calls.load(Ordering::SeqCst),
        0,
        "one uncovered key rejects the whole batch before dispatch"
    );
    assert_eq!(cache.invalidations.load(Ordering::SeqCst), 0);

    let body = delete_objects_xml(&["tenant/a", "tenant/b"]);
    let mut request = batch_delete_request("/bucket?delete=", &body, &[]);
    request
        .extensions_mut()
        .insert(batch_delete_authorization(Some("tenant/")));
    adapter.handle_request(request, &context()).await.unwrap();
    assert_eq!(origin.calls.load(Ordering::SeqCst), 1);
    assert_eq!(cache.invalidations.load(Ordering::SeqCst), 2);

    // The capability carries the principal it was bound to, so a request
    // extension cannot re-aim the decision at a different identity.
    let body = delete_objects_xml(&["tenant/a"]);
    let mut request = batch_delete_request("/bucket?delete=", &body, &[]);
    request
        .extensions_mut()
        .insert(AuthenticatedPrincipal::new("other-user", "account-a"));
    request
        .extensions_mut()
        .insert(batch_delete_authorization(Some("tenant/")));
    adapter.handle_request(request, &context()).await.unwrap();
    assert_eq!(
        origin.calls.load(Ordering::SeqCst),
        2,
        "the bound principal decides, not a principal extension"
    );
}

#[tokio::test]
async fn batch_delete_rejects_bodies_it_cannot_prove_it_understood() {
    let cache = Arc::new(MutationCache {
        invalidations: AtomicUsize::new(0),
    });
    let origin = MutationOrigin::new(Ok(HttpResponse {
        status: 200,
        headers: Vec::new(),
        body: Bytes::from_static(b"<DeleteResult/>"),
    }));
    let adapter = mutation_adapter(Arc::clone(&cache), Arc::clone(&origin));
    let thousand_and_one = {
        let mut body = String::from("<Delete>");
        for index in 0..=MAX_DELETE_OBJECTS_KEYS {
            body.push_str(&format!("<Object><Key>k{index}</Key></Object>"));
        }
        body.push_str("</Delete>");
        body
    };
    for (body, code) in [
        ("<Delete></Delete>", "MalformedXML"),
        ("not xml", "MalformedXML"),
        (
            "<Delete><Object><Key>a</Key><VersionId>v1</VersionId></Object></Delete>",
            "NotImplemented",
        ),
        (
            "<!DOCTYPE d [<!ENTITY x \"y\">]><Delete><Object><Key>a</Key></Object></Delete>",
            "MalformedXML",
        ),
        (
            "<Delete><!-- hidden --><Object><Key>a</Key></Object></Delete>",
            "MalformedXML",
        ),
        (
            "<Delete><Object><Key><![CDATA[a]]></Key></Object></Delete>",
            "MalformedXML",
        ),
        (
            "<Delete><Object><Key>a</Key></Object></Delete>trailing",
            "MalformedXML",
        ),
        (
            "<Delete><Object><Key>&unknown;</Key></Object></Delete>",
            "MalformedXML",
        ),
        (
            "<Delete><Unknown/><Object><Key>a</Key></Object></Delete>",
            "MalformedXML",
        ),
        ("<Delete><Object></Object></Delete>", "MalformedXML"),
        (thousand_and_one.as_str(), "MalformedXML"),
    ] {
        let request = batch_delete_request("/bucket?delete=", body, &[]);
        let error = expect_request_error(&adapter, request).await;
        assert_eq!(error.code, code, "{body:.60} must fail closed");
    }
    assert_eq!(
        origin.calls.load(Ordering::SeqCst),
        0,
        "no unparsable body may reach the origin"
    );
    assert_eq!(cache.invalidations.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn batch_delete_verifies_a_declared_payload_hash() {
    let cache = Arc::new(MutationCache {
        invalidations: AtomicUsize::new(0),
    });
    let origin = MutationOrigin::new(Ok(HttpResponse {
        status: 200,
        headers: Vec::new(),
        body: Bytes::from_static(b"<DeleteResult/>"),
    }));
    let adapter = mutation_adapter(Arc::clone(&cache), Arc::clone(&origin));
    let body = delete_objects_xml(&["logs/a"]);
    let tampered = batch_delete_request(
        "/bucket?delete=",
        &body,
        &[(
            "x-amz-content-sha256",
            "0000000000000000000000000000000000000000000000000000000000000000",
        )],
    );
    let error = expect_request_error(&adapter, tampered).await;
    assert_eq!(error.code, "XAmzContentSHA256Mismatch");
    assert_eq!(origin.calls.load(Ordering::SeqCst), 0);

    let declared = format!("{:x}", Sha256::digest(body.as_bytes()));
    let verified = batch_delete_request(
        "/bucket?delete=",
        &body,
        &[("x-amz-content-sha256", declared.as_str())],
    );
    adapter.handle_request(verified, &context()).await.unwrap();
    assert_eq!(origin.calls.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn batch_delete_failures_do_not_invalidate() {
    let body = delete_objects_xml(&["logs/a", "logs/b"]);

    let cache = Arc::new(MutationCache {
        invalidations: AtomicUsize::new(0),
    });
    let origin = MutationOrigin::new(Err("connection reset".into()));
    let adapter = mutation_adapter(Arc::clone(&cache), Arc::clone(&origin));
    let request = batch_delete_request("/bucket?delete=", &body, &[]);
    let error = expect_request_error(&adapter, request).await;
    assert_eq!(error.status, StatusCode::INTERNAL_SERVER_ERROR);
    assert!(error.indeterminate_commit);
    assert_eq!(cache.invalidations.load(Ordering::SeqCst), 0);

    let cache = Arc::new(MutationCache {
        invalidations: AtomicUsize::new(0),
    });
    let origin = MutationOrigin::new(Ok(HttpResponse {
        status: 400,
        headers: Vec::new(),
        body: Bytes::from_static(b"<Error><Code>MalformedXML</Code></Error>"),
    }));
    let adapter = mutation_adapter(Arc::clone(&cache), Arc::clone(&origin));
    let request = batch_delete_request("/bucket?delete=", &body, &[]);
    let response = adapter.handle_request(request, &context()).await.unwrap();
    assert_eq!(response.response.status(), StatusCode::BAD_REQUEST);
    assert_eq!(response.outcome, GatewayOutcome::Failed);
    assert_eq!(
        cache.invalidations.load(Ordering::SeqCst),
        0,
        "an origin-rejected batch deleted nothing"
    );

    let cache = Arc::new(MutationCache {
        invalidations: AtomicUsize::new(0),
    });
    let origin = MutationOrigin::new(Ok(HttpResponse {
        status: 404,
        headers: Vec::new(),
        body: Bytes::from_static(b"<Error><Code>NoSuchBucket</Code></Error>"),
    }));
    let adapter = mutation_adapter(Arc::clone(&cache), Arc::clone(&origin));
    let request = batch_delete_request("/bucket?delete=", &body, &[]);
    adapter.handle_request(request, &context()).await.unwrap();
    assert_eq!(
        cache.invalidations.load(Ordering::SeqCst),
        2,
        "a missing bucket confirms every key is absent, like single DELETE"
    );
}

#[tokio::test]
async fn batch_delete_bounds_the_body_it_must_buffer() {
    let cache = Arc::new(MutationCache {
        invalidations: AtomicUsize::new(0),
    });
    let origin = MutationOrigin::new(Ok(HttpResponse {
        status: 200,
        headers: Vec::new(),
        body: Bytes::from_static(b"<DeleteResult/>"),
    }));
    let adapter = mutation_adapter(Arc::clone(&cache), Arc::clone(&origin));
    let body = delete_objects_xml(&["logs/a"]);

    // The declared length alone rejects the request: the body is parsed to
    // authorize each key and forwarded unchanged, so it cannot stream or
    // spool, and this ceiling must not follow the object-upload cap.
    let oversized = Request::builder()
        .method("POST")
        .uri("/bucket?delete=")
        .header(header::HOST, "localhost")
        .header(
            header::CONTENT_LENGTH,
            (MAX_DELETE_OBJECTS_BODY_BYTES + 1).to_string(),
        )
        .body(Body::from(body.clone()))
        .unwrap();
    let error = expect_request_error(&adapter, oversized).await;
    assert_eq!(error.code, "MaxMessageLengthExceeded");
    assert_eq!(
        origin.calls.load(Ordering::SeqCst),
        0,
        "an oversized declaration is rejected before the body is read"
    );

    for (declared, code) in [
        (body.len() as u64 + 1, "IncompleteBody"),
        (body.len() as u64 - 1, "InvalidArgument"),
    ] {
        let mismatched = Request::builder()
            .method("POST")
            .uri("/bucket?delete=")
            .header(header::HOST, "localhost")
            .header(header::CONTENT_LENGTH, declared.to_string())
            .body(Body::from(body.clone()))
            .unwrap();
        let error = expect_request_error(&adapter, mismatched).await;
        assert_eq!(
            error.code, code,
            "a {declared}-byte declaration must not parse"
        );
    }

    let unlabelled = Request::builder()
        .method("POST")
        .uri("/bucket?delete=")
        .header(header::HOST, "localhost")
        .body(Body::from(body))
        .unwrap();
    let error = expect_request_error(&adapter, unlabelled).await;
    assert_eq!(error.code, "MissingContentLength");
    assert_eq!(origin.calls.load(Ordering::SeqCst), 0);
    assert_eq!(cache.invalidations.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn object_level_delete_sub_resource_never_dispatches() {
    let cache = Arc::new(MutationCache {
        invalidations: AtomicUsize::new(0),
    });
    let origin = MutationOrigin::new(Ok(HttpResponse {
        status: 204,
        headers: Vec::new(),
        body: Bytes::new(),
    }));
    let adapter = mutation_adapter(Arc::clone(&cache), Arc::clone(&origin));
    // handle_request carries its own guard because a deployment without an
    // installed policy never calls classify_access.
    for method in ["DELETE", "POST", "GET", "PUT"] {
        let request = Request::builder()
            .method(method)
            .uri("/bucket/key?delete=")
            .header(header::HOST, "localhost")
            .header(header::CONTENT_LENGTH, "0")
            .body(Body::empty())
            .unwrap();
        let error = expect_request_error(&adapter, request).await;
        assert_eq!(
            error.code, "InvalidRequest",
            "{method} /bucket/key?delete= must not act on the object"
        );
    }
    assert_eq!(origin.calls.load(Ordering::SeqCst), 0);
    assert_eq!(cache.invalidations.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn object_sub_resources_are_refused_before_the_object_is_touched() {
    let cache = Arc::new(MutationCache {
        invalidations: AtomicUsize::new(0),
    });
    // Any origin call at all is the failure this test exists to catch.
    let origin = MutationOrigin::new(Ok(HttpResponse {
        status: 204,
        headers: Vec::new(),
        body: Bytes::new(),
    }));
    let adapter = mutation_adapter(Arc::clone(&cache), Arc::clone(&origin));

    // `DELETE /bucket/key?tagging` means "delete the tags, keep the
    // object". Dropping the sub-resource would delete the object and
    // answer 204, so the client reads success for data it still expects.
    for (method, uri) in [
        ("DELETE", "/bucket/key?tagging"),
        ("PUT", "/bucket/key?tagging"),
        ("GET", "/bucket/key?tagging"),
        ("HEAD", "/bucket/key?acl"),
        ("DELETE", "/bucket/key?versionId=abc"),
        ("GET", "/bucket/key?legal-hold"),
        ("PUT", "/bucket/key?retention"),
        ("GET", "/bucket/key?uploadId=x&acl"),
    ] {
        let dispatched = Request::builder()
            .method(method)
            .uri(uri)
            .header(header::HOST, "localhost")
            .header(header::CONTENT_LENGTH, "0")
            .body(Body::empty())
            .unwrap();
        let error = match adapter.handle_request(dispatched, &context()).await {
            Ok(_) => panic!("{method} {uri} must be refused"),
            Err(error) => error,
        };
        assert_eq!(
            error.code, "NotImplemented",
            "{method} {uri} must not run a different operation"
        );
        assert_eq!(
            adapter
                .classify_access(&request(
                    axum::http::Method::from_bytes(method.as_bytes()).unwrap(),
                    uri
                ))
                .unwrap_err()
                .code,
            "NotImplemented",
            "{method} {uri} must be refused at classification too"
        );
    }
    assert_eq!(
        origin.calls.load(Ordering::SeqCst),
        0,
        "no sub-resource request may reach the origin"
    );
    assert_eq!(cache.invalidations.load(Ordering::SeqCst), 0);
}

#[test]
fn listings_reject_sub_resources_but_keep_presigned_credentials() {
    let adapter = bucket_probe_adapter(BucketOrigin::new([]), "us-east-1");
    // A V2 listing carries its own dispatch branch, so it needs the same
    // guard as the V1 shape check.
    for uri in ["/bucket?list-type=2&acl", "/bucket?list-type=2&versions"] {
        assert_eq!(
            adapter
                .classify_access(&request(axum::http::Method::GET, uri))
                .unwrap_err()
                .code,
            "NotImplemented",
            "{uri} must not become a listing"
        );
    }

    // Presigned requests put their whole SigV4 credential in the query.
    // Those parameters are reserved, not sub-resources, and must survive.
    let presigned = "/bucket/key?X-Amz-Algorithm=AWS4-HMAC-SHA256\
            &X-Amz-Credential=key%2F20260811%2Fus-east-1%2Fs3%2Faws4_request\
            &X-Amz-Date=20260811T000000Z&X-Amz-Expires=900\
            &X-Amz-SignedHeaders=host&X-Amz-Signature=abc\
            &X-Amz-Security-Token=token&X-Amz-Content-Sha256=UNSIGNED-PAYLOAD";
    let access = adapter
        .classify_access(&request(axum::http::Method::GET, presigned))
        .expect("a presigned credential is not a sub-resource");
    assert_eq!(access.operation, GatewayOperation::Read);
    let query = S3Query::parse(Some(presigned.split_once('?').unwrap().1)).unwrap();
    assert!(query.unknown.is_none());
    // The reserved prefix is matched case-insensitively, and `x-amz` alone
    // is not in it.
    assert!(S3Query::parse(Some("x-amz-meta-owner=me"))
        .unwrap()
        .unknown
        .is_none());
    assert_eq!(
        S3Query::parse(Some("x-amz=1")).unwrap().unknown.as_deref(),
        Some("x-amz")
    );
}

#[tokio::test]
async fn v1_listing_forwards_validated_parameters() {
    let origin = BucketOrigin::new([Ok(HttpResponse {
        status: 200,
        headers: vec![("content-type".into(), "application/xml".into())],
        body: Bytes::from_static(
            b"<?xml version=\"1.0\"?><ListBucketResult><IsTruncated>true</IsTruncated>\
                  <NextMarker>b.txt</NextMarker><Contents><Key>a.txt</Key></Contents>\
                  </ListBucketResult>",
        ),
    })]);
    let adapter = bucket_probe_adapter(Arc::clone(&origin), "us-east-1");
    let response = adapter
        .handle(
            request(
                axum::http::Method::GET,
                "/bucket?prefix=gateway%2F&marker=start%2Fkey&max-keys=7",
            ),
            context(),
        )
        .await;
    assert_eq!(response.response.status(), StatusCode::OK);
    assert_eq!(response.operation, GatewayOperation::List);
    assert_eq!(response.outcome, GatewayOutcome::Complete);
    let body = to_bytes(response.response.into_body(), usize::MAX)
        .await
        .unwrap();
    assert!(std::str::from_utf8(&body)
        .unwrap()
        .contains("<NextMarker>b.txt</NextMarker>"));
    assert_eq!(
        *origin.v1_lists.lock().unwrap(),
        vec![(
            "bucket".to_string(),
            "gateway/".to_string(),
            None,
            Some("start/key".to_string()),
            7,
        )]
    );
}

#[tokio::test]
async fn head_bucket_passes_the_origin_status_through() {
    let origin = BucketOrigin::new([
        Ok(HttpResponse {
            status: 200,
            headers: vec![("x-amz-bucket-region".into(), "eu-central-1".into())],
            body: Bytes::new(),
        }),
        Ok(HttpResponse {
            status: 404,
            headers: Vec::new(),
            body: Bytes::new(),
        }),
        Ok(HttpResponse {
            status: 403,
            headers: Vec::new(),
            body: Bytes::new(),
        }),
    ]);
    let adapter = bucket_probe_adapter(Arc::clone(&origin), "us-west-2");

    let found = adapter
        .handle(request(axum::http::Method::HEAD, "/bucket"), context())
        .await;
    assert_eq!(found.response.status(), StatusCode::OK);
    assert_eq!(found.operation, GatewayOperation::Probe);
    assert_eq!(found.outcome, GatewayOutcome::Complete);
    assert_eq!(
        found.response.headers().get("x-amz-bucket-region").unwrap(),
        "us-west-2",
        "the origin's real region must not leak past the gateway"
    );

    let missing = adapter
        .handle(request(axum::http::Method::HEAD, "/bucket"), context())
        .await;
    assert_eq!(missing.response.status(), StatusCode::NOT_FOUND);
    assert_eq!(missing.outcome, GatewayOutcome::Failed);
    assert_eq!(missing.failure, Some(FailureReason::NotFound));

    let denied = adapter
        .handle(request(axum::http::Method::HEAD, "/bucket"), context())
        .await;
    assert_eq!(denied.response.status(), StatusCode::FORBIDDEN);
    assert_eq!(denied.outcome, GatewayOutcome::Failed);
    assert_eq!(denied.failure, Some(FailureReason::Authorization));

    assert_eq!(
        *origin.buckets.lock().unwrap(),
        vec!["bucket", "bucket", "bucket"]
    );
}

#[tokio::test]
async fn head_bucket_without_origin_support_fails_closed() {
    let adapter = S3Adapter::new(
        S3AdapterConfig::path_style("localhost"),
        Arc::new(MockCache {
            response: Ok(vec![]),
        }),
        Arc::new(StallingMutationOrigin),
    )
    .unwrap();
    let response = adapter
        .handle(request(axum::http::Method::HEAD, "/bucket"), context())
        .await;
    assert_eq!(response.response.status(), StatusCode::SERVICE_UNAVAILABLE);
}

#[tokio::test]
async fn bucket_location_is_answered_locally_from_the_gateway_region() {
    let adapter = S3Adapter::new(
        {
            let mut config = S3AdapterConfig::path_style("localhost");
            config.region = "us-west-2".into();
            config
        },
        Arc::new(MockCache {
            response: Ok(vec![]),
        }),
        Arc::new(StallingMutationOrigin),
    )
    .unwrap();
    let response = adapter
        .handle(
            request(axum::http::Method::GET, "/bucket?location="),
            context(),
        )
        .await;
    assert_eq!(response.response.status(), StatusCode::OK);
    assert_eq!(response.operation, GatewayOperation::Probe);
    assert_eq!(response.route, GatewayRoute::None);
    assert_eq!(response.outcome, GatewayOutcome::Complete);
    assert!(response.response.headers().contains_key("x-amz-request-id"));
    let body = to_bytes(response.response.into_body(), usize::MAX)
        .await
        .unwrap();
    let body = std::str::from_utf8(&body).unwrap();
    assert!(body.contains(">us-west-2</LocationConstraint>"), "{body}");
}

#[tokio::test]
async fn bucket_location_for_us_east_1_is_the_empty_constraint() {
    let adapter = S3Adapter::new(
        S3AdapterConfig::path_style("localhost"),
        Arc::new(MockCache {
            response: Ok(vec![]),
        }),
        Arc::new(StallingMutationOrigin),
    )
    .unwrap();
    let response = adapter
        .handle(
            request(axum::http::Method::GET, "/bucket?location="),
            context(),
        )
        .await;
    assert_eq!(response.response.status(), StatusCode::OK);
    let body = to_bytes(response.response.into_body(), usize::MAX)
        .await
        .unwrap();
    let body = std::str::from_utf8(&body).unwrap();
    assert!(
        body.contains("doc/2006-03-01/\"></LocationConstraint>"),
        "us-east-1 must serialize as the empty constraint: {body}"
    );
}
