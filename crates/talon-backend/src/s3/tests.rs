use super::diagnostics::diagnostic_token;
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
        request.url, "https://my-bucket.s3.us-west-2.amazonaws.com/?max-keys=1000&prefix=prefix%2F",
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

    s3.execute_list_raw(S3ListRequest {
        bucket: "my-bucket",
        prefix: "a/b",
        delimiter: Some("/"),
        continuation_token: Some("next token"),
        max_keys: 7,
        encoding_type: Some("url"),
        fetch_owner: Some(true),
    })
    .await
    .unwrap();

    let request = http.last.lock().unwrap().clone().unwrap();
    assert_eq!(request.method, Method::Get);
    assert_eq!(
            request.url,
            "http://localhost:4566/my-bucket?list-type=2&max-keys=7&prefix=a%2Fb&delimiter=%2F&continuation-token=next%20token&encoding-type=url&fetch-owner=true"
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
    let (error, diagnostic) =
        capture_read_diagnostic(s3.fetch_range_if_match(&obj(), 0, 8, Some(&Version::new("v1"))))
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
