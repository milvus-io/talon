use super::*;
use crate::http::HttpResponse;
use std::collections::HashMap;
use std::sync::Mutex;

struct MockHttp {
    response: HttpResponse,
    requests: Mutex<Vec<HttpRequest>>,
}

impl MockHttp {
    fn new(status: u16, body: &str) -> Arc<Self> {
        Arc::new(Self {
            response: HttpResponse {
                status,
                headers: Vec::new(),
                body: bytes::Bytes::from(body.to_string()),
            },
            requests: Mutex::new(Vec::new()),
        })
    }

    fn request(&self) -> HttpRequest {
        self.requests.lock().unwrap()[0].clone()
    }
}

#[async_trait]
impl HttpClient for MockHttp {
    async fn execute(&self, req: HttpRequest) -> Result<HttpResponse, String> {
        self.requests.lock().unwrap().push(req);
        Ok(self.response.clone())
    }
}

fn azure_bearer(resolved: &ResolvedAzureCredentials) -> Arc<dyn ProvideBearerToken> {
    match &resolved.provider {
        crate::AzureCredentials::Bearer(provider) => provider.clone(),
        _ => panic!("expected IAM bearer provider"),
    }
}

fn env_map(pairs: &[(&str, &str)]) -> impl Fn(&str) -> Option<String> {
    let map: HashMap<String, String> = pairs
        .iter()
        .map(|(name, value)| (name.to_string(), value.to_string()))
        .collect();
    move |name: &str| map.get(name).cloned()
}

// The credential types deliberately lack Debug, so unwrap through
// helpers that surface the error text without requiring it.
fn ok<T>(result: Result<T, String>) -> T {
    match result {
        Ok(value) => value,
        Err(error) => panic!("unexpected error: {error}"),
    }
}

fn err<T>(result: Result<T, String>) -> String {
    match result {
        Ok(_) => panic!("unexpected success"),
        Err(error) => error,
    }
}

fn token_file(dir: &tempfile::TempDir, token: &str) -> String {
    let path = dir.path().join("token");
    std::fs::write(&path, token).unwrap();
    path.to_str().unwrap().to_string()
}

struct ImdsHttp {
    replies: std::sync::Mutex<std::collections::VecDeque<Result<HttpResponse, String>>>,
    requests: std::sync::Mutex<Vec<HttpRequest>>,
}

impl ImdsHttp {
    fn new(replies: Vec<Result<HttpResponse, String>>) -> Arc<Self> {
        Arc::new(Self {
            replies: std::sync::Mutex::new(replies.into()),
            requests: std::sync::Mutex::new(Vec::new()),
        })
    }
}

#[async_trait]
impl HttpClient for ImdsHttp {
    async fn execute(&self, request: HttpRequest) -> Result<HttpResponse, String> {
        self.requests.lock().unwrap().push(request);
        self.replies
            .lock()
            .unwrap()
            .pop_front()
            .expect("unexpected HTTP request")
    }
}

fn imds_reply(status: u16, body: &str) -> Result<HttpResponse, String> {
    Ok(HttpResponse {
        status,
        headers: vec![],
        body: body.to_owned().into(),
    })
}

const IMDS_CREDS: &str = r#"{"Code":"Success","AccessKeyId":"INSTANCEAK","SecretAccessKey":"instance-secret","Token":"instance-session","Expiration":"2099-01-01T00:00:00Z"}"#;

#[tokio::test]
async fn aws_instance_profile_resolves_and_signs_without_static_keys() {
    use talon_core::{Backend, BackendStore, ObjectId};
    let http = ImdsHttp::new(vec![
        imds_reply(200, "metadata-token"),
        imds_reply(200, "instance-role\n"),
        imds_reply(200, IMDS_CREDS),
        Ok(HttpResponse {
            status: 200,
            headers: vec![
                ("content-length".into(), "3".into()),
                ("etag".into(), "\"v1\"".into()),
            ],
            body: bytes::Bytes::new(),
        }),
    ]);
    let env = env_map(&[(
        "AWS_EC2_METADATA_SERVICE_ENDPOINT",
        "http://metadata.test:8080/",
    )]);
    let resolved = ok(resolve_s3_credentials_with_env(
        &env,
        None,
        Some("aws-instance-profile"),
        http.clone(),
        Arc::new(crate::NoopObserver),
    )
    .await);
    assert_eq!(resolved.source, "aws-instance-profile");
    let backend = crate::S3Backend::with_credentials_provider(
        crate::S3Config::aws("us-west-2"),
        resolved.provider,
        http.clone(),
    );
    let stat = backend
        .head(&ObjectId::new(Backend::S3, "example-bucket", "key"))
        .await
        .unwrap();
    assert_eq!(stat.len, 3);
    let requests = http.requests.lock().unwrap();
    assert_eq!(requests.len(), 4);
    assert_eq!(requests[0].method, Method::Put);
    assert_eq!(
        requests[0].url,
        "http://metadata.test:8080/latest/api/token"
    );
    assert!(requests[0]
        .header("x-aws-ec2-metadata-token-ttl-seconds")
        .unwrap()
        .parse::<u32>()
        .is_ok_and(|ttl| (1..=21600).contains(&ttl)));
    for request in &requests[1..3] {
        assert_eq!(request.method, Method::Get);
        assert_eq!(
            request.header("x-aws-ec2-metadata-token"),
            Some("metadata-token")
        );
    }
    assert_eq!(
        requests[1].url,
        "http://metadata.test:8080/latest/meta-data/iam/security-credentials/"
    );
    assert_eq!(
        requests[2].url,
        "http://metadata.test:8080/latest/meta-data/iam/security-credentials/instance-role"
    );
    assert!(requests[3]
        .header("authorization")
        .unwrap()
        .contains("Credential=INSTANCEAK/"));
    assert!(requests[3]
        .header("authorization")
        .unwrap()
        .contains("/us-west-2/s3/aws4_request"));
    assert_eq!(
        requests[3].header("x-amz-security-token"),
        Some("instance-session")
    );
    assert!(requests[3].header("x-aws-ec2-metadata-token").is_none());
}

#[tokio::test]
async fn aws_instance_profile_failure_does_not_fall_back_or_expose_response() {
    let http = ImdsHttp::new(vec![imds_reply(403, "private-metadata-value")]);
    let error = err(resolve_s3_credentials_with_env(
        &|_| None,
        Some(S3Credentials {
            access_key_id: "STATIC".into(),
            secret_access_key: "static-secret".into(),
            session_token: None,
        }),
        Some("aws-instance-profile"),
        http.clone(),
        Arc::new(crate::NoopObserver),
    )
    .await);
    assert!(error.contains("403"), "unexpected failure stage: {error}");
    assert!(!error.contains("private-metadata-value"));
    assert_eq!(http.requests.lock().unwrap().len(), 1);
}

#[test]
fn iso8601_parses_the_shapes_the_exchanges_emit() {
    let parsed = parse_iso8601_utc("2026-08-10T01:02:03Z").unwrap();
    assert_eq!(format_iso8601_utc(parsed), "2026-08-10T01:02:03Z");
    // Huawei stamps fractional seconds.
    assert_eq!(
        parse_iso8601_utc("2026-08-10T01:02:03.000000Z").unwrap(),
        parsed
    );
    assert_eq!(
        parse_iso8601_utc("2026-08-10T01:02:03+00:00").unwrap(),
        parsed
    );
    assert!(parse_iso8601_utc("garbage").is_none());
    assert!(parse_iso8601_utc("2026-13-10T01:02:03Z").is_none());
    assert!(parse_iso8601_utc("2026-08-10 01:02:03Z").is_none());
}

#[test]
fn iso8601_preserves_timezone_offsets_and_fractional_seconds() {
    let expected = UNIX_EPOCH + Duration::from_millis(1_786_323_723_125);
    for text in [
        "2026-08-10T09:02:03.125+08:00",
        "2026-08-09T18:02:03.125-07:00",
        "2026-08-10T01:02:03.125Z",
        "  2026-08-10T01:02:03.125+00:00\n",
    ] {
        assert_eq!(parse_iso8601_utc(text), Some(expected));
    }
}

#[test]
fn iso8601_rejects_invalid_calendar_dates() {
    for text in [
        "2026-02-29T01:02:03Z",
        "2026-02-30T01:02:03Z",
        "2026-04-31T01:02:03Z",
    ] {
        assert!(parse_iso8601_utc(text).is_none());
    }
    assert!(parse_iso8601_utc("2024-02-29T01:02:03Z").is_some());
}

#[test]
fn iso8601_rejects_malformed_fraction_and_non_t_separator_without_panicking() {
    for text in [
        "2026-08-10T01:02:03.invalidZ",
        "2026-08-10T01:02:03.125garbageZ",
        "2026-08-10 01:02:03Z",
        "2026-08-10t01:02:03Z",
        "2026-08-10T01:02:03+25:00",
        "2026-08-1éT01:02:03Z",
        "",
        "🕒",
    ] {
        assert!(parse_iso8601_utc(text).is_none());
    }
}

#[test]
fn iso8601_aliyun_timestamp_stays_utc_seconds_only() {
    assert_eq!(format_iso8601_utc(UNIX_EPOCH), "1970-01-01T00:00:00Z");
    assert_eq!(
        format_iso8601_utc(UNIX_EPOCH - Duration::from_secs(1)),
        "1970-01-01T00:00:00Z"
    );
    assert_eq!(
        format_iso8601_utc(UNIX_EPOCH + Duration::from_millis(1_786_323_723_125)),
        "2026-08-10T01:02:03Z"
    );
}

#[tokio::test]
async fn aws_instance_profile_rejects_invalid_metadata_before_use() {
    for (token, role, credentials, expected, calls) in [
        ("", "role", IMDS_CREDS.to_owned(), "metadata token", 1),
        (
            "token\r\ninjected: value",
            "role",
            IMDS_CREDS.to_owned(),
            "metadata token",
            1,
        ),
        ("token", "", IMDS_CREDS.to_owned(), "role name", 2),
        ("token", ".", IMDS_CREDS.to_owned(), "role name", 2),
        ("token", "..", IMDS_CREDS.to_owned(), "role name", 2),
        (
            "token",
            "role-a\nrole-b",
            IMDS_CREDS.to_owned(),
            "role name",
            2,
        ),
        (
            "token",
            "../other?secret=value",
            IMDS_CREDS.to_owned(),
            "role name",
            2,
        ),
        (
            "token",
            "role",
            IMDS_CREDS.replace("Success", "Failure"),
            "acquisition failure",
            3,
        ),
        (
            "token",
            "role",
            IMDS_CREDS.replace("instance-session", ""),
            "Token",
            3,
        ),
        (
            "token",
            "role",
            IMDS_CREDS.replace("instance-secret", ""),
            "SecretAccessKey",
            3,
        ),
        (
            "token",
            "role",
            IMDS_CREDS.replace("INSTANCEAK", ""),
            "AccessKeyId",
            3,
        ),
        (
            "token",
            "role",
            IMDS_CREDS.replace("2099-01-01T00:00:00Z", "invalid"),
            "expiration",
            3,
        ),
        (
            "token",
            "role",
            IMDS_CREDS.replace("2099-01-01T00:00:00Z", "2000-01-01T00:00:00Z"),
            "expired",
            3,
        ),
        ("token", "role", "not-json-private-value".into(), "JSON", 3),
    ] {
        let http = ImdsHttp::new(vec![
            imds_reply(200, token),
            imds_reply(200, role),
            imds_reply(200, &credentials),
        ]);
        let error = err(resolve_s3_credentials_with_env(
            &|_| None,
            None,
            Some("aws-instance-profile"),
            http.clone(),
            Arc::new(crate::NoopObserver),
        )
        .await);
        assert!(
            error.contains(expected),
            "unexpected failure stage: {error}"
        );
        assert_eq!(http.requests.lock().unwrap().len(), calls);
        assert!(!error.contains("private-value"));
        assert!(!error.contains("instance-secret"));
        assert!(!error.contains("instance-session"));
    }
}

#[tokio::test]
async fn aws_instance_profile_configuration_fails_before_network() {
    for (name, value, expected) in [
        ("AWS_EC2_METADATA_DISABLED", "TRUE", "disabled"),
        (
            "AWS_EC2_METADATA_SERVICE_ENDPOINT",
            "file:///private",
            "endpoint",
        ),
        (
            "AWS_EC2_METADATA_SERVICE_ENDPOINT",
            "http://user:private@metadata.test",
            "endpoint",
        ),
        (
            "AWS_EC2_METADATA_SERVICE_ENDPOINT",
            "http://metadata.test/?secret=private",
            "endpoint",
        ),
    ] {
        let http = ImdsHttp::new(vec![]);
        let env = env_map(&[(name, value)]);
        let error = err(resolve_s3_credentials_with_env(
            &env,
            None,
            Some("aws-instance-profile"),
            http.clone(),
            Arc::new(crate::NoopObserver),
        )
        .await);
        assert!(error.contains(expected));
        assert!(!error.contains("private"));
        assert!(http.requests.lock().unwrap().is_empty());
    }
    let http = ImdsHttp::new(vec![Err("transport-private-value".into())]);
    let error = err(resolve_s3_credentials_with_env(
        &|_| None,
        None,
        Some("aws-instance-profile"),
        http,
        Arc::new(crate::NoopObserver),
    )
    .await);
    assert!(error.contains("transport failed"));
    assert!(!error.contains("private-value"));
}

struct HangingHttp;
#[async_trait]
impl HttpClient for HangingHttp {
    async fn execute(&self, _: HttpRequest) -> Result<HttpResponse, String> {
        std::future::pending().await
    }
}

#[tokio::test(start_paused = true)]
async fn aws_instance_profile_bounds_an_unresponsive_metadata_service() {
    let error = err(resolve_s3_credentials_with_env(
        &|_| None,
        None,
        Some("aws-instance-profile"),
        Arc::new(HangingHttp),
        Arc::new(crate::NoopObserver),
    )
    .await);
    assert!(error.contains("timed out"));
}

#[tokio::test(start_paused = true)]
async fn azure_managed_identity_bounds_an_unresponsive_metadata_service() {
    let env = env_map(&[("TALON_ORIGIN_CREDENTIALS_SOURCE", "azure-managed-identity")]);
    let error = err(resolve_azure_credentials_with_env(
        &env,
        "",
        None,
        None,
        Arc::new(HangingHttp),
        Arc::new(crate::NoopObserver),
    )
    .await);
    assert!(error.contains("timed out"));
}

#[tokio::test(start_paused = true)]
async fn aws_instance_profile_refresh_recovers_without_per_request_fetches() {
    let expires: chrono::DateTime<chrono::Utc> =
        (SystemTime::now() + Duration::from_secs(60)).into();
    let initial = IMDS_CREDS.replace("2099-01-01T00:00:00Z", &expires.to_rfc3339());
    let http = ImdsHttp::new(vec![
        imds_reply(200, "metadata-token-1"),
        imds_reply(200, "role-1"),
        imds_reply(200, &initial),
        imds_reply(401, "private-error"),
        imds_reply(200, "metadata-token-2"),
        imds_reply(200, "role-2"),
        imds_reply(200, &IMDS_CREDS.replace("INSTANCEAK", "ROTATEDAK")),
    ]);
    let resolved = ok(resolve_s3_credentials_with_env(
        &|_| None,
        None,
        Some("aws-instance-profile"),
        http.clone(),
        Arc::new(crate::NoopObserver),
    )
    .await);
    let initial = resolved.provider.current();
    for _ in 0..10 {
        assert!(Arc::ptr_eq(&initial, &resolved.provider.current()));
    }
    assert_eq!(http.requests.lock().unwrap().len(), 3);
    tokio::task::yield_now().await;
    tokio::time::advance(Duration::from_secs(31)).await;
    tokio::task::yield_now().await;
    assert_eq!(http.requests.lock().unwrap().len(), 4);
    assert!(Arc::ptr_eq(&initial, &resolved.provider.current()));
    tokio::time::advance(Duration::from_secs(31)).await;
    tokio::task::yield_now().await;
    assert_eq!(resolved.provider.current().access_key_id, "ROTATEDAK");
    let requests = http.requests.lock().unwrap();
    assert_eq!(requests.len(), 7);
    assert_eq!(requests[4].method, Method::Put);
    assert_eq!(
        requests[6].header("x-aws-ec2-metadata-token"),
        Some("metadata-token-2")
    );
    assert!(requests[6].url.ends_with("/role-2"));
}

#[tokio::test]
#[ignore = "requires EC2 IMDSv2 access and a readable S3 bucket; read-only"]
async fn live_aws_iam_reads_one_bucket() {
    use talon_core::Backend;
    let bucket = std::env::var("TALON_LIVE_IAM_BUCKET").expect("set TALON_LIVE_IAM_BUCKET");
    let region = std::env::var("TALON_LIVE_IAM_REGION").expect("set TALON_LIVE_IAM_REGION");
    tokio::time::timeout(Duration::from_secs(120), async {
        let http: Arc<dyn HttpClient> = Arc::new(crate::ReqwestClient::new());
        let resolved = resolve_s3_credentials(
            None,
            Some("iam"),
            http.clone(),
            Arc::new(crate::NoopObserver),
        )
        .await
        .unwrap_or_else(|_| panic!("real EC2 IAM acquisition failed (details suppressed)"));
        assert_eq!(resolved.source, "aws-default");
        let backend = crate::S3Backend::with_credentials_provider(
            crate::S3Config::aws(region),
            resolved.provider,
            http,
        );
        live_identity_read(&backend, Backend::S3, &bucket, "TALON_LIVE_IAM_KEY").await;
        eprintln!(
            "EC2 instance profile: acquisition, S3 LIST, HEAD and conditional range GET succeeded"
        );
    })
    .await
    .expect("real IAM read deadline exceeded");
}

#[tokio::test]
#[ignore = "requires GCE/GKE metadata access and a readable GCS bucket; read-only"]
async fn live_gcp_iam_reads_one_bucket() {
    let bucket = std::env::var("TALON_LIVE_GCP_BUCKET").expect("set TALON_LIVE_GCP_BUCKET");
    tokio::time::timeout(Duration::from_secs(120), async {
        let http: Arc<dyn HttpClient> = Arc::new(crate::ReqwestClient::new());
        let resolved = resolve_gcs_credentials(None, Some("iam"), http.clone(), Arc::new(crate::NoopObserver))
            .await.unwrap_or_else(|_| panic!("real GCP metadata acquisition failed (details suppressed)"));
        assert_eq!(resolved.source, "gcp-adc");
        let backend = crate::GcsBackend::with_credentials(crate::GcsConfig::default(), resolved.provider, http);
        live_identity_read(&backend, talon_core::Backend::Gcs, &bucket, "TALON_LIVE_GCP_KEY").await;
        eprintln!("GCP metadata identity: acquisition, GCS LIST, HEAD and conditional range GET succeeded");
    }).await.expect("real GCP metadata read deadline exceeded");
}

struct LiveOriginHttp(crate::ReqwestClient);

#[async_trait::async_trait]
impl HttpClient for LiveOriginHttp {
    async fn execute(&self, request: HttpRequest) -> Result<HttpResponse, String> {
        let method = request.method;
        let response = self.0.execute(request).await?;
        // Print only the status and service error code, never credentials,
        // signed URLs, object names, or the response body.
        eprintln!("origin {method:?} HTTP {}", response.status);
        if !response.is_success() {
            let body = String::from_utf8_lossy(&response.body);
            if let Some(code) = body
                .split_once("<Code>")
                .and_then(|(_, s)| s.split_once("</Code>").map(|(code, _)| code))
            {
                if code.len() < 80 && code.bytes().all(|b| b.is_ascii_alphanumeric()) {
                    eprintln!("origin service error: {code}");
                }
            }
        }
        Ok(response)
    }
}

#[tokio::test]
#[ignore = "requires real S3-compatible AK/SK and a readable bucket; read-only"]
async fn live_s3_aksk_reads_one_bucket() {
    let bucket = std::env::var("TALON_LIVE_AKSK_BUCKET").expect("set TALON_LIVE_AKSK_BUCKET");
    let config = crate::S3Config {
        region: std::env::var("TALON_LIVE_AKSK_REGION").expect("set TALON_LIVE_AKSK_REGION"),
        endpoint: std::env::var("TALON_LIVE_AKSK_ENDPOINT").expect("set TALON_LIVE_AKSK_ENDPOINT"),
        path_style: false,
        tls: true,
    };
    let keys = S3Credentials {
        access_key_id: std::env::var("TALON_LIVE_ACCESS_KEY").expect("set TALON_LIVE_ACCESS_KEY"),
        secret_access_key: std::env::var("TALON_LIVE_SECRET_KEY")
            .expect("set TALON_LIVE_SECRET_KEY"),
        session_token: None,
    };
    tokio::time::timeout(Duration::from_secs(120), async {
        let http: Arc<dyn HttpClient> = Arc::new(LiveOriginHttp(crate::ReqwestClient::new()));
        let resolved = resolve_s3_credentials(
            Some(keys),
            Some("aksk"),
            http.clone(),
            Arc::new(crate::NoopObserver),
        )
        .await
        .unwrap_or_else(|_| panic!("AK/SK resolution failed (details suppressed)"));
        assert_eq!(resolved.source, "aksk");
        let backend = crate::S3Backend::with_credentials_provider(config, resolved.provider, http);
        live_identity_read(
            &backend,
            talon_core::Backend::S3,
            &bucket,
            "TALON_LIVE_AKSK_KEY",
        )
        .await;
    })
    .await
    .expect("real AK/SK read deadline exceeded");
}

#[tokio::test]
#[ignore = "requires real GCS HMAC keys and a readable bucket; read-only"]
async fn live_gcp_aksk_reads_one_bucket() {
    let bucket = std::env::var("TALON_LIVE_AKSK_BUCKET").expect("set TALON_LIVE_AKSK_BUCKET");
    let keys = crate::GcsHmacCredentials {
        access_key_id: std::env::var("TALON_LIVE_ACCESS_KEY").expect("set TALON_LIVE_ACCESS_KEY"),
        secret_access_key: std::env::var("TALON_LIVE_SECRET_KEY")
            .expect("set TALON_LIVE_SECRET_KEY"),
    };
    tokio::time::timeout(Duration::from_secs(120), async {
        let http: Arc<dyn HttpClient> = Arc::new(LiveOriginHttp(crate::ReqwestClient::new()));
        let resolved = resolve_gcs_credentials(
            Some(keys),
            Some("aksk"),
            http.clone(),
            Arc::new(crate::NoopObserver),
        )
        .await
        .unwrap_or_else(|_| panic!("GCS HMAC resolution failed (details suppressed)"));
        assert_eq!(resolved.source, "aksk");
        let backend = crate::GcsBackend::with_credentials(
            crate::GcsConfig::default(),
            resolved.provider,
            http,
        );
        live_identity_read(
            &backend,
            talon_core::Backend::Gcs,
            &bucket,
            "TALON_LIVE_AKSK_KEY",
        )
        .await;
    })
    .await
    .expect("real GCS HMAC read deadline exceeded");
}

#[tokio::test]
#[ignore = "requires a real Azure account key and a readable container; read-only"]
async fn live_azure_aksk_reads_one_container() {
    let account = std::env::var("TALON_LIVE_ACCESS_KEY").expect("set TALON_LIVE_ACCESS_KEY");
    let key = std::env::var("TALON_LIVE_SECRET_KEY").expect("set TALON_LIVE_SECRET_KEY");
    let container = std::env::var("TALON_LIVE_AKSK_BUCKET").expect("set TALON_LIVE_AKSK_BUCKET");
    tokio::time::timeout(Duration::from_secs(120), async {
        let http: Arc<dyn HttpClient> = Arc::new(LiveOriginHttp(crate::ReqwestClient::new()));
        let resolved = resolve_azure_credentials(
            &account,
            Some(key),
            Some("aksk"),
            http.clone(),
            Arc::new(crate::NoopObserver),
        )
        .await
        .unwrap_or_else(|_| panic!("Azure Shared Key resolution failed (details suppressed)"));
        assert_eq!(resolved.source, "aksk");
        let backend = crate::AzureBackend::with_credentials(
            crate::AzureConfig::new(account),
            resolved.provider,
            http,
        );
        live_identity_read(
            &backend,
            talon_core::Backend::Azure,
            &container,
            "TALON_LIVE_AKSK_KEY",
        )
        .await;
    })
    .await
    .expect("real Azure Shared Key read deadline exceeded");
}

async fn live_identity_read(
    backend: &dyn talon_core::BackendStore,
    kind: talon_core::Backend,
    bucket: &str,
    key_env: &str,
) {
    let mut key = std::env::var(key_env).ok().filter(|s| !s.is_empty());
    let mut cursor = None;
    for _ in 0..3 {
        let page = backend
            .list_objects(bucket, "", cursor.as_deref(), 100)
            .await
            .unwrap_or_else(|_| panic!("real identity origin LIST failed (details suppressed)"));
        if key.is_none() {
            key = page.objects.into_iter().find(|o| o.size > 0).map(|o| o.key);
        }
        if key.is_some() || page.next.is_none() {
            break;
        }
        cursor = page.next;
    }
    let object = talon_core::ObjectId::new(
        kind,
        bucket,
        key.unwrap_or_else(|| panic!("no nonempty object found; set {key_env}")),
    );
    let stat = backend
        .head(&object)
        .await
        .unwrap_or_else(|_| panic!("real identity origin HEAD failed (details suppressed)"));
    assert!(stat.len > 0 && !stat.version.as_str().is_empty());
    let len = stat.len.min(1024);
    let body = backend
        .fetch_range_if_match(&object, 0, len, Some(&stat.version))
        .await
        .unwrap_or_else(|_| panic!("real identity conditional GET failed (details suppressed)"));
    assert_eq!(body.len() as u64, len);
}

#[tokio::test]
#[ignore = "requires Azure workload/managed identity and a readable Blob container; read-only"]
async fn live_azure_iam_reads_one_container() {
    assert_eq!(
        env_var("TALON_ORIGIN_CREDENTIALS_SOURCE").as_deref(),
        Some("iam"),
        "explicitly select iam for this live test"
    );
    let account = std::env::var("TALON_LIVE_AZURE_ACCOUNT").expect("set TALON_LIVE_AZURE_ACCOUNT");
    let container =
        std::env::var("TALON_LIVE_AZURE_CONTAINER").expect("set TALON_LIVE_AZURE_CONTAINER");
    tokio::time::timeout(Duration::from_secs(120), async {
        let http: Arc<dyn HttpClient> = Arc::new(crate::ReqwestClient::new());
        let resolved = resolve_azure_credentials(
            &account,
            None,
            Some("iam"),
            http.clone(),
            Arc::new(crate::NoopObserver),
        )
        .await
        .unwrap_or_else(|_| {
            panic!("real Azure managed identity acquisition failed (details suppressed)")
        });
        assert_eq!(
            resolved.source,
            if env_var("AZURE_FEDERATED_TOKEN_FILE").is_some() {
                "azure-workload-identity"
            } else {
                "azure-managed-identity"
            }
        );
        let backend = crate::AzureBackend::with_credentials(
            crate::AzureConfig::new(account),
            resolved.provider,
            http,
        );
        live_identity_read(
            &backend,
            talon_core::Backend::Azure,
            &container,
            "TALON_LIVE_AZURE_KEY",
        )
        .await;
        eprintln!(
            "Azure IAM ({}): acquisition, Blob LIST, HEAD and conditional range GET succeeded",
            resolved.source
        );
    })
    .await
    .expect("real Azure managed identity read deadline exceeded");
}

const AZURE_IMDS_TOKEN: &str = r#"{"access_token":"managed-token","expires_in":"3600","expires_on":"4102444800","token_type":"Bearer","resource":"https://storage.azure.com/"}"#;

#[tokio::test]
async fn azure_iam_selects_identity_like_milvus_storage() {
    let temp = tempfile::TempDir::new().unwrap();
    let token_path = token_file(&temp, "pod-assertion");
    for token_path in [None, Some(""), Some(token_path.as_str())] {
        let workload = token_path.is_some_and(|path| !path.is_empty());
        let http = MockHttp::new(
            200,
            if workload {
                r#"{"access_token":"pod-token","expires_in":3600}"#
            } else {
                AZURE_IMDS_TOKEN
            },
        );
        let env = |name: &str| match name {
            "TALON_ORIGIN_CREDENTIALS_SOURCE" => Some("iam".into()),
            "AZURE_CLIENT_ID" => Some("client-1".into()),
            "AZURE_TENANT_ID" => Some("tenant-1".into()),
            "AZURE_FEDERATED_TOKEN_FILE" => token_path.map(str::to_owned),
            _ => None,
        };
        let resolved = ok(resolve_azure_credentials_with_env(
            &env,
            "",
            None,
            None,
            http.clone(),
            Arc::new(crate::NoopObserver),
        )
        .await);
        assert_eq!(
            resolved.source,
            if workload {
                "azure-workload-identity"
            } else {
                "azure-managed-identity"
            }
        );
        let request = http.request();
        assert_eq!(
            request.method,
            if workload { Method::Post } else { Method::Get }
        );
        if workload {
            assert!(request.url.contains("login.microsoftonline.com/tenant-1/"));
        } else {
            assert!(request.url.contains("/metadata/identity/oauth2/token"));
            assert!(request.url.contains("client_id=client-1"));
        }
    }
}

#[tokio::test]
async fn azure_iam_requires_client_id_before_metadata() {
    let http = MockHttp::new(200, AZURE_IMDS_TOKEN);
    let env = env_map(&[("TALON_ORIGIN_CREDENTIALS_SOURCE", "iam")]);
    let error = err(resolve_azure_credentials_with_env(
        &env,
        "",
        None,
        None,
        http.clone(),
        Arc::new(crate::NoopObserver),
    )
    .await);
    assert!(error.contains("AZURE_CLIENT_ID"));
    assert!(http.requests.lock().unwrap().is_empty());
}

#[tokio::test]
async fn azure_managed_identity_selects_storage_identity_and_authenticates_origin() {
    use talon_core::{Backend, BackendStore, ObjectId};
    for client_id in [None, Some("11111111-1111-1111-1111-111111111111")] {
        let http = ImdsHttp::new(vec![
            imds_reply(200, AZURE_IMDS_TOKEN),
            Ok(HttpResponse {
                status: 200,
                headers: vec![
                    ("content-length".into(), "3".into()),
                    ("etag".into(), "\"v1\"".into()),
                ],
                body: bytes::Bytes::new(),
            }),
        ]);
        let env = |name: &str| match name {
            "TALON_ORIGIN_CREDENTIALS_SOURCE" => Some("azure-managed-identity".into()),
            "TALON_AZURE_IMDS_ENDPOINT" => Some("http://metadata.test:8080".into()),
            "AZURE_CLIENT_ID" => client_id.map(str::to_owned),
            _ => None,
        };
        let resolved = ok(resolve_azure_credentials_with_env(
            &env,
            "",
            None,
            None,
            http.clone(),
            Arc::new(crate::NoopObserver),
        )
        .await);
        assert_eq!(resolved.source, "azure-managed-identity");
        let backend = crate::AzureBackend::with_credentials(
            crate::AzureConfig::new("fixtureaccount"),
            resolved.provider,
            http.clone(),
        );
        let stat = backend
            .head(&ObjectId::new(Backend::Azure, "example-container", "key"))
            .await
            .unwrap();
        assert_eq!(stat.len, 3);
        let requests = http.requests.lock().unwrap();
        let url = url::Url::parse(&requests[0].url).unwrap();
        assert_eq!(url.host_str(), Some("metadata.test"));
        assert_eq!(url.path(), "/metadata/identity/oauth2/token");
        let query: HashMap<_, _> = url.query_pairs().collect();
        assert_eq!(
            query.get("api-version").map(|v| v.as_ref()),
            Some("2018-02-01")
        );
        assert_eq!(
            query.get("resource").map(|v| v.as_ref()),
            Some("https://storage.azure.com/")
        );
        assert_eq!(query.get("client_id").map(|v| v.as_ref()), client_id);
        assert_eq!(requests[0].method, Method::Get);
        assert_eq!(requests[0].header("metadata"), Some("true"));
        assert!(requests[0].header("authorization").is_none());
        assert_eq!(
            requests[1].header("authorization"),
            Some("Bearer managed-token")
        );
        assert!(requests[1].header("metadata").is_none());
    }
}

#[tokio::test]
async fn azure_managed_identity_uses_absolute_expiry_and_rejects_invalid_tokens() {
    for expiry in [
        serde_json::json!("4102444800"),
        serde_json::json!(4102444800_u64),
    ] {
        let mut reply: serde_json::Value = serde_json::from_str(AZURE_IMDS_TOKEN).unwrap();
        reply["expires_on"] = expiry;
        reply["expires_in"] = serde_json::json!("1");
        let http = ImdsHttp::new(vec![imds_reply(200, &reply.to_string())]);
        let fetcher = ok(AzureManagedIdentity::from_env(&|_| None, http));
        let (_, expires) = ok(fetcher.fetch().await);
        assert_eq!(expires, Some(UNIX_EPOCH + Duration::from_secs(4102444800)));
    }
    for (field, bad_value) in [
        ("access_token", serde_json::json!("")),
        (
            "access_token",
            serde_json::json!("private-token\r\ninjected"),
        ),
        ("access_token", serde_json::Value::Null),
        ("token_type", serde_json::json!("Basic")),
        (
            "resource",
            serde_json::json!("https://management.azure.com/"),
        ),
        ("expires_on", serde_json::json!("invalid")),
        ("expires_on", serde_json::json!("1")),
        ("expires_on", serde_json::json!(-1)),
        ("expires_on", serde_json::json!(u64::MAX)),
        ("expires_on", serde_json::Value::Null),
    ] {
        let mut reply: serde_json::Value = serde_json::from_str(AZURE_IMDS_TOKEN).unwrap();
        reply[field] = bad_value;
        let http = ImdsHttp::new(vec![imds_reply(200, &reply.to_string())]);
        let fetcher = ok(AzureManagedIdentity::from_env(&|_| None, http));
        let error = err(fetcher.fetch().await);
        assert!(!error.contains("private-token"));
        assert!(!error.contains("managed-token"));
    }
}

#[tokio::test]
async fn azure_managed_identity_errors_do_not_fall_back_or_echo_contents() {
    let env = env_map(&[
        ("TALON_ORIGIN_CREDENTIALS_SOURCE", "azure-managed-identity"),
        ("AZURE_CLIENT_ID", "11111111-1111-1111-1111-111111111111"),
        ("AZURE_TENANT_ID", "unused-tenant"),
        ("AZURE_FEDERATED_TOKEN_FILE", "/must-not-read-this-file"),
    ]);
    for reply in [
        imds_reply(400, "private-response"),
        imds_reply(429, "private-response"),
        imds_reply(302, "private-response"),
        imds_reply(200, "private-response"),
        Err("private-transport".into()),
    ] {
        let http = ImdsHttp::new(vec![reply]);
        let error = err(resolve_azure_credentials_with_env(
            &env,
            "",
            None,
            None,
            http.clone(),
            Arc::new(crate::NoopObserver),
        )
        .await);
        assert!(error.contains("initial azure-managed-identity"));
        assert!(!error.contains("private-"));
        assert!(!error.contains("must-not-read"));
        assert_eq!(http.requests.lock().unwrap().len(), 1);
    }
    for (name, value) in [
        (
            "TALON_AZURE_IMDS_ENDPOINT",
            "http://user:private@metadata.test",
        ),
        ("TALON_AZURE_IMDS_ENDPOINT", "http://metadata.test/path"),
        ("AZURE_CLIENT_ID", "private\nidentity"),
    ] {
        let http = ImdsHttp::new(vec![]);
        let env = env_map(&[(name, value)]);
        let error = err(AzureManagedIdentity::from_env(&env, http.clone()));
        assert!(!error.contains("private"));
        assert!(http.requests.lock().unwrap().is_empty());
    }
}

#[tokio::test(start_paused = true)]
async fn azure_managed_identity_refresh_recovers_without_on_demand_exchange() {
    let expires = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_secs()
        + 60;
    let http = ImdsHttp::new(vec![
        imds_reply(
            200,
            &AZURE_IMDS_TOKEN.replace("4102444800", &expires.to_string()),
        ),
        imds_reply(503, "private-error"),
        imds_reply(
            200,
            &AZURE_IMDS_TOKEN.replace("managed-token", "rotated-token"),
        ),
    ]);
    let env = env_map(&[("TALON_ORIGIN_CREDENTIALS_SOURCE", "azure-managed-identity")]);
    let resolved = ok(resolve_azure_credentials_with_env(
        &env,
        "",
        None,
        None,
        http.clone(),
        Arc::new(crate::NoopObserver),
    )
    .await);
    let initial = azure_bearer(&resolved).current().unwrap();
    for _ in 0..10 {
        assert!(Arc::ptr_eq(
            &initial,
            &azure_bearer(&resolved).current().unwrap()
        ));
    }
    assert_eq!(http.requests.lock().unwrap().len(), 1);
    tokio::task::yield_now().await;
    tokio::time::advance(Duration::from_secs(31)).await;
    tokio::task::yield_now().await;
    assert_eq!(http.requests.lock().unwrap().len(), 2);
    assert!(Arc::ptr_eq(
        &initial,
        &azure_bearer(&resolved).current().unwrap()
    ));
    tokio::time::advance(Duration::from_secs(31)).await;
    tokio::task::yield_now().await;
    assert_eq!(
        azure_bearer(&resolved).current().unwrap().as_str(),
        "rotated-token"
    );
    assert_eq!(http.requests.lock().unwrap().len(), 3);
}

const AWS_STS_OK: &str = r#"<AssumeRoleWithWebIdentityResponse>
      <AssumeRoleWithWebIdentityResult><Credentials>
        <AccessKeyId>ASIAEXAMPLE</AccessKeyId>
        <SecretAccessKey>temp-secret</SecretAccessKey>
        <SessionToken>temp-token</SessionToken>
        <Expiration>2026-08-10T13:00:00Z</Expiration>
      </Credentials></AssumeRoleWithWebIdentityResult>
    </AssumeRoleWithWebIdentityResponse>"#;

#[tokio::test]
async fn aws_web_identity_exchanges_and_parses() {
    let temp = tempfile::TempDir::new().unwrap();
    let http = MockHttp::new(200, AWS_STS_OK);
    let env = env_map(&[
        ("AWS_ROLE_ARN", "arn:aws:iam::1:role/talon"),
        ("AWS_WEB_IDENTITY_TOKEN_FILE", &token_file(&temp, "jwt-abc")),
        ("AWS_REGION", "us-west-2"),
        ("AWS_STS_REGIONAL_ENDPOINTS", "regional"),
    ]);
    let fetcher = AwsWebIdentity::from_env(&env, http.clone() as Arc<dyn HttpClient>).unwrap();
    let (creds, expires) = ok(fetcher.fetch().await);
    assert_eq!(creds.access_key_id, "ASIAEXAMPLE");
    assert_eq!(creds.secret_access_key, "temp-secret");
    assert_eq!(creds.session_token.as_deref(), Some("temp-token"));
    assert_eq!(expires, parse_iso8601_utc("2026-08-10T13:00:00Z"));
    let request = http.request();
    assert_eq!(request.url, "https://sts.us-west-2.amazonaws.com");
    let body = String::from_utf8(request.body.to_vec()).unwrap();
    assert!(body.contains("Action=AssumeRoleWithWebIdentity"));
    assert!(body.contains("WebIdentityToken=jwt-abc"));
    assert!(body.contains("RoleArn=arn%3Aaws%3Aiam%3A%3A1%3Arole%2Ftalon"));
}

#[tokio::test]
async fn aws_invalid_calendar_expiry_keeps_credentials_with_unknown_expiry() {
    let temp = tempfile::TempDir::new().unwrap();
    let http = MockHttp::new(
        200,
        &AWS_STS_OK.replace("2026-08-10T13:00:00Z", "2026-02-30T13:00:00Z"),
    );
    let env = env_map(&[
        ("AWS_ROLE_ARN", "arn:aws:iam::1:role/talon"),
        (
            "AWS_WEB_IDENTITY_TOKEN_FILE",
            &token_file(&temp, "fixture-token"),
        ),
    ]);
    let fetcher = AwsWebIdentity::from_env(&env, http).unwrap();
    let (credentials, expiry) = ok(fetcher.fetch().await);
    assert_eq!(credentials.access_key_id, "ASIAEXAMPLE");
    assert!(expiry.is_none());
}

#[tokio::test]
async fn aws_errors_expose_the_code_but_never_the_token() {
    let temp = tempfile::TempDir::new().unwrap();
    let http = MockHttp::new(
        403,
        "<ErrorResponse><Error><Code>ExpiredTokenException</Code>\
             <Message>Token expired: jwt-abc</Message></Error></ErrorResponse>",
    );
    let env = env_map(&[
        ("AWS_ROLE_ARN", "arn:aws:iam::1:role/talon"),
        ("AWS_WEB_IDENTITY_TOKEN_FILE", &token_file(&temp, "jwt-abc")),
    ]);
    let fetcher = AwsWebIdentity::from_env(&env, http as Arc<dyn HttpClient>).unwrap();
    let error = err(fetcher.fetch().await);
    assert!(error.contains("ExpiredTokenException"));
    assert!(error.contains("403"));
    assert!(!error.contains("jwt-abc"));
}

#[tokio::test]
async fn aliyun_oidc_exchanges_and_parses() {
    let temp = tempfile::TempDir::new().unwrap();
    let http = MockHttp::new(
        200,
        r#"{"RequestId":"r","Credentials":{"AccessKeyId":"STS.ali","AccessKeySecret":"ali-secret","SecurityToken":"ali-token","Expiration":"2026-08-10T13:00:00Z"}}"#,
    );
    let env = env_map(&[
        ("ALIBABA_CLOUD_ROLE_ARN", "acs:ram::1:role/talon"),
        (
            "ALIBABA_CLOUD_OIDC_PROVIDER_ARN",
            "acs:ram::1:oidc-provider/ack",
        ),
        (
            "ALIBABA_CLOUD_OIDC_TOKEN_FILE",
            &token_file(&temp, "oidc-jwt"),
        ),
    ]);
    let fetcher = AliyunOidc::from_env(&env, http.clone() as Arc<dyn HttpClient>).unwrap();
    let (creds, expires) = ok(fetcher.fetch().await);
    assert_eq!(creds.access_key_id, "STS.ali");
    assert_eq!(creds.session_token.as_deref(), Some("ali-token"));
    assert!(expires.is_some());
    let request = http.request();
    assert_eq!(request.url, "https://sts.aliyuncs.com");
    let body = String::from_utf8(request.body.to_vec()).unwrap();
    assert!(body.contains("Action=AssumeRoleWithOIDC"));
    assert!(body.contains("OIDCToken=oidc-jwt"));
    assert!(body.contains("Timestamp="));
}

#[tokio::test]
async fn tencent_oidc_exchanges_and_surfaces_in_band_errors() {
    let temp = tempfile::TempDir::new().unwrap();
    let success = MockHttp::new(
        200,
        r#"{"Response":{"Credentials":{"TmpSecretId":"tc-id","TmpSecretKey":"tc-key","Token":"tc-token"},"ExpiredTime":1786500000,"RequestId":"r"}}"#,
    );
    let env_pairs = [
        ("TKE_ROLE_ARN", "qcs::cam::uin/1:roleName/talon".to_string()),
        ("TKE_PROVIDER_ID", "oidc-provider".to_string()),
        ("TKE_WEB_IDENTITY_TOKEN_FILE", token_file(&temp, "tke-jwt")),
        ("TKE_REGION", "ap-shanghai".to_string()),
    ];
    let pairs: Vec<(&str, &str)> = env_pairs
        .iter()
        .map(|(name, value)| (*name, value.as_str()))
        .collect();
    let env = env_map(&pairs);
    let fetcher = TencentOidc::from_env(&env, success.clone() as Arc<dyn HttpClient>).unwrap();
    let (creds, expires) = ok(fetcher.fetch().await);
    assert_eq!(creds.access_key_id, "tc-id");
    assert_eq!(creds.session_token.as_deref(), Some("tc-token"));
    assert_eq!(
        expires,
        Some(UNIX_EPOCH + Duration::from_secs(1_786_500_000))
    );
    let request = success.request();
    assert_eq!(
        request.header("x-tc-action"),
        Some("AssumeRoleWithWebIdentity")
    );
    assert_eq!(request.header("authorization"), Some("SKIP"));
    assert_eq!(request.header("x-tc-region"), Some("ap-shanghai"));

    // Tencent reports failures inside a 200 body.
    let failed = MockHttp::new(
        200,
        r#"{"Response":{"Error":{"Code":"InvalidParameter.Token","Message":"bad tke-jwt"},"RequestId":"r"}}"#,
    );
    let fetcher = TencentOidc::from_env(&env, failed as Arc<dyn HttpClient>).unwrap();
    let error = err(fetcher.fetch().await);
    assert!(error.contains("InvalidParameter.Token"));
    assert!(!error.contains("tke-jwt"));
}

#[tokio::test]
async fn huawei_agency_reads_the_metadata_credential() {
    let http = MockHttp::new(
        200,
        r#"{"credential":{"access":"hw-ak","secret":"hw-sk","securitytoken":"hw-token","expires_at":"2026-08-10T13:00:00.531000Z"}}"#,
    );
    let env = env_map(&[]);
    let fetcher = HuaweiAgency::from_env(&env, http.clone() as Arc<dyn HttpClient>);
    let (creds, expires) = ok(fetcher.fetch().await);
    assert_eq!(creds.access_key_id, "hw-ak");
    assert_eq!(creds.session_token.as_deref(), Some("hw-token"));
    assert!(expires.is_some());
    assert_eq!(
        http.request().url,
        "http://169.254.169.254/openstack/latest/securitykey"
    );
}

#[tokio::test]
async fn gcp_metadata_token_sets_the_flavor_header() {
    let http = MockHttp::new(
        200,
        r#"{"access_token":"ya29.token","expires_in":3599,"token_type":"Bearer"}"#,
    );
    let env = env_map(&[]);
    let fetcher = GcpMetadataToken::from_env(&env, http.clone() as Arc<dyn HttpClient>);
    let (token, expires) = ok(fetcher.fetch().await);
    assert_eq!(token, "ya29.token");
    assert!(expires.unwrap() > SystemTime::now() + Duration::from_secs(3000));
    let request = http.request();
    assert_eq!(request.header("metadata-flavor"), Some("Google"));
    assert!(request.url.contains("metadata.google.internal"));
}

#[tokio::test]
async fn azure_workload_identity_exchanges_the_federated_token() {
    let temp = tempfile::TempDir::new().unwrap();
    let http = MockHttp::new(
        200,
        r#"{"token_type":"Bearer","expires_in":3600,"access_token":"aad-token"}"#,
    );
    let env = env_map(&[
        ("AZURE_CLIENT_ID", "client-1"),
        ("AZURE_TENANT_ID", "tenant-1"),
        ("AZURE_FEDERATED_TOKEN_FILE", &token_file(&temp, "fed-jwt")),
    ]);
    let fetcher =
        AzureWorkloadIdentity::from_env(&env, http.clone() as Arc<dyn HttpClient>).unwrap();
    let (token, expires) = ok(fetcher.fetch().await);
    assert_eq!(token, "aad-token");
    assert!(expires.is_some());
    let request = http.request();
    assert_eq!(
        request.url,
        "https://login.microsoftonline.com/tenant-1/oauth2/v2.0/token"
    );
    let body = String::from_utf8(request.body.to_vec()).unwrap();
    assert!(body.contains("client_assertion=fed-jwt"));
    assert!(body.contains("scope=https%3A%2F%2Fstorage.azure.com%2F.default"));

    let failed = MockHttp::new(
        401,
        r#"{"error":"invalid_client","error_description":"AADSTS700016 fed-jwt"}"#,
    );
    let fetcher = AzureWorkloadIdentity::from_env(&env, failed as Arc<dyn HttpClient>).unwrap();
    let error = err(fetcher.fetch().await);
    assert!(error.contains("invalid_client"));
    assert!(!error.contains("fed-jwt"));
}

#[tokio::test]
async fn broker_selector_fetches_instead_of_using_static_credentials() {
    let http = MockHttp::new(
        200,
        r#"{"success":true,"credentials":{"tempAk":"BROKERAK","tempSk":"secret","sessionToken":"token","expiredAt":"2099-01-01T00:00:00Z"}}"#,
    );
    let env = env_map(&[
        (
            "TALON_CREDENTIAL_BROKER_URL",
            "https://broker.example/credentials",
        ),
        (
            "TALON_CREDENTIAL_BROKER_REQUEST",
            r#"{"csp":"aws","region":"us-east-1","roleArn":"arn:aws:iam::123456789012:role/example"}"#,
        ),
    ]);
    let resolved = ok(resolve_s3_credentials_with_env(
        &env,
        Some(S3Credentials {
            access_key_id: "STATIC".into(),
            secret_access_key: "static-secret".into(),
            session_token: None,
        }),
        Some("broker"),
        http.clone(),
        Arc::new(crate::credentials::NoopObserver),
    )
    .await);
    assert_eq!(resolved.provider.current().access_key_id, "BROKERAK");
    assert_eq!(http.request().method, Method::Post);
}

#[tokio::test]
async fn aksk_mode_uses_keys_without_an_identity_exchange() {
    let http = MockHttp::new(500, "must not be contacted");
    let resolved = ok(resolve_s3_credentials_with_env(
        &|_| None,
        Some(S3Credentials {
            access_key_id: "AKSK".into(),
            secret_access_key: "secret".into(),
            session_token: None,
        }),
        Some("aksk"),
        http.clone(),
        Arc::new(crate::NoopObserver),
    )
    .await);
    assert_eq!(resolved.source, "aksk");
    assert_eq!(resolved.provider.current().access_key_id, "AKSK");
    assert!(http.requests.lock().unwrap().is_empty());
}

#[tokio::test]
async fn azure_modes_keep_account_keys_and_broker_sas_distinct() {
    let http = MockHttp::new(
        200,
        r#"{"success":true,"credentials":{"tempAk":"account","tempSk":"unused","sessionToken":"sv=2026&sig=broker","expiredAt":"2099-01-01T00:00:00Z"}}"#,
    );
    let env = env_map(&[
        (
            "TALON_CREDENTIAL_BROKER_URL",
            "https://broker.example/v1/credentials/assume-role",
        ),
        (
            "TALON_CREDENTIAL_BROKER_REQUEST",
            r#"{"csp":"azure","region":"westus3","bucket":"container","azureClientId":"client","azureTenantId":"tenant","azureAccountName":"account"}"#,
        ),
        ("AZURE_FEDERATED_TOKEN_FILE", "/must-not-read"),
    ]);
    let resolved = ok(resolve_azure_credentials_with_env(
        &env,
        "account",
        Some("c2VjcmV0".into()),
        Some("aksk"),
        http.clone(),
        Arc::new(crate::NoopObserver),
    )
    .await);
    assert_eq!(resolved.source, "aksk");
    assert!(
        matches!(resolved.provider, crate::AzureCredentials::SharedKey(key) if key == "c2VjcmV0")
    );
    assert!(http.requests.lock().unwrap().is_empty());

    let resolved = ok(resolve_azure_credentials_with_env(
        &env,
        "account",
        Some("ignored-key".into()),
        Some("broker"),
        http.clone(),
        Arc::new(crate::NoopObserver),
    )
    .await);
    assert_eq!(resolved.source, "broker");
    let crate::AzureCredentials::BrokerSas(provider) = resolved.provider else {
        panic!("expected Broker SAS")
    };
    assert!(provider.current().expose_secret().contains("sig=broker"));
    let requests = http.requests.lock().unwrap();
    assert_eq!(requests.len(), 1);
    assert_eq!(requests[0].method, Method::Post);
}

#[test]
fn credential_modes_share_default_and_explicit_precedence() {
    for has_keys in [false, true] {
        assert_eq!(
            ok(CredentialMode::select(Some("aksk"), has_keys)),
            CredentialMode::AkSk
        );
        assert_eq!(
            ok(CredentialMode::select(Some("iam"), has_keys)),
            CredentialMode::Iam
        );
        assert_eq!(
            ok(CredentialMode::select(Some("broker"), has_keys)),
            CredentialMode::Broker
        );
        assert_eq!(
            ok(CredentialMode::select(None, has_keys)),
            if has_keys {
                CredentialMode::AkSk
            } else {
                CredentialMode::Iam
            }
        );
    }
    assert!(CredentialMode::select(Some("bearer"), false).is_err());
    assert!(CredentialMode::select(Some("sas"), false).is_err());
}

#[test]
fn s3_auto_selects_provider_at_boundary_in_contract_order() {
    let contracts = [
        ("AWS_ROLE_ARN", "aws-role"),
        ("AWS_WEB_IDENTITY_TOKEN_FILE", "/aws-token"),
        ("ALIBABA_CLOUD_ROLE_ARN", "ali-role"),
        ("ALIBABA_CLOUD_OIDC_PROVIDER_ARN", "ali-provider"),
        ("ALIBABA_CLOUD_OIDC_TOKEN_FILE", "/ali-token"),
        ("TKE_ROLE_ARN", "tencent-role"),
        ("TKE_PROVIDER_ID", "tencent-provider"),
        ("TKE_WEB_IDENTITY_TOKEN_FILE", "/tencent-token"),
    ];
    // Remove every individual required field, not only the first one:
    // incomplete higher-priority contracts must fall through as a whole.
    let cases = [
        (vec![], "aws-web-identity"),
        (vec![0], "aliyun-oidc"),
        (vec![1], "aliyun-oidc"),
        (vec![0, 2], "tencent-oidc"),
        (vec![0, 3], "tencent-oidc"),
        (vec![0, 4], "tencent-oidc"),
        (vec![0, 2, 5], "iam"),
        (vec![0, 2, 6], "iam"),
        (vec![0, 2, 7], "iam"),
        ((0..contracts.len()).collect(), "iam"),
    ];
    for (missing, expected) in cases {
        let env = |name: &str| {
            contracts
                .iter()
                .enumerate()
                .find(|(index, (key, _))| !missing.contains(index) && *key == name)
                .map(|(_, (_, value))| (*value).to_owned())
        };
        for source in [None, Some("auto")] {
            let selected = select_s3(None, source.into(), &env).unwrap();
            let SelectedCredentials::Iam(provider) = selected else {
                panic!("expected IAM provider")
            };
            assert_eq!(provider.name(), expected, "missing fields {missing:?}");
        }
        // Explicit IAM always chooses the SDK, even with all webhook contracts.
        let options = CredentialOptions {
            source: Some("iam".into()),
            s3_region: Some("us-west-2".into()),
            ..Default::default()
        };
        assert!(
            matches!(select_s3(None, options, &env).unwrap(), SelectedCredentials::Iam(S3Iam::Default { region: Some(region), .. }) if region == "us-west-2")
        );
    }
}

#[tokio::test]
async fn resolution_prefers_static_then_detects_workload_identity() {
    let temp = tempfile::TempDir::new().unwrap();
    let http = MockHttp::new(200, AWS_STS_OK);
    let aws_env_token = token_file(&temp, "jwt");
    let env = env_map(&[
        ("AWS_ROLE_ARN", "arn:aws:iam::1:role/talon"),
        ("AWS_WEB_IDENTITY_TOKEN_FILE", &aws_env_token),
    ]);

    // Static credentials win even with IRSA env present.
    let resolved = ok(resolve_s3_credentials_with_env(
        &env,
        Some(S3Credentials {
            access_key_id: "AKIDSTATIC".into(),
            secret_access_key: "s".into(),
            session_token: None,
        }),
        None,
        http.clone() as Arc<dyn HttpClient>,
        Arc::new(crate::credentials::NoopObserver),
    )
    .await);
    assert_eq!(resolved.source, "aksk");
    assert_eq!(resolved.provider.current().access_key_id, "AKIDSTATIC");
    assert!(http.requests.lock().unwrap().is_empty());

    // Without static material the IRSA contract is detected and used.
    let resolved = ok(resolve_s3_credentials_with_env(
        &env,
        None,
        None,
        http.clone() as Arc<dyn HttpClient>,
        Arc::new(crate::credentials::NoopObserver),
    )
    .await);
    assert_eq!(resolved.source, "aws-web-identity");
    assert_eq!(resolved.provider.current().access_key_id, "ASIAEXAMPLE");

    // Nothing configured is a startup error naming the options.
    let empty = env_map(&[]);
    let error = err(resolve_s3_credentials_with_env(
        &empty,
        None,
        None,
        http.clone() as Arc<dyn HttpClient>,
        Arc::new(crate::credentials::NoopObserver),
    )
    .await);
    assert!(error.contains("workload identity"));

    // Unknown selectors are rejected loudly.
    let error = err(resolve_s3_credentials_with_env(
        &empty,
        None,
        Some("magic"),
        http as Arc<dyn HttpClient>,
        Arc::new(crate::credentials::NoopObserver),
    )
    .await);
    assert!(error.contains("magic"));
}

#[tokio::test]
async fn gcs_resolution_distinguishes_keys_from_iam_tokens() {
    let http = MockHttp::new(200, r#"{"access_token":"ya29","expires_in":600}"#);
    let env = env_map(&[]);
    let resolved = ok(resolve_gcs_credentials_with_env(
        &env,
        Some(crate::GcsHmacCredentials {
            access_key_id: "hmac-id".into(),
            secret_access_key: "hmac-secret".into(),
        }),
        Some("aksk"),
        http.clone(),
        Arc::new(crate::NoopObserver),
    )
    .await);
    assert_eq!(resolved.source, "aksk");
    let crate::GcsCredentials::Hmac(keys) = resolved.provider else {
        panic!("expected HMAC keys")
    };
    assert_eq!(keys.access_key_id, "hmac-id");
    assert!(http.requests.lock().unwrap().is_empty());
    let resolved = ok(resolve_gcs_credentials_with_env(
        &env,
        None,
        Some("gcp-metadata"),
        http,
        Arc::new(crate::NoopObserver),
    )
    .await);
    let crate::GcsCredentials::Bearer(provider) = resolved.provider else {
        panic!("expected IAM bearer")
    };
    assert_eq!(provider.current().unwrap().as_str(), "ya29");
}
