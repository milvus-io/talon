use super::*;
use crate::s3::reads::requested_range;

#[tokio::test]
async fn serves_cached_full_and_exact_range_reads() {
    let origin = MockOrigin::new();
    let full = adapter(
        MockCache {
            response: Ok(vec![Bytes::from_static(b"abc"), Bytes::from_static(b"def")]),
        },
        Arc::clone(&origin),
    )
    .handle(request(axum::http::Method::GET, "/bucket/key"), context())
    .await;
    assert_eq!(full.response.status(), StatusCode::OK);
    assert_eq!(
        to_bytes(full.response.into_body(), 16).await.unwrap(),
        "abcdef"
    );

    let mut range_request = request(axum::http::Method::GET, "/bucket/key");
    range_request
        .headers_mut()
        .insert(header::RANGE, HeaderValue::from_static("bytes=1-3"));
    let range = adapter(
        MockCache {
            response: Ok(vec![Bytes::from_static(b"bcd")]),
        },
        origin,
    )
    .handle(range_request, context())
    .await;
    assert_eq!(range.response.status(), StatusCode::PARTIAL_CONTENT);
    assert_eq!(
        range.response.headers()[header::CONTENT_RANGE],
        "bytes 1-3/6"
    );
    assert_eq!(
        to_bytes(range.response.into_body(), 16).await.unwrap(),
        "bcd"
    );
}

#[tokio::test]
async fn unavailable_cache_falls_back_to_conditional_origin() {
    let response = adapter(
        MockCache {
            response: Err(CacheReadError::Unavailable("worker down".into())),
        },
        MockOrigin::new(),
    )
    .handle(request(axum::http::Method::GET, "/bucket/key"), context())
    .await;
    assert_eq!(response.response.status(), StatusCode::OK);
    assert_eq!(response.outcome, GatewayOutcome::Fallback);
    assert_eq!(
        to_bytes(response.response.into_body(), 16).await.unwrap(),
        "abcdef"
    );
}

#[tokio::test]
async fn timeout_falls_back_but_protocol_failure_is_terminal() {
    let timeout = adapter(
        MockCache {
            response: Err(CacheReadError::Timeout("slow worker".into())),
        },
        MockOrigin::new(),
    )
    .handle(request(axum::http::Method::GET, "/bucket/key"), context())
    .await;
    assert_eq!(timeout.response.status(), StatusCode::OK);
    assert_eq!(timeout.outcome, GatewayOutcome::Fallback);

    let protocol = adapter(
        MockCache {
            response: Err(CacheReadError::Protocol("bad frame".into())),
        },
        MockOrigin::new(),
    )
    .handle(request(axum::http::Method::GET, "/bucket/key"), context())
    .await;
    assert_eq!(
        protocol.response.status(),
        StatusCode::INTERNAL_SERVER_ERROR
    );
    assert_eq!(protocol.outcome, GatewayOutcome::Failed);
}

#[tokio::test]
async fn cache_stream_respects_backpressure_and_cancellation() {
    let cache = DemandCache::new();
    let response = S3Adapter::new(
        S3AdapterConfig::path_style("localhost"),
        Arc::clone(&cache) as Arc<dyn S3Cache>,
        MockOrigin::new(),
    )
    .unwrap()
    .handle(request(axum::http::Method::GET, "/bucket/key"), context())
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
async fn origin_outage_returns_a_sanitized_s3_error() {
    let response = S3Adapter::new(
        S3AdapterConfig::path_style("localhost"),
        Arc::new(MockCache {
            response: Ok(Vec::new()),
        }),
        Arc::new(UnavailableOrigin),
    )
    .unwrap()
    .handle(request(axum::http::Method::GET, "/bucket/key"), context())
    .await;

    assert_eq!(response.response.status(), StatusCode::SERVICE_UNAVAILABLE);
    let body = to_bytes(response.response.into_body(), 4096).await.unwrap();
    assert!(!body.windows(6).any(|window| window == b"secret"));
    assert!(!body.windows(10).any(|window| window == b"credential"));
}

#[tokio::test]
async fn forwards_bounded_list_v2_parameters() {
    let origin = MockOrigin::new();
    let response = adapter(
        MockCache {
            response: Ok(Vec::new()),
        },
        Arc::clone(&origin),
    )
    .handle(
        request(
            axum::http::Method::GET,
            "/bucket?list-type=2&prefix=a%2Fb&delimiter=%2F&continuation-token=next&max-keys=7",
        ),
        context(),
    )
    .await;
    assert_eq!(response.response.status(), StatusCode::OK);
    assert_eq!(
        origin.lists.lock().unwrap().as_slice(),
        &[(
            "bucket".into(),
            "a/b".into(),
            Some("/".into()),
            Some("next".into()),
            7,
            None,
        )]
    );
}

#[tokio::test]
async fn forwards_the_requested_list_v2_owner_option() {
    let origin = MockOrigin::new();
    let adapter = adapter(
        MockCache {
            response: Ok(Vec::new()),
        },
        Arc::clone(&origin),
    );
    // The first query is what minio-go sends for a default listing.
    for (query, fetch_owner) in [
        (
            "delimiter=&encoding-type=url&fetch-owner=true&list-type=2&prefix=a%2Fb",
            Some(true),
        ),
        ("list-type=2&fetch-owner=false", Some(false)),
        ("list-type=2", None),
    ] {
        let response = adapter
            .handle(
                request(axum::http::Method::GET, &format!("/bucket?{query}")),
                context(),
            )
            .await;
        assert_eq!(response.response.status(), StatusCode::OK, "{query}");
        let list = origin.lists.lock().unwrap().pop().unwrap();
        assert_eq!(list.5, fetch_owner, "{query}");
    }
}

#[tokio::test]
async fn rejects_multi_range_with_s3_xml_error() {
    let mut multi = request(axum::http::Method::GET, "/bucket/key");
    multi
        .headers_mut()
        .insert(header::RANGE, HeaderValue::from_static("bytes=0-1,4-5"));
    let response = adapter(
        MockCache {
            response: Ok(Vec::new()),
        },
        MockOrigin::new(),
    )
    .handle(multi, context())
    .await;
    assert_eq!(
        response.response.status(),
        StatusCode::RANGE_NOT_SATISFIABLE
    );
    let body = to_bytes(response.response.into_body(), 4096).await.unwrap();
    assert!(body
        .windows(b"<Code>InvalidRange</Code>".len())
        .any(|window| window == b"<Code>InvalidRange</Code>"));
}

#[test]
fn s3_range_uses_only_the_standard_header() {
    let mut headers = HeaderMap::new();
    headers.insert("x-ms-range", HeaderValue::from_static("bytes=0-1"));
    assert_eq!(requested_range(&headers, 10).unwrap(), None);
    headers.insert(header::RANGE, HeaderValue::from_static("bytes=2-15"));
    assert_eq!(requested_range(&headers, 10).unwrap(), Some((2, 9)));

    headers.insert(
        header::RANGE,
        HeaderValue::from_bytes(b"bytes=\xff").unwrap(),
    );
    let error = requested_range(&headers, 10).unwrap_err();
    assert_eq!(error.status, StatusCode::BAD_REQUEST);
    assert_eq!(error.code, "InvalidArgument");
}
