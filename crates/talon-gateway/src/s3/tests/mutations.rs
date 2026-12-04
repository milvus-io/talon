use super::*;

#[test]
fn multipart_registry_is_bounded_expires_and_fails_closed() {
    let registry = MultipartRegistry::new(1, Duration::from_secs(5));
    let now = Instant::now();
    let object = ObjectId::new(Backend::S3, "bucket", "key");
    let principal = AuthenticatedPrincipal::new("user", "account");
    assert!(registry.reserve(now));
    assert!(!registry.reserve(now));
    assert!(registry.publish(
        "upload".into(),
        MultipartBinding {
            object: object.clone(),
            principal: principal.clone(),
            decision: EffectiveDecision::DEFAULT,
            touched: now,
        }
    ));
    assert!(!registry.authorize(
        "upload",
        &ObjectId::new(Backend::S3, "bucket", "other"),
        &principal,
        EffectiveDecision::DEFAULT,
        now,
    ));
    assert!(!registry.authorize(
        "upload",
        &object,
        &AuthenticatedPrincipal::new("other", "account"),
        EffectiveDecision::DEFAULT,
        now,
    ));
    assert!(!registry.authorize(
        "upload",
        &object,
        &principal,
        EffectiveDecision::ORIGIN_ONLY,
        now,
    ));
    assert!(!registry.authorize(
        "upload",
        &object,
        &principal,
        EffectiveDecision::DEFAULT,
        now + Duration::from_secs(6),
    ));
    assert!(registry.reserve(now + Duration::from_secs(6)));
}
#[test]
fn copy_access_requires_source_read_and_destination_write() {
    let mut copy = request(axum::http::Method::PUT, "/destination/copied");
    copy.headers_mut().insert(
        "x-amz-copy-source",
        HeaderValue::from_static("/source/original"),
    );
    let access = adapter(
        MockCache {
            response: Ok(Vec::new()),
        },
        MockOrigin::new(),
    )
    .classify_access(&copy)
    .unwrap();
    assert_eq!(access.operation, GatewayOperation::Write);
    assert_eq!(access.additional.len(), 1);
    assert_eq!(access.additional[0].operation, GatewayOperation::Read);
    assert_eq!(
        access.additional[0].target,
        GatewayTarget::Object(ObjectId::new(Backend::S3, "source", "original"))
    );

    let mut part_copy = request(
        axum::http::Method::PUT,
        "/destination/copied?partNumber=1&uploadId=opaque",
    );
    part_copy.headers_mut().insert(
        "x-amz-copy-source",
        HeaderValue::from_static("/source/original"),
    );
    let access = adapter(
        MockCache {
            response: Ok(Vec::new()),
        },
        MockOrigin::new(),
    )
    .classify_access(&part_copy)
    .unwrap();
    assert_eq!(access.operation, GatewayOperation::Write);
    assert_eq!(access.additional.len(), 1);
    assert_eq!(access.additional[0].operation, GatewayOperation::Read);
}

#[tokio::test]
async fn verified_put_rejects_tampering_before_origin_dispatch() {
    let cache = Arc::new(MutationCache {
        invalidations: AtomicUsize::new(0),
    });
    let origin = MutationOrigin::new(Ok(HttpResponse {
        status: 200,
        headers: Vec::new(),
        body: Bytes::new(),
    }));
    let request = Request::builder()
        .method("PUT")
        .uri("/bucket/key")
        .header(header::HOST, "localhost")
        .header(header::CONTENT_LENGTH, "3")
        .header(
            "x-amz-content-sha256",
            "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
        )
        .body(Body::from("abc"))
        .unwrap();
    let response = mutation_adapter(Arc::clone(&cache), Arc::clone(&origin))
        .handle(request, context())
        .await;
    assert_eq!(response.response.status(), StatusCode::BAD_REQUEST);
    assert_eq!(origin.calls.load(Ordering::SeqCst), 0);
    assert_eq!(cache.invalidations.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn unsigned_put_streams_sanitized_headers_and_invalidates_after_commit() {
    let cache = Arc::new(MutationCache {
        invalidations: AtomicUsize::new(0),
    });
    let origin = MutationOrigin::new(Ok(HttpResponse {
        status: 200,
        headers: vec![("etag".into(), "\"v2\"".into())],
        body: Bytes::new(),
    }));
    let request = Request::builder()
        .method("PUT")
        .uri("/bucket/key")
        .header(header::HOST, "localhost")
        .header(header::CONTENT_LENGTH, "3")
        .header("authorization", "incoming-secret")
        .header("x-amz-date", "incoming-date")
        .header("x-amz-security-token", "incoming-token")
        .header("x-amz-content-sha256", "UNSIGNED-PAYLOAD")
        .header("x-amz-meta-owner", "team-a")
        .body(Body::from("abc"))
        .unwrap();
    let response = mutation_adapter(Arc::clone(&cache), Arc::clone(&origin))
        .handle(request, context())
        .await;
    assert_eq!(response.response.status(), StatusCode::OK);
    assert_eq!(origin.body.lock().unwrap().as_slice(), b"abc");
    assert_eq!(
        origin.headers.lock().unwrap().as_slice(),
        &[("x-amz-meta-owner".into(), "team-a".into())]
    );
    assert_eq!(cache.invalidations.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn streaming_trailer_put_decodes_framing_before_the_origin() {
    let cache = Arc::new(MutationCache {
        invalidations: AtomicUsize::new(0),
    });
    let origin = MutationOrigin::new(Ok(HttpResponse {
        status: 200,
        headers: vec![("etag".into(), "\"v1\"".into())],
        body: Bytes::new(),
    }));
    // Two aws-chunked frames wrapping "hello world", with a real sha256
    // trailer checksum, exactly as an AWS SDK sends by default.
    let wire = concat!(
        "6\r\nhello \r\n",
        "5\r\nworld\r\n",
        "0\r\n",
        "x-amz-checksum-sha256:uU0nuZNNPgilLlLX2n2r+sSE7+N6U4DukIj3rOLvzek=\r\n\r\n",
    );
    let request = Request::builder()
        .method("PUT")
        .uri("/bucket/key")
        .header(header::HOST, "localhost")
        .header("x-amz-content-sha256", "STREAMING-UNSIGNED-PAYLOAD-TRAILER")
        .header("x-amz-decoded-content-length", "11")
        .header("content-encoding", "aws-chunked")
        .header("x-amz-trailer", "x-amz-checksum-sha256")
        .header("x-amz-meta-owner", "team-a")
        .body(Body::from(wire))
        .unwrap();
    let response = mutation_adapter(Arc::clone(&cache), Arc::clone(&origin))
        .handle(request, context())
        .await;
    assert_eq!(response.response.status(), StatusCode::OK);
    assert_eq!(
        origin.body.lock().unwrap().as_slice(),
        b"hello world",
        "the origin must receive the decoded payload, not the framing"
    );
    let forwarded = origin.headers.lock().unwrap().clone();
    assert!(
        !forwarded
            .iter()
            .any(|(name, _)| name.eq_ignore_ascii_case("content-encoding")),
        "the aws-chunked content-encoding must not reach the origin: {forwarded:?}"
    );
    assert!(forwarded
        .iter()
        .any(|(name, value)| name == "x-amz-meta-owner" && value == "team-a"));
    assert_eq!(cache.invalidations.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn streaming_trailer_put_without_decoded_length_is_refused() {
    let cache = Arc::new(MutationCache {
        invalidations: AtomicUsize::new(0),
    });
    let origin = MutationOrigin::new(Ok(HttpResponse {
        status: 200,
        headers: Vec::new(),
        body: Bytes::new(),
    }));
    let request = Request::builder()
        .method("PUT")
        .uri("/bucket/key")
        .header(header::HOST, "localhost")
        .header("x-amz-content-sha256", "STREAMING-UNSIGNED-PAYLOAD-TRAILER")
        .body(Body::from("6\r\nhello \r\n0\r\n\r\n"))
        .unwrap();
    let response = mutation_adapter(Arc::clone(&cache), Arc::clone(&origin))
        .handle(request, context())
        .await;
    assert_eq!(response.response.status(), StatusCode::BAD_REQUEST);
    assert_eq!(origin.calls.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn streaming_trailer_put_with_a_wrong_checksum_never_reaches_the_origin() {
    let cache = Arc::new(MutationCache {
        invalidations: AtomicUsize::new(0),
    });
    let origin = MutationOrigin::new(Ok(HttpResponse {
        status: 200,
        headers: Vec::new(),
        body: Bytes::new(),
    }));
    // Correct framing and length, but the trailer checksum is wrong.
    let request = Request::builder()
        .method("PUT")
        .uri("/bucket/key")
        .header(header::HOST, "localhost")
        .header("x-amz-content-sha256", "STREAMING-UNSIGNED-PAYLOAD-TRAILER")
        .header("x-amz-decoded-content-length", "11")
        .header("x-amz-trailer", "x-amz-checksum-sha256")
        .body(Body::from(
            "b\r\nhello world\r\n0\r\nx-amz-checksum-sha256:AAAA\r\n\r\n",
        ))
        .unwrap();
    let response = mutation_adapter(Arc::clone(&cache), Arc::clone(&origin))
        .handle(request, context())
        .await;
    assert_eq!(response.response.status(), StatusCode::BAD_REQUEST);
    assert_eq!(
        origin.calls.load(Ordering::SeqCst),
        0,
        "a corrupt payload must be rejected before the origin, not stored"
    );
    assert_eq!(cache.invalidations.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn streaming_trailer_put_with_an_unsupported_algorithm_is_refused() {
    let cache = Arc::new(MutationCache {
        invalidations: AtomicUsize::new(0),
    });
    let origin = MutationOrigin::new(Ok(HttpResponse {
        status: 200,
        headers: Vec::new(),
        body: Bytes::new(),
    }));
    let request = Request::builder()
        .method("PUT")
        .uri("/bucket/key")
        .header(header::HOST, "localhost")
        .header("x-amz-content-sha256", "STREAMING-UNSIGNED-PAYLOAD-TRAILER")
        .header("x-amz-decoded-content-length", "11")
        .header("x-amz-trailer", "x-amz-checksum-md5")
        .body(Body::from("b\r\nhello world\r\n0\r\n\r\n"))
        .unwrap();
    let response = mutation_adapter(Arc::clone(&cache), Arc::clone(&origin))
        .handle(request, context())
        .await;
    assert_eq!(response.response.status(), StatusCode::BAD_REQUEST);
    assert_eq!(origin.calls.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn failed_or_indeterminate_put_never_invalidates_cache() {
    let cache = Arc::new(MutationCache {
        invalidations: AtomicUsize::new(0),
    });
    let rejected = MutationOrigin::new(Ok(HttpResponse {
        status: 412,
        headers: Vec::new(),
        body: Bytes::new(),
    }));
    let put = || {
        Request::builder()
            .method("PUT")
            .uri("/bucket/key")
            .header(header::HOST, "localhost")
            .header(header::CONTENT_LENGTH, "3")
            .header("x-amz-content-sha256", "UNSIGNED-PAYLOAD")
            .body(Body::from("abc"))
            .unwrap()
    };
    let response = mutation_adapter(Arc::clone(&cache), rejected)
        .handle(put(), context())
        .await;
    assert_eq!(response.response.status(), StatusCode::PRECONDITION_FAILED);
    assert_eq!(cache.invalidations.load(Ordering::SeqCst), 0);

    let unavailable = MutationOrigin::new(Err("response lost".into()));
    let response = mutation_adapter(Arc::clone(&cache), unavailable)
        .handle(put(), context())
        .await;
    assert_eq!(
        response.response.status(),
        StatusCode::INTERNAL_SERVER_ERROR
    );
    assert_eq!(
        response.response.headers()["x-talon-commit-state"],
        "indeterminate"
    );
    assert_eq!(cache.invalidations.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn embedded_copy_error_does_not_invalidate_destination() {
    let cache = Arc::new(MutationCache {
        invalidations: AtomicUsize::new(0),
    });
    let origin = MutationOrigin::new(Ok(HttpResponse {
        status: 200,
        headers: vec![("content-type".into(), "application/xml".into())],
        body: Bytes::from_static(
            b"<Error><Code>InternalError</Code><Message>copy failed</Message></Error>",
        ),
    }));
    let request = Request::builder()
        .method("PUT")
        .uri("/destination/copied")
        .header(header::HOST, "localhost")
        .header("x-amz-copy-source", "/source/original")
        .body(Body::empty())
        .unwrap();
    let response = mutation_adapter(Arc::clone(&cache), origin)
        .handle(request, context())
        .await;
    assert_eq!(response.response.status(), StatusCode::OK);
    assert_eq!(response.outcome, GatewayOutcome::Failed);
    assert_eq!(response.failure, Some(FailureReason::Origin));
    assert_eq!(cache.invalidations.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn multipart_binding_and_completion_are_fail_closed() {
    let cache = Arc::new(MutationCache {
        invalidations: AtomicUsize::new(0),
    });
    let origin = MultipartOrigin::new([
        Ok(HttpResponse {
            status: 200,
            headers: vec![("content-type".into(), "application/xml".into())],
            body: Bytes::from_static(
                b"<InitiateMultipartUploadResult><UploadId>opaque/id</UploadId></InitiateMultipartUploadResult>",
            ),
        }),
        Ok(HttpResponse {
            status: 200,
            headers: vec![("content-type".into(), "application/xml".into())],
            body: Bytes::from_static(
                b"<Error><Code>InternalError</Code><Message>complete failed</Message></Error>",
            ),
        }),
        Ok(HttpResponse {
            status: 200,
            headers: vec![("content-type".into(), "application/xml".into())],
            body: Bytes::from_static(b"<CompleteMultipartUploadResult/>")
        }),
    ]);
    let adapter = S3Adapter::new(
        S3AdapterConfig::path_style("localhost"),
        Arc::clone(&cache) as Arc<dyn S3Cache>,
        Arc::clone(&origin) as Arc<dyn S3Origin>,
    )
    .unwrap();

    let create = adapter
        .handle(
            authenticated_request("POST", "/bucket/key?uploads", Body::empty()),
            context(),
        )
        .await;
    assert_eq!(create.response.status(), StatusCode::OK);
    assert_eq!(origin.calls.lock().unwrap()[0].1, "uploads=");

    let mut wrong_principal =
        authenticated_request("GET", "/bucket/key?uploadId=opaque%2Fid", Body::empty());
    wrong_principal
        .extensions_mut()
        .insert(AuthenticatedPrincipal::new("different-user", "account-a"));
    let rejected = adapter.handle(wrong_principal, context()).await;
    assert_eq!(rejected.response.status(), StatusCode::NOT_FOUND);
    assert_eq!(origin.calls.lock().unwrap().len(), 1);

    let complete_body = "<CompleteMultipartUpload><Part><PartNumber>1</PartNumber><ETag>etag</ETag></Part></CompleteMultipartUpload>";
    let complete = || {
        let mut request = authenticated_request(
            "POST",
            "/bucket/key?uploadId=opaque%2Fid",
            Body::from(complete_body),
        );
        request.headers_mut().insert(
            header::CONTENT_LENGTH,
            HeaderValue::from_str(&complete_body.len().to_string()).unwrap(),
        );
        request.headers_mut().insert(
            "x-amz-content-sha256",
            HeaderValue::from_static("UNSIGNED-PAYLOAD"),
        );
        request
    };
    let embedded_error = adapter.handle(complete(), context()).await;
    assert_eq!(embedded_error.response.status(), StatusCode::OK);
    assert_eq!(embedded_error.outcome, GatewayOutcome::Failed);
    assert_eq!(cache.invalidations.load(Ordering::SeqCst), 0);

    let success = adapter.handle(complete(), context()).await;
    assert_eq!(success.response.status(), StatusCode::OK);
    assert_eq!(success.outcome, GatewayOutcome::Complete);
    assert_eq!(cache.invalidations.load(Ordering::SeqCst), 1);
    assert_eq!(origin.calls.lock().unwrap()[2].0, Method::Post);
    assert_eq!(origin.calls.lock().unwrap()[2].3, complete_body.as_bytes());

    let removed = adapter
        .handle(
            authenticated_request("GET", "/bucket/key?uploadId=opaque%2Fid", Body::empty()),
            context(),
        )
        .await;
    assert_eq!(removed.response.status(), StatusCode::NOT_FOUND);
    assert_eq!(origin.calls.lock().unwrap().len(), 3);
}

#[tokio::test]
async fn streaming_put_is_demand_driven_and_cancellation_drops_the_body() {
    let polls = Arc::new(AtomicUsize::new(0));
    let dropped = Arc::new(AtomicBool::new(false));
    let chunks = VecDeque::from([Bytes::from_static(b"abc"), Bytes::from_static(b"def")]);
    let stream_polls = Arc::clone(&polls);
    let guard = DropSignal(Arc::clone(&dropped));
    let stream = futures::stream::unfold((chunks, guard), move |(mut chunks, guard)| {
        let polls = Arc::clone(&stream_polls);
        async move {
            polls.fetch_add(1, Ordering::SeqCst);
            chunks
                .pop_front()
                .map(|chunk| (Ok::<_, std::io::Error>(chunk), (chunks, guard)))
        }
    });
    let request = Request::builder()
        .method("PUT")
        .uri("/bucket/key")
        .header(header::HOST, "localhost")
        .header(header::CONTENT_LENGTH, "6")
        .header("x-amz-content-sha256", "UNSIGNED-PAYLOAD")
        .body(Body::from_stream(stream))
        .unwrap();
    let adapter = S3Adapter::new(
        S3AdapterConfig::path_style("localhost"),
        Arc::new(MutationCache {
            invalidations: AtomicUsize::new(0),
        }),
        Arc::new(StallingMutationOrigin),
    )
    .unwrap();
    let task = tokio::spawn(async move { adapter.handle(request, context()).await });
    for _ in 0..20 {
        if polls.load(Ordering::SeqCst) > 0 {
            break;
        }
        tokio::task::yield_now().await;
    }
    assert_eq!(polls.load(Ordering::SeqCst), 1);
    task.abort();
    let _ = task.await;
    assert!(dropped.load(Ordering::SeqCst));
}
