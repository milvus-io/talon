use super::*;
use crate::runtime::io::objects::{MAX_LIST_OBJECTS, MAX_LIST_PAGES};

#[derive(Default)]
struct BucketBackend {
    calls: AtomicUsize,
}

#[async_trait]
impl BackendStore for BucketBackend {
    fn validate_bucket(&self, backend: Backend, bucket: &str) -> Result<()> {
        if backend == Backend::S3 && matches!(bucket, "bucket-a" | "bucket-b") {
            Ok(())
        } else {
            Err(Error::Backend("unconfigured bucket".into()))
        }
    }

    fn validate_object(&self, object: &ObjectId) -> Result<()> {
        self.validate_bucket(object.backend, &object.bucket)?;
        if object.object_path == "disallowed-key" {
            return Err(Error::Backend("disallowed object key".into()));
        }
        Ok(())
    }

    async fn fetch_range(&self, object: &ObjectId, offset: u64, len: u64) -> Result<Bytes> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        let body = if object.bucket == "bucket-a" {
            b"aaaaaaaa"
        } else {
            b"bbbbbbbb"
        };
        Ok(Bytes::copy_from_slice(
            &body[offset as usize..(offset + len).min(8) as usize],
        ))
    }

    async fn fetch_range_if_match(
        &self,
        object: &ObjectId,
        offset: u64,
        len: u64,
        if_match: Option<&Version>,
    ) -> Result<Bytes> {
        expect_test_version(if_match, "v1")?;
        self.fetch_range(object, offset, len).await
    }

    async fn head(&self, _object: &ObjectId) -> Result<ObjectStat> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        Ok(ObjectStat {
            len: 8,
            version: Version::new("v1"),
        })
    }

    async fn list_objects(
        &self,
        _bucket: &str,
        _prefix: &str,
        _cursor: Option<&str>,
        _max_keys: u32,
    ) -> Result<ListPage> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        Ok(ListPage::default())
    }

    async fn put(&self, _object: &ObjectId, _body: Bytes) -> Result<Version> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        Ok(Version::new("v2"))
    }

    async fn put_file(&self, _object: &ObjectId, _path: &Path, _len: u64) -> Result<Version> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        Ok(Version::new("v2"))
    }

    async fn delete(&self, _object: &ObjectId) -> Result<()> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        Ok(())
    }
}

fn bucket_runtime(paged: bool) -> (tempfile::TempDir, Arc<BucketBackend>, WorkerRuntime) {
    let root = tempfile::tempdir().unwrap();
    let backend = Arc::new(BucketBackend::default());
    // No configured_backend: bucket validation must also protect this runtime.
    let runtime = WorkerRuntime::new_with_l1(
        WholeBlockStore::open(root.path()).unwrap(),
        paged.then(|| PagedBlockStore::open(root.path().join("paged"), 4).unwrap()),
        Arc::new(BlockIndex::new()),
        Arc::new(InFlightLoads::new()),
        backend.clone(),
        8,
        0,
        64,
        4,
        WorkerMetrics::new(1024),
    );
    (root, backend, runtime)
}

fn assert_bucket_rejected<T>(result: anyhow::Result<T>) {
    let error = match result {
        Ok(_) => panic!("runtime accepted an unconfigured bucket"),
        Err(error) => error,
    };
    assert!(
        matches!(error.downcast_ref::<Error>(), Some(Error::Backend(message))
            if message == "unconfigured bucket"),
        "{error:#}"
    );
}

#[tokio::test]
async fn bucket_validation_precedes_resident_and_zero_length_reads() {
    for paged in [false, true] {
        let (_root, backend, runtime) = bucket_runtime(paged);
        // Simulate resident state left by an earlier worker configuration.
        for version in [Version::new("v1"), Version::new(UNCHECKED_VERSION)] {
            let object = ObjectId::new(Backend::S3, "unconfigured", version.as_str());
            let block = BlockId::new(object.clone(), 0, 8, version.clone());
            runtime
                .commit_cached_block(&block, Bytes::from_static(b"resident"))
                .await
                .unwrap();
            runtime.admit_l1_pages(&block, 0, Bytes::from_static(b"resident"));
            runtime.store_version(&object, &version, 8);
            assert!(runtime.l1_page_count() > 0);

            for len in [0, 4] {
                let request = RangeRequest {
                    object: object.clone(),
                    offset: 0,
                    len,
                };
                assert_bucket_rejected(runtime.serve_range(&request).await);
                assert_bucket_rejected(runtime.serve(&request).await);
                assert_bucket_rejected(runtime.serve_versioned(&request, &version, 8).await);
                assert_bucket_rejected(
                    runtime
                        .serve_cached(&CachedRangeRequest {
                            object: object.clone(),
                            offset: 0,
                            len,
                            version: version.clone(),
                        })
                        .await,
                );
            }
            assert_bucket_rejected(runtime.stat_object(&object).await);
        }
        assert_bucket_rejected(runtime.list_objects("s3/unconfigured").await);
        assert_eq!(backend.calls.load(Ordering::SeqCst), 0);
    }
}

#[tokio::test]
async fn bucket_validation_precedes_cache_admission_and_origin_mutations() {
    for paged in [false, true] {
        let (root, backend, runtime) = bucket_runtime(paged);
        let object = ObjectId::new(Backend::S3, "unconfigured", "same-key");
        let block = BlockId::new(object.clone(), 0, 8, Version::new("v1"));
        runtime
            .commit_cached_block(&block, Bytes::from_static(b"resident"))
            .await
            .unwrap();
        runtime.store_version(&object, &Version::new("v1"), 8);

        for version in ["v1", "v2"] {
            let admission = CachedBlockPutRequest {
                block: BlockId::new(object.clone(), 0, 8, Version::new(version)),
                object_len: 8,
                body_len: 8,
            };
            assert_bucket_rejected(runtime.validate_cached_block_admission(&admission));
            assert_bucket_rejected(
                runtime
                    .admit_cached_block(&admission, Bytes::from_static(b"replaced"))
                    .await,
            );
        }
        for body in [Bytes::new(), Bytes::from_static(b"replaced")] {
            assert_bucket_rejected(runtime.write_object(&object, body).await);
        }
        for len in [0, 8, 16] {
            assert_bucket_rejected(
                runtime
                    .write_object_file(&object, &root.path().join("missing"), len)
                    .await,
            );
        }
        assert_bucket_rejected(runtime.delete_object(&object).await);
        assert_eq!(runtime.block_count(), 1);
        assert_eq!(runtime.cached_version(&object), Some(Version::new("v1")));
        assert_eq!(
            runtime
                .serve_range_at(
                    &RangeRequest {
                        object,
                        offset: 0,
                        len: 8,
                    },
                    &block.version,
                    Some(8),
                )
                .await
                .unwrap(),
            "resident"
        );
        assert_eq!(backend.calls.load(Ordering::SeqCst), 0);
    }
}

#[tokio::test]
async fn bucket_validation_precedes_load_hits_and_keeps_valid_batch_assignments() {
    for paged in [false, true] {
        let (_root, backend, runtime) = bucket_runtime(paged);
        let object = ObjectId::new(Backend::S3, "unconfigured", "same-key");
        let mut assignments = Vec::new();
        for version in [Version::new("v1"), Version::new(UNCHECKED_VERSION)] {
            let block = BlockId::new(object.clone(), 0, 8, version);
            runtime
                .commit_cached_block(&block, Bytes::from_static(b"resident"))
                .await
                .unwrap();
            assert_bucket_rejected(runtime.load_block(&block, 8).await);
            assignments.push(talon_transport::LoadBlockRequest { block, len: 8 });
        }
        assert_eq!(backend.calls.load(Ordering::SeqCst), 0);
        let allowed = ObjectId::new(Backend::S3, "bucket-a", "same-key");
        assignments.push(talon_transport::LoadBlockRequest {
            block: BlockId::new(allowed.clone(), 0, 8, Version::new("v1")),
            len: 8,
        });
        let failures = runtime.batch_load(&assignments).await.unwrap();
        assert_eq!(
            failures
                .iter()
                .map(|failure| failure.index)
                .collect::<Vec<_>>(),
            [0, 1]
        );
        assert!(failures
            .iter()
            .all(|failure| failure.error.contains("unconfigured bucket")));
        let calls = backend.calls.load(Ordering::SeqCst);
        assert!(
            calls > 0,
            "the allowed batch assignment must fetch its data"
        );
        assert_eq!(
            runtime
                .serve_cached(&CachedRangeRequest {
                    object: allowed,
                    offset: 0,
                    len: 8,
                    version: Version::new("v1"),
                })
                .await
                .unwrap(),
            "aaaaaaaa"
        );
        assert_eq!(backend.calls.load(Ordering::SeqCst), calls);
    }
}

#[tokio::test]
async fn object_validation_precedes_cache_access_and_mutation() {
    for paged in [false, true] {
        for version in [Version::new("v1"), Version::new(UNCHECKED_VERSION)] {
            let (root, backend, runtime) = bucket_runtime(paged);
            let object = ObjectId::new(Backend::S3, "bucket-a", "disallowed-key");
            let block = BlockId::new(object.clone(), 0, 8, version.clone());
            // A valid bucket alone must not authorize a cached invalid object target.
            runtime
                .commit_cached_block(&block, Bytes::from_static(b"resident"))
                .await
                .unwrap();
            runtime.admit_l1_pages(&block, 0, Bytes::from_static(b"resident"));
            runtime.store_version(&object, &version, 8);

            for len in [0, 4] {
                let request = RangeRequest {
                    object: object.clone(),
                    offset: 0,
                    len,
                };
                let cached = CachedRangeRequest {
                    object: object.clone(),
                    offset: 0,
                    len,
                    version: version.clone(),
                };
                for (operation, result) in [
                    ("range", runtime.serve_range(&request).await.map(drop)),
                    ("serve", runtime.serve(&request).await.map(drop)),
                    (
                        "versioned",
                        runtime
                            .serve_versioned(&request, &version, 8)
                            .await
                            .map(drop),
                    ),
                    ("cached", runtime.serve_cached(&cached).await.map(drop)),
                ] {
                    let error = result.expect_err(operation);
                    assert!(
                        error.to_string().contains("disallowed object key"),
                        "{operation}: {error:#}"
                    );
                }
            }
            let admission = CachedBlockPutRequest {
                block: block.clone(),
                object_len: 8,
                body_len: 8,
            };
            let missing = root.path().join("missing");
            for (operation, result) in [
                ("stat", runtime.stat_object(&object).await.map(drop)),
                (
                    "validate admission",
                    runtime.validate_cached_block_admission(&admission),
                ),
                (
                    "admit",
                    runtime
                        .admit_cached_block(&admission, Bytes::from_static(b"replaced"))
                        .await,
                ),
                (
                    "write",
                    runtime.write_object(&object, Bytes::new()).await.map(drop),
                ),
                (
                    "write file",
                    runtime
                        .write_object_file(&object, &missing, 8)
                        .await
                        .map(drop),
                ),
                (
                    "stream file",
                    runtime
                        .write_object_file(&object, &missing, 16)
                        .await
                        .map(drop),
                ),
                ("delete", runtime.delete_object(&object).await),
                ("load", runtime.load_block(&block, 8).await),
            ] {
                let error = result.expect_err(operation);
                assert!(
                    error.to_string().contains("disallowed object key"),
                    "{operation}: {error:#}"
                );
            }
            let failures = runtime
                .batch_load(&[talon_transport::LoadBlockRequest {
                    block: block.clone(),
                    len: 8,
                }])
                .await
                .unwrap();
            assert_eq!(failures.len(), 1);
            assert_eq!(failures[0].index, 0);
            assert!(failures[0].error.contains("disallowed object key"));
            assert_eq!(runtime.block_count(), 1);
            assert_eq!(runtime.cached_version(&object), Some(version.clone()));
            assert_eq!(
                runtime
                    .serve_range_at(
                        &RangeRequest {
                            object,
                            offset: 0,
                            len: 8
                        },
                        &version,
                        Some(8),
                    )
                    .await
                    .unwrap(),
                "resident"
            );
            assert_eq!(backend.calls.load(Ordering::SeqCst), 0);
        }
    }
}

#[tokio::test]
async fn configured_buckets_keep_same_key_and_version_cache_entries_isolated() {
    for paged in [false, true] {
        let (_root, backend, runtime) = bucket_runtime(paged);
        let runtime = runtime.with_backend_kind(Backend::S3);
        for (bucket, expected) in [("bucket-a", "aaaa"), ("bucket-b", "bbbb")] {
            assert_eq!(
                runtime
                    .serve_range(&RangeRequest {
                        object: ObjectId::new(Backend::S3, bucket, "same-key"),
                        offset: 0,
                        len: 4,
                    })
                    .await
                    .unwrap(),
                expected
            );
        }
        let calls = backend.calls.load(Ordering::SeqCst);
        assert_eq!(calls, 4, "one HEAD and one fetch per bucket");
        for (bucket, expected) in [("bucket-a", "aaaa"), ("bucket-b", "bbbb")] {
            assert_eq!(
                runtime
                    .serve_cached(&CachedRangeRequest {
                        object: ObjectId::new(Backend::S3, bucket, "same-key"),
                        offset: 0,
                        len: 4,
                        version: Version::new("v1"),
                    })
                    .await
                    .unwrap(),
                expected
            );
        }
        assert_eq!(backend.calls.load(Ordering::SeqCst), calls);
    }
}

struct ListingBackend {
    pages: Mutex<VecDeque<ListPage>>,
    calls: AtomicUsize,
}

impl ListingBackend {
    fn new(pages: impl IntoIterator<Item = ListPage>) -> Self {
        Self {
            pages: Mutex::new(pages.into_iter().collect()),
            calls: AtomicUsize::new(0),
        }
    }
}

#[async_trait]
impl BackendStore for ListingBackend {
    async fn list_objects(
        &self,
        _bucket: &str,
        _prefix: &str,
        _cursor: Option<&str>,
        _max_keys: u32,
    ) -> Result<ListPage> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        self.pages
            .lock()
            .unwrap()
            .pop_front()
            .ok_or_else(|| Error::Backend("unexpected extra listing page".into()))
    }

    async fn fetch_range(&self, _object: &ObjectId, _offset: u64, _len: u64) -> Result<Bytes> {
        Err(Error::Backend("not used by listing tests".into()))
    }

    async fn head(&self, _object: &ObjectId) -> Result<ObjectStat> {
        Err(Error::Backend("not used by listing tests".into()))
    }
}
fn listing_runtime(backend: Arc<ListingBackend>, root: &Path) -> WorkerRuntime {
    WorkerRuntime::new(
        WholeBlockStore::open(root).unwrap(),
        Arc::new(BlockIndex::new()),
        Arc::new(InFlightLoads::new()),
        backend,
        8,
        0,
        WorkerMetrics::new(1024),
    )
    .with_test_maintenance()
    .with_backend_kind(Backend::Azure)
}

fn listing_page(page: usize, count: usize, has_next: bool) -> ListPage {
    ListPage {
        objects: (0..count)
            .map(|index| ListedObject {
                key: format!("dir/object-{page}-{index}"),
                size: index as u64,
            })
            .collect(),
        next: has_next.then(|| format!("cursor-{page}")),
    }
}

#[tokio::test]
async fn listing_rejects_a_backend_prefix_for_another_worker() {
    let root = tmp_root();
    let backend = Arc::new(ListingBackend::new([listing_page(0, 1, false)]));
    let runtime = listing_runtime(Arc::clone(&backend), &root);

    let error = runtime.list_objects("s3/bucket/dir").await.unwrap_err();

    assert!(error.to_string().contains("configured for az"));
    assert_eq!(backend.calls.load(Ordering::SeqCst), 0);
    std::fs::remove_dir_all(root).ok();
}

fn assert_backend_mismatch(error: anyhow::Error) {
    let detail = error.to_string();
    assert!(detail.contains("selects backend s3"), "{detail}");
    assert!(detail.contains("configured for az"), "{detail}");
}

#[tokio::test]
async fn object_operations_reject_a_backend_for_another_worker() {
    let root = tmp_root();
    let backend = Arc::new(ListingBackend::new([]));
    let runtime = listing_runtime(Arc::clone(&backend), &root);
    let object = ObjectId::new(Backend::S3, "bucket", "object");
    let request = RangeRequest {
        object: object.clone(),
        offset: 0,
        len: 0,
    };

    assert_backend_mismatch(runtime.serve_range(&request).await.unwrap_err());
    let serve_error = match runtime.serve(&request).await {
        Ok(_) => panic!("serve accepted an object for another backend"),
        Err(error) => error,
    };
    assert_backend_mismatch(serve_error);
    assert_backend_mismatch(runtime.stat_object(&object).await.unwrap_err());
    assert_backend_mismatch(
        runtime
            .write_object(&object, Bytes::from_static(b"x"))
            .await
            .unwrap_err(),
    );
    assert_backend_mismatch(
        runtime
            .write_object_file(&object, Path::new("unused-mismatched-backend-file"), 9)
            .await
            .unwrap_err(),
    );
    assert_backend_mismatch(runtime.delete_object(&object).await.unwrap_err());

    assert_eq!(backend.calls.load(Ordering::SeqCst), 0);
    std::fs::remove_dir_all(root).ok();
}

#[tokio::test]
async fn listing_reports_object_limit_instead_of_returning_a_partial_success() {
    let root = tmp_root();
    let pages = (0..10).map(|page| listing_page(page, 1000, true));
    let backend = Arc::new(ListingBackend::new(pages));
    let runtime = listing_runtime(Arc::clone(&backend), &root);

    let error = runtime.list_objects("az/bucket/dir").await.unwrap_err();

    assert!(error.to_string().contains("10,000-object"));
    assert!(error.to_string().contains("narrow the namespace prefix"));
    assert_eq!(backend.calls.load(Ordering::SeqCst), 10);
    std::fs::remove_dir_all(root).ok();
}

#[tokio::test]
async fn listing_reports_page_limit_instead_of_returning_a_partial_success() {
    let root = tmp_root();
    let pages = (0..MAX_LIST_PAGES).map(|page| listing_page(page, 1, true));
    let backend = Arc::new(ListingBackend::new(pages));
    let runtime = listing_runtime(Arc::clone(&backend), &root);

    let error = runtime.list_objects("az/bucket/dir").await.unwrap_err();

    assert!(error.to_string().contains("20 backend pages"));
    assert!(error.to_string().contains("narrow the namespace prefix"));
    assert_eq!(backend.calls.load(Ordering::SeqCst), MAX_LIST_PAGES);
    std::fs::remove_dir_all(root).ok();
}

#[tokio::test]
async fn listing_accepts_exact_object_and_page_boundaries_when_complete() {
    let root = tmp_root();
    let pages = (0..MAX_LIST_PAGES).map(|page| {
        listing_page(
            page,
            MAX_LIST_OBJECTS / MAX_LIST_PAGES,
            page + 1 < MAX_LIST_PAGES,
        )
    });
    let backend = Arc::new(ListingBackend::new(pages));
    let runtime = listing_runtime(Arc::clone(&backend), &root);

    let entries = runtime.list_objects("az/bucket/dir").await.unwrap();

    assert_eq!(entries.len(), MAX_LIST_OBJECTS);
    assert_eq!(backend.calls.load(Ordering::SeqCst), MAX_LIST_PAGES);
    std::fs::remove_dir_all(root).ok();
}

#[tokio::test]
async fn listing_reports_transport_limit_before_writing_an_oversized_frame() {
    let root = tmp_root();
    let page = ListPage {
        objects: vec![ListedObject {
            key: "x".repeat(MAX_CONTROL_PAYLOAD_LEN as usize),
            size: 1,
        }],
        next: None,
    };
    let backend = Arc::new(ListingBackend::new([page]));
    let runtime = listing_runtime(Arc::clone(&backend), &root);

    let error = runtime.list_objects("az/bucket").await.unwrap_err();

    assert!(error.to_string().contains("transport limit"));
    assert!(error.to_string().contains("narrow the namespace prefix"));
    assert_eq!(backend.calls.load(Ordering::SeqCst), 1);
    std::fs::remove_dir_all(root).ok();
}
