use super::*;

#[tokio::test]
async fn overwrite_at_source_invalidates_stale_cache() {
    // First read caches under version "v1". The source is then overwritten
    // (new etag "v2" + new bytes); the next read must resolve the new
    // version, miss the stale block, and serve the fresh bytes (issue #119).
    let root = tmp_root();
    let backend = Arc::new(VersionedBackend {
        version: std::sync::Mutex::new("v1".into()),
        body: std::sync::Mutex::new(Bytes::from_static(b"old-data")),
        fetches: AtomicUsize::new(0),
    });
    let runtime = runtime_with(Arc::clone(&backend), WorkerMetrics::new(1024), &root, 8);

    let first = runtime.serve_range(&request("obj")).await.unwrap();
    assert_eq!(first, Bytes::from_static(b"old-"));
    assert_eq!(backend.fetches.load(Ordering::SeqCst), 1);

    // A second read of the same version is a cache hit (no new fetch).
    let _ = runtime.serve_range(&request("obj")).await.unwrap();
    assert_eq!(backend.fetches.load(Ordering::SeqCst), 1);

    // Overwrite the source: new version + new content.
    *backend.version.lock().unwrap() = "v2".into();
    *backend.body.lock().unwrap() = Bytes::from_static(b"new-data");

    let after = runtime.serve_range(&request("obj")).await.unwrap();
    assert_eq!(after, Bytes::from_static(b"new-"), "must serve fresh bytes");
    assert_eq!(
        backend.fetches.load(Ordering::SeqCst),
        2,
        "overwrite must trigger a fresh backend fetch, not serve the stale block"
    );
    // The superseded v1 block is evicted on commit of v2, so only the fresh
    // version remains resident — version churn no longer accumulates stale
    // .blk files (issue #159).
    assert_eq!(runtime.block_count(), 1);
    std::fs::remove_dir_all(root).ok();
}

#[tokio::test]
async fn source_overwrite_replaces_old_version_in_both_tiers() {
    let root = tmp_root();
    let backend = Arc::new(VersionedBackend {
        version: std::sync::Mutex::new("v1".into()),
        body: std::sync::Mutex::new(Bytes::from_static(b"old-data")),
        fetches: AtomicUsize::new(0),
    });
    let runtime = WorkerRuntime::new_with_l1(
        WholeBlockStore::open(&root).unwrap(),
        None,
        Arc::new(BlockIndex::new()),
        Arc::new(InFlightLoads::new()),
        Arc::clone(&backend) as Arc<dyn BackendStore>,
        8,
        1024,
        16,
        4,
        WorkerMetrics::new(1024),
    )
    .with_version_ttl(Duration::ZERO);

    let full_request = RangeRequest {
        object: ObjectId::new(Backend::Azure, "container", "versioned"),
        offset: 0,
        len: 8,
    };
    assert_eq!(
        runtime.serve_range(&full_request).await.unwrap(),
        Bytes::from_static(b"old-data")
    );
    assert_eq!(runtime.block_count(), 1);
    assert_eq!(runtime.l1_page_count(), 2);

    *backend.version.lock().unwrap() = "v2".into();
    *backend.body.lock().unwrap() = Bytes::from_static(b"new-data");
    assert_eq!(
        runtime.serve_range(&full_request).await.unwrap(),
        Bytes::from_static(b"new-data")
    );
    assert_eq!(runtime.block_count(), 1, "old L2 version must be removed");
    assert_eq!(runtime.l1_page_count(), 2, "old L1 pages must be removed");
    assert_eq!(runtime.l1_resident_bytes(), 8);
    std::fs::remove_dir_all(root).ok();
}
#[tokio::test]
async fn write_through_populates_l1_and_l2_then_delete_invalidates_both() {
    let root = tmp_root();
    let backend = Arc::new(MutableBackend {
        body: std::sync::Mutex::new(Some(Bytes::from_static(b"old-data"))),
        version: std::sync::Mutex::new("v1".into()),
        fetches: AtomicUsize::new(0),
        puts: AtomicUsize::new(0),
        deletes: AtomicUsize::new(0),
    });
    let runtime = WorkerRuntime::new_with_l1(
        WholeBlockStore::open(&root).unwrap(),
        None,
        Arc::new(BlockIndex::new()),
        Arc::new(InFlightLoads::new()),
        Arc::clone(&backend) as Arc<dyn BackendStore>,
        8,
        1024,
        16,
        4,
        WorkerMetrics::new(1024),
    );
    let object = ObjectId::new(Backend::Azure, "container", "mutable");

    assert_eq!(
        runtime
            .write_object(&object, Bytes::from_static(b"new-data"))
            .await
            .unwrap(),
        Version::new("written-v2")
    );
    assert_eq!(backend.puts.load(Ordering::SeqCst), 1);
    assert_eq!(runtime.block_count(), 1);
    assert_eq!(runtime.l1_page_count(), 2);

    assert_eq!(
        runtime
            .serve_range(&RangeRequest {
                object: object.clone(),
                offset: 0,
                len: 8,
            })
            .await
            .unwrap(),
        Bytes::from_static(b"new-data")
    );
    assert_eq!(
        backend.fetches.load(Ordering::SeqCst),
        0,
        "read-after-write must be an L1 hit"
    );

    runtime.delete_object(&object).await.unwrap();
    assert_eq!(backend.deletes.load(Ordering::SeqCst), 1);
    assert_eq!(runtime.block_count(), 0);
    assert_eq!(runtime.l1_page_count(), 0);
    assert_eq!(runtime.l1_resident_bytes(), 0);
    std::fs::remove_dir_all(root).ok();
}

#[tokio::test]
async fn missing_version_is_refused_not_cached_under_placeholder() {
    let root = tmp_root();
    let backend = Arc::new(VersionedBackend {
        version: std::sync::Mutex::new("   ".into()), // blank/whitespace etag
        body: std::sync::Mutex::new(Bytes::from_static(b"data")),
        fetches: AtomicUsize::new(0),
    });
    let runtime = runtime_with(Arc::clone(&backend), WorkerMetrics::new(1024), &root, 8);

    let err = runtime.serve_range(&request("obj")).await.unwrap_err();
    assert!(err.to_string().contains("no version"), "{err}");
    // Nothing was fetched or cached without a version.
    assert_eq!(backend.fetches.load(Ordering::SeqCst), 0);
    assert_eq!(runtime.block_count(), 0);
    std::fs::remove_dir_all(root).ok();
}

/// A backend that counts HEADs and, when `enforce_precondition` is set, fails
/// a fetch carrying a stale `If-Match` with [`Error::VersionMismatch`] — the
/// 412 the real backends map — so the retry-on-mismatch path is exercised.
struct CondBackend {
    version: std::sync::Mutex<String>,
    body: std::sync::Mutex<Bytes>,
    heads: AtomicUsize,
    fetches: AtomicUsize,
    enforce_precondition: bool,
}

#[async_trait]
impl BackendStore for CondBackend {
    async fn fetch_range(&self, _object: &ObjectId, offset: u64, len: u64) -> Result<Bytes> {
        self.fetches.fetch_add(1, Ordering::SeqCst);
        let body = self.body.lock().unwrap();
        let start = (offset as usize).min(body.len());
        let end = start.saturating_add(len as usize).min(body.len());
        Ok(body.slice(start..end))
    }

    async fn fetch_range_if_match(
        &self,
        object: &ObjectId,
        offset: u64,
        len: u64,
        if_match: Option<&Version>,
    ) -> Result<Bytes> {
        if self.enforce_precondition {
            if let Some(expected) = if_match {
                let current = self.version.lock().unwrap().clone();
                if expected.as_str() != current {
                    return Err(Error::VersionMismatch {
                        expected: expected.0.clone(),
                        found: current,
                    });
                }
            }
        }
        self.fetch_range(object, offset, len).await
    }

    async fn head(&self, _object: &ObjectId) -> Result<ObjectStat> {
        self.heads.fetch_add(1, Ordering::SeqCst);
        Ok(ObjectStat {
            len: self.body.lock().unwrap().len() as u64,
            version: Version::new(self.version.lock().unwrap().clone()),
        })
    }
}

fn cond_runtime(
    backend: Arc<CondBackend>,
    root: &PathBuf,
    ttl: Duration,
    paged: bool,
) -> WorkerRuntime {
    WorkerRuntime::new_with_l1(
        WholeBlockStore::open(root).unwrap(),
        paged.then(|| PagedBlockStore::open(root.join("paged"), 4).unwrap()),
        Arc::new(BlockIndex::new()),
        Arc::new(InFlightLoads::new()),
        backend as Arc<dyn BackendStore>,
        8,
        0,
        0,
        0,
        WorkerMetrics::new(1024),
    )
    .with_version_ttl(ttl)
}

#[tokio::test]
async fn warm_read_within_ttl_skips_the_head() {
    // With a live version-cache TTL, a warm cache hit must not pay a backend
    // HEAD per read — only the first read resolves the version (issue #163).
    let root = tmp_root();
    let backend = Arc::new(CondBackend {
        version: std::sync::Mutex::new("v1".into()),
        body: std::sync::Mutex::new(Bytes::from_static(b"abcdefgh")),
        heads: AtomicUsize::new(0),
        fetches: AtomicUsize::new(0),
        enforce_precondition: false,
    });
    let runtime = cond_runtime(Arc::clone(&backend), &root, Duration::from_secs(60), false);

    for _ in 0..3 {
        let _ = runtime.serve_range(&request("obj")).await.unwrap();
    }
    assert_eq!(
        backend.heads.load(Ordering::SeqCst),
        1,
        "warm reads within the TTL must reuse the cached version, not re-HEAD"
    );
    assert_eq!(backend.fetches.load(Ordering::SeqCst), 1);
    std::fs::remove_dir_all(root).ok();
}

#[tokio::test]
async fn precondition_failure_reresolves_and_retries_once() {
    // Read block0 first: resolves+caches version v1 and caches block0. The
    // source is then overwritten to v2 while the version cache still holds
    // v1. A read of block1 (not yet cached) is a miss that issues an
    // If-Match(v1) GET, which fails the precondition (412 -> VersionMismatch)
    // because the object is now v2. The runtime must invalidate the cached
    // version, re-resolve v2, and retry so it commits the fresh bytes under
    // the v2 key rather than surfacing the error (issue #163 TOCTOU).
    let root = tmp_root();
    let backend = Arc::new(CondBackend {
        version: std::sync::Mutex::new("v1".into()),
        body: std::sync::Mutex::new(Bytes::from_static(b"old-old-old-old-")),
        heads: AtomicUsize::new(0),
        fetches: AtomicUsize::new(0),
        enforce_precondition: true,
    });
    let runtime = cond_runtime(Arc::clone(&backend), &root, Duration::from_secs(60), false);

    // block0 (offset 0): resolves v1, caches block0 under v1.
    let obj = ObjectId::new(Backend::Azure, "container", "obj");
    let read = |offset| RangeRequest {
        object: obj.clone(),
        offset,
        len: 4,
    };
    let first = runtime.serve_range(&read(0)).await.unwrap();
    assert_eq!(first, Bytes::from_static(b"old-"));

    // Overwrite the source; the version cache still holds v1.
    *backend.version.lock().unwrap() = "v2".into();
    *backend.body.lock().unwrap() = Bytes::from_static(b"new-new-new-new-");

    // block1 (offset 8): a miss under the stale cached v1 -> If-Match(v1)
    // 412 -> re-resolve v2 -> refetch. Must serve the fresh v2 bytes.
    let after = runtime.serve_range(&read(8)).await.unwrap();
    assert_eq!(
        after,
        Bytes::from_static(b"new-"),
        "must re-resolve and serve fresh bytes after a precondition failure"
    );
    std::fs::remove_dir_all(root).ok();
}

async fn assert_version_pinned_read_never_switches(paged: bool) {
    let root = tmp_root();
    let backend = Arc::new(CondBackend {
        version: std::sync::Mutex::new("v1".into()),
        body: std::sync::Mutex::new(Bytes::from_static(b"old-old-old-old-")),
        heads: AtomicUsize::new(0),
        fetches: AtomicUsize::new(0),
        enforce_precondition: true,
    });
    let runtime = cond_runtime(Arc::clone(&backend), &root, Duration::from_secs(60), paged);
    let missing_offset = if paged { 4 } else { 8 };
    let object = ObjectId::new(Backend::Azure, "container", "obj");
    let request = |offset| RangeRequest {
        object: object.clone(),
        offset,
        len: 4,
    };
    let version_v1 = Version::new("v1");

    let first = runtime
        .serve_versioned(&request(0), &version_v1, 16)
        .await
        .unwrap();
    assert!(matches!(
        first,
        ServeOutcome::Bytes(ref bytes) if bytes == &Bytes::from_static(b"old-")
    ));
    assert_eq!(backend.heads.load(Ordering::SeqCst), 0);

    *backend.version.lock().unwrap() = "v2".into();
    *backend.body.lock().unwrap() = Bytes::from_static(b"new-new-new-new-");

    let cached = runtime
        .serve_versioned(&request(0), &version_v1, 16)
        .await
        .unwrap();
    let handles = match cached {
        ServeOutcome::Sendfile(handle) => vec![handle],
        ServeOutcome::SendfileMany(handles) => handles,
        ServeOutcome::Bytes(_) => panic!("expected a resident cache hit"),
    };
    let mut cached_bytes = Vec::new();
    for handle in handles {
        use std::os::unix::fs::FileExt;
        let file = std::fs::File::from(handle.fd.try_clone().unwrap());
        let mut bytes = vec![0; handle.len as usize];
        file.read_exact_at(&mut bytes, handle.offset).unwrap();
        cached_bytes.extend(bytes);
    }
    assert_eq!(cached_bytes, b"old-");
    assert_eq!(backend.fetches.load(Ordering::SeqCst), 1);

    let error = runtime
        .serve_versioned(&request(missing_offset), &version_v1, 16)
        .await
        .err()
        .expect("a pinned read must not refresh to v2");
    assert!(matches!(
        error.downcast_ref::<Error>(),
        Some(Error::VersionMismatch { expected, found })
            if expected == "v1" && found == "v2"
    ));
    assert_eq!(
        backend.heads.load(Ordering::SeqCst),
        0,
        "cached metadata must not be refreshed to another generation"
    );

    let current = runtime.serve(&request(missing_offset)).await.unwrap();
    assert!(matches!(
        current,
        ServeOutcome::Bytes(ref bytes) if bytes == &Bytes::from_static(b"new-")
    ));
    assert_eq!(backend.heads.load(Ordering::SeqCst), 1);
    std::fs::remove_dir_all(root).ok();
}

#[tokio::test]
async fn unchecked_version_skips_etag_match_but_preserves_tail_caching() {
    for paged in [false, true] {
        let root = tmp_root();
        let backend = Arc::new(CondBackend {
            version: std::sync::Mutex::new("v2".into()),
            body: std::sync::Mutex::new(Bytes::from_static(b"abcdefghijk")),
            heads: AtomicUsize::new(0),
            fetches: AtomicUsize::new(0),
            enforce_precondition: true,
        });
        let runtime = cond_runtime(backend.clone(), &root, Duration::from_secs(60), paged);
        let request = RangeRequest {
            object: ObjectId::new(Backend::Azure, "container", "obj"),
            offset: 8,
            len: 3,
        };
        let version = Version::new(UNCHECKED_VERSION);
        let first = runtime
            .serve_versioned(&request, &version, 11)
            .await
            .unwrap();
        assert!(matches!(first, ServeOutcome::Bytes(ref bytes) if bytes.as_ref() == b"ijk"));
        let cached = runtime
            .serve_versioned(&request, &version, 11)
            .await
            .unwrap();
        assert_eq!(read_handle(cached), b"ijk");
        assert_eq!(backend.fetches.load(Ordering::SeqCst), 1);
        assert_eq!(backend.heads.load(Ordering::SeqCst), 0);
        assert_eq!(runtime.logical_resident_bytes(), 3);

        // Only the exact reserved token bypasses the version comparison.
        for ordinary in ["v1", "__talon_unchecked__ "] {
            let error = runtime
                .serve_versioned(&request, &Version::new(ordinary), 11)
                .await
                .err()
                .expect("ordinary versions must still match");
            assert!(matches!(
                error.downcast_ref::<Error>(),
                Some(Error::VersionMismatch { .. })
            ));
        }
        assert_eq!(backend.heads.load(Ordering::SeqCst), 0);
        std::fs::remove_dir_all(root).ok();
    }
}

#[tokio::test]
async fn version_pinned_whole_read_never_switches_to_a_newer_generation() {
    assert_version_pinned_read_never_switches(false).await;
}

#[tokio::test]
async fn version_pinned_paged_read_never_switches_to_a_newer_generation() {
    assert_version_pinned_read_never_switches(true).await;
}

#[tokio::test]
async fn version_pinned_paged_miss_rejects_a_shorter_replacement_without_head() {
    let root = tmp_root();
    let backend = Arc::new(CondBackend {
        version: std::sync::Mutex::new("v2".into()),
        body: std::sync::Mutex::new(Bytes::from_static(b"new-")),
        heads: AtomicUsize::new(0),
        fetches: AtomicUsize::new(0),
        enforce_precondition: true,
    });
    let runtime = cond_runtime(Arc::clone(&backend), &root, Duration::from_secs(60), true);
    // The replacement is shorter than this old-generation range. Its size
    // must not turn the read into a successful short read or seed old metadata.
    let request = RangeRequest {
        object: ObjectId::new(Backend::Azure, "container", "obj"),
        offset: 8,
        len: 4,
    };
    let error = runtime
        .serve_versioned(&request, &Version::new("v1"), 16)
        .await
        .err()
        .expect("a changed origin must fail the pinned read");
    assert!(
        matches!(error.downcast_ref::<Error>(), Some(Error::VersionMismatch { expected, found })
        if expected == "v1" && found == "v2")
    );
    assert_eq!(backend.fetches.load(Ordering::SeqCst), 0);
    assert_eq!(backend.heads.load(Ordering::SeqCst), 0);
    assert!(runtime
        .serve_cached(&CachedRangeRequest {
            object: request.object,
            version: Version::new("v1"),
            offset: 8,
            len: 4,
        })
        .await
        .is_err());
    std::fs::remove_dir_all(root).ok();
}

struct UnguardedBackend {
    fetches: AtomicUsize,
}

#[async_trait]
impl BackendStore for UnguardedBackend {
    async fn fetch_range(&self, _object: &ObjectId, _offset: u64, _len: u64) -> Result<Bytes> {
        self.fetches.fetch_add(1, Ordering::SeqCst);
        Ok(Bytes::from_static(b"new-data"))
    }

    async fn head(&self, _object: &ObjectId) -> Result<ObjectStat> {
        Ok(ObjectStat {
            len: 8,
            version: Version::new("v2"),
        })
    }
}

#[tokio::test]
async fn version_pinned_miss_fails_closed_when_backend_cannot_enforce_it() {
    let root = tmp_root();
    let backend = Arc::new(UnguardedBackend {
        fetches: AtomicUsize::new(0),
    });
    let runtime = runtime_with(Arc::clone(&backend), WorkerMetrics::new(1024), &root, 8);

    let error = runtime
        .serve_versioned(&request("obj"), &Version::new("v1"), 8)
        .await
        .err()
        .expect("an unguarded backend must not return newer bytes");
    assert!(matches!(
        error.downcast_ref::<Error>(),
        Some(Error::Unsupported(message))
            if message.contains("version-conditional read")
    ));
    assert_eq!(backend.fetches.load(Ordering::SeqCst), 0);
    assert_eq!(runtime.block_count(), 0);
    std::fs::remove_dir_all(root).ok();
}
