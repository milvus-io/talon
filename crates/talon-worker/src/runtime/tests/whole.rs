use super::*;

#[tokio::test]
async fn miss_then_hit_records_cache_and_backend_metrics() {
    let root = tmp_root();
    let backend = Arc::new(MockBackend {
        calls: AtomicUsize::new(0),
    });
    let metrics = WorkerMetrics::new(1024);
    let runtime = runtime(Arc::clone(&backend), metrics.clone(), &root);

    assert_eq!(
        runtime.serve_range(&request("ok")).await.unwrap(),
        Bytes::from_static(b"abcd")
    );
    assert_eq!(
        runtime.serve_range(&request("ok")).await.unwrap(),
        Bytes::from_static(b"abcd")
    );
    assert_eq!(backend.calls.load(Ordering::SeqCst), 1);
    assert_eq!(runtime.block_count(), 1);

    let rendered = metrics.render();
    assert!(rendered.contains("talon_worker_cache_misses_total{form=\"whole\"} 1"));
    assert!(rendered.contains("talon_worker_cache_hits_total{form=\"whole\"} 1"));
    assert!(rendered.contains("talon_worker_backend_fetch_bytes_total{backend=\"azure\"} 8"));
    std::fs::remove_dir_all(root).ok();
}

#[tokio::test]
async fn l1_origin_fill_then_hit_uses_memory_bytes() {
    let root = tmp_root();
    let backend = Arc::new(MockBackend {
        calls: AtomicUsize::new(0),
    });
    let metrics = WorkerMetrics::new(1024);
    let runtime = runtime_l1(Arc::clone(&backend), metrics.clone(), &root, 1024, 16, 8);

    match runtime.serve(&request("l1")).await.unwrap() {
        ServeOutcome::Bytes(bytes) => assert_eq!(bytes, Bytes::from_static(b"abcd")),
        ServeOutcome::Sendfile(_) | ServeOutcome::SendfileMany(_) => {
            panic!("origin miss must return fetched bytes")
        }
    }
    assert_eq!(runtime.l1_page_count(), 1);
    assert_eq!(runtime.l1_resident_bytes(), 8);

    match runtime.serve(&request("l1")).await.unwrap() {
        ServeOutcome::Bytes(bytes) => assert_eq!(bytes, Bytes::from_static(b"abcd")),
        ServeOutcome::Sendfile(_) | ServeOutcome::SendfileMany(_) => {
            panic!("eligible warm block must hit L1")
        }
    }
    assert_eq!(backend.calls.load(Ordering::SeqCst), 1);
    let rendered = metrics.render();
    assert!(rendered.contains("talon_worker_cache_tier_hits_total{tier=\"l1\"} 1"));
    assert!(rendered.contains("talon_worker_cache_tier_misses_total{tier=\"l1\"} 1"));
    assert!(rendered.contains("talon_worker_cache_tier_misses_total{tier=\"l2\"} 1"));
    assert!(rendered.contains("talon_worker_l1_admissions_total 1"));
    assert!(rendered.contains("talon_worker_l1_pages 1"));
    assert!(rendered.contains("talon_worker_l1_resident_bytes 8"));
    assert!(rendered.contains("talon_worker_l1_capacity_bytes 16"));
    std::fs::remove_dir_all(root).ok();
}

#[tokio::test]
async fn disabled_l1_preserves_l2_sendfile_behavior() {
    let root = tmp_root();
    let backend = Arc::new(MockBackend {
        calls: AtomicUsize::new(0),
    });
    let metrics = WorkerMetrics::new(1024);
    let runtime = runtime_l1(Arc::clone(&backend), metrics.clone(), &root, 1024, 0, 0);

    let _ = runtime.serve(&request("disabled")).await.unwrap();
    assert_eq!(
        read_handle(runtime.serve(&request("disabled")).await.unwrap()),
        b"abcd"
    );
    assert_eq!(backend.calls.load(Ordering::SeqCst), 1);
    assert_eq!(runtime.l1_page_count(), 0);
    assert_eq!(runtime.l1_resident_bytes(), 0);
    let rendered = metrics.render();
    assert!(rendered.contains("talon_worker_cache_tier_hits_total{tier=\"l2\"} 1"));
    assert!(rendered.contains("talon_worker_l1_admissions_total 0"));
    std::fs::remove_dir_all(root).ok();
}

#[tokio::test]
async fn entry_at_l1_size_limit_is_admitted() {
    let root = tmp_root();
    let backend = Arc::new(MockBackend {
        calls: AtomicUsize::new(0),
    });
    let runtime = runtime_l1(
        Arc::clone(&backend),
        WorkerMetrics::new(1024),
        &root,
        1024,
        8,
        8,
    );

    let _ = runtime.serve(&request("boundary")).await.unwrap();
    assert_eq!(runtime.l1_page_count(), 1);
    assert_eq!(runtime.l1_resident_bytes(), 8);
    match runtime.serve(&request("boundary")).await.unwrap() {
        ServeOutcome::Bytes(bytes) => assert_eq!(bytes, Bytes::from_static(b"abcd")),
        ServeOutcome::Sendfile(_) | ServeOutcome::SendfileMany(_) => {
            panic!("entry at the limit must be admitted to L1")
        }
    }
    assert_eq!(backend.calls.load(Ordering::SeqCst), 1);
    std::fs::remove_dir_all(root).ok();
}

#[tokio::test]
async fn block_larger_than_l1_still_caches_its_hot_page() {
    let root = tmp_root();
    let backend = Arc::new(MockBackend {
        calls: AtomicUsize::new(0),
    });
    let metrics = WorkerMetrics::new(1024);
    let runtime = runtime_l1(Arc::clone(&backend), metrics.clone(), &root, 1024, 16, 4);

    let _ = runtime.serve(&request("large")).await.unwrap();
    assert_eq!(runtime.l1_page_count(), 1);
    match runtime.serve(&request("large")).await.unwrap() {
        ServeOutcome::Bytes(bytes) => assert_eq!(bytes, Bytes::from_static(b"abcd")),
        ServeOutcome::Sendfile(_) | ServeOutcome::SendfileMany(_) => {
            panic!("hot page must be served from L1")
        }
    }
    assert_eq!(backend.calls.load(Ordering::SeqCst), 1);
    assert!(metrics
        .render()
        .contains("talon_worker_cache_tier_hits_total{tier=\"l1\"} 1"));
    std::fs::remove_dir_all(root).ok();
}

#[tokio::test]
async fn different_ranges_of_one_block_admit_only_their_touched_pages() {
    let root = tmp_root();
    let calls = Arc::new(AtomicUsize::new(0));
    let backend = Arc::new(CountingRampBackend {
        block_size: 16,
        calls: Arc::clone(&calls),
    });
    let runtime = WorkerRuntime::new_with_l1(
        WholeBlockStore::open(&root).unwrap(),
        None,
        Arc::new(BlockIndex::new()),
        Arc::new(InFlightLoads::new()),
        backend,
        16,
        1024,
        8,
        4,
        WorkerMetrics::new(1024),
    )
    .with_version_ttl(Duration::ZERO);
    let object = ObjectId::new(Backend::Azure, "container", "page-hotness");

    let first = RangeRequest {
        object: object.clone(),
        offset: 1,
        len: 2,
    };
    assert_eq!(runtime.serve_range(&first).await.unwrap(), expected(1, 2));
    let block = BlockId::new(object.clone(), 0, 16, Version::new("v1"));
    assert!(runtime.l1.get_page(&block, PageIndex(0)).is_some());
    assert!(runtime.l1.get_page(&block, PageIndex(1)).is_none());
    assert!(runtime.l1.get_page(&block, PageIndex(2)).is_none());
    assert_eq!(runtime.l1_page_count(), 1);

    let second = RangeRequest {
        object,
        offset: 9,
        len: 2,
    };
    assert_eq!(runtime.serve_range(&second).await.unwrap(), expected(9, 2));
    assert!(runtime.l1.get_page(&block, PageIndex(0)).is_some());
    assert!(runtime.l1.get_page(&block, PageIndex(1)).is_none());
    assert!(runtime.l1.get_page(&block, PageIndex(2)).is_some());
    assert!(runtime.l1.get_page(&block, PageIndex(3)).is_none());
    assert_eq!(runtime.l1_page_count(), 2);
    assert_eq!(calls.load(Ordering::SeqCst), 1);
    std::fs::remove_dir_all(root).ok();
}

#[tokio::test]
async fn range_crossing_page_boundaries_admits_and_hits_all_touched_pages() {
    let root = tmp_root();
    let calls = Arc::new(AtomicUsize::new(0));
    let backend = Arc::new(CountingRampBackend {
        block_size: 16,
        calls: Arc::clone(&calls),
    });
    let metrics = WorkerMetrics::new(1024);
    let runtime = WorkerRuntime::new_with_l1(
        WholeBlockStore::open(&root).unwrap(),
        None,
        Arc::new(BlockIndex::new()),
        Arc::new(InFlightLoads::new()),
        backend,
        16,
        1024,
        16,
        4,
        metrics.clone(),
    )
    .with_version_ttl(Duration::ZERO);
    let request = RangeRequest {
        object: ObjectId::new(Backend::Azure, "container", "cross-pages"),
        offset: 3,
        len: 10,
    };

    assert_eq!(
        runtime.serve_range(&request).await.unwrap(),
        expected(3, 10)
    );
    assert_eq!(runtime.l1_page_count(), 4);
    assert_eq!(
        runtime.serve_range(&request).await.unwrap(),
        expected(3, 10)
    );
    assert_eq!(calls.load(Ordering::SeqCst), 1);
    assert!(metrics
        .render()
        .contains("talon_worker_cache_tier_hits_total{tier=\"l1\"} 1"));
    std::fs::remove_dir_all(root).ok();
}

#[tokio::test]
async fn default_large_block_can_cache_one_small_hot_page() {
    const BLOCK_SIZE: u32 = 256 << 20;
    const PAGE_SIZE: u64 = 256 << 10;

    let root = tmp_root();
    let store = WholeBlockStore::open(&root).unwrap();
    let object = ObjectId::new(Backend::Azure, "container", "large-block");
    let block = BlockId::new(object.clone(), 0, BLOCK_SIZE, Version::new("v1"));
    let bytes = Bytes::from(vec![7_u8; (PAGE_SIZE * 2) as usize]);
    store.put(&block, bytes.clone()).await.unwrap();
    let index = Arc::new(BlockIndex::new());
    index.commit(BlockMeta {
        id: block.clone(),
        form: BlockForm::Whole,
        len: bytes.len() as u64,
    });
    let runtime = WorkerRuntime::new_with_l1(
        store,
        None,
        index,
        Arc::new(InFlightLoads::new()),
        Arc::new(RampBackend {
            block_size: BLOCK_SIZE as u64,
        }),
        BLOCK_SIZE,
        BLOCK_SIZE as u64,
        PAGE_SIZE * 2,
        PAGE_SIZE,
        WorkerMetrics::new(BLOCK_SIZE as u64),
    );
    runtime.store_version(&object, &Version::new("v1"), 0);
    let request = RangeRequest {
        object,
        offset: PAGE_SIZE + 17,
        len: 64,
    };

    assert_eq!(
        runtime.serve_range(&request).await.unwrap(),
        Bytes::from(vec![7_u8; 64])
    );
    assert_eq!(runtime.l1_page_count(), 1);
    assert!(runtime.l1.get_page(&block, PageIndex(0)).is_none());
    assert!(runtime.l1.get_page(&block, PageIndex(1)).is_some());
    std::fs::remove_dir_all(root).ok();
}

#[tokio::test]
async fn l1_eviction_falls_back_to_l2_without_origin_fetch() {
    let root = tmp_root();
    let backend = Arc::new(MockBackend {
        calls: AtomicUsize::new(0),
    });
    let metrics = WorkerMetrics::new(1024);
    let runtime = runtime_l1(Arc::clone(&backend), metrics.clone(), &root, 1024, 8, 8);

    let _ = runtime.serve(&request("a")).await.unwrap();
    let _ = runtime.serve(&request("b")).await.unwrap();
    assert_eq!(runtime.block_count(), 2, "both parents remain in L2");
    assert_eq!(runtime.l1_page_count(), 1, "L1 holds only the MRU block");
    assert_eq!(backend.calls.load(Ordering::SeqCst), 2);

    match runtime.serve(&request("a")).await.unwrap() {
        ServeOutcome::Bytes(bytes) => assert_eq!(bytes, Bytes::from_static(b"abcd")),
        ServeOutcome::Sendfile(_) | ServeOutcome::SendfileMany(_) => {
            panic!("eligible L2 hit should promote to L1")
        }
    }
    assert_eq!(
        backend.calls.load(Ordering::SeqCst),
        2,
        "L1 eviction must degrade to L2, not origin"
    );
    assert_eq!(runtime.block_count(), 2);
    assert_eq!(runtime.l1_page_count(), 1);
    assert!(metrics
        .render()
        .contains("talon_worker_l1_evictions_total 2"));
    std::fs::remove_dir_all(root).ok();
}

#[tokio::test]
async fn l2_eviction_invalidates_inclusive_l1_copy() {
    let root = tmp_root();
    let backend = Arc::new(MockBackend {
        calls: AtomicUsize::new(0),
    });
    let runtime = runtime_l1(Arc::clone(&backend), WorkerMetrics::new(8), &root, 8, 16, 4);
    let full = |name| RangeRequest {
        object: ObjectId::new(Backend::Azure, "container", name),
        offset: 0,
        len: 8,
    };

    let _ = runtime.serve(&full("a")).await.unwrap();
    assert_eq!(runtime.l1_page_count(), 2);
    let _ = runtime.serve(&full("b")).await.unwrap();
    assert_eq!(runtime.block_count(), 1, "L2 capacity keeps one block");
    assert_eq!(
        runtime.l1_page_count(),
        2,
        "evicted L2 parent must remove all of its child pages"
    );

    let _ = runtime.serve(&full("a")).await.unwrap();
    assert_eq!(
        backend.calls.load(Ordering::SeqCst),
        3,
        "reading the L2-evicted block must fetch origin again"
    );
    assert_eq!(runtime.block_count(), 1);
    assert_eq!(runtime.l1_page_count(), 2);
    std::fs::remove_dir_all(root).ok();
}

#[tokio::test]
async fn restart_rebuilds_l2_then_promotes_without_refetching_body() {
    let root = tmp_root();
    let backend = Arc::new(MockBackend {
        calls: AtomicUsize::new(0),
    });
    let first = runtime_l1(
        Arc::clone(&backend),
        WorkerMetrics::new(1024),
        &root,
        1024,
        16,
        4,
    );
    let _ = first.serve(&request("restart")).await.unwrap();
    assert_eq!(backend.calls.load(Ordering::SeqCst), 1);
    drop(first);

    let store = WholeBlockStore::open(&root).unwrap();
    let index = Arc::new(BlockIndex::new());
    for entry in store.scan_allocated().unwrap() {
        index.commit_stored(entry);
    }
    let restarted = WorkerRuntime::new_with_l1(
        store,
        None,
        index,
        Arc::new(InFlightLoads::new()),
        Arc::clone(&backend) as Arc<dyn BackendStore>,
        8,
        1024,
        16,
        4,
        WorkerMetrics::new(1024),
    )
    .with_version_ttl(Duration::ZERO);
    assert_eq!(restarted.l1_page_count(), 0);
    assert_eq!(restarted.block_count(), 1);

    match restarted.serve(&request("restart")).await.unwrap() {
        ServeOutcome::Bytes(bytes) => assert_eq!(bytes, Bytes::from_static(b"abcd")),
        ServeOutcome::Sendfile(_) | ServeOutcome::SendfileMany(_) => {
            panic!("eligible L2 block should promote after restart")
        }
    }
    assert_eq!(
        backend.calls.load(Ordering::SeqCst),
        1,
        "restart promotion must not refetch object bytes"
    );
    assert_eq!(restarted.l1_page_count(), 1);
    let block = restarted.block_for(
        &ObjectId::new(Backend::Azure, "container", "restart"),
        0,
        &Version::new("v1"),
    );
    assert!(restarted.l1.get_page(&block, PageIndex(0)).is_some());
    assert!(restarted.l1.get_page(&block, PageIndex(1)).is_none());
    std::fs::remove_dir_all(root).ok();
}

#[tokio::test]
async fn stale_l2_index_entry_refetches_after_file_disappears() {
    let root = tmp_root();
    let backend = Arc::new(MockBackend {
        calls: AtomicUsize::new(0),
    });
    let runtime = runtime_l1(
        Arc::clone(&backend),
        WorkerMetrics::new(1024),
        &root,
        1024,
        16,
        4,
    );
    let req = request("lost-file");
    assert_eq!(
        runtime.serve_range(&req).await.unwrap(),
        Bytes::from_static(b"abcd")
    );

    let block = runtime.block_for(&req.object, req.offset, &Version::new("v1"));
    runtime.l1.remove_block(&block);
    runtime.store.delete(&block).await.unwrap();
    assert!(
        runtime.index.get(&block).is_some(),
        "test must leave stale metadata behind"
    );

    assert_eq!(
        runtime.serve_range(&req).await.unwrap(),
        Bytes::from_static(b"abcd")
    );
    assert_eq!(backend.calls.load(Ordering::SeqCst), 2);
    assert!(runtime.index.get(&block).is_some());
    assert_eq!(runtime.l1_page_count(), 1);
    std::fs::remove_dir_all(root).ok();
}

#[tokio::test]
async fn concurrent_warm_reads_are_all_served_from_l1() {
    let root = tmp_root();
    let backend = Arc::new(MockBackend {
        calls: AtomicUsize::new(0),
    });
    let metrics = WorkerMetrics::new(1024);
    let runtime = Arc::new(runtime_l1(
        Arc::clone(&backend),
        metrics.clone(),
        &root,
        1024,
        16,
        4,
    ));
    let _ = runtime.serve(&request("hot")).await.unwrap();

    let mut tasks = Vec::new();
    for _ in 0..64 {
        let runtime = Arc::clone(&runtime);
        tasks.push(tokio::spawn(async move {
            runtime.serve_range(&request("hot")).await.unwrap()
        }));
    }
    for task in tasks {
        assert_eq!(task.await.unwrap(), Bytes::from_static(b"abcd"));
    }
    assert_eq!(backend.calls.load(Ordering::SeqCst), 1);
    assert!(metrics
        .render()
        .contains("talon_worker_cache_tier_hits_total{tier=\"l1\"} 64"));
    std::fs::remove_dir_all(root).ok();
}

#[tokio::test]
async fn cross_block_read_is_filled_then_served_entirely_from_l1() {
    let root = tmp_root();
    let calls = Arc::new(AtomicUsize::new(0));
    let backend = Arc::new(CountingRampBackend {
        block_size: 8,
        calls: Arc::clone(&calls),
    });
    let metrics = WorkerMetrics::new(1024);
    let runtime = WorkerRuntime::new_with_l1(
        WholeBlockStore::open(&root).unwrap(),
        None,
        Arc::new(BlockIndex::new()),
        Arc::new(InFlightLoads::new()),
        backend,
        8,
        2 * disk_unit(),
        16,
        4,
        metrics.clone(),
    )
    .with_version_ttl(Duration::ZERO);
    let req = RangeRequest {
        object: ObjectId::new(Backend::Azure, "container", "cross-l1"),
        offset: 6,
        len: 8,
    };

    assert_eq!(runtime.serve_range(&req).await.unwrap(), expected(6, 8));
    assert_eq!(calls.load(Ordering::SeqCst), 2);
    assert_eq!(runtime.l1_page_count(), 3);
    assert_eq!(runtime.l1_resident_bytes(), 12);

    assert_eq!(runtime.serve_range(&req).await.unwrap(), expected(6, 8));
    assert_eq!(
        calls.load(Ordering::SeqCst),
        2,
        "both blocks must be served from L1 after the first read"
    );
    assert!(metrics
        .render()
        .contains("talon_worker_cache_tier_hits_total{tier=\"l1\"} 2"));
    std::fs::remove_dir_all(root).ok();
}

#[tokio::test]
async fn backend_failure_does_not_populate_either_cache_tier() {
    let root = tmp_root();
    let backend = Arc::new(MockBackend {
        calls: AtomicUsize::new(0),
    });
    let runtime = runtime_l1(
        Arc::clone(&backend),
        WorkerMetrics::new(1024),
        &root,
        1024,
        16,
        4,
    );

    assert!(runtime.serve(&request("failure")).await.is_err());
    assert_eq!(runtime.inflight_loads(), 0);
    assert_eq!(runtime.block_count(), 0);
    assert_eq!(runtime.logical_resident_bytes(), 0);
    assert_eq!(runtime.l1_page_count(), 0);
    assert_eq!(runtime.l1_resident_bytes(), 0);
    std::fs::remove_dir_all(root).ok();
}
#[tokio::test]
async fn serve_uses_sendfile_on_a_resident_hit() {
    // First serve is a miss → in-memory Bytes (block just fetched). The
    // second serve of the same resident block returns a Sendfile handle over
    // exactly the requested sub-range, byte-for-byte (issue #179).
    let root = tmp_root();
    let backend = Arc::new(MockBackend {
        calls: AtomicUsize::new(0),
    });
    let runtime = runtime(Arc::clone(&backend), WorkerMetrics::new(1024), &root);

    // Miss: bytes path.
    match runtime.serve(&request("ok")).await.unwrap() {
        ServeOutcome::Bytes(b) => assert_eq!(b, Bytes::from_static(b"abcd")),
        ServeOutcome::Sendfile(_) | ServeOutcome::SendfileMany(_) => {
            panic!("first serve (miss) must be Bytes")
        }
    }

    // Hit: sendfile path, exact sub-range.
    let outcome = runtime.serve(&request("ok")).await.unwrap();
    assert_eq!(read_handle(outcome), b"abcd");
    // No second backend fetch.
    assert_eq!(backend.calls.load(Ordering::SeqCst), 1);
    std::fs::remove_dir_all(root).ok();
}

#[tokio::test]
async fn standalone_paged_store_retains_and_reclaims_a_fill() {
    use std::os::unix::fs::MetadataExt;

    let root = tempfile::tempdir().unwrap();
    let block_size = talon_core::WorkerConfig::default().block_size;
    let origin = Arc::new(MockBackend {
        calls: AtomicUsize::new(0),
    });
    let lock = Arc::new(crate::page_access_store::CacheRootLock::acquire(root.path()).unwrap());
    let service = crate::disk::catalog::service(lock).unwrap();
    let catalog = crate::disk::catalog::Catalog::with_service(
        &service,
        root.path(),
        crate::disk::catalog::transaction_budget(),
        None,
    )
    .unwrap();
    let store = WholeBlockStore::open_with_catalog(
        root.path(),
        Arc::new(crate::filesystem::fd_cache::FdCache::new(8)),
        catalog.clone(),
    )
    .unwrap();
    let runtime = WorkerRuntime::new_with_l1(
        store,
        Some(PagedBlockStore::open(root.path().join("paged"), 4096).unwrap()),
        Arc::new(catalog.index(0)),
        Arc::new(InFlightLoads::new()),
        origin.clone(),
        block_size,
        0,
        0,
        0,
        WorkerMetrics::new(0),
    );
    let request = RangeRequest {
        object: ObjectId::new(Backend::S3, "bucket", "ok"),
        offset: 0,
        len: 8,
    };
    let block = BlockId::new(request.object.clone(), 0, block_size, Version::new("v1"));
    let probe = CachedRangeRequest {
        object: request.object.clone(),
        version: block.version.clone(),
        offset: 0,
        len: 8,
    };
    let dir = runtime.paged.as_ref().unwrap().dir_for(&block);

    assert_eq!(
        runtime.serve_range(&request).await.unwrap(),
        &b"abcdefgh"[..]
    );
    let allocated = std::fs::metadata(dir.join("0.page")).unwrap().blocks() * 512;
    assert!(allocated > 0);
    assert_eq!(
        runtime.serve_cached(&probe).await.unwrap(),
        &b"abcdefgh"[..]
    );
    assert_eq!(
        runtime.serve_range(&request).await.unwrap(),
        &b"abcdefgh"[..]
    );
    assert_eq!(origin.calls.load(Ordering::SeqCst), 1);
    assert_eq!(runtime.resident_bytes(), allocated);
    assert_eq!(runtime.lru.total_bytes(), allocated);
    assert_eq!(runtime.index.page_count(), 1);
    assert_eq!(runtime.lru.len(), 1);

    // A journal checkpoint must continue to contain only journal-owned rows.
    runtime.store.checkpoint_catalog().await.unwrap();
    let candidates = runtime.lru.block_candidates(&block);
    assert_eq!(candidates.len(), 1);
    runtime.delete_object(&request.object).await.unwrap();
    assert!(!dir.exists());
    assert_eq!(runtime.index.page_count(), 0);
    assert_eq!(runtime.resident_bytes(), 0);
    assert_eq!(runtime.lru.total_bytes(), 0);
    assert!(runtime
        .serve_cached(&probe)
        .await
        .unwrap_err()
        .is::<CacheMiss>());
    assert_eq!(origin.calls.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn cache_only_probe_never_fetches_the_backend() {
    let root = tmp_root();
    let backend = Arc::new(MockBackend {
        calls: AtomicUsize::new(0),
    });
    let runtime = runtime(Arc::clone(&backend), WorkerMetrics::new(1024), &root);
    let probe = CachedRangeRequest {
        object: request("ok").object,
        version: Version::new("v1"),
        offset: 0,
        len: 4,
    };

    let miss = runtime.serve_cached(&probe).await.unwrap_err();
    assert!(miss.downcast_ref::<CacheMiss>().is_some());
    assert_eq!(backend.calls.load(Ordering::SeqCst), 0);

    assert_eq!(
        runtime.serve_range(&request("ok")).await.unwrap(),
        Bytes::from_static(b"abcd")
    );
    assert_eq!(backend.calls.load(Ordering::SeqCst), 1);
    assert_eq!(
        runtime.serve_cached(&probe).await.unwrap(),
        Bytes::from_static(b"abcd")
    );
    assert_eq!(backend.calls.load(Ordering::SeqCst), 1);

    let wrong_version = CachedRangeRequest {
        version: Version::new("different"),
        ..probe
    };
    let miss = runtime.serve_cached(&wrong_version).await.unwrap_err();
    assert!(miss.downcast_ref::<CacheMiss>().is_some());
    assert_eq!(backend.calls.load(Ordering::SeqCst), 1);
    std::fs::remove_dir_all(root).ok();
}

#[tokio::test]
async fn cache_admission_is_versioned_local_only_and_rejects_partial_blocks() {
    let root = tmp_root();
    let backend = Arc::new(MockBackend {
        calls: AtomicUsize::new(0),
    });
    let runtime = runtime(Arc::clone(&backend), WorkerMetrics::new(1024), &root);
    let object = request("admitted").object;
    let block = BlockId::new(object.clone(), 0, 8, Version::new("origin-v2"));
    let admission = CachedBlockPutRequest {
        block: block.clone(),
        object_len: 8,
        body_len: 8,
    };

    runtime
        .admit_cached_block(&admission, Bytes::from_static(b"gateway!"))
        .await
        .unwrap();
    assert_eq!(backend.calls.load(Ordering::SeqCst), 0);
    assert_eq!(
        runtime
            .serve_cached(&CachedRangeRequest {
                object: object.clone(),
                version: Version::new("origin-v2"),
                offset: 1,
                len: 4,
            })
            .await
            .unwrap(),
        Bytes::from_static(b"atew")
    );
    let wrong_version = runtime
        .serve_cached(&CachedRangeRequest {
            object: object.clone(),
            version: Version::new("other"),
            offset: 0,
            len: 1,
        })
        .await
        .unwrap_err();
    assert!(wrong_version.downcast_ref::<CacheMiss>().is_some());
    assert_eq!(backend.calls.load(Ordering::SeqCst), 0);

    let tail = CachedBlockPutRequest {
        block: BlockId::new(object.clone(), 8, 8, Version::new("origin-v2")),
        object_len: 11,
        body_len: 3,
    };
    runtime
        .admit_cached_block(&tail, Bytes::from_static(b"end"))
        .await
        .unwrap();
    assert_eq!(
        runtime
            .serve_cached(&CachedRangeRequest {
                object: object.clone(),
                version: Version::new("origin-v2"),
                offset: 8,
                len: 3,
            })
            .await
            .unwrap(),
        Bytes::from_static(b"end")
    );

    let invalid = [
        CachedBlockPutRequest {
            block: BlockId::new(object.clone(), 1, 8, Version::new("misaligned")),
            object_len: 9,
            body_len: 8,
        },
        CachedBlockPutRequest {
            block: BlockId::new(object.clone(), 8, 8, Version::new("partial")),
            object_len: 16,
            body_len: 7,
        },
        CachedBlockPutRequest {
            block: BlockId::new(object.clone(), 0, 4, Version::new("wrong-size")),
            object_len: 4,
            body_len: 4,
        },
    ];
    for request in invalid {
        assert!(runtime
            .admit_cached_block(&request, Bytes::from(vec![0; request.body_len as usize]))
            .await
            .is_err());
        assert!(runtime
            .serve_cached(&CachedRangeRequest {
                object: object.clone(),
                version: request.block.version,
                offset: request.block.offset,
                len: 1,
            })
            .await
            .is_err());
    }
    assert_eq!(runtime.block_count(), 2);
    assert_eq!(backend.calls.load(Ordering::SeqCst), 0);
    std::fs::remove_dir_all(root).ok();
}

#[tokio::test]
async fn serve_sendfile_serves_a_mid_block_subrange() {
    // A sub-range that does not start at 0 must open an fd at the right
    // offset, so the handle covers exactly [offset, offset+len).
    let root = tmp_root();
    let backend = Arc::new(MockBackend {
        calls: AtomicUsize::new(0),
    });
    let runtime = runtime(Arc::clone(&backend), WorkerMetrics::new(1024), &root);

    // Warm the block (returns b"abcdefgh").
    let _ = runtime.serve(&request("ok")).await.unwrap();
    // Request bytes [3, 7) of the same block: "defg".
    let req = RangeRequest {
        object: ObjectId::new(Backend::Azure, "container", "ok"),
        offset: 3,
        len: 4,
    };
    let outcome = runtime.serve(&req).await.unwrap();
    assert_eq!(read_handle(outcome), b"defg");
    std::fs::remove_dir_all(root).ok();
}

#[tokio::test]
async fn serve_falls_back_to_bytes_across_block_boundary() {
    // A read spanning two blocks cannot be a single-fd sendfile; it must
    // stitch in memory and return Bytes even when both blocks are resident.
    let root = tmp_root();
    let runtime = runtime_with(
        Arc::new(RampBackend { block_size: 8 }),
        WorkerMetrics::new(1024),
        &root,
        8,
    );
    // [6, 14) spans block0 [0,8) and block1 [8,16).
    let req = RangeRequest {
        object: ObjectId::new(Backend::Azure, "container", "ramp"),
        offset: 6,
        len: 8,
    };
    match runtime.serve(&req).await.unwrap() {
        ServeOutcome::Bytes(b) => assert_eq!(b, expected(6, 8)),
        ServeOutcome::Sendfile(_) | ServeOutcome::SendfileMany(_) => {
            panic!("boundary-spanning read must be Bytes")
        }
    }
    std::fs::remove_dir_all(root).ok();
}
struct StreamPutBackend {
    uploaded: std::sync::Mutex<Option<(u64, u8)>>,
}

#[async_trait]
impl BackendStore for StreamPutBackend {
    async fn fetch_range(&self, _object: &ObjectId, _offset: u64, _len: u64) -> Result<Bytes> {
        Ok(Bytes::new())
    }

    async fn head(&self, _object: &ObjectId) -> Result<ObjectStat> {
        Ok(ObjectStat {
            len: 0,
            version: Version::new("stream-v1"),
        })
    }

    async fn put_file(&self, _object: &ObjectId, path: &Path, len: u64) -> Result<Version> {
        let file = std::fs::File::open(path).unwrap();
        let mut tail = [0u8; 1];
        file.read_exact_at(&mut tail, len - 1).unwrap();
        *self.uploaded.lock().unwrap() = Some((len, tail[0]));
        Ok(Version::new("stream-v1"))
    }
}

#[tokio::test]
async fn large_staged_write_streams_without_entering_single_block_cache() {
    let root = tmp_root();
    let backend = Arc::new(StreamPutBackend {
        uploaded: std::sync::Mutex::new(None),
    });
    let metrics = WorkerMetrics::new(1024);
    let runtime = runtime_with(Arc::clone(&backend), metrics.clone(), &root, 8);
    let staged = tempfile::NamedTempFile::new().unwrap();
    staged.as_file().set_len(4097).unwrap();
    staged.as_file().write_all_at(b"x", 4096).unwrap();
    let object = ObjectId::new(Backend::S3, "bucket", "large.bin");

    let version = runtime
        .write_object_file(&object, staged.path(), 4097)
        .await
        .unwrap();

    assert_eq!(version, Version::new("stream-v1"));
    assert_eq!(*backend.uploaded.lock().unwrap(), Some((4097, b'x')));
    assert_eq!(runtime.block_count(), 0);
    assert!(metrics
        .render()
        .contains("talon_worker_backend_write_bytes_total{backend=\"azure\"} 4097"));
    std::fs::remove_dir_all(root).ok();
}

#[tokio::test]
async fn cross_block_read_stitches_multiple_blocks() {
    // block_size 8; read [6, 14) spans blocks [0,8) and [8,16), so it must
    // stitch two per-block fetches into one 8-byte contiguous result.
    let root = tmp_root();
    let runtime = runtime_with(
        Arc::new(RampBackend { block_size: 8 }),
        WorkerMetrics::new(1024),
        &root,
        8,
    );
    let req = RangeRequest {
        object: ObjectId::new(Backend::Azure, "container", "ramp"),
        offset: 6,
        len: 8,
    };
    let got = runtime.serve_range(&req).await.unwrap();
    assert_eq!(got.len(), 8);
    assert_eq!(got, expected(6, 8));
    assert_eq!(runtime.block_count(), 2);
    std::fs::remove_dir_all(root).ok();
}

#[tokio::test]
async fn read_spanning_three_blocks_is_contiguous() {
    let root = tmp_root();
    let runtime = runtime_with(
        Arc::new(RampBackend { block_size: 8 }),
        WorkerMetrics::new(1024),
        &root,
        8,
    );
    // [4, 22): tail of block0, all of block1, head of block2.
    let req = RangeRequest {
        object: ObjectId::new(Backend::Azure, "container", "ramp"),
        offset: 4,
        len: 18,
    };
    let got = runtime.serve_range(&req).await.unwrap();
    assert_eq!(got, expected(4, 18));
    assert_eq!(runtime.block_count(), 3);
    std::fs::remove_dir_all(root).ok();
}

#[tokio::test]
async fn single_block_read_still_works() {
    let root = tmp_root();
    let runtime = runtime_with(
        Arc::new(RampBackend { block_size: 8 }),
        WorkerMetrics::new(1024),
        &root,
        8,
    );
    let req = RangeRequest {
        object: ObjectId::new(Backend::Azure, "container", "ramp"),
        offset: 2,
        len: 4,
    };
    let got = runtime.serve_range(&req).await.unwrap();
    assert_eq!(got, expected(2, 4));
    assert_eq!(runtime.block_count(), 1);
    std::fs::remove_dir_all(root).ok();
}

/// A backend that counts calls and is slow enough that concurrent misses
/// overlap, so the dedup path is actually exercised.
struct SlowCountingBackend {
    calls: Arc<AtomicUsize>,
}

#[async_trait]
impl BackendStore for SlowCountingBackend {
    async fn fetch_range(&self, _object: &ObjectId, _offset: u64, _len: u64) -> Result<Bytes> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
        Ok(Bytes::from_static(b"abcdefgh"))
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
        Ok(ObjectStat {
            len: 8,
            version: Version::new("v1"),
        })
    }
}

#[tokio::test]
async fn concurrent_misses_trigger_a_single_backend_fetch() {
    // Many simultaneous misses for the same block must dedup to one backend
    // fetch; the followers wait for the leader and serve from cache (#113).
    let root = tmp_root();
    let calls = Arc::new(AtomicUsize::new(0));
    let backend = Arc::new(SlowCountingBackend {
        calls: Arc::clone(&calls),
    });
    let runtime = Arc::new(runtime_with(backend, WorkerMetrics::new(1024), &root, 8));

    let mut tasks = Vec::new();
    for _ in 0..16 {
        let runtime = Arc::clone(&runtime);
        tasks.push(tokio::spawn(async move {
            runtime.serve_range(&request("ok")).await.unwrap()
        }));
    }
    for t in tasks {
        assert_eq!(t.await.unwrap(), Bytes::from_static(b"abcd"));
    }
    assert_eq!(
        calls.load(Ordering::SeqCst),
        1,
        "concurrent misses must dedup to one backend fetch"
    );
    assert_eq!(runtime.block_count(), 1);
    std::fs::remove_dir_all(root).ok();
}

#[tokio::test]
async fn backend_error_is_counted_and_clears_inflight_state() {
    let root = tmp_root();
    let backend = Arc::new(MockBackend {
        calls: AtomicUsize::new(0),
    });
    let metrics = WorkerMetrics::new(1024);
    let runtime = runtime(backend, metrics.clone(), &root);

    assert!(runtime.serve_range(&request("failure")).await.is_err());
    assert_eq!(runtime.inflight_loads(), 0);
    assert!(metrics
        .render()
        .contains("talon_worker_backend_fetch_errors_total{backend=\"azure\"} 1"));
    std::fs::remove_dir_all(root).ok();
}
#[tokio::test]
async fn capacity_enforcement_evicts_coldest_blocks() {
    // Each distinct object is one 8-byte block. With room for two allocated files, reading
    // three distinct objects must leave only two resident: committing the
    // third evicts the coldest block back under capacity (issue #159).
    let root = tmp_root();
    let backend = Arc::new(RampBackend { block_size: 8 });
    let metrics = WorkerMetrics::new(1024);
    let runtime = WorkerRuntime::new(
        WholeBlockStore::open(&root).unwrap(),
        Arc::new(BlockIndex::new()),
        Arc::new(InFlightLoads::new()),
        Arc::clone(&backend) as Arc<dyn BackendStore>,
        8,
        2 * disk_unit(), // capacity: two allocated data files
        metrics.clone(),
    );

    let read = |name: &str| RangeRequest {
        object: ObjectId::new(Backend::Azure, "c", name),
        offset: 0,
        len: 8,
    };
    // Read three distinct objects; their disk allocations exceed the cap.
    for name in ["a", "b", "c"] {
        let _ = runtime.serve_range(&read(name)).await.unwrap();
    }
    // Only two allocated files fit under the cap.
    assert_eq!(runtime.block_count(), 2, "cache must stay under capacity");
    assert_eq!(runtime.resident_bytes(), 2 * disk_unit());
    // At least one eviction was recorded.
    assert!(metrics.render().contains("talon_worker_evictions_total 1"));
    std::fs::remove_dir_all(root).ok();
}

#[tokio::test]
async fn zero_capacity_disables_eviction() {
    // capacity_bytes == 0 means unbounded: no block is ever evicted.
    let root = tmp_root();
    let backend = Arc::new(RampBackend { block_size: 8 });
    let runtime = WorkerRuntime::new(
        WholeBlockStore::open(&root).unwrap(),
        Arc::new(BlockIndex::new()),
        Arc::new(InFlightLoads::new()),
        Arc::clone(&backend) as Arc<dyn BackendStore>,
        8,
        0,
        WorkerMetrics::new(1024),
    );
    for name in ["a", "b", "c", "d"] {
        let req = RangeRequest {
            object: ObjectId::new(Backend::Azure, "c", name),
            offset: 0,
            len: 8,
        };
        let _ = runtime.serve_range(&req).await.unwrap();
    }
    assert_eq!(runtime.block_count(), 4, "no eviction with zero capacity");
    std::fs::remove_dir_all(root).ok();
}
