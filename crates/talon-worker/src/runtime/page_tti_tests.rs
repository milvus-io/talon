use super::*;
use crate::filesystem::page_access_shard::Address;
use bytes::Bytes;
use std::sync::atomic::{AtomicUsize, Ordering};
use talon_core::ObjectStat;

#[derive(Default)]
struct Origin {
    fetches: AtomicUsize,
}
#[async_trait::async_trait]
impl BackendStore for Origin {
    async fn fetch_range_if_match(
        &self,
        object: &ObjectId,
        offset: u64,
        len: u64,
        if_match: Option<&Version>,
    ) -> talon_core::Result<Bytes> {
        if let Some(expected) = if_match {
            if expected.as_str() != "v1" {
                return Err(Error::VersionMismatch {
                    expected: expected.0.clone(),
                    found: "v1".into(),
                });
            }
        }
        self.fetch_range(object, offset, len).await
    }

    async fn fetch_range(&self, _: &ObjectId, offset: u64, len: u64) -> talon_core::Result<Bytes> {
        self.fetches.fetch_add(1, Ordering::SeqCst);
        Ok(Bytes::from(
            (offset..offset + len)
                .map(|i| (i % 251) as u8)
                .collect::<Vec<_>>(),
        ))
    }
    async fn head(&self, _: &ObjectId) -> talon_core::Result<ObjectStat> {
        Ok(ObjectStat {
            len: 1024,
            version: Version::new("v1"),
        })
    }
}
fn object() -> ObjectId {
    ObjectId::new(Backend::S3, "bucket", "object")
}
fn id() -> BlockId {
    BlockId::new(object(), 0, 256, Version::new("v1"))
}
fn request(offset: u64, len: u64) -> RangeRequest {
    RangeRequest {
        object: object(),
        offset,
        len,
    }
}
fn runtime(root: &Path, l1: bool, capacity: u64, tti: u64) -> WorkerRuntime {
    runtime_with_paged_store(root, l1, capacity)
        .with_page_gc(PageGcConfig {
            tti_ms: tti,
            checkpoint_interval_ms: 10,
            ..Default::default()
        })
        .unwrap()
}

fn runtime_with_paged_store(root: &Path, l1: bool, capacity: u64) -> WorkerRuntime {
    let capacity = capacity.div_ceil(16) * disk_unit();
    let paged = PagedBlockStore::open(root.join("paged"), 16).unwrap();
    let index = Arc::new(BlockIndex::new());
    for entry in paged.scan_allocated().unwrap() {
        index.commit_stored(entry);
    }
    WorkerRuntime::new_with_l1(
        WholeBlockStore::open(root.join("whole")).unwrap(),
        Some(paged),
        index,
        Arc::new(InFlightLoads::new()),
        Arc::new(Origin::default()),
        256,
        capacity,
        if l1 { 256 } else { 0 },
        16,
        WorkerMetrics::new(capacity),
    )
}
async fn collect_all(r: &WorkerRuntime) -> u64 {
    let report = r.gc_once().await;
    assert!(report.completed_scan, "one invocation must finish the scan");
    report.bytes
}

#[tokio::test]
async fn gc_scans_all_pages_despite_batch_limits_and_restarts_from_the_beginning() {
    let root = tempfile::tempdir().unwrap();
    let mut r = runtime(root.path(), false, 0, 100);
    r.page_gc_config.scan_batch_size = 1;
    r.page_gc_config.delete_batch_size = 1;
    r.page_clock.set(10000);
    // No data files are needed for a pass that only checks unexpired metadata.
    let count = 65_537;
    let mut wide = id();
    wide.block_size = count;
    let state = r.page_lifecycle.block(&wide);
    for page in 0..count {
        state.register_fixture(PageIndex(page), Some(10000), 10000, false);
    }
    for _ in 0..2 {
        let report = r.gc_once().await;
        assert!(report.completed_scan);
        assert_eq!(report.checked, count as usize);
        assert_eq!(report.reclaimed, 0);
    }
}

#[tokio::test]
async fn scheduled_page_scan_keeps_a_cursor_and_bounded_candidates() {
    let root = tempfile::tempdir().unwrap();
    let r = runtime(root.path(), false, 0, 100);
    r.page_clock.set(10000);
    let mut wide = id();
    wide.block_size = 10_000;
    let state = r.page_lifecycle.block(&wide);
    for page in 0..10_000 {
        state.register_fixture(PageIndex(page), Some(10000), 10000, false);
    }
    let first = r.gc_next_batch().await;
    assert!(!first.completed_scan);
    assert!(first.checked <= 4096);
    let mut checked = first.checked;
    loop {
        let report = r.gc_next_batch().await;
        checked += report.checked;
        if report.completed_scan {
            break;
        }
    }
    assert_eq!(
        checked, 10000,
        "a continuation must resume, not rescan the prefix"
    );
    let (candidates, stats) =
        r.page_lifecycle
            .scan(&mut ScanCursor::default(), 4096, 20000, Some(100), 64);
    assert_eq!(candidates.len(), 64);
    assert!(!stats.completed);
}

#[tokio::test]
async fn disabled_tti_still_records_access_and_checkpoints() {
    for l1 in [false, true] {
        let root = tempfile::tempdir().unwrap();
        let r = runtime(root.path(), l1, 0, 0);
        r.page_clock.set(10000);
        r.serve_range(&request(0, 32)).await.unwrap();
        let block = r.page_lifecycle.get(&id()).unwrap();
        assert_eq!(r.checkpoint_access_times().await.blocks, 1);
        r.page_clock.set(20000);
        assert_eq!(r.page_access_time(), Some(20000));
        assert_eq!(
            r.serve_range(&request(0, 16)).await.unwrap(),
            Bytes::from((0u8..16).collect::<Vec<_>>())
        );
        assert!(matches!(
            r.serve(&request(0, 32)).await.unwrap(),
            ServeOutcome::SendfileMany(_)
        ));
        assert_eq!(block.last_access(0), Some(20000));
        assert_eq!(r.checkpoint_access_times().await.blocks, 1);
        assert_eq!(r.gc_once().await.reclaimed, 0);
    }
}

#[tokio::test]
#[allow(clippy::await_holding_lock)] // Deliberately prove the clean path does not acquire this lock.
async fn clean_checkpoint_does_not_traverse_page_states() {
    let root = tempfile::tempdir().unwrap();
    let r = runtime(root.path(), false, 0, 1000);
    r.serve_range(&request(0, 16)).await.unwrap();
    assert_eq!(r.checkpoint_access_times().await.blocks, 1);
    let block = r.page_lifecycle.block(&id());
    let rows = block.hold_rows();
    let held = rows.write().unwrap();
    let result =
        tokio::time::timeout(Duration::from_millis(500), r.checkpoint_access_times()).await;
    drop(held);
    let report = result.expect("a clean checkpoint must not lock resident page states");
    assert_eq!(report.blocks, 0);
    assert_eq!(report.bytes, 0);
}

fn checkpoint_block(shard: usize) -> BlockId {
    (0..)
        .map(|offset| BlockId {
            offset: offset * 4096,
            block_size: 4096,
            ..id()
        })
        .find(|block| crate::filesystem::storage_address::disk_shard(block) == shard)
        .unwrap()
}

#[tokio::test]
async fn checkpoint_membership_scheduled_full_ticks_share_sparse_inventory() {
    use crate::disk::catalog::{Operation, StoreKind};

    const HISTORICAL_SLOTS: u64 = 8192;
    let root = tempfile::tempdir().unwrap();
    let directory = Arc::new(std::sync::RwLock::new(crate::index::Directory::default()));
    directory.write().unwrap().attach(16);
    let r = WorkerRuntime::new_with_l1(
        WholeBlockStore::open(root.path().join("whole")).unwrap(),
        Some(PagedBlockStore::open(root.path().join("paged"), 16).unwrap()),
        Arc::new(BlockIndex::from_catalog(directory.clone())),
        Arc::new(InFlightLoads::new()),
        Arc::new(Origin::default()),
        4096,
        0,
        0,
        16,
        WorkerMetrics::new(0),
    )
    .with_page_gc(PageGcConfig::default())
    .unwrap();
    r.page_clock.set(20_000);
    let early = checkpoint_block(0);
    let later = checkpoint_block(1);
    let admit = |block, now| {
        directory.write().unwrap().apply(
            block,
            StoreKind::Paged,
            &Operation::Put { page: 0, len: 4096 },
            None,
            Some(512),
        );
        r.page_lifecycle
            .block(block)
            .register(PageIndex(0), Some(now), now, true);
        std::fs::create_dir_all(r.paged.as_ref().unwrap().dir_for(block).parent().unwrap())
            .unwrap();
    };
    admit(&early, 10_000);
    let filler = |offset| BlockId { offset, ..id() };
    {
        let mut rows = directory.write().unwrap();
        for offset in 0..HISTORICAL_SLOTS {
            rows.apply(
                &filler(offset),
                StoreKind::Whole,
                &Operation::PutWhole { len: 1 },
                None,
                Some(512),
            );
        }
        for offset in 0..HISTORICAL_SLOTS - 64 {
            rows.apply(
                &filler(offset),
                StoreKind::Whole,
                &Operation::DeleteBlock,
                None,
                None,
            );
        }
    }
    let ceiling = r.index.policy_scan_ceiling();
    assert_eq!(ceiling, HISTORICAL_SLOTS as usize + 1);
    let first = r.checkpoint_next_shard().await;
    let first_work = r.page_lifecycle.checkpoint_inventory_work();

    // The preceding tick could not inventory this new paged member in a
    // reused hole. Its first full scheduled checkpoint must still include it.
    admit(&later, 20_000);
    assert_eq!(r.index.policy_scan_ceiling(), ceiling);
    let second = r.checkpoint_next_shard().await;
    let second_work = r.page_lifecycle.checkpoint_inventory_work();
    eprintln!("scheduled directory visits/locks first={first_work:?} cumulative={second_work:?}");
    for report in [first, second] {
        assert_eq!(report.failures, 0);
        assert_eq!(report.blocks, 1);
        assert!(report.bytes > 0);
    }
    assert_eq!(first_work, (65, 2));
    assert_eq!(second_work, first_work);
    let dir = r.paged.as_ref().unwrap().dir_for(&later);
    let shard =
        crate::filesystem::page_access_shard::load(dir.parent().unwrap(), 1, 16, 20_000).unwrap();
    assert_eq!(
        shard.records[&Address::standalone(&later)].records,
        [(0, 20_000)].into()
    );
}

#[tokio::test]
async fn scheduled_checkpoint_keeps_inventory_across_shard_failures() {
    use crate::page_access_store::CacheRootLock;
    use talon_core::WorkerConfig;

    let root = tempfile::tempdir().unwrap();
    let config = WorkerConfig {
        small_object_threshold_bytes: 0,
        block_size: 4096,
        l2_page_size_bytes: 4096,
        backend: Some("s3".into()),
        page_tti_hours: 0,
        ..Default::default()
    };
    let open = || {
        Worker::open_namespaces(
            &config,
            Arc::new(CacheRootLock::acquire(root.path()).unwrap()),
            Arc::new(Origin::default()),
            WorkerMetrics::new(config.capacity_bytes),
        )
        .unwrap()
    };
    let worker = open();
    let paged = worker.paged.as_ref().unwrap();
    let blocks = [
        checkpoint_block(0),
        checkpoint_block(1),
        checkpoint_block(2),
    ];
    let ages = [10_000, 20_000, 30_000];
    let payload = Bytes::from(vec![0x5a; 4096]);
    for (block, age) in blocks.iter().zip(ages) {
        worker.page_clock.set(age);
        worker
            .commit_fetched_page(block, PageIndex(0), 4096, payload.clone())
            .await
            .unwrap();
    }
    let blocked_paths = [&blocks[0], &blocks[1]].map(|block| {
        let dir = paged.dir_for(block);
        let path = dir
            .parent()
            .unwrap()
            .join(crate::filesystem::page_access_shard::FILE_NAME);
        std::fs::create_dir(&path).unwrap();
        path
    });
    for block in &blocks[..2] {
        let failed = worker.checkpoint_next_shard().await;
        assert_eq!((failed.blocks, failed.failures), (0, 1));
        assert!(worker.page_lifecycle.get(block).unwrap().dirty().is_some());
    }
    let success = worker.checkpoint_next_shard().await;
    assert_eq!((success.blocks, success.failures), (1, 0));
    assert_eq!(worker.page_lifecycle.checkpoint_inventory_work(), (3, 1));

    for path in blocked_paths {
        std::fs::remove_dir(path).unwrap();
    }
    let retry = worker.checkpoint_access_times().await;
    assert_eq!((retry.blocks, retry.failures), (2, 0));
    worker.drain_page_mutations().await;
    drop(worker);

    let reopened = open();
    for (block, age) in blocks.iter().zip(ages) {
        assert_eq!(
            reopened.page_lifecycle.get(block).unwrap().last_access(0),
            Some(age)
        );
        assert_eq!(
            reopened
                .cached_page(block, PageIndex(0), 4096)
                .await
                .unwrap(),
            Some(payload.clone()),
        );
    }
}

#[tokio::test]
async fn checkpoint_membership_explicit_flush_includes_admission_before_later_gate() {
    use crate::page_access_store::CacheRootLock;
    use talon_core::WorkerConfig;

    let root = tempfile::tempdir().unwrap();
    let config = WorkerConfig {
        small_object_threshold_bytes: 0,
        block_size: 4096,
        l2_page_size_bytes: 4096,
        backend: Some("s3".into()),
        page_tti_hours: 0,
        ..Default::default()
    };
    let open = || {
        Worker::open_namespaces(
            &config,
            Arc::new(CacheRootLock::acquire(root.path()).unwrap()),
            Arc::new(Origin::default()),
            WorkerMetrics::new(config.capacity_bytes),
        )
        .unwrap()
    };
    let r = open();
    assert!(r.index.uses_catalog());
    let early = checkpoint_block(0);
    let later = checkpoint_block(1);
    let body = Bytes::from(vec![0x5a; 4096]);
    r.page_clock.set(10_000);
    r.commit_fetched_page(&early, PageIndex(0), 4096, body.clone())
        .await
        .unwrap();
    let ceiling = r.index.policy_scan_ceiling();
    let gate = r.page_lifecycle.checkpoint_gate(1);
    let held = gate.lock().await;
    let worker = r.clone();
    let flush = tokio::spawn(async move { worker.checkpoint_access_times().await });
    tokio::time::timeout(Duration::from_secs(10), async {
        while r.page_lifecycle.checkpoint_start(0).2 {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();

    r.page_clock.set(20_000);
    r.commit_fetched_page(&later, PageIndex(0), 4096, body.clone())
        .await
        .unwrap();
    assert_eq!(r.index.policy_scan_ceiling(), ceiling + 1);
    drop(held);
    let report = flush.await.unwrap();
    assert_eq!(report.failures, 0);
    r.drain_page_mutations().await;
    drop(r);

    // Reopen without another flush. The later page's exact age must come
    // from this flush, and the catalog must still locate its payload.
    let restarted = open();
    let block = restarted.page_lifecycle.get(&later).unwrap();
    assert_eq!(block.last_access(0), Some(20_000));
    assert_eq!(report.blocks, 2);
    assert_eq!(
        restarted
            .cached_page(&later, PageIndex(0), 4096)
            .await
            .unwrap(),
        Some(body),
    );
}

#[tokio::test]
async fn access_only_checkpoint_failure_retries_without_structural_changes() {
    let root = tempfile::tempdir().unwrap();
    let r = runtime(root.path(), false, 0, 1000);
    r.page_clock.set(10000);
    r.serve_range(&request(0, 16)).await.unwrap();
    assert_eq!(r.checkpoint_access_times().await.blocks, 1);
    let block = r.page_lifecycle.get(&id()).unwrap();
    r.page_clock.set(10100);
    r.serve_range(&request(0, 1)).await.unwrap();
    assert_eq!(block.dirty(), Some((10100, false)));
    let dir = r.paged.as_ref().unwrap().dir_for(&id());
    let path = dir
        .parent()
        .unwrap()
        .join(crate::filesystem::page_access_shard::LOG_NAME);
    std::fs::remove_file(&path).unwrap();
    std::fs::create_dir(&path).unwrap();
    assert_eq!(r.checkpoint_access_times().await.failures, 1);
    assert_eq!(block.dirty().map(|(since, _)| since), Some(10100));
    std::fs::remove_dir(&path).unwrap();
    assert_eq!(r.checkpoint_access_times().await.blocks, 1);
    assert_eq!(block.dirty().map(|(since, _)| since), None);
    let recovered = crate::filesystem::page_access_shard::load(
        dir.parent().unwrap(),
        crate::filesystem::storage_address::disk_shard(&id()),
        16,
        10100,
    )
    .unwrap();
    assert_eq!(
        recovered.records[&Address::standalone(&id())].records[&0],
        10100
    );
    // Coalescing a durable timestamp must not schedule another shard rewrite.
    r.serve_range(&request(0, 1)).await.unwrap();
    assert_eq!(r.checkpoint_access_times().await.blocks, 0);
}

#[tokio::test]
async fn tti_strict_boundary_and_l1_l2_access_refresh_only_touched_page() {
    for l1 in [false, true] {
        let root = tempfile::tempdir().unwrap();
        let r = runtime(root.path(), l1, 0, 100);
        r.page_clock.set(10000);
        r.serve_range(&request(0, 32)).await.unwrap();
        r.page_clock.set(10100);
        assert_eq!(collect_all(&r).await, 0);
        r.serve_range(&request(16, 1)).await.unwrap();
        r.page_clock.set(10101);
        assert_eq!(collect_all(&r).await, 16);
        assert!(!r.paged.as_ref().unwrap().has_page(&id(), PageIndex(0)));
        assert!(r.paged.as_ref().unwrap().has_page(&id(), PageIndex(1)));
        assert_eq!(r.lru.total_bytes(), disk_unit());
        assert_eq!(r.logical_resident_bytes(), 16);
        assert!(!r.l1.contains_page(&id(), PageIndex(0)));
    }
}

#[tokio::test]
async fn sendfile_refresh_and_open_handle_survives_gc() {
    use std::os::unix::fs::FileExt;
    let root = tempfile::tempdir().unwrap();
    let r = runtime(root.path(), false, 0, 100);
    r.page_clock.set(10000);
    r.serve_range(&request(0, 32)).await.unwrap();
    r.page_clock.set(10099);
    let ServeOutcome::SendfileMany(handles) = r.serve(&request(0, 32)).await.unwrap() else {
        panic!("expected paged sendfile");
    };
    r.page_clock.set(10101);
    assert_eq!(collect_all(&r).await, 0);
    r.page_clock.set(10200);
    assert_eq!(collect_all(&r).await, 32);
    for (i, handle) in handles.iter().enumerate() {
        let f = std::fs::File::from(handle.fd.as_ref().try_clone().unwrap());
        let mut bytes = [0u8; 16];
        f.read_exact_at(&mut bytes, handle.offset).unwrap();
        assert_eq!(
            bytes.as_slice(),
            &(i as u8 * 16..i as u8 * 16 + 16).collect::<Vec<_>>()
        );
    }
    assert_eq!(r.logical_resident_bytes(), 0);
}

#[tokio::test]
async fn restart_and_failback_never_renew_missing_or_old_access() {
    let root = tempfile::tempdir().unwrap();
    let r = runtime(root.path(), false, 0, 100);
    r.page_clock.set(10000);
    r.serve_range(&request(0, 32)).await.unwrap();
    assert_eq!(r.checkpoint_access_times().await.blocks, 1);
    // This access is intentionally lost on restart.
    r.page_clock.set(20000);
    r.serve_range(&request(0, 1)).await.unwrap();
    drop(r);
    for _ in 0..3 {
        let r = runtime(root.path(), false, 0, 100);
        let state = r.page_lifecycle.get(&id()).unwrap();
        assert_eq!(state.last_access(0), Some(10000));
    }
    let r = runtime(root.path(), false, 0, 100);
    assert_eq!(collect_all(&r).await, 32);
    assert_eq!(
        r.serve_range(&request(0, 1)).await.unwrap(),
        Bytes::from_static(&[0])
    );
    // A second worker on a different disk starts cold and can fetch independently.
    let other = tempfile::tempdir().unwrap();
    let failover = runtime(other.path(), false, 0, 100);
    assert_eq!(failover.logical_resident_bytes(), 0);
    failover.serve_range(&request(0, 1)).await.unwrap();
    assert_eq!(failover.logical_resident_bytes(), 16);
}

#[tokio::test]
async fn no_checkpoint_corrupt_checkpoint_and_disabled_tti() {
    let root = tempfile::tempdir().unwrap();
    let r = runtime(root.path(), false, 0, 0);
    r.serve_range(&request(0, 16)).await.unwrap();
    assert_eq!(r.gc_once().await.reclaimed, 0);
    drop(r);
    let r = runtime(root.path(), false, 0, 100);
    assert_eq!(collect_all(&r).await, 16);
    r.serve_range(&request(0, 16)).await.unwrap();
    r.checkpoint_access_times().await;
    let dir = r.paged.as_ref().unwrap().dir_for(&id());
    drop(r);
    std::fs::write(dir.parent().unwrap().join("access.shard"), b"torn").unwrap();
    let r = runtime(root.path(), false, 0, 100);
    assert_eq!(collect_all(&r).await, 16);
}

#[tokio::test]
async fn unknown_page_can_be_accessed_before_claim_and_cache_only_never_fetches() {
    let root = tempfile::tempdir().unwrap();
    let r = runtime(root.path(), false, 0, 0);
    r.serve_range(&request(0, 16)).await.unwrap();
    drop(r);
    let r = runtime(root.path(), false, 0, 100);
    let cached = CachedRangeRequest {
        object: object(),
        version: Version::new("v1"),
        offset: 0,
        len: 1,
    };
    r.serve_cached(&cached).await.unwrap();
    assert_eq!(collect_all(&r).await, 0);
    let now = r.page_clock.now();
    r.page_clock.set(now + 101);
    collect_all(&r).await;
    assert!(r
        .serve_cached(&cached)
        .await
        .unwrap_err()
        .downcast_ref::<CacheMiss>()
        .is_some());
}

#[tokio::test]
async fn unlink_failure_keeps_accounting_and_later_touch_cancels_retry() {
    let root = tempfile::tempdir().unwrap();
    let r = runtime(root.path(), true, 0, 100);
    r.page_clock.set(10000);
    r.serve_range(&request(0, 16)).await.unwrap();
    let path = r.paged.as_ref().unwrap().dir_for(&id()).join("0.page");
    std::fs::remove_file(&path).unwrap();
    std::fs::create_dir(&path).unwrap();
    r.page_clock.set(10101);
    assert_eq!(collect_all(&r).await, 0);
    assert_eq!(r.logical_resident_bytes(), 16);
    assert_eq!(r.lru.total_bytes(), disk_unit());
    r.serve_range(&request(0, 1)).await.unwrap(); // L1 renews after failed unlink.
    assert_eq!(collect_all(&r).await, 0);
    std::fs::remove_dir(&path).unwrap();
    std::fs::write(&path, [0u8; 16]).unwrap();
    r.page_clock.set(10202);
    assert_eq!(collect_all(&r).await, 16);
}

#[tokio::test]
async fn checkpoint_failure_retries_and_does_not_recreate_empty_directory() {
    let root = tempfile::tempdir().unwrap();
    let r = runtime(root.path(), false, 0, 100);
    r.page_clock.set(10000);
    r.serve_range(&request(0, 16)).await.unwrap();
    let dir = r.paged.as_ref().unwrap().dir_for(&id());
    std::fs::create_dir(dir.parent().unwrap().join("access.shard")).unwrap();
    assert_eq!(r.checkpoint_access_times().await.failures, 1);
    assert!(r.page_lifecycle.get(&id()).unwrap().dirty().is_some());
    std::fs::remove_dir(dir.parent().unwrap().join("access.shard")).unwrap();
    assert_eq!(r.checkpoint_access_times().await.blocks, 1);
    r.page_clock.set(10101);
    collect_all(&r).await;
    assert_eq!(r.checkpoint_access_times().await.blocks, 0);
    assert!(!dir.exists());
}

#[tokio::test]
async fn read_pin_blocks_tti_and_capacity_until_resource_is_obtained() {
    let root = tempfile::tempdir().unwrap();
    let mut r = runtime(root.path(), false, 0, 100);
    r.page_clock.set(10000);
    r.serve_range(&request(0, 16)).await.unwrap();
    let state = r.page_lifecycle.get(&id()).unwrap();
    let read = state.acquire(PageIndex(0)).unwrap();
    r.page_clock.set(10101);
    assert_eq!(collect_all(&r).await, 0);
    r.capacity_bytes = 1;
    r.enforce_capacity().await;
    assert_eq!(r.logical_resident_bytes(), 16);
    drop(read);
    r.enforce_capacity().await;
    assert_eq!(r.logical_resident_bytes(), 0);
    assert_eq!(collect_all(&r).await, 0);
    assert_eq!(r.lru.total_bytes(), 0);
}

#[tokio::test]
async fn full_gc_ignores_deletion_batch_limit_and_preserves_concurrent_sibling_commit() {
    let root = tempfile::tempdir().unwrap();
    let mut r = runtime(root.path(), false, 0, 100);
    r.page_gc_config.delete_batch_size = 1;
    r.page_clock.set(10000);
    r.serve_range(&request(0, 48)).await.unwrap();
    r.page_clock.set(10101);
    let request = request(48, 16);
    let (report, data) = tokio::join!(r.gc_once(), r.serve_range(&request));
    assert!(report.completed_scan);
    assert_eq!(report.reclaimed, 3);
    assert_eq!(data.unwrap().len(), 16);
    assert!(r.paged.as_ref().unwrap().has_page(&id(), PageIndex(3)));
    assert_eq!(r.resident_bytes(), r.lru.total_bytes());
    assert_eq!(r.logical_resident_bytes(), 16);
}

#[tokio::test]
async fn cancelling_request_cannot_split_commit_transaction() {
    let root = tempfile::tempdir().unwrap();
    let r = runtime(root.path(), false, 0, 100);
    let state = r.page_lifecycle.block(&id());
    let gate = state.lock().await;
    let task = {
        let r = r.clone();
        tokio::spawn(async move {
            r.commit_fetched_page(&id(), PageIndex(0), 256, Bytes::from_static(&[7; 16]))
                .await
        })
    };
    for _ in 0..100 {
        if r.page_mutations.active_count() > 0 {
            break;
        }
        tokio::task::yield_now().await;
    }
    assert!(r.page_mutations.active_count() > 0);
    task.abort();
    let _ = task.await;
    drop(gate);
    r.drain_page_mutations().await;
    assert!(r.paged.as_ref().unwrap().has_page(&id(), PageIndex(0)));
    assert_eq!(r.logical_resident_bytes(), 16);
    assert_eq!(r.lru.total_bytes(), disk_unit());
}

#[tokio::test]
async fn full_admission_over_partial_pages_preserves_form_and_covers_body() {
    let root = tempfile::tempdir().unwrap();
    let r = runtime(root.path(), false, 0, 100);
    r.serve_range(&request(0, 16)).await.unwrap();
    let body = Bytes::from((0..256).map(|i| (i % 251) as u8).collect::<Vec<_>>());
    r.commit_cached_block(&id(), body.clone()).await.unwrap();
    let cached = CachedRangeRequest {
        object: object(),
        version: Version::new("v1"),
        offset: 0,
        len: 256,
    };
    assert_eq!(r.serve_cached(&cached).await.unwrap(), body);
    assert_eq!(r.logical_resident_bytes(), 256);
    assert_eq!(r.lru.total_bytes(), 16 * disk_unit());
}

#[tokio::test]
async fn background_service_collects_without_requests_and_shutdown_checkpoints() {
    let root = tempfile::tempdir().unwrap();
    let mut r = runtime(root.path(), false, 0, 100);
    r.page_gc_config.interval_ms = 1;
    r.page_clock.set(10000);
    r.serve_range(&request(0, 16)).await.unwrap();
    assert_eq!(r.checkpoint_access_times().await.blocks, 1);
    let r = Arc::new(r);
    r.page_clock.set(10101);
    let service = crate::runtime::WorkerBackground::start(
        Worker::standalone(r.clone()),
        &talon_core::WorkerConfig {
            ownership_gc_enabled: false,
            ..Default::default()
        },
    );
    tokio::time::timeout(Duration::from_secs(2), async {
        while r.logical_resident_bytes() != 0 {
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
    })
    .await
    .unwrap();
    r.serve_range(&request(16, 16)).await.unwrap();
    service.shutdown().await;
    let dir = r.paged.as_ref().unwrap().dir_for(&id());
    let shard = crate::filesystem::storage_address::disk_shard(&id());
    let recovery =
        crate::filesystem::page_access_shard::load(dir.parent().unwrap(), shard, 16, 10101)
            .unwrap();
    assert_eq!(
        recovery.records[&Address::standalone(&id())].records,
        [(1, 10101)].into()
    );
    assert_eq!(r.page_mutations.active_count(), 0);
}

/// Reproducible metadata-scale probe. This deliberately does not model origin I/O
/// or claim end-to-end read throughput. Run with --ignored --nocapture.
#[test]
#[ignore = "manual 100k/1m page metadata and checkpoint scale probe"]
fn page_tti_metadata_scale() {
    use crate::page_access_store::{AccessSnapshot, PageAccessStore};
    use std::hint::black_box;
    fn rss_kib() -> usize {
        std::fs::read_to_string("/proc/self/status")
            .ok()
            .and_then(|s| {
                s.lines()
                    .find(|line| line.starts_with("VmRSS:"))
                    .and_then(|line| line.split_whitespace().nth(1))
                    .and_then(|s| s.parse().ok())
            })
            .unwrap_or(0)
    }
    let sizes = std::env::var("TALON_TTI_BENCH_PAGES")
        .ok()
        .map(|s| vec![s.parse::<usize>().expect("page count")])
        .unwrap_or_else(|| vec![100_000, 1_000_000]);
    for count in sizes {
        assert!(count > 0);
        let root = tempfile::tempdir().unwrap();
        let before_rss = rss_kib();
        let life = PageLifecycle::new();
        let mut blocks = Vec::new();
        let started = Instant::now();
        for b in 0..count.div_ceil(1024) {
            let id = BlockId::new(object(), b as u64 * 16384, 16384, Version::new("v1"));
            let state = life.block(&id);
            for p in 0..1024.min(count - b * 1024) {
                state.register_fixture(PageIndex(p as u32), Some(1000), 1000, true);
            }
            blocks.push(state);
        }
        let build_ms = started.elapsed().as_secs_f64() * 1000.0;
        println!(
            "{{\"pages\":{count},\"rss_before_kib\":{before_rss},\"rss_after_build_kib\":{}}}",
            rss_kib()
        );
        for (scenario, hot_modulus) in [
            ("cold", usize::MAX),
            ("hot", 1),
            ("mixed", 2),
            ("expired", usize::MAX),
        ] {
            for block in &blocks {
                let pages = block.page_keys();
                for p in pages {
                    let age = if hot_modulus != usize::MAX && p as usize % hot_modulus == 0 {
                        1999
                    } else {
                        1000
                    };
                    block.register(PageIndex(p), Some(age), age, false);
                }
            }
            let now = if scenario == "cold" { 1050 } else { 2000 };
            let mut samples = Vec::with_capacity(10000);
            let reads = Instant::now();
            for i in 0..10000 {
                let block = &blocks[i % blocks.len()];
                let started = Instant::now();
                let read = block.acquire(PageIndex(0)).unwrap();
                read.record_access(now - 1);
                drop(read);
                samples.push(started.elapsed().as_nanos() as u64);
            }
            let metadata_ops = 10000.0 / reads.elapsed().as_secs_f64();
            samples.sort_unstable();
            let started = Instant::now();
            let mut cursor = ScanCursor::default();
            let mut expired = 0;
            let mut checked = 0;
            loop {
                let (c, r) = life.scan(&mut cursor, 65536, now, Some(100), usize::MAX);
                expired += c.len();
                checked += r.checked;
                black_box(c);
                if r.completed {
                    break;
                }
            }
            let scan_ms = started.elapsed().as_secs_f64() * 1000.0;
            assert_eq!(checked, count);
            println!("{{\"pages\":{count},\"scenario\":\"{scenario}\",\"build_ms\":{build_ms:.3},\"metadata_ops_s\":{metadata_ops:.0},\"metadata_p99_ns\":{},\"scan_ms\":{scan_ms:.3},\"expired_candidates\":{expired},\"entry_bytes\":{}}}", samples[9900], std::mem::size_of::<crate::index::pages::PageEntry>());
        }
        let started = Instant::now();
        let mut bytes = 0;
        for (i, block) in blocks.iter().enumerate() {
            let dir = root.path().join(i.to_string());
            std::fs::create_dir(&dir).unwrap();
            let snapshot = AccessSnapshot {
                revision: 0,
                sampled_at: 2000,
                records: block
                    .page_keys()
                    .into_iter()
                    .map(|p| (p, block.last_access(p).unwrap()))
                    .collect(),
            };
            bytes +=
                PageAccessStore::checkpoint(&dir, &block.id.materialize(), 16, &snapshot).unwrap();
        }
        println!(
            "{{\"pages\":{count},\"checkpoint_bytes\":{bytes},\"checkpoint_ms\":{:.3}}}",
            started.elapsed().as_secs_f64() * 1000.0
        );
    }
}

#[tokio::test]
async fn stale_gc_candidate_cannot_unlink_a_recommitted_page() {
    let root = tempfile::tempdir().unwrap();
    let r = runtime(root.path(), false, 0, 100);
    r.page_clock.set(10000);
    r.serve_range(&request(0, 16)).await.unwrap();
    let state = r.page_lifecycle.get(&id()).unwrap();
    let stale = state.candidate(PageIndex(0)).unwrap();
    r.page_clock.set(10101);
    r.commit_fetched_page(
        &id(),
        PageIndex(0),
        256,
        Bytes::from((0..16).collect::<Vec<u8>>()),
    )
    .await
    .unwrap();
    r.page_clock.set(20000); // New instance is old enough too; token identity still matters.
    assert_eq!(r.evict_page_candidate(stale, 0).await, None);
    assert!(r.paged.as_ref().unwrap().has_page(&id(), PageIndex(0)));
    assert_eq!(r.logical_resident_bytes(), 16);
}

#[tokio::test]
async fn failed_first_candidate_must_not_starve_later_pages() {
    let root = tempfile::tempdir().unwrap();
    let mut r = runtime(root.path(), false, 0, 100);
    r.page_gc_config.delete_batch_size = 1;
    r.page_clock.set(10000);
    r.serve_range(&request(0, 32)).await.unwrap();
    let dir = r.paged.as_ref().unwrap().dir_for(&id());
    std::fs::remove_file(dir.join("0.page")).unwrap();
    std::fs::create_dir(dir.join("0.page")).unwrap();
    r.page_clock.set(10101);
    let report = r.gc_once().await;
    assert!(report.completed_scan);
    assert_eq!(report.checked, 2);
    assert_eq!(report.reclaimed, 1);
    assert!(
        !dir.join("1.page").exists(),
        "healthy expired page is starved by a failing first candidate"
    );
}

#[tokio::test]
async fn capacity_should_skip_protected_page_and_choose_another() {
    let root = tempfile::tempdir().unwrap();
    let mut r = runtime(root.path(), false, 0, 0);
    r.serve_range(&request(0, 48)).await.unwrap();
    let state = r.page_lifecycle.get(&id()).unwrap();
    let _read = state.acquire(PageIndex(0)).unwrap();
    r.capacity_bytes = 2 * disk_unit();
    r.enforce_capacity().await;
    assert!(
        r.resident_bytes() <= 2 * disk_unit(),
        "capacity enforcement stopped at an ineligible oldest page despite other victims"
    );
}

#[tokio::test]
async fn cancelled_admission_must_finish_capacity_enforcement() {
    let root = tempfile::tempdir().unwrap();
    let r = runtime(root.path(), false, 16, 0);
    r.serve_range(&request(0, 16)).await.unwrap();
    let state = r.page_lifecycle.block(&id());
    let gate = state.lock().await;
    let task = {
        let r = r.clone();
        tokio::spawn(async move {
            r.commit_fetched_page(&id(), PageIndex(1), 256, Bytes::from_static(&[7; 16]))
                .await
        })
    };
    while r.page_mutations.active_count() == 0 {
        tokio::task::yield_now().await;
    }
    task.abort();
    let _ = task.await;
    drop(gate);
    r.drain_page_mutations().await;
    assert!(
        r.resident_bytes() <= disk_unit(),
        "detached admission exceeds capacity after requester cancellation"
    );
}

#[tokio::test]
async fn stale_whole_capacity_candidate_must_recheck_pressure() {
    let root = tempfile::tempdir().unwrap();
    let mut r = runtime(root.path(), false, 0, 0);
    let a = id();
    let mut b = a.clone();
    b.offset = 256;
    r.commit_cached_block(&a, Bytes::from_static(&[1; 16]))
        .await
        .unwrap();
    r.commit_cached_block(&b, Bytes::from_static(&[2; 16]))
        .await
        .unwrap();
    r.capacity_bytes = disk_unit();
    let pending = r.lru.candidates_to_fit(disk_unit(), &HashSet::new());
    assert_eq!(pending.len(), 1);
    // Another request has already relieved pressure by evicting B.
    r.unlink_units(r.lru.block_candidates(&b), 1).await;
    assert_eq!(r.logical_resident_bytes(), 16);
    let _pin = r.lru.pin_guard(CacheUnit::Whole(a.clone())).unwrap();
    r.unlink_units(pending, 1).await;
    assert_eq!(
        r.logical_resident_bytes(),
        16,
        "stale candidate deletes pinned A after capacity is already satisfied"
    );
}

#[tokio::test]
async fn whole_candidates_recheck_pins_and_recommits_under_pressure() {
    let root = tempfile::tempdir().unwrap();
    let mut r = runtime(root.path(), false, 0, 0);
    let a = id();
    let mut b = a.clone();
    b.offset = 256;
    r.commit_cached_block(&a, Bytes::from_static(&[1; 16]))
        .await
        .unwrap();
    r.commit_cached_block(&b, Bytes::from_static(&[2; 16]))
        .await
        .unwrap();
    r.capacity_bytes = disk_unit();
    let stale = r.lru.candidates_to_fit(disk_unit(), &HashSet::new());
    let pin = r.lru.pin_guard(CacheUnit::Whole(a.clone())).unwrap();
    r.unlink_units(stale.clone(), 1).await;
    assert_eq!(r.logical_resident_bytes(), 32);
    drop(pin);
    // Keep pressure handling out of this recommit so the stale candidate is
    // tested while the cache is still over capacity.
    r.capacity_bytes = 0;
    r.commit_cached_block(&a, Bytes::from_static(&[1; 16]))
        .await
        .unwrap();
    r.capacity_bytes = disk_unit();
    r.unlink_units(stale, 1).await;
    assert_eq!(r.logical_resident_bytes(), 32);
    assert!(r.cached_block_range(&a, 0, 16).await.unwrap().is_some());
}

#[tokio::test]
async fn cancelled_whole_admission_finishes_capacity_and_paged_fallback() {
    for paged in [false, true] {
        let root = tempfile::tempdir().unwrap();
        let r = runtime(root.path(), false, 16, 0);
        let mut target = id();
        let body;
        if paged {
            r.serve_range(&request(0, 16)).await.unwrap();
            body = Bytes::from((0..32).collect::<Vec<u8>>());
        } else {
            r.commit_cached_block(&id(), Bytes::from_static(&[1; 16]))
                .await
                .unwrap();
            target.offset = 256;
            body = Bytes::from_static(&[2; 16]);
        }
        let state = r.page_lifecycle.block(&target);
        let gate = state.lock().await;
        let task = {
            let r = r.clone();
            let target = target.clone();
            tokio::spawn(async move { r.commit_cached_block(&target, body).await })
        };
        while r.page_mutations.active_count() == 0 {
            tokio::task::yield_now().await;
        }
        task.abort();
        let _ = task.await;
        drop(gate);
        r.drain_page_mutations().await;
        assert_eq!(r.logical_resident_bytes(), 16);
        assert_eq!(r.lru.total_bytes(), disk_unit());
        if paged {
            assert!(r.paged.as_ref().unwrap().has_page(&target, PageIndex(1)));
        } else {
            assert!(r
                .cached_block_range(&target, 0, 16)
                .await
                .unwrap()
                .is_some());
        }
    }
}

#[tokio::test]
async fn capacity_retries_other_victims_after_unlink_failure() {
    let root = tempfile::tempdir().unwrap();
    let mut r = runtime(root.path(), false, 0, 0);
    r.serve_range(&request(0, 48)).await.unwrap();
    let path = r.paged.as_ref().unwrap().dir_for(&id()).join("0.page");
    std::fs::remove_file(&path).unwrap();
    std::fs::create_dir(&path).unwrap();
    r.capacity_bytes = 2 * disk_unit();
    r.enforce_capacity().await;
    assert_eq!(r.logical_resident_bytes(), 32);
    assert_eq!(r.lru.total_bytes(), 2 * disk_unit());
    // If no candidate can be unlinked, the pass must still terminate.
    r.capacity_bytes = 1;
    tokio::time::timeout(Duration::from_secs(2), r.enforce_capacity())
        .await
        .unwrap();
    assert_eq!(r.logical_resident_bytes(), 16);
}

#[tokio::test]
async fn file_cleanup_runs_independently_of_gc_interval() {
    let root = tempfile::tempdir().unwrap();
    let mut r = runtime(root.path(), false, 0, 0);
    assert_eq!(r.page_gc_config.interval_ms, 600_000);
    // Keep GC asleep while checking the independently configured hourly cleanup.
    r.page_gc_config.interval_ms = 2 * 3_600_000;
    let r = Arc::new(r);
    r.serve_range(&request(0, 16)).await.unwrap();
    let config = talon_core::WorkerConfig {
        file_cleanup_interval_hours: 1,
        ownership_gc_enabled: false,
        background_scan_batch_size: 1,
        background_delete_max_per_sec: 0,
        ..Default::default()
    };
    let service = crate::runtime::WorkerBackground::start(Worker::standalone(r.clone()), &config);
    // Wait for both startup passes, so removing a newly created orphan requires
    // a later cleanup invocation while GC is still waiting for its next interval.
    tokio::time::timeout(Duration::from_secs(2), async {
        while r.page_gc_metrics.batch_duration.count() == 0
            || r.page_gc_metrics.cleanup_scan_at.get() == 0.0
        {
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
    })
    .await
    .unwrap();
    let orphan = r
        .paged
        .as_ref()
        .unwrap()
        .dir_for(&id())
        .join("access.meta.tmp.crashed");
    std::fs::write(&orphan, b"partial").unwrap();
    tokio::task::yield_now().await;
    tokio::time::pause();
    tokio::time::advance(Duration::from_secs(59 * 60)).await;
    tokio::time::resume();
    tokio::task::yield_now().await;
    assert!(orphan.exists(), "cleanup must wait for its hourly interval");
    tokio::time::pause();
    tokio::time::advance(Duration::from_secs(2 * 60)).await;
    tokio::time::resume();
    tokio::time::timeout(Duration::from_secs(2), async {
        while orphan.exists() {
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
    })
    .await
    .unwrap();
    service.shutdown().await;
    assert_eq!(r.page_gc_metrics.scanned.get(), 0);
    assert_eq!(r.logical_resident_bytes(), 16);
}

#[tokio::test]
async fn file_cleanup_completes_a_full_pass_despite_batch_limits() {
    let root = tempfile::tempdir().unwrap();
    let mut r = runtime(root.path(), false, 0, 0);
    r.page_gc_config.scan_batch_size = 1;
    r.page_gc_config.delete_batch_size = 1;
    r.serve_range(&request(0, 16)).await.unwrap();
    let dir = r.paged.as_ref().unwrap().dir_for(&id());
    for suffix in ["first", "second"] {
        std::fs::write(dir.join(format!("access.meta.tmp.{suffix}")), b"partial").unwrap();
    }
    let report = r.cleanup_page_files_once().await;
    assert!(report.completed_scan);
    assert!(report.checked > 1);
    assert_eq!(report.removed, 2);
    assert_eq!(report.errors, 0);
    assert!(dir.join("0.page").exists());
    let next = dir.join("access.meta.tmp.next");
    std::fs::write(&next, b"partial").unwrap();
    let report = r.cleanup_page_files_once().await;
    assert!(report.completed_scan);
    assert_eq!(report.removed, 1);
    assert!(!next.exists());
    assert_eq!(r.logical_resident_bytes(), 16);
}

#[tokio::test]
async fn orphan_cleanup_retries_with_tti_disabled_and_preserves_live_snapshots() {
    let root = tempfile::tempdir().unwrap();
    let mut r = runtime(root.path(), false, 0, 0);
    r.serve_range(&request(0, 16)).await.unwrap();
    let dir = r.paged.as_ref().unwrap().dir_for(&id());
    std::fs::write(dir.join("access.meta"), b"existing checkpoint").unwrap();
    std::fs::write(dir.join("access.meta.tmp.crashed"), b"partial").unwrap();
    r.page_cleanup.lock().await.fail_deletes = true;
    r.recover_page_file_cleanup().await;
    assert!(dir.join("access.meta.tmp.crashed").exists());
    assert!(r.page_gc_metrics.cleanup_errors.get() > 0);
    assert_eq!(r.page_gc_metrics.cleanup_pending.get(), 1.0);
    r.page_cleanup.lock().await.fail_deletes = false;
    r.page_gc_config.interval_ms = 1;
    let r = Arc::new(r);
    let service = crate::runtime::WorkerBackground::start(
        Worker::standalone(r.clone()),
        &talon_core::WorkerConfig {
            ownership_gc_enabled: false,
            ..Default::default()
        },
    );
    tokio::time::timeout(Duration::from_secs(2), async {
        while dir.join("access.meta.tmp.crashed").exists() {
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
    })
    .await
    .unwrap();
    service.shutdown().await;
    r.recover_page_file_cleanup().await;
    assert_eq!(r.page_gc_metrics.cleanup_pending.get(), 0.0);
    assert!(r.page_gc_metrics.cleanup_removed.get() > 0);
    assert!(r.page_gc_metrics.cleanup_scan_at.get() > 0.0);
    assert!(dir.join("0.page").exists());
    assert_eq!(
        std::fs::read(dir.join("access.meta")).unwrap(),
        b"existing checkpoint"
    );
    assert_eq!(r.logical_resident_bytes(), 16);
}

#[tokio::test]
async fn orphan_cleanup_covers_unindexed_directories_with_paged_reads_disabled() {
    let root = tempfile::tempdir().unwrap();
    let dir = root.path().join("paged/00/0000000000000001.pages");
    std::fs::create_dir_all(&dir).unwrap();
    std::fs::write(dir.join("access.meta"), b"leftover").unwrap();
    let r = WorkerRuntime::new(
        WholeBlockStore::open(root.path()).unwrap(),
        Arc::new(BlockIndex::new()),
        Arc::new(InFlightLoads::new()),
        Arc::new(Origin::default()),
        256,
        0,
        WorkerMetrics::new(0),
    );
    assert!(r.paged.is_none());
    r.recover_page_file_cleanup().await;
    assert!(!dir.exists());
    // Cleanup after a crash between unlinking the last page and rmdir.
    std::fs::create_dir_all(&dir).unwrap();
    std::fs::write(dir.join("block.meta"), b"unreadable identity").unwrap();
    let mut r = r;
    r.page_gc_config.interval_ms = 1;
    let r = Arc::new(r);
    let service = crate::runtime::WorkerBackground::start(
        Worker::standalone(r.clone()),
        &talon_core::WorkerConfig {
            ownership_gc_enabled: false,
            ..Default::default()
        },
    );
    tokio::time::timeout(Duration::from_secs(2), async {
        while dir.exists() {
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
    })
    .await
    .unwrap();
    service.shutdown().await;
}

#[tokio::test]
async fn background_cleanup_discovers_startup_residue_without_a_foreground_pass() {
    let root = tempfile::tempdir().unwrap();
    let r = runtime(root.path(), false, 0, 0);
    r.serve_range(&request(0, 16)).await.unwrap();
    let live = r.paged.as_ref().unwrap().dir_for(&id());
    let orphan = root.path().join("paged/00/0000000000000001.pages");
    std::fs::create_dir_all(&orphan).unwrap();
    std::fs::write(orphan.join("block.meta"), b"leftover").unwrap();
    let temporary = live.join("access.meta.tmp.crashed");
    std::fs::write(&temporary, b"partial").unwrap();
    let r = Arc::new(r);
    let service = crate::runtime::WorkerBackground::start(
        Worker::standalone(r.clone()),
        &talon_core::WorkerConfig {
            ownership_gc_enabled: false,
            stale_gc_enabled: false,
            async_eviction_enabled: false,
            file_cleanup_interval_hours: 24,
            ..Default::default()
        },
    );
    tokio::time::timeout(Duration::from_secs(2), async {
        while orphan.exists() || temporary.exists() {
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
    })
    .await
    .expect("first background cleanup must not wait for its daily interval");
    service.shutdown().await;
    assert!(live.join("0.page").exists());
    assert_eq!(r.logical_resident_bytes(), 16);
}

#[tokio::test]
async fn orphan_cleanup_waits_for_active_checkpoint_and_commit_gate() {
    let root = tempfile::tempdir().unwrap();
    let r = runtime(root.path(), false, 0, 0);
    r.serve_range(&request(0, 16)).await.unwrap();
    let dir = r.paged.as_ref().unwrap().dir_for(&id());
    let state = r.page_lifecycle.block(&id());
    let gate = state.lock().await;
    let tmp = dir.join("access.meta.tmp.inflight");
    std::fs::write(&tmp, b"new checkpoint").unwrap();
    let cleanup = {
        let r = r.clone();
        tokio::spawn(async move { r.recover_page_file_cleanup().await })
    };
    while r.page_mutations.active_count() == 0 {
        tokio::task::yield_now().await;
    }
    assert!(tokio::time::timeout(Duration::from_millis(20), async {
        while !cleanup.is_finished() {
            tokio::task::yield_now().await;
        }
    })
    .await
    .is_err());
    assert!(tmp.exists());
    std::fs::rename(&tmp, dir.join("access.meta")).unwrap();
    drop(gate);
    tokio::time::timeout(Duration::from_secs(2), cleanup)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        std::fs::read(dir.join("access.meta")).unwrap(),
        b"new checkpoint"
    );
    assert!(dir.join("0.page").exists());
}

#[test]
fn orphan_cleanup_recovers_sigkill_at_checkpoint_boundaries() {
    const ROOT: &str = "TALON_CHECKPOINT_CRASH_ROOT";
    if let Some(root) = std::env::var_os(ROOT) {
        let root = std::path::PathBuf::from(root);
        let _lease = crate::page_access_store::CacheRootLock::acquire(&root).unwrap();
        tokio::runtime::Runtime::new().unwrap().block_on(async {
            let r = runtime(&root, false, 0, 100);
            r.serve_range(&request(0, 16)).await.unwrap();
            // Parent kills at the injected disk mutation boundary.
            if std::env::var("TALON_CHECKPOINT_CRASH_STAGE").as_deref() == Ok("last_page_unlink") {
                r.page_clock.set(r.page_clock.now() + 101);
                r.gc_once().await;
            } else {
                r.checkpoint_access_times().await;
            }
            panic!("checkpoint did not stop at the crash boundary");
        });
        return;
    }
    for stage in ["file_sync", "rename", "directory_sync", "last_page_unlink"] {
        let root = tempfile::tempdir().unwrap();
        let ready = root.path().join("crash-ready");
        let rt = tokio::runtime::Runtime::new().unwrap();
        rt.block_on(async {
            let _lease = crate::page_access_store::CacheRootLock::acquire(root.path()).unwrap();
            let r = runtime(root.path(), false, 0, 100);
            r.serve_range(&request(0, 16)).await.unwrap();
            assert_eq!(r.checkpoint_access_times().await.blocks, 1);
        });
        let mut child = std::process::Command::new(std::env::current_exe().unwrap())
            .args([
                "--exact",
                "runtime::page_tti_tests::orphan_cleanup_recovers_sigkill_at_checkpoint_boundaries",
                "--nocapture",
            ])
            .env(ROOT, root.path())
            .env("TALON_CHECKPOINT_CRASH_STAGE", stage)
            .env("TALON_CHECKPOINT_CRASH_READY", &ready)
            .stdout(std::process::Stdio::null())
            .spawn()
            .unwrap();
        let deadline = Instant::now() + Duration::from_secs(10);
        while !ready.exists() && Instant::now() < deadline {
            if child.try_wait().unwrap().is_some() {
                break;
            }
            std::thread::sleep(Duration::from_millis(5));
        }
        let reached = ready.exists();
        let _ = child.kill();
        child.wait().unwrap();
        assert!(reached, "child did not reach {stage}");
        rt.block_on(async {
            // SIGKILL also releases the exclusive root lease.
            let _lease = crate::page_access_store::CacheRootLock::acquire(root.path()).unwrap();
            for _ in 0..2 {
                let r = runtime(root.path(), false, 0, 100);
                r.recover_page_file_cleanup().await;
                let paged = r.paged.as_ref().unwrap();
                let dir = paged.dir_for(&id());
                if stage == "last_page_unlink" {
                    assert!(!dir.exists());
                    assert_eq!(r.logical_resident_bytes(), 0);
                    continue;
                }
                assert!(dir.join("0.page").exists());
                assert!(std::fs::read_dir(&dir)
                    .unwrap()
                    .all(|e| { !e.unwrap().file_name().to_string_lossy().contains(".tmp.") }));
                assert!(std::fs::read_dir(dir.parent().unwrap()).unwrap().all(|e| !e
                    .unwrap()
                    .file_name()
                    .to_string_lossy()
                    .starts_with("access.shard.tmp.")));
                let mut recovery = crate::filesystem::page_access_shard::load(
                    dir.parent().unwrap(),
                    crate::filesystem::storage_address::disk_shard(&id()),
                    16,
                    r.page_clock.now(),
                )
                .unwrap();
                assert!(!recovery.corrupt);
                assert_eq!(
                    recovery
                        .records
                        .remove(&Address::standalone(&id()))
                        .unwrap()
                        .records
                        .len(),
                    1
                );
                assert_eq!(
                    r.serve_range(&request(0, 16)).await.unwrap(),
                    Bytes::from((0..16).collect::<Vec<u8>>())
                );
            }
        });
    }
}

#[tokio::test]
#[allow(clippy::await_holding_lock)] // Prove dirty flush never locks a cold sibling.
async fn shard_checkpoint_preserves_clean_blocks_migrates_legacy_and_drops_deleted_records() {
    use crate::page_access_store::{AccessSnapshot, PageAccessStore};
    let root = tempfile::tempdir().unwrap();
    let r = runtime(root.path(), false, 0, 1000);
    r.page_clock.set(10000);
    let a = id();
    let b = (0..10000)
        .map(|n| {
            BlockId::new(
                ObjectId::new(Backend::S3, "bucket", format!("other-{n}")),
                0,
                256,
                Version::new("v1"),
            )
        })
        .find(|b| {
            crate::filesystem::storage_address::disk_shard(b)
                == crate::filesystem::storage_address::disk_shard(&a)
        })
        .unwrap();
    for block in [&a, &b] {
        r.commit_fetched_page(block, PageIndex(0), 256, Bytes::from(vec![1; 16]))
            .await
            .unwrap();
        PageAccessStore::checkpoint(
            &r.paged.as_ref().unwrap().dir_for(block),
            block,
            16,
            &AccessSnapshot {
                revision: 1,
                sampled_at: 10000,
                records: vec![(0, 10000)],
            },
        )
        .unwrap();
    }
    drop(r);
    let r = runtime(root.path(), false, 0, 1000);
    r.page_clock.set(10010);
    assert_eq!(
        r.page_lifecycle.get(&b).unwrap().last_access(0),
        Some(10000)
    );
    assert_eq!(r.checkpoint_access_times().await.blocks, 2);
    r.page_lifecycle
        .get(&a)
        .unwrap()
        .acquire(PageIndex(0))
        .unwrap()
        .record_access(10010);
    let cold = r.page_lifecycle.get(&b).unwrap();
    let rows = cold.hold_rows();
    let held = rows.write().unwrap();
    let report = tokio::time::timeout(Duration::from_secs(1), r.checkpoint_access_times()).await;
    drop(held);
    assert_eq!(report.expect("dirty flush must skip cold blocks").blocks, 1);
    let dir = r.paged.as_ref().unwrap().dir_for(&a);
    let load = || {
        crate::filesystem::page_access_shard::load(
            dir.parent().unwrap(),
            crate::filesystem::storage_address::disk_shard(&a),
            16,
            20000,
        )
        .unwrap()
    };
    assert_eq!(
        load().records[&Address::standalone(&b)].records[&0],
        10000,
        "clean block must survive a sibling checkpoint"
    );
    let candidate = r
        .page_lifecycle
        .get(&a)
        .unwrap()
        .candidate(PageIndex(0))
        .unwrap();
    r.evict_page_candidate(candidate, 2).await.unwrap();
    r.checkpoint_access_times().await;
    assert!(!load().records.contains_key(&Address::standalone(&a)));
    // A stale legacy record must not override the new shard, even on corruption.
    std::fs::write(dir.parent().unwrap().join("access.shard"), b"corrupt").unwrap();
    drop(r);
    let r = runtime(root.path(), false, 0, 1000);
    assert_eq!(r.page_lifecycle.get(&b).unwrap().last_access(0), None);
}

#[tokio::test]
async fn index_lifecycle_handle_survives_read_delete_recreate_races() {
    let root = tempfile::tempdir().unwrap();
    let r = runtime(root.path(), true, 0, 100);
    r.serve_range(&request(0, 16)).await.unwrap();
    let state = r.page_lifecycle.get(&id()).unwrap();
    let candidate = state.candidate(PageIndex(0)).unwrap();
    let read = r
        .index
        .page_reads_and_touch(&id(), PageIndex(0), PageIndex(1))
        .unwrap();
    assert!(r.evict_page_candidate(candidate.clone(), 2).await.is_none());
    drop(read);
    assert!(r.evict_page_candidate(candidate.clone(), 2).await.is_some());
    assert!(r
        .index
        .page_reads_and_touch(&id(), PageIndex(0), PageIndex(1))
        .is_none());

    r.serve_range(&request(0, 16)).await.unwrap();
    assert!(r.evict_page_candidate(candidate, 2).await.is_none());
    assert!(state.acquire(PageIndex(0)).is_some());
    let newer = state.candidate(PageIndex(0)).unwrap();
    r.evict_page_candidate(newer.clone(), 2).await.unwrap();
    assert!(r.page_lifecycle.get(&id()).is_none());
    r.serve_range(&request(0, 16)).await.unwrap();
    assert!(r
        .index
        .page_reads_and_touch(&id(), PageIndex(0), PageIndex(1))
        .is_some());
    assert!(r.evict_page_candidate(newer, 2).await.is_none());
}

#[tokio::test]
async fn cancelled_shard_checkpoint_keeps_publication_owned_and_serialized() {
    let root = tempfile::tempdir().unwrap();
    let r = Arc::new(runtime(root.path(), false, 0, 100));
    r.serve_range(&request(0, 16)).await.unwrap();
    let gate = r
        .page_lifecycle
        .checkpoint_gate(crate::filesystem::storage_address::disk_shard(&id()));
    // Hold the async gate until the caller has been cancelled.
    let (ready_tx, ready_rx) = tokio::sync::oneshot::channel();
    let (release_tx, release_rx) = tokio::sync::oneshot::channel();
    let holder = tokio::spawn(async move {
        let _guard = gate.lock().await;
        ready_tx.send(()).unwrap();
        release_rx.await.unwrap();
    });
    ready_rx.await.unwrap();
    let worker = r.clone();
    let caller = tokio::spawn(async move { worker.checkpoint_access_times().await });
    while r.page_mutations.active_count() == 0 {
        tokio::task::yield_now().await;
    }
    caller.abort();
    assert_eq!(
        r.checkpoint_access_times().await.blocks,
        0,
        "cancelled caller must not release checkpoint serialization"
    );
    release_tx.send(()).unwrap();
    holder.await.unwrap();
    r.drain_page_mutations().await;
    let dir = r.paged.as_ref().unwrap().dir_for(&id());
    let recovered = crate::filesystem::page_access_shard::load(
        dir.parent().unwrap(),
        crate::filesystem::storage_address::disk_shard(&id()),
        16,
        r.page_clock.now(),
    )
    .unwrap();
    assert_eq!(
        recovered.records[&Address::standalone(&id())].records.len(),
        1
    );
    assert!(r.page_lifecycle.get(&id()).unwrap().dirty().is_none());
}

#[tokio::test]
async fn recovery_prunes_snapshot_without_pages_and_cleanup_protects_active_shard_temp() {
    let root = tempfile::tempdir().unwrap();
    let r = runtime(root.path(), false, 0, 100);
    r.serve_range(&request(0, 16)).await.unwrap();
    r.checkpoint_access_times().await;
    let shard = crate::filesystem::storage_address::disk_shard(&id());
    let dir = r.paged.as_ref().unwrap().dir_for(&id());
    // Model a crash after the final file disappeared but before checkpoint.
    r.paged
        .as_ref()
        .unwrap()
        .delete_block_async(&id())
        .await
        .unwrap();
    drop(r);
    let r = runtime(root.path(), false, 0, 100);
    assert!(r.checkpoint_access_times().await.bytes > 0);
    let recovered = crate::filesystem::page_access_shard::load(
        dir.parent().unwrap(),
        shard,
        16,
        r.page_clock.now(),
    )
    .unwrap();
    assert!(recovered.records.is_empty());
    drop(r);
    let r = runtime(root.path(), false, 0, 0);
    let temp = dir.parent().unwrap().join("access.shard.tmp.active");
    std::fs::write(&temp, b"partial").unwrap();
    let gate = r.page_lifecycle.checkpoint_gate(shard);
    let (ready_tx, ready_rx) = tokio::sync::oneshot::channel();
    let (release_tx, release_rx) = tokio::sync::oneshot::channel();
    let holder = tokio::spawn(async move {
        let _guard = gate.lock().await;
        ready_tx.send(()).unwrap();
        release_rx.await.unwrap();
    });
    ready_rx.await.unwrap();
    r.recover_page_file_cleanup().await;
    assert!(temp.exists());
    release_tx.send(()).unwrap();
    holder.await.unwrap();
    r.recover_page_file_cleanup().await;
    assert!(!temp.exists());
    assert!(
        dir.parent().unwrap().join("access.shard").exists(),
        "empty snapshot prevents legacy fallback"
    );
}

#[test]
fn maintenance_rate_waits_release_blocking_threads_and_survive_caller_cancellation() {
    // One blocking thread makes a sleeping disk job starve unrelated filesystem work.
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .max_blocking_threads(1)
        .build()
        .unwrap()
        .block_on(async {
            for checkpoint in [false, true] {
                let root = tempfile::tempdir().unwrap();
                let mut worker = runtime(root.path(), false, 0, 100);
                worker.serve_range(&request(0, 16)).await.unwrap();
                let budget = crate::background::BackgroundBudget::new(&talon_core::WorkerConfig {
                    background_io_concurrency: 1,
                    background_io_max_mb_per_sec: 1,
                    background_delete_max_per_sec: 1,
                    ..Default::default()
                });
                // Reserve time without waiting, so both jobs have a long pacing wait.
                if checkpoint {
                    assert!(futures::poll!(std::pin::pin!(budget.bytes(2_000_000))).is_pending());
                } else {
                    assert!(futures::poll!(std::pin::pin!(budget.delete())).is_pending());
                }
                worker.background_budget = Some(budget.clone());
                let worker = Arc::new(worker);
                let dir = worker.paged.as_ref().unwrap().dir_for(&id());
                let orphan = dir.join("access.meta.tmp.crashed");
                std::fs::write(&orphan, b"partial").unwrap();
                let digest =
                    u64::from_str_radix(dir.file_stem().unwrap().to_str().unwrap(), 16).unwrap();
                let directory_gate = worker.page_lifecycle.directory_gate(digest);
                let caller_worker = worker.clone();
                let caller = tokio::spawn(async move {
                    if checkpoint {
                        assert_eq!(caller_worker.checkpoint_access_times().await.failures, 0);
                    } else {
                        caller_worker.recover_page_file_cleanup().await;
                    }
                });
                tokio::time::timeout(Duration::from_secs(1), async {
                    loop {
                        let waiting = if checkpoint {
                            std::fs::read_dir(dir.parent().unwrap())
                                .unwrap()
                                .any(|entry| {
                                    entry.unwrap().file_name().to_str().unwrap().starts_with(
                                        crate::filesystem::page_access_shard::TEMP_PREFIX,
                                    )
                                })
                        } else {
                            worker.page_mutations.active_count() > 0
                                && budget.charged_deletes() == 2
                        };
                        if waiting {
                            break;
                        }
                        tokio::time::sleep(Duration::from_millis(1)).await;
                    }
                })
                .await
                .unwrap();
                if !checkpoint {
                    let guard =
                        tokio::time::timeout(Duration::from_millis(250), directory_gate.read())
                            .await
                            .expect("cleanup must release directory stripes during pacing");
                    drop(guard);
                }
                // The runtime and its only blocking thread remain usable during pacing.
                tokio::time::timeout(
                    Duration::from_millis(250),
                    tokio::task::spawn_blocking(|| ()),
                )
                .await
                .unwrap()
                .unwrap();
                assert!(
                    !caller.is_finished(),
                    "maintenance must still obey its rate budget"
                );
                caller.abort();
                assert!(caller.await.unwrap_err().is_cancelled());
                assert_eq!(
                    budget.available_io(),
                    usize::from(!checkpoint),
                    "cleanup releases its I/O slot while paying the deletion rate"
                );
                tokio::time::timeout(Duration::from_secs(5), worker.drain_page_mutations())
                    .await
                    .unwrap();
                assert_eq!(budget.available_io(), 1);
                assert!(dir.join("0.page").exists());
                if checkpoint {
                    let recovered = crate::filesystem::page_access_shard::load(
                        dir.parent().unwrap(),
                        crate::filesystem::storage_address::disk_shard(&id()),
                        16,
                        worker.page_clock.now(),
                    )
                    .unwrap();
                    assert!(!recovered.corrupt);
                    assert_eq!(
                        recovered.records[&Address::standalone(&id())].records.len(),
                        1
                    );
                } else {
                    assert!(!orphan.exists());
                }
            }
        });
}

/// Metadata only: no payload files, origin traffic, or end-to-end throughput claim.
#[tokio::test]
#[ignore = "manual million-page access journal probe"]
async fn page_access_journal_scale() {
    let root = tempfile::tempdir().unwrap();
    let r = runtime(root.path(), false, 0, 1000);
    r.page_clock.set(10000);
    let mut blocks = Vec::new();
    for b in 0..1000 {
        let id = BlockId::new(object(), b * 16000, 16000, Version::new("v1"));
        std::fs::create_dir_all(r.paged.as_ref().unwrap().dir_for(&id).parent().unwrap()).unwrap();
        let block = r.page_lifecycle.block(&id);
        for page in 0..1000 {
            block.register_fixture(PageIndex(page), Some(10000), 10000, true);
        }
        blocks.push(block);
    }
    let started = Instant::now();
    let base = r.checkpoint_access_times().await;
    let base_ms = started.elapsed().as_millis();
    assert_eq!(base.failures, 0);
    assert_eq!(base.blocks, 1000);
    r.page_clock.set(10100);
    for block in blocks.iter().take(10) {
        for page in 0..1000 {
            block.acquire(PageIndex(page)).unwrap().record_access(10100);
        }
    }
    let started = Instant::now();
    let delta = r.checkpoint_access_times().await;
    let delta_ms = started.elapsed().as_millis();
    assert_eq!(delta.failures, 0);
    assert_eq!(delta.blocks, 10);
    assert!(delta.bytes < base.bytes / 50);
    let clean = r.checkpoint_access_times().await;
    assert_eq!(clean.bytes, 0);
    assert_eq!(clean.blocks, 0);
    println!("pages=1000000 dirty_pages=10000 dirty_blocks=10 base_bytes={} delta_bytes={} base_ms={base_ms} delta_ms={delta_ms}", base.bytes, delta.bytes);
}

#[tokio::test]
async fn dynamic_tti_enables_resizes_and_disables_collection_without_losing_access() {
    let root = tempfile::tempdir().unwrap();
    let r = Arc::new(runtime(root.path(), false, 0, 0));
    let mut dynamic = crate::dynamic_config::DynamicConfig::default();
    let snapshot = |hours| {
        format!(
            "page_tti_hours = {hours}
rate_limits = {{ enabled = false }}
"
        )
    };
    r.page_clock.set(10_000);
    r.serve_range(&request(0, 16)).await.unwrap();
    r.page_clock.set(4_000_000);
    assert_eq!(r.gc_once().await.reclaimed, 0);
    r.serve_range(&request(0, 16)).await.unwrap();
    assert!(dynamic.apply_runtime(&snapshot(1), &r));
    assert_eq!(r.gc_once().await.reclaimed, 0);
    assert_eq!(r.page_gc_metrics.tti_seconds.get(), 3600.0);
    r.page_clock.set(7_600_001);
    assert!(dynamic.apply_runtime(&snapshot(2), &r));
    assert_eq!(r.gc_once().await.reclaimed, 0);
    assert!(dynamic.apply_runtime(&snapshot(1), &r));
    // An already selected deletion must check the current setting after waiting.
    let mut cursor = ScanCursor::default();
    let (candidates, _) =
        r.page_lifecycle
            .scan(&mut cursor, 4096, r.page_clock.now(), Some(3_600_000), 64);
    let candidate = candidates.into_iter().next().expect("idle candidate");
    let permit = r
        .background_io_slots()
        .clone()
        .acquire_many_owned(r.page_gc_config.io_concurrency as u32)
        .await
        .unwrap();
    let w = r.clone();
    let mut deletion = tokio::spawn(async move { w.evict_page_candidate(candidate, 0).await });
    assert!(
        tokio::time::timeout(Duration::from_millis(10), &mut deletion)
            .await
            .is_err()
    );
    assert!(dynamic.apply_runtime(&snapshot(0), &r));
    drop(permit);
    assert!(deletion.await.unwrap().is_none());
    assert_eq!(r.gc_once().await.reclaimed, 0);
    assert_eq!(r.checkpoint_access_times().await.blocks, 1);
    assert!(dynamic.apply_runtime(&snapshot(1), &r));
    assert_eq!(r.gc_once().await.reclaimed, 1);
}

#[tokio::test]
async fn disabled_tti_restores_checkpointed_access_after_restart() {
    let root = tempfile::tempdir().unwrap();
    let r = runtime(root.path(), false, 0, 0);
    r.page_clock.set(10_000);
    r.serve_range(&request(0, 16)).await.unwrap();
    assert_eq!(r.checkpoint_access_times().await.blocks, 1);
    drop(r);
    let r = runtime(root.path(), false, 0, 0);
    let state = r.page_lifecycle.get(&id()).unwrap();
    assert_eq!(state.last_access(0), Some(10_000));
    assert_eq!(r.gc_once().await.reclaimed, 0);
}

#[tokio::test]
async fn paged_constructor_checkpoints_and_restores_access() {
    let root = tempfile::tempdir().unwrap();
    let open = || {
        runtime_with_paged_store(root.path(), false, 0)
            .with_page_gc(PageGcConfig {
                tti_ms: 0,
                checkpoint_interval_ms: 10,
                ..Default::default()
            })
            .unwrap()
    };
    let worker = open();
    worker.page_clock.set(10_000);
    worker.serve_range(&request(0, 16)).await.unwrap();
    let checkpoint = worker.checkpoint_access_times().await;
    assert_eq!(checkpoint.failures, 0);
    assert_eq!(checkpoint.blocks, 1);
    drop(worker);

    let worker = open();
    let page = worker.page_lifecycle.get(&id()).unwrap();
    assert_eq!(page.last_access(0), Some(10_000));
    worker.page_clock.set(10_001);
    let mut dynamic = crate::dynamic_config::DynamicConfig::default();
    assert!(dynamic.apply_runtime(
        "page_tti_hours = 1\nrate_limits = { enabled = false }\n",
        &worker,
    ));
    assert_eq!(worker.current_tti_ms(), 3_600_000);
    assert_eq!(worker.gc_once().await.reclaimed, 0);
}

#[tokio::test]
async fn oversized_periodic_delta_rebuilds_on_the_next_quiet_tick() {
    use super::page_maintenance::ShutdownCheckpoint;
    use crate::filesystem::page_access_shard::{self, CheckpointTooLarge};

    let root = tempfile::tempdir().unwrap();
    let worker = runtime(root.path(), false, 0, 1000);
    let retired = id();
    let shard = crate::filesystem::storage_address::disk_shard(&retired);
    let mut replacements = (1..)
        .map(|n| BlockId {
            offset: n * 256,
            ..id()
        })
        .filter(|block| crate::filesystem::storage_address::disk_shard(block) == shard);
    let first = replacements.next().unwrap();
    let second = replacements.next().unwrap();
    let put = |block, age| {
        let worker = &worker;
        async move {
            worker.page_clock.set(age);
            worker
                .commit_fetched_page(block, PageIndex(0), 256, Bytes::from_static(&[1; 16]))
                .await
                .unwrap();
        }
    };
    put(&retired, 10_000).await;
    let dir = worker.paged.as_ref().unwrap().dir_for(&retired);
    let dir = dir.parent().unwrap();
    assert_eq!(worker.checkpoint_access_times().await.blocks, 1);
    let snapshot = dir.join(page_access_shard::FILE_NAME);
    let log = dir.join(page_access_shard::LOG_NAME);
    let before = (
        std::fs::read(&snapshot).unwrap(),
        std::fs::read(&log).unwrap(),
    );

    let candidate = worker
        .page_lifecycle
        .get(&retired)
        .unwrap()
        .candidate(PageIndex(0))
        .unwrap();
    worker.evict_page_candidate(candidate, 2).await.unwrap();
    put(&first, 20_000).await;
    put(&second, 30_000).await;
    let work = worker.index.page_checkpoints();
    let dirty = work.dirty_summary();
    assert_eq!(dirty, (2, Some(20_000)));
    assert_eq!(work.checkpoint_backlog(), (1, 0));

    // Two one-page replacements (26 bytes each) and one 14-byte tombstone.
    const LIMIT: usize = 64;
    let mut inventory = None;
    let budget =
        ShutdownCheckpoint::new(tokio::time::Instant::now() + Duration::from_secs(5), 1024);
    let shutdown = worker
        .checkpoint_shard(shard, 1, &mut inventory, Some(&budget), LIMIT)
        .await;
    assert!(shutdown.unwrap_err().is::<CheckpointTooLarge>());
    assert_eq!(work.dirty_summary(), dirty);
    assert_eq!(work.checkpoint_backlog(), (1, 0));

    let periodic = worker
        .checkpoint_shard(shard, 1, &mut inventory, None, LIMIT)
        .await;
    assert!(periodic.unwrap_err().is::<CheckpointTooLarge>());
    assert_eq!(work.dirty_summary(), dirty);
    assert_eq!(work.checkpoint_backlog(), (1, 1));
    assert_eq!(std::fs::read(&snapshot).unwrap(), before.0);
    assert_eq!(std::fs::read(&log).unwrap(), before.1);

    let (blocks, _) = worker
        .checkpoint_shard(shard, 1, &mut inventory, None, LIMIT)
        .await
        .unwrap();
    assert_eq!(blocks, 2);
    assert_eq!(work.checkpoint_backlog(), (0, 0));
    assert_eq!(work.dirty_summary(), (0, None));
    assert_eq!(std::fs::metadata(snapshot).unwrap().len(), 20 + 52 + 8);
    let recovery = page_access_shard::load(dir, shard, 16, 30_000).unwrap();
    assert!(!recovery.corrupt);
    assert!(!recovery
        .records
        .contains_key(&Address::standalone(&retired)));
    worker.drain_page_mutations().await;
    drop(worker);

    let reopened = runtime(root.path(), false, 0, 1000);
    for (block, age) in [(&first, 20_000), (&second, 30_000)] {
        assert_eq!(
            reopened.page_lifecycle.get(block).unwrap().last_access(0),
            Some(age)
        );
    }
    assert!(reopened.page_lifecycle.get(&retired).is_none());
}

/// Baseline TLNSHR01 contains a PageAccessStore record. TLNSHR02 wraps that
/// snapshot with a generation shared by the TLNPAL01 log.
fn write_legacy_shard(dir: &Path, block: &BlockId, with_log: bool) {
    use crate::filesystem::page_access_shard::{FILE_NAME, LOG_NAME};
    use crate::page_access_store::{AccessSnapshot, PageAccessStore};
    use xxhash_rust::xxh3::xxh3_64;

    let record = |revision, age| {
        PageAccessStore::encode(
            block,
            4096,
            &AccessSnapshot {
                revision,
                sampled_at: age,
                records: vec![(0, age)],
            },
        )
        .unwrap()
    };
    let generation = 7_u64.to_le_bytes();
    let mut snapshot = Vec::new();
    if with_log {
        snapshot.extend_from_slice(b"TLNSHR02");
        snapshot.extend_from_slice(&generation);
    }
    let body_start = snapshot.len();
    snapshot.extend_from_slice(b"TLNSHR01");
    snapshot.extend_from_slice(&4096_u32.to_le_bytes());
    snapshot.extend_from_slice(&1_u32.to_le_bytes());
    let initial = record(1, 10_000);
    snapshot.extend_from_slice(&(initial.len() as u32).to_le_bytes());
    snapshot.extend_from_slice(&initial);
    snapshot.extend_from_slice(&xxh3_64(&snapshot[body_start..]).to_le_bytes());
    std::fs::write(dir.join(FILE_NAME), snapshot).unwrap();
    if with_log {
        let mut log = b"TLNPAL01".to_vec();
        log.extend_from_slice(&generation);
        let mut delta = vec![0]; // Merge this newer age into the snapshot record.
        delta.extend_from_slice(&record(2, 11_000));
        log.extend_from_slice(&(delta.len() as u32).to_le_bytes());
        log.extend_from_slice(&xxh3_64(&delta).to_le_bytes());
        log.extend_from_slice(&delta);
        std::fs::write(dir.join(LOG_NAME), log).unwrap();
    } else {
        std::fs::remove_file(dir.join(LOG_NAME)).unwrap();
    }
}

#[tokio::test]
async fn legacy_shards_reset_ages_and_rebuild_without_refetching_cached_payload() {
    let config = talon_core::WorkerConfig {
        small_object_threshold_bytes: 0,
        block_size: 4096,
        l2_page_size_bytes: 4096,
        backend: Some("s3".into()),
        page_tti_hours: 0,
        ..Default::default()
    };
    let open = |root: &Path| {
        Worker::open_namespaces(
            &config,
            Arc::new(crate::page_access_store::CacheRootLock::acquire(root).unwrap()),
            Arc::new(Origin::default()),
            WorkerMetrics::new(config.capacity_bytes),
        )
        .unwrap()
    };
    let body = Bytes::from(vec![0x5a; 4096]);
    let block = checkpoint_block(0);
    for with_log in [false, true] {
        let root = tempfile::tempdir().unwrap();
        let worker = open(root.path());
        worker.page_clock.set(10_000);
        worker
            .commit_fetched_page(&block, PageIndex(0), 4096, body.clone())
            .await
            .unwrap();
        assert_eq!(worker.checkpoint_access_times().await.blocks, 1);
        let disk = worker
            .paged
            .as_ref()
            .unwrap()
            .catalog_dir_for(&block)
            .unwrap();
        let shard = disk.parent().unwrap();
        let snapshot = shard.join(crate::filesystem::page_access_shard::FILE_NAME);
        worker.drain_page_mutations().await;
        drop(worker);
        write_legacy_shard(shard, &block, with_log);

        let worker = open(root.path());
        assert_eq!(
            worker.page_lifecycle.get(&block).unwrap().last_access(0),
            None
        );
        assert_eq!(worker.page_gc_metrics.corrupt.get(), 0);
        assert_eq!(worker.page_gc_metrics.pending_rebuild_shards.get(), 1.0);
        worker.page_clock.set(20_000);
        assert_eq!(
            worker
                .cached_page(&block, PageIndex(0), 4096)
                .await
                .unwrap(),
            Some(body.clone())
        );
        assert_eq!(worker.checkpoint_access_times().await.blocks, 1);
        assert!(std::fs::read(snapshot).unwrap().starts_with(b"TLNSHR04"));
        assert!(
            std::fs::read(shard.join(crate::filesystem::page_access_shard::LOG_NAME))
                .unwrap()
                .starts_with(b"TLNPAL03")
        );
        assert_eq!(worker.page_gc_metrics.pending_rebuild_shards.get(), 0.0);
        worker.drain_page_mutations().await;
        drop(worker);

        let worker = open(root.path());
        assert_eq!(worker.page_gc_metrics.corrupt.get(), 0);
        assert_eq!(
            worker.page_lifecycle.get(&block).unwrap().last_access(0),
            Some(20_000)
        );
    }
}

#[tokio::test]
#[allow(clippy::await_holding_lock)] // Deliberately hold the row lock to exercise shutdown admission.
async fn shutdown_skips_locked_and_uninitialized_shards_and_charges_failed_appends() {
    use super::page_maintenance::ShutdownCheckpoint;
    use crate::filesystem::page_access_shard::{
        FRAME_HEADER, LOG_NAME, MAX_BYTES, PAGE_BYTES, RECORD_HEADER,
    };
    use crate::index::CheckpointLock;
    let roots = [
        tempfile::tempdir().unwrap(),
        tempfile::tempdir().unwrap(),
        tempfile::tempdir().unwrap(),
    ];
    let workers = roots
        .each_ref()
        .map(|root| runtime(root.path(), false, 0, 100));
    for (i, worker) in workers.iter().enumerate() {
        worker.page_clock.set(10_000);
        worker.serve_range(&request(0, 16)).await.unwrap();
        if i != 2 {
            assert_eq!(worker.checkpoint_access_times().await.blocks, 1);
            worker.page_clock.set(20_000);
            worker.serve_range(&request(0, 16)).await.unwrap();
        }
    }
    let shard = crate::filesystem::storage_address::disk_shard(&id());
    let gate = workers[0].page_lifecycle.checkpoint_gate(shard);
    let lock = gate.lock().await;
    let bytes = FRAME_HEADER + RECORD_HEADER + PAGE_BYTES;
    let budget = Arc::new(ShutdownCheckpoint::new(
        tokio::time::Instant::now() + Duration::from_secs(5),
        bytes,
    ));
    assert_eq!(
        workers[0].checkpoint_shutdown(budget.clone()).await.bytes,
        0
    );
    assert_eq!(
        workers[2].checkpoint_shutdown(budget.clone()).await.bytes,
        0
    );
    assert!(budget.can_start());
    drop(lock);
    let (_, membership, _) = workers[0].page_lifecycle.checkpoint_start(shard);
    let work = workers[0].index.page_checkpoints();
    let (journal, _) = work
        .checkpoint_journal(shard, membership, CheckpointLock::Wait)
        .unwrap();
    let dirty = work.dirty_summary();
    let checkpoint_errors = workers[0].page_gc_metrics.checkpoint_errors.get();
    let rows = workers[0].page_lifecycle.get(&id()).unwrap().hold_rows();
    let held = rows.write().unwrap();
    let skipped = tokio::time::timeout(
        Duration::from_secs(1),
        workers[0].checkpoint_shutdown(budget.clone()),
    )
    .await;
    drop(held);
    let skipped = skipped.expect("shutdown must try the page table lock");
    assert_eq!((skipped.bytes, skipped.failures), (0, 0));
    assert_eq!(work.dirty_summary(), dirty);
    let (after, _) = work
        .checkpoint_journal(shard, membership, CheckpointLock::Wait)
        .unwrap();
    assert_eq!(
        (
            after.generation,
            after.snapshot_bytes,
            after.log_bytes,
            after.full
        ),
        (
            journal.generation,
            journal.snapshot_bytes,
            journal.log_bytes,
            journal.full
        )
    );
    assert_eq!(
        workers[0].page_gc_metrics.checkpoint_errors.get(),
        checkpoint_errors
    );
    assert!(budget.can_start());

    let dir = workers[0].paged.as_ref().unwrap().dir_for(&id());
    let dir = dir.parent().unwrap();
    let saved = dir.with_extension("saved");
    std::fs::rename(dir, &saved).unwrap();
    std::os::unix::fs::symlink(dir, dir).unwrap();
    let error = workers[0]
        .checkpoint_shard(shard, 1, &mut None, Some(&budget), MAX_BYTES)
        .await
        .unwrap_err();
    assert_eq!(
        error
            .downcast_ref::<std::io::Error>()
            .unwrap()
            .raw_os_error(),
        Some(libc::ELOOP)
    );
    assert_eq!(
        workers[0]
            .checkpoint_shutdown(budget.clone())
            .await
            .failures,
        1
    );
    assert_eq!(
        workers[0].page_gc_metrics.checkpoint_errors.get(),
        checkpoint_errors + 1
    );
    assert_eq!(work.dirty_summary(), dirty);
    assert!(budget.can_start());
    std::fs::remove_file(dir).unwrap();
    std::fs::rename(saved, dir).unwrap();

    work.set_checkpoint_journal(
        shard,
        crate::filesystem::page_access_shard::JournalState {
            log_bytes: 1 << 20,
            ..journal
        },
    );
    assert_eq!(
        workers[0].checkpoint_shutdown(budget.clone()).await.bytes,
        0
    );
    work.set_checkpoint_journal(shard, journal);

    let too_small = Arc::new(ShutdownCheckpoint::new(
        tokio::time::Instant::now() + Duration::from_secs(5),
        bytes - 1,
    ));
    assert_eq!(
        workers[0]
            .checkpoint_shutdown(too_small.clone())
            .await
            .bytes,
        0
    );
    assert!(too_small.can_start());

    let expired = Arc::new(ShutdownCheckpoint::new(tokio::time::Instant::now(), bytes));
    assert_eq!(workers[0].checkpoint_shutdown(expired).await.bytes, 0);

    let log = |worker: &WorkerRuntime| {
        worker
            .paged
            .as_ref()
            .unwrap()
            .dir_for(&id())
            .with_file_name(LOG_NAME)
    };
    let failed_log = log(&workers[0]);
    std::fs::remove_file(&failed_log).unwrap();
    std::fs::create_dir(failed_log).unwrap();
    assert_eq!(
        workers[0]
            .checkpoint_shutdown(budget.clone())
            .await
            .failures,
        1
    );
    assert!(!budget.can_start());
    assert_eq!(workers[1].checkpoint_shutdown(budget).await.bytes, 0);
    let log = log(&workers[1]);
    assert_eq!(std::fs::metadata(&log).unwrap().len(), 20);

    let budget = Arc::new(ShutdownCheckpoint::new(
        tokio::time::Instant::now() + Duration::from_secs(5),
        bytes,
    ));
    assert_eq!(
        workers[1].checkpoint_shutdown(budget).await.bytes,
        bytes as u64
    );
    let persisted =
        crate::filesystem::page_access_shard::load(log.parent().unwrap(), shard, 16, 20_000)
            .unwrap();
    assert_eq!(
        persisted.records[&Address::standalone(&id())].records[&0],
        20_000
    );
}
