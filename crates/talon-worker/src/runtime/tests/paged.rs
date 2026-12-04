use super::*;

/// A backend recording every `(offset, len)` fetched, so a test can assert
/// that a paged miss pulled only the pages it needed.
struct PagedRampBackend {
    object_len: u64,
    ranges: Mutex<Vec<(u64, u64)>>,
    fetch_barrier: Mutex<Option<Arc<tokio::sync::Barrier>>>,
    fetch_delay: Duration,
    active_fetches: AtomicUsize,
    peak_fetches: AtomicUsize,
}

impl PagedRampBackend {
    fn new(object_len: u64) -> Self {
        Self {
            object_len,
            ranges: Mutex::new(Vec::new()),
            fetch_barrier: Mutex::new(None),
            fetch_delay: Duration::ZERO,
            active_fetches: AtomicUsize::new(0),
            peak_fetches: AtomicUsize::new(0),
        }
    }

    fn with_fetch_delay(mut self, delay: Duration) -> Self {
        self.fetch_delay = delay;
        self
    }

    fn ranges(&self) -> Vec<(u64, u64)> {
        self.ranges.lock().unwrap().clone()
    }

    fn fetched_bytes(&self) -> u64 {
        self.ranges.lock().unwrap().iter().map(|(_, l)| l).sum()
    }

    fn reset_peak_fetches(&self) {
        self.peak_fetches.store(0, Ordering::SeqCst);
    }

    fn peak_fetches(&self) -> usize {
        self.peak_fetches.load(Ordering::SeqCst)
    }

    /// Make the next two fetches wait with the caller at a three-party
    /// barrier. This lets tests prove two independent page runs are polled
    /// concurrently, rather than merely producing the same final bytes.
    fn pause_two_fetches(&self) -> Arc<tokio::sync::Barrier> {
        let barrier = Arc::new(tokio::sync::Barrier::new(3));
        *self.fetch_barrier.lock().unwrap() = Some(Arc::clone(&barrier));
        barrier
    }
}

#[async_trait]
impl BackendStore for PagedRampBackend {
    async fn fetch_range(&self, _object: &ObjectId, offset: u64, len: u64) -> Result<Bytes> {
        self.ranges.lock().unwrap().push((offset, len));
        let barrier = self.fetch_barrier.lock().unwrap().clone();
        if let Some(barrier) = barrier {
            barrier.wait().await;
        }
        let active = self.active_fetches.fetch_add(1, Ordering::SeqCst) + 1;
        self.peak_fetches.fetch_max(active, Ordering::SeqCst);
        tokio::time::sleep(self.fetch_delay).await;
        self.active_fetches.fetch_sub(1, Ordering::SeqCst);
        let end = (offset + len).min(self.object_len);
        let n = end.saturating_sub(offset) as usize;
        Ok(Bytes::from(
            (0..n)
                .map(|i| ((offset + i as u64) % 251) as u8)
                .collect::<Vec<u8>>(),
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
        Ok(ObjectStat {
            len: self.object_len,
            version: Version::new("v1"),
        })
    }
}

/// Build a paged-mode runtime: `block_size`-byte blocks split into
/// `page_size`-byte pages, L1 disabled so L2 behavior is observable.
fn paged_runtime<B: BackendStore + 'static>(
    backend: Arc<B>,
    root: &Path,
    block_size: u32,
    page_size: u32,
    capacity_bytes: u64,
    metrics: WorkerMetrics,
) -> WorkerRuntime {
    WorkerRuntime::new_with_l1(
        WholeBlockStore::open(root.join("whole")).unwrap(),
        Some(PagedBlockStore::open(root.join("paged"), page_size).unwrap()),
        Arc::new(BlockIndex::new()),
        Arc::new(InFlightLoads::new()),
        backend,
        block_size,
        capacity_bytes.div_ceil(u64::from(page_size)) * disk_unit(),
        0,
        0,
        metrics,
    )
    .with_version_ttl(Duration::ZERO)
}

fn req(object: &ObjectId, offset: u64, len: u64) -> RangeRequest {
    RangeRequest {
        object: object.clone(),
        offset,
        len,
    }
}

#[tokio::test]
async fn a_point_read_fetches_one_page_not_the_whole_block() {
    let root = tmp_root();
    // 1 KiB blocks, 64-byte pages: a 16-page block.
    let backend = Arc::new(PagedRampBackend::new(4096));
    let runtime = paged_runtime(
        Arc::clone(&backend),
        &root,
        1024,
        64,
        0,
        WorkerMetrics::new(1024),
    );
    let object = ObjectId::new(Backend::Azure, "bucket", "obj");

    // Read 8 bytes in the middle of page 5 of block 0.
    let got = runtime
        .serve_range(&req(&object, 5 * 64 + 8, 8))
        .await
        .unwrap();

    assert_eq!(got, expected(5 * 64 + 8, 8));
    // Exactly one page fetched — not the 1 KiB block.
    assert_eq!(backend.ranges(), vec![(5 * 64, 64)]);
    assert_eq!(backend.fetched_bytes(), 64);
    // Only that page is resident; logical payload remains 64 bytes.
    assert_eq!(runtime.logical_resident_bytes(), 64);
    std::fs::remove_dir_all(root).ok();
}

#[tokio::test]
async fn a_second_read_of_the_same_page_hits_cache() {
    let root = tmp_root();
    let backend = Arc::new(PagedRampBackend::new(4096));
    let runtime = paged_runtime(
        Arc::clone(&backend),
        &root,
        1024,
        64,
        0,
        WorkerMetrics::new(1024),
    );
    let object = ObjectId::new(Backend::Azure, "bucket", "obj");

    let first = runtime.serve_range(&req(&object, 100, 16)).await.unwrap();
    let second = runtime.serve_range(&req(&object, 100, 16)).await.unwrap();

    assert_eq!(first, expected(100, 16));
    assert_eq!(second, first);
    // The second read touched the same page; no new backend traffic.
    assert_eq!(backend.ranges().len(), 1);
    std::fs::remove_dir_all(root).ok();
}

#[tokio::test]
async fn a_read_spanning_pages_stitches_them_with_one_coalesced_fetch() {
    let root = tmp_root();
    let backend = Arc::new(PagedRampBackend::new(4096));
    let runtime = paged_runtime(
        Arc::clone(&backend),
        &root,
        1024,
        64,
        0,
        WorkerMetrics::new(1024),
    );
    let object = ObjectId::new(Backend::Azure, "bucket", "obj");

    // Straddle the page 1/2/3 boundaries: from mid-page-1 to mid-page-3.
    let got = runtime
        .serve_range(&req(&object, 64 + 32, 128))
        .await
        .unwrap();

    assert_eq!(got, expected(64 + 32, 128));
    assert_eq!(backend.ranges(), vec![(64, 192)]);
    assert_eq!(runtime.logical_resident_bytes(), 3 * 64);
    std::fs::remove_dir_all(root).ok();
}

#[tokio::test]
async fn a_cached_page_breaks_coalesced_miss_runs() {
    let root = tmp_root();
    let backend = Arc::new(PagedRampBackend::new(4096));
    let runtime = paged_runtime(
        Arc::clone(&backend),
        &root,
        1024,
        64,
        0,
        WorkerMetrics::new(1024),
    );
    let object = ObjectId::new(Backend::Azure, "bucket", "obj");

    // Warm the middle page first. The two misses around it must remain
    // separate so this request does not redownload the resident page.
    runtime.serve_range(&req(&object, 128, 1)).await.unwrap();
    let fetches_before = backend.ranges().len();
    let got = runtime.serve_range(&req(&object, 64, 192)).await.unwrap();

    assert_eq!(got, expected(64, 192));
    let mut new_ranges = backend.ranges()[fetches_before..].to_vec();
    new_ranges.sort();
    assert_eq!(new_ranges, vec![(64, 64), (192, 64)]);
    std::fs::remove_dir_all(root).ok();
}

#[tokio::test]
async fn independent_coalesced_runs_fetch_and_commit_concurrently() {
    let root = tmp_root();
    let backend = Arc::new(PagedRampBackend::new(4096));
    let runtime = Arc::new(paged_runtime(
        Arc::clone(&backend),
        &root,
        1024,
        64,
        0,
        WorkerMetrics::new(1024),
    ));
    let object = ObjectId::new(Backend::Azure, "bucket", "obj");

    // Page 1 is already resident, splitting the upcoming misses for pages
    // 0 and 2 into separate leader runs.
    runtime.serve_range(&req(&object, 64, 1)).await.unwrap();
    let barrier = backend.pause_two_fetches();
    let read_runtime = Arc::clone(&runtime);
    let read_object = object.clone();
    let read = tokio::spawn(async move {
        read_runtime
            .serve_range(&req(&read_object, 0, 3 * 64))
            .await
    });

    tokio::time::timeout(Duration::from_secs(1), barrier.wait())
        .await
        .expect("the two independent leader runs should start together");
    assert_eq!(read.await.unwrap().unwrap(), expected(0, 3 * 64));
    assert_eq!(runtime.inflight_loads(), 0);
    std::fs::remove_dir_all(root).ok();
}

#[tokio::test]
async fn paged_miss_run_concurrency_caps_peak_backend_fetches() {
    let root = tmp_root();
    let backend = Arc::new(PagedRampBackend::new(4096).with_fetch_delay(Duration::from_millis(25)));
    let runtime = paged_runtime(
        Arc::clone(&backend),
        &root,
        1024,
        64,
        0,
        WorkerMetrics::new(1024),
    )
    .with_paged_miss_run_concurrency(8);
    let clone = runtime.clone();
    let mut dynamic = crate::dynamic_config::DynamicConfig::default();
    assert!(dynamic.apply_runtime(
        r#""rate_limits" = { "enabled" = false }
"paged_miss_run_concurrency" = 2
"background_scan_batch_size" = 7
"background_delete_batch_size" = 3
"#,
        &runtime
    ));
    assert_eq!(clone.current_paged_miss_run_concurrency(), 2);
    assert_eq!(clone.maintenance_batch_limits(), (7, 3));
    let object = ObjectId::new(Backend::Azure, "bucket", "fragmented-obj");

    // Warm every other page. The seven-page read below therefore has four
    // one-page leader runs (0, 2, 4, 6), enough to exercise the bound.
    for page in [1, 3, 5] {
        runtime
            .serve_range(&req(&object, page * 64, 1))
            .await
            .unwrap();
    }
    backend.reset_peak_fetches();

    let got = runtime.serve_range(&req(&object, 0, 7 * 64)).await.unwrap();

    assert_eq!(got, expected(0, 7 * 64));
    assert_eq!(backend.peak_fetches(), 2);
    assert_eq!(runtime.inflight_loads(), 0);
    std::fs::remove_dir_all(root).ok();
}

#[tokio::test]
async fn a_coalesced_run_ends_at_the_short_final_page() {
    let root = tmp_root();
    // The final page has only 22 bytes (150-byte object, 64-byte pages).
    let backend = Arc::new(PagedRampBackend::new(150));
    let runtime = paged_runtime(
        Arc::clone(&backend),
        &root,
        1024,
        64,
        0,
        WorkerMetrics::new(1024),
    );
    let object = ObjectId::new(Backend::Azure, "bucket", "short-obj");

    let got = runtime.serve_range(&req(&object, 0, 150)).await.unwrap();

    assert_eq!(got, expected(0, 150));
    assert_eq!(backend.ranges(), vec![(0, 150)]);
    assert_eq!(runtime.logical_resident_bytes(), 150);
    std::fs::remove_dir_all(root).ok();
}

#[tokio::test]
async fn the_last_page_of_a_short_object_is_truncated_not_padded() {
    let root = tmp_root();
    // 100-byte object with 64-byte pages: page 1 holds only 36 bytes.
    let backend = Arc::new(PagedRampBackend::new(100));
    let runtime = paged_runtime(
        Arc::clone(&backend),
        &root,
        1024,
        64,
        0,
        WorkerMetrics::new(1024),
    );
    let object = ObjectId::new(Backend::Azure, "bucket", "obj");

    // Ask for more than remains; the read is clamped to EOF.
    let got = runtime.serve_range(&req(&object, 90, 64)).await.unwrap();

    assert_eq!(got, expected(90, 10));
    assert_eq!(backend.ranges(), vec![(64, 36)]);
    // Logical residency excludes padding; capacity charges the allocated file.
    assert_eq!(runtime.logical_resident_bytes(), 36);
    std::fs::remove_dir_all(root).ok();
}

async fn assert_whole_probe_does_not_heat_page_zero(use_sendfile: bool) {
    let root = tmp_root();
    let backend = Arc::new(PagedRampBackend::new(4096));
    let runtime = paged_runtime(
        Arc::clone(&backend),
        &root,
        1024,
        64,
        128,
        WorkerMetrics::new(1024),
    );
    let object = ObjectId::new(Backend::Azure, "bucket", "obj");

    // Two-page capacity: loading page 2 must evict page 0. Probing the
    // block form while reading other pages must not give page 0 a touch.
    for page in [0, 1, 2, 1] {
        let offset = page * 64;
        let request = req(&object, offset, 8);
        let got = if use_sendfile {
            match runtime.serve(&request).await.unwrap() {
                ServeOutcome::Bytes(bytes) => bytes.to_vec(),
                outcome => read_handle(outcome),
            }
        } else {
            runtime.serve_range(&request).await.unwrap().to_vec()
        };
        assert_eq!(got, expected(offset, 8));
    }
    let ranges = backend.ranges();
    assert_eq!(runtime.logical_resident_bytes(), 128);
    std::fs::remove_dir_all(root).unwrap();
    assert_eq!(ranges, vec![(0, 64), (64, 64), (128, 64)]);
}

#[tokio::test]
async fn byte_read_whole_probe_does_not_heat_page_zero() {
    assert_whole_probe_does_not_heat_page_zero(false).await;
}

#[tokio::test]
async fn sendfile_read_whole_probe_does_not_heat_page_zero() {
    assert_whole_probe_does_not_heat_page_zero(true).await;
}

#[tokio::test]
async fn evicting_a_cold_page_leaves_the_blocks_other_pages_intact() {
    let root = tmp_root();
    let backend = Arc::new(PagedRampBackend::new(4096));
    // Capacity for exactly two 64-byte pages.
    let runtime = paged_runtime(
        Arc::clone(&backend),
        &root,
        1024,
        64,
        128,
        WorkerMetrics::new(1024),
    );
    let object = ObjectId::new(Backend::Azure, "bucket", "obj");

    // Fill pages 0 and 1, then touch page 0 so page 1 is coldest.
    runtime.serve_range(&req(&object, 0, 8)).await.unwrap();
    runtime.serve_range(&req(&object, 64, 8)).await.unwrap();
    runtime.serve_range(&req(&object, 0, 8)).await.unwrap();
    // Admitting page 2 must evict page 1, the coldest.
    runtime.serve_range(&req(&object, 128, 8)).await.unwrap();

    assert_eq!(
        runtime.resident_bytes(),
        2 * disk_unit(),
        "back under capacity"
    );
    // The block entry survives: page 0 is still a cache hit.
    let before = backend.ranges().len();
    assert_eq!(
        runtime.serve_range(&req(&object, 0, 8)).await.unwrap(),
        expected(0, 8)
    );
    assert_eq!(backend.ranges().len(), before, "page 0 still cached");
    // Page 1 was evicted, so re-reading it costs a fresh fetch.
    assert_eq!(
        runtime.serve_range(&req(&object, 64, 8)).await.unwrap(),
        expected(64, 8)
    );
    assert_eq!(backend.ranges().len(), before + 1, "page 1 refetched");
    std::fs::remove_dir_all(root).ok();
}

#[tokio::test]
async fn concurrent_reads_of_one_page_trigger_a_single_backend_fetch() {
    let root = tmp_root();
    let backend = Arc::new(PagedRampBackend::new(4096));
    let runtime = Arc::new(paged_runtime(
        Arc::clone(&backend),
        &root,
        1024,
        64,
        0,
        WorkerMetrics::new(1024),
    ));
    let object = ObjectId::new(Backend::Azure, "bucket", "obj");

    let mut handles = Vec::new();
    for i in 0..8 {
        let runtime = Arc::clone(&runtime);
        let object = object.clone();
        handles.push(tokio::spawn(async move {
            runtime.serve_range(&req(&object, 64 + i, 4)).await.unwrap()
        }));
    }
    for (i, handle) in handles.into_iter().enumerate() {
        assert_eq!(handle.await.unwrap(), expected(64 + i as u64, 4));
    }

    // All eight readers touched page 1; exactly one fetch was issued.
    assert_eq!(backend.ranges(), vec![(64, 64)]);
    assert_eq!(runtime.inflight_loads(), 0);
    std::fs::remove_dir_all(root).ok();
}

#[tokio::test]
async fn a_restart_rebuilds_paged_residency_from_the_page_files_on_disk() {
    let root = tmp_root();
    let backend = Arc::new(PagedRampBackend::new(4096));
    let metrics = WorkerMetrics::new(1024);
    let object = ObjectId::new(Backend::Azure, "bucket", "obj");
    {
        let runtime = paged_runtime(Arc::clone(&backend), &root, 1024, 64, 0, metrics.clone());
        runtime.serve_range(&req(&object, 0, 8)).await.unwrap();
        runtime.serve_range(&req(&object, 128, 8)).await.unwrap();
    }
    let fetches_before = backend.ranges().len();

    // Restart: a fresh index rebuilt from the on-disk paged cache.
    let paged = PagedBlockStore::open(root.join("paged"), 64).unwrap();
    let index = Arc::new(BlockIndex::new());
    paged.restore_index(&index).unwrap();
    assert_eq!(index.len(), 1, "one paged block on disk");
    assert_eq!(index.page_count(), 2, "pages 0 and 2 rebuilt");
    assert_eq!(index.logical_resident_bytes(), 128);
    assert_eq!(index.resident_bytes(), 2 * disk_unit());

    let runtime = WorkerRuntime::new_with_l1(
        WholeBlockStore::open(root.join("whole")).unwrap(),
        Some(paged),
        index,
        Arc::new(InFlightLoads::new()),
        Arc::clone(&backend) as Arc<dyn BackendStore>,
        1024,
        0,
        0,
        0,
        metrics,
    )
    .with_version_ttl(Duration::ZERO);

    // Both previously-cached pages serve without new backend traffic.
    assert_eq!(
        runtime.serve_range(&req(&object, 0, 8)).await.unwrap(),
        expected(0, 8)
    );
    assert_eq!(
        runtime.serve_range(&req(&object, 128, 8)).await.unwrap(),
        expected(128, 8)
    );
    assert_eq!(backend.ranges().len(), fetches_before, "served from disk");
    std::fs::remove_dir_all(root).ok();
}

#[tokio::test]
async fn an_index_hit_with_a_deleted_page_file_refetches_instead_of_failing() {
    let root = tmp_root();
    let backend = Arc::new(PagedRampBackend::new(4096));
    let runtime = paged_runtime(
        Arc::clone(&backend),
        &root,
        1024,
        64,
        0,
        WorkerMetrics::new(1024),
    );
    let object = ObjectId::new(Backend::Azure, "bucket", "obj");
    runtime.serve_range(&req(&object, 0, 8)).await.unwrap();

    // Simulate an out-of-band deletion of the page file while the index
    // still believes the page is resident.
    let mut removed = 0;
    for shard in std::fs::read_dir(root.join("paged")).unwrap().flatten() {
        if !shard.file_type().unwrap().is_dir() {
            continue;
        }
        for dir in std::fs::read_dir(shard.path()).unwrap().flatten() {
            let page = dir.path().join("0.page");
            if page.exists() {
                std::fs::remove_file(&page).unwrap();
                removed += 1;
            }
        }
    }
    assert_eq!(removed, 1, "found the page file to delete");

    // The read recovers by re-fetching rather than surfacing an error.
    let got = runtime.serve_range(&req(&object, 0, 8)).await.unwrap();
    assert_eq!(got, expected(0, 8));
    assert_eq!(backend.ranges().len(), 2);
    std::fs::remove_dir_all(root).ok();
}

/// Build a paged runtime that also has an inclusive L1.
fn paged_runtime_l1<B: BackendStore + 'static>(
    backend: Arc<B>,
    root: &Path,
    block_size: u32,
    page_size: u32,
    l1_capacity: u64,
    metrics: WorkerMetrics,
) -> WorkerRuntime {
    WorkerRuntime::new_with_l1(
        WholeBlockStore::open(root.join("whole")).unwrap(),
        Some(PagedBlockStore::open(root.join("paged"), page_size).unwrap()),
        Arc::new(BlockIndex::new()),
        Arc::new(InFlightLoads::new()),
        backend,
        block_size,
        0,
        l1_capacity,
        u64::from(page_size),
        metrics,
    )
    .with_version_ttl(Duration::ZERO)
}

/// L1 is inclusive and only the byte path admits pages into it. Taking the
/// zero-copy path for a page that is *not* yet in L1 would silently stop L1
/// from ever being populated, so the fast path must decline until the pages
/// are L1-resident — and must still return correct bytes throughout.
#[tokio::test]
async fn with_l1_enabled_zero_copy_waits_until_the_pages_are_l1_resident() {
    let root = tmp_root();
    // 4 MiB blocks of 256 KiB pages.
    let page = 256u32 << 10;
    let backend = Arc::new(PagedRampBackend::new(8 << 20));
    let metrics = WorkerMetrics::new(1 << 20);
    let runtime = paged_runtime_l1(
        Arc::clone(&backend),
        &root,
        4 << 20,
        page,
        8 << 20,
        metrics.clone(),
    );
    let object = ObjectId::new(Backend::Azure, "bucket", "obj");
    // Straddles the page-0/page-1 boundary.
    let offset = u64::from(page) - 1024;
    let len = u64::from(page) + 4096;
    let request = req(&object, offset, len);

    // First read: origin miss, bytes, and it admits the pages into L1.
    assert!(matches!(
        runtime.serve(&request).await.unwrap(),
        ServeOutcome::Bytes(_)
    ));
    assert!(runtime.l1_page_count() > 0, "byte path must populate L1");

    // Now that every covered page is L1-resident, zero-copy is safe and
    // must produce byte-identical output.
    let outcome = runtime.serve(&request).await.unwrap();
    assert!(
        matches!(outcome, ServeOutcome::SendfileMany(_)),
        "L1-resident cross-page read must go zero-copy"
    );
    assert_eq!(read_handle(outcome), expected(offset, len));
    std::fs::remove_dir_all(root).ok();
}

/// A span that is *partially* L1-resident — some pages in DRAM, the rest
/// only on disk — is the state a real worker reaches constantly, since L1
/// is much smaller than L2 and evicts under pressure while L2 keeps every
/// page.
///
/// Zero-copy must decline here. L1 is inclusive and only the byte path
/// admits pages into it; serving the whole span with `sendfile` would leave
/// the missing pages permanently absent from L1, so a hot range that lost
/// one page could never be fully re-promoted. The byte path re-admits it,
/// and the *next* read of the span goes zero-copy.
#[tokio::test]
async fn a_partially_l1_resident_span_falls_back_and_re_admits_the_missing_page() {
    let root = tmp_root();
    let page = 256u32 << 10;
    let backend = Arc::new(PagedRampBackend::new(8 << 20));
    let runtime = paged_runtime_l1(
        Arc::clone(&backend),
        &root,
        4 << 20,
        page,
        8 << 20,
        WorkerMetrics::new(1 << 20),
    );
    let object = ObjectId::new(Backend::Azure, "bucket", "obj");
    // Spans pages 0..=2 and clears the size threshold.
    let offset = u64::from(page) - 1024;
    let len = u64::from(page) + 4096;
    let request = req(&object, offset, len);

    // Warm: byte path admits every covered page into L1 and L2.
    let _ = runtime.serve(&request).await.unwrap();
    let block = runtime.block_for(&object, offset, &Version::new("v1"));

    // Evict exactly one covered page from L1. L2 still has all three.
    assert!(
        runtime.l1_drop_page_for_test(&block, PageIndex(1)),
        "page 1 must have been L1-resident to evict it"
    );

    // Partial residency: must fall back to the byte path, byte-exact.
    let outcome = runtime.serve(&request).await.unwrap();
    let bytes = match outcome {
        ServeOutcome::Bytes(b) => b,
        ServeOutcome::Sendfile(_) | ServeOutcome::SendfileMany(_) => panic!(
            "a partially L1-resident span must not go zero-copy: it would \
                 leave the missing page out of L1 forever"
        ),
    };
    assert_eq!(bytes, expected(offset, len));

    // The fallback re-admitted the missing page, so the span is whole again
    // and the next read is zero-copy.
    let outcome = runtime.serve(&request).await.unwrap();
    assert!(
        matches!(outcome, ServeOutcome::SendfileMany(_)),
        "once every page is back in L1 the read must go zero-copy again"
    );
    assert_eq!(read_handle(outcome), expected(offset, len));

    std::fs::remove_dir_all(root).ok();
}

/// Size must not disqualify a read from zero-copy. A per-request latency
/// benchmark makes small L1-resident reads look better on the byte path,
/// but that inverts under load — the copy competes for memory bandwidth,
/// so the byte path plateaus while sendfile keeps scaling. A tiny read
/// straddling a page boundary must still be served zero-copy.
#[tokio::test]
async fn even_a_tiny_l1_resident_cross_page_read_goes_zero_copy() {
    let root = tmp_root();
    let page = 256u32 << 10;
    let backend = Arc::new(PagedRampBackend::new(8 << 20));
    let runtime = paged_runtime_l1(
        Arc::clone(&backend),
        &root,
        4 << 20,
        page,
        8 << 20,
        WorkerMetrics::new(1 << 20),
    );
    let object = ObjectId::new(Backend::Azure, "bucket", "obj");
    // 4 KiB straddling the page-0/page-1 boundary: the smallest realistic
    // cross-page read, and the case a size threshold would have excluded.
    let offset = u64::from(page) - 2048;
    let len = 4096;
    let request = req(&object, offset, len);

    // Warm L1 so residency is not what decides the path.
    let _ = runtime.serve(&request).await.unwrap();
    assert!(runtime.l1_page_count() > 0, "byte path must populate L1");

    let outcome = runtime.serve(&request).await.unwrap();
    assert!(
        matches!(outcome, ServeOutcome::SendfileMany(_)),
        "a small L1-resident cross-page read must still go zero-copy"
    );
    assert_eq!(read_handle(outcome), expected(offset, len));
    std::fs::remove_dir_all(root).ok();
}

/// A read spanning several pages must come back as one `sendfile` segment
/// per page — never as stitched bytes — and the concatenation of those
/// segments must equal the requested range exactly.
#[tokio::test]
async fn paged_mode_serves_a_cross_page_read_via_multi_sendfile() {
    let root = tmp_root();
    let backend = Arc::new(PagedRampBackend::new(4096));
    let runtime = paged_runtime(
        Arc::clone(&backend),
        &root,
        1024,
        64,
        0,
        WorkerMetrics::new(1024),
    );
    let object = ObjectId::new(Backend::Azure, "bucket", "obj");
    // 200 bytes from offset 100 spans pages 1..=4 at a 64-byte page size.
    let request = req(&object, 100, 200);

    // Warm every covered page.
    assert_eq!(
        runtime.serve_range(&request).await.unwrap(),
        expected(100, 200)
    );

    match runtime.serve(&request).await.unwrap() {
        ServeOutcome::SendfileMany(handles) => {
            assert_eq!(handles.len(), 4, "one handle per covered page");
            let total: u64 = handles.iter().map(|h| h.len).sum();
            assert_eq!(total, 200, "segments must cover the request exactly");
            assert_eq!(
                read_handle(ServeOutcome::SendfileMany(handles)),
                expected(100, 200)
            );
        }
        ServeOutcome::Sendfile(_) => panic!("a 4-page span must not be one handle"),
        ServeOutcome::Bytes(_) => panic!("a resident cross-page read must be zero-copy"),
    }
    std::fs::remove_dir_all(root).ok();
}

/// A range whose ends land mid-page must be clipped at both ends, not
/// rounded out to whole pages.
#[tokio::test]
async fn cross_page_sendfile_clips_partial_pages_at_both_ends() {
    let root = tmp_root();
    let backend = Arc::new(PagedRampBackend::new(4096));
    let runtime = paged_runtime(
        Arc::clone(&backend),
        &root,
        1024,
        64,
        0,
        WorkerMetrics::new(1024),
    );
    let object = ObjectId::new(Backend::Azure, "bucket", "obj");
    // Starts 30 into page 0 and ends 10 into page 2.
    let request = req(&object, 30, 108);
    assert_eq!(
        runtime.serve_range(&request).await.unwrap(),
        expected(30, 108)
    );

    let outcome = runtime.serve(&request).await.unwrap();
    assert!(
        matches!(outcome, ServeOutcome::SendfileMany(_)),
        "resident cross-page read must be zero-copy"
    );
    assert_eq!(read_handle(outcome), expected(30, 108));
    std::fs::remove_dir_all(root).ok();
}

/// If any covered page is missing, the fast path must decline and let the
/// byte path re-fetch, rather than serving a short or torn range.
#[tokio::test]
async fn cross_page_sendfile_declines_when_a_covered_page_is_absent() {
    let root = tmp_root();
    let backend = Arc::new(PagedRampBackend::new(4096));
    let runtime = paged_runtime(
        Arc::clone(&backend),
        &root,
        1024,
        64,
        0,
        WorkerMetrics::new(1024),
    );
    let object = ObjectId::new(Backend::Azure, "bucket", "obj");
    let request = req(&object, 100, 200);
    assert_eq!(
        runtime.serve_range(&request).await.unwrap(),
        expected(100, 200)
    );

    // Evict one interior page file behind the index's back.
    let mut removed = 0;
    for shard in std::fs::read_dir(root.join("paged")).unwrap().flatten() {
        if !shard.file_type().unwrap().is_dir() {
            continue;
        }
        for dir in std::fs::read_dir(shard.path()).unwrap().flatten() {
            let page = dir.path().join("2.page");
            if page.exists() {
                std::fs::remove_file(&page).unwrap();
                removed += 1;
            }
        }
    }
    assert_eq!(removed, 1, "found the interior page to delete");

    // Must still return correct bytes, by falling back and re-fetching.
    assert_eq!(
        runtime.serve_range(&request).await.unwrap(),
        expected(100, 200)
    );
    std::fs::remove_dir_all(root).ok();
}

#[tokio::test]
async fn paged_mode_serves_a_within_page_read_via_sendfile() {
    let root = tmp_root();
    let backend = Arc::new(PagedRampBackend::new(4096));
    let runtime = paged_runtime(
        Arc::clone(&backend),
        &root,
        1024,
        64,
        0,
        WorkerMetrics::new(1024),
    );
    let object = ObjectId::new(Backend::Azure, "bucket", "obj");
    let request = req(&object, 70, 10);

    // First read is a miss and comes back as bytes.
    assert!(matches!(
        runtime.serve(&request).await.unwrap(),
        ServeOutcome::Bytes(_)
    ));
    // Once resident, the same within-page read is served zero-copy.
    match runtime.serve(&request).await.unwrap() {
        ServeOutcome::Sendfile(handle) => {
            let mut buf = vec![0u8; handle.len as usize];
            // Dup: the descriptor is shared, so this reader must not close it.
            let file = std::fs::File::from(handle.fd.try_clone().unwrap());
            file.read_exact_at(&mut buf, handle.offset).unwrap();
            assert_eq!(Bytes::from(buf), expected(70, 10));
        }
        ServeOutcome::SendfileMany(_) => {
            panic!("a within-page read must be a single sendfile handle")
        }
        ServeOutcome::Bytes(_) => panic!("expected a sendfile handle for a resident page"),
    }
    std::fs::remove_dir_all(root).ok();
}

#[tokio::test]
async fn overwriting_an_object_reclaims_the_old_versions_pages() {
    let root = tmp_root();
    let backend = Arc::new(VersionedBackend {
        version: std::sync::Mutex::new("v1".into()),
        body: std::sync::Mutex::new(Bytes::from_static(b"aaaaaaaa")),
        fetches: AtomicUsize::new(0),
    });
    let runtime = paged_runtime(
        Arc::clone(&backend),
        &root,
        1024,
        64,
        0,
        WorkerMetrics::new(1024),
    );
    let object = ObjectId::new(Backend::Azure, "bucket", "obj");

    runtime.serve_range(&req(&object, 0, 8)).await.unwrap();
    assert_eq!(runtime.block_count(), 1);

    // The source is overwritten: a new etag yields a new BlockId.
    *backend.version.lock().unwrap() = "v2".into();
    *backend.body.lock().unwrap() = Bytes::from_static(b"bbbbbbbb");
    let got = runtime.serve_range(&req(&object, 0, 8)).await.unwrap();

    assert_eq!(got, Bytes::from_static(b"bbbbbbbb"));
    // The superseded version's pages were reclaimed, not left resident.
    assert_eq!(runtime.block_count(), 1, "old version dropped");
    assert_eq!(runtime.logical_resident_bytes(), 8);
    std::fs::remove_dir_all(root).ok();
}

#[tokio::test]
async fn a_paged_read_after_write_hits_the_whole_block_the_write_committed() {
    let root = tmp_root();
    let backend = Arc::new(MutableBackend {
        body: std::sync::Mutex::new(None),
        version: std::sync::Mutex::new("v1".into()),
        fetches: AtomicUsize::new(0),
        puts: AtomicUsize::new(0),
        deletes: AtomicUsize::new(0),
    });
    let runtime = paged_runtime(
        Arc::clone(&backend),
        &root,
        1024,
        64,
        0,
        WorkerMetrics::new(1024),
    );
    let object = ObjectId::new(Backend::Azure, "bucket", "obj");
    let body = Bytes::from((0..200u32).map(|i| (i % 251) as u8).collect::<Vec<u8>>());

    runtime.write_object(&object, body.clone()).await.unwrap();
    let fetches_before = backend.fetches.load(Ordering::SeqCst);

    // The write committed a whole block; a paged read must serve from it
    // rather than going back to the origin.
    let got = runtime.serve_range(&req(&object, 70, 10)).await.unwrap();

    assert_eq!(got, body.slice(70..80));
    assert_eq!(
        backend.fetches.load(Ordering::SeqCst),
        fetches_before,
        "read-after-write must hit"
    );
    std::fs::remove_dir_all(root).ok();
}
