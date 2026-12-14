//! L2 structure-aware stateful model-based fuzzer for `PagedBlockStore` + `Catalog` +
//! `PageLifecycle` + advisory `page_access_shard` checkpointing and recovery.
//!
//! Verifies an independent reference model across page puts (with and without streaming XXH3
//! checksums), range/byte reads, read-guard pinning & monotonic access ages, TTI eviction &
//! claim-abort retries, Catalog WAL/snapshot checkpoints, advisory access-shard checkpoints
//! (including unsynced drop/retry preservation and on-disk advisory corruption), and consecutive
//! full restarts.

use std::cell::RefCell;
use std::collections::{BTreeMap, HashMap, HashSet};
use std::io;
use std::num::NonZeroUsize;

use arbitrary::{Arbitrary, Unstructured};
use bytes::Bytes;
use monoio::buf::{IoBufMut, IoVecBufMut};
use monoio::io::AsyncReadRent;
use monoio::BufResult;
use talon_core::{page_len, Backend, BlockId, Error, ObjectId, PageIndex, Version};
use talon_uring::{Download, DownloadBody, Payload};
use talon_worker::{FuzzPagedEnv, Presence};
use xxhash_rust::xxh3::xxh3_64;

const MAX_FUZZ_BYTES: usize = 64 * 1024;
const MAX_OPS: usize = 24;
const NUM_BLOCKS: usize = 6;
const PAGES_PER_BLOCK: u32 = 4;

thread_local! {
    static TOKIO_RT: RefCell<tokio::runtime::Runtime> = RefCell::new(
        tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .expect("current-thread tokio runtime for paged_store_lifecycle fuzz target")
    );
}

struct SliceRentReader {
    bytes: Vec<u8>,
    cursor: usize,
}

impl AsyncReadRent for SliceRentReader {
    async fn read<T: IoBufMut>(&mut self, mut buf: T) -> BufResult<usize, T> {
        let avail = self.bytes.len().saturating_sub(self.cursor);
        let n = buf.bytes_total().min(avail);
        if n > 0 {
            let dst = buf.write_ptr();
            // SAFETY: `dst` points to `bytes_total() >= n` writable bytes disjoint from `self.bytes`.
            unsafe {
                self.bytes[self.cursor..self.cursor + n]
                    .as_ptr()
                    .copy_to_nonoverlapping(dst, n);
                buf.set_init(n);
            }
            self.cursor += n;
        }
        (Ok(n), buf)
    }

    async fn readv<T: IoVecBufMut>(&mut self, buf: T) -> BufResult<usize, T> {
        (Err(io::ErrorKind::Unsupported.into()), buf)
    }
}

#[derive(Arbitrary, Debug, PartialEq, Eq)]
enum PagedOp {
    PutPage {
        block_idx: u8,
        page_idx: u8,
        payload_seed: u8,
        with_checksum: bool,
        advance_ms: u16,
    },
    ReadVerify {
        block_idx: u8,
        page_idx: u8,
        touch: bool,
        advance_ms: u16,
    },
    EvictByTti {
        advance_ms: u16,
        tti_ms: u16,
        max_deletes: u8,
        pin_block_idx: u8,
        pin_page_idx: u8,
        pin_enabled: bool,
        abort_first: bool,
    },
    DeletePage {
        block_idx: u8,
        page_idx: u8,
    },
    DeleteBlock {
        block_idx: u8,
    },
    CheckpointCatalog,
    CheckpointAccess {
        block_idx: u8,
        force_full: bool,
        commit_sample: bool,
        touch_during_sync: bool,
    },
    CorruptAccessShard {
        block_idx: u8,
        target_log: bool,
        truncate_to: u16,
    },
    RestartReopen {
        consecutive: bool,
        advance_ms: u16,
    },
}

/// Decoded milestone summary for validating curated L2 seeds in tests.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct PagedSeedSummary {
    pub page_size: u32,
    pub op_count: usize,
    pub distinct_put_shards: usize,
    pub committed_checkpoints: usize,
    pub uncommitted_checkpoints: usize,
    pub concurrent_touch_checkpoints: usize,
    pub touches_after_checkpoint: usize,
    pub corrupt_ops: usize,
    pub restart_ops: usize,
    pub consecutive_restarts: usize,
    pub tti_evict_ops: usize,
}

fn decode_input(data: &[u8]) -> Option<(u32, Vec<PagedOp>)> {
    if data.len() > MAX_FUZZ_BYTES {
        return None;
    }
    let mut u = Unstructured::new(data);
    let page_size_selector = u8::arbitrary(&mut u).ok()?;
    let page_size = match page_size_selector % 4 {
        0 => 16,
        1 => 64,
        2 => 256,
        _ => 4096,
    };
    let ops = crate::decode_bounded_ops(&mut u, MAX_OPS);
    Some((page_size, ops))
}

/// Decode a fuzz input into its milestone summary without touching disk.
pub fn inspect_seed(data: &[u8]) -> Option<PagedSeedSummary> {
    let (page_size, ops) = decode_input(data)?;
    let mut summary = PagedSeedSummary {
        page_size,
        op_count: ops.len(),
        ..Default::default()
    };
    let mut put_shards = HashSet::new();
    let mut saw_committed_checkpoint = false;
    for op in ops {
        match op {
            PagedOp::PutPage { block_idx, .. } => {
                let (id, _) = block_spec(usize::from(block_idx) % NUM_BLOCKS, page_size);
                put_shards.insert(FuzzPagedEnv::block_shard(&id));
            }
            PagedOp::ReadVerify { touch: true, .. } => {
                if saw_committed_checkpoint {
                    summary.touches_after_checkpoint += 1;
                }
            }
            PagedOp::EvictByTti { .. } => summary.tti_evict_ops += 1,
            PagedOp::CheckpointAccess {
                commit_sample,
                touch_during_sync,
                ..
            } => {
                if commit_sample {
                    summary.committed_checkpoints += 1;
                    saw_committed_checkpoint = true;
                    if touch_during_sync {
                        summary.concurrent_touch_checkpoints += 1;
                    }
                } else {
                    summary.uncommitted_checkpoints += 1;
                }
            }
            PagedOp::CorruptAccessShard { .. } => summary.corrupt_ops += 1,
            PagedOp::RestartReopen { consecutive, .. } => {
                summary.restart_ops += 1;
                if consecutive {
                    summary.consecutive_restarts += 1;
                }
            }
            PagedOp::ReadVerify { touch: false, .. }
            | PagedOp::DeletePage { .. }
            | PagedOp::DeleteBlock { .. }
            | PagedOp::CheckpointCatalog => {}
        }
    }
    summary.distinct_put_shards = put_shards.len();
    Some(summary)
}

#[derive(Clone, Debug)]
struct ModelPage {
    bytes: Vec<u8>,
    checksum: Option<u64>,
    last_access: Option<u64>,
}

#[derive(Clone, Debug)]
struct ModelBlock {
    disk_id: Option<u64>,
    pages: BTreeMap<u32, ModelPage>,
}

type ShardAges = HashMap<(u64, u32), u64>;

/// Per-shard on-disk advisory journal history and corruption state.
///
/// Mirrors `page_access_shard` (`access.shard` snapshot + append-only `access.log` frames):
/// - `frames[0]` is the full snapshot state; `frames[1..]` are cumulative states after each
///   committed delta frame appended to `access.log`.
/// - Clean shards must succeed on checkpoints and restore exact latest synced ages on restart.
/// - Log-corrupted shards may return `"access log length changed"` on a delta append, arming a
///   dirty full rebuild retry, and on restart may recover either empty ages or any complete
///   persisted prefix in `frames`.
#[derive(Clone, Debug)]
struct ShardJournalModel {
    frames: Vec<ShardAges>,
    snapshot_corrupted: bool,
    log_corrupted: bool,
    live_needs_full: bool,
}

impl Default for ShardJournalModel {
    fn default() -> Self {
        Self {
            frames: Vec::new(),
            snapshot_corrupted: false,
            log_corrupted: false,
            live_needs_full: true,
        }
    }
}

impl ShardJournalModel {
    fn is_corrupted(&self) -> bool {
        self.snapshot_corrupted || self.log_corrupted
    }

    fn allows_delta_flush_error(&self, force_full: bool) -> bool {
        self.log_corrupted && !force_full && !self.live_needs_full
    }
}

struct PagedModel {
    page_size: u32,
    clock: u64,
    blocks: HashMap<BlockId, ModelBlock>,
    /// Independently tracked persisted checkpoint frames and corruption state per shard.
    shards: HashMap<usize, ShardJournalModel>,
}

impl PagedModel {
    fn new(page_size: u32) -> Self {
        Self {
            page_size,
            clock: 1_000,
            blocks: HashMap::new(),
            shards: HashMap::new(),
        }
    }

    fn snapshot_live_shard_ages(&self, shard: usize) -> ShardAges {
        let mut ages = ShardAges::new();
        for (id, block) in &self.blocks {
            if FuzzPagedEnv::block_shard(id) != shard {
                continue;
            }
            let Some(disk_id) = block.disk_id else {
                continue;
            };
            for (&page, mpage) in &block.pages {
                if let Some(age) = mpage.last_access {
                    ages.insert((disk_id, page), age);
                }
            }
        }
        ages
    }

    fn record_synced_shard(&mut self, shard: usize, full: bool) {
        let state = self.snapshot_live_shard_ages(shard);
        let entry = self.shards.entry(shard).or_default();
        if full {
            // A full snapshot atomically replaces `access.shard` and resets `access.log`.
            entry.frames.clear();
            entry.frames.push(state);
            entry.snapshot_corrupted = false;
            entry.log_corrupted = false;
            entry.live_needs_full = false;
        } else {
            entry.frames.push(state);
        }
    }

    fn mark_shard_corrupted(&mut self, shard: usize, target_log: bool) {
        let entry = self.shards.entry(shard).or_default();
        if target_log {
            entry.log_corrupted = true;
        } else {
            entry.snapshot_corrupted = true;
        }
    }

    fn mark_shard_needs_rebuild(&mut self, shard: usize) {
        self.shards.entry(shard).or_default().live_needs_full = true;
    }

    fn verify_and_sync_restored_ages(
        &mut self,
        env: &FuzzPagedEnv,
        phase: &str,
        expect_unchanged_from_live: bool,
    ) {
        struct LiveShardPage {
            id: BlockId,
            disk_id: u64,
            page: u32,
            prev_live: Option<u64>,
        }

        let mut live_by_shard: BTreeMap<usize, Vec<LiveShardPage>> = BTreeMap::new();
        for (id, block) in &self.blocks {
            let shard = FuzzPagedEnv::block_shard(id);
            let Some(disk_id) = block.disk_id else {
                continue;
            };
            let entries = live_by_shard.entry(shard).or_default();
            for (&page, mpage) in &block.pages {
                entries.push(LiveShardPage {
                    id: id.clone(),
                    disk_id,
                    page,
                    prev_live: mpage.last_access,
                });
            }
        }

        for (shard, pages) in live_by_shard {
            let shard_model = self.shards.entry(shard).or_default();
            let actual_entries: Vec<((u64, u32), Option<u64>)> = pages
                .iter()
                .map(|entry| {
                    let actual = env.page_age(&entry.id, entry.page);
                    if expect_unchanged_from_live {
                        assert_eq!(
                            actual, entry.prev_live,
                            "consecutive restart changed restored age on shard {shard} \
                             disk_id={} page={} during {phase}",
                            entry.disk_id, entry.page
                        );
                    }
                    ((entry.disk_id, entry.page), actual)
                })
                .collect();

            if !shard_model.is_corrupted() {
                let expected_frame = shard_model.frames.last();
                for &((disk_id, page), actual) in &actual_entries {
                    let expected =
                        expected_frame.and_then(|frame| frame.get(&(disk_id, page)).copied());
                    assert_eq!(
                        actual, expected,
                        "restored page age mismatch on clean shard {shard} disk_id={disk_id} page={page} during {phase}"
                    );
                }
            } else {
                let all_discarded = actual_entries.iter().all(|(_, actual)| actual.is_none());
                let matches_complete_prefix = shard_model.frames.iter().any(|frame| {
                    actual_entries
                        .iter()
                        .all(|&(key, actual)| actual == frame.get(&key).copied())
                });
                assert!(
                    all_discarded || matches_complete_prefix,
                    "corrupted shard {shard} restored state {actual_entries:?} that is neither \
                     discarded nor a complete persisted prefix {:?} during {phase}",
                    shard_model.frames
                );
            }

            for (entry, (_, actual)) in pages.into_iter().zip(actual_entries) {
                if let Some(mpage) = self
                    .blocks
                    .get_mut(&entry.id)
                    .and_then(|block| block.pages.get_mut(&entry.page))
                {
                    mpage.last_access = actual;
                }
            }
        }

        // `page_access_shard::load` sets `journal.full = true` on every shard after startup.
        for shard_model in self.shards.values_mut() {
            shard_model.live_needs_full = true;
        }
    }

    fn advance(&mut self, delta: u16) {
        self.clock = self.clock.saturating_add(u64::from(delta).min(5_000));
    }

    fn total_pages(&self) -> u64 {
        self.blocks.values().map(|b| b.pages.len() as u64).sum()
    }

    fn expected_presence(&self, id: &BlockId, page: u32) -> Presence {
        match self.blocks.get(id) {
            None => Presence::Miss,
            Some(block) if block.pages.contains_key(&page) => Presence::PageHit,
            Some(_) => Presence::PageMiss,
        }
    }

    fn remove_page(&mut self, id: &BlockId, page: u32) {
        let empty = if let Some(block) = self.blocks.get_mut(id) {
            block.pages.remove(&page);
            block.pages.is_empty()
        } else {
            false
        };
        if empty {
            self.blocks.remove(id);
        }
    }
}

fn block_spec(index: usize, page_size: u32) -> (BlockId, u64) {
    let idx = index % NUM_BLOCKS;
    let obj_idx = idx / 2;
    let ver_idx = idx % 2;
    let block_size = page_size * PAGES_PER_BLOCK;
    let offset = if idx.is_multiple_of(3) {
        0
    } else {
        u64::from(block_size)
    };
    let id = BlockId::new(
        ObjectId::new(Backend::S3, "fuzz-bucket", format!("paged/obj-{obj_idx}")),
        offset,
        block_size,
        Version::new(format!("v{ver_idx}")),
    );
    // Mix full-aligned blocks and partial-tail blocks (e.g., 517-byte or half-page tails).
    let block_len = match idx % 3 {
        0 => u64::from(block_size),
        1 => u64::from(page_size) * 3 + u64::from((page_size / 2).max(1)),
        _ => u64::from(page_size) * 2 + u64::from((page_size / 3).max(1)),
    };
    (id, block_len)
}

fn synth_page_bytes(block_idx: usize, page: u32, seed: u8, len: usize) -> Vec<u8> {
    let mut out = Vec::with_capacity(len);
    for i in 0..len {
        let b = seed
            .wrapping_add((block_idx as u8).wrapping_mul(31))
            .wrapping_add((page as u8).wrapping_mul(17))
            .wrapping_add((i as u8).wrapping_mul(13))
            ^ ((i >> 8) as u8);
        out.push(b);
    }
    out
}

async fn build_payload(
    id: &BlockId,
    page: PageIndex,
    page_size: u32,
    bytes: Vec<u8>,
    with_checksum: bool,
) -> (Payload, Option<u64>) {
    if !with_checksum {
        return (Payload::from(Bytes::from(bytes)), None);
    }
    let expected = xxh3_64(&bytes);
    let len = bytes.len();
    let object_offset = id.offset + u64::from(page.0) * u64::from(page_size);
    let payload = Download::capture_paged(
        None,
        object_offset,
        len,
        NonZeroUsize::new(page_size as usize).expect("nonzero page size"),
        async move {
            let download = Download::current().expect("active paged download");
            let mut reader = SliceRentReader { bytes, cursor: 0 };
            let body = DownloadBody::new(Some(&download), len, Some((object_offset, len)))?;
            let body = body.read(&mut reader, len).await?;
            Ok::<_, io::Error>(body.finish())
        },
    )
    .await
    .expect("checksummed download capture");
    assert_eq!(
        payload.page_checksum(object_offset, len as u64),
        Some(expected),
        "Download::capture_paged must compute exact XXH3 digest for target page"
    );
    (payload, Some(expected))
}

async fn verify_all_blocks(env: &FuzzPagedEnv, model: &PagedModel, phase: &str) {
    assert_eq!(
        env.page_count(),
        model.total_pages(),
        "page_count mismatch during {phase}"
    );
    assert_eq!(
        env.block_count(),
        model.blocks.len(),
        "block_count mismatch during {phase}"
    );

    for idx in 0..NUM_BLOCKS {
        let (id, block_len) = block_spec(idx, model.page_size);
        let page_count = block_len.div_ceil(u64::from(model.page_size)) as u32;
        if let Some(model_block) = model.blocks.get(&id) {
            if let Some(expected_disk_id) = model_block.disk_id {
                assert_eq!(
                    env.disk_id(&id),
                    Some(expected_disk_id),
                    "disk_id changed unexpectedly for live block during {phase}"
                );
            }
        } else {
            assert_eq!(
                env.disk_id(&id),
                None,
                "absent block must have no disk_id during {phase}"
            );
        }

        for page in 0..page_count {
            let p = PageIndex(page);
            let p_end = PageIndex(page + 1);
            let expected_presence = model.expected_presence(&id, page);
            assert_eq!(
                env.presence(&id, p, p_end),
                expected_presence,
                "presence mismatch for block={idx} page={page} during {phase}"
            );
            let expected_len = page_len(block_len, model.page_size, p);
            match model.blocks.get(&id).and_then(|b| b.pages.get(&page)) {
                Some(model_page) => {
                    let actual = env
                        .get_page_bytes(&id, p, expected_len)
                        .await
                        .unwrap_or_else(|e| {
                            panic!(
                                "resident block={idx} page={page} failed read during {phase}: {e}"
                            )
                        });
                    assert_eq!(
                        actual.as_ref(),
                        model_page.bytes.as_slice(),
                        "byte mismatch for block={idx} page={page} during {phase}"
                    );
                    assert_eq!(
                        env.stored_page_checksum(&id, page),
                        model_page.checksum,
                        "Catalog checksum mismatch for block={idx} page={page} during {phase}"
                    );
                    if let Some(age) = env.page_age(&id, page) {
                        assert!(
                            age <= model.clock,
                            "restored/live page age {age} exceeded monotonic clock {} during {phase}",
                            model.clock
                        );
                    }
                }
                None => {
                    let err = env.get_page_bytes(&id, p, expected_len).await;
                    assert!(
                        matches!(err, Err(Error::NotFound(_))),
                        "absent block={idx} page={page} must return NotFound during {phase}, got {err:?}"
                    );
                }
            }
        }
    }
}

/// Exercise `PagedBlockStore` + `Catalog` + `PageLifecycle` + `page_access_shard` stateful model.
pub fn fuzz(data: &[u8]) {
    let Some((page_size, ops)) = decode_input(data) else {
        return;
    };
    if ops.is_empty() {
        return;
    }

    TOKIO_RT.with(|rt| {
        rt.borrow().block_on(run_scenario(page_size, ops));
    });
}

async fn run_scenario(page_size: u32, ops: Vec<PagedOp>) {
    let dir = tempfile::tempdir().expect("create tempdir for paged_store_lifecycle");
    let mut model = PagedModel::new(page_size);
    let (mut env, restored) =
        FuzzPagedEnv::open(dir.path(), page_size, model.clock).expect("open fresh FuzzPagedEnv");
    assert_eq!(restored, 0);

    for op in ops.into_iter().take(MAX_OPS) {
        match op {
            PagedOp::PutPage {
                block_idx,
                page_idx,
                payload_seed,
                with_checksum,
                advance_ms,
            } => {
                model.advance(advance_ms);
                let idx = usize::from(block_idx) % NUM_BLOCKS;
                let (id, block_len) = block_spec(idx, page_size);
                let page_count = block_len.div_ceil(u64::from(page_size)) as u32;
                let page = u32::from(page_idx) % page_count;
                let p = PageIndex(page);
                let len = page_len(block_len, page_size, p) as usize;
                let bytes = synth_page_bytes(idx, page, payload_seed, len);
                let (payload, expected_checksum) =
                    build_payload(&id, p, page_size, bytes.clone(), with_checksum).await;

                let disk_id = env
                    .commit_page(&id, p, block_len, payload, model.clock)
                    .await
                    .expect("commit_page must succeed");
                assert!(disk_id.is_some(), "catalog commit must assign a DiskId");

                let entry = model
                    .blocks
                    .entry(id.clone())
                    .or_insert_with(|| ModelBlock {
                        disk_id,
                        pages: BTreeMap::new(),
                    });
                if let Some(prev_disk) = entry.disk_id {
                    assert_eq!(
                        disk_id,
                        Some(prev_disk),
                        "Catalog must preserve DiskId for resident block across puts"
                    );
                } else {
                    entry.disk_id = disk_id;
                }
                let prev_age = entry.pages.get(&page).and_then(|p| p.last_access);
                let next_age = prev_age.map_or(model.clock, |old| old.max(model.clock));
                entry.pages.insert(
                    page,
                    ModelPage {
                        bytes,
                        checksum: expected_checksum,
                        last_access: Some(next_age),
                    },
                );

                // Catalog publishes digest with durable Complete after file publication.
                assert_eq!(
                    env.stored_page_checksum(&id, page),
                    expected_checksum,
                    "Catalog checksum must match committed payload digest immediately"
                );
                assert_eq!(env.presence(&id, p, PageIndex(page + 1)), Presence::PageHit);
            }

            PagedOp::ReadVerify {
                block_idx,
                page_idx,
                touch,
                advance_ms,
            } => {
                model.advance(advance_ms);
                let idx = usize::from(block_idx) % NUM_BLOCKS;
                let (id, block_len) = block_spec(idx, page_size);
                let page_count = block_len.div_ceil(u64::from(page_size)) as u32;
                let page = u32::from(page_idx) % page_count;
                let p = PageIndex(page);
                let expected_len = page_len(block_len, page_size, p);

                assert_eq!(
                    env.presence(&id, p, PageIndex(page + 1)),
                    model.expected_presence(&id, page)
                );
                match model
                    .blocks
                    .get_mut(&id)
                    .and_then(|b| b.pages.get_mut(&page))
                {
                    Some(model_page) => {
                        let actual = env
                            .get_page_bytes(&id, p, expected_len)
                            .await
                            .expect("resident page must read");
                        assert_eq!(actual.as_ref(), model_page.bytes.as_slice());
                        assert_eq!(xxh3_64(&actual), xxh3_64(&model_page.bytes));
                        if touch {
                            assert!(env.touch_page(&id, p, model.clock));
                            let new_age = model_page
                                .last_access
                                .map_or(model.clock, |old| old.max(model.clock));
                            model_page.last_access = Some(new_age);
                            assert_eq!(env.page_age(&id, page), Some(new_age));
                        }
                    }
                    None => {
                        let res = env.get_page_bytes(&id, p, expected_len).await;
                        assert!(matches!(res, Err(Error::NotFound(_))));
                        if touch {
                            assert!(!env.touch_page(&id, p, model.clock));
                        }
                    }
                }
            }

            PagedOp::EvictByTti {
                advance_ms,
                tti_ms,
                max_deletes,
                pin_block_idx,
                pin_page_idx,
                pin_enabled,
                abort_first,
            } => {
                model.advance(advance_ms);
                let tti = u64::from(tti_ms).max(1);
                let limit = (usize::from(max_deletes) % 8).max(1);
                let pin_spec = if pin_enabled {
                    let pidx = usize::from(pin_block_idx) % NUM_BLOCKS;
                    let (pid, plen) = block_spec(pidx, page_size);
                    let pcount = plen.div_ceil(u64::from(page_size)) as u32;
                    let ppage = PageIndex(u32::from(pin_page_idx) % pcount);
                    Some((pid, ppage))
                } else {
                    None
                };
                let pin_ref = pin_spec.as_ref().map(|(id, p)| (id, *p));
                let evicted = env
                    .evict_by_tti(model.clock, tti, limit, pin_ref, abort_first)
                    .await
                    .expect("TTI eviction must succeed");
                for (ev_id, ev_page) in evicted {
                    if let Some((pin_id, pin_page)) = &pin_spec {
                        assert!(
                            !(&ev_id == pin_id && ev_page == pin_page.0),
                            "pinned page must never be evicted"
                        );
                    }
                    let model_page = model
                        .blocks
                        .get(&ev_id)
                        .and_then(|b| b.pages.get(&ev_page))
                        .expect("evicted page must exist in model");
                    if let Some(age) = model_page.last_access {
                        assert!(
                            model.clock.saturating_sub(age) >= tti,
                            "evicted non-expired page: now={} age={} tti={}",
                            model.clock,
                            age,
                            tti
                        );
                    }
                    model.remove_page(&ev_id, ev_page);
                    let p = PageIndex(ev_page);
                    assert_ne!(
                        env.presence(&ev_id, p, PageIndex(ev_page + 1)),
                        Presence::PageHit
                    );
                }
            }

            PagedOp::DeletePage {
                block_idx,
                page_idx,
            } => {
                let idx = usize::from(block_idx) % NUM_BLOCKS;
                let (id, block_len) = block_spec(idx, page_size);
                let page_count = block_len.div_ceil(u64::from(page_size)) as u32;
                let page = u32::from(page_idx) % page_count;
                let p = PageIndex(page);
                env.evict_page(&id, p)
                    .await
                    .expect("evict_page is idempotent");
                model.remove_page(&id, page);
                assert_eq!(
                    env.presence(&id, p, PageIndex(page + 1)),
                    model.expected_presence(&id, page)
                );
            }

            PagedOp::DeleteBlock { block_idx } => {
                let idx = usize::from(block_idx) % NUM_BLOCKS;
                let (id, _) = block_spec(idx, page_size);
                env.delete_block(&id)
                    .await
                    .expect("delete_block is idempotent");
                model.blocks.remove(&id);
                assert_eq!(
                    env.presence(&id, PageIndex(0), PageIndex(1)),
                    Presence::Miss
                );
            }

            PagedOp::CheckpointCatalog => {
                env.checkpoint_catalog()
                    .await
                    .expect("catalog checkpoint must succeed");
                verify_all_blocks(&env, &model, "post-catalog-checkpoint").await;
            }

            PagedOp::CheckpointAccess {
                block_idx,
                force_full,
                commit_sample,
                touch_during_sync,
            } => {
                let idx = usize::from(block_idx) % NUM_BLOCKS;
                let (id, _) = block_spec(idx, page_size);
                let shard = FuzzPagedEnv::block_shard(&id);
                let shard_dirty_before = env.shard_is_dirty(shard);

                // Pick a live page in `shard` when testing a concurrent touch between
                // checkpoint sampling and durable frame sync/commit.
                let concurrent_target = if commit_sample && touch_during_sync {
                    let chosen = model
                        .blocks
                        .get(&id)
                        .and_then(|b| b.pages.keys().next().copied().map(|p| (id.clone(), p)))
                        .or_else(|| {
                            model
                                .blocks
                                .iter()
                                .filter(|(bid, _)| FuzzPagedEnv::block_shard(bid) == shard)
                                .find_map(|(bid, b)| {
                                    b.pages.keys().next().copied().map(|p| (bid.clone(), p))
                                })
                        });
                    chosen.map(|(bid, page)| {
                        model.clock = model.clock.saturating_add(1);
                        (bid, page, model.clock)
                    })
                } else {
                    None
                };
                let touch_arg = concurrent_target
                    .as_ref()
                    .map(|(bid, page, now)| (bid, PageIndex(*page), *now));

                let shard_model_before = model.shards.get(&shard).cloned().unwrap_or_default();
                let outcome = match env
                    .checkpoint_access_shard(shard, force_full, commit_sample, touch_arg)
                    .await
                {
                    Ok(outcome) => outcome,
                    Err(err) => {
                        let msg = err.to_string();
                        assert!(
                            commit_sample
                                && shard_model_before.allows_delta_flush_error(force_full)
                                && msg.contains("access log length changed"),
                            "unexpected checkpoint_access_shard failure on shard {shard} \
                             (force_full={force_full}, commit_sample={commit_sample}, \
                             shard_model={shard_model_before:?}): {err}"
                        );
                        // Production `finish_shard_checkpoint` calls `require_checkpoint_rebuild`
                        // and drops uncommitted snapshots so the shard stays dirty for a full retry.
                        assert!(
                            env.shard_is_dirty(shard),
                            "failed delta checkpoint on log-corrupted shard {shard} must keep shard dirty for rebuild retry"
                        );
                        model.mark_shard_needs_rebuild(shard);
                        if let Some((touch_id, touch_page, touch_now)) = concurrent_target {
                            if let Some(mpage) = model
                                .blocks
                                .get_mut(&touch_id)
                                .and_then(|b| b.pages.get_mut(&touch_page))
                            {
                                let next = mpage
                                    .last_access
                                    .map_or(touch_now, |old| old.max(touch_now));
                                mpage.last_access = Some(next);
                            }
                        }
                        continue;
                    }
                };

                if !commit_sample {
                    if shard_dirty_before {
                        // Dirty acknowledgment must NOT clear this shard's dirty retry state
                        // when frame sync was skipped.
                        assert!(
                            env.shard_is_dirty(shard),
                            "uncommitted checkpoint sample must preserve dirty retry state on shard {shard}"
                        );
                    }
                } else if outcome.ran {
                    if shard_model_before.live_needs_full {
                        assert!(
                            outcome.full,
                            "shard {shard} requiring rebuild must execute a full checkpoint"
                        );
                    }
                    // Snapshot synced the pre-touch ages to disk.
                    model.record_synced_shard(shard, outcome.full);
                    if outcome.touched_concurrently {
                        let (touch_id, touch_page, touch_now) =
                            concurrent_target.expect("concurrent touch target");
                        if let Some(mpage) = model
                            .blocks
                            .get_mut(&touch_id)
                            .and_then(|b| b.pages.get_mut(&touch_page))
                        {
                            let next = mpage
                                .last_access
                                .map_or(touch_now, |old| old.max(touch_now));
                            mpage.last_access = Some(next);
                        }
                        // A concurrent touch after sampling MUST leave the shard dirty!
                        assert!(
                            env.shard_is_dirty(shard),
                            "concurrent touch during checkpoint sync must keep shard {shard} dirty"
                        );
                    } else {
                        assert!(
                            !env.shard_is_dirty(shard),
                            "committed checkpoint without concurrent touch must clear dirty state on shard {shard}"
                        );
                    }
                }
            }

            PagedOp::CorruptAccessShard {
                block_idx,
                target_log,
                truncate_to,
            } => {
                let idx = usize::from(block_idx) % NUM_BLOCKS;
                let (id, _) = block_spec(idx, page_size);
                let shard = FuzzPagedEnv::block_shard(&id);
                if env.corrupt_access_shard(shard, target_log, usize::from(truncate_to) % 256) {
                    model.mark_shard_corrupted(shard, target_log);
                }
            }

            PagedOp::RestartReopen {
                consecutive,
                advance_ms,
            } => {
                model.advance(advance_ms);
                env.close();
                let (reopened, _restored) = FuzzPagedEnv::open(dir.path(), page_size, model.clock)
                    .expect("reopen FuzzPagedEnv after close");
                env = reopened;
                model.verify_and_sync_restored_ages(&env, "post-restart-1", false);
                verify_all_blocks(&env, &model, "post-restart-1").await;
                if consecutive {
                    // Consecutive restarts must preserve both all committed pages and
                    // identical advisory ages without silently dropping them.
                    env.close();
                    let (reopened2, _) = FuzzPagedEnv::open(dir.path(), page_size, model.clock)
                        .expect("consecutive reopen FuzzPagedEnv");
                    env = reopened2;
                    model.verify_and_sync_restored_ages(&env, "post-restart-2", true);
                    verify_all_blocks(&env, &model, "post-restart-2").await;
                }
            }
        }
    }

    verify_all_blocks(&env, &model, "final").await;
    env.close();
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::path::Path;

    fn read_fuzz_file(rel: &str) -> Vec<u8> {
        let path = Path::new(env!("CARGO_MANIFEST_DIR"))
            .parent()
            .expect("fuzz/core parent is fuzz/")
            .join(rel);
        std::fs::read(&path)
            .unwrap_or_else(|err| panic!("failed to read {}: {err}", path.display()))
    }

    #[test]
    fn corrupt_access_shard_regressions_decode_to_exact_op_sequences() {
        let base =
            read_fuzz_file("corpus/paged_store_lifecycle/04_consecutive_restarts_4k_pages.bin");
        let torn =
            read_fuzz_file("regressions/paged_store_lifecycle/torn_delta_prefix_recovery.bin");
        let corrupt_before_delta = read_fuzz_file(
            "regressions/paged_store_lifecycle/corrupt_log_before_delta_checkpoint.bin",
        );

        let mut expected_torn = Vec::with_capacity(base.len() + 8);
        expected_torn.extend_from_slice(&base[..46]);
        expected_torn.extend_from_slice(&[0xc8, 0x71, 0x1c, 0xc7, 0x00, 0x01, 0x15, 0x00]);
        expected_torn.extend_from_slice(&base[46..]);
        assert_eq!(torn, expected_torn);

        let mut expected_before_delta = Vec::with_capacity(base.len() + 8);
        expected_before_delta.extend_from_slice(&base[..38]);
        expected_before_delta.extend_from_slice(&[0xc8, 0x71, 0x1c, 0xc7, 0x00, 0x01, 0x00, 0x00]);
        expected_before_delta.extend_from_slice(&base[38..]);
        assert_eq!(corrupt_before_delta, expected_before_delta);

        let (torn_page_size, torn_ops) = decode_input(&torn).expect("decode torn regression");
        assert_eq!(torn_page_size, 4096);
        assert_eq!(
            torn_ops,
            vec![
                PagedOp::PutPage {
                    block_idx: 0,
                    page_idx: 0,
                    payload_seed: 41,
                    with_checksum: true,
                    advance_ms: 10,
                },
                PagedOp::PutPage {
                    block_idx: 1,
                    page_idx: 0,
                    payload_seed: 42,
                    with_checksum: false,
                    advance_ms: 10,
                },
                PagedOp::CheckpointAccess {
                    block_idx: 0,
                    force_full: true,
                    commit_sample: true,
                    touch_during_sync: false,
                },
                PagedOp::ReadVerify {
                    block_idx: 0,
                    page_idx: 0,
                    touch: true,
                    advance_ms: 40,
                },
                PagedOp::CheckpointAccess {
                    block_idx: 0,
                    force_full: false,
                    commit_sample: true,
                    touch_during_sync: false,
                },
                PagedOp::CorruptAccessShard {
                    block_idx: 0,
                    target_log: true,
                    truncate_to: 21,
                },
                PagedOp::RestartReopen {
                    consecutive: true,
                    advance_ms: 20,
                },
            ]
        );

        let (before_page_size, before_ops) =
            decode_input(&corrupt_before_delta).expect("decode corrupt_before_delta regression");
        assert_eq!(before_page_size, 4096);
        assert_eq!(
            before_ops,
            vec![
                PagedOp::PutPage {
                    block_idx: 0,
                    page_idx: 0,
                    payload_seed: 41,
                    with_checksum: true,
                    advance_ms: 10,
                },
                PagedOp::PutPage {
                    block_idx: 1,
                    page_idx: 0,
                    payload_seed: 42,
                    with_checksum: false,
                    advance_ms: 10,
                },
                PagedOp::CheckpointAccess {
                    block_idx: 0,
                    force_full: true,
                    commit_sample: true,
                    touch_during_sync: false,
                },
                PagedOp::ReadVerify {
                    block_idx: 0,
                    page_idx: 0,
                    touch: true,
                    advance_ms: 40,
                },
                PagedOp::CorruptAccessShard {
                    block_idx: 0,
                    target_log: true,
                    truncate_to: 0,
                },
                PagedOp::CheckpointAccess {
                    block_idx: 0,
                    force_full: false,
                    commit_sample: true,
                    touch_during_sync: false,
                },
                PagedOp::RestartReopen {
                    consecutive: true,
                    advance_ms: 20,
                },
            ]
        );
    }

    #[test]
    fn failed_delta_rebuild_retry_restores_clean_shard_invariants() {
        let ops = vec![
            PagedOp::PutPage {
                block_idx: 0,
                page_idx: 0,
                payload_seed: 41,
                with_checksum: true,
                advance_ms: 10,
            },
            PagedOp::CheckpointAccess {
                block_idx: 0,
                force_full: true,
                commit_sample: true,
                touch_during_sync: false,
            },
            PagedOp::ReadVerify {
                block_idx: 0,
                page_idx: 0,
                touch: true,
                advance_ms: 40,
            },
            PagedOp::CorruptAccessShard {
                block_idx: 0,
                target_log: true,
                truncate_to: 0,
            },
            // Expected delta failure ("access log length changed"), arms dirty full rebuild.
            PagedOp::CheckpointAccess {
                block_idx: 0,
                force_full: false,
                commit_sample: true,
                touch_during_sync: false,
            },
            // Subsequent checkpoint MUST run full rebuild (`outcome.full == true`) and heal shard.
            PagedOp::CheckpointAccess {
                block_idx: 0,
                force_full: false,
                commit_sample: true,
                touch_during_sync: false,
            },
            // Clean shard now enforces strict exact latest age (1050) across consecutive restarts.
            PagedOp::RestartReopen {
                consecutive: true,
                advance_ms: 20,
            },
        ];
        TOKIO_RT.with(|rt| {
            rt.borrow().block_on(run_scenario(4096, ops));
        });
    }
}
