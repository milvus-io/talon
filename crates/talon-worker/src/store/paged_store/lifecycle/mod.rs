//! Page residency and idle age. Disk operations never run under these locks.
use crate::fs::page_access_shard::{Address, CheckpointTooLarge, PAGE_BYTES, RECORD_HEADER};
use crate::fs::storage_address::DiskId;
#[cfg(test)]
use crate::index::access::pages::PageTable;
use crate::index::access::pages::{
    disk_shard_key, BlockPageClaim, PageReadGuard, PageRows, PageSelection, PageSet, SHARDS,
};
use crate::index::access::{CheckpointContended, CheckpointLock};
use crate::meta::block_key::BlockKey;
use crate::meta::page_state::{
    expired, PageRow, PageWord, CLOSED, DIRTY, PINNED, RETRY, RETRY_SHIFT,
};
use std::collections::{BTreeMap, HashMap, HashSet};
use std::hash::{DefaultHasher, Hash, Hasher};
use std::sync::atomic::Ordering;
use std::sync::{Arc, RwLock, Weak};
use talon_core::{BlockId, PageIndex};

const DIRECTORY_SHARDS: usize = 256;

mod checkpoint;
mod mutation;
#[cfg(test)]
mod tests;

#[cfg(test)]
pub(crate) use checkpoint::PageSnapshot;
pub(crate) use checkpoint::{CheckpointInventory, PreparedShardCheckpoint};
pub(crate) use mutation::{GcCandidate, PagedMutation};

// A slot can be reused between batches. Identify its incarnation without
// pinning the table or relying on the logical block address alone.
enum PageIncarnation {
    Catalog(Option<DiskId>),
    Legacy(Weak<RwLock<PageRows>>),
}

impl PageIncarnation {
    fn of(rows: &PageSet<'_>) -> Self {
        match rows {
            PageSet::Catalog(geometry, _) => Self::Catalog(geometry.disk_id()),
            PageSet::Legacy(_, table, _) => Self::Legacy(Arc::downgrade(table)),
        }
    }

    fn matches(&self, rows: &PageSet<'_>) -> bool {
        match (self, rows) {
            (Self::Catalog(disk), PageSet::Catalog(geometry, _)) => *disk == geometry.disk_id(),
            (Self::Legacy(old), PageSet::Legacy(_, table, _)) => old.as_ptr() == Arc::as_ptr(table),
            _ => false,
        }
    }
}

/// Active mutations share a gate for the exact block identity. Idle entries
/// are removed even if the last operation drops its gate under contention.
struct MutationGates {
    blocks: tokio::sync::Mutex<HashMap<BlockKey, Weak<PageMutationGate>>>,
    directories: Vec<Arc<tokio::sync::RwLock<()>>>,
}

/// The directory stripe is shared with orphan cleanup. The block lock allows
/// page fills with disjoint InFlightGuards to run concurrently.
struct PageMutationGate {
    owner: Weak<MutationGates>,
    id: BlockKey,
    directory: Arc<tokio::sync::RwLock<()>>,
    block: Arc<tokio::sync::RwLock<()>>,
}

pub(crate) struct PageMutationGuard {
    _block: futures::future::Either<
        tokio::sync::OwnedRwLockReadGuard<()>,
        tokio::sync::OwnedRwLockWriteGuard<()>,
    >,
    _directory: tokio::sync::OwnedRwLockReadGuard<()>,
    _gate: Arc<PageMutationGate>,
}

fn retry(flags: u32) -> Option<usize> {
    let value = (flags & RETRY) >> RETRY_SHIFT;
    (value != 0).then(|| value as usize - 1)
}

#[derive(Default)]
pub(crate) struct ScanCursor {
    slot: usize,
    page: u64,
    ceiling: Option<usize>,
    scan_seconds: f64,
    scan_retries: usize,
}
impl ScanCursor {
    fn begin_round(&mut self, ceiling: impl FnOnce() -> usize) -> usize {
        *self.ceiling.get_or_insert_with(ceiling)
    }

    fn slots(&self, ceiling: usize) -> std::ops::Range<usize> {
        self.slot..ceiling
    }

    fn start_page(&mut self, slot: usize) -> Option<u32> {
        if slot != self.slot {
            self.page = 0;
        }
        u32::try_from(self.page).ok()
    }

    fn inspected(&mut self, page: u32) {
        self.page = u64::from(page) + 1;
    }

    fn advance(&mut self, slot: usize, more: bool) {
        self.slot = slot;
        if !more {
            self.slot += 1;
            self.page = 0;
        }
    }

    fn finish_round(&mut self) {
        self.slot = 0;
        self.page = 0;
        self.ceiling = None;
    }

    pub fn record_batch(
        &mut self,
        seconds: f64,
        retries: usize,
        complete: bool,
    ) -> Option<(f64, usize)> {
        self.scan_seconds += seconds;
        self.scan_retries += retries;
        complete.then(|| {
            (
                std::mem::take(&mut self.scan_seconds),
                std::mem::take(&mut self.scan_retries),
            )
        })
    }
}

#[derive(Default)]
pub(crate) struct ScanReport {
    pub checked: usize,
    pub completed: bool,
    pub retries: usize,
    pub empty: Vec<PagedMutation>,
}

pub(crate) struct PageLifecycle {
    index: Arc<crate::BlockIndex>,
    gates: Arc<MutationGates>,
    checkpoints: Vec<Arc<tokio::sync::Mutex<()>>>,
    #[cfg(test)]
    checkpoint_inventory_work: [std::sync::atomic::AtomicUsize; 2],
}

impl PageLifecycle {
    #[cfg(test)]
    pub fn new() -> Self {
        Self::with_index(Arc::new(crate::BlockIndex::new()), true)
    }

    pub fn with_index(index: Arc<crate::BlockIndex>, track_access: bool) -> Self {
        if track_access {
            index.enable_page_ages();
        }
        Self {
            index,
            checkpoints: (0..SHARDS).map(|_| Arc::default()).collect(),
            #[cfg(test)]
            checkpoint_inventory_work: Default::default(),
            gates: Arc::new(MutationGates {
                blocks: tokio::sync::Mutex::default(),
                directories: (0..DIRECTORY_SHARDS).map(|_| Arc::default()).collect(),
            }),
        }
    }

    /// Startup, before durable ages are restored and reads can begin.
    pub fn enable_access_tracking(&self) {
        self.index.enable_page_ages();
    }

    pub fn tracks_access(&self) -> bool {
        self.index.tracks_page_access()
    }

    pub fn directory_gate(&self, digest: u64) -> Arc<tokio::sync::RwLock<()>> {
        self.gates.directories[digest as usize % DIRECTORY_SHARDS].clone()
    }

    #[cfg(test)]
    pub(crate) fn under_mutation_registry(&self, f: impl FnOnce()) {
        let _registry = self.gates.blocks.blocking_lock();
        f();
    }

    pub fn block(&self, id: &BlockId) -> PagedMutation {
        self.mutation(
            self.index
                .canonical_key(id)
                .unwrap_or_else(|| BlockKey::new(id)),
        )
    }

    pub(crate) fn mutation(&self, id: BlockKey) -> PagedMutation {
        PagedMutation {
            id,
            index: self.index.clone(),
            gates: self.gates.clone(),
        }
    }

    #[cfg(test)]
    pub fn get(&self, id: &BlockId) -> Option<PagedMutation> {
        let block = self.block(id);
        self.index.with_pages(id, false, |_, _| ())?;
        Some(block)
    }

    pub fn scan(
        &self,
        cursor: &mut ScanCursor,
        limit: usize,
        now: u64,
        tti: Option<u64>,
        delete_limit: usize,
    ) -> (Vec<GcCandidate>, ScanReport) {
        let mut out = Vec::new();
        let mut report = ScanReport::default();
        let ceiling = cursor.begin_round(|| self.index.policy_scan_ceiling());
        let mut work = 0;
        while work < limit && out.len() + report.empty.len() < delete_limit {
            let slots = cursor.slots(ceiling);
            let mut examined = 0;
            let budget = (limit - work).min(64);
            let inspect_slot = |slot, id: &BlockKey, rows: PageSet<'_>| {
                let start = cursor.start_page(slot);
                let retry_from = if tti.is_none() { start } else { None };
                let (cleanup, retries) = self.index.pending_pages(slot, retry_from, budget + 1);
                if cleanup {
                    report.empty.push(self.mutation(id.clone()));
                    return false;
                }
                let Some(start) = start else {
                    return false;
                };
                let inspect = |(page, row): (u32, PageRow<'_>)| {
                    examined += 1;
                    cursor.inspected(page);
                    report.checked += 1;
                    let flags = row.state.load(Ordering::Acquire);
                    let retry = retry(flags);
                    report.retries += usize::from(retry.is_some());
                    let idle = tti.is_some_and(|tti| expired(row.age(), now, tti));
                    let retryable = retry.is_some_and(|reason| reason != 0 || tti.is_some());
                    if (idle || retryable) && flags & (CLOSED | PINNED) == 0 {
                        let block = self.mutation(id.clone());
                        if let Some(candidate) = block.select(
                            slot,
                            page,
                            row.state,
                            if idle { 0 } else { retry.unwrap() },
                            flags,
                        ) {
                            out.push(candidate);
                        }
                    }
                    out.len() + report.empty.len() < delete_limit
                };
                let pages = rows.iter_from(start);
                fn scan_pages<'a>(
                    mut pages: impl Iterator<Item = (u32, PageRow<'a>)>,
                    budget: usize,
                    mut inspect: impl FnMut((u32, PageRow<'a>)) -> bool,
                ) -> bool {
                    for _ in 0..budget {
                        let Some(page) = pages.next() else {
                            return false;
                        };
                        if !inspect(page) {
                            return true;
                        }
                    }
                    pages.next().is_some()
                }
                if tti.is_some() {
                    scan_pages(pages, budget, inspect)
                } else {
                    scan_pages(
                        retries
                            .into_iter()
                            .filter_map(|page| Some((page, rows.get(page)?))),
                        budget,
                        inspect,
                    )
                }
            };
            let scanned = if tti.is_some() {
                self.index.scan_page_slot(slots, inspect_slot)
            } else {
                self.index.scan_pending_page_slot(slots, inspect_slot)
            };
            let Some((slot, more)) = scanned else {
                cursor.finish_round();
                report.completed = true;
                break;
            };
            cursor.advance(slot, more == Some(true));
            work += examined.max(1);
        }
        (out, report)
    }
}

/// Outcome of a single shard access checkpoint step for L2 model assertions.
#[cfg(feature = "fuzzing")]
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct FuzzCheckpointOutcome {
    pub ran: bool,
    pub full: bool,
    pub blocks: usize,
    pub touched_concurrently: bool,
}

/// Cohesive stateful harness wiring real `Catalog`, `PagedBlockStore`, `BlockIndex`,
/// `PageLifecycle`, and `page_access_shard` for L2 model-based fuzzing.
#[cfg(feature = "fuzzing")]
pub struct FuzzPagedEnv {
    paged_root: std::path::PathBuf,
    page_size: u32,
    _lock: Arc<crate::page_access_store::CacheRootLock>,
    _service: Arc<talon_journal::JournalService>,
    catalog: Arc<crate::store::catalog::Catalog>,
    paged: Arc<crate::PagedBlockStore>,
    index: Arc<crate::BlockIndex>,
    lifecycle: Arc<PageLifecycle>,
}

#[cfg(feature = "fuzzing")]
impl FuzzPagedEnv {
    pub fn open(root: &std::path::Path, page_size: u32, now: u64) -> anyhow::Result<(Self, usize)> {
        std::fs::create_dir_all(root)?;
        let lock = Arc::new(crate::page_access_store::CacheRootLock::acquire(root)?);
        let service = crate::store::catalog::service(lock.clone())?;
        let catalog = crate::store::catalog::Catalog::open_deferred(
            &service,
            root,
            crate::store::catalog::transaction_budget(),
            None,
        )?;
        let paged_root = root.join("paged");
        let path = catalog.store_path(&paged_root)?;
        if !catalog.registered(&path, page_size)? {
            catalog.register(&path, page_size)?;
        }
        std::fs::create_dir_all(&paged_root)?;
        let paged = Arc::new(
            crate::PagedBlockStore::open(&paged_root, page_size)?
                .with_catalog(catalog.clone(), path)
                .with_root_lock(lock.clone()),
        );
        let (index, recovered_pages) = catalog.startup_index(page_size)?;
        let lifecycle = Arc::new(PageLifecycle::with_index(index.clone(), true));

        let mut restored_known = 0usize;
        for (shard, blocks) in recovered_pages.iter().enumerate() {
            let dir = paged_root.join(format!("{shard:02x}"));
            let recovered_shard = crate::fs::page_access_shard::load(&dir, shard, page_size, now);
            if let Some(recovered) = &recovered_shard {
                lifecycle
                    .checkpoint_work()
                    .set_checkpoint_journal(shard, recovered.journal);
            }
            if recovered_shard.is_some() || !blocks.is_empty() {
                lifecycle.checkpoint_work().checkpoint_recovered(shard);
            }
            if let Some(recovered) = recovered_shard {
                for (address, access) in recovered.records {
                    let Address::Catalog(disk_id) = address else {
                        continue;
                    };
                    let Some(block) = blocks.get(&disk_id) else {
                        continue;
                    };
                    if !access.records.is_empty() {
                        restored_known +=
                            lifecycle.restore_catalog_ages(block.slot, &access.records) as usize;
                    }
                }
            }
        }
        catalog.start_checkpoints();

        Ok((
            Self {
                paged_root,
                page_size,
                _lock: lock,
                _service: service,
                catalog,
                paged,
                index,
                lifecycle,
            },
            restored_known,
        ))
    }

    pub async fn commit_page(
        &self,
        id: &BlockId,
        page: PageIndex,
        block_len: u64,
        payload: talon_uring::Payload,
        now: u64,
    ) -> talon_core::Result<Option<u64>> {
        let (_allocated, disk_id) = self
            .paged
            .commit_page_payload(id, page, block_len, payload)
            .await?;
        self.lifecycle
            .block(id)
            .register(page, Some(now), now, true);
        Ok(disk_id.map(DiskId::raw))
    }

    pub async fn get_page_bytes(
        &self,
        id: &BlockId,
        page: PageIndex,
        len: u64,
    ) -> talon_core::Result<bytes::Bytes> {
        self.paged.get_page_bytes(id, page, len).await
    }

    pub fn presence(&self, id: &BlockId, start: PageIndex, end: PageIndex) -> crate::Presence {
        self.index.presence(id, start, end)
    }

    pub fn disk_id(&self, id: &BlockId) -> Option<u64> {
        self.catalog
            .disk_id("paged", id)
            .ok()
            .flatten()
            .map(DiskId::raw)
    }

    pub fn stored_page_checksum(&self, id: &BlockId, page: u32) -> Option<u64> {
        self.catalog.page_checksum(id, page)
    }

    pub fn touch_page(&self, id: &BlockId, page: PageIndex, now: u64) -> bool {
        let Some(guard) = self.lifecycle.block(id).acquire(page) else {
            return false;
        };
        guard.record_access_and_release(Some(now));
        true
    }

    pub fn page_age(&self, id: &BlockId, page: u32) -> Option<u64> {
        self.lifecycle.block(id).last_access(page)
    }

    pub async fn evict_page(&self, id: &BlockId, page: PageIndex) -> talon_core::Result<()> {
        self.paged.evict_page_async(id, page).await
    }

    pub async fn delete_block(&self, id: &BlockId) -> talon_core::Result<()> {
        self.paged.delete_block_async(id).await
    }

    /// Run a TTI scan, optionally pinning `pin_target` to prove pinned pages cannot be claimed,
    /// optionally aborting the first candidate to prove retry preservation, and evicting claimed
    /// expired pages through the real catalog-backed store.
    pub async fn evict_by_tti(
        &self,
        now: u64,
        tti: u64,
        max_deletes: usize,
        pin_target: Option<(&BlockId, PageIndex)>,
        abort_first: bool,
    ) -> anyhow::Result<Vec<(BlockId, u32)>> {
        let pinned_guard = pin_target.and_then(|(id, page)| self.lifecycle.block(id).acquire(page));
        let mut cursor = ScanCursor::default();
        let (candidates, _report) =
            self.lifecycle
                .scan(&mut cursor, 64, now, Some(tti), max_deletes);
        let mut evicted = Vec::new();
        let mut aborted_one = false;
        for candidate in candidates {
            let block_id = candidate.block.id.materialize();
            if let Some((pin_id, pin_page)) = pin_target {
                if pinned_guard.is_some() && &block_id == pin_id && candidate.page == pin_page {
                    assert!(
                        !candidate.block.claim(&candidate, now, Some(tti)),
                        "pinned page must never be claimed for TTI eviction"
                    );
                    continue;
                }
            }
            if !candidate.block.claim(&candidate, now, Some(tti)) {
                continue;
            }
            if abort_first && !aborted_one {
                candidate.block.abort(&candidate, 1);
                aborted_one = true;
                assert!(
                    candidate.block.acquire(candidate.page).is_some(),
                    "aborted TTI claim must restore page readability"
                );
                continue;
            }
            self.paged
                .evict_page_async(&block_id, candidate.page)
                .await?;
            evicted.push((block_id, candidate.page.0));
        }
        drop(pinned_guard);
        Ok(evicted)
    }

    pub async fn checkpoint_catalog(&self) -> anyhow::Result<()> {
        self.catalog.checkpoint().await
    }

    /// Checkpoint a single shard's advisory page-access journal using the shared
    /// production `prepare_shard_checkpoint` / `flush` / `finish_shard_checkpoint`
    /// orchestration.
    ///
    /// When `commit_sample` is false, drops the prepared checkpoint before sync
    /// to verify dirty retry preservation. When `concurrent_touch` is provided,
    /// touches that page strictly between prepare and durable sync/commit to
    /// verify dirty acknowledgment respects concurrent touches.
    pub async fn checkpoint_access_shard(
        &self,
        shard: usize,
        force_full: bool,
        commit_sample: bool,
        concurrent_touch: Option<(&BlockId, PageIndex, u64)>,
    ) -> anyhow::Result<FuzzCheckpointOutcome> {
        let shard = shard % SHARDS;
        let _gate = self.lifecycle.checkpoint_gate(shard).lock_owned().await;
        let mut inventory = None;
        let Some(PreparedShardCheckpoint {
            membership,
            snapshots,
            journal,
            full,
            bytes,
        }) = self.lifecycle.prepare_shard_checkpoint(
            &self.paged_root,
            self.page_size,
            shard,
            1,
            &mut inventory,
            CheckpointLock::Wait,
            crate::fs::page_access_shard::MAX_BYTES,
            force_full,
        )?
        else {
            return Ok(FuzzCheckpointOutcome::default());
        };
        if !commit_sample {
            // Simulate I/O failure before sync: drop prepared snapshots without
            // committing so dirty retry state stays armed for this shard.
            drop(snapshots);
            return Ok(FuzzCheckpointOutcome {
                ran: false,
                full,
                blocks: 0,
                touched_concurrently: false,
            });
        }
        let touched_concurrently =
            concurrent_touch.is_some_and(|(id, page, now)| self.touch_page(id, page, now));
        let dir = self.paged_root.join(format!("{shard:02x}"));
        let flushed =
            crate::fs::page_access_shard::flush(&dir, self.page_size, journal, full, bytes, None)
                .await;
        let (blocks, _written) = self
            .lifecycle
            .finish_shard_checkpoint(shard, membership, snapshots, flushed)?;
        Ok(FuzzCheckpointOutcome {
            ran: true,
            full,
            blocks,
            touched_concurrently,
        })
    }

    pub fn corrupt_access_shard(&self, shard: usize, target_log: bool, truncate_to: usize) -> bool {
        let shard = shard % SHARDS;
        let dir = self.paged_root.join(format!("{shard:02x}"));
        let name = if target_log {
            crate::fs::page_access_shard::LOG_NAME
        } else {
            crate::fs::page_access_shard::FILE_NAME
        };
        let path = dir.join(name);
        if let Ok(mut bytes) = std::fs::read(&path) {
            let cut = truncate_to.min(bytes.len());
            bytes.truncate(cut);
            if let Some(last) = bytes.last_mut() {
                *last ^= 0x5a;
            }
            return std::fs::write(&path, bytes).is_ok();
        }
        false
    }

    pub fn page_count(&self) -> u64 {
        self.index.page_count()
    }

    pub fn block_count(&self) -> usize {
        self.index.len()
    }

    pub fn dirty_count(&self) -> usize {
        self.lifecycle.checkpoint_work().dirty_summary().0
    }

    pub fn shard_is_dirty(&self, shard: usize) -> bool {
        self.lifecycle
            .checkpoint_work()
            .checkpoint_status(shard % SHARDS, CheckpointLock::Wait)
            .map_or(true, |(_, dirty)| dirty)
    }

    pub fn block_shard(id: &BlockId) -> usize {
        crate::fs::storage_address::disk_shard(id)
    }

    pub fn close(self) {
        self.catalog.stop_checkpoints();
    }
}
