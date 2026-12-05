//! Page residency and idle age. Disk operations never run under these locks.
use crate::block_key::BlockKey;
#[cfg(test)]
use crate::index::pages::PageTable;
use crate::index::pages::{
    disk_shard_key, BlockPageClaim, PageReadGuard, PageRows, PageSelection, PageSet, SHARDS,
};
use crate::index::{CheckpointContended, CheckpointLock};
use crate::page_access_shard::{Address, CheckpointTooLarge, PAGE_BYTES, RECORD_HEADER};
use crate::residency::page_state::{
    expired, PageRow, PageWord, CLOSED, DIRTY, PINNED, RETRY, RETRY_SHIFT,
};
use crate::storage_address::DiskId;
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

pub(crate) use checkpoint::{CheckpointInventory, PageSnapshot};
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
        self.index.page_work().tracking()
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
        let ceiling = *cursor
            .ceiling
            .get_or_insert_with(|| self.index.policy_scan_ceiling());
        let mut work = 0;
        while work < limit && out.len() + report.empty.len() < delete_limit {
            let start_slot = cursor.slot;
            let mut examined = 0;
            let budget = (limit - work).min(64);
            let mut inspect_slot = |slot, id: &BlockKey, rows: PageSet<'_>| {
                if slot != start_slot {
                    cursor.page = 0;
                }
                let retry_from = tti
                    .is_none()
                    .then(|| u32::try_from(cursor.page).ok())
                    .flatten();
                let (cleanup, retries) =
                    self.index
                        .page_work()
                        .scan_pending(slot, retry_from, budget + 1);
                if cleanup {
                    report.empty.push(self.mutation(id.clone()));
                    return false;
                }
                let Ok(start) = u32::try_from(cursor.page) else {
                    return false;
                };
                let inspect = |(page, row): (u32, PageRow<'_>)| {
                    examined += 1;
                    cursor.page = u64::from(page) + 1;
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
                self.index.scan_page_slot(start_slot..ceiling, inspect_slot)
            } else if start_slot < ceiling {
                let slot = self.index.page_work().next_pending(start_slot..ceiling);
                slot.map(|slot| {
                    let more = self
                        .index
                        .with_page_slot(slot, |id, rows| inspect_slot(slot, id, rows));
                    (slot, more)
                })
            } else {
                None
            };
            let Some((slot, more)) = scanned else {
                cursor.slot = 0;
                cursor.page = 0;
                cursor.ceiling = None;
                report.completed = true;
                break;
            };
            cursor.slot = slot;
            work += examined.max(1);
            if more != Some(true) {
                cursor.slot += 1;
                cursor.page = 0;
            }
        }
        (out, report)
    }
}
