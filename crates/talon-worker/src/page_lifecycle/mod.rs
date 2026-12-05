//! Page residency and idle age. Disk operations never run under these locks.
use crate::block_key::BlockKey;
use crate::catalog::{DiskId, Geometry};
use crate::index::{CheckpointContended, CheckpointLock};
use crate::page_access_shard::{
    Address, CheckpointTooLarge, JournalState, PAGE_BYTES, RECORD_HEADER,
};
use crate::page_state::{
    PageAge, PageRow, PageWord, ACCESSED, CLOSED, DIRTY, ONE_READER, PINNED, RETRY, RETRY_SHIFT,
};
use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::hash::{DefaultHasher, Hash, Hasher};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, OnceLock, RwLock, Weak};
use talon_core::{BlockId, PageIndex};

// Match the existing two-hex-digit disk directories. This also lets checkpoint
// traversal retain only one directory's state at a time.
pub(crate) const SHARDS: usize = 256;
const DIRECTORY_SHARDS: usize = 256;

mod checkpoint;
mod mutation;
#[cfg(test)]
mod tests;

pub(crate) use checkpoint::{CheckpointInventory, PageSnapshot};
pub(crate) use mutation::{GcCandidate, PagedMutation};

#[derive(Default)]
pub(crate) struct PageEntry {
    pub(crate) unit: crate::index::PageUnit,
    pub(crate) state: PageWord,
}

/// In-memory index fixtures use these rows. The journal-backed index borrows
/// its geometry and lifecycle state directly from the catalog.
#[derive(Default)]
pub(crate) struct PageRows {
    rows: crate::page_table::PageMap<PageEntry>,
    ages: crate::page_table::PageMap<PageAge>,
}
impl std::ops::Deref for PageRows {
    type Target = crate::page_table::PageMap<PageEntry>;

    fn deref(&self) -> &Self::Target {
        &self.rows
    }
}
impl std::ops::DerefMut for PageRows {
    fn deref_mut(&mut self) -> &mut Self::Target {
        &mut self.rows
    }
}
impl PageRows {
    pub(crate) fn track_age(&mut self, page: u32) {
        self.ages.get_or_insert_with(page, PageAge::unknown);
    }

    pub(crate) fn track_resident_ages(&mut self) {
        for (&page, row) in self.rows.iter() {
            if row.unit.resident() {
                self.ages.get_or_insert_with(page, PageAge::unknown);
            }
        }
    }

    pub(crate) fn forget_page(&mut self, page: u32) -> u32 {
        self.ages.remove(&page);
        let row = self.rows.get_mut(&page).expect("resident page");
        std::mem::take(row.state.0.get_mut())
    }
}

pub(crate) enum PageSet<'a> {
    Catalog(&'a Geometry, Option<&'a PageAge>),
    Legacy(&'a PageRows, &'a PageTable, usize),
}

impl PageSet<'_> {
    fn address(&self, key: &BlockKey) -> Address {
        let disk = match self {
            Self::Catalog(geometry, _) => geometry.disk_id(),
            Self::Legacy(..) => None,
        };
        Address::of(disk, key)
    }

    fn len(&self) -> usize {
        match self {
            Self::Catalog(geometry, _) => geometry.page_count(),
            Self::Legacy(_, _, count) => *count,
        }
    }

    fn get(&self, page: u32) -> Option<PageRow<'_>> {
        match self {
            Self::Catalog(geometry, age) => geometry.page_row(page, *age),
            Self::Legacy(rows, ..) => {
                let row = rows.get(&page)?;
                row.unit.resident().then_some(PageRow {
                    state: &row.state,
                    age: rows.ages.get(&page),
                })
            }
        }
    }

    fn iter_from(&self, start: u32) -> impl Iterator<Item = (u32, PageRow<'_>)> {
        let (catalog, legacy) = match self {
            Self::Catalog(geometry, age) => (Some(geometry.page_rows_from(start, *age)), None),
            Self::Legacy(rows, ..) => (
                None,
                Some(rows.range(start..).filter_map(|(&page, row)| {
                    row.unit.resident().then_some((
                        page,
                        PageRow {
                            state: &row.state,
                            age: rows.ages.get(&page),
                        },
                    ))
                })),
            ),
        };
        catalog
            .into_iter()
            .flatten()
            .chain(legacy.into_iter().flatten())
    }
}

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

pub(crate) struct BlockPageClaim {
    work: Arc<PageWork>,
    operation: Option<(usize, u64)>,
    len: usize,
}

pub(crate) type PageTable = Arc<RwLock<PageRows>>;

pub(crate) struct PageReadGuard {
    index: Arc<crate::BlockIndex>,
    slot: usize,
    ticket: u64,
    len: u32,
    accessed_at: Option<u64>,
    successful: bool,
}

impl PageReadGuard {
    fn pin(page: u32, state: &PageWord) -> Option<()> {
        match state.fetch_update(Ordering::AcqRel, Ordering::Relaxed, |flags| {
            (flags & CLOSED == 0 && flags & PINNED != PINNED).then(|| flags + ONE_READER)
        }) {
            Ok(_) => Some(()),
            Err(flags) => {
                if flags & PINNED == PINNED {
                    static REPORTED: AtomicBool = AtomicBool::new(false);
                    if !REPORTED.swap(true, Ordering::Relaxed) {
                        tracing::warn!(page, "resident page reader limit reached");
                    }
                }
                None
            }
        }
    }

    /// Pin the resident prefix while the caller holds the directory and page
    /// rows stable. The caller drops a partial guard outside those locks.
    pub(crate) fn acquire<'a, T>(
        index: &Arc<crate::BlockIndex>,
        slot: usize,
        start: u32,
        mut rows: impl Iterator<Item = (&'a PageWord, T)>,
        mut touch: impl FnMut(&PageWord, T),
    ) -> Option<Self> {
        let (first, access) = rows.next()?;
        let work = index.page_work();
        let ticket = {
            let mut active = work.operations(slot).lock().unwrap();
            if active.get((slot, BLOCK_CLAIM)).is_some() {
                return None;
            }
            Self::pin(start, first)?;
            let ticket = work.next_identity();
            active.insert((slot, ticket), u64::from(start));
            ticket
        };
        // The directory (or standalone page table) remains borrowed until
        // the range is pinned. Other slots can use this operation stripe.
        touch(first, access);
        let mut len = 1;
        for (state, access) in rows {
            if Self::pin(start + len, state).is_none() {
                break;
            }
            touch(state, access);
            len += 1;
        }
        Some(Self {
            index: index.clone(),
            slot,
            ticket,
            len,
            accessed_at: None,
            successful: false,
        })
    }

    pub(crate) fn covers(&self, len: u32) -> bool {
        self.len == len
    }

    pub fn record_access_and_release(mut self, now: Option<u64>) {
        self.accessed_at = now;
        self.successful = true;
    }

    #[cfg(test)]
    pub fn record_access(&self, now: u64) {
        assert_eq!(self.len, 1);
        self.index.with_page_slot(self.slot, |id, rows| {
            let work = self.index.page_work();
            let active = work.operations(self.slot).lock().unwrap();
            let Some(page) = active
                .get((self.slot, self.ticket))
                .map(|start| start as u32)
            else {
                return;
            };
            drop(active);
            if let Some(row) = rows.get(page) {
                let changed = row.touch(now);
                let flags = row
                    .state
                    .fetch_update(Ordering::AcqRel, Ordering::Relaxed, |flags| {
                        Some((flags & !RETRY) | ACCESSED)
                    })
                    .unwrap();
                if changed {
                    work.mark(id, self.slot, now, false);
                }
                if flags & RETRY != 0 {
                    work.cancel_retry(self.slot, page);
                }
            }
        });
    }
}

impl Drop for PageReadGuard {
    fn drop(&mut self) {
        self.index.with_page_slot(self.slot, |id, rows| {
            let work = self.index.page_work();
            let start = work
                .operations(self.slot)
                .lock()
                .unwrap()
                .remove((self.slot, self.ticket));
            let Some(start) = start.map(|start| start as u32) else {
                // A detached block may already have reused this slot.
                return;
            };
            let mut changed_age = false;
            let mut release = |page, row: PageRow<'_>| {
                if self.successful {
                    changed_age |= self.accessed_at.is_some_and(|now| row.touch(now));
                    let flags = row
                        .state
                        .fetch_update(Ordering::AcqRel, Ordering::Relaxed, |flags| {
                            debug_assert!(flags & PINNED != 0);
                            Some(((flags - ONE_READER) & !RETRY) | ACCESSED)
                        })
                        .unwrap();
                    if flags & RETRY != 0 {
                        work.cancel_retry(self.slot, page);
                    }
                } else {
                    let flags = row.state.fetch_sub(ONE_READER, Ordering::Release);
                    debug_assert!(flags & PINNED != 0);
                }
            };
            if self.len == 1 {
                if let Some(row) = rows.get(start) {
                    release(start, row);
                }
            } else {
                for (page, row) in rows.iter_from(start) {
                    if page - start >= self.len {
                        break;
                    }
                    release(page, row);
                }
            }
            if changed_age {
                work.mark(id, self.slot, self.accessed_at.unwrap(), false);
            }
        });
    }
}

fn retry(flags: u32) -> Option<usize> {
    let value = (flags & RETRY) >> RETRY_SHIFT;
    (value != 0).then(|| value as usize - 1)
}

pub(crate) fn expired(last: Option<u64>, now: u64, tti: u64) -> bool {
    last.map_or(true, |last| now.saturating_sub(last) > tti)
}

const OPERATION_SHARDS: usize = 64;
// Each slot orders pending selections before operations that block a whole
// claim. Page keys store a selection identity, read tickets store their start
// page, and the last key stores the whole-block claim's identity.
const FIRST_CLOSED_PAGE: u64 = 1 << 32;
const FIRST_READ_TICKET: u64 = 2 << 32;
const BLOCK_CLAIM: u64 = u64::MAX;
type OperationKey = (usize, u64);

// One operation fits in a stripe without allocating a tree.
#[derive(Default)]
enum ActivePages {
    #[default]
    Empty,
    One(OperationKey, u64),
    Tree(BTreeMap<OperationKey, u64>),
}

impl ActivePages {
    fn insert(&mut self, key: OperationKey, value: u64) {
        match self {
            Self::Empty => *self = Self::One(key, value),
            Self::One(current, old) if *current == key => *old = value,
            Self::One(current, old) => {
                *self = Self::Tree(BTreeMap::from([(*current, *old), (key, value)]));
            }
            Self::Tree(tree) => {
                tree.insert(key, value);
            }
        }
    }

    fn get(&self, key: OperationKey) -> Option<u64> {
        match self {
            Self::One(current, value) if *current == key => Some(*value),
            Self::Tree(tree) => tree.get(&key).copied(),
            _ => None,
        }
    }

    fn remove(&mut self, key: OperationKey) -> Option<u64> {
        match self {
            Self::One(current, value) if *current == key => {
                let value = *value;
                *self = Self::Empty;
                Some(value)
            }
            Self::Tree(tree) => {
                let removed = tree.remove(&key);
                if tree.is_empty() {
                    *self = Self::Empty;
                }
                removed
            }
            _ => None,
        }
    }

    fn blocks_claim(&self, slot: usize) -> bool {
        match self {
            Self::One((current, key), _) => *current == slot && *key >= FIRST_CLOSED_PAGE,
            Self::Tree(tree) => tree
                .range((slot, FIRST_CLOSED_PAGE)..=(slot, BLOCK_CLAIM))
                .next()
                .is_some(),
            Self::Empty => false,
        }
    }

    fn remove_selection(&mut self, slot: usize, page: u32) {
        if self.remove((slot, u64::from(page))).is_none() {
            self.remove((slot, FIRST_CLOSED_PAGE + u64::from(page)));
        }
    }

    fn invalidate_legacy_page(&mut self, slot: usize, page: u32, pinned: bool) {
        self.remove_selection(slot, page);
        if !pinned {
            return;
        }
        // Standalone readers use one ticket per page because public
        // clear_page may forcibly retire that page while others stay pinned.
        let retired = |&(current, key): &OperationKey, &start: &u64| {
            current == slot
                && (FIRST_READ_TICKET..BLOCK_CLAIM).contains(&key)
                && start == u64::from(page)
        };
        match self {
            Self::One(key, start) if retired(key, start) => *self = Self::Empty,
            Self::Tree(tree) => {
                tree.retain(|key, start| !retired(key, start));
                if tree.is_empty() {
                    *self = Self::Empty;
                }
            }
            _ => {}
        }
    }

    fn invalidate_block(&mut self, slot: usize) {
        match self {
            Self::One((current, _), _) if *current == slot => *self = Self::Empty,
            Self::Tree(tree) => {
                while let Some((&key, _)) = tree.range((slot, 0)..=(slot, BLOCK_CLAIM)).next() {
                    tree.remove(&key);
                }
                if tree.is_empty() {
                    *self = Self::Empty;
                }
            }
            _ => {}
        }
    }
}

struct PageSelection {
    work: Arc<PageWork>,
    slot: usize,
    page: u32,
    identity: u64,
}

impl PageSelection {
    fn belongs_to(&self, work: &Arc<PageWork>) -> bool {
        Arc::ptr_eq(&self.work, work)
    }

    fn current(&self, active: &ActivePages, slot: usize) -> bool {
        self.slot == slot && active.get((slot, u64::from(self.page))) == Some(self.identity)
    }
}

impl Drop for PageSelection {
    fn drop(&mut self) {
        let mut active = self.work.operations(self.slot).lock().unwrap();
        if self.current(&active, self.slot) {
            active.remove((self.slot, u64::from(self.page)));
        }
    }
}

#[derive(Default)]
struct Pending {
    cleanup: bool,
    retries: BTreeSet<u32>,
}

// One record covers 64 directory slots. Clean resident blocks own no
// checkpoint or retry records. Oldest is conservative within a dirty group.
struct DirtyGroup {
    slots: u64,
    replace: u64,
    oldest: u64,
}

#[derive(Default)]
struct CheckpointShard {
    dirty: BTreeMap<usize, DirtyGroup>,
    membership: u64,
    checkpointed_membership: u64,
    removed: BTreeMap<u64, Address>,
    removal_overflow: u64,
    journal: JournalState,
}
impl CheckpointShard {
    fn mark(&mut self, slot: usize, now: u64, replace: bool) {
        let mask = 1 << (slot % 64);
        let group = self.dirty.entry(slot / 64).or_insert(DirtyGroup {
            slots: 0,
            replace: 0,
            oldest: now,
        });
        group.slots |= mask;
        group.oldest = group.oldest.min(now);
        if replace {
            group.replace |= mask;
        }
    }

    fn get(&self, slot: usize) -> Option<(u64, bool)> {
        let mask = 1 << (slot % 64);
        let group = self.dirty.get(&(slot / 64))?;
        (group.slots & mask != 0).then_some((group.oldest, group.replace & mask != 0))
    }

    fn take(&mut self, slot: usize) -> Option<(u64, bool)> {
        let mask = 1 << (slot % 64);
        let group = self.dirty.get_mut(&(slot / 64))?;
        if group.slots & mask == 0 {
            return None;
        }
        let result = (group.oldest, group.replace & mask != 0);
        group.slots &= !mask;
        group.replace &= !mask;
        if group.slots == 0 {
            self.dirty.remove(&(slot / 64));
        }
        Some(result)
    }

    fn next_dirty(&self, start: usize, ceiling: usize) -> Option<usize> {
        if start >= ceiling {
            return None;
        }
        let group_start = start / 64;
        let slot = self
            .dirty
            .range(group_start..)
            .find_map(|(&group, dirty)| {
                let slots = if group == group_start {
                    dirty.slots & (u64::MAX << (start % 64))
                } else {
                    dirty.slots
                };
                (slots != 0).then(|| group * 64 + slots.trailing_zeros() as usize)
            })?;
        (slot < ceiling).then_some(slot)
    }

    fn removed(&mut self, address: Address) {
        self.membership += 1;
        if self.journal.generation == 0 || self.removed.len() == 8192 {
            // A first base can already be sampling, or the removal queue can
            // be at capacity. Force another full cut if it missed this removal.
            self.removal_overflow = self.membership;
        } else {
            self.removed.insert(self.membership, address);
        }
    }
}

pub(crate) struct PageWork {
    track_access: AtomicBool,
    next_identity: AtomicU64,
    active: OnceLock<Box<[Mutex<ActivePages>; OPERATION_SHARDS]>>,
    shards: OnceLock<Box<[Mutex<CheckpointShard>; SHARDS]>>,
    pending: Mutex<BTreeMap<usize, Pending>>,
    has_pending: AtomicBool,
    #[cfg(test)]
    block_claim_drop_barrier: Mutex<Option<BlockClaimDropBarrier>>,
}

#[cfg(test)]
type BlockClaimDropBarrier = (
    tokio::sync::oneshot::Sender<()>,
    std::sync::mpsc::Receiver<()>,
);

impl Default for PageWork {
    fn default() -> Self {
        Self {
            track_access: AtomicBool::new(false),
            next_identity: AtomicU64::new(FIRST_READ_TICKET),
            active: OnceLock::new(),
            shards: OnceLock::new(),
            pending: Mutex::default(),
            has_pending: AtomicBool::new(false),
            #[cfg(test)]
            block_claim_drop_barrier: Mutex::default(),
        }
    }
}
impl PageWork {
    fn select_page(
        self: &Arc<Self>,
        slot: usize,
        page: u32,
        state: &PageWord,
        flags: u32,
    ) -> Option<PageSelection> {
        if flags & (CLOSED | PINNED) != 0 {
            return None;
        }
        let mut active = self.operations(slot).lock().unwrap();
        if active.get((slot, BLOCK_CLAIM)).is_some() {
            return None;
        }
        state
            .compare_exchange(
                flags,
                flags & !ACCESSED,
                Ordering::AcqRel,
                Ordering::Relaxed,
            )
            .ok()?;
        let identity = self.next_identity();
        active.insert((slot, u64::from(page)), identity);
        Some(PageSelection {
            work: self.clone(),
            slot,
            page,
            identity,
        })
    }

    fn claim_page(
        &self,
        slot: usize,
        row: PageRow<'_>,
        lease: &PageSelection,
        now: u64,
        tti: Option<u64>,
    ) -> bool {
        let mut active = self.operations(slot).lock().unwrap();
        let flags = row.state.load(Ordering::Acquire);
        if active.get((slot, BLOCK_CLAIM)).is_some()
            || !lease.current(&active, slot)
            || flags & (CLOSED | PINNED | ACCESSED) != 0
            || tti.is_some_and(|tti| !expired(row.age(), now, tti))
        {
            return false;
        }
        if row
            .state
            .compare_exchange(flags, flags | CLOSED, Ordering::AcqRel, Ordering::Relaxed)
            .is_err()
        {
            return false;
        }
        active.remove((slot, u64::from(lease.page)));
        active.insert(
            (slot, FIRST_CLOSED_PAGE + u64::from(lease.page)),
            lease.identity,
        );
        true
    }

    fn abort_page(&self, slot: usize, row: PageRow<'_>, lease: &PageSelection, reason: usize) {
        let mut active = self.operations(slot).lock().unwrap();
        let key = (slot, FIRST_CLOSED_PAGE + u64::from(lease.page));
        if slot == lease.slot && active.get(key) == Some(lease.identity) {
            row.state
                .fetch_update(Ordering::Release, Ordering::Relaxed, |flags| {
                    Some((flags & !(CLOSED | RETRY)) | ((reason as u32 + 1) << RETRY_SHIFT))
                })
                .unwrap();
            active.remove(key);
            active.insert((slot, u64::from(lease.page)), lease.identity);
            drop(active);
            self.schedule_retry(slot, lease.page);
        }
    }

    fn record_fill(
        &self,
        id: &BlockKey,
        slot: usize,
        page: PageIndex,
        row: PageRow<'_>,
        access: Option<u64>,
        now: u64,
    ) {
        if access.is_some_and(|access| row.touch(access)) {
            self.mark(id, slot, now, false);
        }
        // Readers can pin and touch concurrently. Retry scheduling and
        // checkpoint cuts that consume row state take the exclusive borrow.
        let state = row
            .state
            .fetch_update(Ordering::AcqRel, Ordering::Relaxed, |flags| {
                Some((flags & !RETRY) | ACCESSED)
            })
            .unwrap();
        if state & RETRY != 0 {
            self.cancel_retry(slot, page.0);
        }
    }

    pub(crate) fn tracking(&self) -> bool {
        self.track_access.load(Ordering::Acquire)
    }

    pub(crate) fn enable_tracking(&self) {
        self.shards
            .get_or_init(|| Box::new(std::array::from_fn(|_| Mutex::default())));
        self.track_access.store(true, Ordering::Release);
    }

    fn shard(&self, shard: usize) -> &Mutex<CheckpointShard> {
        &self.shards.get().expect("access tracking configured")[shard]
    }

    fn next_identity(&self) -> u64 {
        self.next_identity
            .fetch_update(Ordering::Relaxed, Ordering::Relaxed, |old| {
                old.checked_add(1)
            })
            .expect("page identity exhausted")
    }

    fn operations(&self, slot: usize) -> &Mutex<ActivePages> {
        &self
            .active
            .get_or_init(|| Box::new(std::array::from_fn(|_| Mutex::default())))
            [slot % OPERATION_SHARDS]
    }

    #[cfg(test)]
    pub(crate) fn pause_next_block_claim_drop(
        &self,
    ) -> (
        tokio::sync::oneshot::Receiver<()>,
        std::sync::mpsc::Sender<()>,
    ) {
        let (dropping, wait_for_drop) = tokio::sync::oneshot::channel();
        let (resume, wait_for_resume) = std::sync::mpsc::channel();
        *self.block_claim_drop_barrier.lock().unwrap() = Some((dropping, wait_for_resume));
        (wait_for_drop, resume)
    }

    #[cfg(test)]
    pub(crate) fn operation_counts(&self, slot: usize) -> (usize, usize) {
        let mut pages = 0;
        let mut blocks = 0;
        let mut count = |key| {
            if key == BLOCK_CLAIM {
                blocks += 1;
            } else if key < FIRST_READ_TICKET {
                pages += 1;
            }
        };
        match &*self.operations(slot).lock().unwrap() {
            ActivePages::One((current, key), _) if *current == slot => count(*key),
            ActivePages::Tree(tree) => {
                for (&(_, key), _) in tree.range((slot, 0)..=(slot, BLOCK_CLAIM)) {
                    count(key);
                }
            }
            _ => {}
        }
        (blocks, pages)
    }

    pub(crate) fn remove_selection(&self, slot: usize, page: u32) {
        if let Some(shards) = self.active.get() {
            shards[slot % OPERATION_SHARDS]
                .lock()
                .unwrap()
                .remove_selection(slot, page);
        }
    }

    fn invalidate_block(&self, slot: usize) {
        if let Some(shards) = self.active.get() {
            shards[slot % OPERATION_SHARDS]
                .lock()
                .unwrap()
                .invalidate_block(slot);
        }
    }

    pub(crate) fn mark(&self, id: &BlockKey, slot: usize, now: u64, replace: bool) {
        if self.tracking() {
            self.shard(disk_shard_key(id))
                .lock()
                .unwrap()
                .mark(slot, now, replace);
        }
    }

    fn schedule_retry(&self, slot: usize, page: u32) {
        let mut pending = self.pending.lock().unwrap();
        pending.entry(slot).or_default().retries.insert(page);
        self.has_pending.store(true, Ordering::Relaxed);
    }

    fn scan_pending(&self, slot: usize, retry_from: Option<u32>, limit: usize) -> (bool, Vec<u32>) {
        let pending = self.pending.lock().unwrap();
        pending.get(&slot).map_or((false, Vec::new()), |pending| {
            let retries = retry_from.map_or_else(Vec::new, |start| {
                pending
                    .retries
                    .range(start..)
                    .copied()
                    .take(limit)
                    .collect()
            });
            (pending.cleanup, retries)
        })
    }

    pub(crate) fn cancel_retry(&self, slot: usize, page: u32) {
        let mut pending = self.pending.lock().unwrap();
        if let Some(work) = pending.get_mut(&slot) {
            work.retries.remove(&page);
            if work.retries.is_empty() && !work.cleanup {
                pending.remove(&slot);
                self.has_pending
                    .store(!pending.is_empty(), Ordering::Relaxed);
            }
        }
    }

    fn clear_pending(&self, slot: usize) {
        if self.has_pending.load(Ordering::Relaxed) {
            let mut pending = self.pending.lock().unwrap();
            pending.remove(&slot);
            self.has_pending
                .store(!pending.is_empty(), Ordering::Relaxed);
        }
    }

    pub(crate) fn added_page(&self, id: &BlockKey, slot: usize, attached: &AtomicBool) {
        if !self.tracking() && !self.has_pending.load(Ordering::Relaxed) {
            return;
        }
        let mut pending = self.pending.lock().unwrap();
        if !attached.load(Ordering::Relaxed) {
            return;
        }
        if pending.get(&slot).is_some_and(|work| work.cleanup) {
            pending.remove(&slot);
            self.has_pending
                .store(!pending.is_empty(), Ordering::Relaxed);
        }
        self.mark_structural(id, slot);
    }

    pub(crate) fn mark_structural(&self, id: &BlockKey, slot: usize) {
        if self.tracking() {
            self.mark(id, slot, crate::eviction::access_millis(), true);
        }
    }

    pub(crate) fn removed_page(
        &self,
        id: &BlockKey,
        slot: usize,
        page: u32,
        empty: bool,
        flags: u32,
        attached: &AtomicBool,
    ) {
        if let Some(shards) = self.active.get() {
            shards[slot % OPERATION_SHARDS]
                .lock()
                .unwrap()
                .invalidate_legacy_page(slot, page, flags & PINNED != 0);
        }
        let retry = flags & RETRY != 0;
        if !retry && !empty && !self.tracking() {
            return;
        }
        let mut pending = self.pending.lock().unwrap();
        if !attached.load(Ordering::Relaxed) {
            return;
        }
        if retry || empty {
            if empty {
                pending.insert(
                    slot,
                    Pending {
                        cleanup: true,
                        retries: BTreeSet::new(),
                    },
                );
            } else if let Some(work) = pending.get_mut(&slot) {
                work.retries.remove(&page);
                if work.retries.is_empty() {
                    pending.remove(&slot);
                }
            }
            self.has_pending
                .store(!pending.is_empty(), Ordering::Relaxed);
        }
        self.mark_structural(id, slot);
    }

    pub(crate) fn detached(
        &self,
        id: &BlockKey,
        slot: usize,
        attached: Option<&AtomicBool>,
        disk: Option<DiskId>,
    ) {
        // Writers can retain an old entry without holding the directory.
        // Serialize their work publication with this slot's detachment.
        let mut pending = self.pending.lock().unwrap();
        if let Some(attached) = attached {
            attached.store(false, Ordering::Release);
        }
        self.invalidate_block(slot);
        pending.remove(&slot);
        self.has_pending
            .store(!pending.is_empty(), Ordering::Relaxed);
        if self.tracking() {
            let mut work = self.shard(disk_shard_key(id)).lock().unwrap();
            work.take(slot);
            // An empty table may have a removal snapshot in flight. Its
            // tombstone must survive even if that snapshot ultimately fails.
            work.removed(Address::of(disk, id));
        }
    }

    pub(crate) fn reset(&self) {
        self.track_access.store(false, Ordering::Relaxed);
        for shard in self
            .active
            .get()
            .into_iter()
            .flat_map(|shards| shards.iter())
        {
            *shard.lock().unwrap() = ActivePages::default();
        }
        for shard in self
            .shards
            .get()
            .into_iter()
            .flat_map(|shards| shards.iter())
        {
            *shard.lock().unwrap() = CheckpointShard::default();
        }
        self.pending.lock().unwrap().clear();
        self.has_pending.store(false, Ordering::Relaxed);
    }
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

fn disk_shard_key(id: &BlockKey) -> usize {
    let mut hash = DefaultHasher::new();
    id.hash(&mut hash);
    (hash.finish() >> 56) as usize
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
                let slot = self
                    .index
                    .page_work()
                    .pending
                    .lock()
                    .unwrap()
                    .range(start_slot..ceiling)
                    .next()
                    .map(|(&slot, _)| slot);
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
