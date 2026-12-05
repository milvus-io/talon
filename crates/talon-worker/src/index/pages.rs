//! Page rows, read pins, and pending work attached to directory slots.
use super::{BlockIndex, CheckpointContended, CheckpointLock, Geometry, PageUnit};
use crate::filesystem::page_access_shard::{Address, JournalState};
use crate::filesystem::storage_address::DiskId;
use crate::residency::block_key::BlockKey;
use crate::residency::compact::Pin;
use crate::residency::page_state::{
    expired, PageAge, PageRow, PageWord, ACCESSED, CLOSED, ONE_READER, PINNED, RETRY, RETRY_SHIFT,
};
use crate::residency::page_table::PageMap;
use std::collections::{BTreeMap, BTreeSet};
use std::hash::{DefaultHasher, Hash, Hasher};
use std::ops::Range;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, OnceLock, RwLock};
use talon_core::PageIndex;

// Match the two-hex-digit disk directories for bounded checkpoint traversal.
pub(crate) const SHARDS: usize = 256;

pub(crate) fn disk_shard_key(id: &BlockKey) -> usize {
    let mut hash = DefaultHasher::new();
    id.hash(&mut hash);
    (hash.finish() >> 56) as usize
}

impl BlockIndex {
    pub(crate) fn tracks_page_access(&self) -> bool {
        self.page_work.tracking()
    }

    pub(crate) fn page_checkpoints(&self) -> PageCheckpoints<'_> {
        self.page_work.checkpoints()
    }

    pub(crate) fn retry_page_checkpoint(&self, slot: usize, address: &Address, oldest: u64) {
        self.with_page_slot(slot, |id, rows| {
            if &rows.address(id) == address {
                self.page_work.mark(id, slot, oldest, true);
            }
        });
    }

    pub(crate) fn scan_pending_page_slot<T>(
        &self,
        slots: Range<usize>,
        inspect: impl FnOnce(usize, &BlockKey, PageSet<'_>) -> T,
    ) -> Option<(usize, Option<T>)> {
        if slots.is_empty() {
            return None;
        }
        let slot = self.page_work.next_pending(slots)?;
        let result = self.with_page_slot(slot, |id, rows| inspect(slot, id, rows));
        Some((slot, result))
    }

    pub(crate) fn pending_pages(
        &self,
        slot: usize,
        retry_from: Option<u32>,
        limit: usize,
    ) -> (bool, Vec<u32>) {
        self.page_work.scan_pending(slot, retry_from, limit)
    }

    pub(crate) fn finish_page_cleanup(&self, id: &BlockKey) {
        self.with_pages(id, true, |slot, _| self.page_work.clear_pending(slot));
    }

    /// A fill preserves any newer read age recorded after publication.
    /// Startup restores ages before serving reads.
    pub(crate) fn register_page_access(
        &self,
        id: &BlockKey,
        page: PageIndex,
        access: Option<u64>,
        now: u64,
        fill: bool,
    ) {
        self.with_pages(id, true, |slot, rows| {
            let Some(row) = rows.get(page.0) else { return };
            if fill {
                self.page_work.record_fill(id, slot, page, row, access, now);
            } else {
                row.restore(access);
            }
        });
    }

    /// Under the fill gate, register the published page and pin it for both
    /// lifecycle and capacity eviction with one directory lookup.
    pub(crate) fn pin_catalog_fill(
        self: &Arc<Self>,
        id: &BlockKey,
        page: PageIndex,
        now: Option<u64>,
    ) -> (Option<PageReadGuard>, Option<Pin>) {
        self.with_pages(id, false, |slot, rows| {
            let row = rows.get(page.0)?;
            self.page_work
                .record_fill(id, slot, page, row, now, now.unwrap_or_default());
            let read = PageReadGuard::acquire(
                self,
                slot,
                page.0,
                std::iter::once((row.state, ())),
                |_, ()| {},
            );
            let pin = row
                .state
                .admitted()
                .then(|| self.pin_catalog_page(slot, page));
            Some((read, pin))
        })
        .flatten()
        .unwrap_or_default()
    }

    pub(crate) fn select_page(
        &self,
        slot: usize,
        page: u32,
        state: &PageWord,
        flags: u32,
    ) -> Option<PageSelection> {
        self.page_work.select_page(slot, page, state, flags)
    }

    pub(crate) fn claim_page(
        &self,
        id: &BlockKey,
        page: PageIndex,
        lease: &PageSelection,
        now: u64,
        tti: Option<u64>,
    ) -> bool {
        if !lease.belongs_to(&self.page_work) {
            return false;
        }
        self.with_pages(id, false, |slot, rows| {
            rows.get(page.0)
                .is_some_and(|row| self.page_work.claim_page(slot, row, lease, now, tti))
        })
        .unwrap_or(false)
    }

    pub(crate) fn abort_page(
        &self,
        id: &BlockKey,
        page: PageIndex,
        lease: &PageSelection,
        reason: usize,
    ) {
        if !lease.belongs_to(&self.page_work) {
            return;
        }
        self.with_pages(id, true, |slot, rows| {
            if let Some(row) = rows.get(page.0) {
                self.page_work.abort_page(slot, row, lease, reason);
            }
        });
    }

    pub(crate) fn claim_all_pages(&self, id: &BlockKey) -> Option<BlockPageClaim> {
        let mut claim = BlockPageClaim::new(self.page_work.clone());
        // The exclusive directory (standalone: page table) borrow serializes
        // this check with complete range pin and release, while the stripe
        // separates pending GC selections from reads and claimed deletions.
        let valid = self.with_pages(id, true, |slot, rows| {
            claim.acquire(slot, rows.len(), false).is_some()
        });
        valid.unwrap_or(true).then_some(claim)
    }

    #[cfg(test)]
    pub(crate) fn page_operation_counts(&self, slot: usize) -> (usize, usize) {
        self.page_work.operation_counts(slot)
    }

    #[cfg(test)]
    pub(crate) fn pause_next_block_claim_drop(
        &self,
    ) -> (
        tokio::sync::oneshot::Receiver<()>,
        std::sync::mpsc::Sender<()>,
    ) {
        self.page_work.pause_next_block_claim_drop()
    }
}

#[derive(Default)]
pub(crate) struct PageEntry {
    pub(crate) unit: PageUnit,
    pub(crate) state: PageWord,
}

/// In-memory index fixtures use these rows. The journal-backed index borrows
/// its geometry and lifecycle state directly from the catalog.
#[derive(Default)]
pub(crate) struct PageRows {
    rows: PageMap<PageEntry>,
    ages: PageMap<PageAge>,
}
impl std::ops::Deref for PageRows {
    type Target = PageMap<PageEntry>;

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
    #[cfg(test)]
    pub(crate) fn has_age_slots(&self) -> bool {
        !self.ages.is_empty()
    }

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
    pub(crate) fn address(&self, key: &BlockKey) -> Address {
        let disk = match self {
            Self::Catalog(geometry, _) => geometry.disk_id(),
            Self::Legacy(..) => None,
        };
        Address::of(disk, key)
    }

    pub(crate) fn len(&self) -> usize {
        match self {
            Self::Catalog(geometry, _) => geometry.page_count(),
            Self::Legacy(_, _, count) => *count,
        }
    }

    pub(crate) fn get(&self, page: u32) -> Option<PageRow<'_>> {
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

    pub(crate) fn iter_from(&self, start: u32) -> impl Iterator<Item = (u32, PageRow<'_>)> {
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

pub(crate) struct BlockPageClaim {
    work: Arc<PageWork>,
    operation: Option<(usize, u64)>,
    len: usize,
}

pub(crate) type PageTable = Arc<RwLock<PageRows>>;

pub(crate) struct PageReadGuard {
    index: Arc<BlockIndex>,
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
        index: &Arc<BlockIndex>,
        slot: usize,
        start: u32,
        mut rows: impl Iterator<Item = (&'a PageWord, T)>,
        mut touch: impl FnMut(&PageWord, T),
    ) -> Option<Self> {
        let (first, access) = rows.next()?;
        let work = &index.page_work;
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
            let work = &self.index.page_work;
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
            let work = &self.index.page_work;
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

pub(crate) struct PageSelection {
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

    fn checkpoints(&self) -> PageCheckpoints<'_> {
        PageCheckpoints {
            shards: &self.shards,
        }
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
    fn pause_next_block_claim_drop(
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
    fn operation_counts(&self, slot: usize) -> (usize, usize) {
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

    pub(super) fn remove_selection(&self, slot: usize, page: u32) {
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

    fn mark(&self, id: &BlockKey, slot: usize, now: u64, replace: bool) {
        if self.tracking() {
            self.checkpoints()
                .shard(disk_shard_key(id))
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

    fn next_pending(&self, range: Range<usize>) -> Option<usize> {
        self.pending
            .lock()
            .unwrap()
            .range(range)
            .next()
            .map(|(&slot, _)| slot)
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

    pub(super) fn cancel_retry(&self, slot: usize, page: u32) {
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
            self.mark(id, slot, crate::residency::clock::access_millis(), true);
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
            let mut work = self.checkpoints().shard(disk_shard_key(id)).lock().unwrap();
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

impl BlockPageClaim {
    pub(super) fn new(work: Arc<PageWork>) -> Self {
        Self {
            work,
            operation: None,
            len: 0,
        }
    }

    pub(super) fn acquire(&mut self, slot: usize, len: usize, nonblocking: bool) -> Option<()> {
        let operations = self.work.operations(slot);
        let mut active = if nonblocking {
            crate::residency::lock::uncontended(operations.try_lock())?
        } else {
            operations.lock().unwrap()
        };
        if active.blocks_claim(slot) {
            return None;
        }
        let identity = self.work.next_identity();
        active.insert((slot, BLOCK_CLAIM), identity);
        self.operation = Some((slot, identity));
        self.len = len;
        Some(())
    }

    pub fn len(&self) -> usize {
        self.len
    }
}
impl Drop for BlockPageClaim {
    fn drop(&mut self) {
        if let Some((slot, identity)) = self.operation {
            let mut active = self.work.operations(slot).lock().unwrap();
            #[cfg(test)]
            {
                let barrier = self.work.block_claim_drop_barrier.lock().unwrap().take();
                if let Some((dropping, resume)) = barrier {
                    let _ = dropping.send(());
                    let _ = resume.recv();
                }
            }
            if active.get((slot, BLOCK_CLAIM)) == Some(identity) {
                active.remove((slot, BLOCK_CLAIM));
            }
        }
    }
}

pub(crate) struct CheckpointSample {
    pub revision: u64,
    pub consume: bool,
    pub oldest: Option<u64>,
    pub replace: bool,
}

/// Access checkpoint state, independent of page claims and pending cleanup.
pub(crate) struct PageCheckpoints<'a> {
    shards: &'a OnceLock<Box<[Mutex<CheckpointShard>; SHARDS]>>,
}

impl<'a> PageCheckpoints<'a> {
    fn shard(&self, shard: usize) -> &'a Mutex<CheckpointShard> {
        &self.shards.get().expect("access tracking configured")[shard]
    }

    #[cfg(test)]
    pub(crate) fn slot_dirty(&self, shard: usize, slot: usize) -> Option<(u64, bool)> {
        self.shard(shard).lock().unwrap().get(slot)
    }

    #[cfg(test)]
    pub(crate) fn removal_count(&self, shard: usize) -> usize {
        self.shard(shard).lock().unwrap().removed.len()
    }

    pub(crate) fn checkpoint_status(
        &self,
        shard: usize,
        lock: CheckpointLock,
    ) -> Result<(u64, bool), CheckpointContended> {
        let work = self.checkpoint_state(shard, lock)?;
        Ok((
            work.membership,
            work.membership != work.checkpointed_membership || !work.dirty.is_empty(),
        ))
    }

    // Called while the caller still holds the directory borrow.
    pub(crate) fn begin_checkpoint_sample(
        &self,
        shard: usize,
        slot: usize,
        full: bool,
        membership: u64,
        lock: CheckpointLock,
    ) -> Result<Option<CheckpointSample>, CheckpointContended> {
        let mut work = self.checkpoint_state(shard, lock)?;
        let dirty = work.get(slot);
        if !full && dirty.is_none() {
            return Ok(None);
        }
        // A later tombstone must still be followed by the replacement
        // of any reincarnated block. The final shutdown pass also reads
        // without clearing so contention or an oversized delta can skip
        // the shard without needing any lock to roll back.
        let revision = work.membership;
        let consume = matches!(lock, CheckpointLock::Wait) && revision == membership;
        let touched = if consume { work.take(slot) } else { None };
        drop(work);
        let replace = full || dirty.is_some_and(|(_, replace)| replace);
        Ok(Some(CheckpointSample {
            revision,
            consume,
            oldest: touched.map(|(oldest, _)| oldest),
            replace,
        }))
    }

    fn checkpoint_state(
        &self,
        shard: usize,
        lock: CheckpointLock,
    ) -> Result<std::sync::MutexGuard<'_, CheckpointShard>, CheckpointContended> {
        let state = self.shard(shard);
        lock.lock(|| state.lock(), || state.try_lock())
    }

    /// Delta checkpoints jump directly between dirty group bits.
    pub(crate) fn checkpoint_dirty_slots(
        &self,
        shard: usize,
        cursor: &mut usize,
        ceiling: usize,
        lock: CheckpointLock,
    ) -> Result<Vec<usize>, CheckpointContended> {
        let work = self.checkpoint_state(shard, lock)?;
        let mut slots = Vec::new();
        while slots.len() < 64 {
            let Some(slot) = work.next_dirty(*cursor, ceiling) else {
                *cursor = ceiling;
                break;
            };
            slots.push(slot);
            *cursor = slot + 1;
        }
        Ok(slots)
    }

    pub(crate) fn checkpoint_journal(
        &self,
        shard: usize,
        membership: u64,
        lock: CheckpointLock,
    ) -> Result<(JournalState, Vec<Address>), CheckpointContended> {
        let work = self.checkpoint_state(shard, lock)?;
        let mut journal = work.journal;
        journal.full |= work.removal_overflow != 0;
        let removed = if journal.compact() {
            Vec::new()
        } else {
            work.removed
                .range(..=membership)
                .map(|(_, address)| *address)
                .collect()
        };
        Ok((journal, removed))
    }

    pub(crate) fn set_checkpoint_journal(&self, shard: usize, journal: JournalState) {
        self.shard(shard).lock().unwrap().journal = journal;
    }

    pub(crate) fn require_checkpoint_rebuild(&self, shard: usize) {
        self.shard(shard).lock().unwrap().journal.full = true;
    }

    pub(crate) fn checkpoint_finished(&self, shard: usize, membership: u64) {
        let mut work = self.shard(shard).lock().unwrap();
        work.checkpointed_membership = membership;
        // Taking the last dirty group can leave an empty B-tree root. Release
        // its allocation once the checkpoint owns no dirty work to retry.
        if work.dirty.is_empty() {
            work.dirty.clear();
        }
        work.removed.retain(|&revision, _| revision > membership);
        if work.removal_overflow <= membership {
            work.removal_overflow = 0;
        }
    }

    pub(crate) fn checkpoint_recovered(&self, shard: usize) {
        self.shard(shard).lock().unwrap().membership += 1;
    }

    pub(crate) fn checkpoint_backlog(&self) -> (usize, usize) {
        let mut removals = 0;
        let mut rebuilds = 0;
        if let Some(shards) = self.shards.get() {
            for shard in shards.iter() {
                let work = shard.lock().unwrap();
                removals += work.removed.len();
                let pending =
                    work.membership != work.checkpointed_membership || !work.dirty.is_empty();
                rebuilds +=
                    usize::from(pending && (work.journal.compact() || work.removal_overflow != 0));
            }
        }
        (removals, rebuilds)
    }

    pub(crate) fn dirty_summary(&self) -> (usize, Option<u64>) {
        let mut count = 0;
        let mut oldest: Option<u64> = None;
        for shard in self
            .shards
            .get()
            .into_iter()
            .flat_map(|shards| shards.iter())
        {
            for dirty in shard.lock().unwrap().dirty.values() {
                count += dirty.slots.count_ones() as usize;
                oldest = Some(oldest.map_or(dirty.oldest, |old| old.min(dirty.oldest)));
            }
        }
        (count, oldest)
    }
}
