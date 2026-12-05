//! In-memory block index.
//!
//! The [`BlockIndex`] maps each resident [`BlockId`] to its [`BlockMeta`]
//! (physical [`BlockForm`] + length) and tracks total resident bytes for
//! eviction. It is the central structure shared by the data path (hit/miss
//! decisions), the miss/loader path (commit on completion), and eviction
//! (byte accounting).
//!
//! Journal-backed blocks use the catalog directory for membership, geometry,
//! and allocation. Standalone entries keep an individual [`RwLock`] for
//! metadata and page updates. Readers borrow the entry while holding the
//! directory read lock. Writers retain an Arc and release the directory before
//! locking the entry. Removal/replacement retires the old entry under its write
//! lock, so writers racing with retirement retry their lookup.
use crate::filesystem::storage_address::{DiskId, StoreKind};
use crate::residency::block_key::{BlockIdentity, BlockKey};

mod catalog;
mod compact_policy;
mod directory;
pub(crate) mod pages;
mod policy;
mod rows;
pub(crate) use directory::{Directory, PagedAccessRecovery};
#[cfg(test)]
pub(crate) use rows::take_page_rows_visited;
pub(crate) use rows::{Geometry, Operation, Slab};
use std::collections::BTreeMap;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, RwLock, RwLockReadGuard};

use crate::residency::compact::{CompactPolicy, Pin, Selection, UnitState};
use crate::residency::packed::catalog::{AccessHandle, PolicyEntry, PolicyState};
#[cfg(test)]
use crate::residency::unit::CacheUnit;
use crate::residency::unit::{BlockActivity, LegacyBlockActivity, SharedUnit, UnitKey, UnitKind};
use pages::{PageEntry, PageReadGuard, PageRows, PageSet, PageTable, PageWork};

use talon_core::{BlockForm, BlockId, BlockMeta, PageIndex, PresentBitmap};

/// The result of a presence query — how a read should be served.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Presence {
    /// The whole block is resident; serve directly.
    Whole,
    /// The block is paged and every requested page is resident.
    PageHit,
    /// The block is paged but at least one requested page is absent.
    PageMiss,
    /// The block is not in the index at all.
    Miss,
}

pub(crate) struct BlockSummary {
    pub len: u64,
    pub shape: BlockShape,
    pub disk_id: Option<DiskId>,
}

pub(crate) enum BlockShape {
    Whole,
    Paged { page_size: u32 },
}

/// A thread-safe index of resident blocks.
#[derive(Default)]
pub struct BlockIndex {
    entries: Arc<RwLock<Directory>>,
    catalog: bool,
    small: RwLock<Vec<Arc<RwLock<crate::residency::packed::catalog::directory::Directory>>>>,
    resident_blocks: AtomicU64,
    resident_bytes: AtomicU64,
    resident_pages: AtomicU64,
    page_work: Arc<PageWork>,
    compact: Arc<CompactPolicy>,
    compact_enabled: AtomicBool,
}

#[derive(Default)]
pub(crate) struct DirectoryEntry {
    resident: Option<Arc<Entry>>,
    legacy: Option<Box<LegacyPolicy>>,
    // Only a standalone Paged attachment needs geometry independent of the journal.
    sidecar_page_size: u32,
}

#[derive(Default)]
struct LegacyPolicy {
    units: BTreeMap<u64, PolicyEntry>,
    small: u8,
    activity: LegacyBlockActivity,
    #[cfg(test)]
    attached: BTreeMap<u64, AccessHandle>,
}

impl LegacyPolicy {
    fn access(&self, kind: UnitKind) -> Option<&AccessHandle> {
        #[cfg(test)]
        if let Some(access) = self.attached.get(&kind.order()) {
            return Some(access);
        }
        self.units.get(&kind.order()).map(|entry| &entry.access)
    }

    fn len(&self) -> usize {
        self.units.len() + self.small.count_ones() as usize
    }

    fn has_units(&self) -> bool {
        !self.units.is_empty() || self.small != 0
    }

    fn is_empty(&self) -> bool {
        #[cfg(test)]
        if !self.attached.is_empty() {
            return false;
        }
        !self.has_units() && self.activity.access.is_none()
    }
}

impl DirectoryEntry {
    fn has_paged_resident(&self) -> bool {
        self.resident.as_ref().is_some_and(|entry| entry.paged)
    }

    fn legacy_mut(&mut self) -> &mut LegacyPolicy {
        self.legacy.get_or_insert_with(Default::default)
    }

    fn prune_legacy(&mut self) {
        if self.legacy.as_ref().is_some_and(|p| p.is_empty()) {
            self.legacy = None;
        }
    }

    fn is_empty(&self) -> bool {
        self.resident.is_none() && self.legacy.is_none() && self.sidecar_page_size == 0
    }
}

struct Entry {
    // None means retired: retained Arcs must never mutate or charge it again.
    block: RwLock<Option<IndexedBlock>>,
    paged: bool,
    // Directory detachment precedes retirement. Only the attached occupant
    // can publish slot-indexed maintenance updates.
    attached: AtomicBool,
}

impl Entry {
    fn new(block: IndexedBlock) -> Self {
        Self {
            paged: matches!(block.units, IndexedUnits::Paged(_)),
            block: RwLock::new(Some(block)),
            attached: AtomicBool::new(true),
        }
    }
}

/// Data-file allocation discovered during startup; never persisted in sidecars.
pub(crate) struct StoredBlock {
    pub meta: StoredMeta,
    pub allocated: Vec<(Option<PageIndex>, u64)>,
}

#[derive(Clone)]
pub(crate) struct StoredMeta {
    pub id: BlockKey,
    pub disk_id: Option<DiskId>,
    pub form: BlockForm,
    pub len: u64,
}

impl From<BlockMeta> for StoredMeta {
    fn from(meta: BlockMeta) -> Self {
        Self {
            id: BlockKey::new(&meta.id),
            disk_id: None,
            form: meta.form,
            len: meta.len,
        }
    }
}

impl From<StoredMeta> for BlockMeta {
    fn from(meta: StoredMeta) -> Self {
        Self {
            id: meta.id.materialize(),
            form: meta.form,
            len: meta.len,
        }
    }
}

struct IndexedBlock {
    meta: ResidentMeta,
    units: IndexedUnits,
    // Retained policy/lifecycle tables can change after directory detachment.
    // Retirement refunds this incarnation's charges, independently of them.
    charged_bytes: u64,
    charged_pages: u64,
    policy_revision: u64,
    policy_bytes: u64,
    policy_units: u32,
}

struct ResidentMeta {
    id: BlockKey,
    disk_id: Option<DiskId>,
    len: u64,
    page_size: u32,
    page_count: u32,
}

enum IndexedUnits {
    Whole(UnitSlot),
    Paged(PageTable),
}

#[derive(Default)]
struct UnitSlot {
    allocated: u64,
    access: UnitState,
}

#[derive(Default)]
pub(crate) struct PageUnit {
    allocated: u64,
    access: UnitState,
}

impl PageUnit {
    pub(crate) fn resident(&self) -> bool {
        self.access.resident()
    }
}

impl IndexedUnits {
    fn allocated_bytes(&self) -> u64 {
        match self {
            Self::Whole(slot) => slot.allocated,
            Self::Paged(pages) => pages
                .read()
                .unwrap()
                .values()
                .map(|entry| entry.unit.allocated)
                .sum(),
        }
    }
}

impl From<StoredMeta> for IndexedBlock {
    fn from(meta: StoredMeta) -> Self {
        let charged_pages = match &meta.form {
            BlockForm::Whole => 0,
            BlockForm::Paged { present, .. } => u64::from(present.count()),
        };
        let (page_size, page_count, units) = match meta.form {
            BlockForm::Whole => (
                0,
                0,
                IndexedUnits::Whole({
                    let mut slot = UnitSlot::default();
                    slot.access.set_resident(true);
                    slot
                }),
            ),
            BlockForm::Paged { page_size, present } => {
                let mut pages = PageRows::default();
                for page in 0..present.len() {
                    if present.is_present(PageIndex(page)) {
                        let mut entry = PageEntry::default();
                        entry.unit.access.set_resident(true);
                        pages.insert(page, entry);
                    }
                }
                (
                    page_size,
                    present.len(),
                    IndexedUnits::Paged(Arc::new(RwLock::new(pages))),
                )
            }
        };
        Self {
            meta: ResidentMeta {
                id: meta.id,
                disk_id: meta.disk_id,
                len: meta.len,
                page_size,
                page_count,
            },
            units,
            charged_bytes: 0,
            charged_pages,
            policy_revision: 0,
            policy_bytes: 0,
            policy_units: 0,
        }
    }
}

impl IndexedBlock {
    fn allocated(
        meta: StoredMeta,
        allocated: impl IntoIterator<Item = (Option<PageIndex>, u64)>,
    ) -> Self {
        let mut entry = Self::from(meta);
        match &mut entry.units {
            IndexedUnits::Whole(slot) => {
                for (page, bytes) in allocated {
                    assert!(
                        page.is_none(),
                        "whole allocation must not have a page index"
                    );
                    slot.allocated = bytes;
                }
            }
            IndexedUnits::Paged(slots) => {
                for (page, allocated) in allocated {
                    let page = page.expect("paged allocation must have a page index");
                    assert!(
                        page.0 < entry.meta.page_count,
                        "page outside block geometry"
                    );
                    slots
                        .write()
                        .unwrap()
                        .get_or_insert_with(page.0, PageEntry::default)
                        .unit
                        .allocated = allocated;
                }
            }
        }
        entry.charged_bytes = entry.units.allocated_bytes();
        entry
    }

    fn materialized_pages(&self) -> u64 {
        self.charged_pages
    }

    fn metadata(&self) -> StoredMeta {
        let form = match &self.units {
            IndexedUnits::Whole(_) => BlockForm::Whole,
            IndexedUnits::Paged(pages) => {
                let mut present = PresentBitmap::new(self.meta.page_count);
                for (&page, slot) in pages.read().unwrap().iter() {
                    if slot.unit.access.resident() {
                        present.set(PageIndex(page));
                    }
                }
                BlockForm::Paged {
                    page_size: self.meta.page_size,
                    present,
                }
            }
        };
        StoredMeta {
            id: self.meta.id.clone(),
            disk_id: self.meta.disk_id,
            len: self.meta.len,
            form,
        }
    }
}

fn with_catalog_pages<T>(
    entries: &Directory,
    slot: usize,
    f: impl FnOnce(&BlockKey, PageSet<'_>) -> T,
) -> Option<T> {
    let (key, geometry, _) = entries.resident_at(slot)?;
    (geometry.kind() == Some(StoreKind::Paged))
        .then(|| f(key, PageSet::Catalog(geometry, entries.inline_age(slot))))
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum CheckpointLock {
    Wait,
    Try,
}

#[derive(Debug)]
pub(crate) struct CheckpointContended;

impl std::fmt::Display for CheckpointContended {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("access checkpoint lock contended")
    }
}

impl std::error::Error for CheckpointContended {}

impl CheckpointLock {
    pub fn lock<T>(
        self,
        wait: impl FnOnce() -> std::sync::LockResult<T>,
        try_lock: impl FnOnce() -> std::sync::TryLockResult<T>,
    ) -> Result<T, CheckpointContended> {
        match self {
            Self::Wait => Ok(wait().unwrap()),
            Self::Try => crate::residency::lock::uncontended(try_lock()).ok_or(CheckpointContended),
        }
    }
}

fn with_legacy_pages<T>(
    entry: &DirectoryEntry,
    exclusive: bool,
    lock: CheckpointLock,
    f: impl FnOnce(PageSet<'_>) -> T,
) -> Result<Option<T>, CheckpointContended> {
    let Some(entry) = &entry.resident else {
        return Ok(None);
    };
    let block = lock.lock(|| entry.block.read(), || entry.block.try_read())?;
    let Some(block) = block.as_ref() else {
        return Ok(None);
    };
    let IndexedUnits::Paged(table) = &block.units else {
        return Ok(None);
    };
    let count = block.materialized_pages() as usize;
    let result = if exclusive {
        let rows = table.write().unwrap();
        f(PageSet::Legacy(&rows, table, count))
    } else {
        let rows = lock.lock(|| table.read(), || table.try_read())?;
        f(PageSet::Legacy(&rows, table, count))
    };
    Ok(Some(result))
}

fn paged_key_at(entries: &Directory, catalog: bool, slot: usize) -> Option<&BlockKey> {
    if catalog {
        let (key, geometry, _) = entries.resident_at(slot)?;
        (geometry.kind() == Some(StoreKind::Paged)).then_some(key)
    } else {
        let (key, entry) = entries.at(slot)?;
        entry.has_paged_resident().then_some(key)
    }
}

pub(crate) struct PageReads {
    first: PageReadGuard,
    tail: Vec<PageReadGuard>,
}

impl PageReads {
    pub(crate) fn record_access_and_release(self, now: Option<u64>) {
        self.first.record_access_and_release(now);
        for guard in self.tail {
            guard.record_access_and_release(now);
        }
    }
}

impl BlockIndex {
    pub(crate) fn compact_totals(&self) -> (u64, usize) {
        self.compact.totals()
    }

    pub(crate) fn next_eviction_revision(&self) -> u64 {
        self.compact.next_revision()
    }

    pub(crate) fn admit_legacy_policy_unit(&self) -> u64 {
        let revision = self.next_eviction_revision();
        self.compact.admitted_at(revision);
        revision
    }

    fn pin_catalog_page(&self, slot: usize, page: PageIndex) -> Pin {
        self.compact.guard(slot, UnitKind::Page(page))
    }

    /// Startup only, before serving. Reusing a recovered index starts a new
    /// runtime generation without retaining the previous policy or lifecycle.
    pub(crate) fn prepare_runtime_recovery(&self) {
        self.small.write().unwrap().clear();
        let mut entries = self.entries.write().unwrap();
        self.compact_enabled.store(false, Ordering::Relaxed);
        entries.reset_clocks(false);
        self.compact.reset();
        let tracked = self.page_work.tracking();
        self.page_work.reset();
        if self.catalog {
            entries.reset_catalog_policy();
        }
        entries.retain(|_, directory| {
            if let Some(entry) = &directory.resident {
                let mut guard = entry.block.write().unwrap();
                let block = guard.as_mut().expect("live directory entry");
                if tracked || directory.legacy.is_some() || block.policy_units > 0 {
                    let allocated = match &block.units {
                        IndexedUnits::Whole(slot) => vec![(None, slot.allocated)],
                        IndexedUnits::Paged(pages) => pages
                            .read()
                            .unwrap()
                            .iter()
                            .filter_map(|(&page, entry)| {
                                entry
                                    .unit
                                    .access
                                    .resident()
                                    .then_some((Some(PageIndex(page)), entry.unit.allocated))
                            })
                            .collect(),
                    };
                    *block = IndexedBlock::allocated(block.metadata(), allocated);
                }
            }
            directory.legacy = None;
            directory.resident.is_some()
        });
    }

    pub(crate) fn legacy_block_get(&self, id: &dyn BlockIdentity) -> Option<BlockActivity> {
        let entries = self.entries.read().unwrap();
        let legacy = entries.get(id)?.legacy.as_ref()?;
        legacy.activity.snapshot(legacy.len())
    }

    pub(crate) fn policy_block_get(&self, id: &dyn BlockIdentity) -> Option<BlockActivity> {
        let entries = self.entries.read().unwrap();
        self.block_activity(&entries, entries.slot(id)?)
    }

    pub(crate) fn policy_scan_ceiling(&self) -> usize {
        self.entries.read().unwrap().slot_count()
    }

    pub(crate) fn ownership_admission_ceiling(&self) -> u64 {
        self.compact.admission_ceiling()
    }

    pub(crate) fn start_ownership_changes(&self) {
        if self.catalog {
            self.entries.write().unwrap().start_ownership_changes();
        }
    }

    pub(crate) fn ownership_changes_cover(&self, range: &std::ops::Range<u64>) -> bool {
        self.entries.read().unwrap().ownership_changes_cover(range)
    }

    pub(crate) fn retire_ownership_changes(&self, cutoff: u64) {
        if self.catalog {
            self.entries
                .write()
                .unwrap()
                .retire_ownership_changes(cutoff);
        }
    }

    pub(crate) fn ownership_change_step(
        &self,
        cursor: &mut std::ops::Range<u64>,
    ) -> Option<Option<(BlockKey, BlockActivity)>> {
        let entries = self.entries.read().unwrap();
        let (revision, slot) = entries.next_ownership_change(cursor)?;
        cursor.start = revision + 1;
        let candidate = entries.at(slot).and_then(|(id, _)| {
            let activity = self.block_activity(&entries, slot)?;
            (activity.revision == revision).then(|| (id.clone(), activity))
        });
        Some(candidate)
    }

    pub(crate) fn checkpoint_slot_ceiling<T>(
        &self,
        lock: CheckpointLock,
        capture: impl FnOnce(usize) -> T,
    ) -> Result<T, CheckpointContended> {
        let entries = lock.lock(|| self.entries.read(), || self.entries.try_read())?;
        Ok(capture(entries.slot_count()))
    }

    /// Advance one occupied row. An occupied row without ordinary policy
    /// still consumes a visit, so callers can bound work before yielding.
    pub(crate) fn policy_block_step(
        &self,
        cursor: &mut std::ops::Range<usize>,
    ) -> Option<Option<(BlockKey, BlockActivity)>> {
        let entries = self.entries.read().unwrap();
        let Some((slot, id, _)) = entries
            .at_or_after(cursor.start)
            .filter(|(slot, _, _)| *slot < cursor.end)
        else {
            cursor.start = cursor.end;
            return None;
        };
        cursor.start = slot + 1;
        Some(
            self.block_activity(&entries, slot)
                .map(|activity| (id.clone(), activity)),
        )
    }

    fn block_activity(&self, entries: &Directory, slot: usize) -> Option<BlockActivity> {
        self.block_activity_with_pins(entries, slot, || self.compact.block_pins(slot))
    }

    fn block_activity_with_pins(
        &self,
        entries: &Directory,
        slot: usize,
        pins: impl Fn() -> usize,
    ) -> Option<BlockActivity> {
        let (_, entry) = entries.at(slot)?;
        let legacy = entry
            .legacy
            .as_ref()
            .and_then(|p| p.activity.snapshot(p.len()));
        let catalog = entries.resident_at(slot).and_then(|(_, geometry, _)| {
            let last_access = entries.clock(slot)?.load(Ordering::Relaxed);
            (last_access != 0).then(|| BlockActivity {
                units: geometry.page_count(),
                pins: pins(),
                revision: entries.revision(slot).unwrap(),
                last_access,
            })
        });
        let compact = catalog.or_else(|| {
            entry.resident.as_ref().and_then(|entry| {
                let block = entry.block.read().unwrap();
                let block = block.as_ref()?;
                let last_access = entries.clock(slot)?.load(Ordering::Relaxed);
                (block.policy_units > 0 && last_access != 0).then(|| BlockActivity {
                    units: block.policy_units as usize,
                    pins: pins(),
                    revision: block.policy_revision,
                    last_access,
                })
            })
        });
        match (compact, legacy) {
            (Some(a), Some(b)) => Some(BlockActivity {
                units: a.units + b.units,
                pins: a.pins + b.pins,
                revision: a.revision.max(b.revision),
                last_access: a.last_access.max(b.last_access),
            }),
            (compact, legacy) => compact.or(legacy),
        }
    }

    /// Startup-only bulk restoration. Exclusive ownership prevents publication
    /// to readers while workers build page tables without the directory lock.
    #[cfg(test)]
    pub(crate) fn restore_allocated(&mut self, blocks: Vec<StoredBlock>, threads: usize) {
        self.try_restore_allocated(blocks, threads, |block| {
            Ok::<_, std::convert::Infallible>((block.meta, block.allocated))
        })
        .unwrap();
    }

    /// Decode and construct entries in parallel, then publish with exclusive
    /// ownership. A decode error leaves the existing index unchanged. Small
    /// whole objects can supply inline allocations instead of a Vec per object.
    #[cfg(test)]
    pub(crate) fn try_restore_allocated<T: Send, A, E: Send>(
        &mut self,
        input: Vec<T>,
        threads: usize,
        decode: impl Fn(T) -> Result<(StoredMeta, A), E> + Sync,
    ) -> Result<(), E>
    where
        A: IntoIterator<Item = (Option<PageIndex>, u64)>,
    {
        let built = crate::filesystem::recovery::map(input, threads, |item| {
            let (meta, allocated) = decode(item)?;
            let id = meta.id.clone();
            let entry = IndexedBlock::allocated(meta, allocated);
            let bytes = entry.charged_bytes;
            let pages = entry.materialized_pages();
            Ok((id, Arc::new(Entry::new(entry)), bytes, pages))
        })
        .into_iter()
        .collect::<Result<Vec<_>, E>>()?;
        let entries = Arc::get_mut(&mut self.entries).unwrap().get_mut().unwrap();
        entries.reserve(built.len());
        let bytes = self.resident_bytes.get_mut();
        let pages = self.resident_pages.get_mut();
        for (id, mut entry, added_bytes, added_pages) in built {
            let (key, slot) = entries.get_or_insert(id);
            Arc::get_mut(&mut entry)
                .unwrap()
                .block
                .get_mut()
                .unwrap()
                .as_mut()
                .unwrap()
                .meta
                .id = key;
            if let Some(old) = slot.resident.replace(entry) {
                let old = old
                    .block
                    .write()
                    .unwrap()
                    .take()
                    .expect("live recovery entry");
                *bytes -= old.charged_bytes;
                *pages -= old.materialized_pages();
            } else {
                *self.resident_blocks.get_mut() += 1;
            }
            *bytes += added_bytes;
            *pages += added_pages;
        }
        Ok(())
    }

    pub(crate) fn canonical_key(&self, id: &BlockId) -> Option<BlockKey> {
        self.entries
            .read()
            .unwrap()
            .get_key_value(id)
            .map(|(id, _)| id.clone())
    }

    #[cfg(test)]
    pub(crate) fn with_directory_writer<T>(&self, work: impl FnOnce(&mut Directory) -> T) -> T {
        work(&mut self.entries.write().unwrap())
    }

    pub(crate) fn enable_page_ages(&self) {
        let mut entries = self.entries.write().unwrap();
        if self.page_work.tracking() {
            return;
        }
        if self.catalog {
            entries.enable_catalog_ages();
        } else {
            for entry in entries.values().filter_map(|entry| entry.resident.as_ref()) {
                let block = entry.block.read().unwrap();
                if let IndexedUnits::Paged(table) = &block.as_ref().unwrap().units {
                    table.write().unwrap().track_resident_ages();
                }
            }
        }
        self.page_work.enable_tracking();
    }

    /// Keep directory membership stable across all accesses to a page row.
    pub(crate) fn with_page_slot<T>(
        &self,
        slot: usize,
        f: impl FnOnce(&BlockKey, PageSet<'_>) -> T,
    ) -> Option<T> {
        self.page_slot(slot, false, CheckpointLock::Wait, f)
            .unwrap()
    }

    pub(crate) fn checkpoint_pages<T>(
        &self,
        slot: usize,
        lock: CheckpointLock,
        f: impl FnOnce(&BlockKey, PageSet<'_>) -> T,
    ) -> Result<Option<T>, CheckpointContended> {
        self.page_slot(slot, lock == CheckpointLock::Wait, lock, f)
    }

    fn page_slot<T>(
        &self,
        slot: usize,
        exclusive: bool,
        lock: CheckpointLock,
        f: impl FnOnce(&BlockKey, PageSet<'_>) -> T,
    ) -> Result<Option<T>, CheckpointContended> {
        if self.catalog && exclusive {
            let entries = self.entries.write().unwrap();
            return Ok(with_catalog_pages(&entries, slot, f));
        }
        let entries = lock.lock(|| self.entries.read(), || self.entries.try_read())?;
        if self.catalog {
            return Ok(with_catalog_pages(&entries, slot, f));
        }
        let Some((key, entry)) = entries.at(slot) else {
            return Ok(None);
        };
        with_legacy_pages(entry, exclusive, lock, |rows| f(key, rows))
    }

    /// Locate and inspect the next occupied slot under the same directory lock.
    pub(crate) fn scan_page_slot<T>(
        &self,
        slots: std::ops::Range<usize>,
        f: impl FnOnce(usize, &BlockKey, PageSet<'_>) -> T,
    ) -> Option<(usize, Option<T>)> {
        let entries = self.entries.read().unwrap();
        let (slot, key, entry) = entries.at_or_after(slots.start)?;
        if slot >= slots.end {
            return None;
        }
        let pages = if self.catalog {
            with_catalog_pages(&entries, slot, |key, rows| f(slot, key, rows))
        } else {
            with_legacy_pages(entry, false, CheckpointLock::Wait, |rows| {
                f(slot, key, rows)
            })
            .unwrap()
        };
        Some((slot, pages))
    }

    pub(crate) fn with_pages<T>(
        &self,
        id: &dyn BlockIdentity,
        exclusive: bool,
        f: impl FnOnce(usize, PageSet<'_>) -> T,
    ) -> Option<T> {
        if self.catalog && exclusive {
            let entries = self.entries.write().unwrap();
            let slot = entries.slot(id)?;
            return with_catalog_pages(&entries, slot, |_, rows| f(slot, rows));
        }
        let entries = self.entries.read().unwrap();
        let slot = entries.slot(id)?;
        if self.catalog {
            with_catalog_pages(&entries, slot, |_, rows| f(slot, rows))
        } else {
            with_legacy_pages(entries.get(id)?, exclusive, CheckpointLock::Wait, |rows| {
                f(slot, rows)
            })
            .unwrap()
        }
    }

    #[cfg(test)]
    pub(crate) fn legacy_pages(&self, id: &dyn BlockIdentity) -> Option<PageTable> {
        let entries = self.entries.read().unwrap();
        let block = entries.get(id)?.resident.as_ref()?.block.read().unwrap();
        let IndexedUnits::Paged(table) = &block.as_ref()?.units else {
            return None;
        };
        Some(table.clone())
    }

    /// Visit at most `limit` occupied rows under one directory lock, skipping
    /// holes via the slab occupancy tree. Return the next cursor and work done.
    pub(crate) fn visit_paged_slots(
        &self,
        mut cursor: usize,
        ceiling: usize,
        limit: usize,
        mut visit: impl FnMut(usize, &BlockKey),
    ) -> (usize, usize) {
        let entries = self.entries.read().unwrap();
        for visited in 0..limit {
            let Some(slot) = entries
                .next_occupied_slot(cursor)
                .filter(|slot| *slot < ceiling)
            else {
                return (ceiling, visited);
            };
            if let Some(id) = paged_key_at(&entries, self.catalog, slot) {
                visit(slot, id);
            }
            cursor = slot + 1;
        }
        (cursor, limit)
    }

    fn entry(&self, id: &BlockId) -> Option<Arc<Entry>> {
        self.entries.read().unwrap().get(id)?.resident.clone()
    }

    fn read_entry<T>(&self, id: &BlockId, read: impl FnOnce(&IndexedBlock) -> T) -> Option<T> {
        self.read_entry_with_policy(id, |block, _, _| read(block))
    }

    fn read_entry_with_policy<T>(
        &self,
        id: &BlockId,
        read: impl FnOnce(&IndexedBlock, Option<&AtomicU64>, Option<&LegacyPolicy>) -> T,
    ) -> Option<T> {
        let entries = self.entries.read().unwrap();
        let slot = entries.slot(id)?;
        let (_, directory) = entries.at(slot)?;
        let guard = directory.resident.as_ref()?.block.read().unwrap();
        // Keeping membership stable also prevents the slot's clock from being reused.
        Some(read(
            guard.as_ref().expect("live directory entry"),
            entries.clock(slot),
            directory.legacy.as_deref(),
        ))
    }

    fn write_paged_entry<T>(
        &self,
        id: &BlockId,
        write: impl FnOnce(&mut IndexedBlock, usize, Option<&AtomicU64>, &AtomicBool) -> T,
    ) -> Option<T> {
        self.with_compact_block_write(id, write)
    }

    // Called while the affected entry is exclusively locked (or, for a new
    // entry, before it is visible). Counters are observations, not a transaction
    // spanning the directory, both counters, and all entries.
    fn replace_bytes(&self, old: u64, new: u64) {
        self.resident_bytes
            .fetch_update(Ordering::Relaxed, Ordering::Relaxed, |bytes| {
                Some(bytes.saturating_sub(old).saturating_add(new))
            })
            .unwrap();
    }

    fn with_snapshot<T>(
        &self,
        read: impl FnOnce(&[RwLockReadGuard<'_, Option<IndexedBlock>>]) -> T,
    ) -> T {
        // Startup snapshots retain the original point-in-time semantics. Keep
        // membership stable and acquire all entry read locks before collecting
        // data. Request-path reads only take one entry lock instead.
        let entries = self.entries.read().unwrap();
        let guards: Vec<_> = entries
            .values()
            .filter_map(|entry| entry.resident.as_ref())
            .map(|entry| entry.block.read().unwrap())
            .collect();
        read(&guards)
    }

    /// Page protection is acquired through the existing index/token lookup.
    /// In the catalog, one ticket protects the resident range through the read.
    pub(crate) fn page_reads_and_touch(
        self: &Arc<Self>,
        id: &BlockId,
        start: PageIndex,
        end: PageIndex,
    ) -> Option<PageReads> {
        self.page_reads_and_touch_at(id, start, end)
            .map(|(_, read)| read)
    }

    pub(crate) fn page_reads_and_touch_at(
        self: &Arc<Self>,
        id: &BlockId,
        start: PageIndex,
        end: PageIndex,
    ) -> Option<(Option<DiskId>, PageReads)> {
        if start.0 >= end.0 {
            return None;
        }
        if self.catalog {
            return self
                .catalog_read_pages(id, start, end)
                .map(|(disk_id, first)| {
                    (
                        disk_id,
                        PageReads {
                            first,
                            tail: Vec::new(),
                        },
                    )
                });
        }
        // Public clear_page can retire a pinned standalone page. Give each
        // page its own ticket and drop partial reads after unlocking the rows.
        let first;
        let mut tail = Vec::new();
        let disk_id = {
            let entries = self.entries.read().unwrap();
            let slot = entries.slot(id)?;
            let (_, directory) = entries.at(slot)?;
            let block = directory.resident.as_ref()?.block.read().unwrap();
            let block = block.as_ref()?;
            let IndexedUnits::Paged(pages) = &block.units else {
                return None;
            };
            let pages = pages.read().unwrap();
            let acquire = |page| {
                let row = pages.get(&page)?;
                let access = directory
                    .legacy
                    .as_ref()
                    .and_then(|p| p.access(UnitKind::Page(PageIndex(page))));
                if !row.unit.access.resident() || (!row.unit.access.admitted() && access.is_none())
                {
                    return None;
                }
                PageReadGuard::acquire(
                    self,
                    slot,
                    page,
                    std::iter::once((&row.state, ())),
                    |_, ()| {
                        row.unit.access.touch(entries.clock(slot));
                        if let Some(access) = access {
                            access.touch();
                        }
                    },
                )
            };
            first = acquire(start.0)?;
            for page in start.0 + 1..end.0 {
                tail.push(acquire(page)?);
            }
            block.meta.disk_id
        };
        Some((disk_id, PageReads { first, tail }))
    }

    #[cfg(test)]
    pub(crate) fn has_catalog(&self) -> bool {
        self.catalog
    }

    #[cfg(test)]
    pub(crate) fn restore_policy_units(
        &self,
        track_clock: bool,
    ) -> Vec<crate::eviction::RecoveredUnit> {
        use crate::eviction::RecoveredUnit;
        let started = std::time::Instant::now();
        let entries = self.entries.read().unwrap();
        let mut units = Vec::with_capacity(entries.len());
        for entry in entries.values().filter_map(|entry| entry.resident.as_ref()) {
            let guard = entry.block.read().unwrap();
            let entry = guard.as_ref().expect("live directory entry");
            let clock = track_clock
                .then(|| Arc::new(AtomicU64::new(crate::residency::clock::access_millis())));
            let mut add = |page: Option<PageIndex>, bytes, access| {
                units.push(RecoveredUnit {
                    independent: false,
                    unit: crate::residency::unit::SharedUnit {
                        block: entry.meta.id.clone(),
                        kind: page.map_or(UnitKind::Whole, UnitKind::Page),
                    },
                    bytes,
                    access,
                });
            };
            match &entry.units {
                IndexedUnits::Whole(slot) => {
                    let access = AccessHandle::with_state(Arc::default(), clock.clone());
                    add(None, slot.allocated, access);
                }
                IndexedUnits::Paged(pages) => {
                    for (&page, state) in pages.read().unwrap().iter() {
                        if state.unit.access.resident() {
                            let access = AccessHandle::with_state(Arc::default(), clock.clone());
                            add(Some(PageIndex(page)), state.unit.allocated, access);
                        }
                    }
                }
            }
        }
        tracing::info!(
            blocks = entries.len(),
            units = units.len(),
            tokens_ms = started.elapsed().as_secs_f64() * 1000.0,
            "ordinary cache policy token recovery"
        );
        units
    }

    /// Create an empty index.
    pub fn new() -> Self {
        Self::default()
    }

    /// Number of blocks currently tracked.
    pub fn len(&self) -> usize {
        if self.catalog {
            return self.entries.read().unwrap().totals().0 as usize;
        }
        self.resident_blocks.load(Ordering::Relaxed) as usize
    }

    /// Whether the index is empty.
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// Allocated disk bytes of indexed data files, also charged to eviction.
    pub fn resident_bytes(&self) -> u64 {
        if self.catalog {
            return self.entries.read().unwrap().totals().2;
        }
        self.resident_bytes.load(Ordering::Relaxed)
    }

    #[cfg(test)]
    pub(crate) fn logical_resident_bytes(&self) -> u64 {
        if self.catalog {
            let entries = self.entries.read().unwrap();
            return entries
                .residents()
                .map(|(key, geometry)| {
                    let entry = entries.get(key).unwrap();
                    catalog::metadata(key, geometry, entries.page_size(entry)).resident_bytes()
                })
                .sum();
        }
        self.with_snapshot(|entries| {
            entries
                .iter()
                .map(|entry| {
                    BlockMeta::from(entry.as_ref().expect("live directory entry").metadata())
                        .resident_bytes()
                })
                .sum()
        })
    }

    /// Number of materialized pages across all paged blocks.
    pub fn page_count(&self) -> u64 {
        if self.catalog {
            return self.entries.read().unwrap().totals().1;
        }
        self.resident_pages.load(Ordering::Relaxed)
    }

    /// Look up a copy of a block's metadata.
    pub fn get(&self, id: &BlockId) -> Option<BlockMeta> {
        if self.catalog {
            let entries = self.entries.read().unwrap();
            let (key, geometry, entry) = entries.resident(id)?;
            return Some(catalog::metadata(key, geometry, entries.page_size(entry)));
        }
        self.read_entry(id, |entry| entry.metadata().into())
    }

    /// Read geometry without building a presence bitmap or materializing the key.
    pub(crate) fn summary(&self, id: &BlockId) -> Option<BlockSummary> {
        self.read_summary(id, false)
    }

    /// Resolve geometry and mark a whole-block read in the same index lookup.
    pub(crate) fn summary_and_touch(&self, id: &BlockId) -> Option<BlockSummary> {
        self.read_summary(id, true)
    }

    fn read_summary(&self, id: &BlockId, touch_whole: bool) -> Option<BlockSummary> {
        if self.catalog {
            let entries = self.entries.read().unwrap();
            let slot = entries.slot(id)?;
            let (_, geometry, entry) = entries.resident_at(slot)?;
            let shape = if geometry.kind() == Some(StoreKind::Whole) {
                if touch_whole {
                    geometry
                        .policy_state(UnitKind::Whole)?
                        .touch(entries.clock(slot));
                }
                BlockShape::Whole
            } else {
                BlockShape::Paged {
                    page_size: entries.page_size(entry),
                }
            };
            return Some(BlockSummary {
                len: geometry.len(),
                shape,
                disk_id: geometry.disk_id(),
            });
        }
        self.read_entry_with_policy(id, |entry, clock, legacy| {
            let shape = match &entry.units {
                IndexedUnits::Whole(slot) => {
                    if touch_whole {
                        slot.access.touch(clock);
                        if let Some(access) = legacy.and_then(|p| p.access(UnitKind::Whole)) {
                            access.touch();
                        }
                    }
                    BlockShape::Whole
                }
                IndexedUnits::Paged(_) => BlockShape::Paged {
                    page_size: entry.meta.page_size,
                },
            };
            BlockSummary {
                len: entry.meta.len,
                shape,
                disk_id: entry.meta.disk_id,
            }
        })
    }

    /// Probe the whole-block fast path without touching any paged entries.
    pub(crate) fn is_whole_and_touch(&self, id: &BlockId) -> bool {
        self.whole_and_touch(id).is_some()
    }

    pub(crate) fn whole_and_touch(&self, id: &BlockId) -> Option<Option<DiskId>> {
        if self.catalog {
            let entries = self.entries.read().unwrap();
            let slot = entries.slot(id)?;
            let (_, geometry, _) = entries.resident_at(slot)?;
            geometry
                .policy_state(UnitKind::Whole)?
                .touch(entries.clock(slot));
            return Some(geometry.disk_id());
        }
        self.read_entry_with_policy(id, |entry, clock, legacy| {
            let IndexedUnits::Whole(slot) = &entry.units else {
                return None;
            };
            slot.access.touch(clock);
            if let Some(access) = legacy.and_then(|p| p.access(UnitKind::Whole)) {
                access.touch();
            }
            Some(entry.meta.disk_id)
        })?
    }

    #[cfg(test)]
    pub(crate) fn set_access(&self, unit: &CacheUnit, access: AccessHandle) {
        let mut entries = self.entries.write().unwrap();
        let Some(directory) = entries.get_mut(unit.block()) else {
            return;
        };
        let Some(resident) = &directory.resident else {
            return;
        };
        let present = {
            let entry = resident.block.read().unwrap();
            match (&entry.as_ref().unwrap().units, unit.kind()) {
                (IndexedUnits::Whole(_), UnitKind::Whole) => true,
                (IndexedUnits::Paged(pages), UnitKind::Page(page)) => pages
                    .read()
                    .unwrap()
                    .get(&page.0)
                    .is_some_and(|slot| slot.unit.access.resident()),
                _ => false,
            }
        };
        if present {
            directory
                .legacy_mut()
                .attached
                .insert(unit.kind().order(), access);
        }
    }

    /// Snapshot the `(BlockId, len)` of every currently-tracked block.
    ///
    /// Used to seed the eviction tracker at startup from the index rebuilt off
    /// on-disk cache, so already-resident blocks count against capacity from the
    /// first request (issue #159).
    pub fn snapshot_lens(&self) -> Vec<(BlockId, u64)> {
        if self.catalog {
            return self
                .entries
                .read()
                .unwrap()
                .residents()
                .map(|(key, geometry)| (key.materialize(), geometry.len()))
                .collect();
        }
        self.with_snapshot(|entries| {
            entries
                .iter()
                .map(|entry| {
                    let e = entry.as_ref().expect("live directory entry");
                    (e.meta.id.materialize(), e.meta.len)
                })
                .collect()
        })
    }

    /// Snapshot every resident cache *unit* and its byte cost: one entry per
    /// whole block, one per present page of a paged block.
    ///
    /// Seeds the eviction tracker at startup so a rebuilt paged block charges
    /// capacity per resident page rather than for its full logical length.
    pub fn snapshot_units(&self) -> Vec<(BlockId, Option<PageIndex>, u64)> {
        if self.catalog {
            let entries = self.entries.read().unwrap();
            let mut units = Vec::new();
            for (key, geometry) in entries.residents() {
                let paged = geometry.kind() == Some(StoreKind::Paged);
                units.extend(geometry.pages_after(None).map(|(page, bytes)| {
                    (key.materialize(), paged.then_some(PageIndex(page)), bytes)
                }));
            }
            return units;
        }
        self.with_snapshot(|entries| {
            let mut out = Vec::new();
            for guard in entries {
                let entry = guard.as_ref().expect("live directory entry");
                let meta = &entry.meta;
                match &entry.units {
                    IndexedUnits::Whole(slot) => {
                        out.push((meta.id.materialize(), None, slot.allocated))
                    }
                    IndexedUnits::Paged(pages) => {
                        for (&page, slot) in pages.read().unwrap().iter() {
                            if slot.unit.access.resident() {
                                out.push((
                                    meta.id.materialize(),
                                    Some(PageIndex(page)),
                                    slot.unit.allocated,
                                ));
                            }
                        }
                    }
                }
            }
            out
        })
    }

    /// Commit metadata with measured allocated bytes for each resident data file.
    ///
    /// Called by PUT and by loader completion. Replaces any existing entry;
    /// byte accounting is adjusted by the delta between the old and new entry's
    /// *resident* bytes — a paged block only charges for its present pages.
    pub fn commit_allocated(
        &self,
        meta: BlockMeta,
        allocated: impl IntoIterator<Item = (Option<PageIndex>, u64)>,
    ) {
        self.commit_allocated_at(meta, None, allocated);
    }

    pub(crate) fn commit_allocated_at(
        &self,
        meta: BlockMeta,
        disk_id: Option<DiskId>,
        allocated: impl IntoIterator<Item = (Option<PageIndex>, u64)>,
    ) {
        let mut meta = StoredMeta::from(meta);
        meta.disk_id = disk_id;
        self.commit_shared(meta, allocated);
    }

    pub(crate) fn commit_stored(&self, block: StoredBlock) {
        self.commit_shared(block.meta, block.allocated);
    }

    fn commit_shared(
        &self,
        meta: StoredMeta,
        allocated: impl IntoIterator<Item = (Option<PageIndex>, u64)>,
    ) {
        let id = meta.id.clone();
        let mut entry = IndexedBlock::allocated(meta, allocated);
        let pages = entry.materialized_pages();
        let added = entry.charged_bytes;
        if self.page_work.tracking() {
            if let IndexedUnits::Paged(table) = &mut entry.units {
                let rows = Arc::get_mut(table).unwrap().get_mut().unwrap();
                rows.track_resident_ages();
            }
        }
        let mut entries = self.entries.write().unwrap();
        // Structural mutations take directory -> entry. Ordinary operations
        // never reacquire the directory while holding an entry lock.
        let (key, slot) = entries.get_or_insert(id.clone());
        entry.meta.id = key;
        let previous = slot.resident.as_ref().map(|old| {
            old.block
                .write()
                .unwrap()
                .take()
                .expect("live directory entry")
        });
        let old_bytes = previous.as_ref().map_or(0, |old| old.charged_bytes);
        let old_pages = previous.as_ref().map_or(0, |old| old.materialized_pages());
        self.replace_bytes(old_bytes, added);
        if pages >= old_pages {
            self.resident_pages
                .fetch_add(pages - old_pages, Ordering::Relaxed);
        } else {
            self.resident_pages
                .fetch_sub(old_pages - pages, Ordering::Relaxed);
        }
        let key = entry.meta.id.clone();
        let replaced = slot.resident.replace(Arc::new(Entry::new(entry)));
        if replaced.is_none() {
            self.resident_blocks.fetch_add(1, Ordering::Relaxed);
        }
        let cursor = entries.slot(&key).unwrap();
        if let Some(old) = replaced.filter(|old| old.paged) {
            self.page_work
                .detached(&key, cursor, Some(&old.attached), None);
        }
        if pages != 0 {
            self.page_work.mark_structural(&key, cursor);
        }
        let position = entries.slot(&id).expect("committed directory slot");
        let clock = entries.clock(position);
        self.compact.invalidate_block(position);
        if let Some(clock) = clock {
            clock.store(0, Ordering::Relaxed);
        }
        if let Some(previous) = &previous {
            self.refund_block(previous);
        }
        if self.compact_enabled.load(Ordering::Relaxed) {
            let (_, slot) = entries.at(position).unwrap();
            let mut guard = slot.resident.as_ref().unwrap().block.write().unwrap();
            self.admit_block(guard.as_mut().unwrap(), clock);
        }
        drop(entries);
        // Potentially large page tables and bitmaps are freed outside directory locks.
        drop(previous);
    }

    // Synthetic index fixtures specify byte costs without creating disk files.
    #[cfg(test)]
    pub(crate) fn commit(&self, meta: BlockMeta) {
        let allocated = match &meta.form {
            BlockForm::Whole => vec![(None, meta.len)],
            BlockForm::Paged { page_size, present } => (0..present.len())
                .map(PageIndex)
                .filter(|p| present.is_present(*p))
                .map(|p| (Some(p), talon_core::page_len(meta.len, *page_size, p)))
                .collect(),
        };
        self.commit_allocated(meta, allocated);
    }

    /// Insert a paged block with an empty presence bitmap, unless one is already
    /// tracked.
    ///
    /// Used when a paged load begins: pages are then filled in with
    /// [`mark_page_allocated`](Self::mark_page_allocated). `len` is the block's logical length.
    /// Idempotent by design — a second concurrent page miss on the same block
    /// must not reset the bitmap and lose the pages the first one materialized.
    /// Returns `true` if a new entry was created.
    pub fn init_paged(&self, id: BlockId, page_size: u32, len: u64) -> bool {
        if self.entry(&id).is_some() {
            // Already tracked — either paged (keep its bitmap) or whole (fully
            // resident, nothing to page in). Either way, do not reset it.
            return false;
        }
        let page_count = id.page_count(page_size);
        let id = BlockKey::new(&id);
        let mut entry = Entry::new(
            StoredMeta {
                id: id.clone(),
                disk_id: None,
                form: BlockForm::Paged {
                    page_size,
                    present: PresentBitmap::new(page_count),
                },
                len,
            }
            .into(),
        );
        let mut entries = self.entries.write().unwrap();
        let (key, slot) = entries.get_or_insert(id);
        entry.block.get_mut().unwrap().as_mut().unwrap().meta.id = key;
        if slot.resident.is_some() {
            return false;
        }
        slot.resident = Some(Arc::new(entry));
        self.resident_blocks.fetch_add(1, Ordering::Relaxed);
        // A fresh paged entry has no present pages, so it adds no resident bytes.
        true
    }

    /// Publish a page and its measured allocation, replacing any prior cost.
    ///
    /// Returns `true` if the block exists, is paged, and the page went from
    /// absent to present; `false` otherwise (whole blocks, unknown blocks, and
    /// already-present pages), so byte accounting is never double-counted.
    pub fn mark_page_allocated(&self, id: &BlockId, page: PageIndex, allocated: u64) -> bool {
        self.mark_page_allocated_at(id, page, allocated, None)
    }

    pub(crate) fn mark_page_allocated_at(
        &self,
        id: &BlockId,
        page: PageIndex,
        allocated: u64,
        disk_id: Option<DiskId>,
    ) -> bool {
        self.write_paged_entry(id, |entry, cursor, clock, attached| {
            let IndexedUnits::Paged(pages) = &mut entry.units else {
                return false;
            };
            if let Some(disk_id) = disk_id {
                debug_assert!(entry
                    .meta
                    .disk_id
                    .map_or(true, |current| current == disk_id));
                entry.meta.disk_id = Some(disk_id);
            }
            if page.0 >= entry.meta.page_count {
                return false;
            }
            let mut pages = pages.write().unwrap();
            let slot = pages.get_or_insert_with(page.0, PageEntry::default);
            let fresh = !slot.unit.access.set_resident(true);
            let old = std::mem::replace(&mut slot.unit.allocated, allocated);
            if self.compact_enabled.load(Ordering::Relaxed) {
                let position = cursor;
                // A replacement is a distinct incarnation even if the row survives.
                self.compact.invalidate(position, UnitKind::Page(page));
                if slot.unit.access.admit() {
                    entry.policy_units += 1;
                    entry.policy_bytes += allocated;
                    self.compact.add(allocated, 1);
                } else {
                    entry.policy_bytes = entry.policy_bytes - old + allocated;
                    self.compact.replace_bytes(old, allocated);
                }
                slot.unit.access.reset_reference();
                entry.policy_revision = self.record_admission(clock);
            }
            if fresh {
                if self.page_work.tracking() {
                    pages.track_age(page.0);
                }
                self.page_work.added_page(&entry.meta.id, cursor, attached);
            }
            entry.charged_bytes = entry
                .charged_bytes
                .saturating_sub(old)
                .saturating_add(allocated);
            entry.charged_pages += u64::from(fresh);
            self.replace_bytes(old, allocated);
            self.resident_pages
                .fetch_add(u64::from(fresh), Ordering::Relaxed);
            fresh
        })
        .unwrap_or(false)
    }

    #[cfg(test)]
    pub(crate) fn mark_page(&self, id: &BlockId, page: PageIndex) -> bool {
        let allocated = self.get(id).map_or(0, |meta| meta.page_len(page));
        self.mark_page_allocated(id, page, allocated)
    }

    /// Mark a page absent on a paged block, refunding its bytes.
    ///
    /// Used by page-level eviction: the block entry (and its other pages) stays
    /// intact. Returns `true` if the page was present and is now cleared.
    pub fn clear_page(&self, id: &BlockId, page: PageIndex) -> bool {
        if self.catalog {
            let mut entries = self.entries.write().unwrap();
            if !entries
                .sidecar(id)
                .is_some_and(|(_, row)| row.allocation(page.0).is_some())
            {
                return false;
            }
            entries.remove_sidecar(id, Operation::DeletePage { page: page.0 });
            return true;
        }
        let cleared = self
            .write_paged_entry(id, |entry, cursor, clock, attached| {
                let IndexedUnits::Paged(pages) = &mut entry.units else {
                    return false;
                };
                let mut pages = pages.write().unwrap();
                let Some(slot) = pages.get_mut(&page.0) else {
                    return false;
                };
                let admitted = slot.unit.access.admitted();
                if !slot.unit.access.set_resident(false) {
                    return false;
                }
                let bytes = std::mem::take(&mut slot.unit.allocated);
                entry.charged_bytes = entry.charged_bytes.saturating_sub(bytes);
                entry.charged_pages -= 1;
                if entry.charged_pages == 0 {
                    entry.meta.disk_id = None;
                }
                if admitted {
                    self.compact.invalidate(cursor, UnitKind::Page(page));
                    self.compact.subtract(bytes, 1);
                    entry.policy_units -= 1;
                    entry.policy_bytes -= bytes;
                    if let Some(clock) = clock.filter(|_| entry.policy_units == 0) {
                        clock.store(0, Ordering::Relaxed);
                    }
                }
                let flags = pages.forget_page(page.0);
                pages.remove(&page.0);
                self.page_work.removed_page(
                    &entry.meta.id,
                    cursor,
                    page.0,
                    entry.charged_pages == 0,
                    flags,
                    attached,
                );
                self.replace_bytes(bytes, 0);
                self.resident_pages.fetch_sub(1, Ordering::Relaxed);
                true
            })
            .unwrap_or(false);
        #[cfg(test)]
        if cleared && !self.compact_enabled.load(Ordering::Relaxed) {
            if let Some(entry) = self.entries.write().unwrap().get_mut(id) {
                if let Some(legacy) = &mut entry.legacy {
                    legacy.attached.remove(&UnitKind::Page(page).order());
                }
                entry.prune_legacy();
            }
        }
        cleared
    }

    /// Decide how a read over `[start_page, end_page)` should be served.
    ///
    /// `start_page`/`end_page` are only consulted for paged blocks; for a whole
    /// block the answer is always [`Presence::Whole`].
    pub fn presence(&self, id: &BlockId, start_page: PageIndex, end_page: PageIndex) -> Presence {
        if self.catalog {
            let entries = self.entries.read().unwrap();
            let Some((_, geometry, _)) = entries.resident(id) else {
                return Presence::Miss;
            };
            if geometry.kind() == Some(StoreKind::Whole) {
                return Presence::Whole;
            }
            let mut present = geometry.pages_after(start_page.0.checked_sub(1));
            return if (start_page.0..end_page.0)
                .all(|expected| present.next().is_some_and(|(page, _)| page == expected))
            {
                Presence::PageHit
            } else {
                Presence::PageMiss
            };
        }
        self.read_entry(id, |entry| match &entry.units {
            IndexedUnits::Whole(_) => Presence::Whole,
            IndexedUnits::Paged(pages) => {
                let pages = pages.read().unwrap();
                if (start_page.0..end_page.0).all(|page| {
                    pages
                        .get(&page)
                        .is_some_and(|slot| slot.unit.access.resident())
                }) {
                    Presence::PageHit
                } else {
                    Presence::PageMiss
                }
            }
        })
        .unwrap_or(Presence::Miss)
    }

    /// Remove a block from the index, returning its metadata if present.
    ///
    /// Byte accounting is decremented by the removed block's resident bytes.
    /// The directory stops exposing the block before its retirement and
    /// accounting finish; retained operations may complete in that interval.
    pub fn remove(&self, id: &BlockId) -> Option<BlockMeta> {
        let mut entries = self.entries.write().unwrap();
        if let Some((key, geometry)) = entries.sidecar(id) {
            let meta =
                catalog::metadata(key, geometry, entries.page_size(entries.get(key).unwrap()));
            entries.remove_sidecar(id, Operation::DeleteBlock);
            return Some(meta);
        }
        let cursor = entries.slot(id)?;
        let key = entries.at(cursor)?.0.clone();
        let slot = entries.get_mut(id)?;
        let entry = slot.resident.take()?;
        if entry.paged {
            self.page_work
                .detached(&key, cursor, Some(&entry.attached), None);
        } else {
            entry.attached.store(false, Ordering::Release);
        }
        let position = cursor;
        #[cfg(test)]
        if let Some(legacy) = &mut slot.legacy {
            legacy.attached.clear();
        }
        slot.prune_legacy();
        if slot.is_empty() {
            entries.remove(id);
        }
        self.compact.invalidate_block(position);
        if let Some(clock) = entries.clock(position) {
            clock.store(0, Ordering::Relaxed);
        }
        self.resident_blocks.fetch_sub(1, Ordering::Relaxed);
        // Retiring this detached entry must not block unrelated lookups or a
        // new entry with the same key. Its Arc keeps the old state alive.
        drop(entries);
        let removed = entry
            .block
            .write()
            .unwrap()
            .take()
            .expect("removed entry is not retired");
        self.refund_block(&removed);
        self.replace_bytes(removed.charged_bytes, 0);
        self.resident_pages
            .fetch_sub(removed.materialized_pages(), Ordering::Relaxed);
        Some(removed.metadata().into())
    }
}

#[cfg(test)]
mod tests;
