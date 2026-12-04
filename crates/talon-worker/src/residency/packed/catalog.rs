pub(crate) mod directory;
pub(crate) mod gc;
mod maintenance;
mod recency;
#[cfg(test)]
mod test_support;
mod visibility;

use super::format::invalid;
use super::key::{SmallIdentity, SmallKey};
use super::{checksum_len, dirty::DirtyAccess, SegmentFile};
use super::{
    records::Record,
    segments::{Event, Model, SegmentMeta},
};
use crate::lookup::{Lookup, POLICY, REFERENCED, VISIBLE};
use crate::{clock::access_millis, lock::read_for_unlink, residency::unit::CacheUnit};
use std::collections::{BTreeMap, HashMap, HashSet};
use std::io;
use std::sync::atomic::{
    AtomicBool, AtomicU64, AtomicUsize, Ordering,
    Ordering::{Relaxed, Release},
};
use std::sync::{Arc, Mutex, RwLock, RwLockWriteGuard, Weak};

pub(crate) use super::Address;

#[derive(Clone)]
pub(crate) struct Location {
    pub(crate) file: Arc<SegmentFile>,
    pub(crate) segment: u64,
    pub(crate) offset: u64,
    pub(crate) len: u64,
    // Legacy records keep their checksum in metadata.
    pub(crate) checksum: Option<u64>,
    // Shared with the eviction policy; relocation preserves this exact token.
    pub(crate) access: Option<AccessHandle>,
}
impl Location {
    #[cfg(test)]
    pub(crate) fn segment(&self) -> u64 {
        self.segment
    }

    pub(crate) fn len(&self) -> u64 {
        self.len
    }

    pub(crate) fn stored_len(&self) -> u64 {
        self.len + checksum_len(self.checksum)
    }

    pub(crate) fn touch(&self) {
        if let Some(access) = &self.access {
            access.touch();
        }
    }
}

/// Stable recency token for one resident unit. Keeping this token does not pin
/// data. After removal it cannot affect a new admission of the same identity.
#[derive(Clone)]
pub struct AccessHandle(Access);

#[derive(Clone)]
enum Access {
    Page(Arc<OrdinaryReference>, Option<Arc<AtomicU64>>, u64),
    Tracked(Arc<OrdinaryReference>, Arc<DirtyAccess>, u64),
    Small(
        Arc<SmallAccess>,
        Option<Arc<AtomicU64>>,
        Option<Arc<DirtyAccess>>,
    ),
}

#[derive(Default)]
pub(crate) struct OrdinaryReference {
    recency: AtomicU64,
}

impl OrdinaryReference {
    pub(crate) fn policy_generation(&self) -> u64 {
        let old = self
            .recency
            .fetch_update(Ordering::Relaxed, Ordering::Relaxed, |old| {
                Some(
                    (old & !1)
                        .checked_add(2)
                        .expect("policy generation exhausted"),
                )
            })
            .unwrap();
        (old & !1) + 2
    }
    pub(crate) fn retire_policy(&self, generation: u64) {
        let _ = self
            .recency
            .fetch_update(Ordering::Relaxed, Ordering::Relaxed, |current| {
                (current & !1 == generation).then(|| {
                    generation
                        .checked_add(2)
                        .expect("policy generation exhausted")
                })
            });
    }
    pub(crate) fn referenced(&self, generation: u64) -> bool {
        self.recency.load(Ordering::Relaxed) == generation | 1
    }
    pub(crate) fn reference(&self, generation: u64) {
        let _ = self.recency.compare_exchange(
            generation,
            generation | 1,
            Ordering::Relaxed,
            Ordering::Relaxed,
        );
    }
    pub(crate) fn take_reference(&self, generation: u64) -> bool {
        self.recency
            .compare_exchange(
                generation | 1,
                generation,
                Ordering::Relaxed,
                Ordering::Relaxed,
            )
            .is_ok()
    }
}

impl Default for AccessHandle {
    fn default() -> Self {
        Self::new(true)
    }
}

impl AccessHandle {
    pub(crate) fn with_state(state: Arc<OrdinaryReference>, clock: Option<Arc<AtomicU64>>) -> Self {
        let generation = state.policy_generation();
        Self(Access::Page(state, clock, generation))
    }
    #[cfg(test)]
    pub(crate) fn page_state(&self) -> &Arc<OrdinaryReference> {
        match &self.0 {
            Access::Page(state, ..) | Access::Tracked(state, ..) => state,
            Access::Small(..) => unreachable!("small-object token has no page state"),
        }
    }

    pub(crate) fn small(&self) -> Option<&Arc<SmallAccess>> {
        match &self.0 {
            Access::Small(small, ..) => Some(small),
            _ => None,
        }
    }
    pub(crate) fn for_small(small: Arc<SmallAccess>) -> Self {
        Self(Access::Small(small, None, None))
    }
    pub(crate) fn retire(&self) {
        match &self.0 {
            Access::Page(state, _, generation) | Access::Tracked(state, _, generation) => {
                state.retire_policy(*generation)
            }
            Access::Small(small, ..) => small.retire(),
        }
    }
    pub(crate) fn same_admission(&self, other: &Self) -> bool {
        match (&self.0, &other.0) {
            (Access::Small(a, ..), Access::Small(b, ..)) => Arc::ptr_eq(a, b),
            (
                Access::Page(a, _, ga) | Access::Tracked(a, _, ga),
                Access::Page(b, _, gb) | Access::Tracked(b, _, gb),
            ) => ga == gb && Arc::ptr_eq(a, b),
            _ => false,
        }
    }
    pub(crate) fn referenced(&self) -> bool {
        match &self.0 {
            Access::Page(state, _, generation) | Access::Tracked(state, _, generation) => {
                state.referenced(*generation)
            }
            Access::Small(small, ..) => small.referenced(),
        }
    }
    pub(crate) fn take_reference(&self) -> bool {
        match &self.0 {
            Access::Page(state, _, generation) | Access::Tracked(state, _, generation) => {
                state.take_reference(*generation)
            }
            Access::Small(small, ..) => small.take_reference(),
        }
    }
    pub(crate) fn new(track_clock: bool) -> Self {
        Self::with_state(
            Arc::default(),
            track_clock.then(|| Arc::new(AtomicU64::new(access_millis()))),
        )
    }
    pub(crate) fn clock_opt(&self) -> Option<&Arc<AtomicU64>> {
        match &self.0 {
            Access::Page(_, clock, _) | Access::Small(_, clock, _) => clock.as_ref(),
            Access::Tracked(_, dirty, _) => Some(dirty.clock()),
        }
    }
    fn dirty(&self) -> Option<&Arc<DirtyAccess>> {
        match &self.0 {
            Access::Tracked(_, dirty, _) => Some(dirty),
            Access::Small(_, _, dirty) => dirty.as_ref(),
            _ => None,
        }
    }
    pub(crate) fn clock(&self) -> &Arc<AtomicU64> {
        self.clock_opt().expect("access tracking enabled")
    }
    pub(crate) fn tracks_clock(&self) -> bool {
        self.clock_opt().is_some()
    }
    pub(crate) fn enable_clock(mut self) -> Self {
        match &mut self.0 {
            Access::Page(_, clock, _) | Access::Small(_, clock, _) => {
                clock.get_or_insert_with(|| Arc::new(AtomicU64::new(access_millis())));
            }
            Access::Tracked(..) => {}
        }
        self
    }
    pub(crate) fn track_small(self, dirty: Arc<DirtyAccess>) -> Self {
        Self(match self.0 {
            Access::Page(state, _, generation) | Access::Tracked(state, _, generation) => {
                Access::Tracked(state, dirty, generation)
            }
            Access::Small(small, clock, _) => Access::Small(small, clock, Some(dirty)),
        })
    }
    pub(crate) fn sample_small(&self) -> u64 {
        if let Some(dirty) = self.dirty() {
            dirty.consume();
        }
        self.last_access()
    }
    pub(crate) fn last_access(&self) -> u64 {
        self.clock_opt()
            .map_or(0, |clock| clock.load(Ordering::Relaxed))
    }
    pub(crate) fn restore(&self, last_access: u64) {
        let now = access_millis();
        self.clock().store(
            if last_access == 0 {
                now
            } else {
                last_access.min(now)
            },
            Ordering::Relaxed,
        );
    }
    /// Separate second-chance bit, with the same block-wide idle clock.
    pub(crate) fn sibling(&self) -> Self {
        Self::with_state(
            Arc::default(),
            Some(
                self.clock_opt()
                    .cloned()
                    .unwrap_or_else(|| Arc::new(AtomicU64::new(access_millis()))),
            ),
        )
    }
    pub fn touch(&self) {
        touch_clock(self.clock_opt());
        if let Some(dirty) = self.dirty() {
            dirty.touch();
        }
        match &self.0 {
            Access::Page(state, _, generation) | Access::Tracked(state, _, generation) => {
                state.reference(*generation)
            }
            Access::Small(small, ..) => small.touch(),
        }
    }
}

#[derive(Clone, Copy)]
pub(crate) struct PolicyState {
    pub(crate) independent: bool,
    pub(crate) bytes: u64,
    pub(crate) revision: u64,
    pub(crate) pins: u32,
}

#[derive(Clone)]
pub(crate) struct PolicyEntry {
    pub state: PolicyState,
    pub access: AccessHandle,
}

fn touch_clock(clock: Option<&Arc<AtomicU64>>) {
    if let Some(clock) = clock {
        let now = access_millis();
        if clock.load(Ordering::Relaxed) < now {
            clock.fetch_max(now, Ordering::Relaxed);
        }
    }
}

impl std::ops::Deref for PolicyEntry {
    type Target = PolicyState;
    fn deref(&self) -> &Self::Target {
        &self.state
    }
}

pub(crate) struct SmallAccess {
    pub(super) catalog: Weak<RwLock<Catalog>>,
    tickets: Weak<super::tickets::Tickets<SmallAccess>>,
    address: Mutex<Address>,
    position: AtomicUsize,
    epoch: AtomicU64,
    state: Mutex<PolicyState>,
    pub(super) gc_revision: AtomicU64,
    retired: AtomicBool,
}

impl std::fmt::Debug for SmallAccess {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SmallAccess").finish_non_exhaustive()
    }
}

impl Drop for SmallAccess {
    fn drop(&mut self) {
        let Some(tickets) = self.tickets.upgrade() else {
            return;
        };
        let address = *self.address.get_mut().unwrap();
        tickets.remove_if(address, |ticket| std::ptr::eq(ticket.as_ptr(), self));
    }
}

impl SmallAccess {
    pub(crate) fn gc_is_current_for_unlink(&self, revision: u64, nonblocking: bool) -> bool {
        let Some(catalog) = self.catalog.upgrade() else {
            return false;
        };
        let Some(catalog) = read_for_unlink(&catalog, nonblocking) else {
            return false;
        };
        let Some(slot) = self.slot_for_unlink(&catalog, nonblocking) else {
            return false;
        };
        if catalog.lookup.flags(slot) & VISIBLE == 0 {
            return false;
        }
        let state = if nonblocking {
            crate::lock::uncontended(self.state.try_lock())
        } else {
            Some(self.state.lock().unwrap())
        };
        state.is_some_and(|state| {
            state.pins == 0
                && self.gc_revision.load(Ordering::Relaxed) == revision
                && catalog
                    .recency_at(slot)
                    .is_some_and(|(_, value)| super::recency::Recency::gc_unchanged(value))
        })
    }

    pub(super) fn address(&self) -> Address {
        *self.address.lock().unwrap()
    }

    pub(crate) fn policy_state(&self) -> PolicyState {
        *self.state.lock().unwrap()
    }

    pub(super) fn set_revision(&self, revision: u64) {
        self.state.lock().unwrap().revision = revision;
    }

    pub fn retire(&self) {
        self.retired.store(true, Ordering::Release);
    }

    pub(super) fn slot(&self, catalog: &Catalog) -> Option<usize> {
        self.slot_for_unlink(catalog, false)
    }

    pub(super) fn slot_for_unlink(&self, catalog: &Catalog, nonblocking: bool) -> Option<usize> {
        if self.retired.load(Ordering::Acquire) {
            return None;
        }
        let slot = if self.epoch.load(Ordering::Acquire) == catalog.lookup.epoch() {
            self.position.load(Ordering::Relaxed)
        } else {
            let address = if nonblocking {
                *crate::lock::uncontended(self.address.try_lock())?
            } else {
                *self.address.lock().unwrap()
            };
            let slot = catalog.at(address)?;
            // The catalog read lock keeps the epoch fixed; concurrent refreshes publish the same slot.
            self.position.store(slot, Ordering::Relaxed);
            self.epoch.store(catalog.lookup.epoch(), Ordering::Release);
            slot
        };
        (catalog.lookup.flags(slot) & POLICY != 0).then_some(slot)
    }

    pub fn touch(&self) {
        let Some(catalog) = self.catalog.upgrade() else {
            return;
        };
        let catalog = catalog.read().unwrap();
        if let Some(slot) = self.slot(&catalog) {
            catalog.lookup.reference(slot);
            catalog.touch_recency(slot);
        }
    }

    pub fn referenced(&self) -> bool {
        let Some(catalog) = self.catalog.upgrade() else {
            return false;
        };
        let catalog = catalog.read().unwrap();
        self.slot(&catalog)
            .is_some_and(|slot| catalog.lookup.flags(slot) & REFERENCED != 0)
    }

    pub fn take_reference(&self) -> bool {
        let Some(catalog) = self.catalog.upgrade() else {
            return false;
        };
        let catalog = catalog.read().unwrap();
        let Some(slot) = self.slot(&catalog) else {
            return false;
        };
        catalog.lookup.take_reference(slot)
    }

    pub fn snapshot(&self) -> u64 {
        let catalog = self.catalog.upgrade().expect("live small catalog");
        let mut catalog = catalog.write().unwrap();
        let revision = catalog.next_revision();
        self.state.lock().unwrap().revision = revision;
        if let Some(slot) = self.slot(&catalog) {
            let flags = catalog.lookup.flags(slot);
            catalog.lookup.set_flags(slot, flags & !REFERENCED);
        }
        revision
    }

    pub fn is_current(&self, revision: u64) -> bool {
        let Some(catalog) = self.catalog.upgrade() else {
            return false;
        };
        let catalog = catalog.read().unwrap();
        let Some(slot) = self.slot(&catalog) else {
            return false;
        };
        let state = self.state.lock().unwrap();
        state.pins == 0
            && state.revision == revision
            && catalog.lookup.flags(slot) & REFERENCED == 0
    }

    pub(crate) fn is_idle_at(&self, now: u64, age: u64) -> bool {
        let Some(catalog) = self.catalog.upgrade() else {
            return false;
        };
        let catalog = catalog.read().unwrap();
        let Some(slot) = self.slot(&catalog) else {
            return false;
        };
        age != 0
            && catalog.lookup.flags(slot) & VISIBLE != 0
            && self.state.lock().unwrap().pins == 0
            && catalog.recency_at(slot).is_some_and(|(recency, value)| {
                now.saturating_sub(recency.time(value.load(Ordering::Relaxed))) > age
            })
    }
}

pub(crate) struct SmallEvictionScan<'a> {
    pub bytes: &'a mut u64,
    pub excluded: &'a HashSet<CacheUnit>,
    pub selected: &'a mut HashSet<CacheUnit>,
    pub scans: &'a mut usize,
    pub limit: usize,
    pub second_pass: bool,
}

#[derive(Clone)]
pub(crate) struct SmallGcCandidate {
    pub unit: CacheUnit,
    pub ticket: Arc<SmallAccess>,
    retry_id: Option<u64>,
}

impl SmallGcCandidate {
    pub(crate) fn observe_ownership(&mut self, epoch: u64) -> Option<u64> {
        let ticket = &self.ticket;
        let catalog = ticket.catalog.upgrade()?;
        let mut catalog = catalog.write().unwrap();
        catalog.observe_ownership(ticket, &self.unit, &mut self.retry_id, epoch)
    }
}

pub(super) struct Retired {
    pub slot: usize,
    pub key: SmallKey,
    pub location: Location,
    pub(super) live: bool,
    pub policy: Option<PolicyEntry>,
}

#[derive(Default)]
pub(super) struct Catalog {
    pub owner: Weak<RwLock<Catalog>>,
    model: Model,
    pub lookup: Lookup,
    chunks: Vec<(u64, usize)>,
    free_chunks: Vec<u32>,
    segment_chunks: BTreeMap<u64, Vec<u32>>,
    pub files: BTreeMap<u64, Arc<SegmentFile>>,
    pub policy: HashMap<Address, PolicyEntry>,
    pub access: HashMap<Address, AccessHandle>,
    pub(super) recency: Option<super::recency::Recency>,
    ownership: Option<gc::Ownership>,
    pub(super) live: HashMap<usize, usize>,
    pub(super) compact_streams: HashSet<usize>,
    pub compact_totals: HashMap<usize, (u64, usize)>,
    #[cfg(test)]
    pub compact_recovery_slots: usize,
    #[cfg(test)]
    pub applied_lsn: u64,
    pub tickets: Arc<super::tickets::Tickets<SmallAccess>>,
    pub(super) pins: HashMap<Address, Arc<SmallAccess>>,
    pub charges: HashMap<Address, u64>,
    pub revision: AtomicU64,
    pub retired: HashMap<SmallKey, Retired>,
    retired_addresses: BTreeMap<Address, SmallKey>,
    retired_segments: BTreeMap<u64, Arc<SegmentMeta>>,
    // Streams reserve physical IDs before publication. GC orders segments by
    // first publication, and a replacement inherits its source's position.
    published: BTreeMap<u64, u64>,
    publication_positions: HashMap<u64, u64>,
    pub shared: Arc<CatalogState>,
    active: bool,
}

#[derive(Default)]
pub(super) struct CatalogState {
    pub live_count: AtomicUsize,
    pub last_publication: AtomicU64,
    ownership: gc::OwnershipEpoch,
}

#[derive(Clone)]
pub(crate) struct LiveCatalog {
    catalog: Arc<RwLock<Catalog>>,
    state: Arc<CatalogState>,
}

impl Default for LiveCatalog {
    fn default() -> Self {
        let shared = Arc::new(CatalogState::default());
        let catalog = Arc::new_cyclic(|owner| {
            RwLock::new(Catalog {
                owner: owner.clone(),
                shared: shared.clone(),
                ..Default::default()
            })
        });
        Self {
            catalog,
            state: shared,
        }
    }
}

impl LiveCatalog {
    pub(crate) fn for_replay() -> Self {
        let model = Self::default();
        model.catalog.write().unwrap().model.next = 1;
        model
    }

    pub(crate) fn recovered_model(&self) -> Model {
        self.catalog.read().unwrap().model.clone()
    }

    pub(crate) fn begin_recovery(&self) -> Recovery<'_> {
        let mut catalog = self.catalog.write().unwrap();
        catalog.reserve_recovery();
        Recovery { catalog }
    }

    pub(crate) fn enable_compact(&self, slots: impl IntoIterator<Item = usize>) {
        self.catalog.write().unwrap().enable_compact(slots);
    }

    pub(crate) fn mark_access_durable(&self, segment: u64, end: u64) {
        self.catalog
            .write()
            .unwrap()
            .mark_access_durable(segment, end);
    }

    pub(crate) fn begin_relocation(&self, source: u64) -> RelocationActivity<'_> {
        self.catalog.write().unwrap().register_relocation(source);
        RelocationActivity {
            catalog: self,
            source,
            #[cfg(test)]
            after_drop: None,
        }
    }

    pub(crate) fn len(&self) -> usize {
        self.state.live_count.load(Relaxed)
    }

    pub(crate) fn lookup_append(&self, id: &dyn SmallIdentity) -> Option<(usize, Location)> {
        let hash = super::records::key_hash(id);
        let encoded = super::key_codec::encode(id);
        let catalog = self.catalog.read().unwrap();
        catalog.append_location(id, hash, &encoded)
    }

    pub fn lookup(&self, id: &dyn SmallIdentity) -> Option<Location> {
        let hash = super::records::key_hash(id);
        let encoded = super::key_codec::encode(id);
        self.catalog
            .read()
            .unwrap()
            .lookup_location(id, hash, &encoded)
    }

    pub fn lookup_read<T, E>(
        &self,
        id: &dyn SmallIdentity,
        validate: impl FnOnce(u64) -> Result<T, E>,
    ) -> Result<Option<(Location, T)>, E> {
        let hash = super::records::key_hash(id);
        let encoded = super::key_codec::encode(id);
        let catalog = self.catalog.read().unwrap();
        catalog.resolve_read(id, hash, &encoded, validate)
    }
}

pub(crate) struct Recovery<'a> {
    catalog: RwLockWriteGuard<'a, Catalog>,
}

impl Recovery<'_> {
    pub(crate) fn restore_segment(
        &mut self,
        id: u64,
        meta: &SegmentMeta,
        file: Arc<SegmentFile>,
        compact: bool,
    ) -> io::Result<(u64, u64, usize)> {
        self.catalog.restore_segment(id, meta, file, compact)
    }

    pub(crate) fn activate(mut self, started: std::time::Instant, compact: bool) -> io::Result<()> {
        self.catalog.activate()?;
        tracing::info!(
            catalog_ms = started.elapsed().as_secs_f64() * 1000.0,
            slots = self.catalog.lookup_capacity(),
            compact,
            "small catalog activated"
        );
        Ok(())
    }
}

// Dirty scans and visibility transfer use the same catalog lock as activity.
pub(crate) struct RelocationActivity<'a> {
    catalog: &'a LiveCatalog,
    source: u64,
    #[cfg(test)]
    after_drop: Option<Box<dyn FnOnce() + Send + Sync + 'a>>,
}

#[cfg(test)]
impl<'a> RelocationActivity<'a> {
    pub(crate) fn observe_drop(&mut self, work: impl FnOnce() + Send + Sync + 'a) {
        self.after_drop = Some(Box::new(work));
    }
}

impl Drop for RelocationActivity<'_> {
    fn drop(&mut self) {
        self.catalog
            .catalog
            .write()
            .unwrap()
            .unregister_relocation(self.source);
        #[cfg(test)]
        if let Some(observe) = self.after_drop.take() {
            observe();
        }
    }
}

struct ResolvedRecord {
    address: Address,
    len: u64,
    checksum: Option<u64>,
    stream: usize,
}

impl Catalog {
    fn has_unrestored_ages(&self, matched: usize) -> bool {
        matched < self.live.values().sum()
    }

    fn append_location(
        &self,
        id: &dyn SmallIdentity,
        hash: u32,
        encoded: &[u8],
    ) -> Option<(usize, Location)> {
        if let Some((_, record)) = self.find_record(hash, encoded, VISIBLE) {
            return Some((record.stream, self.payload_location(record, None)?));
        }
        let retired = self.retired.get(id).filter(|entry| entry.live)?;
        Some((retired.slot, retired.location.clone()))
    }

    fn resolve_read<T, E>(
        &self,
        id: &dyn SmallIdentity,
        hash: u32,
        encoded: &[u8],
        validate: impl FnOnce(u64) -> Result<T, E>,
    ) -> Result<Option<(Location, T)>, E> {
        let Some((slot, record)) = self.find_record(hash, encoded, VISIBLE) else {
            return self
                .retired_location(id)
                .map(|loc| validate(loc.len).map(|range| (loc, range)))
                .transpose();
        };
        let range = validate(record.len)?;
        let loc = if self.recency.is_some() && self.compact_policy(slot, record.stream) {
            let Some(loc) = self.payload_location(record, None) else {
                return Ok(None);
            };
            // This guard keeps the row and slot stable through both atomic updates.
            self.lookup.reference(slot);
            self.touch_recency(slot);
            loc
        } else {
            let Some(loc) = self.resolve_location(slot, record) else {
                return Ok(None);
            };
            loc
        };
        Ok(Some((loc, range)))
    }

    pub(crate) fn lookup_capacity(&self) -> usize {
        self.lookup.capacity()
    }

    pub(crate) fn active_segment(&self, id: u64) -> Option<&SegmentMeta> {
        self.model.segments.get(&id).map(Arc::as_ref)
    }

    pub(crate) fn journal_segments(
        &self,
        range: std::ops::RangeInclusive<u64>,
    ) -> impl Iterator<Item = (&u64, &Arc<SegmentMeta>)> {
        self.model.segments.range(range)
    }

    pub(crate) fn recency_ceiling(&self) -> Option<Address> {
        self.model
            .segments
            .last_key_value()
            .map(|(&id, segment)| (id, segment.bytes))
    }

    pub(crate) fn retired_offsets(
        &self,
        segment: u64,
        start: u64,
        end: u64,
    ) -> impl Iterator<Item = u64> + '_ {
        self.retired_addresses
            .range((segment, start)..(segment, end))
            .map(|(&(_, offset), _)| offset)
    }

    pub(crate) fn retired_key_at(&self, address: Address) -> Option<&SmallKey> {
        self.retired_addresses.get(&address)
    }

    pub(crate) fn has_recency(&self) -> bool {
        self.recency.is_some()
    }

    pub(crate) fn init_recency(&mut self) {
        self.recency = Some(super::recency::Recency::new(&self.model));
    }

    pub(crate) fn mark_access_durable(&mut self, segment: u64, end: u64) {
        if let Some(recency) = &mut self.recency {
            recency.mark_durable(segment, end);
        }
    }

    pub fn hash(&self, key: &dyn SmallIdentity) -> u32 {
        super::records::key_hash(key)
    }

    pub fn segment(&self, id: u64) -> Option<&SegmentMeta> {
        self.model
            .segments
            .get(&id)
            .or_else(|| self.retired_segments.get(&id))
            .map(AsRef::as_ref)
    }

    pub fn record(&self, handle: u32) -> Option<(Address, Record)> {
        let (segment, row) = self.row(handle)?;
        let (offset, record) = self.segment(segment)?.records.get(row)?;
        Some(((segment, offset), record))
    }

    pub(crate) fn row(&self, handle: u32) -> Option<(u64, usize)> {
        let handle = handle.checked_sub(1)?;
        let (segment, base) = *self.chunks.get((handle >> 10) as usize)?;
        Some((segment, base + (handle & 1023) as usize))
    }

    pub fn metadata(&self, handle: u32) -> Option<(Address, super::records::Metadata)> {
        let (segment, row) = self.row(handle)?;
        let meta = self.segment(segment)?.records.metadata(row)?;
        Some(((segment, meta.offset), meta))
    }

    pub fn matches(&self, handle: u32, key: &[u8]) -> bool {
        let Some((segment, row)) = self.row(handle) else {
            return false;
        };
        self.segment(segment)
            .is_some_and(|meta| meta.records.matches(row, key))
    }

    pub(crate) fn handle(&self, segment: u64, row: usize) -> u32 {
        (self.segment_chunks[&segment][row / 1024] << 10 | (row % 1024) as u32) + 1
    }

    #[cfg(test)]
    pub fn find(&self, key: &dyn SmallIdentity, flags: u8) -> Option<usize> {
        let encoded = super::key_codec::encode(key);
        self.find_record(self.hash(key), &encoded, flags)
            .map(|(slot, _)| slot)
    }

    fn find_record(&self, hash: u32, encoded: &[u8], flags: u8) -> Option<(usize, ResolvedRecord)> {
        let mut resolved = None;
        let slot = self.lookup.find(hash, |handle, state| {
            if state & flags != flags {
                return false;
            }
            let Some((segment, row)) = self.row(handle) else {
                return false;
            };
            let Some(meta) = self.segment(segment) else {
                return false;
            };
            let Some(record) = meta.records.metadata(row) else {
                return false;
            };
            if record.hash != hash || !meta.records.matches(row, encoded) {
                return false;
            }
            resolved = Some(ResolvedRecord {
                address: (segment, record.offset),
                len: record.len,
                checksum: record.checksum,
                stream: meta.slot,
            });
            true
        })?;
        Some((slot, resolved.unwrap()))
    }

    pub fn at(&self, address: Address) -> Option<usize> {
        let records = &self.segment(address.0)?.records;
        let row = records.position(address.1);
        let record = records.metadata(row)?;
        if record.offset != address.1 {
            return None;
        }
        let handle = self.handle(address.0, row);
        self.lookup.find(record.hash, |found, _| found == handle)
    }

    pub(crate) fn visible_policy_slot(&self, segment: u64, row: usize) -> Option<usize> {
        let record = self.segment(segment)?.records.metadata(row)?;
        let handle = self.handle(segment, row);
        self.lookup.find(record.hash, |found, flags| {
            found == handle && flags & (VISIBLE | POLICY) == VISIBLE | POLICY
        })
    }

    fn lookup_location(
        &self,
        id: &dyn SmallIdentity,
        hash: u32,
        encoded: &[u8],
    ) -> Option<Location> {
        if let Some((slot, record)) = self.find_record(hash, encoded, VISIBLE) {
            return self.resolve_location(slot, record);
        }
        self.retired_location(id)
    }

    fn retired_location(&self, id: &dyn SmallIdentity) -> Option<Location> {
        self.retired
            .get(id)
            .filter(|entry| entry.live)
            .map(|entry| entry.location.clone())
    }

    pub fn location(&self, slot: usize) -> Option<Location> {
        let resolved = self.resolve_record(slot)?;
        self.resolve_location(slot, resolved)
    }

    pub fn location_for_move(&self, slot: usize) -> Option<Location> {
        self.payload_location(self.resolve_record(slot)?, None)
    }

    fn resolve_record(&self, slot: usize) -> Option<ResolvedRecord> {
        let (address, record) = self.metadata(self.lookup.handle(slot))?;
        Some(ResolvedRecord {
            address,
            len: record.len,
            checksum: record.checksum,
            stream: self.segment(address.0)?.slot,
        })
    }

    fn compact_policy(&self, slot: usize, stream: usize) -> bool {
        self.compact_streams.contains(&stream) && self.lookup.flags(slot) & POLICY != 0
    }

    fn resolve_location(&self, slot: usize, record: ResolvedRecord) -> Option<Location> {
        let access = if self.compact_policy(slot, record.stream) {
            Some(self.compact_access(
                slot,
                record.address,
                record.len + super::checksum_len(record.checksum),
            ))
        } else {
            self.policy
                .get(&record.address)
                .map(|entry| entry.access.clone())
                .or_else(|| self.access.get(&record.address).cloned())
        };
        self.payload_location(record, access)
    }

    fn payload_location(
        &self,
        record: ResolvedRecord,
        access: Option<AccessHandle>,
    ) -> Option<Location> {
        Some(Location {
            file: self.files.get(&record.address.0)?.clone(),
            segment: record.address.0,
            offset: record.address.1,
            len: record.len,
            checksum: record.checksum,
            access,
        })
    }

    fn reserve(&mut self, additional: usize) {
        if self.lookup.needs_reserve(additional) {
            let mut lookup = std::mem::take(&mut self.lookup);
            let growth = additional.max(lookup.len() / 16);
            lookup.rebuild(growth, |handle| {
                self.metadata(handle).expect("indexed small record").1.hash
            });
            self.lookup = lookup;
        }
    }

    fn allocate_chunks(&mut self, segment: u64, rows: usize) -> io::Result<()> {
        let chunks = self.segment_chunks.entry(segment).or_default();
        while chunks.len() < rows.div_ceil(1024) {
            let entry = (segment, chunks.len() * 1024);
            let chunk = if let Some(chunk) = self.free_chunks.pop() {
                self.chunks[chunk as usize] = entry;
                chunk
            } else {
                if self.chunks.len() >= (1 << 22) - 1 {
                    return Err(io::Error::new(
                        io::ErrorKind::OutOfMemory,
                        "small-object directory handles exhausted",
                    ));
                }
                let chunk = self.chunks.len() as u32;
                self.chunks.push(entry);
                chunk
            };
            chunks.push(chunk);
        }
        Ok(())
    }

    fn index_rows(
        &mut self,
        segment: u64,
        start: usize,
        limit: usize,
        flags: &[(u64, u8)],
        grows: bool,
    ) -> io::Result<()> {
        let Some(meta) = self.segment(segment) else {
            return Ok(());
        };
        let slots = meta.records.slots();
        self.allocate_chunks(segment, slots)?;
        let end = slots.min(limit);
        if grows {
            self.reserve(end.saturating_sub(start));
        }
        for row in start..end {
            let Some(record) = self.segment(segment).unwrap().records.metadata(row) else {
                continue;
            };
            let offset = record.offset;
            let hash = record.hash;
            let state = flags
                .binary_search_by_key(&offset, |(offset, _)| *offset)
                .ok()
                .map_or(0, |i| flags[i].1);
            self.lookup.insert(hash, self.handle(segment, row), state);
        }
        Ok(())
    }

    fn unindex_rows(&mut self, segment: u64, start: usize, limit: usize) -> Vec<(u64, u8)> {
        let Some(meta) = self.segment(segment) else {
            return Vec::new();
        };
        let end = meta.records.slots().min(limit);
        let mut flags = Vec::with_capacity(end.saturating_sub(start));
        for row in start..end {
            let Some(record) = self.segment(segment).unwrap().records.metadata(row) else {
                continue;
            };
            let offset = record.offset;
            let hash = record.hash;
            let handle = self.handle(segment, row);
            if let Some(slot) = self.lookup.find(hash, |found, _| found == handle) {
                flags.push((offset, self.lookup.remove(slot)));
            }
        }
        flags
    }

    pub fn reserve_recovery(&mut self) {
        let count = self
            .model
            .segments
            .values()
            .map(|meta| meta.records.len())
            .sum();
        self.lookup.rebuild(count, |_| unreachable!());
    }

    fn add_visible(&mut self, stream: usize, count: usize, admit: bool) {
        *self.live.entry(stream).or_default() += count;
        if admit {
            self.shared.live_count.fetch_add(count, Relaxed);
        }
    }

    pub fn restore_segment(
        &mut self,
        segment: u64,
        meta: &SegmentMeta,
        file: Arc<SegmentFile>,
        compact: bool,
    ) -> io::Result<(u64, u64, usize)> {
        let records = &meta.records;
        self.allocate_chunks(segment, records.slots())?;
        let chunks = &self.segment_chunks[&segment];
        let mut live = 0;
        let mut data = 0;
        let mut count = 0;
        let mut key_scratch = Vec::new();
        for row in 0..records.slots() {
            let Some(record) = records.metadata(row) else {
                continue;
            };
            let handle = (chunks[row / 1024] << 10 | (row % 1024) as u32) + 1;
            if record.offset < meta.durable_end {
                let encoded = records.encoded_key(row, &mut key_scratch);
                let slot = self
                    .lookup
                    .vacancy(record.hash, |handle, flags| {
                        if flags & VISIBLE == 0 {
                            return false;
                        }
                        let (segment, row) = self.row(handle).expect("recovered lookup handle");
                        let records = &self.segment(segment).expect("recovered segment").records;
                        records
                            .metadata(row)
                            .is_some_and(|meta| meta.hash == record.hash)
                            && records.matches(row, encoded)
                    })
                    .ok_or_else(|| invalid("duplicate recovered object"))?;
                let flags = VISIBLE | if compact { POLICY } else { 0 };
                self.lookup.insert_at(slot, record.hash, handle, flags);
                live += record.len
                    + super::format::metadata_bytes_for_key_len(super::key_codec::logical_len(
                        encoded,
                    ));
                data += record.stored_len();
                count += 1;
            } else {
                self.lookup.insert(record.hash, handle, 0);
            }
        }
        if count != 0 {
            self.files.insert(segment, file);
            self.publish_segment(segment);
            self.add_visible(meta.slot, count, true);
        }
        if compact {
            self.compact_streams.insert(meta.slot);
            let total = self.compact_totals.entry(meta.slot).or_default();
            total.0 += data;
            total.1 += count;
        }
        Ok((live, data, count))
    }

    pub fn activate(&mut self) -> io::Result<()> {
        if self.active {
            return Ok(());
        }
        if self.lookup.capacity() == 0 {
            self.reserve_recovery();
        }
        let segments: Vec<_> = self.model.segments.keys().copied().collect();
        for segment in segments {
            if !self.segment_chunks.contains_key(&segment) {
                self.index_rows(segment, 0, usize::MAX, &[], false)?;
            }
        }
        self.active = true;
        Ok(())
    }

    pub fn retire_segment(&mut self, segment: u64) {
        self.unindex_rows(segment, 0, usize::MAX);
        self.retired_segments.remove(&segment);
        self.files.remove(&segment);
        if let Some(position) = self.publication_positions.remove(&segment) {
            self.published.remove(&position);
        }
        if let Some(ownership) = &mut self.ownership {
            ownership.remove_segment(segment);
        }
        if let Some(recency) = &mut self.recency {
            recency.remove_segment(segment);
        }
        if let Some(chunks) = self.segment_chunks.remove(&segment) {
            self.free_chunks.extend(chunks);
        }
        self.trim_index();
    }

    pub(crate) fn published_segments(
        &self,
        range: std::ops::RangeInclusive<u64>,
    ) -> impl Iterator<Item = (u64, u64)> + '_ {
        self.published
            .range(range)
            .map(|(&logical, &physical)| (logical, physical))
    }

    pub(crate) fn last_published_segment(&self) -> Option<(u64, u64)> {
        self.published
            .last_key_value()
            .map(|(&logical, &physical)| (logical, physical))
    }

    pub fn replace_published_segment(&mut self, old: u64, new: u64) {
        if let Some(ownership) = &mut self.ownership {
            ownership.relocate_segment(old, new);
        }
        if let Some(position) = self.publication_positions.remove(&old) {
            if let Some(previous) = self.publication_positions.insert(new, position) {
                self.published.remove(&previous);
            }
            self.published.insert(position, new);
        } else {
            self.publish_segment(new);
        }
    }

    pub fn publish_segment(&mut self, segment: u64) {
        self.publication_positions
            .entry(segment)
            .or_insert_with(|| {
                let last = &self.shared.last_publication;
                let position = last
                    .load(Relaxed)
                    .checked_add(1)
                    .expect("small segment publication sequence exhausted");
                self.published.insert(position, segment);
                last.store(position, Release);
                position
            });
    }

    fn trim_index(&mut self) {
        if self.lookup.capacity() > 64 && self.lookup.len() * 4 < self.lookup.capacity() * 3 {
            let mut lookup = std::mem::take(&mut self.lookup);
            lookup.rebuild(0, |handle| {
                self.metadata(handle).expect("indexed small record").1.hash
            });
            self.lookup = lookup;
        }
    }

    pub fn apply(&mut self, event: Event) -> io::Result<()> {
        if !self.active {
            return self.model.apply(event);
        }
        let removing = matches!(&event, Event::Delete { .. } | Event::Recover { .. });
        let replaced = match &event {
            Event::Replace { old, .. } => Some(*old),
            _ => None,
        };
        let changed = match &event {
            Event::Insert {
                segment, offset, ..
            } => Some((
                *segment,
                self.segment(*segment)
                    .map_or(0, |meta| meta.records.position(*offset)),
                usize::MAX,
            )),
            Event::Delete { segment, offset } => {
                let address = (*segment, *offset);
                if let Some(slot) = self.at(address) {
                    if let Some(location) = self.location(slot) {
                        let key = self.record(self.lookup.handle(slot)).unwrap().1.key;
                        let live = self.lookup.flags(slot) & VISIBLE != 0;
                        if live && self.ownership.is_some() {
                            self.retired_addresses.insert(address, key.clone());
                        }
                        let policy = self.policy.remove(&address).or_else(|| {
                            let access = location.access.as_ref()?;
                            let state = access.small()?.policy_state();
                            Some(PolicyEntry {
                                state,
                                access: access.clone(),
                            })
                        });
                        self.retired.insert(
                            key.clone(),
                            Retired {
                                slot: self.segment(address.0).unwrap().slot,
                                key,
                                location,
                                live,
                                policy,
                            },
                        );
                        self.access.remove(&address);
                    }
                }
                self.segment(*segment).map(|meta| {
                    if meta.records.compacts_after_remove() {
                        (*segment, 0, usize::MAX)
                    } else {
                        let row = meta.records.position(*offset);
                        (*segment, row, row + 1)
                    }
                })
            }
            Event::Recover { segment } => Some((*segment, 0, usize::MAX)),
            Event::Replace { old, .. } => {
                if let Some(meta) = self.model.segments.get(old) {
                    self.retired_segments.insert(*old, meta.clone());
                }
                None
            }
            _ => None,
        };
        let flags = changed.map_or_else(Vec::new, |(segment, row, limit)| {
            self.unindex_rows(segment, row, limit)
        });
        let recency_change = self.recency.as_ref().and_then(|_| match &event {
            Event::Insert {
                segment, offset, ..
            } => {
                let records = self.segment(*segment).map(|meta| &meta.records);
                Some(super::recency::Change::Insert {
                    segment: *segment,
                    row: records.map_or(0, |records| records.position(*offset)),
                    old_slots: records.map_or(0, |records| records.slots()),
                })
            }
            Event::Delete { segment, offset } => self.model.segments.get(segment).map(|meta| {
                let row = meta.records.position(*offset);
                if meta.records.compacts_after_remove() {
                    super::recency::Change::Retain {
                        segment: *segment,
                        live: (0..meta.records.slots())
                            .map(|r| r != row && meta.records.metadata(r).is_some())
                            .collect(),
                    }
                } else {
                    super::recency::Change::Delete {
                        segment: *segment,
                        row,
                    }
                }
            }),
            Event::Recover { segment } => {
                self.model
                    .segments
                    .get(segment)
                    .map(|meta| super::recency::Change::Retain {
                        segment: *segment,
                        live: (0..meta.records.position(meta.durable_end))
                            .map(|row| meta.records.metadata(row).is_some())
                            .collect(),
                    })
            }
            _ => None,
        });
        let result = self.model.apply(event);
        if result.is_ok() {
            if let Some(change) = recency_change {
                change.apply(&self.model, self.recency.as_mut().unwrap());
            }
        }
        if let Some((segment, row, limit)) = changed {
            // A delete or recovery compaction only reinserts a subset of
            // the hashes it just removed. Their probe chains have room.
            self.index_rows(segment, row, limit, &flags, !removing)?;
            if removing {
                self.trim_index();
            }
        }
        if let Some(segment) = replaced {
            let published = self.segment(segment).is_some_and(|meta| {
                (0..meta.records.slots()).any(|row| {
                    let Some(record) = meta.records.metadata(row) else {
                        return false;
                    };
                    let handle = self.handle(segment, row);
                    self.lookup
                        .find(record.hash, |found, _| found == handle)
                        .is_some_and(|slot| self.lookup.flags(slot) & (VISIBLE | POLICY) != 0)
                })
            });
            if !published {
                self.retire_segment(segment);
            }
        }
        result
    }
}

impl LiveCatalog {
    pub(crate) fn apply_event(&self, _lsn: u64, event: Event) -> io::Result<()> {
        let mut catalog = self.catalog.write().unwrap();
        catalog.apply(event)?;
        #[cfg(test)]
        {
            catalog.applied_lsn = _lsn;
        }
        Ok(())
    }

    pub(crate) fn snapshot_model<T>(&self, snapshot: impl FnOnce(&Model) -> T) -> T {
        snapshot(&self.catalog.read().unwrap().model)
    }

    /// Replay owns the rows until recovery activates the resident lookup.
    pub(crate) fn restore_model<T>(&self, restore: impl FnOnce(&mut Model) -> T) -> T {
        let mut catalog = self.catalog.write().unwrap();
        assert!(
            !catalog.active,
            "snapshot restore requires an inactive catalog"
        );
        restore(&mut catalog.model)
    }
}

impl Catalog {
    pub(super) fn next_revision(&self) -> u64 {
        self.revision
            .fetch_update(Ordering::Relaxed, Ordering::Relaxed, |revision| {
                revision.checked_add(1)
            })
            .expect("small policy revision exhausted")
            + 1
    }

    pub(super) fn compact_entry(&self, slot: usize) -> PolicyEntry {
        let (address, record) = self
            .metadata(self.lookup.handle(slot))
            .expect("small policy record");
        let stored_len = record.stored_len();
        let access = self.compact_access(slot, address, stored_len);
        let state = *access
            .small()
            .expect("compact access token")
            .state
            .lock()
            .unwrap();
        PolicyEntry { state, access }
    }

    pub(super) fn compact_access(
        &self,
        slot: usize,
        address: Address,
        stored_len: u64,
    ) -> AccessHandle {
        let bytes = self.charges.get(&address).copied().unwrap_or(stored_len);
        let ticket = self.tickets.get_or_insert(address, || SmallAccess {
            catalog: self.owner.clone(),
            tickets: Arc::downgrade(&self.tickets),
            address: Mutex::new(address),
            position: AtomicUsize::new(slot),
            epoch: AtomicU64::new(self.lookup.epoch()),
            state: Mutex::new(PolicyState {
                independent: true,
                bytes,
                revision: self.next_revision(),
                pins: 0,
            }),
            gc_revision: AtomicU64::new(0),
            retired: AtomicBool::new(false),
        });
        self.access
            .get(&address)
            .cloned()
            .unwrap_or_else(|| AccessHandle::for_small(ticket))
    }

    pub(super) fn enable_compact(&mut self, streams: impl IntoIterator<Item = usize>) {
        let mut recovered = HashSet::new();
        for stream in streams {
            if self.compact_streams.insert(stream) {
                self.compact_totals.insert(stream, (0, 0));
                if self.live.get(&stream).copied().unwrap_or(0) != 0 {
                    recovered.insert(stream);
                }
            }
        }
        if recovered.is_empty() {
            return;
        }
        for slot in 0..self.lookup.capacity() {
            #[cfg(test)]
            {
                self.compact_recovery_slots += 1;
            }
            let Some((handle, flags)) = self.lookup.entry(slot) else {
                continue;
            };
            if flags & VISIBLE == 0 {
                continue;
            }
            let (address, record) = self.metadata(handle).unwrap();
            let stream = self.segment(address.0).unwrap().slot;
            if !recovered.contains(&stream) {
                continue;
            }
            assert!(
                !self.policy.contains_key(&address),
                "generic policy already installed"
            );
            let total = self.compact_totals.get_mut(&stream).unwrap();
            total.0 += record.stored_len();
            total.1 += 1;
            self.lookup.set_flags(slot, flags | POLICY);
        }
    }

    /// A new journaled row is private until publication. Compact recency is
    /// sufficient until someone actually borrows an access ticket.
    pub(super) fn admit_new_compact(&mut self, slot: usize, stream: usize, stored_len: u64) {
        if !self.compact_streams.contains(&stream) {
            self.enable_compact([stream]);
        }
        let flags = self.lookup.flags(slot);
        debug_assert_eq!(flags & (POLICY | VISIBLE), 0);
        let total = self.compact_totals.get_mut(&stream).unwrap();
        total.0 += stored_len;
        total.1 += 1;
        self.lookup.set_flags(slot, flags | POLICY);
        self.touch_recency(slot);
    }

    pub(super) fn compact_admit(&mut self, slot: usize, bytes: u64, clock: bool) -> AccessHandle {
        let (address, record) = self.metadata(self.lookup.handle(slot)).unwrap();
        let stream = self.segment(address.0).unwrap().slot;
        let stored_len = record.stored_len();
        let flags = self.lookup.flags(slot);
        let old = if flags & POLICY != 0 {
            self.charges.get(&address).copied().unwrap_or(stored_len)
        } else {
            0
        };
        let total = self.compact_totals.entry(stream).or_default();
        total.0 = total.0 - old + bytes;
        total.1 += usize::from(flags & POLICY == 0);
        if bytes == stored_len {
            self.charges.remove(&address);
        } else {
            self.charges.insert(address, bytes);
        }
        self.lookup.set_flags(slot, flags | POLICY);
        if flags & VISIBLE != 0 {
            if let Some(ownership) = &mut self.ownership {
                ownership.admit(address, self.shared.ownership.admit(), None);
            }
        }
        let mut entry = self.compact_entry(slot);
        let revision = self.next_revision();
        let ticket = entry.access.small().unwrap();
        {
            let mut state = ticket.state.lock().unwrap();
            state.bytes = bytes;
            state.revision = revision;
        }
        if self.recency.is_some() {
            self.touch_recency(slot);
        } else if clock {
            entry.access = entry.access.enable_clock();
            self.access.insert(address, entry.access.clone());
        }
        entry.access
    }

    pub(super) fn compact_update<T>(
        &mut self,
        slot: usize,
        update: impl FnOnce(&mut PolicyState) -> T,
    ) -> T {
        let entry = self.compact_entry(slot);
        let ticket = entry.access.small().cloned().unwrap();
        self.update_ticket(&ticket, true, update)
    }

    pub(super) fn update_ticket<T>(
        &mut self,
        ticket: &Arc<SmallAccess>,
        reset_gc_watch: bool,
        update: impl FnOnce(&mut PolicyState) -> T,
    ) -> T {
        let address = ticket.address();
        let mut state = ticket.state.lock().unwrap();
        let pins = state.pins;
        let result = update(&mut state);
        if reset_gc_watch && state.pins > pins {
            ticket.gc_revision.store(0, Ordering::Relaxed);
        }
        if state.pins == 0 {
            self.pins.remove(&address);
        } else {
            self.pins.insert(address, ticket.clone());
        }
        result
    }

    pub(super) fn compact_remove(&mut self, slot: usize) -> PolicyEntry {
        let entry = self.compact_entry(slot);
        let (address, _) = self.metadata(self.lookup.handle(slot)).unwrap();
        let stream = self.segment(address.0).unwrap().slot;
        self.compact_forget(address, stream, &entry);
        let flags = self.lookup.flags(slot) & !(POLICY | REFERENCED);
        self.lookup.set_flags(slot, flags);
        entry
    }

    pub(super) fn compact_forget(&mut self, address: Address, stream: usize, entry: &PolicyEntry) {
        let total = self
            .compact_totals
            .get_mut(&stream)
            .expect("small policy totals");
        total.0 -= entry.bytes;
        total.1 -= 1;
        entry.access.retire();
        if let Some(ownership) = &mut self.ownership {
            ownership.remove(address);
        }
        self.tickets.remove(&address);
        self.pins.remove(&address);
        self.charges.remove(&address);
        self.access.remove(&address);
    }

    pub(super) fn relocate_policy(&mut self, old: Address, new: Address, slot: usize) {
        if let Some(ticket) = self
            .tickets
            .remove(&old)
            .and_then(|ticket| ticket.upgrade())
        {
            *ticket.address.lock().unwrap() = new;
            ticket.position.store(slot, Ordering::Relaxed);
            ticket.epoch.store(self.lookup.epoch(), Ordering::Release);
            self.tickets.insert(new, Arc::downgrade(&ticket));
        }
        if let Some(pin) = self.pins.remove(&old) {
            self.pins.insert(new, pin);
        }
        if let Some(charge) = self.charges.remove(&old) {
            self.charges.insert(new, charge);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use talon_core::{Backend, BlockId, ObjectId, Version};

    #[test]
    fn continuous_appends_never_shrink_or_rehash_per_record() {
        let mut catalog = Catalog::default();
        catalog.activate().unwrap();
        let mut capacity = catalog.lookup.capacity();
        for offset in 0..100_000 {
            catalog
                .apply(Event::Insert {
                    slot: 1,
                    segment: 1,
                    offset,
                    record: Record {
                        key: SmallKey::new(&BlockId::new(
                            ObjectId::new(Backend::S3, "b", offset.to_string()),
                            0,
                            1024,
                            Version::new("v"),
                        )),
                        len: 1,
                        checksum: Some(0),
                    },
                })
                .unwrap();
            assert!(catalog.lookup.capacity() >= capacity);
            capacity = catalog.lookup.capacity();
        }
        assert_eq!(catalog.lookup.len(), 100_000);
        assert!(
            catalog.lookup.rebuilds() < 200,
            "{} rebuilds",
            catalog.lookup.rebuilds()
        );
    }

    #[test]
    fn abandoned_unpublished_segment_releases_records_and_handles() {
        let mut catalog = Catalog::default();
        for offset in 0..100 {
            catalog
                .apply(Event::Insert {
                    slot: 1,
                    segment: 1,
                    offset,
                    record: Record {
                        key: SmallKey::new(&BlockId::new(
                            ObjectId::new(Backend::S3, "b", offset.to_string()),
                            0,
                            1024,
                            Version::new("v"),
                        )),
                        len: 1,
                        checksum: Some(0),
                    },
                })
                .unwrap();
        }
        catalog.activate().unwrap();
        assert_eq!(catalog.lookup.len(), 100);
        catalog.apply(Event::Replace { old: 1, new: None }).unwrap();
        assert!(catalog.model.segments.is_empty());
        assert!(catalog.retired_segments.is_empty());
        assert!(catalog.segment_chunks.is_empty());
        assert_eq!(catalog.free_chunks.len(), catalog.chunks.len());
        assert_eq!(catalog.lookup.len(), 0);
        assert!(catalog.lookup.capacity() <= 64);
    }
    #[test]
    fn recovery_at_eighty_percent_does_not_copy_sealed_rows_or_rebuild_lookup() {
        let mut catalog = Catalog::default();
        for offset in 0..256 {
            catalog
                .apply(Event::Insert {
                    slot: 0,
                    segment: if offset == 255 { 2 } else { 1 },
                    offset,
                    record: Record {
                        key: SmallKey::new(&BlockId::new(
                            ObjectId::new(Backend::S3, "b", offset.to_string()),
                            0,
                            1024,
                            Version::new("v"),
                        )),
                        len: 1,
                        checksum: Some(0),
                    },
                })
                .unwrap();
        }
        catalog.apply(Event::Seal { segment: 2 }).unwrap();
        catalog
            .apply(Event::Flush {
                segment: 1,
                durable_end: 254,
            })
            .unwrap();
        let sealed = catalog.model.segments[&2].clone();
        catalog.activate().unwrap();
        assert!(Arc::ptr_eq(&sealed, &catalog.model.segments[&2]));
        assert_eq!(
            (catalog.lookup.len(), catalog.lookup.capacity()),
            (256, 320)
        );
        catalog.apply(Event::Recover { segment: 1 }).unwrap();
        assert_eq!(catalog.lookup.len(), 255);
        assert_eq!(catalog.lookup.rebuilds(), 1);
    }
}
