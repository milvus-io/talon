//! Byte-accounted approximate LRU (second-chance) eviction policy.
//!
//! Tracks cache *units* — a whole block, or a single `(block, page)` for paged
//! blocks — with a CLOCK hand over the index's resident slots and a byte budget.
//! When the tracked total exceeds capacity, [`Lru::evict_to_fit`]
//! returns reclamation candidates, skipping any unit currently *pinned*
//! by an in-flight reader (so a `sendfile` in progress is never evicted).
//!
//! This module is policy only: it decides *what* to evict and maintains byte
//! accounting. Unlinking files and updating the [`BlockIndex`](crate::BlockIndex)
//! is done by the caller with the returned unit list. Segmented-LRU / TinyLFU
//! are deferred per DESIGN.md.

use std::collections::HashSet;
#[cfg(test)]
use std::sync::atomic::AtomicBool;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, OnceLock, RwLock};

use crate::small_store::policy::SmallAccess;
#[cfg(test)]
use talon_core::Version;
use talon_core::{BlockId, PageIndex};

pub(crate) mod compact;
mod recovery;
pub(crate) use recovery::RecoveredUnit;

/// A single evictable cache unit.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub enum CacheUnit {
    /// A whole block, evicted as one unit.
    Whole(BlockId),
    /// One exact byte range; block offset and size are the requested coordinates.
    ExactRange(BlockId),
    /// One page of a paged block.
    Page(BlockId, PageIndex),
}

impl CacheUnit {
    pub(crate) fn block(&self) -> &BlockId {
        match self {
            Self::Whole(block) | Self::ExactRange(block) | Self::Page(block, _) => block,
        }
    }
}

use crate::block_key::{BlockIdentity, BlockKey, ObjectRef};

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub(crate) enum UnitKind {
    Whole,
    ExactRange,
    Page(PageIndex),
}

impl UnitKind {
    pub(crate) fn order(self) -> u64 {
        match self {
            Self::Whole => 0,
            Self::ExactRange => 1,
            Self::Page(page) => u64::from(page.0) + 2,
        }
    }

    pub(crate) fn from_order(order: u64) -> Self {
        match order {
            0 => Self::Whole,
            1 => Self::ExactRange,
            _ => Self::Page(PageIndex((order - 2) as u32)),
        }
    }
}

pub(crate) trait UnitKey {
    fn block(&self) -> &dyn BlockIdentity;
    fn kind(&self) -> UnitKind;
    fn shared_block(&self) -> BlockKey {
        BlockKey::new(self.block())
    }
}
impl UnitKey for CacheUnit {
    fn block(&self) -> &dyn BlockIdentity {
        self.block()
    }
    fn kind(&self) -> UnitKind {
        match self {
            Self::Whole(_) => UnitKind::Whole,
            Self::ExactRange(_) => UnitKind::ExactRange,
            Self::Page(_, page) => UnitKind::Page(*page),
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct SharedUnit {
    pub block: BlockKey,
    pub kind: UnitKind,
}
impl UnitKey for SharedUnit {
    fn block(&self) -> &dyn BlockIdentity {
        &self.block
    }
    fn kind(&self) -> UnitKind {
        self.kind
    }
    fn shared_block(&self) -> BlockKey {
        self.block.clone()
    }
}
impl SharedUnit {
    pub(crate) fn materialize(&self) -> CacheUnit {
        match self.kind {
            UnitKind::Page(page) => CacheUnit::Page(self.block.materialize(), page),
            UnitKind::Whole => CacheUnit::Whole(self.block.materialize()),
            UnitKind::ExactRange => CacheUnit::ExactRange(self.block.materialize()),
        }
    }
}
impl From<CacheUnit> for SharedUnit {
    fn from(unit: CacheUnit) -> Self {
        Self {
            block: BlockKey::new(unit.block()),
            kind: unit.kind(),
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
    Tracked(
        Arc<OrdinaryReference>,
        Arc<crate::small_store::DirtyAccess>,
        u64,
    ),
    Small(
        Arc<crate::small_store::policy::SmallAccess>,
        Option<Arc<AtomicU64>>,
        Option<Arc<crate::small_store::DirtyAccess>>,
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

/// Anchored wall time: monotonic within a process and portable across restarts.
pub(crate) fn access_millis() -> u64 {
    static CLOCK: OnceLock<crate::clock::AccessClock> = OnceLock::new();
    CLOCK.get_or_init(crate::clock::AccessClock::new).now()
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
    fn page_state(&self) -> &Arc<OrdinaryReference> {
        match &self.0 {
            Access::Page(state, ..) | Access::Tracked(state, ..) => state,
            Access::Small(..) => unreachable!("small-object token has no page state"),
        }
    }

    pub(crate) fn small(&self) -> Option<&Arc<crate::small_store::policy::SmallAccess>> {
        match &self.0 {
            Access::Small(small, ..) => Some(small),
            _ => None,
        }
    }
    pub(crate) fn for_small(small: Arc<crate::small_store::policy::SmallAccess>) -> Self {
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
    fn same_admission(&self, other: &Self) -> bool {
        match (&self.0, &other.0) {
            (Access::Small(a, ..), Access::Small(b, ..)) => Arc::ptr_eq(a, b),
            (
                Access::Page(a, _, ga) | Access::Tracked(a, _, ga),
                Access::Page(b, _, gb) | Access::Tracked(b, _, gb),
            ) => ga == gb && Arc::ptr_eq(a, b),
            _ => false,
        }
    }
    fn referenced(&self) -> bool {
        match &self.0 {
            Access::Page(state, _, generation) | Access::Tracked(state, _, generation) => {
                state.referenced(*generation)
            }
            Access::Small(small, ..) => small.referenced(),
        }
    }
    fn take_reference(&self) -> bool {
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
    fn clock_opt(&self) -> Option<&Arc<AtomicU64>> {
        match &self.0 {
            Access::Page(_, clock, _) | Access::Small(_, clock, _) => clock.as_ref(),
            Access::Tracked(_, dirty, _) => Some(dirty.clock()),
        }
    }
    fn dirty(&self) -> Option<&Arc<crate::small_store::DirtyAccess>> {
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
    pub(crate) fn track_small(self, dirty: Arc<crate::small_store::DirtyAccess>) -> Self {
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

/// A policy snapshot invalidated by a later touch, selection, or admission.
#[derive(Clone, Debug)]
pub(crate) struct EvictionCandidate {
    pub unit: CacheUnit,
    pub(crate) revision: u64,
    pub(crate) small: Option<Arc<SmallAccess>>,
    pub(crate) compact: Option<Arc<compact::Selection>>,
}

pub(crate) struct SmallEvictionScan<'a> {
    pub bytes: &'a mut u64,
    pub excluded: &'a HashSet<CacheUnit>,
    pub selected: &'a mut HashSet<CacheUnit>,
    pub scans: &'a mut usize,
    pub limit: usize,
    pub second_pass: bool,
}

/// One complete resident block, independent of its whole/paged representation.
#[derive(Clone, Debug)]
pub(crate) struct StaleBlockCandidate {
    pub block: BlockId,
    pub units: usize,
    pub revision: u64,
    last_access: u64,
}

impl StaleBlockCandidate {
    pub(crate) fn is_idle(&self, now: u64, age: u64) -> bool {
        age > 0 && now.saturating_sub(self.last_access) > age
    }

    pub(crate) fn matches(&self, activity: &BlockActivity) -> bool {
        activity.pins == 0
            && activity.revision == self.revision
            && activity.last_access == self.last_access
    }
}

#[derive(Default)]
pub(crate) struct LegacyBlockActivity {
    pins: usize,
    revision: u64,
    pub(crate) access: Option<Arc<AtomicU64>>,
}

pub(crate) struct BlockActivity {
    pub units: usize,
    pub(crate) pins: usize,
    pub(crate) revision: u64,
    pub(crate) last_access: u64,
}

impl BlockActivity {
    fn candidate(&self, block: BlockId) -> StaleBlockCandidate {
        StaleBlockCandidate {
            block,
            units: self.units,
            revision: self.revision,
            last_access: self.last_access,
        }
    }
}

impl LegacyBlockActivity {
    pub(crate) fn snapshot(&self, units: usize) -> Option<BlockActivity> {
        Some(BlockActivity {
            units,
            pins: self.pins,
            revision: self.revision,
            last_access: self.access.as_ref()?.load(Ordering::Relaxed),
        })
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

/// Byte-accounted second-chance eviction with strict pinning. Reads use stable
/// access handles; only membership changes and eviction take the policy lock.
pub struct Lru {
    inner: Mutex<Inner>,
    eviction: Mutex<()>,
    #[cfg(test)]
    pub(crate) before_small_publish: Mutex<Option<Box<dyn FnOnce() + Send>>>,
}

/// A cancellation-safe capacity-policy pin.
pub struct LruPin(PinOwner);

impl LruPin {
    pub(crate) fn compact(pin: compact::Pin) -> Self {
        Self(PinOwner::Compact { _pin: pin })
    }
}

enum PinOwner {
    Compact {
        _pin: compact::Pin,
    },
    Legacy {
        lru: Arc<Lru>,
        unit: CacheUnit,
        access: AccessHandle,
    },
}

impl Drop for LruPin {
    fn drop(&mut self) {
        if let PinOwner::Legacy { lru, unit, access } = &self.0 {
            let g = lru.inner.lock().unwrap();
            if g.index
                .policy_get(unit)
                .is_some_and(|entry| access.same_admission(&entry.access))
            {
                g.unpin_legacy(unit);
            }
        }
    }
}

struct Inner {
    index: Arc<crate::BlockIndex>,
    legacy_units: usize,
    capacity_hand: (usize, u64),
    track_blocks: bool,
    track_small_clock: bool,
    legacy_bytes: u64,
    small_cursor: usize,
    small_first: bool,
}

impl Inner {
    fn total_bytes(&self) -> u64 {
        self.legacy_bytes + self.index.compact_totals().0 + self.index.compact_small_totals().0
    }

    fn snapshot(&mut self, unit: CacheUnit) -> Option<EvictionCandidate> {
        self.select(unit, true)
    }

    fn select(&mut self, unit: CacheUnit, force: bool) -> Option<EvictionCandidate> {
        if let Some(selected) = self.index.compact_select(&unit, force) {
            return selected.map(|(_, ticket)| EvictionCandidate {
                unit,
                revision: 0,
                small: None,
                compact: Some(ticket),
            });
        }
        let access = self.index.policy_get(&unit)?.access;
        if let Some(ticket) = access.small() {
            return Some(EvictionCandidate {
                revision: ticket.snapshot(),
                unit,
                small: Some(ticket.clone()),
                compact: None,
            });
        }
        self.select_legacy(unit, access, force)
    }

    fn select_legacy(
        &self,
        unit: CacheUnit,
        access: AccessHandle,
        force: bool,
    ) -> Option<EvictionCandidate> {
        let referenced = access.take_reference();
        let revision = self.index.next_eviction_revision();
        self.index
            .policy_update(&unit, |entry| entry.revision = revision);
        (force || !referenced).then_some(EvictionCandidate {
            unit,
            revision,
            small: None,
            compact: None,
        })
    }

    fn unpin_legacy(&self, unit: &CacheUnit) {
        let release = self.index.policy_update(unit, |e| {
            if e.pins == 0 {
                return false;
            }
            e.pins -= 1;
            true
        });
        if release.is_some_and(|(released, tracked)| released && tracked) {
            self.index
                .policy_block_update(unit.block(), |activity| activity.pins -= 1);
        }
    }

    /// Remove membership and accounting under the policy lock.
    fn remove(&mut self, unit: &CacheUnit) -> Option<u64> {
        if let Some(bytes) = self.index.compact_remove(unit) {
            return Some(bytes);
        }
        let entry = self.index.policy_remove(unit)?;
        if entry.access.small().is_some() {
            return Some(entry.bytes);
        }
        self.legacy_units -= 1;
        let block = unit.block();
        if self.track_blocks {
            self.index
                .policy_block_update(block, |activity| {
                    activity.pins -= entry.pins as usize;
                })
                .expect("tracked block");
            if self
                .index
                .legacy_block_get(block)
                .is_some_and(|activity| activity.units == 0)
            {
                self.index.policy_block_remove(block);
            }
        }
        Lru::subtract_bytes(&mut self.legacy_bytes, entry.bytes);
        Some(entry.bytes)
    }

    fn superseded_units(&self, keep: &BlockId) -> Vec<CacheUnit> {
        self.index
            .policy_version_blocks(keep)
            .into_iter()
            .filter(|block| block.view().version != keep.version.as_str())
            .flat_map(|block| {
                self.index
                    .policy_units(&block)
                    .into_iter()
                    .filter(|(_, state)| !state.independent && state.pins == 0)
                    .map(move |(kind, _)| {
                        SharedUnit {
                            block: block.clone(),
                            kind,
                        }
                        .materialize()
                    })
            })
            .collect()
    }
}

impl Lru {
    fn add_bytes(total: &mut u64, bytes: u64) {
        debug_assert!(
            total.checked_add(bytes).is_some(),
            "LRU byte accounting overflow"
        );
        *total = total.saturating_add(bytes);
    }

    fn subtract_bytes(total: &mut u64, bytes: u64) {
        debug_assert!(*total >= bytes, "LRU byte accounting underflow");
        *total = total.saturating_sub(bytes);
    }

    /// Create an empty tracker.
    pub fn new() -> Self {
        Self::with_tracking(true)
    }

    fn with_tracking(track_blocks: bool) -> Self {
        Self {
            inner: Mutex::new(Inner {
                index: Arc::new(crate::BlockIndex::new()),
                legacy_units: 0,
                capacity_hand: (0, 0),
                track_blocks,
                track_small_clock: track_blocks,
                legacy_bytes: 0,
                small_cursor: 0,
                small_first: false,
            }),
            eviction: Mutex::new(()),
            #[cfg(test)]
            before_small_publish: Mutex::default(),
        }
    }

    /// Total bytes currently tracked.
    pub fn total_bytes(&self) -> u64 {
        let inner = self.inner.lock().unwrap();
        inner.total_bytes()
    }

    /// Number of units currently tracked.
    pub fn len(&self) -> usize {
        let inner = self.inner.lock().unwrap();
        inner.legacy_units + inner.index.compact_totals().1 + inner.index.compact_small_totals().1
    }

    /// Whether the tracker holds no units.
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// Insert or update a unit, returning its stable access token. Updating an
    /// existing admission preserves its pins and token.
    pub fn insert(&self, unit: CacheUnit, bytes: u64) -> AccessHandle {
        self.insert_with_policy(unit, bytes, false)
    }

    #[cfg(test)]
    pub(crate) fn shared_identity(&self, id: &dyn BlockIdentity) -> BlockKey {
        self.inner
            .lock()
            .unwrap()
            .index
            .shared_identity(id)
            .unwrap_or_else(|| BlockKey::new(id))
    }

    pub(crate) fn index(&self) -> Arc<crate::BlockIndex> {
        self.inner.lock().unwrap().index.clone()
    }

    pub(crate) fn tracks_small_clock(&self) -> bool {
        self.inner.lock().unwrap().track_small_clock
    }

    pub(crate) fn enable_small_clock(&self) -> bool {
        !std::mem::replace(&mut self.inner.lock().unwrap().track_small_clock, true)
    }

    /// Packed objects are independent full keys, with no cross-version eviction.
    pub(crate) fn insert_with_policy(
        &self,
        unit: impl UnitKey,
        bytes: u64,
        independent: bool,
    ) -> AccessHandle {
        let mut g = self.inner.lock().unwrap();
        Self::insert_locked(&mut g, unit, bytes, independent)
    }

    pub(crate) fn publish_small(
        &self,
        unit: SharedUnit,
        bytes: u64,
        directory: &RwLock<crate::small_store::directory::Directory>,
        location: crate::small_store::Location,
    ) {
        let mut g = self.inner.lock().unwrap();
        if directory.write().unwrap().publish_compact(&location) {
            return;
        }
        let key = crate::small_store::key::SmallKey(unit.clone());
        directory.write().unwrap().stage(key.clone(), location);
        let access = Self::insert_locked(&mut g, unit.clone(), bytes, true);
        #[cfg(test)]
        if let Some(pause) = self.before_small_publish.lock().unwrap().take() {
            pause();
        }
        let mut directory = directory.write().unwrap();
        directory.finish_publish(&key, access);
    }

    pub(crate) fn refresh_small(
        &self,
        unit: SharedUnit,
        bytes: u64,
        directory: &RwLock<crate::small_store::directory::Directory>,
    ) {
        let mut g = self.inner.lock().unwrap();
        let key = crate::small_store::key::SmallRef::from_unit(&unit);
        let mut directory = directory.write().unwrap();
        if (!g.track_blocks || directory.has_recency())
            && directory
                .compact_admit(&key, bytes, g.track_small_clock)
                .is_some()
        {
            return;
        }
        drop(directory);
        Self::insert_locked(&mut g, unit, bytes, true);
    }

    fn insert_locked(
        g: &mut Inner,
        unit: impl UnitKey,
        bytes: u64,
        independent: bool,
    ) -> AccessHandle {
        let independent = independent || unit.kind() == UnitKind::ExactRange;
        if independent {
            if let Some(access) =
                g.index
                    .compact_small_admit(&unit, bytes, g.track_small_clock, !g.track_blocks)
            {
                return access;
            }
        }
        assert!(!independent || !matches!(unit.kind(), UnitKind::Page(_)));
        let position = g.index.admit_legacy_policy_unit();
        if let Some(e) = g.index.policy_get(&unit) {
            let old = e.bytes;
            g.index.policy_update(&unit, |e| {
                e.independent = independent;
                e.bytes = bytes;
            });
            let mut access = e.access.clone();
            if independent && g.track_small_clock && !access.tracks_clock() {
                access = access.enable_clock();
                let unit = SharedUnit {
                    block: g
                        .index
                        .shared_identity(unit.block())
                        .expect("tracked block"),
                    kind: unit.kind(),
                };
                g.index.policy_insert(
                    &unit,
                    PolicyEntry {
                        state: PolicyState {
                            independent,
                            bytes,
                            ..e.state
                        },
                        access: access.clone(),
                    },
                );
            }
            access.touch();
            g.index
                .policy_block_update(unit.block(), |activity| activity.revision = position);
            Self::subtract_bytes(&mut g.legacy_bytes, old);
            Self::add_bytes(&mut g.legacy_bytes, bytes);
            return access;
        }
        Self::add_bytes(&mut g.legacy_bytes, bytes);
        let block = unit.block();
        if g.track_blocks && g.index.legacy_block_get(block).is_none() {
            g.index.policy_block_insert(
                unit.shared_block(),
                LegacyBlockActivity {
                    pins: 0,
                    revision: position,
                    access: Some(Arc::new(AtomicU64::new(access_millis()))),
                },
            );
        }
        let clock = g.index.policy_block_update(block, |activity| {
            activity.revision = position;
            activity.access.clone()
        });
        let clock = clock.flatten().or_else(|| {
            (independent && g.track_small_clock).then(|| Arc::new(AtomicU64::new(access_millis())))
        });
        let access = AccessHandle::with_state(Arc::default(), clock);
        // New pages also refresh the shared block idle age.
        if let Some(clock) = access.clock_opt() {
            clock.fetch_max(access_millis(), Ordering::Relaxed);
        }
        let unit = SharedUnit {
            block: g
                .index
                .shared_identity(block)
                .unwrap_or_else(|| unit.shared_block()),
            kind: unit.kind(),
        };
        g.legacy_units += 1;
        g.index.policy_insert(
            &unit,
            PolicyEntry {
                state: PolicyState {
                    independent,
                    bytes,
                    revision: position,
                    pins: 0,
                },
                access: access.clone(),
            },
        )
    }

    /// Compatibility lookup for callers without a resolved access token.
    /// Data-path reads should touch the token obtained with their index lookup.
    pub fn touch(&self, unit: &CacheUnit) {
        let g = self.inner.lock().unwrap();
        if g.index.compact_touch(unit).is_none() {
            if let Some(e) = g.index.policy_get(unit) {
                e.access.touch();
            }
        }
    }

    /// Pin a unit so it cannot be evicted while an active reader holds it.
    pub fn pin(&self, unit: &CacheUnit) -> bool {
        let g = self.inner.lock().unwrap();
        g.index.compact_pin(unit).is_some() || Self::pin_legacy(&g, unit)
    }

    fn pin_legacy(g: &Inner, unit: &CacheUnit) -> bool {
        let Some(((), tracked)) = g.index.policy_update(unit, |e| e.pins += 1) else {
            return false;
        };
        if tracked {
            g.index
                .policy_block_update(unit.block(), |activity| activity.pins += 1);
        }
        true
    }

    pub fn pin_guard(self: &Arc<Self>, unit: CacheUnit) -> Option<LruPin> {
        let g = self.inner.lock().unwrap();
        if let Some(pin) = g.index.compact_pin_guard(&unit) {
            return Some(LruPin::compact(pin));
        }
        let access = g.index.policy_get(&unit)?.access;
        Self::pin_legacy(&g, &unit).then(|| {
            LruPin(PinOwner::Legacy {
                lru: self.clone(),
                unit,
                access,
            })
        })
    }

    /// Release one pin previously taken with [`pin`](Self::pin).
    pub fn unpin(&self, unit: &CacheUnit) {
        let g = self.inner.lock().unwrap();
        if g.index.compact_unpin(unit).is_none() {
            g.unpin_legacy(unit);
        }
    }

    /// Remove a unit outright (e.g. explicit delete), returning its byte cost.
    pub fn remove(&self, unit: &CacheUnit) -> Option<u64> {
        self.inner.lock().unwrap().remove(unit)
    }

    /// Snapshot candidates without charging freed bytes before unlink succeeds.
    pub(crate) fn candidates_to_fit(
        &self,
        capacity: u64,
        excluded: &HashSet<CacheUnit>,
    ) -> Vec<EvictionCandidate> {
        self.candidates_to_fit_bounded(capacity, excluded, usize::MAX, usize::MAX)
    }

    /// Limit both policy walk work and retained candidates for background batches.
    pub(crate) fn candidates_to_fit_bounded(
        &self,
        capacity: u64,
        excluded: &HashSet<CacheUnit>,
        mut scan_budget: usize,
        delete_budget: usize,
    ) -> Vec<EvictionCandidate> {
        if self.total_bytes() <= capacity {
            return Vec::new();
        }
        let _eviction = self.eviction.lock().unwrap();
        let (start, ceiling, small_first) = {
            let mut g = self.inner.lock().unwrap();
            g.small_first = !g.small_first;
            let ceiling = g.index.policy_scan_ceiling();
            if g.capacity_hand.0 >= ceiling {
                g.capacity_hand = (0, 0);
            }
            (g.capacity_hand, ceiling, g.small_first)
        };
        let mut selected = HashSet::new();
        let mut selected_bytes = 0_u64;
        let mut out = Vec::new();
        for second_pass in [false, true] {
            for small in [small_first, !small_first] {
                if small {
                    let (directories, first) = {
                        let mut g = self.inner.lock().unwrap();
                        let directories = g.index.compact_small_directories();
                        let first = g.small_cursor;
                        g.small_cursor = first.wrapping_add(1);
                        (directories, first)
                    };
                    for n in 0..directories.len() {
                        let directory = &directories[(first + n) % directories.len()];
                        let mut remaining = directory.read().unwrap().compact_capacity();
                        while remaining > 0 {
                            let g = self.inner.lock().unwrap();
                            let mut needed = g
                                .total_bytes()
                                .saturating_sub(selected_bytes)
                                .saturating_sub(capacity);
                            if needed == 0 || scan_budget == 0 || out.len() == delete_budget {
                                return out;
                            }
                            let batch = remaining.min(scan_budget).min(64);
                            let mut scans = batch;
                            let first_candidate = out.len();
                            directory.write().unwrap().visit_compact_candidates(
                                SmallEvictionScan {
                                    bytes: &mut needed,
                                    excluded,
                                    selected: &mut selected,
                                    scans: &mut scans,
                                    limit: delete_budget - first_candidate,
                                    second_pass,
                                },
                                |unit, revision, ticket| {
                                    out.push(EvictionCandidate {
                                        unit,
                                        revision,
                                        small: Some(ticket),
                                        compact: None,
                                    });
                                },
                            );
                            for candidate in &out[first_candidate..] {
                                selected_bytes = selected_bytes.saturating_add(
                                    candidate.small.as_ref().unwrap().policy_state().bytes,
                                );
                            }
                            scan_budget -= batch - scans;
                            remaining -= batch;
                        }
                    }
                    continue;
                }
                for (begin, end) in [(start, (ceiling, 0)), ((0, 0), start)] {
                    let mut cursor = begin;
                    while cursor < end {
                        let mut g = self.inner.lock().unwrap();
                        for _ in 0..64 {
                            if cursor >= end {
                                break;
                            }
                            if scan_budget == 0
                                || out.len() == delete_budget
                                || g.total_bytes().saturating_sub(selected_bytes) <= capacity
                            {
                                return out;
                            }
                            let next = g.index.policy_scan_step(&mut cursor, end, &mut scan_budget);
                            g.capacity_hand = cursor;
                            let Some(next) = next else {
                                continue;
                            };
                            let unit = next.materialize();
                            if selected.contains(&unit) || excluded.contains(&unit) {
                                continue;
                            }
                            if let Some(result) = g.index.compact_select(&next, second_pass) {
                                if let Some((bytes, ticket)) = result {
                                    selected_bytes = selected_bytes.saturating_add(bytes);
                                    selected.insert(unit.clone());
                                    out.push(EvictionCandidate {
                                        unit,
                                        revision: 0,
                                        small: None,
                                        compact: Some(ticket),
                                    });
                                }
                                continue;
                            }
                            let Some(entry) = g.index.policy_get(&next) else {
                                continue;
                            };
                            if entry.pins == 0 {
                                let bytes = entry.bytes;
                                if let Some(candidate) =
                                    g.select_legacy(unit.clone(), entry.access, second_pass)
                                {
                                    selected_bytes = selected_bytes.saturating_add(bytes);
                                    selected.insert(unit);
                                    out.push(candidate);
                                }
                            }
                        }
                    }
                }
            }
        }
        out
    }

    /// Old-version candidates; removal is committed by the caller after I/O.
    pub(crate) fn superseded_candidates(&self, keep: &BlockId) -> Vec<EvictionCandidate> {
        let mut g = self.inner.lock().unwrap();
        if g.index
            .policy_get(&CacheUnit::Whole(keep.clone()))
            .is_some_and(|e| e.independent)
        {
            return Vec::new();
        }
        let units = g.superseded_units(keep);
        units
            .into_iter()
            .filter_map(|unit| g.snapshot(unit))
            .collect()
    }

    /// Snapshot resident units for an explicit block invalidation.
    pub(crate) fn block_candidates(&self, block: &BlockId) -> Vec<EvictionCandidate> {
        let mut g = self.inner.lock().unwrap();
        let units: Vec<_> = g
            .index
            .policy_units(block)
            .into_iter()
            .map(|(kind, _)| match kind {
                UnitKind::Whole => CacheUnit::Whole(block.clone()),
                UnitKind::ExactRange => CacheUnit::ExactRange(block.clone()),
                UnitKind::Page(page) => CacheUnit::Page(block.clone(), page),
            })
            .collect();
        units
            .into_iter()
            .filter_map(|unit| g.snapshot(unit))
            .collect()
    }

    /// Visit occupied slots in bounded slices, independent of the CLOCK hand.
    pub(crate) fn idle_candidates(
        &self,
        cursor: &mut (usize, usize),
        now: u64,
        age: u64,
        scan_budget: usize,
        delete_budget: usize,
    ) -> Vec<StaleBlockCandidate> {
        self.filtered_idle_candidates(cursor, now, age, scan_budget, delete_budget, |_| true)
    }

    pub(crate) fn filtered_idle_candidates(
        &self,
        cursor: &mut (usize, usize),
        now: u64,
        age: u64,
        scan_budget: usize,
        delete_budget: usize,
        due: impl Fn(ObjectRef<'_>) -> bool,
    ) -> Vec<StaleBlockCandidate> {
        let mut out = Vec::new();
        if cursor.0 >= cursor.1 {
            *cursor = (0, self.block_scan_ceiling());
        }
        if delete_budget == 0 {
            return out;
        }
        let mut slots = cursor.0..cursor.1;
        for _ in 0..scan_budget {
            let g = self.inner.lock().unwrap();
            let Some(activity) = g.index.policy_block_step(&mut slots) else {
                break;
            };
            let Some((block, activity)) = activity else {
                continue;
            };
            let access = activity.last_access;
            if activity.pins != 0 || now.saturating_sub(access) <= age || !due(block.view().object)
            {
                continue;
            }
            out.push(StaleBlockCandidate {
                last_access: access,
                ..activity.candidate(block.materialize())
            });
            if out.len() >= delete_budget {
                break;
            }
        }
        cursor.0 = slots.start;
        out
    }

    /// Examine one occupied slot. The admission range may exclude a block updated
    /// after the boundary; a supplemental pass will see the newer revision.
    pub(crate) fn ownership_block_step(
        &self,
        cursor: &mut std::ops::Range<usize>,
        range: &std::ops::Range<u64>,
    ) -> Option<Option<StaleBlockCandidate>> {
        let g = self.inner.lock().unwrap();
        Some(
            g.index
                .policy_block_step(cursor)?
                .and_then(|(block, activity)| {
                    range
                        .contains(&activity.revision)
                        .then(|| activity.candidate(block.materialize()))
                }),
        )
    }

    pub(crate) fn ownership_change_step(
        &self,
        range: &mut std::ops::Range<u64>,
    ) -> Option<Option<StaleBlockCandidate>> {
        let g = self.inner.lock().unwrap();
        Some(
            g.index
                .ownership_change_step(range)?
                .map(|(block, activity)| activity.candidate(block.materialize())),
        )
    }

    pub(crate) fn refresh_ownership_candidate(
        &self,
        candidate: &StaleBlockCandidate,
    ) -> Option<StaleBlockCandidate> {
        let g = self.inner.lock().unwrap();
        let activity = g.index.policy_block_get(&candidate.block)?;
        (activity.revision == candidate.revision)
            .then(|| activity.candidate(candidate.block.clone()))
    }

    #[cfg(test)]
    pub(crate) fn first_ownership_candidate(
        &self,
        range: std::ops::Range<u64>,
    ) -> Option<StaleBlockCandidate> {
        let mut cursor = 0..self.block_scan_ceiling();
        std::iter::from_fn(|| self.ownership_block_step(&mut cursor, &range))
            .flatten()
            .next()
    }

    pub(crate) fn block_scan_ceiling(&self) -> usize {
        self.inner.lock().unwrap().index.policy_scan_ceiling()
    }

    /// Constant-time check for cache admissions since an ownership sweep.
    #[cfg(test)]
    pub(crate) fn ownership_admission_ceiling(&self) -> u64 {
        self.inner
            .lock()
            .unwrap()
            .index
            .ownership_admission_ceiling()
    }

    pub(crate) fn stale_candidate_is_current(&self, candidate: &StaleBlockCandidate) -> bool {
        self.inner
            .lock()
            .unwrap()
            .index
            .policy_block_get(&candidate.block)
            .is_some_and(|entry| candidate.matches(&entry))
    }

    pub(crate) fn contains_tracked_block(&self, block: &BlockId) -> bool {
        self.inner
            .lock()
            .unwrap()
            .index
            .policy_block_get(block)
            .is_some()
    }

    pub(crate) fn remove_tracked_block(&self, block: &BlockId) {
        self.remove_block_policy(block, false);
    }

    #[cfg(test)]
    pub(crate) fn remove_block(&self, block: &BlockId) {
        self.remove_block_policy(block, true);
    }

    /// Called under the block mutation gate after its complete on-disk deletion.
    fn remove_block_policy(&self, block: &BlockId, include_compact: bool) {
        let mut g = self.inner.lock().unwrap();
        for (kind, _) in g.index.policy_units(block) {
            let unit = match kind {
                UnitKind::Page(page) => CacheUnit::Page(block.clone(), page),
                UnitKind::Whole => CacheUnit::Whole(block.clone()),
                UnitKind::ExactRange => CacheUnit::ExactRange(block.clone()),
            };
            if include_compact
                || g.index
                    .policy_get(&unit)
                    .map_or(true, |entry| entry.access.small().is_none())
            {
                g.remove(&unit);
            }
        }
    }

    /// Recheck with the block mutation gate held. Commits also pin under that gate.
    pub(crate) fn candidate_is_current(&self, candidate: &EvictionCandidate) -> bool {
        let g = self.inner.lock().unwrap();
        Self::is_current(&g, candidate)
    }

    fn is_current(g: &Inner, candidate: &EvictionCandidate) -> bool {
        if let Some(ticket) = &candidate.compact {
            return g.index.compact_is_current(&candidate.unit, ticket);
        }
        if let Some(small) = &candidate.small {
            return small.is_current(candidate.revision);
        }
        g.index.policy_get(&candidate.unit).is_some_and(|entry| {
            entry.pins == 0 && entry.revision == candidate.revision && !entry.access.referenced()
        })
    }

    /// Evict and return every *superseded* unit — whole block or page — for the
    /// same `(object, offset, block_size)` as `keep` but a different version.
    ///
    /// When an object is overwritten its new ETag yields a new [`BlockId`] and a
    /// new `.blk` file (or `.pages` directory), while the old version's files
    /// would otherwise stay resident forever (issue #159, compounding #119).
    /// Called on commit of a fresh version, this reclaims the stale sibling(s)
    /// immediately. Pinned units (an in-flight reader still serving the old
    /// bytes) are left alone.
    ///
    /// Looks up only this logical block's versions and visits units belonging
    /// to other versions. With only `keep` resident, no cache units are scanned,
    /// regardless of the number of pages in this block or the rest of the cache.
    pub fn evict_superseded(&self, keep: &BlockId) -> Vec<CacheUnit> {
        let mut g = self.inner.lock().unwrap();
        if g.index
            .policy_get(&CacheUnit::Whole(keep.clone()))
            .is_some_and(|e| e.independent)
        {
            return Vec::new();
        }
        let victims = g.superseded_units(keep);
        for unit in &victims {
            g.remove(unit);
        }
        victims
    }

    /// Reclaim capacity with two bounded CLOCK passes through resident slots.
    /// The second pass can reclaim recently touched units, preserving progress
    /// under pressure. The policy lock is released after each 64-slot slice.
    pub fn evict_to_fit(&self, capacity: u64) -> Vec<CacheUnit> {
        let candidates = self.candidates_to_fit(capacity, &HashSet::new());
        let mut out = Vec::new();
        for batch in candidates.chunks(64) {
            let mut g = self.inner.lock().unwrap();
            for candidate in batch {
                if g.total_bytes() <= capacity {
                    return out;
                }
                let current = if let Some(ticket) = &candidate.compact {
                    g.index.compact_is_current(&candidate.unit, ticket)
                } else {
                    g.index.policy_get(&candidate.unit).is_some_and(|entry| {
                        entry.pins == 0 && entry.revision == candidate.revision
                    })
                };
                if current {
                    g.remove(&candidate.unit);
                    out.push(candidate.unit.clone());
                }
            }
        }
        out
    }
}

impl Default for Lru {
    fn default() -> Self {
        Self::new()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use talon_core::{Backend, ObjectId, Version};

    fn blk(n: u64) -> BlockId {
        BlockId::new(
            ObjectId::new(Backend::S3, "b", format!("o/{n}")),
            0,
            256 << 20,
            Version::new("v1"),
        )
    }

    fn whole(n: u64) -> CacheUnit {
        CacheUnit::Whole(blk(n))
    }

    #[test]
    fn exact_ranges_coexist_with_regular_units_and_skip_version_eviction() {
        for ordinary in [whole(1), CacheUnit::Page(blk(1), PageIndex(0))] {
            for independent in [false, true] {
                if independent && matches!(ordinary, CacheUnit::Page(..)) {
                    continue;
                }
                let lru = Lru::new();
                let block = blk(1);
                let exact = CacheUnit::ExactRange(block.clone());
                lru.insert(exact.clone(), 20);
                lru.insert_with_policy(ordinary.clone(), 10, independent);
                let candidates: HashSet<_> = lru
                    .block_candidates(&block)
                    .into_iter()
                    .map(|candidate| candidate.unit)
                    .collect();
                assert_eq!(candidates, HashSet::from([exact.clone(), ordinary.clone()]));
                let mut newer = block.clone();
                newer.version = Version::new("v2");
                assert!(lru
                    .superseded_candidates(&newer)
                    .iter()
                    .all(|candidate| candidate.unit == ordinary));
                lru.evict_superseded(&newer);
                assert!(lru.inner.lock().unwrap().index.policy_get(&exact).is_some());
                lru.remove_block(&block);
                assert!(lru.is_empty());
                assert_eq!(lru.total_bytes(), 0);
                assert!(lru
                    .inner
                    .lock()
                    .unwrap()
                    .index
                    .policy_block_get(&block)
                    .is_none());
            }
        }
    }

    #[tokio::test]
    async fn compact_exact_range_pins_and_membership_are_independent_of_ordinary_block() {
        use crate::small_store::SmallObjectStore;
        use bytes::Bytes;

        for retire_exact_before_unpin in [false, true] {
            let root = tempfile::tempdir().unwrap();
            let store = Arc::new(
                SmallObjectStore::open(root.path().to_owned(), 128 << 10, 256 << 10, 4 << 20, None)
                    .unwrap(),
            );
            let index = Arc::new(crate::BlockIndex::new());
            let mut units = Vec::new();
            store.restore_policy_units(&index, &mut units, false);
            store.init_recency();
            let lru = Arc::new(Lru::from_recovered(index.clone(), units, 0, true));
            store.bind_policy(lru.clone());

            let payload = Bytes::from_static(b"payload");
            let id = BlockId {
                block_size: payload.len() as u32,
                ..blk(1)
            };
            let exact = CacheUnit::ExactRange(id.clone());
            let ordinary = CacheUnit::Whole(id.clone());
            store.put(&exact, payload).await.unwrap();
            assert!(index.policy_get(&exact).unwrap().access.small().is_some());
            assert!(index.policy_block_get(&id).is_none());
            assert!(lru.pin(&exact));

            lru.insert(ordinary.clone(), 4096);
            if retire_exact_before_unpin {
                store.delete(&exact).await.unwrap();
            }
            lru.unpin(&exact);
            assert_eq!(index.policy_get(&exact).unwrap().pins, 0);
            let activity = index.policy_block_get(&id).unwrap();
            assert_eq!((activity.pins, activity.units), (0, 1));
            assert!(lru.pin(&ordinary));
            assert!(lru.pin(&exact));
            assert_eq!(index.policy_block_get(&id).unwrap().pins, 1);
            lru.unpin(&ordinary);
            assert_eq!(index.policy_block_get(&id).unwrap().pins, 0);
            lru.unpin(&exact);

            assert_eq!(lru.remove(&ordinary), Some(4096));
            assert!(index.policy_get(&exact).is_some());
            assert!(index.policy_block_get(&id).is_none());
            if !retire_exact_before_unpin {
                store.delete(&exact).await.unwrap();
            }
            lru.remove(&exact).unwrap();
            assert!(lru.is_empty());
            assert_eq!(lru.total_bytes(), 0);
        }
    }

    #[test]
    fn disabled_block_tracking_keeps_capacity_pins_and_version_eviction() {
        let lru = Lru::with_tracking(false);
        let old = CacheUnit::Page(blk(0), PageIndex(0));
        let mut new_block = blk(0);
        new_block.version = Version::new("v2");
        let new = CacheUnit::Page(new_block.clone(), PageIndex(0));
        let token = lru.insert(old.clone(), 4096);
        assert!(!token.tracks_clock());
        token.touch();
        assert!(lru.pin(&old));
        lru.insert(new.clone(), 8192);
        assert!(lru.evict_superseded(&new_block).is_empty());
        assert_eq!(lru.evict_to_fit(0), [new]);
        lru.unpin(&old);
        assert_eq!(lru.evict_superseded(&new_block), [old]);
        assert!(lru.is_empty());
        let g = lru.inner.lock().unwrap();
        assert!(g.index.policy_block_get(&blk(0)).is_none());
        assert_eq!(g.legacy_bytes, 0);
    }

    #[test]
    fn switching_whole_storage_policy_preserves_access_and_pins() {
        for tracking in [false, true] {
            let lru = Arc::new(Lru::with_tracking(tracking));
            let unit = whole(1);
            let access = lru.insert(unit.clone(), 10);
            let pin = lru.pin_guard(unit.clone());
            let updated = lru.insert_with_policy(unit.clone(), 20, true);
            assert_eq!(updated.tracks_clock(), tracking);
            assert_eq!(
                lru.inner
                    .lock()
                    .unwrap()
                    .index
                    .policy_get(&unit)
                    .unwrap()
                    .access
                    .tracks_clock(),
                tracking
            );
            assert!(Arc::ptr_eq(access.page_state(), updated.page_state()));
            assert_eq!(lru.index().policy_versioned_count(unit.block()), 0);
            assert_eq!(
                lru.inner
                    .lock()
                    .unwrap()
                    .index
                    .policy_get(&unit)
                    .unwrap()
                    .pins,
                1
            );
            let updated = lru.insert(unit.clone(), 30);
            assert!(Arc::ptr_eq(access.page_state(), updated.page_state()));
            assert_eq!(lru.index().policy_versioned_count(unit.block()), 1);
            assert_eq!(
                lru.inner
                    .lock()
                    .unwrap()
                    .index
                    .policy_get(&unit)
                    .unwrap()
                    .pins,
                1
            );
            drop(pin);
            lru.remove_block(unit.block());
            assert!(lru.is_empty());
            assert_eq!(lru.total_bytes(), 0);
        }
    }

    #[test]
    fn independent_keys_skip_version_index_and_preserve_exact_deletion() {
        let lru = Lru::new();
        let v1 = blk(1);
        let mut v2 = v1.clone();
        v2.version = Version::new("v2");
        for id in [&v1, &v2] {
            lru.insert_with_policy(CacheUnit::Whole(id.clone()), 4096, true);
        }
        assert_eq!(lru.index().policy_versioned_count(&v2), 0);
        assert!(lru.superseded_candidates(&v2).is_empty());
        assert!(lru.evict_superseded(&v2).is_empty());
        let mut paged = v1.clone();
        paged.version = Version::new("v3");
        lru.insert(CacheUnit::Page(paged.clone(), PageIndex(0)), 100);
        assert!(lru.superseded_candidates(&paged).is_empty());
        assert!(lru.superseded_candidates(&v2).is_empty());
        assert_eq!(lru.block_candidates(&v1).len(), 1);
        lru.remove_block(&v1);
        assert!(lru.block_candidates(&v1).is_empty());
        assert_eq!(lru.block_candidates(&v2).len(), 1);
        lru.remove_block(&v2);
        lru.remove_block(&paged);
        assert!(lru.is_empty());
    }

    #[test]
    fn ownership_admissions_coalesce_and_retries_follow_the_incarnation() {
        let lru = Lru::new();
        let block = blk(1);
        for page in 0..16 {
            lru.insert(CacheUnit::Page(block.clone(), PageIndex(page)), 4096);
        }
        let limit = lru.ownership_admission_ceiling();
        let candidate = lru.first_ownership_candidate(0..limit).unwrap();
        assert_eq!(candidate.units, 16);
        assert_eq!(candidate.revision, limit - 1);
        assert!(lru.stale_candidate_is_current(&candidate));
        assert!(lru.refresh_ownership_candidate(&candidate).is_some());

        for page in 16..32 {
            lru.insert(CacheUnit::Page(block.clone(), PageIndex(page)), 4096);
        }
        assert!(!lru.stale_candidate_is_current(&candidate));
        assert!(lru.refresh_ownership_candidate(&candidate).is_none());
        assert!(lru.first_ownership_candidate(0..limit).is_none());

        let next_limit = lru.ownership_admission_ceiling();
        let candidate = lru.first_ownership_candidate(limit..next_limit).unwrap();
        assert_eq!(candidate.units, 32);
        assert_eq!(candidate.revision, next_limit - 1);
        assert!(lru.first_ownership_candidate(0..next_limit).is_some());
    }

    #[test]
    fn ownership_post_boundary_fills_move_to_the_next_pass() {
        let lru = Lru::new();
        let block = blk(1);
        lru.insert(CacheUnit::Page(block.clone(), PageIndex(0)), 4096);
        lru.insert(whole(2), 4096);
        let limit = lru.ownership_admission_ceiling();
        lru.insert(CacheUnit::Page(block.clone(), PageIndex(1)), 4096);
        lru.insert(CacheUnit::Page(block.clone(), PageIndex(2)), 4096);
        assert_eq!(
            lru.first_ownership_candidate(0..limit).unwrap().block,
            blk(2)
        );
        lru.insert(CacheUnit::Page(block.clone(), PageIndex(3)), 4096);
        let next_limit = lru.ownership_admission_ceiling();
        let candidate = lru.first_ownership_candidate(limit..next_limit).unwrap();
        assert_eq!(candidate.revision, next_limit - 1);
        assert_eq!(candidate.block, block);
        assert_eq!(candidate.units, 4);
        assert!(lru.stale_candidate_is_current(&candidate));
    }

    #[test]
    fn ownership_removal_and_recreation_retires_an_active_retry() {
        let lru = Lru::new();
        let block = blk(1);
        for page in 0..16 {
            lru.insert(CacheUnit::Page(block.clone(), PageIndex(page)), 4096);
        }
        let limit = lru.ownership_admission_ceiling();
        let candidate = lru.first_ownership_candidate(0..limit).unwrap();
        lru.remove_block(&block);
        lru.insert(CacheUnit::Page(block.clone(), PageIndex(0)), 4096);
        assert!(lru.refresh_ownership_candidate(&candidate).is_none());
        assert!(lru.first_ownership_candidate(0..limit).is_none());
        let next_limit = lru.ownership_admission_ceiling();
        assert_eq!(
            lru.first_ownership_candidate(limit..next_limit)
                .unwrap()
                .block,
            block
        );
    }

    #[test]
    fn stale_gc_age_boundary_and_sibling_activity() {
        let lru = Lru::new();
        let first = CacheUnit::Page(blk(1), PageIndex(0));
        let second = CacheUnit::Page(blk(1), PageIndex(1));
        let access = lru.insert(first, 16);
        lru.insert(second.clone(), 16);
        access.clock().store(100, Ordering::Relaxed);
        let mut cursor = (0, 0);
        assert!(lru.idle_candidates(&mut cursor, 200, 100, 8, 8).is_empty());
        let candidates = lru.idle_candidates(&mut cursor, 201, 100, 8, 8);
        assert_eq!(candidates.len(), 1);
        assert!(candidates.iter().all(|c| lru.stale_candidate_is_current(c)));
        // A touch of either page invalidates the block candidate.
        access.clock().store(201, Ordering::Relaxed);
        lru.touch(&second);
        assert!(candidates
            .iter()
            .all(|c| !lru.stale_candidate_is_current(c)));
    }

    #[test]
    fn stale_gc_admission_replacement_and_metadata_retirement() {
        let lru = Lru::new();
        let unit = whole(1);
        let old = lru.insert(unit.clone(), 16);
        old.clock().store(1, Ordering::Relaxed);
        let candidates = lru.idle_candidates(&mut (0, 0), 200, 100, 8, 8);
        assert_eq!(candidates.len(), 1);
        lru.remove(&unit);
        {
            let g = lru.inner.lock().unwrap();
            assert!(g.index.policy_block_get(unit.block()).is_none());
        }
        let new = lru.insert(unit, 16);
        assert!(!Arc::ptr_eq(old.clock(), new.clock()));
        assert!(!lru.stale_candidate_is_current(&candidates[0]));
    }

    #[test]
    fn deferred_candidates_keep_accounting_and_skip_protected_units() {
        let lru = Lru::new();
        let hot = lru.insert(whole(1), 10);
        lru.insert(whole(2), 10);
        lru.insert(whole(3), 10);
        lru.insert(whole(4), 10);
        hot.touch();
        lru.pin(&whole(3));
        let candidates = lru.candidates_to_fit(20, &HashSet::from([whole(4)]));
        assert_eq!(
            candidates
                .iter()
                .map(|c| c.unit.clone())
                .collect::<Vec<_>>(),
            vec![whole(2), whole(1)]
        );
        assert_eq!(lru.total_bytes(), 40);
        for candidate in candidates {
            assert!(lru.candidate_is_current(&candidate));
            lru.remove(&candidate.unit);
        }
        assert_eq!(lru.total_bytes(), 20);
    }

    #[test]
    fn deferred_candidates_survive_a_full_walk_past_pinned_units() {
        let lru = Lru::new();
        lru.insert(whole(1), 10);
        lru.insert(whole(2), 10);
        lru.pin(&whole(2));
        let candidates = lru.candidates_to_fit(0, &HashSet::new());
        assert_eq!(candidates.len(), 1);
        assert!(lru.candidate_is_current(&candidates[0]));
        assert_eq!(lru.total_bytes(), 20);
    }

    #[test]
    fn stable_handle_touch_invalidates_a_deferred_candidate_after_later_walks() {
        let lru = Lru::new();
        let handle = lru.insert(whole(1), 10);
        let candidate = lru.candidates_to_fit(0, &HashSet::new()).pop().unwrap();
        assert!(lru.candidate_is_current(&candidate));
        handle.touch();
        assert!(!lru.candidate_is_current(&candidate));
        // A second selection clears recency, but must not revive the old snapshot.
        let replacement = lru.candidates_to_fit(0, &HashSet::new()).pop().unwrap();
        assert!(!lru.candidate_is_current(&candidate));
        assert!(lru.candidate_is_current(&replacement));
        lru.remove(&whole(1));
        lru.insert(whole(1), 10);
        assert!(!lru.candidate_is_current(&replacement));
    }

    #[test]
    fn version_candidates_use_live_index_without_charging_before_unlink() {
        let lru = Lru::new();
        let old = blk(1);
        let mut keep = old.clone();
        keep.version = Version::new("v2");
        let page = CacheUnit::Page(old.clone(), PageIndex(0));
        let pinned = CacheUnit::Page(old.clone(), PageIndex(1));
        let current = CacheUnit::Page(keep.clone(), PageIndex(0));
        let access = lru.insert(page.clone(), 10);
        lru.insert(pinned.clone(), 10);
        lru.insert(current, 10);
        lru.insert(whole(2), 10);
        lru.pin(&pinned);
        let candidates = lru.superseded_candidates(&keep);
        assert_eq!(candidates.len(), 1);
        assert_eq!(candidates[0].unit, page);
        assert!(lru.candidate_is_current(&candidates[0]));
        assert_eq!(lru.total_bytes(), 40);
        access.touch();
        assert!(!lru.candidate_is_current(&candidates[0]));
        let refreshed = lru.block_candidates(&old);
        assert_eq!(refreshed.len(), 2);
        assert!(!lru.candidate_is_current(&candidates[0]));
        for candidate in refreshed {
            assert_eq!(lru.candidate_is_current(&candidate), candidate.unit == page);
        }
    }

    #[test]
    fn stable_handle_never_touches_a_replacement_admission() {
        let lru = Lru::new();
        let old = lru.insert(whole(1), 10);
        lru.remove(&whole(1));
        lru.insert(whole(1), 10);
        lru.insert(whole(2), 10);
        old.touch();
        assert_eq!(lru.evict_to_fit(10), vec![whole(1)]);
    }

    #[test]
    fn handle_hits_do_not_need_the_policy_lock() {
        let lru = Lru::new();
        let handle = lru.insert(whole(1), 10);
        lru.insert(whole(2), 10);
        let guard = lru.inner.lock().unwrap();
        // This would deadlock if a token lookup took the policy lock.
        handle.touch();
        drop(guard);
        assert_eq!(lru.evict_to_fit(10), vec![whole(2)]);
    }

    #[test]
    fn removal_churn_reuses_clock_slots_without_leaking_policy_membership() {
        let lru = Lru::new();
        for i in 0..4096 {
            lru.insert(whole(i % 8), 10);
            lru.insert(whole(i % 8), 20);
            if i % 3 == 0 {
                lru.remove(&whole(i % 8));
            }
        }
        assert!(lru.block_scan_ceiling() <= 8);
        lru.evict_to_fit(0);
        assert!(lru.is_empty());
        for i in 0..8 {
            assert!(lru.index().policy_get(&whole(i)).is_none());
        }
    }

    #[test]
    fn sparse_clock_spends_visit_budget_on_occupied_slots_and_wraps() {
        let lru = Lru::new();
        let first = whole(63);
        let paged_slot = 3074;
        let low = CacheUnit::Page(blk(paged_slot), PageIndex(0));
        let high = CacheUnit::Page(blk(paged_slot), PageIndex(3));
        for n in 0..4096 {
            lru.insert(whole(n), 10);
        }
        lru.insert(low.clone(), 10);
        lru.insert(high.clone(), 10);
        for n in (0..4096).filter(|&n| n != 63) {
            lru.remove(&whole(n));
        }
        let ceiling = lru.block_scan_ceiling();
        assert_eq!(ceiling, 4096);
        let index = lru.index();
        let end = (ceiling, 0);
        let mut cursor = (0, 0);
        let mut credits = 4;
        let units: Vec<_> = (0..4)
            .filter_map(|_| index.policy_scan_step(&mut cursor, end, &mut credits))
            .map(|unit| unit.materialize())
            .collect();
        assert_eq!(units, [first.clone(), low.clone(), high.clone()]);
        assert_eq!(cursor, end);
        assert_eq!(credits, 1, "only the three live units consume visits");

        let next = || {
            let candidates = lru.candidates_to_fit_bounded(0, &HashSet::new(), 1, 1);
            assert_eq!(candidates.len(), 1);
            candidates.into_iter().next().unwrap().unit
        };
        for unit in [&first, &low, &high, &first] {
            assert_eq!(&next(), unit);
        }

        let reused = whole(4096);
        lru.insert(reused.clone(), 10);
        assert_eq!(lru.block_scan_ceiling(), ceiling);
        for unit in [&low, &high, &reused] {
            assert_eq!(&next(), unit);
        }
        let units: Vec<_> = lru
            .candidates_to_fit(0, &HashSet::new())
            .into_iter()
            .map(|candidate| candidate.unit)
            .collect();
        assert_eq!(units, [first, low.clone(), high.clone(), reused.clone()]);

        // A cursor saved between pages can outlive its entire block.
        lru.remove(&low);
        lru.remove(&high);
        let mut cursor = (paged_slot as usize, 3);
        let mut credits = 1;
        let unit = index
            .policy_scan_step(&mut cursor, end, &mut credits)
            .unwrap();
        assert_eq!(unit.materialize(), reused);
        assert_eq!(cursor, end);
        assert_eq!(credits, 0);
    }

    #[test]
    fn continuously_touched_entries_do_not_prevent_capacity_reclamation() {
        let lru = Lru::new();
        let handles: Vec<_> = (0..2048).map(|i| lru.insert(whole(i), 10)).collect();
        for i in 0..16 {
            assert!(lru.pin(&whole(i)));
        }
        let stop = AtomicBool::new(false);
        std::thread::scope(|scope| {
            scope.spawn(|| {
                while !stop.load(Ordering::Relaxed) {
                    for access in &handles {
                        access.touch();
                    }
                }
            });
            for access in &handles {
                access.touch();
            }
            let evicted = lru.evict_to_fit(160);
            stop.store(true, Ordering::Relaxed);
            assert_eq!(evicted.len(), 2032);
            assert_eq!(lru.total_bytes(), 160);
            for i in 0..16 {
                assert!(!evicted.contains(&whole(i)));
            }
        });
    }

    #[test]
    fn coldest_bytes_evicted_first() {
        let lru = Lru::new();
        lru.insert(whole(1), 100);
        lru.insert(whole(2), 100);
        lru.insert(whole(3), 100);
        assert_eq!(lru.total_bytes(), 300);

        // Touch 1 so 2 becomes the coldest.
        lru.touch(&whole(1));

        let evicted = lru.evict_to_fit(150);
        // Need to drop 150 bytes -> evict two coldest: 2 then 3.
        assert_eq!(evicted, vec![whole(2), whole(3)]);
        assert_eq!(lru.total_bytes(), 100);
        assert_eq!(lru.len(), 1);
    }

    #[test]
    fn pinned_units_are_not_evicted() {
        let lru = Lru::new();
        lru.insert(whole(1), 100);
        lru.insert(whole(2), 100);
        // Pin the coldest unit (1) — it must survive even under pressure.
        assert!(lru.pin(&whole(1)));

        let evicted = lru.evict_to_fit(0);
        assert_eq!(evicted, vec![whole(2)]);
        assert_eq!(lru.total_bytes(), 100); // pinned unit remains
        assert!(lru.len() == 1);

        // After unpinning, it can be evicted.
        lru.unpin(&whole(1));
        let evicted = lru.evict_to_fit(0);
        assert_eq!(evicted, vec![whole(1)]);
        assert!(lru.is_empty());
    }

    #[test]
    fn accounting_consistent_across_ops() {
        let lru = Lru::new();
        lru.insert(whole(1), 100);
        lru.insert(whole(1), 250); // update same unit
        assert_eq!(lru.total_bytes(), 250);
        lru.insert(whole(1), 50); // shrink same unit
        assert_eq!(lru.total_bytes(), 50);
        assert_eq!(lru.len(), 1);

        assert_eq!(lru.remove(&whole(1)), Some(50));
        assert_eq!(lru.total_bytes(), 0);
        assert_eq!(lru.remove(&whole(1)), None);
    }

    #[cfg(debug_assertions)]
    #[test]
    #[should_panic(expected = "LRU byte accounting underflow")]
    fn accounting_underflow_is_detected_in_debug_builds() {
        Lru::subtract_bytes(&mut 0, 1);
    }

    #[cfg(not(debug_assertions))]
    #[test]
    fn accounting_underflow_saturates_in_release_builds() {
        let mut total = 0;
        Lru::subtract_bytes(&mut total, 1);
        assert_eq!(total, 0);
    }

    #[test]
    fn page_units_evict_independently() {
        let lru = Lru::new();
        let b = blk(9);
        lru.insert(CacheUnit::Page(b.clone(), PageIndex(0)), 64);
        lru.insert(CacheUnit::Page(b.clone(), PageIndex(1)), 64);
        lru.touch(&CacheUnit::Page(b.clone(), PageIndex(1)));

        let evicted = lru.evict_to_fit(64);
        assert_eq!(evicted, vec![CacheUnit::Page(b.clone(), PageIndex(0))]);
        assert_eq!(lru.total_bytes(), 64);
    }

    #[test]
    fn evict_superseded_reclaims_only_other_versions() {
        // Two versions of the same (object, offset), a different offset of the
        // same object, and a pinned old version.
        let obj = ObjectId::new(Backend::S3, "b", "same");
        let v1 = CacheUnit::Whole(BlockId::new(obj.clone(), 0, 256 << 20, Version::new("v1")));
        let v2 = CacheUnit::Whole(BlockId::new(obj.clone(), 0, 256 << 20, Version::new("v2")));
        let other_offset = CacheUnit::Whole(BlockId::new(
            obj.clone(),
            256 << 20,
            256 << 20,
            Version::new("v1"),
        ));
        let other_obj = whole(42);
        let lru = Lru::new();
        for (u, b) in [
            (&v1, 100),
            (&v2, 100),
            (&other_offset, 100),
            (&other_obj, 100),
        ] {
            lru.insert(u.clone(), b);
        }

        let CacheUnit::Whole(keep) = v2.clone() else {
            unreachable!()
        };
        let evicted = lru.evict_superseded(&keep);
        // Only v1 (same object+offset+block_size, different version) is reclaimed.
        assert_eq!(evicted, vec![v1.clone()]);
        assert_eq!(lru.total_bytes(), 300);
        assert!(lru.remove(&v2).is_some());
        assert!(lru.remove(&other_offset).is_some());
        assert!(lru.remove(&other_obj).is_some());
        assert!(lru.remove(&v1).is_none());
    }

    #[test]
    fn evict_superseded_skips_pinned_old_version() {
        let obj = ObjectId::new(Backend::S3, "b", "same");
        let v1 = CacheUnit::Whole(BlockId::new(obj.clone(), 0, 256 << 20, Version::new("v1")));
        let v2 = CacheUnit::Whole(BlockId::new(obj.clone(), 0, 256 << 20, Version::new("v2")));
        let lru = Lru::new();
        lru.insert(v1.clone(), 100);
        lru.insert(v2.clone(), 100);
        // An in-flight reader still serving the old bytes pins v1.
        assert!(lru.pin(&v1));

        let CacheUnit::Whole(keep) = v2.clone() else {
            unreachable!()
        };
        assert!(lru.evict_superseded(&keep).is_empty());
        assert_eq!(lru.total_bytes(), 200);
        lru.unpin(&v1);
        assert_eq!(lru.evict_superseded(&keep), vec![v1]);
        assert_eq!(lru.total_bytes(), 100);
    }

    #[test]
    fn superseded_pages_and_whole_blocks_preserve_pins_and_current_pages() {
        let lru = Lru::new();
        let old = blk(1);
        let mut keep = old.clone();
        keep.version = Version::new("v2");
        let mut older = old.clone();
        older.version = Version::new("v0");
        let old_page = CacheUnit::Page(old.clone(), PageIndex(0));
        let pinned_page = CacheUnit::Page(old.clone(), PageIndex(1));
        let old_whole = CacheUnit::Whole(old);
        let older_page = CacheUnit::Page(older, PageIndex(0));
        let current_page = CacheUnit::Page(keep.clone(), PageIndex(0));
        for unit in [
            &old_page,
            &pinned_page,
            &old_whole,
            &older_page,
            &current_page,
        ] {
            lru.insert(unit.clone(), 10);
        }
        assert!(lru.pin(&pinned_page));
        assert!(lru.pin(&pinned_page));
        // Updating a page must neither duplicate its index entry nor reset pins.
        lru.insert(pinned_page.clone(), 20);
        lru.unpin(&pinned_page);

        let victims: HashSet<_> = lru.evict_superseded(&keep).into_iter().collect();
        assert_eq!(victims, HashSet::from([old_page, old_whole, older_page]));
        assert_eq!(lru.total_bytes(), 30);
        assert_eq!(lru.len(), 2);
        assert!(lru.evict_superseded(&keep).is_empty());

        lru.unpin(&pinned_page);
        assert_eq!(lru.evict_superseded(&keep), vec![pinned_page]);
        assert_eq!(lru.total_bytes(), 10);
        assert_eq!(lru.remove(&current_page), Some(10));
        assert_eq!(lru.index().policy_versioned_count(&keep), 0);
    }

    #[test]
    fn superseded_lookup_respects_all_logical_block_fields() {
        let lru = Lru::new();
        let old = blk(1);
        let mut keep = old.clone();
        keep.version = Version::new("v2");
        let mut different_blocks = vec![old.clone(); 5];
        different_blocks[0].object.backend = Backend::Gcs;
        different_blocks[1].object.bucket = "other-bucket".into();
        different_blocks[2].object.object_path = "other-path".into();
        different_blocks[3].offset += u64::from(old.block_size);
        different_blocks[4].block_size /= 2;
        let unrelated: Vec<_> = different_blocks
            .into_iter()
            .map(|block| CacheUnit::Page(block, PageIndex(0)))
            .collect();
        let victim = CacheUnit::Page(old, PageIndex(0));
        lru.insert(victim.clone(), 10);
        for unit in &unrelated {
            lru.insert(unit.clone(), 10);
        }
        // `keep` need not already be tracked to reclaim its other versions.
        assert_eq!(lru.evict_superseded(&keep), vec![victim]);
        assert!(lru.evict_superseded(&keep).is_empty());
        assert_eq!(lru.total_bytes(), 50);
        for unit in unrelated {
            assert_eq!(lru.remove(&unit), Some(10));
        }
        assert_eq!(lru.index().policy_versioned_count(&keep), 0);
    }

    #[test]
    fn version_index_tracks_explicit_and_capacity_removal_and_reinsertion() {
        let lru = Lru::new();
        let old = blk(1);
        let mut keep = old.clone();
        keep.version = Version::new("v2");
        let page0 = CacheUnit::Page(old.clone(), PageIndex(0));
        let page1 = CacheUnit::Page(old, PageIndex(1));
        let current = CacheUnit::Whole(keep.clone());
        lru.insert(page0.clone(), 10);
        lru.insert(page1.clone(), 20);
        lru.insert(current.clone(), 30);

        assert_eq!(lru.remove(&page0), Some(10));
        assert_eq!(lru.remove(&page0), None);
        assert_eq!(lru.evict_to_fit(30), vec![page1.clone()]);
        assert!(lru.evict_superseded(&keep).is_empty());
        {
            let g = lru.inner.lock().unwrap();
            assert_eq!(g.index.policy_versioned_count(&keep), 1);
            assert_eq!(
                g.index
                    .policy_units(&keep)
                    .iter()
                    .map(|(kind, _)| *kind)
                    .collect::<Vec<_>>(),
                [UnitKind::Whole]
            );
        }
        // The same identities can be admitted again after either removal path.
        lru.insert(page0.clone(), 40);
        lru.insert(page1.clone(), 50);
        let victims: HashSet<_> = lru.evict_superseded(&keep).into_iter().collect();
        assert_eq!(victims, HashSet::from([page0, page1]));
        assert_eq!(lru.total_bytes(), 30);
        assert_eq!(lru.evict_to_fit(0), vec![current.clone()]);
        assert_eq!(lru.index().policy_versioned_count(&keep), 0);
        lru.insert(current.clone(), 60);
        assert!(lru.evict_superseded(&keep).is_empty());
        assert_eq!(lru.remove(&current), Some(60));
        assert_eq!(lru.total_bytes(), 0);
        assert_eq!(lru.index().policy_versioned_count(&keep), 0);
    }

    #[test]
    fn sparse_version_index_releases_capacity_after_page_eviction() {
        let lru = Lru::new();
        let page_bytes = 64 << 10;
        // Fill and drain each block while earlier blocks retain a pinned hot
        // page. The index must follow residency rather than each block's peak.
        for n in 0..8 {
            let block = blk(n);
            let hot = CacheUnit::Page(block.clone(), PageIndex(0));
            for page in 0..512 {
                lru.insert(CacheUnit::Page(block.clone(), PageIndex(page)), page_bytes);
            }
            assert!(lru.pin(&hot));
            assert_eq!(lru.evict_to_fit((n + 1) * page_bytes).len(), 511,);
        }
        assert_eq!(lru.len(), 8);
        assert_eq!(lru.total_bytes(), 8 * page_bytes);
        let g = lru.inner.lock().unwrap();
        for n in 0..8 {
            assert_eq!(g.index.policy_versioned_count(&blk(n)), 1);
            assert_eq!(
                g.index
                    .policy_units(&blk(n))
                    .iter()
                    .map(|(kind, _)| *kind)
                    .collect::<Vec<_>>(),
                [UnitKind::Page(PageIndex(0))]
            );
        }
    }

    #[test]
    fn sparse_version_index_preserves_pins_and_regrows_after_shrinking() {
        let lru = Lru::new();
        let old = blk(1);
        let mut keep = old.clone();
        keep.version = Version::new("v2");
        let hot = CacheUnit::Page(old.clone(), PageIndex(0));
        let current = CacheUnit::Whole(keep.clone());
        lru.insert(hot.clone(), 1);
        assert!(lru.pin(&hot));
        lru.insert(current.clone(), 1);

        for explicit in [true, false] {
            for page in 1..512 {
                lru.insert(CacheUnit::Page(old.clone(), PageIndex(page)), 1);
            }
            if explicit {
                for page in 1..512 {
                    assert_eq!(
                        lru.remove(&CacheUnit::Page(old.clone(), PageIndex(page))),
                        Some(1),
                    );
                }
            } else {
                assert_eq!(lru.evict_superseded(&keep).len(), 511);
            }
            assert_eq!(lru.len(), 2);
            assert_eq!(lru.total_bytes(), 2);
            assert!(lru.evict_superseded(&keep).is_empty());
            let g = lru.inner.lock().unwrap();
            assert_eq!(
                g.index
                    .policy_units(&old)
                    .iter()
                    .map(|(kind, _)| *kind)
                    .collect::<Vec<_>>(),
                [UnitKind::Page(PageIndex(0))]
            );
        }

        lru.unpin(&hot);
        assert_eq!(lru.evict_superseded(&keep), vec![hot]);
        assert_eq!(lru.remove(&current), Some(1));
        assert_eq!(lru.index().policy_versioned_count(&keep), 0);
    }

    #[test]
    fn filling_current_pages_does_not_reclaim_them() {
        let lru = Lru::new();
        let block = blk(1);
        for page in 0..4096 {
            lru.insert(CacheUnit::Page(block.clone(), PageIndex(page)), 64);
            assert!(lru.evict_superseded(&block).is_empty());
        }
        assert_eq!(lru.len(), 4096);
        assert_eq!(lru.total_bytes(), 4096 * 64);
    }
}
