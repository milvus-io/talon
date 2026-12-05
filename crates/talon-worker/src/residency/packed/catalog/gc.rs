//! Garbage collection over the published compact catalog.
use super::super::key::SmallIdentity;
use super::super::recency::Recency;
use super::{Address, Catalog, SmallAccess, SmallGcCandidate};
use crate::residency::lookup::{POLICY, VISIBLE};
use crate::residency::unit::CacheUnit;
use std::collections::{BTreeMap, HashMap};
use std::sync::{
    atomic::{
        AtomicU64,
        Ordering::{AcqRel, Acquire, Relaxed, Release},
    },
    Arc,
};
use talon_core::BlockId;

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(crate) struct OwnershipLimit {
    pub epoch: u64,
    pub(super) last_segment: u64,
}

#[derive(Clone, Copy, Default)]
pub(crate) struct PublishedCursor {
    segment: u64,
    physical: u64,
    offset: u64,
}

impl PublishedCursor {
    fn enter_segment(&mut self, segment: u64, physical: u64) -> bool {
        if self.segment == segment && self.physical == physical {
            return false;
        }
        // Compaction keeps the logical position but replaces the row offsets.
        *self = Self {
            segment,
            physical,
            offset: 0,
        };
        true
    }
}

#[derive(Clone, Copy, Default)]
pub(crate) struct SmallStaleCursor {
    next: PublishedCursor,
    end: Option<PublishedCursor>,
}

const DIRTY: u64 = 1 << 63;

#[derive(Default)]
pub(super) struct OwnershipEpoch(AtomicU64);

impl OwnershipEpoch {
    fn current(&self) -> u64 {
        self.0.load(Acquire) & !DIRTY
    }

    pub(super) fn admit(&self) -> u64 {
        self.0.fetch_or(DIRTY, AcqRel) & !DIRTY
    }

    pub(super) fn capture(&self, event: bool) -> Option<u64> {
        // Tagging an admission and marking it dirty are one operation. An
        // admission consumed here has already published its segment position.
        let previous = self
            .0
            .fetch_update(AcqRel, Acquire, |state| {
                (state != 0 && (event || state & DIRTY != 0)).then(|| {
                    let epoch = (state & !DIRTY) + 1;
                    assert!(epoch < DIRTY, "small admission epoch exhausted");
                    epoch
                })
            })
            .ok()?;
        Some((previous & !DIRTY) + 1)
    }
}

#[derive(Default)]
pub(super) struct Ownership {
    segments: HashMap<u64, SegmentAdmission>,
    retries: OwnershipRetries,
}

#[derive(Default)]
struct SegmentAdmission {
    epoch: u64,
    cutoff: Option<u64>,
}

#[derive(Default)]
pub(crate) struct OwnershipRetries {
    epoch: u64,
    addresses: BTreeMap<u64, Address>,
    // The reverse index follows observed admissions through relocation without
    // retaining keys or tickets.
    ids: HashMap<Address, u64>,
    next: u64,
}

impl OwnershipRetries {
    fn register(&mut self, address: Address) -> u64 {
        *self.ids.entry(address).or_insert_with(|| {
            let id = self.next;
            self.next = id.checked_add(1).expect("small retry ID exhausted");
            self.addresses.insert(id, address);
            id
        })
    }

    fn remove(&mut self, address: Address) {
        if let Some(id) = self.ids.remove(&address) {
            self.addresses.remove(&id);
            if self.ids.capacity() > 64 && self.ids.len() < self.ids.capacity() / 4 {
                self.ids.shrink_to_fit();
            }
        }
    }

    fn relocate(&mut self, old: Address, new: Address) {
        if let Some(id) = self.ids.remove(&old) {
            if let Some(replaced) = self.ids.insert(new, id) {
                self.addresses.remove(&replaced);
            }
            self.addresses.insert(id, new);
        }
    }

    fn contains(&self, id: u64, address: Address) -> bool {
        self.addresses.get(&id) == Some(&address)
    }

    fn is_empty(&self) -> bool {
        self.addresses.is_empty()
    }

    #[cfg(test)]
    fn len(&self) -> usize {
        self.addresses.len()
    }

    fn iter_from(&self, id: u64) -> impl Iterator<Item = (u64, Address)> + '_ {
        self.addresses
            .range(id..)
            .map(|(&id, &address)| (id, address))
    }
}

impl Ownership {
    #[cfg(test)]
    pub(super) fn retry_count(&self) -> usize {
        self.retries.len()
    }

    pub fn admit(&mut self, address: Address, epoch: u64, cutoff: Option<u64>) {
        let segment = self.segments.entry(address.0).or_default();
        if segment.epoch != epoch {
            *segment = SegmentAdmission { epoch, cutoff };
        }
        self.remove(address);
    }

    pub fn remove(&mut self, address: Address) {
        self.retries.remove(address);
    }

    pub fn relocate_retry(&mut self, old: Address, new: Address) {
        self.retries.relocate(old, new);
    }

    pub fn relocate_segment(&mut self, old: u64, new: u64) {
        if let Some(mut segment) = self.segments.remove(&old) {
            segment.cutoff = None;
            self.segments.insert(new, segment);
        }
    }

    pub fn remove_segment(&mut self, segment: u64) {
        self.segments.remove(&segment);
    }
}

impl Catalog {
    pub(super) fn init_ownership(&mut self) {
        self.ownership = Some(Ownership::default());
        // Recovered segments can need a supplement even without an event.
        let dirty = if self.shared.live_count.load(Relaxed) != 0 {
            DIRTY
        } else {
            0
        };
        self.shared.ownership.0.store(1 | dirty, Release);
    }

    pub(super) fn take_superseded_retries(
        &mut self,
        limit: OwnershipLimit,
    ) -> Option<OwnershipRetries> {
        let retries = &mut self.ownership.as_mut()?.retries;
        if self.shared.ownership.current() != limit.epoch || retries.epoch == limit.epoch {
            return None;
        }
        let old = std::mem::take(retries);
        retries.epoch = limit.epoch;
        Some(old)
    }

    pub(super) fn has_ownership_retries(&self, limit: OwnershipLimit) -> bool {
        let retries = &self.ownership.as_ref().unwrap().retries;
        self.shared.ownership.current() == limit.epoch
            && retries.epoch == limit.epoch
            && !retries.is_empty()
    }

    pub(super) fn ownership_retry_candidates(
        &self,
        cursor: &mut u64,
        limit: OwnershipLimit,
        budget: usize,
    ) -> (bool, Vec<SmallGcCandidate>) {
        let retries = &self.ownership.as_ref().unwrap().retries;
        if self.shared.ownership.current() != limit.epoch || retries.epoch != limit.epoch {
            return (true, Vec::new());
        }
        let mut candidates = Vec::new();
        let mut retries = retries.iter_from(*cursor);
        for (id, address) in retries.by_ref().take(budget) {
            *cursor = id + 1;
            if let Some(mut candidate) = self.ownership_candidate_at(address) {
                candidate.retry_id = Some(id);
                candidates.push(candidate);
            }
        }
        (retries.next().is_none(), candidates)
    }

    pub(super) fn ownership_candidates(
        &self,
        cursor: &mut PublishedCursor,
        first_epoch: u64,
        limit: OwnershipLimit,
        mut budget: usize,
        owns: impl Fn(&BlockId) -> bool,
    ) -> (bool, Vec<SmallGcCandidate>) {
        let mut candidates = Vec::new();
        let ownership = self.ownership.as_ref().expect("small ownership tracking");
        if cursor.segment > limit.last_segment || self.shared.ownership.current() != limit.epoch {
            return (true, candidates);
        }
        for (logical, physical) in self.published_segments(cursor.segment..=limit.last_segment) {
            if budget == 0 {
                return (false, candidates);
            }
            if cursor.enter_segment(logical, physical) {
                budget -= 1;
            }
            let default = SegmentAdmission::default();
            let admission = ownership.segments.get(&physical).unwrap_or(&default);
            if admission.epoch >= first_epoch {
                let records = &self.segment(physical).unwrap().records;
                let end = admission
                    .cutoff
                    .filter(|_| admission.epoch == limit.epoch)
                    .unwrap_or(u64::MAX)
                    .max(cursor.offset);
                let mut rows = (records.position(cursor.offset)..records.position(end))
                    .map(|row| records.offset_at(row))
                    .peekable();
                let mut retired = self
                    .retired_offsets(physical, cursor.offset, end)
                    .peekable();
                while let Some(offset) =
                    rows.peek().into_iter().chain(retired.peek()).min().copied()
                {
                    if budget == 0 {
                        return (false, candidates);
                    }
                    budget -= 1;
                    cursor.offset = offset + 1;
                    if rows.peek() == Some(&offset) {
                        rows.next();
                    }
                    if retired.peek() == Some(&offset) {
                        retired.next();
                    }
                    if let Some(candidate) = self
                        .ownership_candidate_at_if((physical, offset), |unit| !owns(unit.block()))
                    {
                        candidates.push(candidate);
                    }
                }
            }
            cursor.segment = logical + 1;
        }
        (true, candidates)
    }

    pub(super) fn observe_ownership(
        &mut self,
        ticket: &Arc<SmallAccess>,
        unit: &CacheUnit,
        retry_id: &mut Option<u64>,
        epoch: u64,
    ) -> Option<u64> {
        let retries = &self.ownership.as_ref()?.retries;
        if self.shared.ownership.current() != epoch || retries.epoch != epoch {
            return None;
        }
        let address = ticket.address();
        let slot = ticket.visible_gc_slot(self);
        if let Some(id) = *retry_id {
            if !retries.contains(id, address) {
                return None;
            }
        } else {
            let retained = || {
                self.retired
                    .get(unit as &dyn SmallIdentity)
                    .filter(|entry| entry.live)
                    .and_then(|entry| entry.policy.as_ref()?.access.small())
                    .is_some_and(|current| Arc::ptr_eq(current, ticket))
            };
            if slot.is_none() && !retained() {
                return None;
            }
            // Register under the same lock as the first observation. Re-admission
            // can revoke the work even while this attempt waits for delete credit.
            let retries = &mut self.ownership.as_mut().unwrap().retries;
            *retry_id = Some(retries.register(address));
        }
        ticket.watch_gc(self, slot?)
    }

    pub(super) fn gc_candidate(&self, slot: usize, unit: CacheUnit) -> SmallGcCandidate {
        let (address, record) = self.metadata(self.lookup.handle(slot)).unwrap();
        let access = self.compact_access(slot, address, record.stored_len());
        SmallGcCandidate {
            unit,
            ticket: access.small().unwrap().clone(),
            retry_id: None,
        }
    }
    fn ownership_candidate_at(&self, address: Address) -> Option<SmallGcCandidate> {
        self.ownership_candidate_at_if(address, |_| true)
    }

    fn ownership_candidate_at_if(
        &self,
        address: Address,
        eligible: impl FnOnce(&CacheUnit) -> bool,
    ) -> Option<SmallGcCandidate> {
        if let Some(key) = self.retired_key_at(address) {
            let unit = key.view().cache_unit();
            if !eligible(&unit) {
                return None;
            }
            let ticket = self
                .retired
                .get(key)?
                .policy
                .as_ref()?
                .access
                .small()?
                .clone();
            return Some(SmallGcCandidate {
                unit,
                ticket,
                retry_id: None,
            });
        }
        let slot = self.at(address)?;
        if self.lookup.flags(slot) & (VISIBLE | POLICY) != VISIBLE | POLICY {
            return None;
        }
        let (_, record) = self.record(self.lookup.handle(slot))?;
        let unit = record.key.view().cache_unit();
        eligible(&unit).then(|| self.gc_candidate(slot, unit))
    }
}

impl SmallAccess {
    fn visible_gc_slot(&self, catalog: &Catalog) -> Option<usize> {
        self.slot(catalog)
            .filter(|&slot| catalog.lookup.flags(slot) & VISIBLE != 0)
    }

    pub(super) fn observe_idle(&self, now: u64, age: u64) -> Option<u64> {
        let catalog = self.catalog.upgrade()?;
        let catalog = catalog.write().unwrap();
        let slot = self.visible_gc_slot(&catalog)?;
        let (recency, value) = catalog.recency_at(slot)?;
        if now.saturating_sub(recency.time(value.load(Relaxed))) <= age {
            return None;
        }
        self.watch_gc(&catalog, slot)
    }

    /// Arm the watch under the catalog lock. Consecutive observations share
    /// the same revision until a hit or a re-admission clears the watch.
    fn watch_gc(&self, catalog: &Catalog, slot: usize) -> Option<u64> {
        if self.policy_state().pins != 0 {
            return None;
        }
        let (_, value) = catalog.recency_at(slot)?;
        if Recency::watch_gc(value) || self.gc_revision.load(Relaxed) == 0 {
            self.gc_revision.store(catalog.next_revision(), Relaxed);
        }
        Some(self.gc_revision.load(Relaxed))
    }

    pub(crate) fn gc_is_current(&self, revision: u64) -> bool {
        self.gc_is_current_for_unlink(revision, false)
    }
}

impl SmallStaleCursor {
    pub(super) fn visit(
        &mut self,
        catalog: &Catalog,
        mut budget: usize,
        mut visit: impl FnMut(usize, u64, usize) -> bool,
    ) -> bool {
        let Some(end) = self.end.or_else(|| {
            let (segment, physical) = catalog.last_published_segment()?;
            let offset = catalog.segment(physical)?.bytes;
            Some(PublishedCursor {
                segment,
                physical,
                offset,
            })
        }) else {
            return true;
        };
        self.end = Some(end);
        if self.next.segment > end.segment {
            return true;
        }
        for (segment, physical) in catalog.published_segments(self.next.segment..=end.segment) {
            if budget == 0 {
                return false;
            }
            self.next.enter_segment(segment, physical);
            let records = &catalog.segment(physical).unwrap().records;
            let start = records.position(self.next.offset);
            // A replacement is sealed and kept the logical position of its
            // source. The fixed idle cutoff excludes fresh, late appends.
            let stop = if segment == end.segment && physical == end.physical {
                records.position(end.offset)
            } else {
                records.slots()
            };
            for row in start..stop {
                if budget == 0 {
                    return false;
                }
                budget -= 1;
                self.next.offset = records.offset_at(row) + 1;
                if let Some(slot) = catalog.visible_policy_slot(physical, row) {
                    if !visit(slot, physical, row) {
                        return false;
                    }
                }
            }
            budget -= usize::from(start >= stop);
            self.next.segment = segment + 1;
        }
        true
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn ownership_retry_id_tracks_relocation_and_removal() {
        let mut retries = OwnershipRetries::default();
        let old = (1, 0);
        let other = (1, 8);
        let new = (2, 0);
        let id = retries.register(old);
        let other_id = retries.register(other);

        retries.relocate(old, new);
        assert!(!retries.contains(id, old));
        assert_eq!(retries.register(new), id);
        retries.remove(old);
        assert!(retries.iter_from(id).eq([(id, new), (other_id, other)]));

        retries.remove(new);
        assert!(retries.iter_from(id).eq([(other_id, other)]));
        assert!(retries.register(new) > other_id);
    }

    #[test]
    fn ownership_retry_relocation_replaces_destination_in_both_indexes() {
        let mut retries = OwnershipRetries::default();
        let old = (1, 8);
        let new = (2, 0);
        let id = retries.register(old);
        let replaced = retries.register(new);

        retries.relocate(old, new);
        assert!(!retries.contains(replaced, new));
        assert_eq!(retries.register(new), id);
        assert!(retries.iter_from(0).eq([(id, new)]));

        retries.remove(new);
        assert!(retries.is_empty());
    }
}
