use super::super::recency::IdleRecencyCursor;
use super::gc::{OwnershipLimit, OwnershipRetries, PublishedCursor, SmallStaleCursor};
use super::SmallAccess;
use super::{Address, LiveCatalog, SmallGcCandidate};
use crate::residency::block_key::ObjectRef;
use crate::residency::lock::read_for_unlink;
#[cfg(test)]
use crate::residency::lookup::VISIBLE;
use crate::residency::packed::key::SmallIdentity;
use crate::residency::unit::CacheUnit;
use std::io;
use std::sync::{
    atomic::Ordering::{Acquire, Relaxed},
    Arc,
};
use talon_core::BlockId;

impl LiveCatalog {
    #[cfg(test)]
    pub(crate) fn under_catalog_writer<T: Send>(&self, work: impl FnOnce() -> T + Send) -> T {
        std::thread::scope(|scope| {
            let (send, receive) = std::sync::mpsc::channel();
            let result = self.with_catalog_writer(|| {
                scope.spawn(move || send.send(work()).ok());
                receive.recv_timeout(std::time::Duration::from_secs(2))
            });
            result.expect("operation waited for catalog writer")
        })
    }

    #[cfg(test)]
    pub(crate) fn packed_access_time(&self, key: &dyn SmallIdentity, set: Option<u64>) -> u64 {
        let catalog = self.catalog.write().unwrap();
        let slot = catalog.find(key, VISIBLE).unwrap();
        let (recency, value) = catalog.recency_at(slot).unwrap();
        if let Some(timestamp) = set {
            value.store(timestamp, Relaxed);
        }
        recency.time(value.load(Relaxed))
    }

    #[cfg(test)]
    pub(crate) fn ownership_retry_count(&self) -> usize {
        let catalog = self.catalog.read().unwrap();
        catalog.ownership.as_ref().unwrap().retry_count()
    }

    #[cfg(test)]
    pub(crate) fn catalog_revision(&self) -> u64 {
        self.catalog.read().unwrap().revision.load(Relaxed)
    }

    #[cfg(test)]
    pub(crate) fn live_ticket_count(&self) -> usize {
        self.catalog.read().unwrap().tickets.len()
    }

    #[cfg(test)]
    pub(crate) fn assert_no_resident_policy_allocations(&self) {
        let catalog = self.catalog.read().unwrap();
        assert_eq!(catalog.policy.capacity(), 0);
        assert_eq!(catalog.access.capacity(), 0);
        assert_eq!(catalog.tickets.capacity(), 0);
    }

    pub(crate) fn init_ownership(&self) {
        self.catalog.write().unwrap().init_ownership();
    }

    pub(crate) fn ownership_limit(&self, event: bool) -> Option<OwnershipLimit> {
        let shared = &self.state;
        let epoch = shared.ownership.capture(event)?;
        Some(OwnershipLimit {
            epoch,
            last_segment: shared.last_publication.load(Acquire),
        })
    }

    // The collector takes ownership of old maps after leaving the membership
    // lock. Return them so their destruction also happens outside the catalog.
    pub(crate) fn take_superseded_retries(
        &self,
        limit: OwnershipLimit,
    ) -> Option<OwnershipRetries> {
        self.catalog.write().unwrap().take_superseded_retries(limit)
    }

    pub(crate) fn has_ownership_retries(&self, limit: OwnershipLimit) -> bool {
        self.catalog.read().unwrap().has_ownership_retries(limit)
    }

    pub(crate) fn ownership_retry_candidates(
        &self,
        cursor: &mut u64,
        limit: OwnershipLimit,
        budget: usize,
    ) -> (bool, Vec<SmallGcCandidate>) {
        self.catalog
            .read()
            .unwrap()
            .ownership_retry_candidates(cursor, limit, budget)
    }

    pub(crate) fn ownership_candidates(
        &self,
        cursor: &mut PublishedCursor,
        first_epoch: u64,
        limit: OwnershipLimit,
        budget: usize,
        owns: impl Fn(&BlockId) -> bool,
    ) -> (bool, Vec<SmallGcCandidate>) {
        self.catalog
            .read()
            .unwrap()
            .ownership_candidates(cursor, first_epoch, limit, budget, owns)
    }

    pub(crate) fn stale_candidates(
        &self,
        cursor: &mut SmallStaleCursor,
        now: u64,
        age: u64,
        scan: usize,
        deletes: usize,
        due: impl Fn(ObjectRef<'_>) -> bool,
    ) -> (bool, Vec<(SmallGcCandidate, u64)>) {
        let catalog = self.catalog.read().unwrap();
        if !catalog.has_recency() {
            return (true, Vec::new());
        }
        let mut candidates = Vec::new();
        let mut key = std::array::from_fn(|_| Vec::new());
        let done = cursor.visit(&catalog, scan, |slot, id, row| {
            let (recency, value) = catalog.recency_at(slot).unwrap();
            if now.saturating_sub(recency.time(value.load(Relaxed))) > age {
                let records = &catalog.segment(id).unwrap().records;
                if due(records.object(row, &mut key)) {
                    let (_, record) = records.get(row).unwrap();
                    candidates.push(catalog.gc_candidate(slot, record.key.view().cache_unit()));
                }
            }
            candidates.len() < deletes
        });
        drop(catalog);
        let candidates = candidates
            .into_iter()
            .filter_map(|candidate| {
                let revision = candidate.ticket.observe_idle(now, age)?;
                Some((candidate, revision))
            })
            .collect();
        (done, candidates)
    }
}

type RestoreRows<'a> = dyn FnMut(u64, &mut dyn Iterator<Item = (u32, u64)>) + 'a;

impl LiveCatalog {
    pub(crate) fn restore_recency<T>(
        &self,
        replay: impl FnOnce(&mut RestoreRows<'_>) -> io::Result<T>,
    ) -> io::Result<(T, usize, bool)> {
        let catalog = self.catalog.read().unwrap();
        let mut matched = 0;
        let mut repaired = false;
        let result = replay(&mut |id, entries| {
            let (count, repair) = catalog.restore_recency_rows(id, entries);
            matched += count;
            repaired |= repair;
        });
        match result {
            Ok(state) => Ok((
                state,
                matched,
                repaired || catalog.has_unrestored_ages(matched),
            )),
            Err(error) => {
                // No readers are published until startup replay is complete.
                catalog.reset_recency();
                Err(error)
            }
        }
    }

    pub(crate) fn recency_ceiling(&self) -> Address {
        self.catalog
            .read()
            .unwrap()
            .recency_ceiling()
            .unwrap_or_default()
    }

    pub(crate) fn sample_recency(
        &self,
        cursor: &mut Address,
        ceiling: Address,
        rows: usize,
        full: bool,
        emit: impl FnMut(u64, u64, u64),
    ) -> bool {
        self.catalog
            .read()
            .unwrap()
            .sample_recency(cursor, ceiling, rows, full, emit)
    }

    pub(crate) fn visit_relocation_ages(
        &self,
        source: u64,
        rows: &[(u64, u64)],
        emit: impl FnMut(u64, u64),
    ) {
        self.catalog
            .read()
            .unwrap()
            .visit_relocation_ages(source, rows, emit);
    }

    pub(crate) fn init_recency(&self) {
        let mut catalog = self.catalog.write().unwrap();
        catalog.init_recency();
    }

    pub(crate) fn has_recency(&self) -> bool {
        self.catalog.read().unwrap().has_recency()
    }

    pub(crate) fn recency_for_unlink(&self, nonblocking: bool) -> Option<bool> {
        let catalog = read_for_unlink(&self.catalog, nonblocking)?;
        Some(catalog.has_recency())
    }

    pub(crate) fn idle_recency_candidates(
        &self,
        cursor: &mut IdleRecencyCursor,
        now: u64,
        age: u64,
        scan: usize,
        deletes: usize,
    ) -> Vec<(CacheUnit, Arc<SmallAccess>)> {
        let catalog = self.catalog.read().unwrap();
        let Some(end) = cursor.end.or_else(|| catalog.recency_ceiling()) else {
            return Vec::new();
        };
        // Freeze the active segment's extent as well as its ID. Otherwise a
        // busy stream can keep the sweep from returning to older rows.
        cursor.end = Some(end);
        let mut candidates = Vec::new();
        let done = catalog.visit_recency(&mut cursor.next, end, scan, |slot, id, row| {
            let (recency, value) = catalog.recency_at(slot).unwrap();
            if now.saturating_sub(recency.time(value.load(Relaxed))) > age {
                let records = &catalog.segment(id).unwrap().records;
                let (offset, record) = records
                    .metadata(row)
                    .map(|record| (record.offset, record))
                    .unwrap();
                let ticket = catalog.compact_access(slot, (id, offset), record.stored_len());
                let ticket = ticket.small().unwrap();
                if ticket.policy_state().pins == 0 {
                    let (_, record) = records.get(row).unwrap();
                    candidates.push((record.key.view().cache_unit(), ticket.clone()));
                }
            }
            candidates.len() < deletes
        });
        if done {
            *cursor = IdleRecencyCursor::default();
        }
        candidates
    }
}
