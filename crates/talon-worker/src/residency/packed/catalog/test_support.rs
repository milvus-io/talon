use super::{Address, LiveCatalog, VISIBLE};
use crate::residency::lookup::REFERENCED;
use crate::residency::packed::key::SmallIdentity;
use std::sync::atomic::Ordering::Relaxed;

impl LiveCatalog {
    pub(crate) fn with_catalog_writer<T>(&self, work: impl FnOnce() -> T) -> T {
        let _catalog = self.catalog.write().unwrap();
        work()
    }

    pub(crate) fn activate_empty(&self) -> std::io::Result<()> {
        self.catalog.write().unwrap().activate()
    }

    pub(crate) fn applied_lsn(&self) -> u64 {
        self.catalog.read().unwrap().applied_lsn
    }

    pub(crate) fn segment_recovery_state(&self, id: u64) -> Option<(bool, usize)> {
        let catalog = self.catalog.read().unwrap();
        let segment = catalog.active_segment(id)?;
        Some((segment.sealed, segment.records.len()))
    }

    pub(crate) fn journaled_segment_ids(&self) -> Vec<u64> {
        self.catalog
            .read()
            .unwrap()
            .journal_segments(0..=u64::MAX)
            .map(|(&id, _)| id)
            .collect()
    }

    pub(crate) fn segment_slots(&self, id: u64) -> usize {
        self.catalog
            .read()
            .unwrap()
            .active_segment(id)
            .unwrap()
            .records
            .slots()
    }

    pub(crate) fn compact_recovery_slots(&self) -> usize {
        self.catalog.read().unwrap().compact_recovery_slots
    }

    pub(crate) fn compact_totals(&self, slot: usize) -> (u64, usize) {
        self.catalog.read().unwrap().compact_totals(slot)
    }

    pub(crate) fn recency_started(&self) -> u64 {
        self.catalog
            .read()
            .unwrap()
            .recency
            .as_ref()
            .unwrap()
            .started
    }

    pub(crate) fn seed_unreferenced_age(&self, key: &dyn SmallIdentity, age: u64) -> u64 {
        let catalog = self.catalog.read().unwrap();
        let slot = catalog.find(key, VISIBLE).unwrap();
        catalog.recency_at(slot).unwrap().1.store(age, Relaxed);
        catalog.lookup.take_reference(slot);
        catalog.revision.load(Relaxed)
    }

    pub(crate) fn is_referenced(&self, key: &dyn SmallIdentity) -> bool {
        let catalog = self.catalog.read().unwrap();
        let slot = catalog.find(key, VISIBLE).unwrap();
        catalog.lookup.flags(slot) & REFERENCED != 0
    }

    pub(crate) fn dirty_rows(&self) -> Vec<(u64, usize)> {
        let mut offsets = Vec::new();
        let done = self.catalog.read().unwrap().visit_dirty_recency(
            &mut Address::default(),
            (u64::MAX, u64::MAX),
            16,
            |id, row| {
                offsets.push((id, row));
                true
            },
        );
        assert!(done);
        offsets
    }

    pub(crate) fn first_journal_key(&self) -> crate::residency::packed::key::SmallKey {
        self.catalog
            .read()
            .unwrap()
            .journal_segments(0..=u64::MAX)
            .flat_map(|(_, segment)| segment.records.values())
            .next()
            .unwrap()
            .to_owned()
            .key
    }

    pub(crate) fn is_relocating(&self, source: u64) -> bool {
        self.catalog.read().unwrap().is_relocating(source)
    }
}
