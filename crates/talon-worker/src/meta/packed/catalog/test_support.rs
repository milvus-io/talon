#[cfg(test)]
use super::{Address, LiveCatalog, VISIBLE};
#[cfg(test)]
use crate::meta::lookup::REFERENCED;
#[cfg(test)]
use crate::meta::packed::key::SmallIdentity;
#[cfg(test)]
use std::sync::atomic::Ordering::Relaxed;

#[cfg(test)]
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

    pub(crate) fn first_journal_key(&self) -> crate::meta::packed::key::SmallKey {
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

#[cfg(feature = "fuzzing")]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct FuzzPackedLocation {
    pub segment: u64,
    pub offset: u64,
    pub len: u64,
    pub checksum: Option<u64>,
}

/// Cohesive stateful harness over `meta::packed` (`LiveCatalog`, `Directory`, `segments::Model`,
/// `Records` compact/wide row transitions, segment relocation, compact eviction, and reopen).
#[cfg(feature = "fuzzing")]
pub struct FuzzPackedCatalog {
    live: super::LiveCatalog,
    dir: std::sync::Arc<std::sync::RwLock<super::directory::Directory>>,
    files: std::collections::HashMap<u64, std::sync::Arc<super::super::SegmentFile>>,
    lsn: u64,
    compact: bool,
}

#[cfg(feature = "fuzzing")]
impl FuzzPackedCatalog {
    pub fn new(compact: bool) -> Self {
        let live = super::LiveCatalog::default();
        let dir = std::sync::Arc::new(std::sync::RwLock::new(live.directory(0)));
        if compact {
            live.enable_compact([0]);
        }
        Self {
            live,
            dir,
            files: std::collections::HashMap::new(),
            lsn: 0,
            compact,
        }
    }

    fn apply_next(&mut self, event: super::super::segments::Event) -> std::io::Result<()> {
        self.lsn += 1;
        self.live.apply_event(self.lsn, event)
    }

    fn segment_file(&mut self, segment: u64) -> std::sync::Arc<super::super::SegmentFile> {
        self.files
            .entry(segment)
            .or_insert_with(|| {
                std::sync::Arc::new(super::super::SegmentFile {
                    path: std::path::PathBuf::from(format!("fuzz-seg-{segment}.data")),
                    fd: tokio::sync::RwLock::default(),
                })
            })
            .clone()
    }

    pub fn insert_entry(
        &mut self,
        unit: &crate::meta::unit::CacheUnit,
        segment: u64,
        offset: u64,
        len: u64,
        checksum: Option<u64>,
        use_stage: bool,
    ) -> std::io::Result<Option<FuzzPackedLocation>> {
        let key = super::super::key::SmallKey::new(unit);
        self.apply_next(super::super::segments::Event::Insert {
            slot: 0,
            segment,
            offset,
            record: super::super::records::Record {
                key: key.clone(),
                len,
                checksum,
            },
        })?;
        let file = self.segment_file(segment);
        let loc = super::Location {
            file,
            segment,
            offset,
            len,
            checksum,
            access: None,
        };
        let mut dir = self.dir.write().unwrap();
        let old = if use_stage {
            let old = dir.stage(key.clone(), loc);
            let access = if self.compact {
                dir.compact_admit(&key, len + super::super::checksum_len(checksum), true)
                    .expect("staged key admits to compact policy")
            } else {
                super::AccessHandle::new(true)
            };
            dir.finish_publish(&key, access);
            old
        } else {
            let old = dir.insert(key.clone(), loc);
            if self.compact {
                let _ = dir.compact_admit(&key, len + super::super::checksum_len(checksum), true);
            }
            old
        };
        Ok(old.map(|l| FuzzPackedLocation {
            segment: l.segment,
            offset: l.offset,
            len: l.len,
            checksum: l.checksum,
        }))
    }

    pub fn lookup(&self, unit: &crate::meta::unit::CacheUnit) -> Option<FuzzPackedLocation> {
        let via_live = self.live.lookup(unit);
        let via_dir = self.dir.read().unwrap().get(unit);
        assert_eq!(
            via_live.is_some(),
            via_dir.is_some(),
            "LiveCatalog::lookup and Directory::get must agree on key presence"
        );
        if let (Some(a), Some(b)) = (&via_live, &via_dir) {
            assert_eq!(
                (a.segment, a.offset, a.len, a.checksum),
                (b.segment, b.offset, b.len, b.checksum),
                "LiveCatalog and Directory must agree on key location"
            );
        }
        via_live.map(|l| FuzzPackedLocation {
            segment: l.segment,
            offset: l.offset,
            len: l.len,
            checksum: l.checksum,
        })
    }

    pub fn touch(&self, unit: &crate::meta::unit::CacheUnit) -> bool {
        let Some(loc) = self.live.lookup(unit) else {
            return false;
        };
        loc.touch();
        true
    }

    pub fn remove_entry(
        &mut self,
        unit: &crate::meta::unit::CacheUnit,
    ) -> std::io::Result<Option<FuzzPackedLocation>> {
        let removed = {
            let mut dir = self.dir.write().unwrap();
            let removed = dir.remove(unit);
            if self.compact && removed.is_some() {
                let _ = dir.policy_remove(unit);
            }
            removed
        };
        if let Some(loc) = removed {
            self.apply_next(super::super::segments::Event::Delete {
                segment: loc.segment,
                offset: loc.offset,
            })?;
            return Ok(Some(FuzzPackedLocation {
                segment: loc.segment,
                offset: loc.offset,
                len: loc.len,
                checksum: loc.checksum,
            }));
        }
        Ok(None)
    }

    pub fn flush_segment(&mut self, segment: u64, durable_end: u64) -> std::io::Result<()> {
        self.apply_next(super::super::segments::Event::Flush {
            segment,
            durable_end,
        })
    }

    pub fn seal_segment(&mut self, segment: u64) -> std::io::Result<()> {
        self.apply_next(super::super::segments::Event::Seal { segment })
    }

    /// Relocate all surviving visible entries of `old_segment` into `new_segment` (or drop empty).
    pub fn relocate_segment(
        &mut self,
        old_segment: u64,
        new_segment: u64,
    ) -> std::io::Result<Vec<(crate::meta::unit::CacheUnit, FuzzPackedLocation)>> {
        let entries = self.dir.read().unwrap().segment_entries(old_segment);
        if entries.is_empty() {
            self.apply_next(super::super::segments::Event::Replace {
                old: old_segment,
                new: None,
            })?;
            self.dir
                .write()
                .unwrap()
                .replace_segment(old_segment, None, false);
            return Ok(Vec::new());
        }
        let mut copied = std::collections::HashMap::new();
        let mut relocated = Vec::new();
        let mut next_offset = 0u64;
        for (key, loc) in entries {
            let stored_len = loc.stored_len();
            self.apply_next(super::super::segments::Event::Insert {
                slot: 0,
                segment: new_segment,
                offset: next_offset,
                record: super::super::records::Record {
                    key: key.clone(),
                    len: loc.len,
                    checksum: loc.checksum,
                },
            })?;
            copied.insert(
                loc.offset,
                super::super::CopiedRecord {
                    new_offset: next_offset,
                    charge: stored_len,
                    stored_len,
                },
            );
            relocated.push((
                key.0.materialize(),
                FuzzPackedLocation {
                    segment: new_segment,
                    offset: next_offset,
                    len: loc.len,
                    checksum: loc.checksum,
                },
            ));
            next_offset += stored_len;
        }
        let new_file = self.segment_file(new_segment);
        self.apply_next(super::super::segments::Event::Replace {
            old: old_segment,
            new: Some(new_segment),
        })?;
        let replacement = super::super::SegmentReplacement {
            id: new_segment,
            file: &new_file,
            durable_end: next_offset,
            records: &copied,
        };
        self.dir
            .write()
            .unwrap()
            .replace_segment(old_segment, Some(replacement), false);
        Ok(relocated)
    }

    pub fn compact_evict(
        &mut self,
        bytes_budget: u64,
        limit: usize,
    ) -> std::io::Result<Vec<crate::meta::unit::CacheUnit>> {
        if !self.compact {
            return Ok(Vec::new());
        }
        let mut remaining_bytes = bytes_budget;
        let mut scans = self.dir.read().unwrap().compact_capacity().max(1) * 2;
        let mut victims = Vec::new();
        let excluded = std::collections::HashSet::new();
        let drained: Vec<_> = {
            let mut selected = std::collections::HashSet::new();
            let scan = super::SmallEvictionScan {
                bytes: &mut remaining_bytes,
                excluded: &excluded,
                selected: &mut selected,
                scans: &mut scans,
                limit,
                second_pass: true,
            };
            super::directory::Directory::compact_victims(&self.dir, scan, &mut victims).collect()
        };
        let mut evicted = Vec::new();
        for (unit, _bytes, _access, _rev) in drained {
            if self.remove_entry(&unit)?.is_some() {
                evicted.push(unit);
            }
        }
        Ok(evicted)
    }

    /// Simulate crash/restart: take a model snapshot, apply `Event::Recover` to unsealed
    /// segments with `durable_end > 0`, drop unflushed segments, and rebuild a fresh `LiveCatalog`
    /// + `Directory` through the real `begin_recovery` -> `restore_segment` -> `activate` pipeline.
    pub fn recover_and_rebuild(&mut self) -> std::io::Result<()> {
        let mut model = self.live.model_cut();
        let unsealed_with_durable: Vec<u64> = model
            .segments
            .iter()
            .filter(|(_, meta)| !meta.sealed && meta.durable_end > 0)
            .map(|(&id, _)| id)
            .collect();
        for seg in unsealed_with_durable {
            model.apply(super::super::segments::Event::Recover { segment: seg })?;
        }
        model.segments.retain(|_, meta| meta.durable_end > 0);

        let rebuilt = super::LiveCatalog::default();
        let mut lsn = 0u64;
        let mut restored_ids = Vec::new();
        for (&id, meta) in &model.segments {
            let mut inserted = 0usize;
            for row in 0..meta.records.slots() {
                if let Some((offset, record)) = meta.records.get(row) {
                    lsn += 1;
                    rebuilt.apply_event(
                        lsn,
                        super::super::segments::Event::Insert {
                            slot: meta.slot,
                            segment: id,
                            offset,
                            record,
                        },
                    )?;
                    inserted += 1;
                }
            }
            if inserted > 0 {
                lsn += 1;
                rebuilt.apply_event(lsn, super::super::segments::Event::Seal { segment: id })?;
                restored_ids.push(id);
            }
        }
        let mut files = std::collections::HashMap::new();
        {
            let mut recovery = rebuilt.begin_recovery();
            for id in restored_ids {
                let meta = &model.segments[&id];
                let file = std::sync::Arc::new(super::super::SegmentFile {
                    path: std::path::PathBuf::from(format!("fuzz-seg-{id}.data")),
                    fd: tokio::sync::RwLock::default(),
                });
                files.insert(id, file.clone());
                recovery.restore_segment(id, meta, file, self.compact)?;
            }
            recovery.activate(std::time::Instant::now(), self.compact)?;
        }
        if self.compact {
            rebuilt.enable_compact([0]);
        }
        let dir = std::sync::Arc::new(std::sync::RwLock::new(rebuilt.directory(0)));
        self.live = rebuilt;
        self.dir = dir;
        self.files = files;
        self.lsn = lsn;
        Ok(())
    }

    pub fn live_len(&self) -> usize {
        let live_len = self.live.len();
        let dir_len = self.dir.read().unwrap().len();
        assert_eq!(live_len, dir_len, "LiveCatalog and Directory len mismatch");
        live_len
    }

    pub fn compact_totals(&self) -> (u64, usize) {
        self.dir.read().unwrap().compact_totals()
    }
}
