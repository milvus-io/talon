use super::super::policy::SmallAccess;
use super::super::{lookup::VISIBLE, Location, StagedSegment};
use super::{Address, Catalog, LiveCatalog};
use crate::eviction::{AccessHandle, CacheUnit, PolicyEntry, PolicyState, SmallEvictionScan};
use crate::small_store::key::{SmallIdentity, SmallKey};
use std::sync::{Arc, RwLock};

pub(crate) struct Directory {
    catalog: Arc<RwLock<Catalog>>,
    slot: usize,
    staged: Option<(Address, u64)>,
    clock: usize,
    #[cfg(test)]
    before_relocation_publish: Option<Box<dyn FnOnce() + Send + Sync>>,
}

impl LiveCatalog {
    pub(in crate::small_store) fn directory(&self, slot: usize) -> Directory {
        Directory {
            catalog: self.catalog.clone(),
            slot,
            staged: None,
            clock: 0,
            #[cfg(test)]
            before_relocation_publish: None,
        }
    }
}

impl Directory {
    #[cfg(test)]
    pub(crate) fn enable_compact(&mut self) {
        self.catalog.write().unwrap().enable_compact([self.slot]);
    }

    pub(crate) fn compact_totals(&self) -> (u64, usize) {
        self.catalog.read().unwrap().compact_totals(self.slot)
    }

    pub(crate) fn compact_capacity(&self) -> usize {
        self.catalog.read().unwrap().compact_capacity(self.slot)
    }

    pub(crate) fn compact_admit(
        &mut self,
        id: &dyn SmallIdentity,
        bytes: u64,
        clock: bool,
    ) -> Option<AccessHandle> {
        let mut catalog = self.catalog.write().unwrap();
        let slot = catalog
            .pending(self.staged.map(|staged| staged.0), id)
            .or_else(|| catalog.find_in_stream(self.slot, id, VISIBLE))?;
        Some(catalog.admit_compact(self.slot, slot, bytes, clock))
    }

    pub(crate) fn has_recency(&self) -> bool {
        self.catalog.read().unwrap().has_recency()
    }

    /// Collects one scan slice, releasing both write locks before yielding victims.
    pub(crate) fn compact_victims<'batch>(
        directory: &RwLock<Self>,
        scan: SmallEvictionScan<'_>,
        victims: &'batch mut Vec<(CacheUnit, u64, Arc<SmallAccess>, u64)>,
    ) -> std::vec::Drain<'batch, (CacheUnit, u64, Arc<SmallAccess>, u64)> {
        debug_assert!(victims.is_empty());
        victims.reserve_exact(scan.limit.min(*scan.scans));
        {
            let mut directory = directory.write().unwrap();
            let Directory {
                catalog,
                slot,
                clock,
                ..
            } = &mut *directory;
            catalog
                .write()
                .unwrap()
                .collect_compact_victims(*slot, clock, scan, victims);
        }
        victims.drain(..)
    }
    pub(in crate::small_store) fn segment_entries(
        &self,
        segment: u64,
    ) -> Vec<(SmallKey, Location)> {
        self.catalog.read().unwrap().segment_entries(segment)
    }

    pub fn len(&self) -> usize {
        self.catalog.read().unwrap().stream_len(self.slot)
    }

    pub fn identity(&self, id: &dyn SmallIdentity) -> Option<SmallKey> {
        self.catalog.read().unwrap().stream_identity(
            self.slot,
            self.staged.map(|staged| staged.0),
            id,
        )
    }
    pub fn get(&self, id: &dyn SmallIdentity) -> Option<Location> {
        self.catalog.read().unwrap().stream_location(self.slot, id)
    }
    pub(in crate::small_store) fn get_for_unlink(
        &self,
        id: &dyn SmallIdentity,
        nonblocking: bool,
    ) -> Option<Option<Location>> {
        let catalog = super::super::read_for_unlink(&self.catalog, nonblocking)?;
        Some(catalog.stream_location(self.slot, id))
    }
    pub fn get_key_value(&self, id: &dyn SmallIdentity) -> Option<(SmallKey, Location)> {
        self.get(id).map(|location| (SmallKey::new(id), location))
    }
    pub fn contains_key(&self, id: &dyn SmallIdentity) -> bool {
        self.get(id).is_some()
    }
    pub fn iter(&self) -> std::vec::IntoIter<(SmallKey, Location)> {
        self.catalog.read().unwrap().stream_entries(self.slot)
    }
    #[cfg(test)]
    pub fn values(&self) -> impl Iterator<Item = Location> + '_ {
        self.iter().map(|(_, location)| location)
    }
    pub fn insert(&mut self, key: SmallKey, location: Location) -> Option<Location> {
        let mut catalog = self.catalog.write().unwrap();
        let address = (location.segment, location.offset);
        let stored_len = location.stored_len();
        let old = catalog.stage_row(self.slot, &key, location, true);
        #[cfg(test)]
        if let Some(pause) = self.before_relocation_publish.take() {
            pause();
        }
        self.staged = None;
        catalog.publish_staged(self.slot, &key, (address, stored_len), None, old.is_none());
        old
    }

    pub(in crate::small_store) fn replace_segment(
        &mut self,
        old: u64,
        replacement: Option<&StagedSegment>,
        access_persisted: bool,
    ) {
        self.catalog
            .write()
            .unwrap()
            .replace_segment(old, replacement, access_persisted);
    }

    pub fn stage(&mut self, key: SmallKey, location: Location) -> Option<Location> {
        let mut catalog = self.catalog.write().unwrap();
        let staged = ((location.segment, location.offset), location.stored_len());
        let old = catalog.stage_row(self.slot, &key, location, false);
        self.staged = Some(staged);
        old
    }

    pub(crate) fn publish_compact(&mut self, location: &Location) -> bool {
        self.catalog
            .write()
            .unwrap()
            .publish_compact(self.slot, location)
    }

    pub(crate) fn finish_publish(&mut self, id: &dyn SmallIdentity, access: AccessHandle) {
        let mut catalog = self.catalog.write().unwrap();
        let staged = self.staged.take().expect("staged small address");
        catalog.publish_staged(self.slot, id, staged, Some(access), true);
    }

    pub fn attach_access(&mut self, id: &dyn SmallIdentity, access: AccessHandle) {
        self.catalog.write().unwrap().attach_access(
            self.slot,
            self.staged.map(|staged| staged.0),
            id,
            access,
        );
    }

    pub fn remove(&mut self, id: &dyn SmallIdentity) -> Option<Location> {
        self.catalog.write().unwrap().remove_row(self.slot, id)
    }
    pub fn policy_get(&self, id: &dyn SmallIdentity) -> Option<PolicyEntry> {
        self.catalog.read().unwrap().policy_get(self.slot, id)
    }
    pub fn policy_insert(
        &mut self,
        id: &dyn SmallIdentity,
        policy: PolicyEntry,
    ) -> Option<AccessHandle> {
        self.catalog.write().unwrap().policy_insert(
            self.slot,
            self.staged.map(|staged| staged.0),
            id,
            policy,
        )
    }
    pub fn policy_update<T>(
        &mut self,
        id: &dyn SmallIdentity,
        update: impl FnOnce(&mut PolicyState) -> T,
    ) -> Option<T> {
        self.catalog
            .write()
            .unwrap()
            .policy_update(self.slot, id, update)
    }
    pub fn policy_remove(&mut self, id: &dyn SmallIdentity) -> Option<PolicyEntry> {
        self.catalog.write().unwrap().policy_remove(self.slot, id)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::eviction::SharedUnit;
    use crate::small_store::journal;
    use crate::{BlockIndex, Lru};
    use std::collections::HashMap;
    use std::sync::mpsc;
    use std::time::Duration;
    use talon_core::{Backend, BlockId, ObjectId, Version};

    fn live_catalog(directory: &Directory) -> LiveCatalog {
        LiveCatalog {
            catalog: directory.catalog.clone(),
            state: directory.catalog.read().unwrap().shared.clone(),
        }
    }

    fn fixture(count: u64) -> (Directory, impl Fn(u64) -> BlockId) {
        let mut directory = LiveCatalog::default().directory(0);
        let key = |n: u64| {
            BlockId::new(
                ObjectId::new(Backend::S3, "b", n.to_string()),
                0,
                1024,
                Version::new("v"),
            )
        };
        let file = Arc::new(super::super::SegmentFile {
            path: "unused".into(),
            fd: tokio::sync::Mutex::default(),
        });
        for n in 0..count {
            directory.insert(
                SmallKey::new(&key(n)),
                Location {
                    file: file.clone(),
                    segment: 1,
                    offset: n,
                    len: 1,
                    checksum: Some(0),
                    access: None,
                },
            );
        }
        directory.enable_compact();
        (directory, key)
    }

    #[test]
    fn lookups_touches_and_token_reclamation_share_the_catalog_read_lock() {
        use std::sync::mpsc;
        use std::time::Duration;

        let (directory, key) = fixture(2);
        let model = live_catalog(&directory);
        let held = model.catalog.read().unwrap();
        let worker_model = model.clone();
        let (done, completed) = mpsc::channel();
        let worker = std::thread::spawn(move || {
            let location = worker_model.lookup(&key(0)).unwrap();
            location.touch();
            assert!(location
                .access
                .as_ref()
                .unwrap()
                .small()
                .unwrap()
                .referenced());
            assert!(directory
                .policy_get(&key(0))
                .unwrap()
                .access
                .small()
                .is_some());
            let other = directory.get(&key(1)).unwrap();
            other.touch();
            assert!(worker_model.lookup(&key(2)).is_none());
            drop(location);
            drop(other);
            assert_eq!(directory.catalog.read().unwrap().tickets.len(), 0);
            done.send(()).unwrap();
        });
        let result = completed.recv_timeout(Duration::from_secs(5));
        drop(held);
        worker.join().unwrap();
        result.expect("reads and access updates must not require the catalog write lock");
    }

    #[test]
    fn concurrent_same_key_readers_share_one_token_and_preserve_references() {
        use std::sync::{mpsc, Barrier};
        use std::time::Duration;

        let (directory, key) = fixture(1);
        let model = live_catalog(&directory);
        let held = model.catalog.read().unwrap();
        let start = Arc::new(Barrier::new(17));
        let (send, receive) = mpsc::channel();
        let workers: Vec<_> = (0..16)
            .map(|_| {
                let model = model.clone();
                let id = key(0);
                let start = start.clone();
                let send = send.clone();
                std::thread::spawn(move || {
                    start.wait();
                    let access = model.lookup(&id).unwrap().access.unwrap();
                    for _ in 0..128 {
                        access.touch();
                    }
                    send.send(access).unwrap();
                })
            })
            .collect();
        start.wait();
        let mut tokens = Vec::new();
        for _ in 0..16 {
            match receive.recv_timeout(Duration::from_secs(5)) {
                Ok(token) => tokens.push(token),
                Err(_) => break,
            }
        }
        drop(held);
        for worker in workers {
            worker.join().unwrap();
        }
        assert_eq!(tokens.len(), 16);
        let first = tokens[0].small().unwrap();
        for token in &tokens {
            assert!(Arc::ptr_eq(first, token.small().unwrap()));
        }
        assert!(first.referenced());
        let revision = first.snapshot();
        assert!(first.is_current(revision));
        tokens[15].touch();
        assert!(!first.is_current(revision));
        drop(tokens);
        assert_eq!(model.catalog.read().unwrap().tickets.len(), 0);
    }

    #[test]
    fn concurrent_token_churn_preserves_other_live_tokens() {
        let (directory, key) = fixture(1025);
        let held = directory.get(&key(0)).unwrap().access.unwrap();
        let model = live_catalog(&directory);
        let keys: Vec<_> = (1..1025).map(key).collect();
        std::thread::scope(|scope| {
            for batch in keys.chunks(64) {
                let model = &model;
                let held = &held;
                scope.spawn(move || {
                    for _ in 0..16 {
                        let tokens: Vec<_> = batch
                            .iter()
                            .map(|id| model.lookup(id).unwrap().access.unwrap())
                            .collect();
                        for (id, token) in batch.iter().zip(&tokens) {
                            let again = model.lookup(id).unwrap().access.unwrap();
                            assert!(Arc::ptr_eq(token.small().unwrap(), again.small().unwrap()));
                            token.touch();
                        }
                        held.touch();
                    }
                });
            }
        });
        assert!(held.small().unwrap().referenced());
        assert_eq!(model.catalog.read().unwrap().tickets.len(), 1);
        drop(held);
        assert_eq!(model.catalog.read().unwrap().tickets.len(), 0);
    }

    #[test]
    fn last_reader_releases_its_token_while_the_catalog_is_write_locked() {
        let (directory, key) = fixture(1);
        let access = directory.get(&key(0)).unwrap().access.unwrap();
        let catalog = directory.catalog.write().unwrap();
        assert_eq!(catalog.tickets.len(), 1);
        drop(access);
        assert_eq!(catalog.tickets.len(), 0);
        assert_eq!(catalog.tickets.capacity(), 0);
    }

    #[test]
    fn compact_tickets_release_after_bulk_reads_and_repeated_hits() {
        let (directory, key) = fixture(1025);
        let tokens: Vec<_> = (0..1025).map(|n| directory.get(&key(n)).unwrap()).collect();
        drop(tokens);
        for _ in 0..512 {
            directory.get(&key(0)).unwrap().access.unwrap().touch();
        }
        let catalog = directory.catalog.read().unwrap();
        assert_eq!(catalog.tickets.len(), 0);
        assert_eq!(catalog.tickets.capacity(), 0);
        assert!(catalog.policy.is_empty());
        assert!(catalog.access.is_empty());
        assert_eq!(std::mem::size_of::<AccessHandle>(), 32);
    }

    #[test]
    fn compact_reference_pin_revision_and_relocation_survive_ticket_lifetimes() {
        let (mut directory, key) = fixture(1);
        let id = key(0);
        directory.get(&id).unwrap().access.unwrap().touch();
        let access = directory.get(&id).unwrap().access.unwrap();
        assert!(access.small().unwrap().referenced());
        let first = access.small().unwrap().snapshot();
        assert!(access.small().unwrap().is_current(first));
        access.touch();
        assert!(!access.small().unwrap().is_current(first));
        let second = access.small().unwrap().snapshot();
        assert!(!access.small().unwrap().is_current(first));
        assert!(access.small().unwrap().is_current(second));
        directory
            .policy_update(&id, |state| state.pins += 2)
            .unwrap();
        drop(access);
        assert_eq!(directory.policy_get(&id).unwrap().pins, 2);
        let old = directory.get(&id).unwrap();
        let access = old.access.clone().unwrap();
        access.touch();
        directory.insert(
            SmallKey::new(&id),
            Location {
                segment: 2,
                offset: 0,
                ..old
            },
        );
        assert!(access.small().unwrap().referenced());
        assert_eq!(directory.policy_get(&id).unwrap().pins, 2);
        directory
            .policy_update(&id, |state| state.pins -= 1)
            .unwrap();
        assert!(!access.small().unwrap().is_current(second));
        directory
            .policy_update(&id, |state| state.pins -= 1)
            .unwrap();
        assert!(directory.catalog.read().unwrap().pins.is_empty());
        directory.policy_remove(&id).unwrap();
        let new = directory.compact_admit(&id, 1, false).unwrap();
        access.touch();
        assert!(!new.small().unwrap().referenced());
        assert!(!access.small().unwrap().is_current(second));
    }

    #[test]
    fn compact_token_refreshes_after_rehash_and_record_compaction() {
        let (mut directory, key) = fixture(128);
        let token = directory.get(&key(127)).unwrap().access.unwrap();
        let file = directory.get(&key(0)).unwrap().file;
        for n in 128..512 {
            directory.insert(
                SmallKey::new(&key(n)),
                Location {
                    file: file.clone(),
                    segment: 1,
                    offset: n,
                    len: 1,
                    checksum: Some(0),
                    access: None,
                },
            );
        }
        token.touch();
        assert!(directory
            .get(&key(127))
            .unwrap()
            .access
            .unwrap()
            .small()
            .unwrap()
            .referenced());
        for n in 0..6 {
            directory
                .catalog
                .write()
                .unwrap()
                .apply(journal::Event::Delete {
                    segment: 1,
                    offset: n,
                })
                .unwrap();
        }
        let candidate = token.small().unwrap().snapshot();
        assert!(token.small().unwrap().is_current(candidate));
        token.touch();
        assert!(!token.small().unwrap().is_current(candidate));
        assert!(directory
            .get(&key(127))
            .unwrap()
            .access
            .unwrap()
            .small()
            .unwrap()
            .referenced());
        assert!(!directory
            .get(&key(126))
            .unwrap()
            .access
            .unwrap()
            .small()
            .unwrap()
            .referenced());
    }

    #[test]
    fn compact_relocation_updates_a_token_at_the_current_epoch() {
        let (mut directory, key) = fixture(1);
        let id = key(0);
        let old = directory.get(&id).unwrap();
        let token = old.access.clone().unwrap();
        directory
            .catalog
            .write()
            .unwrap()
            .apply(journal::Event::Insert {
                slot: 0,
                segment: 2,
                offset: 0,
                record: journal::Record {
                    key: SmallKey::new(&id),
                    len: 1,
                    checksum: Some(0),
                },
            })
            .unwrap();
        token.touch();
        directory.insert(
            SmallKey::new(&id),
            Location {
                segment: 2,
                offset: 0,
                ..old
            },
        );
        let candidate = token.small().unwrap().snapshot();
        assert!(token.small().unwrap().is_current(candidate));
        token.touch();
        assert!(!token.small().unwrap().is_current(candidate));
    }

    #[test]
    fn shared_lookup_cannot_observe_partial_relocation() {
        let (mut directory, key) = fixture(1);
        let id = key(0);
        let old = directory.get(&id).unwrap();
        let model = live_catalog(&directory);
        let (entered, paused) = mpsc::channel();
        let (resume, resumed) = mpsc::channel();
        let resumed = std::sync::Mutex::new(resumed);
        directory.before_relocation_publish = Some(Box::new(move || {
            entered.send(()).unwrap();
            resumed.lock().unwrap().recv().unwrap();
        }));
        let publish_id = id.clone();
        let writer = std::thread::spawn(move || {
            directory.insert(
                SmallKey::new(&publish_id),
                Location {
                    segment: 2,
                    offset: 0,
                    ..old
                },
            )
        });
        paused.recv_timeout(Duration::from_secs(5)).unwrap();
        assert_eq!(model.len(), 1);
        let (attempt, attempted) = mpsc::channel();
        let (found, result) = mpsc::channel();
        let reader = std::thread::spawn(move || {
            attempt.send(()).unwrap();
            found
                .send(model.lookup(&id).map(|location| location.segment))
                .unwrap();
        });
        attempted.recv_timeout(Duration::from_secs(5)).unwrap();
        let blocked = result.recv_timeout(Duration::from_millis(20)).is_err();
        resume.send(()).unwrap();
        writer.join().unwrap();
        reader.join().unwrap();
        assert!(blocked, "a lookup must not observe stage without publish");
        assert_eq!(result.recv().unwrap(), Some(2));
    }

    #[test]
    fn durable_delete_keeps_visibility_and_count_until_locator_removal() {
        for policy_first in [false, true] {
            let (mut directory, key) = fixture(1);
            let id = key(0);
            let model = live_catalog(&directory);
            directory
                .policy_update(&id, |state| state.pins += 1)
                .unwrap();
            model
                .catalog
                .write()
                .unwrap()
                .apply(journal::Event::Delete {
                    segment: 1,
                    offset: 0,
                })
                .unwrap();

            assert_eq!(model.len(), 1);
            assert_eq!(directory.len(), 1);
            assert!(model.lookup(&id).is_some());
            assert_eq!(directory.policy_get(&id).unwrap().pins, 1);
            directory
                .policy_update(&id, |state| state.pins -= 1)
                .unwrap();

            if policy_first {
                directory.policy_remove(&id).unwrap();
                assert!(directory.get(&id).is_some());
            }
            assert!(directory.remove(&id).is_some());
            assert!(directory.remove(&id).is_none());
            assert!(model.lookup(&id).is_none());
            assert_eq!((model.len(), directory.len()), (0, 0));
            if !policy_first {
                directory.policy_remove(&id).unwrap();
            }
            assert!(directory.identity(&id).is_none());
            assert!(model.catalog.read().unwrap().pins.is_empty());
        }
    }

    #[test]
    fn compact_scans_count_empty_and_pinned_slots() {
        let (mut directory, key) = fixture(1);
        directory
            .policy_update(&key(0), |state| state.pins = 1)
            .unwrap();
        let directory = RwLock::new(directory);
        let mut scans = 7;
        let mut bytes = u64::MAX;
        let mut batch = Vec::new();
        let victims = Directory::compact_victims(
            &directory,
            SmallEvictionScan {
                bytes: &mut bytes,
                excluded: &Default::default(),
                selected: &mut Default::default(),
                scans: &mut scans,
                limit: 10,
                second_pass: false,
            },
            &mut batch,
        );
        assert_eq!(victims.len(), 0, "pinned row selected");
        assert_eq!(scans, 0);
        assert_eq!(directory.read().unwrap().clock, 7);
    }

    #[test]
    fn compact_scan_preserves_second_chance_and_selected_ticket() {
        let (mut directory, key) = fixture(3);
        let charged_bytes = 17;
        let access = directory
            .compact_admit(&key(0), charged_bytes, false)
            .unwrap();
        let ticket = access.small().unwrap();
        let original_revision = ticket.policy_state().revision;
        let excluded = [CacheUnit::Whole(key(1))].into_iter().collect();
        let mut selected = [CacheUnit::Whole(key(2))].into_iter().collect();
        let mut bytes = charged_bytes - 1;
        let capacity = directory.compact_capacity();
        let catalog = directory.catalog.clone();
        let directory = RwLock::new(directory);
        let mut batch = Vec::new();

        ticket.touch();
        let mut scans = capacity + 1;
        let victims = Directory::compact_victims(
            &directory,
            SmallEvictionScan {
                bytes: &mut bytes,
                excluded: &excluded,
                selected: &mut selected,
                scans: &mut scans,
                limit: 1,
                second_pass: false,
            },
            &mut batch,
        );
        assert_eq!(
            victims.len(),
            0,
            "referenced, excluded or selected row emitted"
        );
        drop(victims);
        assert_eq!(scans, 1, "the scan must stop after one revolution");
        assert_eq!(bytes, charged_bytes - 1);
        assert!(!ticket.referenced());
        let cleared_revision = ticket.policy_state().revision;
        assert_ne!(cleared_revision, original_revision);

        ticket.touch();
        scans = capacity;
        let mut victims = Directory::compact_victims(
            &directory,
            SmallEvictionScan {
                bytes: &mut bytes,
                excluded: &excluded,
                selected: &mut selected,
                scans: &mut scans,
                limit: 1,
                second_pass: true,
            },
            &mut batch,
        );
        // A consumer can read both stores while it grows its candidate list.
        let _directory_read = directory.try_read().expect("directory write lock released");
        let _catalog_read = catalog.try_read().expect("catalog write lock released");
        assert_eq!(victims.len(), 1);
        let (unit, revision, selection, charge) = victims.next().unwrap();
        assert_eq!(unit, CacheUnit::Whole(key(0)));
        assert!(Arc::ptr_eq(ticket, &selection));
        assert_ne!(revision, cleared_revision);
        assert!(selection.is_current(revision));
        assert!(selected.contains(&unit));
        assert_eq!(bytes, 0);
        assert_eq!(
            charge, charged_bytes,
            "the last victim overshoots by one byte"
        );
    }

    #[test]
    fn compact_scan_accumulates_lru_victims_across_slices() {
        let (mut directory, key) = fixture(160);
        let bytes = 17;
        let touched = CacheUnit::Whole(key(0));
        let excluded = CacheUnit::Whole(key(1));
        let pinned = CacheUnit::Whole(key(2));
        let mut tickets: HashMap<_, _> = (0..160)
            .map(|n| {
                let id = key(n);
                let access = directory.compact_admit(&id, bytes, false).unwrap();
                (CacheUnit::Whole(id), access.small().unwrap().clone())
            })
            .collect();
        tickets[&touched].touch();
        let directory = Arc::new(RwLock::new(directory));
        let index = Arc::new(BlockIndex::new());
        index.register_small_directory(&directory);
        let lru = Lru::from_recovered(index, Vec::new(), 0, false);
        assert!(lru.pin(&pinned));

        let candidates = lru.candidates_to_fit(2 * bytes + 1, &[excluded.clone()].into());
        assert_eq!(candidates.len(), 158);
        assert!(
            candidates.capacity() > 64,
            "the result outgrows a scan slice"
        );
        assert_eq!(candidates.last().unwrap().unit, touched);
        for candidate in candidates {
            let ticket = candidate.small.unwrap();
            assert!(Arc::ptr_eq(
                &tickets.remove(&candidate.unit).unwrap(),
                &ticket
            ));
            assert!(ticket.is_current(candidate.revision));
        }
        assert_eq!(tickets.len(), 2);
        assert!(tickets.contains_key(&excluded));
        assert!(tickets.contains_key(&pinned));
        assert_eq!(lru.total_bytes(), 160 * bytes);
    }

    #[test]
    fn traversal_is_a_stable_cut_across_concurrent_rehash() {
        let mut directory = LiveCatalog::default().directory(0);
        let file = Arc::new(super::super::SegmentFile {
            path: "unused".into(),
            fd: tokio::sync::Mutex::default(),
        });
        let key = |n: u64| {
            SmallKey::new(&BlockId::new(
                ObjectId::new(Backend::S3, "b", n.to_string()),
                0,
                1024,
                Version::new("v"),
            ))
        };
        let insert = |directory: &mut Directory, n| {
            directory.insert(
                key(n),
                Location {
                    file: file.clone(),
                    segment: 1,
                    offset: n,
                    len: 1,
                    checksum: Some(0),
                    access: None,
                },
            );
        };
        for n in 0..8 {
            insert(&mut directory, n);
        }
        let capacity = directory.catalog.read().unwrap().lookup.capacity();
        let mut snapshot = directory.iter();
        let mut old = vec![snapshot.next().unwrap().0];
        for n in 8..200 {
            insert(&mut directory, n);
        }
        assert!(directory.catalog.read().unwrap().lookup.capacity() > capacity);
        old.extend(snapshot.map(|(key, _)| key));
        assert_eq!(old.len(), 8);
        for n in 0..8 {
            assert!(old.contains(&key(n)));
        }
    }

    #[test]
    fn late_policy_removal_cannot_release_an_unpublished_locator() {
        let id = BlockId::new(
            ObjectId::new(Backend::S3, "b", "o"),
            0,
            256,
            Version::new("v"),
        );
        let unit = SharedUnit {
            block: crate::block_key::BlockKey::new(&id),
            kind: crate::eviction::UnitKind::Whole,
        };
        let directory = Arc::new(RwLock::new(LiveCatalog::default().directory(0)));
        let index = Arc::new(BlockIndex::new());
        index.register_small_directory(&directory);
        let lru = Arc::new(Lru::from_recovered(index.clone(), Vec::new(), 0, false));
        let (entered, paused) = mpsc::channel();
        let (resume, resumed) = mpsc::channel();
        *lru.before_small_publish.lock().unwrap() = Some(Box::new(move || {
            entered.send(()).unwrap();
            resumed.recv().unwrap();
        }));
        let publisher = {
            let lru = lru.clone();
            let directory = directory.clone();
            std::thread::spawn(move || {
                lru.publish_small(
                    unit,
                    10,
                    &directory,
                    Location {
                        file: Arc::new(super::super::SegmentFile {
                            path: "unused".into(),
                            fd: tokio::sync::Mutex::default(),
                        }),
                        segment: 1,
                        offset: 0,
                        len: 1,
                        checksum: Some(0),
                        access: None,
                    },
                )
            })
        };
        paused.recv_timeout(Duration::from_secs(5)).unwrap();
        assert!(index.policy_get(&CacheUnit::Whole(id.clone())).is_some());
        assert!(directory.read().unwrap().get(&id).is_none());
        let (attempt, attempted) = mpsc::channel();
        let (removed, removal) = mpsc::channel();
        let remover = {
            let lru = lru.clone();
            let id = id.clone();
            std::thread::spawn(move || {
                attempt.send(()).unwrap();
                lru.remove(&CacheUnit::Whole(id));
                removed.send(()).unwrap();
            })
        };
        attempted.recv_timeout(Duration::from_secs(5)).unwrap();
        let blocked = removal.recv_timeout(Duration::from_millis(20)).is_err();
        resume.send(()).unwrap();
        publisher.join().unwrap();
        remover.join().unwrap();
        assert!(blocked, "removal must wait for locator publication");
        let mut directory = directory.write().unwrap();
        assert!(directory.get(&id).is_some());
        assert!(directory.policy_get(&id).is_none());
        directory.remove(&id);
        assert!(directory.identity(&id).is_none());
    }
}
