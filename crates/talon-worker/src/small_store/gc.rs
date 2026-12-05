use super::*;
use crate::residency::block_key::ObjectRef;
use crate::residency::packed::catalog::gc::OwnershipRetries;

impl SmallObjectStore {
    #[cfg(test)]
    pub(crate) fn under_catalog_writer<T: Send>(&self, work: impl FnOnce() -> T + Send) -> T {
        self.catalog.under_catalog_writer(work)
    }

    #[cfg(test)]
    pub(crate) fn packed_access_time(&self, key: &dyn SmallIdentity, set: Option<u64>) -> u64 {
        self.catalog.packed_access_time(key, set)
    }

    #[cfg(test)]
    pub(crate) fn ownership_retry_count(&self) -> usize {
        self.catalog.ownership_retry_count()
    }

    #[cfg(test)]
    pub(crate) fn catalog_revision(&self) -> u64 {
        self.catalog.catalog_revision()
    }

    #[cfg(test)]
    pub(crate) fn live_ticket_count(&self) -> usize {
        self.catalog.live_ticket_count()
    }

    #[cfg(test)]
    pub(crate) fn assert_no_resident_policy_allocations(&self) {
        self.catalog.assert_no_resident_policy_allocations()
    }

    pub(crate) fn init_ownership(&self) {
        self.catalog.init_ownership()
    }

    pub(crate) fn ownership_limit(&self, event: bool) -> Option<OwnershipLimit> {
        self.catalog.ownership_limit(event)
    }

    pub(crate) fn take_superseded_retries(
        &self,
        limit: OwnershipLimit,
    ) -> Option<OwnershipRetries> {
        self.catalog.take_superseded_retries(limit)
    }

    pub(crate) fn has_ownership_retries(&self, limit: OwnershipLimit) -> bool {
        self.catalog.has_ownership_retries(limit)
    }

    pub(crate) fn ownership_retry_candidates(
        &self,
        cursor: &mut u64,
        limit: OwnershipLimit,
        budget: usize,
    ) -> (bool, Vec<SmallGcCandidate>) {
        self.catalog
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
        self.catalog
            .stale_candidates(cursor, now, age, scan, deletes, due)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use bytes::Bytes;
    use talon_core::{Backend, ObjectId, Version};

    fn compact_store(root: &std::path::Path) -> Arc<SmallObjectStore> {
        let store = Arc::new(
            SmallObjectStore::open(root.to_owned(), 128 << 10, 256 << 10, 0, None).unwrap(),
        );
        let index = Arc::new(crate::BlockIndex::new());
        store.restore_policy_units(&index, &mut Vec::new(), false);
        store.init_recency();
        store.bind_policy(Arc::new(crate::Lru::from_recovered(
            index,
            Vec::new(),
            0,
            true,
        )));
        store
    }

    fn block(n: usize) -> BlockId {
        BlockId::new(
            ObjectId::new(Backend::S3, "bucket", format!("key-{n}")),
            0,
            128 << 10,
            Version::new("v1"),
        )
    }

    async fn create_compaction_work(store: &Arc<SmallObjectStore>, survivors: usize) {
        let garbage = block(0);
        store
            .put(&garbage, Bytes::from(vec![2; 96 << 10]))
            .await
            .unwrap();
        for n in 1..=survivors {
            store
                .put(&block(n), Bytes::from_static(b"packed"))
                .await
                .unwrap();
        }
        store.delete(&garbage).await.unwrap();
        store.policy().unwrap().remove(&CacheUnit::Whole(garbage));
    }

    #[tokio::test]
    async fn both_collectors_rescan_replaced_segment_from_start() {
        let root = tempfile::tempdir().unwrap();
        let store = compact_store(root.path());
        store.init_ownership();
        create_compaction_work(&store, 3).await;
        let limit = store.ownership_limit(true).unwrap();
        let now = crate::residency::clock::access_millis() + 1000;

        let mut ownership = PublishedCursor::default();
        let first = (0..8)
            .find_map(|_| {
                let (done, mut candidates) =
                    store.ownership_candidates(&mut ownership, 0, limit, 1, |_| false);
                assert!(!done);
                candidates.pop()
            })
            .unwrap();
        assert_eq!(first.unit, CacheUnit::Whole(block(1)));

        let mut stale = SmallStaleCursor::default();
        let (done, selected) = store.stale_candidates(&mut stale, now, 1, 8, 1, |_| true);
        assert!(!done);
        assert_eq!(selected[0].0.unit, first.unit);
        assert!(store.maintain(true).await.unwrap());

        let expected = [1, 2, 3].map(|n| CacheUnit::Whole(block(n)));
        let (done, selected) = store.ownership_candidates(&mut ownership, 0, limit, 8, |_| false);
        assert!(done);
        assert!(selected
            .into_iter()
            .map(|candidate| candidate.unit)
            .eq(expected.clone()));

        let (done, selected) = store.stale_candidates(&mut stale, now, 1, 8, 8, |_| true);
        assert!(done);
        assert!(selected
            .into_iter()
            .map(|(candidate, _)| candidate.unit)
            .eq(expected));
    }

    #[tokio::test]
    async fn ownership_scans_mixed_admissions_across_relocation() {
        let root = tempfile::tempdir().unwrap();
        let store = compact_store(root.path());
        store.init_ownership();
        create_compaction_work(&store, 1).await;
        let id = block(1);
        let limit = store.ownership_limit(true).unwrap();
        let scan = |first, limit| {
            store
                .ownership_candidates(&mut PublishedCursor::default(), first, limit, 8, |_| false)
                .1
        };
        drop(store.take_superseded_retries(limit));
        let mut candidate = scan(0, limit).pop().unwrap();
        let initial = candidate.observe_ownership(limit.epoch).unwrap();
        let ticket = &candidate.ticket;
        store
            .put(&block(2), Bytes::from_static(b"late"))
            .await
            .unwrap();
        assert!(store.maintain(true).await.unwrap());
        assert_eq!(scan(0, limit).len(), 2);
        assert!(ticket.gc_is_current(initial));
        let (done, mut retries) = store.ownership_retry_candidates(&mut 0, limit, 8);
        assert!(done);
        assert_eq!(retries.len(), 1);
        assert_eq!(retries[0].unit.block(), &id);
        assert_eq!(retries[0].observe_ownership(limit.epoch), Some(initial));
        assert_eq!(store.len(), 2);
        let supplement = store.ownership_limit(false).unwrap();
        assert!(scan(0, limit).is_empty());
        assert_eq!(scan(limit.epoch, supplement).len(), 2);

        drop(store.take_superseded_retries(supplement));
        store.put(&id, Bytes::from_static(b"packed")).await.unwrap();
        assert!(!ticket.gc_is_current(initial));
        let mut candidate = scan(limit.epoch, supplement)
            .into_iter()
            .find(|candidate| candidate.unit.block() == &id)
            .unwrap();
        let after_admission = candidate.observe_ownership(supplement.epoch).unwrap();
        drop(
            store
                .policy()
                .unwrap()
                .pin_guard(candidate.unit.clone())
                .unwrap(),
        );
        assert!(!ticket.gc_is_current(after_admission));
        let after_pin = candidate.observe_ownership(supplement.epoch).unwrap();
        assert!(store.read(&id).await.unwrap().is_some());
        assert!(!ticket.gc_is_current(after_pin));

        assert_eq!(store.len(), 2);
        let next = store.ownership_limit(false).unwrap();
        assert_eq!(scan(supplement.epoch, next).len(), 2);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn packed_ownership_deadline_skips_registry_during_stream_wait() {
        let root = tempfile::tempdir().unwrap();
        let store = compact_store(root.path());
        store.init_ownership();
        let id = block(1);
        store.put(&id, Bytes::from_static(b"packed")).await.unwrap();
        let limit = store.ownership_limit(true).unwrap();
        drop(store.take_superseded_retries(limit));
        let (_, mut rows) =
            store.ownership_candidates(&mut Default::default(), 0, limit, 8, |_| false);
        let mut candidate = rows.pop().unwrap();
        let revision = candidate.observe_ownership(limit.epoch).unwrap();
        let streams = store.streams();
        use std::time::{Duration, Instant};
        let runtime = tokio::runtime::Handle::current();
        for publication in [true, false] {
            let (_publication, _state);
            if publication {
                _publication = streams[0].publication.lock().await;
            } else {
                _state = streams[0].state.lock().await;
            }
            store.under_mutation_registry(|| {
                runtime.block_on(async {
                    let deadline = Instant::now() + Duration::from_millis(150);
                    let deletion =
                        store.delete_gc(candidate.clone(), revision, Some(deadline), || {
                            panic!("authorization after a stalled wait")
                        });
                    tokio::pin!(deletion);
                    // Registry contention must not short-circuit the stream wait.
                    assert!(
                        tokio::time::timeout(Duration::from_millis(20), &mut deletion)
                            .await
                            .is_err()
                    );
                    assert!(!tokio::time::timeout(Duration::from_secs(2), &mut deletion)
                        .await
                        .expect("deletion must finish before the stream lock is released")
                        .unwrap());
                });
            });
        }
        assert!(store.contains(&id));
    }

    #[tokio::test]
    async fn compact_relocation_copies_payload_without_creating_survivor_tickets() {
        let root = tempfile::tempdir().unwrap();
        let store = compact_store(root.path());
        create_compaction_work(&store, 256).await;
        let now = crate::residency::clock::access_millis() + 1000;
        let (_, selected) =
            store.stale_candidates(&mut SmallStaleCursor::default(), now, 1, 4096, 1, |_| true);
        let (candidate, revision) = &selected[0];
        let before = store.catalog_revision();
        let source = store
            .lookup_entry(candidate.unit.block())
            .unwrap()
            .unwrap()
            .segment();
        assert_eq!(store.live_ticket_count(), 1);
        assert!(store.maintain(true).await.unwrap());
        assert_eq!(store.catalog_revision(), before);
        assert_eq!(store.live_ticket_count(), 1);
        assert_ne!(
            store
                .lookup_entry(candidate.unit.block())
                .unwrap()
                .unwrap()
                .segment(),
            source
        );
        assert!(candidate.ticket.gc_is_current(*revision));
        for n in 1..=256 {
            assert_eq!(
                store.read(&block(n)).await.unwrap(),
                Some(Bytes::from_static(b"packed"))
            );
        }
    }

    #[tokio::test]
    async fn active_stale_scan_uses_readable_source_until_replacement_publication() {
        let root = tempfile::tempdir().unwrap();
        let store = compact_store(root.path());
        create_compaction_work(&store, 3).await;

        let mut cursor = SmallStaleCursor::default();
        let now = crate::residency::clock::access_millis() + 1000;
        let (done, selected) = store.stale_candidates(&mut cursor, now, 1, 8, 1, |_| true);
        assert!(!done);
        assert_eq!(selected[0].0.unit, CacheUnit::Whole(block(1)));
        drop(selected);

        let pause = Arc::new(super::super::tests::AppendPause::default());
        *store.streams()[0].relocation_pause.lock().unwrap() = Some(pause.clone());
        let (reclaimed, ()) = tokio::time::timeout(std::time::Duration::from_secs(5), async {
            tokio::join!(store.maintain(true), async {
                pause.entered.notified().await;
                // Replace is journaled, but the payload still resolves through
                // the published source until the locator swap.
                let source = store.lookup_entry(&block(2)).unwrap().unwrap().segment();
                assert!(store
                    .journal
                    .catalog()
                    .segment_recovery_state(source)
                    .is_none());
                let (done, selected) = store.stale_candidates(&mut cursor, now, 1, 8, 8, |_| true);
                assert!(done);
                assert_eq!(
                    selected
                        .into_iter()
                        .map(|(candidate, _)| candidate.unit)
                        .collect::<Vec<_>>(),
                    [CacheUnit::Whole(block(2)), CacheUnit::Whole(block(3))]
                );
                pause.resume.notify_one();
            })
        })
        .await
        .unwrap();
        assert!(reclaimed.unwrap());
    }

    #[tokio::test]
    async fn stale_scan_charges_empty_segments_and_resumes_with_a_budget_of_one() {
        const EMPTY_SEGMENTS: usize = 8;
        let root = tempfile::tempdir().unwrap();
        let store = compact_store(root.path());
        let payload = Bytes::from(vec![1; 96 << 10]);
        for n in 0..=EMPTY_SEGMENTS * 2 {
            store.put(&block(n), payload.clone()).await.unwrap();
        }
        for n in 0..EMPTY_SEGMENTS * 2 {
            store.delete(&block(n)).await.unwrap();
        }
        {
            let catalog = store.journal.catalog();
            let segments = catalog.journaled_segment_ids();
            assert_eq!(segments.len(), EMPTY_SEGMENTS + 1);
            assert!(segments
                .into_iter()
                .take(EMPTY_SEGMENTS)
                .all(|id| catalog.segment_slots(id) == 0));
        }

        let now = crate::residency::clock::access_millis() + 2;
        let mut cursor = SmallStaleCursor::default();
        for _ in 0..EMPTY_SEGMENTS {
            let (done, candidates) = store.stale_candidates(&mut cursor, now, 1, 1, 1, |_| true);
            assert!(!done);
            assert!(candidates.is_empty());
        }
        let (_, candidates) = store.stale_candidates(&mut cursor, now, 1, 1, 1, |_| true);
        assert_eq!(candidates.len(), 1);
        assert_eq!(
            candidates[0].0.unit,
            CacheUnit::Whole(block(EMPTY_SEGMENTS * 2))
        );
        assert!(
            store
                .stale_candidates(&mut cursor, now, 1, 1, 1, |_| true)
                .0
        );
    }
}
