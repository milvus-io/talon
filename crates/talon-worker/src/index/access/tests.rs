use super::*;

#[tokio::test]
async fn small_locators_own_policy_through_delete_and_readmission() {
    use crate::{small_store::SmallObjectStore, Lru};
    let root = tempfile::tempdir().unwrap();
    let store = Arc::new(
        SmallObjectStore::open(root.path().to_owned(), 128 << 10, 256 << 10, 4 << 20, None)
            .unwrap(),
    );
    let index = Arc::new(BlockIndex::new());
    let mut units = Vec::new();
    store.restore_policy_units(&index, &mut units, false);
    let lru = Arc::new(Lru::from_recovered(index.clone(), units, 0, false));
    store.bind_policy(lru.clone());
    let id = block(0);
    let unit = CacheUnit::Whole(id.clone());
    for _ in 0..20 {
        store
            .put(&id, bytes::Bytes::from_static(b"payload"))
            .await
            .unwrap();
        assert!(index.entries.read().unwrap().is_empty());
        assert_eq!(lru.len(), 1);
        assert_eq!(index.policy_units(&id).len(), 1);
        assert!(lru.pin(&unit));
        let old = index.policy_get(&unit).unwrap().access;
        store.delete(&id).await.unwrap();
        assert!(!store.contains(&id));
        assert!(index.policy_get(&unit).is_some());
        lru.unpin(&unit);
        lru.remove(&unit);
        assert!(index.small_directory(&id).is_none());
        store
            .put(&id, bytes::Bytes::from_static(b"payload"))
            .await
            .unwrap();
        let new = index.policy_get(&unit).unwrap().access;
        assert!(!Arc::ptr_eq(old.small().unwrap(), new.small().unwrap()));
        old.touch();
        assert_eq!(store.read(&id).await.unwrap().unwrap(), b"payload"[..]);
        lru.remove(&unit);
        assert!(store.contains(&id));
        store.delete(&id).await.unwrap();
        assert!(index.small_directory(&id).is_none());
    }
    assert_eq!(lru.total_bytes(), 0);
    assert!(index.entries.read().unwrap().is_empty());
}
use std::sync::Arc;
use talon_core::{Backend, ObjectId, Version};

fn block(n: u64) -> BlockId {
    BlockId::new(
        ObjectId::new(Backend::S3, "b", format!("o/{n}")),
        0,
        256 << 20,
        Version::new("v1"),
    )
}

fn whole_meta(id: BlockId, len: u64) -> BlockMeta {
    BlockMeta {
        id,
        form: BlockForm::Whole,
        len,
    }
}

fn with_directory_reader(index: &BlockIndex, scan: impl FnOnce() + Send) {
    std::thread::scope(|scope| {
        let reader = index.entries.read().unwrap();
        let (done, finished) = std::sync::mpsc::channel();
        let task = scope.spawn(move || {
            scan();
            done.send(()).unwrap();
        });
        let result = finished.recv_timeout(std::time::Duration::from_secs(5));
        drop(reader);
        task.join().unwrap();
        assert!(result.is_ok(), "scan waited for the directory reader");
    });
}

#[test]
fn tti_scan_preserves_concurrent_directory_readers() {
    let index = Arc::new(BlockIndex::new());
    let life = crate::store::paged_store::lifecycle::PageLifecycle::with_index(index.clone(), true);
    let id = block(1);
    index.init_paged(id.clone(), 4096, 4096);
    index.mark_page_allocated(&id, PageIndex(0), 4096);
    life.block(&id)
        .register(PageIndex(0), Some(100), 100, false);

    with_directory_reader(&index, || {
        let (candidates, report) = life.scan(
            &mut crate::store::paged_store::lifecycle::ScanCursor::default(),
            100,
            200,
            Some(50),
            100,
        );
        assert!(report.completed);
        assert_eq!(report.checked, 1);
        assert_eq!(candidates.len(), 1);
    });
    assert!(life.get(&id).is_some());
    assert_eq!(index.page_count(), 1);
}

#[test]
fn pending_lifecycle_cleanup_preserves_concurrent_directory_readers() {
    let index = Arc::new(BlockIndex::new());
    let life =
        crate::store::paged_store::lifecycle::PageLifecycle::with_index(index.clone(), false);
    let id = block(1);
    index.init_paged(id.clone(), 4096, 4096);
    index.mark_page_allocated(&id, PageIndex(0), 4096);
    index.clear_page(&id, PageIndex(0));

    with_directory_reader(&index, || {
        let (_, report) = life.scan(
            &mut crate::store::paged_store::lifecycle::ScanCursor::default(),
            100,
            200,
            None,
            100,
        );
        assert!(report.completed);
        assert_eq!(report.empty.len(), 1);
    });
    assert!(life.get(&id).is_some());
    life.block(&id).cleanup_finished();
    index.remove(&id);
    assert!(life.get(&id).is_none());
}

#[test]
fn idle_scan_preserves_concurrent_directory_readers() {
    let index = Arc::new(BlockIndex::new());
    let id = block(1);
    index.commit(whole_meta(id.clone(), 4096));
    let lru = index.restore_lru();
    let access = lru.insert(CacheUnit::Whole(id.clone()), 4096);
    access.clock().store(100, Ordering::Relaxed);

    with_directory_reader(&index, || {
        let candidates = lru.idle_candidates(&mut (0, 0), 200, 50, 100, 100);
        assert_eq!(candidates.len(), 1);
        assert!(lru.stale_candidate_is_current(&candidates[0]));
        access.touch();
        assert!(!lru.stale_candidate_is_current(&candidates[0]));
    });
}

#[test]
fn ownership_scan_and_deferral_preserve_concurrent_directory_readers() {
    let index = Arc::new(BlockIndex::new());
    let id = block(1);
    index.commit(whole_meta(id.clone(), 4096));
    let lru = index.restore_lru();
    let limit = lru.ownership_admission_ceiling();
    lru.insert(CacheUnit::Whole(id.clone()), 4096);
    with_directory_reader(&index, || {
        assert!(lru.first_ownership_candidate(0..limit).is_none());
        let next_limit = lru.ownership_admission_ceiling();
        let candidate = lru.first_ownership_candidate(limit..next_limit).unwrap();
        assert_eq!(candidate.block, id);
        assert!(lru.stale_candidate_is_current(&candidate));
        assert!(lru.refresh_ownership_candidate(&candidate).is_some());
    });
}

#[tokio::test]
async fn mutation_gate_survives_residency_changes_without_an_index_row() {
    let index = Arc::new(BlockIndex::new());
    let life = crate::store::paged_store::lifecycle::PageLifecycle::with_index(index.clone(), true);
    let id = block(1);
    let pending = life.block(&id);
    let held = pending.lock().await;
    assert!(index.entries.read().unwrap().is_empty());
    index.init_paged(id.clone(), 4096, 4096);
    index.mark_page_allocated(&id, PageIndex(0), 4096);
    index.remove(&id).unwrap();
    assert!(index.entries.read().unwrap().is_empty());
    index.commit(whole_meta(id.clone(), 4096));
    let current = life.block(&id);
    assert!(
        tokio::time::timeout(std::time::Duration::from_millis(10), current.lock())
            .await
            .is_err()
    );
    drop(held);
    let _held = current.lock().await;
    assert_eq!(index.resident_bytes(), 4096);
    index.remove(&id).unwrap();
    assert!(index.entries.read().unwrap().is_empty());
}

#[test]
fn lifecycle_scan_retires_unpublished_blocks_from_the_shared_directory() {
    let index = Arc::new(BlockIndex::new());
    let life = crate::store::paged_store::lifecycle::PageLifecycle::with_index(index.clone(), true);
    for n in 0..100 {
        drop(life.block(&block(n)));
    }
    assert!(index.is_empty());
    let (_, report) = life.scan(
        &mut crate::store::paged_store::lifecycle::ScanCursor::default(),
        1000,
        100,
        None,
        1000,
    );
    assert!(report.completed);
    assert!(index.entries.read().unwrap().is_empty());
}

#[test]
fn shared_pages_keep_retry_and_read_generations_across_storage_transitions() {
    let index = Arc::new(BlockIndex::new());
    let life = crate::store::paged_store::lifecycle::PageLifecycle::with_index(index.clone(), true);
    let id = block(1);
    index.init_paged(id.clone(), 4096, 8192);
    let block = life.block(&id);
    let p0 = PageIndex(0);
    index.mark_page_allocated(&id, p0, 4096);
    block.register(p0, Some(10), 10, false);
    let candidate = block.candidate(p0).unwrap();
    let read = block.acquire(p0).unwrap();
    assert!(!block.claim(&candidate, 100, None));

    index.mark_page_allocated(&id, PageIndex(1), 8192);
    block.register(PageIndex(1), Some(10), 10, false);
    drop(read);
    assert!(block.claim(&candidate, 100, None));
    block.abort(&candidate, 1);
    assert_eq!(index.resident_bytes(), 12288);
    assert!(block.acquire(p0).is_some());
    let candidate = block.candidate(p0).unwrap();
    assert!(block.claim(&candidate, 100, None));
    assert!(index.clear_page(&id, p0));
    assert_eq!(index.resident_bytes(), 8192);
    assert!(block.acquire(p0).is_none());

    index.mark_page_allocated(&id, p0, 16384);
    block.register(p0, Some(101), 101, false);
    assert!(!block.claim(&candidate, 102, None));
    block.abort(&candidate, 1);
    assert!(block.acquire(p0).is_some());
    assert_eq!(index.resident_bytes(), 24576);
    assert_eq!(index.page_count(), 2);
}

#[test]
fn recovery_and_readmission_share_the_catalog_identity() {
    let id = BlockKey::new(&block(1));
    let mut index = BlockIndex::new();
    index.restore_allocated(
        vec![StoredBlock {
            meta: StoredMeta {
                id: id.clone(),
                disk_id: None,
                len: 4096,
                form: BlockForm::Whole,
            },
            allocated: vec![(None, 4096)],
        }],
        1,
    );
    for bytes in [8192, 16384] {
        let entries = index.entries.read().unwrap();
        let (key, slot) = entries.get_key_value(&id).unwrap();
        assert!(key.ptr_eq(&id));
        assert!(BlockKey::ptr_eq(
            &slot
                .resident
                .as_ref()
                .unwrap()
                .block
                .read()
                .unwrap()
                .as_ref()
                .unwrap()
                .meta
                .id,
            &id
        ));
        drop(entries);
        index.commit_allocated(whole_meta(id.materialize(), bytes), [(None, bytes)]);
    }
}

#[test]
fn exclusive_parallel_recovery_matches_commits_and_retires_replacements() {
    fn input() -> Vec<StoredBlock> {
        (0..5000)
            .map(|n| {
                let mut present = PresentBitmap::new(256);
                present.set(PageIndex(0));
                present.set(PageIndex(7));
                StoredBlock {
                    meta: BlockMeta {
                        id: block(n),
                        len: 256 << 20,
                        form: BlockForm::Paged {
                            page_size: 1 << 20,
                            present,
                        },
                    }
                    .into(),
                    allocated: vec![(Some(PageIndex(7)), 8192), (Some(PageIndex(0)), 0)],
                }
            })
            .chain(std::iter::once(StoredBlock {
                meta: whole_meta(block(3), 10).into(),
                allocated: vec![(None, 4096)],
            }))
            .collect()
    }
    let serial = BlockIndex::new();
    let mut parallel = BlockIndex::new();
    for index in [&serial, &parallel] {
        index.commit_allocated(whole_meta(block(9000), 20), [(None, 8192)]);
        index.commit_allocated(whole_meta(block(0), 20), [(None, 4096)]);
    }
    let retired = parallel.entry(&block(0)).unwrap();
    for block in input() {
        serial.commit_stored(block);
    }
    parallel.restore_allocated(input(), 4);
    assert!(retired.block.read().unwrap().is_none());
    assert_eq!(parallel.resident_bytes(), serial.resident_bytes());
    assert_eq!(parallel.page_count(), serial.page_count());
    assert_eq!(parallel.len(), serial.len());
    for n in (0..5000).chain(std::iter::once(9000)) {
        assert_eq!(parallel.get(&block(n)), serial.get(&block(n)));
    }
}

#[test]
fn parallel_decode_failure_does_not_publish_partial_index() {
    let mut index = BlockIndex::new();
    let original = whole_meta(block(9), 17);
    index.commit_allocated(original.clone(), [(None, 4096)]);
    let error = index.try_restore_allocated((0..4096).collect(), 2, |n| {
        if n == 2048 {
            return Err("invalid recovery record");
        }
        Ok((whole_meta(block(n), 32).into(), [(None, 8192)]))
    });
    assert_eq!(error, Err("invalid recovery record"));
    assert_eq!(index.len(), 1);
    assert_eq!(index.get(&block(9)), Some(original));
    assert_eq!(index.resident_bytes(), 4096);
}

#[test]
fn allocation_cost_is_independent_of_logical_length_and_replacement() {
    let index = BlockIndex::new();
    let id = block(1);
    index.commit_allocated(whole_meta(id.clone(), 6000), [(None, 8192)]);
    assert_eq!(index.resident_bytes(), 8192);
    assert_eq!(index.get(&id).unwrap().len, 6000);
    // Sparse replacement: a nonempty logical file may have no allocated blocks.
    index.commit_allocated(whole_meta(id.clone(), 6000), [(None, 0)]);
    assert_eq!(index.resident_bytes(), 0);
    index.remove(&id);
    index.init_paged(id.clone(), 512, 600);
    assert!(index.mark_page_allocated(&id, PageIndex(0), 4096));
    assert!(index.mark_page_allocated(&id, PageIndex(1), 8192));
    assert_eq!(index.resident_bytes(), 12288);
    assert!(!index.mark_page_allocated(&id, PageIndex(1), 4096));
    assert_eq!(index.resident_bytes(), 8192);
    index.clear_page(&id, PageIndex(1));
    assert_eq!(index.resident_bytes(), 4096);
    index.remove(&id);
    assert_eq!(index.resident_bytes(), 0);
}

#[test]
fn sparse_page_slots_preserve_partial_admission_and_clear_all_state() {
    let index = Arc::new(BlockIndex::new());
    let id = block(1);
    let page = PageIndex(255);
    let end = PageIndex(256);
    let unit = CacheUnit::Page(id.clone(), page);
    let life = crate::store::paged_store::lifecycle::PageLifecycle::with_index(index.clone(), true);
    index.init_paged(id.clone(), 1 << 20, u64::from(id.block_size));
    // Attaching state to an absent page must not allocate a sparse slot.
    index.set_access(&unit, AccessHandle::default());
    index.read_entry(&id, |entry| {
        let IndexedUnits::Paged(pages) = &entry.units else {
            panic!("expected paged entry");
        };
        assert!(pages.read().unwrap().is_empty());
    });

    // A resident sparse file can have zero allocation. Presence and access
    // publication must not be inferred from its byte cost.
    assert!(index.mark_page_allocated(&id, page, 0));
    assert_eq!(index.presence(&id, page, end), Presence::PageHit);
    assert_eq!(index.snapshot_units(), vec![(id.clone(), Some(page), 0)]);
    assert!(index.page_reads_and_touch(&id, page, end).is_none());
    life.block(&id).register(page, None, 0, false);
    assert!(index.page_reads_and_touch(&id, page, end).is_none());
    index.set_access(&unit, AccessHandle::default());
    assert!(index.page_reads_and_touch(&id, page, end).is_some());

    // Replacing either allocation or policy preserves the lifecycle handle.
    let bytes = u64::from(u32::MAX) + 1;
    assert!(!index.mark_page_allocated(&id, page, bytes));
    index.set_access(&unit, AccessHandle::default());
    assert!(index.page_reads_and_touch(&id, page, end).is_some());
    assert_eq!(index.resident_bytes(), bytes);
    assert_eq!(index.page_count(), 1);
    assert!(index.clear_page(&id, page));
    assert_eq!(index.resident_bytes(), 0);
    assert!(index.snapshot_units().is_empty());
    // Readmission must not inherit the removed page's access/state.
    assert!(index.mark_page_allocated(&id, page, 4096));
    assert!(index.page_reads_and_touch(&id, page, end).is_none());
    index.remove(&id);
    assert_eq!((index.resident_bytes(), index.page_count()), (0, 0));
}

#[test]
fn shared_page_removal_preserves_sibling_access_state() {
    let index = Arc::new(BlockIndex::new());
    let id = block(1);
    index.init_paged(id.clone(), 1 << 20, u64::from(id.block_size));
    for page in 0..256 {
        assert!(index.mark_page_allocated(&id, PageIndex(page), u64::from(page) + 1));
    }
    let last = PageIndex(255);
    let life = crate::store::paged_store::lifecycle::PageLifecycle::with_index(index.clone(), true);
    index.set_access(&CacheUnit::Page(id.clone(), last), AccessHandle::default());
    life.block(&id).register(last, None, 0, false);
    assert!(index.clear_page(&id, PageIndex(0)));
    assert!(index
        .page_reads_and_touch(&id, last, PageIndex(256))
        .is_some());
    assert_eq!(index.snapshot_units().last().unwrap().2, 256);
    assert_eq!(
        index.presence(&id, PageIndex(0), PageIndex(1)),
        Presence::PageMiss
    );
    // A removed page must not inherit a sibling's access state.
    index.set_access(
        &CacheUnit::Page(id.clone(), PageIndex(0)),
        AccessHandle::default(),
    );
    assert!(!index.clear_page(&id, PageIndex(0)));
    assert!(index.mark_page_allocated(&id, PageIndex(0), 0));
    assert!(index
        .page_reads_and_touch(&id, PageIndex(0), PageIndex(1))
        .is_none());
    assert!(index
        .page_reads_and_touch(&id, last, PageIndex(256))
        .is_some());
    assert!(index.clear_page(&id, last));
    assert!(index.mark_page_allocated(&id, last, 4096));
    assert!(index
        .page_reads_and_touch(&id, last, PageIndex(256))
        .is_none());
    assert_eq!(index.page_count(), 256);
    index.remove(&id);
    assert_eq!(index.resident_bytes(), 0);
}

#[test]
fn page_slot_churn_matches_residency_across_geometry_boundaries() {
    for count in [0, 1, 17, 256, 257, 1024] {
        let index = BlockIndex::new();
        let mut id = block(1);
        id.block_size = count * 4096;
        index.init_paged(id.clone(), 4096, u64::from(id.block_size));
        assert!(!index.mark_page_allocated(&id, PageIndex(count), 4096));
        assert!(!index.clear_page(&id, PageIndex(u32::MAX)));
        let mut expected = vec![None; count as usize];
        let mut rng = 0x123456789abcdefu64;
        for round in 0..(count * 8) {
            rng ^= rng << 13;
            rng ^= rng >> 7;
            rng ^= rng << 17;
            let page = (rng % u64::from(count)) as u32;
            let slot = &mut expected[page as usize];
            if rng & 1 == 0 {
                let bytes = if round % 7 == 0 {
                    0
                } else {
                    u64::from(round) << 24
                };
                assert_eq!(
                    index.mark_page_allocated(&id, PageIndex(page), bytes),
                    slot.is_none()
                );
                *slot = Some(bytes);
            } else {
                assert_eq!(
                    index.clear_page(&id, PageIndex(page)),
                    slot.take().is_some()
                );
            }
            if round % 31 == 0 {
                let units: Vec<_> = expected
                    .iter()
                    .enumerate()
                    .filter_map(|(p, bytes)| {
                        bytes.map(|bytes| (id.clone(), Some(PageIndex(p as u32)), bytes))
                    })
                    .collect();
                assert_eq!(index.snapshot_units(), units);
                assert_eq!(
                    index.resident_bytes(),
                    expected.iter().flatten().sum::<u64>()
                );
                assert_eq!(index.page_count(), units.len() as u64);
            }
        }
        for page in 0..count {
            assert_eq!(
                index.clear_page(&id, PageIndex(page)),
                expected[page as usize].is_some()
            );
        }
        assert_eq!((index.resident_bytes(), index.page_count()), (0, 0));
        if count > 0 {
            // Refill after removing every resident page.
            assert!(index.mark_page_allocated(&id, PageIndex(count - 1), 4096));
            assert_eq!(
                index.snapshot_units(),
                vec![(id.clone(), Some(PageIndex(count - 1)), 4096)]
            );
        }
        index.remove(&id);
        assert_eq!((index.resident_bytes(), index.page_count()), (0, 0));
    }
}

#[test]
fn recovered_pages_accept_unordered_and_duplicate_allocations() {
    let index = BlockIndex::new();
    let id = block(1);
    let mut present = PresentBitmap::new(256);
    present.set(PageIndex(7));
    present.set(PageIndex(255));
    index.commit_allocated(
        BlockMeta {
            id: id.clone(),
            form: BlockForm::Paged {
                page_size: 1 << 20,
                present,
            },
            len: u64::from(id.block_size),
        },
        [
            (Some(PageIndex(255)), 4096),
            (Some(PageIndex(7)), 0),
            (Some(PageIndex(255)), 8192),
        ],
    );
    assert_eq!(
        index.snapshot_units(),
        vec![
            (id.clone(), Some(PageIndex(7)), 0),
            (id.clone(), Some(PageIndex(255)), 8192)
        ]
    );
    assert_eq!((index.resident_bytes(), index.page_count()), (8192, 2));
    assert!(index.clear_page(&id, PageIndex(255)));
    assert_eq!(
        index.snapshot_units(),
        vec![(id.clone(), Some(PageIndex(7)), 0)]
    );
    assert!(index.clear_page(&id, PageIndex(7)));
    assert_eq!((index.resident_bytes(), index.page_count()), (0, 0));
}

#[test]
fn compact_recovery_and_admission_leave_idle_units_inline() {
    use crate::eviction::Lru;
    use std::mem::size_of;

    assert_eq!(size_of::<UnitState>(), 4);
    assert_eq!(size_of::<UnitSlot>(), 16);
    assert_eq!(size_of::<PageUnit>(), 16);
    for track in [false, true] {
        let index = Arc::new(BlockIndex::new());
        let whole = block(1);
        let paged = block(2);
        index.commit(whole_meta(whole.clone(), 4096));
        index.init_paged(paged.clone(), 4096, 8192);
        assert!(index.mark_page_allocated(&paged, PageIndex(0), 0));
        let lru = Lru::from_runtime(index.clone(), Vec::new(), 2, track);
        let lifecycle =
            crate::store::paged_store::lifecycle::PageLifecycle::with_index(index.clone(), false);

        let life = lifecycle.block(&paged);
        life.register(PageIndex(1), None, 0, false);
        assert!(index.mark_page_allocated(&paged, PageIndex(1), 8192));
        assert_eq!((lru.len(), lru.total_bytes()), (3, 12288));
        assert_eq!(index.compact.active_units(), 0);
        let entries = index.entries.read().unwrap();
        for id in [&whole, &paged] {
            let position = entries.slot(id).unwrap();
            assert!(entries.at(position).unwrap().1.legacy.is_none());
            assert_eq!(
                entries
                    .clock(position)
                    .map(|clock| clock.load(Ordering::Relaxed) != 0),
                track.then_some(true)
            );
        }
        drop(entries);

        let mut candidates = lru.block_candidates(&paged);
        assert_eq!(index.compact.active_units(), 2);
        let reader = index
            .page_reads_and_touch(&paged, PageIndex(0), PageIndex(1))
            .unwrap();
        assert!(!lru.candidate_is_current(&candidates[0]));
        assert!(lru.candidate_is_current(&candidates[1]));
        drop(reader);
        candidates.clear();
        assert_eq!(index.compact.active_units(), 0);
        assert!(index.clear_page(&paged, PageIndex(0)));
        assert_eq!((lru.len(), lru.total_bytes()), (2, 12288));
        index.remove(&whole);
        index.remove(&paged);
        assert!(lru.is_empty());
    }
}

#[test]
fn compact_tickets_and_pins_cannot_cross_unit_or_directory_reuse() {
    use crate::eviction::Lru;

    let index = Arc::new(BlockIndex::new());
    let id = block(8);
    let page = PageIndex(0);
    let unit = CacheUnit::Page(id.clone(), page);
    let lru = Arc::new(Lru::from_runtime(index.clone(), Vec::new(), 0, true));
    assert!(index.init_paged(id.clone(), 4096, 4096));
    assert!(index.mark_page_allocated(&id, page, 4096));
    let old = lru.block_candidates(&id).pop().unwrap();
    lru.touch(&unit);
    assert!(!lru.candidate_is_current(&old));
    // A CLOCK pass may clear the reference bit without selecting this unit.
    assert!(lru
        .candidates_to_fit_bounded(0, &Default::default(), 1, 1)
        .is_empty());
    assert!(!lru.candidate_is_current(&old));
    let newer = lru.candidates_to_fit(0, &Default::default()).pop().unwrap();
    assert!(lru.candidate_is_current(&newer));
    assert!(!lru.candidate_is_current(&old));
    drop(old);
    assert!(lru.candidate_is_current(&newer));

    let previous = lru
        .first_ownership_candidate(0..lru.ownership_admission_ceiling())
        .unwrap();
    let pin = lru.pin_guard(unit.clone()).unwrap();
    assert!(index.clear_page(&id, page));
    assert!(index.mark_page_allocated(&id, page, 8192));
    let replacement_pin = lru.pin_guard(unit.clone()).unwrap();
    drop(pin);
    assert!(!lru.candidate_is_current(&newer));
    assert!(!lru.stale_candidate_is_current(&previous));
    assert!(lru.candidates_to_fit(0, &Default::default()).is_empty());
    drop(replacement_pin);

    let last = lru.block_candidates(&id).pop().unwrap();
    let pin = lru.pin_guard(unit.clone()).unwrap();
    let position = index.entries.read().unwrap().slot(&id).unwrap();
    index.remove(&id);
    index.init_paged(id.clone(), 4096, 4096);
    index.mark_page_allocated(&id, page, 4096);
    assert_eq!(index.entries.read().unwrap().slot(&id), Some(position));
    let replacement_pin = lru.pin_guard(unit).unwrap();
    drop(pin);
    assert!(lru.candidates_to_fit(0, &Default::default()).is_empty());
    drop(replacement_pin);
    assert!(!lru.candidate_is_current(&last));
    let current = lru.block_candidates(&id).pop().unwrap();
    drop(last);
    assert!(lru.candidate_is_current(&current));
    drop(current);
    assert_eq!(index.compact.active_units(), 0);
    assert_eq!((lru.len(), lru.total_bytes()), (1, 4096));
}

#[test]
fn retained_page_tokens_do_not_touch_a_new_policy_admission() {
    let index = Arc::new(BlockIndex::new());
    let id = block(1);
    index.init_paged(id.clone(), 4096, 4096);
    index.mark_page_allocated(&id, PageIndex(0), 4096);
    let lru = index.restore_lru();
    let unit = CacheUnit::Page(id.clone(), PageIndex(0));
    let old = lru.insert(unit.clone(), 4096);
    let reader = index
        .page_reads_and_touch(&id, PageIndex(0), PageIndex(1))
        .unwrap();
    let life =
        crate::store::paged_store::lifecycle::PageLifecycle::with_index(index.clone(), false);
    let block = life.block(&id);
    for _ in 0..3 {
        lru.remove(&unit);
        let current = lru.insert(unit.clone(), 4096);
        let candidate = lru.block_candidates(&id).pop().unwrap();
        old.touch();
        assert!(
            lru.candidate_is_current(&candidate),
            "retired token reached a later admission"
        );
        current.touch();
        assert!(!lru.candidate_is_current(&candidate));
        assert!(
            block.claim_all_pages().is_none(),
            "policy generations must preserve existing page readers"
        );
    }
    reader.record_access_and_release(None);
    assert!(block.claim_all_pages().is_some());
}

#[test]
fn startup_attaches_policy_and_lifecycle_to_sparse_residents() {
    // Exercise both compact and sparse page tables, including zero-byte
    // allocations, absent pages, whole blocks, and data-path token touches.
    for pages in [256, 512] {
        let index = Arc::new(BlockIndex::new());
        let whole = block(1);
        index.commit_allocated(
            BlockMeta {
                id: whole.clone(),
                form: BlockForm::Whole,
                len: 17,
            },
            [(None, 4096)],
        );
        let paged = block(2);
        index.init_paged(
            paged.clone(),
            paged.block_size / pages,
            u64::from(paged.block_size),
        );
        index.mark_page_allocated(&paged, PageIndex(0), 0);
        index.mark_page_allocated(&paged, PageIndex(pages - 1), 8192);
        let lru = index.restore_lru();
        let lifecycle =
            crate::store::paged_store::lifecycle::PageLifecycle::with_index(index.clone(), true);
        for page in [0, pages - 1] {
            lifecycle
                .block(&paged)
                .register(PageIndex(page), None, 0, false);
        }
        assert_eq!(lru.len(), 3);
        assert_eq!(lru.total_bytes(), index.resident_bytes());
        assert_eq!(index.page_count(), 2);
        assert!(index
            .page_reads_and_touch(&paged, PageIndex(1), PageIndex(2))
            .is_none());
        let candidates = lru.block_candidates(&paged);
        assert_eq!(candidates.len(), 2);
        assert!(index
            .page_reads_and_touch(&paged, PageIndex(0), PageIndex(1))
            .is_some());
        // The first page reuses the template token, but its second-chance
        // bit must remain independent of every sibling's bit.
        for candidate in &candidates {
            assert_eq!(
                lru.candidate_is_current(candidate),
                candidate.unit == CacheUnit::Page(paged.clone(), PageIndex(pages - 1))
            );
        }
        assert!(index
            .page_reads_and_touch(&paged, PageIndex(pages - 1), PageIndex(pages))
            .is_some());
        assert!(candidates.iter().all(|c| !lru.candidate_is_current(c)));
        let candidate = lru.block_candidates(&whole).pop().unwrap();
        assert!(index.summary_and_touch(&whole).is_some());
        assert!(!lru.candidate_is_current(&candidate));
    }
}

#[test]
fn page_accounting_survives_recovery_replacement_and_duplicate_mutations() {
    let index = BlockIndex::new();
    let id = block(1);
    let mut present = PresentBitmap::new(id.page_count(4096));
    present.set(PageIndex(0));
    present.set(PageIndex(65));
    let recovered = BlockMeta {
        id: id.clone(),
        form: BlockForm::Paged {
            page_size: 4096,
            present,
        },
        len: u64::from(id.block_size),
    };
    index.commit(recovered.clone());
    index.commit(recovered);
    assert_eq!(index.page_count(), 2);
    assert!(!index.init_paged(id.clone(), 4096, u64::from(id.block_size)));
    assert!(!index.mark_page(&id, PageIndex(65)));
    assert!(!index.mark_page(&id, PageIndex(u32::MAX)));
    assert!(index.mark_page(&id, PageIndex(100)));
    assert_eq!(index.page_count(), 3);
    assert!(index.clear_page(&id, PageIndex(0)));
    assert!(!index.clear_page(&id, PageIndex(0)));
    assert_eq!(index.page_count(), 2);
    index.commit(whole_meta(id.clone(), u64::from(id.block_size)));
    assert_eq!(index.page_count(), 0);
    index.remove(&id);
    index.init_paged(id.clone(), 4096, u64::from(id.block_size));
    index.mark_page(&id, PageIndex(1));
    assert_eq!(index.page_count(), 1);
    index.remove(&id);
    index.remove(&id);
    assert_eq!(index.page_count(), 0);
}

#[test]
fn page_lookup_partial_pin_failure_releases_readers() {
    use crate::eviction::Lru;
    let idx = Arc::new(BlockIndex::new());
    let lru = Lru::new();
    let id = block(1);
    let life = crate::store::paged_store::lifecycle::PageLifecycle::with_index(idx.clone(), true);
    let block = life.block(&id);
    idx.init_paged(id.clone(), 4096, 8192);
    for p in 0..2 {
        let page = PageIndex(p);
        let unit = CacheUnit::Page(id.clone(), page);
        idx.mark_page(&id, page);
        idx.set_access(&unit, lru.insert(unit.clone(), 4096));
        block.register(page, Some(10), 10, false);
    }
    assert!(idx
        .page_reads_and_touch(&id, PageIndex(0), PageIndex(2))
        .is_some());
    let second = block.candidate(PageIndex(1)).unwrap();
    assert!(block.claim(&second, 100, None));
    assert!(idx
        .page_reads_and_touch(&id, PageIndex(0), PageIndex(2))
        .is_none());
    let first = block.candidate(PageIndex(0)).unwrap();
    assert!(
        block.claim(&first, 100, None),
        "partial range acquisition leaked the first pin"
    );
}

#[test]
fn standalone_clear_page_retires_only_the_removed_pages_readers() {
    let index = Arc::new(BlockIndex::new());
    let id = block(1);
    index.init_paged(id.clone(), 4096, 8192);
    for page in [PageIndex(0), PageIndex(1)] {
        index.mark_page_allocated(&id, page, 4096);
    }
    let _policy = index.restore_lru();
    let life = crate::store::paged_store::lifecycle::PageLifecycle::with_index(index.clone(), true);
    let block = life.block(&id);
    let old = index
        .page_reads_and_touch(&id, PageIndex(0), PageIndex(2))
        .unwrap();
    let overlapping = block.acquire(PageIndex(0)).unwrap();
    assert!(index.clear_page(&id, PageIndex(0)));
    assert!(index.mark_page_allocated(&id, PageIndex(0), 4096));
    let new = block.acquire(PageIndex(0)).unwrap();
    overlapping.record_access_and_release(Some(9));
    old.record_access_and_release(Some(10));
    assert_eq!(block.last_access(0), None);
    assert_eq!(block.last_access(1), Some(10));
    assert!(block.candidate(PageIndex(0)).is_none());
    assert!(block.candidate(PageIndex(1)).is_some());
    new.record_access_and_release(Some(20));
    assert_eq!(block.last_access(0), Some(20));
    assert!(block.candidate(PageIndex(0)).is_some());
}

#[test]
fn read_lookup_marks_only_the_requested_page_and_drops_retired_tokens() {
    use crate::eviction::Lru;
    let idx = Arc::new(BlockIndex::new());
    let lru = Lru::new();
    let id = block(1);
    idx.init_paged(id.clone(), 4096, 8192);
    let p0 = CacheUnit::Page(id.clone(), PageIndex(0));
    let p1 = CacheUnit::Page(id.clone(), PageIndex(1));
    for (unit, page) in [(&p0, PageIndex(0)), (&p1, PageIndex(1))] {
        idx.mark_page(&id, page);
        idx.set_access(unit, lru.insert(unit.clone(), 4096));
    }
    let life = crate::store::paged_store::lifecycle::PageLifecycle::with_index(idx.clone(), true);
    life.block(&id).register(PageIndex(0), None, 0, false);
    assert!(idx
        .page_reads_and_touch(&id, PageIndex(0), PageIndex(1))
        .is_some());
    assert_eq!(lru.evict_to_fit(4096), vec![p1.clone()]);
    idx.clear_page(&id, PageIndex(1));
    assert!(idx
        .read_entry(&id, |entry| {
            let IndexedUnits::Paged(pages) = &entry.units else {
                panic!("paged block")
            };
            pages
                .read()
                .unwrap()
                .get(&1)
                .is_none_or(|slot| !slot.unit.access.resident())
        })
        .unwrap());
    lru.remove(&p0);
    idx.clear_page(&id, PageIndex(0));
    idx.mark_page(&id, PageIndex(0));
    idx.set_access(&p0, lru.insert(p0.clone(), 4096));
    idx.mark_page(&id, PageIndex(1));
    idx.set_access(&p1, lru.insert(p1.clone(), 4096));
    // Ordinary metadata probes must not bias eviction.
    idx.presence(&id, PageIndex(0), PageIndex(1));
    assert_eq!(lru.evict_to_fit(4096), vec![p0]);
}

#[test]
fn whole_probe_preserves_whole_recency_without_heating_pages() {
    use crate::eviction::Lru;
    let idx = BlockIndex::new();
    let lru = Lru::new();
    assert!(!idx.is_whole_and_touch(&block(0)));
    let whole = CacheUnit::Whole(block(1));
    idx.commit(whole_meta(block(1), 4096));
    idx.set_access(&whole, lru.insert(whole.clone(), 4096));
    let paged = block(2);
    idx.init_paged(paged.clone(), 4096, 8192);
    let page = CacheUnit::Page(paged.clone(), PageIndex(0));
    idx.mark_page(&paged, PageIndex(0));
    idx.set_access(&page, lru.insert(page.clone(), 4096));

    assert!(idx.is_whole_and_touch(&block(1)));
    assert!(!idx.is_whole_and_touch(&paged));
    // The older whole block received a real touch; the newer page did not.
    assert_eq!(lru.evict_to_fit(4096), vec![page]);
}

#[test]
fn commit_lookup_and_byte_accounting() {
    let idx = BlockIndex::new();
    assert!(idx.is_empty());

    idx.commit(whole_meta(block(1), 1000));
    idx.commit(whole_meta(block(2), 2000));
    assert_eq!(idx.len(), 2);
    assert_eq!(idx.resident_bytes(), 3000);

    // Re-commit with a different length adjusts accounting by the delta.
    idx.commit(whole_meta(block(1), 1500));
    assert_eq!(idx.resident_bytes(), 3500);

    let m = idx.get(&block(2)).unwrap();
    assert_eq!(m.len, 2000);

    let removed = idx.remove(&block(1)).unwrap();
    assert_eq!(removed.len, 1500);
    assert_eq!(idx.resident_bytes(), 2000);
    assert!(idx.remove(&block(1)).is_none());
}

#[test]
fn presence_drives_hit_vs_miss() {
    let idx = BlockIndex::new();
    let id = block(7);

    // Unknown block.
    assert_eq!(
        idx.presence(&id, PageIndex(0), PageIndex(1)),
        Presence::Miss
    );

    // Whole block always a whole hit.
    idx.commit(whole_meta(id.clone(), 10));
    assert_eq!(
        idx.presence(&id, PageIndex(0), PageIndex(1)),
        Presence::Whole
    );

    // Paged block: pages absent -> miss, then present -> hit. Uses a fresh
    // id — `init_paged` deliberately does not downgrade an existing whole
    // entry, which is already fully resident.
    let id = block(8);
    let page_size = 256 * 1024;
    idx.init_paged(id.clone(), page_size, 256 << 20);
    assert_eq!(
        idx.presence(&id, PageIndex(0), PageIndex(2)),
        Presence::PageMiss
    );

    assert!(idx.mark_page(&id, PageIndex(0)));
    assert!(idx.mark_page(&id, PageIndex(1)));
    assert_eq!(idx.page_count(), 2);
    assert_eq!(
        idx.presence(&id, PageIndex(0), PageIndex(2)),
        Presence::PageHit
    );
    assert_eq!(
        idx.presence(&id, PageIndex(0), PageIndex(3)),
        Presence::PageMiss
    );

    // mark_page on a whole block is a no-op returning false.
    idx.commit(whole_meta(id.clone(), 10));
    assert!(!idx.mark_page(&id, PageIndex(0)));
}

#[test]
fn concurrent_update_and_read() {
    let idx = Arc::new(BlockIndex::new());
    let mut handles = Vec::new();
    for t in 0..8u64 {
        let idx = Arc::clone(&idx);
        handles.push(std::thread::spawn(move || {
            for n in 0..500u64 {
                let id = block(t * 1000 + n);
                idx.commit(whole_meta(id.clone(), 8));
                let _ = idx.presence(&id, PageIndex(0), PageIndex(1));
                let _ = idx.get(&id);
            }
        }));
    }
    for h in handles {
        h.join().unwrap();
    }
    assert_eq!(idx.len(), 8 * 500);
    assert_eq!(idx.resident_bytes(), 8 * 500 * 8);
}

#[test]
fn page_updates_only_lock_their_entry() {
    use std::sync::mpsc;
    use std::time::Duration;

    let index = Arc::new(BlockIndex::new());
    let busy = block(1);
    let other = block(2);
    index.init_paged(busy.clone(), 4096, 8192);
    index.init_paged(other.clone(), 4096, 8192);
    let lifecycle =
        crate::store::paged_store::lifecycle::PageLifecycle::with_index(index.clone(), true);
    index.enable_compact_policy(true);
    let busy_entry = index.entry(&busy).unwrap();
    let busy_guard = busy_entry.block.write().unwrap();
    // A directory reader must not prevent mutations to existing entries.
    let directory_guard = index.entries.read().unwrap();
    let (tx, rx) = mpsc::channel();
    std::thread::scope(|scope| {
        scope.spawn(|| {
            let page = PageIndex(0);
            assert!(!index.init_paged(other.clone(), 4096, 8192));
            assert!(index.mark_page_allocated(&other, page, 4096));
            lifecycle.block(&other).register(page, None, 0, false);
            assert!(index
                .page_reads_and_touch(&other, page, PageIndex(1))
                .is_some());
            assert_eq!(
                index.presence(&other, page, PageIndex(1)),
                Presence::PageHit
            );
            assert!(index.clear_page(&other, page));
            tx.send(()).unwrap();
        });
        let result = rx.recv_timeout(Duration::from_secs(5));
        drop(directory_guard);
        drop(busy_guard);
        result.expect("an unrelated entry or directory reader blocked page updates");
    });
    assert_eq!(index.resident_bytes(), 0);
    assert_eq!(index.page_count(), 0);
}

#[test]
fn entry_write_waiters_release_the_directory() {
    use std::sync::mpsc;
    use std::time::{Duration, Instant};

    for compact in [false, true] {
        let index = BlockIndex::new();
        let id = block(1);
        index.init_paged(id.clone(), 4096, 4096);
        if compact {
            index.enable_compact_policy(true);
        }
        let entry = index.entry(&id).unwrap();
        let guard = entry.block.write().unwrap();
        let (tx, rx) = mpsc::channel();
        std::thread::scope(|scope| {
            scope.spawn(|| index.mark_page_allocated(&id, PageIndex(0), 4096));
            // Directory + this test own two Arcs; the third proves the waiter
            // has completed its lookup before we try a structural mutation.
            let deadline = Instant::now() + Duration::from_secs(5);
            while Arc::strong_count(&entry) < 3 && Instant::now() < deadline {
                std::thread::yield_now();
            }
            let looked_up = Arc::strong_count(&entry) >= 3;
            scope.spawn(|| {
                index.commit_allocated(whole_meta(block(2), 8192), [(None, 8192)]);
                tx.send(index.remove(&block(2)).is_some()).unwrap();
            });
            let result = rx.recv_timeout(Duration::from_secs(5));
            drop(guard);
            assert!(looked_up, "page updater did not reach the entry lookup");
            assert!(result.expect("entry waiter retained the directory lock"));
        });
        assert_eq!(index.resident_bytes(), 4096);
        assert_eq!(index.page_count(), 1);
        assert_eq!(
            index.compact.totals(),
            if compact { (4096, 1) } else { (0, 0) }
        );
    }
}

#[test]
fn zero_allocation_presence_is_distinct_from_pending_and_policy_only_pages() {
    let index = Arc::new(BlockIndex::new());
    let id = block(1);
    index.init_paged(id.clone(), 4096, 4096);
    let life =
        crate::store::paged_store::lifecycle::PageLifecycle::with_index(index.clone(), false);
    let state = life.block(&id);
    state.register(PageIndex(0), None, 0, false);
    let lru = index.restore_lru();
    lru.insert(CacheUnit::Page(id.clone(), PageIndex(0)), 0);
    assert_eq!(
        index.presence(&id, PageIndex(0), PageIndex(1)),
        Presence::PageMiss
    );
    assert!(index.snapshot_units().is_empty());
    assert!(index
        .page_reads_and_touch(&id, PageIndex(0), PageIndex(1))
        .is_none());
    assert!(index.mark_page_allocated(&id, PageIndex(0), 0));
    assert!(index
        .page_reads_and_touch(&id, PageIndex(0), PageIndex(1))
        .is_some());
    assert_eq!(
        index.snapshot_units(),
        [(id.clone(), Some(PageIndex(0)), 0)]
    );
    assert!(index.clear_page(&id, PageIndex(0)));
    assert_eq!(
        index.presence(&id, PageIndex(0), PageIndex(1)),
        Presence::PageMiss
    );
    assert_eq!((index.page_count(), index.resident_bytes()), (0, 0));
    let BlockForm::Paged { present, .. } = index.get(&id).unwrap().form else {
        panic!()
    };
    assert_eq!(present.count(), 0);
}

#[test]
fn detached_retirement_refunds_charges_after_shared_pages_are_removed() {
    use std::time::{Duration, Instant};
    for (allocated, bind) in [(0, false), (0, true), (4096, true)] {
        let index = Arc::new(BlockIndex::new());
        let id = block(1);
        index.init_paged(id.clone(), 4096, 4096);
        index.mark_page_allocated(&id, PageIndex(0), allocated);
        let lru = index.restore_lru();
        let life =
            crate::store::paged_store::lifecycle::PageLifecycle::with_index(index.clone(), false);
        let _candidate = bind.then(|| {
            let state = life.block(&id);
            let candidate = state.candidate(PageIndex(0)).unwrap();
            assert!(state.claim(&candidate, 0, None));
            candidate
        });
        let entry = index.entry(&id).unwrap();
        let held = entry.block.read().unwrap();
        std::thread::scope(|scope| {
            let removal = scope.spawn(|| index.remove(&id));
            let deadline = Instant::now() + Duration::from_secs(5);
            while index.entry(&id).is_some() && Instant::now() < deadline {
                std::thread::yield_now();
            }
            let detached = index.entry(&id).is_none();
            if detached {
                lru.remove(&CacheUnit::Page(id.clone(), PageIndex(0)));
            }
            drop(held);
            assert!(detached);
            assert!(removal.join().unwrap().is_some());
        });
        assert_eq!(
            (index.len(), index.page_count(), index.resident_bytes()),
            (0, 0, 0)
        );
    }
}

#[test]
fn removal_releases_directory_before_retiring_and_allows_reinsertion() {
    use std::sync::mpsc;
    use std::time::{Duration, Instant};

    let index = Arc::new(BlockIndex::new());
    let id = block(1);
    let lifecycle =
        crate::store::paged_store::lifecycle::PageLifecycle::with_index(index.clone(), true);
    index.init_paged(id.clone(), 4096, 8192);
    index.mark_page_allocated(&id, PageIndex(0), 4096);
    let lru = index.restore_lru();
    let unit = CacheUnit::Page(id.clone(), PageIndex(0));
    assert!(lru.pin(&unit));
    let old = index.entry(&id).unwrap();
    let read_guard = old.block.read().unwrap();
    let (removed_tx, removed_rx) = mpsc::channel();
    let (inserted_tx, inserted_rx) = mpsc::channel();
    std::thread::scope(|scope| {
        let writer = scope.spawn(|| index.mark_page_allocated(&id, PageIndex(1), 4096));
        let deadline = Instant::now() + Duration::from_secs(5);
        while Arc::strong_count(&old) < 3 && Instant::now() < deadline {
            std::thread::yield_now();
        }
        let writer_waiting = Arc::strong_count(&old) >= 3;
        scope.spawn(|| removed_tx.send(index.remove(&id)).unwrap());
        let deadline = Instant::now() + Duration::from_secs(5);
        let detached = loop {
            if let Ok(entries) = index.entries.try_read() {
                if entries
                    .get(&id)
                    .is_some_and(|entry| entry.resident.is_none())
                {
                    break true;
                }
            }
            if Instant::now() >= deadline {
                break false;
            }
            std::thread::yield_now();
        };
        let inserted = if detached {
            scope.spawn(|| {
                index.commit_allocated(whole_meta(id.clone(), 8192), [(None, 8192)]);
                inserted_tx
                    .send((
                        index.get(&id).unwrap(),
                        index.resident_bytes(),
                        index.page_count(),
                    ))
                    .unwrap();
            });
            Some(inserted_rx.recv_timeout(Duration::from_secs(5)))
        } else {
            None
        };
        // Release the entry before assertions: on failure the remover must
        // still be able to finish so scope can join its threads.
        drop(read_guard);
        assert!(writer_waiting, "page writer did not retain the old entry");
        assert!(
            detached,
            "removal held the directory while waiting for an entry"
        );
        assert!(!writer.join().unwrap());
        let (meta, bytes, pages) = inserted.unwrap().expect("same-key insertion was blocked");
        assert!(matches!(meta.form, BlockForm::Whole));
        // The detached old page is still charged until retirement finishes.
        assert_eq!((bytes, pages), (4096 + 8192, 1));
        let removed = removed_rx
            .recv_timeout(Duration::from_secs(5))
            .unwrap()
            .unwrap();
        assert!(matches!(removed.form, BlockForm::Paged { .. }));
    });
    assert_eq!(lifecycle.checkpoint_work().dirty_summary(), (0, None));
    assert_eq!(lru.total_bytes(), 4096);
    assert!(lru.evict_to_fit(0).is_empty());
    lru.unpin(&unit);
    assert_eq!(lru.remove(&unit), Some(4096));
    assert!(lru.is_empty());
    assert!(old.block.read().unwrap().is_none());
    assert!(matches!(index.get(&id).unwrap().form, BlockForm::Whole));
    assert_eq!(
        (index.len(), index.resident_bytes(), index.page_count()),
        (1, 8192, 0)
    );
    assert!(index.remove(&id).is_some());
    assert_eq!(
        (index.len(), index.resident_bytes(), index.page_count()),
        (0, 0, 0)
    );
}

#[test]
fn shared_policy_survives_clear_and_whole_replacement() {
    let index = Arc::new(BlockIndex::new());
    let id = block(1);
    index.init_paged(id.clone(), 4096, 8192);
    index.mark_page_allocated(&id, PageIndex(0), 4096);
    let lru = index.restore_lru();
    let unit = CacheUnit::Page(id.clone(), PageIndex(0));
    assert!(lru.pin(&unit));
    assert!(index.clear_page(&id, PageIndex(0)));
    assert_eq!(index.resident_bytes(), 0);
    assert_eq!(lru.total_bytes(), 4096);
    assert!(lru.evict_to_fit(0).is_empty());
    lru.unpin(&unit);
    assert_eq!(lru.remove(&unit), Some(4096));
    assert!(index
        .legacy_pages(&id)
        .map(|pages| pages.read().unwrap().is_empty())
        .unwrap());
    index.remove(&id);
    assert!(index.entries.read().unwrap().is_empty());

    index.commit_allocated(whole_meta(id.clone(), 4096), [(None, 4096)]);
    let unit = CacheUnit::Whole(id.clone());
    let old = lru.insert(unit.clone(), 4096);
    assert!(lru.pin(&unit));
    index.commit_allocated(whole_meta(id.clone(), 8192), [(None, 8192)]);
    let new = lru.insert(unit.clone(), 8192);
    assert!(Arc::ptr_eq(old.clock(), new.clock()));
    index.set_access(&unit, new);
    assert_eq!(index.resident_bytes(), 8192);
    assert_eq!(lru.total_bytes(), 8192);
    assert!(lru.evict_to_fit(0).is_empty());
    index.remove(&id);
    lru.unpin(&unit);
    assert_eq!(lru.remove(&unit), Some(8192));
    assert!(index.entries.read().unwrap().is_empty());
}

#[test]
fn runtime_recovery_rebinds_a_reused_index_without_stale_policy_or_work() {
    let index = Arc::new(BlockIndex::new());
    let id = block(1);
    let unit = CacheUnit::Page(id.clone(), PageIndex(0));
    index.init_paged(id.clone(), 4096, 4096);
    index.mark_page_allocated(&id, PageIndex(0), 4096);
    let mut previous_clock = None;
    for _ in 0..2 {
        index.prepare_runtime_recovery();
        let lru = index.restore_lru();
        let life =
            crate::store::paged_store::lifecycle::PageLifecycle::with_index(index.clone(), true);
        life.block(&id).register(PageIndex(0), Some(10), 10, false);
        let access = index.policy_get(&unit).unwrap().access;
        if let Some(previous) = previous_clock {
            assert!(!Arc::ptr_eq(&previous, access.clock()));
        }
        previous_clock = Some(access.clock().clone());
        assert_eq!(lru.block_candidates(&id).len(), 1);
        assert_eq!(index.policy_block_get(&id).unwrap().units, 1);
        assert!(index
            .page_reads_and_touch(&id, PageIndex(0), PageIndex(1))
            .is_some());
        assert_eq!((index.resident_bytes(), index.page_count()), (4096, 1));
        lru.insert_with_policy(CacheUnit::Whole(block(2)), 8192, true);
    }
    index.prepare_runtime_recovery();
    assert!(index.policy_get(&CacheUnit::Whole(block(2))).is_none());
    assert!(!index.tracks_page_access());
    assert_eq!(index.len(), 1);
}

#[test]
fn policy_only_page_churn_releases_removed_nodes() {
    let index = Arc::new(BlockIndex::new());
    let lru = index.restore_lru();
    let id = block(1);
    lru.insert(CacheUnit::Page(id.clone(), PageIndex(0)), 4096);
    for page in 1..256 {
        let unit = CacheUnit::Page(id.clone(), PageIndex(page));
        lru.insert(unit.clone(), 4096);
        assert_eq!(lru.remove(&unit), Some(4096));
    }
    assert_eq!(lru.len(), 1);
    assert_eq!(
        index.entries.read().unwrap()[&id]
            .legacy
            .as_ref()
            .unwrap()
            .units
            .len(),
        1
    );
    lru.remove_block(&id);
    assert!(index.entries.read().unwrap().is_empty());
}

#[test]
fn policy_only_units_do_not_appear_in_residency() {
    let index = Arc::new(BlockIndex::new());
    let lru = index.restore_lru();
    let id = block(1);
    lru.insert_with_policy(CacheUnit::Whole(id.clone()), 4096, true);
    assert_eq!(
        (index.len(), index.resident_bytes(), index.page_count()),
        (0, 0, 0)
    );
    assert!(index.get(&id).is_none());
    let lifecycle =
        crate::store::paged_store::lifecycle::PageLifecycle::with_index(index.clone(), true);
    let block = lifecycle.block(&id);
    drop(block);
    // A lifecycle sweep must not discard the small-store admission.
    lifecycle.scan(&mut Default::default(), 1024, 100, Some(1), 1024);
    assert_eq!(lru.total_bytes(), 4096);
    assert_eq!(lru.block_candidates(&id).len(), 1);
    lru.remove_block(&id);
    assert!(lru.is_empty());
}

#[test]
fn replacement_and_removal_retire_retained_entries() {
    let index = BlockIndex::new();
    let id = block(1);
    index.init_paged(id.clone(), 4096, 8192);
    index.mark_page_allocated(&id, PageIndex(0), 4096);
    let old = index.entry(&id).unwrap();
    index.commit_allocated(whole_meta(id.clone(), 8192), [(None, 8192)]);
    assert!(old.block.read().unwrap().is_none());
    assert_eq!(index.resident_bytes(), 8192);
    assert_eq!(index.page_count(), 0);
    let replacement = index.entry(&id).unwrap();
    assert!(!Arc::ptr_eq(&old, &replacement));
    index.remove(&id);
    assert!(replacement.block.read().unwrap().is_none());
    index.init_paged(id.clone(), 4096, 8192);
    assert!(index.mark_page_allocated(&id, PageIndex(1), 4096));
    assert_eq!(index.resident_bytes(), 4096);
    assert_eq!(index.page_count(), 1);
}

#[test]
fn concurrent_page_updates_replacements_and_removals_preserve_accounting() {
    use std::sync::Barrier;

    let index = BlockIndex::new();
    let start = Barrier::new(10);
    std::thread::scope(|scope| {
        for worker in 0..10 {
            let index = &index;
            let start = &start;
            scope.spawn(move || {
                start.wait();
                for round in 0..500 {
                    // All threads contend on the same small set, including
                    // directory removal/recreation while page updates wait.
                    let id = block(round % 4);
                    if worker >= 8 {
                        // Borrowed readers keep membership stable while
                        // racing with entry updates and directory changes.
                        let _ = index.get(&id);
                        let _ = index.presence(&id, PageIndex(0), PageIndex(2));
                        let _ = index.is_whole_and_touch(&id);
                        continue;
                    }
                    match worker % 4 {
                        0 => {
                            index.init_paged(id.clone(), 256 * 1024, 256 << 20);
                            index.mark_page_allocated(&id, PageIndex(0), 4096);
                            index.mark_page_allocated(&id, PageIndex(1), 8192);
                        }
                        1 => {
                            index.clear_page(&id, PageIndex(0));
                            index.mark_page_allocated(&id, PageIndex(1), 4096);
                        }
                        2 => index.commit_allocated(whole_meta(id, 512), [(None, 4096)]),
                        _ => {
                            index.remove(&id);
                        }
                    }
                }
            });
        }
    });
    let units = index.snapshot_units();
    assert_eq!(
        index.resident_bytes(),
        units.iter().map(|(_, _, bytes)| bytes).sum::<u64>()
    );
    assert_eq!(
        index.page_count(),
        units.iter().filter(|(_, page, _)| page.is_some()).count() as u64
    );
    for n in 0..4 {
        index.remove(&block(n));
    }
    assert!(index.is_empty());
    assert_eq!(index.resident_bytes(), 0);
    assert_eq!(index.page_count(), 0);
}
