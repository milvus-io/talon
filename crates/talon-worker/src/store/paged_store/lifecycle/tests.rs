use super::checkpoint::CHECKPOINT_BATCH;
use super::*;
use crate::fs::page_access_shard::MAX_BYTES;
use crate::{fs::storage_address::disk_shard, meta::clock::AccessClock};
use std::collections::BTreeSet;
use std::sync::Barrier;
use talon_core::{Backend, ObjectId, Version};

fn id() -> BlockId {
    BlockId::new(
        ObjectId::new(Backend::S3, "bucket", "key"),
        0,
        131_072,
        Version::new("v1"),
    )
}

async fn check_mutation_gate_cleanup_under_registry_contention() {
    let life = PageLifecycle::new();
    let state = life.block(&id());
    let mut hash = DefaultHasher::new();
    state.id.hash(&mut hash);
    let directory = life.directory_gate(hash.finish()).write_owned().await;
    let mut pending = Box::pin(state.lock());
    assert!(futures::poll!(&mut pending).is_pending());
    let registry = life.gates.blocks.lock().await;
    let old = registry[&state.id].clone();
    assert_eq!(old.strong_count(), 1);

    // Schedule replacement ahead of the cleanup of the cancelled waiter.
    let mut replacement = Box::pin(state.lock());
    assert!(futures::poll!(&mut replacement).is_pending());
    drop(pending);
    assert_eq!(old.strong_count(), 0);
    drop(directory);
    drop(registry);
    let replacement = replacement.await;
    while Arc::strong_count(&life.gates) > 2 {
        talon_uring::sleep(std::time::Duration::from_millis(1)).await;
    }

    // Cleanup of the cancelled gate must leave the live replacement in
    // place. Completion of that mutation must also drop without waiting.
    let registry = life.gates.blocks.lock().await;
    assert!(Weak::ptr_eq(
        &registry[&state.id],
        &Arc::downgrade(&replacement._gate),
    ));
    drop(replacement);
    assert_eq!(registry[&state.id].strong_count(), 0);
    drop(registry);
    while !life.gates.blocks.lock().await.is_empty() {
        talon_uring::sleep(std::time::Duration::from_millis(1)).await;
    }
}

#[tokio::test]
async fn mutation_gate_cleanup_under_registry_contention() {
    talon_uring::timeout(
        std::time::Duration::from_secs(2),
        check_mutation_gate_cleanup_under_registry_contention(),
    )
    .await
    .unwrap();
}

#[test]
#[ignore = "requires native io_uring"]
fn native_mutation_gate_cleanup_under_registry_contention() {
    monoio::RuntimeBuilder::<monoio::IoUringDriver>::new()
        .enable_timer()
        .build()
        .unwrap()
        .block_on(async {
            let ring = talon_uring::LocalRing::enter();
            talon_uring::timeout(
                std::time::Duration::from_secs(2),
                check_mutation_gate_cleanup_under_registry_contention(),
            )
            .await
            .unwrap();
            ring.drain().await;
        });
}

fn sample(life: &PageLifecycle, id: &BlockId, membership: u64, full: bool) -> PageSnapshot {
    let slot = life.recovery_slots()[disk_shard(id)][0];
    life.checkpoint_snapshot(
        disk_shard(id),
        slot,
        full,
        membership,
        CheckpointLock::Wait,
        &mut { MAX_BYTES },
    )
    .unwrap()
    .unwrap()
}

#[test]
fn scan_metrics_accumulate_until_the_round_completes() {
    let mut cursor = ScanCursor::default();
    assert_eq!(cursor.record_batch(1.0, 7, false), None);
    assert_eq!(cursor.record_batch(2.0, 0, true), Some((3.0, 7)));
    assert_eq!(cursor.record_batch(0.5, 0, true), Some((0.5, 0)));
}

#[test]
fn packed_keys_preserve_on_disk_shards() {
    for offset in [0, 1, u64::MAX] {
        let mut id = id();
        id.offset = offset;
        assert_eq!(disk_shard(&id), disk_shard_key(&BlockKey::new(&id)));
    }
}

#[test]
fn fill_clears_an_aborted_claim_without_regressing_access_age() {
    let index = Arc::new(crate::BlockIndex::new());
    let life = PageLifecycle::with_index(index.clone(), true);
    let block = life.block(&id());
    let page = PageIndex(0);
    block.register_fixture(page, Some(20), 20, true);
    let candidate = block.candidate(page).unwrap();
    assert!(block.claim(&candidate, 40, None));
    block.abort(&candidate, 1);

    block.register(page, Some(10), 41, true);
    assert_eq!(block.last_access(page.0), Some(20));
    index
        .with_pages(&block.id, false, |slot, rows| {
            assert!(!rows.get(page.0).unwrap().retry_pending());
            assert_eq!(index.pending_pages(slot, Some(0), 1), (false, vec![]));
        })
        .unwrap();
    assert!(!block.claim(&candidate, 42, None));
    assert!(block.acquire(page).is_some());
}

#[test]
fn read_pin_and_delete_claim_have_one_winner() {
    let index = Arc::new(crate::BlockIndex::new());
    let life = PageLifecycle::with_index(index.clone(), true);
    let id = id();
    let block = life.block(&id);
    for _ in 0..128 {
        block.register_fixture(PageIndex(0), Some(10), 10, true);
        let candidate = block.candidate(PageIndex(0)).unwrap();
        let barrier = Barrier::new(2);
        std::thread::scope(|scope| {
            let read = scope.spawn(|| {
                barrier.wait();
                let held = block.acquire(PageIndex(0));
                barrier.wait();
                held
            });
            barrier.wait();
            let closed = block.claim(&candidate, 100, Some(10));
            barrier.wait();
            let held = read.join().unwrap();
            assert_ne!(closed, held.is_some());
            drop(held);
            if !closed {
                assert!(block.claim(&candidate, 100, Some(10)));
            }
            assert!(block.acquire(PageIndex(0)).is_none());
            assert!(index.clear_page(&id, PageIndex(0)));
            assert!(block.acquire(PageIndex(0)).is_none());
        });
    }
}

#[test]
fn sparse_pin_survives_row_moves_and_does_not_touch_reused_slots() {
    let index = Arc::new(crate::BlockIndex::new());
    let life = PageLifecycle::with_index(index.clone(), true);
    let id = id();
    let block = life.block(&id);
    let page = PageIndex(100_000);
    block.register_fixture(page, Some(10), 10, false);
    let stale = block.candidate(page).unwrap();
    let old_read = block.acquire(page).unwrap();
    for page_number in 0..700 {
        block.register_fixture(PageIndex(page_number), Some(10), 10, false);
    }
    assert!(!block.claim(&stale, 100, None));
    for page_number in 0..700 {
        assert!(index.clear_page(&id, PageIndex(page_number)));
    }
    assert!(!block.claim(&stale, 100, None));
    assert!(index.clear_page(&id, page));
    block.register_fixture(page, Some(20), 20, false);
    let reincarnated = block.acquire(page).unwrap();
    old_read.record_access_and_release(Some(99));
    assert_eq!(block.last_access(page.0), Some(20));
    assert!(block.claim_all_pages().is_none());
    index.remove(&id);
    block.register_fixture(page, Some(30), 30, false);
    reincarnated.record_access_and_release(Some(98));
    assert_eq!(block.last_access(page.0), Some(30));
    let fresh = block.candidate(page).unwrap();
    assert!(!block.claim(&stale, 100, None));
    assert!(block.claim(&fresh, 100, None));
}

#[test]
fn same_millisecond_success_invalidates_a_candidate_without_dirtying_ages() {
    let life = PageLifecycle::new();
    let id = id();
    let block = life.block(&id);
    let page = PageIndex(0);
    block.register_fixture(page, Some(10), 10, true);
    sample(&life, &id, 0, true).commit();
    let stale = block.candidate(page).unwrap();
    block
        .acquire(page)
        .unwrap()
        .record_access_and_release(Some(10));
    assert!(!block.claim(&stale, 100, None));
    assert_eq!(life.checkpoint_work().dirty_summary(), (0, None));
    let current = block.candidate(page).unwrap();
    assert!(!block.claim(&stale, 100, None));
    drop(block.acquire(page).unwrap());
    assert!(block.claim(&current, 100, None));
}

#[test]
fn checkpoint_recovers_access_completed_after_slot_selection() {
    for full in [true, false] {
        let life = PageLifecycle::new();
        let id = id();
        let block = life.block(&id);
        let shard = disk_shard(&id);
        let page = PageIndex(0);
        block.register_fixture(page, Some(10), 10, true);
        let clock = AccessClock::new();
        clock.set(100);
        let (_, generation, _) = life.checkpoint_start(shard);
        sample(&life, &id, generation, true).commit();
        block
            .acquire(page)
            .unwrap()
            .record_access_and_release(Some(clock.now()));
        let (ceiling, membership, _) = life.checkpoint_start(shard);
        let slot = if full {
            CheckpointInventory::gather(&life, shard, 1).take_shard(shard)[0] as usize
        } else {
            life.checkpoint_work()
                .checkpoint_dirty_slots(shard, &mut 0, ceiling, CheckpointLock::Wait)
                .unwrap()[0]
        };

        // A reader completes after the checkpointer selects the slot but
        // before it acquires the row lock and consumes the dirty age.
        clock.set(101);
        block
            .acquire(page)
            .unwrap()
            .record_access_and_release(Some(clock.now()));
        let snapshot = life
            .checkpoint_snapshot(shard, slot, full, membership, CheckpointLock::Wait, &mut {
                MAX_BYTES
            })
            .unwrap()
            .unwrap();
        assert_eq!(snapshot.replace, full);
        assert_eq!(snapshot.records, [(page.0, 101)]);
        snapshot.commit();
    }
}

#[tokio::test]
async fn full_checkpoint_replays_after_a_block_moves_into_a_later_slot() {
    use crate::fs::page_access_shard::{self, JournalState};

    let index = Arc::new(crate::BlockIndex::new());
    let life = PageLifecycle::with_index(index.clone(), true);
    let first = id();
    let shard = disk_shard(&first);
    let mut siblings = (1..).map(|offset| BlockId { offset, ..id() });
    let removed = siblings.find(|id| disk_shard(id) == shard).unwrap();
    let neighbor = siblings.find(|id| disk_shard(id) == shard).unwrap();
    let page = PageIndex(0);
    let block = life.block(&first);
    for (id, age) in [(&first, 10), (&removed, 11), (&neighbor, 12)] {
        life.block(id).register_fixture(page, Some(age), age, true);
    }
    let (_, membership, _) = life.checkpoint_start(shard);
    let slots = CheckpointInventory::gather(&life, shard, 1).take_shard(shard);
    assert_eq!(slots, &[0, 1, 2]);
    let clock = AccessClock::new();
    clock.set(100);
    let mut remaining_bytes = MAX_BYTES;
    let mut sample = |slot| {
        life.checkpoint_snapshot(
            shard,
            slot as usize,
            true,
            membership,
            CheckpointLock::Wait,
            &mut remaining_bytes,
        )
        .unwrap()
        .unwrap()
    };
    let before = sample(slots[0]);
    index.remove(&first).unwrap();
    index.remove(&removed).unwrap();
    block.register_fixture(page, Some(30), 30, true);
    let after = sample(slots[1]);
    assert_eq!(after.address, before.address);
    let mut samples = vec![before, after, sample(slots[2])];
    let dir = tempfile::tempdir().unwrap();
    let replay = || page_access_shard::load(dir.path(), shard, 16, clock.now()).unwrap();
    PageSnapshot::keep_latest(&mut samples);
    let state = JournalState::default();
    let bytes = page_access_shard::prepare(
        dir.path(),
        16,
        state,
        true,
        samples
            .iter()
            .map(|sample| (sample.address, sample.records.as_slice(), true)),
    )
    .unwrap();
    let (journal, _) = page_access_shard::flush(dir.path(), 16, state, true, bytes, None)
        .await
        .unwrap();
    life.checkpoint_work()
        .set_checkpoint_journal(shard, journal);
    for sample in samples {
        sample.commit();
    }
    life.checkpoint_work()
        .checkpoint_finished(shard, membership);
    let recovered = replay();
    assert!(!recovered.corrupt);
    assert_eq!(recovered.records.len(), 2);
    assert_eq!(
        recovered.records[&Address::standalone(&first)].records[&0],
        30
    );
    assert_eq!(
        recovered.records[&Address::standalone(&neighbor)].records[&0],
        12
    );
    assert!(
        life.checkpoint_start(shard).2,
        "late changes must stay dirty"
    );
}

#[test]
fn full_checkpoint_round_visits_the_directory_once() {
    const SLOT_COUNT: usize = 16_384;
    let life = PageLifecycle::new();
    for offset in 0..SLOT_COUNT {
        let id = BlockId {
            offset: offset as u64,
            block_size: 1,
            ..id()
        };
        life.block(&id)
            .register_fixture(PageIndex(0), Some(10), 10, true);
    }
    assert_eq!(life.checkpoint_inventory_work(), (0, 0));
    let mut inventory = CheckpointInventory::gather(&life, 0, SHARDS);
    let mut slots = BTreeSet::new();
    for shard in 0..SHARDS {
        for slot in inventory.take_shard(shard) {
            let block = life.recovery_block(slot as usize).unwrap();
            assert_eq!(disk_shard_key(&block.id), shard);
            assert!(slots.insert(slot));
        }
    }
    assert_eq!(slots.len(), SLOT_COUNT);
    let (visits, locks) = life.checkpoint_inventory_work();
    assert_eq!(locks, SLOT_COUNT / CHECKPOINT_BATCH);
    assert_eq!(visits, SLOT_COUNT);
    eprintln!(
        "full-round directory visits: old={}, current={visits}",
        SLOT_COUNT * SHARDS
    );
}

#[test]
fn catalog_delta_sampling_allows_independent_reads_between_batches() {
    use crate::store::catalog::{Operation, StoreKind};

    const PAGES: u32 = 65_536;
    const PAGE_SIZE: u32 = 4096;
    let mut id = id();
    id.block_size = PAGES * PAGE_SIZE;
    let neighbor = BlockId {
        offset: 1,
        ..id.clone()
    };
    let directory = Arc::new(RwLock::new(crate::index::access::Directory::default()));
    directory.write().unwrap().attach(PAGE_SIZE);
    let life = PageLifecycle::with_index(
        Arc::new(crate::BlockIndex::from_catalog(directory.clone())),
        true,
    );
    let block = life.block(&id);
    let cold = life.block(&neighbor);
    let shard = disk_shard(&id);
    {
        let mut directory = directory.write().unwrap();
        for (i, (id, count)) in [(&id, PAGES), (&neighbor, 1)].into_iter().enumerate() {
            let disk = DiskId::from_raw((disk_shard(id) as u64) << 56 | (i as u64 + 1));
            let len = u64::from(id.block_size);
            for page in 0..count {
                directory.apply(
                    id,
                    StoreKind::Paged,
                    &Operation::Put {
                        page,
                        len,
                        checksum: None,
                    },
                    disk,
                    Some(512),
                );
            }
        }
    }
    let (ceiling, membership, _) = life.checkpoint_start(shard);
    let slot = life
        .checkpoint_work()
        .checkpoint_dirty_slots(shard, &mut 0, ceiling, CheckpointLock::Wait)
        .unwrap()[0];
    let sample = |full| {
        life.checkpoint_snapshot(shard, slot, full, membership, CheckpointLock::Wait, &mut {
            MAX_BYTES
        })
    };
    sample(true).unwrap().unwrap().commit();
    block
        .acquire(PageIndex(0))
        .unwrap()
        .record_access_and_release(Some(10));

    let mut boundaries = 0;
    let delta = std::thread::scope(|scope| {
        let (start, wait) = std::sync::mpsc::channel();
        let (done, completed) = std::sync::mpsc::channel();
        scope.spawn(move || {
            wait.recv().unwrap();
            cold.acquire(PageIndex(0))
                .unwrap()
                .record_access_and_release(Some(11));
            done.send(()).unwrap();
        });
        life.sample_checkpoint(
            (shard, membership),
            slot,
            false,
            CheckpointLock::Wait,
            &mut { MAX_BYTES },
            || {
                boundaries += 1;
                if boundaries == 1 {
                    start.send(()).unwrap();
                    completed
                        .recv_timeout(std::time::Duration::from_secs(5))
                        .unwrap();
                    block
                        .acquire(PageIndex(PAGES - 1))
                        .unwrap()
                        .record_access_and_release(Some(12));
                    block
                        .acquire(PageIndex(0))
                        .unwrap()
                        .record_access_and_release(Some(13));
                }
            },
        )
        .unwrap()
        .unwrap()
    });
    assert_eq!(boundaries, PAGES as usize / CHECKPOINT_BATCH - 1);
    assert!(!delta.replace);
    assert_eq!(delta.records, vec![(0, 10), (PAGES - 1, 12)]);
    delta.commit();
    let next = sample(false).unwrap().unwrap();
    assert_eq!(next.records, vec![(0, 13)]);
    next.commit();
    eprintln!("{PAGES}-page delta: reader completed at first of {boundaries} lock boundaries");
}

#[test]
fn checkpoint_never_combines_pages_from_reused_slot_incarnations() {
    let index = Arc::new(crate::BlockIndex::new());
    let life = PageLifecycle::with_index(index.clone(), true);
    let id = id();
    let block = life.block(&id);
    let shard = disk_shard(&id);
    let last = PageIndex(CHECKPOINT_BATCH as u32);
    for page in 0..=last.0 {
        block.register_fixture(PageIndex(page), Some(10), 10, true);
    }
    let (ceiling, membership, _) = life.checkpoint_start(shard);
    let slot = life
        .checkpoint_work()
        .checkpoint_dirty_slots(shard, &mut 0, ceiling, CheckpointLock::Wait)
        .unwrap()[0];
    let sampled = life
        .sample_checkpoint(
            (shard, membership),
            slot,
            true,
            CheckpointLock::Wait,
            &mut { MAX_BYTES },
            || {
                index.remove(&id).unwrap();
                block.register_fixture(last, Some(30), 30, true);
            },
        )
        .unwrap();
    assert!(sampled.is_none());
    let (_, next, dirty) = life.checkpoint_start(shard);
    assert!(dirty);
    assert_eq!(life.recovery_slots()[shard], vec![slot]);
    let replacement = sample(&life, &id, next, false);
    assert!(replacement.replace);
    assert_eq!(replacement.records, vec![(last.0, 30)]);
    replacement.commit();
}

#[tokio::test]
async fn checkpoint_never_combines_catalog_disk_ids_in_a_reused_slot() {
    use crate::fs::page_access_shard::{self, JournalState};
    use crate::page_access_store::CacheRootLock;
    use crate::store::catalog::Catalog;
    use bytes::Bytes;

    const PAGE_SIZE: u32 = 16;
    let root = tempfile::tempdir().unwrap();
    let catalog = Catalog::open(Arc::new(CacheRootLock::acquire(root.path()).unwrap())).unwrap();
    catalog.register("paged", PAGE_SIZE).unwrap();
    let store = Arc::new(
        crate::PagedBlockStore::open(root.path().join("paged"), PAGE_SIZE)
            .unwrap()
            .with_catalog(catalog.clone(), "paged".into()),
    );
    let life = PageLifecycle::with_index(Arc::new(catalog.index(PAGE_SIZE)), true);
    let last = PageIndex(CHECKPOINT_BATCH as u32);
    let id = BlockId {
        block_size: (last.0 + 1) * PAGE_SIZE,
        ..id()
    };
    let len = u64::from(id.block_size);
    let payload = Bytes::from_static(&[1; PAGE_SIZE as usize]);
    let shard = disk_shard(&id);
    let block = life.block(&id);
    for page in (0..=last.0).map(PageIndex) {
        store
            .commit_page(&id, page, len, payload.clone())
            .await
            .unwrap();
        block
            .acquire(page)
            .unwrap()
            .record_access_and_release(Some(10));
    }
    let old_disk = catalog.disk_id("paged", &id).unwrap().unwrap();
    let dir = store
        .catalog_dir_for(&id)
        .unwrap()
        .parent()
        .unwrap()
        .to_owned();
    let (_, membership, _) = life.checkpoint_start(shard);
    let slot = life.recovery_slots()[shard][0];
    let base = sample(&life, &id, membership, true);
    let journal = JournalState::default();
    let bytes = page_access_shard::prepare(
        &dir,
        PAGE_SIZE,
        journal,
        true,
        [(base.address, base.records.as_slice(), true)].into_iter(),
    )
    .unwrap();
    let (journal, _) = page_access_shard::flush(&dir, PAGE_SIZE, journal, true, bytes, None)
        .await
        .unwrap();
    life.checkpoint_work()
        .set_checkpoint_journal(shard, journal);
    base.commit();
    life.checkpoint_work()
        .checkpoint_finished(shard, membership);
    block
        .acquire(PageIndex(0))
        .unwrap()
        .record_access_and_release(Some(20));

    let (life, id, new_disk) = tokio::task::spawn_blocking(move || {
        let rt = tokio::runtime::Handle::current();
        let mut replacement_disk = None;
        let sampled = life
            .sample_checkpoint(
                (shard, membership),
                slot,
                false,
                CheckpointLock::Wait,
                &mut { MAX_BYTES },
                || {
                    assert!(
                        replacement_disk.is_none(),
                        "the old cut must stop at the reused slot"
                    );
                    rt.block_on(async {
                        store.delete_block_async(&id).await.unwrap();
                        store
                            .commit_page(&id, last, len, payload.clone())
                            .await
                            .unwrap();
                    });
                    let disk = catalog.disk_id("paged", &id).unwrap().unwrap();
                    assert_ne!(disk, old_disk);
                    assert_eq!(life.recovery_slots()[shard], vec![slot]);
                    block
                        .acquire(last)
                        .unwrap()
                        .record_access_and_release(Some(30));
                    replacement_disk = Some(disk);
                },
            )
            .unwrap();
        assert!(sampled.is_none());
        (life, id, replacement_disk.unwrap())
    })
    .await
    .unwrap();
    // The old cut cannot consume either the removal or the replacement.
    assert!(life
        .checkpoint_work()
        .checkpoint_journal(shard, membership, CheckpointLock::Wait)
        .unwrap()
        .1
        .is_empty());
    life.checkpoint_work()
        .checkpoint_finished(shard, membership);
    let (_, membership, dirty) = life.checkpoint_start(shard);
    assert!(dirty);
    let (journal, removed) = life
        .checkpoint_work()
        .checkpoint_journal(shard, membership, CheckpointLock::Wait)
        .unwrap();
    assert_eq!(removed, [Address::Catalog(old_disk)]);
    let replacement = sample(&life, &id, membership, false);
    assert!(replacement.replace);
    assert_eq!(replacement.address, Address::Catalog(new_disk));
    assert_eq!(replacement.records, [(last.0, 30)]);
    let bytes = page_access_shard::prepare(
        &dir,
        PAGE_SIZE,
        journal,
        false,
        [
            (removed[0], &[][..], true),
            (replacement.address, replacement.records.as_slice(), true),
        ]
        .into_iter(),
    )
    .unwrap();
    let (journal, _) = page_access_shard::flush(&dir, PAGE_SIZE, journal, false, bytes, None)
        .await
        .unwrap();
    life.checkpoint_work()
        .set_checkpoint_journal(shard, journal);
    replacement.commit();
    life.checkpoint_work()
        .checkpoint_finished(shard, membership);
    let replay = page_access_shard::load(&dir, shard, PAGE_SIZE, 30).unwrap();
    assert!(!replay.corrupt);
    assert_eq!(replay.records.len(), 1);
    assert_eq!(
        replay.records[&Address::Catalog(new_disk)].records,
        [(last.0, 30)].into()
    );
    assert_eq!(life.checkpoint_work().checkpoint_backlog(), (0, 0));
}

#[test]
fn checkpoint_racing_read_and_fill_keeps_the_newest_ages() {
    for _ in 0..64 {
        let life = PageLifecycle::new();
        let id = id();
        let block = life.block(&id);
        let first = PageIndex(0);
        let second = PageIndex(100_000);
        let shard = disk_shard(&id);
        block.register_fixture(first, Some(10), 10, true);
        let (_, generation, _) = life.checkpoint_start(shard);
        sample(&life, &id, generation, true).commit();
        block
            .acquire(first)
            .unwrap()
            .record_access_and_release(Some(20));
        let reader = block.acquire(first).unwrap();
        let barrier = Barrier::new(2);
        std::thread::scope(|scope| {
            let update = scope.spawn(|| {
                barrier.wait();
                block.register_fixture(second, Some(40), 40, true);
                reader.record_access_and_release(Some(30));
            });
            barrier.wait();
            let snapshot = sample(&life, &id, generation, false);
            let records = snapshot.records.clone();
            snapshot.commit();
            update.join().unwrap();
            let mut persisted: BTreeMap<_, _> = records.into_iter().collect();
            if life.checkpoint_start(shard).2 {
                let retry = sample(&life, &id, generation, false);
                persisted.extend(retry.records.iter().copied());
                retry.commit();
            }
            assert_eq!(persisted.get(&first.0), Some(&30));
            assert_eq!(persisted.get(&second.0), Some(&40));
        });
    }
}

#[test]
fn failed_snapshot_retries_sampled_ages_without_regressing_a_new_touch() {
    let life = PageLifecycle::new();
    let id = id();
    let block = life.block(&id);
    let shard = disk_shard(&id);
    block.register_fixture(PageIndex(0), Some(10), 10, true);
    let (_, generation, _) = life.checkpoint_start(shard);
    sample(&life, &id, generation, true).commit();
    block
        .acquire(PageIndex(0))
        .unwrap()
        .record_access_and_release(Some(20));
    let failed = sample(&life, &id, generation, false);
    assert!(!failed.replace);
    assert_eq!(failed.records, vec![(0, 20)]);
    block
        .acquire(PageIndex(0))
        .unwrap()
        .record_access_and_release(Some(30));
    drop(failed);
    assert_eq!(life.checkpoint_work().dirty_summary(), (1, Some(20)));
    let retry = sample(&life, &id, generation, false);
    assert!(retry.replace);
    assert_eq!(retry.records, vec![(0, 30)]);
    retry.commit();
    block
        .acquire(PageIndex(0))
        .unwrap()
        .record_access_and_release(Some(25));
    block
        .acquire(PageIndex(0))
        .unwrap()
        .record_access_and_release(Some(30));
    assert_eq!(life.checkpoint_work().dirty_summary(), (0, None));

    block
        .acquire(PageIndex(0))
        .unwrap()
        .record_access_and_release(Some(40));
    let last = CHECKPOINT_BATCH as u32;
    for page in 1..=last {
        block.register_fixture(PageIndex(page), None, 40, true);
    }
    block
        .acquire(PageIndex(last))
        .unwrap()
        .record_access_and_release(Some(41));
    let slot = life.recovery_slots()[shard][0];
    let mut remaining_bytes = RECORD_HEADER + PAGE_BYTES;
    assert!(life
        .checkpoint_snapshot(
            shard,
            slot,
            false,
            generation,
            CheckpointLock::Wait,
            &mut remaining_bytes
        )
        .is_err());
    assert_eq!(life.checkpoint_work().dirty_summary(), (1, Some(40)));
    let retry = sample(&life, &id, generation, false);
    assert!(retry.replace);
    assert_eq!(retry.records, vec![(0, 40), (last, 41)]);
    retry.commit();
}

#[test]
fn late_tombstone_does_not_erase_a_recreated_blocks_checkpoint() {
    let index = Arc::new(crate::BlockIndex::new());
    let life = PageLifecycle::with_index(index.clone(), true);
    let id = id();
    let shard = disk_shard(&id);
    let block = life.block(&id);
    let page = PageIndex(0);
    block.register_fixture(page, Some(10), 10, true);
    let (_, old_membership, _) = life.checkpoint_start(shard);
    sample(&life, &id, old_membership, true).commit();
    life.checkpoint_work().set_checkpoint_journal(
        shard,
        crate::fs::page_access_shard::JournalState {
            generation: 1,
            full: false,
            ..Default::default()
        },
    );
    index.remove(&id);
    block.register_fixture(page, Some(30), 30, true);
    let concurrent = sample(&life, &id, old_membership, false);
    assert_eq!(concurrent.records, vec![(0, 30)]);
    concurrent.commit();
    life.checkpoint_work()
        .checkpoint_finished(shard, old_membership);
    let (_, membership, dirty) = life.checkpoint_start(shard);
    assert!(dirty);
    assert_eq!(
        life.checkpoint_work()
            .checkpoint_journal(shard, membership, CheckpointLock::Wait)
            .unwrap()
            .1,
        vec![Address::standalone(&id)]
    );
    let latest = sample(&life, &id, membership, false);
    assert!(latest.replace);
    assert_eq!(latest.records, vec![(0, 30)]);
    latest.commit();
    life.checkpoint_work()
        .checkpoint_finished(shard, membership);
    assert!(!life.checkpoint_start(shard).2);
}

#[test]
fn failed_empty_snapshot_and_detach_leave_a_tombstone() {
    let index = Arc::new(crate::BlockIndex::new());
    let life = PageLifecycle::with_index(index.clone(), true);
    let id = id();
    let shard = disk_shard(&id);
    let block = life.block(&id);
    let page = PageIndex(0);
    block.register_fixture(page, Some(10), 10, true);
    let (_, membership, _) = life.checkpoint_start(shard);
    sample(&life, &id, membership, true).commit();
    life.checkpoint_work().set_checkpoint_journal(
        shard,
        crate::fs::page_access_shard::JournalState {
            generation: 1,
            full: false,
            ..Default::default()
        },
    );
    index.clear_page(&id, page);
    let empty = sample(&life, &id, membership, false);
    assert!(empty.replace);
    assert!(!empty.resident);
    index.remove(&id);
    drop(empty);
    let (_, next, dirty) = life.checkpoint_start(shard);
    assert!(dirty);
    assert_eq!(
        life.checkpoint_work()
            .checkpoint_journal(shard, next, CheckpointLock::Wait)
            .unwrap()
            .1,
        vec![Address::standalone(&id)]
    );
}

#[test]
fn first_checkpoint_removal_and_bounded_tombstones_preserve_later_changes() {
    let index = Arc::new(crate::BlockIndex::new());
    let life = PageLifecycle::with_index(index.clone(), true);
    let id = id();
    let shard = disk_shard(&id);
    let block = life.block(&id);
    let page = PageIndex(0);
    block.register_fixture(page, None, 1, false);
    let (_, old, _) = life.checkpoint_start(shard);
    let in_flight = sample(&life, &id, old, true);
    index.remove(&id);
    life.checkpoint_work().set_checkpoint_journal(
        shard,
        crate::fs::page_access_shard::JournalState {
            generation: 1,
            full: false,
            ..Default::default()
        },
    );
    in_flight.commit();
    life.checkpoint_work().checkpoint_finished(shard, old);
    let (_, next, dirty) = life.checkpoint_start(shard);
    assert!(dirty);
    assert!(
        life.checkpoint_work()
            .checkpoint_journal(shard, next, CheckpointLock::Wait)
            .unwrap()
            .0
            .full
    );
    for _ in 0..9000 {
        block.register_fixture(page, None, 1, false);
        index.remove(&id);
    }
    let (_, flushed, _) = life.checkpoint_start(shard);
    assert!(
        life.checkpoint_work()
            .checkpoint_journal(shard, flushed, CheckpointLock::Wait)
            .unwrap()
            .0
            .full
    );
    assert!(life.checkpoint_work().removal_count(shard) <= 8192);
    life.checkpoint_work().checkpoint_finished(shard, flushed);
    block.register_fixture(page, None, 1, false);
    index.remove(&id);
    life.checkpoint_work().checkpoint_finished(shard, flushed);
    let (_, latest, dirty) = life.checkpoint_start(shard);
    assert!(dirty);
    let (journal, removed) = life
        .checkpoint_work()
        .checkpoint_journal(shard, latest, CheckpointLock::Wait)
        .unwrap();
    assert!(!journal.full);
    assert_eq!(removed, vec![Address::standalone(&id)]);
}

#[test]
fn untracked_pages_scan_only_retries_and_pending_cleanup() {
    let index = Arc::new(crate::BlockIndex::new());
    let life = PageLifecycle::with_index(index.clone(), false);
    let id = id();
    let block = life.block(&id);
    for page in (0..10_000).map(PageIndex) {
        block.register_fixture(page, Some(10), 10, false);
    }
    assert!(!block.hold_rows().read().unwrap().has_age_slots());
    let (_, clean) = life.scan(&mut ScanCursor::default(), 10, 100, None, 10);
    assert!(clean.completed);
    assert_eq!(clean.checked, 0);
    let page = PageIndex(9000);
    let candidate = block.candidate(page).unwrap();
    assert!(block.claim(&candidate, 100, None));
    block.abort(&candidate, 1);
    let (batch, report) = life.scan(&mut ScanCursor::default(), 10, 100, None, 10);
    assert_eq!(report.checked, 1);
    assert_eq!(batch[0].reason, 1);
    block
        .acquire(page)
        .unwrap()
        .record_access_and_release(Some(30));
    let (batch, clean) = life.scan(&mut ScanCursor::default(), 10, 100, None, 10);
    assert!(batch.is_empty());
    assert_eq!(clean.checked, 0);
    for page in (0..10_000).map(PageIndex) {
        assert!(index.clear_page(&id, page));
    }
    let (_, cleanup) = life.scan(&mut ScanCursor::default(), 10, 100, None, 10);
    assert_eq!(cleanup.empty.len(), 1);
    index.remove(&id);
    let (_, clean) = life.scan(&mut ScanCursor::default(), 10, 100, None, 10);
    assert!(clean.empty.is_empty());
    assert_eq!(life.checkpoint_work().dirty_summary(), (0, None));
}

#[test]
fn saturated_reader_count_never_produces_an_uncounted_guard() {
    let life = PageLifecycle::new();
    let block = life.block(&id());
    let page = PageIndex(0);
    block.register_fixture(page, None, 0, false);
    let mut readers: Vec<_> = (0..u16::MAX)
        .map(|_| block.acquire(page).unwrap())
        .collect();
    assert!(block.acquire(page).is_none());
    assert!(block.candidate(page).is_none());
    drop(readers.pop());
    readers.push(block.acquire(page).unwrap());
    drop(readers);
    assert!(block.candidate(page).is_some());
}

#[test]
fn idle_scan_resumes_at_the_next_page_and_refreshes_the_ceiling_each_round() {
    let life = PageLifecycle::new();
    let first = life.block(&id());
    for page in [PageIndex(0), PageIndex(1)] {
        first.register_fixture(page, Some(1), 1, false);
    }
    let mut cursor = ScanCursor::default();
    let (batch, report) = life.scan(&mut cursor, 1, 100, Some(10), 4);
    assert_eq!(batch[0].page, PageIndex(0));
    assert_eq!(report.checked, 1);
    assert!(!report.completed);
    drop(batch);

    let added = life.block(&BlockId { offset: 1, ..id() });
    added.register_fixture(PageIndex(0), Some(1), 1, false);
    let (batch, report) = life.scan(&mut cursor, 4, 100, Some(10), 4);
    assert_eq!(batch.len(), 1);
    assert_eq!(batch[0].page, PageIndex(1));
    assert_eq!(report.checked, 1);
    assert!(report.completed);
    drop(batch);

    let (batch, report) = life.scan(&mut cursor, 4, 100, Some(10), 4);
    assert_eq!(report.checked, 3);
    assert!(report.completed);
    assert!(batch.iter().any(|candidate| candidate.block.id == added.id));
}

#[test]
fn retry_scan_continues_past_a_full_batch_of_pinned_pages() {
    let life = PageLifecycle::with_index(Arc::new(crate::BlockIndex::new()), false);
    let block = life.block(&id());
    for page in (0..65).map(PageIndex) {
        block.register_fixture(page, None, 0, false);
        let candidate = block.candidate(page).unwrap();
        assert!(block.claim(&candidate, 0, None));
        block.abort(&candidate, 1);
    }
    let _readers: Vec<_> = (0..64)
        .map(|page| block.acquire(PageIndex(page)).unwrap())
        .collect();
    let mut cursor = ScanCursor::default();
    let (first, report) = life.scan(&mut cursor, 64, 0, None, 64);
    assert!(first.is_empty());
    assert_eq!(report.checked, 64);
    let (second, report) = life.scan(&mut cursor, 64, 0, None, 64);
    assert_eq!(report.checked, 1);
    assert_eq!(second.len(), 1);
    assert_eq!(second[0].page, PageIndex(64));
    assert!(report.completed);
}
