use super::super::{
    journal, AccessHandle, BlockId, IdleRecencyCursor, Location, Lru, SegmentFile, SmallKey,
    SmallObjectStore,
};
use super::*;
use crate::meta::clock::access_millis;
use std::path::Path;
use std::time::Duration;
use talon_core::{Backend, ObjectId, Version};

fn id(n: usize) -> BlockId {
    BlockId::new(
        ObjectId::new(Backend::S3, "bucket", format!("item-{n}")),
        0,
        1 << 20,
        Version::new("v1"),
    )
}

#[tokio::test]
async fn clocks_are_allocated_only_when_enabled_and_restore_persisted_ages() {
    fn untracked(root: &Path) -> (Arc<SmallObjectStore>, Arc<Lru>) {
        let store = Arc::new(
            SmallObjectStore::open(root.to_owned(), 128 << 10, 256 << 10, 16 << 20, None).unwrap(),
        );
        let index = Arc::new(crate::BlockIndex::new());
        let mut units = Vec::new();
        store.restore_policy_units(&index, &mut units, false);
        let policy = Arc::new(Lru::from_recovered(index, units, store.len(), false));
        store.bind_policy(policy.clone());
        (store, policy)
    }
    let root = tempfile::tempdir().unwrap();
    let age;
    {
        let (store, policy) = untracked(root.path());
        store
            .put(&id(1), Bytes::from_static(b"payload"))
            .await
            .unwrap();
        assert_eq!(store.access(&id(1)).unwrap().last_access(), 0);
        store.enable_access_tracking().unwrap();
        let access = store.access(&id(1)).unwrap();
        let indexed = policy
            .index()
            .policy_get(&crate::CacheUnit::Whole(id(1)))
            .unwrap()
            .access;
        assert!(Arc::ptr_eq(access.clock(), indexed.clock()));
        age = access_millis().saturating_sub(10_000);
        access.restore(age);
        store
            .put(&id(2), Bytes::from_static(b"payload"))
            .await
            .unwrap();
        assert!(store.access(&id(2)).unwrap().last_access() > 0);
        store.maintain(true).await.unwrap();
        store.checkpoint_access(None, None).await.unwrap();
    }
    let (store, policy) = untracked(root.path());
    assert_eq!(store.access(&id(1)).unwrap().last_access(), 0);
    assert_eq!(
        policy
            .index()
            .policy_get(&crate::CacheUnit::Whole(id(1)))
            .unwrap()
            .access
            .last_access(),
        0
    );
    store.enable_access_tracking().unwrap();
    assert_eq!(store.access(&id(1)).unwrap().last_access(), age);
    assert_eq!(
        policy
            .index()
            .policy_get(&crate::CacheUnit::Whole(id(1)))
            .unwrap()
            .access
            .last_access(),
        age
    );
}
fn open(root: &Path) -> Arc<SmallObjectStore> {
    open_with_policy(root).0
}
fn open_with_policy(root: &Path) -> (Arc<SmallObjectStore>, Arc<Lru>) {
    let store = Arc::new(
        SmallObjectStore::open(root.to_owned(), 128 << 10, 256 << 10, 16 << 20, None).unwrap(),
    );
    let mut units = Vec::new();
    let index = Arc::new(crate::BlockIndex::new());
    store.restore_policy_units(&index, &mut units, true);
    let policy = Arc::new(crate::Lru::from_recovered(index, units, store.len(), true));
    store.bind_policy(policy.clone());
    store.enable_access_tracking().unwrap();
    (store, policy)
}
async fn put(store: &Arc<SmallObjectStore>, id: &BlockId) -> AccessHandle {
    store.put(id, Bytes::from_static(b"payload")).await.unwrap();
    store.track_access(id).unwrap();
    store.access(id).unwrap()
}
async fn flush(store: &Arc<SmallObjectStore>) {
    store.checkpoint_access(None, None).await.unwrap();
}
fn log(root: &Path) -> HashMap<CacheUnit, u64> {
    let bytes = std::fs::read(root.join(LOG)).unwrap();
    let mut ages = HashMap::new();
    decode(&bytes[HEADER as usize..], &mut ages).unwrap();
    ages
}

fn open_compact(root: &Path) -> (Arc<SmallObjectStore>, Arc<Lru>) {
    let store = Arc::new(
        SmallObjectStore::open(root.to_owned(), 128 << 10, 256 << 10, 16 << 20, None).unwrap(),
    );
    let index = Arc::new(crate::BlockIndex::new());
    let mut units = Vec::new();
    store.restore_policy_units(&index, &mut units, false);
    assert!(units.is_empty());
    store.init_recency();
    let policy = Arc::new(Lru::from_recovered(index, units, store.len(), true));
    store.bind_policy(policy.clone());
    store.enable_access_tracking().unwrap();
    (store, policy)
}

fn compact_age(store: &SmallObjectStore, key: &BlockId) -> u64 {
    store.compact_access_age(key)
}

fn set_log_bytes(journal: &journal::Journal, bytes: u64) {
    journal.record_access_recovery(DiskState {
        log_bytes: Some(bytes),
        ..journal.access_state()
    });
}

fn set_compact_age(store: &SmallObjectStore, key: &BlockId, age: u64) {
    store.packed_access_time(&key.view(), Some(age));
}

#[tokio::test]
async fn compact_access_does_not_persist_ages_for_unacknowledged_addresses() {
    let dir = tempfile::tempdir().unwrap();
    let wal = dir.path().join("metadata/journal.00000000000000000001");
    let key = id(1);
    let cold = access_millis() - 30_000;
    let (lost_address, durable_wal_len) = {
        let (store, _) = open_compact(dir.path());
        let durable_wal_len = std::fs::metadata(&wal).unwrap().len();
        store.put(&key, Bytes::from_static(b"old")).await.unwrap();
        let loc = store.lookup_entry(&key).unwrap().unwrap();
        set_compact_age(&store, &key, cold);
        // Model application precedes the durable ack. Simulate that window.
        store
            .journal
            .append(
                journal::Event::Flush {
                    segment: loc.segment,
                    durable_end: loc.offset + loc.stored_len(),
                },
                false,
            )
            .await
            .unwrap();
        flush(&store).await;
        assert_eq!(
            std::fs::metadata(dir.path().join(FILE)).unwrap().len(),
            HEADER + 12
        );
        store.track_access(&key).unwrap();
        flush(&store).await;
        assert!(compact::read_log(dir.path()).is_empty());
        ((loc.segment, loc.offset), durable_wal_len)
    };

    talon_journal::JournalService::wait_for_retiring(dir.path()).unwrap();
    // Model power loss of both the WAL tail and the new payload directory
    // entries, while the independently synced access files survive.
    std::fs::OpenOptions::new()
        .write(true)
        .open(&wal)
        .unwrap()
        .set_len(durable_wal_len)
        .unwrap();
    for shard in std::fs::read_dir(dir.path().join("data")).unwrap() {
        std::fs::remove_dir_all(shard.unwrap().path()).unwrap();
    }
    let replacement = id(2);
    {
        let (store, _) = open_compact(dir.path());
        assert!(!store.contains(&key));
        store
            .put(&replacement, Bytes::from_static(b"new"))
            .await
            .unwrap();
        let loc = store.lookup_entry(&replacement).unwrap().unwrap();
        assert_eq!((loc.segment, loc.offset), lost_address);
        store.maintain(true).await.unwrap();
    }
    let (store, _) = open_compact(dir.path());
    assert!(compact_age(&store, &replacement) > cold);
}

#[tokio::test]
async fn compact_access_relocation_keeps_durable_ages_through_log_repair_or_failure() {
    use std::io::Write;

    for scenario in [
        "torn",
        "missing",
        "stale",
        "open-failure",
        "sync-failure",
        "missing-sync-failure",
        "allocation-retry",
    ] {
        let dir = tempfile::tempdir().unwrap();
        let key = id(3);
        let cold = access_millis() - 30_000;
        let log = dir.path().join(LOG);
        let source;
        {
            let (store, policy) = open_compact(dir.path());
            for n in 0..6 {
                store
                    .put(&id(n), Bytes::from(vec![n as u8; 48 << 10]))
                    .await
                    .unwrap();
            }
            store.maintain(true).await.unwrap();
            source = store.lookup_entry(&key).unwrap().unwrap().segment;
            set_compact_age(&store, &key, cold);
            flush(&store).await;
            for n in 0..3 {
                store.delete(&id(n)).await.unwrap();
                policy.remove(&CacheUnit::Whole(id(n)));
            }
        }
        match scenario {
            "torn" => {
                let mut tail = [0; 96];
                tail[..4].copy_from_slice(&120_u32.to_le_bytes());
                std::fs::OpenOptions::new()
                    .append(true)
                    .open(&log)
                    .unwrap()
                    .write_all(&tail)
                    .unwrap();
            }
            "missing" | "missing-sync-failure" => std::fs::remove_file(&log).unwrap(),
            "stale" => {
                let mut bytes = std::fs::read(&log).unwrap();
                bytes[8..16].copy_from_slice(&99u64.to_le_bytes());
                std::fs::write(&log, bytes).unwrap();
            }
            _ => {}
        }
        let (store, _) = open_compact(dir.path());
        assert_eq!(compact_age(&store, &key), cold, "{scenario}");
        if scenario == "torn" {
            let unchanged = std::fs::read(&log).unwrap();
            let journal_position = || {
                (
                    store.journal.next.load(Ordering::Relaxed),
                    store.journal.catalog().applied_lsn(),
                )
            };
            let before = journal_position();
            let budget = crate::background::BackgroundBudget::new(&Default::default());
            assert!(!store
                .maintain_with_budget(false, Some(budget.clone()))
                .await
                .unwrap());
            assert_eq!(budget.charged_bytes(), 0);
            assert_eq!(journal_position(), before);
            assert!(store.streams()[0]
                .state
                .lock()
                .await
                .compaction_deletes
                .is_none());
            assert_eq!(std::fs::read(&log).unwrap(), unchanged);
            assert_eq!(store.journal.access_state().log_bytes, None);

            // Routine maintenance ranks by age. The older, partially live
            // source must not prevent reclaiming this younger empty segment.
            let younger = store.lookup_entry(&id(5)).unwrap().unwrap().segment;
            assert!(younger > source);
            store.delete(&id(5)).await.unwrap();
            assert!(store.maintain(false).await.unwrap());
            let stream = &store.streams()[0];
            assert!(!stream.state.lock().await.segments.contains_key(&younger));
            assert_eq!(store.lookup_entry(&key).unwrap().unwrap().segment, source);
            assert_eq!(std::fs::read(&log).unwrap(), unchanged);
            flush(&store).await;
        }
        if scenario.ends_with("failure") {
            let saved = log.with_extension("saved");
            if scenario == "open-failure" {
                std::fs::rename(&log, &saved).unwrap();
            } else {
                store
                    .journal
                    .control
                    .access
                    .fail_access_sync
                    .store(true, Ordering::Relaxed);
            }
            assert!(!store.maintain(false).await.unwrap(), "{scenario}");
            assert_eq!(store.lookup_entry(&key).unwrap().unwrap().segment, source);
            assert_eq!(compact_age(&store, &key), cold, "{scenario}");
            if scenario == "missing-sync-failure" {
                let disk = store.journal.access_state();
                assert_eq!(disk.log_bytes, Some(HEADER));
            }
            if scenario == "open-failure" {
                std::fs::rename(saved, &log).unwrap();
            } else {
                let other = id(4);
                assert_eq!(store.lookup_entry(&other).unwrap().unwrap().segment, source);
                store.delete(&other).await.unwrap();
            }
        }
        if scenario == "allocation-retry" {
            store.journal.fail_next_access_allocation_sample();
        }
        assert!(store.maintain(false).await.unwrap(), "{scenario}");
        assert_ne!(store.lookup_entry(&key).unwrap().unwrap().segment, source);
        assert!(!compact::read_log(dir.path()).is_empty(), "{scenario}");
        assert!(
            store.journal.access_state().log_bytes.is_some(),
            "{scenario}"
        );
        if scenario == "allocation-retry" {
            let journal = &store.journal;
            assert!(journal.access_allocation_sample_pending());
            let translated = std::fs::read(&log).unwrap();
            flush(&store).await;
            assert_eq!(std::fs::read(&log).unwrap(), translated);
            assert!(!journal.access_allocation_sample_pending());
            assert_eq!(
                journal.access_allocated_bytes(),
                allocated(dir.path()).unwrap()
            );
        }
        drop(store);

        // Reopening must select the destination and its translated ages.
        let (reopened, _) = open_compact(dir.path());
        assert_ne!(
            reopened.lookup_entry(&key).unwrap().unwrap().segment,
            source
        );
        assert_eq!(compact_age(&reopened, &key), cold, "{scenario}");
        assert!(
            reopened.journal.access_state().log_bytes.is_some(),
            "{scenario}"
        );
    }
}

#[tokio::test]
async fn access_file_lengths_survive_checkpoint_and_reopen() {
    for compact in [false, true] {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path();
        let mut bytes = 0;
        for name in [SNAPSHOT_TEMP, LOG_TEMP] {
            let path = root.join(name);
            std::fs::write(&path, vec![1; 65537]).unwrap();
            bytes += std::fs::metadata(&path).unwrap().len();
        }
        assert_eq!(allocated(root).unwrap(), bytes);
        let reopen = || {
            if compact {
                open_compact(root).0
            } else {
                open(root)
            }
        };
        let store = reopen();
        assert!(!root.join(SNAPSHOT_TEMP).exists());
        assert!(!root.join(LOG_TEMP).exists());
        assert_eq!(store.journal.access_allocated_bytes(), 0);
        put(&store, &id(1)).await;
        store.maintain(true).await.unwrap();
        flush(&store).await;
        let lengths = || {
            std::fs::read_dir(root)
                .unwrap()
                .map(Result::unwrap)
                .filter(|entry| entry.file_name().as_encoded_bytes().starts_with(b"access."))
                .map(|entry| entry.metadata().unwrap())
                .filter(|meta| meta.is_file())
                .map(|meta| meta.len())
                .sum::<u64>()
        };
        assert_ne!(lengths() % 512, 0);
        assert_eq!(store.journal.access_allocated_bytes(), lengths());
        drop(store);
        let store = reopen();
        assert_eq!(store.journal.access_allocated_bytes(), lengths());
    }
}

#[tokio::test]
async fn compact_generation_rollover_never_revives_the_preceding_log() {
    for generation in [u64::MAX - 1, u64::MAX] {
        for has_base in [false, true] {
            let dir = tempfile::tempdir().unwrap();
            let root = dir.path();
            let key = id(1);
            {
                let (store, _) = open_compact(root);
                store
                    .put(&key, Bytes::from_static(b"payload"))
                    .await
                    .unwrap();
                store.maintain(true).await.unwrap();
                flush(&store).await;
                store.track_access(&key).unwrap();
                flush(&store).await;
            }
            let old_log = root.join(LOG);
            let mut bytes = std::fs::read(&old_log).unwrap();
            bytes[8..HEADER as usize].copy_from_slice(&generation.to_le_bytes());
            std::fs::write(&old_log, &bytes).unwrap();
            let base = root.join(FILE);
            if has_base {
                let mut snapshot = std::fs::read(&base).unwrap();
                snapshot[8..HEADER as usize].copy_from_slice(&generation.to_le_bytes());
                std::fs::write(&base, snapshot).unwrap();
            } else {
                std::fs::remove_file(&base).unwrap();
            }

            let (store, _) = open_compact(root);
            assert_eq!(store.journal.has_access_base(), has_base);
            let cold = access_millis() - 20_000;
            set_compact_age(&store, &key, cold);
            store.journal.force_access_snapshot();
            let expected = generation.checked_add(1).unwrap_or(1);
            // Stop after publishing the base but before replacing the old log.
            std::fs::create_dir(root.join(LOG_TEMP)).unwrap();
            assert!(store.checkpoint_access(None, None).await.is_err());
            assert_eq!(store.journal.access_state().generation, expected);
            assert_eq!(std::fs::read(&old_log).unwrap(), bytes);
            std::fs::remove_dir(root.join(LOG_TEMP)).unwrap();
            drop(store);

            let (reopened, _) = open_compact(root);
            assert_eq!(compact_age(&reopened, &key), cold);
            reopened.journal.force_access_snapshot();
            flush(&reopened).await;
            let next = expected.checked_add(1).unwrap_or(1);
            assert_eq!(reopened.journal.access_state().generation, next);
            assert!(compact::read_log(root).is_empty());
        }
    }
}

#[tokio::test]
async fn compact_log_read_errors_start_fresh_without_editing_the_unverified_log() {
    use std::io::Read;

    struct ReadFault {
        data: std::io::Cursor<Vec<u8>>,
        remaining: usize,
    }
    impl Read for ReadFault {
        fn read(&mut self, buffer: &mut [u8]) -> io::Result<usize> {
            if self.remaining == 0 {
                // Even an I/O error with this kind is distinct from a
                // checksum or length failure that the decoder observed.
                return Err(io::ErrorKind::InvalidData.into());
            }
            let limit = buffer.len().min(self.remaining);
            let n = self.data.read(&mut buffer[..limit])?;
            self.remaining -= n;
            Ok(n)
        }
    }

    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    let (store, _) = open_compact(root);
    let first = id(1);
    let second = id(2);
    let cold = access_millis() - 30_000;
    for key in [&first, &second] {
        store
            .put(key, Bytes::from_static(b"payload"))
            .await
            .unwrap();
        set_compact_age(&store, key, cold);
    }
    store.maintain(true).await.unwrap();
    flush(&store).await;
    set_compact_age(&store, &first, cold + 100);
    store.track_access(&first).unwrap();
    flush(&store).await;
    let first_age = compact_age(&store, &first);
    let first_end = std::fs::metadata(root.join(LOG)).unwrap().len() as usize;
    store.track_access(&second).unwrap();
    flush(&store).await;
    let good_log = std::fs::read(root.join(LOG)).unwrap();
    drop(store);

    for at in [0, first_end + 1] {
        let (store, _) = open_compact(root);
        store.journal.restore_compact_access(|_| {
            Ok(Some(ReadFault {
                data: std::io::Cursor::new(good_log.clone()),
                remaining: at,
            }))
        });
        assert_eq!(
            compact_age(&store, &first),
            store.journal.catalog().recency_started()
        );
        assert!(!store.journal.has_access_base());
        assert_eq!(store.journal.relocation_bytes(2), 0);
        assert_eq!(std::fs::read(root.join(LOG)).unwrap(), good_log);
    }

    let mut damaged = good_log;
    damaged[first_end + 4] ^= 1; // checksum, after the first verified frame
    std::fs::write(root.join(LOG), &damaged).unwrap();
    let (store, _) = open_compact(root);
    assert_eq!(compact_age(&store, &first), first_age);
    assert_eq!(compact_age(&store, &second), cold);
    assert!(store.journal.has_access_base());
    assert_eq!(store.journal.access_state().log_bytes, None);
    assert_eq!(std::fs::read(root.join(LOG)).unwrap(), damaged);
    flush(&store).await;
    assert!(compact::read_log(root).is_empty());
}

#[tokio::test]
async fn compact_generation_reset_retries_header_io_lazily() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    let key = id(1);
    {
        let (store, _) = open_compact(root);
        store
            .put(&key, Bytes::from_static(b"payload"))
            .await
            .unwrap();
        store.maintain(true).await.unwrap();
        flush(&store).await;
    }
    let prior_base = std::fs::read(root.join(FILE)).unwrap();
    let log = root.join(LOG);
    std::fs::remove_file(&log).unwrap();
    std::fs::create_dir(&log).unwrap(); // opening succeeds, reading fails
    let (store, _) = open_compact(root);
    assert!(!store.journal.has_access_base());
    assert!(store.checkpoint_access(None, None).await.is_err());
    assert_eq!(std::fs::read(root.join(FILE)).unwrap(), prior_base);
    assert!(log.is_dir());
    std::fs::remove_dir(&log).unwrap();
    std::fs::write(&log, header(b"TLSL0002", u64::MAX)).unwrap();
    flush(&store).await;
    assert_eq!(store.journal.access_state().generation, 1);
    assert!(compact::read_log(root).is_empty());
}

#[tokio::test]
async fn clean_compact_delta_retries_a_failed_allocation_sample() {
    let dir = tempfile::tempdir().unwrap();
    let (store, _) = open_compact(dir.path());
    let journal = &store.journal;
    journal.fail_next_access_allocation_sample();
    assert_eq!(
        store
            .checkpoint_access(None, None)
            .await
            .unwrap_err()
            .to_string(),
        "injected access stat failure"
    );
    let state = journal.access_state();
    assert!(!state.full);
    let actual = allocated(dir.path()).unwrap();
    assert!(actual > journal.access_allocated_bytes());
    flush(&store).await;
    assert_eq!(journal.access_allocated_bytes(), actual);
    assert_eq!(journal.access_state().generation, state.generation);
    assert_eq!(journal.access_state().log_bytes, state.log_bytes);
}

#[tokio::test]
async fn stopped_delta_exits_while_the_log_writer_is_still_held() {
    use std::time::Duration;

    let dir = tempfile::tempdir().unwrap();
    let (store, _) = open_compact(dir.path());
    let key = id(1);
    store
        .put(&key, Bytes::from_static(b"payload"))
        .await
        .unwrap();
    store.maintain(true).await.unwrap();
    flush(&store).await;
    store.track_access(&key).unwrap();
    let journal = &store.journal;
    // A previous stat failure leaves a sample pending for the flush wrapper.
    journal
        .with_access_log_writer_held(async {
            let budget = crate::background::BackgroundBudget::new(&talon_core::WorkerConfig {
                background_io_concurrency: 1,
                background_io_max_mb_per_sec: 0,
                ..Default::default()
            });
            let (stop, stopped) = watch::channel(false);
            let handle = store.clone();
            let grant = budget.clone();
            let checkpoint =
                tokio::spawn(
                    async move { handle.checkpoint_access(Some(grant), Some(&stopped)).await },
                );
            let wait = Duration::from_secs(2);
            tokio::time::timeout(wait, async {
                while budget.available_io() != 0 {
                    tokio::task::yield_now().await;
                }
            })
            .await
            .unwrap();
            stop.send_replace(true);
            let error = tokio::time::timeout(wait, checkpoint)
                .await
                .unwrap()
                .unwrap()
                .unwrap_err();
            assert_eq!(error.kind(), io::ErrorKind::Interrupted);
        })
        .await;
    assert!(journal.access_allocation_sample_pending());
}

#[tokio::test]
async fn compact_shutdown_saves_a_clean_delta_and_bounds_io_admission() {
    use std::time::Duration;

    let dir = tempfile::tempdir().unwrap();
    let (store, _) = open_compact(dir.path());
    let key = id(1);
    store
        .put(&key, Bytes::from_static(b"payload"))
        .await
        .unwrap();
    store.maintain(true).await.unwrap();
    set_compact_age(&store, &key, access_millis() - 20_000);
    flush(&store).await;
    assert!(!store.journal.access_state().full);
    store.track_access(&key).unwrap();
    let age = compact_age(&store, &key);
    let budget = crate::background::BackgroundBudget::new(&talon_core::WorkerConfig {
        background_io_concurrency: 1,
        background_io_max_mb_per_sec: 0,
        ..Default::default()
    });
    store
        .checkpoint_access_on_shutdown(
            Some(budget.clone()),
            TokioInstant::now() + Duration::from_secs(1),
        )
        .await
        .unwrap();
    let state = store.journal.access_state();
    assert!(!state.full);
    assert_eq!(budget.charged_bytes(), state.log_bytes.unwrap() - HEADER);
    assert_eq!(compact::read_log(dir.path())[0].2, age);

    store.track_access(&key).unwrap();
    let _io = budget.io().await;
    let error = store
        .checkpoint_access_on_shutdown(
            Some(budget.clone()),
            TokioInstant::now() + Duration::from_millis(20),
        )
        .await
        .unwrap_err();
    assert_eq!(error.kind(), io::ErrorKind::Interrupted);
    let stopped = store.journal.access_state();
    assert!(stopped.full);
    assert_eq!(stopped.log_bytes, state.log_bytes);
    assert_eq!(compact::read_log(dir.path()).len(), 1);
    drop(store);
    let (reopened, _) = open_compact(dir.path());
    assert_eq!(compact_age(&reopened, &key), age);
}

#[tokio::test]
async fn compact_delta_keeps_its_durable_prefix_on_byte_bound_or_scheduler_stop() {
    use std::time::Duration;

    let dir = tempfile::tempdir().unwrap();
    let (store, _) = open_compact(dir.path());
    let rows = 24_000;
    let first = id(0);
    let last = id(rows - 1);
    let cold = access_millis() - 30_000;
    for n in rows..rows + 6 {
        store
            .put(&id(n), Bytes::from(vec![0; 48 << 10]))
            .await
            .unwrap();
    }
    for n in 0..rows {
        store.put(&id(n), Bytes::from_static(b"x")).await.unwrap();
    }
    store.maintain(true).await.unwrap();
    let touch_all = || {
        for n in 0..rows {
            store.track_access(&id(n)).unwrap();
        }
    };
    let assert_prefix = || {
        let state = store.journal.access_state();
        let persisted = compact::read_log(dir.path());
        assert!(state.full);
        assert_eq!(
            state.log_bytes.unwrap(),
            std::fs::metadata(dir.path().join(LOG)).unwrap().len()
        );
        assert!(!persisted.is_empty());
        assert!(persisted.len() < rows);
        state.log_bytes.unwrap() - HEADER
    };
    flush(&store).await;
    touch_all();
    let cap = (WRITE_BYTES + 8 * 1024) as u64;
    let deadline = TokioInstant::now() + Duration::from_secs(5);
    let error = store
        .flush_access(
            None,
            Flush::Shutdown {
                deadline,
                bytes: cap,
            },
        )
        .await
        .unwrap_err();
    assert_eq!(error.kind(), io::ErrorKind::Interrupted);
    let prefix = assert_prefix();
    assert!(prefix <= cap);

    set_compact_age(&store, &first, cold);
    set_compact_age(&store, &last, cold);
    flush(&store).await;
    assert_eq!(store.journal.access_state().log_bytes, Some(HEADER));
    touch_all();
    store
        .journal
        .control
        .access
        .fail_delta_group
        .store(2, Ordering::Relaxed);
    assert_eq!(
        store
            .checkpoint_access(None, None)
            .await
            .unwrap_err()
            .to_string(),
        "injected access delta group sync failure"
    );
    let synced_delta = assert_prefix();
    assert_eq!(
        store
            .journal
            .control
            .access
            .fail_delta_group
            .load(Ordering::Relaxed),
        0
    );
    set_compact_age(&store, &first, cold);
    set_compact_age(&store, &last, cold);
    flush(&store).await;

    let survivor = id(rows + 3);
    let source = store.lookup_entry(&survivor).unwrap().unwrap().segment;
    for n in rows..rows + 3 {
        store.delete(&id(n)).await.unwrap();
    }
    touch_all();
    let first_address = store.lookup_entry(&first).unwrap().unwrap();
    let first_age = compact_age(&store, &first);
    let budget = crate::background::BackgroundBudget::new(&talon_core::WorkerConfig {
        background_io_concurrency: 1,
        background_io_max_mb_per_sec: 1,
        ..Default::default()
    });
    let held = budget.io().await;
    let mut scheduler = crate::background::BackgroundScheduler::new(1);
    let stop = scheduler.stop_signal();
    let (done, mut finished) = tokio::sync::oneshot::channel();
    let mut done = Some(done);
    scheduler.register("compact_access_test", Duration::from_secs(60), {
        let store = store.clone();
        let budget = budget.clone();
        move || {
            let store = store.clone();
            let budget = budget.clone();
            let stop = stop.clone();
            let done = done.take().unwrap();
            async move {
                done.send(store.checkpoint_access(Some(budget), Some(&stop)).await)
                    .unwrap();
            }
        }
    });
    let scheduler = scheduler.start();
    tokio::time::timeout(Duration::from_secs(3), async {
        while budget.charged_bytes() == 0 {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    let first_group = budget.charged_bytes();
    // Queue the next group behind a reservation. The first group's credit
    // was reserved before it and can finish as soon as the slot is released.
    let reservation = 1 << 30;
    let mut credit = std::pin::pin!(budget.bytes(reservation));
    assert!(futures::poll!(credit.as_mut()).is_pending());
    drop(held);
    tokio::time::timeout(Duration::from_secs(3), async {
        while budget.charged_bytes() <= first_group + reservation as u64 {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    assert!(matches!(
        finished.try_recv(),
        Err(tokio::sync::oneshot::error::TryRecvError::Empty)
    ));
    let competing_io = futures::FutureExt::now_or_never(budget.io())
        .expect("competing maintenance can acquire the slot during the next pacing wait");
    assert_eq!(assert_prefix(), first_group);
    assert_eq!(synced_delta, first_group);
    assert!(compact::read_log(dir.path()).contains(&(
        first_address.segment,
        first_address.offset as u32,
        first_age,
    )));
    // Same pressure entry point used by foreground capacity enforcement.
    // Force a nonempty rewrite, including translated access-log rows.
    assert_eq!(
        store.journal.access_allocated_bytes(),
        allocated(dir.path()).unwrap()
    );
    let before = store.stats().unwrap().allocated_bytes;
    let reclaimed =
        tokio::time::timeout(Duration::from_secs(3), store.reclaim_with_budget(1, None))
            .await
            .unwrap();
    assert!(reclaimed.unwrap());
    assert!(store.stats().unwrap().allocated_bytes < before);
    assert_ne!(
        store.lookup_entry(&survivor).unwrap().unwrap().segment,
        source
    );
    let after_reclaim = assert_prefix();
    assert!(after_reclaim > first_group);
    scheduler.begin_shutdown();
    tokio::time::timeout(Duration::from_secs(1), scheduler.shutdown())
        .await
        .unwrap();
    assert_eq!(
        finished.await.unwrap().unwrap_err().kind(),
        io::ErrorKind::Interrupted
    );
    assert_eq!(assert_prefix(), after_reclaim);
    drop(competing_io);
    assert_eq!(budget.available_io(), 1);
    drop(store);
    let (reopened, _) = open_compact(dir.path());
    assert_eq!(compact_age(&reopened, &first), first_age);
    assert_eq!(compact_age(&reopened, &last), cold);
}

#[tokio::test]
async fn compact_access_ignores_removed_addresses_and_merges_valid_log_prefix() {
    use std::io::Write;

    let dir = tempfile::tempdir().unwrap();
    let retired = id(1);
    let live = id(2);
    let cold = access_millis() - 30_000;
    let updated;
    {
        let (store, _) = open_compact(dir.path());
        for key in [&retired, &live] {
            store
                .put(key, Bytes::from_static(b"payload"))
                .await
                .unwrap();
            set_compact_age(&store, key, cold);
        }
        store.maintain(true).await.unwrap();
        flush(&store).await;
        let old = store.lookup_entry(&retired).unwrap().unwrap().segment;
        store.delete(&retired).await.unwrap();
        store
            .put(&retired, Bytes::from_static(b"replacement"))
            .await
            .unwrap();
        store.maintain(true).await.unwrap();
        assert_ne!(store.lookup_entry(&retired).unwrap().unwrap().segment, old);
        store.track_access(&live).unwrap();
        updated = compact_age(&store, &live);
        flush(&store).await;
        std::fs::OpenOptions::new()
            .append(true)
            .open(dir.path().join(LOG))
            .unwrap()
            .write_all(&[1, 2])
            .unwrap();
    }
    let (store, _) = open_compact(dir.path());
    assert_eq!(compact_age(&store, &live), updated);
    assert!(compact_age(&store, &retired) > cold);
    assert!(store.journal.access_state().full);
}

#[tokio::test]
async fn compact_access_resets_a_snapshot_truncated_at_a_frame_boundary() {
    let dir = tempfile::tempdir().unwrap();
    let key = id(1);
    let cold = access_millis() - 30_000;
    {
        let (store, _) = open_compact(dir.path());
        store
            .put(&key, Bytes::from_static(b"payload"))
            .await
            .unwrap();
        store.maintain(true).await.unwrap();
        set_compact_age(&store, &key, cold);
        flush(&store).await;
    }
    let checkpoint = dir.path().join(FILE);
    let mut bytes = std::fs::read(&checkpoint).unwrap();
    bytes.truncate(bytes.len() - 12);
    std::fs::write(checkpoint, bytes).unwrap();
    let (store, _) = open_compact(dir.path());
    assert!(store.contains(&key));
    assert!(compact_age(&store, &key) > cold);
    assert!(store.journal.access_state().full);
}

#[tokio::test]
async fn compact_read_updates_the_matched_row_without_a_policy_ticket() {
    let dir = tempfile::tempdir().unwrap();
    let (store, policy) = open_compact(dir.path());
    let key = id(1);
    store
        .put(&key, Bytes::from_static(b"payload"))
        .await
        .unwrap();
    let cold = access_millis() - 30_000;
    let revision = store
        .journal
        .catalog()
        .seed_unreferenced_age(&key.view(), cold);

    assert!(store.get_range(&key, 5, 3).await.is_err());
    assert!(store.get_range(&id(2), 0, 3).await.unwrap().is_none());
    assert_eq!(compact_age(&store, &key), cold);
    assert!(!store.journal.catalog().is_referenced(&key.view()));

    let handle = store.get_range(&key, 2, 3).await.unwrap().unwrap();
    let data = super::super::disk_io::read(handle.fd, handle.offset, handle.len as usize)
        .await
        .unwrap();
    assert_eq!(&data[..], b"ylo");
    assert!(compact_age(&store, &key) > cold);
    assert!(store.journal.catalog().is_referenced(&key.view()));
    assert_eq!(store.catalog_revision(), revision);
    assert_eq!(store.live_ticket_count(), 0);

    let entry = policy
        .index()
        .policy_get(&CacheUnit::Whole(key.clone()))
        .unwrap();
    let ticket = entry.access.small().unwrap();
    let revision = ticket.snapshot();
    assert!(ticket.is_current(revision));
    assert!(store.get(&key).await.unwrap().is_some());
    assert!(!ticket.is_current(revision));
}

#[tokio::test]
async fn compact_access_resets_legacy_ages_and_rechecks_idle_candidates() {
    let dir = tempfile::tempdir().unwrap();
    let key = id(1);
    let cold = access_millis() - 30_000;
    {
        let store = open(dir.path());
        put(&store, &key).await;
        store.maintain(true).await.unwrap();
        let mut checkpoint = LEGACY.to_vec();
        encode_keyed_age(&mut checkpoint, &key, cold).unwrap();
        std::fs::write(dir.path().join(FILE), checkpoint).unwrap();
    }

    let (store, _) = open_compact(dir.path());
    assert!(compact_age(&store, &key) > cold);
    set_compact_age(&store, &key, cold);
    flush(&store).await;
    let now = access_millis();
    let mut candidates =
        store.idle_recency_candidates(&mut IdleRecencyCursor::default(), now, 10_000, 10, 10);
    assert_eq!(candidates.len(), 1);
    let (unit, ticket) = candidates.pop().unwrap();
    store.read(&key).await.unwrap().unwrap();
    assert!(!store
        .delete_idle(unit, ticket, move || (now, 10_000))
        .await
        .unwrap());
    let touched = compact_age(&store, &key);
    assert!(touched >= now);
    flush(&store).await;
    let loc = store.lookup_entry(&key).unwrap().unwrap();
    assert_eq!(
        compact::read_log(dir.path()),
        [(loc.segment, loc.offset as u32, touched)]
    );
    drop(store);

    let (store, policy) = open_compact(dir.path());
    assert_eq!(compact_age(&store, &key), touched);
    let now = touched + 30_000;
    let (unit, ticket) = store
        .idle_recency_candidates(&mut IdleRecencyCursor::default(), now, 10_000, 10, 10)
        .pop()
        .unwrap();
    assert!(store
        .delete_idle(unit, ticket, move || (now, 10_000))
        .await
        .unwrap());
    assert!(!store.contains(&key));
    assert_eq!(policy.len(), 0);
}

#[tokio::test]
async fn compact_access_relocation_keeps_only_source_dirty_updates_pending() {
    use std::time::Duration;

    let dir = tempfile::tempdir().unwrap();
    let (store, policy) = open_compact(dir.path());
    for n in 0..6 {
        store
            .put(&id(n), Bytes::from(vec![n as u8; 48 << 10]))
            .await
            .unwrap();
    }
    store.maintain(true).await.unwrap();
    for n in 0..3 {
        store.delete(&id(n)).await.unwrap();
        policy.remove(&CacheUnit::Whole(id(n)));
    }
    let touched = id(3);
    let clean = id(4);
    let cold = access_millis() - 30_000;
    set_compact_age(&store, &touched, cold);
    set_compact_age(&store, &clean, cold);
    flush(&store).await;

    let pause = Arc::new(crate::small_store::tests::AppendPause::default());
    *store.streams()[0].relocation_pause.lock().unwrap() = Some(pause.clone());
    let compacting = {
        let store = store.clone();
        tokio::spawn(async move { store.maintain(false).await.unwrap() })
    };
    tokio::time::timeout(Duration::from_secs(5), pause.entered.notified())
        .await
        .unwrap();
    let translated = compact::read_log(dir.path());
    assert_eq!(translated.len(), 2);
    store.track_access(&touched).unwrap();
    let hot = compact_age(&store, &touched);
    assert!(hot > cold);
    // The sampled source is still published, but its newer hit must remain
    // dirty until Replace transfers it to the new address.
    tokio::time::timeout(Duration::from_secs(2), flush(&store))
        .await
        .unwrap();
    assert_eq!(compact::read_log(dir.path()), translated);
    pause.resume.notify_one();
    assert!(compacting.await.unwrap());
    flush(&store).await;

    let moved = store.lookup_entry(&touched).unwrap().unwrap();
    let log = compact::read_log(dir.path());
    assert_eq!(&log[..translated.len()], translated);
    assert_eq!(
        &log[translated.len()..],
        &[(moved.segment, moved.offset as u32, hot)]
    );
    assert_eq!(compact_age(&store, &clean), cold);
}

#[tokio::test]
async fn compact_access_keeps_ages_through_row_compaction_and_relocation() {
    let dir = tempfile::tempdir().unwrap();
    let (store, policy) = open_compact(dir.path());
    for n in 0..6 {
        store
            .put(&id(n), Bytes::from(vec![n as u8; 48 << 10]))
            .await
            .unwrap();
    }
    let key = id(3);
    let before = store.lookup_entry(&key).unwrap().unwrap();
    let retained = store.get_range(&key, 4, 8).await.unwrap().unwrap();
    let age = compact_age(&store, &key);
    let late_key = id(4);
    let cold = access_millis() - 30_000;
    set_compact_age(&store, &late_key, cold);
    for n in 0..3 {
        store.delete(&id(n)).await.unwrap();
        policy.remove(&CacheUnit::Whole(id(n)));
    }
    let pause = Arc::new(crate::small_store::tests::AppendPause::default());
    *store.streams()[0].relocation_pause.lock().unwrap() = Some(pause.clone());
    let relocating = {
        let store = store.clone();
        tokio::spawn(async move { store.maintain(true).await.unwrap() })
    };
    tokio::time::timeout(Duration::from_secs(5), pause.entered.notified())
        .await
        .unwrap();
    assert!(!store.journal.has_access_base());
    assert!(store.journal.catalog().is_relocating(before.segment));
    assert!(store.journal.access_writer_idle());
    store.track_access(&late_key).unwrap();
    let hot = compact_age(&store, &late_key);
    assert!(hot > cold);
    pause.resume.notify_one();
    assert!(relocating.await.unwrap());
    assert_eq!(compact_age(&store, &late_key), hot);
    let after = store.lookup_entry(&key).unwrap().unwrap();
    assert_ne!(before.segment, after.segment);
    assert_eq!(compact_age(&store, &key), age);
    let data = super::super::disk_io::read(retained.fd, retained.offset, retained.len as usize)
        .await
        .unwrap();
    assert_eq!(&data[..], &[3; 8]);
    flush(&store).await;
    set_log_bytes(&store.journal, MIN_COMPACT_BYTES);
    flush(&store).await;
    assert!(compact::read_log(dir.path()).is_empty());
    drop(store);
    let (store, _) = open_compact(dir.path());
    assert_eq!(compact_age(&store, &key), age);
    assert_eq!(compact_age(&store, &late_key), hot);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn packed_no_deadline_deletes_defer_on_busy_mutation_registry() {
    use crate::small_store::SmallStaleCursor;

    let dir = tempfile::tempdir().unwrap();
    let (store, policy) = open_compact(dir.path());
    let key = id(1);
    store
        .put(&key, Bytes::from_static(b"payload"))
        .await
        .unwrap();
    store.maintain(true).await.unwrap();
    let now = access_millis() + 30_000;
    let age = 10_000;
    let (unit, ticket) = store
        .idle_recency_candidates(&mut IdleRecencyCursor::default(), now, age, 10, 10)
        .pop()
        .unwrap();
    let (candidate, revision) = store
        .stale_candidates(&mut SmallStaleCursor::default(), now, age, 10, 10, |_| true)
        .1
        .pop()
        .unwrap();
    let catalog_revision = store.catalog_revision();
    let runtime = tokio::runtime::Handle::current();
    // An accidental append fails the operation even if it leaves the row visible.
    store.journal.control.fail.store(true, Ordering::Relaxed);
    store.under_mutation_registry(|| {
        runtime.block_on(async {
            assert!(!store
                .delete_idle(unit, ticket, move || (now, age))
                .await
                .unwrap());
            assert!(!store
                .delete_gc(candidate, revision, None, || true)
                .await
                .unwrap());
        })
    });
    store.journal.control.fail.store(false, Ordering::Relaxed);
    assert_eq!(store.catalog_revision(), catalog_revision);
    assert_eq!(policy.len(), 1);
    assert_eq!(store.read(&key).await.unwrap().unwrap(), b"payload"[..]);
}

#[tokio::test]
async fn full_access_checkpoint_and_relocation_share_the_publication_boundary() {
    use std::time::Duration;

    for checkpoint_first in [false, true] {
        let dir = tempfile::tempdir().unwrap();
        let (store, policy) = open_compact(dir.path());
        for n in 0..6 {
            store
                .put(&id(n), Bytes::from(vec![n as u8; 48 << 10]))
                .await
                .unwrap();
        }
        store.maintain(true).await.unwrap();
        let key = id(3);
        let source = store.lookup_entry(&key).unwrap().unwrap().segment;
        let cold = access_millis() - 30_000;
        set_compact_age(&store, &key, cold);
        flush(&store).await;
        for n in 0..3 {
            store.delete(&id(n)).await.unwrap();
            policy.remove(&CacheUnit::Whole(id(n)));
        }
        store.journal.force_access_snapshot();

        let budget = crate::background::BackgroundBudget::new(&talon_core::WorkerConfig {
            background_io_concurrency: 1,
            background_io_max_mb_per_sec: 1,
            background_delete_max_per_sec: 0,
            ..Default::default()
        });
        let relocating = || {
            let store = store.clone();
            let budget = budget.clone();
            tokio::spawn(async move {
                store
                    .maintain_with_budget(false, Some(budget))
                    .await
                    .unwrap()
            })
        };
        let checkpointing = || {
            let store = store.clone();
            let budget = budget.clone();
            tokio::spawn(async move { store.checkpoint_access(Some(budget), None).await.unwrap() })
        };
        let source_is_journaled = || {
            store
                .journal
                .catalog()
                .segment_recovery_state(source)
                .is_some()
        };
        if checkpoint_first {
            let pause = Arc::new(crate::small_store::tests::AppendPause::default());
            store.pause_next_access_flush(pause.clone());
            let checkpoint = checkpointing();
            tokio::time::timeout(Duration::from_secs(5), pause.entered.notified())
                .await
                .unwrap();
            let mut relocate = relocating();
            assert!(
                tokio::time::timeout(Duration::from_millis(20), &mut relocate)
                    .await
                    .is_err()
            );
            assert!(source_is_journaled());
            tokio::time::timeout(
                Duration::from_secs(5),
                store.put(&id(6), Bytes::from_static(b"append")),
            )
            .await
            .unwrap()
            .unwrap();
            // The snapshot has written its header and relocation is waiting for it.
            // Another disk user can acquire the sole permit and keep it while
            // the snapshot charges its next chunk against the byte rate.
            let io = tokio::time::timeout(Duration::from_secs(5), budget.io())
                .await
                .unwrap();
            let charged = budget.charged_bytes();
            pause.resume.notify_one();
            tokio::time::timeout(Duration::from_secs(5), async {
                while budget.charged_bytes() == charged {
                    tokio::task::yield_now().await;
                }
            })
            .await
            .unwrap();
            let fd = disk_io::open(dir.path().join(FILE), disk_io::Open::Read)
                .await
                .unwrap();
            disk_io::sync(fd).await.unwrap();
            drop(io);
            tokio::time::timeout(Duration::from_secs(5), checkpoint)
                .await
                .unwrap()
                .unwrap();
            assert!(tokio::time::timeout(Duration::from_secs(5), relocate)
                .await
                .unwrap()
                .unwrap());
        } else {
            let reader = store.journal.readers.read().await;
            let pause = Arc::new(crate::small_store::tests::AppendPause::default());
            *store.streams()[0].relocation_pause.lock().unwrap() = Some(pause.clone());
            let relocate = relocating();
            tokio::time::timeout(Duration::from_secs(5), pause.entered.notified())
                .await
                .unwrap();
            assert!(!source_is_journaled());
            let mut checkpoint = checkpointing();
            assert!(
                tokio::time::timeout(Duration::from_millis(20), &mut checkpoint)
                    .await
                    .is_err()
            );
            pause.resume.notify_one();
            tokio::time::timeout(Duration::from_secs(5), checkpoint)
                .await
                .unwrap()
                .unwrap();
            assert!(!relocate.is_finished());
            drop(reader);
            assert!(relocate.await.unwrap());
        }
        assert_ne!(store.lookup_entry(&key).unwrap().unwrap().segment, source);
        drop(store);

        let (store, _) = open_compact(dir.path());
        assert_eq!(compact_age(&store, &key), cold);
    }
}

#[tokio::test]
async fn compact_delta_visits_only_dirty_rows_after_row_compaction() {
    let dir = tempfile::tempdir().unwrap();
    let (store, policy) = open_compact(dir.path());
    for n in 0..192 {
        store
            .put(&id(n), Bytes::from_static(b"data"))
            .await
            .unwrap();
    }
    store.streams()[0].flush().await.unwrap();
    flush(&store).await;

    let pending = || store.journal.catalog().dirty_rows();
    assert!(pending().is_empty());

    // The second delete crosses the 1% compaction threshold, moving dirty
    // rows that previously straddled two bitmap-word boundaries.
    for n in [64, 129] {
        assert!(store.get(&id(n)).await.unwrap().is_some());
    }
    let two_rows = pending();
    assert_eq!(two_rows.len(), 2);
    for n in [0, 1] {
        store.delete(&id(n)).await.unwrap();
        policy.remove(&CacheUnit::Whole(id(n)));
    }
    assert_eq!(
        pending(),
        two_rows
            .into_iter()
            .map(|(segment, row)| (segment, row - 2))
            .collect::<Vec<_>>()
    );

    flush(&store).await;
    assert!(pending().is_empty());
    let expected = [64, 129].map(|n| {
        let loc = store.lookup_entry(&id(n)).unwrap().unwrap();
        (loc.segment, loc.offset as u32, compact_age(&store, &id(n)))
    });
    assert_eq!(compact::read_log(dir.path()), expected);
}

#[tokio::test]
async fn compact_full_checkpoint_retries_after_sampling_with_one_io_permit() {
    let dir = tempfile::tempdir().unwrap();
    let (store, _) = open_compact(dir.path());
    let budget = crate::background::BackgroundBudget::new(&talon_core::WorkerConfig {
        background_io_concurrency: 1,
        background_io_max_mb_per_sec: 0,
        ..Default::default()
    });
    let flush_with_budget = || async {
        tokio::time::timeout(
            std::time::Duration::from_secs(5),
            store.checkpoint_access(Some(budget.clone()), None),
        )
        .await
        .expect("a full checkpoint must make progress with a single I/O permit")
    };
    let key = id(1);
    store
        .put(&key, Bytes::from_static(b"payload"))
        .await
        .unwrap();
    store.maintain(true).await.unwrap();
    set_compact_age(&store, &key, access_millis() - 30_000);
    flush_with_budget().await.unwrap();
    assert!(store.get(&key).await.unwrap().is_some());
    let touched = compact_age(&store, &key);

    store.journal.force_access_snapshot();
    // Fail after the full snapshot sampled the dirty rows and replaced FILE.
    let log_temp = dir.path().join("access.log.tmp");
    std::fs::create_dir(&log_temp).unwrap();
    assert!(flush_with_budget().await.is_err());
    assert!(store.journal.access_state().full);
    std::fs::remove_dir(log_temp).unwrap();
    flush_with_budget().await.unwrap();
    drop(store);

    let (store, _) = open_compact(dir.path());
    assert_eq!(compact_age(&store, &key), touched);
}

#[tokio::test]
async fn compact_idle_sweep_revisits_old_rows_during_active_appends() {
    let dir = tempfile::tempdir().unwrap();
    let (store, _) = open_compact(dir.path());
    let mut cursor = IdleRecencyCursor::default();
    let age = 10_000;
    for key in [id(0), id(1)] {
        store
            .put(&key, Bytes::from_static(b"payload"))
            .await
            .unwrap();
    }
    let now = access_millis();
    assert!(store
        .idle_recency_candidates(&mut cursor, now, age, 1, 10)
        .is_empty());

    let expired_at = now + age + 1;
    store
        .put(&id(2), Bytes::from_static(b"payload"))
        .await
        .unwrap();
    let _ = store.idle_recency_candidates(&mut cursor, expired_at, age, 1, 10);
    store
        .put(&id(3), Bytes::from_static(b"payload"))
        .await
        .unwrap();
    let (unit, ticket) = store
        .idle_recency_candidates(&mut cursor, expired_at, age, 1, 10)
        .pop()
        .expect("the next sweep revisits the oldest row");
    let oldest = id(0);
    assert_eq!(unit, CacheUnit::Whole(oldest.clone()));
    assert!(store
        .delete_idle(unit, ticket, move || (expired_at, age))
        .await
        .unwrap());
    assert!(!store.contains(&oldest));
}

#[test]
fn access_records_preserve_whole_and_exact_range_identities() {
    let whole = CacheUnit::Whole(id(0));
    let exact = CacheUnit::ExactRange(id(0));
    let mut shifted = id(0);
    shifted.offset = 1;
    let shifted = CacheUnit::ExactRange(shifted);
    let mut bytes = Vec::new();
    for (unit, age) in [(&whole, 10), (&exact, 20), (&shifted, 30), (&exact, 15)] {
        encode_keyed_age(&mut bytes, unit, age).unwrap();
    }
    let mut ages = HashMap::new();
    decode(&bytes, &mut ages).unwrap();
    assert_eq!(
        ages,
        HashMap::from([(whole, 10), (exact, 20), (shifted, 30)])
    );
    let mut deltas = HashMap::new();
    assert!(!decode_log(&bytes, &mut deltas).unwrap());
    assert_eq!(deltas, ages);
}

#[tokio::test]
async fn sparse_hits_append_once_and_clean_flush_does_not_rewrite() {
    let dir = tempfile::tempdir().unwrap();
    let store = open(dir.path());
    for n in 0..100 {
        put(&store, &id(n)).await;
    }
    store.maintain(true).await.unwrap();
    flush(&store).await;
    let baseline = std::fs::read(dir.path().join(FILE)).unwrap();
    let access = store.access(&id(7)).unwrap();
    for _ in 0..10_000 {
        access.touch();
    }
    flush(&store).await;
    let bytes = std::fs::read(dir.path().join(LOG)).unwrap();
    assert_eq!(format::frames(&bytes[HEADER as usize..]).unwrap().len(), 1);
    assert_eq!(
        bytes.len(),
        HEADER as usize + 20 + format::key(&id(7)).unwrap().len()
    );
    assert_eq!(std::fs::read(dir.path().join(FILE)).unwrap(), baseline);
    assert_eq!(
        log(dir.path())[&CacheUnit::Whole(id(7))],
        access.last_access()
    );
    flush(&store).await;
    assert_eq!(std::fs::read(dir.path().join(LOG)).unwrap(), bytes);
    assert_eq!(
        store.journal.access_allocated_bytes(),
        allocated(dir.path()).unwrap()
    );
    let last = access.last_access();
    drop(store);
    let store = open(dir.path());
    assert_eq!(store.access(&id(7)).unwrap().last_access(), last);
    flush(&store).await;
    assert_eq!(std::fs::read(dir.path().join(LOG)).unwrap(), bytes);
}

#[tokio::test]
async fn late_reader_cannot_overwrite_readmitted_identity_or_resurrect_delete() {
    let dir = tempfile::tempdir().unwrap();
    let (store, policy) = open_with_policy(dir.path());
    let old = put(&store, &id(0)).await;
    put(&store, &id(1)).await;
    flush(&store).await;
    store.delete(&id(0)).await.unwrap();
    policy.remove_block(&id(0));
    let new = put(&store, &id(0)).await;
    old.touch(); // arrives after the new token was queued
    new.restore(access_millis() - 10_000);
    store.access(&id(1)).unwrap().touch();
    store.delete(&id(1)).await.unwrap();
    policy.remove_block(&id(1));
    flush(&store).await;
    let ages = log(dir.path());
    assert_eq!(ages.len(), 1);
    assert_eq!(ages[&CacheUnit::Whole(id(0))], new.last_access());
    assert_eq!(
        format::frames(&std::fs::read(dir.path().join(LOG)).unwrap()[HEADER as usize..])
            .unwrap()
            .len(),
        1
    );
}

#[tokio::test]
async fn hits_during_flush_survive_caller_cancellation() {
    let dir = tempfile::tempdir().unwrap();
    let store = open(dir.path());
    let access = put(&store, &id(0)).await;
    flush(&store).await;
    access.restore(access_millis() - 20_000);
    access.touch();
    let pause = Arc::new(crate::small_store::tests::AppendPause::default());
    store.pause_next_access_flush(pause.clone());
    let s = store.clone();
    let caller = tokio::spawn(async move { flush(&s).await });
    pause.entered.notified().await;
    caller.abort();
    let _ = caller.await;
    // The first batch has sampled; a new hit must remain queued.
    access.touch();
    assert_eq!(store.access_dirty.pending_len(), 1);
    pause.resume.notify_one();
    store.tasks.drain().await;
    flush(&store).await;
    let bytes = std::fs::read(dir.path().join(LOG)).unwrap();
    assert_eq!(format::frames(&bytes[HEADER as usize..]).unwrap().len(), 2);
    assert_eq!(
        log(dir.path())[&CacheUnit::Whole(id(0))],
        access.last_access()
    );
}

#[tokio::test]
async fn failed_append_retries_as_full_checkpoint() {
    let dir = tempfile::tempdir().unwrap();
    let store = open(dir.path());
    let access = put(&store, &id(0)).await;
    flush(&store).await;
    access.touch();
    std::fs::remove_file(dir.path().join(LOG)).unwrap();
    assert!(store.checkpoint_access(None, None).await.is_err());
    assert!(store.journal.access_state().full);
    flush(&store).await;
    assert_eq!(store.journal.access_state().generation, 2);
    assert!(log(dir.path()).is_empty());
}

#[tokio::test]
async fn published_snapshot_ignores_previous_generation_log_after_restart() {
    let dir = tempfile::tempdir().unwrap();
    let store = open(dir.path());
    let access = put(&store, &id(0)).await;
    store.maintain(true).await.unwrap();
    access.restore(access_millis() - 30_000);
    flush(&store).await;
    access.touch();
    flush(&store).await;
    let old_log = std::fs::read(dir.path().join(LOG)).unwrap();
    store.journal.force_access_snapshot();
    // Fail after durable snapshot replacement, before the new log exists.
    std::fs::create_dir(dir.path().join("access.log.tmp")).unwrap();
    assert!(store.checkpoint_access(None, None).await.is_err());
    assert_eq!(std::fs::read(dir.path().join(LOG)).unwrap(), old_log);
    let last = access.last_access();
    drop(store);
    let store = open(dir.path());
    assert_eq!(store.access(&id(0)).unwrap().last_access(), last);
    assert!(store.journal.access_state().full);
    std::fs::remove_dir(dir.path().join("access.log.tmp")).unwrap();
    flush(&store).await;
}

#[tokio::test]
async fn corrupt_log_discards_all_advisory_ages_but_keeps_payload() {
    for tail in [vec![0; 20]] {
        let dir = tempfile::tempdir().unwrap();
        let store = open(dir.path());
        let access = put(&store, &id(0)).await;
        store.maintain(true).await.unwrap();
        access.restore(access_millis() - 30_000);
        flush(&store).await;
        use std::io::Write;
        std::fs::OpenOptions::new()
            .append(true)
            .open(dir.path().join(LOG))
            .unwrap()
            .write_all(&tail)
            .unwrap();
        drop(store);
        let before = access_millis();
        let store = open(dir.path());
        assert!(store.access(&id(0)).unwrap().last_access() >= before);
        assert_eq!(
            store.read(&id(0)).await.unwrap().unwrap(),
            Bytes::from_static(b"payload")
        );
        flush(&store).await;
        assert!(log(dir.path()).is_empty());
    }
}

#[tokio::test]
async fn legacy_snapshot_migrates_and_log_threshold_compacts() {
    let dir = tempfile::tempdir().unwrap();
    let store = open(dir.path());
    put(&store, &id(0)).await;
    store.maintain(true).await.unwrap();
    let cold = access_millis() - 30_000;
    let mut bytes = LEGACY.to_vec();
    encode_keyed_age(&mut bytes, &id(0), cold).unwrap();
    std::fs::write(dir.path().join(FILE), bytes).unwrap();
    drop(store);
    let store = open(dir.path());
    assert_eq!(store.access(&id(0)).unwrap().last_access(), cold);
    flush(&store).await;
    store.access(&id(0)).unwrap().touch();
    flush(&store).await;
    assert_eq!(log(dir.path()).len(), 1);
    set_log_bytes(&store.journal, MIN_COMPACT_BYTES);
    flush(&store).await;
    assert_eq!(store.journal.access_state().generation, 2);
    assert!(log(dir.path()).is_empty());
}

#[tokio::test]
async fn log_compaction_requires_one_mib_and_half_the_snapshot_size() {
    for (snapshot_bytes, threshold) in [
        (64 << 10, 1 << 20),
        (1536 << 10, 1 << 20),
        (2 << 20, 1 << 20),
        (4 << 20, 2 << 20),
        ((4 << 20) + 1, (2 << 20) + 1),
    ] {
        let dir = tempfile::tempdir().unwrap();
        let store = open(dir.path());
        put(&store, &id(0)).await;
        flush(&store).await;
        let baseline = std::fs::read(dir.path().join(FILE)).unwrap();
        {
            store.journal.record_access_recovery(DiskState {
                snapshot_bytes,
                log_bytes: Some(threshold - 1),
                ..store.journal.access_state()
            });
        }
        flush(&store).await;
        assert_eq!(store.journal.access_state().generation, 1);
        assert_eq!(std::fs::read(dir.path().join(FILE)).unwrap(), baseline);

        set_log_bytes(&store.journal, threshold);
        flush(&store).await;
        assert_eq!(store.journal.access_state().generation, 2);
        assert_eq!(
            std::fs::metadata(dir.path().join(LOG)).unwrap().len(),
            HEADER
        );
    }
}

#[tokio::test]
async fn dirty_budget_overflow_falls_back_without_losing_live_ages() {
    let dir = tempfile::tempdir().unwrap();
    let store = open(dir.path());
    let access = put(&store, &id(0)).await;
    flush(&store).await;
    store.access_dirty.exhaust_byte_budget();
    access.touch();
    assert!(store.access_dirty.overflowed());
    assert_eq!(store.access_dirty.pending_len(), 0);
    flush(&store).await;
    assert_eq!(store.journal.access_state().generation, 2);
    access.touch();
    flush(&store).await;
    assert_eq!(
        log(dir.path())[&CacheUnit::Whole(id(0))],
        access.last_access()
    );
}

#[tokio::test]
async fn torn_append_preserves_base_and_complete_deltas_then_repairs() {
    for tail in [vec![0], vec![100, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 1]] {
        let dir = tempfile::tempdir().unwrap();
        let store = open(dir.path());
        let cold = put(&store, &id(0)).await;
        let hot = put(&store, &id(1)).await;
        store.maintain(true).await.unwrap();
        let old = access_millis() - 30_000;
        cold.restore(old);
        hot.restore(old);
        flush(&store).await;
        hot.touch();
        flush(&store).await;
        use std::io::Write;
        std::fs::OpenOptions::new()
            .append(true)
            .open(dir.path().join(LOG))
            .unwrap()
            .write_all(&tail)
            .unwrap();
        drop(store);
        let store = open(dir.path());
        assert_eq!(store.access(&id(0)).unwrap().last_access(), old);
        assert_eq!(
            store.access(&id(1)).unwrap().last_access(),
            hot.last_access()
        );
        assert!(store.journal.access_state().full);
        flush(&store).await;
        assert!(log(dir.path()).is_empty());
    }
}

// Synthetic resident metadata only: measures access-file work, not payload
// admission, native ring throughput, or production startup. All files use TMPDIR.
#[tokio::test]
#[ignore]
async fn million_item_sparse_access_probe() {
    let count: usize = std::env::var("TALON_ACCESS_PROBE_ITEMS")
        .ok()
        .map_or(1_000_000, |s| s.parse().unwrap());
    let dir = tempfile::tempdir().unwrap();
    let store = open(dir.path());
    let fd: Arc<OwnedFd> = Arc::new(
        std::fs::File::create(dir.path().join("probe.data"))
            .unwrap()
            .into(),
    );
    let file = Arc::new(SegmentFile {
        path: dir.path().join("probe.data"),
        fd: tokio::sync::RwLock::new(Arc::downgrade(&fd)),
    });
    let stream = store.streams().remove(0);
    for n in 0..count {
        let mut block = id(n);
        block.object.object_path = format!("{n:092}"); // bucket + path + version = 100 bytes
        let key = SmallKey::new(&block);
        stream.entries.write().unwrap().insert(
            key.clone(),
            Location {
                file: file.clone(),
                segment: 1,
                offset: n as u64,
                len: 1,
                checksum: Some(0),
                access: Some(store.attach_access(key, AccessHandle::default(), false)),
            },
        );
    }
    let start = Instant::now();
    flush(&store).await;
    let full_ms = start.elapsed().as_millis();
    let full_bytes = std::fs::metadata(dir.path().join(FILE)).unwrap().len();
    for n in 0..count / 100 {
        let mut block = id(n);
        block.object.object_path = format!("{n:092}");
        store.access(&block).unwrap().touch();
    }
    let start = Instant::now();
    flush(&store).await;
    let delta_ms = start.elapsed().as_millis();
    let delta_bytes = std::fs::metadata(dir.path().join(LOG)).unwrap().len() - HEADER;
    assert_eq!(delta_bytes, (count / 100 * 145) as u64);
    let start = Instant::now();
    flush(&store).await;
    eprintln!("access_probe items={count} dirty={} full_bytes={full_bytes} delta_bytes={delta_bytes} full_ms={full_ms} delta_ms={delta_ms} clean_us={}", count / 100, start.elapsed().as_micros());
}

#[tokio::test]
async fn newly_recovered_key_without_age_is_saved_without_a_read() {
    let dir = tempfile::tempdir().unwrap();
    let store = open(dir.path());
    put(&store, &id(0)).await;
    store.maintain(true).await.unwrap();
    flush(&store).await;
    put(&store, &id(1)).await;
    store.maintain(true).await.unwrap();
    drop(store);
    let store = open(dir.path());
    let recovered_age = store.access(&id(1)).unwrap().last_access();
    assert!(store.journal.access_state().full);
    flush(&store).await;
    let mut ages = HashMap::new();
    decode(
        &std::fs::read(dir.path().join(FILE)).unwrap()[HEADER as usize..],
        &mut ages,
    )
    .unwrap();
    assert_eq!(ages[&CacheUnit::Whole(id(1))], recovered_age);
    drop(store);
    let store = open(dir.path());
    assert_eq!(store.access(&id(1)).unwrap().last_access(), recovered_age);
}

async fn relocation_fixture(store: &Arc<SmallObjectStore>) -> (BlockId, u64) {
    let garbage = id(1);
    let survivor = id(2);
    store
        .put(&garbage, Bytes::from(vec![0; 48 << 10]))
        .await
        .unwrap();
    store
        .put(&survivor, Bytes::from_static(b"survivor"))
        .await
        .unwrap();
    store.streams()[0].checkpoint().await.unwrap();
    store.delete(&garbage).await.unwrap();
    let source = store.lookup_entry(&survivor).unwrap().unwrap().segment;
    (survivor, source)
}

#[tokio::test]
async fn relocation_extra_budget_wait_allows_another_full_checkpoint() {
    let dir = tempfile::tempdir().unwrap();
    let (store, _) = open_compact(dir.path());
    let (key, source) = relocation_fixture(&store).await;
    let cold = access_millis() - 30_000;
    set_compact_age(&store, &key, cold);
    assert!(!store.journal.has_access_base());

    let budget = crate::background::BackgroundBudget::new(&talon_core::WorkerConfig {
        background_io_concurrency: 1,
        background_io_max_mb_per_sec: 1,
        background_delete_max_per_sec: 0,
        ..Default::default()
    });
    let stream = store.streams().pop().unwrap();
    let mut relocate = Box::pin(stream.maintain_inner(false, false, Some(budget.clone())));
    tokio::time::pause();
    assert!(futures::poll!(&mut relocate).is_pending());
    let initial = budget.charged_bytes();
    assert!(initial > 0);
    assert!(store.journal.access_generation_idle());

    flush(&store).await;
    assert_eq!(store.journal.access_state().generation, 1);
    let queued_bytes = 16 << 20;
    let debt = budget.bytes(queued_bytes);
    tokio::pin!(debt);
    assert!(futures::poll!(&mut debt).is_pending());
    tokio::time::advance(Duration::from_secs(1)).await;
    assert!(futures::poll!(&mut relocate).is_pending());
    let extra = store.journal.relocation_bytes(1) as u64;
    assert!(extra > 0);
    assert_eq!(
        budget.charged_bytes(),
        initial + queued_bytes as u64 + extra
    );
    assert_eq!(budget.available_io(), 1);
    assert!(!store.journal.catalog().is_relocating(source));

    store.journal.force_access_snapshot();
    assert!(store.journal.access_generation_idle());
    flush(&store).await;
    assert_eq!(store.journal.access_state().generation, 2);
    tokio::time::advance(Duration::from_secs(32)).await;
    assert!(relocate.await.unwrap());
    assert_ne!(store.lookup_entry(&key).unwrap().unwrap().segment, source);
    assert!(!compact::read_log(dir.path()).is_empty());
    drop(stream);
    drop(store);
    let (reopened, _) = open_compact(dir.path());
    assert_eq!(compact_age(&reopened, &key), cold);
}

#[tokio::test]
async fn failed_access_relocation_retires_the_copy_before_releasing_its_scope() {
    let dir = tempfile::tempdir().unwrap();
    let (store, _) = open_compact(dir.path());
    let (key, source) = relocation_fixture(&store).await;
    flush(&store).await;
    let journal = &store.journal;
    journal
        .control
        .access
        .fail_access_sync
        .store(true, Ordering::Relaxed);
    journal
        .control
        .check_relocation_drop
        .store(true, Ordering::Relaxed);
    let pause = Arc::new(crate::small_store::tests::AppendPause::default());
    *store.streams()[0].relocation_pause.lock().unwrap() = Some(pause.clone());
    let compacting = {
        let store = store.clone();
        tokio::spawn(async move { store.maintain(false).await.unwrap() })
    };

    tokio::time::timeout(Duration::from_secs(5), pause.entered.notified())
        .await
        .unwrap();
    let staged = journal.next.load(Ordering::Relaxed) - 1;
    assert_ne!(source, staged);
    assert!(journal.data_path(staged).is_file());
    assert!(journal.catalog().segment_recovery_state(staged).is_none());
    assert_eq!(store.lookup_entry(&key).unwrap().unwrap().segment, source);
    assert!(journal.access_writer_idle());
    assert!(!journal.access_generation_idle());
    assert!(journal.catalog().is_relocating(source));
    journal.force_access_snapshot();
    let generation = journal.access_state().generation;
    store
        .checkpoint_access_on_shutdown(None, TokioInstant::now() + Duration::from_secs(5))
        .await
        .unwrap();
    assert_eq!(journal.access_state().generation, generation);

    let (stop, stopped) = watch::channel(false);
    let mut checkpoint =
        Box::pin(journal.checkpoint_compact_access(None, Flush::Periodic(Some(&stopped))));
    assert!(futures::poll!(&mut checkpoint).is_pending());
    stop.send_replace(true);
    assert_eq!(
        checkpoint.await.unwrap_err().kind(),
        io::ErrorKind::Interrupted
    );

    pause.resume.notify_one();
    assert!(!compacting.await.unwrap());
    assert!(!journal
        .control
        .check_relocation_drop
        .load(Ordering::Relaxed));
    assert!(!journal.catalog().is_relocating(source));
    assert!(journal.access_generation_idle());
    assert!(!journal.data_path(staged).exists());
}

#[tokio::test]
async fn full_access_checkpoint_releases_generation_before_allocation_sampling() {
    let dir = tempfile::tempdir().unwrap();
    let (store, _) = open_compact(dir.path());
    let journal = &store.journal;
    journal
        .with_access_log_writer_held(async {
            let mut checkpoint = Box::pin(store.checkpoint_access(None, None));
            tokio::time::timeout(Duration::from_secs(5), async {
                loop {
                    assert!(futures::poll!(&mut checkpoint).is_pending());
                    if journal.access_state().log_bytes == Some(HEADER) {
                        break;
                    }
                    tokio::task::yield_now().await;
                }
            })
            .await
            .unwrap();
            assert!(journal.access_allocation_sample_pending());
            assert!(journal.access_generation_idle());
            // Drop the outer waiter. The accepted checkpoint still owns the sample.
        })
        .await;
    flush(&store).await;
    assert!(!journal.access_allocation_sample_pending());
}
