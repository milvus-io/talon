use super::*;
use crate::small_store::{tests::files, SegmentStore};
use std::time::Duration;
use talon_core::{Backend, BlockId, ObjectId, Version, WorkerConfig};
use talon_journal::Machine;

#[test]
fn snapshot_keeps_rows_when_live_deletion_compacts_and_append_moves_them() {
    let insert = |offset, key| Event::Insert {
        slot: 0,
        segment: 1,
        offset,
        record: Record {
            key: crate::residency::packed::key::SmallKey::new(&id(key)),
            len: 5,
            checksum: Some(offset),
        },
    };
    let mut model = Model::default();
    model.apply(insert(0, "first")).unwrap();
    model.apply(insert(10, "last")).unwrap();
    let mut snapshot = snapshot::Snapshot::new(model.clone());
    let mut restored = snapshot::Restore::default();
    for _ in 0..2 {
        restored
            .apply(snapshot::decode(&snapshot.next().unwrap().unwrap()).unwrap())
            .unwrap();
    }
    model
        .apply(Event::Delete {
            segment: 1,
            offset: 0,
        })
        .unwrap();
    model.apply(insert(5, "middle")).unwrap();
    for bytes in snapshot {
        restored
            .apply(snapshot::decode(&bytes.unwrap()).unwrap())
            .unwrap();
    }
    let mut restored = restored.finish().unwrap();
    assert_eq!(
        restored.segments[&1]
            .records
            .iter()
            .map(|(offset, _)| offset)
            .collect::<Vec<_>>(),
        [0, 10]
    );
    restored
        .apply(Event::Delete {
            segment: 1,
            offset: 0,
        })
        .unwrap();
    restored.apply(insert(5, "middle")).unwrap();
    let rows = |model: &Model| {
        model.segments[&1]
            .records
            .iter()
            .map(|(offset, record)| (offset, record.to_owned().key))
            .collect::<Vec<_>>()
    };
    assert_eq!(rows(&model), rows(&restored));
}

#[test]
fn dense_segment_snapshot_restores_one_hundred_thousand_extents() {
    let mut model = Model::default();
    for offset in 0..100_000 {
        model
            .apply(Event::Insert {
                slot: 0,
                segment: 1,
                offset,
                record: Record {
                    key: crate::residency::packed::key::SmallKey::new(&id(&offset.to_string())),
                    len: 1,
                    checksum: Some(offset),
                },
            })
            .unwrap();
    }
    model.apply(Event::Seal { segment: 1 }).unwrap();
    let mut restored = snapshot::Restore::default();
    for bytes in snapshot::Snapshot::new(model.clone()) {
        restored
            .apply(snapshot::decode(&bytes.unwrap()).unwrap())
            .unwrap();
    }
    let restored = restored.finish().unwrap();
    assert_eq!(restored.segments[&1].records.len(), 100_000);
    for (offset, record) in restored.segments[&1].records.iter() {
        assert_eq!(record.checksum, Some(offset));
        assert_eq!(
            crate::residency::packed::key::SmallIdentity::view(&record.key),
            crate::residency::packed::key::SmallIdentity::view(&id(&offset.to_string()))
        );
    }
}

#[test]
fn snapshot_restore_reuses_long_prefixes_across_batches() {
    let mut model = Model::default();
    let shared = "路\0".repeat(246);
    let mut offset = 0;
    // Every pass exceeds the batch byte limit before any prefix repeats.
    // The final character has a shared leading UTF-8 byte.
    for suffix in 'Ā'..='ď' {
        for group in 0..160 {
            let key = id(&format!("group-{group:03}/{shared}{suffix}"));
            model
                .apply(Event::Insert {
                    slot: 0,
                    segment: 1,
                    offset,
                    record: Record {
                        key: crate::residency::packed::key::SmallKey::new(&key),
                        len: 1,
                        checksum: Some(offset),
                    },
                })
                .unwrap();
            offset += 1;
        }
    }
    let mut short = id("short");
    short.object.bucket = "other-bucket".into();
    model
        .apply(Event::Insert {
            slot: 0,
            segment: 1,
            offset,
            record: Record {
                key: crate::residency::packed::key::SmallKey::new(&short),
                len: 1,
                checksum: Some(offset),
            },
        })
        .unwrap();
    model.apply(Event::Seal { segment: 1 }).unwrap();
    let original = &model.segments[&1].records;
    assert!(original.retained_prefix_bytes() > 128 << 10);
    assert!(original.key_parts(original.slots() - 1).0.is_empty());

    let mut restored = snapshot::Restore::default();
    let mut batches = 0;
    for bytes in snapshot::Snapshot::new(model.clone()) {
        let record = snapshot::decode(&bytes.unwrap()).unwrap();
        batches += usize::from(matches!(record, super::snapshot::SnapshotRecord::Rows(_)));
        restored.apply(record).unwrap();
    }
    let restored = restored.finish().unwrap();
    assert!(batches > 16, "expected repeated prefixes across batches");
    let recovered = &restored.segments[&1].records;
    assert_eq!(recovered.slots(), original.slots());
    for row in 0..original.slots() {
        assert_eq!(recovered.key_parts(row), original.key_parts(row));
    }
    assert_eq!(
        recovered.retained_prefix_bytes(),
        original.retained_prefix_bytes()
    );
}

#[test]
fn sealed_snapshot_preserves_deleted_rows_and_frozen_prefix_dictionaries() {
    let mut model = Model::default();
    for segment in 1..=2 {
        for offset in 0..300 {
            model
                .apply(Event::Insert {
                    slot: 0,
                    segment,
                    offset,
                    record: Record {
                        key: crate::residency::packed::key::SmallKey::new(&id(&format!(
                            "{}/{segment}/{offset}",
                            "path/".repeat(40)
                        ))),
                        len: 1,
                        checksum: Some(offset),
                    },
                })
                .unwrap();
        }
        model.apply(Event::Seal { segment }).unwrap();
        model.apply(Event::Delete { segment, offset: 7 }).unwrap();
    }
    let snapshot = snapshot::Snapshot::new(model.clone());
    model
        .apply(Event::Delete {
            segment: 1,
            offset: 8,
        })
        .unwrap();
    model
        .apply(Event::Delete {
            segment: 1,
            offset: 9,
        })
        .unwrap();
    let mut restored = snapshot::Restore::default();
    for bytes in snapshot {
        restored
            .apply(snapshot::decode(&bytes.unwrap()).unwrap())
            .unwrap();
    }
    let restored = restored.finish().unwrap();
    for segment in 1..=2 {
        let records = &restored.segments[&segment].records;
        assert_eq!(records.len(), 299);
        for (offset, record) in records.iter() {
            assert_ne!(offset, 7);
            assert_eq!(record.checksum, Some(offset));
            assert_eq!(
                record.key,
                crate::residency::packed::key::SmallKey::new(&id(&format!(
                    "{}/{segment}/{offset}",
                    "path/".repeat(40)
                )))
            );
        }
    }
    assert_eq!(model.segments[&1].records.len(), 297);
}

#[tokio::test]
async fn compact_journal_preserves_live_and_recovered_identity() {
    use crate::residency::packed::key::SmallIdentity;
    use crate::{small_store::SmallObjectStore, Lru};
    let dir = tempfile::tempdir().unwrap();
    let block = id("shared/路径");
    for recovered in [false, true] {
        let store = Arc::new(
            SmallObjectStore::open(dir.path().to_owned(), 128 << 10, 256 << 10, 4 << 20, None)
                .unwrap(),
        );
        let mut units = Vec::new();
        let index = Arc::new(crate::BlockIndex::new());
        store.restore_policy_units(&index, &mut units, true);
        let policy = Arc::new(Lru::from_recovered(index, units, store.len(), true));
        store.bind_policy(policy.clone());
        if !recovered {
            store
                .put(&block, Bytes::from_static(b"shared"))
                .await
                .unwrap();
        }
        let stream = store
            .streams()
            .into_iter()
            .find(|s| s.contains(&block))
            .unwrap();
        let journal_key = stream
            .journal
            .handle
            .query_blocking(|machine| Ok(machine.catalog.first_journal_key()))
            .unwrap();
        let locator_key = stream
            .entries
            .read()
            .unwrap()
            .get_key_value(&block as &dyn SmallIdentity)
            .unwrap()
            .0
            .clone();
        assert_eq!(journal_key, locator_key);
        assert_eq!(journal_key.0.block, policy.shared_identity(&block));
        assert_eq!(
            store.read(&block).await.unwrap().unwrap(),
            Bytes::from_static(b"shared")
        );
        store.maintain(true).await.unwrap();
    }
}

#[test]
fn legacy_snapshot_records_require_an_empty_cache() {
    for kind in [0, 4, 5, 8, 9] {
        let Err(error) = snapshot::decode(&[kind, 0, 0, 0, 0, 0, 0, 0, 0]) else {
            panic!("legacy snapshot record accepted");
        };
        assert_eq!(error.kind(), io::ErrorKind::InvalidData);
    }
}

#[test]
fn packed_snapshot_validates_keys_counts_and_extent_bounds() {
    let mut model = Model::default();
    model
        .apply(Event::Insert {
            slot: 0,
            segment: 1,
            offset: 0,
            record: Record {
                key: crate::residency::packed::key::SmallKey::new(&id("valid")),
                len: 5,
                checksum: None,
            },
        })
        .unwrap();
    model.apply(Event::Seal { segment: 1 }).unwrap();
    let frames = snapshot::Snapshot::new(model.clone())
        .collect::<io::Result<Vec<_>>>()
        .unwrap();
    let restore_header = || {
        let mut restored = snapshot::Restore::default();
        for bytes in &frames[..2] {
            restored.apply(snapshot::decode(bytes).unwrap()).unwrap();
        }
        restored
    };
    let catalog = LiveCatalog::default();
    let mut machine = JournalMachine::new(catalog.clone());
    for bytes in &frames[..2] {
        machine
            .restore(JournalMachine::decode_snapshot(bytes).unwrap())
            .unwrap();
    }
    let error = machine.finish_snapshot_restore().unwrap_err();
    assert_eq!(error.kind(), io::ErrorKind::InvalidData);
    assert_eq!(error.to_string(), "small snapshot segment row count");
    let cut = catalog.model_cut();
    assert_eq!(cut.next, 0);
    assert!(cut.segments.is_empty());

    // Single trailer row with no prefix. Its key starts after the frame
    // header and the row's offset, length, prefix index and suffix length.
    let mut broken = frames[2].to_vec();
    broken[28] = 0xff;
    assert!(
        matches!(snapshot::decode(&broken), Err(error) if error.kind() == io::ErrorKind::InvalidData)
    );
    assert!(
        matches!(snapshot::decode(&frames[2][..frames[2].len() - 1]), Err(error) if error.kind() == io::ErrorKind::InvalidData)
    );

    let mut broken = frames[2].to_vec();
    broken[14..18].copy_from_slice(&9u32.to_le_bytes());
    assert_eq!(
        restore_header()
            .apply(snapshot::decode(&broken).unwrap())
            .unwrap_err()
            .kind(),
        io::ErrorKind::InvalidData
    );
}

#[tokio::test]
async fn journal_restores_empty_snapshot_then_replays_wal_after_multi_batch_snapshot() {
    let dir = tempfile::tempdir().unwrap();
    let open = |catalog| {
        let service =
            JournalService::open(dir.path().to_owned(), Arc::new(()), Options::default()).unwrap();
        let handle = service.open_stream(
            "metadata".into(),
            JournalMachine::new(catalog),
            StreamOptions {
                checkpoint_bytes: u64::MAX,
                ..Default::default()
            },
        );
        (service, handle)
    };
    let catalog = LiveCatalog::default();
    let (service, handle) = open(catalog.clone());
    let handle = handle.unwrap();
    let empty = catalog.model_cut();
    assert_eq!(empty.next, 1);
    assert!(empty.segments.is_empty());

    // One extra row beyond the snapshot batch limit.
    let count = 4097;
    for offset in 0..count {
        let key = crate::residency::packed::key::SmallKey::new(&id(&offset.to_string()));
        handle
            .append(
                Event::Insert {
                    slot: 0,
                    segment: 1,
                    offset,
                    record: Record {
                        key,
                        len: 1,
                        checksum: Some(offset),
                    },
                },
                Ack::Written,
            )
            .await
            .unwrap();
    }
    handle
        .append(Event::Seal { segment: 1 }, Ack::Durable)
        .await
        .unwrap();
    assert_eq!(
        handle
            .query(|machine| Ok(machine.snapshot()?.count()))
            .await
            .unwrap(),
        4
    );
    handle.checkpoint().await.unwrap();
    handle
        .append(
            Event::Delete {
                segment: 1,
                offset: 0,
            },
            Ack::Durable,
        )
        .await
        .unwrap();
    drop(handle);
    drop(service);
    JournalService::wait_for_retiring(dir.path()).unwrap();

    let replayed = LiveCatalog::default();
    let (service, handle) = open(replayed.clone());
    drop(handle.unwrap());
    drop(service);
    JournalService::wait_for_retiring(dir.path()).unwrap();
    let cut = replayed.model_cut();
    let offsets: Vec<_> = cut.segments[&1]
        .records
        .iter()
        .map(|(offset, _)| offset)
        .collect();
    assert_eq!(offsets, (1..count).collect::<Vec<_>>());
    assert_eq!(cut.next, 2);

    let snapshot = std::fs::OpenOptions::new()
        .write(true)
        .open(dir.path().join("metadata/snapshot.00000000000000000002"))
        .unwrap();
    snapshot
        .set_len(snapshot.metadata().unwrap().len() - 1)
        .unwrap();
    let incomplete = LiveCatalog::default();
    let (_service, handle) = open(incomplete.clone());
    assert_eq!(handle.err().unwrap().kind(), io::ErrorKind::InvalidData);
    assert!(incomplete.model_cut().segments.is_empty());
}

#[test]
fn flush_boundaries_reject_record_splits_and_regression() {
    let mut model = Model::default();
    for (offset, key) in [(0, "a"), (5, "b")] {
        model
            .apply(Event::Insert {
                slot: 0,
                segment: 1,
                offset,
                record: Record {
                    key: crate::residency::packed::key::SmallKey::new(&id(key)),
                    len: 5,
                    checksum: Some(0),
                },
            })
            .unwrap();
    }
    for durable_end in [0, 3, 11] {
        assert!(model
            .apply(Event::Flush {
                segment: 1,
                durable_end
            })
            .is_err());
    }
    model
        .apply(Event::Flush {
            segment: 1,
            durable_end: 5,
        })
        .unwrap();
    model
        .apply(Event::Flush {
            segment: 1,
            durable_end: 10,
        })
        .unwrap();
    assert!(model
        .apply(Event::Flush {
            segment: 1,
            durable_end: 5
        })
        .is_err());
}

fn id(n: &str) -> BlockId {
    BlockId::new(
        ObjectId::new(Backend::S3, "bucket", n),
        0,
        1 << 20,
        Version::new("v1"),
    )
}
fn store(root: &Path) -> Arc<SegmentStore> {
    Arc::new(SegmentStore::open(root.to_owned(), 128 << 10, 256 << 10, 4 << 20, None).unwrap())
}
#[tokio::test]
async fn snapshot_does_not_block_appends_and_replays_mutations_after_its_cut() {
    let dir = tempfile::tempdir().unwrap();
    let store = store(dir.path());
    store
        .put(&id("a"), Bytes::from_static(b"first"))
        .await
        .unwrap();
    store.checkpoint().await.unwrap();
    // Include an unsealed object in the snapshot. Its later seal must apply to
    // the snapshot's insertion rather than requiring the old discarded log.
    store
        .put(&id("b"), Bytes::from_static(b"second"))
        .await
        .unwrap();
    let budget = crate::background::BackgroundBudget::new(&WorkerConfig {
        background_io_concurrency: 1,
        background_io_max_mb_per_sec: 0,
        background_delete_max_per_sec: 0,
        ..Default::default()
    });
    store.journal.set_budget(budget.clone());
    let permit = budget.io().await;
    let j = store.journal.clone();
    let checkpoint = tokio::spawn(async move { j.checkpoint().await });
    tokio::time::timeout(Duration::from_secs(2), async {
        while !dir
            .path()
            .join("metadata/journal.00000000000000000002")
            .exists()
        {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    let writes = tokio::time::timeout(Duration::from_secs(2), async {
        store
            .put(&id("c"), Bytes::from_static(b"third"))
            .await
            .unwrap();
        store.delete(&id("a")).await.unwrap();
        store.checkpoint().await.unwrap();
    })
    .await;
    drop(permit);
    writes.unwrap();
    checkpoint.await.unwrap().unwrap();
    drop(store);
    let recovered = self::store(dir.path());
    assert!(!recovered.contains(&id("a")));
    assert_eq!(
        recovered.read(&id("b")).await.unwrap().unwrap().as_ref(),
        b"second"
    );
    assert_eq!(
        recovered.read(&id("c")).await.unwrap().unwrap().as_ref(),
        b"third"
    );
    assert_eq!(
        files(dir.path())
            .iter()
            .filter(|p| p
                .file_name()
                .unwrap()
                .to_string_lossy()
                .starts_with("snapshot."))
            .count(),
        1
    );
    assert!(!files(dir.path())
        .iter()
        .any(|p| p.extension().is_some_and(|e| e == "index")));
}

#[tokio::test]
async fn corrupt_snapshot_is_rejected_without_deleting_payloads() {
    let dir = tempfile::tempdir().unwrap();
    let store = store(dir.path());
    store
        .put(&id("a"), Bytes::from_static(b"first"))
        .await
        .unwrap();
    store.maintain(true).await.unwrap();
    drop(store);
    let snapshot = files(dir.path())
        .into_iter()
        .find(|p| {
            p.file_name()
                .unwrap()
                .to_string_lossy()
                .starts_with("snapshot.")
        })
        .unwrap();
    std::fs::write(snapshot, b"broken snapshot").unwrap();
    let before = files(dir.path());
    assert!(
        SegmentStore::open(dir.path().to_owned(), 128 << 10, 256 << 10, 4 << 20, None).is_err()
    );
    assert_eq!(before, files(dir.path()));
}

#[tokio::test]
async fn reopening_after_cancelled_checkpoint_waits_for_retiring_writer() {
    let dir = tempfile::tempdir().unwrap();
    let store = store(dir.path());
    store
        .put(&id("a"), Bytes::from_static(b"first"))
        .await
        .unwrap();
    store.checkpoint().await.unwrap();
    let j = store.journal.clone();
    let request = tokio::spawn(async move { j.checkpoint().await });
    tokio::task::yield_now().await;
    request.abort();
    let _ = request.await;
    drop(store);
    let recovered = self::store(dir.path());
    assert!(recovered.contains(&id("a")));
}

#[tokio::test]
async fn shared_snapshot_budget_uses_the_journal_runtime_timer() {
    let dir = tempfile::tempdir().unwrap();
    let store = store(dir.path());
    store
        .journal
        .set_budget(crate::background::BackgroundBudget::new(&WorkerConfig {
            background_io_max_mb_per_sec: 1,
            background_delete_max_per_sec: 100,
            ..Default::default()
        }));
    store
        .put(&id("paced"), Bytes::from_static(b"payload"))
        .await
        .unwrap();
    tokio::time::timeout(Duration::from_secs(3), store.maintain(true))
        .await
        .unwrap()
        .unwrap();
    drop(store);
    let recovered = self::store(dir.path());
    assert!(recovered.contains(&id("paced")));
}

#[tokio::test]
async fn recovered_small_store_tail_uses_initial_snapshot_budget() {
    let dir = tempfile::tempdir().unwrap();
    let service =
        JournalService::open(dir.path().to_owned(), Arc::new(()), Options::default()).unwrap();
    let root = dir.path().join("small");
    let handle = service
        .open_stream(
            "small/metadata".into(),
            JournalMachine::new(LiveCatalog::default()),
            StreamOptions {
                checkpoint_bytes: u64::MAX,
                ..Default::default()
            },
        )
        .unwrap();
    let key = crate::residency::packed::key::SmallKey::new(&id(&"k".repeat(60 << 10)));
    let log = root.join("metadata/journal.00000000000000000001");
    let mut offset = 0;
    // Build a valid large tail without checkpointing it, as can remain after
    // process loss while the preceding generation's snapshot is in progress.
    while std::fs::metadata(&log).unwrap().len() < StreamOptions::default().checkpoint_bytes {
        handle
            .append(
                Event::Insert {
                    slot: 0,
                    segment: 1,
                    offset,
                    record: Record {
                        key: key.clone(),
                        len: 1,
                        checksum: Some(0),
                    },
                },
                Ack::Written,
            )
            .await
            .unwrap();
        handle
            .append(Event::Delete { segment: 1, offset }, Ack::Written)
            .await
            .unwrap();
        offset += 1;
    }
    handle
        .append(Event::SetNext { next: 2 }, Ack::Durable)
        .await
        .unwrap();
    drop(handle);
    drop(service);
    JournalService::wait_for_retiring(dir.path()).unwrap();

    let service =
        JournalService::open(dir.path().to_owned(), Arc::new(()), Options::default()).unwrap();
    let budget = crate::background::BackgroundBudget::new(&WorkerConfig {
        background_io_concurrency: 1,
        background_io_max_mb_per_sec: 0,
        background_delete_max_per_sec: 0,
        ..Default::default()
    });
    let permit = budget.io().await;
    let store = Arc::new(
        crate::small_store::SmallObjectStore::open_with_service(
            root.clone(),
            crate::small_store::SmallStoreOptions {
                threshold: 128 << 10,
                segment_size: 256 << 10,
                capacity: 4 << 20,
                compact: true,
            },
            None,
            Some(&service),
            Some(budget),
        )
        .unwrap(),
    );
    let snapshot = root.join("metadata/snapshot.tmp");
    tokio::time::timeout(Duration::from_secs(2), async {
        while !root.join("metadata/journal.00000000000000000002").exists() {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    tokio::time::sleep(Duration::from_millis(20)).await;
    let snapshot_exists = snapshot.exists();
    let retained = log.exists();
    drop(permit);
    assert!(
        !snapshot_exists,
        "recovery snapshot must wait for the shared I/O permit"
    );
    assert!(
        retained,
        "recovery must retain the old log until snapshot publication"
    );
    tokio::time::timeout(Duration::from_secs(5), store.maintain(true))
        .await
        .unwrap()
        .unwrap();
    assert!(!log.exists());
}
