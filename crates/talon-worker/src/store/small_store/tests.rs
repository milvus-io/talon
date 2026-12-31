use super::*;
use std::fs::File;
use std::io::{Read, Write};
use std::os::unix::fs::FileExt;
use std::path::Path;
use talon_core::{Backend, ObjectId, Version};

pub(super) fn crash(point: &str) {
    if std::env::var("TALON_SMALL_TEST_CRASH").as_deref() == Ok(point) {
        std::process::exit(71);
    }
}

#[tokio::test]
async fn crash_child() {
    let Ok(path) = std::env::var("TALON_SMALL_TEST_ROOT") else {
        return;
    };
    let store = open(Path::new(&path));
    for n in 0..10 {
        put(&store, &id(&n.to_string()), &vec![n as u8; 4096])
            .await
            .unwrap();
    }
    store.maintain(true).await.unwrap();
    for n in 0..9 {
        if n != 8 || std::env::var_os("TALON_SMALL_TEST_STALE_COPY").is_none() {
            store.delete(&id(&n.to_string())).await.unwrap();
        }
    }
    if let Ok(mode) = std::env::var("TALON_SMALL_TEST_STALE_COPY") {
        let pause = Arc::new(AppendPause::default());
        *store.reconcile_pause.lock().unwrap() = Some(pause.clone());
        let (compaction, staged_path) = tokio::join!(store.maintain(false), async {
            pause.entered.notified().await;
            let staged_path = store.path(staged_compaction_id(&store).await, "data");
            assert!(staged_path.exists());
            store.delete(&id("8")).await.unwrap();
            put(&store, &id("8"), b"re-admitted").await.unwrap();
            if mode == "all" {
                store.delete(&id("9")).await.unwrap();
            }
            // Checkpoint the new admission together with a staged segment that
            // contains the same key at a different address.
            store.checkpoint().await.unwrap();
            store.journal.checkpoint().await.unwrap();
            pause.resume.notify_one();
            staged_path
        });
        assert!(compaction.unwrap());
        assert_eq!(
            store.read(&id("8")).await.unwrap().unwrap(),
            b"re-admitted"[..]
        );
        assert_eq!(
            store.read(&id("9")).await.unwrap(),
            (mode == "partial").then(|| Bytes::from(vec![9; 4096]))
        );
        assert_eq!(staged_path.exists(), mode == "partial");
        return;
    }
    store.maintain(false).await.unwrap();
}

#[tokio::test]
async fn process_loss_at_each_publication_boundary() {
    for point in [
        "append_payload",
        "append_index",
        "seal_data",
        "seal_index",
        "seal_manifest",
        "delete_sync",
        "compact_copy",
        "compact_manifest",
        "compact_before_unlink",
    ] {
        let dir = tempfile::tempdir().unwrap();
        let status = std::process::Command::new(std::env::current_exe().unwrap())
            .args(["--exact", "store::small_store::tests::crash_child"])
            .env("TALON_SMALL_TEST_ROOT", dir.path())
            .env("TALON_SMALL_TEST_CRASH", point)
            .stdout(std::process::Stdio::null())
            .status()
            .unwrap();
        assert_eq!(status.code(), Some(71), "{point}");
        let store = open(dir.path());
        if matches!(
            point,
            "append_payload" | "append_index" | "seal_data" | "seal_index"
        ) {
            assert!(!store.contains(&id("0")), "{point}");
        } else {
            assert_eq!(
                store.read(&id("9")).await.unwrap().unwrap().as_ref(),
                vec![9; 4096]
            );
            if !matches!(point, "seal_manifest") {
                assert!(!store.contains(&id("0")), "{point}");
            }
            if point.starts_with("compact") {
                for n in 0..9 {
                    assert!(!store.contains(&id(&n.to_string())), "{point}");
                }
            }
        }
    }
}

#[tokio::test]
async fn recovery_preserves_readmission_across_partial_and_all_stale_compaction() {
    for mode in ["partial", "all"] {
        for point in [
            "compact_reconciled",
            "compact_manifest",
            "compact_before_unlink",
            "done",
        ] {
            let dir = tempfile::tempdir().unwrap();
            let status = std::process::Command::new(std::env::current_exe().unwrap())
                .args(["--exact", "store::small_store::tests::crash_child"])
                .env("TALON_SMALL_TEST_ROOT", dir.path())
                .env("TALON_SMALL_TEST_CRASH", point)
                .env("TALON_SMALL_TEST_STALE_COPY", mode)
                .stdout(std::process::Stdio::null())
                .status()
                .unwrap();
            assert_eq!(
                status.code(),
                Some(if point == "done" { 0 } else { 71 }),
                "{mode} {point}"
            );
            let store = open(dir.path());
            assert_eq!(
                store.read(&id("8")).await.unwrap().unwrap(),
                b"re-admitted"[..]
            );
            assert_eq!(
                store.read(&id("9")).await.unwrap(),
                (mode == "partial").then(|| Bytes::from(vec![9; 4096])),
                "{mode} {point}"
            );
            for n in 0..8 {
                assert!(!store.contains(&id(&n.to_string())), "{mode} {point} {n}");
            }
        }
    }
}

#[tokio::test]
async fn empty_reclaim_candidate_can_gain_live_rows_and_roll_during_copy() {
    let dir = tempfile::tempdir().unwrap();
    let store = open(dir.path());
    for key in ["garbage-1", "garbage-2"] {
        put(&store, &id(key), &vec![1; 96 << 10]).await.unwrap();
        store.delete(&id(key)).await.unwrap();
    }
    let old = store.state.lock().await.active.unwrap();
    let pause = Arc::new(AppendPause::default());
    *store.reconcile_pause.lock().unwrap() = Some(pause.clone());
    let compaction = store.maintain(false);
    let foreground = async {
        pause.entered.notified().await;
        put(&store, &id("survivor"), b"kept").await.unwrap();
        put(&store, &id("rollover"), &vec![2; 96 << 10])
            .await
            .unwrap();
        store.checkpoint().await.unwrap();
        {
            let state = store.state.lock().await;
            let source = &state.segments[&old];
            assert!(source.sealed && reclaimable(&state, old));
            assert_eq!(source.records, 1);
        }
        assert_eq!(
            store
                .entries
                .read()
                .unwrap()
                .get(&id("survivor").view())
                .unwrap()
                .segment,
            old
        );
        pause.resume.notify_one();
    };
    let (compaction, ()) = tokio::time::timeout(Duration::from_secs(5), async {
        tokio::join!(compaction, foreground)
    })
    .await
    .unwrap();
    assert!(!compaction.unwrap());
    assert_eq!(
        store.read(&id("survivor")).await.unwrap().unwrap(),
        b"kept"[..]
    );
    drop(store);
    let store = open(dir.path());
    assert_eq!(
        store.read(&id("survivor")).await.unwrap().unwrap(),
        b"kept"[..]
    );
}

#[tokio::test]
async fn compaction_drains_each_delete_wave_before_publication() {
    let dir = tempfile::tempdir().unwrap();
    let store = open(dir.path());
    const WAVES: usize = 8;
    const COPIED: usize = 64;
    put(&store, &id("garbage"), &vec![1; 96 << 10])
        .await
        .unwrap();
    for n in 0..COPIED {
        put(&store, &id(&n.to_string()), &n.to_le_bytes())
            .await
            .unwrap();
    }
    store.checkpoint().await.unwrap();
    store.delete(&id("garbage")).await.unwrap();
    let survivor = id(&WAVES.to_string());
    let segment_of = |key: &BlockId| {
        store
            .entries
            .read()
            .unwrap()
            .get(&key.view())
            .unwrap()
            .segment
    };
    let old = segment_of(&survivor);
    let budget = crate::background::BackgroundBudget::new(&talon_core::WorkerConfig {
        background_io_concurrency: 1,
        background_io_max_mb_per_sec: 0,
        background_delete_max_per_sec: 0,
        ..Default::default()
    });
    let mut pause = Arc::new(AppendPause::default());
    *store.reconcile_pause.lock().unwrap() = Some(pause.clone());
    let mut compaction = Box::pin(store.maintain_inner(false, false, Some(budget.clone())));
    let limit = Duration::from_secs(5);
    tokio::time::timeout(limit, async {
        tokio::select! {
            () = pause.entered.notified() => (),
            result = &mut compaction => panic!("compaction completed before pause: {result:?}"),
        }
    })
    .await
    .unwrap();

    let staged = staged_compaction_id(&store).await;
    let mut expected_bytes = budget.charged_bytes();
    budget.update(&talon_core::dynamic_config::WorkerDynamicConfig {
        background_io_max_mb_per_sec: Some(1),
        ..Default::default()
    });
    const QUEUED_BYTES: usize = 200_000;
    for wave in 0..WAVES {
        let key = id(&wave.to_string());
        let offset = store
            .entries
            .read()
            .unwrap()
            .get(&key.view())
            .unwrap()
            .offset;
        store.delete(&key).await.unwrap();
        store.delete(&key).await.unwrap();
        if wave == 0 {
            // A later deletion of the same key has a different physical address.
            put(&store, &key, b"new version").await.unwrap();
            store.delete(&key).await.unwrap();
        }
        assert_eq!(
            store
                .state
                .lock()
                .await
                .compaction_deletes
                .as_ref()
                .unwrap()
                .offsets,
            [offset]
        );
        let next = Arc::new(AppendPause::default());
        *store.reconcile_pause.lock().unwrap() = Some(next.clone());
        // Reaching the credit wait while another thread owns the Catalog
        // rules out a visibility scan on every retry, even with many survivors.
        let catalog = store.journal.catalog().clone();
        let (locked, ready) = std::sync::mpsc::sync_channel(0);
        let (release, released) = std::sync::mpsc::channel();
        let holder = std::thread::spawn(move || {
            catalog.with_catalog_writer(|| {
                locked.send(()).unwrap();
                released.recv_timeout(Duration::from_secs(5))
            })
        });
        ready.recv_timeout(limit).unwrap();
        let ahead = budget.bytes(QUEUED_BYTES);
        tokio::pin!(ahead);
        assert!(futures::poll!(&mut ahead).is_pending());
        pause.resume.notify_one();
        let polled = futures::poll!(&mut compaction);
        let _ = release.send(());
        holder
            .join()
            .unwrap()
            .expect("retry waited for the Catalog");
        assert!(polled.is_pending());
        expected_bytes += QUEUED_BYTES as u64 + 49;
        assert_eq!(budget.charged_bytes(), expected_bytes);
        assert_eq!(budget.available_io(), 1);
        assert!(store.publication.try_lock().is_ok());
        assert!(store
            .state
            .try_lock()
            .unwrap()
            .compaction_deletes
            .as_ref()
            .unwrap()
            .offsets
            .is_empty());

        assert_eq!(segment_of(&survivor), old);
        assert_eq!(
            store
                .journal
                .catalog()
                .segment_recovery_state(staged)
                .unwrap()
                .1,
            COPIED - wave,
            "staging must retain the current row until its tombstone is paid for"
        );
        put(
            &store,
            &id(&format!("foreground-{wave}")),
            b"foreground append",
        )
        .await
        .unwrap();
        tokio::time::timeout(limit, async {
            tokio::select! {
                () = next.entered.notified() => (),
                result = &mut compaction => panic!("compaction completed before retry: {result:?}"),
            }
        })
        .await
        .unwrap();
        pause = next;
    }

    pause.resume.notify_one();
    assert!(tokio::time::timeout(limit, &mut compaction)
        .await
        .unwrap()
        .unwrap());
    drop(compaction);
    assert_eq!(budget.charged_bytes(), expected_bytes);
    assert_ne!(segment_of(&survivor), old);
    assert!(store.state.lock().await.compaction_deletes.is_none());
    store.checkpoint().await.unwrap();
    store.tasks.drain().await;
    async fn verify(store: &SegmentStore) {
        for n in 0..COPIED {
            let expected = (n >= WAVES).then(|| Bytes::copy_from_slice(&n.to_le_bytes()));
            assert_eq!(store.read(&id(&n.to_string())).await.unwrap(), expected);
        }
        for wave in 0..WAVES {
            assert_eq!(
                store
                    .read(&id(&format!("foreground-{wave}")))
                    .await
                    .unwrap(),
                Some(Bytes::from_static(b"foreground append"))
            );
        }
    }
    verify(&store).await;
    drop(store);
    verify(&open(dir.path())).await;
}

#[tokio::test]
async fn failed_source_delete_stops_compaction_and_clears_tracking() {
    let dir = tempfile::tempdir().unwrap();
    let store = open(dir.path());
    put(&store, &id("garbage"), &vec![1; 96 << 10])
        .await
        .unwrap();
    put(&store, &id("deleted"), b"delete me").await.unwrap();
    put(&store, &id("survivor"), b"keep me").await.unwrap();
    store.checkpoint().await.unwrap();
    store.delete(&id("garbage")).await.unwrap();
    let pause = Arc::new(AppendPause::default());
    *store.reconcile_pause.lock().unwrap() = Some(pause.clone());
    let (compaction, ()) = tokio::time::timeout(Duration::from_secs(5), async {
        tokio::join!(store.maintain(false), async {
            pause.entered.notified().await;
            store
                .fail_delete_after_journal
                .store(true, std::sync::atomic::Ordering::Relaxed);
            let error = store.delete(&id("deleted")).await.unwrap_err();
            assert_eq!(error.to_string(), "injected failure after journal Delete");
            pause.resume.notify_one();
        })
    })
    .await
    .unwrap();
    assert_eq!(
        compaction.unwrap_err().to_string(),
        "small object store needs restart after failed mutation"
    );
    assert!(store.state.lock().await.compaction_deletes.is_none());
    drop(store);
    let reopened = open(dir.path());
    assert_eq!(reopened.read(&id("deleted")).await.unwrap(), None);
    assert_eq!(
        reopened.read(&id("survivor")).await.unwrap().unwrap(),
        b"keep me"[..]
    );
}

pub(super) async fn staged_compaction_id(store: &SegmentStore) -> u64 {
    let state = store.state.lock().await;
    store
        .journal
        .catalog()
        .journaled_segment_ids()
        .into_iter()
        .find(|id| !state.segments.contains_key(id))
        .expect("staged segment is journaled but unpublished")
}

fn id(name: &str) -> BlockId {
    BlockId::new(
        ObjectId::new(Backend::S3, "bucket", name),
        0,
        1 << 20,
        Version::new("v1"),
    )
}
fn open(root: &Path) -> Arc<SegmentStore> {
    Arc::new(SegmentStore::open(root.to_owned(), 128 << 10, 256 << 10, 4 << 20, None).unwrap())
}
async fn assert_segment_lengths(store: &SegmentStore, expected: u64) {
    let state = store.state.lock().await;
    assert_eq!(state.allocated, expected);
    assert_eq!(
        state.allocated,
        state.segments.values().map(|s| s.allocated).sum::<u64>()
    );
    for (&id, segment) in &state.segments {
        assert_eq!(
            segment.allocated,
            std::fs::metadata(store.path(id, "data")).unwrap().len()
        );
    }
}

#[cfg(target_os = "linux")]
#[tokio::test]
async fn post_eof_preallocation_never_leaks_through_delete_and_relocation() {
    use crate::store::preallocate_past_eof;
    use std::os::unix::fs::MetadataExt;
    let dir = tempfile::tempdir().unwrap();
    let store = open(dir.path());
    let dead = id("dead");
    let live = id("live");
    put(&store, &dead, &[1; 8192]).await.unwrap();
    let source = store.path(store.state.lock().await.active.unwrap(), "data");
    preallocate_past_eof(&source);
    put(&store, &live, b"kept").await.unwrap();
    let survivor = 4 + CHECKSUM_BYTES;
    let total = 8192 + CHECKSUM_BYTES + survivor;
    assert_segment_lengths(&store, total).await;
    assert_eq!(store.stats().unwrap().allocated_bytes, total);
    store.checkpoint().await.unwrap();
    assert_segment_lengths(&store, total).await;
    assert_eq!(store.stats().unwrap().allocated_bytes, total);
    // Drop the post-EOF extent between seal and delete, as XFS can on close.
    let before = std::fs::metadata(&source).unwrap();
    assert_eq!(before.len(), total);
    OpenOptions::new()
        .write(true)
        .open(&source)
        .unwrap()
        .set_len(total)
        .unwrap();
    let after = std::fs::metadata(&source).unwrap();
    assert_eq!(after.len(), total);
    assert!(before.blocks() * 512 >= after.blocks() * 512 + (1 << 19));
    store.delete(&dead).await.unwrap();
    assert_segment_lengths(&store, total).await;
    assert_eq!(store.stats().unwrap().allocated_bytes, total);
    preallocate_past_eof(&source);
    drop(store);

    let store = open(dir.path());
    assert_segment_lengths(&store, total).await;
    let staged = Arc::new(AppendPause::default());
    let published = Arc::new(AppendPause::default());
    *store.reconcile_pause.lock().unwrap() = Some(staged.clone());
    *store.unlink_pause.lock().unwrap() = Some(published.clone());
    let (result, ()) = tokio::join!(store.maintain(false), async {
        staged.entered.notified().await;
        let copy = store.path(staged_compaction_id(&store).await, "data");
        preallocate_past_eof(&copy);
        assert_segment_lengths(&store, total).await;
        assert_eq!(store.stats().unwrap().allocated_bytes, total + survivor);
        staged.resume.notify_one();
        published.entered.notified().await;
        assert_segment_lengths(&store, survivor).await;
        assert_eq!(store.stats().unwrap().allocated_bytes, total + survivor);
        published.resume.notify_one();
    });
    assert!(result.unwrap());
    assert!(!source.exists());
    assert_segment_lengths(&store, survivor).await;
    assert_eq!(store.stats().unwrap().allocated_bytes, survivor);
    drop(store);

    let store = open(dir.path());
    assert_segment_lengths(&store, survivor).await;
    store.delete(&live).await.unwrap();
    assert_segment_lengths(&store, survivor).await;
    assert!(store.maintain(false).await.unwrap());
    assert_segment_lengths(&store, 0).await;
    assert_eq!(store.stats().unwrap().allocated_bytes, 0);
    drop(store);
    assert_segment_lengths(&open(dir.path()), 0).await;
}

#[tokio::test]
async fn failed_payload_charges_only_the_prefix_on_disk() {
    let dir = tempfile::tempdir().unwrap();
    let store = open(dir.path());
    put(&store, &id("seed"), b"seed").await.unwrap();
    let prefix = 4 + CHECKSUM_BYTES;
    {
        let mut state = store.state.lock().await;
        let active = state.active.unwrap();
        let path = store.path(active, "data");
        // Simulate a partial write, then make the remaining write fail.
        OpenOptions::new()
            .write(true)
            .open(&path)
            .unwrap()
            .write_all_at(b"ab", prefix)
            .unwrap();
        state.segments.get_mut(&active).unwrap().writer =
            Some(Arc::new(File::open(path).unwrap().into()));
    }
    assert!(put(&store, &id("failed"), b"abcdef").await.is_err());
    assert_segment_lengths(&store, prefix + 2).await;
    assert_eq!(store.stats().unwrap().allocated_bytes, prefix + 2);
    assert!(!store.contains(&id("failed")));
}

#[cfg(target_os = "linux")]
#[test]
fn native_append_at_fd_limit_preserves_segment_length() {
    const CHILD: &str = "TALON_SMALL_EMFILE_CHILD";
    let Some(root) = std::env::var_os(CHILD) else {
        let dir = tempfile::tempdir().unwrap();
        let status = std::process::Command::new(std::env::current_exe().unwrap())
            .args(["--exact", std::thread::current().name().unwrap()])
            .env(CHILD, dir.path())
            .status()
            .unwrap();
        assert!(status.success());
        return;
    };
    let store = open(Path::new(&root));
    let mut runtime = monoio::RuntimeBuilder::<monoio::IoUringDriver>::new()
        .enable_all()
        .build()
        .unwrap();
    runtime.block_on(async {
        let ring = talon_uring::LocalRing::enter();
        put(&store, &id("seed"), b"seed").await.unwrap();
        let limit = libc::rlimit {
            rlim_cur: 64,
            rlim_max: 64,
        };
        // SAFETY: only the dedicated child loses the ability to open descriptors.
        assert_eq!(unsafe { libc::setrlimit(libc::RLIMIT_NOFILE, &limit) }, 0);
        let mut held = Vec::new();
        while let Ok(file) = File::open("/dev/null") {
            held.push(file);
        }
        let error = put(&store, &id("failed"), b"unwritten").await.unwrap_err();
        drop(held);
        assert_eq!(error.raw_os_error(), Some(libc::EMFILE));
        assert_segment_lengths(&store, 4 + CHECKSUM_BYTES).await;
        ring.drain().await;
    });
}

fn read_handle(handle: &BlockHandle) -> Vec<u8> {
    let file = File::from(handle.fd.try_clone().unwrap());
    let mut bytes = vec![0; handle.len as usize];
    file.read_exact_at(&mut bytes, handle.offset).unwrap();
    bytes
}

#[tokio::test]
async fn legacy_and_trailer_records_survive_the_same_checkpoint() {
    let dir = tempfile::tempdir().unwrap();
    let legacy = id("legacy");
    let current = id("current");
    let (journal, _) = journal::Journal::open(dir.path().to_owned(), None, None).unwrap();
    journal.catalog().activate_empty().unwrap();
    journal.start_checkpoints();
    let segment = journal.allocate().unwrap();
    let path = journal.data_path(segment);
    std::fs::create_dir_all(path.parent().unwrap()).unwrap();
    std::fs::write(&path, b"legacy bytes").unwrap();
    journal
        .append(
            journal::Event::Insert {
                slot: 0,
                segment,
                offset: 0,
                record: journal::Record {
                    key: SmallKey::new(&legacy),
                    len: b"legacy bytes".len() as u64,
                    checksum: Some(xxhash_rust::xxh3::xxh3_64(b"legacy bytes")),
                },
            },
            false,
        )
        .await
        .unwrap();
    journal
        .append(journal::Event::Seal { segment }, true)
        .await
        .unwrap();
    drop(journal);

    let store = open(dir.path());
    put(&store, &current, b"current bytes").await.unwrap();
    put(&store, &id("garbage"), &[1; 4096]).await.unwrap();
    store.maintain(true).await.unwrap();
    store.tasks.drain().await;
    drop(store);

    let store = open(dir.path());
    assert_eq!(
        store.read(&legacy).await.unwrap().unwrap(),
        b"legacy bytes"[..]
    );
    assert_eq!(
        store.read(&current).await.unwrap().unwrap(),
        b"current bytes"[..]
    );
    assert_eq!(
        std::fs::metadata(path).unwrap().len(),
        b"legacy bytes".len() as u64
    );
    put(&store, &current, b"current bytes").await.unwrap();
    assert!(put(&store, &current, b"changed bytes").await.is_err());
    let handle = store.get(&current).await.unwrap().unwrap();
    assert_eq!(read_handle(&handle), b"current bytes");
    let current = store.entries.read().unwrap().get(&current);
    let location = current.unwrap();
    assert!(location.checksum.is_none());
    let file = std::fs::OpenOptions::new()
        .write(true)
        .open(&location.file.path)
        .unwrap();
    file.write_all_at(
        &(!xxhash_rust::xxh3::xxh3_64(b"current bytes")).to_le_bytes(),
        location.offset + location.len,
    )
    .unwrap();
    let error = ReadLocation::retain(location)
        .await
        .unwrap()
        .read()
        .await
        .unwrap_err();
    assert!(error.to_string().contains("checksum"));
    store.delete(&id("garbage")).await.unwrap();
    let error = store.maintain(false).await.unwrap_err();
    assert!(error.to_string().contains("checksum"));
}

#[tokio::test]
async fn warm_segment_fd_is_shared_while_another_reader_holds_the_lock() {
    let fd: Arc<OwnedFd> = Arc::new(tempfile::tempfile().unwrap().into());
    let file = SegmentFile {
        path: PathBuf::new(),
        fd: tokio::sync::RwLock::new(Arc::downgrade(&fd)),
    };
    let _reader = file.fd.read().await;
    let retained = futures::FutureExt::now_or_never(file.open())
        .expect("a warm open must not wait for other readers")
        .unwrap();
    assert!(Arc::ptr_eq(&fd, &retained));
}

#[tokio::test]
async fn cold_segment_fd_rechecks_after_concurrent_misses() {
    let data = tempfile::NamedTempFile::new().unwrap();
    let file = SegmentFile {
        path: data.path().to_owned(),
        fd: tokio::sync::RwLock::default(),
    };
    // Queue both reads before either can request the write lock. Tokio grants
    // both read permits on release, so both readers observe the empty cache.
    let held = file.fd.write().await;
    let first = file.open();
    let second = file.open();
    tokio::pin!(first, second);
    assert!(futures::poll!(&mut first).is_pending());
    assert!(futures::poll!(&mut second).is_pending());
    drop(held);

    disk_io::BLOCKING_CALLS.with(|c| c.set(0));
    let (a, b) = tokio::time::timeout(Duration::from_secs(5), async {
        tokio::try_join!(first, second)
    })
    .await
    .unwrap()
    .unwrap();
    assert!(Arc::ptr_eq(&a, &b));
    assert_eq!(disk_io::BLOCKING_CALLS.with(|c| c.get()), 1);
    drop((a, b));
    assert!(file.fd.read().await.upgrade().is_none());
}

#[tokio::test]
async fn sparse_segments_do_not_exhaust_file_descriptors() {
    let dir = tempfile::tempdir().unwrap();
    let child = tokio::process::Command::new(std::env::current_exe().unwrap())
        .args([
            "--exact",
            "store::small_store::tests::limited_fd_child",
            "--nocapture",
        ])
        .env("TALON_SMALL_FD_TEST_ROOT", dir.path())
        .kill_on_drop(true)
        .output();
    let output = tokio::time::timeout(Duration::from_secs(30), child)
        .await
        .expect("limited-fd child timed out")
        .unwrap();
    assert!(
        output.status.success(),
        "{}\n{}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
}

#[tokio::test]
async fn limited_fd_child() {
    let Ok(path) = std::env::var("TALON_SMALL_FD_TEST_ROOT") else {
        return;
    };
    let limit = libc::rlimit {
        rlim_cur: 64,
        rlim_max: 64,
    };
    // SAFETY: a separate test process changes only its own descriptor limit.
    assert_eq!(unsafe { libc::setrlimit(libc::RLIMIT_NOFILE, &limit) }, 0);
    let count_fds = || std::fs::read_dir("/proc/self/fd").unwrap().count();
    let root = Path::new(&path);
    let reopen = || {
        Arc::new(
            SmallObjectStore::open(root.to_owned(), 128 << 10, 256 << 10, 4 << 20, None).unwrap(),
        )
    };
    let store = reopen();
    // Include the store's fixed journal/runtime descriptors before measuring
    // growth from sealed segments and recovery.
    let baseline = count_fds();
    for n in 0..96 {
        store
            .put(&id(&n.to_string()), Bytes::from(vec![n as u8; 4096]))
            .await
            .unwrap();
        store.maintain(true).await.unwrap();
        assert!(
            count_fds() <= baseline + 8,
            "sealing must release idle descriptors"
        );
    }
    store.tasks.drain().await;
    drop(store);
    let store = reopen();
    assert!(
        count_fds() <= baseline + 2,
        "recovery must not retain per-segment descriptors"
    );
    for n in 0..96 {
        assert!(store.contains(&id(&n.to_string())));
        assert_eq!(
            store
                .read(&id(&n.to_string()))
                .await
                .unwrap()
                .unwrap()
                .as_ref(),
            vec![n as u8; 4096]
        );
    }
    let held = store.get(&id("0")).await.unwrap().unwrap();
    let another = store.get(&id("0")).await.unwrap().unwrap();
    assert!(
        Arc::ptr_eq(&held.fd, &another.fd),
        "overlapping readers share a descriptor"
    );
    drop(another);
    store.delete(&id("0")).await.unwrap();
    store.maintain(false).await.unwrap();
    assert_eq!(read_handle(&held), vec![0; 4096]);
    assert!(store.stats().unwrap().retired_bytes > 0);
    drop(held);
    assert_eq!(store.stats().unwrap().retired_bytes, 0);
    store
        .put(&id("continued"), Bytes::from_static(b"after restart"))
        .await
        .unwrap();
    store.maintain(true).await.unwrap();
    store.tasks.drain().await;
    drop(store);
    let store = reopen();
    assert!(!store.contains(&id("0")));
    assert_eq!(
        store.read(&id("continued")).await.unwrap().unwrap(),
        "after restart"
    );
    assert!(count_fds() <= baseline + 2);
}

#[tokio::test]
async fn pending_open_retains_old_inode_before_compaction_unlinks() {
    let dir = tempfile::tempdir().unwrap();
    let store = open(dir.path());
    put(&store, &id("held"), b"original").await.unwrap();
    store.maintain(true).await.unwrap();
    // Pause a lookup after taking its directory lease and before opening the
    // sealed file; this is the interval in which unlink used to require an fd.
    let lease = store.readers.read().await;
    let loc = store
        .entries
        .read()
        .unwrap()
        .get(&id("held") as &dyn SmallIdentity)
        .unwrap()
        .clone();
    assert!(loc.file.fd.read().await.upgrade().is_none());
    store.delete(&id("held")).await.unwrap();
    let collector = store.clone();
    let gc = tokio::spawn(async move { collector.maintain(false).await.unwrap() });
    tokio::task::yield_now().await;
    assert!(!gc.is_finished());
    let retained = ReadLocation::retain(loc).await.unwrap();
    let handle = retained.range(0, retained.len()).unwrap();
    drop(retained);
    drop(lease);
    assert!(gc.await.unwrap());
    assert_eq!(read_handle(&handle), b"original");
    assert!(store.stats().unwrap().retired_bytes > 0);
    drop(handle);
    assert_eq!(store.stats().unwrap().retired_bytes, 0);
}

#[tokio::test]
async fn packed_ranges_recovery_and_threshold_changes() {
    let dir = tempfile::tempdir().unwrap();
    let store = open(dir.path());
    for n in 0..100 {
        put(&store, &id(&n.to_string()), &vec![n as u8; 3072])
            .await
            .unwrap();
    }
    store.maintain(true).await.unwrap();
    let stats = store.stats().unwrap();
    assert!(stats.segments <= 3); // two sealed segments plus a prepared spare
    assert!(stats.allocated_bytes < 400_000);
    drop(store);
    let recovered = SegmentStore::open(dir.path().to_owned(), 0, 256 << 10, 4 << 20, None).unwrap();
    assert!(!recovered.accepts(&id("1"), 3072));
    for n in 0..100 {
        assert_eq!(
            read_handle(&recovered.get(&id(&n.to_string())).await.unwrap().unwrap()),
            vec![n as u8; 3072]
        );
    }
}

#[tokio::test]
async fn unpublished_active_segment_is_discarded_on_restart() {
    let dir = tempfile::tempdir().unwrap();
    let store = open(dir.path());
    put(&store, &id("sealed"), b"saved").await.unwrap();
    store.maintain(true).await.unwrap();
    put(&store, &id("active"), b"discard").await.unwrap();
    store.tasks.drain().await;
    drop(store);
    let store = open(dir.path());
    assert!(store.contains(&id("sealed")));
    assert!(!store.contains(&id("active")));
    assert_eq!(store.stats().unwrap().segments, 1);
}

#[tokio::test]
async fn deletion_is_recovered_and_compaction_preserves_open_handles() {
    let dir = tempfile::tempdir().unwrap();
    let store = open(dir.path());
    for n in 0..10 {
        put(&store, &id(&n.to_string()), &vec![n as u8; 4096])
            .await
            .unwrap();
    }
    store.maintain(true).await.unwrap();
    let old = store.get(&id("9")).await.unwrap().unwrap();
    for n in 0..9 {
        store.delete(&id(&n.to_string())).await.unwrap();
    }
    assert!(store.maintain(false).await.unwrap());
    assert_eq!(read_handle(&old), vec![9; 4096]);
    assert!(store.stats().unwrap().retired_bytes > 0);
    let new = store.get(&id("9")).await.unwrap().unwrap();
    assert_eq!(read_handle(&new), vec![9; 4096]);
    drop(old);
    assert_eq!(store.stats().unwrap().retired_bytes, 0);
    drop(new);
    drop(store);
    let store = open(dir.path());
    for n in 0..9 {
        assert!(!store.contains(&id(&n.to_string())));
    }
    assert!(store.contains(&id("9")));
}

#[tokio::test]
async fn tombstones_prevent_resurrection_without_compaction() {
    let dir = tempfile::tempdir().unwrap();
    let store = open(dir.path());
    put(&store, &id("a"), b"first").await.unwrap();
    put(&store, &id("b"), b"second").await.unwrap();
    store.maintain(true).await.unwrap();
    store.delete(&id("a")).await.unwrap();
    drop(store);
    let store = open(dir.path());
    assert!(!store.contains(&id("a")));
    assert!(store.contains(&id("b")));
}

#[tokio::test]
async fn incomplete_log_tail_preserves_acknowledged_delete() {
    let dir = tempfile::tempdir().unwrap();
    let store = open(dir.path());
    put(&store, &id("a"), b"first").await.unwrap();
    put(&store, &id("b"), b"second").await.unwrap();
    store.maintain(true).await.unwrap();
    store.delete(&id("a")).await.unwrap();
    drop(store);
    let log = files(dir.path())
        .into_iter()
        .filter(|p| {
            p.file_name()
                .unwrap()
                .to_string_lossy()
                .starts_with("journal.")
        })
        .max()
        .unwrap();
    OpenOptions::new()
        .append(true)
        .open(log)
        .unwrap()
        .write_all(&[9, 0, 0])
        .unwrap();
    let store = open(dir.path());
    assert!(!store.contains(&id("a")));
    assert!(store.contains(&id("b")));
}

#[tokio::test]
async fn committed_log_corruption_fails_closed() {
    let dir = tempfile::tempdir().unwrap();
    let store = open(dir.path());
    put(&store, &id("a"), b"first").await.unwrap();
    store.maintain(true).await.unwrap();
    store.delete(&id("a")).await.unwrap();
    drop(store);
    let log = files(dir.path())
        .into_iter()
        .filter(|p| {
            p.file_name()
                .unwrap()
                .to_string_lossy()
                .starts_with("journal.")
        })
        .max()
        .unwrap();
    OpenOptions::new()
        .write(true)
        .open(log)
        .unwrap()
        .write_all_at(&[255], 12)
        .unwrap();
    assert!(
        SegmentStore::open(dir.path().to_owned(), 128 << 10, 256 << 10, 4 << 20, None).is_err()
    );
}

#[tokio::test]
async fn checkpoint_excludes_orphan_replacement() {
    let dir = tempfile::tempdir().unwrap();
    let store = open(dir.path());
    put(&store, &id("a"), b"first").await.unwrap();
    store.maintain(true).await.unwrap();
    let source = store.path(
        store
            .entries
            .read()
            .unwrap()
            .values()
            .next()
            .unwrap()
            .segment,
        "data",
    );
    let orphan = store.path(1000, "data");
    drop(store);
    std::fs::create_dir_all(orphan.parent().unwrap()).unwrap();
    std::fs::copy(source, &orphan).unwrap();
    let store = open(dir.path());
    assert_eq!(store.stats().unwrap().segments, 1);
    assert_eq!(
        store.read(&id("a")).await.unwrap().unwrap().as_ref(),
        b"first"
    );
    assert!(!orphan.exists());
    assert!(
        store
            .journal
            .next
            .load(std::sync::atomic::Ordering::Relaxed)
            > 1000
    );
}

pub(crate) fn files(root: &Path) -> Vec<PathBuf> {
    let mut pending = vec![root.to_owned()];
    let mut files = Vec::new();
    while let Some(path) = pending.pop() {
        for e in std::fs::read_dir(path).unwrap() {
            let e = e.unwrap();
            if e.file_type().unwrap().is_dir() {
                pending.push(e.path());
            } else {
                files.push(e.path());
            }
        }
    }
    files
}

#[tokio::test]
async fn same_identity_is_immutable_and_large_object_tails_are_excluded() {
    let dir = tempfile::tempdir().unwrap();
    let store = open(dir.path());
    put(&store, &id("a"), b"first").await.unwrap();
    assert!(put(&store, &id("a"), b"other").await.is_err());
    let mut tail = id("tail");
    tail.offset = 1 << 20;
    assert!(!store.accepts(&tail, 100));
    assert!(!store.accepts(&id("limit"), 128 << 10));
}

#[tokio::test]
async fn concurrent_read_delete_and_compaction_do_not_mutate_old_extents() {
    let dir = tempfile::tempdir().unwrap();
    let store = open(dir.path());
    for n in 0..100 {
        put(&store, &id(&n.to_string()), &vec![n as u8; 1000])
            .await
            .unwrap();
    }
    store.maintain(true).await.unwrap();
    let reader = store.clone();
    let thread = tokio::spawn(async move {
        for _ in 0..100 {
            for n in 0..100 {
                if let Some(handle) = reader.get(&id(&n.to_string())).await.unwrap() {
                    assert_eq!(read_handle(&handle), vec![n as u8; 1000]);
                }
            }
        }
    });
    for n in 0..90 {
        store.delete(&id(&n.to_string())).await.unwrap();
    }
    store.maintain(false).await.unwrap();
    thread.await.unwrap();
    for n in 0..90 {
        assert!(!store.contains(&id(&n.to_string())));
    }
}

#[cfg(target_os = "linux")]
#[tokio::test]
async fn slow_sendfile_survives_retirement() {
    use std::os::{fd::AsRawFd, unix::net::UnixStream};
    let dir = tempfile::tempdir().unwrap();
    let store = open(dir.path());
    let payload = vec![0x5a; 120 << 10];
    put(&store, &id("wire"), &payload).await.unwrap();
    store.maintain(true).await.unwrap();
    let handle = store.get(&id("wire")).await.unwrap().unwrap();
    let (tx, mut rx) = UnixStream::pair().unwrap();
    let size: libc::c_int = 4096;
    // SAFETY: a live socket and a pointer to an initialized integer.
    assert_eq!(
        unsafe {
            libc::setsockopt(
                tx.as_raw_fd(),
                libc::SOL_SOCKET,
                libc::SO_SNDBUF,
                &size as *const _ as *const _,
                std::mem::size_of_val(&size) as _,
            )
        },
        0
    );
    rx.set_read_timeout(Some(Duration::from_secs(10))).unwrap();
    tx.set_write_timeout(Some(Duration::from_secs(10))).unwrap();
    let sender = std::thread::spawn(move || {
        crate::sendfile::send_file_range(&tx, &*handle.fd, handle.offset, handle.len, 4096).unwrap()
    });
    let mut received = vec![0; payload.len()];
    rx.read_exact(&mut received[..4096]).unwrap();
    store.delete(&id("wire")).await.unwrap();
    store.maintain(false).await.unwrap();
    assert!(!store.contains(&id("wire")));
    for chunk in received[4096..].chunks_mut(4096) {
        rx.read_exact(chunk).unwrap();
        std::thread::sleep(Duration::from_millis(1));
    }
    assert_eq!(sender.join().unwrap(), payload.len() as u64);
    assert_eq!(received, payload);
}

/// Local filesystem comparison, deliberately excluded from routine CI. This
/// measures layout and warm-filesystem recovery, not cold-device throughput.
#[tokio::test]
#[ignore]
async fn small_layout_probe() {
    use talon_core::ObjectStore;
    fn usage(root: &Path) -> (u64, u64) {
        let mut todo = vec![root.to_owned()];
        let mut files = 0;
        let mut allocated = 0;
        while let Some(path) = todo.pop() {
            let metadata = std::fs::metadata(&path).unwrap();
            if metadata.is_dir() {
                todo.extend(std::fs::read_dir(path).unwrap().map(|e| e.unwrap().path()));
            } else {
                allocated += metadata.len();
                files += 1;
            }
        }
        (files, allocated)
    }
    let dir = tempfile::tempdir().unwrap();
    let payload = Bytes::from(vec![7; 3072]);
    let whole = crate::WholeBlockStore::open(dir.path().join("whole")).unwrap();
    let start = Instant::now();
    for n in 0..10_000 {
        whole
            .put(&id(&format!("object/{n:08}")), payload.clone())
            .await
            .unwrap();
    }
    let whole_write = start.elapsed();
    let start = Instant::now();
    let index = crate::BlockIndex::new();
    whole.restore_index(&index).unwrap();
    let whole_restore = start.elapsed();
    assert_eq!(index.len(), 10_000);
    drop(index);
    let store = Arc::new(
        SegmentStore::open(
            dir.path().join("packed"),
            128 << 10,
            64 << 20,
            1 << 30,
            None,
        )
        .unwrap(),
    );
    let start = Instant::now();
    for n in 0..10_000 {
        put(&store, &id(&format!("object/{n:08}")), &payload)
            .await
            .unwrap();
    }
    store.maintain(true).await.unwrap();
    let packed_write = start.elapsed();
    drop(store);
    let start = Instant::now();
    let store = Arc::new(
        SegmentStore::open(
            dir.path().join("packed"),
            128 << 10,
            64 << 20,
            1 << 30,
            None,
        )
        .unwrap(),
    );
    let mut units = Vec::new();
    store
        .restore_policy_units(&mut units, &HashMap::new(), true)
        .unwrap();
    let policy =
        crate::Lru::from_recovered(Arc::new(crate::BlockIndex::new()), units, 10_000, true);
    let packed_restore = start.elapsed();
    assert_eq!(policy.len(), 10_000);
    let whole_usage = usage(&dir.path().join("whole"));
    let packed_usage = usage(&dir.path().join("packed"));
    println!(
        "{}",
        serde_json::json!({"objects":10000,"payload_bytes":3072,
        "whole":{"write_ms":whole_write.as_millis(),"restore_ms":whole_restore.as_millis(),"files":whole_usage.0,"file_bytes":whole_usage.1},
        "packed":{"write_ms":packed_write.as_millis(),"restore_ms":packed_restore.as_millis(),"files":packed_usage.0,"file_bytes":packed_usage.1}})
    );
    assert!(packed_usage.1 < whole_usage.1);
    assert!(packed_usage.0 < whole_usage.0 / 100);
}

async fn put(store: &Arc<SegmentStore>, id: &BlockId, bytes: &[u8]) -> io::Result<u64> {
    store.put(id, Bytes::copy_from_slice(bytes)).await
}

#[tokio::test]
async fn accepted_small_mutation_survives_caller_cancellation() {
    let dir = tempfile::tempdir().unwrap();
    let store = open(dir.path());
    let gate = store.state.lock().await;
    let writer = store.clone();
    let task = tokio::spawn(async move {
        writer
            .put(&id("cancelled"), Bytes::from_static(b"complete"))
            .await
    });
    tokio::time::timeout(Duration::from_secs(5), async {
        while store.tasks.active_count() == 0 {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    task.abort();
    let _ = task.await;
    drop(gate);
    store.tasks.drain().await;
    assert_eq!(
        store
            .read(&id("cancelled"))
            .await
            .unwrap()
            .unwrap()
            .as_ref(),
        b"complete"
    );
    store.maintain(true).await.unwrap();
    drop(store);
    let store = open(dir.path());
    assert_eq!(
        store
            .read(&id("cancelled"))
            .await
            .unwrap()
            .unwrap()
            .as_ref(),
        b"complete"
    );
}

#[cfg(target_os = "linux")]
#[test]
fn native_small_io_uses_current_ring_without_blocking_fallback() {
    let dir = tempfile::tempdir().unwrap();
    let store = open(dir.path());
    let mut runtime = monoio::RuntimeBuilder::<monoio::IoUringDriver>::new()
        .enable_all()
        .build()
        .unwrap();
    runtime.block_on(async {
        let ring = talon_uring::LocalRing::enter();
        let native_calls = || disk_io::NATIVE_CALLS.with(|c| c.get());
        disk_io::BLOCKING_CALLS.with(|c| c.set(0));
        for n in 0..10 {
            let before = native_calls();
            put(&store, &id(&n.to_string()), &vec![n as u8; 3072])
                .await
                .unwrap();
            assert!(native_calls() > before);
        }
        store.flush().await.unwrap();
        {
            let state = store.state.lock().await;
            let segment = &state.segments[&state.active.unwrap()];
            assert_eq!(segment.durable_end, 10 * (3072 + CHECKSUM_BYTES));
            assert!(!segment.sealed);
        }
        store.maintain(true).await.unwrap();
        let old = store.get(&id("9")).await.unwrap().unwrap();
        let before = native_calls();
        for n in 0..9 {
            store.delete(&id(&n.to_string())).await.unwrap();
        }
        assert_eq!(native_calls(), before, "tombstones need no segment I/O");
        store.maintain(false).await.unwrap();
        assert!(native_calls() > before);
        assert_eq!(
            store.read(&id("9")).await.unwrap().unwrap().as_ref(),
            vec![9; 3072]
        );
        // Verify the old inode using the same buffered native read adapter.
        assert_eq!(
            disk_io::read(old.fd, old.offset, old.len as usize)
                .await
                .unwrap()
                .as_ref(),
            vec![9; 3072]
        );
        ring.drain().await;
        assert_eq!(disk_io::BLOCKING_CALLS.with(|c| c.get()), 0);
    });
}

#[tokio::test]
async fn capacity_is_a_runtime_eviction_target_not_an_engine_admission_limit() {
    let dir = tempfile::tempdir().unwrap();
    let capacity = 1 << 20;
    let store = Arc::new(
        SegmentStore::open(dir.path().to_owned(), 128 << 10, 256 << 10, capacity, None).unwrap(),
    );
    // No runtime eviction here: prove that passing the soft target itself
    // cannot reject an otherwise valid write or poison later admissions.
    for n in 0..320 {
        put(&store, &id(&n.to_string()), &vec![n as u8; 4096])
            .await
            .unwrap();
    }
    assert!(store.stats().unwrap().allocated_bytes > capacity);
    for n in [0, 255, 319] {
        assert_eq!(
            store
                .read(&id(&n.to_string()))
                .await
                .unwrap()
                .unwrap()
                .as_ref(),
            vec![n as u8; 4096]
        );
    }
}

#[derive(Default)]
pub(super) struct SealPause {
    pub(super) entered: tokio::sync::Notify,
    pub(super) resume: tokio::sync::Notify,
}

#[tokio::test]
async fn rollover_writes_spare_while_seal_waits_and_bounds_backlog() {
    let dir = tempfile::tempdir().unwrap();
    let store = open(dir.path());
    // Two 100 KiB records fit; a third rotates the 256 KiB segment.
    let bytes = vec![7; 100 << 10];
    put(&store, &id("a"), &bytes).await.unwrap();
    put(&store, &id("b"), &bytes).await.unwrap();
    store.tasks.drain().await;
    let spare = store.state.lock().await.standby.unwrap();
    let pause = Arc::new(SealPause::default());
    *store.seal_pause.lock().unwrap() = Some(pause.clone());
    put(&store, &id("c"), &bytes).await.unwrap();
    pause.entered.notified().await;
    tokio::time::timeout(Duration::from_secs(2), put(&store, &id("d"), &bytes))
        .await
        .unwrap()
        .unwrap();
    {
        let state = store.state.lock().await;
        assert_eq!(state.active, Some(spare));
        assert!(state.sealing.is_some());
        assert!(state.standby.is_some());
        assert_eq!(state.segments.len(), 3);
    }
    // A second rotation must wait: at most one sealing segment is allowed.
    let writer = store.clone();
    let mut next = tokio::spawn(async move { put(&writer, &id("e"), &vec![7; 100 << 10]).await });
    assert!(tokio::time::timeout(Duration::from_millis(50), &mut next)
        .await
        .is_err());
    // Delete cannot race manifest publication and lose its tombstone.
    let deleting = store.clone();
    let mut delete = tokio::spawn(async move { deleting.delete(&id("a")).await });
    assert!(tokio::time::timeout(Duration::from_millis(50), &mut delete)
        .await
        .is_err());
    *store.seal_pause.lock().unwrap() = None;
    pause.resume.notify_one();
    next.await.unwrap().unwrap();
    delete.await.unwrap().unwrap();
    store.maintain(true).await.unwrap();
    store.tasks.drain().await;
    drop(store);
    let recovered = open(dir.path());
    assert!(!recovered.contains(&id("a")));
    for name in ["b", "c", "d", "e"] {
        assert_eq!(
            recovered.read(&id(name)).await.unwrap().unwrap().as_ref(),
            bytes
        );
    }
}

#[tokio::test]
async fn spare_creation_failure_wakes_waiters_and_fails_checkpoint() {
    let dir = tempfile::tempdir().unwrap();
    let store = open(dir.path());
    let bytes = vec![7; 100 << 10];
    put(&store, &id("a"), &bytes).await.unwrap();
    put(&store, &id("b"), &bytes).await.unwrap();
    store.tasks.drain().await;
    let next = store
        .journal
        .next
        .load(std::sync::atomic::Ordering::Relaxed);
    // create_new must fail without touching an existing file.
    std::fs::create_dir_all(store.path(next, "data").parent().unwrap()).unwrap();
    std::fs::write(store.path(next, "data"), b"collision").unwrap();
    // The asynchronous creation failure may now precede C's I/O completion.
    let _ = tokio::time::timeout(Duration::from_secs(2), put(&store, &id("c"), &bytes))
        .await
        .unwrap();
    store.tasks.drain().await;
    assert!(store.maintain(true).await.is_err());
    assert!(put(&store, &id("d"), &bytes).await.is_err());
    assert_eq!(
        std::fs::read(store.path(next, "data")).unwrap(),
        b"collision"
    );
}

#[tokio::test]
async fn cancelled_checkpoint_finishes_owned_seal() {
    let dir = tempfile::tempdir().unwrap();
    let store = open(dir.path());
    put(&store, &id("a"), b"saved").await.unwrap();
    store.tasks.drain().await;
    let pause = Arc::new(SealPause::default());
    *store.seal_pause.lock().unwrap() = Some(pause.clone());
    let writer = store.clone();
    let checkpoint = tokio::spawn(async move { writer.maintain(true).await });
    pause.entered.notified().await;
    checkpoint.abort();
    let _ = checkpoint.await;
    *store.seal_pause.lock().unwrap() = None;
    pause.resume.notify_one();
    store.tasks.drain().await;
    drop(store);
    assert_eq!(
        open(dir.path())
            .read(&id("a"))
            .await
            .unwrap()
            .unwrap()
            .as_ref(),
        b"saved"
    );
}

#[tokio::test]
async fn failed_manifest_publication_poison_wakes_rotation_waiter() {
    let dir = tempfile::tempdir().unwrap();
    let store = open(dir.path());
    let bytes = vec![7; 100 << 10];
    put(&store, &id("a"), &bytes).await.unwrap();
    put(&store, &id("b"), &bytes).await.unwrap();
    store.tasks.drain().await;
    let pause = Arc::new(SealPause::default());
    *store.seal_pause.lock().unwrap() = Some(pause.clone());
    put(&store, &id("c"), &bytes).await.unwrap();
    pause.entered.notified().await;
    put(&store, &id("d"), &bytes).await.unwrap();
    let writer = store.clone();
    let mut next = tokio::spawn(async move { put(&writer, &id("e"), &vec![7; 100 << 10]).await });
    assert!(tokio::time::timeout(Duration::from_millis(50), &mut next)
        .await
        .is_err());
    store
        .journal
        .control
        .fail
        .store(true, std::sync::atomic::Ordering::Relaxed);
    *store.seal_pause.lock().unwrap() = None;
    pause.resume.notify_one();
    assert!(tokio::time::timeout(Duration::from_secs(2), next)
        .await
        .unwrap()
        .unwrap()
        .is_err());
    store.tasks.drain().await;
    assert!(store.maintain(true).await.is_err());
    drop(store);
    // No manifest was published; neither the sealing nor new active data is recovered.
    let recovered = open(dir.path());
    for name in ["a", "b", "c", "d"] {
        assert!(!recovered.contains(&id(name)));
    }
}

#[derive(Default)]
pub(crate) struct AppendPause {
    pub(crate) entered: tokio::sync::Notify,
    pub(crate) resume: tokio::sync::Notify,
}

#[tokio::test]
async fn out_of_order_append_rollover_and_cancelled_caller_preserve_seal_barrier() {
    let dir = tempfile::tempdir().unwrap();
    let store = open(dir.path());
    put(&store, &id("seed"), b"seed").await.unwrap();
    store.tasks.drain().await;
    let old = store.state.lock().await.active.unwrap();
    let pause = Arc::new(AppendPause::default());
    *store.append_pause.lock().unwrap() = Some(pause.clone());
    let first = store.clone();
    let request = tokio::spawn(async move { put(&first, &id("a"), &vec![1; 100 << 10]).await });
    pause.entered.notified().await;
    tokio::time::timeout(
        Duration::from_secs(2),
        put(&store, &id("b"), &vec![2; 100 << 10]),
    )
    .await
    .unwrap()
    .unwrap();
    assert!(!store.contains(&id("a")));
    assert!(
        store.contains(&id("b")),
        "later append publishes independently"
    );
    assert_segment_lengths(&store, 4 + (200 << 10) + 3 * CHECKSUM_BYTES).await;
    // Reserved A + completed B fill the old segment; C must use the spare.
    tokio::time::timeout(
        Duration::from_secs(2),
        put(&store, &id("c"), &vec![3; 100 << 10]),
    )
    .await
    .unwrap()
    .unwrap();
    {
        let state = store.state.lock().await;
        assert_eq!(state.sealing, Some(old));
        assert_ne!(state.active, Some(old));
        assert_eq!(state.segments[&old].in_flight.len(), 1);
        assert!(!state.segments[&old].sealed);
        assert!(state.segments[&old].bytes + state.segments[&old].metadata <= store.segment_size);
    }
    let checking = store.clone();
    let mut checkpoint = tokio::spawn(async move { checking.maintain(true).await });
    assert!(
        tokio::time::timeout(Duration::from_millis(50), &mut checkpoint)
            .await
            .is_err()
    );
    assert!(!dir.path().join("MANIFEST").exists());
    request.abort();
    let _ = request.await;
    pause.resume.notify_one();
    checkpoint.await.unwrap().unwrap();
    store.tasks.drain().await;
    assert_segment_lengths(&store, 4 + (300 << 10) + 4 * CHECKSUM_BYTES).await;
    drop(store);
    let recovered = open(dir.path());
    assert_eq!(
        recovered.read(&id("seed")).await.unwrap().unwrap().as_ref(),
        b"seed"
    );
    for (name, value) in [("a", 1), ("b", 2), ("c", 3)] {
        assert_eq!(
            recovered.read(&id(name)).await.unwrap().unwrap().as_ref(),
            vec![value; 100 << 10]
        );
    }
}

#[tokio::test]
async fn append_slots_bound_submissions_without_holding_state_lock() {
    let dir = tempfile::tempdir().unwrap();
    let store = open(dir.path());
    let held = store.append_slots.acquire_many(31).await.unwrap();
    let pause = Arc::new(AppendPause::default());
    *store.append_pause.lock().unwrap() = Some(pause.clone());
    let first = store.clone();
    let a = tokio::spawn(async move { put(&first, &id("a"), b"first").await });
    pause.entered.notified().await;
    let second = store.clone();
    let mut b = tokio::spawn(async move { put(&second, &id("b"), b"second").await });
    assert!(tokio::time::timeout(Duration::from_millis(50), &mut b)
        .await
        .is_err());
    assert_eq!(
        store
            .state
            .lock()
            .await
            .segments
            .values()
            .map(|s| s.in_flight.len())
            .sum::<usize>(),
        1
    );
    drop(held);
    tokio::time::timeout(Duration::from_secs(2), b)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    pause.resume.notify_one();
    a.await.unwrap().unwrap();
    store.tasks.drain().await;
}

#[tokio::test]
async fn failed_reserved_index_prevents_peer_publication_and_keeps_durable_segments() {
    let dir = tempfile::tempdir().unwrap();
    let store = open(dir.path());
    put(&store, &id("durable"), b"saved").await.unwrap();
    store.maintain(true).await.unwrap();
    let pause = Arc::new(AppendPause::default());
    *store.append_pause.lock().unwrap() = Some(pause.clone());
    let first = store.clone();
    let a = tokio::spawn(async move { put(&first, &id("a"), b"pending").await });
    pause.entered.notified().await;
    store
        .journal
        .control
        .fail
        .store(true, std::sync::atomic::Ordering::Relaxed);
    assert!(put(&store, &id("b"), b"failed").await.is_err());
    pause.resume.notify_one();
    assert!(a.await.unwrap().is_err());
    store.tasks.drain().await;
    assert!(!store.contains(&id("a")) && !store.contains(&id("b")));
    assert!(store.maintain(true).await.is_err());
    assert_eq!(
        store
            .state
            .lock()
            .await
            .segments
            .values()
            .map(|s| s.in_flight.len())
            .sum::<usize>(),
        0
    );
    drop(store);
    let recovered = open(dir.path());
    assert_eq!(
        recovered
            .read(&id("durable"))
            .await
            .unwrap()
            .unwrap()
            .as_ref(),
        b"saved"
    );
    assert!(!recovered.contains(&id("a")) && !recovered.contains(&id("b")));
}
