//! L2 structure-aware stateful model-based fuzzer for `SmallObjectStore` + `Lru` policy binding.
//!
//! Verifies an independent reference model across puts (Whole & ExactRange), immutable-identity
//! conflict rejection, read-your-writes & fd range reads, delete & re-admit with new payload bytes,
//! policy pinning & eviction budgets, segment rollover/compaction (`maintain`), and full-byte
//! audit + restart (clean sealed shutdown and unsealed crash reopen).

use std::collections::HashMap;
use std::os::unix::fs::FileExt;
use std::sync::Arc;

use arbitrary::{Arbitrary, Unstructured};
use bytes::Bytes;
use talon_core::{Backend, BlockId, ObjectId, Version};
use talon_worker::small_store::SmallObjectStore;
use talon_worker::{BlockIndex, CacheUnit};
use tokio::runtime::{Builder, Runtime};

const MAX_FUZZ_BYTES: usize = 64 * 1024;
const MAX_OPS: usize = 28;
const NUM_KEYS: usize = 10;

// Valid small geometry (`segment_size >= threshold + MAX_KEY + 64`, `capacity >= 4 * segment_size`)
// so segment rollover, sealing, dead-byte accumulation, and compaction trigger rapidly in tests.
const THRESHOLD: u64 = 8 * 1024;
const SEGMENT_SIZE: u64 = 76 * 1024;
const CAPACITY: u64 = 384 * 1024;

fn new_runtime() -> Runtime {
    Builder::new_current_thread()
        .enable_all()
        .build()
        .expect("current-thread tokio runtime for small_store_stateful fuzz target")
}

#[derive(Arbitrary, Debug)]
enum SmallOp {
    Put {
        key_idx: u8,
        payload_len: u16,
        payload_seed: u8,
    },
    ReadVerify {
        key_idx: u8,
        range_start: u16,
        range_len: u16,
    },
    Delete {
        key_idx: u8,
    },
    DeleteAndReadmit {
        key_idx: u8,
        payload_len: u16,
        payload_seed: u8,
    },
    PinToggle {
        key_idx: u8,
        pin: bool,
    },
    EvictToBudget {
        budget_kb: u8,
    },
    Maintain {
        checkpoint: bool,
    },
    AuditAndRestart {
        clean_shutdown: bool,
    },
}

#[derive(Clone, Debug)]
struct ModelEntry {
    bytes: Vec<u8>,
    durable: bool,
    pins: usize,
}

fn key_unit(index: usize) -> CacheUnit {
    let idx = index % NUM_KEYS;
    let obj_idx = idx / 2;
    let ver_idx = idx % 2;
    let exact = idx >= 6;
    if exact {
        // ExactRange requires `len == block_size`, so encode per-key exact len when needed
        // or use Whole for variable-length puts and fixed block_size for ExactRange.
        let id = BlockId::new(
            ObjectId::new(Backend::S3, "small-bucket", format!("exact/obj-{obj_idx}")),
            u64::from((idx as u32) * 128),
            512,
            Version::new(format!("v{ver_idx}")),
        );
        CacheUnit::ExactRange(id)
    } else {
        let id = BlockId::new(
            ObjectId::new(Backend::S3, "small-bucket", format!("whole/obj-{obj_idx}")),
            0,
            64 * 1024,
            Version::new(format!("v{ver_idx}")),
        );
        CacheUnit::Whole(id)
    }
}

fn synth_payload(unit: &CacheUnit, raw_len: u16, seed: u8) -> Vec<u8> {
    let len = match unit {
        CacheUnit::ExactRange(id) => id.block_size as usize,
        _ => (usize::from(raw_len) % 6144).max(1),
    };
    let mut out = Vec::with_capacity(len);
    for i in 0..len {
        let b = seed
            .wrapping_add((i as u8).wrapping_mul(29))
            .wrapping_add(((i >> 8) as u8).wrapping_mul(7));
        out.push(b);
    }
    out
}

async fn audit_all(store: &SmallObjectStore, model: &HashMap<CacheUnit, ModelEntry>, phase: &str) {
    assert_eq!(
        store.fuzz_len(),
        model.len(),
        "small store live entry count mismatch during {phase}"
    );
    let stats = store.stats().expect("stats must succeed");
    let model_logical: u64 = model.values().map(|e| e.bytes.len() as u64).sum();
    assert!(
        stats.live_bytes >= model_logical,
        "stats.live_bytes ({}) < model logical bytes ({model_logical}) during {phase}",
        stats.live_bytes
    );

    for idx in 0..NUM_KEYS {
        let unit = key_unit(idx);
        match model.get(&unit) {
            Some(entry) => {
                assert!(
                    store.contains(&unit),
                    "live key {idx} missing from contains() during {phase}"
                );
                let actual = store
                    .read(&unit)
                    .await
                    .unwrap_or_else(|e| {
                        panic!("audit read failed for key {idx} during {phase}: {e}")
                    })
                    .unwrap_or_else(|| {
                        panic!("audit read returned None for key {idx} during {phase}")
                    });
                assert_eq!(
                    actual.as_ref(),
                    entry.bytes.as_slice(),
                    "audit byte mismatch for key {idx} during {phase}"
                );
            }
            None => {
                assert!(
                    !store.contains(&unit),
                    "deleted/absent key {idx} visible in contains() during {phase}"
                );
                assert!(
                    store
                        .read(&unit)
                        .await
                        .expect("read absent key must not error")
                        .is_none(),
                    "deleted/absent key {idx} returned bytes during {phase}"
                );
            }
        }
    }
}

fn decode_input(data: &[u8]) -> Option<(bool, Vec<SmallOp>)> {
    if data.len() > MAX_FUZZ_BYTES {
        return None;
    }
    let mut u = Unstructured::new(data);
    let track_clock = bool::arbitrary(&mut u).ok()?;
    let ops = crate::decode_bounded_ops(&mut u, MAX_OPS);
    Some((track_clock, ops))
}

/// Exercise `SmallObjectStore` + `Lru` policy binding stateful model.
pub fn fuzz(data: &[u8]) {
    let Some((track_clock, ops)) = decode_input(data) else {
        return;
    };
    if ops.is_empty() {
        return;
    }

    run_scenario(track_clock, ops);
}

fn run_scenario(track_clock: bool, ops: Vec<SmallOp>) {
    let dir = tempfile::tempdir().expect("create tempdir for small_store_stateful");
    let open_bound = |rt: &Runtime| {
        let _guard = rt.enter();
        let store = Arc::new(
            SmallObjectStore::open(
                dir.path().to_owned(),
                THRESHOLD,
                SEGMENT_SIZE,
                CAPACITY,
                None,
            )
            .expect("open SmallObjectStore"),
        );
        let index = Arc::new(BlockIndex::new());
        let lru = store.fuzz_bind_lru(&index, track_clock);
        (store, index, lru)
    };

    let mut rt = new_runtime();
    let (mut store, mut _index, mut lru) = open_bound(&rt);
    let mut model: HashMap<CacheUnit, ModelEntry> = HashMap::new();

    for op in ops.into_iter().take(MAX_OPS) {
        match op {
            SmallOp::Put {
                key_idx,
                payload_len,
                payload_seed,
            } => {
                let unit = key_unit(usize::from(key_idx));
                let payload = synth_payload(&unit, payload_len, payload_seed);
                assert!(store.accepts(&unit, payload.len() as u64));

                if let Some(existing) = model.get(&unit) {
                    if existing.bytes == payload {
                        // Identical bytes for same immutable identity must succeed idempotently.
                        rt.block_on(store.put(&unit, Bytes::from(payload)))
                            .expect("idempotent put of identical bytes must succeed");
                    } else {
                        // Conflicting bytes for existing immutable identity MUST be rejected
                        // without corrupting the stored payload.
                        assert!(
                            rt.block_on(store.put(&unit, Bytes::from(payload))).is_err(),
                            "conflicting overwrite of immutable small-object key must fail"
                        );
                    }
                    let verify = rt
                        .block_on(store.read(&unit))
                        .expect("read after duplicate/conflicting put")
                        .expect("existing key must remain readable");
                    assert_eq!(verify.as_ref(), existing.bytes.as_slice());
                } else {
                    rt.block_on(store.put(&unit, Bytes::from(payload.clone())))
                        .expect("fresh small_store put must succeed");
                    model.insert(
                        unit.clone(),
                        ModelEntry {
                            bytes: payload.clone(),
                            durable: false,
                            pins: 0,
                        },
                    );
                    assert!(store.contains(&unit));
                    let got = rt
                        .block_on(store.read(&unit))
                        .expect("read-your-writes")
                        .expect("newly put key must be present");
                    assert_eq!(got.as_ref(), payload.as_slice());
                }
            }

            SmallOp::ReadVerify {
                key_idx,
                range_start,
                range_len,
            } => {
                let unit = key_unit(usize::from(key_idx));
                match model.get(&unit) {
                    Some(entry) => {
                        let actual = rt
                            .block_on(store.read(&unit))
                            .expect("read resident key")
                            .expect("resident key must exist");
                        assert_eq!(actual.as_ref(), entry.bytes.as_slice());

                        let total = entry.bytes.len();
                        let start = usize::from(range_start) % total;
                        let max_len = total - start;
                        let len = (usize::from(range_len) % max_len).max(1);
                        let handle = rt
                            .block_on(store.fuzz_get_range(&unit, start as u64, len as u64))
                            .expect("valid range must succeed")
                            .expect("resident key range handle");
                        let mut slice = vec![0u8; len];
                        let file =
                            std::fs::File::from(handle.fd.try_clone().expect("dup BlockHandle fd"));
                        file.read_exact_at(&mut slice, handle.offset)
                            .expect("pread from BlockHandle fd");
                        assert_eq!(slice.as_slice(), &entry.bytes[start..start + len]);

                        // Out-of-bounds range must return an error, never panic or over-read.
                        assert!(rt
                            .block_on(store.fuzz_get_range(&unit, total as u64, 1))
                            .is_err());
                    }
                    None => {
                        assert!(!store.contains(&unit));
                        assert!(rt
                            .block_on(store.read(&unit))
                            .expect("read absent")
                            .is_none());
                    }
                }
            }

            SmallOp::Delete { key_idx } => {
                let unit = key_unit(usize::from(key_idx));
                if let Some(entry) = model.remove(&unit) {
                    for _ in 0..entry.pins {
                        lru.unpin(&unit);
                    }
                }
                rt.block_on(store.delete(&unit))
                    .expect("delete is idempotent");
                lru.remove(&unit);
                assert!(!store.contains(&unit));
                assert!(rt
                    .block_on(store.read(&unit))
                    .expect("read deleted")
                    .is_none());
            }

            SmallOp::DeleteAndReadmit {
                key_idx,
                payload_len,
                payload_seed,
            } => {
                let unit = key_unit(usize::from(key_idx));
                if let Some(entry) = model.remove(&unit) {
                    for _ in 0..entry.pins {
                        lru.unpin(&unit);
                    }
                }
                rt.block_on(store.delete(&unit))
                    .expect("delete before readmit");
                lru.remove(&unit);
                assert!(!store.contains(&unit));

                let payload = synth_payload(&unit, payload_len, payload_seed);
                rt.block_on(store.put(&unit, Bytes::from(payload.clone())))
                    .expect("readmit after delete must succeed with new bytes");
                model.insert(
                    unit.clone(),
                    ModelEntry {
                        bytes: payload.clone(),
                        durable: false,
                        pins: 0,
                    },
                );
                let got = rt
                    .block_on(store.read(&unit))
                    .expect("read readmitted")
                    .expect("readmitted key must exist");
                assert_eq!(got.as_ref(), payload.as_slice());
            }

            SmallOp::PinToggle { key_idx, pin } => {
                let unit = key_unit(usize::from(key_idx));
                if let Some(entry) = model.get_mut(&unit) {
                    if pin && entry.pins < 4 {
                        if lru.pin(&unit) {
                            entry.pins += 1;
                        }
                    } else if !pin && entry.pins > 0 {
                        lru.unpin(&unit);
                        entry.pins -= 1;
                    }
                }
            }

            SmallOp::EvictToBudget { budget_kb } => {
                let budget = u64::from(budget_kb % 32) * 1024;
                let bytes_before = lru.total_bytes();
                let victims = lru.evict_to_fit(budget);
                let any_pinned = model.values().any(|e| e.pins > 0);
                for victim in victims {
                    let entry = model
                        .remove(&victim)
                        .expect("evicted victim must exist in model");
                    assert_eq!(
                        entry.pins, 0,
                        "pinned small-store unit must never be evicted"
                    );
                    rt.block_on(store.delete(&victim))
                        .expect("delete evicted victim from store");
                }
                let bytes_after = lru.total_bytes();
                assert!(
                    bytes_after <= bytes_before,
                    "evict_to_fit must never increase tracked bytes"
                );
                if !any_pinned {
                    assert!(
                        bytes_after <= budget,
                        "unpinned small store must fit eviction budget {budget}, got {bytes_after}"
                    );
                }
            }

            SmallOp::Maintain { checkpoint } => {
                let _ = rt
                    .block_on(store.maintain(checkpoint))
                    .expect("maintain must succeed");
                if checkpoint {
                    for entry in model.values_mut() {
                        entry.durable = true;
                    }
                }
                rt.block_on(audit_all(&store, &model, "post-maintain"));
            }

            SmallOp::AuditAndRestart { clean_shutdown } => {
                // Full-byte audit before restart.
                rt.block_on(audit_all(&store, &model, "pre-restart-audit"));
                if clean_shutdown {
                    rt.block_on(store.fuzz_seal_for_shutdown())
                        .expect("clean seal_for_shutdown must succeed");
                    for entry in model.values_mut() {
                        entry.durable = true;
                    }
                }
                // Release all pins before teardown and reopen fresh.
                for (unit, entry) in &mut model {
                    for _ in 0..entry.pins {
                        lru.unpin(unit);
                    }
                    entry.pins = 0;
                }
                drop(lru);
                drop(_index);
                drop(store);

                // Detached segment pipelines can still own the journal. Cancel them
                // and wait for blocking I/O before reopening the same directory.
                drop(rt);
                rt = new_runtime();
                (store, _index, lru) = open_bound(&rt);

                // Verify post-restart invariants:
                // 1. Every durable live entry MUST survive with exact matching bytes.
                // 2. Unflushed entries (on unsealed crash) either survive with exact bytes or are absent.
                // 3. Deleted entries MUST stay absent.
                let mut survived = HashMap::new();
                for idx in 0..NUM_KEYS {
                    let unit = key_unit(idx);
                    match model.get(&unit) {
                        Some(entry) => {
                            let actual = rt
                                .block_on(store.read(&unit))
                                .expect("post-restart read must not fail");
                            if entry.durable {
                                let bytes = actual.unwrap_or_else(|| {
                                    panic!(
                                        "durable small-store key {idx} lost after restart (clean={clean_shutdown})"
                                    )
                                });
                                assert_eq!(
                                    bytes.as_ref(),
                                    entry.bytes.as_slice(),
                                    "durable small-store key {idx} corrupted after restart"
                                );
                                survived.insert(
                                    unit,
                                    ModelEntry {
                                        bytes: entry.bytes.clone(),
                                        durable: true,
                                        pins: 0,
                                    },
                                );
                            } else if let Some(bytes) = actual {
                                // Never silently return wrong bytes for any recovered key!
                                assert_eq!(
                                    bytes.as_ref(),
                                    entry.bytes.as_slice(),
                                    "unsealed recovered key {idx} returned wrong bytes after restart"
                                );
                                survived.insert(
                                    unit,
                                    ModelEntry {
                                        bytes: entry.bytes.clone(),
                                        durable: true,
                                        pins: 0,
                                    },
                                );
                            }
                        }
                        None => {
                            assert!(
                                !store.contains(&unit),
                                "deleted key {idx} resurrected after restart"
                            );
                            assert!(rt
                                .block_on(store.read(&unit))
                                .expect("read absent after restart")
                                .is_none());
                        }
                    }
                }
                model = survived;
                assert_eq!(store.fuzz_len(), model.len());
            }
        }
    }

    rt.block_on(audit_all(&store, &model, "final"));
    let _ = rt.block_on(store.fuzz_seal_for_shutdown());
    drop(lru);
    drop(_index);
    drop(store);
    drop(rt);
    // Reopen waits for the journal's own I/O thread. TempDir removal does not.
    talon_journal::JournalService::wait_for_retiring(dir.path())
        .expect("retire journal before removing the small store directory");
}

/// Decoded milestone summary for validating curated L2 seeds in tests.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct SmallStoreSeedSummary {
    pub track_clock: bool,
    pub op_count: usize,
    pub total_written_payload_bytes: u64,
    pub segment_size: u64,
    pub delete_and_readmit_ops: usize,
    pub maintain_ops: usize,
    pub clean_restart_ops: usize,
    pub crash_restart_ops: usize,
    pub evict_ops: usize,
    pub pin_ops: usize,
}

/// Decode a `small_store_stateful` fuzz input into its milestone summary without touching disk.
pub fn inspect_seed(data: &[u8]) -> Option<SmallStoreSeedSummary> {
    let (track_clock, ops) = decode_input(data)?;
    let mut summary = SmallStoreSeedSummary {
        track_clock,
        op_count: ops.len(),
        segment_size: SEGMENT_SIZE,
        ..Default::default()
    };
    let mut resident: std::collections::HashSet<usize> = std::collections::HashSet::new();
    for op in ops {
        match op {
            SmallOp::Put {
                key_idx,
                payload_len,
                payload_seed,
            } => {
                let idx = usize::from(key_idx) % NUM_KEYS;
                let unit = key_unit(idx);
                if resident.insert(idx) {
                    summary.total_written_payload_bytes +=
                        synth_payload(&unit, payload_len, payload_seed).len() as u64;
                }
            }
            SmallOp::Delete { key_idx } => {
                resident.remove(&(usize::from(key_idx) % NUM_KEYS));
            }
            SmallOp::DeleteAndReadmit {
                key_idx,
                payload_len,
                payload_seed,
            } => {
                let idx = usize::from(key_idx) % NUM_KEYS;
                let unit = key_unit(idx);
                resident.insert(idx);
                summary.delete_and_readmit_ops += 1;
                summary.total_written_payload_bytes +=
                    synth_payload(&unit, payload_len, payload_seed).len() as u64;
            }
            SmallOp::PinToggle { pin: true, .. } => summary.pin_ops += 1,
            SmallOp::EvictToBudget { .. } => summary.evict_ops += 1,
            SmallOp::Maintain { .. } => summary.maintain_ops += 1,
            SmallOp::AuditAndRestart { clean_shutdown } => {
                if clean_shutdown {
                    summary.clean_restart_ops += 1;
                } else {
                    summary.crash_restart_ops += 1;
                }
            }
            SmallOp::ReadVerify { .. } | SmallOp::PinToggle { pin: false, .. } => {}
        }
    }
    Some(summary)
}
