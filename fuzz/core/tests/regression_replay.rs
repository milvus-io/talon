//! Stable Rust regression and seed corpus replay for all L1 and L2 fuzz targets.
//!
//! Runs under pinned stable Rust (`1.96.1`) without linking `libfuzzer-sys`.

use std::fs;
use std::path::{Path, PathBuf};

use talon_fuzz_core::TARGETS;

fn fuzz_root() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR"))
        .parent()
        .expect("fuzz/core parent is fuzz/")
        .to_path_buf()
}

fn collect_input_files(dir: &Path) -> Vec<PathBuf> {
    let mut files = Vec::new();
    let entries = fs::read_dir(dir)
        .unwrap_or_else(|err| panic!("failed to read directory {}: {err}", dir.display()));
    for entry in entries {
        let entry = entry.expect("read dir entry");
        let path = entry.path();
        if !path.is_file() {
            continue;
        }
        let name = entry.file_name();
        let name = name.to_string_lossy();
        if name.starts_with('.') || name.eq_ignore_ascii_case("README.md") {
            continue;
        }
        files.push(path);
    }
    files.sort();
    files
}

fn replay_target(target: &str, fuzz_fn: fn(&[u8])) -> (usize, usize) {
    let root = fuzz_root();
    let corpus_dir = root.join("corpus").join(target);
    let regressions_dir = root.join("regressions").join(target);

    assert!(
        corpus_dir.is_dir(),
        "missing curated corpus directory: {}",
        corpus_dir.display()
    );
    assert!(
        regressions_dir.is_dir(),
        "missing regressions directory: {}",
        regressions_dir.display()
    );

    let corpus_files = collect_input_files(&corpus_dir);
    assert!(
        !corpus_files.is_empty(),
        "curated corpus directory {} must contain at least one seed",
        corpus_dir.display()
    );

    let regression_files = collect_input_files(&regressions_dir);

    for path in corpus_files.iter().chain(regression_files.iter()) {
        let bytes = fs::read(path)
            .unwrap_or_else(|err| panic!("failed to read seed {}: {err}", path.display()));
        fuzz_fn(&bytes);
    }

    // Always verify empty and 1-byte edge inputs for every target.
    fuzz_fn(&[]);
    for byte in [0u8, 1, 0x7b, 0x80, 0x90, 0xff] {
        fuzz_fn(&[byte]);
    }

    (corpus_files.len(), regression_files.len())
}

struct XorShift64(u64);

impl XorShift64 {
    fn next(&mut self) -> u64 {
        let mut x = self.0;
        x ^= x << 13;
        x ^= x >> 7;
        x ^= x << 17;
        self.0 = x;
        x
    }

    fn mutate(&mut self, seed: &[u8]) -> Vec<u8> {
        let mut buf = seed.to_vec();
        let ops = (self.next() % 4) + 1;
        for _ in 0..ops {
            match self.next() % 5 {
                0 if !buf.is_empty() => {
                    let idx = (self.next() as usize) % buf.len();
                    buf[idx] ^= 1u8 << (self.next() % 8);
                }
                1 if !buf.is_empty() => {
                    let idx = (self.next() as usize) % buf.len();
                    buf[idx] = (self.next() & 0xff) as u8;
                }
                2 if buf.len() > 1 => {
                    let cut = (self.next() as usize) % buf.len();
                    buf.truncate(cut);
                }
                3 if buf.len() < 4096 => {
                    let idx = (self.next() as usize) % (buf.len() + 1);
                    buf.insert(idx, (self.next() & 0xff) as u8);
                }
                _ if buf.len() > 2 => {
                    let start = (self.next() as usize) % buf.len();
                    let end = (start + 1 + ((self.next() as usize) % 16)).min(buf.len());
                    buf.drain(start..end);
                }
                _ => {}
            }
        }
        buf
    }
}

#[test]
fn replay_all_curated_seeds_and_regressions() {
    assert_eq!(TARGETS.len(), 8, "expected all 8 L1+L2 fuzz targets");
    for &(name, fuzz_fn) in TARGETS {
        let (seeds, regressions) = replay_target(name, fuzz_fn);
        eprintln!("replayed target={name} seeds={seeds} regressions={regressions}");
    }
}

#[test]
fn deterministic_mutation_smoke_across_all_targets() {
    let root = fuzz_root();
    let mut rng = XorShift64(0x5441_4c4f_4e5f_4655); // "TALON_FU"
    for &(name, fuzz_fn) in TARGETS {
        let corpus_dir = root.join("corpus").join(name);
        let seeds: Vec<Vec<u8>> = collect_input_files(&corpus_dir)
            .into_iter()
            .map(|p| fs::read(p).expect("read seed"))
            .filter(|b| b.len() <= 8192)
            .collect();
        assert!(
            !seeds.is_empty(),
            "need <=8 KiB seeds for smoke mutation on {name}"
        );
        // Disk-backed L2 stateful targets create/sync/reopen temp dirs per iteration, so keep
        // their smoke pass bounded so the entire 8-target suite completes quickly (<30s).
        let iterations = match name {
            "paged_store_lifecycle" | "small_store_stateful" => 24,
            _ => 256,
        };
        for _ in 0..iterations {
            let base = &seeds[(rng.next() as usize) % seeds.len()];
            let mutated = rng.mutate(base);
            fuzz_fn(&mutated);
        }
    }
}

#[test]
fn l2_curated_seeds_decode_to_required_milestones() {
    let root = fuzz_root();

    // 1. paged_store_lifecycle milestones:
    //    - committed checkpoint + unsynced later touch + another dirty shard + 2 consecutive restarts
    //    - uncommitted checkpoint retry + concurrent touch during sync + modeled shard corruption
    let paged_seeds: Vec<_> = collect_input_files(&root.join("corpus/paged_store_lifecycle"))
        .into_iter()
        .map(|p| {
            let bytes = fs::read(&p).expect("read paged seed");
            (
                p.file_name().unwrap().to_string_lossy().into_owned(),
                talon_fuzz_core::paged_store_lifecycle::inspect_seed(&bytes)
                    .expect("decode paged seed"),
            )
        })
        .collect();
    assert!(
        paged_seeds.iter().any(|(_, s)| {
            s.distinct_put_shards >= 2
                && s.committed_checkpoints >= 1
                && s.touches_after_checkpoint >= 1
                && s.consecutive_restarts >= 1
        }),
        "paged_store_lifecycle corpus must include a seed with multi-shard puts, committed checkpoint, unsynced later touch, and 2 consecutive restarts: {paged_seeds:?}"
    );
    assert!(
        paged_seeds
            .iter()
            .any(|(_, s)| s.uncommitted_checkpoints >= 1 && s.concurrent_touch_checkpoints >= 1 && s.corrupt_ops >= 1 && s.restart_ops >= 1),
        "paged_store_lifecycle corpus must include uncommitted checkpoint retry, concurrent touch, and shard corruption + restart: {paged_seeds:?}"
    );
    assert!(
        paged_seeds.iter().any(|(_, s)| s.tti_evict_ops >= 1),
        "paged_store_lifecycle corpus must exercise TTI eviction: {paged_seeds:?}"
    );

    // 2. small_store_stateful milestones:
    //    - segment rollover (> 77,824 bytes written) + delete/readmit + maintain + clean restart
    //    - both track_clock=false and track_clock=true, plus crash reopen
    let small_seeds: Vec<_> = collect_input_files(&root.join("corpus/small_store_stateful"))
        .into_iter()
        .map(|p| {
            let bytes = fs::read(&p).expect("read small seed");
            (
                p.file_name().unwrap().to_string_lossy().into_owned(),
                talon_fuzz_core::small_store_stateful::inspect_seed(&bytes)
                    .expect("decode small seed"),
            )
        })
        .collect();
    assert!(
        small_seeds.iter().any(|(_, s)| {
            s.total_written_payload_bytes > s.segment_size
                && s.delete_and_readmit_ops >= 1
                && s.maintain_ops >= 1
                && s.clean_restart_ops >= 1
        }),
        "small_store_stateful corpus must include a rollover seed (> segment_size=77824 bytes) with delete/readmit, maintain, and restart: {small_seeds:?}"
    );
    assert!(
        small_seeds.iter().any(|(_, s)| s.track_clock && s.crash_restart_ops >= 1),
        "small_store_stateful corpus must cover track_clock=true and unsealed crash restart: {small_seeds:?}"
    );

    // 3. index_access_meta_packed milestones:
    //    - duplicate MarkPage replacement in both legacy and compact LRU
    //    - superseded sibling eviction with pins
    //    - WideRow promotion, flush, seal, relocate, compact_evict, recover
    let idx_seeds: Vec<_> = collect_input_files(&root.join("corpus/index_access_meta_packed"))
        .into_iter()
        .map(|p| {
            let bytes = fs::read(&p).expect("read index_packed seed");
            (
                p.file_name().unwrap().to_string_lossy().into_owned(),
                talon_fuzz_core::index_access_meta_packed::inspect_seed(&bytes)
                    .expect("decode index_packed seed"),
            )
        })
        .collect();
    assert!(
        idx_seeds
            .iter()
            .any(|(_, s)| !s.compact_lru && s.duplicate_mark_pages >= 1),
        "index_access_meta_packed corpus must include duplicate MarkPage in legacy LRU: {idx_seeds:?}"
    );
    assert!(
        idx_seeds
            .iter()
            .any(|(_, s)| s.compact_lru && s.duplicate_mark_pages >= 1),
        "index_access_meta_packed corpus must include duplicate MarkPage in compact LRU: {idx_seeds:?}"
    );
    assert!(
        idx_seeds
            .iter()
            .any(|(_, s)| s.evict_superseded_ops >= 1 && s.pin_ops >= 1),
        "index_access_meta_packed corpus must include superseded eviction with pins: {idx_seeds:?}"
    );
    assert!(
        idx_seeds.iter().any(|(_, s)| s.wide_inserts >= 1 && s.flush_ops >= 1 && s.recover_ops >= 1),
        "index_access_meta_packed corpus must exercise WideRow promotion, flush, and recover: {idx_seeds:?}"
    );
    assert!(
        idx_seeds
            .iter()
            .any(|(_, s)| s.seal_ops >= 1 && s.relocate_ops >= 1),
        "index_access_meta_packed corpus must exercise segment seal and relocate: {idx_seeds:?}"
    );
}

#[test]
fn index_mark_page_replacement_regression_passes_both_lru_modes() {
    let root = fuzz_root();
    for (file, expect_compact) in [
        ("mark_page_replacement_legacy.bin", false),
        ("mark_page_replacement_compact.bin", true),
    ] {
        let path = root.join("regressions/index_access_meta_packed").join(file);
        let bytes = fs::read(&path)
            .unwrap_or_else(|e| panic!("missing regression {}: {e}", path.display()));
        let summary = talon_fuzz_core::index_access_meta_packed::inspect_seed(&bytes)
            .expect("decode mark_page regression");
        assert_eq!(summary.compact_lru, expect_compact);
        assert!(
            summary.duplicate_mark_pages >= 1,
            "{file} must decode to a duplicate MarkPage sequence"
        );
        talon_fuzz_core::index_access_meta_packed::fuzz(&bytes);
    }

    for (file, expect_compact) in [
        ("superseded_victims_exact_set_legacy.bin", false),
        ("superseded_victims_exact_set_compact.bin", true),
    ] {
        let path = root.join("regressions/index_access_meta_packed").join(file);
        let bytes = fs::read(&path)
            .unwrap_or_else(|e| panic!("missing regression {}: {e}", path.display()));
        let summary = talon_fuzz_core::index_access_meta_packed::inspect_seed(&bytes)
            .expect("decode superseded regression");
        assert_eq!(summary.compact_lru, expect_compact);
        assert!(summary.evict_superseded_ops >= 1 && summary.pin_ops >= 1);
        talon_fuzz_core::index_access_meta_packed::fuzz(&bytes);
    }
}

#[test]
fn paged_corrupt_access_shard_regressions_pass() {
    let root = fuzz_root();
    for file in [
        "torn_delta_prefix_recovery.bin",
        "corrupt_log_before_delta_checkpoint.bin",
    ] {
        let path = root.join("regressions/paged_store_lifecycle").join(file);
        let bytes = fs::read(&path)
            .unwrap_or_else(|e| panic!("missing regression {}: {e}", path.display()));
        let summary = talon_fuzz_core::paged_store_lifecycle::inspect_seed(&bytes)
            .expect("decode paged regression");
        assert_eq!(summary.page_size, 4096);
        assert_eq!(summary.op_count, 7);
        assert_eq!(summary.committed_checkpoints, 2);
        assert_eq!(summary.corrupt_ops, 1);
        assert_eq!(summary.consecutive_restarts, 1);
        talon_fuzz_core::paged_store_lifecycle::fuzz(&bytes);
    }
}
