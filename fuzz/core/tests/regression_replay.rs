//! Stable Rust regression and seed corpus replay for all L1 fuzz targets.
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
    assert_eq!(TARGETS.len(), 5, "expected all 5 L1 fuzz targets");
    for &(name, fuzz_fn) in TARGETS {
        let (seeds, regressions) = replay_target(name, fuzz_fn);
        eprintln!("replayed target={name} seeds={seeds} regressions={regressions}");
    }
}

#[test]
fn deterministic_mutation_smoke_across_all_l1_targets() {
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
        for _ in 0..256 {
            let base = &seeds[(rng.next() as usize) % seeds.len()];
            let mutated = rng.mutate(base);
            fuzz_fn(&mutated);
        }
    }
}
