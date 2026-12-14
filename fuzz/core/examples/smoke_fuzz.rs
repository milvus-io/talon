//! Time-bounded randomized mutation smoke runner for all 8 L1+L2 Talon fuzz targets.
//!
//! Runs on pinned stable Rust (`1.96.1`) without linking `libfuzzer-sys`, exercising
//! corpus-seeded mutations and splices across every registered target.
//!
//! Example:
//! `cargo run --manifest-path fuzz/core/Cargo.toml --locked --example smoke_fuzz -- --seconds-per-target 2`

use std::env;
use std::fs;
use std::panic::{catch_unwind, AssertUnwindSafe};
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};

use talon_fuzz_core::TARGETS;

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

    fn mutate(&mut self, seeds: &[Vec<u8>]) -> Vec<u8> {
        let base = &seeds[(self.next() as usize) % seeds.len()];
        let mut buf = base.clone();
        let ops = (self.next() % 5) + 1;
        for _ in 0..ops {
            match self.next() % 6 {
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
                3 if buf.len() < 8192 => {
                    let idx = (self.next() as usize) % (buf.len() + 1);
                    buf.insert(idx, (self.next() & 0xff) as u8);
                }
                4 if buf.len() > 2 => {
                    let start = (self.next() as usize) % buf.len();
                    let end = (start + 1 + ((self.next() as usize) % 24)).min(buf.len());
                    buf.drain(start..end);
                }
                5 if seeds.len() > 1 && buf.len() < 4096 => {
                    let other = &seeds[(self.next() as usize) % seeds.len()];
                    if !other.is_empty() {
                        let cut = (self.next() as usize) % other.len();
                        let take = ((self.next() as usize) % 64).min(other.len() - cut);
                        buf.extend_from_slice(&other[cut..cut + take]);
                    }
                }
                _ => {}
            }
        }
        buf
    }
}

fn collect_seeds(dir: &Path) -> Vec<Vec<u8>> {
    let mut paths: Vec<PathBuf> = fs::read_dir(dir)
        .unwrap_or_else(|err| panic!("failed to read {}: {err}", dir.display()))
        .map(|entry| entry.expect("dir entry").path())
        .filter(|path| {
            path.is_file()
                && path
                    .file_name()
                    .map(|n| {
                        let s = n.to_string_lossy();
                        !s.starts_with('.') && !s.eq_ignore_ascii_case("README.md")
                    })
                    .unwrap_or(false)
        })
        .collect();
    paths.sort();
    paths
        .into_iter()
        .map(|p| fs::read(&p).unwrap_or_else(|err| panic!("failed reading {}: {err}", p.display())))
        .filter(|b| b.len() <= 16 * 1024)
        .collect()
}

fn parse_args() -> (Duration, u64, Option<String>, Option<PathBuf>) {
    let mut seconds = 2.0_f64;
    let mut seed = 0x5441_4c4f_4e53_4d4b_u64; // "TALONSMK"
    let mut filter: Option<String> = None;
    let mut crash_dir: Option<PathBuf> = None;

    let mut args = env::args().skip(1);
    while let Some(arg) = args.next() {
        match arg.as_str() {
            "--seconds-per-target" => {
                let val = args.next().expect("missing value for --seconds-per-target");
                seconds = val.parse::<f64>().expect("valid f64 seconds");
            }
            "--seed" => {
                let val = args.next().expect("missing value for --seed");
                seed = val.parse::<u64>().expect("valid u64 seed");
            }
            "--target" => {
                filter = Some(args.next().expect("missing value for --target"));
            }
            "--crash-dir" => {
                crash_dir = Some(PathBuf::from(
                    args.next().expect("missing value for --crash-dir"),
                ));
            }
            other => panic!("unknown argument: {other}"),
        }
    }
    (
        Duration::from_secs_f64(seconds.max(0.1)),
        seed,
        filter,
        crash_dir,
    )
}

fn main() {
    let (budget, seed, filter, crash_dir) = parse_args();
    let fuzz_root = Path::new(env!("CARGO_MANIFEST_DIR"))
        .parent()
        .expect("fuzz/core parent is fuzz/");
    let mut rng = XorShift64(seed);
    let mut total_execs: u64 = 0;

    for &(name, fuzz_fn) in TARGETS {
        if let Some(ref only) = filter {
            if name != only {
                continue;
            }
        }
        let seeds = collect_seeds(&fuzz_root.join("corpus").join(name));
        assert!(!seeds.is_empty(), "no seeds found for {name}");

        let start = Instant::now();
        let mut execs: u64 = 0;
        while start.elapsed() < budget || execs < 8 {
            let input = rng.mutate(&seeds);
            if let Err(payload) = catch_unwind(AssertUnwindSafe(|| fuzz_fn(&input))) {
                if let Some(ref dir) = crash_dir {
                    fs::create_dir_all(dir).expect("create crash dir");
                    let out_path = dir.join(format!("crash_{name}_{execs}.bin"));
                    fs::write(&out_path, &input).expect("write crash artifact");
                    eprintln!("saved crash artifact to {}", out_path.display());
                }
                std::panic::resume_unwind(payload);
            }
            execs += 1;
        }
        let elapsed = start.elapsed().as_secs_f64().max(1e-6);
        let rate = (execs as f64) / elapsed;
        total_execs += execs;
        println!(
            "smoke_fuzz target={name} execs={execs} elapsed={elapsed:.2}s exec_per_sec={rate:.1}"
        );
    }

    println!("smoke_fuzz COMPLETE total_execs={total_execs} seed={seed}");
}
