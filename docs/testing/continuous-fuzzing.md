# Continuous Fuzzing & Soak Testing

Talon runs a three-tier continuous fuzzing and fault-injection architecture designed to catch wire-parser bugs, on-disk corruption, state-machine divergence, and production data-plane regressions without saturating GitHub Actions' shared build cache.

## Architecture

| Tier | Scope | Execution Environment | Trigger & Gate |
| --- | --- | --- | --- |
| **L1** | Input, wire, HTTP/kTLS, auth, and on-disk format parsers (5 targets) | Standalone `fuzz/core` (stable `1.96.1`) + `fuzz/` (`libfuzzer-sys`, nightly ASan) | PR deterministic replay (`fuzz-regression.yml`); nightly ClusterFuzzLite (`fuzz-nightly.yml`); OSS-Fuzz |
| **L2** | Structure-aware stateful reference-model fuzzers for storage, catalog, index, and packed metadata (3 targets) | Standalone `fuzz/core` (stable `1.96.1`) + `fuzz/` (`libfuzzer-sys`, nightly ASan) | PR deterministic replay (`fuzz-regression.yml`); nightly ClusterFuzzLite (`fuzz-nightly.yml`); OSS-Fuzz |
| **L3** | End-to-end native (`io_uring` + kTLS) vs Tokio soak & fault-injection harness | Jenkins executor (`scripts/l3_soak_ci.py` and `scripts/l3_soak_fuzz.py`) | `workflow_dispatch` + opt-in schedule / `v*` tags (`fuzz-l3-soak.yml`) |

### Target Inventory

| Tier | Target | Source | What It Tests |
| --- | --- | --- | --- |
| L1 | `transport_codec` | `fuzz/core/src/transport_codec.rs` | `talon-transport` wire framing, envelopes, control codec, data plane, and error payloads |
| L1 | `journal_record` | `fuzz/core/src/journal_record.rs` | `talon-journal` frame decoding, checksums, `CURRENT` manifest round-trips, and torn-tail replay |
| L1 | `worker_catalog_page_access` | `fuzz/core/src/worker_catalog_page_access.rs` | `talon-worker` File Catalog binary/JSON WAL & snapshot recovery and page-access shards |
| L1 | `gateway_s3_azure` | `fuzz/core/src/gateway_s3_azure.rs` | `talon-gateway` S3 SigV4 / XML / `aws-chunked` and Azure SharedKey / SAS parsers |
| L1 | `backend_http_ktls` | `fuzz/core/src/backend_http_ktls.rs` | `talon-backend` Monoio HTTP/1.1 framing, `Content-Range`, and kTLS receive-span / XXH3 checksum invariants |
| L2 | `paged_store_lifecycle` | `fuzz/core/src/paged_store_lifecycle.rs` | `PagedBlockStore` + `Catalog` + `PageLifecycle` + advisory `page_access_shard` checkpoints, eviction, corruption, and restarts against a reference model |
| L2 | `small_store_stateful` | `fuzz/core/src/small_store_stateful.rs` | `SmallObjectStore` + `Lru` policy binding, immutable-identity conflict rejection, rollover/compaction, full-byte audit, and clean/crash reopen against a reference model |
| L2 | `index_access_meta_packed` | `fuzz/core/src/index_access_meta_packed.rs` | `BlockIndex`, legacy & compact `Lru` policies, and `meta::packed` (`key_codec`, `Records`, `segments::Model`, `LiveCatalog`, `Directory` pack/unpack/relocate/reopen) against a reference model |
| L3 | `l3_soak_fuzz.py` | `scripts/l3_soak_fuzz.py` | Real `talon-coordinator` + `talon-worker` + `talon-gateway` stack under open-loop arrival-rate load, programmable S3 origin faults, `/proc` & cgroup v2 resource bounds, and post-fault restart SHA-256 verification |

Because `fuzz/core` is a standalone workspace (`[workspace]` in `fuzz/core/Cargo.toml`) excluded from the root workspace and does not link `libfuzzer-sys`, PR CI replays every curated seed and committed regression artifact on the pinned stable toolchain (`rust-toolchain.toml`: `1.96.1`). The nightly libFuzzer wrappers in `fuzz/fuzz_targets/*.rs` are thin adapters calling into `talon_fuzz_core`.

## Local Workflows

Ensure Talon's patched Monoio / `monoio-http` / `rustls` trees are prepared before running any Cargo command:

```bash
python3 scripts/prepare_monoio.py
```

### 1. Stable `1.96.1` Regression Corpus Replay

Replays every curated seed under `fuzz/corpus/<target>/`, every promoted regression under `fuzz/regressions/<target>/`, edge inputs (empty and 1-byte), and the deterministic mutation smoke pass across all 8 targets:

```bash
cargo test --manifest-path fuzz/core/Cargo.toml --locked -- --nocapture
```

To run a longer time-bounded randomized mutation smoke pass across all 8 targets on stable `1.96.1` (without requiring nightly `cargo-fuzz`):

```bash
cargo run --manifest-path fuzz/core/Cargo.toml --locked --example smoke_fuzz -- --seconds-per-target 2
```

### 2. Local Seed Regeneration

Curated seeds are generated deterministically by `fuzz/core/examples/generate_seeds.rs`:

```bash
cargo run --manifest-path fuzz/core/Cargo.toml --locked --example generate_seeds
```

After regenerating seeds, run the stable replay suite and verify formatting:

```bash
cargo fmt --manifest-path fuzz/core/Cargo.toml -- --check
cargo fmt --manifest-path fuzz/Cargo.toml -- --check
cargo test --manifest-path fuzz/core/Cargo.toml --locked
```

### 3. Local Nightly `cargo-fuzz` Execution

Install the pinned nightly toolchain and `cargo-fuzz` version matching `.clusterfuzzlite/Dockerfile`:

```bash
rustup toolchain install nightly-2026-06-01 --profile minimal --component rust-src
cargo +nightly-2026-06-01 install cargo-fuzz --version 0.13.2 --locked
```

Run a target against its curated seed corpus (with AddressSanitizer enabled by default):

```bash
cargo +nightly-2026-06-01 fuzz run --fuzz-dir fuzz transport_codec fuzz/corpus/transport_codec -- -max_total_time=60
```

## Corpus Minimization & Crash Minimization

### Minimizing a Corpus (`cmin`)

Periodically deduplicate and minimize a local or downloaded corpus directory before checking in new high-value seeds:

```bash
cargo +nightly-2026-06-01 fuzz cmin --fuzz-dir fuzz <target> fuzz/corpus/<target>
```

### Minimizing a Crash Artifact (`tmin`)

When ClusterFuzzLite, OSS-Fuzz, or a local `cargo-fuzz` run produces a crash file (for example `fuzz/artifacts/<target>/crash-<hash>`), minimize it before committing:

```bash
cargo +nightly-2026-06-01 fuzz tmin --fuzz-dir fuzz <target> fuzz/artifacts/<target>/crash-<hash>
```

## Crash-to-Regression Promotion Workflow

Every confirmed fuzzer crash or assertion violation must become a permanent regression guard in PR CI:

1. **Reproduce locally**:
   - Under nightly `cargo-fuzz`:
     ```bash
     cargo +nightly-2026-06-01 fuzz run --fuzz-dir fuzz <target> /path/to/crash-file
     ```
   - Or under stable `1.96.1` by temporarily placing the crash file in `fuzz/regressions/<target>/` and running:
     ```bash
     cargo test --manifest-path fuzz/core/Cargo.toml --locked replay_all_curated_seeds_and_regressions
     ```
2. **Minimize the input** using `cargo fuzz tmin` (keep minimized regression inputs small and free of unrelated binary noise).
3. **Promote into the repository**: copy the minimized reproducer to `fuzz/regressions/<target>/<issue-or-short-slug>.bin`.
4. **Verify failure-before-fix**: confirm `cargo test --manifest-path fuzz/core/Cargo.toml --locked` reproduces the panic or invariant violation before applying the fix.
5. **Fix and verify**: implement the fix in the owning crate, re-run `cargo test --manifest-path fuzz/core/Cargo.toml --locked` (and crate tests / `clippy` / `deslop-please`), and commit the fix together with `fuzz/regressions/<target>/<slug>.bin` in the same PR.

## Pinned Nightly Toolchain & `cargo-fuzz` Bump Procedure

Both builders use `base-builder-rust:ubuntu-24-04` and `RUST_NIGHTLY=nightly-2026-06-01` (rustc 1.98.0-nightly, LLVM 22.1.6). This meets Talon's Rust 1.96.1 minimum and produces raw profile version 10 for the Ubuntu 24.04 runner's LLVM 22 tools. The builders reuse the preinstalled `cargo-fuzz` when it matches `CARGO_FUZZ_VERSION=0.13.2`.

When bumping either version:

1. Update **all three** locations in the same PR so ClusterFuzzLite and OSS-Fuzz never drift:
   - `.clusterfuzzlite/Dockerfile` (`ARG RUST_NIGHTLY`, `ARG CARGO_FUZZ_VERSION`)
   - `.clusterfuzzlite/build.sh` (default `RUST_NIGHTLY` fallback)
   - `fuzz/oss-fuzz/Dockerfile` (`ARG RUST_NIGHTLY`, `ARG CARGO_FUZZ_VERSION`)
2. Confirm `RUST_NIGHTLY` is newer than the stable version in `rust-toolchain.toml` so `Cargo.lock` and workspace MSRV resolve cleanly.
3. Smoke-build the ClusterFuzzLite image locally and run the offline build phase (`build.sh`) with `--network=none` to verify all 8 targets compile and package `$OUT/<target>_seed_corpus.zip` without network access.
4. Run the OSS-Fuzz coverage build and generate a report with the matching runner. Check that `llvm-profdata merge` accepts the raw profiles and `llvm-cov` reports Talon source lines.
5. Update the version examples in this document if the pinned default changed.

## ClusterFuzzLite Corpus Storage & No-Cache Policy

### Strict No-`actions/cache` Policy

As documented in `.github/workflows/ci.yml` (lines 386–391), the repository's 10 GiB GitHub Actions cache quota is saturated by `ci.yml`'s `rust-cache` entries. **No fuzz workflow** (`fuzz-regression.yml`, `fuzz-nightly.yml`, `fuzz-l3-soak.yml`) may write to `actions/cache` or `Swatinem/rust-cache`.

### Corpus Persistence Backends (`fuzz-nightly.yml`)

`.github/workflows/fuzz-nightly.yml` wires ClusterFuzzLite's native GitHub Actions filestores directly (`build_fuzzers@v1` and `run_fuzzers@v1`), overridable via `workflow_dispatch` `storage_backend` or repository variable `vars.FUZZ_STORAGE_BACKEND`:

1. **Built-in GitHub Actions Artifacts filestore (`artifacts`, default when `vars.FUZZ_STORAGE_REPO` is unset)** — works out of the box on forks and fresh repositories with zero external setup. Uses `github-token: ${{ secrets.GITHUB_TOKEN }}` together with `permissions: actions: read` (required by ClusterFuzzLite to download prior runs' corpus artifacts via the GitHub Actions API) and `security-events: write`. Any crash reproducers written to `out/artifacts` are also uploaded with a bounded `14`-day retention.
2. **ClusterFuzzLite Git Storage Repo (`git`)** — set repository variable `vars.FUZZ_STORAGE_REPO` (e.g. `owner/talon-fuzz-corpus` or `https://github.com/owner/talon-fuzz-corpus.git`, without embedded credentials), optionally `vars.FUZZ_STORAGE_REPO_BRANCH` (default `main`), and write-scoped personal access token `secrets.FUZZ_STORAGE_TOKEN`. The workflow fails fast if `vars.FUZZ_STORAGE_REPO` is configured without `secrets.FUZZ_STORAGE_TOKEN`, and passes the authenticated URL via ClusterFuzzLite's `storage-repo` and `storage-repo-branch` inputs.

> Note: Cloud object-bucket storage (`cloud-storage-bucket` / GCS) is a ClusterFuzzLite Google Cloud Build / Prow feature rather than a GitHub Actions `run_fuzzers@v1` input. On GitHub Actions, `fuzz-nightly.yml` runs ClusterFuzzLite in `mode: batch` using its native `artifacts` or `git` filestores to persist batch corpora and crash artifacts without writing to `actions/cache`; periodic corpus pruning/minimization is not performed automatically by `fuzz-nightly.yml` and requires a separate ClusterFuzzLite `mode: prune` job or local `cargo fuzz cmin`.

### Nightly Sanitizer Options

`.github/workflows/fuzz-nightly.yml` exposes only ClusterFuzzLite-accepted sanitizer choices (`address` default, or `undefined`, which `.clusterfuzzlite/build.sh` maps to `--sanitizer=none` for Rust `cargo-fuzz` while linking clang's UBSan runtime for C dependencies compiled with `CFLAGS`/`CXXFLAGS`). Invalid choices such as `none` are excluded so ClusterFuzzLite's `config_utils.py` never rejects manual dispatches.

## OSS-Fuzz Onboarding

Packaging templates live under `fuzz/oss-fuzz/`:

- `fuzz/oss-fuzz/project.yaml` — OSS-Fuzz project metadata (`base_os_version: ubuntu-24-04`, `language: rust`, `fuzzing_engines: [libfuzzer]`, `sanitizers: [address]`, `main_repo: https://github.com/milvus-io/talon.git`).
- `fuzz/oss-fuzz/Dockerfile` — Mirrors `.clusterfuzzlite/Dockerfile` (same pinned `RUST_NIGHTLY` and `CARGO_FUZZ_VERSION`, clones Talon, runs `scripts/prepare_monoio.py`, and pre-fetches both `fuzz/core` and `fuzz` Cargo dependencies for offline builds).
- `fuzz/oss-fuzz/build.sh` — Delegates directly to `.clusterfuzzlite/build.sh` so target lists, sanitizer mapping, offline flags, and `$OUT/<target>_seed_corpus.zip` packaging stay in one place.

To onboard Talon to OSS-Fuzz:

1. Fork `https://github.com/google/oss-fuzz` and copy `fuzz/oss-fuzz/{project.yaml,Dockerfile,build.sh}` to `projects/talon/`.
2. Replace `primary_contact` and populate `auto_ccs` in `projects/talon/project.yaml` with active maintainer Google-account emails.
3. Validate locally with OSS-Fuzz's helper:
   ```bash
   python3 infra/helper.py build_image talon
   python3 infra/helper.py build_fuzzers --sanitizer address talon
   python3 infra/helper.py check_build --sanitizer address talon
   python3 infra/helper.py build_fuzzers --sanitizer coverage talon
   python3 infra/helper.py check_build --sanitizer coverage talon
   ```
4. Open the PR against `google/oss-fuzz`.

## L3 Soak & Fault-Injection Harness

`scripts/l3_soak_fuzz.py` exercises the real Talon stack (`talon-coordinator`, `talon-worker`, and `talon-gateway` in S3 cache mode) against an in-process programmable S3 fault-injection origin:

- **Explicit runtime mode (`--mode native` vs `--mode tokio`)**:
  - `--mode native` enforces **fail-if-fallback** and **real HTTPS + kTLS**: pre-flight probes kernel `io_uring` (`/proc/sys/kernel/io_uring_disabled` + `io_uring_setup` syscall) and kTLS (`TCP_ULP="tls"` + `SOL_TLS` TX/RX `setsockopt`), rejects plaintext `http://` origins, starts an in-process HTTPS origin backed by an ephemeral self-signed CA + leaf certificate for `127.0.0.1`/`localhost` (trusted via `SSL_CERT_FILE` with strict TLS verification enabled), starts `talon-worker` with `TALON_WORKER_ORIGIN_IO=uring`, `TALON_WORKER_ORIGIN_TLS=ktls`, and `TALON_WORKER_FORCE_TOKIO_DATA_PLANE=0`, and verifies worker logs confirm both `io_uring` startup and real TLS 1.2/1.3 kTLS record-layer handoff and successful (`200`/`206`) payload transfers (`body_bytes > 0`, counted separately from 4xx/5xx error XML bodies) with zero plaintext or userspace `rustls` fallback.
  - `--mode tokio` explicitly pins `TALON_WORKER_ORIGIN_IO=tokio`, `TALON_WORKER_ORIGIN_TLS=rustls`, and `TALON_WORKER_FORCE_TOKIO_DATA_PLANE=1` and verifies Tokio startup.
- **Open-loop arrival-rate load generator & traffic gates**: schedules arrivals on a monotonic clock independently of response completion (Poisson or fixed inter-arrival) across a bounded worker pool so latency stalls cannot mask queueing (no coordinated omission). Reports scheduled vs achieved RPS, p50/p95/p99 latency, peak in-flight depth, known-good success rate, and status/error breakdown. Fails on silent corruption, zero successful known-good responses, unexpected errors in `none`, or zero injected faults under fault profiles.
- **Programmable fault profiles** (`none`, `mild`, `chaos`, `truncation`, `chunked`): injects origin latency spikes, HTTP 500/503/429/404 bursts, mid-body TCP resets, truncated `Content-Length` EOFs, fragmented and malformed chunked-transfer streams, and HTTP 412 ETag/version mismatches (verifying truncated or malformed responses are never served as valid cached data).
- **Resource bounds**. The monitor tracks worker RSS, threads, file descriptors and cgroup v2 memory events. Excessive RSS growth or FD counts, OOM events and unexpected exits fail the run.
- **Persistent state**. With `--state-dir`, the harness stores the cache and an atomic, checksummed `manifest.json` with generation objects, deletion records, lineage and shutdown health. `--resume` initializes an empty directory and rejects incomplete, corrupt or unhealthy state. Before load it verifies every fixed and inherited active object without refetch and checks deleted keys for HTTP 404. `--state-max-objects` caps retained generation objects. `--recovery-max-objects` limits only inherited deletion checks (0 checks all).

### Workload and lifecycle checks

The harness defaults to `--workload-profile auto`. This selects `soak` when the duration is at least 1,800 seconds and the offered workload contains at least 1 GiB of clean churn (twice the soak capacity). The estimate counts full known-good reads of non-deleted objects in complete 24-arrival cycles. At 1,800 seconds and 1 RPS, `auto` selects `smoke`. Both Jenkins schedules at 40 RPS select `soak`. Explicit `--workload-profile soak` requires the same volume even on shorter runs. Insufficient volume fails before any state changes.

| Profile | Disk capacity | Small Store segment | L1 | Largest read |
| --- | ---: | ---: | ---: | ---: |
| `smoke` | 32 MiB | 4 MiB | 2 MiB | 256 KiB |
| `soak` | 512 MiB | 64 MiB | 16 MiB | 2 MiB |

The harness defines the worker geometry in `cluster_config` and selects a profile in `workload_profile` in [l3_soak_fuzz.py](../../scripts/l3_soak_fuzz.py). Both profiles exercise packed small objects and paged reads. The load worker runs with foreground and background eviction enabled.

The schedule in `churn_step` rotates through restart probes, fault targets and known-good cache misses, including multi-block and ranged reads. Every 24th arrival deletes its object through the gateway and checks for a 404. The origin reuses a bounded set of keys with a new version, payload and ETag on each lap and generation. For selected small and paged targets, `read_churn` follows a destructive fault with a full read of the same version with faults disabled. It counts successful SHA-256 checks in `clean_retries_verified`. Clean reads and churn DELETE requests retry transient errors twice. Integrity mismatches fail immediately.

`report.json` and `summary.md` separate load traffic from warmup and recovery. Counts and maxima are exact. Percentiles use a bounded sample.

- Fault profiles other than `none` require a fault on a fault-target origin GET. HEAD errors alone cannot pass.
- Every `soak` and every `smoke` with at least 2,000 offered arrivals requires small and paged churn GETs, DELETE requests and at least one fault-target GET per 100 offered arrivals. Worker Prometheus counters must increase during load for both L1 eviction and capacity reclamation (`talon_worker_page_gc_reclaimed_total{reason="capacity"}`).
- `soak` also requires a verified multi-MiB read.

**Recovery under pressure.** After load the harness disables faults and reads all fixed and active generation objects once, checking SHA-256 and allowing origin GETs to refill evicted data. Churn objects stay out of the manifest. The origin then blocks and counts known-good GETs while allowing HEAD. The gateway stops before the worker, which has 20 seconds to drain.

Restart and resume both disable background eviction and use a `cache-only` gateway. Automatic incompatible-cache reset stays disabled. All full and ranged reads must match SHA-256 with zero known-good origin GETs, and deleted keys must return 404. The harness records final manifest health after the gateway, worker and coordinator stop.

**State upgrades.** Manifest schema v2 records the full worker geometry in `cluster_config`. The v1 and v2 harnesses reject each other's manifests. Keep separate state for each workload profile.

- For standalone CLI runs, use a new empty `--state-dir` with `--resume`. To reuse an existing path, archive it first, then replace `--resume` with `--reset-state` for one run. This deletes the directory contents. Restore `--resume` for subsequent runs.
- Jenkins isolates each job and workload pair automatically. It accepts legacy job snapshots only when the schema and worker geometry match. Save existing artifacts before using `RESET_STATE=true`, which starts with empty metadata, regression seeds and working state.

### Running Locally

Build the required binaries first (`talon-coordinator`, `talon-worker`, `talon-gateway`), then run:

```bash
python3 scripts/l3_soak_fuzz.py \
  --bin-dir target/debug \
  --mode tokio \
  --duration-seconds 30 \
  --target-rps 20 \
  --fault-profile chaos \
  --output-dir /tmp/talon-l3-soak
```

For stateful cross-run soak and recovery continuity:

```bash
python3 scripts/l3_soak_fuzz.py \
  --bin-dir target/debug \
  --mode tokio \
  --duration-seconds 30 \
  --target-rps 20 \
  --fault-profile chaos \
  --state-dir /data/talon-l3-state \
  --resume \
  --output-dir /tmp/talon-l3-soak-run2
```

Run `--mode native` on a host with `io_uring` and kTLS enabled.

### Jenkins execution and cross-run state

From the checked-out Talon root, Jenkins invokes [l3_soak_ci.py](../../scripts/l3_soak_ci.py) with `python3 scripts/l3_soak_ci.py <stage>` in this order.

1. `prepare` installs build tools with `apt-get` only when `TALON_EXECUTION_MODE=k8s`. Other modes, including an unset mode, only report available tool versions. All runners need Python 3 to start.
2. `preflight` checks the toolchain and runs the harness's live kernel probes. Native mode requires Linux 5.10 or later, cgroup v2, `io_uring` and kTLS. Linux 5.15 or later is recommended.
3. `plan` resolves `TALON_WORKLOAD_PROFILE` (default `auto`) and prints `fault|reason|replay_count|workload`. Automatic faults start with `chaos` on a new SHA or an explicit seed. Repeated runs of the same SHA rotate through `chaos`, `truncation`, `chunked` and `mild`.
4. `build` prepares patched dependencies, tests both Python scripts and builds the three release binaries.
5. `replay` runs up to five open seeds for the selected mode without inherited state. Smoke replays take at most 60 seconds. Soak replays preserve the original workload and rate, allowing at least two cache turnovers (274 seconds at 40 RPS). They wait for a soak run and must fit both its duration and a 600-second limit. The total replay budget is 1,800 seconds. Three consecutive passing reports for the intended workload resolve a seed.
6. `run` executes the plan, updates metadata and records replayable failures, including startup readiness failures. Pre-launch setup errors and failures during inherited-state recovery stay out of the stateless replay corpus.

The planner merges duplicate seeds by mode, workload, fault profile and seed number. Legacy entries without a workload default to `smoke`. Invalid records produce warnings. Seeds marked `stateless_replayable: false` or `failure_phase: state_recovery` cannot advance through stateless replay. To reproduce a recovery failure, restore the healthy snapshot from before the failed run and use the `--resume` command in `meta/failure-context.json`.

With `STATEFUL_RESUME=true`, each lane (for example, `adhoc-smoke` or `adhoc-soak`) runs in `work-<lane>`. A persistent runner validates and copies the generation named in `healthy-<lane>.current`, falling back to the legacy `healthy-<lane>` directory when the pointer is absent. Without a usable local baseline, the planner looks for a compatible snapshot from the last successful build.

After a passing run with a validated manifest, the runner renames the work directory to `healthy-<lane>-<generation>`, atomically replaces the pointer and then removes older generations. A failed copy stays in `failed-<lane>` on persistent storage. `RESET_STATE=true` clears the lane's local generations, pointer, work and failed copies and bypasses inheritance.

| `TALON_SNAPSHOT_POLICY` | Cache retention |
|---|---|
| `auto` (default) | Keep local state on a PVC or fixed agent. Both source data and the final compressed archive must fit `TALON_SNAPSHOT_ARTIFACT_MAX_MIB` (default 64 MiB). This applies to healthy, failed and carried-forward snapshots. |
| `artifact` | Force archival regardless of size. |
| `pvc` | Keep state on disk only. Mount persistent storage for cross-run recovery. |
| `none` | Run statelessly and skip snapshot archival. |

The 512 MiB soak cache compresses poorly. Use `USE_CARGO_PVC=true` or a fixed `AGENT_LABEL` to resume large runs without uploading the cache. `TALON_PERSISTENT_STATE` overrides detection from `TALON_USE_CARGO_PVC` and `TALON_EXECUTION_MODE=agent`.

Jenkins archives `TALON_OUT_DIR` recursively, excluding `cache/`, `tls/` and `*.tmp`. Start with `meta/run-plan.json` for skipped replays, `meta/failure-context.json` for reproduction commands and `snapshots/snapshot-index.json` for size and retention decisions. Failed state manifests remain under `failed-states/` even when the tarball exceeds the limit. Reports, logs and `regression-replays/` remain at the output root.

For inheritance, copy the last completed build's `meta/state.json` and `meta/regression-seeds.json` to `TALON_INHERITED_META_DIR`. Copy the last successful build's metadata and `snapshots/state-snapshot-*.tar.gz` to `TALON_INHERITED_HEALTHY_DIR`. The planner accepts the artifact directory prefix and legacy flat files.

### Scheduled & Manual Jenkins Dispatch (`.github/workflows/fuzz-l3-soak.yml`)

`.github/workflows/fuzz-l3-soak.yml` runs as a lightweight asynchronous dispatcher on `ubuntu-latest` and triggers the dedicated `jenkins-milvus-ci.milvus.io` L3 executor (`talon/l3-soak-fuzz`) without blocking on multi-hour soak durations:

1. **Schedules & triggers** (scheduled and `v*` tag triggers are guarded by `vars.ENABLE_L3_SOAK_SCHEDULE == 'true'` so forks skip cleanly):
   - Mon–Thu `02:15 Asia/Shanghai` (`15 18 * * 0-3` UTC): `RUN_PROFILE=nightly` (8h)
   - Fri `00:15 Asia/Shanghai` (`15 16 * * 4` UTC): `RUN_PROFILE=weekly` (72h)
   - `workflow_dispatch` supports `run_profile`, `mode`, `duration_seconds`, `target_rps`, `fault_profile`, `seed` and `dry_run`.
2. **Repository secrets & variables**:
   - `secrets.TALON_JENKINS_URL`: optional Jenkins base URL (defaults to `https://jenkins-milvus-ci.milvus.io`).
   - `secrets.TALON_JENKINS_USER` and `secrets.TALON_JENKINS_API_TOKEN`: Jenkins API credentials for `POST /job/talon/job/l3-soak-fuzz/buildWithParameters`.
   - `vars.ENABLE_L3_SOAK_SCHEDULE`: set to `'true'` to enable scheduled and release-tag dispatches.
3. Jenkins handles optional GitHub notifications, including commit status `talon/l3-soak-<profile>` and failure issues. The dispatcher writes no GitHub Actions caches.
