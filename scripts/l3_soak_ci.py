#!/usr/bin/env python3
"""Run one Jenkins L3 soak stage from the Talon checkout."""

from __future__ import annotations

import argparse
import datetime
import json
import math
import os
from pathlib import Path
import platform
import re
import shlex
import shutil
import subprocess
import sys
import tarfile
import uuid

import l3_soak_fuzz as fuzz

ROTATION_ORDER = ["chaos", "truncation", "chunked", "mild"]
REPLAY_DURATION_CAP = 60
MAX_SINGLE_SOAK_REPLAY_SECONDS = 600
MAX_TOTAL_REPLAY_SECONDS = 1800
MAX_REPLAYS = 5
RESOLVE_AFTER_PASSES = 3
MAX_RESOLVED_HISTORY = 50
BINARIES = ("talon-coordinator", "talon-worker", "talon-gateway")
BUILD = ["cargo", "build", "--locked", "--release"]
for binary in BINARIES:
    BUILD.extend(["-p", binary, "--bin", binary])


def now() -> str:
    return datetime.datetime.now(datetime.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def read_json(path: Path) -> dict:
    data = json.loads(path.read_text(encoding="utf-8"))
    if not isinstance(data, dict):
        raise ValueError(f"expected JSON object in {path}")
    return data


def atomic_write_json(path: Path, data: dict) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_name(path.name + ".tmp")
    tmp.write_text(json.dumps(data, indent=2, sort_keys=True) + "\n", encoding="utf-8")
    tmp.replace(path)


class Paths:
    def __init__(self):
        env = os.environ
        self.profile = env["TALON_JOB_PROFILE"]
        if not re.fullmatch(r"[a-zA-Z0-9_-]+", self.profile):
            raise ValueError("invalid TALON_JOB_PROFILE")
        self.out = Path(env["TALON_OUT_DIR"])
        self.meta = self.out / "meta"
        self.plan = self.meta / "run-plan.json"
        cache = Path("/cache/talon")
        if env.get("TALON_EXECUTION_MODE") == "k8s" and cache.is_dir() and os.access(cache, os.W_OK):
            self.cargo = cache / "cargo-home"
            self.target = cache / "cargo-target"
        else:
            cache = Path(env.get("TALON_CACHE_ROOT") or Path.home() / ".cache/talon-l3-soak") / self.profile
            self.cargo = Path(env.get("CARGO_HOME") or cache / "cargo-home")
            self.target = Path(env.get("CARGO_TARGET_DIR") or cache / "cargo-target")
        self.state = cache / "state"

    def save(self, name: str, data: dict) -> None:
        atomic_write_json(self.meta / name, data)
        atomic_write_json(self.state / name, data)


def cmd_prepare() -> int:
    if os.getenv("TALON_EXECUTION_MODE") == "k8s":
        env = dict(os.environ, DEBIAN_FRONTEND="noninteractive")
        subprocess.run(["apt-get", "update", "-o", "Acquire::Retries=3"], check=True, env=env)
        subprocess.run([
            "apt-get", "install", "-y", "--no-install-recommends", "python3", "protobuf-compiler",
            "pkg-config", "libssl-dev", "openssl", "ca-certificates",
        ], check=True, env=env)
    for tool in ("python3", "cargo", "rustup", "protoc", "cc"):
        if shutil.which(tool):
            subprocess.run([tool, "--version"])
    return 0


def cmd_preflight() -> int:
    mode = os.getenv("TALON_MODE", "native")
    meta = Path(os.environ["TALON_OUT_DIR"]) / "meta"
    # The harness probes the sysctl, architecture-specific syscall, module and live TLS TX/RX.
    try:
        result = fuzz.preflight_runtime(mode)
    except OSError as exc:
        result = {"mode": mode, "passed": False, "failures": [str(exc)]}
    lines = [platform.platform(), json.dumps(result, indent=2)]
    failures = result["failures"]
    version = re.match(r"(\d+)\.(\d+)", platform.release())
    kernel = tuple(map(int, version.groups())) if version else ()
    native = []
    if sys.platform != "linux" or kernel < (5, 10):
        native.append("native mode requires Linux 5.10 or newer")
    elif kernel < (5, 15):
        lines.append("[WARN] Linux 5.15 or newer recommended")

    def probe(command):
        try:
            proc = subprocess.run(command, check=True, text=True, stdout=subprocess.PIPE,
                                  stderr=subprocess.STDOUT, timeout=30)
            lines.append(f"{command[0]} {proc.stdout.strip()}")
            return proc.stdout.strip()
        except (OSError, subprocess.SubprocessError) as exc:
            lines.append(str(exc))
            return None

    if (probe(["stat", "-fc", "%T", "/sys/fs/cgroup"]) != "cgroup2fs"
            or not Path("/sys/fs/cgroup/cgroup.controllers").exists()):
        native.append("expected cgroup2fs with cgroup.controllers")
    if mode == "native":
        failures.extend(native)
    else:
        lines.extend(f"[INFO] {msg}" for msg in native)
    compiler = next((cc for cc in ("cc", "gcc", "clang") if shutil.which(cc)), "cc")
    for tool in ("openssl", "protoc", "rustup", compiler):
        if probe([tool, "version" if tool == "openssl" else "--version"]) is None:
            failures.append(f"required tool unavailable: {tool}")
    toolchain = Path("rust-toolchain.toml")
    if toolchain.is_file():
        lines.append(toolchain.read_text(encoding="utf-8"))
    else:
        failures.append(f"missing {toolchain}")
    result["passed"] = result["passed"] and not failures
    lines.extend(f"[FAIL] {message}" for message in failures)
    lines.append("Preflight passed" if result["passed"] else "Preflight failed")
    print("\n".join(lines))
    atomic_write_json(meta / "preflight.json", result)
    (meta / "preflight.txt").write_text("\n".join(lines) + "\n", encoding="utf-8")
    return int(not result["passed"])


def cmd_build() -> int:
    paths = Paths()
    paths.cargo.mkdir(parents=True, exist_ok=True)
    paths.target.mkdir(parents=True, exist_ok=True)
    env = dict(os.environ, CARGO_HOME=str(paths.cargo), CARGO_TARGET_DIR=str(paths.target))
    env["PATH"] = f"{paths.cargo / 'bin'}:{Path.home() / '.cargo/bin'}:{env['PATH']}"
    subprocess.run(["python3", "scripts/prepare_monoio.py"], env=env, check=True)
    for dep in ("monoio", "monoio-http", "rustls"):
        if not (Path(".patched-deps") / dep).is_dir():
            raise RuntimeError(f"missing .patched-deps/{dep}")
    subprocess.run(["python3", "-m", "unittest", "discover", "-s", "scripts", "-p",
                    "test_l3_soak_*.py", "-v"], env=env, check=True)
    subprocess.run(BUILD, env=env, check=True)
    for name in BINARIES:
        binary = paths.target / "release" / name
        if not binary.is_file() or not os.access(binary, os.X_OK):
            raise RuntimeError(f"missing executable {binary}")
    return 0


def inherited(variable: str, folder: str, pattern: str):
    if os.getenv(variable):
        root = Path(os.environ[variable])
        # copyArtifacts can preserve the artifact prefix or flatten everything.
        yield from (root / folder).glob(pattern)
        yield from root.glob(f"*/{folder}/{pattern}")
        yield from root.glob(pattern)
        for directory in root.glob("*"):
            if directory.name != folder:
                yield from directory.glob(pattern)


def metadata(paths: Paths, name: str, default: dict) -> dict:
    if os.getenv("TALON_RESET_STATE") != "true":
        for variable in ("TALON_INHERITED_META_DIR", "TALON_INHERITED_HEALTHY_DIR"):
            for path in inherited(variable, "meta", name):
                try:
                    return read_json(path)
                except (ValueError, OSError) as exc:
                    print(f"[WARN] Ignoring {path}: {exc}", file=sys.stderr)
        if (paths.state / name).is_file():
            return read_json(paths.state / name)
    return default


def snapshots() -> dict[str, Path]:
    if os.getenv("TALON_RESET_STATE") == "true":
        return {}
    return {path.name: path for path in inherited(
        "TALON_INHERITED_HEALTHY_DIR", "snapshots", "state-snapshot-*.tar.gz"
    )}


def extract_snapshot(path: Path, work: Path, workload: str) -> bool:
    with tarfile.open(path, "r:gz") as archive:
        members = archive.getmembers()
        manifest = None
        for member in members:
            name = Path(member.name)
            if name.is_absolute() or ".." in name.parts or not (member.isdir() or member.isfile()):
                raise ValueError(f"unsafe snapshot member {member.name!r}")
            if name == Path("manifest.json") and member.isfile():
                try:
                    manifest = json.load(archive.extractfile(member))
                except ValueError:
                    manifest = None
        if (not isinstance(manifest, dict)
                or manifest.get("schema_version") != fuzz.STATE_MANIFEST_SCHEMA_VERSION
                or manifest.get("cluster_config") != fuzz.cluster_config(workload)):
            print(f"[INFO] Skipping incompatible snapshot {path} for {workload}", file=sys.stderr)
            return False
        # Ignore tar ownership and permission bits, including setuid on root runners.
        for member in members:
            dest = work / member.name
            if member.isdir():
                dest.mkdir(parents=True, exist_ok=True)
            else:
                dest.parent.mkdir(parents=True, exist_ok=True)
                with archive.extractfile(member) as src, dest.open("xb") as target:
                    shutil.copyfileobj(src, target)
        return True


def healthy_generation(healthy: Path) -> Path:
    pointer = healthy.with_suffix(".current")
    if not pointer.exists():
        return healthy  # Legacy, unversioned baseline.
    name = read_json(pointer).get("dir")
    if not isinstance(name, str) or not name.startswith(healthy.name + "-") or Path(name).name != name:
        raise ValueError(f"invalid generation in {pointer}")
    generation = healthy.parent / name
    if generation.is_symlink() or not generation.is_dir():
        raise ValueError(f"invalid generation directory {generation}")
    return generation


def prune_generations(healthy: Path, keep: Path | None = None) -> None:
    for directory in (healthy, *healthy.parent.glob(healthy.name + "-*")):
        if directory != keep and directory.is_dir():
            shutil.rmtree(directory)


def promote(work: Path, healthy: Path) -> Path:
    generation = healthy.with_name(f"{healthy.name}-{uuid.uuid4().hex}")
    work.rename(generation)
    # Until the pointer is replaced, readers still see the previous baseline.
    atomic_write_json(healthy.with_suffix(".current"), {"dir": generation.name})
    prune_generations(healthy, keep=generation)
    return generation


def prepare_work(paths: Paths, plan: dict) -> bool:
    lane = plan["state_lane"]
    work = paths.state / f"work-{lane}"
    if work.exists():
        shutil.rmtree(work)
    healthy = paths.state / f"healthy-{lane}"
    if plan["reset_state"]:
        healthy.with_suffix(".current").unlink(missing_ok=True)
        prune_generations(healthy)
        failed = paths.state / f"failed-{lane}"
        if failed.exists():
            shutil.rmtree(failed)
    if not plan["stateful"]:
        return False
    if plan["keep_local"]:
        baseline = healthy_generation(healthy)
        if baseline.is_dir():
            _, errors = fuzz.load_state_manifest(
                baseline, profile=plan["workload_profile"], expected_bucket="soak-bucket"
            )
            if not errors:
                prune_generations(healthy, keep=baseline)
                shutil.copytree(baseline, work)
                return True
            print(f"[WARN] Skipping {baseline}: {'; '.join(errors)}", file=sys.stderr)
    work.mkdir(parents=True)
    files = snapshots()
    archive = files.get(f"state-snapshot-{lane}.tar.gz") or files.get(f"state-snapshot-{paths.profile}.tar.gz")
    return extract_snapshot(archive, work, plan["workload_profile"]) if archive else False


def canonical_seed(raw: object) -> str:
    number = str(raw)
    if not number.isascii() or not number.isdecimal():
        raise ValueError("invalid seed")
    return str(int(number))


def canonical_seed_id(seed: dict) -> str:
    return f"{seed['mode']}:{seed.get('workload_profile', 'smoke')}:{seed['fault_profile']}:{seed['seed']}"


def replayable(seed: dict) -> bool:
    return seed.get("stateless_replayable") is not False and seed.get("failure_phase") != "state_recovery"


def merge_seed(left: dict, right: dict) -> dict:
    pair = (left, right)
    first = min(pair, key=lambda s: ("first_failed_at" not in s, s.get("first_failed_at")))
    older, latest = sorted(pair, key=lambda s: s.get("last_failed_at", ""))
    merged = {**older, **latest}
    merged.update({k: v for k, v in first.items() if k.startswith("first_failed_")})
    merged["total_failures"] = sum(s.get("total_failures", 1) for s in pair)
    if any(s.get("status", "open") == "open" for s in pair):
        merged["status"] = "open"
        merged["consecutive_passes"] = min(s.get("consecutive_passes", 0) for s in pair)
        merged.pop("resolved_at", None)
        merged.pop("resolved_sha", None)
    if not all(map(replayable, pair)):
        merged["stateless_replayable"] = False
    return merged


def normalize_corpus(corpus: dict, default_rps: int) -> dict:
    seeds = corpus.get("seeds")
    if not isinstance(seeds, list):
        print("[WARN] Ignoring invalid regression seed list", file=sys.stderr)
        seeds = []
    records = {}
    for index, seed in enumerate(seeds):
        try:
            if not isinstance(seed, dict):
                raise ValueError("expected an object")
            workload = seed.get("workload_profile", "smoke")
            fault = seed.get("fault_profile")
            if (seed.get("mode") not in ("native", "tokio") or workload not in ("smoke", "soak")
                    or not isinstance(fault, str) or fault not in fuzz.FAULT_PROFILES):
                raise ValueError("invalid mode, workload or fault profile")
            number = canonical_seed(seed.get("seed"))
            raw_rate = seed.get("target_rps", default_rps)
            rate = float(raw_rate)
            if isinstance(raw_rate, bool) or not math.isfinite(rate) or rate <= 0:
                raise ValueError("invalid target_rps")
            for field in ("total_failures", "consecutive_passes"):
                if field in seed and (type(seed[field]) is not int or seed[field] < 0):
                    raise ValueError(f"invalid {field}")
            if not isinstance(seed.get("stateless_replayable", True), bool):
                raise ValueError("invalid stateless_replayable")
            for field in ("first_failed_at", "last_failed_at", "resolved_at"):
                if seed.get(field) is None:
                    seed.pop(field, None)
                elif not isinstance(seed[field], str):
                    raise ValueError(f"invalid {field}")
            seed.update(workload_profile=workload, seed=number, target_rps=int(rate) if rate.is_integer() else rate)
            key = seed["id"] = canonical_seed_id(seed)
            records[key] = merge_seed(records[key], seed) if key in records else seed
        except (TypeError, ValueError, OverflowError) as exc:
            print(f"[WARN] Ignoring regression seed at index {index}: {exc}", file=sys.stderr)
    corpus["seeds"] = list(records.values())
    return corpus


def min_soak_replay_seconds(target_rps: float) -> int:
    cycle = (fuzz.churn_step(seq, "soak") for seq in range(fuzz.CHURN_CYCLE))
    cycle_bytes = sum(s.size for s in cycle if s.known_good and not s.byte_range and not s.delete)
    cycles = math.ceil(2 * fuzz.cluster_config("soak")["capacity_bytes"] / cycle_bytes)
    seconds = cycles * fuzz.CHURN_CYCLE / target_rps
    return math.ceil(seconds) if math.isfinite(seconds) else MAX_SINGLE_SOAK_REPLAY_SECONDS + 1


def select_replays(plan: dict, seeds: list) -> None:
    budget = MAX_TOTAL_REPLAY_SECONDS
    scheduled = plan["regression_replays"]
    duration = plan["duration_seconds"]
    for seed in sorted(seeds, key=lambda s: (s.get("last_failed_at", ""), s.get("first_failed_at", "")),
                       reverse=True):
        if seed.get("status", "open") != "open" or seed["mode"] != plan["mode"]:
            continue
        workload = seed["workload_profile"]
        rps = seed["target_rps"]
        seconds = min(duration, REPLAY_DURATION_CAP)
        reason = None
        if not replayable(seed):
            reason = "requires inherited state"
        elif workload == "soak":
            seconds = max(REPLAY_DURATION_CAP, min_soak_replay_seconds(rps))
            if plan["workload_profile"] == "smoke":
                reason = "soak seed requires a soak run"
            elif seconds > min(duration, MAX_SINGLE_SOAK_REPLAY_SECONDS):
                reason = "exceeds single soak replay limit"
        if not reason and seconds > budget:
            reason = "exceeds total replay budget"
        if not reason and len(scheduled) >= MAX_REPLAYS:
            reason = "replay count limit"
        if reason:
            plan["skipped_replays"].append({"id": seed["id"], "reason": reason})
            continue
        scheduled.append({
            "id": seed["id"], "mode": seed["mode"], "seed": str(seed["seed"]),
            "fault_profile": seed["fault_profile"], "workload_profile": workload,
            "duration_seconds": seconds, "target_rps": rps,
        })
        budget -= seconds


def cmd_plan() -> int:
    paths = Paths()
    env = os.environ
    requested = env.get("TALON_REQUESTED_FAULT_PROFILE", "auto")
    if requested not in ("auto", *fuzz.FAULT_PROFILES):
        raise ValueError(f"invalid TALON_REQUESTED_FAULT_PROFILE: {requested}")
    duration = int(env["TALON_DURATION_SECONDS"])
    rps = int(env["TALON_TARGET_RPS"])
    workload = fuzz.workload_profile(env.get("TALON_WORKLOAD_PROFILE", "auto"), duration, rps)
    if workload not in ("smoke", "soak"):
        raise ValueError(f"invalid TALON_WORKLOAD_PROFILE: {workload}")
    lane = f"{paths.profile}-{workload}"
    policy = env.get("TALON_SNAPSHOT_POLICY", "auto")
    cap = int(env.get("TALON_SNAPSHOT_ARTIFACT_MAX_MIB", "64"))
    if policy not in ("auto", "artifact", "pvc", "none") or cap < 0:
        raise ValueError("invalid snapshot policy or artifact size limit")
    persistent = env.get("TALON_PERSISTENT_STATE") == "true" or (
        "TALON_PERSISTENT_STATE" not in env and
        (env.get("TALON_USE_CARGO_PVC") == "true" or env.get("TALON_EXECUTION_MODE") == "agent")
    )
    state = metadata(paths, "state.json", {})
    profiles = state.get("profiles", {})
    if "profiles" not in state and state.get("profile"):
        profiles = {state["profile"]: state}
    prior = profiles.get(lane, profiles.get(paths.profile, {}))
    corpus = metadata(paths, "regression-seeds.json", {"version": 1, "seeds": []})
    normalize_corpus(corpus, rps)
    sha = env["TALON_SOURCE_SHA"]
    same = prior.get("last_sha") == sha
    index = 0
    if requested != "auto":
        fault, reason = requested, "explicit"
        if fault in ROTATION_ORDER:
            index = ROTATION_ORDER.index(fault)
    elif env.get("TALON_EXPLICIT_SEED") == "true":
        fault, reason = ROTATION_ORDER[0], "explicit-seed-default"
    elif same:
        index = (int(prior.get("rotation_index", 0)) + 1) % len(ROTATION_ORDER)
        fault, reason = ROTATION_ORDER[index], "unchanged-sha-rotate"
    else:
        fault, reason = ROTATION_ORDER[0], "new-sha"
    plan = {
        "version": 2, "profile": paths.profile, "state_lane": lane, "workload_profile": workload,
        "source_sha": sha, "previous_sha": prior.get("last_sha", ""), "unchanged_sha": same,
        "consecutive_same_sha_runs": int(prior.get("consecutive_same_sha_runs", 0)) + 1 if same else 0,
        "mode": env["TALON_MODE"], "seed": canonical_seed(env["TALON_SEED"]),
        "requested_fault_profile": requested, "effective_fault_profile": fault,
        "rotation_index": index, "fault_reason": reason, "duration_seconds": duration, "target_rps": rps,
        "stateful_resume_requested": env.get("TALON_STATEFUL_RESUME") == "true",
        "reset_state": env.get("TALON_RESET_STATE") == "true",
        "persistent_state": persistent, "snapshot_policy": policy, "max_artifact_bytes": cap << 20,
        "keep_local": policy == "pvc" or (persistent and policy != "none"),
        "replay_enabled": env.get("TALON_REPLAY_REGRESSION_SEEDS") == "true",
        "regression_replays": [], "skipped_replays": [],
    }
    plan["stateful"] = plan["stateful_resume_requested"] and policy != "none"
    if plan["replay_enabled"]:
        select_replays(plan, corpus["seeds"])
    paths.save("state.json", {"version": 2, "profiles": profiles})
    paths.save("regression-seeds.json", corpus)
    plan["has_inherited_data_state"] = prepare_work(paths, plan)
    atomic_write_json(paths.plan, plan)
    print(f"{fault}|{reason}|{len(plan['regression_replays'])}|{workload}")
    return 0


def carry_snapshots(paths: Paths, plan: dict, replaced: str | None) -> None:
    policy = plan["snapshot_policy"]
    if policy in ("pvc", "none"):
        return
    for name, src in snapshots().items():
        if name == replaced:
            continue
        if policy == "auto":
            remaining = plan["max_artifact_bytes"]
            if src.stat().st_size > remaining:
                continue
            # A small, highly compressed legacy archive may contain a full soak cache.
            with tarfile.open(src, "r:gz") as archive:
                for member in archive:
                    remaining -= member.size
                    if remaining < 0:
                        break
            if remaining < 0:
                continue
        shutil.copyfile(src, paths.out / "snapshots" / name)


def finish_state(paths: Paths, plan: dict, passed: bool) -> None:
    lane = plan["state_lane"]
    policy = plan["snapshot_policy"]
    work = paths.state / f"work-{lane}"
    snapshots_dir = paths.out / "snapshots"
    name = f"state-snapshot-{lane}.tar.gz"
    index = {
        "lane": lane, "policy": policy, "persistent_state": plan["persistent_state"],
        "state_bytes": 0, "artifact_archived": False, "persistent_path": None, "skip_reason": None,
    }
    active = plan["stateful"]
    try:
        if not active:
            index["skip_reason"] = "stateful resume disabled" if policy != "none" else "policy none"
        else:
            size = sum(p.stat().st_size for p in work.rglob("*") if p.is_file())
            index["state_bytes"] = size
            dest = snapshots_dir / name
            if not passed:
                failed = paths.out / "failed-states"
                failed.mkdir(exist_ok=True)
                dest = failed / f"failed-state-{lane}.tar.gz"
                manifest = failed / f"failed-state-{lane}-manifest.json"
                if (work / "manifest.json").is_file():
                    shutil.copyfile(work / "manifest.json", manifest)
                else:
                    atomic_write_json(manifest, {"lane": lane, "error": "no manifest produced"})
            if not size:
                index["skip_reason"] = "no state produced"
            elif policy == "pvc":
                index["skip_reason"] = "policy pvc"
            elif policy == "auto" and size > plan["max_artifact_bytes"]:
                index["skip_reason"] = "state exceeds artifact size limit"
                print(f"[INFO] Skipping {dest.name} ({size} bytes). Use USE_CARGO_PVC=true or "
                      "AGENT_LABEL for persistence, or TALON_SNAPSHOT_POLICY=artifact to force archival.")
            else:
                dest.parent.mkdir(parents=True, exist_ok=True)
                tmp = dest.with_suffix(".gz.tmp")
                try:
                    with tarfile.open(tmp, "w:gz", compresslevel=1) as archive:
                        for entry in work.iterdir():
                            archive.add(entry, arcname=entry.name)
                    index["archive_bytes"] = tmp.stat().st_size
                    if policy == "auto" and index["archive_bytes"] > plan["max_artifact_bytes"]:
                        index["skip_reason"] = "compressed archive exceeds artifact size limit"
                    else:
                        tmp.replace(dest)
                        index["artifact_archived"] = True
                finally:
                    tmp.unlink(missing_ok=True)
            if plan["keep_local"]:
                if passed:
                    local = promote(work, paths.state / f"healthy-{lane}")
                else:
                    local = paths.state / f"failed-{lane}"
                    if local.exists():
                        shutil.rmtree(local)
                    work.rename(local)
                index["persistent_path"] = str(local)
            else:
                shutil.rmtree(work)
    finally:
        atomic_write_json(snapshots_dir / "snapshot-index.json", index)
    if passed:
        carry_snapshots(paths, plan, name if active else None)


def process_logs(logs_dir: Path):
    for path in logs_dir.glob("*.log"):
        if path.is_file() and re.fullmatch(r"coordinator|(?:worker|gateway)(?:-(?:resume|phase1|phase2-recovery))?",
                                           path.stem):
            yield path


def classify_failure_phase(soak_rc: int, report: dict | None, logs_dir: Path) -> str | None:
    if not soak_rc:
        return None
    if not report and soak_rc == 2:
        return "setup"
    data = report or {}
    checks = data.get("runtime_checks") or {}
    if "phase2_recovery" in checks and data.get("recovery") is None:
        return "runtime"
    for phase in ("recovery", "soak", "warmup"):
        if data.get(phase) is not None:
            return phase
    logs = {path.stem for path in process_logs(logs_dir)}
    if (data.get("state_recovery") or {}).get("passed") is False:
        return "state_recovery"
    if ("resume" in checks or "worker-resume" in logs) and "phase1" not in checks and "worker-phase1" not in logs:
        return "state_recovery"
    if not checks and data.get("state_recovery") is None and not logs:
        return "setup"
    return "runtime" if report else "crash"


def mark_failed(seed: dict, sha: str, timestamp: str) -> None:
    seed.update(status="open", last_result="fail", last_seen_sha=sha, last_failed_at=timestamp,
                consecutive_passes=0, total_failures=int(seed.get("total_failures", 0)) + 1)
    seed.pop("resolved_at", None)
    seed.pop("resolved_sha", None)


def execute(paths: Paths, entry: dict, out: Path, state_args: list[str]) -> tuple[int, dict]:
    out.mkdir(parents=True, exist_ok=True)
    report = out / "report.json"
    report.unlink(missing_ok=True)
    for log in process_logs(out / "logs"):
        log.unlink()
    cmd = harness_command(entry, paths.target / "release", out) + state_args
    print(shlex.join(cmd), flush=True)
    try:
        try:
            rc = subprocess.run(cmd).returncode
        except OSError as exc:
            print(f"[ERROR] Unable to start harness: {exc}", file=sys.stderr)
            return 1, {"failures": [str(exc)]}
        try:
            data = read_json(report)
        except (ValueError, OSError) as exc:
            print(f"[WARN] No valid report: {exc}", file=sys.stderr)
            data = {}
        if not rc and (data.get("passed") is not True or data.get("workload_profile") != entry["workload_profile"]):
            print("[ERROR] Expected a passing report for the planned workload", file=sys.stderr)
            rc = 1
        return rc, data
    finally:
        for name in ("cache", "tls"):
            if (out / name).exists():
                shutil.rmtree(out / name)


def harness_command(entry: dict, binaries: Path, out: Path) -> list[str]:
    return [
        "python3", "scripts/l3_soak_fuzz.py", "--mode", entry["mode"], "--bin-dir", str(binaries),
        "--duration-seconds", str(entry["duration_seconds"]), "--target-rps", str(entry["target_rps"]),
        "--fault-profile", entry["fault_profile"], "--workload-profile", entry["workload_profile"],
        "--seed", str(entry["seed"]), "--output-dir", str(out),
    ]


def failure_context(paths: Paths, plan: dict, entry: dict, stage: str, rc: int, state_args: list[str]) -> None:
    command = harness_command(entry, Path("target/release"), Path("l3-soak-repro"))
    if state_args:
        command.extend(["--state-dir", "l3-soak-state", *state_args[2:]])
    local = " && ".join((shlex.join(["git", "checkout", plan["source_sha"]]),
                         "python3 scripts/prepare_monoio.py", shlex.join(BUILD), shlex.join(command)))
    params = {
        "RUN_PROFILE": paths.profile, "SOURCE_SHA": plan["source_sha"], "MODE": entry["mode"],
        "DURATION_SECONDS": entry["duration_seconds"], "TARGET_RPS": entry["target_rps"],
        "FAULT_PROFILE": entry["fault_profile"], "WORKLOAD_PROFILE": entry["workload_profile"],
        "SEED": entry["seed"], "REPLAY_REGRESSION_SEEDS": "false",
        "STATEFUL_RESUME": str(bool(state_args)).lower(), "RESET_STATE": str("--reset-state" in state_args).lower(),
    }
    jenkins = " ".join(f"{key}={shlex.quote(str(value))}" for key, value in params.items())
    print(f"Local: {local}\nJenkins: {jenkins}")
    if "--resume" in state_args:
        print("Restore the pre-run healthy snapshot to l3-soak-state before local reproduction.")
    atomic_write_json(paths.meta / "failure-context.json", {
        **entry, "stage": stage, "returncode": rc, "source_sha": plan["source_sha"],
        "profile": paths.profile, "local_repro": local, "jenkins_repro": jenkins,
    })


def cmd_replay() -> int:
    paths = Paths()
    plan = read_json(paths.plan)
    corpus = normalize_corpus(read_json(paths.meta / "regression-seeds.json"), plan["target_rps"])
    by_id = {s["id"]: s for s in corpus["seeds"]}
    root = paths.out / "regression-replays"
    results, failed = [], []
    sha = plan["source_sha"]
    scheduled = {}
    for entry in plan["regression_replays"]:
        entry = {**entry, "seed": canonical_seed(entry["seed"])}
        seed_id = canonical_seed_id(entry)
        record = by_id.get(seed_id)
        if not record or not replayable(record) or not replayable(entry):
            reason = "requires inherited state" if record else "missing or invalid seed"
            plan["skipped_replays"].append({"id": seed_id, "reason": reason})
            continue
        scheduled[seed_id] = {**entry, "id": seed_id, "workload_profile": record["workload_profile"]}
    if list(scheduled.values()) != plan["regression_replays"]:
        plan["regression_replays"] = list(scheduled.values())
        atomic_write_json(paths.plan, plan)
    for seed_id, entry in scheduled.items():
        record = by_id[seed_id]
        out = root / re.sub(r"[^A-Za-z0-9_-]", "_", seed_id)
        rc, report = execute(paths, entry, out, [])
        timestamp = now()
        results.append({"id": seed_id, "returncode": rc, "passed": rc == 0, "output_dir": str(out)})
        record.update(last_checked_at=timestamp, last_checked_sha=sha,
                      last_checked_build=os.getenv("TALON_BUILD_NUMBER"))
        if rc:
            failed.append(seed_id)
            entry["failure_phase"] = classify_failure_phase(rc, report, out / "logs")
            if entry["failure_phase"] != "setup":
                mark_failed(record, sha, timestamp)
            failure_context(paths, plan, entry, "replay", rc, [])
        else:
            passes = int(record.get("consecutive_passes", 0)) + 1
            record.update(last_result="pass", consecutive_passes=passes)
            if passes >= RESOLVE_AFTER_PASSES:
                record.update(status="resolved", resolved_at=timestamp, resolved_sha=sha)
    if not results:
        paths.save("regression-seeds.json", corpus)
        return 0
    seeds = corpus["seeds"]
    resolved = sorted((s for s in seeds if s.get("status") == "resolved"),
                      key=lambda s: s.get("resolved_at", ""), reverse=True)
    corpus["seeds"] = [s for s in seeds if s.get("status") != "resolved"] + resolved[:MAX_RESOLVED_HISTORY]
    corpus["updated_at"] = timestamp
    paths.save("regression-seeds.json", corpus)
    atomic_write_json(root / "summary.json", {"checked_at": timestamp, "source_sha": sha,
                                              "failed_ids": failed, "results": results})
    return int(bool(failed))


def cmd_run() -> int:
    paths = Paths()
    plan = read_json(paths.plan)
    fault = os.getenv("TALON_EFFECTIVE_FAULT_PROFILE") or plan["effective_fault_profile"]
    if fault not in fuzz.FAULT_PROFILES:
        raise ValueError(f"invalid fault profile: {fault}")
    entry = {k: plan[k] for k in ("mode", "workload_profile", "duration_seconds", "target_rps", "seed")}
    entry["fault_profile"] = fault
    lane = plan["state_lane"]
    work = paths.state / f"work-{lane}"
    state_args = []
    if plan["stateful"]:
        state_args = ["--state-dir", str(work)]
        if plan["reset_state"]:
            state_args.append("--reset-state")
        elif plan["has_inherited_data_state"]:
            state_args.append("--resume")
    rc, report = execute(paths, entry, paths.out, state_args)
    phase = classify_failure_phase(rc, report, paths.out / "logs")
    if not rc and state_args:
        _, errors = fuzz.load_state_manifest(work, profile=entry["workload_profile"], expected_bucket="soak-bucket")
        if errors:
            print("[ERROR] " + "; ".join(errors), file=sys.stderr)
            rc = 1
            phase = "manifest"
    if rc:
        entry.update(failure_phase=phase, stateless_replayable=phase not in ("setup", "state_recovery", "manifest"))
        failure_context(paths, plan, entry, "run", rc, state_args)
    timestamp = now()
    sha = plan["source_sha"]
    build = os.getenv("TALON_BUILD_NUMBER")
    state = read_json(paths.meta / "state.json")
    state["profiles"][lane] = {
        "profile": paths.profile, "workload_profile": entry["workload_profile"], "last_sha": sha,
        "last_seed": entry["seed"], "last_mode": entry["mode"], "last_fault_profile": fault,
        "last_result": "fail" if rc else "pass", "last_build_number": build,
        "rotation_index": ROTATION_ORDER.index(fault) if fault in ROTATION_ORDER else 0,
        "consecutive_same_sha_runs": plan["consecutive_same_sha_runs"], "updated_at": timestamp,
    }
    state["updated_at"] = timestamp
    paths.save("state.json", state)
    if rc and entry["stateless_replayable"]:
        corpus = normalize_corpus(read_json(paths.meta / "regression-seeds.json"), plan["target_rps"])
        seed_id = canonical_seed_id(entry)
        record = next((s for s in corpus["seeds"] if s["id"] == seed_id), None)
        if record is None:
            record = {"id": seed_id, "first_failed_sha": sha, "first_failed_at": timestamp,
                      "first_failed_build": build}
            corpus["seeds"].append(record)
        if not replayable(record):
            entry["stateless_replayable"] = False
        record.update(entry)
        mark_failed(record, sha, timestamp)
        corpus["updated_at"] = timestamp
        paths.save("regression-seeds.json", corpus)
    finish_state(paths, plan, rc == 0)
    return rc


def main(argv=None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    commands = {"prepare": cmd_prepare, "preflight": cmd_preflight, "plan": cmd_plan,
                "build": cmd_build, "replay": cmd_replay, "run": cmd_run}
    parser.add_argument("command", choices=commands)
    args = parser.parse_args(argv)
    try:
        return commands[args.command]()
    except (OSError, ValueError, RuntimeError, subprocess.CalledProcessError, tarfile.TarError) as exc:
        print(f"[ERROR] {exc}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    sys.exit(main())
