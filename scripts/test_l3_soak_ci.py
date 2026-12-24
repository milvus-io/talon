#!/usr/bin/env python3
"""Exercise Jenkins stages with temporary state and a simulated harness."""

from contextlib import redirect_stderr, redirect_stdout
import io
import os
from pathlib import Path
import shutil
import subprocess
import tarfile
import tempfile
import unittest
from unittest import mock

import l3_soak_ci as ci
import l3_soak_fuzz as fuzz


def seed(number, workload="soak", rps=40):
    return {"id": f"native:{workload}:mild:{number}", "seed": str(number), "mode": "native",
            "workload_profile": workload, "fault_profile": "mild", "target_rps": rps, "status": "open"}


def write_state(path, workload="smoke", size=1, healthy=True):
    (path / "cache").mkdir(parents=True, exist_ok=True)
    with (path / "cache/data").open("wb") as data:
        data.truncate(size)
    fuzz.write_state_manifest(path, {
        "state_id": "fixture", "generation": 1, "bucket": "soak-bucket",
        "cluster_config": fuzz.cluster_config(workload),
        "health": {"healthy": healthy, "status": "healthy" if healthy else "unhealthy", "clean_shutdown": True},
        "lineage": {"run_history": []}, "objects": [], "deleted_objects": [],
    })


class SoakCI(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)
        self.out = self.root / "out"
        self.meta = self.out / "meta"
        self.snapshots = self.out / "snapshots"
        self.inherited = self.root / "inherited"
        env = mock.patch.dict(os.environ, {
            "PATH": os.environ["PATH"], "TALON_JOB_PROFILE": "adhoc", "TALON_MODE": "native",
            "TALON_OUT_DIR": str(self.out), "TALON_CACHE_ROOT": str(self.root),
            "TALON_INHERITED_HEALTHY_DIR": str(self.inherited),
            "TALON_INHERITED_META_DIR": str(self.root / "latest"),
            "TALON_SOURCE_SHA": "abc", "TALON_SEED": "42", "TALON_DURATION_SECONDS": "120",
            "TALON_TARGET_RPS": "40", "TALON_STATEFUL_RESUME": "true",
            "TALON_REPLAY_REGRESSION_SEEDS": "true",
        }, clear=True)
        env.start()
        self.addCleanup(env.stop)
        self.state = self.root / "adhoc/state"
        self.stdout, self.stderr = io.StringIO(), io.StringIO()
        for capture in (redirect_stdout(self.stdout), redirect_stderr(self.stderr)):
            capture.__enter__()
            self.addCleanup(capture.__exit__, None, None, None)

    def plan(self, duration=120):
        os.environ["TALON_DURATION_SECONDS"] = str(duration)
        self.assertEqual(ci.main(["plan"]), 0, self.stderr.getvalue())
        return ci.read_json(self.meta / "run-plan.json")

    def invoke(self, stage="run", rc=0, expected=None, size=8, healthy=True, report=True, log=None):
        def harness(cmd):
            self.args = fuzz.parse_args(cmd[2:])
            out = Path(self.args.output_dir)
            for name in ("cache", "tls", "logs"):
                (out / name).mkdir(exist_ok=True)
            if log:
                (out / "logs" / log).touch()
            if self.args.state_dir:
                write_state(Path(self.args.state_dir), self.args.workload_profile, size, healthy)
            if report is True:
                ci.atomic_write_json(out / "report.json", {
                    "passed": rc == 0, "workload_profile": self.args.workload_profile, "soak": {},
                })
            elif report:
                ci.atomic_write_json(out / "report.json", report)
            return subprocess.CompletedProcess(cmd, rc)

        with mock.patch("subprocess.run", side_effect=harness) as run:
            self.assertEqual(ci.main([stage]), rc if expected is None else expected, self.stderr.getvalue())
        run.assert_called_once()
        out = Path(self.args.output_dir)
        self.assertTrue((out / "logs").exists())
        self.assertFalse((out / "cache").exists())
        self.assertFalse((out / "tls").exists())
        self.assertIn("--workload-profile", run.call_args.args[0])

    def archive(self, directory, name, workload="smoke", schema=2, size=1):
        source = self.root / "source"
        write_state(source, workload, size)
        manifest = source / "manifest.json"
        ci.atomic_write_json(manifest, {**ci.read_json(manifest), "schema_version": schema})
        directory.mkdir(parents=True, exist_ok=True)
        with tarfile.open(directory / f"state-snapshot-{name}.tar.gz", "w:gz") as archive:
            archive.add(source, arcname=".")

    def corpus(self, *entries):
        ci.atomic_write_json(self.state / "regression-seeds.json", {"version": 1, "seeds": list(entries)})

    def seeds(self):
        return ci.read_json(self.meta / "regression-seeds.json")["seeds"]

    def index(self):
        return ci.read_json(self.snapshots / "snapshot-index.json")

    def generation(self, workload="smoke"):
        pointer = self.state / f"healthy-adhoc-{workload}.current"
        return self.state / ci.read_json(pointer)["dir"]

    def test_prepare_agent_and_container(self):
        for mode in (None, "agent", "unknown", "k8s"):
            if mode is not None:
                os.environ["TALON_EXECUTION_MODE"] = mode
            with mock.patch("subprocess.run") as run, mock.patch("shutil.which", side_effect=str):
                self.assertEqual(ci.main(["prepare"]), 0)
            calls = run.call_args_list
            self.assertEqual([c.args[0][0] for c in calls[-5:]], ["python3", "cargo", "rustup", "protoc", "cc"])
            if mode != "k8s":
                self.assertEqual(len(calls), 5)
            else:
                self.assertEqual(calls[0].args[0], ["apt-get", "update", "-o", "Acquire::Retries=3"])
                self.assertEqual(calls[1].args[0][:4], ["apt-get", "install", "-y", "--no-install-recommends"])
                self.assertEqual(calls[1].kwargs["env"]["DEBIAN_FRONTEND"], "noninteractive")

    def test_preflight_native_and_tokio(self):
        with mock.patch.object(fuzz, "preflight_runtime", side_effect=lambda mode: {"passed": True, "failures": []}) as probe, \
                mock.patch("platform.release", return_value="5.9.0"), \
                mock.patch("subprocess.run", return_value=subprocess.CompletedProcess([], 0, "cgroup2fs")):
            self.assertEqual(ci.main(["preflight"]), 1)
            probe.assert_called_with("native")
            self.assertFalse(ci.read_json(self.meta / "preflight.json")["passed"])
            self.assertIn("Linux 5.10", (self.meta / "preflight.txt").read_text())
            os.environ["TALON_MODE"] = "tokio"
            self.assertEqual(ci.main(["preflight"]), 0)

    def test_build_checks_dependencies_and_binaries(self):
        with mock.patch("subprocess.run") as run, mock.patch.object(Path, "is_dir", return_value=False):
            self.assertEqual(ci.main(["build"]), 1)
            run.assert_called_once()
        with mock.patch("subprocess.run") as run, mock.patch.object(Path, "is_dir", return_value=True):
            self.assertEqual(ci.main(["build"]), 1)
            self.assertIn("test_l3_soak_*.py", run.call_args_list[1].args[0])
            self.assertIn("talon-gateway", run.call_args.args[0])
            for name in ci.BINARIES:
                binary = ci.Paths().target / "release" / name
                binary.parent.mkdir(parents=True, exist_ok=True)
                binary.touch(mode=0o755)
            self.assertEqual(ci.main(["build"]), 0)

    def test_failed_probes_and_missing_tools_leave_diagnostics(self):
        with mock.patch.object(fuzz, "preflight_runtime", side_effect=OSError("probe unavailable")), \
                mock.patch("subprocess.run", side_effect=FileNotFoundError("missing tool")):
            self.assertEqual(ci.main(["preflight"]), 1)
        failures = ci.read_json(self.meta / "preflight.json")["failures"]
        self.assertIn("probe unavailable", failures)
        self.assertIn("required tool unavailable: protoc", failures)

    def test_fault_rotation_and_validation(self):
        self.plan()
        self.assertEqual(self.stdout.getvalue(), "chaos|new-sha|0|smoke\n")
        self.invoke()
        self.assertEqual(self.plan()["fault_reason"], "unchanged-sha-rotate")
        self.assertIn("truncation|unchanged-sha-rotate|0|smoke", self.stdout.getvalue())
        os.environ["TALON_EXPLICIT_SEED"] = "true"
        self.assertEqual(self.plan()["fault_reason"], "explicit-seed-default")
        os.environ["TALON_REQUESTED_FAULT_PROFILE"] = "none"
        self.assertEqual(self.plan()["fault_reason"], "explicit")
        os.environ["TALON_REQUESTED_FAULT_PROFILE"] = "invalid"
        self.assertEqual(ci.main(["plan"]), 1)

    def test_inherit_flat_structured_and_prefixed(self):
        for prefix, layout in (("", False), ("", True), ("talon-l3-soak-artifacts", True)):
            with self.subTest(prefix=prefix, layout=layout):
                base = self.inherited / prefix
                meta = base / "meta" if layout else base
                ci.atomic_write_json(meta / "state.json", {"profiles": {"adhoc": {"last_sha": "abc"}}})
                ci.atomic_write_json(meta / "regression-seeds.json", {"seeds": [seed(9, "smoke")]})
                self.archive(base / "snapshots" if layout else base, "adhoc-smoke")
                plan = self.plan()
                self.assertTrue(plan["unchanged_sha"])
                self.assertTrue(plan["has_inherited_data_state"])
                self.assertEqual(plan["regression_replays"][0]["seed"], "9")
                self.assertTrue((self.state / "work-adhoc-smoke/cache/data").exists())
                shutil.rmtree(self.inherited)
                shutil.rmtree(self.state)

    def test_latest_metadata_wins_and_reset_bypasses_inheritance(self):
        ci.atomic_write_json(self.root / "latest/meta/state.json", {"profile": "adhoc", "last_sha": "newer"})
        ci.atomic_write_json(self.inherited / "state.json", {"profile": "adhoc", "last_sha": "old"})
        self.assertEqual(self.plan()["previous_sha"], "newer")
        os.environ["TALON_RESET_STATE"] = "true"
        self.assertEqual(self.plan()["previous_sha"], "")
        self.invoke()
        self.assertTrue(self.args.reset_state)

    def test_legacy_snapshot_needs_matching_schema_and_geometry(self):
        self.archive(self.inherited, "adhoc")
        self.assertTrue(self.plan()["has_inherited_data_state"])
        self.assertFalse(self.plan(3600)["has_inherited_data_state"])
        self.archive(self.inherited, "adhoc", schema=1)
        self.assertFalse(self.plan()["has_inherited_data_state"])
        self.assertIn("[INFO]", self.stderr.getvalue())
        self.assertEqual(len(self.stdout.getvalue().splitlines()), 3)

    def test_reject_unsafe_members_before_any_extraction(self):
        self.inherited.mkdir()
        for name, kind in (("../escape", tarfile.REGTYPE), ("/absolute", tarfile.REGTYPE),
                           ("link", tarfile.SYMTYPE), ("link", tarfile.LNKTYPE)):
            with tarfile.open(self.inherited / "state-snapshot-adhoc-smoke.tar.gz", "w:gz") as archive:
                archive.addfile(tarfile.TarInfo("first"))
                member = tarfile.TarInfo(name)
                member.type, member.linkname = kind, "../escape"
                archive.addfile(member)
            self.assertEqual(ci.main(["plan"]), 1)
            self.assertFalse((self.state / "escape").exists())
            self.assertFalse((self.state / "work-adhoc-smoke/first").exists())

    def test_lanes_and_atomic_replacement(self):
        os.environ["TALON_EXECUTION_MODE"] = "agent"
        self.assertEqual(self.plan()["state_lane"], "adhoc-smoke")
        self.invoke(size=3)
        self.assertTrue((self.snapshots / "state-snapshot-adhoc-smoke.tar.gz").is_file())
        self.assertEqual(self.index()["lane"], "adhoc-smoke")
        self.assertTrue(self.index()["persistent_state"])
        self.assertFalse(self.plan(3600)["has_inherited_data_state"])
        self.invoke(size=512 << 20)
        self.assertFalse(self.index()["artifact_archived"])
        self.assertTrue(self.index()["skip_reason"])
        self.assertFalse((self.snapshots / "state-snapshot-adhoc-soak.tar.gz").exists())
        self.assertTrue(self.plan()["has_inherited_data_state"])
        self.invoke(size=7)
        self.assertTrue(self.args.resume)
        self.assertEqual((self.generation() / "cache/data").stat().st_size, 7)
        self.assertEqual((self.generation("soak") / "cache/data").stat().st_size, 512 << 20)
        self.assertEqual(set(ci.read_json(self.meta / "state.json")["profiles"]), {"adhoc-smoke", "adhoc-soak"})

    def test_interrupted_publication_keeps_previous_generation_until_commit(self):
        os.environ["TALON_SNAPSHOT_POLICY"] = "pvc"
        legacy = self.state / "healthy-adhoc-smoke"
        write_state(legacy)
        self.assertTrue(self.plan()["has_inherited_data_state"])
        self.invoke(size=3)
        first = self.generation()
        self.assertFalse(legacy.exists())
        self.assertEqual(self.index()["persistent_path"], str(first))
        self.plan()
        work = self.state / "work-adhoc-smoke"
        write_state(work, size=7)
        with mock.patch.object(Path, "replace", side_effect=OSError("interrupted")):
            with self.assertRaisesRegex(OSError, "interrupted"):
                ci.promote(work, legacy)
        self.assertFalse(work.exists())
        self.assertEqual(self.generation(), first)
        self.assertEqual(len(list(self.state.glob("healthy-adhoc-smoke-*"))), 2)
        copytree = shutil.copytree

        def check_before_copy(src, dst, *args, **kwargs):
            self.assertEqual(list(self.state.glob("healthy-adhoc-smoke-*")), [first])
            return copytree(src, dst, *args, **kwargs)

        with mock.patch.object(shutil, "copytree", side_effect=check_before_copy):
            self.assertTrue(self.plan()["has_inherited_data_state"])
        self.assertEqual((work / "cache/data").stat().st_size, 3)
        self.invoke(size=9)
        self.assertNotEqual(first, self.generation())
        self.assertEqual(list(self.state.glob("healthy-adhoc-smoke-*")), [self.generation()])

    def test_validate_pointer_manifest_and_reset_lane(self):
        os.environ["TALON_SNAPSHOT_POLICY"] = "pvc"
        self.plan()
        self.invoke()
        write_state(self.generation(), healthy=False)
        self.assertFalse(self.plan()["has_inherited_data_state"])
        self.assertIn("unhealthy", self.stderr.getvalue())
        pointer = self.state / "healthy-adhoc-smoke.current"
        ci.atomic_write_json(pointer, {"dir": "healthy-adhoc-smoke-x/../../escape"})
        self.assertEqual(ci.main(["plan"]), 1)
        for prefix in ("failed", "work", "healthy"):
            write_state(self.state / f"{prefix}-adhoc-smoke")
        write_state(self.state / "healthy-adhoc-soak", "soak")
        os.environ.update(TALON_RESET_STATE="true", TALON_STATEFUL_RESUME="false")
        self.assertFalse(self.plan()["has_inherited_data_state"])
        self.assertFalse(list(self.state.glob("*-adhoc-smoke*")))
        self.assertTrue((self.state / "healthy-adhoc-soak").is_dir())

    def test_failure_preserves_baseline_and_records_real_seed(self):
        os.environ["TALON_USE_CARGO_PVC"] = "true"
        healthy = self.state / "healthy-adhoc-soak"
        write_state(healthy, "soak")
        self.assertTrue(self.plan(3600)["persistent_state"])
        self.invoke(rc=1, size=512 << 20, healthy=False)
        self.assertEqual(Path(self.args.state_dir), self.state / "work-adhoc-soak")
        self.assertEqual((healthy / "cache/data").stat().st_size, 1)
        self.assertEqual((self.state / "failed-adhoc-soak/cache/data").stat().st_size, 512 << 20)
        failed = self.out / "failed-states"
        self.assertFalse((failed / "failed-state-adhoc-soak.tar.gz").exists())
        self.assertFalse(ci.read_json(failed / "failed-state-adhoc-soak-manifest.json")["health"]["healthy"])
        record, = self.seeds()
        self.assertEqual(record["id"], "native:soak:chaos:42")
        self.assertEqual(record["failure_phase"], "soak")
        self.assertTrue(record["stateless_replayable"])
        self.assertEqual((record["duration_seconds"], record["target_rps"]), (3600, 40))
        self.assertIn("--workload-profile soak", ci.read_json(self.meta / "failure-context.json")["local_repro"])

    def test_unhealthy_manifest_blocks_promotion_even_on_zero_exit(self):
        os.environ["TALON_PERSISTENT_STATE"] = "true"
        self.plan()
        self.invoke(healthy=False, expected=1)
        self.assertFalse(list(self.state.glob("healthy-adhoc-smoke*")))
        self.assertTrue((self.out / "failed-states/failed-state-adhoc-smoke.tar.gz").is_file())
        self.assertEqual(self.seeds(), [])

    def test_policy_overrides(self):
        for policy, local, archive in (("pvc", True, False), ("none", False, False), ("artifact", False, True)):
            with self.subTest(policy=policy):
                os.environ.update(TALON_SNAPSHOT_POLICY=policy, TALON_SNAPSHOT_ARTIFACT_MAX_MIB="0")
                self.plan()
                self.invoke()
                self.assertEqual(self.index()["artifact_archived"], archive)
                self.assertEqual((self.state / "healthy-adhoc-smoke.current").exists(), local)
                self.assertEqual((self.snapshots / "state-snapshot-adhoc-smoke.tar.gz").exists(), archive)
                shutil.rmtree(self.state)
                shutil.rmtree(self.out)

    def test_stateless_run_uses_fault_override_and_preserves_snapshots(self):
        self.archive(self.inherited, "adhoc-smoke")
        os.environ.update(TALON_STATEFUL_RESUME="false", TALON_EFFECTIVE_FAULT_PROFILE="chunked")
        self.plan()
        self.invoke()
        self.assertIsNone(self.args.state_dir)
        self.assertEqual(self.args.fault_profile, "chunked")
        self.assertTrue((self.snapshots / "state-snapshot-adhoc-smoke.tar.gz").exists())
        self.assertEqual(self.index()["skip_reason"], "stateful resume disabled")

    def test_harness_launch_failure_is_setup_only(self):
        self.plan()
        with mock.patch("subprocess.run", side_effect=FileNotFoundError("python3")):
            self.assertEqual(ci.main(["run"]), 1)
        self.assertEqual(self.seeds(), [])
        self.assertEqual(self.index()["skip_reason"], "no state produced")
        self.assertTrue((self.meta / "failure-context.json").is_file())
        self.assertTrue((self.out / "failed-states/failed-state-adhoc-smoke-manifest.json").exists())

    def test_auto_ephemeral_skips_large_and_carries_only_small(self):
        os.environ.update(TALON_EXECUTION_MODE="agent", TALON_PERSISTENT_STATE="false")
        self.archive(self.inherited / "snapshots", "weekly-smoke")
        self.archive(self.inherited / "snapshots", "nightly-soak", "soak", size=65 << 20)
        self.assertFalse(self.plan(3600)["persistent_state"])
        self.invoke(size=512 << 20)
        self.assertEqual([p.name for p in self.snapshots.glob("*.tar.gz")], ["state-snapshot-weekly-smoke.tar.gz"])
        self.assertIn("USE_CARGO_PVC=true", self.stdout.getvalue())
        self.assertIsNone(self.index()["persistent_path"])

    def test_auto_limits_final_compressed_size_for_healthy_and_failed_state(self):
        os.environ["TALON_SNAPSHOT_ARTIFACT_MAX_MIB"] = "1"
        for passed, folder in ((True, "snapshots"), (False, "failed-states")):
            with self.subTest(passed=passed):
                plan = self.plan()
                cap = plan["max_artifact_bytes"]
                work = self.state / "work-adhoc-smoke"
                (work / "data").write_bytes(os.urandom(cap))
                ci.finish_state(ci.Paths(), plan, passed)
                index = self.index()
                self.assertEqual(index["state_bytes"], cap)
                self.assertGreater(index["archive_bytes"], cap)
                self.assertFalse(index["artifact_archived"])
                self.assertIn("compressed archive", index["skip_reason"])
                self.assertFalse(list((self.out / folder).glob("*.tar.gz*")))

    def test_record_only_execution_failures(self):
        for rc, report, log, phase in (
            (1, False, None, "setup"),
            (1, {"failures": ["cluster_config"], "runtime_checks": {}}, "state-recovery.log", "setup"),
            (2, False, "coordinator.log", "setup"),
            (1, False, None, "setup"),  # Stale process logs from the preceding run.
            (1, {"runtime_checks": {}}, "coordinator.log", "runtime"),
            (1, {"runtime_checks": {}}, "worker-phase1.log", "runtime"),
            (1, False, "worker-phase1.log", "crash"),
            (1, {"runtime_checks": {"phase1": {"passed": False}}}, None, "runtime"),
            (1, {"runtime_checks": {"phase2_recovery": {"passed": False}}, "soak": {}}, None, "runtime"),
            (1, {"runtime_checks": {"resume": {"passed": True}}, "state_recovery": {"passed": True}},
             "worker-phase1.log", "runtime"),
            (1, {"warmup": {"passed": False}}, None, "warmup"),
            (1, {"soak": {}, "recovery": {"passed": False}}, None, "recovery"),
        ):
            with self.subTest(rc=rc, report=report, log=log):
                self.corpus()
                self.plan()
                self.invoke(rc=rc, report=report, log=log)
                self.assertEqual(ci.read_json(self.meta / "failure-context.json")["failure_phase"], phase)
                self.assertEqual([s["failure_phase"] for s in self.seeds()], [] if phase == "setup" else [phase])

    def test_inherited_state_failure_keeps_diagnostics_outside_stateless_corpus(self):
        os.environ["TALON_PERSISTENT_STATE"] = "true"
        write_state(self.state / "healthy-adhoc-smoke")
        for report in ({"state_recovery": {"passed": False}},
                       {"runtime_checks": {"resume": {"passed": False}}}):
            self.plan()
            self.invoke(rc=1, report=report, log="worker-resume.log", healthy=False)
            self.assertFalse(self.seeds())
            context = ci.read_json(self.meta / "failure-context.json")
            self.assertEqual(context["failure_phase"], "state_recovery")
            self.assertFalse(context["stateless_replayable"])
            self.assertIn("--resume", context["local_repro"])
            self.assertEqual(ci.read_json(self.out / "report.json"), report)
            self.assertTrue((self.out / "failed-states/failed-state-adhoc-smoke.tar.gz").exists())

    def test_state_dependent_seeds_never_advance_even_with_stale_plan(self):
        blocked = [{**seed(1, "smoke"), "failure_phase": "state_recovery", "consecutive_passes": 2},
                   {**seed(2, "smoke"), "stateless_replayable": False, "consecutive_passes": 2}]
        self.corpus(*blocked)
        plan = self.plan()
        self.assertFalse(plan["regression_replays"])
        self.assertEqual([s["id"] for s in plan["skipped_replays"]], [s["id"] for s in blocked])
        self.corpus(seed(1, "smoke"), seed(2, "smoke"))
        self.plan()
        ci.atomic_write_json(self.meta / "regression-seeds.json", {"seeds": blocked})
        with mock.patch("subprocess.run") as run:
            self.assertEqual(ci.main(["replay"]), 0)
            run.assert_not_called()
        self.assertEqual(self.seeds(), blocked)
        plan = ci.read_json(self.meta / "run-plan.json")
        self.assertFalse(plan["regression_replays"])
        self.assertEqual([s["reason"] for s in plan["skipped_replays"]], ["requires inherited state"] * 2)

    def test_duplicate_and_new_failure_cannot_unblock_state_dependent_seed(self):
        os.environ["TALON_EFFECTIVE_FAULT_PROFILE"] = "mild"
        blocked = {**seed(42, "smoke"), "id": "native:mild:42", "failure_phase": "state_recovery"}
        del blocked["workload_profile"]
        self.corpus(blocked, {**seed(42, "smoke"), "stateless_replayable": True, "failure_phase": "soak"})
        self.assertFalse(self.plan()["regression_replays"])
        self.invoke(rc=1)
        self.assertFalse(self.plan()["regression_replays"])
        record, = self.seeds()
        self.assertFalse(record["stateless_replayable"])

    def test_smoke_skips_soak_and_replays_legacy_seed(self):
        legacy = seed(1, "smoke")
        del legacy["workload_profile"]
        legacy["id"] = "native:mild:1"
        self.corpus(seed(2), legacy)
        plan = self.plan()
        self.assertEqual(plan["skipped_replays"][0]["id"], seed(2)["id"])
        self.invoke("replay")
        self.assertEqual(self.args.workload_profile, "smoke")
        self.assertEqual(self.args.duration_seconds, 60)
        self.assertEqual(self.seeds()[0], seed(2))

    def test_merge_legacy_seed_history_before_plan_replay_and_run(self):
        legacy = {**seed(42, "smoke"), "id": "native:mild:42", "total_failures": 2,
                  "first_failed_at": "2025", "first_failed_sha": "old", "last_failed_at": "2025"}
        del legacy["workload_profile"]
        current = {**seed(42, "smoke"), "status": "resolved", "resolved_at": "2026",
                   "total_failures": 3, "first_failed_at": "2026", "first_failed_sha": "new",
                   "last_failed_at": "2026", "last_failed_sha": "new", "consecutive_passes": 3}
        self.corpus(current, legacy)
        plan = self.plan()
        self.assertEqual([s["id"] for s in plan["regression_replays"]], [current["id"]])
        record, = self.seeds()
        self.assertEqual(record["status"], "open")
        self.assertNotIn("resolved_at", record)
        self.assertEqual(record["total_failures"], 5)
        self.assertEqual((record["first_failed_at"], record["first_failed_sha"]), ("2025", "old"))
        self.assertEqual((record["last_failed_at"], record["last_failed_sha"]), ("2026", "new"))
        plan["regression_replays"].append({**plan["regression_replays"][0], "id": legacy["id"]})
        ci.atomic_write_json(self.meta / "run-plan.json", plan)
        ci.atomic_write_json(self.meta / "regression-seeds.json", {"seeds": [legacy, current]})
        self.invoke("replay")
        record, = self.seeds()
        self.assertEqual((record["total_failures"], record["consecutive_passes"]), (5, 1))
        os.environ["TALON_EFFECTIVE_FAULT_PROFILE"] = "mild"
        ci.atomic_write_json(self.meta / "regression-seeds.json", {"seeds": [legacy, current]})
        self.invoke(rc=1)
        record, = self.seeds()
        self.assertEqual((record["id"], record["total_failures"]), (current["id"], 6))

    def test_leading_zero_seeds_share_one_history(self):
        os.environ["TALON_SEED"] = "0042"
        self.corpus(seed("0042", "smoke"), seed(42, "smoke"))
        plan = self.plan()
        self.assertEqual(plan["seed"], "42")
        replay, = plan["regression_replays"]
        self.assertEqual((replay["id"], replay["seed"]), ("native:smoke:mild:42", "42"))
        record, = self.seeds()
        self.assertEqual(record["total_failures"], 2)

    def test_bad_inherited_records_do_not_block_valid_replay(self):
        valid = seed(1, "smoke")
        invalid = [None, 5, "seed", [], {}, {"mode": "native"},
                   {**valid, "mode": "unknown"}, {**valid, "workload_profile": None},
                   {**valid, "fault_profile": []}, {**valid, "seed": -1}, {**valid, "seed": "oops"}]
        invalid.append({**valid, "seed": True})
        for field in ("total_failures", "consecutive_passes"):
            invalid.extend({**valid, field: value} for value in (True, -1, 1.9, "1"))
        invalid.extend({**valid, "stateless_replayable": value} for value in ("false", 0, None))
        invalid.extend({**valid, "target_rps": rate} for rate in
                       (None, False, "bad", [], float("inf"), "NaN", "0", -3))
        self.corpus(*invalid, valid)
        self.assertEqual(len(self.plan()["regression_replays"]), 1)
        self.assertEqual(self.stderr.getvalue().count("[WARN]"), len(invalid))
        self.assertEqual(self.seeds(), [valid])
        self.invoke("replay")
        self.assertEqual(self.seeds()[0]["consecutive_passes"], 1)

    def test_minimum_soak_duration_and_replay_graduation(self):
        for rps in (1, 23, 40, 10000):
            seconds = ci.min_soak_replay_seconds(rps)
            self.assertEqual(fuzz.workload_profile("soak", seconds, rps), "soak")
            with self.assertRaises(ValueError):
                fuzz.workload_profile("soak", seconds - 1, rps)
        self.corpus(seed(4, rps=35))
        for count in (1, 2, 3):
            self.plan(3600)
            self.invoke("replay")
            self.assertIsNone(self.args.state_dir)
            self.assertEqual(self.args.workload_profile, "soak")
            self.assertEqual(self.args.duration_seconds, ci.min_soak_replay_seconds(35))
            self.assertEqual(self.seeds()[0]["consecutive_passes"], count)
        self.assertEqual(self.seeds()[0]["status"], "resolved")
        self.assertFalse(self.plan(3600)["regression_replays"])

    def test_replay_setup_failure_preserves_history(self):
        history = {"total_failures": 3, "consecutive_passes": 2, "last_failed_at": "2025", "status": "open"}
        record = {**seed(4, "smoke"), **history}
        self.corpus(record)
        self.plan()
        self.invoke("replay", rc=2, report=False, expected=1)
        saved, = self.seeds()
        self.assertEqual({key: saved[key] for key in history}, history)
        summary = ci.read_json(self.out / "regression-replays/summary.json")
        self.assertEqual(summary["failed_ids"], [record["id"]])
        self.assertFalse(summary["results"][0]["passed"])
        self.assertEqual(ci.read_json(self.meta / "failure-context.json")["failure_phase"], "setup")

    def test_replay_requires_matching_fresh_report(self):
        for report in ({"passed": True, "workload_profile": "smoke"},
                       {"passed": False, "workload_profile": "soak"}, False):
            self.corpus({**seed(4), "consecutive_passes": 2})
            self.plan(3600)
            self.invoke("replay", report=report, log="worker-phase1.log", expected=1)
            self.assertEqual(self.seeds()[0]["consecutive_passes"], 0)
            context = ci.read_json(self.meta / "failure-context.json")
            self.assertIn("WORKLOAD_PROFILE=soak", context["jenkins_repro"])
            self.assertIn("--seed 4", context["local_repro"])
            self.assertEqual(context["stage"], "replay")

    def test_replay_time_budgets(self):
        self.corpus(seed(1, rps=1), *(seed(i, rps=20) for i in range(2, 6)))
        plan = self.plan(3600)
        self.assertEqual(len(plan["regression_replays"]), 3)
        self.assertIn("single", plan["skipped_replays"][0]["reason"])
        self.assertIn("total", plan["skipped_replays"][1]["reason"])
        os.environ["TALON_WORKLOAD_PROFILE"] = "soak"
        self.assertFalse(self.plan(300)["regression_replays"])

    def test_replay_count_limit_and_short_smoke(self):
        entries = [seed(i, "smoke") for i in range(6)]
        del entries[0]["id"]
        self.corpus(*entries)
        plan = self.plan(30)
        self.assertEqual(len(plan["regression_replays"]), 5)
        self.assertEqual(plan["regression_replays"][0]["duration_seconds"], 30)
        self.assertEqual(plan["skipped_replays"][0]["reason"], "replay count limit")


if __name__ == "__main__":
    unittest.main()
