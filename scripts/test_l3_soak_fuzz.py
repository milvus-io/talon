#!/usr/bin/env python3
"""Unit tests for scripts/l3_soak_fuzz.py."""

from __future__ import annotations

import http.client
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import os
from pathlib import Path
import ssl
import sys
import tempfile
import threading
import time
import unittest
from unittest import mock
import urllib.error
import urllib.request

sys.path.insert(0, str(Path(__file__).resolve().parent))
import l3_soak_fuzz as l3


class RuntimeVerificationTests(unittest.TestCase):
    def test_native_mode_rejects_tokio_fallback_log(self) -> None:
        log = (
            'INFO origin download and cache commit engine origin_tls=Ktls origin_io="uring"\n'
            "WARN io_uring is unavailable on this host; falling back to the Tokio data plane.\n"
        )
        ok, errors = l3.verify_worker_runtime_logs(log, "native")
        self.assertFalse(ok)
        self.assertTrue(any("fallback to Tokio" in err for err in errors))

    def test_native_mode_accepts_full_uring_and_ktls_logs(self) -> None:
        log = (
            'INFO origin download and cache commit engine \x1b[3morigin_tls\x1b[0m\x1b[2m=\x1b[0mKtls '
            '\x1b[3morigin_io\x1b[0m\x1b[2m=\x1b[0m"uring"\n'
            "INFO worker serving data plane on io_uring rings rings=4\n"
        )
        ok, errors = l3.verify_worker_runtime_logs(log, "native")
        self.assertTrue(ok, errors)
        self.assertEqual(errors, [])

    def test_native_mode_rejects_missing_ktls_confirmation(self) -> None:
        log = (
            'INFO origin download and cache commit engine origin_tls=Rustls origin_io="uring"\n'
            "INFO worker serving data plane on io_uring rings rings=4\n"
        )
        ok, errors = l3.verify_worker_runtime_logs(log, "native")
        self.assertFalse(ok)
        self.assertTrue(any("origin_tls=Ktls" in err for err in errors))

    def test_tokio_mode_requires_tokio_and_rejects_uring(self) -> None:
        good_log = (
            'INFO origin download and cache commit engine origin_tls=Rustls origin_io="tokio"\n'
            "INFO TALON_WORKER_FORCE_TOKIO_DATA_PLANE is set; serving the data plane on the Tokio path\n"
        )
        ok, errors = l3.verify_worker_runtime_logs(good_log, "tokio")
        self.assertTrue(ok, errors)

        bad_log = good_log + "INFO worker serving data plane on io_uring rings\n"
        ok, errors = l3.verify_worker_runtime_logs(bad_log, "tokio")
        self.assertFalse(ok)

    def test_preflight_native_fails_when_ktls_or_uring_unavailable(self) -> None:
        with mock.patch.object(
            l3,
            "probe_io_uring",
            return_value={"available": True, "detail": "ok"},
        ), mock.patch.object(
            l3,
            "probe_ktls",
            return_value={"available": False, "detail": "ENOPROTOOPT"},
        ):
            res = l3.preflight_runtime("native")
            self.assertFalse(res["passed"])
            self.assertTrue(any("kTLS" in f for f in res["failures"]))

            tokio_res = l3.preflight_runtime("tokio")
            self.assertTrue(tokio_res["passed"])

    def test_plaintext_origin_fails_native_mode(self) -> None:
        scheme, errors = l3.resolve_origin_scheme("native", "http")
        self.assertEqual(scheme, "http")
        self.assertTrue(any("https://" in err for err in errors))

        auto_scheme, auto_errors = l3.resolve_origin_scheme("native", "auto")
        self.assertEqual(auto_scheme, "https")
        self.assertEqual(auto_errors, [])

        with tempfile.TemporaryDirectory() as tmp:
            args = l3.parse_args(
                [
                    "--mode",
                    "native",
                    "--origin-scheme",
                    "http",
                    "--output-dir",
                    tmp,
                ]
            )
            with mock.patch.object(
                l3,
                "preflight_runtime",
                return_value={
                    "mode": "native",
                    "io_uring": {"available": True, "detail": "ok"},
                    "ktls": {"available": True, "detail": "ok"},
                    "passed": True,
                    "failures": [],
                },
            ):
                report = l3.run_soak(args)
            self.assertFalse(report["passed"])
            self.assertTrue(any("plaintext http://" in f for f in report["failures"]))

    def test_verify_worker_ktls_transfers_accepts_ktls_and_rejects_plaintext(self) -> None:
        good_log = (
            'DEBUG talon_backend::monoio_client: protocol=(Some(TLSv1_3), Some(TLS13_AES_128_GCM_SHA256)) '
            'origin_tls="ktls" origin TLS record layer selected\n'
            'DEBUG talon_backend::monoio_client: origin_tls="ktls" status=206 body_bytes=65536 '
            'origin HTTP exchange completed\n'
            'DEBUG talon_backend::monoio_client: origin_tls="ktls" status=503 body_bytes=128 '
            'origin HTTP exchange completed\n'
        )
        res = l3.verify_worker_ktls_transfers(good_log, "native")
        self.assertTrue(res["passed"], res["errors"])
        self.assertEqual(res["ktls_handoffs"], 1)
        self.assertEqual(res["protocols"], ["TLSv1_3"])
        self.assertEqual(res["ktls_exchanges"], 2)
        self.assertEqual(res["ktls_success_payload_exchanges"], 1)
        self.assertEqual(res["ktls_success_body_bytes"], 65536)
        self.assertEqual(res["ktls_error_exchanges"], 1)
        self.assertEqual(res["ktls_error_body_bytes"], 128)

        plain_log = (
            'DEBUG talon_backend::monoio_client: origin_tls="plain" status=200 body_bytes=4096 '
            'origin HTTP exchange completed\n'
        )
        bad = l3.verify_worker_ktls_transfers(plain_log, "native")
        self.assertFalse(bad["passed"])
        self.assertTrue(any("plaintext" in err for err in bad["errors"]))
        self.assertTrue(any("handoff" in err for err in bad["errors"]))

        rustls_only_log = (
            'DEBUG talon_backend::monoio_client: origin_tls="rustls" status=200 body_bytes=4096 '
            'origin HTTP exchange completed\n'
        )
        bad_rustls = l3.verify_worker_ktls_transfers(rustls_only_log, "native")
        self.assertFalse(bad_rustls["passed"])
        self.assertTrue(any("rustls" in err for err in bad_rustls["errors"]))

    def test_verify_worker_ktls_transfers_rejects_error_only_bodies(self) -> None:
        error_only_log = (
            'DEBUG talon_backend::monoio_client: protocol=(Some(TLSv1_3), Some(TLS13_AES_128_GCM_SHA256)) '
            'origin_tls="ktls" origin TLS record layer selected\n'
            'DEBUG talon_backend::monoio_client: origin_tls="ktls" status=200 body_bytes=0 '
            'origin HTTP exchange completed\n'
            'DEBUG talon_backend::monoio_client: origin_tls="ktls" status=404 body_bytes=142 '
            'origin HTTP exchange completed\n'
            'DEBUG talon_backend::monoio_client: origin_tls="ktls" status=503 body_bytes=156 '
            'origin HTTP exchange completed\n'
        )
        res = l3.verify_worker_ktls_transfers(error_only_log, "native")
        self.assertFalse(res["passed"])
        self.assertEqual(res["ktls_handoffs"], 1)
        self.assertEqual(res["ktls_exchanges"], 3)
        self.assertEqual(res["ktls_success_payload_exchanges"], 0)
        self.assertEqual(res["ktls_success_body_bytes"], 0)
        self.assertEqual(res["ktls_error_exchanges"], 2)
        self.assertEqual(res["ktls_error_body_bytes"], 298)
        self.assertTrue(any("200/206" in err for err in res["errors"]))

    def test_ephemeral_tls_certs_verify_with_ca_and_fail_without_ca(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            ca_pem, server_pem, server_key = l3.generate_ephemeral_tls_certs(Path(tmp) / "tls")
            known_good, _ = l3.build_object_catalog("tls-bucket")
            state = l3.FaultOriginState({o.key: o for o in known_good}, seed=1)
            server = ThreadingHTTPServer(("127.0.0.1", 0), l3.make_origin_handler(state))
            server.daemon_threads = True
            ctx = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
            ctx.minimum_version = ssl.TLSVersion.TLSv1_2
            ctx.load_cert_chain(certfile=str(server_pem), keyfile=str(server_key))
            server.socket = ctx.wrap_socket(server.socket, server_side=True)
            thread = threading.Thread(target=server.serve_forever, daemon=True)
            thread.start()
            try:
                url = f"https://127.0.0.1:{server.server_port}/tls-bucket/{known_good[0].key}"
                trusted_ctx = ssl.create_default_context(cafile=str(ca_pem))
                with urllib.request.urlopen(url, context=trusted_ctx, timeout=5.0) as resp:
                    self.assertEqual(resp.status, 200)
                    self.assertEqual(len(resp.read()), known_good[0].size)

                default_ctx = ssl.create_default_context()
                with self.assertRaises((urllib.error.URLError, ssl.SSLError)):
                    urllib.request.urlopen(url, context=default_ctx, timeout=5.0)
            finally:
                server.shutdown()
                server.server_close()


class OpenLoopSchedulerTests(unittest.TestCase):
    def test_open_loop_does_not_stall_arrivals_on_slow_requests(self) -> None:
        """Slow responses must overlap in flight rather than collapsing to closed-loop."""
        runner = l3.OpenLoopLoadRunner(
            target_rps=40.0,
            duration_seconds=0.35,
            max_concurrency=16,
            arrival_pattern="fixed",
            seed=7,
        )

        def slow_request(_seq: int, scheduled_at: float) -> l3.RequestOutcome:
            dispatched = time.monotonic()
            time.sleep(0.12)
            done = time.monotonic()
            return l3.RequestOutcome(
                key="obj",
                status="200",
                total_latency_ms=(done - scheduled_at) * 1000.0,
                service_latency_ms=(done - dispatched) * 1000.0,
                integrity_ok=True,
            )

        summary = runner.run(slow_request)
        # In closed-loop, 0.35s / 0.12s would produce <= 3 requests with peak_in_flight == 1.
        self.assertGreaterEqual(summary["scheduled_requests"], 10)
        self.assertGreaterEqual(summary["peak_in_flight"], 3)
        self.assertEqual(summary["integrity_failures"], 0)

    def test_all_503_soak_fails_traffic_gate(self) -> None:
        """A 100%-503 soak with zero integrity errors MUST fail soak acceptance."""
        runner = l3.OpenLoopLoadRunner(
            target_rps=40.0,
            duration_seconds=0.25,
            max_concurrency=8,
            arrival_pattern="fixed",
            seed=11,
        )

        def always_503(seq: int, scheduled_at: float) -> l3.RequestOutcome:
            done = time.monotonic()
            return l3.RequestOutcome(
                key=f"good-small-{seq % 3:02d}.bin",
                status="503",
                total_latency_ms=(done - scheduled_at) * 1000.0,
                service_latency_ms=1.0,
                integrity_ok=True,
                known_good=(seq % 2 == 0),
            )

        summary = runner.run(always_503)
        self.assertEqual(summary["integrity_failures"], 0)
        self.assertEqual(summary["known_good_successes"], 0)
        self.assertGreater(summary["known_good_requests"], 0)

        failures = l3.evaluate_soak_gates(
            soak_summary=summary,
            soak_origin_stats={"http_errors": 10},
            fault_profile="chaos",
            resource_summary={"passed": True, "failures": []},
        )
        self.assertTrue(failures, "all-503 soak must fail traffic gate")
        self.assertTrue(any("known-good soak traffic gate failed" in f for f in failures))

    def test_soak_gates_enforce_none_zero_errors_and_fault_injection(self) -> None:
        clean_summary = {
            "completed_requests": 20,
            "integrity_failures": 0,
            "known_good_requests": 10,
            "known_good_successes": 10,
            "known_good_errors": 0,
            "total_errors": 1,
        }
        none_failures = l3.evaluate_soak_gates(
            soak_summary=clean_summary,
            soak_origin_stats={},
            fault_profile="none",
            resource_summary={"passed": True, "failures": []},
        )
        self.assertTrue(any("no-fault profile" in f for f in none_failures))

        no_faults_summary = {
            "completed_requests": 20,
            "integrity_failures": 0,
            "known_good_requests": 10,
            "known_good_successes": 10,
            "known_good_errors": 0,
            "total_errors": 0,
        }
        chaos_failures = l3.evaluate_soak_gates(
            soak_summary=no_faults_summary,
            soak_origin_stats={"http_errors": 0, "tcp_resets": 0},
            fault_profile="chaos",
            resource_summary={"passed": True, "failures": []},
        )
        self.assertTrue(any("injected zero faults" in f for f in chaos_failures))

        ok_failures = l3.evaluate_soak_gates(
            soak_summary=no_faults_summary,
            soak_origin_stats={"http_errors": 3, "latency_spikes": 2},
            fault_profile="chaos",
            resource_summary={"passed": True, "failures": []},
        )
        self.assertEqual(ok_failures, [])


class FaultOriginTests(unittest.TestCase):
    def setUp(self) -> None:
        self.known_good, self.fault_targets = l3.build_object_catalog("test-bucket")
        objs = {o.key: o for o in self.known_good + self.fault_targets}
        self.state = l3.FaultOriginState(objs, seed=99)
        self.server = ThreadingHTTPServer(("127.0.0.1", 0), l3.make_origin_handler(self.state))
        self.server.daemon_threads = True
        self.port = self.server.server_port
        self.thread = threading.Thread(target=self.server.serve_forever, daemon=True)
        self.thread.start()

    def tearDown(self) -> None:
        self.server.shutdown()
        self.server.server_close()

    def test_clean_get_and_range_match_deterministic_bytes(self) -> None:
        obj = self.known_good[0]
        outcome = l3.execute_gateway_read(self.port, obj, None, 5.0, time.monotonic())
        self.assertEqual(outcome.status, "200")
        self.assertTrue(outcome.integrity_ok)

        ranged = l3.execute_gateway_read(self.port, obj, (1024, 1024), 5.0, time.monotonic())
        self.assertEqual(ranged.status, "206")
        self.assertTrue(ranged.integrity_ok)

    def test_fragmented_chunked_delivers_exact_payload(self) -> None:
        obj = self.known_good[1]
        self.state.set_profile("chunked", enabled=True)
        # Force deterministic fragmented_chunked for known-good reads.
        with mock.patch.object(self.state, "choose_fault", return_value=("fragmented_chunked", 0)):
            conn = http.client.HTTPConnection("127.0.0.1", self.port, timeout=5.0)
            try:
                conn.request("GET", f"/test-bucket/{obj.key}")
                resp = conn.getresponse()
                body = resp.read()
                self.assertEqual(resp.status, 200)
                self.assertEqual(resp.getheader("Transfer-Encoding"), "chunked")
                self.assertEqual(body, l3.deterministic_bytes(obj.key, 0, obj.size))
            finally:
                conn.close()

    def test_truncated_eof_and_tcp_reset_faults_fail_incomplete_read(self) -> None:
        obj = self.fault_targets[0]
        for action in ("truncated_eof", "tcp_reset"):
            with mock.patch.object(self.state, "choose_fault", return_value=(action, 0)):
                conn = http.client.HTTPConnection("127.0.0.1", self.port, timeout=5.0)
                try:
                    conn.request("GET", f"/test-bucket/{obj.key}")
                    with self.assertRaises((http.client.IncompleteRead, OSError, http.client.HTTPException)):
                        resp = conn.getresponse()
                        resp.read()
                finally:
                    conn.close()

    def test_recovery_mode_allows_head_and_rejects_known_good_get(self) -> None:
        obj = self.known_good[0]
        self.state.set_recovery_mode(True)
        conn = http.client.HTTPConnection("127.0.0.1", self.port, timeout=5.0)
        try:
            conn.request("HEAD", f"/test-bucket/{obj.key}")
            head_resp = conn.getresponse()
            head_resp.read()
            self.assertEqual(head_resp.status, 200)
            self.assertEqual(head_resp.getheader("ETag"), obj.etag)

            conn.request("GET", f"/test-bucket/{obj.key}")
            get_resp = conn.getresponse()
            get_resp.read()
            self.assertEqual(get_resp.status, 503)
        finally:
            conn.close()
        stats = self.state.snapshot_stats()
        self.assertEqual(stats["recovery_known_good_origin_heads"], 1)
        self.assertEqual(stats["recovery_known_good_origin_gets"], 1)

    def test_deleted_committed_payload_fails_zero_refetch_recovery(self) -> None:
        """Deleting a cached payload before restart forces an origin GET and MUST fail recovery."""
        origin_port = self.port
        with tempfile.TemporaryDirectory() as cache_tmp:
            cache_dir = Path(cache_tmp)
            # Populate disk cache from healthy origin during warmup.
            for obj in self.known_good:
                conn = http.client.HTTPConnection("127.0.0.1", origin_port, timeout=5.0)
                try:
                    conn.request("GET", f"/test-bucket/{obj.key}")
                    resp = conn.getresponse()
                    data = resp.read()
                    self.assertEqual(resp.status, 200)
                    (cache_dir / obj.key).write_bytes(data)
                finally:
                    conn.close()

            class CacheGatewayHandler(BaseHTTPRequestHandler):
                protocol_version = "HTTP/1.1"

                def log_message(self, *_args: object) -> None:
                    pass

                def do_GET(self) -> None:
                    key = self.path.rsplit("/", 1)[-1]
                    # Always validate metadata via origin HEAD (matches talon-gateway).
                    oc = http.client.HTTPConnection("127.0.0.1", origin_port, timeout=5.0)
                    try:
                        oc.request("HEAD", self.path)
                        hresp = oc.getresponse()
                        hresp.read()
                        if hresp.status != 200:
                            self.send_response(hresp.status)
                            self.send_header("Content-Length", "0")
                            self.end_headers()
                            return
                    finally:
                        oc.close()

                    cached = cache_dir / key
                    if cached.is_file():
                        data = cached.read_bytes()
                        rng = l3.parse_range_header(self.headers.get("Range"), len(data))
                        if rng is not None:
                            start, length = rng
                            body = data[start : start + length]
                            self.send_response(206)
                            self.send_header("Content-Length", str(len(body)))
                            self.end_headers()
                            self.wfile.write(body)
                        else:
                            self.send_response(200)
                            self.send_header("Content-Length", str(len(data)))
                            self.end_headers()
                            self.wfile.write(data)
                        return

                    # Cache miss: attempt origin GET refill (which recovery mode must block).
                    oc = http.client.HTTPConnection("127.0.0.1", origin_port, timeout=5.0)
                    try:
                        oc.request("GET", self.path)
                        gresp = oc.getresponse()
                        body = gresp.read()
                        self.send_response(gresp.status)
                        self.send_header("Content-Length", str(len(body)))
                        self.end_headers()
                        self.wfile.write(body)
                    finally:
                        oc.close()

            gw = ThreadingHTTPServer(("127.0.0.1", 0), CacheGatewayHandler)
            gw.daemon_threads = True
            gw_thread = threading.Thread(target=gw.serve_forever, daemon=True)
            gw_thread.start()
            try:
                self.state.set_recovery_mode(True)
                # Intact cache passes with zero origin GETs.
                ok_rec = l3.verify_known_good_objects(gw.server_port, self.known_good, retries=2)
                self.assertTrue(ok_rec["passed"], ok_rec["failures"])
                self.assertEqual(self.state.snapshot_stats()["recovery_known_good_origin_gets"], 0)

                # Delete one committed payload before recovery check -> MUST FAIL!
                (cache_dir / self.known_good[0].key).unlink()
                bad_rec = l3.verify_known_good_objects(gw.server_port, self.known_good, retries=2)
                self.assertFalse(bad_rec["passed"])
                self.assertGreater(self.state.snapshot_stats()["recovery_known_good_origin_gets"], 0)
            finally:
                gw.shutdown()
                gw.server_close()


class ResourceAndReportTests(unittest.TestCase):
    def test_read_proc_sample_self_reports_rss_and_fds(self) -> None:
        sample = l3.read_proc_sample(os.getpid())
        self.assertTrue(sample["alive"])
        self.assertGreater(sample["vm_rss_kib"], 0)
        self.assertGreater(sample["fd_count"], 0)
        self.assertIn("available", sample["cgroup_v2"])

    def test_write_reports_creates_json_and_markdown(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            out = Path(tmp) / "out"
            report = {
                "mode": "tokio",
                "fault_profile": "chaos",
                "duration_seconds": 5.0,
                "target_rps": 10.0,
                "output_dir": str(out),
                "preflight": {
                    "mode": "tokio",
                    "io_uring": {"available": True, "detail": "ok"},
                    "ktls": {"available": False, "detail": "missing"},
                    "passed": True,
                    "failures": [],
                },
                "passed": True,
                "failures": [],
            }
            l3.write_reports(out, report)
            parsed = json.loads((out / "report.json").read_text(encoding="utf-8"))
            self.assertTrue(parsed["passed"])
            md = (out / "summary.md").read_text(encoding="utf-8")
            self.assertIn("Talon L3 Soak & Fault-Injection Report", md)
            self.assertIn("`PASS`", md)

    def test_resource_monitor_flags_rss_growth_fd_leak_and_oom(self) -> None:
        dummy_proc = mock.MagicMock()
        dummy_proc.pid = os.getpid()
        monitor = l3.ResourceMonitor(dummy_proc, interval_s=0.1)
        monitor._samples = [
            {
                "alive": True,
                "vm_rss_kib": 10_240,
                "threads": 4,
                "fd_count": 32,
                "cgroup_v2": {"available": True, "path": "/cg", "memory_current_bytes": 1024, "oom": 0, "oom_kill": 0},
            },
            {
                "alive": True,
                "vm_rss_kib": 10_240 + (300 * 1024),
                "threads": 8,
                "fd_count": 600,
                "cgroup_v2": {"available": True, "path": "/cg", "memory_current_bytes": 2048, "oom": 1, "oom_kill": 1},
            },
        ]
        summary = monitor.summarize(max_rss_growth_mib=256.0, max_fd_count=512)
        self.assertFalse(summary["passed"])
        self.assertEqual(len(summary["failures"]), 3)


if __name__ == "__main__":
    unittest.main()
