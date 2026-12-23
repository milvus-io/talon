#!/usr/bin/env python3
"""L3 continuous soak and fault-injection harness for Talon.

Drives the real Talon stack (`talon-coordinator`, `talon-worker`, and
`talon-gateway` in S3 cache mode) against a programmable local S3
fault-injection origin with:

  - Explicit runtime mode selection (`--mode native` vs `--mode tokio`) with
    strict fail-if-fallback enforcement in `native` mode (kernel io_uring +
    kTLS preflight probe and worker startup log verification).
  - Open-loop arrival-rate load generation (Poisson or fixed schedule) so
    latency stalls cannot hide queueing (no coordinated omission).
  - Programmable origin faults: latency spikes, HTTP 5xx/429/404 bursts,
    mid-body TCP resets, truncated EOFs, fragmented chunked framing,
    malformed chunked streams, and ETag/version mismatch faults.
  - Periodic `/proc/<pid>` and cgroup v2 resource monitoring (RSS, FDs,
    threads, OOM counters) and post-fault worker restart SHA-256 recovery.
  - Optional cross-run stateful persistence and resume (`--state-dir` /
    `--resume` / `--reset-state`) with checksummed `manifest.json`, pre-soak
    recovery verification, and clean shutdown health gating.
"""

from __future__ import annotations

import argparse
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack
import ctypes
from dataclasses import asdict, dataclass
import errno
import hashlib
import http.client
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import math
import os
from pathlib import Path
import platform
import random
import re
import shutil
import signal
import socket
import ssl
import struct
import subprocess
import sys
import tempfile
import threading
import time
import urllib.error
import urllib.parse
import urllib.request
import uuid
from typing import Any, Callable, Iterable, Literal


# Linux UAPI constants matching crates/talon-backend/src/monoio_client/ktls.rs.
TCP_ULP = 31
SOL_TLS = 282
TLS_TX = 1
TLS_RX = 2
TLS_1_2_VERSION = 0x0303
TLS_CIPHER_AES_GCM_128 = 51
TLS12_AES_GCM_128_CRYPTO_INFO_SIZE = 40

# Linux syscall numbers for io_uring_setup(entries, params).
IO_URING_SETUP_SYSCALL = {
    "x86_64": 425,
    "amd64": 425,
    "aarch64": 425,
    "arm64": 425,
}
IO_URING_PARAMS_SIZE = 120

STATE_MANIFEST_FILENAME = "manifest.json"
STATE_MANIFEST_SCHEMA_VERSION = 2
STATE_MAX_HISTORY = 100
STATE_MAX_DELETED = 256
WORKER_BLOCK_SIZE_BYTES = 65536
SOAK_SECONDS = 1800
CHURN_SLOTS = 32768
CHURN_CYCLE = 24
EVICTION_HIGH_WATERMARK = 0.9
LATENCY_SAMPLE_SIZE = 65536
SHA256_HEX_RE = re.compile(r"^[0-9a-f]{64}$")


def workload_profile(requested: str, duration: float, target_rps: float) -> str:
    if not math.isfinite(duration) or duration <= 0 or not math.isfinite(target_rps) or target_rps <= 0:
        raise ValueError("duration and target RPS must be finite and positive")
    # Count only full, non-deleted, fault-free churn in complete cycles.
    # Budget two turnovers so Poisson jitter and dropped arrivals have room.
    cycle = (churn_step(seq, "soak") for seq in range(CHURN_CYCLE))
    cycle_bytes = sum(step.size for step in cycle if step.known_good and not step.byte_range and not step.delete)
    enough = duration * target_rps // CHURN_CYCLE * cycle_bytes >= 2 * cluster_config("soak")["capacity_bytes"]
    if requested == "auto":
        return "soak" if duration >= SOAK_SECONDS and enough else "smoke"
    if requested == "soak" and not enough:
        raise ValueError("insufficient offered churn for soak capacity pressure, increase duration or target RPS")
    return requested


def cluster_config(profile: str) -> dict[str, int]:
    large = profile == "soak"
    return {
        "block_size": WORKER_BLOCK_SIZE_BYTES,
        "capacity_bytes": (512 if large else 32) << 20,
        "small_object_threshold_bytes": WORKER_BLOCK_SIZE_BYTES,
        "small_object_segment_bytes": (64 if large else 4) << 20,
        "l1_capacity_bytes": (16 if large else 2) << 20,
        "l1_page_size_bytes": WORKER_BLOCK_SIZE_BYTES,
        "l2_page_size_bytes": WORKER_BLOCK_SIZE_BYTES,
        "data_plane_rings": 4,
        "page_fd_cache_capacity": 128,
        "whole_fd_cache_capacity": 64,
    }


class _AbortSoak(Exception):
    """Internal control-flow signal to exit `run_soak` cleanly through `finally`."""


@dataclass(frozen=True)
class FaultProfile:
    """Probabilities and parameters for programmable S3 origin fault injection."""

    name: str
    latency_prob: float = 0.0
    latency_min_ms: int = 40
    latency_max_ms: int = 180
    http_error_prob: float = 0.0
    tcp_reset_prob: float = 0.0
    truncated_eof_prob: float = 0.0
    fragmented_chunked_prob: float = 0.0
    malformed_chunked_prob: float = 0.0
    etag_mismatch_prob: float = 0.0


FAULT_PROFILES: dict[str, FaultProfile] = {
    "none": FaultProfile(name="none"),
    "mild": FaultProfile(
        name="mild",
        latency_prob=0.10,
        latency_min_ms=30,
        latency_max_ms=100,
        http_error_prob=0.05,
        tcp_reset_prob=0.03,
        truncated_eof_prob=0.03,
        fragmented_chunked_prob=0.15,
        malformed_chunked_prob=0.02,
        etag_mismatch_prob=0.02,
    ),
    "chaos": FaultProfile(
        name="chaos",
        latency_prob=0.15,
        latency_min_ms=40,
        latency_max_ms=180,
        http_error_prob=0.15,
        tcp_reset_prob=0.10,
        truncated_eof_prob=0.10,
        fragmented_chunked_prob=0.20,
        malformed_chunked_prob=0.08,
        etag_mismatch_prob=0.07,
    ),
    "truncation": FaultProfile(
        name="truncation",
        tcp_reset_prob=0.35,
        truncated_eof_prob=0.35,
        malformed_chunked_prob=0.15,
    ),
    "chunked": FaultProfile(
        name="chunked",
        fragmented_chunked_prob=0.65,
        malformed_chunked_prob=0.20,
    ),
}


@dataclass(frozen=True)
class ObjectSpec:
    """Deterministic test object served by the local S3 origin."""

    bucket: str
    key: str
    size: int
    etag: str
    sha256: str
    known_good: bool
    version: str = ""

    @classmethod
    def from_manifest(cls, entry: dict[str, Any]) -> ObjectSpec:
        return cls(
            entry["bucket"], entry["key"], entry["size"], entry["etag"], entry["sha256"],
            known_good=True,
        )

    def payload(self, start: int, length: int) -> bytes:
        return deterministic_bytes(self.key, start, length, self.version)


def deterministic_bytes(key: str, start: int, length: int, version: str = "") -> bytes:
    """Generate independently addressable blocks, including unaligned ranges."""
    block = WORKER_BLOCK_SIZE_BYTES
    first, offset = divmod(start, block)
    seed = f"{key}:{version}:"
    return b"".join(
        hashlib.shake_128(f"{seed}{i}".encode()).digest(min(block, start + length - i * block))
        for i in range(first, (start + length + block - 1) // block)
    )[offset:]


def make_object_spec(
    bucket: str, key: str, size: int, known_good: bool, version: str = ""
) -> ObjectSpec:
    digest = hashlib.sha256(deterministic_bytes(key, 0, size, version)).hexdigest()
    return ObjectSpec(bucket, key, size, f'"{digest[:32]}"', digest, known_good, version)


@dataclass(frozen=True)
class ChurnStep:
    seq: int
    probe_index: int | None
    size: int
    known_good: bool
    byte_range: tuple[int, int] | None
    clean_retry: bool
    delete: bool


def churn_step(seq: int, profile: str) -> ChurnStep:
    phase = seq % CHURN_CYCLE
    if phase == 2:
        size = (2 << 20) if profile == "soak" else (256 << 10)
    elif phase in (7, 19):
        size = 192 << 10
    else:
        size = (40 + phase) << 10
    return ChurnStep(
        seq=seq, probe_index=seq // 3 if phase % 3 == 0 else None,
        size=size, known_good=phase % 3 == 2,
        byte_range=((seq * 4096) % (size - 4096), 4096) if phase % 8 == 4 else None,
        clean_retry=phase in (1, 7), delete=phase == CHURN_CYCLE - 1,
    )


def churn_object(bucket: str, generation: int, step: ChurnStep) -> ObjectSpec:
    """Reuse a bounded key space with a new immutable version on every lap."""
    slot = step.seq % CHURN_SLOTS
    return make_object_spec(
        bucket, f"churn-{slot:05d}.bin", step.size, step.known_good, f"{generation}:{step.seq}:{step.size}"
    )


def parse_range_header(value: str | None, size: int) -> tuple[int, int] | None:
    """Parse a single HTTP `bytes=start-end` range into `(start, length)`."""
    if not value:
        return None
    match = re.match(r"bytes=(\d*)-(\d*)$", value.strip())
    if not match:
        return None
    lo, hi = match.group(1), match.group(2)
    if lo == "" and hi == "":
        return None
    if lo == "":
        count = min(int(hi), size)
        return (size - count, count)
    start = int(lo)
    if start >= size:
        return None
    end = size - 1 if hi == "" else min(int(hi), size - 1)
    if end < start:
        return None
    return (start, end - start + 1)


def probe_io_uring() -> dict[str, Any]:
    """Probe Linux `io_uring` availability via sysctl and `io_uring_setup` syscall."""
    result: dict[str, Any] = {
        "available": False,
        "platform": sys.platform,
        "arch": platform.machine(),
        "sysctl_io_uring_disabled": None,
        "detail": "",
    }
    if sys.platform != "linux":
        result["detail"] = f"io_uring requires Linux (found {sys.platform})"
        return result

    sysctl_path = Path("/proc/sys/kernel/io_uring_disabled")
    if sysctl_path.exists():
        try:
            raw = sysctl_path.read_text(encoding="utf-8").strip()
            result["sysctl_io_uring_disabled"] = int(raw)
            if int(raw) >= 2:
                result["detail"] = f"/proc/sys/kernel/io_uring_disabled={raw} (disabled)"
                return result
        except (OSError, ValueError) as exc:
            result["detail"] = f"failed reading {sysctl_path}: {exc}"

    arch = platform.machine().lower()
    syscall_nr = IO_URING_SETUP_SYSCALL.get(arch)
    if syscall_nr is None:
        result["detail"] = f"unsupported architecture for io_uring_setup probe: {arch}"
        return result

    try:
        libc = ctypes.CDLL(None, use_errno=True)
        params = ctypes.create_string_buffer(IO_URING_PARAMS_SIZE)
        fd = libc.syscall(ctypes.c_long(syscall_nr), ctypes.c_uint(2), params)
        if fd >= 0:
            os.close(fd)
            result["available"] = True
            result["detail"] = "io_uring_setup(2) succeeded"
        else:
            err = ctypes.get_errno()
            err_name = errno.errorcode.get(err, str(err))
            result["detail"] = f"io_uring_setup failed with {err_name} ({os.strerror(err)})"
    except OSError as exc:
        result["detail"] = f"io_uring_setup probe raised {exc}"
    return result


def probe_ktls() -> dict[str, Any]:
    """Probe Linux kTLS TX/RX capability using a private loopback socket pair."""
    result: dict[str, Any] = {
        "available": False,
        "platform": sys.platform,
        "sys_module_tls": Path("/sys/module/tls").exists(),
        "detail": "",
    }
    if sys.platform != "linux":
        result["detail"] = f"kTLS requires Linux (found {sys.platform})"
        return result

    listener = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    client = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    peer = None
    try:
        listener.bind(("127.0.0.1", 0))
        listener.listen(1)
        port = listener.getsockname()[1]
        client.settimeout(2.0)
        client.connect(("127.0.0.1", port))
        peer, _ = listener.accept()

        client.setsockopt(socket.IPPROTO_TCP, TCP_ULP, b"tls\x00")
        dummy = bytearray(TLS12_AES_GCM_128_CRYPTO_INFO_SIZE)
        struct.pack_into("=HH", dummy, 0, TLS_1_2_VERSION, TLS_CIPHER_AES_GCM_128)
        client.setsockopt(SOL_TLS, TLS_TX, bytes(dummy))
        client.setsockopt(SOL_TLS, TLS_RX, bytes(dummy))
        result["available"] = True
        result["detail"] = "TCP_ULP=tls and SOL_TLS TX/RX setsockopt succeeded"
    except OSError as exc:
        err_name = errno.errorcode.get(exc.errno, str(exc.errno)) if exc.errno else "OSError"
        result["detail"] = f"kTLS socket probe failed ({err_name}): {exc}"
    finally:
        for sock in (peer, client, listener):
            if sock is not None:
                try:
                    sock.close()
                except OSError:
                    pass
    return result


def preflight_runtime(mode: str) -> dict[str, Any]:
    """Run kernel/runtime preflight checks and enforce fail-if-fallback in native mode."""
    uring = probe_io_uring()
    ktls = probe_ktls()
    summary: dict[str, Any] = {
        "mode": mode,
        "io_uring": uring,
        "ktls": ktls,
        "passed": True,
        "failures": [],
    }
    if mode == "native":
        if not uring["available"]:
            summary["passed"] = False
            summary["failures"].append(f"native mode requires io_uring: {uring['detail']}")
        if not ktls["available"]:
            summary["passed"] = False
            summary["failures"].append(f"native mode requires kTLS: {ktls['detail']}")
    return summary


ANSI_ESCAPE_RE = re.compile(r"\x1b\[[0-9;]*m")


def resolve_origin_scheme(mode: str, requested_scheme: str) -> tuple[str, list[str]]:
    """Resolve and validate the origin URL scheme for the selected runtime mode."""
    if requested_scheme == "auto":
        return ("https" if mode == "native" else "http", [])
    if requested_scheme not in ("http", "https"):
        return (requested_scheme, [f"unsupported origin scheme: {requested_scheme}"])
    if mode == "native" and requested_scheme != "https":
        return (
            requested_scheme,
            [
                "native mode requires an https:// origin for real kTLS verification; "
                "plaintext http:// origin is forbidden"
            ],
        )
    return (requested_scheme, [])


def generate_ephemeral_tls_certs(tls_dir: Path, duration_seconds: float) -> tuple[Path, Path, Path]:
    """Generate an ephemeral self-signed CA and leaf server certificate for 127.0.0.1/localhost."""
    days = str(max(2, math.ceil(duration_seconds / 86400) + 1))
    tls_dir.mkdir(parents=True, exist_ok=True)
    ca_key = tls_dir / "ca.key"
    ca_pem = tls_dir / "ca.pem"
    server_key = tls_dir / "server.key"
    server_csr = tls_dir / "server.csr"
    server_pem = tls_dir / "server.pem"
    ca_cnf = tls_dir / "ca.cnf"
    leaf_ext = tls_dir / "leaf.ext"

    ca_cnf.write_text(
        "\n".join(
            [
                "[req]",
                "distinguished_name = dn",
                "x509_extensions = v3_ca",
                "prompt = no",
                "[dn]",
                "CN = Talon L3 Ephemeral Soak CA",
                "[v3_ca]",
                "basicConstraints = critical, CA:TRUE",
                "keyUsage = critical, keyCertSign, cRLSign",
                "subjectKeyIdentifier = hash",
                "",
            ]
        ),
        encoding="utf-8",
    )
    leaf_ext.write_text(
        "\n".join(
            [
                "basicConstraints = critical, CA:FALSE",
                "keyUsage = critical, digitalSignature, keyEncipherment",
                "extendedKeyUsage = serverAuth",
                "subjectAltName = IP:127.0.0.1, DNS:localhost",
                "",
            ]
        ),
        encoding="utf-8",
    )

    def run_openssl(argv: list[str]) -> None:
        proc = subprocess.run(
            ["openssl", *argv],
            capture_output=True,
            text=True,
            check=False,
        )
        if proc.returncode != 0:
            raise RuntimeError(
                f"openssl {' '.join(argv[:2])} failed (exit {proc.returncode}): "
                f"{proc.stderr.strip() or proc.stdout.strip()}"
            )

    run_openssl(
        [
            "req",
            "-x509",
            "-newkey",
            "rsa:2048",
            "-nodes",
            "-sha256",
            "-days",
            days,
            "-keyout",
            str(ca_key),
            "-out",
            str(ca_pem),
            "-config",
            str(ca_cnf),
        ]
    )
    run_openssl(
        [
            "req",
            "-newkey",
            "rsa:2048",
            "-nodes",
            "-keyout",
            str(server_key),
            "-out",
            str(server_csr),
            "-subj",
            "/CN=localhost",
        ]
    )
    run_openssl(
        [
            "x509",
            "-req",
            "-in",
            str(server_csr),
            "-CA",
            str(ca_pem),
            "-CAkey",
            str(ca_key),
            "-CAcreateserial",
            "-out",
            str(server_pem),
            "-days",
            days,
            "-sha256",
            "-extfile",
            str(leaf_ext),
        ]
    )
    return ca_pem, server_pem, server_key


def verify_worker_ktls_transfers(
    log_text: str | Iterable[str], mode: str, *, warmup_bytes: int = 0, load_end: int | None = None
) -> dict[str, Any]:
    """Verify worker logs prove real kTLS handoff and payload transfers in native mode."""
    lines = log_text.splitlines(keepends=True) if isinstance(log_text, str) else log_text
    selected_re = re.compile(
        r'protocol=\(Some\((TLSv1_[23])\).*?origin_tls="?ktls"?.*?origin TLS record layer selected'
        r'|origin TLS record layer selected.*?protocol=\(Some\((TLSv1_[23])\).*?origin_tls="?ktls"?'
    )
    exchange_re = re.compile(
        r'origin_tls="?(ktls|rustls|plain)"?.*?status=(\d+).*?body_bytes=(\d+).*?origin HTTP exchange completed'
        r'|origin HTTP exchange completed.*?origin_tls="?(ktls|rustls|plain)"?.*?status=(\d+).*?body_bytes=(\d+)'
    )

    protocols: set[str] = set()
    ktls_handoffs = 0
    ktls_exchanges = 0
    ktls_success_payload_exchanges = 0
    ktls_success_body_bytes = 0
    ktls_error_exchanges = 0
    ktls_error_body_bytes = 0
    plain_exchanges = 0
    rustls_exchanges = 0
    offset = 0
    for line in lines:
        during_load = offset >= warmup_bytes and (load_end is None or offset < load_end)
        offset += len(line.encode())
        if "origin TLS record layer selected" not in line and "origin HTTP exchange completed" not in line:
            continue
        plain = ANSI_ESCAPE_RE.sub("", line)
        selected = selected_re.search(plain)
        if selected:
            protocols.add(selected.group(1) or selected.group(2))
            ktls_handoffs += 1
        match = exchange_re.search(plain)
        if not match:
            continue
        layer = match.group(1) or match.group(4)
        status = int(match.group(2) or match.group(5) or 0)
        body_bytes = int(match.group(3) or match.group(6) or 0)
        if layer == "ktls":
            ktls_exchanges += 1
            if status in (200, 206):
                if during_load and body_bytes > 0:
                    ktls_success_payload_exchanges += 1
                    ktls_success_body_bytes += body_bytes
            elif status >= 400:
                ktls_error_exchanges += 1
                ktls_error_body_bytes += body_bytes
        elif layer == "plain":
            plain_exchanges += 1
        elif layer == "rustls":
            rustls_exchanges += 1

    errors: list[str] = []
    if mode == "native":
        if ktls_handoffs == 0:
            errors.append("no worker kTLS record-layer handoff observed in logs")
        if not (protocols & {"TLSv1_2", "TLSv1_3"}):
            errors.append("no TLSv1_2 or TLSv1_3 kTLS protocol negotiation observed in worker logs")
        if ktls_success_payload_exchanges == 0 or ktls_success_body_bytes == 0:
            errors.append(
                "no successful (200/206) worker kTLS payload transfer (body_bytes > 0) observed in logs"
            )
        if plain_exchanges > 0:
            errors.append(
                f"plaintext origin HTTP exchanges ({plain_exchanges}) observed in native kTLS mode"
            )
        if rustls_exchanges > 0:
            errors.append(
                f"userspace rustls origin exchanges ({rustls_exchanges}) observed in native kTLS mode"
            )

    return {
        "ktls_handoffs": ktls_handoffs,
        "protocols": sorted(protocols),
        "ktls_exchanges": ktls_exchanges,
        "ktls_success_payload_exchanges": ktls_success_payload_exchanges,
        "ktls_success_body_bytes": ktls_success_body_bytes,
        "ktls_error_exchanges": ktls_error_exchanges,
        "ktls_error_body_bytes": ktls_error_body_bytes,
        "plain_exchanges": plain_exchanges,
        "rustls_exchanges": rustls_exchanges,
        "passed": len(errors) == 0,
        "errors": errors,
    }


def verify_worker_runtime_logs(log_text: str, mode: str) -> tuple[bool, list[str]]:
    """Verify worker startup logs match the requested mode with zero silent fallback."""
    plain = ANSI_ESCAPE_RE.sub("", log_text)
    errors: list[str] = []
    if mode == "native":
        if "falling back to the Tokio" in plain:
            errors.append("worker logged fallback to Tokio data plane in native mode")
        if "worker serving data plane on io_uring rings" not in plain:
            errors.append("worker log missing 'worker serving data plane on io_uring rings'")
        if not re.search(r'origin_io="?uring"?', plain):
            errors.append("worker log missing origin_io=uring confirmation")
        if not re.search(r'origin_tls="?Ktls"?', plain):
            errors.append("worker log missing origin_tls=Ktls confirmation")
    elif mode == "tokio":
        if "worker serving data plane on io_uring rings" in plain:
            errors.append("worker unexpectedly started io_uring data plane in tokio mode")
        if "serving the data plane on the Tokio path" not in plain:
            errors.append("worker log missing 'serving the data plane on the Tokio path'")
        if not re.search(r'origin_io="?tokio"?', plain):
            errors.append("worker log missing origin_io=tokio confirmation")
    else:
        errors.append(f"unsupported runtime mode: {mode}")
    return (len(errors) == 0, errors)


OriginMode = Literal["normal", "recovery"]


class FaultOriginState:
    """Thread-safe shared state for the programmable S3 fault-injection origin."""

    def __init__(self, objects: dict[str, ObjectSpec], seed: int = 1337) -> None:
        self.objects = dict(objects)
        self._lock = threading.Lock()
        self._rng = random.Random(seed)
        self._profile = FAULT_PROFILES["none"]
        self._fault_enabled = False
        self._mode: OriginMode = "normal"
        self._destructive_faults: set[ObjectSpec] = set()
        self._clean_retries: set[ObjectSpec] = set()
        self.stats: dict[str, int] = {
            "head_requests": 0,
            "get_requests": 0,
            "delete_requests": 0,
            "clean_responses": 0,
            "latency_spikes": 0,
            "http_errors": 0,
            "tcp_resets": 0,
            "truncated_eofs": 0,
            "fragmented_chunked": 0,
            "malformed_chunked": 0,
            "etag_mismatches": 0,
            "clean_retries_verified": 0,
            "recovery_known_good_origin_heads": 0,
            "recovery_known_good_origin_gets": 0,
        }

    def get_object(self, key: str) -> ObjectSpec | None:
        with self._lock:
            return self.objects.get(key)

    def add_object(self, obj: ObjectSpec) -> None:
        with self._lock:
            old = self.objects.get(obj.key)
            if old is not None:
                self._destructive_faults.discard(old)
                self._clean_retries.discard(old)
            self.objects[obj.key] = obj

    def start_clean_retry(self, obj: ObjectSpec) -> bool:
        with self._lock:
            if obj not in self._destructive_faults:
                return False
            self._clean_retries.add(obj)
            return True

    def delete_object(self, key: str) -> ObjectSpec | None:
        with self._lock:
            return self.objects.pop(key, None)

    def set_profile(self, profile_name: str, enabled: bool) -> None:
        if profile_name not in FAULT_PROFILES:
            raise ValueError(f"unknown fault profile: {profile_name}")
        with self._lock:
            self._profile = FAULT_PROFILES[profile_name]
            self._fault_enabled = enabled and profile_name != "none"

    def set_mode(self, mode: OriginMode) -> None:
        with self._lock:
            self._mode = mode

    def is_recovery_mode(self) -> bool:
        with self._lock:
            return self._mode == "recovery"

    def inc(self, key: str) -> None:
        with self._lock:
            self.stats[key] = self.stats.get(key, 0) + 1

    def snapshot_stats(self) -> dict[str, int]:
        with self._lock:
            return dict(self.stats)

    def choose_fault(self, is_head: bool, obj: ObjectSpec) -> tuple[str, int]:
        """Select a fault action for a request against `obj`.

        Known-good objects may experience latency spikes or clean fragmented
        chunked delivery during soak, while destructive transport/protocol
        faults target fault-designated objects (and occasional error bursts).
        Returns `(action, delay_ms)`.
        """
        with self._lock:
            if self._mode != "normal" or not self._fault_enabled or obj in self._clean_retries:
                return ("clean", 0)
            profile = self._profile
            roll = self._rng.random()
            delay_ms = 0
            if profile.latency_prob > 0 and self._rng.random() < profile.latency_prob:
                delay_ms = self._rng.randint(profile.latency_min_ms, profile.latency_max_ms)

            if is_head:
                if not obj.known_good and roll < profile.http_error_prob:
                    return ("http_error", delay_ms)
                return ("clean", delay_ms)

            if obj.known_good:
                # Never corrupt the payload of a known-good object; exercise
                # framing and transient HTTP errors instead.
                if roll < profile.fragmented_chunked_prob:
                    return ("fragmented_chunked", delay_ms)
                return ("clean", delay_ms)

            cursor = 0.0
            for action, prob in (
                ("http_error", profile.http_error_prob),
                ("tcp_reset", profile.tcp_reset_prob),
                ("truncated_eof", profile.truncated_eof_prob),
                ("malformed_chunked", profile.malformed_chunked_prob),
                ("etag_mismatch", profile.etag_mismatch_prob),
                ("fragmented_chunked", profile.fragmented_chunked_prob),
            ):
                cursor += prob
                if roll < cursor:
                    if action != "fragmented_chunked":
                        self._destructive_faults.add(obj)
                    return (action, delay_ms)
            return ("clean", delay_ms)

    def pick_http_error_code(self) -> int:
        with self._lock:
            return self._rng.choice([500, 503, 429, 404])


def make_origin_handler(state: FaultOriginState) -> type[BaseHTTPRequestHandler]:
    """Create a request handler bound to `state`."""

    class FaultS3Handler(BaseHTTPRequestHandler):
        protocol_version = "HTTP/1.1"

        def log_message(self, *_args: Any) -> None:
            pass

        def _parse_key(self) -> tuple[str, str]:
            parsed = urllib.parse.urlparse(self.path)
            parts = parsed.path.lstrip("/").split("/", 1)
            bucket = parts[0] if parts else ""
            key = urllib.parse.unquote(parts[1]) if len(parts) > 1 else ""
            return bucket, key

        def _send_s3_error(self, code: int, error_code: str, message: str) -> None:
            body = (
                '<?xml version="1.0" encoding="UTF-8"?>'
                f"<Error><Code>{error_code}</Code><Message>{message}</Message></Error>"
            ).encode("utf-8")
            self.send_response(code)
            self.send_header("Content-Type", "application/xml")
            self.send_header("Content-Length", str(len(body)))
            self.send_header("Connection", "close")
            self.end_headers()
            self.close_connection = True
            if self.command != "HEAD":
                try:
                    self.wfile.write(body)
                    self.wfile.flush()
                except OSError:
                    pass

        def _common_headers(self, etag: str) -> None:
            self.send_header("ETag", etag)
            self.send_header("Last-Modified", "Mon, 01 Jan 2035 00:00:00 GMT")
            self.send_header("Accept-Ranges", "bytes")

        def _abort_with_rst(self) -> None:
            self.close_connection = True
            try:
                self.connection.setsockopt(
                    socket.SOL_SOCKET,
                    socket.SO_LINGER,
                    struct.pack("ii", 1, 0),
                )
            except OSError:
                pass
            try:
                self.connection.close()
            except OSError:
                pass

        def _send_fragmented_chunked(
            self, status: int, start: int, length: int, obj: ObjectSpec, malformed: bool
        ) -> None:
            chunk_sizes = [1, 3, 7, 13, 64, 513, 4096]
            self.send_response(status)
            self.send_header("Transfer-Encoding", "chunked")
            if status == 206:
                self.send_header(
                    "Content-Range", f"bytes {start}-{start + length - 1}/{obj.size}"
                )
            self._common_headers(obj.etag)
            self.send_header("Connection", "close")
            self.end_headers()
            self.close_connection = True

            data = obj.payload(start, length)
            offset = 0
            idx = 0
            cut = max(1, len(data) // 3) if malformed else len(data)
            try:
                while offset < cut:
                    step = chunk_sizes[idx % len(chunk_sizes)]
                    idx += 1
                    piece = data[offset : min(offset + step, cut)]
                    self.wfile.write(f"{len(piece):x}\r\n".encode("ascii"))
                    self.wfile.write(piece)
                    self.wfile.write(b"\r\n")
                    self.wfile.flush()
                    offset += len(piece)
                if malformed:
                    # Emit an invalid chunk-size header and terminate abruptly.
                    self.wfile.write(b"ZZZZ\r\ncorrupt-chunk\r\n")
                    self.wfile.flush()
                else:
                    self.wfile.write(b"0\r\n\r\n")
                    self.wfile.flush()
            except OSError:
                pass

        def do_HEAD(self) -> None:
            state.inc("head_requests")
            _bucket, key = self._parse_key()
            obj = state.get_object(key)
            if obj is None:
                self._send_s3_error(404, "NoSuchKey", "Object not found")
                return
            if state.is_recovery_mode() and obj.known_good:
                state.inc("recovery_known_good_origin_heads")
                state.inc("clean_responses")
                self.send_response(200)
                self.send_header("Content-Length", str(obj.size))
                self._common_headers(obj.etag)
                self.end_headers()
                return
            action, delay_ms = state.choose_fault(is_head=True, obj=obj)
            if delay_ms > 0:
                state.inc("latency_spikes")
                time.sleep(delay_ms / 1000.0)
            if action == "http_error":
                state.inc("http_errors")
                code = state.pick_http_error_code()
                self._send_s3_error(code, f"Injected{code}", "Injected HEAD fault")
                return
            state.inc("clean_responses")
            self.send_response(200)
            self.send_header("Content-Length", str(obj.size))
            self._common_headers(obj.etag)
            self.end_headers()

        def do_DELETE(self) -> None:
            state.inc("delete_requests")
            _bucket, key = self._parse_key()
            state.delete_object(key)
            state.inc("clean_responses")
            self.send_response(204)
            self.send_header("Content-Length", "0")
            self.end_headers()

        def do_GET(self) -> None:
            state.inc("get_requests")
            _bucket, key = self._parse_key()
            obj = state.get_object(key)
            if obj is None:
                self._send_s3_error(404, "NoSuchKey", "Object not found")
                return

            if state.is_recovery_mode() and obj.known_good:
                state.inc("recovery_known_good_origin_gets")
                self._send_s3_error(
                    503,
                    "OriginGetBlockedInRecovery",
                    "Origin GET for known-good object is forbidden during zero-refetch recovery",
                )
                return

            if_match = self.headers.get("If-Match")
            if if_match and if_match != "*" and if_match.strip('"') != obj.etag.strip('"'):
                self._send_s3_error(412, "PreconditionFailed", "ETag mismatch")
                return

            action, delay_ms = state.choose_fault(is_head=False, obj=obj)
            if obj.version:
                kind = "small" if obj.size < WORKER_BLOCK_SIZE_BYTES else "paged"
                state.inc(f"{kind}_churn_gets")
                if not obj.known_good:
                    state.inc("fault_target_gets")
                    if action != "clean":
                        state.inc("fault_target_get_faults")
            if delay_ms > 0:
                state.inc("latency_spikes")
                time.sleep(delay_ms / 1000.0)

            rng = parse_range_header(self.headers.get("Range"), obj.size)
            if rng is None:
                start, length, status = 0, obj.size, 200
            else:
                start, length = rng
                status = 206

            if action == "http_error":
                state.inc("http_errors")
                code = state.pick_http_error_code()
                self._send_s3_error(code, f"Injected{code}", "Injected GET fault")
                return

            if action == "etag_mismatch":
                state.inc("etag_mismatches")
                self._send_s3_error(412, "PreconditionFailed", "Injected ETag mismatch")
                return

            if action == "fragmented_chunked":
                state.inc("fragmented_chunked")
                self._send_fragmented_chunked(status, start, length, obj, malformed=False)
                return

            if action == "malformed_chunked":
                state.inc("malformed_chunked")
                self._send_fragmented_chunked(status, start, length, obj, malformed=True)
                return

            if action in ("tcp_reset", "truncated_eof"):
                state.inc("tcp_resets" if action == "tcp_reset" else "truncated_eofs")
                self.send_response(status)
                self.send_header("Content-Length", str(length))
                if status == 206:
                    self.send_header(
                        "Content-Range", f"bytes {start}-{start + length - 1}/{obj.size}"
                    )
                self._common_headers(obj.etag)
                self.send_header("Connection", "close")
                self.end_headers()
                self.close_connection = True
                partial_len = max(1, min(length - 1, length // 3)) if length > 1 else 0
                try:
                    if partial_len > 0:
                        self.wfile.write(obj.payload(start, partial_len))
                        self.wfile.flush()
                except OSError:
                    pass
                if action == "tcp_reset":
                    self._abort_with_rst()
                return

            state.inc("clean_responses")
            body = obj.payload(start, length)
            self.send_response(status)
            self.send_header("Content-Length", str(len(body)))
            if status == 206:
                self.send_header(
                    "Content-Range", f"bytes {start}-{start + length - 1}/{obj.size}"
                )
            self._common_headers(obj.etag)
            self.end_headers()
            try:
                self.wfile.write(body)
                self.wfile.flush()
            except OSError:
                pass

    return FaultS3Handler


def read_proc_sample(pid: int) -> dict[str, Any]:
    """Read `/proc/<pid>/status`, `/proc/<pid>/fd`, and cgroup v2 memory counters."""
    sample: dict[str, Any] = {
        "timestamp": time.time(),
        "pid": pid,
        "alive": False,
        "vm_rss_kib": None,
        "threads": None,
        "fd_count": None,
        "cgroup_v2": {"available": False, "reason": "not checked"},
    }
    proc_dir = Path(f"/proc/{pid}")
    if not proc_dir.exists():
        return sample
    try:
        status_text = (proc_dir / "status").read_text(encoding="utf-8", errors="replace")
        sample["alive"] = True
        rss_match = re.search(r"^VmRSS:\s+(\d+)\s+kB$", status_text, re.MULTILINE)
        threads_match = re.search(r"^Threads:\s+(\d+)$", status_text, re.MULTILINE)
        if rss_match:
            sample["vm_rss_kib"] = int(rss_match.group(1))
        if threads_match:
            sample["threads"] = int(threads_match.group(1))
        sample["fd_count"] = len(os.listdir(proc_dir / "fd"))
    except OSError:
        return sample

    sample["cgroup_v2"] = read_cgroup_v2_memory(pid)
    return sample


def read_cgroup_v2_memory(pid: int) -> dict[str, Any]:
    """Inspect cgroup v2 `memory.current` and `memory.events` with graceful fallback."""
    cgroup_file = Path(f"/proc/{pid}/cgroup")
    if not cgroup_file.exists():
        return {"available": False, "reason": "missing /proc/<pid>/cgroup"}
    try:
        lines = cgroup_file.read_text(encoding="utf-8", errors="replace").splitlines()
    except OSError as exc:
        return {"available": False, "reason": f"cannot read cgroup: {exc}"}

    unified_rel = None
    for line in lines:
        parts = line.split(":", 2)
        if len(parts) == 3 and parts[0] == "0" and parts[1] == "":
            unified_rel = parts[2]
            break
    if unified_rel is None:
        return {"available": False, "reason": "process is not on cgroup v2 unified hierarchy"}

    cg_dir = Path("/sys/fs/cgroup") / unified_rel.lstrip("/")
    current_path = cg_dir / "memory.current"
    events_path = cg_dir / "memory.events"
    if not current_path.exists():
        return {"available": False, "reason": f"{current_path} unavailable"}

    info: dict[str, Any] = {
        "available": True,
        "path": str(cg_dir),
        "memory_current_bytes": None,
        "oom": None,
        "oom_kill": None,
    }
    try:
        info["memory_current_bytes"] = int(current_path.read_text(encoding="utf-8").strip())
    except (OSError, ValueError):
        pass
    if events_path.exists():
        try:
            for line in events_path.read_text(encoding="utf-8").splitlines():
                key, _, val = line.partition(" ")
                if key in ("oom", "oom_kill"):
                    info[key] = int(val.strip())
        except (OSError, ValueError):
            pass
    return info


def worker_counters(port: int) -> dict[str, int]:
    names = {
        "talon_worker_evictions_total": "evictions",
        'talon_worker_page_gc_reclaimed_total{reason="capacity"}': "capacity_pages",
        "talon_worker_l1_evictions_total": "l1_evictions",
    }
    counters = {}
    with urllib.request.urlopen(f"http://127.0.0.1:{port}/metrics", timeout=5) as response:
        for line in response:
            fields = line.decode().split()
            if len(fields) >= 2 and fields[0] in names:
                counters[names[fields[0]]] = int(float(fields[1]))
    return counters


def lifecycle_failures(
    profile: str, offered: float, stats: dict[str, int], lifecycle: dict[str, int]
) -> list[str]:
    # Even truncation has one clean admission per three arrivals. Budget
    # several cache turnovers before requiring pressure and reclamation.
    if profile == "smoke" and offered < 2000:
        return []
    required = ["small_churn_gets", "paged_churn_gets", "delete_requests"]
    failures = [f"zero soak {name}" for name in required if not stats.get(name)]
    for name in ("capacity_pages", "l1_evictions"):
        if not lifecycle.get(name):
            failures.append(f"missing worker lifecycle evidence: {name}")
    if stats.get("fault_target_gets", 0) < offered / 100:
        failures.append("fewer than one fault-target origin GET per 100 offered arrivals")
    if profile == "soak" and not lifecycle.get("multi_mib_reads"):
        failures.append("no verified multi-MiB reads during soak")
    return failures


class ResourceMonitor:
    """Background sampler tracking worker `/proc` and cgroup v2 metrics."""

    def __init__(self, proc: subprocess.Popen[Any], interval_s: float = 0.5) -> None:
        self._proc = proc
        self._interval_s = interval_s
        self._stop = threading.Event()
        self._sample_count = 0
        self._first: dict[str, int] = {}
        self._peak: dict[str, int] = {}
        self._cg: dict[str, Any] = {"available": False, "reason": "no samples"}
        self._unexpected_exit_code: int | None = None
        self._thread = threading.Thread(target=self._run, daemon=True)

    def start(self) -> None:
        self._record(read_proc_sample(self._proc.pid))
        self._thread.start()

    def stop(self) -> None:
        self._stop.set()
        self._thread.join()
        self._unexpected_exit_code = self._proc.poll()
        self._record(read_proc_sample(self._proc.pid))

    def _run(self) -> None:
        while not self._stop.wait(self._interval_s):
            rc = self._proc.poll()
            if rc is not None:
                self._unexpected_exit_code = rc
                break
            self._record(read_proc_sample(self._proc.pid))

    def _record(self, sample: dict[str, Any]) -> None:
        self._sample_count += 1
        cg = sample["cgroup_v2"]
        if cg["available"] or not self._cg["available"]:
            self._cg = cg
        for key in ("vm_rss_kib", "fd_count", "threads", "oom", "oom_kill", "memory_current_bytes"):
            value = sample.get(key, cg.get(key))
            if value is not None:
                self._first.setdefault(key, value)
                self._peak[key] = max(self._peak.get(key, 0), value)

    def summarize(self, max_rss_growth_mib: float, max_fd_count: int) -> dict[str, Any]:
        baseline_rss_kib = self._first.get("vm_rss_kib", 0)
        peak_rss_kib = self._peak.get("vm_rss_kib", 0)
        rss_growth_mib = (peak_rss_kib - baseline_rss_kib) / 1024.0
        peak_fd = self._peak.get("fd_count", 0)
        peak_threads = self._peak.get("threads", 0)
        oom_delta = self._peak.get("oom", 0) - self._first.get("oom", 0)
        oom_kill_delta = self._peak.get("oom_kill", 0) - self._first.get("oom_kill", 0)
        cg_status = self._cg
        if cg_status["available"]:
            cg_status = {
                "available": True,
                "path": self._cg.get("path"),
                "peak_memory_bytes": self._peak.get("memory_current_bytes"),
                "oom_delta": oom_delta,
                "oom_kill_delta": oom_kill_delta,
            }

        failures: list[str] = []
        if self._unexpected_exit_code is not None:
            failures.append(f"worker exited unexpectedly with code {self._unexpected_exit_code}")
        if rss_growth_mib > max_rss_growth_mib:
            failures.append(
                f"worker RSS grew by {rss_growth_mib:.2f} MiB (limit {max_rss_growth_mib:.2f} MiB)"
            )
        if peak_fd > max_fd_count:
            failures.append(f"worker FD count peaked at {peak_fd} (limit {max_fd_count})")
        if oom_delta > 0 or oom_kill_delta > 0:
            failures.append(
                f"cgroup v2 OOM events observed: oom_delta={oom_delta} oom_kill_delta={oom_kill_delta}"
            )

        return {
            "sample_count": self._sample_count,
            "baseline_rss_kib": baseline_rss_kib,
            "peak_rss_kib": peak_rss_kib,
            "rss_growth_mib": round(rss_growth_mib, 3),
            "peak_fd_count": peak_fd,
            "peak_threads": peak_threads,
            "unexpected_exit_code": self._unexpected_exit_code,
            "cgroup_v2": cg_status,
            "passed": len(failures) == 0,
            "failures": failures,
        }


def percentile(sorted_values: list[float], pct: float) -> float:
    """Compute linear-interpolated percentile from a sorted list."""
    if not sorted_values:
        return 0.0
    if len(sorted_values) == 1:
        return sorted_values[0]
    rank = (pct / 100.0) * (len(sorted_values) - 1)
    lo = int(math.floor(rank))
    hi = min(len(sorted_values) - 1, lo + 1)
    frac = rank - lo
    return sorted_values[lo] + (sorted_values[hi] - sorted_values[lo]) * frac


@dataclass
class RequestOutcome:
    """Single HTTP request result recorded by the open-loop generator."""

    key: str
    status: str
    total_latency_ms: float
    service_latency_ms: float
    integrity_ok: bool
    integrity_error: str | None = None
    known_good: bool = True
    verified_bytes: int = 0


def execute_gateway_read(
    port: int,
    obj: ObjectSpec,
    byte_range: tuple[int, int] | None,
    timeout_s: float,
    scheduled_at: float,
) -> RequestOutcome:
    """Issue one S3 GET through `talon-gateway` and verify exact byte integrity."""
    dispatched_at = time.monotonic()
    headers: dict[str, str] = {}
    if byte_range is not None:
        start, length = byte_range
        headers["Range"] = f"bytes={start}-{start + length - 1}"
        expected_len = length
        expected_status = 206
    else:
        start, expected_len = 0, obj.size
        expected_status = 200

    conn = http.client.HTTPConnection("127.0.0.1", port, timeout=timeout_s)
    try:
        conn.request("GET", f"/{obj.bucket}/{obj.key}", headers=headers)
        resp = conn.getresponse()
        body = resp.read()
        finished_at = time.monotonic()
        status_label = str(resp.status)

        integrity_ok = True
        integrity_error = None
        if resp.status in (200, 206):
            if resp.status != expected_status:
                integrity_ok = False
                integrity_error = (
                    f"{obj.key}: expected HTTP {expected_status}, got {resp.status}"
                )
            elif len(body) != expected_len:
                integrity_ok = False
                integrity_error = (
                    f"{obj.key}: expected {expected_len} bytes, got {len(body)}"
                )
            else:
                if byte_range is None:
                    actual_sha = hashlib.sha256(body).hexdigest()
                    if actual_sha != obj.sha256:
                        integrity_ok = False
                        integrity_error = (
                            f"{obj.key}: SHA-256 mismatch on HTTP {resp.status} "
                            f"(expected {obj.sha256[:16]}..., got {actual_sha[:16]}...)"
                        )
                else:
                    expected_bytes = obj.payload(start, expected_len)
                    if hashlib.sha256(body).digest() != hashlib.sha256(expected_bytes).digest():
                        integrity_ok = False
                        integrity_error = f"{obj.key}: SHA-256 mismatch on HTTP {resp.status}"
        return RequestOutcome(
            key=obj.key,
            status=status_label,
            total_latency_ms=(finished_at - scheduled_at) * 1000.0,
            service_latency_ms=(finished_at - dispatched_at) * 1000.0,
            integrity_ok=integrity_ok,
            integrity_error=integrity_error,
            known_good=obj.known_good,
            verified_bytes=len(body) if resp.status in (200, 206) and integrity_ok else 0,
        )
    except (TimeoutError, socket.timeout):
        finished_at = time.monotonic()
        return RequestOutcome(
            key=obj.key,
            status="timeout",
            total_latency_ms=(finished_at - scheduled_at) * 1000.0,
            service_latency_ms=(finished_at - dispatched_at) * 1000.0,
            integrity_ok=True,
            known_good=obj.known_good,
        )
    except (OSError, http.client.HTTPException) as exc:
        finished_at = time.monotonic()
        return RequestOutcome(
            key=obj.key,
            status=f"transport_error:{type(exc).__name__}",
            total_latency_ms=(finished_at - scheduled_at) * 1000.0,
            service_latency_ms=(finished_at - dispatched_at) * 1000.0,
            integrity_ok=True,
            known_good=obj.known_good,
        )
    finally:
        conn.close()


def transient_error(status: str) -> bool:
    return status in ("timeout", "503") or status.startswith("transport_error:")


def read_churn(
    state: FaultOriginState, port: int, obj: ObjectSpec, step: ChurnStep, timeout: float, scheduled_at: float
) -> RequestOutcome:
    state.add_object(obj)
    outcome = execute_gateway_read(port, obj, step.byte_range, timeout, scheduled_at)
    # Sample a small and a paged fault target while the version's slot is locked.
    if step.clean_retry and state.start_clean_retry(obj):
        for _ in range(3):
            retry = execute_gateway_read(port, obj, None, timeout, time.monotonic())
            if not retry.integrity_ok or not transient_error(retry.status):
                break
        if retry.status != "200" or not retry.integrity_ok:
            raise RuntimeError(f"clean retry failed for {obj.key} version {obj.version}: "
                               f"{retry.integrity_error or retry.status}")
        state.inc("clean_retries_verified")
    if step.delete:
        for _ in range(3):
            ok, detail = execute_gateway_delete(port, obj.bucket, obj.key, timeout)
            if ok or not transient_error(detail):
                break
        if not ok or state.get_object(obj.key) is not None:
            raise RuntimeError(f"churn DELETE failed for {obj.key}: {detail}")
        absent, detail = verify_deleted_object_absent(port, obj.bucket, obj.key, timeout)
        if not absent:
            raise RuntimeError(detail)
    return outcome


class OpenLoopLoadRunner:
    """Independent arrival-rate load generator (no coordinated omission)."""

    def __init__(
        self,
        target_rps: float,
        duration_seconds: float,
        max_concurrency: int = 32,
        arrival_pattern: str = "poisson",
        seed: int = 42,
    ) -> None:
        if target_rps <= 0:
            raise ValueError("target_rps must be > 0")
        if duration_seconds <= 0:
            raise ValueError("duration_seconds must be > 0")
        if max_concurrency <= 0:
            raise ValueError("max_concurrency must be > 0")
        if arrival_pattern not in ("poisson", "fixed"):
            raise ValueError(f"unsupported arrival_pattern: {arrival_pattern}")
        self.target_rps = target_rps
        self.duration_seconds = duration_seconds
        self.max_concurrency = max_concurrency
        self.arrival_pattern = arrival_pattern
        self._rng = random.Random(seed)

    def _next_interarrival(self) -> float:
        if self.arrival_pattern == "fixed":
            return 1.0 / self.target_rps
        return self._rng.expovariate(self.target_rps)

    def run(self, request_fn: Any) -> dict[str, Any]:
        """Schedule arrivals on a monotonic clock independently of completions."""
        lock = threading.Lock()
        in_flight = 0
        peak_in_flight = 0
        scheduled = 0
        dispatched = 0
        dropped_backpressure = 0
        completed = integrity_failures = multi_mib_reads = 0
        status_counts: dict[str, int] = {}
        integrity_errors: list[str] = []
        requests = {True: 0, False: 0}
        successes = {True: 0, False: 0}
        latencies: list[tuple[float, float]] = []
        max_total = max_service = 0.0
        sampler = random.Random(0)
        error: Exception | None = None

        def tracked_call(seq: int, scheduled_at: float) -> None:
            nonlocal in_flight, completed, integrity_failures, max_total, max_service, error, multi_mib_reads
            try:
                outcome = request_fn(seq, scheduled_at)
                with lock:
                    completed += 1
                    status = outcome.status
                    status_counts[status] = status_counts.get(status, 0) + 1
                    requests[outcome.known_good] += 1
                    if not outcome.integrity_ok:
                        integrity_failures += 1
                        if len(integrity_errors) < 10:
                            integrity_errors.append(outcome.integrity_error or outcome.key)
                    elif status in ("200", "206"):
                        successes[outcome.known_good] += 1
                        if outcome.verified_bytes >= 2 << 20:
                            multi_mib_reads += 1
                    pair = (outcome.total_latency_ms, outcome.service_latency_ms)
                    max_total = max(max_total, pair[0])
                    max_service = max(max_service, pair[1])
                    # Uniform reservoir for percentiles. Counts and maxima remain exact.
                    if len(latencies) < LATENCY_SAMPLE_SIZE:
                        latencies.append(pair)
                    else:
                        index = sampler.randrange(completed)
                        if index < len(latencies):
                            latencies[index] = pair
            except Exception as exc:
                with lock:
                    error = exc
            finally:
                with lock:
                    in_flight -= 1

        start_t = time.monotonic()
        end_t = start_t + self.duration_seconds
        next_t = start_t

        with ThreadPoolExecutor(max_workers=self.max_concurrency) as pool:
            while True:
                now = time.monotonic()
                if next_t > end_t:
                    break
                sleep_s = next_t - now
                if sleep_s > 0:
                    time.sleep(min(sleep_s, max(0.0, end_t - now)))
                if time.monotonic() > end_t:
                    break

                seq = scheduled
                scheduled += 1
                scheduled_at = next_t
                next_t += self._next_interarrival()

                with lock:
                    if error is not None:
                        raise error
                    if in_flight >= self.max_concurrency:
                        dropped_backpressure += 1
                        continue
                    in_flight += 1
                    peak_in_flight = max(peak_in_flight, in_flight)
                    dispatched += 1

                pool.submit(tracked_call, seq, scheduled_at)

        if error is not None:
            raise error
        elapsed_s = max(0.001, time.monotonic() - start_t)
        total_lat = sorted(pair[0] for pair in latencies)
        svc_lat = sorted(pair[1] for pair in latencies)
        known_good_requests, fault_target_requests = requests[True], requests[False]
        known_good_successes, fault_target_successes = successes[True], successes[False]
        known_good_errors = known_good_requests - known_good_successes
        fault_target_errors = fault_target_requests - fault_target_successes

        known_good_success_rate = (
            round(known_good_successes / known_good_requests, 4)
            if known_good_requests > 0
            else 0.0
        )

        return {
            "arrival_pattern": self.arrival_pattern,
            "target_rps": self.target_rps,
            "duration_seconds": self.duration_seconds,
            "elapsed_seconds": round(elapsed_s, 3),
            "scheduled_requests": scheduled,
            "dispatched_requests": dispatched,
            "completed_requests": completed,
            "dropped_backpressure": dropped_backpressure,
            "scheduled_rps": round(scheduled / self.duration_seconds, 2),
            "achieved_rps": round(completed / elapsed_s, 2),
            "peak_in_flight": peak_in_flight,
            "total_latency_ms": {
                "p50": round(percentile(total_lat, 50), 2),
                "p95": round(percentile(total_lat, 95), 2),
                "p99": round(percentile(total_lat, 99), 2),
                "max": round(max_total, 2),
            },
            "service_latency_ms": {
                "p50": round(percentile(svc_lat, 50), 2),
                "p95": round(percentile(svc_lat, 95), 2),
                "p99": round(percentile(svc_lat, 99), 2),
                "max": round(max_service, 2),
            },
            "known_good_requests": known_good_requests,
            "known_good_successes": known_good_successes,
            "known_good_errors": known_good_errors,
            "known_good_success_rate": known_good_success_rate,
            "fault_target_requests": fault_target_requests,
            "fault_target_successes": fault_target_successes,
            "fault_target_errors": fault_target_errors,
            "total_successes": known_good_successes + fault_target_successes,
            "total_errors": known_good_errors + fault_target_errors,
            "status_breakdown": status_counts,
            "multi_mib_reads": multi_mib_reads,
            "latency_samples": len(latencies),
            "integrity_failures": integrity_failures,
            "integrity_error_samples": integrity_errors[:10],
        }


FAULT_STAT_KEYS = (
    "latency_spikes",
    "http_errors",
    "tcp_resets",
    "truncated_eofs",
    "fragmented_chunked",
    "malformed_chunked",
    "etag_mismatches",
)


def diff_origin_stats(before: dict[str, int], after: dict[str, int]) -> dict[str, int]:
    """Compute per-counter deltas between two `FaultOriginState` snapshots."""
    keys = set(before.keys()) | set(after.keys())
    return {k: max(0, after.get(k, 0) - before.get(k, 0)) for k in sorted(keys)}


def count_injected_faults(origin_stats: dict[str, int]) -> int:
    """Return total origin faults injected according to `origin_stats`."""
    return sum(origin_stats.get(key, 0) for key in FAULT_STAT_KEYS)


def evaluate_soak_gates(
    soak_summary: dict[str, Any],
    soak_origin_stats: dict[str, int],
    fault_profile: str,
    resource_summary: dict[str, Any],
    min_known_good_success_rate: float = 0.80,
) -> list[str]:
    """Enforce traffic availability, integrity, fault-injection, and resource gates."""
    failures: list[str] = []
    if soak_summary.get("integrity_failures", 0) > 0:
        failures.append(
            "silent corruption detected during soak: "
            f"{soak_summary['integrity_failures']} integrity failures"
        )
    if soak_summary.get("completed_requests", 0) == 0:
        failures.append("no soak requests completed")
    kg_reqs = soak_summary.get("known_good_requests", 0)
    kg_ok = soak_summary.get("known_good_successes", 0)
    kg_errs = soak_summary.get("known_good_errors", 0)
    total_errs = soak_summary.get("total_errors", 0)
    if kg_reqs == 0 or kg_ok == 0:
        failures.append(
            f"known-good soak traffic gate failed: {kg_ok}/{kg_reqs} known-good requests succeeded"
        )
    elif fault_profile == "none":
        if total_errs > 0 or kg_errs > 0:
            failures.append(
                f"no-fault profile observed unexpected errors: "
                f"total_errors={total_errs} known_good_errors={kg_errs}"
            )
    else:
        rate = kg_ok / kg_reqs
        if rate < min_known_good_success_rate:
            failures.append(
                f"known-good success rate {rate:.3f} below threshold "
                f"{min_known_good_success_rate:.2f} ({kg_ok}/{kg_reqs})"
            )
        if not soak_origin_stats.get("fault_target_gets"):
            failures.append("no soak origin GETs for fault targets")
        if not soak_origin_stats.get("fault_target_get_faults"):
            failures.append("no GET faults injected on soak fault targets")
        injected = count_injected_faults(soak_origin_stats)
        if injected == 0:
            failures.append(
                f"fault profile '{fault_profile}' injected zero faults during soak"
            )
    if not resource_summary.get("passed", False):
        failures.extend(resource_summary.get("failures", ["resource check failed"]))
    return failures


def allocate_ports(names: list[str]) -> dict[str, int]:
    """Reserve distinct ephemeral TCP ports on loopback."""
    with ExitStack() as stack:
        ports: dict[str, int] = {}
        for name in names:
            sock = stack.enter_context(socket.socket(socket.AF_INET, socket.SOCK_STREAM))
            sock.bind(("127.0.0.1", 0))
            ports[name] = sock.getsockname()[1]
        return ports


def wait_http_ready(port: int, path: str = "/readyz", timeout_s: float = 30.0) -> None:
    """Poll an HTTP readiness endpoint until HTTP 200 or deadline."""
    deadline = time.monotonic() + timeout_s
    last_err: str = "no response"
    url = f"http://127.0.0.1:{port}{path}"
    while time.monotonic() < deadline:
        try:
            with urllib.request.urlopen(url, timeout=2.0) as resp:
                if resp.status == 200:
                    return
                last_err = f"HTTP {resp.status}"
        except (OSError, urllib.error.URLError) as exc:
            last_err = str(exc)
        time.sleep(0.1)
    raise TimeoutError(f"{url} did not become ready within {timeout_s}s ({last_err})")


def stop_process(proc: subprocess.Popen[Any], timeout_s: float = 15.0) -> int:
    """Gracefully terminate a child process with SIGTERM, escalating to SIGKILL."""
    if proc.poll() is not None:
        return proc.returncode
    proc.send_signal(signal.SIGTERM)
    try:
        return proc.wait(timeout=timeout_s)
    except subprocess.TimeoutExpired:
        proc.kill()
        return proc.wait(timeout=5.0)


def build_object_catalog(bucket: str) -> list[ObjectSpec]:
    """Build the fixed small and paged restart probes."""
    known_good = [
        make_object_spec(bucket, "good-small-00.bin", 4096, known_good=True),
        make_object_spec(bucket, "good-small-01.bin", 16384, known_good=True),
        make_object_spec(bucket, "good-small-02.bin", 32768, known_good=True),
        make_object_spec(bucket, "good-paged-00.bin", 131072, known_good=True),
        make_object_spec(bucket, "good-paged-01.bin", 262144, known_good=True),
    ]
    return known_good


def verify_known_good_objects(
    gateway_port: int,
    known_good: list[ObjectSpec],
    retries: int = 10,
    timeout_s: float = 15.0,
    log_lines: list[str] | None = None,
) -> dict[str, Any]:
    """Read back every known-good object (full + ranged) and assert exact SHA-256."""
    verified = 0
    failures: list[str] = []
    for obj in known_good:
        checks: list[tuple[int, int] | None] = [None]
        if obj.size >= 8192:
            checks.append((4096, 4096))
            checks.append((obj.size - 2048, 2048))
        for byte_range in checks:
            last_status = "none"
            ok = False
            for attempt in range(retries):
                outcome = execute_gateway_read(
                    gateway_port, obj, byte_range, timeout_s, time.monotonic()
                )
                last_status = outcome.status
                if not outcome.integrity_ok:
                    detail = outcome.integrity_error or f"{obj.key}: integrity error"
                    failures.append(detail)
                    if log_lines is not None:
                        log_lines.append(
                            f"FAIL active key={obj.key} range={byte_range} size={obj.size} "
                            f"expected_sha256={obj.sha256} status={outcome.status} detail={detail}"
                        )
                    break
                if outcome.status in ("200", "206"):
                    verified += 1
                    ok = True
                    if log_lines is not None:
                        log_lines.append(
                            f"OK active key={obj.key} range={byte_range} size={obj.size} "
                            f"sha256={obj.sha256[:16]}... status={outcome.status}"
                        )
                    break
                if attempt + 1 < retries:
                    time.sleep(0.25)
            if not ok and not any(obj.key in f for f in failures):
                detail = (
                    f"{obj.key} range={byte_range}: failed after {retries} attempts (last={last_status})"
                )
                failures.append(detail)
                if log_lines is not None:
                    log_lines.append(
                        f"FAIL active key={obj.key} range={byte_range} size={obj.size} detail={detail}"
                    )
    return {
        "objects_checked": len(known_good),
        "reads_verified": verified,
        "passed": len(failures) == 0,
        "failures": failures,
    }


def _utc_now() -> str:
    return time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())


def execute_gateway_delete(
    port: int, bucket: str, key: str, timeout_s: float = 15.0
) -> tuple[bool, str]:
    """Issue one S3 DELETE through `talon-gateway` to remove and invalidate an object."""
    conn = http.client.HTTPConnection("127.0.0.1", port, timeout=timeout_s)
    try:
        conn.request("DELETE", f"/{bucket}/{key}")
        resp = conn.getresponse()
        resp.read()
        return (resp.status in (200, 204, 404), str(resp.status))
    except (OSError, http.client.HTTPException) as exc:
        return (False, f"transport_error:{type(exc).__name__}")
    finally:
        conn.close()


def verify_deleted_object_absent(
    port: int, bucket: str, key: str, timeout_s: float = 15.0
) -> tuple[bool, str]:
    """Verify a deleted object returns HTTP 404 and does not resurrect from cache."""
    conn = http.client.HTTPConnection("127.0.0.1", port, timeout=timeout_s)
    try:
        conn.request("GET", f"/{bucket}/{key}")
        resp = conn.getresponse()
        body = resp.read()
        if resp.status == 404:
            return (True, "404")
        if resp.status in (200, 206):
            return (
                False,
                f"deleted object '{key}' resurrected (HTTP {resp.status}, body_bytes={len(body)})",
            )
        return (False, f"deleted object '{key}' check expected HTTP 404, got HTTP {resp.status}")
    except (OSError, http.client.HTTPException) as exc:
        return (False, f"deleted object '{key}' check failed: {type(exc).__name__}: {exc}")
    finally:
        conn.close()


def compute_manifest_checksum(manifest: dict[str, Any]) -> str:
    """Compute SHA-256 over canonical manifest JSON excluding `manifest_checksum`."""
    payload = {k: v for k, v in manifest.items() if k != "manifest_checksum"}
    return hashlib.sha256(
        json.dumps(payload, sort_keys=True, separators=(",", ":")).encode("utf-8")
    ).hexdigest()


def write_state_manifest(state_dir: Path, manifest: dict[str, Any]) -> Path:
    """Atomically persist `<state_dir>/manifest.json` with checksum and fsync."""
    state_dir.mkdir(parents=True, exist_ok=True)
    doc = {**manifest, "schema_version": STATE_MANIFEST_SCHEMA_VERSION}
    doc["manifest_checksum"] = compute_manifest_checksum(doc)
    path = state_dir / STATE_MANIFEST_FILENAME
    tmp = state_dir / f".{STATE_MANIFEST_FILENAME}.tmp.{os.getpid()}"
    try:
        with tmp.open("w", encoding="utf-8") as fh:
            fh.write(json.dumps(doc, indent=2, sort_keys=True) + "\n")
            fh.flush()
            os.fsync(fh.fileno())
        os.replace(tmp, path)
    finally:
        tmp.unlink(missing_ok=True)
    return path


def validate_state_options(
    state_dir: str | None,
    resume: bool,
    reset_state: bool,
    recovery_max_objects: int = 128,
    state_max_objects: int = 64,
) -> list[str]:
    """Validate CLI option combinations for `--state-dir` / `--resume` / `--reset-state`."""
    errors: list[str] = []
    if resume and not state_dir:
        errors.append("--resume requires --state-dir")
    if reset_state and not state_dir:
        errors.append("--reset-state requires --state-dir")
    if resume and reset_state:
        errors.append("--resume and --reset-state cannot be used together")
    if recovery_max_objects < 0:
        errors.append("--recovery-max-objects must be >= 0")
    if state_max_objects < 0:
        errors.append("--state-max-objects must be >= 0")
    return errors


def load_state_manifest(
    state_dir: Path,
    *,
    expected_bucket: str,
    profile: str = "smoke",
) -> tuple[dict[str, Any] | None, list[str]]:
    """Load and validate `<state_dir>/manifest.json` and persisted cache directory."""
    manifest_path = state_dir / STATE_MANIFEST_FILENAME
    if not manifest_path.is_file():
        return (None, [f"state_dir '{state_dir}' is not empty but missing '{STATE_MANIFEST_FILENAME}'"])
    try:
        raw = json.loads(manifest_path.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError) as exc:
        return (None, [f"corrupt state manifest '{manifest_path}': {exc}"])
    if not isinstance(raw, dict):
        return (None, [f"corrupt state manifest '{manifest_path}': root must be an object"])

    errors: list[str] = []
    if raw.get("schema_version") != STATE_MANIFEST_SCHEMA_VERSION:
        errors.append(f"unsupported state manifest schema_version={raw.get('schema_version')!r}")
    checksum = raw.get("manifest_checksum")
    if not isinstance(checksum, str) or checksum != compute_manifest_checksum(raw):
        errors.append("state manifest checksum mismatch")
    if not isinstance(raw.get("state_id"), str) or not raw["state_id"]:
        errors.append("state manifest missing state_id")
    gen = raw.get("generation")
    if not isinstance(gen, int) or isinstance(gen, bool) or gen < 1:
        errors.append(f"state manifest invalid generation={gen!r}")
    if raw.get("bucket") != expected_bucket:
        errors.append(f"state manifest bucket mismatch: {raw.get('bucket')!r} != {expected_bucket!r}")
    expected = cluster_config(profile)
    if raw.get("cluster_config") != expected:
        errors.append(
            f"state manifest cluster_config mismatch for {profile}: "
            f"found {raw.get('cluster_config')!r}, expected {expected!r}. "
            "Use the original --workload-profile, a new --state-dir, or archive the old "
            "state and initialize once with --reset-state instead of --resume."
        )

    health = raw.get("health")
    if not isinstance(health, dict) or health.get("healthy") is not True or health.get("status") != "healthy":
        reason = health.get("reason") if isinstance(health, dict) else "missing health"
        errors.append(f"state manifest is marked unhealthy ({reason}); inspect or pass --reset-state")
    elif health.get("clean_shutdown") is not True:
        errors.append("state manifest indicates previous run did not shut down cleanly")

    if not isinstance(raw.get("lineage"), dict) or not isinstance(raw["lineage"].get("run_history"), list):
        errors.append("state manifest missing valid lineage")

    active_keys: set[str] = set()
    objects = raw.get("objects")
    if not isinstance(objects, list):
        errors.append("state manifest 'objects' must be a list")
    else:
        for item in objects:
            if (
                not isinstance(item, dict)
                or not isinstance(item.get("key"), str)
                or item.get("bucket") != expected_bucket
                or not isinstance(item.get("size"), int)
                or isinstance(item.get("size"), bool)
                or item["size"] < 0
                or not item["key"].startswith("state-g")
                or type(item.get("created_generation")) is not int
                or item.get("version", "") != ""
                or item.get("known_good", True) is not True
                or not isinstance(item.get("etag"), str)
                or not isinstance(item.get("sha256"), str)
                or not SHA256_HEX_RE.match(item["sha256"])
            ):
                errors.append(f"state manifest has invalid active object entry: {item!r}")
                continue
            if item["key"] in active_keys:
                errors.append(f"state manifest duplicate active key '{item['key']}'")
            active_keys.add(item["key"])

    deleted = raw.get("deleted_objects")
    if not isinstance(deleted, list):
        errors.append("state manifest 'deleted_objects' must be a list")
    else:
        seen_del: set[str] = set()
        for item in deleted:
            if not isinstance(item, dict) or not isinstance(item.get("key"), str) or item.get("bucket") != expected_bucket:
                errors.append(f"state manifest has invalid deleted object entry: {item!r}")
                continue
            k = item["key"]
            if k in seen_del or k in active_keys:
                errors.append(f"state manifest key conflict for '{k}' in deleted_objects")
            seen_del.add(k)

    cache_dir = state_dir / "cache"
    if not cache_dir.is_dir():
        errors.append(f"state_dir '{state_dir}' missing persisted 'cache/' directory")
    elif next(cache_dir.iterdir(), None) is None:
        errors.append(f"state_dir '{state_dir}' persisted 'cache/' is empty")

    return (None, errors) if errors else (raw, [])


def prepare_state_dir(
    state_dir: Path, *, resume: bool, reset_state: bool, expected_bucket: str, profile: str = "smoke"
) -> dict[str, Any]:
    """Validate or initialize `--state-dir` according to `--resume` and `--reset-state`."""
    if state_dir.exists() and not state_dir.is_dir():
        return {"ok": False, "resumed": False, "errors": [f"state_dir '{state_dir}' is not a directory"]}

    if reset_state and state_dir.exists():
        for entry in state_dir.iterdir():
            shutil.rmtree(entry) if entry.is_dir() and not entry.is_symlink() else entry.unlink()

    if not state_dir.exists() or next(state_dir.iterdir(), None) is None:
        (state_dir / "cache").mkdir(parents=True, exist_ok=True)
        return {
            "ok": True,
            "resumed": False,
            "state_id": uuid.uuid4().hex[:16],
            "generation": 1,
            "created_at": _utc_now(),
            "parent_run_id": None,
            "run_history": [],
            "inherited_objects": [],
            "inherited_deleted_objects": [],
            "errors": [],
        }

    if not resume:
        return {
            "ok": False,
            "resumed": False,
            "errors": [
                f"state_dir '{state_dir}' is not empty; pass --resume to continue or --reset-state to reinitialize"
            ],
        }

    manifest, errors = load_state_manifest(state_dir, expected_bucket=expected_bucket, profile=profile)
    if errors or manifest is None:
        return {"ok": False, "resumed": False, "errors": errors}
    lineage = manifest["lineage"]
    return {
        "ok": True,
        "resumed": True,
        "state_id": manifest["state_id"],
        "generation": int(manifest["generation"]) + 1,
        "created_at": str(lineage.get("created_at", _utc_now())),
        "parent_run_id": lineage.get("last_run_id"),
        "run_history": list(lineage.get("run_history", [])),
        "inherited_objects": list(manifest["objects"]),
        "inherited_deleted_objects": list(manifest["deleted_objects"]),
        "errors": [],
    }


def build_generation_objects(bucket: str, generation: int) -> tuple[list[ObjectSpec], ObjectSpec]:
    """Return generation-scoped active objects (small + paged) plus one deletable object."""
    p = f"state-g{generation:04d}"
    return (
        [
            make_object_spec(bucket, f"{p}-small-00.bin", 8192, known_good=True),
            make_object_spec(bucket, f"{p}-paged-00.bin", 131072, known_good=True),
        ],
        make_object_spec(bucket, f"{p}-del-00.bin", 12288, known_good=True),
    )


def verify_persisted_state_recovery(
    gateway_port: int,
    specs: list[ObjectSpec],
    deleted_entries: list[dict[str, Any]],
    *,
    log_path: Path | None = None,
    retries: int = 10,
    timeout_s: float = 15.0,
) -> dict[str, Any]:
    """Verify inherited active objects (size + SHA-256) and confirm deleted objects stay 404."""
    log_lines = [
        f"started_at={_utc_now()} active={len(specs)} deleted={len(deleted_entries)}"
    ]
    res = verify_known_good_objects(
        gateway_port, specs, retries=retries, timeout_s=timeout_s, log_lines=log_lines
    )
    failures = list(res["failures"])
    for item in deleted_entries:
        ok, detail = verify_deleted_object_absent(
            gateway_port, str(item["bucket"]), str(item["key"]), timeout_s=timeout_s
        )
        log_lines.append(
            f"{'OK' if ok else 'FAIL'} deleted key={item['key']} "
            f"{'status=' if ok else 'detail='}{detail}"
        )
        if not ok:
            failures.append(detail)
    log_lines.append(
        f"finished_at={_utc_now()} passed={not failures} reads_verified={res['reads_verified']}"
    )
    if log_path is not None:
        log_path.parent.mkdir(parents=True, exist_ok=True)
        log_path.write_text("\n".join(log_lines) + "\n", encoding="utf-8")
    return {
        "objects_checked": len(specs),
        "deleted_checked": len(deleted_entries),
        "reads_verified": res["reads_verified"],
        "log_path": str(log_path) if log_path is not None else None,
        "passed": len(failures) == 0,
        "failures": failures,
    }


def render_markdown_summary(report: dict[str, Any]) -> str:
    """Format a concise Markdown summary of an L3 soak run."""
    lines = [
        "# Talon L3 Soak & Fault-Injection Report",
        "",
        f"- **Outcome**: `{'PASS' if report['passed'] else 'FAIL'}`",
        f"- **Mode**: `{report['mode']}` (origin scheme: `{report.get('origin_scheme', 'unknown')}`)",
        f"- **Fault Profile**: `{report['fault_profile']}`",
        f"- **Duration / Target RPS**: `{report['duration_seconds']}s` @ `{report['target_rps']} RPS`",
        "",
    ]
    if report["failures"]:
        lines.extend(["## Failures", "", *(f"- {item}" for item in report["failures"]), ""])
    lines.extend([
        "## Runtime Preflight",
        "",
        f"- `io_uring`: `{report['preflight']['io_uring']['available']}` ({report['preflight']['io_uring']['detail']})",
        f"- `kTLS`: `{report['preflight']['ktls']['available']}` ({report['preflight']['ktls']['detail']})",
    ])
    if report.get("ktls_transfers"):
        kt = report["ktls_transfers"]
        lines.extend(
            [
                f"- Worker kTLS transfers: passed=`{kt['passed']}` handoffs=`{kt['ktls_handoffs']}` "
                f"protocols=`{kt['protocols']}` "
                f"ktls_success_payload_exchanges=`{kt['ktls_success_payload_exchanges']}` "
                f"ktls_success_body_bytes=`{kt['ktls_success_body_bytes']}` "
                f"ktls_error_exchanges=`{kt['ktls_error_exchanges']}` "
                f"plain=`{kt['plain_exchanges']}` rustls=`{kt['rustls_exchanges']}`",
            ]
        )
    if report.get("state"):
        st = report["state"]
        lines.extend(
            [
                "",
                "## Stateful Persistence & Resume",
                "",
                f"- `state_dir_enabled`: `{st['state_dir_enabled']}` (state_dir: `{st.get('state_dir')}`, resumed: `{st['resumed']}`, generation: `{st.get('generation', 0)}`)",
                f"- Inherited / Recovery checked / Recovery failures: `{st.get('inherited_objects', 0)}` (deleted: `{st.get('inherited_deleted_objects', 0)}`) / `{st.get('recovery_checked', 0)}` (deleted: `{st.get('recovery_deleted_checked', 0)}`, sampled: `{st.get('recovery_sampled', False)}`) / `{st.get('recovery_failures', 0)}`",
                f"- Persisted objects / Clean shutdown / Manifest healthy: `{st.get('persisted_objects', 0)}` (deleted: `{st.get('persisted_deleted_objects', 0)}`) / `{st.get('clean_shutdown')}` / `{st.get('manifest_healthy')}`",
            ]
        )
        if isinstance(st.get("state_lineage"), dict):
            lin = st["state_lineage"]
            lines.append(
                f"- State lineage: state_id=`{lin.get('state_id')}` run_id=`{lin.get('last_run_id')}` "
                f"parent=`{lin.get('parent_run_id')}` runs=`{lin.get('run_count')}`"
            )
    if report.get("state_recovery"):
        sr = report["state_recovery"]
        lines.extend(
            [
                "",
                "## Pre-Soak Inherited State Recovery (Zero-Refetch)",
                "",
                f"- Passed: `{sr['passed']}` (objects: `{sr['objects_checked']}`, deleted: `{sr.get('deleted_checked', 0)}`, "
                f"reads: `{sr['reads_verified']}`, origin_gets: `{sr.get('known_good_origin_gets', 0)}`)",
            ]
        )
    if report.get("soak"):
        soak = report["soak"]
        lines.extend(
            [
                "",
                "## Open-Loop Load Summary",
                "",
                f"- Scheduled / Dispatched / Completed: `{soak['scheduled_requests']}` / `{soak['dispatched_requests']}` / `{soak['completed_requests']}` (backpressure drops: `{soak['dropped_backpressure']}`)",
                f"- Scheduled vs Achieved RPS: `{soak['scheduled_rps']}` vs `{soak['achieved_rps']}` (peak in-flight: `{soak['peak_in_flight']}`)",
                f"- Known-good successes: `{soak.get('known_good_successes', 0)}` / `{soak.get('known_good_requests', 0)}` (rate=`{soak.get('known_good_success_rate', 0.0)}`)",
                f"- Verified clean same-version retries: `{report.get('soak_origin_stats', {}).get('clean_retries_verified', 0)}`",
                f"- Injected origin faults (soak): `{count_injected_faults(report.get('soak_origin_stats', {}))}`",
                f"- Total latency (ms): p50=`{soak['total_latency_ms']['p50']}` p95=`{soak['total_latency_ms']['p95']}` p99=`{soak['total_latency_ms']['p99']}` max=`{soak['total_latency_ms']['max']}`",
                f"- Integrity failures: `{soak['integrity_failures']}`",
                f"- Status breakdown: `{json.dumps(soak['status_breakdown'], sort_keys=True)}`",
            ]
        )
    if report.get("lifecycle"):
        stats = report["soak_origin_stats"]
        lines.extend([
            "",
            "## Storage lifecycle during load",
            "",
            f"- Workload `{report['workload_profile']}` with `{json.dumps(report['cluster_config'])}`",
            f"- Origin GETs `{stats['get_requests']}`, small / paged churn "
            f"`{stats.get('small_churn_gets', 0)}` / `{stats.get('paged_churn_gets', 0)}`, "
            f"fault-target GETs / faults `{stats.get('fault_target_gets', 0)}` / "
            f"`{stats.get('fault_target_get_faults', 0)}`, DELETE requests `{stats['delete_requests']}`",
            *[f"- `{name}` = `{value}`" for name, value in report["lifecycle"].items()],
        ])
    if report.get("resources"):
        res = report["resources"]
        lines.extend(
            [
                "",
                "## Worker Resources & Cgroup",
                "",
                f"- RSS baseline / peak / growth: `{res['baseline_rss_kib']} KiB` / `{res['peak_rss_kib']} KiB` / `{res['rss_growth_mib']} MiB`",
                f"- Peak FDs / Threads: `{res['peak_fd_count']}` / `{res['peak_threads']}`",
                f"- cgroup v2: `{json.dumps(res['cgroup_v2'], sort_keys=True)}`",
            ]
        )
    if report.get("recovery"):
        rec = report["recovery"]
        lines.extend(
            [
                "",
                "## Post-Fault Restart Recovery (Zero-Refetch)",
                "",
                f"- Passed: `{rec['passed']}` (objects checked: `{rec['objects_checked']}`, "
                f"reads verified: `{rec['reads_verified']}`, "
                f"known_good_origin_gets: `{rec.get('known_good_origin_gets', 0)}`, "
                f"known_good_origin_heads: `{rec.get('known_good_origin_heads', 0)}`)",
            ]
        )
    lines.append("")
    return "\n".join(lines)


def default_output_dir() -> Path:
    """Choose a data-disk output directory if ARTIFACT_ROOT is configured."""
    artifact_root = os.environ.get("ARTIFACT_ROOT")
    stamp = time.strftime("%Y%m%dT%H%M%SZ", time.gmtime())
    if artifact_root:
        return Path(artifact_root) / "talon" / "l3-soak" / stamp
    return Path(tempfile.mkdtemp(prefix="talon-l3-soak-"))


def write_reports(output_dir: Path, report: dict[str, Any]) -> None:
    """Persist structured JSON and Markdown reports to `output_dir`."""
    output_dir.mkdir(parents=True, exist_ok=True)
    (output_dir / "report.json").write_text(
        json.dumps(report, indent=2, sort_keys=True) + "\n", encoding="utf-8"
    )
    (output_dir / "summary.md").write_text(render_markdown_summary(report), encoding="utf-8")


def run_soak(
    args: argparse.Namespace,
    before_recovery_restart: Callable[[Path], None] | None = None,
) -> dict[str, Any]:
    """Execute the full L3 soak, fault-injection, and zero-refetch restart-recovery lifecycle."""
    profile = workload_profile(args.workload_profile, args.duration_seconds, args.target_rps)
    output_dir = Path(args.output_dir).resolve() if args.output_dir else default_output_dir()
    output_dir.mkdir(parents=True, exist_ok=True)

    requested_scheme = getattr(args, "origin_scheme", "auto")
    origin_scheme, scheme_errors = resolve_origin_scheme(args.mode, requested_scheme)
    state_dir_raw = getattr(args, "state_dir", None)
    resume = bool(getattr(args, "resume", False))
    reset_state = bool(getattr(args, "reset_state", False))
    recovery_max_objects = int(getattr(args, "recovery_max_objects", 128))
    state_max_objects = int(getattr(args, "state_max_objects", 64))
    state_opt_errors = validate_state_options(
        state_dir_raw, resume, reset_state, recovery_max_objects, state_max_objects
    )
    state_dir_path = Path(state_dir_raw).resolve() if state_dir_raw else None
    state_dir_enabled = state_dir_path is not None

    config = cluster_config(profile)
    preflight = preflight_runtime(args.mode)
    report: dict[str, Any] = {
        "mode": args.mode,
        "origin_scheme": origin_scheme,
        "fault_profile": args.fault_profile,
        "duration_seconds": args.duration_seconds,
        "target_rps": args.target_rps,
        "output_dir": str(output_dir),
        "workload_profile": profile,
        "cluster_config": config,
        "preflight": preflight,
        "runtime_checks": {},
        "ktls_transfers": None,
        "origin_stats": {},
        "soak_origin_stats": {},
        "soak": None,
        "resources": None,
        "recovery": None,
        "state_recovery": None,
        "state": {
            "state_dir_enabled": state_dir_enabled,
            "state_dir": str(state_dir_path) if state_dir_path else None,
            "manifest_path": str(state_dir_path / STATE_MANIFEST_FILENAME) if state_dir_path else None,
            "resumed": False,
            "reset_state": reset_state,
            "generation": 0,
            "run_id": None,
            "inherited_objects": 0,
            "inherited_deleted_objects": 0,
            "recovery_checked": 0,
            "recovery_deleted_checked": 0,
            "recovery_sampled": False,
            "recovery_failures": 0,
            "recovery_failure_details": [],
            "persisted_objects": 0,
            "persisted_deleted_objects": 0,
            "clean_shutdown": False,
            "manifest_healthy": None,
            "state_lineage": None,
        },
        "passed": False,
        "failures": list(scheme_errors) + list(state_opt_errors) + list(preflight["failures"]),
    }

    if report["failures"]:
        write_reports(output_dir, report)
        return report

    bin_dir = Path(args.bin_dir).resolve()
    binaries = {
        name: bin_dir / name for name in ("talon-coordinator", "talon-worker", "talon-gateway")
    }
    missing = [str(path) for path in binaries.values() if not path.is_file()]
    if missing:
        report["failures"].append(f"missing required Talon binaries: {', '.join(missing)}")
        write_reports(output_dir, report)
        return report

    os.environ["NO_PROXY"] = os.environ["no_proxy"] = "127.0.0.1,localhost"
    bucket = "soak-bucket"
    known_good = build_object_catalog(bucket)

    logs_dir = output_dir / "logs"
    logs_dir.mkdir(parents=True, exist_ok=True)
    run_started_at = _utc_now()
    state_ctx: dict[str, Any] | None = None
    active_entries: dict[str, dict[str, Any]] = {}
    deleted_entries: list[dict[str, Any]] = []
    gen_active_specs: list[ObjectSpec] = []

    if state_dir_enabled and state_dir_path is not None:
        prep = prepare_state_dir(
            state_dir_path, resume=resume, reset_state=reset_state, expected_bucket=bucket, profile=profile
        )
        if not prep["ok"]:
            report["failures"].extend(f"state dir: {err}" for err in prep["errors"])
            report["state"]["recovery_failures"] = len(prep["errors"])
            report["state"]["recovery_failure_details"] = list(prep["errors"])
            write_reports(output_dir, report)
            return report
        run_id = (
            f"gen-{prep['generation']:04d}-{time.strftime('%Y%m%dT%H%M%SZ', time.gmtime())}"
            f"-{uuid.uuid4().hex[:6]}"
        )
        state_ctx = {**prep, "run_id": run_id}
        active_entries = {str(e["key"]): dict(e) for e in prep["inherited_objects"]}
        deleted_entries = [dict(e) for e in prep["inherited_deleted_objects"]]
        cache_dir = state_dir_path / "cache"
        report["state"].update(
            resumed=bool(prep["resumed"]),
            generation=int(prep["generation"]),
            run_id=run_id,
            inherited_objects=len(prep["inherited_objects"]),
            inherited_deleted_objects=len(prep["inherited_deleted_objects"]),
        )
    else:
        cache_dir = output_dir / "cache"
        cache_dir.mkdir(parents=True, exist_ok=True)

    inherited_targets = known_good + [ObjectSpec.from_manifest(e) for e in active_entries.values()]
    origin_state = FaultOriginState({obj.key: obj for obj in inherited_targets}, seed=args.seed)

    ca_pem: Path | None = None
    ports = allocate_ports(
        ["origin", "coord", "coord_admin", "worker", "worker_admin", "gateway"]
    )
    origin_server = ThreadingHTTPServer(("127.0.0.1", ports["origin"]), make_origin_handler(origin_state))
    origin_server.daemon_threads = True
    if origin_scheme == "https":
        ca_pem, server_pem, server_key = generate_ephemeral_tls_certs(output_dir / "tls", args.duration_seconds)
        ssl_ctx = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
        ssl_ctx.minimum_version = ssl.TLSVersion.TLSv1_2
        ssl_ctx.load_cert_chain(certfile=str(server_pem), keyfile=str(server_key))
        origin_server.socket = ssl_ctx.wrap_socket(origin_server.socket, server_side=True)
    origin_endpoint = f"{origin_scheme}://127.0.0.1:{ports['origin']}"
    origin_thread = threading.Thread(target=origin_server.serve_forever, daemon=True)
    origin_thread.start()

    def build_manifest(*, healthy: bool, status: str, clean_stop: bool, reason: str | None, updated_at: str, history: list[dict[str, Any]]) -> dict[str, Any]:
        assert state_ctx is not None
        return {
            "state_id": state_ctx["state_id"],
            "generation": state_ctx["generation"],
            "bucket": bucket,
            "cluster_config": config,
            "health": {
                "healthy": healthy,
                "status": status,
                "clean_shutdown": clean_stop,
                "reason": reason,
                "updated_at": updated_at,
                "last_run_id": state_ctx["run_id"],
            },
            "lineage": {
                "state_id": state_ctx["state_id"],
                "generation": state_ctx["generation"],
                "created_at": state_ctx["created_at"],
                "updated_at": updated_at,
                "last_run_id": state_ctx["run_id"],
                "parent_run_id": state_ctx["parent_run_id"],
                "run_history": history[-STATE_MAX_HISTORY:],
            },
            "objects": [active_entries[k] for k in sorted(active_entries)],
            "deleted_objects": deleted_entries[-STATE_MAX_DELETED:],
        }

    if state_ctx and state_dir_path is not None:
        write_state_manifest(
            state_dir_path,
            build_manifest(
                healthy=False,
                status="in_progress",
                clean_stop=False,
                reason="run in progress",
                updated_at=run_started_at,
                history=state_ctx["run_history"],
            ),
        )

    open_logs: list[Any] = []
    processes: list[tuple[str, subprocess.Popen[Any], float]] = []
    clean_shutdown = True

    def stop_processes(*, keep_coordinator: bool = False) -> None:
        nonlocal clean_shutdown
        while processes:
            label, proc, timeout_s = processes[-1]
            if keep_coordinator and label == "coordinator":
                break
            rc = stop_process(proc, timeout_s=timeout_s)
            processes.pop()
            if rc != 0:
                clean_shutdown = False
                report["failures"].append(f"{label} did not shut down cleanly (exit {rc})")

    def start_proc(
        name: str, binary: Path, argv: list[str], extra_env: dict[str, str], timeout_s: float = 15.0
    ) -> tuple[subprocess.Popen[Any], Path]:
        log_path = logs_dir / f"{name}.log"
        log_file = log_path.open("wb")
        open_logs.append(log_file)
        env = {**os.environ, "RUST_LOG": "info", "NO_COLOR": "1", **extra_env}
        proc = subprocess.Popen(
            [str(binary), *argv],
            stdin=subprocess.DEVNULL,
            stdout=log_file,
            stderr=log_file,
            env=env,
        )
        processes.append((name, proc, timeout_s))
        return proc, log_path

    def start_phase(
        label: str, *, recovery: bool
    ) -> tuple[subprocess.Popen[Any], Path]:
        is_native = args.mode == "native"
        worker_env = {
            "RUST_LOG": "info,talon_backend::monoio_client=debug" if is_native else "info",
            "TALON_WORKER_NODE_ID": "l3-soak-worker-1",
            "TALON_WORKER_CLUSTER_ID": "l3-soak",
            "TALON_WORKER_CACHE_DIRS": str(cache_dir),
            **{f"TALON_WORKER_{k.upper()}": str(v) for k, v in config.items()},
            # The scheduler runs its first eviction tick at startup. Isolate
            # read-only verification from this tick, never the load worker.
            "TALON_WORKER_ASYNC_EVICTION_ENABLED": "false" if recovery else "true",
            "TALON_WORKER_ASYNC_EVICTION_HIGH_WATERMARK": str(EVICTION_HIGH_WATERMARK),
            "TALON_WORKER_RESET_INCOMPATIBLE_CACHE": "false",
            "TALON_WORKER_HEARTBEAT_INTERVAL_MS": "200",
            "TALON_WORKER_BACKEND": "s3",
            "TALON_WORKER_S3_REGION": "us-east-1",
            "TALON_WORKER_S3_ENDPOINT": origin_endpoint,
            "TALON_WORKER_S3_PATH_STYLE": "true",
            "TALON_WORKER_S3_ACCESS_KEY_ID": "soak-key",
            "TALON_WORKER_S3_SECRET_ACCESS_KEY": "soak-secret",
            "TALON_WORKER_ORIGIN_IO": "uring" if is_native else "tokio",
            "TALON_WORKER_ORIGIN_TLS": "ktls" if is_native else "rustls",
            "TALON_WORKER_FORCE_TOKIO_DATA_PLANE": "0" if is_native else "1",
        }
        if ca_pem is not None:
            worker_env["SSL_CERT_FILE"] = str(ca_pem)
        proc, log = start_proc(
            f"worker-{label}",
            binaries["talon-worker"],
            [
                "--listen",
                f"127.0.0.1:{ports['worker']}",
                "--advertise-addr",
                f"127.0.0.1:{ports['worker']}",
                "--admin-listen",
                f"127.0.0.1:{ports['worker_admin']}",
                "--coordinator",
                f"127.0.0.1:{ports['coord']}",
            ],
            worker_env,
            timeout_s=20.0,
        )
        wait_http_ready(ports["worker_admin"], "/readyz", timeout_s=25.0)
        ok, errors = verify_worker_runtime_logs(log.read_text(encoding="utf-8", errors="replace"), args.mode)
        report["runtime_checks"][label.replace("-", "_")] = {"passed": ok, "errors": errors}
        if not ok:
            report["failures"].extend(f"{label} runtime check: {err}" for err in errors)
            raise _AbortSoak()
        gateway_env = {
            "TALON_GATEWAY_PROTOCOL": "s3",
            "TALON_GATEWAY_MODE": "development",
            "TALON_GATEWAY_BIND": f"127.0.0.1:{ports['gateway']}",
            "TALON_COORDINATOR_ADDR": f"127.0.0.1:{ports['coord']}",
            # Direct origin fallback would mask worker failures during retries and refresh.
            "TALON_GATEWAY_ROUTE": "cache-only",
            "TALON_GATEWAY_PATH_STYLE": "true",
            "TALON_GATEWAY_BLOCK_SIZE": str(config["block_size"]),
            "TALON_GATEWAY_S3_REGION": "us-east-1",
            "TALON_GATEWAY_S3_ENDPOINT": origin_endpoint,
            "AWS_ACCESS_KEY_ID": "soak-key",
            "AWS_SECRET_ACCESS_KEY": "soak-secret",
        }
        if ca_pem is not None:
            gateway_env["SSL_CERT_FILE"] = str(ca_pem)
        start_proc(
            f"gateway-{label}" if recovery else "gateway",
            binaries["talon-gateway"],
            [],
            gateway_env,
        )
        wait_http_ready(ports["gateway"], "/readyz", timeout_s=25.0)
        return proc, log

    try:
        start_proc(
            "coordinator",
            binaries["talon-coordinator"],
            [
                "--listen",
                f"127.0.0.1:{ports['coord']}",
                "--admin-listen",
                f"127.0.0.1:{ports['coord_admin']}",
            ],
            {
                "TALON_COORDINATOR_NODE_ID": "l3-soak-coord-1",
                "TALON_COORDINATOR_CLUSTER_ID": "l3-soak",
                "TALON_COORDINATOR_HEARTBEAT_INTERVAL_MS": "200",
            },
        )
        wait_http_ready(ports["coord_admin"], "/readyz", timeout_s=25.0)

        # Phase 0: Verify inherited objects (zero-refetch) and deleted absence.
        if state_ctx and state_ctx["resumed"]:
            del_check = deleted_entries
            if 0 < recovery_max_objects < len(deleted_entries):
                del_check = random.Random(args.seed).sample(deleted_entries, recovery_max_objects)
            state_rec_log = logs_dir / "state-recovery.log"
            before_srec = origin_state.snapshot_stats()
            origin_state.set_mode("recovery")
            start_phase("resume", recovery=True)
            srec = verify_persisted_state_recovery(
                ports["gateway"],
                inherited_targets,
                del_check,
                log_path=state_rec_log,
                retries=15,
                timeout_s=args.request_timeout_seconds,
            )
            srec_delta = diff_origin_stats(before_srec, origin_state.snapshot_stats())
            srec_gets = srec_delta.get("recovery_known_good_origin_gets", 0)
            srec["sampled"] = len(del_check) < len(deleted_entries)
            srec["known_good_origin_gets"] = srec_gets
            srec["known_good_origin_heads"] = srec_delta.get("recovery_known_good_origin_heads", 0)
            if srec_gets > 0:
                msg = f"zero-refetch violated during state resume: {srec_gets} known-good origin GETs"
                srec["passed"] = False
                srec["failures"].append(msg)
                with state_rec_log.open("a", encoding="utf-8") as fh:
                    fh.write(f"FAIL zero_refetch detail={msg}\n")
            report["state_recovery"] = srec
            report["state"].update(
                recovery_checked=srec["objects_checked"],
                recovery_deleted_checked=srec["deleted_checked"],
                recovery_sampled=srec["sampled"],
                recovery_failures=len(srec["failures"]),
                recovery_failure_details=list(srec["failures"]),
            )
            if not srec["passed"]:
                report["failures"].extend(f"state recovery: {err}" for err in srec["failures"])
                raise _AbortSoak()
            for item in active_entries.values():
                item["last_verified_generation"] = state_ctx["generation"]
            stop_processes(keep_coordinator=True)
            if not clean_shutdown:
                raise _AbortSoak()

        # Phase 1: Warm and commit known-good objects cleanly to on-disk cache.
        origin_state.set_mode("normal")
        worker_proc, worker_log_1 = start_phase("phase1", recovery=False)
        origin_state.set_profile("none", enabled=False)
        warmup_targets = list(known_good)
        gen_deletable_spec: ObjectSpec | None = None
        if state_ctx is not None:
            gen_active_specs, gen_deletable_spec = build_generation_objects(
                bucket, state_ctx["generation"]
            )
            for spec in gen_active_specs + [gen_deletable_spec]:
                origin_state.add_object(spec)
            warmup_targets = list(known_good) + list(gen_active_specs) + [gen_deletable_spec]

        warm = verify_known_good_objects(ports["gateway"], warmup_targets, retries=10)
        report["warmup"] = warm
        if not warm["passed"]:
            report["failures"].extend(f"warmup: {err}" for err in warm["failures"])
            raise _AbortSoak()

        if state_ctx is not None:
            gen = state_ctx["generation"]
            for obj in gen_active_specs:
                active_entries[obj.key] = {
                    **asdict(obj), "created_generation": gen, "last_verified_generation": gen,
                }
            to_delete = [gen_deletable_spec] if gen_deletable_spec else []
            gen_sorted = sorted(active_entries.values(), key=lambda e: (e["created_generation"], e["key"]))
            for old in gen_sorted[: max(0, len(gen_sorted) - state_max_objects)]:
                to_delete.append(ObjectSpec.from_manifest(old))
            for del_spec in to_delete:
                ok, detail = execute_gateway_delete(
                    ports["gateway"], del_spec.bucket, del_spec.key, args.request_timeout_seconds
                )
                if not ok:
                    report["failures"].append(f"state delete failed for '{del_spec.key}': {detail}")
                    raise _AbortSoak()
                absent_ok, absent_detail = verify_deleted_object_absent(
                    ports["gateway"], del_spec.bucket, del_spec.key, args.request_timeout_seconds
                )
                if not absent_ok:
                    report["failures"].append(f"state delete verify: {absent_detail}")
                    raise _AbortSoak()
                active_entries.pop(del_spec.key, None)
                deleted_entries.append(
                    {
                        "bucket": del_spec.bucket,
                        "key": del_spec.key,
                        "size": del_spec.size,
                        "etag": del_spec.etag,
                        "sha256": del_spec.sha256,
                        "deleted_generation": gen,
                        "deleted_at": _utc_now(),
                    }
                )

        # Phase 2: Open-loop soak under programmable origin faults + resource sampling.
        baseline = worker_counters(ports["worker_admin"])
        load_log_offset = worker_log_1.stat().st_size
        origin_stats_before_soak = origin_state.snapshot_stats()
        origin_state.set_profile(args.fault_profile, enabled=True)
        monitor = ResourceMonitor(worker_proc)
        monitor.start()

        # Exercise the entire retained set, including earlier generations.
        recovery_targets = known_good + [origin_state.objects[k] for k in active_entries]
        generation = report["state"]["generation"]
        slot_locks = [threading.Lock() for _ in range(256)]

        def dispatch_one(seq: int, scheduled_at: float) -> RequestOutcome:
            step = churn_step(seq, profile)
            if step.probe_index is not None:
                obj = recovery_targets[step.probe_index % len(recovery_targets)]
                return execute_gateway_read(
                    ports["gateway"], obj, None, args.request_timeout_seconds, scheduled_at
                )
            # Serialize overlapping versions even if a slow request spans a lap.
            with slot_locks[seq % len(slot_locks)]:
                obj = churn_object(bucket, generation, step)
                return read_churn(
                    origin_state, ports["gateway"], obj, step, args.request_timeout_seconds, scheduled_at
                )

        runner = OpenLoopLoadRunner(
            target_rps=args.target_rps,
            duration_seconds=args.duration_seconds,
            max_concurrency=args.max_concurrency,
            arrival_pattern=args.arrival_pattern,
            seed=args.seed,
        )
        try:
            report["soak"] = runner.run(dispatch_one)
        finally:
            monitor.stop()
            resources = monitor.summarize(args.max_rss_growth_mib, args.max_fd_count)
            report["resources"] = resources
            report["origin_stats"] = origin_state.snapshot_stats()
            soak_origin_stats = diff_origin_stats(origin_stats_before_soak, report["origin_stats"])
            report["soak_origin_stats"] = soak_origin_stats
            if report["soak"] is None:
                report["failures"].extend(resources["failures"])
            else:
                report["failures"].extend(evaluate_soak_gates(
                    report["soak"], soak_origin_stats, args.fault_profile, resources
                ))

        load_end = worker_log_1.stat().st_size
        try:
            if worker_proc.poll() is not None:
                if resources["unexpected_exit_code"] is None:
                    report["failures"].append(f"worker exited before metrics scrape ({worker_proc.returncode})")
                raise _AbortSoak()
            counters = worker_counters(ports["worker_admin"])
            lifecycle = diff_origin_stats(baseline, counters)
            lifecycle["multi_mib_reads"] = report["soak"]["multi_mib_reads"]
            report["lifecycle"] = lifecycle
            report["failures"].extend(lifecycle_failures(
                profile, args.duration_seconds * args.target_rps, soak_origin_stats, lifecycle
            ))

            # Refresh legitimate evictions once, then forbid refetch through restart.
            origin_state.set_profile("none", enabled=False)
            refresh = verify_known_good_objects(
                ports["gateway"], recovery_targets, timeout_s=args.request_timeout_seconds
            )
            if not refresh["passed"]:
                report["failures"].extend(f"refresh: {err}" for err in refresh["failures"])
                raise _AbortSoak()
            origin_stats_before_recovery = origin_state.snapshot_stats()
            origin_state.set_mode("recovery")
            stop_processes(keep_coordinator=True)
            if not clean_shutdown:
                raise _AbortSoak()
        finally:
            with worker_log_1.open(encoding="utf-8", errors="replace") as log:
                ktls_check = verify_worker_ktls_transfers(
                    log, args.mode, warmup_bytes=load_log_offset, load_end=load_end
                )
            report["ktls_transfers"] = ktls_check
            report["failures"].extend(f"ktls transfer check: {err}" for err in ktls_check["errors"])

        # Phase 3: Recover the full refreshed set from disk.
        if before_recovery_restart is not None:
            before_recovery_restart(cache_dir)

        start_phase("phase2-recovery", recovery=True)
        recovery = verify_persisted_state_recovery(
            ports["gateway"], recovery_targets, deleted_entries, retries=20,
            timeout_s=args.request_timeout_seconds,
        )
        final_origin_stats = origin_state.snapshot_stats()
        report["origin_stats"] = final_origin_stats
        rec_delta = diff_origin_stats(origin_stats_before_recovery, final_origin_stats)
        rec_gets = rec_delta.get("recovery_known_good_origin_gets", 0)
        rec_heads = rec_delta.get("recovery_known_good_origin_heads", 0)
        recovery["known_good_origin_gets"] = rec_gets
        recovery["known_good_origin_heads"] = rec_heads
        if rec_gets > 0:
            recovery["passed"] = False
            recovery["failures"].append(
                f"zero-refetch violated: {rec_gets} known-good origin GET requests occurred during recovery"
            )
        report["recovery"] = recovery
        if not recovery["passed"]:
            report["failures"].extend(f"recovery: {err}" for err in recovery["failures"])

    except _AbortSoak:
        pass
    except Exception as exc:  # noqa: BLE001 - capture top-level harness error in report
        report["failures"].append(f"harness error: {type(exc).__name__}: {exc}")
    finally:
        stop_processes()
        origin_server.shutdown()
        origin_server.server_close()
        for log_file in open_logs:
            try:
                log_file.close()
            except OSError:
                pass

    report["passed"] = len(report["failures"]) == 0
    report["state"]["clean_shutdown"] = clean_shutdown
    if state_ctx is not None and state_dir_path is not None:
        finished_at = _utc_now()
        healthy = report["passed"] and clean_shutdown
        history = (
            state_ctx["run_history"]
            + [
                {
                    "run_id": state_ctx["run_id"],
                    "generation": state_ctx["generation"],
                    "mode": args.mode,
                    "fault_profile": args.fault_profile,
                    "started_at": run_started_at,
                    "finished_at": finished_at,
                    "resumed": state_ctx["resumed"],
                    "passed": report["passed"],
                    "clean_shutdown": clean_shutdown,
                    "active_objects": len(active_entries),
                    "deleted_objects": len(deleted_entries),
                }
            ]
        )[-STATE_MAX_HISTORY:]
        manifest = build_manifest(
            healthy=healthy,
            status="healthy" if healthy else "unhealthy",
            clean_stop=clean_shutdown,
            reason=None if healthy else "; ".join(report["failures"][:3]),
            updated_at=finished_at,
            history=history,
        )
        write_state_manifest(state_dir_path, manifest)
        report["state"].update(
            persisted_objects=len(manifest["objects"]),
            persisted_deleted_objects=len(manifest["deleted_objects"]),
            manifest_healthy=healthy,
            state_lineage={
                "state_id": state_ctx["state_id"],
                "generation": state_ctx["generation"],
                "created_at": state_ctx["created_at"],
                "updated_at": finished_at,
                "last_run_id": state_ctx["run_id"],
                "parent_run_id": state_ctx["parent_run_id"],
                "run_count": len(history),
                "recent_runs": history[-10:],
            },
        )
    write_reports(output_dir, report)
    return report


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--mode",
        choices=("native", "tokio"),
        required=True,
        help="Explicit data-plane/origin runtime mode (native enforces fail-if-fallback)",
    )
    parser.add_argument(
        "--origin-scheme",
        choices=("auto", "https", "http"),
        default="auto",
        help="Origin transport scheme (auto uses https for native and http for tokio; native rejects http)",
    )
    parser.add_argument(
        "--bin-dir",
        default="target/debug",
        help="Directory containing talon-coordinator, talon-worker, and talon-gateway",
    )
    parser.add_argument(
        "--duration-seconds",
        type=float,
        default=15.0,
        help="Duration of the open-loop fault-injection soak phase",
    )
    parser.add_argument(
        "--target-rps",
        type=float,
        default=20.0,
        help="Target open-loop arrival rate (requests per second)",
    )
    parser.add_argument(
        "--arrival-pattern",
        choices=("poisson", "fixed"),
        default="poisson",
        help="Open-loop inter-arrival schedule",
    )
    parser.add_argument(
        "--max-concurrency",
        type=int,
        default=32,
        help="Bounded worker pool concurrency for open-loop dispatch",
    )
    parser.add_argument(
        "--workload-profile",
        choices=("auto", "smoke", "soak"),
        default="auto",
        help="Auto uses soak at 1800+ seconds with at least two cache turnovers of clean churn",
    )
    parser.add_argument(
        "--fault-profile",
        choices=tuple(FAULT_PROFILES.keys()),
        default="chaos",
        help="Programmable S3 origin fault-injection profile",
    )
    parser.add_argument(
        "--request-timeout-seconds",
        type=float,
        default=10.0,
        help="Per-request HTTP client timeout during soak",
    )
    parser.add_argument(
        "--max-rss-growth-mib",
        type=float,
        default=256.0,
        help="Maximum allowed worker RSS growth over baseline during soak (MiB)",
    )
    parser.add_argument(
        "--max-fd-count",
        type=int,
        default=512,
        help="Maximum allowed open file descriptors on the worker process",
    )
    parser.add_argument(
        "--seed",
        type=int,
        default=1337,
        help="Deterministic PRNG seed for fault and arrival scheduling",
    )
    parser.add_argument(
        "--output-dir",
        default=None,
        help="Directory for report.json, summary.md, logs, and temporary cache",
    )
    parser.add_argument(
        "--state-dir",
        default=None,
        help="Persistent directory for Talon cache and manifest.json across runs",
    )
    parser.add_argument(
        "--resume",
        action="store_true",
        help="Resume from --state-dir (initializes if empty; fails if corrupt/unhealthy)",
    )
    parser.add_argument(
        "--reset-state",
        action="store_true",
        help="Clear and reinitialize --state-dir from scratch (mutually exclusive with --resume)",
    )
    parser.add_argument(
        "--recovery-max-objects",
        type=int,
        default=128,
        help="Maximum inherited tombstones verified on --resume (0 verifies all)",
    )
    parser.add_argument(
        "--state-max-objects",
        type=int,
        default=64,
        help="Maximum generation-scoped active objects retained in --state-dir",
    )
    args = parser.parse_args(argv)
    if args.max_concurrency <= 0:
        parser.error("--max-concurrency must be positive")
    if not math.isfinite(args.request_timeout_seconds) or args.request_timeout_seconds <= 0:
        parser.error("--request-timeout-seconds must be finite and positive")
    if args.max_fd_count <= 0:
        parser.error("--max-fd-count must be positive")
    if not math.isfinite(args.max_rss_growth_mib) or args.max_rss_growth_mib <= 0:
        parser.error("--max-rss-growth-mib must be finite and positive")
    state_errors = validate_state_options(
        args.state_dir, args.resume, args.reset_state, args.recovery_max_objects, args.state_max_objects
    )
    try:
        workload_profile(args.workload_profile, args.duration_seconds, args.target_rps)
    except ValueError as exc:
        parser.error(str(exc))
    if state_errors:
        parser.error("; ".join(state_errors))
    return args


def main(argv: list[str] | None = None) -> int:
    args = parse_args(argv)
    report = run_soak(args)
    print(render_markdown_summary(report), flush=True)
    return 0 if report["passed"] else 1


if __name__ == "__main__":
    raise SystemExit(main())
