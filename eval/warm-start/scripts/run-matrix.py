#!/usr/bin/env python3
"""Run the hello-world VM warm-start matrix.

The timed interval is target-specific by design: setup, service startup, VM
template creation, and snapshot creation are excluded, while each runtime's
native warm activation path is included.
"""

from __future__ import annotations

import argparse
import csv
import http.client
import json
import os
import shutil
import signal
import socket
import statistics
import struct
import subprocess
import sys
import time
import uuid
from dataclasses import dataclass
from pathlib import Path
from typing import Callable


EXP_ROOT = Path(__file__).resolve().parents[1]
EVAL_ROOT = EXP_ROOT.parent
REPO_ROOT = EVAL_ROOT.parent
sys.path.insert(0, str(EVAL_ROOT))

from common import hello_matrix as matrix  # noqa: E402


DANDELION_READY_PATTERN = "Server start with features"
DANDELION_ENDPOINT = "/hot/compute"
DANDELION_FUNCTION = "hello"
DANDELION_HELLO_BINARY = matrix.REPO_ROOT / "deps/dandelion/machine_interface/tests/data/test_elf_kvm_x86_64_basic"


@dataclass
class WarmConfig:
    out_dir: Path
    guest_mem_mib: int
    vcpus: int
    iterations: int
    warmup: int
    prime: int
    boot_timeout_s: float
    cooldown_s: float
    build: bool
    require_all: bool
    ch_restore_mode: str


@dataclass
class WarmTarget:
    name: str
    description: str
    run: Callable[[WarmConfig, Path], dict]


class UnixHTTPConnection(http.client.HTTPConnection):
    def __init__(self, socket_path: Path, timeout: float):
        super().__init__("localhost", timeout=timeout)
        self.socket_path = str(socket_path)

    def connect(self) -> None:
        sock = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
        sock.settimeout(self.timeout)
        sock.connect(self.socket_path)
        self.sock = sock


def launch_config(cfg: WarmConfig) -> matrix.RunConfig:
    return matrix.RunConfig(
        out_dir=cfg.out_dir,
        guest_mem_mib=cfg.guest_mem_mib,
        vcpus=cfg.vcpus,
        samples=1,
        interval_s=0.0,
        steady_wait_s=0.0,
        boot_timeout_s=cfg.boot_timeout_s,
        build=cfg.build,
        require_all=cfg.require_all,
    )


def wait_unix_socket(path: Path, timeout_s: float, process: subprocess.Popen | None = None) -> None:
    deadline = time.monotonic() + timeout_s
    while time.monotonic() < deadline:
        if process is not None and process.poll() is not None:
            raise matrix.TargetFailed(f"process exited before unix socket was ready: code={process.returncode}; socket={path}")
        if path.exists():
            try:
                with socket.socket(socket.AF_UNIX, socket.SOCK_STREAM) as sock:
                    sock.settimeout(0.2)
                    sock.connect(str(path))
                    return
            except OSError:
                pass
        time.sleep(0.005)
    raise matrix.TargetFailed(f"unix socket did not become ready within {timeout_s}s: {path}")


def unix_api_json(
    socket_path: Path,
    method: str,
    path: str,
    body: dict | None = None,
    *,
    timeout_s: float,
    ok: set[int] | None = None,
) -> tuple[int, bytes]:
    ok = ok or {200, 204}
    conn = UnixHTTPConnection(socket_path, timeout_s)
    payload = json.dumps(body).encode() if body is not None else None
    headers = {"Accept": "application/json"}
    if payload is not None:
        headers["Content-Type"] = "application/json"
    conn.request(method, path, body=payload, headers=headers)
    response = conn.getresponse()
    response_body = response.read()
    conn.close()
    if response.status not in ok:
        raise matrix.TargetFailed(
            f"{method} {path} over {socket_path} returned HTTP {response.status}: {response_body[-512:]!r}"
        )
    return response.status, response_body


def wait_marker(paths: list[Path], cfg: WarmConfig, process: subprocess.Popen | None = None) -> tuple[str, int]:
    deadline = time.monotonic() + cfg.boot_timeout_s
    while time.monotonic() < deadline:
        if process is not None and process.poll() is not None:
            text = "\n".join(matrix.read_small(path) for path in paths)
            raise matrix.TargetFailed(
                f"process exited before readiness marker; code={process.returncode}; output={text[-512:]}"
            )
        for path in paths:
            text = matrix.read_small(path)
            if matrix.READY_MARKER in text:
                return f"marker:{path.name}", time.monotonic_ns()
        time.sleep(0.002)
    raise matrix.TargetFailed(f"did not see {matrix.READY_MARKER!r} within {cfg.boot_timeout_s}s")


def terminate_process_group(proc: subprocess.Popen) -> None:
    try:
        os.killpg(os.getpgid(proc.pid), signal.SIGTERM)
    except ProcessLookupError:
        return
    try:
        proc.wait(timeout=10)
    except subprocess.TimeoutExpired:
        try:
            os.killpg(os.getpgid(proc.pid), signal.SIGKILL)
        except ProcessLookupError:
            pass
        proc.wait(timeout=10)


def free_tcp_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
        sock.bind(("127.0.0.1", 0))
        return int(sock.getsockname()[1])


def bson_doc(elements: list[bytes]) -> bytes:
    doc = bytearray(b"\0\0\0\0")
    for element in elements:
        doc.extend(element)
    doc.append(0)
    doc[0:4] = struct.pack("<i", len(doc))
    return bytes(doc)


def bson_cstring(value: str) -> bytes:
    return value.encode() + b"\0"


def bson_string(key: str, value: str) -> bytes:
    raw = value.encode() + b"\0"
    return b"\x02" + bson_cstring(key) + struct.pack("<i", len(raw)) + raw


def bson_i64(key: str, value: int) -> bytes:
    return b"\x12" + bson_cstring(key) + struct.pack("<q", value)


def bson_array(key: str, values: list[bytes] | None = None) -> bytes:
    return b"\x04" + bson_cstring(key) + bson_doc(values or [])


def dandelion_hello_request() -> bytes:
    return bson_doc([bson_string("name", DANDELION_FUNCTION), bson_array("sets")])


def dandelion_register_request() -> bytes:
    return bson_doc(
        [
            bson_string("name", DANDELION_FUNCTION),
            bson_i64("context_size", 33_554_432),
            bson_string("engine_type", "Kvm"),
            bson_string("local_path", str(DANDELION_HELLO_BINARY)),
            bson_array("binary"),
            bson_array("input_sets"),
            bson_array("output_sets"),
        ]
    )


def start_dandelion_service(cfg: WarmConfig, target_dir: Path) -> tuple[subprocess.Popen, int, dict]:
    binary = matrix.REPO_ROOT / "deps/dandelion/target/release/dandelion_server"
    if not binary.exists():
        raise matrix.SkipTarget("Dandelion server not built; rerun with --build")
    if not DANDELION_HELLO_BINARY.exists():
        raise matrix.SkipTarget(f"Dandelion KVM hello binary missing: {DANDELION_HELLO_BINARY}")

    port = free_tcp_port()
    stdout_path = target_dir / "dandelion-service.stdout.log"
    stdout = open(stdout_path, "wb")
    cmd = [
        str(binary),
        "--folder-path",
        str(target_dir / "state"),
        "--port",
        str(port),
        "--total-cores",
        "1",
        "--test-mode",
        "single-core",
    ]
    if shutil.which("taskset"):
        cmd = ["taskset", "-c", "0"] + cmd

    service_start_ns = time.monotonic_ns()
    proc = subprocess.Popen(
        cmd,
        cwd=matrix.REPO_ROOT / "deps/dandelion/server",
        stdout=stdout,
        stderr=subprocess.STDOUT,
        start_new_session=True,
    )
    stdout.close()

    deadline = time.monotonic() + cfg.boot_timeout_s
    while time.monotonic() < deadline:
        if proc.poll() is not None:
            text = matrix.read_small(stdout_path)
            raise matrix.TargetFailed(
                f"Dandelion service exited before ready; code={proc.returncode}; output={text[-512:]}"
            )
        if DANDELION_READY_PATTERN in matrix.read_small(stdout_path):
            ready_ns = time.monotonic_ns()
            subject = {
                "binary": str(binary),
                "hello_binary": str(DANDELION_HELLO_BINARY),
                "port": port,
                "endpoint": DANDELION_ENDPOINT,
                "function": DANDELION_FUNCTION,
                "service_startup_ns_excluded": ready_ns - service_start_ns,
                "service_log": str(stdout_path),
            }
            return proc, port, subject
        time.sleep(0.002)

    raise matrix.TargetFailed(f"Dandelion service did not emit {DANDELION_READY_PATTERN!r} within {cfg.boot_timeout_s}s")


def dandelion_warm_connection(port: int, timeout_s: float) -> http.client.HTTPConnection:
    conn = http.client.HTTPConnection("127.0.0.1", port, timeout=timeout_s)
    conn.request("GET", "/", headers={"Connection": "keep-alive"})
    response = conn.getresponse()
    response.read()
    if response.status >= 400:
        raise matrix.TargetFailed(f"Dandelion warm connection failed with HTTP {response.status}")
    return conn


def dandelion_post(conn: http.client.HTTPConnection, endpoint: str, body: bytes) -> tuple[int, str]:
    start_ns = time.monotonic_ns()
    conn.request(
        "POST",
        endpoint,
        body=body,
        headers={"Content-Type": "application/bson", "Connection": "keep-alive"},
    )
    response = conn.getresponse()
    response_body = response.read()
    ready_ns = time.monotonic_ns()
    if response.status >= 400:
        raise matrix.TargetFailed(f"Dandelion POST {endpoint} failed with HTTP {response.status}: {response_body[-256:]!r}")
    return ready_ns - start_ns, f"http:{response.status}:{len(response_body)}B"


def dandelion_direct_rows(stdout: str, cfg: WarmConfig) -> list[dict]:
    rows: list[dict] = []
    for line in stdout.splitlines():
        if not line.startswith("DANDELION_KVM_SAMPLE_NS "):
            continue
        fields = {}
        for item in line.split()[1:]:
            key, value = item.split("=", 1)
            fields[key] = value
        row = sample_row(int(fields["iteration"]), fields["warmup"] == "1")
        row["status"] = "ok"
        row["latency_ns"] = int(fields["primary_ns"])
        row["readiness"] = "direct-kvm-cached-load-run"
        row["vm_start_to_engine_end_ns"] = int(fields.get("vm_start_to_engine_end_ns", "0"))
        row["queue_roundtrip_ns"] = int(fields["queue_roundtrip_ns"])
        row["parse_to_engine_end_ns"] = int(fields["parse_to_engine_end_ns"])
        row["load_to_engine_end_ns"] = int(fields["load_to_engine_end_ns"])
        row["engine_ns"] = int(fields["engine_ns"])
        rows.append(row)
    if len(rows) != cfg.iterations:
        raise matrix.TargetFailed(f"Dandelion direct runner emitted {len(rows)} samples, expected {cfg.iterations}")
    return rows


def run_dandelion(cfg: WarmConfig, target_dir: Path) -> dict:
    target_dir.mkdir(parents=True, exist_ok=True)
    runner = matrix.dandelion_kvm_runner()
    if runner is None:
        raise matrix.SkipTarget("Dandelion direct KVM runner not built; rerun with --build")
    guest = matrix.DANDELION_HELLO_BINARY
    if not guest.exists():
        raise matrix.SkipTarget(f"Dandelion KVM hello binary missing: {guest}")

    context_size = cfg.guest_mem_mib * 1024 * 1024
    domain_pool_size = max(1024 * 1024 * 1024, context_size * 4)
    core = min(os.sched_getaffinity(0))
    cmd = [
        str(runner),
        "--mode",
        "warm",
        "--guest",
        str(guest),
        "--iterations",
        str(cfg.iterations),
        "--warmup",
        str(cfg.warmup),
        "--prime",
        str(max(0, cfg.prime)),
        "--context-size",
        str(context_size),
        "--domain-pool-size",
        str(domain_pool_size),
        "--core",
        str(core),
        "--cooldown-us",
        str(int(cfg.cooldown_s * 1_000_000)),
    ]
    timeout = max(cfg.boot_timeout_s, 60.0, (cfg.iterations + cfg.prime) * 0.2)
    proc = subprocess.run(cmd, cwd=target_dir, text=True, capture_output=True, timeout=timeout)
    if proc.returncode != 0:
        raise matrix.TargetFailed(
            f"Dandelion direct KVM runner failed ({proc.returncode})\nstdout:\n{proc.stdout}\nstderr:\n{proc.stderr}"
        )
    rows = dandelion_direct_rows(proc.stdout, cfg)
    (target_dir / "dandelion-direct.stdout.log").write_text(proc.stdout)
    (target_dir / "dandelion-direct.stderr.log").write_text(proc.stderr)
    subject = {
        "runner": str(runner),
        "hello_binary": str(guest),
        "mode": "warm",
        "context_size": context_size,
        "domain_pool_size": domain_pool_size,
        "core": core,
        "prime_iterations_excluded": max(0, cfg.prime),
        "primary_metric": "load_to_engine_end_ns",
        "secondary_metrics": ["queue_roundtrip_ns", "engine_ns"],
    }

    return write_target_result(
        "dandelion",
        WARM_TARGETS["dandelion"].description,
        cfg,
        target_dir,
        rows,
        "direct-kvm-cached-load-run",
        subject=subject,
    )


def run_hyperlight(cfg: WarmConfig, target_dir: Path) -> dict:
    runner = matrix.hyperlight_runner()
    guest = matrix.hyperlight_guest()
    if runner is None or guest is None:
        raise matrix.SkipTarget("Hyperlight runner/guest not built; rerun with --build")

    target_dir.mkdir(parents=True, exist_ok=True)
    stdout_path = target_dir / "hyperlight-warm.stdout.log"
    stderr_path = target_dir / "hyperlight-warm.stderr.log"
    cmd = [
        str(runner),
        "--warm-bench",
        "--iterations",
        str(cfg.iterations),
        "--warmup",
        str(cfg.warmup),
        str(guest),
    ]
    with stdout_path.open("wb") as stdout, stderr_path.open("wb") as stderr:
        proc = subprocess.run(
            cmd,
            cwd=target_dir,
            stdout=stdout,
            stderr=stderr,
            timeout=max(60.0, cfg.boot_timeout_s + cfg.iterations * 5.0),
        )

    rows: list[dict] = []
    for line in matrix.read_small(stdout_path, limit=8 * 1024 * 1024).splitlines():
        if not line.startswith("WARM_SAMPLE_NS "):
            continue
        parts = line.split()
        if len(parts) != 4:
            continue
        iteration = int(parts[1])
        row = sample_row(iteration, parts[2] == "1")
        row["status"] = "ok"
        row["latency_ns"] = int(parts[3])
        row["readiness"] = "hyperlight-snapshot-restore-plus-guest-call"
        rows.append(row)

    if proc.returncode != 0:
        rows.append(
            {
                **sample_row(len(rows) + 1, False),
                "status": "failed",
                "reason": f"runner exited {proc.returncode}; see {stdout_path} and {stderr_path}",
            }
        )

    return write_target_result(
        "hyperlight",
        WARM_TARGETS["hyperlight"].description,
        cfg,
        target_dir,
        rows,
        "snapshot-restore-plus-guest-call",
        subject={"runner": str(runner), "guest": str(guest), "stdout": str(stdout_path)},
    )


def start_cloud_template(cfg: WarmConfig, target_dir: Path) -> tuple[Path, dict]:
    binary = matrix.cloud_hypervisor_binary()
    if binary is None:
        raise matrix.SkipTarget("cloud-hypervisor binary not found; rerun with --build")
    kernel = matrix.DEFAULT_KERNEL
    if not kernel.exists():
        raise matrix.SkipTarget(f"Linux PVH kernel not found: {kernel}")

    api = Path(f"/tmp/hf-ws-ch-t-{uuid.uuid4().hex[:10]}.sock")
    serial = target_dir / "template-serial.log"
    event = target_dir / "template-events.jsonl"
    log = target_dir / "template-cloud-hypervisor.log"
    stdout_path = target_dir / "template-vmm.stdout.log"
    snapshot_dir = target_dir / "snapshot"
    snapshot_dir.mkdir(parents=True, exist_ok=True)
    stdout = open(stdout_path, "wb")
    cmd = [
        str(binary),
        "--kernel",
        str(kernel),
        "--initramfs",
        str(matrix.LINUX_INITRAMFS),
        "--cmdline",
        "console=ttyS0 reboot=k panic=1 rdinit=/init",
        "--cpus",
        f"boot={cfg.vcpus}",
        "--memory",
        f"size={cfg.guest_mem_mib}M",
        "--serial",
        f"file={serial}",
        "--console",
        "off",
        "--api-socket",
        f"path={api}",
        "--event-monitor",
        f"path={event}",
        "--log-file",
        str(log),
        "--seccomp",
        "false",
    ]
    proc = subprocess.Popen(cmd, cwd=target_dir, stdout=stdout, stderr=subprocess.STDOUT, start_new_session=True)
    stdout.close()
    try:
        wait_unix_socket(api, cfg.boot_timeout_s, proc)
        wait_marker([serial, stdout_path], cfg, proc)
        unix_api_json(api, "PUT", "/api/v1/vm.pause", timeout_s=cfg.boot_timeout_s)
        unix_api_json(
            api,
            "PUT",
            "/api/v1/vm.snapshot",
            {"destination_url": f"file://{snapshot_dir}"},
            timeout_s=max(cfg.boot_timeout_s, 60.0),
        )
    finally:
        if proc.poll() is None:
            terminate_process_group(proc)
        api.unlink(missing_ok=True)

    return snapshot_dir, {
        "binary": str(binary),
        "kernel": str(kernel),
        "initramfs": str(matrix.LINUX_INITRAMFS),
        "snapshot_dir": str(snapshot_dir),
        "template_serial": str(serial),
        "template_event_monitor": str(event),
    }


def wait_cloud_restored_event(event_path: Path, cfg: WarmConfig, proc: subprocess.Popen) -> int:
    deadline = time.monotonic() + cfg.boot_timeout_s
    while time.monotonic() < deadline:
        if proc.poll() is not None:
            text = matrix.read_small(event_path)
            raise matrix.TargetFailed(f"cloud-hypervisor restore process exited early: code={proc.returncode}; events={text[-512:]}")
        text = matrix.read_small(event_path, limit=1024 * 1024)
        if '"event": "restored"' in text or '"event":"restored"' in text:
            return time.monotonic_ns()
        for line in text.splitlines():
            try:
                event = json.loads(line)
            except json.JSONDecodeError:
                continue
            if event.get("event") == "restored":
                return time.monotonic_ns()
        time.sleep(0.002)
    raise matrix.TargetFailed(f"cloud-hypervisor restore event not seen within {cfg.boot_timeout_s}s")


def run_cloud_hypervisor(cfg: WarmConfig, target_dir: Path) -> dict:
    target_dir.mkdir(parents=True, exist_ok=True)
    snapshot_dir, subject = start_cloud_template(cfg, target_dir)
    binary = Path(subject["binary"])
    rows: list[dict] = []
    for iteration in range(1, cfg.iterations + 1):
        iter_dir = target_dir / f"iter-{iteration:04d}"
        iter_dir.mkdir(parents=True, exist_ok=True)
        api = Path(f"/tmp/hf-ws-ch-r-{uuid.uuid4().hex[:10]}.sock")
        event = iter_dir / "restore-events.jsonl"
        stdout_path = iter_dir / "restore-vmm.stdout.log"
        stdout = open(stdout_path, "wb")
        row = sample_row(iteration, iteration <= cfg.warmup)
        restore_spec = f"source_url=file://{snapshot_dir}"
        if cfg.ch_restore_mode != "copy":
            restore_spec += f",memory_restore_mode={cfg.ch_restore_mode}"
        cmd = [
            str(binary),
            "--api-socket",
            f"path={api}",
            "--event-monitor",
            f"path={event}",
            "--restore",
            restore_spec,
            "--seccomp",
            "false",
        ]
        start_ns = time.monotonic_ns()
        proc = subprocess.Popen(cmd, cwd=iter_dir, stdout=stdout, stderr=subprocess.STDOUT, start_new_session=True)
        stdout.close()
        try:
            wait_cloud_restored_event(event, cfg, proc)
            wait_unix_socket(api, cfg.boot_timeout_s, proc)
            unix_api_json(api, "PUT", "/api/v1/vm.resume", timeout_s=cfg.boot_timeout_s)
            ready_ns = time.monotonic_ns()
            row["status"] = "ok"
            row["latency_ns"] = ready_ns - start_ns
            row["readiness"] = "event-monitor:restored+api:resume"
        except Exception as exc:
            row["status"] = "failed"
            row["reason"] = str(exc)
        finally:
            if proc.poll() is None:
                terminate_process_group(proc)
            api.unlink(missing_ok=True)
        rows.append(row)
        sleep_cooldown(cfg)

    subject["restore_mode"] = cfg.ch_restore_mode
    return write_target_result(
        "cloud-hypervisor",
        WARM_TARGETS["cloud-hypervisor"].description,
        cfg,
        target_dir,
        rows,
        "process-launch-to-restored-event-plus-resume-response",
        subject=subject,
    )


def firecracker_boot_source(kernel: Path, initrd: Path | None, boot_args: str) -> dict:
    source = {"kernel_image_path": str(kernel), "boot_args": boot_args}
    if initrd is not None:
        source["initrd_path"] = str(initrd)
    return source


def start_firecracker_process(binary: Path, api: Path, run_dir: Path, stdout_name: str) -> subprocess.Popen:
    api.unlink(missing_ok=True)
    stdout = open(run_dir / stdout_name, "wb")
    proc = subprocess.Popen(
        [str(binary), "--api-sock", str(api), "--no-seccomp", "--id", f"warm-start-{uuid.uuid4().hex[:8]}"],
        cwd=run_dir,
        stdout=stdout,
        stderr=subprocess.STDOUT,
        start_new_session=True,
    )
    stdout.close()
    return proc


def pause_firecracker(api: Path, cfg: WarmConfig) -> None:
    try:
        unix_api_json(api, "PATCH", "/vm", {"state": "Paused"}, timeout_s=cfg.boot_timeout_s)
    except matrix.TargetFailed:
        unix_api_json(api, "PUT", "/actions", {"action_type": "Pause"}, timeout_s=cfg.boot_timeout_s)


def firecracker_snapshot_load(api: Path, snapshot_path: Path, mem_path: Path, cfg: WarmConfig) -> None:
    body = {
        "snapshot_path": str(snapshot_path),
        "mem_backend": {"backend_path": str(mem_path), "backend_type": "File"},
        "enable_diff_snapshots": False,
        "resume_vm": True,
    }
    try:
        unix_api_json(api, "PUT", "/snapshot/load", body, timeout_s=max(cfg.boot_timeout_s, 60.0))
    except matrix.TargetFailed:
        fallback = {
            "snapshot_path": str(snapshot_path),
            "mem_file_path": str(mem_path),
            "enable_diff_snapshots": False,
            "resume_vm": True,
        }
        unix_api_json(api, "PUT", "/snapshot/load", fallback, timeout_s=max(cfg.boot_timeout_s, 60.0))


def create_firecracker_snapshot(
    cfg: WarmConfig,
    target_dir: Path,
    name: str,
    kernel: Path,
    initrd: Path | None,
    boot_args: str,
    marker_paths: Callable[[Path], list[Path]],
) -> tuple[Path, Path, dict]:
    binary = matrix.firecracker_binary()
    if binary is None:
        raise matrix.SkipTarget("firecracker binary not found; deps/firecracker is absent and no installed binary was found")
    api = Path(f"/tmp/hf-ws-fc-t-{uuid.uuid4().hex[:10]}.sock")
    proc = start_firecracker_process(binary, api, target_dir, f"{name}-template.stdout.log")
    snapshot_path = target_dir / f"{name}.snapshot"
    mem_path = target_dir / f"{name}.mem"
    try:
        wait_unix_socket(api, cfg.boot_timeout_s, proc)
        unix_api_json(api, "PUT", "/boot-source", firecracker_boot_source(kernel, initrd, boot_args), timeout_s=cfg.boot_timeout_s)
        unix_api_json(
            api,
            "PUT",
            "/machine-config",
            {"vcpu_count": cfg.vcpus, "mem_size_mib": cfg.guest_mem_mib, "smt": False, "track_dirty_pages": False},
            timeout_s=cfg.boot_timeout_s,
        )
        unix_api_json(api, "PUT", "/actions", {"action_type": "InstanceStart"}, timeout_s=cfg.boot_timeout_s)
        wait_marker(marker_paths(target_dir), cfg, proc)
        pause_firecracker(api, cfg)
        unix_api_json(
            api,
            "PUT",
            "/snapshot/create",
            {"snapshot_type": "Full", "snapshot_path": str(snapshot_path), "mem_file_path": str(mem_path)},
            timeout_s=max(cfg.boot_timeout_s, 60.0),
        )
    finally:
        if proc.poll() is None:
            terminate_process_group(proc)
        api.unlink(missing_ok=True)

    return snapshot_path, mem_path, {
        "binary": str(binary),
        "kernel": str(kernel),
        "initrd": str(initrd) if initrd is not None else "",
        "snapshot_path": str(snapshot_path),
        "mem_file_path": str(mem_path),
    }


def run_firecracker_snapshot_target(
    target_name: str,
    description: str,
    cfg: WarmConfig,
    target_dir: Path,
    kernel: Path,
    initrd: Path | None,
    boot_args: str,
    marker_paths: Callable[[Path], list[Path]],
) -> dict:
    target_dir.mkdir(parents=True, exist_ok=True)
    snapshot_path, mem_path, subject = create_firecracker_snapshot(
        cfg, target_dir, target_name, kernel, initrd, boot_args, marker_paths
    )
    binary = Path(subject["binary"])
    rows: list[dict] = []
    for iteration in range(1, cfg.iterations + 1):
        iter_dir = target_dir / f"iter-{iteration:04d}"
        iter_dir.mkdir(parents=True, exist_ok=True)
        api = Path(f"/tmp/hf-ws-fc-r-{uuid.uuid4().hex[:10]}.sock")
        row = sample_row(iteration, iteration <= cfg.warmup)
        start_ns = time.monotonic_ns()
        proc = start_firecracker_process(binary, api, iter_dir, f"{target_name}-restore.stdout.log")
        try:
            wait_unix_socket(api, cfg.boot_timeout_s, proc)
            firecracker_snapshot_load(api, snapshot_path, mem_path, cfg)
            row["status"] = "ok"
            row["latency_ns"] = time.monotonic_ns() - start_ns
            row["readiness"] = "snapshot-load-api-response"
        except Exception as exc:
            row["status"] = "failed"
            row["reason"] = str(exc)
        finally:
            if proc.poll() is None:
                terminate_process_group(proc)
            api.unlink(missing_ok=True)
        rows.append(row)
        sleep_cooldown(cfg)

    return write_target_result(
        target_name,
        description,
        cfg,
        target_dir,
        rows,
        "process-launch-to-snapshot-load-response",
        subject=subject,
    )


def run_firecracker(cfg: WarmConfig, target_dir: Path) -> dict:
    kernel = matrix.DEFAULT_KERNEL
    if not kernel.exists():
        raise matrix.SkipTarget(f"Linux kernel not found: {kernel}")
    return run_firecracker_snapshot_target(
        "firecracker",
        WARM_TARGETS["firecracker"].description,
        cfg,
        target_dir,
        kernel,
        matrix.LINUX_INITRAMFS,
        "console=ttyS0 reboot=k panic=1 pci=off rdinit=/init",
        lambda root: [root / "firecracker-template.stdout.log"],
    )


def run_unikraft_firecracker(cfg: WarmConfig, target_dir: Path) -> dict:
    kernel = matrix.ensure_unikraft_kernel("firecracker")
    return run_firecracker_snapshot_target(
        "unikraft-firecracker",
        WARM_TARGETS["unikraft-firecracker"].description,
        cfg,
        target_dir,
        kernel,
        None,
        "console=ttyS0 reboot=k panic=1",
        lambda root: [root / "unikraft-firecracker-template.stdout.log"],
    )


def run_hyperflux_existing(cfg: WarmConfig, target_dir: Path) -> dict:
    target_dir.mkdir(parents=True, exist_ok=True)
    stdout_path = target_dir / "bench-vm-warm-startup.stdout.log"
    stderr_path = target_dir / "bench-vm-warm-startup.stderr.log"
    root = REPO_ROOT / "results/vm-warm-startup"
    before = set(root.glob("*")) if root.exists() else set()

    env = os.environ.copy()
    env.update(
        {
            "ITERATIONS": str(cfg.iterations),
            "WARMUP": str(cfg.warmup),
            "POOL_PRIME": str(cfg.prime),
            "VCPUS": str(cfg.vcpus),
            "MEMORY_MB": str(cfg.guest_mem_mib),
            "SKIP_BUILD": "0" if cfg.build else "1",
            "SKIP_SETUP": "0",
        }
    )
    with stdout_path.open("wb") as stdout, stderr_path.open("wb") as stderr:
        proc = subprocess.run(
            [str(REPO_ROOT / "bench/vm-warm-startup/run.sh")],
            cwd=REPO_ROOT,
            env=env,
            stdout=stdout,
            stderr=stderr,
            timeout=max(180.0, cfg.boot_timeout_s * max(cfg.iterations, 1) + 180.0),
        )

    rows: list[dict] = []
    result = {
        "target": "hyperflux",
        "description": WARM_TARGETS["hyperflux"].description,
        "status": "unknown",
        "measurement": "bench/vm-warm-startup boot_latency_ns",
        "config": config_json(cfg),
        "started_at_unix_ns": time.time_ns(),
        "subject": {"script": str(REPO_ROOT / "bench/vm-warm-startup/run.sh")},
    }
    if proc.returncode != 0:
        result["status"] = "failed"
        result["reason"] = f"bench/vm-warm-startup/run.sh exited {proc.returncode}; see {stdout_path} and {stderr_path}"
        write_samples_csv(target_dir / "samples.csv", rows)
        (target_dir / "result.json").write_text(json.dumps(result, indent=2, sort_keys=True) + "\n")
        return result

    after = set(root.glob("*")) if root.exists() else set()
    candidates = sorted(after - before, key=lambda path: path.stat().st_mtime, reverse=True)
    external_dir = candidates[0] if candidates else newest_dir(root)
    raw_values: list[int] = []
    if external_dir is not None:
        raw_path = external_dir / "raw_ns.txt"
        if raw_path.exists():
            raw_values = [int(line.strip()) for line in raw_path.read_text().splitlines() if line.strip()]
            shutil.copy2(raw_path, target_dir / "raw_ns.txt")
        for name in ["raw_metrics.json", "metadata.env", "noncanonical_metrics.json", "analysis.json", "analysis.md"]:
            source = external_dir / name
            if source.exists():
                shutil.copy2(source, target_dir / name)
        result["external_result_dir"] = str(external_dir)

    for index, latency in enumerate(raw_values, start=1):
        row = sample_row(cfg.warmup + index, False)
        row["status"] = "ok"
        row["latency_ns"] = latency
        row["readiness"] = "hf-ctl-bench-warm-metrics"
        rows.append(row)

    write_samples_csv(target_dir / "samples.csv", rows)
    if raw_values:
        result["status"] = "ok"
        result["summary"] = summarize(raw_values, cfg, errors=0)
    else:
        result["status"] = "failed"
        result["reason"] = "bench/vm-warm-startup completed but no raw_ns.txt values were found"
    result["finished_at_unix_ns"] = time.time_ns()
    (target_dir / "result.json").write_text(json.dumps(result, indent=2, sort_keys=True) + "\n")
    return result


def unsupported_runner(name: str, reason: str, measurement: str = "native-warm-start-unavailable") -> Callable[[WarmConfig, Path], dict]:
    def run(cfg: WarmConfig, target_dir: Path) -> dict:
        target_dir.mkdir(parents=True, exist_ok=True)
        result = {
            "target": name,
            "description": WARM_TARGETS[name].description,
            "status": "unsupported",
            "reason": reason,
            "measurement": measurement,
            "config": config_json(cfg),
            "started_at_unix_ns": time.time_ns(),
            "finished_at_unix_ns": time.time_ns(),
        }
        write_samples_csv(target_dir / "samples.csv", [])
        (target_dir / "result.json").write_text(json.dumps(result, indent=2, sort_keys=True) + "\n")
        return result

    return run


def sample_row(iteration: int, warmup: bool) -> dict:
    return {
        "iteration": iteration,
        "warmup": warmup,
        "status": "unknown",
        "latency_ns": "",
        "readiness": "",
        "reason": "",
    }


def sleep_cooldown(cfg: WarmConfig) -> None:
    if cfg.cooldown_s > 0:
        time.sleep(cfg.cooldown_s)


def newest_dir(root: Path) -> Path | None:
    if not root.exists():
        return None
    dirs = [path for path in root.iterdir() if path.is_dir()]
    return max(dirs, key=lambda path: path.stat().st_mtime) if dirs else None


def write_target_result(
    name: str,
    description: str,
    cfg: WarmConfig,
    target_dir: Path,
    rows: list[dict],
    measurement: str,
    subject: dict | None = None,
) -> dict:
    target_dir.mkdir(parents=True, exist_ok=True)
    write_samples_csv(target_dir / "samples.csv", rows)
    included = [int(row["latency_ns"]) for row in rows if row["status"] == "ok" and not row["warmup"] and row["latency_ns"] != ""]
    errors = sum(1 for row in rows if row["status"] != "ok")
    result = {
        "target": name,
        "description": description,
        "status": "ok" if included and errors == 0 else "failed",
        "measurement": measurement,
        "config": config_json(cfg),
        "started_at_unix_ns": time.time_ns(),
        "finished_at_unix_ns": time.time_ns(),
        "samples": rows,
    }
    if subject is not None:
        result["subject"] = subject
    if included:
        result["summary"] = summarize(included, cfg, errors)
    else:
        result["reason"] = "no non-warmup warm-start samples collected"
    if errors:
        result["reason"] = f"{errors} iteration(s) failed"
    (target_dir / "result.json").write_text(json.dumps(result, indent=2, sort_keys=True) + "\n")
    return result


def write_samples_csv(path: Path, rows: list[dict]) -> None:
    fieldnames = [
        "iteration",
        "warmup",
        "status",
        "latency_ns",
        "readiness",
        "reason",
        "vm_start_to_engine_end_ns",
        "queue_roundtrip_ns",
        "parse_to_engine_end_ns",
        "load_to_engine_end_ns",
        "engine_ns",
    ]
    with path.open("w", newline="") as f:
        writer = csv.DictWriter(f, fieldnames=fieldnames, extrasaction="ignore")
        writer.writeheader()
        for row in rows:
            writer.writerow(row)


def summarize(values: list[int], cfg: WarmConfig, errors: int) -> dict:
    ordered = sorted(values)
    return {
        "n": len(values),
        "warmup_iterations": cfg.warmup,
        "prime_iterations": cfg.prime,
        "errors": errors,
        "min_ns": ordered[0],
        "max_ns": ordered[-1],
        "mean_ns": int(statistics.mean(ordered)),
        "p50_ns": percentile(ordered, 50),
        "p90_ns": percentile(ordered, 90),
        "p95_ns": percentile(ordered, 95),
        "p99_ns": percentile(ordered, 99),
        "guest_mem_mib": cfg.guest_mem_mib,
        "vcpus": cfg.vcpus,
    }


def percentile(ordered: list[int], pct: int) -> int:
    if not ordered:
        return 0
    rank = (pct / 100.0) * (len(ordered) - 1)
    lo = int(rank)
    hi = min(lo + 1, len(ordered) - 1)
    if lo == hi:
        return ordered[lo]
    frac = rank - lo
    return int(round(ordered[lo] * (1.0 - frac) + ordered[hi] * frac))


def config_json(cfg: WarmConfig) -> dict:
    return {
        "guest_mem_mib": cfg.guest_mem_mib,
        "vcpus": cfg.vcpus,
        "iterations": cfg.iterations,
        "warmup": cfg.warmup,
        "prime": cfg.prime,
        "boot_timeout_s": cfg.boot_timeout_s,
        "cooldown_s": cfg.cooldown_s,
        "build": cfg.build,
        "ch_restore_mode": cfg.ch_restore_mode,
    }


def write_manifest(cfg: WarmConfig, target_names: list[str], results: list[dict]) -> None:
    audit = {name: MEASUREMENT_AUDIT.get(name, {}) for name in target_names}
    manifest = {
        "experiment": "warm-start",
        "repo_root": str(REPO_ROOT),
        "exp_root": str(EXP_ROOT),
        "common_root": str(matrix.EXP_ROOT),
        "created_at_unix_ns": time.time_ns(),
        "config": config_json(cfg),
        "targets": target_names,
        "measurement_audit": audit,
        "results": results,
        "host": matrix.host_facts(),
    }
    cfg.out_dir.mkdir(parents=True, exist_ok=True)
    (cfg.out_dir / "manifest.json").write_text(json.dumps(manifest, indent=2, sort_keys=True) + "\n")
    with (cfg.out_dir / "summary.csv").open("w", newline="") as f:
        fieldnames = [
            "target",
            "status",
            "reason",
            "n",
            "warmup_iterations",
            "prime_iterations",
            "errors",
            "min_ns",
            "mean_ns",
            "p50_ns",
            "p90_ns",
            "p95_ns",
            "p99_ns",
            "max_ns",
            "guest_mem_mib",
            "vcpus",
            "measurement",
        ]
        writer = csv.DictWriter(f, fieldnames=fieldnames, extrasaction="ignore")
        writer.writeheader()
        for result in results:
            row = {key: "" for key in fieldnames}
            row["target"] = result["target"]
            row["status"] = result["status"]
            row["reason"] = result.get("reason", "")
            row["measurement"] = result.get("measurement", "")
            row.update(result.get("summary", {}))
            writer.writerow(row)

    with (cfg.out_dir / "measurement-audit.csv").open("w", newline="") as f:
        fieldnames = [
            "target",
            "native_prewarm",
            "prewarm_scope",
            "app_state_before_timing",
            "fairness_class",
            "boundary",
            "includes",
            "excludes",
            "caveat",
        ]
        writer = csv.DictWriter(f, fieldnames=fieldnames, extrasaction="ignore")
        writer.writeheader()
        for name in target_names:
            row = {key: "" for key in fieldnames}
            row["target"] = name
            row.update(MEASUREMENT_AUDIT.get(name, {}))
            writer.writerow(row)


WARM_TARGETS: dict[str, WarmTarget] = {
    "nanvix": WarmTarget(
        "nanvix",
        "Nanvix snapshot restore is present upstream but the current shared hello/echo guest does not expose the snapshot trigger",
        unsupported_runner(
            "nanvix",
            "Native Nanvix warm restore requires a guest-side snapshot syscall; the shared hello/echo guest used by the matrix does not trigger one.",
        ),
    ),
    "hyperlight": WarmTarget("hyperlight", "Hyperlight KVM sandbox snapshot restore with local no_std hello guest", run_hyperlight),
    "cloud-hypervisor": WarmTarget("cloud-hypervisor", "Cloud Hypervisor snapshot restore of local Linux hello initramfs", run_cloud_hypervisor),
    "kata-dragonball": WarmTarget(
        "kata-dragonball",
        "Kata DragonBall runtime-rs with native warm path unavailable in selected installed config",
        unsupported_runner(
            "kata-dragonball",
            "Selected Kata DragonBall runtime-rs config has no factory/VMCache block; the legacy DragonBall config has factory fields but is not the working cold-start runtime on this host.",
        ),
    ),
    "kata-qemu": WarmTarget(
        "kata-qemu",
        "Kata QEMU installed image config cannot use native template factory",
        unsupported_runner(
            "kata-qemu",
            "Kata QEMU template factory requires initrd=, but the installed config uses image=/opt/kata/share/kata-containers/kata-containers.img.",
        ),
    ),
    "dandelion": WarmTarget("dandelion", "Dandelion direct KVM backend with cached local hello function", run_dandelion),
    "unikraft-qemu": WarmTarget(
        "unikraft-qemu",
        "Unikraft local hello app on QEMU TCG with no wired native warm snapshot path",
        unsupported_runner("unikraft-qemu", "No self-contained native QEMU warm-start adapter is wired for the direct Unikraft QEMU TCG backend."),
    ),
    "unikraft-kvm": WarmTarget(
        "unikraft-kvm",
        "Unikraft local hello app on QEMU KVM with no wired native warm snapshot path",
        unsupported_runner("unikraft-kvm", "No self-contained native QEMU warm-start adapter is wired for the direct Unikraft QEMU KVM backend."),
    ),
    "unikraft-firecracker": WarmTarget(
        "unikraft-firecracker",
        "Unikraft local hello app restored through Firecracker snapshot/load",
        run_unikraft_firecracker,
    ),
    "firecracker": WarmTarget("firecracker", "Firecracker snapshot/load of local Linux hello initramfs", run_firecracker),
    "hyperflux": WarmTarget("hyperflux", "HyperFlux canonical warm-pool path via bench/vm-warm-startup/run.sh", run_hyperflux_existing),
}


MEASUREMENT_AUDIT: dict[str, dict[str, str]] = {
    "nanvix": {
        "native_prewarm": "Nanvix standalone snapshot/restore",
        "prewarm_scope": "not measured",
        "app_state_before_timing": "not measured",
        "fairness_class": "unsupported",
        "boundary": "unsupported for the shared hello guest",
        "includes": "",
        "excludes": "",
        "caveat": "Nanvix supports snapshot restore only when the guest triggers pm::snapshot(); the common echo/hello guest does not.",
    },
    "hyperlight": {
        "native_prewarm": "MultiUseSandbox::snapshot / restore",
        "prewarm_scope": "sandbox plus loaded/evolved guest binary",
        "app_state_before_timing": "guest image is loaded and snapshotted; readiness PrintOutput call is executed inside the timed interval",
        "fairness_class": "app image preloaded, app invocation measured",
        "boundary": "already-created sandbox snapshot to restore+guest PrintOutput call",
        "includes": "snapshot restore in the existing Hyperlight sandbox and hello guest function call",
        "excludes": "host runner process startup, sandbox creation/evolve, snapshot creation, build time",
        "caveat": "The adapter measures restore plus one guest call because the readiness marker is emitted by the guest function.",
    },
    "cloud-hypervisor": {
        "native_prewarm": "Cloud Hypervisor VM snapshot/restore",
        "prewarm_scope": "whole guest VM instance snapshot",
        "app_state_before_timing": "Linux initramfs has already booted and emitted the hello marker before the snapshot",
        "fairness_class": "whole instance prewarmed, app already run",
        "boundary": "new cloud-hypervisor process launch to restored event plus resume API response",
        "includes": "VMM process launch, snapshot restore, event monitor observation, vm.resume API response",
        "excludes": "template VM boot, guest hello marker before snapshot, snapshot creation, build time",
        "caveat": "The restored guest has already emitted the hello marker before snapshot; readiness is the restored event followed by vm.resume response.",
    },
    "kata-dragonball": {
        "native_prewarm": "Kata factory/VMCache if available",
        "prewarm_scope": "not measured",
        "app_state_before_timing": "not measured",
        "fairness_class": "unsupported",
        "boundary": "unsupported in selected runtime-rs config",
        "includes": "",
        "excludes": "",
        "caveat": "The working DragonBall cold path uses runtime-rs; its installed config lacks the native factory/VMCache block.",
    },
    "kata-qemu": {
        "native_prewarm": "Kata QEMU VM template factory",
        "prewarm_scope": "not measured",
        "app_state_before_timing": "not measured",
        "fairness_class": "unsupported",
        "boundary": "unsupported with installed image-backed config",
        "includes": "",
        "excludes": "",
        "caveat": "Kata's template comments require initrd=; the installed config uses a rootfs image.",
    },
    "dandelion": {
        "native_prewarm": "cached Dandelion KVM function object in eval-local direct runner",
        "prewarm_scope": "Dandelion KVM engine thread plus parsed/cached hello function",
        "app_state_before_timing": "hello function is parsed once before timing; each sample loads a fresh KVM context and runs it",
        "fairness_class": "control plane excluded, app image cached, KVM context load/run measured",
        "boundary": "eval-local Dandelion KVM runner internal LoadStart to EngineEnd for a cached hello function",
        "includes": "Dandelion KVM context load, KVM memory attach/vCPU init/run, and KVM engine completion",
        "excludes": "Dandelion HTTP frontend, BSON deserialization, dispatcher channel, work queue roundtrip, response serialization, function parse/cache priming, server startup, build time",
        "caveat": "The runner starts Dandelion's KVM engine thread before measurement, matching Dandelion's persistent-engine design; samples also retain queue_roundtrip_ns and engine_ns as secondary columns.",
    },
    "unikraft-qemu": {
        "native_prewarm": "none wired",
        "prewarm_scope": "not measured",
        "app_state_before_timing": "not measured",
        "fairness_class": "unsupported",
        "boundary": "unsupported",
        "includes": "",
        "excludes": "",
        "caveat": "QEMU save/restore is not yet implemented in this self-contained harness for direct Unikraft QEMU TCG.",
    },
    "unikraft-kvm": {
        "native_prewarm": "none wired",
        "prewarm_scope": "not measured",
        "app_state_before_timing": "not measured",
        "fairness_class": "unsupported",
        "boundary": "unsupported",
        "includes": "",
        "excludes": "",
        "caveat": "QEMU save/restore is not yet implemented in this self-contained harness for direct Unikraft QEMU KVM.",
    },
    "unikraft-firecracker": {
        "native_prewarm": "Firecracker snapshot/load",
        "prewarm_scope": "whole Unikraft guest instance snapshot",
        "app_state_before_timing": "Unikraft hello kernel has already booted and emitted the hello marker before the snapshot",
        "fairness_class": "whole instance prewarmed, app already run",
        "boundary": "new Firecracker process launch to snapshot/load response",
        "includes": "Firecracker process launch, API socket readiness, snapshot load, resume_vm=true",
        "excludes": "Unikraft template boot, hello marker before snapshot, snapshot creation, build time",
        "caveat": "The restored Unikraft guest has already emitted the hello marker before snapshot; readiness is snapshot/load completion.",
    },
    "firecracker": {
        "native_prewarm": "Firecracker snapshot/load",
        "prewarm_scope": "whole guest microVM instance snapshot",
        "app_state_before_timing": "Linux initramfs has already booted and emitted the hello marker before the snapshot",
        "fairness_class": "whole instance prewarmed, app already run",
        "boundary": "new Firecracker process launch to snapshot/load response",
        "includes": "Firecracker process launch, API socket readiness, snapshot load, resume_vm=true",
        "excludes": "template VM boot, guest hello marker before snapshot, snapshot creation, build time",
        "caveat": "The restored Linux guest has already emitted the hello marker before snapshot; readiness is snapshot/load completion.",
    },
    "hyperflux": {
        "native_prewarm": "Fluxion warm VM pool",
        "prewarm_scope": "VM infrastructure shell only",
        "app_state_before_timing": "guest ELF is read, loaded into VM memory, and booted again in each measured iteration",
        "fairness_class": "infra prewarmed, app load and boot measured",
        "boundary": "bench/vm-warm-startup canonical boot_latency_ns for warm-pool hits",
        "includes": "warm_pool.acquire, boot_warm, persistent vCPU thread wake, guest boot-complete metrics",
        "excludes": "kFlux load, Fluxion startup, pool priming, build time, non-canonical warm-pool misses",
        "caveat": "Delegates to the existing canonical benchmark and consumes raw boot_latency_ns.",
    },
}


def parse_targets(raw: str) -> list[str]:
    if raw == "all":
        return list(WARM_TARGETS.keys())
    names = [name.strip() for name in raw.split(",") if name.strip()]
    unknown = sorted(set(names) - set(WARM_TARGETS))
    if unknown:
        raise SystemExit(f"unknown targets: {', '.join(unknown)}")
    return names


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--targets", default="all", help="comma-separated target list or all")
    parser.add_argument("--out", type=Path, default=EXP_ROOT / "results/latest")
    parser.add_argument("--guest-mem-mib", type=int, default=128)
    parser.add_argument("--vcpus", type=int, default=1)
    parser.add_argument("--iterations", type=int, default=10)
    parser.add_argument("--warmup", type=int, default=2)
    parser.add_argument("--prime", type=int, default=3, help="pre-measurement priming iterations where the native mechanism uses them")
    parser.add_argument("--boot-timeout", type=float, default=60.0)
    parser.add_argument("--cooldown", type=float, default=0.2)
    parser.add_argument("--ch-restore-mode", choices=["copy", "ondemand"], default="copy")
    parser.add_argument("--build", action="store_true", help="build missing local assets from source")
    parser.add_argument("--require-all", action="store_true", help="exit nonzero if any target skips, fails, or is unsupported")
    parser.add_argument("--list-targets", action="store_true")
    args = parser.parse_args()

    if args.list_targets:
        for name, target in WARM_TARGETS.items():
            print(f"{name}\t{target.description}")
        return 0

    target_names = parse_targets(args.targets)
    cfg = WarmConfig(
        out_dir=args.out.resolve(),
        guest_mem_mib=args.guest_mem_mib,
        vcpus=args.vcpus,
        iterations=args.iterations,
        warmup=args.warmup,
        prime=args.prime,
        boot_timeout_s=args.boot_timeout,
        cooldown_s=args.cooldown,
        build=args.build,
        require_all=args.require_all,
        ch_restore_mode=args.ch_restore_mode,
    )

    if cfg.warmup >= cfg.iterations:
        raise SystemExit("--warmup must be smaller than --iterations")

    matrix.build_common_assets()
    build_targets = set(target_names) & {"cloud-hypervisor", "hyperlight", "dandelion", "unikraft-firecracker"}
    matrix.build_optional_assets(launch_config(cfg), build_targets)

    if cfg.out_dir.exists():
        shutil.rmtree(cfg.out_dir)
    cfg.out_dir.mkdir(parents=True)

    results = []
    for name in target_names:
        target = WARM_TARGETS[name]
        target_dir = cfg.out_dir / name
        print(f"[warm-start] running {name}", flush=True)
        try:
            result = target.run(cfg, target_dir)
        except matrix.SkipTarget as exc:
            target_dir.mkdir(parents=True, exist_ok=True)
            result = {"target": name, "description": target.description, "status": "skipped", "reason": str(exc)}
            (target_dir / "result.json").write_text(json.dumps(result, indent=2, sort_keys=True) + "\n")
        except Exception as exc:
            target_dir.mkdir(parents=True, exist_ok=True)
            result = {"target": name, "description": target.description, "status": "failed", "reason": str(exc)}
            (target_dir / "result.json").write_text(json.dumps(result, indent=2, sort_keys=True) + "\n")
        results.append(result)
        print(f"[warm-start] {name}: {result['status']}", flush=True)
        if result["status"] != "ok" and result.get("reason"):
            print(f"  {result['reason']}", flush=True)

    write_manifest(cfg, target_names, results)
    if cfg.require_all and any(result["status"] != "ok" for result in results):
        return 2
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
