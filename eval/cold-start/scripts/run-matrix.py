#!/usr/bin/env python3
"""Run the hello-world VM cold-start matrix."""

from __future__ import annotations

import argparse
import csv
import http.client
import json
import os
import shutil
import signal
import statistics
import subprocess
import socket
import struct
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
DANDELION_ENDPOINT = "/cold/compute"
DANDELION_FUNCTION = "hello"
DANDELION_HELLO_BINARY = matrix.REPO_ROOT / "deps/dandelion/machine_interface/tests/data/test_elf_kvm_x86_64_basic"


@dataclass
class ColdConfig:
    out_dir: Path
    guest_mem_mib: int
    vcpus: int
    iterations: int
    warmup: int
    boot_timeout_s: float
    cooldown_s: float
    build: bool
    require_all: bool


@dataclass
class ColdTarget:
    name: str
    description: str
    run: Callable[[ColdConfig, Path], dict]


def launch_config(cfg: ColdConfig) -> matrix.RunConfig:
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


def wait_ready(subject: matrix.Subject, cfg: ColdConfig) -> tuple[str, int]:
    patterns = [matrix.READY_MARKER]
    if not subject.marker_paths:
        raise matrix.TargetFailed(f"{subject.name} has no cold-start readiness marker")

    deadline = time.monotonic() + cfg.boot_timeout_s
    while time.monotonic() < deadline:
        if subject.process is not None and subject.process.poll() is not None:
            text = "\n".join(matrix.read_small(path) for path in subject.marker_paths)
            raise matrix.TargetFailed(
                f"{subject.name} exited before readiness marker; code={subject.process.returncode}; output={text[-512:]}"
            )
        for path in subject.marker_paths:
            text = matrix.read_small(path)
            if any(pattern in text for pattern in patterns):
                return f"marker:{path.name}", time.monotonic_ns()
        time.sleep(0.002)
    raise matrix.TargetFailed(f"{subject.name} did not emit one of {patterns!r} within {cfg.boot_timeout_s}s")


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


def bson_binary(key: str, value: bytes) -> bytes:
    return b"\x05" + bson_cstring(key) + struct.pack("<i", len(value)) + b"\x00" + value


def bson_array(key: str, values: list[bytes] | None = None) -> bytes:
    return b"\x04" + bson_cstring(key) + bson_doc(values or [])


def dandelion_hello_request() -> bytes:
    return bson_doc(
        [
            bson_string("name", DANDELION_FUNCTION),
            bson_array("sets"),
        ]
    )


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


def start_dandelion_service(cfg: ColdConfig, target_dir: Path) -> tuple[subprocess.Popen, int, Path, dict]:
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
        "--folder-path", str(target_dir / "state"),
        "--port", str(port),
        "--total-cores", "1",
        "--test-mode", "single-core",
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
            return proc, port, stdout_path, subject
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


def register_dandelion_hello(conn: http.client.HTTPConnection, body: bytes) -> int:
    start_ns = time.monotonic_ns()
    conn.request(
        "POST",
        "/register/function",
        body=body,
        headers={"Content-Type": "application/bson", "Connection": "keep-alive"},
    )
    response = conn.getresponse()
    response_body = response.read()
    end_ns = time.monotonic_ns()
    if response.status >= 400:
        raise matrix.TargetFailed(
            f"Dandelion function registration failed with HTTP {response.status}: {response_body[-256:]!r}"
        )
    return end_ns - start_ns


def invoke_dandelion_cold(conn: http.client.HTTPConnection, body: bytes) -> tuple[int, str]:
    start_ns = time.monotonic_ns()
    conn.request(
        "POST",
        DANDELION_ENDPOINT,
        body=body,
        headers={"Content-Type": "application/bson", "Connection": "keep-alive"},
    )
    response = conn.getresponse()
    response_body = response.read()
    ready_ns = time.monotonic_ns()
    if response.status >= 400:
        raise matrix.TargetFailed(
            f"Dandelion cold invocation failed with HTTP {response.status}: {response_body[-256:]!r}"
        )
    return ready_ns - start_ns, f"http:{response.status}:{len(response_body)}B"


def dandelion_direct_rows(stdout: str, cfg: ColdConfig) -> list[dict]:
    rows: list[dict] = []
    for line in stdout.splitlines():
        if not line.startswith("DANDELION_KVM_SAMPLE_NS "):
            continue
        fields = {}
        for item in line.split()[1:]:
            key, value = item.split("=", 1)
            fields[key] = value
        row = {
            "iteration": int(fields["iteration"]),
            "warmup": fields["warmup"] == "1",
            "status": "ok",
            "latency_ns": int(fields["primary_ns"]),
            "readiness": "direct-kvm-fresh-vm-vcpu-parse-load-run",
            "reason": "",
            "vm_start_to_engine_end_ns": int(fields.get("vm_start_to_engine_end_ns", fields["primary_ns"])),
            "queue_roundtrip_ns": int(fields["queue_roundtrip_ns"]),
            "parse_to_engine_end_ns": int(fields["parse_to_engine_end_ns"]),
            "load_to_engine_end_ns": int(fields["load_to_engine_end_ns"]),
            "engine_ns": int(fields["engine_ns"]),
        }
        rows.append(row)
    if len(rows) != cfg.iterations:
        raise matrix.TargetFailed(f"Dandelion direct runner emitted {len(rows)} samples, expected {cfg.iterations}")
    return rows


def run_dandelion(cfg: ColdConfig, target_dir: Path) -> dict:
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
        "cold",
        "--guest",
        str(guest),
        "--iterations",
        str(cfg.iterations),
        "--warmup",
        str(cfg.warmup),
        "--context-size",
        str(context_size),
        "--domain-pool-size",
        str(domain_pool_size),
        "--core",
        str(core),
        "--cooldown-us",
        str(int(cfg.cooldown_s * 1_000_000)),
    ]
    timeout = max(cfg.boot_timeout_s, 60.0, cfg.iterations * 0.2)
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
        "mode": "cold",
        "context_size": context_size,
        "domain_pool_size": domain_pool_size,
        "core": core,
        "primary_metric": "vm_start_to_engine_end_ns",
        "secondary_metrics": ["parse_to_engine_end_ns", "queue_roundtrip_ns", "load_to_engine_end_ns", "engine_ns"],
    }

    return write_target_result(
        "dandelion",
        COLD_TARGETS["dandelion"].description,
        cfg,
        target_dir,
        rows,
        "direct-kvm-fresh-vm-vcpu-parse-load-run",
        subject=subject,
    )


def run_process_target(target: matrix.Target, cfg: ColdConfig, target_dir: Path) -> dict:
    rows: list[dict] = []
    run_cfg = launch_config(cfg)
    for iteration in range(1, cfg.iterations + 1):
        iter_dir = target_dir / f"iter-{iteration:04d}"
        if iter_dir.exists():
            shutil.rmtree(iter_dir)
        iter_dir.mkdir(parents=True)
        subject: matrix.Subject | None = None
        row = {
            "iteration": iteration,
            "warmup": iteration <= cfg.warmup,
            "status": "unknown",
            "latency_ns": "",
            "readiness": "",
            "reason": "",
        }
        start_ns = time.monotonic_ns()
        try:
            subject = target.launch(run_cfg, iter_dir)
            readiness, ready_ns = wait_ready(subject, cfg)
            row["status"] = "ok"
            row["latency_ns"] = ready_ns - start_ns
            row["readiness"] = readiness
            row["subject"] = subject.metadata
        except Exception as exc:
            row["status"] = "failed"
            row["reason"] = str(exc)
        finally:
            if subject is not None:
                subject.terminate()
            rows.append(row)
            if cfg.cooldown_s > 0:
                time.sleep(cfg.cooldown_s)

    return write_target_result(target.name, target.description, cfg, target_dir, rows, "host-launch-to-marker")


def run_kata_target(kind: str, cfg_path: Path, runtime: Path, cfg: ColdConfig, target_dir: Path) -> dict:
    target_name = f"kata-{kind}"
    rows: list[dict] = []
    for iteration in range(1, cfg.iterations + 1):
        iter_dir = target_dir / f"iter-{iteration:04d}"
        if iter_dir.exists():
            shutil.rmtree(iter_dir)
        iter_dir.mkdir(parents=True)
        cid = f"cold-start-{kind}-{uuid.uuid4().hex[:10]}"
        stdout_path = iter_dir / "kata-ctr.stdout.log"
        row = {
            "iteration": iteration,
            "warmup": iteration <= cfg.warmup,
            "status": "unknown",
            "latency_ns": "",
            "readiness": "",
            "reason": "",
            "container_id": cid,
            "runtime": str(runtime),
            "config": str(cfg_path),
        }
        proc: subprocess.Popen | None = None
        stdout = None
        start_ns = time.monotonic_ns()
        try:
            if not runtime.exists():
                raise matrix.SkipTarget(f"Kata {kind} runtime shim not found: {runtime}")
            if not cfg_path.exists():
                raise matrix.SkipTarget(f"Kata {kind} config not found: {cfg_path}")
            if not shutil.which("ctr") or not shutil.which("sudo"):
                raise matrix.SkipTarget("ctr and sudo are required for Kata cold-start measurement")

            stdout = open(stdout_path, "wb")
            cmd = [
                "sudo", "-n", "ctr", "run",
                "--rootfs",
                "--runtime", str(runtime),
                "--runtime-config-path", str(cfg_path),
                "--memory-limit", str(cfg.guest_mem_mib * 1024 * 1024),
                str(matrix.OCI_ROOTFS),
                cid,
                "/init",
            ]
            proc = subprocess.Popen(cmd, cwd=iter_dir, stdout=stdout, stderr=subprocess.STDOUT, start_new_session=True)
            subject = matrix.Subject(
                name=target_name,
                process=proc,
                marker_paths=[stdout_path],
                stop=lambda cid=cid: matrix.cleanup_kata_container(cid),
                metadata={"container_id": cid, "runtime": str(runtime), "config": str(cfg_path), "rootfs": str(matrix.OCI_ROOTFS)},
            )
            readiness, ready_ns = wait_ready(subject, cfg)
            row["status"] = "ok"
            row["latency_ns"] = ready_ns - start_ns
            row["readiness"] = readiness
        except Exception as exc:
            row["status"] = "failed"
            row["reason"] = str(exc)
        finally:
            if proc is not None and proc.poll() is None:
                terminate_process_group(proc)
            matrix.cleanup_kata_container(cid)
            if stdout is not None:
                stdout.close()
            rows.append(row)
            if cfg.cooldown_s > 0:
                time.sleep(cfg.cooldown_s)

    description = COLD_TARGETS[target_name].description
    return write_target_result(target_name, description, cfg, target_dir, rows, "ctr-run-attached-to-guest-marker")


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


def run_hyperflux_existing(cfg: ColdConfig, target_dir: Path) -> dict:
    target_dir.mkdir(parents=True, exist_ok=True)
    stdout_path = target_dir / "bench-vm-startup.stdout.log"
    stderr_path = target_dir / "bench-vm-startup.stderr.log"
    before = set((REPO_ROOT / "results/vm-startup").glob("*")) if (REPO_ROOT / "results/vm-startup").exists() else set()

    env = os.environ.copy()
    env.update(
        {
            "ITERATIONS": str(cfg.iterations),
            "WARMUP": str(cfg.warmup),
            "VCPUS": str(cfg.vcpus),
            "MEMORY_MB": str(cfg.guest_mem_mib),
            "SKIP_BUILD": "0" if cfg.build else "1",
            "SKIP_SETUP": "0",
        }
    )
    with stdout_path.open("wb") as stdout, stderr_path.open("wb") as stderr:
        proc = subprocess.run(
            [str(REPO_ROOT / "bench/vm-startup/run.sh")],
            cwd=REPO_ROOT,
            env=env,
            stdout=stdout,
            stderr=stderr,
            timeout=max(120.0, cfg.boot_timeout_s * max(cfg.iterations, 1) + 120.0),
        )

    rows: list[dict] = []
    result = {
        "target": "hyperflux",
        "description": COLD_TARGETS["hyperflux"].description,
        "status": "unknown",
        "measurement": "bench/vm-startup boot_latency_ns",
        "config": config_json(cfg),
        "started_at_unix_ns": time.time_ns(),
        "subject": {"script": str(REPO_ROOT / "bench/vm-startup/run.sh")},
    }
    if proc.returncode != 0:
        result["status"] = "failed"
        result["reason"] = f"bench/vm-startup/run.sh exited {proc.returncode}; see {stdout_path} and {stderr_path}"
        write_samples_csv(target_dir / "samples.csv", rows)
        (target_dir / "result.json").write_text(json.dumps(result, indent=2, sort_keys=True) + "\n")
        return result

    after_root = REPO_ROOT / "results/vm-startup"
    after = set(after_root.glob("*")) if after_root.exists() else set()
    candidates = sorted(after - before, key=lambda path: path.stat().st_mtime, reverse=True)
    external_dir = candidates[0] if candidates else newest_dir(after_root)
    raw_values: list[int] = []
    if external_dir is not None:
        raw_path = external_dir / "raw_ns.txt"
        if raw_path.exists():
            raw_values = [int(line.strip()) for line in raw_path.read_text().splitlines() if line.strip()]
            shutil.copy2(raw_path, target_dir / "raw_ns.txt")
        for name in ["raw_metrics.json", "metadata.env", "analysis.json", "analysis.md"]:
            source = external_dir / name
            if source.exists():
                shutil.copy2(source, target_dir / name)
        result["external_result_dir"] = str(external_dir)

    for index, latency in enumerate(raw_values, start=1):
        rows.append(
            {
                "iteration": cfg.warmup + index,
                "warmup": False,
                "status": "ok",
                "latency_ns": latency,
                "readiness": "hf-ctl-bench-metrics",
                "reason": "",
            }
        )

    write_samples_csv(target_dir / "samples.csv", rows)
    if raw_values:
        result["status"] = "ok"
        result["summary"] = summarize(raw_values, cfg, errors=0)
    else:
        result["status"] = "failed"
        result["reason"] = "bench/vm-startup completed but no raw_ns.txt values were found"
    result["finished_at_unix_ns"] = time.time_ns()
    (target_dir / "result.json").write_text(json.dumps(result, indent=2, sort_keys=True) + "\n")
    return result


def newest_dir(root: Path) -> Path | None:
    if not root.exists():
        return None
    dirs = [path for path in root.iterdir() if path.is_dir()]
    return max(dirs, key=lambda path: path.stat().st_mtime) if dirs else None


def write_target_result(
    name: str,
    description: str,
    cfg: ColdConfig,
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
        result["reason"] = "no non-warmup cold-start samples collected"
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
        "container_id",
        "runtime",
        "config",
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


def summarize(values: list[int], cfg: ColdConfig, errors: int) -> dict:
    ordered = sorted(values)
    return {
        "n": len(values),
        "warmup_iterations": cfg.warmup,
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


def config_json(cfg: ColdConfig) -> dict:
    return {
        "guest_mem_mib": cfg.guest_mem_mib,
        "vcpus": cfg.vcpus,
        "iterations": cfg.iterations,
        "warmup": cfg.warmup,
        "boot_timeout_s": cfg.boot_timeout_s,
        "cooldown_s": cfg.cooldown_s,
        "build": cfg.build,
    }


def write_manifest(cfg: ColdConfig, target_names: list[str], results: list[dict]) -> None:
    audit = {name: MEASUREMENT_AUDIT.get(name, {}) for name in target_names}
    manifest = {
        "experiment": "cold-start",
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
        fieldnames = ["target", "boundary", "includes", "excludes", "caveat"]
        writer = csv.DictWriter(f, fieldnames=fieldnames, extrasaction="ignore")
        writer.writeheader()
        for name in target_names:
            row = {key: "" for key in fieldnames}
            row["target"] = name
            row.update(MEASUREMENT_AUDIT.get(name, {}))
            writer.writerow(row)


def run_common_named(name: str, cfg: ColdConfig, target_dir: Path) -> dict:
    return run_process_target(matrix.TARGETS[name], cfg, target_dir)


def run_kata_qemu(cfg: ColdConfig, target_dir: Path) -> dict:
    runtime = matrix.which([Path("/usr/local/bin/containerd-shim-kata-qemu-v2"), matrix.KATA_DIR / "bin/containerd-shim-kata-qemu-v2"]) or Path("/missing")
    return run_kata_target("qemu", matrix.KATA_DIR / "share/defaults/kata-containers/configuration-qemu.toml", runtime, cfg, target_dir)


def run_kata_dragonball(cfg: ColdConfig, target_dir: Path) -> dict:
    cfg_path, runtime = matrix.select_kata_dragonball()
    return run_kata_target("dragonball", cfg_path, runtime, cfg, target_dir)


COLD_TARGETS: dict[str, ColdTarget] = {
    name: ColdTarget(target.name, target.description, lambda cfg, path, name=name: run_common_named(name, cfg, path))
    for name, target in matrix.TARGETS.items()
}
COLD_TARGETS["kata-qemu"] = ColdTarget("kata-qemu", matrix.TARGETS["kata-qemu"].description, run_kata_qemu)
COLD_TARGETS["kata-dragonball"] = ColdTarget("kata-dragonball", matrix.TARGETS["kata-dragonball"].description, run_kata_dragonball)
COLD_TARGETS["dandelion"] = ColdTarget(
    "dandelion",
    "Dandelion direct KVM backend with uncached local hello function",
    run_dandelion,
)
COLD_TARGETS["hyperflux"] = ColdTarget(
    "hyperflux",
    "HyperFlux canonical cold path via bench/vm-startup/run.sh",
    run_hyperflux_existing,
)

MEASUREMENT_AUDIT: dict[str, dict[str, str]] = {
    "nanvix": {
        "boundary": "nanvixd per-instance launch to echo guest marker",
        "includes": "per-instance nanvixd startup, guest program startup, host marker polling",
        "excludes": "build time",
        "caveat": "Nanvix is exposed as a per-app nanvixd invocation in the vendored tree, not a persistent service.",
    },
    "hyperlight": {
        "boundary": "local adapter launch to Hyperlight guest function marker",
        "includes": "adapter process startup, sandbox creation/evolve, guest function call, host marker polling",
        "excludes": "build time; no separate persistent Hyperlight service is started",
        "caveat": "Hyperlight is library-embedded, so the tiny adapter is the per-instance host process.",
    },
    "cloud-hypervisor": {
        "boundary": "cloud-hypervisor per-VM process launch to Linux init marker",
        "includes": "per-VM VMM process startup, VM boot, initramfs /init startup, host marker polling",
        "excludes": "build time",
        "caveat": "",
    },
    "kata-dragonball": {
        "boundary": "ctr run to /init marker through Kata DragonBall runtime-rs",
        "includes": "ctr request path, per-container Kata shim/VMM startup, guest boot, /init startup, host marker polling",
        "excludes": "containerd service startup, build time",
        "caveat": "The long-lived containerd daemon must already be running; it is not started by this harness.",
    },
    "kata-qemu": {
        "boundary": "ctr run to /init marker through Kata QEMU runtime",
        "includes": "ctr request path, per-container Kata shim/VMM startup, guest boot, /init startup, host marker polling",
        "excludes": "containerd service startup, build time",
        "caveat": "The long-lived containerd daemon must already be running; it is not started by this harness.",
    },
    "dandelion": {
        "boundary": "eval-local Dandelion KVM runner fresh KVM engine start to EngineEnd for an uncached hello function",
        "includes": "Dandelion KVM engine thread start, Kvm::new, create_vm, create_vcpu, function parse, context load, KVM memory attach/vCPU init/run, and KVM engine completion",
        "excludes": "Dandelion HTTP frontend, BSON deserialization, dispatcher channel, response serialization, server startup, reusable KVM memory-domain pool setup, build time, and post-completion shutdown",
        "caveat": "Dandelion creates VmFd/VcpuFd inside its KVM engine thread initialization, so the corrected cold boundary includes the fresh engine-thread start needed to reach that VM creation path. Samples retain parse_to_engine_end_ns, queue_roundtrip_ns, and engine_ns as secondary columns.",
    },
    "unikraft-qemu": {
        "boundary": "qemu-system-x86_64 TCG per-VM launch to Unikraft hello marker",
        "includes": "per-VM QEMU startup, Unikraft boot/app startup, host marker polling",
        "excludes": "Unikraft build time",
        "caveat": "",
    },
    "unikraft-kvm": {
        "boundary": "qemu-system-x86_64 KVM per-VM launch to Unikraft hello marker",
        "includes": "per-VM QEMU startup, Unikraft boot/app startup, host marker polling",
        "excludes": "Unikraft build time",
        "caveat": "",
    },
    "unikraft-firecracker": {
        "boundary": "firecracker per-VM launch to Unikraft hello marker",
        "includes": "per-VM Firecracker startup, Unikraft boot/app startup, host marker polling",
        "excludes": "Unikraft build time",
        "caveat": "",
    },
    "firecracker": {
        "boundary": "firecracker per-VM launch to Linux init marker",
        "includes": "per-VM Firecracker startup, VM boot, initramfs /init startup, host marker polling",
        "excludes": "build time",
        "caveat": "",
    },
    "hyperflux": {
        "boundary": "Fluxion already-running service metrics: VM boot latency from guest admission to guest boot complete",
        "includes": "canonical cold VM create/boot work reported by bench-metrics",
        "excludes": "kFlux load, Fluxion startup, hf-ctl command idle gap, build time, non-cold warm-pool samples",
        "caveat": "Delegates to bench/vm-startup/run.sh and consumes boot_latency_ns rather than outer script wall time.",
    },
}


def parse_targets(raw: str) -> list[str]:
    if raw == "all":
        return list(COLD_TARGETS.keys())
    names = [name.strip() for name in raw.split(",") if name.strip()]
    unknown = sorted(set(names) - set(COLD_TARGETS))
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
    parser.add_argument("--boot-timeout", type=float, default=60.0)
    parser.add_argument("--cooldown", type=float, default=0.2)
    parser.add_argument("--build", action="store_true", help="build missing local assets from source")
    parser.add_argument("--require-all", action="store_true", help="exit nonzero if any target skips or fails")
    parser.add_argument("--list-targets", action="store_true")
    args = parser.parse_args()

    if args.list_targets:
        for name, target in COLD_TARGETS.items():
            print(f"{name}\t{target.description}")
        return 0

    target_names = parse_targets(args.targets)
    cfg = ColdConfig(
        out_dir=args.out.resolve(),
        guest_mem_mib=args.guest_mem_mib,
        vcpus=args.vcpus,
        iterations=args.iterations,
        warmup=args.warmup,
        boot_timeout_s=args.boot_timeout,
        cooldown_s=args.cooldown,
        build=args.build,
        require_all=args.require_all,
    )

    if cfg.warmup >= cfg.iterations:
        raise SystemExit("--warmup must be smaller than --iterations")

    matrix.build_common_assets()
    matrix.build_optional_assets(launch_config(cfg), set(target_names) - {"hyperflux"})

    if cfg.out_dir.exists():
        shutil.rmtree(cfg.out_dir)
    cfg.out_dir.mkdir(parents=True)

    results = []
    for name in target_names:
        target = COLD_TARGETS[name]
        target_dir = cfg.out_dir / name
        print(f"[cold-start] running {name}", flush=True)
        try:
            result = target.run(cfg, target_dir)
        except matrix.SkipTarget as exc:
            target_dir.mkdir(parents=True, exist_ok=True)
            result = {"target": name, "description": target.description, "status": "skipped", "reason": str(exc)}
        except Exception as exc:
            target_dir.mkdir(parents=True, exist_ok=True)
            result = {"target": name, "description": target.description, "status": "failed", "reason": str(exc)}
            (target_dir / "result.json").write_text(json.dumps(result, indent=2, sort_keys=True) + "\n")
        results.append(result)
        print(f"[cold-start] {name}: {result['status']}", flush=True)

    write_manifest(cfg, target_names, results)
    if cfg.require_all and any(result["status"] != "ok" for result in results):
        return 2
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
