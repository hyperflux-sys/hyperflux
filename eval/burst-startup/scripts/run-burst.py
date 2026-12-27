#!/usr/bin/env python3
"""Collect per-VM HyperFlux burst-startup samples for the CDF."""

from __future__ import annotations

import argparse
import csv
import json
import math
import os
import platform
import socket
import subprocess
import threading
import time
from concurrent.futures import ThreadPoolExecutor, as_completed
from pathlib import Path
from typing import Any


CANONICAL_WARM_TIER = "tier1_exact_or_over"


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--hf-ctl", required=True, type=Path)
    parser.add_argument("--socket", required=True, type=Path)
    parser.add_argument("--elf", required=True, type=Path)
    parser.add_argument("--out-dir", required=True, type=Path)
    parser.add_argument("--samples", type=int, default=5000)
    parser.add_argument("--warmup", type=int, default=0)
    parser.add_argument("--pool-prime", type=int, default=0)
    parser.add_argument("--mode", choices=["serial", "concurrent"], default="concurrent")
    parser.add_argument("--concurrency", type=int, default=100)
    parser.add_argument("--client-thread-stack-kb", type=int, default=256)
    parser.add_argument("--accept-startup-mode", choices=["any", "canonical-warm"], default="any")
    parser.add_argument("--vcpus", type=int, default=1)
    parser.add_argument("--memory-mb", type=int, default=32)
    parser.add_argument("--guaranteed-cores", type=int, default=0)
    parser.add_argument("--spinning-vcpus", type=int, default=0)
    parser.add_argument("--allowed-cores", default="")
    parser.add_argument("--boot-timeout", type=float, default=120.0)
    parser.add_argument("--poll-interval", type=float, default=0.002)
    parser.add_argument("--command-timeout", type=float, default=120.0)
    parser.add_argument("--max-attempts", type=int, default=0)
    return parser.parse_args()


def monotonic_ns() -> int:
    return time.monotonic_ns()


def connect_fluxion(args: argparse.Namespace, timeout: float) -> socket.socket:
    deadline = time.monotonic() + timeout
    last_error: BaseException | None = None

    while True:
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            if last_error is not None:
                raise TimeoutError(f"timed out connecting to Fluxion: {last_error}") from last_error
            raise TimeoutError("timed out connecting to Fluxion")

        sock = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
        sock.settimeout(min(max(remaining, 0.001), 1.0))
        try:
            sock.connect(str(args.socket))
            sock.settimeout(timeout)
            return sock
        except (BlockingIOError, ConnectionRefusedError, socket.timeout, TimeoutError, OSError) as exc:
            sock.close()
            last_error = exc
            time.sleep(min(0.001, max(remaining, 0.0)))


def fluxion_command(
    args: argparse.Namespace,
    command: dict[str, Any],
    *,
    timeout: float | None = None,
    check: bool = True,
) -> dict[str, Any]:
    timeout = timeout if timeout is not None else args.command_timeout
    payload = (json.dumps(command, separators=(",", ":")) + "\n").encode()
    chunks: list[bytes] = []
    with connect_fluxion(args, timeout) as sock:
        sock.sendall(payload)
        sock.shutdown(socket.SHUT_WR)
        while True:
            chunk = sock.recv(65536)
            if not chunk:
                break
            chunks.append(chunk)
    raw = b"".join(chunks).decode(errors="replace").strip()
    if not raw:
        raise RuntimeError(f"empty Fluxion response for {command.get('cmd')}")
    try:
        response = json.loads(raw)
    except json.JSONDecodeError as exc:
        raise RuntimeError(f"invalid Fluxion JSON response for {command.get('cmd')}: {raw[-1024:]}") from exc
    if check and not response.get("success", False):
        raise RuntimeError(f"Fluxion {command.get('cmd')} failed: {response.get('message', response)}")
    return response


def create_vm(args: argparse.Namespace) -> tuple[str, str]:
    vm_name = f"burst-{os.getpid()}-{threading.get_ident()}-{monotonic_ns()}"
    response = fluxion_command(
        args,
        {
            "cmd": "create",
            "name": vm_name,
            "max_cores": args.vcpus,
            "memory_mb": args.memory_mb,
            "priority": "latency_critical",
            "guaranteed_cores": args.guaranteed_cores,
            "spinning_vcpus": args.spinning_vcpus,
            "allowed_cores": args.allowed_cores or None,
            "net": None,
        },
        timeout=max(args.command_timeout, 10.0),
    )
    data = response.get("data") or {}
    vm_id_value = data.get("vm_id")
    if vm_id_value is None:
        raise RuntimeError(f"create response missing vm_id: {response}")
    return str(data.get("name") or vm_name), str(vm_id_value)


def destroy_vm(args: argparse.Namespace, vm_name: str) -> None:
    fluxion_command(
        args,
        {"cmd": "destroy", "vm": vm_name},
        timeout=max(args.command_timeout, 10.0),
        check=False,
    )


def wait_for_cleanup(args: argparse.Namespace) -> None:
    """Wait until the warm pool has the destroyed VMs back; `destroy` returns before that."""
    deadline = time.monotonic() + 60.0
    while True:
        info = fluxion_command(args, {"cmd": "info"}, timeout=max(args.command_timeout, 10.0))
        if not (info.get("data") or {}).get("recycling_vms"):
            return
        if time.monotonic() >= deadline:
            raise RuntimeError("Fluxion did not finish cleaning up destroyed VMs within 60 s")
        time.sleep(0.02)


def boot_vm(args: argparse.Namespace, vm_name: str) -> dict[str, Any]:
    return fluxion_command(
        args,
        {
            "cmd": "boot",
            "vm": vm_name,
            "elf_path": str(args.elf.resolve()),
            "attached_dirs": [],
            "args": [],
            "env": [],
        },
        timeout=max(args.command_timeout, 10.0),
        check=False,
    )


def read_metrics(args: argparse.Namespace, vm_name: str, deadline_ns: int) -> dict[str, Any]:
    last_error = ""
    while monotonic_ns() < deadline_ns:
        try:
            response = fluxion_command(
                args,
                {"cmd": "bench_metrics", "vm": vm_name},
                timeout=max(args.command_timeout, 10.0),
                check=False,
            )
        except Exception as exc:
            last_error = str(exc)[-512:]
            time.sleep(args.poll_interval)
            continue

        if response.get("success", False):
            data = response.get("data") or {}
            vcpus = data.get("vcpus") or []
            if vcpus:
                vcpu0 = vcpus[0]
                startup = vcpu0.get("startup") or {}
                durations = startup.get("durations_ns") or {}
                probes = vcpu0.get("probes") or []
                has_boot_complete = any(probe.get("probe_id") == 5 for probe in probes if isinstance(probe, dict))
                has_boot_latency = int(vcpu0.get("boot_latency_ns") or 0) > 0
                has_boot_complete_host = int(startup.get("boot_complete_host_ns") or 0) > 0
                has_fresh_admission = int((startup.get("raw_host_tsc") or {}).get("guest_admit") or 0) > 0
                has_detailed_guest_boot = int(durations.get("guest_boot") or 0) > 0
                if (
                    has_boot_latency
                    and has_boot_complete_host
                    and has_boot_complete
                    and has_fresh_admission
                    and (args.accept_startup_mode != "canonical-warm" or has_detailed_guest_boot)
                ):
                    return data
            last_error = "metrics present but startup readiness fields are incomplete"
        else:
            last_error = str(response.get("message", response))[-512:]
        time.sleep(args.poll_interval)

    raise TimeoutError(f"metrics for VM {vm_name} not ready within {args.boot_timeout}s: {last_error}")


def is_canonical_warm(startup_mode: str, hit_tier: str) -> bool:
    return startup_mode == "warm" and hit_tier == CANONICAL_WARM_TIER


FIELDNAMES = [
    "attempt",
    "request_index",
    "accepted_index",
    "warmup",
    "status",
    "latency_ns",
    "latency_us",
    "issue_to_ready_ns",
    "issue_to_ready_us",
    "issue_to_create_done_ns",
    "issue_to_boot_done_ns",
    "vm_name",
    "vm_id",
    "startup_mode",
    "warm_pool_hit_tier",
    "canonical_warm",
    "readiness",
    "reason",
    "host_create_ns",
    "host_boot_command_ns",
    "host_to_metrics_ns",
    "host_total_ns",
    "internal_boot_latency_ns",
    "internal_boot_latency_us",
    "active_create_ns",
    "host_boot_prep_ns",
    "guest_boot_ns",
    "warm_watermark_bytes",
    "destroy_ns",
]


def new_row(attempt: int, request_index: int, warmup: bool) -> dict[str, Any]:
    row = {field: "" for field in FIELDNAMES}
    row["attempt"] = attempt
    row["request_index"] = request_index
    row["warmup"] = warmup
    row["status"] = "unknown"
    return row


def run_one_start(
    args: argparse.Namespace,
    *,
    attempt: int,
    request_index: int,
    warmup: bool,
    issue_ns: int | None = None,
) -> tuple[dict[str, Any], dict[str, Any] | None]:
    row = new_row(attempt, request_index, warmup)
    vm_name = ""
    vm_id = ""
    metrics: dict[str, Any] | None = None
    issue_ns = issue_ns or monotonic_ns()
    deadline_ns = issue_ns + int(args.boot_timeout * 1_000_000_000)

    try:
        create_start = monotonic_ns()
        vm_name, vm_id = create_vm(args)
        create_end = monotonic_ns()
        row["vm_name"] = vm_name
        row["vm_id"] = vm_id
        row["host_create_ns"] = create_end - create_start
        row["issue_to_create_done_ns"] = create_end - issue_ns

        boot_start = monotonic_ns()
        boot_response = boot_vm(args, vm_name)
        boot_end = monotonic_ns()
        row["host_boot_command_ns"] = boot_end - boot_start
        row["issue_to_boot_done_ns"] = boot_end - issue_ns
        if not boot_response.get("success", False):
            raise RuntimeError(f"boot command failed: {boot_response.get('message', boot_response)}")

        metrics_start = monotonic_ns()
        metrics = read_metrics(args, vm_name, deadline_ns)
        ready_ns = monotonic_ns()
        row["host_to_metrics_ns"] = ready_ns - metrics_start
        row["host_total_ns"] = ready_ns - issue_ns

        vcpu0 = metrics["vcpus"][0]
        startup = vcpu0.get("startup") or {}
        durations = startup.get("durations_ns") or {}
        internal_boot_latency_ns = int(vcpu0["boot_latency_ns"])
        issue_to_ready_ns = ready_ns - issue_ns
        startup_mode = str(startup.get("startup_mode") or "")
        hit_tier = str(startup.get("warm_pool_hit_tier") or "")
        canonical_warm = is_canonical_warm(startup_mode, hit_tier)

        row["latency_ns"] = issue_to_ready_ns
        row["latency_us"] = f"{issue_to_ready_ns / 1000.0:.3f}"
        row["issue_to_ready_ns"] = issue_to_ready_ns
        row["issue_to_ready_us"] = f"{issue_to_ready_ns / 1000.0:.3f}"
        row["internal_boot_latency_ns"] = internal_boot_latency_ns
        row["internal_boot_latency_us"] = f"{internal_boot_latency_ns / 1000.0:.3f}"
        row["startup_mode"] = startup_mode
        row["warm_pool_hit_tier"] = hit_tier
        row["canonical_warm"] = canonical_warm
        row["active_create_ns"] = durations.get("active_create", "")
        row["host_boot_prep_ns"] = durations.get("host_boot_prep", "")
        row["guest_boot_ns"] = durations.get("guest_boot", "")
        row["warm_watermark_bytes"] = startup.get("warm_watermark_bytes", "")
        row["readiness"] = "bench-metrics:startup-complete"

        if args.accept_startup_mode == "canonical-warm" and not canonical_warm:
            row["status"] = "noncanonical"
            row["reason"] = f"startup_mode={startup_mode or 'missing'} warm_pool_hit_tier={hit_tier or 'missing'}"
        else:
            row["status"] = "ok"
    except Exception as exc:
        row["status"] = "failed"
        row["reason"] = str(exc)
    finally:
        if vm_name:
            destroy_start = monotonic_ns()
            try:
                destroy_vm(args, vm_name)
            except Exception as exc:
                if row["status"] == "ok":
                    row["status"] = "failed"
                    row["reason"] = f"destroy failed after successful start: {exc}"
                elif row["reason"]:
                    row["reason"] = f"{row['reason']}; destroy failed: {exc}"
                else:
                    row["reason"] = f"destroy failed: {exc}"
            row["destroy_ns"] = monotonic_ns() - destroy_start
    return row, metrics


def summarize(
    values: list[int],
    *,
    attempts: int,
    requested_samples: int,
    warmup: int,
    errors: int,
    noncanonical: int,
    mode: str,
    concurrency: int,
) -> dict[str, int | float | str]:
    ordered = sorted(values)

    def percentile(p: float) -> int:
        if not ordered:
            return 0
        idx = max(0, min(len(ordered) - 1, math.ceil(p * len(ordered)) - 1))
        return ordered[idx]

    return {
        "metric": "issue_to_ready_ns",
        "mode": mode,
        "concurrency": concurrency,
        "requested_samples": requested_samples,
        "n": len(ordered),
        "attempts": attempts,
        "warmup": warmup,
        "error_count": errors,
        "noncanonical_count": noncanonical,
        "min_ns": ordered[0] if ordered else 0,
        "mean_ns": int(sum(ordered) / len(ordered)) if ordered else 0,
        "p50_ns": percentile(0.50),
        "p90_ns": percentile(0.90),
        "p95_ns": percentile(0.95),
        "p99_ns": percentile(0.99),
        "p999_ns": percentile(0.999),
        "max_ns": ordered[-1] if ordered else 0,
    }


def write_summary(path: Path, summary: dict[str, int | float | str]) -> None:
    with path.open("w", newline="") as f:
        writer = csv.DictWriter(f, fieldnames=list(summary.keys()))
        writer.writeheader()
        writer.writerow(summary)


def git_commit(repo_root: Path) -> str:
    try:
        proc = subprocess.run(
            ["git", "-C", str(repo_root), "rev-parse", "HEAD"],
            text=True,
            capture_output=True,
            timeout=5,
            check=True,
        )
    except Exception:
        return "unknown"
    return proc.stdout.strip() or "unknown"


def read_run_env(path: Path) -> dict[str, str]:
    env: dict[str, str] = {}
    if not path.exists():
        return env
    for line in path.read_text().splitlines():
        if not line or line.startswith("#") or "=" not in line:
            continue
        key, value = line.split("=", 1)
        env[key] = value
    return env


def write_manifest(args: argparse.Namespace, summary: dict[str, int | float | str], info_json: dict[str, Any] | None) -> None:
    repo_root = Path(__file__).resolve().parents[3]
    run_env = read_run_env(args.out_dir / "run.env")
    manifest = {
        "suite": "burst-startup",
        "description": "HyperFlux hello-world one-shot burst startup",
        "measurement": (
            "latency_ns is client-side monotonic time from common burst issue barrier "
            "to Fluxion bench-metrics startup-complete readiness for each VM; "
            "internal_boot_latency_ns preserves HyperFlux vCPU boot_latency_ns"
        ),
        "output_files": {
            "samples": str(args.out_dir / "samples.csv"),
            "raw_metrics": str(args.out_dir / "raw_metrics.jsonl"),
            "summary": str(args.out_dir / "summary.csv"),
            "cdf": str(args.out_dir / "cdf.csv"),
            "plot": str(args.out_dir / "startup_latency_cdf.svg"),
        },
        "config": {
            "mode": args.mode,
            "samples": args.samples,
            "warmup": args.warmup,
            "pool_prime": args.pool_prime,
            "concurrency": args.concurrency,
            "client_thread_stack_kb": args.client_thread_stack_kb,
            "kflux_cold_waiter_timeout_ms": run_env.get("kflux_cold_waiter_timeout_ms", ""),
            "accept_startup_mode": args.accept_startup_mode,
            "vcpus": args.vcpus,
            "memory_mb": args.memory_mb,
            "guaranteed_cores": args.guaranteed_cores,
            "spinning_vcpus": args.spinning_vcpus,
            "allowed_cores": args.allowed_cores,
            "boot_timeout_s": args.boot_timeout,
            "poll_interval_s": args.poll_interval,
            "command_timeout_s": args.command_timeout,
            "fluxion_nofile": run_env.get("fluxion_nofile", ""),
        },
        "core_setup": {
            "service_cores": run_env.get("service_cores", ""),
            "control_core": run_env.get("control_core", ""),
            "dataplane_core": run_env.get("dataplane_core", ""),
            "vm_cores": run_env.get("vm_cores", args.allowed_cores),
            "driver_cores": run_env.get("driver_cores", ""),
            "actuation": run_env.get("actuation", ""),
            "warm_pool_expected": "enabled",
            "startup_admission_profile": "1",
            "fluxion_vcpu_thread_stack_kb": run_env.get("fluxion_vcpu_thread_stack_kb", ""),
        },
        "host": {
            "hostname": socket.gethostname(),
            "kernel": platform.release(),
            "platform": platform.platform(),
            "python": platform.python_version(),
            "online_cpus": os.cpu_count(),
        },
        "paths": {
            "hf_ctl": str(args.hf_ctl),
            "socket": str(args.socket),
            "elf": str(args.elf),
            "out_dir": str(args.out_dir),
        },
        "git_commit": git_commit(repo_root),
        "summary": summary,
        "fluxion_info": info_json,
        "finished_at_unix_ns": time.time_ns(),
    }
    (args.out_dir / "manifest.json").write_text(json.dumps(manifest, indent=2, sort_keys=True) + "\n")


def write_row(
    writer: csv.DictWriter,
    raw_file: Any,
    row: dict[str, Any],
    metrics: dict[str, Any] | None,
    *,
    accepted_index: int | None = None,
) -> None:
    if accepted_index is not None:
        row["accepted_index"] = accepted_index
    writer.writerow(row)
    if metrics is not None and row.get("status") == "ok":
        raw_file.write(json.dumps({"row": row, "metrics": metrics}, sort_keys=True) + "\n")


def prime_pool(args: argparse.Namespace) -> None:
    if args.pool_prime <= 0:
        return
    print(
        f"[burst-startup] priming warm pool: cycles={args.pool_prime} "
        f"vcpus={args.vcpus} memory_mb={args.memory_mb}",
        flush=True,
    )
    for prime in range(1, args.pool_prime + 1):
        vm_name = ""
        wait_for_cleanup(args)
        try:
            vm_name, _vm_id = create_vm(args)
            boot_response = boot_vm(args, vm_name)
            if not boot_response.get("success", False):
                raise RuntimeError(f"pool-prime boot failed: {boot_response.get('message', boot_response)}")
        finally:
            if vm_name:
                destroy_vm(args, vm_name)
        print(f"[burst-startup] pool prime {prime}/{args.pool_prime} done", flush=True)


def collect_warmup(
    args: argparse.Namespace,
    writer: csv.DictWriter,
    raw_file: Any,
) -> tuple[int, int, int, int]:
    accepted = 0
    attempts = 0
    errors = 0
    noncanonical = 0
    max_attempts = args.max_attempts or (args.warmup + max(20, args.warmup // 5))

    while accepted < args.warmup and attempts < max_attempts:
        attempts += 1
        wait_for_cleanup(args)
        row, metrics = run_one_start(
            args,
            attempt=attempts,
            request_index=accepted + 1,
            warmup=True,
        )
        canonical_warm = str(row.get("canonical_warm", "")).lower() == "true"
        if row["status"] == "failed":
            errors += 1
        elif row["status"] == "noncanonical":
            noncanonical += 1
        else:
            if not canonical_warm:
                noncanonical += 1
            accepted += 1
            write_row(writer, raw_file, row, metrics, accepted_index=accepted)
            print(
                f"[burst-startup] warmup {accepted}/{args.warmup} "
                f"(attempt {attempts}) latency_ns={row['latency_ns']}",
                flush=True,
            )
            continue
        write_row(writer, raw_file, row, metrics)

    if accepted < args.warmup:
        raise SystemExit(
            f"collected {accepted} warmup samples, expected {args.warmup}; "
            f"attempts={attempts} errors={errors} noncanonical={noncanonical}"
        )
    return attempts, accepted, errors, noncanonical


def collect_serial(
    args: argparse.Namespace,
    writer: csv.DictWriter,
    raw_file: Any,
    *,
    attempt_offset: int,
    accepted_offset: int,
) -> tuple[list[int], int, int, int, int]:
    values: list[int] = []
    accepted = 0
    attempts = 0
    errors = 0
    noncanonical = 0
    max_attempts = args.max_attempts or (args.samples + max(100, args.samples // 20))

    while accepted < args.samples and attempts < max_attempts:
        attempts += 1
        wait_for_cleanup(args)
        row, metrics = run_one_start(
            args,
            attempt=attempt_offset + attempts,
            request_index=accepted + 1,
            warmup=False,
        )
        canonical_warm = str(row.get("canonical_warm", "")).lower() == "true"
        if row["status"] == "failed":
            errors += 1
        elif row["status"] == "noncanonical":
            noncanonical += 1
        else:
            if not canonical_warm:
                noncanonical += 1
            accepted += 1
            latency_ns = int(row["latency_ns"])
            values.append(latency_ns)
            write_row(writer, raw_file, row, metrics, accepted_index=accepted_offset + accepted)
            if accepted == 1 or accepted % 100 == 0 or accepted == args.samples:
                print(
                    f"[burst-startup] measured {accepted}/{args.samples} "
                    f"(attempt {attempts}) issue_to_ready_ns={latency_ns}",
                    flush=True,
                )
            continue
        write_row(writer, raw_file, row, metrics)

    if accepted < args.samples:
        raise SystemExit(
            f"collected {accepted} accepted samples, expected {args.samples}; "
            f"attempts={attempts} errors={errors} noncanonical={noncanonical}"
        )
    return values, attempts, accepted, errors, noncanonical


def collect_concurrent(
    args: argparse.Namespace,
    writer: csv.DictWriter,
    raw_file: Any,
    *,
    attempt_offset: int,
    accepted_offset: int,
) -> tuple[list[int], int, int, int, int]:
    values: list[int] = []
    errors = 0
    noncanonical = 0
    accepted = 0
    concurrency = args.concurrency or args.samples

    wait_for_cleanup(args)
    start_event = threading.Event()
    ready_cond = threading.Condition()
    ready_count = 0
    issue_holder = {"issue_ns": 0}

    def worker(request_index: int) -> tuple[dict[str, Any], dict[str, Any] | None]:
        nonlocal ready_count
        with ready_cond:
            ready_count += 1
            ready_cond.notify_all()
        start_event.wait()
        issue_ns = issue_holder["issue_ns"]
        return run_one_start(
            args,
            attempt=attempt_offset + request_index,
            request_index=request_index,
            warmup=False,
            issue_ns=issue_ns,
        )

    print(
        f"[burst-startup] issuing concurrent burst: samples={args.samples} concurrency={concurrency}",
        flush=True,
    )
    progress_every = max(1, args.samples // 20)
    with ThreadPoolExecutor(max_workers=concurrency, thread_name_prefix="hf-burst") as executor:
        futures = [executor.submit(worker, request_index) for request_index in range(1, args.samples + 1)]
        target_ready = min(concurrency, args.samples)
        with ready_cond:
            ready_cond.wait_for(lambda: ready_count >= target_ready, timeout=30.0)
            if ready_count < target_ready:
                raise RuntimeError(f"only {ready_count}/{target_ready} client workers reached issue barrier")

        issue_holder["issue_ns"] = monotonic_ns()
        start_event.set()
        print(f"[burst-startup] burst issue barrier released for {args.samples} VM starts", flush=True)

        completed = 0
        for future in as_completed(futures):
            row, metrics = future.result()
            completed += 1
            canonical_warm = str(row.get("canonical_warm", "")).lower() == "true"
            if row["status"] == "failed":
                errors += 1
            elif row["status"] == "noncanonical":
                noncanonical += 1
            else:
                if not canonical_warm:
                    noncanonical += 1
                accepted += 1
                latency_ns = int(row["latency_ns"])
                values.append(latency_ns)
                write_row(writer, raw_file, row, metrics, accepted_index=accepted_offset + accepted)
                if completed == 1 or completed % progress_every == 0 or completed == args.samples:
                    print(
                        f"[burst-startup] completed {completed}/{args.samples} "
                        f"ok={accepted} issue_to_ready_ns={latency_ns}",
                        flush=True,
                    )
                continue
            write_row(writer, raw_file, row, metrics)
            if completed == 1 or completed % progress_every == 0 or completed == args.samples:
                print(
                    f"[burst-startup] completed {completed}/{args.samples} "
                    f"ok={accepted} failed={errors} noncanonical={noncanonical}",
                    flush=True,
                )

    if not values:
        raise SystemExit(
            f"burst produced no successful measured samples; errors={errors} noncanonical={noncanonical}"
        )
    return values, args.samples, accepted, errors, noncanonical


def validate_args(args: argparse.Namespace) -> None:
    if args.samples <= 0:
        raise SystemExit("--samples must be positive")
    if args.warmup < 0:
        raise SystemExit("--warmup must be non-negative")
    if args.pool_prime < 0:
        raise SystemExit("--pool-prime must be non-negative")
    if args.vcpus <= 0:
        raise SystemExit("--vcpus must be positive")
    if args.memory_mb <= 0:
        raise SystemExit("--memory-mb must be positive")
    if args.guaranteed_cores < 0:
        raise SystemExit("--guaranteed-cores must be non-negative")
    if args.spinning_vcpus < 0:
        raise SystemExit("--spinning-vcpus must be non-negative")
    if args.concurrency < 0:
        raise SystemExit("--concurrency must be non-negative")
    if args.concurrency == 0:
        args.concurrency = min(args.samples, 100)
    if args.mode == "serial":
        args.concurrency = 1
    if args.concurrency <= 0:
        raise SystemExit("--concurrency must be positive")
    if args.client_thread_stack_kb < 0:
        raise SystemExit("--client-thread-stack-kb must be non-negative")
    if 0 < args.client_thread_stack_kb < 32:
        raise SystemExit("--client-thread-stack-kb must be at least 32, or 0 for Python default")
    if args.boot_timeout <= 0:
        raise SystemExit("--boot-timeout must be positive")
    if args.poll_interval <= 0:
        raise SystemExit("--poll-interval must be positive")
    if args.command_timeout <= 0:
        raise SystemExit("--command-timeout must be positive")


def main() -> int:
    args = parse_args()
    validate_args(args)
    args.out_dir.mkdir(parents=True, exist_ok=True)

    if args.client_thread_stack_kb:
        threading.stack_size(args.client_thread_stack_kb * 1024)

    try:
        info_response = fluxion_command(args, {"cmd": "info"}, timeout=max(args.command_timeout, 10.0))
        info_json = info_response.get("data") or {}
    except Exception as exc:
        raise SystemExit(f"failed to query Fluxion info before run: {exc}") from exc
    if not info_json.get("warm_pool_enabled"):
        raise SystemExit("Fluxion warm pool is not enabled; refusing burst-startup run")

    samples_path = args.out_dir / "samples.csv"
    raw_metrics_path = args.out_dir / "raw_metrics.jsonl"
    values: list[int] = []
    total_attempts = 0
    total_errors = 0
    total_noncanonical = 0
    total_accepted = 0

    prime_pool(args)

    with samples_path.open("w", newline="") as samples_file, raw_metrics_path.open("w") as raw_file:
        writer = csv.DictWriter(samples_file, fieldnames=FIELDNAMES)
        writer.writeheader()

        if args.warmup:
            warm_attempts, warm_accepted, warm_errors, warm_noncanonical = collect_warmup(args, writer, raw_file)
            total_attempts += warm_attempts
            total_errors += warm_errors
            total_noncanonical += warm_noncanonical
            total_accepted += warm_accepted

        if args.mode == "serial":
            run_values, attempts, accepted, errors, noncanonical = collect_serial(
                args,
                writer,
                raw_file,
                attempt_offset=total_attempts,
                accepted_offset=total_accepted,
            )
        else:
            run_values, attempts, accepted, errors, noncanonical = collect_concurrent(
                args,
                writer,
                raw_file,
                attempt_offset=total_attempts,
                accepted_offset=total_accepted,
            )
        values.extend(run_values)
        total_attempts += attempts
        total_errors += errors
        total_noncanonical += noncanonical
        total_accepted += accepted
        samples_file.flush()
        raw_file.flush()

    summary = summarize(
        values,
        attempts=total_attempts,
        requested_samples=args.samples,
        warmup=args.warmup,
        errors=total_errors,
        noncanonical=total_noncanonical,
        mode=args.mode,
        concurrency=args.concurrency,
    )
    write_summary(args.out_dir / "summary.csv", summary)
    write_manifest(args, summary, info_json)
    print(
        "[burst-startup] summary "
        + " ".join(f"{key}={value}" for key, value in summary.items()),
        flush=True,
    )
    return 0


if __name__ == "__main__":
    try:
        raise SystemExit(main())
    except KeyboardInterrupt:
        raise SystemExit(130)
