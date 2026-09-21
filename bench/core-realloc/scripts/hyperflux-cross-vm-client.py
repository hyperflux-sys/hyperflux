#!/usr/bin/env python3
"""Token-validated, same-pCPU cross-VM request-to-application-progress benchmark."""
from __future__ import annotations

import argparse
from collections import Counter
import hashlib
import json
import math
from pathlib import Path
import platform
import statistics
import sys
import time

from hyperflux_client import (BenchmarkError, FluxionClient, nonnegative_int,
                              positive_int, response_data, wait_for_serial)

CONTRACT = "cross-vm-app-progress-v1"


def validate_sample(data, *, donor, recipient, core, workload, backend, tokens):
    expected = {"measurement_contract": CONTRACT, "donor_vm": donor,
                "recipient_vm": recipient, "donor_vcpu": 0, "recipient_vcpu": 0,
                "core_id": core, "workload": workload, "actuation_backend": backend}
    for name, value in expected.items():
        if type(data.get(name)) is not type(value) or data[name] != value:
            raise BenchmarkError(f"sample {name} mismatch: {data.get(name)!r} != {value!r}")
    for name in ("donor_token", "recipient_token", "start_tsc",
                 "host_activation_observed_tsc", "progress_observed_tsc", "host_tsc_khz"):
        if type(data.get(name)) is not int or not 0 < data[name] < 2**64:
            raise BenchmarkError(f"invalid {name}")
    start, active, progress = (data[k] for k in
                              ("start_tsc", "host_activation_observed_tsc", "progress_observed_tsc"))
    if not start <= active <= progress:
        raise BenchmarkError("unordered host timestamps")
    for name, end in (("elapsed_ns", progress), ("host_activation_ns", active)):
        expected_ns = min((end - start) * 1_000_000, 2**64 - 1) // data["host_tsc_khz"]
        if type(data.get(name)) is not int or data[name] != expected_ns:
            raise BenchmarkError(f"{name} does not match raw host timestamps")
    for name in ("fresh_park_ack", "forced_preempt", "eligible"):
        if type(data.get(name)) is not bool:
            raise BenchmarkError(f"invalid {name}")
    fresh, forced = data["fresh_park_ack"], data["forced_preempt"]
    path = "no-fresh-park" if not fresh else "forced-preempt" if forced else "cooperative-boundary"
    eligible = fresh and (workload == "yielding" or forced)
    if data.get("path") != path or data["eligible"] != eligible:
        raise BenchmarkError("sample preemption classification is inconsistent")
    for vm, field in ((donor, "donor_token"), (recipient, "recipient_token")):
        if data[field] <= tokens.get(vm, 0):
            raise BenchmarkError(f"stale token for VM {vm}")
    tokens[donor], tokens[recipient] = data["donor_token"], data["recipient_token"]


def summarize(samples):
    measured = [s for s in samples if s["phase"] == "measure"]
    eligible = [s["response"]["data"] for s in measured if s["response"]["data"]["eligible"]]
    result = {"measurement_contract": CONTRACT, "attempts": len(measured),
              "eligible_samples": len(eligible),
              "excluded_paths": dict(Counter(s["response"]["data"]["path"] for s in measured
                                             if not s["response"]["data"]["eligible"])),
              "paths": dict(Counter(s["response"]["data"]["path"] for s in measured))}
    for metric in ("elapsed_ns", "host_activation_ns"):
        values = sorted(s[metric] for s in eligible)
        if values:
            result[metric] = {"mean": statistics.fmean(values), "min": values[0], "max": values[-1],
                              **{name: values[max(0, math.ceil(q * len(values)) - 1)]
                                 for name, q in (("p50", .5), ("p90", .9), ("p99", .99), ("p999", .999))}}
    return result


def parse_args():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--socket", type=Path, required=True)
    parser.add_argument("--probe", type=Path, required=True)
    parser.add_argument("--out-root", type=Path, required=True)
    parser.add_argument("--workload", choices=("yielding", "non-yielding"), required=True)
    parser.add_argument("--backend", choices=("kflux", "affinity"), required=True)
    parser.add_argument("--iterations", type=positive_int, default=1000)
    parser.add_argument("--warmup-iterations", type=nonnegative_int, default=100)
    parser.add_argument("--memory-mb", type=positive_int, default=64)
    parser.add_argument("--core", type=nonnegative_int)
    parser.add_argument("--timeout-seconds", type=float, default=10.0)
    return parser.parse_args()


def run():
    args = parse_args()
    if not args.probe.is_file():
        raise BenchmarkError(f"missing probe ELF: {args.probe}")
    if not math.isfinite(args.timeout_seconds) or args.timeout_seconds <= 0:
        raise BenchmarkError("timeout must be finite and positive")
    args.out_root.mkdir(parents=True, exist_ok=True)
    for name in ("run.json", "samples.jsonl", "summary.json"):
        if (args.out_root / name).exists():
            raise BenchmarkError("use a new output directory for each run")
    manifest = {"measurement_contract": CONTRACT, "workload": args.workload,
                "actuation_backend": args.backend, "guest_elf": str(args.probe.resolve()),
                "guest_elf_sha256": hashlib.sha256(args.probe.read_bytes()).hexdigest(),
                "host": platform.node(), "kernel": platform.release(),
                "iterations": args.iterations, "warmup_iterations": args.warmup_iterations,
                "memory_mb": args.memory_mb, "status": "failed"}
    client = FluxionClient(args.socket, args.timeout_seconds)
    vms, samples, tokens = [], [], {}
    old_policy = None
    failure = None
    try:
        manifest["daemon_identity"] = client.peer_identity()
        info = response_data(client.checked({"cmd": "info"}))
        manifest["fluxion_info"] = info
        if info.get("kflux_available") is not (args.backend == "kflux"):
            raise BenchmarkError("Fluxion backend does not match the requested backend")
        if info.get("warm_pool_enabled") is not False:
            raise BenchmarkError("cross-VM benchmark requires HF_DISABLE_WARM_POOL=1")
        if client.checked({"cmd": "list"}).get("data") != []:
            raise BenchmarkError("use a dedicated Fluxion daemon with no existing VMs")
        cores = info.get("vm_cores", [])
        core = args.core if args.core is not None else (cores[0] if cores else None)
        if type(core) is not int or core not in cores:
            raise BenchmarkError("selected core is outside Fluxion's VM pool")
        manifest["core"] = core
        if type(info.get("policy_paused")) is not bool:
            raise BenchmarkError("missing policy state")
        old_policy = info["policy_paused"]
        client.checked({"cmd": "set_policy_paused", "paused": True})
        # Boot sequentially on the measured core, parking each after readiness.
        # All boot, socket polling, and setup costs precede the measurement.
        for _ in range(2):
            created = response_data(client.checked({"cmd": "create", "max_cores": 1,
                "memory_mb": args.memory_mb, "priority": "best_effort",
                "guaranteed_cores": 0, "spinning_vcpus": 1, "net": None}))
            vm = created["vm_id"]
            vms.append(vm)
            client.checked({"cmd": "boot", "vm": {"id": vm}, "elf_path": str(args.probe.resolve()),
                "attached_dirs": [], "args": [], "env": [["HF_TRANSFER_WORKLOAD", args.workload]]})
            client.checked({"cmd": "schedule", "vm": {"id": vm}, "vcpu_id": 0, "core_id": core})
            wait_for_serial(client, vm, f"core_transfer_probe: {args.workload} ready", args.timeout_seconds)
            client.checked({"cmd": "deschedule", "vm": {"id": vm}, "vcpu_id": 0})
        manifest["vms"] = vms.copy()
        donor, recipient = vms
        client.checked({"cmd": "schedule", "vm": {"id": donor}, "vcpu_id": 0, "core_id": core})
        with (args.out_root / "samples.jsonl").open("x") as raw:
            for iteration in range(args.warmup_iterations + args.iterations):
                command = {"cmd": "core_transfer", "donor_vm": {"id": donor}, "donor_vcpu": 0,
                           "recipient_vm": {"id": recipient}, "recipient_vcpu": 0, "measure_guest_progress": True}
                start = time.perf_counter_ns()
                row = {"iteration": iteration, "phase": "warmup" if iteration < args.warmup_iterations else "measure",
                       "command": command}
                try:
                    response = client.send(command)
                except (BenchmarkError, OSError, ValueError) as exc:
                    row.update(socket_roundtrip_ns=time.perf_counter_ns() - start,
                               transport_error=str(exc))
                    raw.write(json.dumps(row, separators=(",", ":")) + "\n")
                    raw.flush()
                    raise
                row.update(socket_roundtrip_ns=time.perf_counter_ns() - start, response=response)
                raw.write(json.dumps(row, separators=(",", ":")) + "\n")
                raw.flush()
                if response.get("success") is not True:
                    raise BenchmarkError(f"transfer failed: {response.get('message')}")
                validate_sample(response_data(response), donor=donor, recipient=recipient, core=core,
                                workload=args.workload, backend=args.backend, tokens=tokens)
                samples.append(row)
                donor, recipient = recipient, donor
        summary = summarize(samples)
        summary.update(workload=args.workload, actuation_backend=args.backend, core=core)
        if not summary["eligible_samples"]:
            raise BenchmarkError("no eligible measured transfers; raw attempts retained")
        manifest["status"] = "complete"
    except Exception as exc:
        failure = exc
        manifest["error"] = str(exc)
        raise
    finally:
        cleanup_errors = []
        for vm in reversed(vms):
            try:
                client.checked({"cmd": "destroy", "vm": {"id": vm}})
            except Exception as exc:
                cleanup_errors.append(f"destroy VM {vm}: {exc}")
        if old_policy is not None:
            try:
                client.checked({"cmd": "set_policy_paused", "paused": old_policy})
            except Exception as exc:
                cleanup_errors.append(f"restore policy: {exc}")
        try:
            client.close()
        except OSError as exc:
            cleanup_errors.append(f"close socket: {exc}")
        if cleanup_errors:
            manifest["status"] = "failed"
            manifest["cleanup_errors"] = cleanup_errors
        (args.out_root / "run.json").write_text(json.dumps(manifest, indent=2) + "\n")
        if cleanup_errors and failure is None:
            raise BenchmarkError("; ".join(cleanup_errors))
    (args.out_root / "summary.json").write_text(json.dumps(summary, indent=2) + "\n")
    print(json.dumps(summary, indent=2))
    return 0


if __name__ == "__main__":
    try:
        raise SystemExit(run())
    except (BenchmarkError, OSError, ValueError, KeyError) as exc:
        print(f"[cross-vm] ERROR: {exc}", file=sys.stderr)
        raise SystemExit(1)
