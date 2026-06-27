#!/usr/bin/env python3
"""Run and validate Packet same-host multi-vCPU/multi-flow benchmark matrices."""

from __future__ import annotations

import argparse
import json
import math
import os
import statistics
import subprocess
import sys
import time
from pathlib import Path

CALADAN_TCP_WIN = 0x1FFFF
DEFAULT_THROUGHPUT_CHUNK_SIZE = CALADAN_TCP_WIN
from typing import Any


DIRECTIONS = ("upload", "download")
HARD_ZERO_MAX_KEYS = ("dropped_frames", "guest_rx_dispatch_frames")


def repo_root() -> Path:
    return Path(__file__).resolve().parents[3]


def parse_case(raw: str) -> tuple[int, int]:
    try:
        vcpu_raw, conn_raw = raw.lower().split("x", 1)
        vcpus = int(vcpu_raw)
        connections = int(conn_raw)
    except ValueError as exc:
        raise argparse.ArgumentTypeError(
            f"case must look like 4x4, got {raw!r}"
        ) from exc
    if vcpus <= 0 or connections <= 0:
        raise argparse.ArgumentTypeError(f"case values must be positive, got {raw!r}")
    return vcpus, connections


def parse_cases(raw: str) -> list[tuple[int, int]]:
    cases = [parse_case(part.strip()) for part in raw.split(",") if part.strip()]
    if not cases:
        raise argparse.ArgumentTypeError("at least one case is required")
    return cases


def percentile(values: list[float], pct: float) -> float:
    if not values:
        return 0.0
    ordered = sorted(values)
    index = min(len(ordered) - 1, int(math.ceil((pct / 100.0) * len(ordered))) - 1)
    return ordered[index]


def value_stats(values: list[float]) -> dict[str, float]:
    if not values:
        return {"min": 0.0, "p50": 0.0, "p90": 0.0, "max": 0.0, "cv": 0.0}
    mean = statistics.fmean(values)
    cv = 0.0
    if len(values) > 1 and mean > 0:
        cv = statistics.pstdev(values) / mean
    return {
        "min": min(values),
        "p50": percentile(values, 50.0),
        "p90": percentile(values, 90.0),
        "max": max(values),
        "cv": cv,
    }


def throughput_values(summary: dict[str, Any], direction: str) -> list[float]:
    if "runs" in summary:
        values = []
        for run in summary["runs"]:
            for sample in run["summary"].get("throughput", []):
                if sample.get("mode") == "packet-same-host" and sample.get("direction") == direction:
                    values.append(float(sample["mibps"]))
        return values

    return [
        float(sample["mibps"])
        for sample in summary.get("throughput", [])
        if sample.get("mode") == "packet-same-host" and sample.get("direction") == direction
    ]


def packet_key_stats(summary: dict[str, Any], key: str) -> dict[str, float]:
    packet_deltas = summary.get("packet_deltas", {})
    if isinstance(packet_deltas, list):
        for entry in packet_deltas:
            if entry.get("mode") == "packet-same-host" and entry.get("key") == key:
                stats = entry.get("stats", {})
                return {
                    "min": float(stats.get("min", 0)),
                    "p50": float(stats.get("p50", 0)),
                    "p90": float(stats.get("p90", 0)),
                    "max": float(stats.get("max", 0)),
                }
        return {"min": 0.0, "p50": 0.0, "p90": 0.0, "max": 0.0}

    values = packet_deltas.get("packet-same-host", {})
    value = float(values.get(key, 0))
    return {"min": value, "p50": value, "p90": value, "max": value}


def case_name(vcpus: int, connections: int) -> str:
    return f"{vcpus}x{connections}"


def run_case(args: argparse.Namespace, root: Path, out_root: Path, vcpus: int, connections: int) -> dict[str, Any]:
    name = case_name(vcpus, connections)
    out_dir = out_root / f"case-{name}"
    summary_name = "repeat-summary.json" if args.repeat > 1 else "summary.json"
    summary_path = out_dir / summary_name
    packet_guaranteed_vcpus = min(
        args.packet_guaranteed_vcpus if args.packet_guaranteed_vcpus is not None else vcpus,
        vcpus,
    )
    packet_spinning_vcpus = min(
        args.packet_spinning_vcpus if args.packet_spinning_vcpus is not None else vcpus,
        vcpus,
    )
    result: dict[str, Any] = {
        "case": name,
        "vcpus": vcpus,
        "connections": connections,
        "packet_guaranteed_vcpus": packet_guaranteed_vcpus,
        "packet_spinning_vcpus": packet_spinning_vcpus,
        "packet_priority": args.packet_priority,
        "out_dir": str(out_dir),
    }
    if args.reuse_existing and summary_path.exists():
        print(f"[multiflow-matrix] reusing {name}: {summary_path}", flush=True)
        result.update({"status": "passed", "returncode": 0, "elapsed_sec": 0.0, "reused": True})
        return load_case_summary(result, summary_path)

    cmd = [
        "cargo",
        "run",
        "--release",
        "--manifest-path",
        "eval/packet-net/Cargo.toml",
        "--",
        "--mode",
        "packet-same-host",
        "--repeat",
        str(args.repeat),
        "--split-throughput",
        "--rtt-warmup",
        "0",
        "--rtt-iters",
        "0",
        "--payloads",
        "8",
        "--bulk-bytes",
        str(args.bulk_bytes),
        "--chunk-size",
        str(args.chunk_size),
        "--throughput-payload-mode",
        args.throughput_payload_mode,
        "--packet-vcpus",
        str(vcpus),
        "--packet-guaranteed-vcpus",
        str(packet_guaranteed_vcpus),
        "--packet-spinning-vcpus",
        str(packet_spinning_vcpus),
        "--packet-priority",
        args.packet_priority,
        "--multi-flow-connections",
        str(connections),
        "--skip-zero-core",
        "--out",
        str(out_dir),
    ]
    if args.packet_mtu is not None:
        cmd.extend(["--packet-mtu", str(args.packet_mtu)])
    if args.packet_jumbo_frame is not None:
        cmd.extend(["--packet-jumbo-frame", args.packet_jumbo_frame])
    if args.profile:
        cmd.insert(cmd.index("--split-throughput"), "--profile")

    print(f"[multiflow-matrix] running {name}: {' '.join(cmd)}", flush=True)
    started = time.time()
    completed = subprocess.run(cmd, cwd=root)
    elapsed = time.time() - started

    result.update({"elapsed_sec": elapsed, "returncode": completed.returncode})
    if completed.returncode != 0:
        result["status"] = "failed"
        result["failures"] = [f"benchmark exited with status {completed.returncode}"]
        return result

    if not summary_path.exists():
        result["status"] = "failed"
        result["failures"] = [f"missing {summary_path}"]
        return result

    result["status"] = "passed"
    return load_case_summary(result, summary_path)


def load_case_summary(result: dict[str, Any], summary_path: Path) -> dict[str, Any]:
    summary = json.loads(summary_path.read_text())
    result["summary_path"] = str(summary_path)
    result["bottleneck_verdict"] = summary.get("bottleneck_verdict", {})
    result["throughput"] = {
        direction: value_stats(throughput_values(summary, direction)) for direction in DIRECTIONS
    }
    result["packet"] = {
        key: packet_key_stats(summary, key)
        for key in (
            "dropped_frames",
            "guest_tx_token_ring_full",
            "guest_rx_dispatch_frames",
            "flow_table_recomputes",
            "flow_hint_cached_frames",
            "flow_state_hits",
            "flow_state_new_syn",
            "flow_state_hash_fallback",
            "flow_state_fixed_table_frames",
            "flow_state_high_water",
            "guest_softirq_budget_exhausted",
            "guest_softirq_owner_contention",
            "guest_softirq_poll_iterations",
            "rx_batch_calls",
            "rx_batch_max",
        )
    }
    return result


def validate_case(args: argparse.Namespace, case: dict[str, Any]) -> list[str]:
    failures = list(case.get("failures", []))
    if case.get("status") != "passed":
        return failures

    for direction, stats in case["throughput"].items():
        if stats["p50"] <= 0:
            failures.append(f"{case['case']} {direction} throughput did not produce a positive p50")
        if args.min_throughput_mibps > 0 and stats["p50"] < args.min_throughput_mibps:
            failures.append(
                f"{case['case']} {direction} p50 {stats['p50']:.2f} MiB/s "
                f"is below {args.min_throughput_mibps:.2f} MiB/s"
            )
        if len(throughput_cv_inputs(case, direction)) > 1 and stats["cv"] > args.max_cv:
            failures.append(
                f"{case['case']} {direction} CV {stats['cv']:.3f} exceeds {args.max_cv:.3f}"
            )

    for key in HARD_ZERO_MAX_KEYS:
        if case["packet"][key]["max"] > 0:
            failures.append(f"{case['case']} {key} max is {case['packet'][key]['max']:.0f}, expected 0")

    tx_full = case["packet"]["guest_tx_token_ring_full"]
    if tx_full["p50"] > args.max_tx_full_p50:
        failures.append(
            f"{case['case']} guest_tx_token_ring_full p50 {tx_full['p50']:.0f} "
            f"exceeds {args.max_tx_full_p50}"
        )
    if tx_full["max"] > args.max_tx_full_max:
        failures.append(
            f"{case['case']} guest_tx_token_ring_full max {tx_full['max']:.0f} "
            f"exceeds {args.max_tx_full_max}"
        )
    return failures


def throughput_cv_inputs(case: dict[str, Any], direction: str) -> list[float]:
    stats = case["throughput"][direction]
    if stats["min"] == stats["max"]:
        return [stats["p50"]]
    return [stats["min"], stats["p50"], stats["max"]]


def validate_scale(args: argparse.Namespace, cases: list[dict[str, Any]]) -> list[str]:
    if args.skip_scale_check:
        return []
    failures = []
    passed = [case for case in cases if case.get("status") == "passed"]
    for prev, current in zip(passed, passed[1:]):
        for direction in DIRECTIONS:
            prev_p50 = prev["throughput"][direction]["p50"]
            current_p50 = current["throughput"][direction]["p50"]
            if prev_p50 > 0 and current_p50 < prev_p50 * args.min_scale_ratio:
                failures.append(
                    f"{current['case']} {direction} p50 {current_p50:.2f} MiB/s "
                    f"is below {args.min_scale_ratio:.2f}x previous case "
                    f"{prev['case']} ({prev_p50:.2f} MiB/s)"
                )
    return failures


def write_summary(out_root: Path, args: argparse.Namespace, cases: list[dict[str, Any]], failures: list[str]) -> None:
    summary = {
        "status": "failed" if failures else "passed",
        "repeat": args.repeat,
        "bulk_bytes": args.bulk_bytes,
        "chunk_size": args.chunk_size,
        "throughput_payload_mode": args.throughput_payload_mode,
        "profile": args.profile,
        "packet_guaranteed_vcpus": args.packet_guaranteed_vcpus
        if args.packet_guaranteed_vcpus is not None
        else "case-vcpus",
        "packet_spinning_vcpus": args.packet_spinning_vcpus
        if args.packet_spinning_vcpus is not None
        else "case-vcpus",
        "packet_priority": args.packet_priority,
        "packet_mtu": args.packet_mtu if args.packet_mtu is not None else "default-or-env",
        "packet_jumbo_frame": args.packet_jumbo_frame
        if args.packet_jumbo_frame is not None
        else "default-or-env",
        "cases": cases,
        "failures": failures,
    }
    (out_root / "matrix-summary.json").write_text(json.dumps(summary, indent=2, sort_keys=True) + "\n")

    lines = [
        "# Packet Multi-Flow Matrix Summary",
        "",
        f"- status: {summary['status']}",
        f"- repeat: {args.repeat}",
        f"- bulk_bytes: {args.bulk_bytes}",
        f"- chunk_size: {args.chunk_size}",
        f"- throughput_payload_mode: {args.throughput_payload_mode}",
        f"- profile: {'enabled' if args.profile else 'disabled'}",
        f"- packet_guaranteed_vcpus: {summary['packet_guaranteed_vcpus']}",
        f"- packet_spinning_vcpus: {summary['packet_spinning_vcpus']}",
        f"- packet_priority: {args.packet_priority}",
        f"- packet_mtu: {summary['packet_mtu']}",
        f"- packet_jumbo_frame: {summary['packet_jumbo_frame']}",
        "",
        "| Case | Upload p50 MiB/s | Upload CV | Download p50 MiB/s | Download CV | Drops max | TX-full p50/max | RX-dispatch max |",
        "|------|------------------:|----------:|--------------------:|------------:|----------:|----------------:|----------------:|",
    ]
    for case in cases:
        if case.get("status") != "passed":
            lines.append(
                f"| {case['case']} | failed | failed | failed | failed | failed | failed | failed |"
            )
            continue
        upload = case["throughput"]["upload"]
        download = case["throughput"]["download"]
        packet = case["packet"]
        lines.append(
            f"| {case['case']} | {upload['p50']:.2f} | {upload['cv']:.3f} | "
            f"{download['p50']:.2f} | {download['cv']:.3f} | "
            f"{packet['dropped_frames']['max']:.0f} | "
            f"{packet['guest_tx_token_ring_full']['p50']:.0f}/"
            f"{packet['guest_tx_token_ring_full']['max']:.0f} | "
            f"{packet['guest_rx_dispatch_frames']['max']:.0f} |"
        )
    if failures:
        lines.extend(["", "## Failures", ""])
        lines.extend(f"- {failure}" for failure in failures)
    (out_root / "matrix-summary.md").write_text("\n".join(lines) + "\n")


def default_out_root(root: Path) -> Path:
    if os.environ.get("EVAL_RUN_DIR"):
        return Path(os.environ["EVAL_RUN_DIR"])
    stamp = time.strftime("%Y%m%d_%H%M%S", time.gmtime())
    return root / "results" / "packet-net" / "manual" / f"{stamp}-multiflow-matrix"


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--cases", default="1x1,2x2,4x4", help="comma-separated vCPUxconnection cases")
    parser.add_argument("--repeat", type=int, default=3)
    parser.add_argument("--bulk-bytes", type=int, default=64 * 1024 * 1024)
    parser.add_argument("--chunk-size", type=int, default=DEFAULT_THROUGHPUT_CHUNK_SIZE)
    parser.add_argument(
        "--throughput-payload-mode",
        choices=("pattern", "zero"),
        default="pattern",
        help=(
            "timed throughput payload behavior: pattern verifies every chunk; "
            "zero matches Caladan netperf tcpstream's unchecked buffer shape"
        ),
    )
    parser.add_argument(
        "--packet-spinning-vcpus",
        type=int,
        default=None,
        help=(
            "same-host Packet VM voluntary-yield spin floor; capped at the "
            "case's vCPU count. Defaults to each case's vCPU count to match "
            "a Caladan LC runtime"
        ),
    )
    parser.add_argument(
        "--packet-guaranteed-vcpus",
        type=int,
        default=None,
        help=(
            "same-host Packet VM guaranteed-core floor; defaults to each "
            "case's vCPU count, as in a Caladan LC runtime"
        ),
    )
    parser.add_argument(
        "--packet-priority",
        choices=("latency-critical", "best-effort"),
        default="latency-critical",
        help=(
            "same-host Packet VM scheduler priority. A Caladan LC runtime "
            "uses runtime_priority=lc."
        ),
    )
    parser.add_argument("--packet-mtu", type=int, default=None)
    parser.add_argument(
        "--packet-jumbo-frame",
        choices=("auto", "enabled", "disabled"),
        default=None,
    )
    parser.add_argument("--out", type=Path)
    parser.add_argument(
        "--profile",
        dest="profile",
        action="store_true",
        default=False,
        help="enable guest-side Packet profile counters for diagnostic matrices",
    )
    parser.add_argument(
        "--no-profile",
        dest="profile",
        action="store_false",
        help="keep guest-side Packet profile counters disabled (default)",
    )
    parser.add_argument("--max-cv", type=float, default=0.20)
    parser.add_argument("--min-throughput-mibps", type=float, default=0.0)
    parser.add_argument("--min-scale-ratio", type=float, default=0.85)
    parser.add_argument("--skip-scale-check", action="store_true")
    parser.add_argument("--max-tx-full-p50", type=float, default=64.0)
    parser.add_argument("--max-tx-full-max", type=float, default=1024.0)
    parser.add_argument("--reuse-existing", action="store_true", help="validate existing case summaries under --out")
    args = parser.parse_args()

    if args.repeat <= 0:
        parser.error("--repeat must be positive")
    if args.bulk_bytes <= 0:
        parser.error("--bulk-bytes must be positive")
    if args.chunk_size <= 0:
        parser.error("--chunk-size must be positive")
    if args.packet_spinning_vcpus is not None and args.packet_spinning_vcpus < 0:
        parser.error("--packet-spinning-vcpus must be non-negative")
    if args.packet_guaranteed_vcpus is not None and args.packet_guaranteed_vcpus < 0:
        parser.error("--packet-guaranteed-vcpus must be non-negative")
    if args.packet_mtu is not None and args.packet_mtu <= 0:
        parser.error("--packet-mtu must be positive")

    cases = parse_cases(args.cases)
    root = repo_root()
    out_root = args.out or default_out_root(root)
    out_root.mkdir(parents=True, exist_ok=True)

    case_results = [run_case(args, root, out_root, vcpus, connections) for vcpus, connections in cases]
    failures: list[str] = []
    for result in case_results:
        result_failures = validate_case(args, result)
        result["failures"] = result_failures
        failures.extend(result_failures)
    failures.extend(validate_scale(args, case_results))

    write_summary(out_root, args, case_results, failures)
    print(f"[multiflow-matrix] summary: {out_root / 'matrix-summary.md'}")
    if failures:
        for failure in failures:
            print(f"[multiflow-matrix][fail] {failure}", file=sys.stderr)
        return 1
    print("[multiflow-matrix] PASS")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
