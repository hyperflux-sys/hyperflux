#!/usr/bin/env python3
"""Validate Packet benchmark summaries against hard networking guardrails."""

from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path
from typing import Any


HARD_ZERO_PACKET_KEYS = (
    "dropped_frames",
    "external_rx_dropped_frames",
    "guest_rx_dispatch_frames",
    "guest_rx_dispatch_drops",
)
HARD_ZERO_DPDK_KEYS = (
    "tx_partial_bursts",
    "tx_unsent_frames",
    "eth_rx_missed",
    "eth_rx_errors",
    "eth_rx_nombuf",
    "eth_tx_errors",
)
DEFAULT_FORBIDDEN_CLASSIFICATIONS = ("network-limited",)
NORMAL_MTU = 1500


def stats_from_number(value: float) -> dict[str, float]:
    return {"min": value, "p50": value, "p90": value, "p99": value, "max": value}


def merge_stats(stats: list[dict[str, float]]) -> dict[str, float]:
    if not stats:
        return stats_from_number(0.0)
    keys = ("min", "p50", "p90", "p99", "max")
    return {key: max(float(item.get(key, 0.0)) for item in stats) for key in keys}


def mode_matches(row_mode: str | None, wanted: str | None) -> bool:
    return wanted is None or row_mode == wanted


def packet_stats(summary: dict[str, Any], key: str, mode: str | None) -> dict[str, float]:
    values: list[dict[str, float]] = []
    packet_deltas = summary.get("packet_deltas", {})
    if isinstance(packet_deltas, list):
        for row in packet_deltas:
            if row.get("key") == key and mode_matches(row.get("mode"), mode):
                stats = row.get("stats", {})
                values.append({name: float(stats.get(name, 0.0)) for name in ("min", "p50", "p90", "p99", "max")})
    elif isinstance(packet_deltas, dict):
        for row_mode, counters in packet_deltas.items():
            if mode_matches(row_mode, mode):
                values.append(stats_from_number(float(counters.get(key, 0.0))))
    return merge_stats(values)


def phase_stats(summary: dict[str, Any], section: str, key: str, mode: str | None) -> dict[str, float]:
    values: list[dict[str, float]] = []
    for row in summary.get("phase_deltas", []):
        if not isinstance(row, dict) or not mode_matches(row.get("mode"), mode):
            continue
        if row.get("section") == section and row.get("key") == key:
            stats = row.get("stats", {})
            values.append({name: float(stats.get(name, 0.0)) for name in ("min", "p50", "p90", "p99", "max")})
            continue
        delta = row.get("delta")
        if isinstance(delta, dict):
            value = delta.get(section, {}).get(key, 0.0)
            values.append(stats_from_number(float(value)))
    return merge_stats(values)


def combined_stats(summary: dict[str, Any], section: str, key: str, mode: str | None) -> dict[str, float]:
    if section == "packet_service":
        return merge_stats([packet_stats(summary, key, mode), phase_stats(summary, section, key, mode)])
    return phase_stats(summary, section, key, mode)


def throughput_rows(summary: dict[str, Any], mode: str | None) -> list[dict[str, Any]]:
    rows = []
    for row in summary.get("throughput", []):
        if not mode_matches(row.get("mode"), mode):
            continue
        if "stats_mibps" in row:
            stats = row["stats_mibps"]
            p50 = float(stats.get("p50", 0.0))
            min_value = float(stats.get("min", 0.0))
        else:
            p50 = float(row.get("mibps", 0.0))
            min_value = p50
        rows.append(
            {
                "mode": row.get("mode", ""),
                "flow": row.get("flow", ""),
                "direction": row.get("direction", ""),
                "min": min_value,
                "p50": p50,
            }
        )
    return rows


def bottleneck_classification(summary: dict[str, Any]) -> str | None:
    verdict = summary.get("bottleneck_verdict")
    if isinstance(verdict, dict):
        return verdict.get("classification")
    return None


def packet_vm_snapshots(summary: dict[str, Any], mode: str | None, prefix: str = "summary") -> list[tuple[str, dict[str, Any]]]:
    snapshots: list[tuple[str, dict[str, Any]]] = []
    for idx, row in enumerate(summary.get("phase_deltas", [])):
        if not isinstance(row, dict) or not mode_matches(row.get("mode"), mode):
            continue
        delta = row.get("delta")
        if not isinstance(delta, dict):
            continue
        packet_service = delta.get("packet_service")
        if not isinstance(packet_service, dict):
            continue
        packet_vms = packet_service.get("packet_vms_after")
        if not isinstance(packet_vms, list):
            continue
        for vm in packet_vms:
            if isinstance(vm, dict):
                snapshots.append((f"{prefix}.phase_deltas[{idx}]", vm))

    for idx, run in enumerate(summary.get("runs", [])):
        if not isinstance(run, dict):
            continue
        nested = run.get("summary")
        if isinstance(nested, dict):
            snapshots.extend(packet_vm_snapshots(nested, mode, f"{prefix}.runs[{idx}].summary"))
    return snapshots


def dpdk_backend_snapshots(summary: dict[str, Any], mode: str | None, prefix: str = "summary") -> list[tuple[str, dict[str, Any]]]:
    snapshots: list[tuple[str, dict[str, Any]]] = []
    for idx, backend in enumerate(summary.get("dpdk_backends", [])):
        if isinstance(backend, dict) and mode_matches(backend.get("mode"), mode):
            snapshots.append((f"{prefix}.dpdk_backends[{idx}]", backend))

    for idx, run in enumerate(summary.get("runs", [])):
        if not isinstance(run, dict):
            continue
        nested = run.get("summary")
        if isinstance(nested, dict):
            snapshots.extend(dpdk_backend_snapshots(nested, mode, f"{prefix}.runs[{idx}].summary"))
    return snapshots


def optional_int(value: Any) -> int | None:
    if isinstance(value, bool):
        return None
    if isinstance(value, int):
        return value
    if isinstance(value, float) and value.is_integer():
        return int(value)
    return None


def write_gate_summary(path: Path, result: dict[str, Any]) -> None:
    out_json = path.with_name(path.stem + "-packet-gate.json")
    out_md = path.with_name(path.stem + "-packet-gate.md")
    out_json.write_text(json.dumps(result, indent=2, sort_keys=True) + "\n")
    lines = [
        "# Packet Summary Gate",
        "",
        f"- status: {result['status']}",
        f"- summary: `{path}`",
        f"- bottleneck classification: `{result.get('bottleneck_classification') or 'missing'}`",
        "",
        "## Counters",
        "",
    ]
    for item in result["counters"]:
        lines.append(
            f"- {item['section']}.{item['key']}: p50={item['stats']['p50']:.0f} max={item['stats']['max']:.0f}"
        )
    lines.extend(["", "## Throughput", ""])
    for item in result["throughput"]:
        lines.append(
            f"- {item['flow']} {item['direction']}: min={item['min']:.2f} p50={item['p50']:.2f} MiB/s"
        )
    if result["failures"]:
        lines.extend(["", "## Failures", ""])
        lines.extend(f"- {failure}" for failure in result["failures"])
    out_md.write_text("\n".join(lines) + "\n")


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("summary", type=Path)
    parser.add_argument("--mode", default=None)
    parser.add_argument("--min-throughput-mibps", type=float, default=0.0)
    parser.add_argument("--max-tx-full-p50", type=float, default=0.0)
    parser.add_argument("--max-tx-full-max", type=float, default=0.0)
    parser.add_argument("--max-dpdk-tx-full-max", type=float, default=float("inf"))
    parser.add_argument(
        "--require-normal-mtu",
        action="store_true",
        help="fail if matching Packet VM snapshots report jumbo enabled or effective MTU above 1500",
    )
    parser.add_argument(
        "--require-packet-mtu",
        type=int,
        default=None,
        help="fail if matching Packet VM snapshots do not report this effective/status MTU",
    )
    parser.add_argument(
        "--require-dpdk-mtu",
        type=int,
        default=None,
        help="fail if matching DPDK backend snapshots do not report this MTU/max_mtu",
    )
    parser.add_argument(
        "--forbid-classification",
        action="append",
        default=list(DEFAULT_FORBIDDEN_CLASSIFICATIONS),
        help="bottleneck classification that should fail the gate; repeatable",
    )
    parser.add_argument(
        "--allow-classification",
        action="append",
        default=[],
        help="remove a classification from the forbidden set; repeatable",
    )
    parser.add_argument("--require-bottleneck-verdict", action="store_true")
    args = parser.parse_args()

    if not args.summary.exists():
        print(f"[packet-summary-gate][fail] missing summary {args.summary}", file=sys.stderr)
        return 1

    summary = json.loads(args.summary.read_text())
    failures: list[str] = []
    classification = bottleneck_classification(summary)
    forbidden = set(args.forbid_classification or [])
    forbidden.difference_update(args.allow_classification or [])
    if args.require_bottleneck_verdict and classification is None:
        failures.append("summary is missing bottleneck_verdict")
    if classification in forbidden:
        failures.append(f"bottleneck classification is forbidden: {classification}")

    counters = []
    for key in HARD_ZERO_PACKET_KEYS:
        stats = combined_stats(summary, "packet_service", key, args.mode)
        counters.append({"section": "packet_service", "key": key, "stats": stats})
        if stats["max"] > 0:
            failures.append(f"packet_service.{key} max is {stats['max']:.0f}, expected 0")

    tx_full = combined_stats(summary, "packet_service", "guest_tx_token_ring_full", args.mode)
    counters.append({"section": "packet_service", "key": "guest_tx_token_ring_full", "stats": tx_full})
    if tx_full["p50"] > args.max_tx_full_p50:
        failures.append(
            f"packet_service.guest_tx_token_ring_full p50 {tx_full['p50']:.0f} "
            f"exceeds {args.max_tx_full_p50:.0f}"
        )
    if tx_full["max"] > args.max_tx_full_max:
        failures.append(
            f"packet_service.guest_tx_token_ring_full max {tx_full['max']:.0f} "
            f"exceeds {args.max_tx_full_max:.0f}"
        )

    for key in HARD_ZERO_DPDK_KEYS:
        stats = combined_stats(summary, "dpdk", key, args.mode)
        counters.append({"section": "dpdk", "key": key, "stats": stats})
        if stats["max"] > 0:
            failures.append(f"dpdk.{key} max is {stats['max']:.0f}, expected 0")
    dpdk_tx_full = combined_stats(summary, "dpdk", "tx_full_bursts", args.mode)
    counters.append({"section": "dpdk", "key": "tx_full_bursts", "stats": dpdk_tx_full})
    if dpdk_tx_full["max"] > args.max_dpdk_tx_full_max:
        failures.append(
            f"dpdk.tx_full_bursts max {dpdk_tx_full['max']:.0f} "
            f"exceeds {args.max_dpdk_tx_full_max:.0f}"
        )

    packet_vm_checks = []
    dpdk_backend_checks = []
    required_packet_mtu = args.require_packet_mtu
    required_dpdk_mtu = args.require_dpdk_mtu
    if args.require_normal_mtu:
        if required_packet_mtu not in (None, NORMAL_MTU):
            failures.append(
                f"--require-normal-mtu conflicts with --require-packet-mtu={required_packet_mtu}"
            )
        if required_dpdk_mtu not in (None, NORMAL_MTU):
            failures.append(f"--require-normal-mtu conflicts with --require-dpdk-mtu={required_dpdk_mtu}")
        required_packet_mtu = NORMAL_MTU
        required_dpdk_mtu = NORMAL_MTU

    if required_packet_mtu is not None:
        snapshots = packet_vm_snapshots(summary, args.mode)
        if not snapshots:
            failures.append("summary has no matching Packet VM snapshots for MTU validation")
        for location, vm in snapshots:
            vm_id = vm.get("vm_id", "unknown")
            effective_mtu = optional_int(vm.get("effective_mtu"))
            status_mtu = optional_int(vm.get("mtu"))
            jumbo_enabled = vm.get("jumbo_enabled")
            packet_vm_checks.append(
                {
                    "location": location,
                    "vm_id": vm_id,
                    "effective_mtu": effective_mtu,
                    "mtu": status_mtu,
                    "jumbo_enabled": jumbo_enabled,
                }
            )
            expected_jumbo = required_packet_mtu > NORMAL_MTU
            if jumbo_enabled is not expected_jumbo:
                failures.append(
                    f"{location} VM {vm_id} jumbo_enabled={jumbo_enabled!r}; expected {expected_jumbo}"
                )
            if effective_mtu is None:
                failures.append(f"{location} VM {vm_id} is missing numeric effective_mtu evidence")
            elif effective_mtu != required_packet_mtu:
                failures.append(
                    f"{location} VM {vm_id} effective_mtu {effective_mtu} is not {required_packet_mtu}"
                )
            if status_mtu is None:
                failures.append(f"{location} VM {vm_id} is missing numeric mtu evidence")
            elif status_mtu != required_packet_mtu:
                failures.append(f"{location} VM {vm_id} mtu {status_mtu} is not {required_packet_mtu}")

    if required_dpdk_mtu is not None:
        dpdk_snapshots = dpdk_backend_snapshots(summary, args.mode)
        if not dpdk_snapshots:
            failures.append("summary has no matching DPDK backend snapshots for MTU validation")
        for location, backend in dpdk_snapshots:
            backend_kind = backend.get("backend", "unknown")
            mtu = optional_int(backend.get("mtu"))
            max_mtu = optional_int(backend.get("max_mtu"))
            frame_capacity = optional_int(backend.get("frame_capacity"))
            rx_queues = optional_int(backend.get("rx_queues"))
            tx_queues = optional_int(backend.get("tx_queues"))
            dpdk_backend_checks.append(
                {
                    "location": location,
                    "mode": backend.get("mode"),
                    "backend": backend_kind,
                    "driver_name": backend.get("driver_name"),
                    "mtu": mtu,
                    "max_mtu": max_mtu,
                    "frame_capacity": frame_capacity,
                    "rx_queues": rx_queues,
                    "tx_queues": tx_queues,
                }
            )
            if mtu != required_dpdk_mtu:
                failures.append(f"{location} DPDK backend {backend_kind} mtu {mtu} is not {required_dpdk_mtu}")
            if max_mtu != required_dpdk_mtu:
                failures.append(
                    f"{location} DPDK backend {backend_kind} max_mtu {max_mtu} is not {required_dpdk_mtu}"
                )
            expected_frame_capacity = required_dpdk_mtu + 14
            if frame_capacity is None:
                failures.append(f"{location} DPDK backend {backend_kind} is missing frame_capacity")
            elif frame_capacity < expected_frame_capacity:
                failures.append(
                    f"{location} DPDK backend {backend_kind} frame_capacity {frame_capacity} "
                    f"is below {expected_frame_capacity}"
                )
            if rx_queues != 1 or tx_queues != 1:
                failures.append(
                    f"{location} DPDK backend {backend_kind} rx_queues={rx_queues} tx_queues={tx_queues}; expected 1/1"
                )

    throughput = throughput_rows(summary, args.mode)
    if not throughput:
        failures.append("summary has no matching throughput rows")
    for row in throughput:
        if row["p50"] <= 0:
            failures.append(f"{row['flow']} {row['direction']} p50 throughput is not positive")
        if args.min_throughput_mibps > 0 and row["p50"] < args.min_throughput_mibps:
            failures.append(
                f"{row['flow']} {row['direction']} p50 {row['p50']:.2f} MiB/s "
                f"is below {args.min_throughput_mibps:.2f} MiB/s"
            )

    result = {
        "status": "failed" if failures else "passed",
        "summary": str(args.summary),
        "mode": args.mode,
        "bottleneck_classification": classification,
        "counters": counters,
        "packet_vm_checks": packet_vm_checks,
        "dpdk_backend_checks": dpdk_backend_checks,
        "throughput": throughput,
        "failures": failures,
    }
    write_gate_summary(args.summary, result)
    if failures:
        for failure in failures:
            print(f"[packet-summary-gate][fail] {failure}", file=sys.stderr)
        return 1
    print(f"[packet-summary-gate] PASS {args.summary}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
