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
HARD_ZERO_DPDK_KEYS = ("tx_partial_bursts", "tx_unsent_frames")
DEFAULT_FORBIDDEN_CLASSIFICATIONS = ("network-limited",)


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
