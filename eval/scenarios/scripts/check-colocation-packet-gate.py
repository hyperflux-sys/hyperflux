#!/usr/bin/env python3
"""Validate Packet guardrails for colocation summaries."""

from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path
from typing import Any


NETWORK_LIMITED_KEYS = (
    ("packet_service", "dropped_frames"),
    ("packet_service", "external_rx_dropped_frames"),
    ("guest_profile", "tx_token_ring_full"),
    ("guest_profile", "rx_dispatch_frames"),
    ("guest_profile", "rx_dispatch_drops"),
    ("dpdk", "tx_partial_bursts"),
    ("dpdk", "tx_unsent_frames"),
)


def as_u64(value: Any) -> int:
    if isinstance(value, bool):
        return int(value)
    if isinstance(value, int):
        return max(0, value)
    if isinstance(value, float):
        return max(0, int(value))
    return 0


def load_summary(path: Path) -> dict[str, Any]:
    if path.is_dir():
        summary_path = path / "summary.json"
        if summary_path.exists():
            path = summary_path
        elif (path / "derived").is_dir():
            packet_path = path / "derived" / "packet-net-workload-verdict.json"
            colocation_path = path / "derived" / "colocation_result.json"
            packet = (
                json.loads(packet_path.read_text())
                if packet_path.exists()
                else {"classification": "missing"}
            )
            colocation = json.loads(colocation_path.read_text()) if colocation_path.exists() else {"verdict": "missing"}
            return {
                "snapshots": [
                    {
                        "snapshot": str(path),
                        "packet_verdict": packet,
                        "colocation_result": colocation,
                        "workload_counts": {},
                    }
                ]
            }
        else:
            path = summary_path
    return json.loads(path.read_text())


def colocation_verdict(colocation: dict[str, Any]) -> str:
    return str(colocation.get("colocation_verdict", colocation.get("verdict", colocation.get("classification", "missing"))))


def validate_snapshot(
    index: int,
    item: dict[str, Any],
    require_packet_clean: bool,
    require_colocation_pass: bool,
) -> tuple[dict[str, Any], list[str]]:
    failures: list[str] = []
    snapshot = item.get("snapshot", f"snapshot[{index}]")
    packet = item.get("packet_verdict", {})
    colocation = item.get("colocation_result", {})
    delta = packet.get("delta", {})
    classification = packet.get("classification", "missing")
    colocation_status = colocation_verdict(colocation)

    if require_colocation_pass and colocation_status != "pass":
        failures.append(f"{snapshot}: colocation verdict is {colocation_status}, expected pass")
    if require_packet_clean and classification != "clean":
        failures.append(f"{snapshot}: packet classification is {classification}, expected clean")
    if classification == "network-limited":
        failures.append(f"{snapshot}: packet classification is network-limited")

    counters = {}
    for section, key in NETWORK_LIMITED_KEYS:
        value = as_u64(delta.get(section, {}).get(key, 0))
        counters[f"{section}.{key}"] = value
        if value > 0:
            failures.append(f"{snapshot}: {section}.{key} is {value}, expected 0")

    return (
        {
            "snapshot": snapshot,
            "packet_classification": classification,
            "colocation_verdict": colocation_status,
            "counters": counters,
        },
        failures,
    )


def write_gate_summary(summary_path: Path, result: dict[str, Any]) -> None:
    out_root = summary_path if summary_path.is_dir() else summary_path.parent
    out_json = out_root / "colocation-packet-gate.json"
    out_md = out_root / "colocation-packet-gate.md"
    out_json.write_text(json.dumps(result, indent=2, sort_keys=True) + "\n")
    lines = [
        "# Colocation Packet Gate",
        "",
        f"- status: {result['status']}",
        f"- require colocation pass: {str(result['require_colocation_pass']).lower()}",
        "",
    ]
    for item in result["snapshots"]:
        lines.extend(
            [
                f"- snapshot: `{item['snapshot']}`",
                f"  - packet classification: `{item['packet_classification']}`",
                f"  - colocation verdict: `{item['colocation_verdict']}`",
            ]
        )
        for key, value in item["counters"].items():
            lines.append(f"  - {key}: {value}")
    if result["failures"]:
        lines.extend(["", "## Failures", ""])
        lines.extend(f"- {failure}" for failure in result["failures"])
    out_md.write_text("\n".join(lines) + "\n")


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("summary", type=Path, help="colocation summary.json or its containing directory")
    parser.add_argument("--require-packet-clean", action="store_true")
    parser.add_argument(
        "--require-colocation-pass",
        action="store_true",
        help="also fail when the colocation evaluator did not pass; by default it is diagnostic",
    )
    args = parser.parse_args()

    if not args.summary.exists():
        print(f"[colocation-packet-gate][fail] missing {args.summary}", file=sys.stderr)
        return 1

    summary = load_summary(args.summary)
    items = summary.get("snapshots", [])
    failures: list[str] = []
    snapshots = []
    if not items:
        failures.append("summary has no snapshots")
    for index, item in enumerate(items):
        snapshot_result, snapshot_failures = validate_snapshot(
            index,
            item,
            args.require_packet_clean,
            args.require_colocation_pass,
        )
        snapshots.append(snapshot_result)
        failures.extend(snapshot_failures)

    result = {
        "status": "failed" if failures else "passed",
        "summary": str(args.summary),
        "require_colocation_pass": args.require_colocation_pass,
        "snapshots": snapshots,
        "failures": failures,
    }
    write_gate_summary(args.summary, result)
    if failures:
        for failure in failures:
            print(f"[colocation-packet-gate][fail] {failure}", file=sys.stderr)
        return 1
    print(f"[colocation-packet-gate] PASS {args.summary}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
