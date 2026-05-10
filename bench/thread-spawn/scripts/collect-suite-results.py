#!/usr/bin/env python3
"""Combine per-environment leaf aggregated.csv files into one suite CSV."""

from __future__ import annotations

import csv
import sys
from pathlib import Path


LEAF_HEADER = [
    "config",
    "metric",
    "min",
    "p50",
    "p90",
    "p99",
    "max",
    "baseline_overhead",
]
SUITE_HEADER = [
    "environment",
    "runtime",
    "config",
    "metric",
    "min",
    "p50",
    "p90",
    "p99",
    "max",
    "baseline_overhead",
    "unit",
]


def main() -> int:
    if len(sys.argv) != 2:
        print("usage: collect-suite-results.py RESULTS_DIR", file=sys.stderr)
        return 2

    root = Path(sys.argv[1])
    env_root = root / "env"
    rows: list[dict[str, str]] = []

    for aggregated in sorted(env_root.glob("*/*/aggregated.csv")):
        runtime_dir = aggregated.parent
        environment = runtime_dir.parent.name
        runtime = runtime_dir.name
        with aggregated.open(newline="") as f:
            reader = csv.DictReader(f)
            if reader.fieldnames != LEAF_HEADER:
                print(f"[thread-spawn][error] unexpected header in {aggregated}: {reader.fieldnames}", file=sys.stderr)
                return 1
            for row in reader:
                values = [int(row[col]) for col in ["min", "p50", "p90", "p99", "max"]]
                if values != sorted(values):
                    print(f"[thread-spawn][error] non-monotonic row in {aggregated}: {row}", file=sys.stderr)
                    return 1
                if values[1] <= 0:
                    print(f"[thread-spawn][error] non-positive p50 in {aggregated}: {row}", file=sys.stderr)
                    return 1
                rows.append(
                    {
                        "environment": environment,
                        "runtime": runtime,
                        "config": row["config"],
                        "metric": row["metric"],
                        "min": row["min"],
                        "p50": row["p50"],
                        "p90": row["p90"],
                        "p99": row["p99"],
                        "max": row["max"],
                        "baseline_overhead": row["baseline_overhead"],
                        "unit": "ns",
                    }
                )

    if not rows:
        print(f"[thread-spawn][error] no leaf aggregated.csv files under {env_root}", file=sys.stderr)
        return 1

    out = root / "aggregated.csv"
    with out.open("w", newline="") as f:
        writer = csv.DictWriter(f, fieldnames=SUITE_HEADER)
        writer.writeheader()
        writer.writerows(rows)

    print(f"[thread-spawn] wrote suite aggregation: {out}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
