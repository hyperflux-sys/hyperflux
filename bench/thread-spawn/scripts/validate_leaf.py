#!/usr/bin/env python3
"""Validate a leaf benchmark aggregated.csv file."""

from __future__ import annotations

import csv
import sys
from pathlib import Path


EXPECTED_HEADER = [
    "config",
    "metric",
    "min",
    "p50",
    "p90",
    "p99",
    "max",
    "baseline_overhead",
]
EXPECTED_METRICS = {
    "spawn_call",
    "spawn_to_entry",
    "spawn_join_roundtrip",
}


def main() -> int:
    if len(sys.argv) != 2:
        print("usage: validate_leaf.py AGGREGATED_CSV", file=sys.stderr)
        return 2

    path = Path(sys.argv[1])
    if not path.is_file():
        print(f"[thread-spawn][error] missing aggregated csv: {path}", file=sys.stderr)
        return 1

    with path.open(newline="") as f:
        reader = csv.DictReader(f)
        if reader.fieldnames != EXPECTED_HEADER:
            print(
                f"[thread-spawn][error] unexpected header in {path}: {reader.fieldnames}",
                file=sys.stderr,
            )
            return 1

        rows = list(reader)

    if not rows:
        print(f"[thread-spawn][error] no rows in {path}", file=sys.stderr)
        return 1

    seen_metrics = set()
    for row in rows:
        metric = row["metric"]
        seen_metrics.add(metric)
        values = [int(row[col]) for col in ["min", "p50", "p90", "p99", "max"]]
        if values != sorted(values):
            print(f"[thread-spawn][error] non-monotonic percentiles in {path}: {row}", file=sys.stderr)
            return 1
        if values[1] <= 0:
            print(f"[thread-spawn][error] non-positive p50 in {path}: {row}", file=sys.stderr)
            return 1
        if values[1] >= 100_000_000:
            print(f"[thread-spawn][error] p50 sanity bound failed in {path}: {row}", file=sys.stderr)
            return 1

    missing = EXPECTED_METRICS - seen_metrics
    if missing:
        print(f"[thread-spawn][error] missing metrics in {path}: {sorted(missing)}", file=sys.stderr)
        return 1

    return 0


if __name__ == "__main__":
    raise SystemExit(main())
