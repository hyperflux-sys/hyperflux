#!/usr/bin/env python3
"""Summarize core hotplug benchmark samples."""

from __future__ import annotations

import csv
import math
import statistics
import sys
from collections import defaultdict
from pathlib import Path


METRICS = ("api_ns", "guest_visible_ns", "total_ns")


def percentile(values: list[int], q: float) -> int:
    if not values:
        raise ValueError("empty values")
    index = max(0, min(len(values) - 1, math.ceil(q * len(values)) - 1))
    return values[index]


def main() -> int:
    if len(sys.argv) != 2:
        print("usage: summarize-hotplug.py samples.csv", file=sys.stderr)
        return 2

    samples_path = Path(sys.argv[1])
    groups: dict[tuple[str, str, str, str], list[int]] = defaultdict(list)
    with samples_path.open(newline="") as handle:
        reader = csv.DictReader(handle)
        has_workload = "workload" in (reader.fieldnames or [])
        for row in reader:
            if row.get("phase") != "measure" or row.get("status") != "ok":
                continue
            backend = row["backend"]
            workload = row.get("workload", "")
            if has_workload and workload not in ("yielding", "non-yielding"):
                raise ValueError(f"missing or invalid workload: {workload!r}")
            operation = row["operation"]
            for metric in METRICS:
                value = row.get(metric, "")
                if value:
                    groups[(backend, workload, operation, metric)].append(int(value))

    writer = csv.writer(sys.stdout)
    writer.writerow(
        ("backend",) + (("workload",) if has_workload else ()) +
        ("operation", "metric", "n", "min", "max", "mean", "p50", "p95", "p99")
    )
    for (backend, workload, operation, metric), values in sorted(groups.items()):
        values.sort()
        writer.writerow(
            (
                backend,
                *((workload,) if has_workload else ()),
                operation,
                metric,
                len(values),
                values[0],
                values[-1],
                round(statistics.fmean(values), 1),
                percentile(values, 0.50),
                percentile(values, 0.95),
                percentile(values, 0.99),
            )
        )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
