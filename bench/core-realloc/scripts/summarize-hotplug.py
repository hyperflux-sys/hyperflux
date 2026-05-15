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
    groups: dict[tuple[str, str, str], list[int]] = defaultdict(list)
    with samples_path.open(newline="") as handle:
        for row in csv.DictReader(handle):
            if row.get("phase") != "measure" or row.get("status") != "ok":
                continue
            backend = row["backend"]
            operation = row["operation"]
            for metric in METRICS:
                value = row.get(metric, "")
                if value:
                    groups[(backend, operation, metric)].append(int(value))

    writer = csv.writer(sys.stdout)
    writer.writerow(("backend", "operation", "metric", "n", "min", "max", "mean", "p50", "p95", "p99"))
    for (backend, operation, metric), values in sorted(groups.items()):
        values.sort()
        writer.writerow(
            (
                backend,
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
