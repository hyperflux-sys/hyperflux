#!/usr/bin/env python3
"""Combine a repeated campaign into the input of plot.py.

Reads ROOT/analysis, which `run.sh --campaign` writes, and takes the median of every
number over the runs of a cell. Latency columns also get their lowest and highest
value, which plot.py draws as bars. A cell is "ok" only if the server kept up with
the load in every run; plot.py leaves the others out.
"""

import argparse
import csv
from collections import defaultdict
from pathlib import Path
from statistics import median

LATENCY = ("lc_rtt_p50_us", "lc_rtt_p99_us", "lc_rtt_p999_us")


def read(path: Path) -> list[dict[str, str]]:
    with path.open(newline="") as f:
        return list(csv.DictReader(f))


def numbers(rows: list[dict[str, str]], field: str) -> list[float]:
    try:
        return [float(row[field]) for row in rows]
    except ValueError:
        return []


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--root", required=True, type=Path, help="campaign directory")
    parser.add_argument("--out", required=True, type=Path, help="CSV to write")
    args = parser.parse_args()

    cells = defaultdict(list)
    for attempt in read(args.root / "analysis/attempts.csv"):
        metrics = args.root / "analysis/extracted" / attempt["id"] / "metrics.csv"
        cells[attempt["case"], int(attempt["rate"])] += [
            (attempt, row)
            for row in read(metrics)
            if (row["config"], row["rate"]) == (attempt["case"], attempt["rate"])
        ]

    output = []
    for _, runs in sorted(cells.items()):
        rows = [row for _, row in runs]
        valid = sum(a["latency_valid"].lower() == "true" for a, _ in runs)
        combined = dict(rows[0])
        for field in combined:
            if field.startswith(("lc_", "be_")) and (values := numbers(rows, field)):
                combined[field] = median(values)
        for field in LATENCY:
            values = numbers(rows, field)
            combined[f"{field}_min"] = min(values, default="")
            combined[f"{field}_max"] = max(values, default="")
        combined["repetitions"] = len(rows)
        combined["valid_repetitions"] = valid
        combined["status"] = "ok" if valid == len(rows) else "partial"
        combined["lc_latency_valid"] = str(valid > 0).lower()
        output.append(combined)

    args.out.parent.mkdir(parents=True, exist_ok=True)
    with args.out.open("w", newline="") as f:
        writer = csv.DictWriter(f, fieldnames=list(output[0]))
        writer.writeheader()
        writer.writerows(output)


if __name__ == "__main__":
    main()
