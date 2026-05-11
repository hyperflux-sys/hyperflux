#!/usr/bin/env python3
"""Merge thread-spawn comparator ns results with HyperFlux uthread results."""

from __future__ import annotations

import argparse
import csv
import re
from pathlib import Path


THREAD_HEADER = [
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
OUT_HEADER = [
    "environment",
    "runtime",
    "spawn_kind",
    "config",
    "metric",
    "min_ns",
    "p50_ns",
    "p90_ns",
    "p99_ns",
    "max_ns",
    "baseline_overhead_ns",
    "source_unit",
]


def parse_env(path: Path) -> dict[str, str]:
    values: dict[str, str] = {}
    if not path.is_file():
        return values
    for line in path.read_text(errors="replace").splitlines():
        if "=" in line:
            key, value = line.split("=", 1)
            values[key.strip()] = value.strip()
    return values


def discover_tsc_khz(uthread_dir: Path, explicit: int | None) -> int:
    if explicit:
        return explicit

    metadata = parse_env(uthread_dir / "metadata.env")
    for key in ("TSC_KHZ", "HOST_TSC_KHZ", "host_tsc_khz"):
        value = metadata.get(key)
        if value and value.isdigit():
            return int(value)

    run_log = uthread_dir / "run.log"
    if run_log.is_file():
        text = run_log.read_text(errors="replace")
        match = re.search(r"(?:host_)?tsc_khz[=: ]+([0-9]+)", text, re.IGNORECASE)
        if match:
            return int(match.group(1))

    raise SystemExit(
        "[thread-spawn][error] could not find HyperFlux TSC frequency; "
        "add TSC_KHZ to metadata.env or pass --tsc-khz"
    )


def cycles_to_ns(cycles: str, tsc_khz: int) -> str:
    return str(int(int(cycles) * 1_000_000 // tsc_khz))


def uthread_aggregated_unit(metadata: dict[str, str]) -> str:
    unit = metadata.get("UNIT") or metadata.get("AGGREGATED_UNIT") or "cycles"
    return unit.strip().lower()


def uthread_value_to_ns(value: str, unit: str, tsc_khz: int | None) -> str:
    if unit == "ns":
        return value
    if unit == "cycles":
        if tsc_khz is None:
            raise SystemExit("[thread-spawn][error] TSC frequency required for cycle-valued HyperFlux results")
        return cycles_to_ns(value, tsc_khz)
    raise SystemExit(f"[thread-spawn][error] unsupported HyperFlux aggregated unit: {unit}")


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--thread-spawn", required=True, type=Path)
    parser.add_argument("--uthread", required=True, type=Path)
    parser.add_argument("--output", type=Path)
    parser.add_argument("--tsc-khz", type=int)
    args = parser.parse_args()

    thread_csv = args.thread_spawn / "aggregated.csv"
    uthread_csv = args.uthread / "aggregated.csv"
    output = args.output or args.thread_spawn / "comparison.csv"
    uthread_metadata = parse_env(args.uthread / "metadata.env")
    uthread_unit = uthread_aggregated_unit(uthread_metadata)
    tsc_khz = None if uthread_unit == "ns" else discover_tsc_khz(args.uthread, args.tsc_khz)

    rows: list[dict[str, str]] = []
    with thread_csv.open(newline="") as f:
        reader = csv.DictReader(f)
        if reader.fieldnames != THREAD_HEADER:
            raise SystemExit(f"[thread-spawn][error] unexpected thread-spawn header: {reader.fieldnames}")
        for row in reader:
            rows.append(
                {
                    "environment": row["environment"],
                    "runtime": row["runtime"],
                    "spawn_kind": "native",
                    "config": row["config"],
                    "metric": row["metric"],
                    "min_ns": row["min"],
                    "p50_ns": row["p50"],
                    "p90_ns": row["p90"],
                    "p99_ns": row["p99"],
                    "max_ns": row["max"],
                    "baseline_overhead_ns": row["baseline_overhead"],
                    "source_unit": "ns",
                }
            )

    with uthread_csv.open(newline="") as f:
        reader = csv.DictReader(f)
        source_unit = "ns" if uthread_unit == "ns" else f"cycles@{tsc_khz}khz"
        for row in reader:
            spawn_kind = row.get("spawn_kind") or "joinable"
            rows.append(
                {
                    "environment": "hyperflux",
                    "runtime": "uthread",
                    "spawn_kind": spawn_kind,
                    "config": row["config"],
                    "metric": row["metric"],
                    "min_ns": uthread_value_to_ns(row["min"], uthread_unit, tsc_khz),
                    "p50_ns": uthread_value_to_ns(row["p50"], uthread_unit, tsc_khz),
                    "p90_ns": uthread_value_to_ns(row["p90"], uthread_unit, tsc_khz),
                    "p99_ns": uthread_value_to_ns(row["p99"], uthread_unit, tsc_khz),
                    "max_ns": uthread_value_to_ns(row["max"], uthread_unit, tsc_khz),
                    "baseline_overhead_ns": uthread_value_to_ns(row["baseline_overhead"], uthread_unit, tsc_khz),
                    "source_unit": source_unit,
                }
            )

    with output.open("w", newline="") as f:
        writer = csv.DictWriter(f, fieldnames=OUT_HEADER)
        writer.writeheader()
        writer.writerows(rows)

    print(f"[thread-spawn] wrote comparison: {output}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
