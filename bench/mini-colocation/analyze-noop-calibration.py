#!/usr/bin/env python3
"""Summarize same-path memcached/noop calibration runs.

Expected input is an output root containing these four mini-colocation cells:

  fc-static-memcached/
  fc-static-noop/
  hyperflux-memcached/
  hyperflux-noop/

The script compares whole-run warmup-excluded driver summaries and phase-middle
latency windows. Phase-middle windows intentionally use the middle 50% of each
measured phase to avoid boundary catch-up/backlog effects.
"""

from __future__ import annotations

import argparse
import csv
import json
import math
from pathlib import Path
from typing import Any


CELL_PATHS = {
    "firecracker_memcached": (
        "fc-static-memcached/fc-static-memcached-x264/lc-memcached/driver"
    ),
    "firecracker_noop": "fc-static-noop/fc-static-memcached-noop-x264/lc-memcached/driver",
}


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("root", type=Path, help="noop calibration result root")
    parser.add_argument(
        "--out-json",
        type=Path,
        default=None,
        help="summary JSON path [default: ROOT/noop-calibration-summary.json]",
    )
    parser.add_argument(
        "--out-csv",
        type=Path,
        default=None,
        help="window CSV path [default: ROOT/noop-calibration-windows.csv]",
    )
    args = parser.parse_args()

    root = args.root
    if not root.is_dir():
        raise SystemExit(f"result root does not exist: {root}")

    out_json = args.out_json or root / "noop-calibration-summary.json"
    out_csv = args.out_csv or root / "noop-calibration-windows.csv"

    cells = discover_cells(root)
    phases = discover_phases(root)
    windows = phase_middle_windows(phases)
    summary = {
        "root": str(root),
        "phases": phases,
        "windows": {
            name: {"start_s": lo, "end_s": hi} for name, (lo, hi) in windows.items()
        },
        "cells": {},
        "residuals": {},
        "phase_tax": {},
    }

    window_rows: list[dict[str, Any]] = []
    window_stats: dict[str, dict[str, dict[str, float | int]]] = {}
    for cell_name, cell_dir in cells.items():
        cell_summary = load_json(cell_dir / "summary.json")
        cell_windows = summarize_latency_windows(cell_dir / "raw/latency.csv", windows)
        summary["cells"][cell_name] = {
            "summary_path": str(cell_dir / "summary.json"),
            "total_ops": cell_summary["total_ops"],
            "throughput_ops_s": cell_summary["throughput_ops_s"],
            "errors": cell_summary["errors"],
            "p50_us": ns_to_us(cell_summary["p50_ns"]),
            "p95_us": ns_to_us(cell_summary["p95_ns"]),
            "p99_us": ns_to_us(cell_summary["p99_ns"]),
            "p999_us": ns_to_us(cell_summary["p999_ns"]),
            "wire_p99_us": ns_to_us(cell_summary["wire_p99_ns"]),
            "wire_p999_us": ns_to_us(cell_summary["wire_p999_ns"]),
            "pipeline_wait_p99_us": ns_to_us(cell_summary["pipeline_wait_p99_ns"]),
            "pipeline_wait_p999_us": ns_to_us(cell_summary["pipeline_wait_p999_ns"]),
            "server_timing_samples": cell_summary.get("server_timing_samples", 0),
            "server_rx_ready_timing_samples": cell_summary.get(
                "server_rx_ready_timing_samples", 0
            ),
            "server_rx_ready_to_reply_start_p99_us": ns_to_us(
                cell_summary.get("server_rx_ready_to_reply_start_p99_ns", 0)
            ),
            "server_rx_ready_to_reply_start_p999_us": ns_to_us(
                cell_summary.get("server_rx_ready_to_reply_start_p999_ns", 0)
            ),
            "windows": cell_windows,
        }
        window_stats[cell_name] = cell_windows
        for window_name, stats in cell_windows.items():
            window_rows.append({"cell": cell_name, "window": window_name, **stats})

    add_residual(summary, window_stats, "firecracker", "firecracker_memcached", "firecracker_noop")
    add_residual(summary, window_stats, "hyperflux", "hyperflux_memcached", "hyperflux_noop")

    out_json.write_text(json.dumps(summary, indent=2, sort_keys=True) + "\n")
    write_csv(out_csv, window_rows)
    print(f"noop calibration summary: {out_json}")
    print(f"noop calibration windows: {out_csv}")
    return 0


def discover_cells(root: Path) -> dict[str, Path]:
    cells = {
        name: root / rel for name, rel in CELL_PATHS.items()
    }
    cells["hyperflux_memcached"] = one_glob(
        root,
        "hyperflux-memcached/hyperflux-memcached-x264/mini-colocation-memcached-x264/*/memcached",
    )
    cells["hyperflux_noop"] = one_glob(
        root,
        "hyperflux-noop/hyperflux-memcached-noop-x264/mini-colocation-memcached-noop-x264/*/memcached",
    )
    for name, path in cells.items():
        if not (path / "summary.json").is_file():
            raise SystemExit(f"missing {name} summary: {path / 'summary.json'}")
        if not (path / "raw/latency.csv").is_file():
            raise SystemExit(f"missing {name} raw latency CSV: {path / 'raw/latency.csv'}")
    return cells


def discover_phases(root: Path) -> list[dict[str, Any]]:
    env_path = (
        root
        / "fc-static-memcached"
        / "fc-static-memcached-x264"
        / "fc-static.env"
    )
    env = parse_env(env_path)
    specs = env.get("lc_rate_phases")
    if not specs:
        raise SystemExit(f"missing lc_rate_phases in {env_path}")
    phases = []
    cursor = 0.0
    for spec in specs.split(","):
        name, duration, rate, measured = spec.split(":")
        duration_s = float(duration)
        phases.append(
            {
                "name": name,
                "start_s": cursor,
                "end_s": cursor + duration_s,
                "duration_s": duration_s,
                "rate_qps": float(rate),
                "measured": measured.lower() in {"1", "true", "yes", "measured"},
            }
        )
        cursor += duration_s
    return phases


def phase_middle_windows(phases: list[dict[str, Any]]) -> dict[str, tuple[float, float]]:
    windows = {}
    for phase in phases:
        if not phase["measured"]:
            continue
        duration = phase["duration_s"]
        lo = phase["start_s"] + duration * 0.25
        hi = phase["start_s"] + duration * 0.75
        windows[f"{phase['name']}_mid"] = (lo, hi)
    return windows


def summarize_latency_windows(
    csv_path: Path, windows: dict[str, tuple[float, float]]
) -> dict[str, dict[str, float | int]]:
    buckets: dict[str, dict[str, list[int]]] = {
        name: {
            "rtt_ns": [],
            "wire_rtt_ns": [],
            "pipeline_wait_ns": [],
            "server_rx_ready_to_reply_start_ns": [],
        }
        for name in windows
    }
    with csv_path.open(newline="") as f:
        reader = csv.DictReader(f)
        for row in reader:
            t = int(row["complete_ns"]) / 1_000_000_000.0
            for name, (lo, hi) in windows.items():
                if lo <= t < hi:
                    buckets[name]["rtt_ns"].append(int(row["rtt_ns"]))
                    buckets[name]["wire_rtt_ns"].append(int(row["wire_rtt_ns"]))
                    buckets[name]["pipeline_wait_ns"].append(int(row["pipeline_wait_ns"]))
                    server_rx = row.get("server_rx_ready_to_reply_start_ns")
                    if server_rx not in (None, ""):
                        value = int(server_rx)
                        if value > 0:
                            buckets[name]["server_rx_ready_to_reply_start_ns"].append(value)

    out = {}
    for name, metrics in buckets.items():
        rtt = metrics["rtt_ns"]
        wire = metrics["wire_rtt_ns"]
        pipe = metrics["pipeline_wait_ns"]
        server_rx = metrics["server_rx_ready_to_reply_start_ns"]
        out[name] = {
            "n": len(rtt),
            "p50_us": ns_to_us(percentile(rtt, 50)),
            "p95_us": ns_to_us(percentile(rtt, 95)),
            "p99_us": ns_to_us(percentile(rtt, 99)),
            "p999_us": ns_to_us(percentile(rtt, 99.9)),
            "wire_p99_us": ns_to_us(percentile(wire, 99)),
            "wire_p999_us": ns_to_us(percentile(wire, 99.9)),
            "pipeline_wait_p99_us": ns_to_us(percentile(pipe, 99)),
            "pipeline_wait_p999_us": ns_to_us(percentile(pipe, 99.9)),
            "server_rx_ready_to_reply_start_p99_us": ns_to_us(
                percentile(server_rx, 99)
            ),
            "server_rx_ready_to_reply_start_p999_us": ns_to_us(
                percentile(server_rx, 99.9)
            ),
        }
    return out


def add_residual(
    summary: dict[str, Any],
    window_stats: dict[str, dict[str, dict[str, float | int]]],
    backend: str,
    memcached_cell: str,
    noop_cell: str,
) -> None:
    mem_summary = summary["cells"][memcached_cell]
    noop_summary = summary["cells"][noop_cell]
    summary["residuals"][backend] = {
        "whole_p99_us": mem_summary["p99_us"] - noop_summary["p99_us"],
        "whole_p999_us": mem_summary["p999_us"] - noop_summary["p999_us"],
        "whole_wire_p99_us": mem_summary["wire_p99_us"] - noop_summary["wire_p99_us"],
        "whole_wire_p999_us": mem_summary["wire_p999_us"] - noop_summary["wire_p999_us"],
        "whole_pipeline_wait_p99_us": (
            mem_summary["pipeline_wait_p99_us"] - noop_summary["pipeline_wait_p99_us"]
        ),
        "whole_pipeline_wait_p999_us": (
            mem_summary["pipeline_wait_p999_us"] - noop_summary["pipeline_wait_p999_us"]
        ),
        "whole_server_rx_ready_to_reply_start_p99_us": (
            mem_summary["server_rx_ready_to_reply_start_p99_us"]
            - noop_summary["server_rx_ready_to_reply_start_p99_us"]
        ),
        "whole_server_rx_ready_to_reply_start_p999_us": (
            mem_summary["server_rx_ready_to_reply_start_p999_us"]
            - noop_summary["server_rx_ready_to_reply_start_p999_us"]
        ),
        "windows": {},
    }
    for window_name, mem_stats in window_stats[memcached_cell].items():
        noop_stats = window_stats[noop_cell][window_name]
        summary["residuals"][backend]["windows"][window_name] = {
            "p99_us": mem_stats["p99_us"] - noop_stats["p99_us"],
            "p999_us": mem_stats["p999_us"] - noop_stats["p999_us"],
            "wire_p99_us": mem_stats["wire_p99_us"] - noop_stats["wire_p99_us"],
            "wire_p999_us": mem_stats["wire_p999_us"] - noop_stats["wire_p999_us"],
            "pipeline_wait_p99_us": (
                mem_stats["pipeline_wait_p99_us"] - noop_stats["pipeline_wait_p99_us"]
            ),
            "pipeline_wait_p999_us": (
                mem_stats["pipeline_wait_p999_us"] - noop_stats["pipeline_wait_p999_us"]
            ),
            "server_rx_ready_to_reply_start_p99_us": (
                mem_stats["server_rx_ready_to_reply_start_p99_us"]
                - noop_stats["server_rx_ready_to_reply_start_p99_us"]
            ),
            "server_rx_ready_to_reply_start_p999_us": (
                mem_stats["server_rx_ready_to_reply_start_p999_us"]
                - noop_stats["server_rx_ready_to_reply_start_p999_us"]
            ),
        }

    mem_windows = window_stats[memcached_cell]
    noop_windows = window_stats[noop_cell]
    if "burst_mid" in mem_windows and "post_mid" in mem_windows:
        mem_tax = mem_windows["burst_mid"]["p99_us"] - mem_windows["post_mid"]["p99_us"]
        noop_tax = noop_windows["burst_mid"]["p99_us"] - noop_windows["post_mid"]["p99_us"]
        mem_tax_p999 = (
            mem_windows["burst_mid"]["p999_us"] - mem_windows["post_mid"]["p999_us"]
        )
        noop_tax_p999 = (
            noop_windows["burst_mid"]["p999_us"] - noop_windows["post_mid"]["p999_us"]
        )
        mem_server_tax = (
            mem_windows["burst_mid"]["server_rx_ready_to_reply_start_p99_us"]
            - mem_windows["post_mid"]["server_rx_ready_to_reply_start_p99_us"]
        )
        noop_server_tax = (
            noop_windows["burst_mid"]["server_rx_ready_to_reply_start_p99_us"]
            - noop_windows["post_mid"]["server_rx_ready_to_reply_start_p99_us"]
        )
        mem_server_tax_p999 = (
            mem_windows["burst_mid"]["server_rx_ready_to_reply_start_p999_us"]
            - mem_windows["post_mid"]["server_rx_ready_to_reply_start_p999_us"]
        )
        noop_server_tax_p999 = (
            noop_windows["burst_mid"]["server_rx_ready_to_reply_start_p999_us"]
            - noop_windows["post_mid"]["server_rx_ready_to_reply_start_p999_us"]
        )
        summary["phase_tax"][backend] = {
            "memcached_burst_minus_post_p99_us": mem_tax,
            "noop_burst_minus_post_p99_us": noop_tax,
            "calibrated_burst_minus_post_p99_us": mem_tax - noop_tax,
            "memcached_burst_minus_post_p999_us": mem_tax_p999,
            "noop_burst_minus_post_p999_us": noop_tax_p999,
            "calibrated_burst_minus_post_p999_us": mem_tax_p999 - noop_tax_p999,
            "memcached_server_rx_ready_burst_minus_post_p99_us": mem_server_tax,
            "noop_server_rx_ready_burst_minus_post_p99_us": noop_server_tax,
            "calibrated_server_rx_ready_burst_minus_post_p99_us": (
                mem_server_tax - noop_server_tax
            ),
            "memcached_server_rx_ready_burst_minus_post_p999_us": mem_server_tax_p999,
            "noop_server_rx_ready_burst_minus_post_p999_us": noop_server_tax_p999,
            "calibrated_server_rx_ready_burst_minus_post_p999_us": (
                mem_server_tax_p999 - noop_server_tax_p999
            ),
        }


def write_csv(path: Path, rows: list[dict[str, Any]]) -> None:
    fields = [
        "cell",
        "window",
        "n",
        "p50_us",
        "p95_us",
        "p99_us",
        "p999_us",
        "wire_p99_us",
        "wire_p999_us",
        "pipeline_wait_p99_us",
        "pipeline_wait_p999_us",
        "server_rx_ready_to_reply_start_p99_us",
        "server_rx_ready_to_reply_start_p999_us",
    ]
    with path.open("w", newline="") as f:
        writer = csv.DictWriter(f, fieldnames=fields)
        writer.writeheader()
        for row in rows:
            writer.writerow(row)


def parse_env(path: Path) -> dict[str, str]:
    out = {}
    with path.open() as f:
        for raw in f:
            line = raw.strip()
            if not line or line.startswith("#") or "=" not in line:
                continue
            key, value = line.split("=", 1)
            out[key] = value
    return out


def one_glob(root: Path, pattern: str) -> Path:
    matches = sorted(root.glob(pattern))
    if len(matches) != 1:
        raise SystemExit(f"expected one match for {pattern}, found {len(matches)}")
    return matches[0]


def load_json(path: Path) -> dict[str, Any]:
    with path.open() as f:
        return json.load(f)


def percentile(values: list[int], pct: float) -> int:
    if not values:
        return 0
    values.sort()
    idx = math.ceil((pct / 100.0) * len(values)) - 1
    return values[max(0, min(idx, len(values) - 1))]


def ns_to_us(value: int | float) -> float:
    return round(float(value) / 1000.0, 3)


if __name__ == "__main__":
    raise SystemExit(main())
