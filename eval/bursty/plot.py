#!/usr/bin/env python3
"""Plot bursty Memcached p99 latency time series."""

from __future__ import annotations

import argparse
import csv
import json
from collections import defaultdict
from pathlib import Path


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--timeseries", required=True, type=Path)
    parser.add_argument("--phase-plan", required=True, type=Path)
    parser.add_argument("--out-dir", required=True, type=Path)
    parser.add_argument(
        "--valid-goodput-threshold-pct",
        type=float,
        default=99.0,
        help="bucket goodput threshold for drawing latency as valid [default: 99.0]",
    )
    return parser.parse_args()


def contiguous_segments(
    xs: list[float], ys: list[float], mask: list[bool]
) -> list[tuple[list[float], list[float]]]:
    segments: list[tuple[list[float], list[float]]] = []
    start: int | None = None
    for idx, keep in enumerate(mask):
        if keep and start is None:
            start = idx
        if start is not None and (not keep or idx == len(mask) - 1):
            end = idx if not keep else idx + 1
            segments.append((xs[start:end], ys[start:end]))
            start = None
    return segments


def main() -> int:
    args = parse_args()
    import matplotlib

    matplotlib.use("Agg")
    import matplotlib.pyplot as plt

    plan = json.loads(args.phase_plan.read_text(encoding="utf-8"))
    measured_phases = [
        phase for phase in plan["phases"] if bool(phase.get("measured", True))
    ]
    if not measured_phases:
        raise SystemExit("phase plan has no measured phases to plot")
    analysis_start_s = min(float(phase["start_s"]) for phase in measured_phases)
    rows_by_case: dict[str, list[dict[str, str]]] = defaultdict(list)
    with args.timeseries.open(newline="", encoding="utf-8") as f:
        for row in csv.DictReader(f):
            if row.get("p99_us"):
                rows_by_case[row["config"]].append(row)

    if not rows_by_case:
        raise SystemExit("no p99 rows to plot")

    args.out_dir.mkdir(parents=True, exist_ok=True)
    fig, (ax_lat, ax_rate) = plt.subplots(
        2,
        1,
        figsize=(10, 6.5),
        sharex=True,
        gridspec_kw={"height_ratios": [3, 1.45]},
    )

    for case_idx, (case, rows) in enumerate(sorted(rows_by_case.items())):
        xs = [
            (float(row["bucket_start_s"]) + float(row["bucket_end_s"])) / 2.0
            for row in rows
        ]
        ys = [float(row["p99_us"]) for row in rows]
        label = rows[0].get("label") or case
        color = f"C{case_idx}"
        valid_mask = [
            bool(row.get("goodput_pct"))
            and float(row["goodput_pct"]) >= args.valid_goodput_threshold_pct
            for row in rows
        ]
        invalid_mask = [not valid for valid in valid_mask]
        label_used = False
        for seg_x, seg_y in contiguous_segments(xs, ys, valid_mask):
            ax_lat.plot(
                seg_x,
                seg_y,
                linewidth=1.4,
                color=color,
                label=label if not label_used else "_nolegend_",
            )
            label_used = True
        for seg_x, seg_y in contiguous_segments(xs, ys, invalid_mask):
            ax_lat.plot(
                seg_x,
                seg_y,
                linewidth=1.4,
                color=color,
                linestyle=(0, (3, 2)),
                alpha=0.55,
                label=label if not label_used else "_nolegend_",
            )
            label_used = True
        goodput_ys = [
            float(row["throughput_ops_s"]) / 1000.0
            if row.get("throughput_ops_s")
            else float("nan")
            for row in rows
        ]
        ax_rate.plot(xs, goodput_ys, linewidth=1.3, color=color, label="_nolegend_")

    label_all_phases = len(measured_phases) <= 15
    for idx, phase in enumerate(measured_phases):
        start_s = float(phase["start_s"]) - analysis_start_s
        end_s = float(phase["end_s"]) - analysis_start_s
        ax_rate.hlines(
            phase["rate_rps"] / 1000.0,
            start_s,
            end_s,
            colors="black",
            linewidth=2.0,
            label="offered" if idx == 0 else "_nolegend_",
        )
        if label_all_phases or idx < 3:
            ax_rate.text(
                (start_s + end_s) / 2.0,
                phase["rate_rps"] / 1000.0,
                f"{phase['rate_rps'] / 1000.0:g}K",
                ha="center",
                va="bottom",
                fontsize=8,
            )
        if start_s > 0:
            ax_lat.axvline(start_s, color="0.85", linewidth=0.8)
            ax_rate.axvline(start_s, color="0.85", linewidth=0.8)

    ax_lat.set_ylabel("Memcached p99 RTT (us)")
    ax_lat.set_yscale("log")
    ax_lat.grid(True, which="both", axis="y", alpha=0.25)
    ax_lat.plot(
        [],
        [],
        color="0.35",
        linestyle=(0, (3, 2)),
        linewidth=1.4,
        label=f"invalid <{args.valid_goodput_threshold_pct:g}% goodput",
    )
    ax_lat.legend(loc="upper left", ncols=2, fontsize=8)
    ax_rate.set_ylabel("rate (Kops/s)")
    ax_rate.set_xlabel("time after warmup (s)")
    ax_rate.set_ylim(bottom=0)
    ax_rate.grid(True, axis="y", alpha=0.25)
    ax_rate.legend(loc="upper right", fontsize=8)
    phase_model = str(plan.get("phase_model") or "bursty")
    if phase_model == "clean-window":
        fig.suptitle("Clean-window Memcached latency under dynamic core allocation")
    else:
        fig.suptitle("Bursty Memcached latency under dynamic core allocation")
    fig.tight_layout()

    fig.savefig(args.out_dir / "bursty_memcached_p99.png", dpi=180)
    fig.savefig(args.out_dir / "bursty_memcached_p99.pdf")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
