#!/usr/bin/env python3
"""Generate CDF CSV and SVG for burst-startup samples."""

from __future__ import annotations

import argparse
import csv
import html
import math
from pathlib import Path


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--samples", required=True, type=Path)
    parser.add_argument("--out-dir", required=True, type=Path)
    parser.add_argument("--title", default="HyperFlux burst startup CDF")
    parser.add_argument("--metric-column", default="latency_ns")
    parser.add_argument("--x-label", default="Startup latency (us)")
    return parser.parse_args()


def load_values(samples_path: Path, metric_column: str) -> list[int]:
    values: list[int] = []
    with samples_path.open(newline="") as f:
        reader = csv.DictReader(f)
        for row in reader:
            if row.get("status") != "ok":
                continue
            if str(row.get("warmup", "")).lower() == "true":
                continue
            raw = row.get(metric_column) or ""
            if raw:
                values.append(int(raw))
    if not values:
        raise SystemExit(f"no non-warmup ok samples in {samples_path}")
    return sorted(values)


def percentile(values: list[int], p: float) -> int:
    idx = max(0, min(len(values) - 1, math.ceil(p * len(values)) - 1))
    return values[idx]


def write_cdf(values: list[int], path: Path) -> None:
    n = len(values)
    with path.open("w", newline="") as f:
        writer = csv.DictWriter(f, fieldnames=["rank", "latency_ns", "latency_us", "cdf"])
        writer.writeheader()
        for idx, value in enumerate(values, start=1):
            writer.writerow(
                {
                    "rank": idx,
                    "latency_ns": value,
                    "latency_us": f"{value / 1000.0:.3f}",
                    "cdf": f"{idx / n:.8f}",
                }
            )


def nice_ticks(min_us: float, max_us: float, count: int = 6) -> list[float]:
    if max_us <= min_us:
        return [min_us]
    span = max_us - min_us
    raw = span / max(1, count - 1)
    magnitude = 10 ** math.floor(math.log10(raw))
    step = raw / magnitude
    if step <= 1:
        nice = 1
    elif step <= 2:
        nice = 2
    elif step <= 5:
        nice = 5
    else:
        nice = 10
    tick = nice * magnitude
    start = math.floor(min_us / tick) * tick
    end = math.ceil(max_us / tick) * tick
    ticks = []
    current = start
    while current <= end + tick / 2:
        ticks.append(current)
        current += tick
    return ticks


def write_svg(values: list[int], path: Path, title: str, x_label: str) -> None:
    width = 920
    height = 560
    left = 86
    right = 32
    top = 48
    bottom = 72
    plot_w = width - left - right
    plot_h = height - top - bottom
    min_us = values[0] / 1000.0
    max_us = values[-1] / 1000.0
    if max_us <= min_us:
        max_us = min_us + 1.0

    def x_for(us: float) -> float:
        return left + (us - min_us) / (max_us - min_us) * plot_w

    def y_for(cdf: float) -> float:
        return top + (1.0 - cdf) * plot_h

    n = len(values)
    points = []
    for idx, ns in enumerate(values, start=1):
        points.append(f"{x_for(ns / 1000.0):.2f},{y_for(idx / n):.2f}")
    polyline = " ".join(points)

    p50 = percentile(values, 0.50) / 1000.0
    p99 = percentile(values, 0.99) / 1000.0
    p999 = percentile(values, 0.999) / 1000.0

    x_ticks = nice_ticks(min_us, max_us)
    y_ticks = [0.0, 0.25, 0.50, 0.75, 0.90, 0.99, 1.0]
    parts = [
        f'<svg xmlns="http://www.w3.org/2000/svg" width="{width}" height="{height}" viewBox="0 0 {width} {height}">',
        "<style>",
        "text{font-family:Arial,Helvetica,sans-serif;fill:#1f2933}",
        ".axis{stroke:#1f2933;stroke-width:1.2}",
        ".grid{stroke:#d9e2ec;stroke-width:1}",
        ".cdf{fill:none;stroke:#1266f1;stroke-width:2.4}",
        ".marker{stroke:#c2410c;stroke-width:1.4;stroke-dasharray:5 4}",
        "</style>",
        f'<text x="{width / 2:.0f}" y="26" text-anchor="middle" font-size="18" font-weight="700">{html.escape(title)}</text>',
        f'<line class="axis" x1="{left}" y1="{top + plot_h}" x2="{left + plot_w}" y2="{top + plot_h}"/>',
        f'<line class="axis" x1="{left}" y1="{top}" x2="{left}" y2="{top + plot_h}"/>',
    ]
    for tick in x_ticks:
        x = x_for(tick)
        parts.append(f'<line class="grid" x1="{x:.2f}" y1="{top}" x2="{x:.2f}" y2="{top + plot_h}"/>')
        parts.append(f'<text x="{x:.2f}" y="{top + plot_h + 24}" text-anchor="middle" font-size="12">{tick:.0f}</text>')
    for tick in y_ticks:
        y = y_for(tick)
        parts.append(f'<line class="grid" x1="{left}" y1="{y:.2f}" x2="{left + plot_w}" y2="{y:.2f}"/>')
        parts.append(f'<text x="{left - 10}" y="{y + 4:.2f}" text-anchor="end" font-size="12">{tick:.2f}</text>')
    parts.append(f'<polyline class="cdf" points="{polyline}"/>')
    for label, us in [("p50", p50), ("p99", p99), ("p99.9", p999)]:
        x = x_for(us)
        parts.append(f'<line class="marker" x1="{x:.2f}" y1="{top}" x2="{x:.2f}" y2="{top + plot_h}"/>')
        parts.append(
            f'<text x="{x + 5:.2f}" y="{top + 18}" font-size="12" fill="#c2410c">'
            f'{label}={us:.1f} us</text>'
        )
    parts.extend(
        [
            f'<text x="{left + plot_w / 2:.0f}" y="{height - 22}" text-anchor="middle" font-size="14">{html.escape(x_label)}</text>',
            f'<text transform="translate(24 {top + plot_h / 2:.0f}) rotate(-90)" text-anchor="middle" font-size="14">CDF</text>',
            f'<text x="{left + plot_w}" y="{height - 44}" text-anchor="end" font-size="12">n={n}, min={min_us:.1f} us, max={values[-1] / 1000.0:.1f} us</text>',
            "</svg>",
        ]
    )
    path.write_text("\n".join(parts) + "\n")


def main() -> int:
    args = parse_args()
    args.out_dir.mkdir(parents=True, exist_ok=True)
    values = load_values(args.samples, args.metric_column)
    write_cdf(values, args.out_dir / "cdf.csv")
    write_svg(values, args.out_dir / "startup_latency_cdf.svg", args.title, args.x_label)
    print(
        "[burst-startup] cdf "
        f"n={len(values)} p50_ns={percentile(values, 0.50)} "
        f"p99_ns={percentile(values, 0.99)} p999_ns={percentile(values, 0.999)} "
        f"plot={args.out_dir / 'startup_latency_cdf.svg'}",
        flush=True,
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
