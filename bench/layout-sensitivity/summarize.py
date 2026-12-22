#!/usr/bin/env python3
"""Summarize a layout-sensitivity sweep.

Reads OUT/runs/<layout>/rate-<rate>/rep-<n>/**/summary.json and writes
OUT/summary.tsv with one row per run. Prints, per rate and metric, the range
of the per-layout medians and a permutation test of whether layout matters.

The test removes each repetition's median (drift between repetitions), then
measures the share of the remaining variance that lies between layouts. It
compares that share with the shares obtained after shuffling the layout
labels within each repetition. A small p means the layouts differ by more
than run-to-run noise. With few repetitions the medians of noisy runs always
spread out somewhat, so their range alone does not show a layout effect.
"""

import json
import random
import statistics
import sys
from pathlib import Path

METRICS = (
    ("memcached_p99_us", "memcached p99 (us)"),
    ("memcached_p999_us", "memcached p99.9 (us)"),
    ("x264_req_s", "x264 req/s"),
)


def read_run(run_dir):
    row = {}
    for path in run_dir.rglob("summary.json"):
        data = json.loads(path.read_text())
        workload = path.parent.name
        if workload == "memcached":
            if not data.get("latency_valid", False):
                return None
            row["memcached_p99_us"] = data["p99_ns"] / 1e3
            row["memcached_p999_us"] = data["p999_ns"] / 1e3
        elif workload == "x264":
            row["x264_req_s"] = data["throughput_req_s"]
    return row if len(row) == len(METRICS) else None


def spread(values):
    """(max - min) / median, as a percentage."""
    middle = statistics.median(values)
    return 100.0 * (max(values) - min(values)) / middle if middle else float("nan")


PERMUTATIONS = 5000


def layout_share(runs):
    """Share of the variance, after removing each repetition's median, between layouts.

    `runs` is a list of (rep, layout, value).
    """
    by_rep = {}
    for rep, _, value in runs:
        by_rep.setdefault(rep, []).append(value)
    centred = [(layout, value - statistics.median(by_rep[rep])) for rep, layout, value in runs]
    mean = statistics.fmean(v for _, v in centred)
    total = sum((v - mean) ** 2 for _, v in centred)
    by_layout = {}
    for layout, value in centred:
        by_layout.setdefault(layout, []).append(value)
    between = sum(len(v) * (statistics.fmean(v) - mean) ** 2 for v in by_layout.values())
    return between / total if total else float("nan")


def layout_test(runs, rng):
    """Observed layout share and its permutation p-value."""
    observed = layout_share(runs)
    reps = sorted({rep for rep, _, _ in runs})
    hits = 0
    for _ in range(PERMUTATIONS):
        shuffled = []
        for rep in reps:
            in_rep = [(layout, value) for r, layout, value in runs if r == rep]
            labels = [layout for layout, _ in in_rep]
            rng.shuffle(labels)
            shuffled += [(rep, label, value) for label, (_, value) in zip(labels, in_rep)]
        hits += layout_share(shuffled) >= observed
    return observed, (hits + 1) / (PERMUTATIONS + 1)


def main():
    out = Path(sys.argv[1])
    rows = []
    for run_dir in sorted(out.glob("runs/*/rate-*/rep-*")):
        layout = run_dir.parts[-3].replace("-", ":")
        rate = int(run_dir.parts[-2].removeprefix("rate-"))
        rep = int(run_dir.parts[-1].removeprefix("rep-"))
        row = read_run(run_dir)
        if row is None:
            print(f"skipping {run_dir}: no valid memcached and x264 summary", file=sys.stderr)
            continue
        rows.append({"layout": layout, "rate": rate, "rep": rep, **row})

    columns = ["layout", "rate", "rep"] + [key for key, _ in METRICS]
    with open(out / "summary.tsv", "w") as tsv:
        tsv.write("\t".join(columns) + "\n")
        for row in rows:
            tsv.write("\t".join(str(row[c]) for c in columns) + "\n")

    rng = random.Random(0)
    for rate in sorted({row["rate"] for row in rows}):
        at_rate = [row for row in rows if row["rate"] == rate]
        layouts = sorted({row["layout"] for row in at_rate}, key=lambda s: [int(x) for x in s.split(":")])
        print(f"\nrate {rate}: {len(layouts)} layouts, {len(at_rate)} runs")
        for key, label in METRICS:
            per_layout = {
                layout: [row[key] for row in at_rate if row["layout"] == layout] for layout in layouts
            }
            medians = {layout: statistics.median(v) for layout, v in per_layout.items()}
            low = min(medians, key=medians.get)
            high = max(medians, key=medians.get)
            share, p = layout_test([(row["rep"], row["layout"], row[key]) for row in at_rate], rng)
            print(
                f"  {label:22} layouts {medians[low]:8.1f} ({low}) .. {medians[high]:8.1f} ({high}): "
                f"spread {spread(list(medians.values())):5.1f}%; "
                f"layout explains {100 * share:4.1f}% of the variance, p = {p:.3f}"
            )


if __name__ == "__main__":
    main()
