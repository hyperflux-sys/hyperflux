#!/usr/bin/env python3
"""Summarize and plot repeated bursty campaigns.

Reads the campaigns that `run.sh --campaign` wrote and combines their runs, so that
the runs with stock memcached and with ours can be in different campaigns. Writes
medians.csv, bursty_campaign_summary.{png,pdf} with every case, and
bursty_campaign_timeline.{png,pdf} with the latency over time of the --timeline cases.
"""

import argparse
import csv
import json
from collections import defaultdict
from pathlib import Path
from statistics import median

LABELS = {
    "hyperflux-colocated": "HyperFlux",
    "ch-hotplug-tap-colocated": "Cloud Hypervisor, TAP, hotplug",
    "ch-hotplug-vhost-colocated": "Cloud Hypervisor, vhost-user, hotplug",
    "ch-cgroup-vhost-colocated": "Cloud Hypervisor, vhost-user, CPU limits",
    "ch-cgroup-tap-colocated": "Cloud Hypervisor, TAP, CPU limits",
    "fc-cgroup-colocated": "Firecracker, CPU limits",
}
METRICS = {
    "p99_us": "Memcached p99 latency (µs)",
    "p999_us": "Memcached p99.9 latency (µs)",
    "be_throughput_req_s": "x264 throughput (requests/s)",
}
HYPERFLUX_COLOR = "#2a78d6"
OTHER_COLOR = "#52565c"


def read(path: Path) -> list[dict[str, str]]:
    with path.open(newline="") as f:
        return list(csv.DictReader(f))


def load(roots: list[Path]) -> tuple[dict, dict, dict]:
    """Return the summaries and time series by (case, server), and one phase plan."""
    summaries, series, plan = defaultdict(list), defaultdict(list), None
    for root in roots:
        for run_env in sorted(root.glob("attempts/*/run/run.env")):
            attempt = run_env.parents[1].name
            env = dict(line.split("=", 1) for line in run_env.read_text().splitlines() if "=" in line)
            extracted = root / "analysis/extracted" / attempt
            [summary] = read(extracted / "summary.csv")
            case = summary["config"]
            server = "ours" if case.startswith("hyperflux") else env["memcached_server"]
            summaries[case, server].append(summary)
            series[case, server].append(read(extracted / "timeseries.csv"))
            run_plan = json.loads((run_env.parent / "phase-plan.json").read_text())
            if plan is not None and run_plan["phases"] != plan["phases"]:
                raise SystemExit(f"{run_env.parent}: the load phases differ from the other runs")
            plan = run_plan
    if plan is None:
        raise SystemExit("no runs found")
    return summaries, series, plan


def write_medians(summaries: dict, path: Path) -> None:
    fields = ["goodput_pct", "p50_us", *METRICS]
    with path.open("w", newline="") as f:
        writer = csv.writer(f)
        writer.writerow(
            ["config", "memcached", "repetitions", "valid_repetitions"]
            + [f"{field}{suffix}" for field in fields for suffix in ("", "_min", "_max")]
        )
        for (case, server), runs in sorted(summaries.items()):
            row = [case, server, len(runs), sum(r["latency_valid"] == "true" for r in runs)]
            for field in fields:
                values = [float(r[field]) for r in runs]
                row += [median(values), min(values), max(values)]
            writer.writerow(row)


def color(case: str) -> str:
    return HYPERFLUX_COLOR if case.startswith("hyperflux") else OTHER_COLOR


def save(fig, out_dir: Path, name: str) -> None:
    for suffix in ("png", "pdf"):
        fig.savefig(out_dir / f"{name}.{suffix}", dpi=200, bbox_inches="tight")


def plot_summary(plt, summaries: dict, out_dir: Path) -> None:
    cases = [case for case in LABELS if any(key[0] == case for key in summaries)]
    fig, axes = plt.subplots(1, 3, figsize=(12, 0.62 * len(cases) + 1.5), sharey=True)
    for ax, (field, title) in zip(axes, METRICS.items()):
        for y, case in enumerate(cases):
            for server, offset in (("stock", -0.17), ("ours", 0.17)):
                runs = summaries.get((case, server))
                if not runs:
                    continue
                if case.startswith("hyperflux"):
                    offset = 0
                values = [float(r[field]) for r in runs]
                ax.plot([min(values), max(values)], [y + offset] * 2, color=color(case), linewidth=2)
                ax.plot(
                    median(values),
                    y + offset,
                    "o",
                    markersize=8,
                    color=color(case),
                    markerfacecolor="white" if server == "ours" else color(case),
                    markeredgewidth=2,
                )
                behind = any(r["latency_valid"] != "true" for r in runs)
                ax.annotate(
                    f"{median(values):,.0f}" + ("*" if behind and field != "be_throughput_req_s" else ""),
                    (max(values), y + offset),
                    xytext=(8, 0),
                    textcoords="offset points",
                    va="center",
                    fontsize=9,
                )
        ax.set_title(title, fontsize=11, loc="left")
        ax.grid(axis="x", color="0.9", linewidth=0.8)
        ax.set_axisbelow(True)
        ax.spines[["top", "right", "left"]].set_visible(False)
        ax.tick_params(length=0)
        # Leave room on the right for the labels.
        values = [float(r[field]) for runs in summaries.values() for r in runs]
        if field == "be_throughput_req_s":
            ax.set_xlim(0, max(values) * 1.2)
        else:
            ax.set_xscale("log")
            ax.set_xlim(min(values) / 1.4, max(values) * 5)
            ax.xaxis.set_major_formatter(lambda x, _: f"{x:,.0f}")
    axes[0].set_yticks(range(len(cases)), [LABELS[case] for case in cases])
    axes[0].invert_yaxis()
    handles = [
        plt.Line2D([], [], marker="o", linestyle="", markersize=8, markeredgewidth=2, color=OTHER_COLOR),
        plt.Line2D(
            [], [], marker="o", linestyle="", markersize=8, markeredgewidth=2, color=OTHER_COLOR,
            markerfacecolor="white",
        ),
    ]
    fig.legend(
        handles,
        ["stock memcached", "our memcached (HyperFlux always runs this one)"],
        loc="lower left",
        bbox_to_anchor=(0.0, 1.0),
        ncols=2,
        frameon=False,
    )
    note = "Median of the runs; the line spans the lowest and highest run."
    if any(r["latency_valid"] != "true" for runs in summaries.values() for r in runs):
        note += "  * The server fell behind the load in some or all runs."
    fig.text(0.0, -0.03, note, fontsize=9, ha="left")
    fig.tight_layout()
    save(fig, out_dir, "bursty_campaign_summary")


def plot_timeline(plt, series: dict, plan: dict, keys: list[tuple[str, str]], out_dir: Path) -> None:
    phases = [phase for phase in plan["phases"] if phase.get("measured", True)]
    start, end = phases[0]["start_s"], phases[-1]["end_s"]
    fig, axes = plt.subplots(
        len(keys) + 1,
        1,
        figsize=(11, 1.0 + 1.9 * len(keys)),
        sharex=True,
        gridspec_kw={"height_ratios": [0.55] + [1] * len(keys)},
    )
    load = axes[0]
    for phase in phases:
        left, right = phase["start_s"] - start, phase["end_s"] - start
        rate = phase["rate_rps"] / 1000
        load.fill_between([left, right], 0, rate, color="0.85", linewidth=0)
        load.text((left + right) / 2, rate + 2, f"{rate:g}K", ha="center", va="bottom", fontsize=8)
    load.set_ylim(0, max(phase["rate_rps"] for phase in phases) / 1000 * 1.35)
    load.set_yticks([])
    load.set_title("Memcached requests/s", fontsize=11, loc="left")
    for ax, key in zip(axes[1:], keys):
        buckets = defaultdict(list)
        for run in series[key]:
            for row in run:
                if row["p99_us"]:
                    buckets[float(row["bucket_start_s"]), float(row["bucket_end_s"])].append(
                        float(row["p99_us"])
                    )
        times = sorted(buckets)
        xs = [(a + b) / 2 for a, b in times]
        ax.fill_between(
            xs,
            [min(buckets[t]) for t in times],
            [max(buckets[t]) for t in times],
            color=color(key[0]),
            alpha=0.25,
            linewidth=0,
        )
        ax.plot(xs, [median(buckets[t]) for t in times], color=color(key[0]), linewidth=1.5)
        ax.set_yscale("log")
        ax.yaxis.set_major_formatter(lambda y, _: f"{y:,.0f}")
        ax.grid(axis="y", color="0.9", linewidth=0.8)
        ax.set_title(f"{LABELS[key[0]]}: p99 latency (µs)", fontsize=11, loc="left")
    low = min(ax.get_ylim()[0] for ax in axes[1:])
    high = max(ax.get_ylim()[1] for ax in axes[1:])
    for ax in axes:
        ax.spines[["top", "right"]].set_visible(False)
        ax.set_axisbelow(True)
        for phase in phases[1:]:
            ax.axvline(phase["start_s"] - start, color="0.8", linewidth=0.8, zorder=0)
    for ax in axes[1:]:
        ax.set_ylim(low, high)
    axes[-1].set_xlim(0, end - start)
    axes[-1].set_xlabel("Time (s)")
    runs = len(series[keys[0]])
    fig.text(
        0.01,
        -0.02,
        f"Each point covers 0.1 s. Line: median of {runs} runs. Shaded: lowest to highest run. "
        "Every system runs our memcached.",
        fontsize=9,
    )
    fig.tight_layout()
    save(fig, out_dir, "bursty_campaign_timeline")


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--root", required=True, type=Path, nargs="+", help="campaign directories")
    parser.add_argument("--out-dir", required=True, type=Path)
    parser.add_argument(
        "--timeline",
        nargs="+",
        default=["hyperflux-colocated", "ch-hotplug-tap-colocated", "fc-cgroup-colocated"],
        help="cases with our memcached to draw over time",
    )
    args = parser.parse_args()

    import matplotlib

    matplotlib.use("Agg")
    import matplotlib.pyplot as plt

    summaries, series, plan = load(args.root)
    keys = [(case, "ours") for case in args.timeline]
    if missing := [case for case, server in keys if (case, server) not in series]:
        raise SystemExit(f"no runs with our memcached for {', '.join(missing)}; choose others with --timeline")
    args.out_dir.mkdir(parents=True, exist_ok=True)
    write_medians(summaries, args.out_dir / "medians.csv")
    plot_summary(plt, summaries, args.out_dir)
    plot_timeline(plt, series, plan, keys, args.out_dir)


if __name__ == "__main__":
    main()
