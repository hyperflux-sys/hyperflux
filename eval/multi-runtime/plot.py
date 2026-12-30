#!/usr/bin/env python3
"""Plot Memcached LC latency trends for the multi-runtime matrix."""

from __future__ import annotations

import argparse
from pathlib import Path

import matplotlib.pyplot as plt
from matplotlib.lines import Line2D
import pandas as pd


PERCENTILES = [
    ("lc_rtt_p50_us", "p50"),
    ("lc_rtt_p99_us", "p99"),
    ("lc_rtt_p999_us", "p999"),
]

PLACEMENT_TITLES = {
    "alone": "LC Alone",
    "colocated": "LC + x264 BE",
}

CONFIG_ORDER = [
    "fc-alone",
    "ch-alone-tap",
    "ch-alone-vhost-user-net",
    "hyperflux-alone-nospin",
    "hyperflux-alone-spin8",
    "fc-static",
    "ch-static-tap",
    "ch-static-vhost-user-net",
    "hyperflux-colocated",
]

STYLE = {
    "fc-alone": {"color": "#4E79A7", "marker": "o", "linestyle": "-", "label": "Firecracker"},
    "fc-static": {"color": "#4E79A7", "marker": "o", "linestyle": "-", "label": "Firecracker static"},
    "ch-alone-tap": {"color": "#F28E2B", "marker": "s", "linestyle": "-", "label": "CH tap"},
    "ch-static-tap": {"color": "#F28E2B", "marker": "s", "linestyle": "-", "label": "CH tap static"},
    "ch-alone-vhost-user-net": {
        "color": "#E15759",
        "marker": "^",
        "linestyle": "-",
        "label": "CH vhost-user-net",
    },
    "ch-static-vhost-user-net": {
        "color": "#E15759",
        "marker": "^",
        "linestyle": "-",
        "label": "CH vhost-user-net static",
    },
    "hyperflux-alone-nospin": {
        "color": "#59A14F",
        "marker": "D",
        "linestyle": "-",
        "label": "HyperFlux no-spin",
    },
    "hyperflux-alone-spin8": {
        "color": "#76B7B2",
        "marker": "v",
        "linestyle": "-",
        "label": "HyperFlux spin8",
    },
    "hyperflux-colocated": {
        "color": "#59A14F",
        "marker": "D",
        "linestyle": "-",
        "label": "HyperFlux colocated",
    },
}

# The same systems with the memcached server of the HyperFlux guest: same color and
# marker, but dashed and hollow.
for _config in [config for config in CONFIG_ORDER if not config.startswith("hyperflux")]:
    CONFIG_ORDER.append(f"{_config}-ours")
    STYLE[f"{_config}-ours"] = {
        **STYLE[_config],
        "linestyle": "--",
        "markerfacecolor": "white",
        "label": f"{STYLE[_config]['label']}, our memcached",
    }


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--csv", required=True, type=Path, help="metrics-median.csv from derive.py")
    parser.add_argument("--out-dir", required=True, type=Path, help="Output directory")
    parser.add_argument("--out-prefix", default="multi_runtime_memcached_latency")
    parser.add_argument("--include-partial", action="store_true", help="Plot partial rows with metrics")
    return parser.parse_args()


def load_data(path: Path, include_partial: bool) -> tuple[pd.DataFrame, pd.DataFrame]:
    if not path.exists():
        raise FileNotFoundError(path)
    raw = pd.read_csv(path)
    required = {"config", "placement", "rate", "status", *(field for field, _ in PERCENTILES)}
    missing_cols = required.difference(raw.columns)
    if missing_cols:
        raise ValueError(f"{path} is missing columns: {sorted(missing_cols)}")
    for col in ["rate", *(field for field, _ in PERCENTILES)]:
        raw[col] = pd.to_numeric(raw[col], errors="coerce")
    missing = raw[raw["status"] == "missing"].copy()
    allowed = {"ok", "partial"} if include_partial else {"ok"}
    df = raw[raw["status"].isin(allowed)].copy()
    df = df.dropna(subset=["rate"])
    if "lc_latency_valid" in df.columns:
        latency_valid = df["lc_latency_valid"].astype(str).str.lower()
        df = df[latency_valid == "true"].copy()
    df["rate_krps"] = df["rate"] / 1000.0
    return df, missing


def plot_latency(
    df: pd.DataFrame,
    missing: pd.DataFrame,
    out_dir: Path,
    out_prefix: str,
) -> list[Path]:
    fig, axes = plt.subplots(
        nrows=len(PERCENTILES),
        ncols=2,
        figsize=(7.0, 7.5),
        sharex=True,
        constrained_layout=True,
    )
    placements = ["alone", "colocated"]

    for row_idx, (metric, pct_label) in enumerate(PERCENTILES):
        for col_idx, placement in enumerate(placements):
            ax = axes[row_idx][col_idx]
            subset = df[df["placement"] == placement]
            missing_subset = missing[missing["placement"] == placement]
            for config in CONFIG_ORDER:
                series = subset[subset["config"] == config].sort_values("rate")
                if series.empty:
                    continue
                spec = STYLE[config]
                ax.plot(
                    series["rate_krps"],
                    series[metric],
                    color=spec["color"],
                    marker=spec["marker"],
                    markerfacecolor=spec.get("markerfacecolor", spec["color"]),
                    linestyle=spec["linestyle"],
                    linewidth=1.5,
                    markersize=4,
                    label=spec["label"],
                )
                low, high = f"{metric}_min", f"{metric}_max"
                if low in series and high in series:  # from campaign_medians.py
                    ax.vlines(
                        series["rate_krps"],
                        series[low],
                        series[high],
                        color=spec["color"],
                        linewidth=1.2,
                        zorder=1,  # behind the markers
                    )
            ax.set_yscale("log")
            ax.grid(True, which="major", axis="both", linestyle=":", linewidth=0.7, alpha=0.55)
            ax.grid(True, which="minor", axis="y", linestyle=":", linewidth=0.4, alpha=0.25)
            if row_idx == 0:
                ax.set_title(PLACEMENT_TITLES[placement])
            if col_idx == 0:
                ax.set_ylabel(f"{pct_label} RTT (us)")
            if row_idx == len(PERCENTILES) - 1:
                ax.set_xlabel("Memcached offered load (kRPS)")
            if row_idx < len(PERCENTILES) - 1:
                continue
            # One legend for each column, below its panels.
            handles, labels = ax.get_legend_handles_labels()
            missing_configs = [config for config in CONFIG_ORDER if config in set(missing_subset["config"])]
            if missing_configs:
                for config in missing_configs:
                    spec = STYLE[config]
                    handles.append(
                        Line2D(
                            [0],
                            [0],
                            color=spec["color"],
                            marker=spec["marker"],
                            linestyle=":",
                            linewidth=1.2,
                            markersize=4,
                        )
                    )
                    labels.append(f"{spec['label']} (missing)")
            if handles:
                ax.legend(
                    loc="upper center",
                    bbox_to_anchor=(0.5, -0.35),
                    frameon=False,
                    fontsize=8,
                    handlelength=4.5,  # long enough to show dashes
                )

    if not missing.empty:
        title = "Some cases did not run; points without valid latency are omitted"
    else:
        title = "Loads that the server did not keep up with are omitted"
    fig.suptitle(title, fontsize=9)

    out_dir.mkdir(parents=True, exist_ok=True)
    outputs = [
        out_dir / f"{out_prefix}.png",
        out_dir / f"{out_prefix}.pdf",
    ]
    for path in outputs:
        fig.savefig(path)
    plt.close(fig)
    return outputs


def main() -> int:
    args = parse_args()
    df, missing = load_data(args.csv, args.include_partial)
    if df.empty:
        raise SystemExit("no plottable rows; check metrics status or use --include-partial")
    outputs = plot_latency(df, missing, args.out_dir, args.out_prefix)
    for path in outputs:
        print(path)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
