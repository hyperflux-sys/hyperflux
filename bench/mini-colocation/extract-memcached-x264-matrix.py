#!/usr/bin/env python3
"""Extract mini-colocation memcached+x264 matrix metrics into CSV."""

from __future__ import annotations

import argparse
import csv
import json
import re
import sys
from statistics import median
from pathlib import Path
from typing import Any


TIMESTAMP_RE = re.compile(r"^\d{8}T\d{6}Z$")


CONFIGS = [
    ("fc-alone", "Firecracker alone"),
    ("fc-static", "Firecracker static+x264"),
    ("hyperflux-alone-nospin", "HyperFlux alone no-spin"),
    ("hyperflux-alone-spin8", "HyperFlux alone spin8"),
    ("hyperflux-colocation", "HyperFlux+x264"),
]


FIELDNAMES = [
    "config",
    "label",
    "rate",
    "repetition",
    "status",
    "lc_backend",
    "lc_throughput_ops_s",
    "lc_offered_ops",
    "lc_scheduled_ops",
    "lc_sent_ops",
    "lc_total_ops",
    "lc_missed_schedule_ops",
    "lc_late_schedule_miss_ops",
    "lc_incomplete_ops",
    "lc_schedule_adherence_pct",
    "lc_completion_ratio_pct",
    "lc_goodput_pct",
    "lc_latency_valid",
    "lc_errors",
    "lc_rtt_p50_us",
    "lc_rtt_p95_us",
    "lc_rtt_p99_us",
    "lc_rtt_p999_us",
    "lc_rtt_p99_loss_adjusted_us",
    "lc_rtt_p999_loss_adjusted_us",
    "lc_wire_p99_us",
    "lc_pipeline_wait_p99_us",
    "lc_rx_ready_to_reply_p99_us",
    "lc_recv_to_reply_start_p99_us",
    "lc_exec_p99_us",
    "be_backend",
    "be_connections",
    "be_throughput_req_s",
    "be_errors",
    "be_p99_ms",
    "be_p999_ms",
    "colocation_verdict",
    "real_harvest_events",
    "stranded_wake_events",
    "lc_summary_json",
    "be_summary_json",
    "snapshot_dir",
]

MEDIAN_NUMERIC_FIELDS = [
    "lc_throughput_ops_s",
    "lc_offered_ops",
    "lc_scheduled_ops",
    "lc_sent_ops",
    "lc_total_ops",
    "lc_missed_schedule_ops",
    "lc_late_schedule_miss_ops",
    "lc_incomplete_ops",
    "lc_schedule_adherence_pct",
    "lc_completion_ratio_pct",
    "lc_goodput_pct",
    "lc_errors",
    "lc_rtt_p50_us",
    "lc_rtt_p95_us",
    "lc_rtt_p99_us",
    "lc_rtt_p999_us",
    "lc_rtt_p99_loss_adjusted_us",
    "lc_rtt_p999_loss_adjusted_us",
    "lc_wire_p99_us",
    "lc_pipeline_wait_p99_us",
    "lc_rx_ready_to_reply_p99_us",
    "lc_recv_to_reply_start_p99_us",
    "lc_exec_p99_us",
    "be_connections",
    "be_throughput_req_s",
    "be_errors",
    "be_p99_ms",
    "be_p999_ms",
    "real_harvest_events",
    "stranded_wake_events",
]

MEDIAN_FIELDNAMES = [
    "config",
    "label",
    "rate",
    "status",
    "repetitions",
    "ok_repetitions",
    "lc_backend",
    *MEDIAN_NUMERIC_FIELDS,
    "lc_latency_valid",
    "be_backend",
    "colocation_verdict",
]


def ns_to_us(value: Any) -> str:
    if value is None:
        return ""
    return f"{float(value) / 1_000.0:.3f}"


def optional_ns_to_us(doc: dict[str, Any], key: str) -> str:
    if key not in doc:
        return ""
    value = doc.get(key)
    if value is None:
        return "inf"
    return ns_to_us(value)


def ns_to_ms(value: Any) -> str:
    if value is None:
        return ""
    return f"{float(value) / 1_000_000.0:.3f}"


def number(value: Any) -> str:
    if value is None:
        return ""
    if isinstance(value, float):
        return f"{value:.6f}".rstrip("0").rstrip(".")
    return str(value)


def numeric_value(value: str) -> float | None:
    if value == "":
        return None
    try:
        return float(value)
    except ValueError:
        return None


def format_median(value: float | int | None) -> str:
    if value is None:
        return ""
    return f"{float(value):.6f}".rstrip("0").rstrip(".")


def load_json(path: Path | None) -> dict[str, Any] | None:
    if path is None or not path.exists():
        return None
    return json.loads(path.read_text(encoding="utf-8"))


def latest_snapshot(root: Path, scenario_name: str) -> Path | None:
    scenario_root = root / scenario_name
    if not scenario_root.exists():
        return None
    candidates = [
        child
        for child in scenario_root.iterdir()
        if child.is_dir() and TIMESTAMP_RE.match(child.name)
    ]
    if not candidates:
        return None
    return max(candidates, key=lambda path: path.stat().st_mtime_ns)


def repetition_roots(root: Path) -> list[tuple[int, Path]]:
    reps = []
    for child in root.iterdir() if root.exists() else []:
        if not child.is_dir() or not child.name.startswith("rep-"):
            continue
        raw = child.name.removeprefix("rep-")
        if raw.isdigit():
            reps.append((int(raw), child))
    if reps:
        return sorted(reps, key=lambda item: item[0])
    return [(1, root)]


def rate_dirs(root: Path) -> list[int]:
    rates: set[int] = set()
    for _rep, rep_root in repetition_roots(root):
        for config, _label in CONFIGS:
            config_root = rep_root / config
            if not config_root.exists():
                continue
            for child in config_root.iterdir():
                if not child.is_dir() or not child.name.startswith("rate-"):
                    continue
                raw = child.name.removeprefix("rate-")
                if raw.isdigit():
                    rates.add(int(raw))
    return sorted(rates)


def fc_paths(root: Path, config: str, rate: int) -> tuple[Path | None, Path | None, Path | None]:
    if config == "fc-alone":
        mem = root / config / f"rate-{rate}" / "fc-alone-memcached" / "driver" / "summary.json"
        return mem, None, None
    if config == "fc-static":
        base = root / config / f"rate-{rate}" / "fc-static-memcached-x264"
        mem = base / "lc-memcached" / "driver" / "summary.json"
        be = base / "be-x264" / "driver" / "summary.json"
        return mem, be, None
    raise ValueError(config)


def hyperflux_paths(
    root: Path, config: str, rate: int
) -> tuple[Path | None, Path | None, Path | None]:
    if config in {"hyperflux-alone-nospin", "hyperflux-alone-spin8"}:
        base = root / config / f"rate-{rate}" / "hyperflux-alone-memcached"
        snapshot = latest_snapshot(base, "mini-colocation-memcached-alone")
        if snapshot is None:
            return None, None, None
        return snapshot / "memcached" / "summary.json", None, snapshot
    if config == "hyperflux-colocation":
        base = root / config / f"rate-{rate}" / "hyperflux-memcached-x264"
        snapshot = latest_snapshot(base, "mini-colocation-memcached-x264")
        if snapshot is None:
            return None, None, None
        return snapshot / "memcached" / "summary.json", snapshot / "x264" / "summary.json", snapshot
    raise ValueError(config)


def paths_for(root: Path, config: str, rate: int) -> tuple[Path | None, Path | None, Path | None]:
    if config.startswith("fc-"):
        return fc_paths(root, config, rate)
    return hyperflux_paths(root, config, rate)


def colocation_fields(snapshot: Path | None) -> dict[str, str]:
    if snapshot is None:
        return {
            "colocation_verdict": "",
            "real_harvest_events": "",
            "stranded_wake_events": "",
        }
    colocation = load_json(snapshot / "derived" / "colocation_result.json")
    if not colocation:
        return {
            "colocation_verdict": "",
            "real_harvest_events": "",
            "stranded_wake_events": "",
        }
    return {
        "colocation_verdict": str(colocation.get("colocation_verdict", colocation.get("verdict", ""))),
        "real_harvest_events": number(colocation.get("real_harvest_events")),
        "stranded_wake_events": number(colocation.get("stranded_wake_events")),
    }


def row_for(
    rep_root: Path, repetition: int, config: str, label: str, rate: int
) -> dict[str, str]:
    mem_path, be_path, snapshot = paths_for(rep_root, config, rate)
    mem = load_json(mem_path)
    be = load_json(be_path)
    status = "ok" if mem is not None else "missing"
    row = {
        "config": config,
        "label": label,
        "rate": str(rate),
        "repetition": str(repetition),
        "status": status,
        "lc_backend": str(mem.get("backend_label", "")) if mem else "",
        "lc_throughput_ops_s": number(mem.get("throughput_ops_s")) if mem else "",
        "lc_offered_ops": number(mem.get("offered_ops")) if mem else "",
        "lc_scheduled_ops": number(mem.get("scheduled_ops")) if mem else "",
        "lc_sent_ops": number(mem.get("sent_ops")) if mem else "",
        "lc_total_ops": number(mem.get("total_ops")) if mem else "",
        "lc_missed_schedule_ops": number(mem.get("missed_schedule_ops")) if mem else "",
        "lc_late_schedule_miss_ops": number(mem.get("late_schedule_miss_ops")) if mem else "",
        "lc_incomplete_ops": number(mem.get("incomplete_ops")) if mem else "",
        "lc_schedule_adherence_pct": number(mem.get("schedule_adherence_pct")) if mem else "",
        "lc_completion_ratio_pct": number(mem.get("completion_ratio_pct")) if mem else "",
        "lc_goodput_pct": number(mem.get("goodput_pct")) if mem else "",
        "lc_latency_valid": str(mem.get("latency_valid", "")).lower() if mem else "",
        "lc_errors": number(mem.get("errors")) if mem else "",
        "lc_rtt_p50_us": ns_to_us(mem.get("p50_ns")) if mem else "",
        "lc_rtt_p95_us": ns_to_us(mem.get("p95_ns")) if mem else "",
        "lc_rtt_p99_us": ns_to_us(mem.get("p99_ns")) if mem else "",
        "lc_rtt_p999_us": ns_to_us(mem.get("p999_ns")) if mem else "",
        "lc_rtt_p99_loss_adjusted_us": optional_ns_to_us(mem, "p99_loss_adjusted_ns")
        if mem
        else "",
        "lc_rtt_p999_loss_adjusted_us": optional_ns_to_us(mem, "p999_loss_adjusted_ns")
        if mem
        else "",
        "lc_wire_p99_us": ns_to_us(mem.get("wire_p99_ns")) if mem else "",
        "lc_pipeline_wait_p99_us": ns_to_us(mem.get("pipeline_wait_p99_ns")) if mem else "",
        "lc_rx_ready_to_reply_p99_us": ns_to_us(mem.get("server_rx_ready_to_reply_start_p99_ns"))
        if mem
        else "",
        "lc_recv_to_reply_start_p99_us": ns_to_us(mem.get("server_recv_to_reply_start_p99_ns"))
        if mem
        else "",
        "lc_exec_p99_us": ns_to_us(mem.get("server_exec_p99_ns")) if mem else "",
        "be_backend": str(be.get("backend_label", "")) if be else "",
        "be_connections": number(be.get("connections")) if be else "",
        "be_throughput_req_s": number(be.get("throughput_req_s")) if be else "",
        "be_errors": number(be.get("errors")) if be else "",
        "be_p99_ms": ns_to_ms(be.get("p99_ns")) if be else "",
        "be_p999_ms": ns_to_ms(be.get("p999_ns")) if be else "",
        "lc_summary_json": str(mem_path) if mem_path and mem_path.exists() else "",
        "be_summary_json": str(be_path) if be_path and be_path.exists() else "",
        "snapshot_dir": str(snapshot) if snapshot else "",
    }
    row.update(colocation_fields(snapshot))
    return row


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--root", required=True, type=Path, help="Matrix result root")
    parser.add_argument("--out", type=Path, help="CSV output path; defaults to stdout")
    parser.add_argument("--median-out", type=Path, help="Median CSV output path")
    parser.add_argument("--rates", help="Space/comma-separated rate list. Defaults to rate-* dirs")
    parser.add_argument("--strict", action="store_true", help="Exit nonzero on missing rows")
    return parser.parse_args()


def parse_rates(raw: str | None, root: Path) -> list[int]:
    if not raw:
        rates = rate_dirs(root)
    else:
        rates = [int(part) for part in re.split(r"[\s,]+", raw.strip()) if part]
    if not rates:
        raise SystemExit(f"no rate directories found under {root}")
    return sorted(rates)


def median_rows(rows: list[dict[str, str]]) -> list[dict[str, str]]:
    by_key: dict[tuple[str, str, str], list[dict[str, str]]] = {}
    for row in rows:
        by_key.setdefault((row["config"], row["label"], row["rate"]), []).append(row)

    output = []
    for config, label in CONFIGS:
        keys = sorted(
            [key for key in by_key if key[0] == config],
            key=lambda key: int(key[2]),
        )
        for key in keys:
            group = by_key[key]
            ok_group = [row for row in group if row["status"] == "ok"]
            statuses = {row["status"] for row in group}
            if statuses == {"ok"}:
                status = "ok"
            elif ok_group:
                status = "partial"
            else:
                status = "missing"
            out = {
                "config": key[0],
                "label": key[1],
                "rate": key[2],
                "status": status,
                "repetitions": str(len(group)),
                "ok_repetitions": str(len(ok_group)),
                "lc_backend": first_nonempty(row.get("lc_backend", "") for row in ok_group),
                "be_backend": first_nonempty(row.get("be_backend", "") for row in ok_group),
                "colocation_verdict": verdict_summary(row.get("colocation_verdict", "") for row in ok_group),
            }
            for field in MEDIAN_NUMERIC_FIELDS:
                values = [
                    parsed
                    for row in ok_group
                    if (parsed := numeric_value(row.get(field, ""))) is not None
                ]
                out[field] = format_median(median(values)) if values else ""
            out["lc_latency_valid"] = bool_summary(
                row.get("lc_latency_valid", "") for row in ok_group
            )
            output.append(out)
    return output


def first_nonempty(values: Any) -> str:
    for value in values:
        if value:
            return str(value)
    return ""


def verdict_summary(values: Any) -> str:
    nonempty = [str(value) for value in values if value]
    if not nonempty:
        return ""
    unique = sorted(set(nonempty))
    return unique[0] if len(unique) == 1 else "+".join(unique)


def bool_summary(values: Any) -> str:
    nonempty = [str(value).lower() for value in values if str(value)]
    if not nonempty:
        return ""
    if all(value == "true" for value in nonempty):
        return "true"
    if all(value == "false" for value in nonempty):
        return "false"
    return "mixed"


def main() -> int:
    args = parse_args()
    root = args.root
    rates = parse_rates(args.rates, root)
    reps = repetition_roots(root)
    rows = [
        row_for(rep_root, repetition, config, label, rate)
        for repetition, rep_root in reps
        for config, label in CONFIGS
        for rate in rates
    ]
    missing = [row for row in rows if row["status"] != "ok"]

    if args.out:
        args.out.parent.mkdir(parents=True, exist_ok=True)
        with args.out.open("w", newline="", encoding="utf-8") as f:
            writer = csv.DictWriter(f, fieldnames=FIELDNAMES)
            writer.writeheader()
            writer.writerows(rows)
    else:
        writer = csv.DictWriter(sys.stdout, fieldnames=FIELDNAMES)
        writer.writeheader()
        writer.writerows(rows)

    if args.median_out:
        args.median_out.parent.mkdir(parents=True, exist_ok=True)
        with args.median_out.open("w", newline="", encoding="utf-8") as f:
            writer = csv.DictWriter(f, fieldnames=MEDIAN_FIELDNAMES)
            writer.writeheader()
            writer.writerows(median_rows(rows))

    if missing and args.strict:
        for row in missing:
            print(
                f"missing row: config={row['config']} rate={row['rate']}",
                file=sys.stderr,
            )
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
