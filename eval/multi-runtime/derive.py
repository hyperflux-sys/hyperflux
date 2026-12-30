#!/usr/bin/env python3
"""Extract Memcached+x264 multi-runtime matrix metrics into CSV."""

from __future__ import annotations

import argparse
import csv
import json
import re
import sys
from pathlib import Path
from statistics import median
from typing import Any


TIMESTAMP_RE = re.compile(r"^\d{8}T\d{6}Z$")

CONFIGS: list[tuple[str, str, str, str, str]] = [
    ("fc-alone", "Firecracker alone", "alone", "firecracker", ""),
    ("ch-alone-tap", "CH alone tap", "alone", "cloud-hypervisor", "tap"),
    (
        "ch-alone-vhost-user-net",
        "CH alone vhost-user-net",
        "alone",
        "cloud-hypervisor",
        "vhost-user-net",
    ),
    ("hyperflux-alone-nospin", "HyperFlux alone no-spin", "alone", "hyperflux", "packet"),
    ("hyperflux-alone-spin8", "HyperFlux alone spin8", "alone", "hyperflux", "packet"),
    ("fc-static", "Firecracker static+x264", "colocated", "firecracker", ""),
    ("ch-static-tap", "CH static+x264 tap", "colocated", "cloud-hypervisor", "tap"),
    (
        "ch-static-vhost-user-net",
        "CH static+x264 vhost-user-net",
        "colocated",
        "cloud-hypervisor",
        "vhost-user-net",
    ),
    ("hyperflux-colocated", "HyperFlux+x264", "colocated", "hyperflux", "packet"),
]
# The other systems again, with the memcached server of the HyperFlux guest.
CONFIGS += [
    (f"{key}-ours", f"{label}, our memcached", placement, runtime, network)
    for key, label, placement, runtime, network in CONFIGS
    if runtime != "hyperflux"
]

CONFIG_META = {
    key: {
        "label": label,
        "placement": placement,
        "runtime": runtime,
        "network": network,
    }
    for key, label, placement, runtime, network in CONFIGS
}

FIELDNAMES = [
    "config",
    "label",
    "placement",
    "runtime",
    "network",
    "rate",
    "repetition",
    "exit_code",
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
    "lc_arrivals",
    "lc_unsent_arrivals",
    "lc_scheduled_p50_us",
    "lc_scheduled_p95_us",
    "lc_scheduled_p99_us",
    "lc_scheduled_p999_us",
    "lc_wire_p99_us",
    "lc_pipeline_wait_p99_us",
    "lc_rx_ready_to_reply_p99_us",
    "lc_recv_to_reply_start_p99_us",
    "lc_exec_p99_us",
    "be_backend",
    "be_connections",
    "be_throughput_req_s",
    "be_errors",
    "be_p50_ms",
    "be_p99_ms",
    "be_p999_ms",
    "lc_summary_json",
    "be_summary_json",
    "snapshot_dir",
    "result_dir",
]

MEDIAN_NUMERIC_FIELDS = [
    "exit_code",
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
    "lc_arrivals",
    "lc_unsent_arrivals",
    "lc_scheduled_p50_us",
    "lc_scheduled_p95_us",
    "lc_scheduled_p99_us",
    "lc_scheduled_p999_us",
    "lc_wire_p99_us",
    "lc_pipeline_wait_p99_us",
    "lc_rx_ready_to_reply_p99_us",
    "lc_recv_to_reply_start_p99_us",
    "lc_exec_p99_us",
    "be_connections",
    "be_throughput_req_s",
    "be_errors",
    "be_p50_ms",
    "be_p99_ms",
    "be_p999_ms",
]

MEDIAN_FIELDNAMES = [
    "config",
    "label",
    "placement",
    "runtime",
    "network",
    "rate",
    "status",
    "repetitions",
    "ok_repetitions",
    "lc_backend",
    *MEDIAN_NUMERIC_FIELDS,
    "lc_latency_valid",
    "be_backend",
]


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--root", required=True, type=Path, help="Matrix result root")
    parser.add_argument("--out", type=Path, help="CSV output path; defaults to stdout")
    parser.add_argument("--median-out", type=Path, help="Median CSV output path")
    parser.add_argument("--rates", help="Space/comma-separated rate list. Defaults to rate-* dirs")
    parser.add_argument("--strict", action="store_true", help="Exit nonzero on failed/missing rows")
    return parser.parse_args()


def ns_to_us(value: Any) -> str:
    if value is None:
        return ""
    return f"{float(value) / 1_000.0:.3f}"


def ns_to_ms(value: Any) -> str:
    if value is None:
        return ""
    return f"{float(value) / 1_000_000.0:.3f}"


def optional_ns_to_us(doc: dict[str, Any], key: str) -> str:
    if key not in doc:
        return ""
    value = doc.get(key)
    if value is None:
        return "inf"
    return ns_to_us(value)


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
    reps: list[tuple[int, Path]] = []
    for child in root.iterdir() if root.exists() else []:
        if not child.is_dir() or not child.name.startswith("rep-"):
            continue
        raw = child.name.removeprefix("rep-")
        if raw.isdigit():
            reps.append((int(raw), child))
    if reps:
        return sorted(reps, key=lambda item: item[0])
    return [(1, root)]


def sweep_rows(config_root: Path) -> dict[int, dict[str, Any]]:
    rows: dict[int, dict[str, Any]] = {}
    summary = config_root / "sweep-summary.csv"
    if summary.exists():
        with summary.open(newline="", encoding="utf-8") as f:
            for row in csv.DictReader(f):
                rate = int(row["rate"])
                rows[rate] = {
                    "rate": rate,
                    "exit_code": int(row.get("exit_code") or 0),
                    "result_dir": Path(row["result_dir"]),
                }
    for rate_dir in config_root.glob("rate-*"):
        if not rate_dir.is_dir():
            continue
        raw = rate_dir.name.removeprefix("rate-")
        if not raw.isdigit():
            continue
        rate = int(raw)
        rows.setdefault(rate, {"rate": rate, "exit_code": 0, "result_dir": rate_dir})
    return rows


def rate_dirs(root: Path) -> list[int]:
    rates: set[int] = set()
    for _rep, rep_root in repetition_roots(root):
        for config, _label, _placement, _runtime, _network in CONFIGS:
            rates.update(sweep_rows(rep_root / config))
    return sorted(rates)


def parse_rates(raw: str | None, root: Path) -> list[int]:
    if not raw:
        rates = rate_dirs(root)
    else:
        rates = [int(part) for part in re.split(r"[\s,]+", raw.strip()) if part]
    if not rates:
        raise SystemExit(f"no rates found under {root}")
    return sorted(rates)


def fc_paths(result_dir: Path, config: str) -> tuple[Path | None, Path | None, Path | None]:
    if config == "fc-alone":
        mem = result_dir / "fc-alone-memcached" / "driver" / "summary.json"
        return mem, None, None
    if config == "fc-static":
        base = result_dir / "fc-static-memcached-x264"
        mem = base / "lc-memcached" / "driver" / "summary.json"
        be = base / "be-x264" / "driver" / "summary.json"
        return mem, be, None
    raise ValueError(config)


def ch_paths(result_dir: Path, config: str) -> tuple[Path | None, Path | None, Path | None]:
    if config == "ch-alone-tap":
        mem = result_dir / "ch-alone-memcached-tap" / "driver" / "summary.json"
        return mem, None, None
    if config == "ch-alone-vhost-user-net":
        mem = result_dir / "ch-alone-memcached-vhost-user-net" / "driver" / "summary.json"
        return mem, None, None
    if config == "ch-static-tap":
        base = result_dir / "ch-static-memcached-x264-tap"
        return (
            base / "lc-memcached" / "driver" / "summary.json",
            base / "be-x264" / "driver" / "summary.json",
            None,
        )
    if config == "ch-static-vhost-user-net":
        base = result_dir / "ch-static-memcached-x264-vhost-user-net"
        return (
            base / "lc-memcached" / "driver" / "summary.json",
            base / "be-x264" / "driver" / "summary.json",
            None,
        )
    raise ValueError(config)


def hyperflux_paths(result_dir: Path, config: str) -> tuple[Path | None, Path | None, Path | None]:
    if config in {"hyperflux-alone-nospin", "hyperflux-alone-spin8"}:
        base = result_dir / "hyperflux-alone-memcached"
        snapshot = latest_snapshot(base, "mini-colocation-memcached-alone")
        if snapshot is None:
            return None, None, None
        return snapshot / "memcached" / "summary.json", None, snapshot
    if config == "hyperflux-colocated":
        base = result_dir / "hyperflux-memcached-x264"
        snapshot = latest_snapshot(base, "mini-colocation-memcached-x264")
        if snapshot is None:
            return None, None, None
        return snapshot / "memcached" / "summary.json", snapshot / "x264" / "summary.json", snapshot
    raise ValueError(config)


def paths_for(result_dir: Path, config: str) -> tuple[Path | None, Path | None, Path | None]:
    config = config.removesuffix("-ours")
    if config.startswith("fc-"):
        return fc_paths(result_dir, config)
    if config.startswith("ch-"):
        return ch_paths(result_dir, config)
    return hyperflux_paths(result_dir, config)


def row_status(mem: dict[str, Any] | None, exit_code: int) -> str:
    if mem is not None and exit_code == 0:
        return "ok"
    if mem is not None:
        return "partial"
    if exit_code != 0:
        return "failed"
    return "missing"


def row_for(
    rep_root: Path,
    repetition: int,
    config: str,
    rate: int,
    result_info: dict[str, Any] | None,
) -> dict[str, str]:
    meta = CONFIG_META[config]
    result_dir = result_info["result_dir"] if result_info else rep_root / config / f"rate-{rate}"
    exit_code = int(result_info.get("exit_code", 0)) if result_info else 0
    mem_path, be_path, snapshot = paths_for(result_dir, config)
    mem = load_json(mem_path)
    be = load_json(be_path)
    row = {
        "config": config,
        "label": meta["label"],
        "placement": meta["placement"],
        "runtime": meta["runtime"],
        "network": meta["network"],
        "rate": str(rate),
        "repetition": str(repetition),
        "exit_code": str(exit_code),
        "status": row_status(mem, exit_code),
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
        "lc_arrivals": number(mem.get("arrivals")) if mem else "",
        "lc_unsent_arrivals": number(mem.get("unsent_arrivals")) if mem else "",
        "lc_scheduled_p50_us": optional_ns_to_us(mem, "scheduled_p50_ns") if mem else "",
        "lc_scheduled_p95_us": optional_ns_to_us(mem, "scheduled_p95_ns") if mem else "",
        "lc_scheduled_p99_us": optional_ns_to_us(mem, "scheduled_p99_ns") if mem else "",
        "lc_scheduled_p999_us": optional_ns_to_us(mem, "scheduled_p999_ns") if mem else "",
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
        "be_p50_ms": ns_to_ms(be.get("p50_ns")) if be else "",
        "be_p99_ms": ns_to_ms(be.get("p99_ns")) if be else "",
        "be_p999_ms": ns_to_ms(be.get("p999_ns")) if be else "",
        "lc_summary_json": str(mem_path) if mem_path and mem_path.exists() else "",
        "be_summary_json": str(be_path) if be_path and be_path.exists() else "",
        "snapshot_dir": str(snapshot) if snapshot else "",
        "result_dir": str(result_dir),
    }
    return row


def first_nonempty(values: Any) -> str:
    for value in values:
        if value:
            return str(value)
    return ""


def bool_summary(values: Any) -> str:
    nonempty = [str(value).lower() for value in values if str(value)]
    if not nonempty:
        return ""
    if all(value == "true" for value in nonempty):
        return "true"
    if all(value == "false" for value in nonempty):
        return "false"
    return "mixed"


def median_rows(rows: list[dict[str, str]]) -> list[dict[str, str]]:
    by_key: dict[tuple[str, str], list[dict[str, str]]] = {}
    for row in rows:
        by_key.setdefault((row["config"], row["rate"]), []).append(row)

    output: list[dict[str, str]] = []
    for config, _label, _placement, _runtime, _network in CONFIGS:
        keys = sorted([key for key in by_key if key[0] == config], key=lambda key: int(key[1]))
        for key in keys:
            group = by_key[key]
            ok_group = [row for row in group if row["status"] in {"ok", "partial"}]
            statuses = {row["status"] for row in group}
            if statuses == {"ok"}:
                status = "ok"
            elif ok_group:
                status = "partial"
            elif "failed" in statuses:
                status = "failed"
            else:
                status = "missing"
            meta = CONFIG_META[config]
            out = {
                "config": config,
                "label": meta["label"],
                "placement": meta["placement"],
                "runtime": meta["runtime"],
                "network": meta["network"],
                "rate": key[1],
                "status": status,
                "repetitions": str(len(group)),
                "ok_repetitions": str(len(ok_group)),
                "lc_backend": first_nonempty(row.get("lc_backend", "") for row in ok_group),
                "be_backend": first_nonempty(row.get("be_backend", "") for row in ok_group),
                "lc_latency_valid": bool_summary(row.get("lc_latency_valid", "") for row in ok_group),
            }
            for field in MEDIAN_NUMERIC_FIELDS:
                values = [
                    parsed
                    for row in ok_group
                    if (parsed := numeric_value(row.get(field, ""))) is not None
                ]
                out[field] = format_median(median(values)) if values else ""
            output.append(out)
    return output


def build_rows(root: Path, rates: list[int]) -> list[dict[str, str]]:
    rows: list[dict[str, str]] = []
    for repetition, rep_root in repetition_roots(root):
        for config, _label, _placement, _runtime, _network in CONFIGS:
            # Older results have no such cases, which is no failure.
            if config.endswith("-ours") and not (rep_root / config).is_dir():
                continue
            config_rows = sweep_rows(rep_root / config)
            for rate in rates:
                rows.append(row_for(rep_root, repetition, config, rate, config_rows.get(rate)))
    return rows


def write_rows(path: Path | None, rows: list[dict[str, str]], fields: list[str]) -> None:
    if path:
        path.parent.mkdir(parents=True, exist_ok=True)
        with path.open("w", newline="", encoding="utf-8") as out:
            writer = csv.DictWriter(out, fieldnames=fields)
            writer.writeheader()
            writer.writerows(rows)
    else:
        writer = csv.DictWriter(sys.stdout, fieldnames=fields)
        writer.writeheader()
        writer.writerows(rows)


def main() -> int:
    args = parse_args()
    rates = parse_rates(args.rates, args.root)
    rows = build_rows(args.root, rates)
    write_rows(args.out, rows, FIELDNAMES)
    if args.median_out:
        write_rows(args.median_out, median_rows(rows), MEDIAN_FIELDNAMES)

    bad = [row for row in rows if row["status"] not in {"ok"}]
    if bad and args.strict:
        for row in bad:
            print(
                f"{row['status']} row: config={row['config']} rate={row['rate']} "
                f"rep={row['repetition']} exit={row['exit_code']}",
                file=sys.stderr,
            )
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
