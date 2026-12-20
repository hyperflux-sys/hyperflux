#!/usr/bin/env python3
"""Derive plot-ready time-series CSVs for the HyperFlux 2x2 colocation run."""

from __future__ import annotations

import argparse
import csv
import json
import math
from collections import defaultdict
from pathlib import Path
from typing import Any


APP_BY_TARGET = {
    "memcached_lc": ("lc_memcached", "latency_critical"),
    "webserver_lc": ("lc_webserver", "latency_critical"),
    "q1": ("be_tpch", "best_effort"),
    "q6": ("be_tpch", "best_effort"),
    "x264_be": ("be_x264", "best_effort"),
}


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("snapshot", type=Path, help="scenario snapshot directory")
    parser.add_argument("--bin-seconds", type=float, default=1.0)
    args = parser.parse_args()

    if args.bin_seconds <= 0 or not math.isfinite(args.bin_seconds):
        raise SystemExit("--bin-seconds must be finite and > 0")

    snapshot = args.snapshot.resolve()
    manifest = read_json(snapshot / "manifest.json")
    raw_dir = snapshot / "raw"
    telemetry = raw_dir / "telemetry.jsonl"
    if not telemetry.is_file():
        raise SystemExit(f"missing telemetry log: {telemetry}")

    tsc_hz = (
        manifest.get("host_topology", {}).get("tsc_frequency_hz_if_known")
        or manifest.get("tsc_frequency_hz_if_known")
    )
    if not tsc_hz:
        raise SystemExit("manifest lacks host_topology.tsc_frequency_hz_if_known")
    tsc_hz = int(tsc_hz)

    phases = manifest.get("phase_windows") or []
    phase_zero_tsc = load_phase_zero_tsc(raw_dir, phases, tsc_hz)
    vm_map = load_vm_map(manifest)

    derived_dir = snapshot / "derived" / "colocation-2x2"
    derived_dir.mkdir(parents=True, exist_ok=True)

    core_rows: list[dict[str, Any]] = []
    harvest_rows: list[dict[str, Any]] = []
    metric_bins: dict[tuple[str, int], dict[str, Any]] = {}
    tpch_id_gcd = 0

    for rec in read_jsonl(telemetry):
        kind = rec.get("kind")
        if kind == "allocation_snapshot":
            row = allocation_row(rec, vm_map, phases, phase_zero_tsc, tsc_hz)
            if row:
                core_rows.append(row)
        elif kind == "harvest_event":
            row = harvest_row(rec, vm_map, phases, phase_zero_tsc, tsc_hz)
            if row:
                harvest_rows.append(row)
        elif kind == "workload_metric":
            if rec.get("target") == "q1":
                tpch_id_gcd = math.gcd(tpch_id_gcd, int(rec.get("query_id") or 0))
            add_workload_metric(metric_bins, rec, phases, phase_zero_tsc, tsc_hz, args.bin_seconds)

    # A full guest log keeps only ids divisible by a growing stride. Count every completion.
    for (app, _bin), entry in metric_bins.items():
        if app == APP_BY_TARGET["q1"][0]:
            entry["count"] *= max(1, tpch_id_gcd)

    app_rows = summarize_metric_bins(metric_bins, args.bin_seconds)
    app_rows.extend(load_webserver_intervals(raw_dir, phases))
    app_rows.sort(key=lambda r: (float(r["t_s"]), r["app"]))

    write_csv(derived_dir / "core_usage.csv", core_rows, [
        "t_s",
        "phase",
        "scenario_vm_id",
        "workload_kind",
        "daemon_vm_id",
        "active_core_count",
        "active_core_ids",
        "priority",
        "status",
        "guaranteed_cores",
        "num_vcpus",
        "total_runqueue_depth",
        "avg_queue_delay_ns",
        "max_queue_delay_ns",
        "max_inactive_queue_delay_ns",
    ])
    write_csv(derived_dir / "app_timeseries.csv", app_rows, [
        "t_s",
        "phase",
        "app",
        "role",
        "source",
        "throughput_ops_s",
        "samples",
        "p50_ns",
        "p95_ns",
        "p99_ns",
        "p999_ns",
        "max_ns",
        "errors",
    ])
    write_csv(derived_dir / "harvest_events.csv", harvest_rows, [
        "t_s",
        "phase",
        "donor_vm",
        "recipient_vm",
        "cores_transferred",
        "mechanism",
        "stall_count",
    ])
    write_csv(derived_dir / "phase_windows.csv", phase_rows(phases), [
        "phase",
        "measured",
        "lc_pressure",
        "lc_rate_qps",
        "start_s",
        "end_s",
    ])

    print(f"wrote {derived_dir}")
    return 0


def read_json(path: Path) -> dict[str, Any]:
    return json.loads(path.read_text())


def read_jsonl(path: Path):
    with path.open() as f:
        for line in f:
            line = line.strip()
            if not line:
                continue
            try:
                yield json.loads(line)
            except json.JSONDecodeError:
                continue


def load_phase_zero_tsc(raw_dir: Path, phases: list[dict[str, Any]], tsc_hz: int) -> int:
    phase_file = raw_dir / "phase_windows.json"
    if phase_file.is_file():
        value = read_json(phase_file)
        if value.get("phase_zero_tsc") is not None:
            return int(value["phase_zero_tsc"])
    if phases:
        first = phases[0]
        offset_cycles = nanos_to_cycles(int(first.get("start_offset_ns", 0)), tsc_hz)
        return int(first["start_tsc"]) - offset_cycles
    return 0


def load_vm_map(manifest: dict[str, Any]) -> dict[int, dict[str, str]]:
    out = {}
    for item in manifest.get("vm_ids") or []:
        daemon_id = item.get("daemon_vm_id")
        if daemon_id is None:
            continue
        out[int(daemon_id)] = {
            "scenario_id": item.get("scenario_id", str(daemon_id)),
            "workload_kind": item.get("workload_kind", ""),
        }
    return out


def nanos_to_cycles(ns: int, tsc_hz: int) -> int:
    return int(round(ns * (tsc_hz / 1_000_000_000)))


def tsc_to_s(tsc: int, zero_tsc: int, tsc_hz: int) -> float:
    return (int(tsc) - zero_tsc) / tsc_hz


def phase_for_t(phases: list[dict[str, Any]], t_s: float) -> dict[str, Any] | None:
    ns = int(round(t_s * 1_000_000_000))
    for phase in phases:
        if int(phase["start_offset_ns"]) <= ns < int(phase["end_offset_ns"]):
            return phase
    return None


def measured_phase_for_t(phases: list[dict[str, Any]], t_s: float) -> str | None:
    phase = phase_for_t(phases, t_s)
    if not phase or not phase.get("measured", False):
        return None
    return str(phase["name"])


def allocation_row(
    rec: dict[str, Any],
    vm_map: dict[int, dict[str, str]],
    phases: list[dict[str, Any]],
    zero_tsc: int,
    tsc_hz: int,
) -> dict[str, Any] | None:
    daemon_id = rec.get("vm_id")
    if daemon_id is None:
        return None
    mapped = vm_map.get(int(daemon_id), {})
    t_s = tsc_to_s(int(rec["rdtsc_at_emit"]), zero_tsc, tsc_hz)
    phase = measured_phase_for_t(phases, t_s)
    if phase is None:
        return None
    return {
        "t_s": f"{t_s:.6f}",
        "phase": phase,
        "scenario_vm_id": mapped.get("scenario_id", str(daemon_id)),
        "workload_kind": mapped.get("workload_kind", ""),
        "daemon_vm_id": daemon_id,
        "active_core_count": rec.get("active_core_count", 0),
        "active_core_ids": " ".join(str(v) for v in rec.get("active_core_ids", [])),
        "priority": rec.get("priority", ""),
        "status": rec.get("status", ""),
        "guaranteed_cores": rec.get("guaranteed_cores", ""),
        "num_vcpus": rec.get("num_vcpus", ""),
        "total_runqueue_depth": rec.get("total_runqueue_depth", ""),
        "avg_queue_delay_ns": rec.get("avg_queue_delay_ns", ""),
        "max_queue_delay_ns": rec.get("max_queue_delay_ns", ""),
        "max_inactive_queue_delay_ns": rec.get("max_inactive_queue_delay_ns", ""),
    }


def harvest_row(
    rec: dict[str, Any],
    vm_map: dict[int, dict[str, str]],
    phases: list[dict[str, Any]],
    zero_tsc: int,
    tsc_hz: int,
) -> dict[str, Any] | None:
    t_s = tsc_to_s(int(rec.get("harvest_start_tsc", rec.get("rdtsc_at_emit", 0))), zero_tsc, tsc_hz)
    phase = measured_phase_for_t(phases, t_s)
    if phase is None:
        return None
    donor = vm_label(rec.get("donor_vm_id"), vm_map)
    recipient = vm_label(rec.get("recipient_vm_id"), vm_map)
    return {
        "t_s": f"{t_s:.6f}",
        "phase": phase,
        "donor_vm": donor,
        "recipient_vm": recipient,
        "cores_transferred": rec.get("cores_transferred", ""),
        "mechanism": rec.get("mechanism", ""),
        "stall_count": rec.get("stall_count", ""),
    }


def vm_label(vm_id: Any, vm_map: dict[int, dict[str, str]]) -> str:
    if vm_id is None:
        return ""
    try:
        raw = int(vm_id)
    except (TypeError, ValueError):
        return str(vm_id)
    if raw == 2**32 - 1 or raw == 2**64 - 1:
        return "free_pool"
    return vm_map.get(raw, {}).get("scenario_id", str(raw))


def add_workload_metric(
    bins: dict[tuple[str, int], dict[str, Any]],
    rec: dict[str, Any],
    phases: list[dict[str, Any]],
    zero_tsc: int,
    tsc_hz: int,
    bin_seconds: float,
) -> None:
    target = rec.get("target")
    if target not in APP_BY_TARGET:
        return
    app, role = APP_BY_TARGET[target]
    tsc = int(rec.get("rdtsc_at_emit") or rec.get("reply_tsc") or rec.get("exec_end_tsc") or 0)
    t_s = max(0.0, tsc_to_s(tsc, zero_tsc, tsc_hz))
    phase = measured_phase_for_t(phases, t_s)
    if phase is None:
        return
    bin_idx = int(t_s // bin_seconds)
    key = (app, bin_idx)
    entry = bins.setdefault(
        key,
        {
            "app": app,
            "role": role,
            "source": "workload_metric",
            "bin_idx": bin_idx,
            "phase": phase,
            "latencies": [],
            "count": 0,
            "errors": 0,
        },
    )
    entry["count"] += 1
    rtt_ns = int(rec.get("rtt_ns") or 0)
    if rtt_ns > 0:
        entry["latencies"].append(rtt_ns)


def summarize_metric_bins(bins: dict[tuple[str, int], dict[str, Any]], bin_seconds: float) -> list[dict[str, Any]]:
    rows = []
    for (_app, bin_idx), entry in bins.items():
        latencies = sorted(entry["latencies"])
        rows.append({
            "t_s": f"{(bin_idx + 0.5) * bin_seconds:.6f}",
            "phase": entry["phase"],
            "app": entry["app"],
            "role": entry["role"],
            "source": entry["source"],
            "throughput_ops_s": f"{entry['count'] / bin_seconds:.6f}",
            "samples": entry["count"],
            "p50_ns": percentile(latencies, 0.50),
            "p95_ns": percentile(latencies, 0.95),
            "p99_ns": percentile(latencies, 0.99),
            "p999_ns": percentile(latencies, 0.999),
            "max_ns": latencies[-1] if latencies else "",
            "errors": entry["errors"],
        })
    return rows


def load_webserver_intervals(raw_dir: Path, phases: list[dict[str, Any]]) -> list[dict[str, Any]]:
    rows = []
    for path in sorted(raw_dir.glob("webserver-intervals-*.jsonl")):
        for rec in read_jsonl(path):
            start_s = int(rec["start_offset_ns"]) / 1_000_000_000
            end_s = int(rec["end_offset_ns"]) / 1_000_000_000
            t_s = (start_s + end_s) / 2.0
            phase = measured_phase_for_t(phases, t_s)
            if phase is None:
                continue
            rows.append({
                "t_s": f"{t_s:.6f}",
                "phase": rec.get("phase") or phase,
                "app": rec.get("scenario_vm_id", "lc_webserver"),
                "role": "latency_critical",
                "source": "webserver_interval",
                "throughput_ops_s": f"{float(rec.get('requests_per_sec', 0.0)):.6f}",
                "samples": rec.get("requests", 0),
                "p50_ns": rec.get("p50_ns", ""),
                "p95_ns": rec.get("p95_ns", ""),
                "p99_ns": rec.get("p99_ns", ""),
                "p999_ns": rec.get("p999_ns", ""),
                "max_ns": rec.get("max_ns", ""),
                "errors": rec.get("socket_errors", 0),
            })
    return rows


def percentile(values: list[int], q: float) -> int | str:
    if not values:
        return ""
    idx = min(len(values) - 1, max(0, math.ceil(len(values) * q) - 1))
    return values[idx]


def phase_rows(phases: list[dict[str, Any]]) -> list[dict[str, Any]]:
    rows = []
    for phase in phases:
        rows.append({
            "phase": phase.get("name", ""),
            "measured": phase.get("measured", ""),
            "lc_pressure": phase.get("lc_pressure", ""),
            "lc_rate_qps": phase.get("lc_rate_qps", ""),
            "start_s": int(phase.get("start_offset_ns", 0)) / 1_000_000_000,
            "end_s": int(phase.get("end_offset_ns", 0)) / 1_000_000_000,
        })
    return rows


def write_csv(path: Path, rows: list[dict[str, Any]], fields: list[str]) -> None:
    with path.open("w", newline="") as f:
        writer = csv.DictWriter(f, fieldnames=fields)
        writer.writeheader()
        for row in rows:
            writer.writerow({field: row.get(field, "") for field in fields})


if __name__ == "__main__":
    raise SystemExit(main())
