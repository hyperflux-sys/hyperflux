#!/usr/bin/env python3
"""Extract LC-alone latency and active-core usage from alone-measure results."""

from __future__ import annotations

import argparse
import csv
import json
import math
from pathlib import Path
from typing import Any


APPS = ("memcached", "webserver", "tpch")
SETTINGS = {
    "nospin": {"setting_label": "guarantee8-nospin", "spinning_vcpus": 0},
    "spin8": {"setting_label": "guarantee8-spin8", "spinning_vcpus": 8},
}


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--root", required=True, type=Path)
    parser.add_argument("--out-dir", type=Path, help="Separate derived output directory")
    return parser.parse_args()


def main() -> None:
    args = parse_args()
    root = args.root
    output = args.out_dir or root
    summary_rows: list[dict[str, Any]] = []
    core_rows: list[dict[str, Any]] = []

    for app in APPS:
        for setting, setting_meta in SETTINGS.items():
            setting_rows = iter_setting_results(root, app, setting)
            if not setting_rows:
                continue
            for row in setting_rows:
                rate = row["rate"]
                result_dir = row["result_dir"]
                snapshot = find_snapshot(result_dir)
                record: dict[str, Any] = {
                    "app": app,
                    "setting": setting,
                    "setting_label": setting_meta["setting_label"],
                    "lc_guaranteed_cores": 8,
                    "lc_max_cores": 8,
                    "lc_spinning_vcpus": setting_meta["spinning_vcpus"],
                    "rate_rps": rate,
                    "exit_code": row["exit_code"],
                    "result_dir": str(result_dir),
                    "snapshot": str(snapshot) if snapshot else "",
                }
                if snapshot is not None:
                    manifest = load_json(snapshot / "manifest.json")
                    vm_map = vm_map_from_manifest(manifest)
                    core_summary, rows = extract_core_usage(
                        snapshot=snapshot,
                        vm_map=vm_map,
                        app=app,
                        setting=setting,
                        rate=rate,
                    )
                    core_rows.extend(rows)
                    record.update(extract_lc_summary(snapshot, app))
                    record.update(flatten_core_summary(core_summary, vm_map))
                summary_rows.append(record)

    write_csv(output / "summary.csv", summary_rows, summary_fields())
    write_csv(output / "core_usage.csv", core_rows, core_fields())


def iter_setting_results(root: Path, app: str, setting: str) -> list[dict[str, Any]]:
    setting_dir = root / app / setting
    if not setting_dir.exists():
        return []

    rows_by_rate: dict[str, dict[str, Any]] = {}
    sweep_summary = setting_dir / "sweep-summary.csv"
    if sweep_summary.exists():
        with sweep_summary.open(newline="") as f:
            for row in csv.DictReader(f):
                rate = str(row["rate"])
                rows_by_rate[rate] = {
                    "rate": rate,
                    "exit_code": int(row.get("exit_code") or 0),
                    "result_dir": Path(row["result_dir"]),
                }

    for rate_dir in setting_dir.glob("rate-*"):
        if not rate_dir.is_dir():
            continue
        rate = rate_dir.name.removeprefix("rate-")
        prior = rows_by_rate.get(rate, {})
        rows_by_rate[rate] = {
            "rate": rate,
            "exit_code": prior.get("exit_code", 0),
            "result_dir": rate_dir,
        }

    return sorted(rows_by_rate.values(), key=lambda row: float(row["rate"]))


def find_snapshot(result_dir: Path) -> Path | None:
    manifests = [
        p
        for p in result_dir.rglob("manifest.json")
        if (p.parent / "raw").is_dir() or (p.parent / "derived").is_dir()
    ]
    if not manifests:
        return None
    manifests.sort(key=lambda p: p.stat().st_mtime)
    return manifests[-1].parent


def load_json(path: Path) -> dict[str, Any]:
    try:
        return json.loads(path.read_text())
    except FileNotFoundError:
        return {}


def vm_map_from_manifest(manifest: dict[str, Any]) -> dict[int, dict[str, str]]:
    out: dict[int, dict[str, str]] = {}
    for item in manifest.get("vm_ids", []):
        daemon_id = item.get("daemon_vm_id")
        if daemon_id is None:
            continue
        scenario_id = str(item.get("scenario_id", daemon_id))
        workload = str(item.get("workload_kind", ""))
        role = "latency_critical"
        for vm in manifest.get("experiment_config", {}).get("vms", []):
            if vm.get("id") == scenario_id:
                role = str(vm.get("role", role))
                workload = str(vm.get("workload", workload))
                break
        out[int(daemon_id)] = {
            "scenario_id": scenario_id,
            "role": role,
            "workload": workload,
        }
    return out


def extract_core_usage(
    snapshot: Path,
    vm_map: dict[int, dict[str, str]],
    app: str,
    setting: str,
    rate: str,
) -> tuple[dict[int, dict[str, float]], list[dict[str, Any]]]:
    rows: list[dict[str, Any]] = []
    values: dict[int, list[int]] = {}
    measured_windows = measured_tsc_windows(snapshot)
    telemetry = snapshot / "raw" / "telemetry.jsonl"
    if not telemetry.exists():
        return {}, []
    with telemetry.open() as f:
        for line in f:
            if '"kind":"allocation_snapshot"' not in line and '"kind": "allocation_snapshot"' not in line:
                continue
            try:
                rec = json.loads(line)
            except json.JSONDecodeError:
                continue
            if rec.get("kind") != "allocation_snapshot":
                continue
            vm_id = rec.get("vm_id")
            if vm_id is None:
                continue
            tsc = rec.get("rdtsc_at_emit")
            if measured_windows and not tsc_in_windows(tsc, measured_windows):
                continue
            vm_id = int(vm_id)
            meta = vm_map.get(vm_id, {})
            active = int(rec.get("active_core_count", 0))
            values.setdefault(vm_id, []).append(active)
            rows.append(
                {
                    "app": app,
                    "setting": setting,
                    "rate_rps": rate,
                    "snapshot": str(snapshot),
                    "daemon_vm_id": vm_id,
                    "scenario_id": meta.get("scenario_id", str(vm_id)),
                    "role": meta.get("role", ""),
                    "workload": meta.get("workload", ""),
                    "rdtsc_at_emit": rec.get("rdtsc_at_emit", ""),
                    "active_core_count": active,
                    "active_core_ids": " ".join(str(v) for v in rec.get("active_core_ids", [])),
                }
            )
    summary = {
        vm_id: {
            "samples": len(samples),
            "avg": sum(samples) / len(samples) if samples else math.nan,
            "min": min(samples) if samples else math.nan,
            "max": max(samples) if samples else math.nan,
        }
        for vm_id, samples in values.items()
    }
    return summary, rows


def measured_tsc_windows(snapshot: Path) -> list[tuple[int, int]]:
    data = load_json(snapshot / "raw" / "phase_windows.json")
    windows: list[tuple[int, int]] = []
    for phase in data.get("phases", []):
        if not phase.get("measured"):
            continue
        start = phase.get("start_tsc")
        end = phase.get("end_tsc")
        if start is None or end is None:
            continue
        start_i = int(start)
        end_i = int(end)
        if end_i > start_i:
            windows.append((start_i, end_i))
    return windows


def tsc_in_windows(value: Any, windows: list[tuple[int, int]]) -> bool:
    if value is None:
        return False
    try:
        tsc = int(value)
    except (TypeError, ValueError):
        return False
    return any(start <= tsc < end for start, end in windows)


def extract_lc_summary(snapshot: Path, app: str) -> dict[str, Any]:
    if app == "memcached":
        data = load_json(snapshot / "memcached" / "summary.json")
        return {
            "lc_success": data.get("total_ops", ""),
            "lc_throughput": data.get("throughput_ops_s", ""),
            "lc_p50_ns": data.get("p50_ns", ""),
            "lc_p99_ns": data.get("p99_ns", ""),
            "lc_p999_ns": data.get("p999_ns", ""),
            "lc_errors": data.get("errors", ""),
            "lc_latency_source": "memcached/summary.json" if data else "",
            "lc_latency_valid": data.get("latency_valid", ""),
        }
    if app == "webserver":
        data = load_json(snapshot / "webserver" / "summary.json")
        return {
            "lc_success": data.get("measured_requests", ""),
            "lc_throughput": data.get("measured_requests_per_sec", ""),
            "lc_p50_ns": data.get("p50_ns", ""),
            "lc_p99_ns": data.get("p99_ns", ""),
            "lc_p999_ns": data.get("p999_ns", ""),
            "lc_errors": data.get("errors", ""),
            "lc_latency_source": "webserver/summary.json" if data else "",
        }
    if app == "tpch":
        data = load_json(snapshot / "tpch-lc" / "summary.json")
        return {
            "lc_success": data.get("successful_queries", ""),
            "lc_throughput": data.get("throughput_qps", ""),
            "lc_p50_ns": data.get("p50_ns", ""),
            "lc_p99_ns": data.get("p99_ns", ""),
            "lc_p999_ns": data.get("p999_ns", ""),
            "lc_errors": data.get("errors", ""),
            "lc_latency_source": "tpch-lc/summary.json" if data else "",
        }
    return {}


def flatten_core_summary(
    core_summary: dict[int, dict[str, float]],
    vm_map: dict[int, dict[str, str]],
) -> dict[str, Any]:
    out: dict[str, Any] = {}
    for vm_id, stats in core_summary.items():
        meta = vm_map.get(vm_id, {})
        if meta.get("role") != "latency_critical":
            continue
        out["lc_vm"] = meta.get("scenario_id", str(vm_id))
        out["lc_workload"] = meta.get("workload", "")
        out["lc_core_samples"] = stats["samples"]
        out["lc_avg_active_cores"] = round(stats["avg"], 4)
        out["lc_min_active_cores"] = stats["min"]
        out["lc_max_active_cores"] = stats["max"]
        break
    return out


def write_csv(path: Path, rows: list[dict[str, Any]], fields: list[str]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", newline="") as f:
        writer = csv.DictWriter(f, fieldnames=fields, extrasaction="ignore")
        writer.writeheader()
        for row in rows:
            writer.writerow({field: row.get(field, "") for field in fields})


def summary_fields() -> list[str]:
    return [
        "app",
        "setting",
        "setting_label",
        "lc_guaranteed_cores",
        "lc_max_cores",
        "lc_spinning_vcpus",
        "rate_rps",
        "exit_code",
        "snapshot",
        "lc_success",
        "lc_throughput",
        "lc_p50_ns",
        "lc_p99_ns",
        "lc_p999_ns",
        "lc_errors",
        "lc_latency_source",
        "lc_latency_valid",
        "lc_vm",
        "lc_workload",
        "lc_core_samples",
        "lc_avg_active_cores",
        "lc_min_active_cores",
        "lc_max_active_cores",
        "result_dir",
    ]


def core_fields() -> list[str]:
    return [
        "app",
        "setting",
        "rate_rps",
        "snapshot",
        "daemon_vm_id",
        "scenario_id",
        "role",
        "workload",
        "rdtsc_at_emit",
        "active_core_count",
        "active_core_ids",
    ]


if __name__ == "__main__":
    main()
