#!/usr/bin/env python3
"""Extract policy-sensitivity metrics from HyperFlux snapshots."""

from __future__ import annotations

import argparse
import csv
import json
import math
import re
import statistics
from collections import defaultdict
from pathlib import Path
from typing import Any


BASE_DEFAULTS = {
    "min-hold": 100,
    "policy-interval": 10,
    "cooldown": 500,
}

RUN_FIELDS = [
    "workload",
    "axis",
    "value",
    "unit",
    "repetition",
    "poll_us",
    "min_hold_us",
    "cooldown_ms",
    "rate_rps",
    "exit_code",
    "result_dir",
    "snapshot",
    "phase_summary_present",
    "lc_completed",
    "lc_throughput",
    "lc_p50_ns",
    "lc_p99_ns",
    "lc_p999_ns",
    "lc_errors",
    "lc_avg_active_cores",
    "lc_max_active_cores",
    "be_records",
    "be_throughput",
    "be_avg_active_cores",
    "be_max_active_cores",
    "harvest_real",
    "harvest_stranded",
    "policy_plan_calls",
    "policy_lc_congested_ticks",
    "policy_lc_pool_grants",
    "policy_lc_harvest_grants",
    "policy_multi_harvest_grants",
    "policy_min_hold_blocks",
    "policy_pair_cooldown_blocks",
    "policy_lc_pair_cooldown_blocks",
    "policy_donor_burst_floor_blocks",
    "packet_classification",
    "colocation_verdict",
]

MEDIAN_FIELDS = [
    "workload",
    "axis",
    "value",
    "unit",
    "is_default",
    "repetitions",
    "ok_repetitions",
    "poll_us",
    "min_hold_us",
    "cooldown_ms",
    "rate_rps",
    "lc_completed_median",
    "lc_throughput_median",
    "lc_p50_ns_median",
    "lc_p99_ns_median",
    "lc_p999_ns_median",
    "lc_errors_median",
    "lc_avg_active_cores_median",
    "lc_max_active_cores_median",
    "be_records_median",
    "be_throughput_median",
    "be_avg_active_cores_median",
    "be_max_active_cores_median",
    "harvest_real_median",
    "harvest_stranded_median",
    "policy_plan_calls_median",
    "policy_lc_congested_ticks_median",
    "policy_lc_pool_grants_median",
    "policy_lc_harvest_grants_median",
    "policy_multi_harvest_grants_median",
    "policy_min_hold_blocks_median",
    "policy_pair_cooldown_blocks_median",
    "policy_lc_pair_cooldown_blocks_median",
    "policy_donor_burst_floor_blocks_median",
    "lc_p99_vs_default",
    "lc_throughput_vs_default",
]


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser()
    parser.add_argument("--root", required=True, type=Path)
    return parser.parse_args()


def load_json(path: Path) -> dict[str, Any]:
    try:
        return json.loads(path.read_text())
    except (FileNotFoundError, json.JSONDecodeError):
        return {}


def find_snapshot(result_dir: Path) -> Path | None:
    summary = load_json(result_dir / f"hyperflux-{result_dir_workload(result_dir)}-tpch" / "summary.json")
    snapshots = [
        Path(item.get("snapshot", ""))
        for item in summary.get("snapshots", [])
        if item.get("snapshot")
    ]
    snapshots = [path for path in snapshots if path.exists()]
    if snapshots:
        return snapshots[-1]

    manifests = [
        p
        for p in result_dir.rglob("manifest.json")
        if (p.parent / "raw").is_dir() or (p.parent / "derived").is_dir()
    ]
    if not manifests:
        return None
    manifests.sort(key=lambda p: p.stat().st_mtime)
    return manifests[-1].parent


def result_dir_workload(result_dir: Path) -> str:
    parts = result_dir.parts
    for part in ("memcached", "webserver"):
        if part in parts:
            return part
    return "*"


def vm_map_from_manifest(manifest: dict[str, Any]) -> dict[int, dict[str, str]]:
    out: dict[int, dict[str, str]] = {}
    config_vms = {
        str(vm.get("id")): vm
        for vm in manifest.get("experiment_config", {}).get("vms", [])
        if vm.get("id") is not None
    }
    for item in manifest.get("vm_ids", []):
        daemon_id = item.get("daemon_vm_id")
        if daemon_id is None:
            continue
        scenario_id = str(item.get("scenario_id", daemon_id))
        config = config_vms.get(scenario_id, {})
        out[int(daemon_id)] = {
            "scenario_id": scenario_id,
            "role": str(config.get("role", "")),
            "workload": str(config.get("workload", item.get("workload_kind", ""))),
        }
    return out


def lc_summary(snapshot: Path, workload: str) -> dict[str, Any]:
    path = snapshot / workload / "summary.json"
    data = load_json(path)
    if workload == "memcached":
        return {
            "lc_completed": data.get("total_ops", ""),
            "lc_throughput": data.get("throughput_ops_s", ""),
            "lc_p50_ns": data.get("p50_ns", ""),
            "lc_p99_ns": data.get("p99_ns", ""),
            "lc_p999_ns": data.get("p999_ns", ""),
            "lc_errors": data.get("errors", ""),
        }
    if workload == "webserver":
        return {
            "lc_completed": data.get("measured_requests", ""),
            "lc_throughput": data.get("measured_requests_per_sec", ""),
            "lc_p50_ns": data.get("p50_ns", ""),
            "lc_p99_ns": data.get("p99_ns", ""),
            "lc_p999_ns": data.get("p999_ns", ""),
            "lc_errors": data.get("errors", ""),
        }
    return {}


def phase_metrics(snapshot: Path, vm_map: dict[int, dict[str, str]]) -> dict[str, Any]:
    path = snapshot / "derived" / "phase-summary.json"
    data = load_json(path)
    out: dict[str, Any] = {
        "phase_summary_present": 1 if path.exists() and data else 0,
        "harvest_real": 0,
        "harvest_stranded": 0,
        "policy_plan_calls": 0,
        "policy_lc_congested_ticks": 0,
        "policy_lc_pool_grants": 0,
        "policy_lc_harvest_grants": 0,
        "policy_multi_harvest_grants": 0,
        "policy_min_hold_blocks": 0,
        "policy_pair_cooldown_blocks": 0,
        "policy_lc_pair_cooldown_blocks": 0,
        "policy_donor_burst_floor_blocks": 0,
    }
    if not out["phase_summary_present"]:
        for key in list(out):
            if key != "phase_summary_present":
                out[key] = ""
        out.update(
            {
                "lc_avg_active_cores": "",
                "lc_max_active_cores": "",
                "be_avg_active_cores": "",
                "be_max_active_cores": "",
                "be_records": "",
                "be_throughput": "",
            }
        )
        return out

    lc_core_values: list[float] = []
    lc_core_max_values: list[float] = []
    be_core_values: list[float] = []
    be_core_max_values: list[float] = []
    be_samples = 0
    be_duration_ns = 0

    for phase in data.get("phases", []):
        if not phase.get("measured"):
            continue
        harvests = phase.get("harvests", {})
        out["harvest_real"] += int(harvests.get("real", 0) or 0)
        out["harvest_stranded"] += int(harvests.get("stranded", 0) or 0)

        policy = phase.get("policy", {})
        out["policy_plan_calls"] += int(policy.get("plan_calls", 0) or 0)
        out["policy_lc_congested_ticks"] += int(policy.get("lc_congested_ticks", 0) or 0)
        out["policy_lc_pool_grants"] += int(policy.get("lc_pool_grants", 0) or 0)
        out["policy_lc_harvest_grants"] += int(policy.get("lc_harvest_grants", 0) or 0)
        out["policy_multi_harvest_grants"] += int(policy.get("multi_harvest_grants", 0) or 0)
        out["policy_min_hold_blocks"] += int(policy.get("min_hold_blocks", 0) or 0)
        out["policy_pair_cooldown_blocks"] += int(policy.get("pair_cooldown_blocks", 0) or 0)
        out["policy_lc_pair_cooldown_blocks"] += int(policy.get("lc_pair_cooldown_blocks", 0) or 0)
        out["policy_donor_burst_floor_blocks"] += int(policy.get("donor_burst_floor_blocks", 0) or 0)

        be = phase.get("be", {})
        be_samples += int(be.get("samples", 0) or 0)
        start = int(phase.get("start_offset_ns", 0) or 0)
        end = int(phase.get("end_offset_ns", 0) or 0)
        be_duration_ns += max(0, end - start)

        allocations = phase.get("allocations", {})
        for raw_vm_id, stats in allocations.items():
            try:
                vm_id = int(raw_vm_id)
            except (TypeError, ValueError):
                continue
            role = vm_map.get(vm_id, {}).get("role", "")
            avg = as_float(stats.get("avg_active_cores"))
            max_active = as_float(stats.get("max_active_cores"))
            if role == "latency_critical":
                if avg is not None:
                    lc_core_values.append(avg)
                if max_active is not None:
                    lc_core_max_values.append(max_active)
            elif role == "best_effort":
                if avg is not None:
                    be_core_values.append(avg)
                if max_active is not None:
                    be_core_max_values.append(max_active)

    out["lc_avg_active_cores"] = mean(lc_core_values)
    out["lc_max_active_cores"] = max(lc_core_max_values) if lc_core_max_values else ""
    out["be_avg_active_cores"] = mean(be_core_values)
    out["be_max_active_cores"] = max(be_core_max_values) if be_core_max_values else ""
    out["be_records"] = be_samples
    out["be_throughput"] = (be_samples / (be_duration_ns / 1_000_000_000.0)) if be_duration_ns > 0 else ""
    return out


def packet_and_colocation(snapshot: Path) -> dict[str, Any]:
    packet = load_json(snapshot / "derived" / "packet-net-workload-verdict.json")
    colocation = load_json(snapshot / "derived" / "colocation_result.json")
    return {
        "packet_classification": packet.get("classification", ""),
        "colocation_verdict": colocation.get("colocation_verdict", colocation.get("verdict", "")),
    }


def as_float(value: Any) -> float | None:
    if value in ("", None):
        return None
    try:
        number = float(value)
    except (TypeError, ValueError):
        return None
    if math.isnan(number):
        return None
    return number


def mean(values: list[float]) -> float | str:
    return sum(values) / len(values) if values else ""


def read_manifest(root: Path) -> list[dict[str, str]]:
    path = root / "run-manifest.csv"
    if not path.exists():
        return discover_manifest(root)
    with path.open(newline="") as f:
        rows = list(csv.DictReader(f))
    return rows or discover_manifest(root)


def discover_manifest(root: Path) -> list[dict[str, str]]:
    run_env = read_run_env(root / "run.env")
    rates = {
        "memcached": run_env.get("memcached_rate_rps", "60000"),
        "webserver": run_env.get("webserver_rate_rps", "50000"),
    }
    rows: list[dict[str, str]] = []
    for rep_dir in sorted((root / "raw").glob("*/*/*/rep-*")):
        if not rep_dir.is_dir():
            continue
        try:
            workload = rep_dir.parents[2].name
            axis = rep_dir.parents[1].name
            value_label = rep_dir.parent.name
        except IndexError:
            continue
        match = re.fullmatch(r"([0-9]+)(us|ms)", value_label)
        rep_match = re.fullmatch(r"rep-([0-9]+)", rep_dir.name)
        if workload not in {"memcached", "webserver"} or axis not in BASE_DEFAULTS:
            continue
        if match is None or rep_match is None:
            continue
        value, unit = match.groups()
        poll_us = str(BASE_DEFAULTS["policy-interval"])
        min_hold_us = str(BASE_DEFAULTS["min-hold"])
        cooldown_ms = str(BASE_DEFAULTS["cooldown"])
        if axis == "policy-interval":
            poll_us = value
        elif axis == "min-hold":
            min_hold_us = value
        elif axis == "cooldown":
            cooldown_ms = value
        exit_code = "0" if find_snapshot(rep_dir) else "1"
        rows.append(
            {
                "workload": workload,
                "axis": axis,
                "value": value,
                "unit": unit,
                "repetition": str(int(rep_match.group(1))),
                "poll_us": poll_us,
                "min_hold_us": min_hold_us,
                "cooldown_ms": cooldown_ms,
                "rate_rps": rates.get(workload, ""),
                "exit_code": exit_code,
                "result_dir": str(rep_dir),
            }
        )
    return rows


def read_run_env(path: Path) -> dict[str, str]:
    env: dict[str, str] = {}
    try:
        lines = path.read_text().splitlines()
    except FileNotFoundError:
        return env
    for line in lines:
        if not line or line.startswith("#") or "=" not in line:
            continue
        key, value = line.split("=", 1)
        env[key] = value
    return env


def run_rows(root: Path) -> list[dict[str, Any]]:
    rows: list[dict[str, Any]] = []
    for manifest_row in read_manifest(root):
        row: dict[str, Any] = dict(manifest_row)
        result_dir = Path(row["result_dir"])
        snapshot = find_snapshot(result_dir)
        row["snapshot"] = str(snapshot) if snapshot else ""
        if snapshot is not None:
            manifest = load_json(snapshot / "manifest.json")
            vm_map = vm_map_from_manifest(manifest)
            row.update(lc_summary(snapshot, row["workload"]))
            row.update(phase_metrics(snapshot, vm_map))
            row.update(packet_and_colocation(snapshot))
        rows.append(row)
    return rows


def median_rows(rows: list[dict[str, Any]]) -> list[dict[str, Any]]:
    groups: dict[tuple[str, str, str], list[dict[str, Any]]] = defaultdict(list)
    for row in rows:
        groups[(str(row["workload"]), str(row["axis"]), str(row["value"]))].append(row)

    medians: list[dict[str, Any]] = []
    for (workload, axis, value), group in sorted(
        groups.items(), key=lambda item: (item[0][0], axis_order(item[0][1]), int(item[0][2]))
    ):
        ok_group = [
            row
            for row in group
            if str(row.get("exit_code", "")) == "0"
            and row.get("snapshot")
            and str(row.get("phase_summary_present", "")) == "1"
        ]
        source = ok_group or group
        out: dict[str, Any] = {
            "workload": workload,
            "axis": axis,
            "value": value,
            "unit": source[0].get("unit", ""),
            "is_default": "1" if int(value) == BASE_DEFAULTS.get(axis) else "0",
            "repetitions": len(group),
            "ok_repetitions": len(ok_group),
            "poll_us": source[0].get("poll_us", ""),
            "min_hold_us": source[0].get("min_hold_us", ""),
            "cooldown_ms": source[0].get("cooldown_ms", ""),
            "rate_rps": source[0].get("rate_rps", ""),
        }
        for field in RUN_FIELDS:
            if field in out or field in {
                "workload",
                "axis",
                "value",
                "unit",
                "repetition",
                "poll_us",
                "min_hold_us",
                "cooldown_ms",
                "rate_rps",
                "exit_code",
                "result_dir",
                "snapshot",
                "phase_summary_present",
                "packet_classification",
                "colocation_verdict",
            }:
                continue
            values = [number for row in ok_group for number in [as_float(row.get(field))] if number is not None]
            out[f"{field}_median"] = statistics.median(values) if values else ""
        medians.append(out)

    defaults: dict[tuple[str, str], dict[str, Any]] = {}
    for row in medians:
        if row["is_default"] == "1":
            defaults[(row["workload"], row["axis"])] = row
    for row in medians:
        default = defaults.get((row["workload"], row["axis"]))
        row["lc_p99_vs_default"] = ratio(row.get("lc_p99_ns_median"), default.get("lc_p99_ns_median") if default else None)
        row["lc_throughput_vs_default"] = ratio(
            row.get("lc_throughput_median"),
            default.get("lc_throughput_median") if default else None,
        )
    return medians


def axis_order(axis: str) -> int:
    return {"min-hold": 0, "policy-interval": 1, "cooldown": 2}.get(axis, 99)


def ratio(value: Any, baseline: Any) -> float | str:
    v = as_float(value)
    b = as_float(baseline)
    if v is None or b is None or b == 0:
        return ""
    return v / b


def write_csv(path: Path, rows: list[dict[str, Any]], fields: list[str]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", newline="") as f:
        writer = csv.DictWriter(f, fieldnames=fields, extrasaction="ignore")
        writer.writeheader()
        for row in rows:
            writer.writerow({field: row.get(field, "") for field in fields})


def write_summary(path: Path, medians: list[dict[str, Any]]) -> None:
    lines = ["# Policy Sensitivity Summary", ""]
    if not medians:
        lines.append("No completed rows were available.")
        path.write_text("\n".join(lines) + "\n")
        return

    for workload in sorted({row["workload"] for row in medians}):
        lines.extend([f"## {workload}", ""])
        for axis in ("min-hold", "policy-interval", "cooldown"):
            rows = [row for row in medians if row["workload"] == workload and row["axis"] == axis]
            if not rows:
                continue
            default = next((row for row in rows if row["is_default"] == "1"), None)
            worst = max(
                (row for row in rows if as_float(row.get("lc_p99_vs_default")) is not None),
                key=lambda row: as_float(row["lc_p99_vs_default"]) or 0.0,
                default=None,
            )
            lines.append(f"- `{axis}`: {len(rows)} points")
            if default:
                p99 = as_float(default.get("lc_p99_ns_median"))
                throughput = as_float(default.get("lc_throughput_median"))
                lines.append(
                    f"  - default p99={format_us(p99)} us, throughput={format_number(throughput)} req/s"
                )
            if worst and worst is not default:
                lines.append(
                    f"  - worst p99 drift: value={worst['value']}{worst['unit']} "
                    f"ratio={format_number(as_float(worst.get('lc_p99_vs_default')))}x"
                )
        lines.append("")
    path.write_text("\n".join(lines).rstrip() + "\n")


def format_us(value_ns: float | None) -> str:
    if value_ns is None:
        return "n/a"
    return f"{value_ns / 1000.0:.1f}"


def format_number(value: float | None) -> str:
    if value is None:
        return "n/a"
    return f"{value:.3g}"


def main() -> None:
    args = parse_args()
    rows = run_rows(args.root)
    medians = median_rows(rows)
    write_csv(args.root / "metrics.csv", rows, RUN_FIELDS)
    write_csv(args.root / "metrics-median.csv", medians, MEDIAN_FIELDS)
    write_summary(args.root / "summary.md", medians)
    print(f"wrote {len(rows)} run rows and {len(medians)} median rows under {args.root}")


if __name__ == "__main__":
    main()
