#!/usr/bin/env python3
"""Extract transition/oscillation policy sensitivity metrics."""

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

from accounting import NUMERIC_FIELDS as ACCOUNTING_FIELDS, extract as driver_accounting


BASE_DEFAULTS = {
    "min-hold": 100,
    "policy-interval": 10,
    "cooldown": 500,
}

RUN_PREFIX_FIELDS = [
    "workload",
    "axis",
    "value",
    "unit",
    "repetition",
    "poll_us",
    "min_hold_us",
    "cooldown_ms",
    "low_rate_rps",
    "high_rate_rps",
    "phase_s",
    "cycles",
    "exit_code",
    "result_dir",
    "scenario", "admission_profile", "analysis_exclusion", "trial_id", "attempt", "status", "effective_verified", "cleanup_ok",
    "snapshot",
    "phase_summary_present",
]

ALLOCATION_FIELDS = [f"{window}_{role}_active_{metric}" for window in ["first", "second"]
                     for role in ["lc", "be"] for metric in ["samples", "stddev", "min", "max", "count_changes"]]

TRANSITION_FIELDS = RUN_PREFIX_FIELDS + ALLOCATION_FIELDS + [
    "phase",
    "transition",
    "target_rps",
    "phase_start_s",
    "first_window_s",
    "second_window_s",
    "first_successful_submission_cohorts_per_s", "second_successful_submission_cohorts_per_s",
    "first_completed_per_s", "second_completed_per_s", "first_offered_requests", "second_offered_requests",
    "first_samples",
    "second_samples",
    "first_goodput_pct",
    "second_goodput_pct",
    "first_p99_us",
    "second_p99_us",
    "first_p999_us",
    "second_p999_us",
    "first_errors",
    "second_errors",
    "first_lc_active_avg",
    "second_lc_active_avg",
    "first_be_active_avg",
    "second_be_active_avg",
    "first_harvest_us",
    "first_observed_capacity_increase_us",
    "harvests",
    "cores_transferred",
    "lp_queries_per_s", "actuation_p99_us",
    "policy_plan_calls",
    "policy_lc_congested_ticks",
    "policy_lc_harvest_grants",
    "policy_multi_harvest_grants",
    "policy_min_hold_blocks",
    "policy_pair_cooldown_blocks",
    "policy_lc_pair_cooldown_blocks",
]

POOLED_FIELDS = [f'{direction}_pooled_{window}_{metric}' for direction in ['up', 'down']
                 for window in ['first', 'second'] for metric in ['samples', 'p99_us']]

METRIC_NUMERIC_FIELDS = POOLED_FIELDS + [
    "lp_queries_per_s", "actuation_p99_us", "hp_success_samples",
    "up_transitions",
    "down_transitions",
    "up_first_p99_us",
    "up_second_p99_us",
    "up_first_p999_us",
    "up_second_p999_us",
    "up_first_goodput_pct",
    "up_second_goodput_pct",
    "up_first_lc_active_avg",
    "up_second_lc_active_avg",
    "up_first_be_active_avg",
    "up_second_be_active_avg",
    "up_first_harvest_us",
    "down_first_p99_us",
    "down_second_p99_us",
    "down_first_goodput_pct",
    "down_second_goodput_pct",
    "down_first_lc_active_avg",
    "down_second_lc_active_avg",
    "down_first_be_active_avg",
    "down_second_be_active_avg",
    "down_first_harvest_us",
    "all_first_errors",
    "all_second_errors",
    "harvests_per_s",
    "cores_transferred_per_s",
    "policy_plan_calls",
    "policy_lc_congested_ticks",
    "policy_lc_harvest_grants",
    "policy_multi_harvest_grants",
    "policy_min_hold_blocks",
    "policy_pair_cooldown_blocks",
    "policy_lc_pair_cooldown_blocks",
]

ALLOCATION_RUN_FIELDS = [f"{direction}_{window}_{role}_active_stddev" for direction in ["up", "down"]
                         for window in ["first", "second"] for role in ["lc", "be"]]
METRIC_NUMERIC_FIELDS += ACCOUNTING_FIELDS + ALLOCATION_RUN_FIELDS
METRIC_FIELDS = RUN_PREFIX_FIELDS + METRIC_NUMERIC_FIELDS

IQR_NUMERIC_FIELDS = POOLED_FIELDS + ALLOCATION_RUN_FIELDS + [
    "lp_queries_per_s", "actuation_p99_us", "cores_transferred_per_s",
    "up_first_p99_us",
    "up_first_harvest_us",
    "harvests_per_s",
]

MEDIAN_FIELDS = [
    "admission_profile",
    "workload",
    "axis",
    "value",
    "unit",
    "is_default",
    "repetitions",
    "ok_repetitions", "excluded_attempts", "failed_attempts", "failure_rate", "independent_trials",
    "poll_us",
    "min_hold_us",
    "cooldown_ms",
    "low_rate_rps",
    "high_rate_rps",
    "phase_s",
    "cycles",
] + [f"{field}_median" for field in METRIC_NUMERIC_FIELDS] + [
    f"{field}_{suffix}"
    for field in IQR_NUMERIC_FIELDS
    for suffix in ("p25", "p75")
] + [
    "up_pooled_first_p99_vs_default",
    "up_pooled_first_p99_vs_default_p25",
    "up_pooled_first_p99_vs_default_p75",
    "up_first_p99_vs_default",
    "up_first_p99_vs_default_p25",
    "up_first_p99_vs_default_p75",
    "up_first_harvest_vs_default",
    "up_first_harvest_vs_default_p25",
    "up_first_harvest_vs_default_p75",
    "harvests_per_s_vs_default",
    "harvests_per_s_vs_default_p25",
    "harvests_per_s_vs_default_p75",
]


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--root", required=True, type=Path)
    parser.add_argument("--bucket-ms", type=int, default=100)
    return parser.parse_args()


def load_json(path: Path) -> dict[str, Any]:
    try:
        return json.loads(path.read_text())
    except (FileNotFoundError, json.JSONDecodeError):
        return {}


def read_jsonl(path: Path) -> list[dict[str, Any]]:
    rows: list[dict[str, Any]] = []
    try:
        with path.open() as f:
            for line in f:
                line = line.strip()
                if not line:
                    continue
                try:
                    rows.append(json.loads(line))
                except json.JSONDecodeError:
                    continue
    except FileNotFoundError:
        pass
    return rows


def result_dir_workload(result_dir: Path) -> str:
    for part in ("memcached", "webserver"):
        if part in result_dir.parts:
            return part
    return "*"


def find_snapshot(result_dir: Path) -> Path | None:
    workload = result_dir_workload(result_dir)
    summary = load_json(result_dir / f"hyperflux-{workload}-tpch" / "summary.json")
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
        if (p.parent / "raw" / "phase_windows.json").exists()
    ]
    if not manifests:
        return None
    manifests.sort(key=lambda p: p.stat().st_mtime)
    return manifests[-1].parent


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


def phase_windows(snapshot: Path) -> tuple[list[dict[str, Any]], float, int]:
    data = load_json(snapshot / "raw" / "phase_windows.json")
    phases = data.get("phases", [])
    zero = int(data.get("phase_zero_tsc", phases[0].get("start_tsc", 0) if phases else 0) or 0)
    freq_cycles_per_ns = 0.0
    for phase in phases:
        start_tsc = int(phase.get("start_tsc", 0) or 0)
        end_tsc = int(phase.get("end_tsc", 0) or 0)
        start_ns = int(phase.get("start_offset_ns", 0) or 0)
        end_ns = int(phase.get("end_offset_ns", 0) or 0)
        if end_tsc > start_tsc and end_ns > start_ns:
            freq_cycles_per_ns = (end_tsc - start_tsc) / (end_ns - start_ns)
            break
    return phases, freq_cycles_per_ns, zero


def phase_summary_by_name(snapshot: Path) -> dict[str, dict[str, Any]]:
    data = load_json(snapshot / "derived" / "phase-summary.json")
    return {
        str(phase.get("name")): phase
        for phase in data.get("phases", [])
        if phase.get("name") is not None
    }


def as_float(value: Any) -> float | None:
    if value in ("", None):
        return None
    try:
        out = float(value)
    except (TypeError, ValueError):
        return None
    return out if math.isfinite(out) else None


def median(values: list[Any]) -> float | str:
    nums = [n for value in values for n in [as_float(value)] if n is not None]
    return statistics.median(nums) if nums else ""


def percentile(values: list[Any], pct: float) -> float | str:
    nums = sorted(n for value in values for n in [as_float(value)] if n is not None)
    if not nums:
        return ""
    if len(nums) == 1:
        return nums[0]
    rank = (len(nums) - 1) * pct
    lower = int(math.floor(rank))
    upper = int(math.ceil(rank))
    if lower == upper:
        return nums[lower]
    weight = rank - lower
    return nums[lower] * (1.0 - weight) + nums[upper] * weight


def sum_numbers(values: list[Any]) -> float:
    return sum(n for value in values for n in [as_float(value)] if n is not None)


def fmt(value: Any) -> str:
    number = as_float(value)
    if number is None:
        return ""
    if abs(number - round(number)) < 1e-9:
        return str(int(round(number)))
    return f"{number:.6f}".rstrip("0").rstrip(".")


def fmt_cell(value: Any) -> str:
    if isinstance(value, (int, float)):
        return fmt(value)
    return "" if value is None else str(value)


def load_memcached_samples(snapshot: Path) -> list[dict[str, Any]]:
    path = snapshot / "memcached" / "raw" / "latency.csv"
    rows: list[dict[str, Any]] = []
    try:
        with path.open(newline="") as f:
            for row in csv.DictReader(f):
                try:
                    submit_s = float(row["submit_ns"]) / 1_000_000_000.0
                    rtt_us = float(row["rtt_ns"]) / 1000.0
                except (KeyError, TypeError, ValueError):
                    continue
                status = str(row.get("status", ""))
                complete_ns = as_float(row.get("complete_ns"))
                rows.append({"t_s": submit_s, "complete_s": complete_ns / 1e9 if complete_ns is not None else None,
                             "latency_us": rtt_us, "ok": status == "success"})
    except FileNotFoundError:
        pass
    return rows


def load_webserver_samples(snapshot: Path) -> list[dict[str, Any]]:
    rows: list[dict[str, Any]] = []
    for path in sorted((snapshot / "raw").glob("webserver-intervals-*.jsonl")):
        for rec in read_jsonl(path):
            start_s = float(rec.get("start_offset_ns", 0) or 0) / 1_000_000_000.0
            end_s = float(rec.get("end_offset_ns", 0) or 0) / 1_000_000_000.0
            rows.append(
                {
                    "t_s": (start_s + end_s) / 2.0,
                    "start_s": start_s,
                    "end_s": end_s,
                    "latency_us": float(rec.get("p99_ns", 0) or 0) / 1000.0,
                    "p999_us": float(rec.get("p999_ns", 0) or 0) / 1000.0,
                    "requests": int(rec.get("requests", 0) or 0),
                    "errors": int(rec.get("socket_errors", 0) or 0),
                    "ok": int(rec.get("socket_errors", 0) or 0) == 0,
                }
            )
    return rows


def sample_window(
    workload: str,
    samples: list[dict[str, Any]],
    start_s: float,
    end_s: float,
    target_rps: float,
) -> dict[str, Any]:
    duration_s = max(0.0, end_s - start_s)
    if workload == "memcached":
        selected = [s for s in samples if start_s <= float(s["t_s"]) < end_s]
        ok = [s for s in selected if s["ok"]]
        latencies = [float(s["latency_us"]) for s in ok]
        errors = len(selected) - len(ok)
        count = len(ok)
        completion_coverage = bool(samples) and all(as_float(s.get("complete_s")) is not None for s in samples)
        completed = sum(s["ok"] and start_s <= float(s["complete_s"]) < end_s for s in samples) if completion_coverage else None
        return {
            "completed_per_s": completed/duration_s if completed is not None and duration_s > 0 else "",
            "samples": count,
            "goodput_pct": goodput_pct(count, target_rps, duration_s),
            "p99_us": percentile(latencies, 0.99),
            "p999_us": percentile(latencies, 0.999),
            "errors": errors,
        }

    # Webserver telemetry is already interval-aggregated by wrk2. Phase and
    # interval boundaries can differ by a few tens of microseconds, so classify
    # intervals by midpoint instead of requiring exact boundary containment.
    selected = [s for s in samples if start_s - 1e-6 <= float(s["t_s"]) < end_s + 1e-6]
    requests = sum(int(s.get("requests", 0) or 0) for s in selected)
    errors = sum(int(s.get("errors", 0) or 0) for s in selected)
    p99s = [float(s.get("latency_us", 0) or 0) for s in selected if s.get("latency_us")]
    p999s = [float(s.get("p999_us", 0) or 0) for s in selected if s.get("p999_us")]
    return {
        "completed_per_s": requests/duration_s if selected and duration_s > 0 else "",
        "samples": requests,
        "goodput_pct": goodput_pct(requests, target_rps, duration_s),
        "p99_us": max(p99s) if p99s else "",
        "p999_us": max(p999s) if p999s else "",
        "errors": errors,
    }


def goodput_pct(samples: int, target_rps: float, duration_s: float) -> float | str:
    expected = target_rps * duration_s
    if expected <= 0:
        return ""
    return 100.0 * samples / expected


def allocation_samples(
    snapshot: Path,
    vm_map: dict[int, dict[str, str]],
    freq_cycles_per_ns: float,
    zero_tsc: int,
) -> list[dict[str, Any]]:
    if freq_cycles_per_ns <= 0:
        return []
    rows: list[dict[str, Any]] = []
    for rec in read_jsonl(snapshot / "raw" / "fluxion-run0-kflux-a.jsonl"):
        if rec.get("kind") != "allocation_snapshot":
            continue
        vm_id = int(rec.get("vm_id", -1))
        role = vm_map.get(vm_id, {}).get("role", "")
        if role not in {"latency_critical", "best_effort"}:
            continue
        t_s = (int(rec.get("rdtsc_at_emit", 0) or 0) - zero_tsc) / (freq_cycles_per_ns * 1_000_000_000.0)
        rows.append(
            {
                "t_s": t_s,
                "role": role,
                "active": float(rec.get("active_core_count", 0) or 0),
            }
        )
    return rows


def observed_capacity_increase(allocs, role, start_s, end_s):
    before = [a for a in allocs if a['role'] == role and a['t_s'] < start_s]
    if not before:
        return ''
    baseline = max(before, key=lambda a:a['t_s'])['active']
    after = [a['t_s'] for a in allocs if a['role'] == role and start_s <= a['t_s'] < end_s and a['active'] > baseline]
    return (min(after)-start_s)*1e6 if after else ''


def avg_active(
    allocs: list[dict[str, Any]],
    role: str,
    start_s: float,
    end_s: float,
) -> float | str:
    values = [
        float(row["active"])
        for row in allocs
        if row["role"] == role and start_s <= float(row["t_s"]) < end_s
    ]
    return sum(values) / len(values) if values else ""


def allocation_stability(allocs, role, start_s, end_s):
    """Describe sampled active-core counts; do not infer intervening transfers."""
    selected = sorted((row for row in allocs if row['role'] == role and start_s <= row['t_s'] < end_s),
                      key=lambda row: row['t_s'])
    values = [float(row['active']) for row in selected]
    return {
        'samples': len(values),
        'stddev': statistics.pstdev(values) if len(values) >= 2 else '',
        'min': min(values) if values else '',
        'max': max(values) if values else '',
        'count_changes': sum(left != right for left, right in zip(values, values[1:])) if len(values) >= 2 else '',
    }


def harvest_events(
    snapshot: Path,
    vm_map: dict[int, dict[str, str]],
    freq_cycles_per_ns: float,
    zero_tsc: int,
) -> list[dict[str, Any]]:
    path = snapshot / "derived" / "harvest-enriched.jsonl"
    if not path.exists():
        path = snapshot / "raw" / "fluxion-run0-kflux-a.jsonl"
    events: list[dict[str, Any]] = []
    if freq_cycles_per_ns <= 0:
        return events
    for rec in read_jsonl(path):
        if rec.get("kind") != "harvest_event":
            continue
        start_tsc = int(rec.get("harvest_start_tsc", 0) or 0)
        if start_tsc <= 0:
            continue
        donor = int(rec.get("donor_vm_id", -1))
        recipient = int(rec.get("recipient_vm_id", -1))
        events.append(
            {
                "t_s": (start_tsc - zero_tsc) / (freq_cycles_per_ns * 1_000_000_000.0),
                "donor_role": vm_map.get(donor, {}).get("role", ""),
                "recipient_role": vm_map.get(recipient, {}).get("role", ""),
                "cores": int(rec.get("cores_transferred", 0) or 0),
                "actuation_us": (int(rec["harvest_end_tsc"])-start_tsc)/(freq_cycles_per_ns*1000)
                    if rec.get("harvest_end_tsc", 0) >= start_tsc and start_tsc > 0 else "",
            }
        )
    return events


def first_harvest_us(
    events: list[dict[str, Any]],
    transition: str,
    start_s: float,
    end_s: float,
) -> float | str:
    recipient_role = "latency_critical" if transition == "up" else "best_effort"
    candidates = [
        event
        for event in events
        if start_s <= float(event["t_s"]) < end_s
        and event["recipient_role"] == recipient_role
        and int(event.get("cores", 0)) > 0
    ]
    if not candidates:
        return ""
    return min(float(event["t_s"]) for event in candidates) * 1_000_000.0 - start_s * 1_000_000.0


def policy_for_phase(summary_by_name: dict[str, dict[str, Any]], phase_name: str) -> dict[str, Any]:
    policy = (summary_by_name.get(phase_name) or {}).get("policy") or {}
    def count(key):
        value = policy.get(key)
        return int(value) if value is not None else ""
    return {
        "policy_plan_calls": count("plan_calls"),
        "policy_lc_congested_ticks": count("lc_congested_ticks"),
        "policy_lc_harvest_grants": count("lc_harvest_grants"),
        "policy_multi_harvest_grants": count("multi_harvest_grants"),
        "policy_min_hold_blocks": count("min_hold_blocks"),
        "policy_pair_cooldown_blocks": count("pair_cooldown_blocks"),
        "policy_lc_pair_cooldown_blocks": count("lc_pair_cooldown_blocks"),
    }


def transition_rows_for_run(row: dict[str, Any]) -> list[dict[str, Any]]:
    if not row.get("snapshot"):
        return []
    snapshot = Path(row["snapshot"])
    if not snapshot.exists():
        return []
    workload = str(row["workload"])
    phases, freq, zero = phase_windows(snapshot)
    if not phases or freq <= 0:
        return []
    manifest = load_json(snapshot / "manifest.json")
    vm_map = vm_map_from_manifest(manifest)
    summary_by_name = phase_summary_by_name(snapshot)
    samples = load_memcached_samples(snapshot) if workload == "memcached" else load_webserver_samples(snapshot)
    if workload == "memcached":
        measured_ranges = [(float(p['start_offset_ns'])/1e9, float(p['end_offset_ns'])/1e9)
                           for p in phases if p.get('measured')]
        # Delayed warmup responses must not enter measured completion counts.
        samples = [s for s in samples if any(begin <= s['t_s'] < end for begin, end in measured_ranges)]
    allocs = allocation_samples(snapshot, vm_map, freq, zero)
    events = harvest_events(snapshot, vm_map, freq, zero)

    out: list[dict[str, Any]] = []
    for phase in phases:
        name = str(phase.get("name", ""))
        if not phase.get("measured"):
            continue
        if name.startswith("high"):
            transition = "up"
        elif name.startswith("low") and name != "low0":
            transition = "down"
        else:
            continue
        start_s = float(phase.get("start_offset_ns", 0) or 0) / 1_000_000_000.0
        end_s = float(phase.get("end_offset_ns", 0) or 0) / 1_000_000_000.0
        mid_s = min(start_s + 1.0, end_s)
        second_end_s = end_s
        target_rps = float(phase.get("lc_rate_qps", 0) or 0)
        first = sample_window(workload, samples, start_s, mid_s, target_rps)
        second = sample_window(workload, samples, mid_s, second_end_s, target_rps)
        phase_events = [event for event in events if start_s <= float(event["t_s"]) < end_s]
        base = {field: row.get(field, "") for field in RUN_PREFIX_FIELDS}
        trans_row: dict[str, Any] = {
            **base,
            "phase": name,
            "transition": transition,
            "target_rps": target_rps,
            "phase_start_s": start_s,
            "first_window_s": max(0.0, mid_s - start_s),
            "second_window_s": max(0.0, second_end_s - mid_s),
            "first_completed_per_s": first["completed_per_s"],
            "second_completed_per_s": second["completed_per_s"],
            "first_successful_submission_cohorts_per_s": first["samples"]/(mid_s-start_s) if workload == "memcached" and mid_s>start_s else "",
            "second_successful_submission_cohorts_per_s": second["samples"]/(end_s-mid_s) if workload == "memcached" and end_s>mid_s else "",
            "first_offered_requests": target_rps*(mid_s-start_s),
            "second_offered_requests": target_rps*(end_s-mid_s),
            "first_samples": first["samples"],
            "second_samples": second["samples"],
            "first_goodput_pct": first["goodput_pct"],
            "second_goodput_pct": second["goodput_pct"],
            "first_p99_us": first["p99_us"],
            "second_p99_us": second["p99_us"],
            "first_p999_us": first["p999_us"],
            "second_p999_us": second["p999_us"],
            "first_errors": first["errors"],
            "second_errors": second["errors"],
            "first_lc_active_avg": avg_active(allocs, "latency_critical", start_s, mid_s),
            "second_lc_active_avg": avg_active(allocs, "latency_critical", mid_s, second_end_s),
            "first_be_active_avg": avg_active(allocs, "best_effort", start_s, mid_s),
            "second_be_active_avg": avg_active(allocs, "best_effort", mid_s, second_end_s),
            "first_harvest_us": first_harvest_us(events, transition, start_s, end_s),
            "first_observed_capacity_increase_us": observed_capacity_increase(allocs,
                "latency_critical" if transition == "up" else "best_effort", start_s, end_s),
            "harvests": len(phase_events),
            "lp_queries_per_s": (summary_by_name.get(name, {}).get("be") or {}).get("throughput_qps", ""),
            "actuation_p99_us": percentile([e["actuation_us"] for e in phase_events], .99),
            "cores_transferred": sum(int(event.get("cores", 0)) for event in phase_events),
        }
        for window, begin, end in [('first', start_s, mid_s), ('second', mid_s, second_end_s)]:
            for role, label in [('latency_critical', 'lc'), ('best_effort', 'be')]:
                for metric, value in allocation_stability(allocs, role, begin, end).items():
                    trans_row[f'{window}_{label}_active_{metric}'] = value
        trans_row.update(policy_for_phase(summary_by_name, name))
        out.append(trans_row)
    return out


def pooled_memcached_windows(snapshot, transitions):
    """One request distribution per run/window/direction; not independent phases."""
    samples = load_memcached_samples(snapshot)
    out = {}
    for direction in ['up', 'down']:
        selected = [t for t in transitions if t['transition'] == direction]
        for window in ['first', 'second']:
            ranges = []
            for phase in selected:
                start = float(phase['phase_start_s'])
                split = start + float(phase['first_window_s'])
                end = split + float(phase['second_window_s'])
                ranges.append((start, split) if window == 'first' else (split, end))
            values = [s['latency_us'] for s in samples if s['ok'] and
                      any(begin <= s['t_s'] < end for begin,end in ranges)]
            out[f'{direction}_pooled_{window}_samples'] = len(values)
            out[f'{direction}_pooled_{window}_p99_us'] = percentile(values, .99)
    return out


def summarize_run(row: dict[str, Any], transitions: list[dict[str, Any]]) -> dict[str, Any]:
    out = {field: row.get(field, "") for field in RUN_PREFIX_FIELDS}
    if row.get("snapshot"):
        out.update(driver_accounting(Path(row["snapshot"]), row["workload"]))
        if row["workload"] == "memcached":
            out.update(pooled_memcached_windows(Path(row["snapshot"]), transitions))
    ups = [item for item in transitions if item["transition"] == "up"]
    downs = [item for item in transitions if item["transition"] == "down"]
    measured_duration = sum_numbers(item.get("first_window_s") for item in transitions) + sum_numbers(
        item.get("second_window_s") for item in transitions
    )
    out.update(
        {
            "up_transitions": len(ups),
            "lp_queries_per_s": median([item.get("lp_queries_per_s") for item in transitions]),
            "actuation_p99_us": median([item.get("actuation_p99_us") for item in transitions]),
            "hp_success_samples": sum_numbers(item.get(k) for item in transitions for k in ["first_samples", "second_samples"]),
            "down_transitions": len(downs),
            "up_first_p99_us": median([item.get("first_p99_us") for item in ups]),
            "up_second_p99_us": median([item.get("second_p99_us") for item in ups]),
            "up_first_p999_us": median([item.get("first_p999_us") for item in ups]),
            "up_second_p999_us": median([item.get("second_p999_us") for item in ups]),
            "up_first_goodput_pct": median([item.get("first_goodput_pct") for item in ups]),
            "up_second_goodput_pct": median([item.get("second_goodput_pct") for item in ups]),
            "up_first_lc_active_avg": median([item.get("first_lc_active_avg") for item in ups]),
            "up_second_lc_active_avg": median([item.get("second_lc_active_avg") for item in ups]),
            "up_first_be_active_avg": median([item.get("first_be_active_avg") for item in ups]),
            "up_second_be_active_avg": median([item.get("second_be_active_avg") for item in ups]),
            "up_first_harvest_us": median([item.get("first_harvest_us") for item in ups]),
            "down_first_p99_us": median([item.get("first_p99_us") for item in downs]),
            "down_second_p99_us": median([item.get("second_p99_us") for item in downs]),
            "down_first_goodput_pct": median([item.get("first_goodput_pct") for item in downs]),
            "down_second_goodput_pct": median([item.get("second_goodput_pct") for item in downs]),
            "down_first_lc_active_avg": median([item.get("first_lc_active_avg") for item in downs]),
            "down_second_lc_active_avg": median([item.get("second_lc_active_avg") for item in downs]),
            "down_first_be_active_avg": median([item.get("first_be_active_avg") for item in downs]),
            "down_second_be_active_avg": median([item.get("second_be_active_avg") for item in downs]),
            "down_first_harvest_us": median([item.get("first_harvest_us") for item in downs]),
            "all_first_errors": sum_numbers(item.get("first_errors") for item in transitions),
            "all_second_errors": sum_numbers(item.get("second_errors") for item in transitions),
            "harvests_per_s": sum_numbers(item.get("harvests") for item in transitions) / measured_duration
            if measured_duration > 0
            else "",
            "cores_transferred_per_s": sum_numbers(item.get("cores_transferred") for item in transitions)
            / measured_duration
            if measured_duration > 0
            else "",
        }
    )
    for direction, items in [('up', ups), ('down', downs)]:
        for window in ['first', 'second']:
            for role in ['lc', 'be']:
                field = f'{window}_{role}_active_stddev'
                out[f'{direction}_{field}'] = median([item.get(field) for item in items])
    for field in [
        "policy_plan_calls",
        "policy_lc_congested_ticks",
        "policy_lc_harvest_grants",
        "policy_multi_harvest_grants",
        "policy_min_hold_blocks",
        "policy_pair_cooldown_blocks",
        "policy_lc_pair_cooldown_blocks",
    ]:
        values = [item.get(field) for item in transitions]
        out[field] = sum_numbers(values) if any(as_float(v) is not None for v in values) else ""
    return out


def read_manifest(root: Path) -> list[dict[str, str]]:
    path = root / "run-manifest.csv"
    if not path.exists():
        return discover_manifest(root)
    with path.open(newline="") as f:
        rows = list(csv.DictReader(f))
    return rows or discover_manifest(root)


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


def discover_manifest(root: Path) -> list[dict[str, str]]:
    run_env = read_run_env(root / "run.env")
    rates = {
        "memcached": (run_env.get("memcached_low_rps", "10000"), run_env.get("memcached_high_rps", "60000")),
        "webserver": (run_env.get("webserver_low_rps", "10000"), run_env.get("webserver_high_rps", "50000")),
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
        low, high = rates.get(workload, ("", ""))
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
                "low_rate_rps": low,
                "high_rate_rps": high,
                "phase_s": run_env.get("phase_s", ""),
                "cycles": run_env.get("cycles", ""),
                "exit_code": "0" if find_snapshot(rep_dir) else "1",
                "result_dir": str(rep_dir),
            }
        )
    return rows


def run_rows(root: Path) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
    metrics: list[dict[str, Any]] = []
    transitions_all: list[dict[str, Any]] = []
    exclusions = load_json(root / "exclusions.json")
    for manifest_row in read_manifest(root):
        row: dict[str, Any] = dict(manifest_row)
        if exclusions.get("all") or exclusions.get(row.get("trial_id", "")):
            row["analysis_exclusion"] = exclusions.get("all") or exclusions[row["trial_id"]]
        result_dir = Path(row["result_dir"])
        snapshot = find_snapshot(result_dir)
        row["snapshot"] = str(snapshot) if snapshot else ""
        phase_summary_path = snapshot / "derived" / "phase-summary.json" if snapshot else None
        row["phase_summary_present"] = 1 if phase_summary_path and phase_summary_path.exists() else 0
        transitions = transition_rows_for_run(row)
        transitions_all.extend(transitions)
        metrics.append(summarize_run(row, transitions))
    return metrics, transitions_all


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
            and as_float(row.get("up_first_p99_us")) is not None
            and (not row.get("status") or row["status"] == "ok")
            and not row.get("analysis_exclusion")
        ]
        # A retry is not a new independent repetition. Keep the first success per trial.
        distinct = {}
        for row in ok_group:
            key = row.get("trial_id") or row.get("result_dir")
            distinct.setdefault(key, row)
        ok_group = list(distinct.values())
        source = ok_group or group
        out: dict[str, Any] = {
            "workload": workload,
            "axis": axis,
            "value": value,
            "unit": source[0].get("unit", ""),
            "is_default": "1" if int(value) == BASE_DEFAULTS.get(axis) else "0",
            "repetitions": len(group),
            "admission_profile": source[0].get("admission_profile", "per-transition"),
            "ok_repetitions": len(ok_group),
            "excluded_attempts": sum(bool(r.get("analysis_exclusion")) for r in group),
            "failed_attempts": sum(str(r.get("exit_code")) != "0" or r.get("status", "ok") not in ("ok", "dry_run") for r in group),
            "failure_rate": sum(str(r.get("exit_code")) != "0" or r.get("status", "ok") not in ("ok", "dry_run") for r in group)/len(group),
            "independent_trials": len({r.get("trial_id") or r.get("result_dir") for r in group}),
            "poll_us": source[0].get("poll_us", ""),
            "min_hold_us": source[0].get("min_hold_us", ""),
            "cooldown_ms": source[0].get("cooldown_ms", ""),
            "low_rate_rps": source[0].get("low_rate_rps", ""),
            "high_rate_rps": source[0].get("high_rate_rps", ""),
            "phase_s": source[0].get("phase_s", ""),
            "cycles": source[0].get("cycles", ""),
        }
        for field in METRIC_NUMERIC_FIELDS:
            out[f"{field}_median"] = median([row.get(field) for row in ok_group])
        for field in IQR_NUMERIC_FIELDS:
            values = [row.get(field) for row in ok_group]
            out[f"{field}_p25"] = percentile(values, 0.25)
            out[f"{field}_p75"] = percentile(values, 0.75)
        medians.append(out)

    defaults: dict[tuple[str, str], dict[str, Any]] = {}
    for row in medians:
        if row["is_default"] == "1":
            defaults[(row["workload"], row["axis"])] = row
    for row in medians:
        default = defaults.get((row["workload"], row["axis"]))
        for label, suffix in [('', 'median'), ('_p25', 'p25'), ('_p75', 'p75')]:
            row['up_pooled_first_p99_vs_default'+label] = ratio(
                row.get('up_pooled_first_p99_us_'+suffix),
                default.get('up_pooled_first_p99_us_median') if default else None)
        row["up_first_p99_vs_default"] = ratio(
            row.get("up_first_p99_us_median"),
            default.get("up_first_p99_us_median") if default else None,
        )
        row["up_first_p99_vs_default_p25"] = ratio(
            row.get("up_first_p99_us_p25"),
            default.get("up_first_p99_us_median") if default else None,
        )
        row["up_first_p99_vs_default_p75"] = ratio(
            row.get("up_first_p99_us_p75"),
            default.get("up_first_p99_us_median") if default else None,
        )
        row["up_first_harvest_vs_default"] = ratio(
            row.get("up_first_harvest_us_median"),
            default.get("up_first_harvest_us_median") if default else None,
        )
        row["up_first_harvest_vs_default_p25"] = ratio(
            row.get("up_first_harvest_us_p25"),
            default.get("up_first_harvest_us_median") if default else None,
        )
        row["up_first_harvest_vs_default_p75"] = ratio(
            row.get("up_first_harvest_us_p75"),
            default.get("up_first_harvest_us_median") if default else None,
        )
        row["harvests_per_s_vs_default"] = ratio(
            row.get("harvests_per_s_median"),
            default.get("harvests_per_s_median") if default else None,
        )
        row["harvests_per_s_vs_default_p25"] = ratio(
            row.get("harvests_per_s_p25"),
            default.get("harvests_per_s_median") if default else None,
        )
        row["harvests_per_s_vs_default_p75"] = ratio(
            row.get("harvests_per_s_p75"),
            default.get("harvests_per_s_median") if default else None,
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
            writer.writerow({field: fmt_cell(row.get(field, "")) for field in fields})


def write_summary(path: Path, medians: list[dict[str, Any]]) -> None:
    lines = ["# Policy sensitivity results", "",
             "| Workload | Axis/value | Attempts | Accepted independent runs | Failures | Excluded | Transition p99, us |",
             "| --- | --- | ---: | ---: | ---: | ---: | ---: |"]
    for row in medians:
        p99 = fmt(row.get("up_first_p99_us_median")) or "unavailable"
        lines.append(f"| {row['workload']} | {row['axis']}={row['value']}{row['unit']} | {row['repetitions']} | {row['ok_repetitions']} | {row['failed_attempts']} | {row['excluded_attempts']} | {p99} |")
    if not medians:
        lines.append("\nNo attempt metrics available.")
    path.write_text("\n".join(lines)+"\n")


def main() -> int:
    args = parse_args()
    metrics, transitions = run_rows(args.root)
    medians = median_rows(metrics)
    write_csv(args.root / "transitions.csv", transitions, TRANSITION_FIELDS)
    write_csv(args.root / "metrics.csv", metrics, METRIC_FIELDS)
    write_csv(args.root / "metrics-median.csv", medians, MEDIAN_FIELDS)
    write_summary(args.root / "summary.md", medians)
    from accounting import write as write_accounting
    write_accounting(args.root, metrics)
    from runtime import write as write_runtime
    write_runtime(args.root, metrics)
    from validate import validate
    validate(args.root, metrics, transitions)
    with (args.root / "summary.md").open("a") as f:
        f.write("\nMetrics are conditional on successful attempts; failures remain in the manifest and aggregate failure columns.\n"
                "Multiple transitions are correlated: the independent unit is one trial, summarized before across-run quartiles.\n"
                "first_harvest_us is scheduled phase boundary to first successful harvest START, not demand-to-execution.\n"
                "actuation_p99_us is the median of phase p99 harvest-start-to-end spans, not useful guest execution.\n"
                "LP throughput is the median measured-phase Q1 completion rate per wall-clock second.\n"
                "Webserver p99 is the maximum interval p99 within each window; histogram merging is unavailable.\n"
                "Allocation averages are sampled, not exact core residency integrals.\n"
                "Policy-pass duration, execution-interval distributions, and guest-demand-to-useful-execution are unavailable in this telemetry.\n"
                "Cooldown may gate non-LC transfers; LC reclaim from BE surplus bypasses it. Flat LC p99 does not establish cooldown robustness.\n")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
