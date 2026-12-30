#!/usr/bin/env python3
"""Derive bucketed and phase-level latency CSVs for eval/bursty."""

from __future__ import annotations

import argparse
import csv
import json
import math
import sys
from pathlib import Path
from typing import Any

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / 'common'))
from client_clock import snapshot_map  # noqa: E402


CASE_LABELS = {
    "hyperflux-colocated": ("HyperFlux Memcached+x264", "hyperflux", "elastic-colocation"),
    "fc-cgroup-colocated": ("Firecracker cgroup Memcached+x264", "firecracker", "cgroup-colocation"),
    "ch-cgroup-vhost-colocated": (
        "CH cgroup vhost Memcached+x264",
        "cloud-hypervisor",
        "cgroup-colocation",
    ),
    "ch-cgroup-tap-colocated": (
        "CH cgroup tap Memcached+x264",
        "cloud-hypervisor",
        "cgroup-colocation",
    ),
    "ch-hotplug-vhost-colocated": (
        "CH hotplug vhost Memcached+x264",
        "cloud-hypervisor",
        "hotplug-colocation",
    ),
    "ch-hotplug-tap-colocated": (
        "CH hotplug tap Memcached+x264",
        "cloud-hypervisor",
        "hotplug-colocation",
    ),
    "hyperflux-elastic": ("HyperFlux elastic", "hyperflux", "elastic"),
    "fc-cgroup": ("Firecracker cgroup", "firecracker", "cgroup"),
    "ch-cgroup-vhost": ("CH cgroup vhost", "cloud-hypervisor", "cgroup"),
    "ch-hotplug-vhost": ("CH hotplug vhost boot8/q16", "cloud-hypervisor", "hotplug"),
    "fc-static8": ("Firecracker static8", "firecracker", "static"),
    "ch-static8-vhost": ("CH static8 vhost", "cloud-hypervisor", "static"),
}

SUCCESS_STATUSES = {"ok", "success"}

TIMESERIES_FIELDS = [
    "config",
    "label",
    "runtime",
    "mechanism",
    "repetition",
    "bucket_start_s",
    "bucket_end_s",
    "phase",
    "offered_rps",
    "target_cores",
    "samples",
    "ok_samples",
    "error_samples",
    "throughput_ops_s",
    "goodput_pct",
    "p50_us",
    "p95_us",
    "p99_us",
    "p999_us",
    "wire_p99_us",
    "server_rx_ready_to_reply_start_p99_us",
    "result_dir",
]

PHASE_FIELDS = [
    "offered_requests", "completed_requests", "failed_requests", "unrecorded_offers",
    "lp_phase_completions", "lp_phase_throughput", "lp_phase_timing", "raw_data_status",
    "incomplete_requests", "incomplete_count_status", "achieved_offered_ratio",
    "window_completions", "window_throughput_ops_s", "cross_boundary_completions",

    "config",
    "label",
    "runtime",
    "mechanism",
    "repetition",
    "phase",
    "phase_start_s",
    "phase_end_s",
    "offered_rps",
    "target_cores",
    "samples",
    "ok_samples",
    "error_samples",
    "throughput_ops_s",
    "goodput_pct",
    "p50_us",
    "p95_us",
    "p99_us",
    "p999_us",
    "wire_p99_us",
    "server_rx_ready_to_reply_start_p99_us",
    "unsent_arrivals",
    "scheduled_p50_us",
    "scheduled_p99_us",
    "result_dir",
]

SUMMARY_FIELDS = [
    "config",
    "label",
    "runtime",
    "mechanism",
    "repetition",
    "status",
    "errors",
    "latency_valid",
    "offered_ops",
    "sent_ops",
    "total_ops",
    "goodput_pct",
    "throughput_ops_s",
    "p50_us",
    "p95_us",
    "p99_us",
    "p999_us",
    "p99_loss_adjusted_us",
    "arrivals",
    "unsent_arrivals",
    "scheduled_p50_us",
    "scheduled_p99_us",
    "scheduled_p999_us",
    "max_bucket_p99_us",
    "max_burst_p99_us",
    "be_backend",
    "be_successful_requests",
    "be_errors",
    "be_throughput_req_s",
    "be_p50_ms",
    "be_p95_ms",
    "be_p99_ms",
    "be_p999_ms",
    "result_dir",
    "summary_json",
    "be_summary_json",
]


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--root", required=True, type=Path)
    parser.add_argument("--bucket-ms", type=int, default=100)
    parser.add_argument("--out", required=True, type=Path)
    parser.add_argument("--phase-out", required=True, type=Path)
    parser.add_argument("--summary-out", required=True, type=Path)
    return parser.parse_args()


def percentile(values: list[float], p: float) -> float | None:
    if not values:
        return None
    idx = max(0, min(len(values) - 1, math.ceil(p * len(values)) - 1))
    return sorted(values)[idx]


def fmt(value: float | int | None) -> str:
    if value is None:
        return ""
    if isinstance(value, int):
        return str(value)
    return f"{value:.6f}".rstrip("0").rstrip(".")


def ns_to_us(value: Any) -> float | None:
    if value is None or value == "":
        return None
    return float(value) / 1000.0


def load_json(path: Path) -> dict[str, Any] | None:
    if not path.exists():
        return None
    return json.loads(path.read_text(encoding="utf-8"))


def load_run_env(root: Path) -> dict[str, str]:
    path = root / "run.env"
    if not path.exists():
        return {}
    env: dict[str, str] = {}
    for raw in path.read_text(encoding="utf-8").splitlines():
        line = raw.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        key, value = line.split("=", 1)
        env[key] = value
    return env


def case_info(case: str, workload: str) -> tuple[str, str, str]:
    label, runtime, mechanism = CASE_LABELS.get(case, (case, "", ""))
    if workload == "memcached+tpch":
        label = label.replace("Memcached+x264", "Memcached+TPC-H")
        if case == "hyperflux-colocated" and label == "hyperflux-colocated":
            label = "HyperFlux Memcached+TPC-H"
    return label, runtime, mechanism


def load_phase_plan(root: Path) -> dict[str, Any]:
    plan = load_json(root / "phase-plan.json")
    if plan is None:
        raise SystemExit(f"missing {root / 'phase-plan.json'}")
    return plan


def first_existing(paths: list[Path]) -> Path | None:
    for path in paths:
        if path.exists():
            return path
    return None


def first_glob(root: Path, pattern: str) -> Path | None:
    matches = sorted(root.glob(pattern))
    return matches[0] if matches else None


def find_latency_path(case_root: Path) -> Path | None:
    return first_existing(
        [
            case_root / "driver" / "raw" / "latency.csv",
            case_root / "lc-memcached" / "driver" / "raw" / "latency.csv",
        ]
    ) or first_glob(case_root, "**/memcached/raw/latency.csv")


def find_lc_summary_path(case_root: Path) -> Path:
    found = first_existing(
        [
            case_root / "driver" / "summary.json",
            case_root / "lc-memcached" / "driver" / "summary.json",
        ]
    ) or first_glob(case_root, "**/memcached/summary.json")
    return found if found is not None else case_root / "driver" / "summary.json"


def find_be_summary_path(case_root: Path) -> Path | None:
    return first_existing(
        [
            case_root / "be-x264" / "driver" / "summary.json",
        ]
    ) or first_glob(case_root, "**/x264/summary.json") or first_glob(
        case_root, "**/tpch/summary.json"
    )


def find_scenario_phase_summary_path(case_root: Path) -> Path | None:
    return first_glob(case_root, "**/derived/phase-summary.json")


def load_tpch_be_summary(case_root: Path) -> tuple[dict[str, Any] | None, Path | None]:
    path = find_scenario_phase_summary_path(case_root)
    if path is None:
        return None, None
    data = load_json(path)
    if data is None:
        return None, path
    samples = 0
    duration_s = 0.0
    for phase in data.get("phases", []):
        if not phase.get("measured", True):
            continue
        be = phase.get("be") or {}
        samples += int(be.get("samples") or 0)
        start_ns = phase.get("start_offset_ns")
        end_ns = phase.get("end_offset_ns")
        if start_ns is not None and end_ns is not None:
            duration_s += max(0.0, (float(end_ns) - float(start_ns)) / 1_000_000_000.0)
    throughput_qps = samples / duration_s if duration_s > 0 else None
    return (
        {
            "backend_label": "hyperflux-tpch-continuous",
            "workload": "tpch_continuous",
            "successful_requests": samples,
            "errors": 0,
            "throughput_req_s": throughput_qps,
        },
        path,
    )


def load_be_summary(
    case_root: Path, workload: str
) -> tuple[dict[str, Any] | None, Path | None]:
    path = find_be_summary_path(case_root)
    summary = load_json(path) if path is not None else None
    if summary is not None:
        return summary, path
    if workload == "memcached+tpch":
        return load_tpch_be_summary(case_root)
    return None, path


def phase_for_time(phases: list[dict[str, Any]], t_s: float) -> dict[str, Any]:
    for phase in phases:
        if phase["start_s"] <= t_s < phase["end_s"]:
            return phase
    return phases[-1]


def is_measured_phase(phase: dict[str, Any]) -> bool:
    return bool(phase.get("measured", True))


def measured_burst_phase_names(phases: list[dict[str, Any]]) -> set[str]:
    measured = [phase for phase in phases if is_measured_phase(phase)]
    if not measured:
        return set()
    min_rate = min(float(phase["rate_rps"]) for phase in measured)
    max_rate = max(float(phase["rate_rps"]) for phase in measured)
    if max_rate == min_rate:
        return {str(phase["name"]) for phase in measured}
    return {
        str(phase["name"])
        for phase in measured
        if float(phase["rate_rps"]) > min_rate
    }


def repetition_roots(root: Path) -> list[tuple[int, Path]]:
    reps: list[tuple[int, Path]] = []
    for child in root.iterdir() if root.exists() else []:
        if (
            child.is_dir()
            and child.name.startswith("rep-")
            and child.name.removeprefix("rep-").isdigit()
        ):
            reps.append((int(child.name.removeprefix("rep-")), child))
    if reps:
        return sorted(reps, key=lambda item: item[0])
    return [(1, root)]


def case_roots(rep_root: Path) -> list[Path]:
    return sorted(path for path in rep_root.iterdir() if path.is_dir())


def read_latency(path: Path) -> list[dict[str, Any]]:
    rows: list[dict[str, Any]] = []
    if not path.exists():
        return rows
    with path.open(newline="", encoding="utf-8") as f:
        for row in csv.DictReader(f):
            status = row.get("status", "").strip().lower()
            rows.append(
                {
                    "submit_s": int(row["submit_ns"]) / 1_000_000_000.0,
                    "complete_s": int(row["complete_ns"]) / 1_000_000_000.0 if row.get("complete_ns") else None,
                    "failed": status not in SUCCESS_STATUSES and not (row.get("op") == "get" and status == "not_found"),
                    "rtt_us": ns_to_us(row.get("rtt_ns")),
                    "wire_us": ns_to_us(row.get("wire_rtt_ns")),
                    "scheduled_us": ns_to_us(row.get("scheduled_latency_ns")),
                    "server_rx_us": ns_to_us(
                        row.get("server_rx_ready_to_reply_start_ns")
                    ),
                    "ok": status in SUCCESS_STATUSES,
                }
            )
    return rows


def aggregate(
    records: list[dict[str, Any]], duration_s: float, offered_rps: float, result_dir: Path
) -> dict[str, str]:
    ok = [r for r in records if r["ok"] and r["rtt_us"] is not None]
    rtts = [float(r["rtt_us"]) for r in ok]
    wires = [float(r["wire_us"]) for r in ok if r["wire_us"] is not None]
    server_rx = [float(r["server_rx_us"]) for r in ok if r["server_rx_us"] is not None]
    offered = offered_rps * duration_s
    ok_count = len(ok)
    return {
        "samples": str(len(records)),
        "ok_samples": str(ok_count),
        "error_samples": str(len(records) - ok_count),
        "throughput_ops_s": fmt(ok_count / duration_s if duration_s > 0 else None),
        "goodput_pct": fmt((ok_count / offered) * 100.0 if offered > 0 else None),
        "p50_us": fmt(percentile(rtts, 0.50)),
        "p95_us": fmt(percentile(rtts, 0.95)),
        "p99_us": fmt(percentile(rtts, 0.99)),
        "p999_us": fmt(percentile(rtts, 0.999)),
        "wire_p99_us": fmt(percentile(wires, 0.99)),
        "server_rx_ready_to_reply_start_p99_us": fmt(percentile(server_rx, 0.99)),
        "result_dir": str(result_dir),
    }


def scheduled_latency(
    records: list[dict[str, Any]], sent: int | None, unsent: int | None
) -> dict[str, str]:
    """Latency from the scheduled time over every request that was due in a phase.

    Requests without a reply rank last: a percentile that falls on one is "inf".
    """
    if sent is None or unsent is None:
        return {}
    latencies = sorted(r["scheduled_us"] for r in records if r["scheduled_us"] is not None)
    due = max(sent, len(latencies)) + unsent

    def rank(q: float) -> str:
        if due == 0:
            return ""
        index = max(math.ceil(due * q) - 1, 0)
        return fmt(latencies[index]) if index < len(latencies) else "inf"

    return {
        "unsent_arrivals": str(unsent),
        "scheduled_p50_us": rank(0.50),
        "scheduled_p99_us": rank(0.99),
    }


def lp_phase_progress(case_root):
    """Count x264 completions against the scenario's shared host-TSC windows.

    The x264 driver CSV is driver-private, so on a two-host testbed it holds
    client TSCs; the snapshot's client clock map moves them into the server
    domain of the phase windows.
    """
    manifest_path = first_glob(case_root, '**/manifest.json')
    raw_path = first_glob(case_root, '**/x264/raw/latencies.csv')
    if manifest_path is None or raw_path is None:
        return {}
    manifest = load_json(manifest_path) or {}
    windows = manifest.get('phase_windows', [])
    to_server = snapshot_map(manifest_path.parent) or (lambda tsc: tsc)
    completions = []
    with raw_path.open() as f:
        for row in csv.DictReader(f):
            if row.get('complete_tsc'):
                completions.append(to_server(int(row['complete_tsc'])))
    result = {}
    for phase in windows:
        duration = (phase['end_offset_ns'] - phase['start_offset_ns']) / 1e9
        count = sum(phase['start_tsc'] <= t < phase['end_tsc'] for t in completions)
        result[phase['name']] = dict(lp_phase_completions=count,
            lp_phase_throughput=count/duration if duration else '',
            lp_phase_timing='shared_host_tsc_completion_window')
    return result


def phase_counts(records, phase, sent=None, available=True):
    """Submit cohorts use [start,end); window throughput uses completion time.

    The raw CSV contains completed replies only. Missing offered requests
    cannot be split into unsent and sent-but-incomplete without phase accounting.
    Keep that unknown explicit instead of inventing a sent count.
    """
    start, end = float(phase['start_s']), float(phase['end_s'])
    cohort = [r for r in records if start <= r['submit_s'] < end]
    offered = round(float(phase['rate_rps']) * (end - start))
    window = sum(r.get('complete_s') is not None and start <= r['complete_s'] < end for r in records)
    result = dict(offered_requests=offered, completed_requests=len(cohort),
                failed_requests=sum(r.get('failed', not r['ok']) for r in cohort),
                unrecorded_offers=max(0, offered - len(cohort)),
                incomplete_requests=max(0, sent-len(cohort)) if sent is not None else '',
                incomplete_count_status='recorded' if sent is not None else 'unavailable_without_phase_sent_counts',
                achieved_offered_ratio=fmt(len(cohort) / offered if offered else None),
                window_completions=window, window_throughput_ops_s=fmt(window / (end-start)),
                cross_boundary_completions=sum(r.get('complete_s') is not None and r['complete_s'] >= end for r in cohort))
    result['raw_data_status'] = 'recorded' if available else 'missing'
    if not available:
        for key in result:
            if key not in {'raw_data_status', 'offered_requests', 'incomplete_count_status'}:
                result[key] = ''
    return result


def summary_row(
    case: str,
    rep: int,
    case_root: Path,
    bucket_rows: list[dict[str, str]],
    burst_phase_names: set[str],
    workload: str,
) -> dict[str, str]:
    label, runtime, mechanism = case_info(case, workload)
    summary_path = find_lc_summary_path(case_root)
    summary = load_json(summary_path)
    be_summary, be_summary_path = load_be_summary(case_root, workload)
    if summary is None:
        return {
            "config": case,
            "label": label,
            "runtime": runtime,
            "mechanism": mechanism,
            "repetition": str(rep),
            "status": "missing",
            "result_dir": str(case_root),
            "summary_json": str(summary_path),
            "be_summary_json": str(be_summary_path or ""),
        }
    max_bucket = max((float(r["p99_us"]) for r in bucket_rows if r.get("p99_us")), default=None)
    max_burst = max(
        (
            float(r["p99_us"])
            for r in bucket_rows
            if r.get("p99_us") and str(r.get("phase", "")) in burst_phase_names
        ),
        default=None,
    )
    errors = int(summary.get("errors", 0))
    be_throughput = be_summary.get("throughput_req_s") if be_summary else None
    return {
        "config": case,
        "label": label,
        "runtime": runtime,
        "mechanism": mechanism,
        "repetition": str(rep),
        "status": "ok" if errors == 0 else "error",
        "errors": str(summary.get("errors", "")),
        "latency_valid": str(summary.get("latency_valid", "")).lower(),
        "offered_ops": str(summary.get("offered_ops", "")),
        "sent_ops": str(summary.get("sent_ops", "")),
        "total_ops": str(summary.get("total_ops", "")),
        "goodput_pct": fmt(float(summary["goodput_pct"]) if "goodput_pct" in summary else None),
        "throughput_ops_s": fmt(
            float(summary["throughput_ops_s"]) if "throughput_ops_s" in summary else None
        ),
        "p50_us": fmt(ns_to_us(summary.get("p50_ns"))),
        "p95_us": fmt(ns_to_us(summary.get("p95_ns"))),
        "p99_us": fmt(ns_to_us(summary.get("p99_ns"))),
        "p999_us": fmt(ns_to_us(summary.get("p999_ns"))),
        "p99_loss_adjusted_us": fmt(ns_to_us(summary.get("p99_loss_adjusted_ns"))),
        "arrivals": str(summary.get("arrivals", "")),
        "unsent_arrivals": str(summary.get("unsent_arrivals", "")),
        **{
            f"scheduled_{q}_us": ("inf" if value is None else fmt(ns_to_us(value)))
            for q in ("p50", "p99", "p999")
            if (value := summary.get(f"scheduled_{q}_ns", "")) != ""
        },
        "max_bucket_p99_us": fmt(max_bucket),
        "max_burst_p99_us": fmt(max_burst),
        "be_backend": str(be_summary.get("backend_label", "")) if be_summary else "",
        "be_successful_requests": str(be_summary.get("successful_requests", ""))
        if be_summary
        else "",
        "be_errors": str(be_summary.get("errors", "")) if be_summary else "",
        "be_throughput_req_s": fmt(
            float(be_throughput)
            if be_throughput is not None
            else None
        ),
        "be_p50_ms": fmt(ns_to_us(be_summary.get("p50_ns")) / 1000.0)
        if be_summary and be_summary.get("p50_ns") is not None
        else "",
        "be_p95_ms": fmt(ns_to_us(be_summary.get("p95_ns")) / 1000.0)
        if be_summary and be_summary.get("p95_ns") is not None
        else "",
        "be_p99_ms": fmt(ns_to_us(be_summary.get("p99_ns")) / 1000.0)
        if be_summary and be_summary.get("p99_ns") is not None
        else "",
        "be_p999_ms": fmt(ns_to_us(be_summary.get("p999_ns")) / 1000.0)
        if be_summary and be_summary.get("p999_ns") is not None
        else "",
        "result_dir": str(case_root),
        "summary_json": str(summary_path),
        "be_summary_json": str(be_summary_path or ""),
    }


def main() -> int:
    args = parse_args()
    plan = load_phase_plan(args.root)
    run_env = load_run_env(args.root)
    workload = str(plan.get("workload") or run_env.get("workload") or "memcached+x264")
    phases = plan["phases"]
    measured_phases = [phase for phase in phases if is_measured_phase(phase)]
    if not measured_phases:
        raise SystemExit("phase plan has no measured phases")
    analysis_start_s = min(float(phase["start_s"]) for phase in measured_phases)
    burst_phase_names = measured_burst_phase_names(phases)
    bucket_s = args.bucket_ms / 1000.0
    total_s = float(plan["total_duration_s"])
    bucket_count = int(math.ceil(total_s / bucket_s))

    timeseries_rows: list[dict[str, str]] = []
    phase_rows: list[dict[str, str]] = []
    summary_rows: list[dict[str, str]] = []

    for rep, rep_root in repetition_roots(args.root):
        for case_root in case_roots(rep_root):
            case = case_root.name
            label, runtime, mechanism = case_info(case, workload)
            latency_path = find_latency_path(case_root)
            records = read_latency(latency_path) if latency_path is not None else []
            accounting_path = latency_path.parent.parent / "phase-accounting.csv" if latency_path else None
            phase_sent = {}
            phase_unsent = {}
            lp_phases = lp_phase_progress(case_root)
            if accounting_path and accounting_path.exists():
                with accounting_path.open() as accounting_file:
                    for r in csv.DictReader(accounting_file):
                        index = int(r["phase_index"])
                        phase_sent[index] = int(r["sent_ops"])
                        if r.get("unsent_arrivals"):
                            phase_unsent[index] = int(r["unsent_arrivals"])
            buckets: list[list[dict[str, Any]]] = [[] for _ in range(bucket_count)]
            for record in records:
                idx = int(record["submit_s"] // bucket_s)
                if 0 <= idx < bucket_count:
                    buckets[idx].append(record)

            case_bucket_rows: list[dict[str, str]] = []
            for idx, bucket_records in enumerate(buckets):
                start_s = idx * bucket_s
                end_s = min(total_s, start_s + bucket_s)
                mid_s = start_s + (end_s - start_s) / 2.0
                phase = phase_for_time(phases, mid_s)
                if not is_measured_phase(phase) or start_s < analysis_start_s:
                    continue
                row = {
                    "config": case,
                    "label": label,
                    "runtime": runtime,
                    "mechanism": mechanism,
                    "repetition": str(rep),
                    "bucket_start_s": fmt(start_s - analysis_start_s),
                    "bucket_end_s": fmt(end_s - analysis_start_s),
                    "phase": phase["name"],
                    "offered_rps": str(phase["rate_rps"]),
                    "target_cores": str(phase["target_cores"]),
                    **aggregate(bucket_records, end_s - start_s, float(phase["rate_rps"]), case_root),
                }
                timeseries_rows.append(row)
                case_bucket_rows.append(row)

            for phase_index, phase in enumerate(phases):
                if not is_measured_phase(phase):
                    continue
                phase_records = [
                    r for r in records if phase["start_s"] <= r["submit_s"] < phase["end_s"]
                ]
                phase_rows.append(
                    {
                        "config": case,
                        "label": label,
                        "runtime": runtime,
                        "mechanism": mechanism,
                        "repetition": str(rep),
                        "phase": phase["name"],
                        **phase_counts(records, phase, phase_sent.get(phase_index), latency_path is not None),
                        **lp_phases.get(phase['name'], dict(lp_phase_completions='',
                            lp_phase_throughput='', lp_phase_timing='unavailable_shared_phase_clock')),
                        "phase_start_s": fmt(float(phase["start_s"]) - analysis_start_s),
                        "phase_end_s": fmt(float(phase["end_s"]) - analysis_start_s),
                        "offered_rps": str(phase["rate_rps"]),
                        "target_cores": str(phase["target_cores"]),
                        **aggregate(
                            phase_records,
                            float(phase["duration_s"]),
                            float(phase["rate_rps"]),
                            case_root,
                        ),
                        **scheduled_latency(
                            phase_records,
                            phase_sent.get(phase_index),
                            phase_unsent.get(phase_index),
                        ),
                    }
                )

            summary_rows.append(
                summary_row(case, rep, case_root, case_bucket_rows, burst_phase_names, workload)
            )

    args.out.parent.mkdir(parents=True, exist_ok=True)
    with args.out.open("w", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(f, fieldnames=TIMESERIES_FIELDS)
        writer.writeheader()
        writer.writerows(timeseries_rows)
    with args.phase_out.open("w", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(f, fieldnames=PHASE_FIELDS)
        writer.writeheader()
        writer.writerows(phase_rows)
    with args.summary_out.open("w", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(f, fieldnames=SUMMARY_FIELDS)
        writer.writeheader()
        writer.writerows(summary_rows)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
