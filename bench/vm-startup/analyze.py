#!/usr/bin/env python3
"""Analyze HyperFlux cold VM startup raw_metrics.json artifacts."""

from __future__ import annotations

import argparse
import json
import math
import os
import random
import statistics
from pathlib import Path
from typing import Any


PHASES = [
    ("create_active", "create"),
    ("boot_load_elf", "elf_load"),
    ("boot_host_post_elf", "host_post_elf"),
    ("guest_boot", "guest_boot"),
    ("total", "total"),
]

GUEST_PROBES = [
    ("admit_to_boot_entry", "guest_admit_to_entry"),
    ("boot_entry_to_bss", "entry_to_bss"),
    ("bss_to_pgalloc", "bss_to_pgalloc"),
    ("pgalloc_to_sched_init", "pgalloc_to_sched"),
    ("sched_init_to_boot_complete", "sched_to_complete"),
]

CREATE_BREAKDOWN = [
    ("reserve_cores", "reserve_cores"),
    ("vm_validate", "vm_validate"),
    ("kvm_context", "kvm_context"),
    ("kvm_create_vm", "kvm_create_vm"),
    ("memory_alloc", "memory_alloc"),
    ("identity_page_tables", "identity_page_tables"),
    ("boot_gdt", "boot_gdt"),
    ("boot_metadata", "boot_metadata"),
    ("map_memory", "map_memory"),
    ("cpuid", "cpuid"),
    ("vcpu_setup", "vcpu_setup"),
    ("metrics_blocks", "metrics_blocks"),
    ("control_plane", "control_plane"),
    ("net_backend", "net_backend"),
    ("attached_dir", "attached_dir"),
    ("tail", "tail"),
]

BOOT_LOAD_ELF_BREAKDOWN = [
    ("read_elf", "read_elf"),
    ("elf_copy", "elf_copy"),
    ("elf_finalize_layout", "elf_finalize_layout"),
    ("elf_control_reinit", "elf_control_reinit"),
    ("tail", "tail"),
]

HOST_POST_ELF_BREAKDOWN = [
    ("setup_vcpus", "setup_vcpus"),
    ("control_setup", "control_setup"),
    ("thread_spawn", "thread_spawn"),
    ("tid_collect", "tid_collect"),
    ("thread_release", "thread_release"),
    ("spawn_return", "spawn_return"),
    ("scheduler_admission", "scheduler_admission"),
]

SCHEDULER_ADMISSION_BREAKDOWN = [
    ("spawn_return_to_first_slow_pass", "spawn_return_to_first_slow_pass"),
    ("first_slow_pass_to_metrics", "first_slow_pass_to_metrics"),
    ("metrics_to_after_plan", "metrics_to_after_plan"),
    ("after_plan_to_first_wake_attempt", "after_plan_to_first_wake_attempt"),
    ("first_wake_attempt_to_waiter_ready", "first_wake_attempt_to_waiter_ready"),
    ("waiter_ready_to_successful_wake", "waiter_ready_to_successful_wake"),
    ("successful_wake_to_admit", "successful_wake_to_admit"),
]

SCHEDULER_ADMISSION_THREAD_MARKERS = [
    ("spawn_return_to_vcpu_waiter_ready", "spawn_return_to_vcpu_waiter_ready"),
    ("spawn_return_to_kflux_start_enter", "spawn_return_to_kflux_start_enter"),
]

SCHEDULER_THREAD_READINESS_PATH = [
    ("spawn_return_to_vcpu_after_barrier", "spawn_return_to_vcpu_after_barrier"),
    ("thread_release_to_vcpu_after_barrier", "thread_release_to_vcpu_after_barrier"),
    ("vcpu_after_barrier_to_waiter_ready", "vcpu_after_barrier_to_waiter_ready"),
    ("vcpu_waiter_ready_to_kflux_start_enter", "vcpu_waiter_ready_to_kflux_start_enter"),
    ("vcpu_waiter_ready_to_dataplane_observed", "vcpu_waiter_ready_to_dataplane_observed"),
]

PAGE_SETUP = [
    ("create_identity_page_tables", "create_identity_page_tables"),
    ("boot_elf_finalize_layout", "boot_elf_finalize_layout"),
    ("total", "page_setup_total"),
]


def percentile(values: list[float], pct: float) -> float:
    if not values:
        return math.nan
    ordered = sorted(values)
    if len(ordered) == 1:
        return ordered[0]
    rank = (pct / 100.0) * (len(ordered) - 1)
    lo = math.floor(rank)
    hi = math.ceil(rank)
    if lo == hi:
        return ordered[lo]
    weight = rank - lo
    return ordered[lo] * (1.0 - weight) + ordered[hi] * weight


def nearest_rank(values: list[float], pct: float) -> float:
    if not values:
        return math.nan
    ordered = sorted(values)
    idx = max(0, min(len(ordered) - 1, math.ceil((pct / 100.0) * len(ordered)) - 1))
    return ordered[idx]


def summary(values: list[float]) -> dict[str, float]:
    values = [float(v) for v in values]
    n = len(values)
    mean = statistics.fmean(values) if values else math.nan
    stdev = statistics.stdev(values) if n >= 2 else 0.0
    ci95 = 1.96 * stdev / math.sqrt(n) if n >= 2 else 0.0
    return {
        "n": n,
        "min": min(values) if values else math.nan,
        "p50": percentile(values, 50.0),
        "p90": percentile(values, 90.0),
        "p95": percentile(values, 95.0),
        "p99": nearest_rank(values, 99.0),
        "max": max(values) if values else math.nan,
        "mean": mean,
        "stdev": stdev,
        "mean_ci95_half_width": ci95,
    }


def bootstrap_ci(values: list[float], fn, iterations: int = 5000) -> tuple[float, float]:
    if not values:
        return (math.nan, math.nan)
    rng = random.Random(0xC01D57A27)
    n = len(values)
    estimates = []
    for _ in range(iterations):
        sample = [values[rng.randrange(n)] for _ in range(n)]
        estimates.append(fn(sample))
    estimates.sort()
    lo = estimates[int(0.025 * iterations)]
    hi = estimates[min(iterations - 1, int(0.975 * iterations))]
    return (lo, hi)


def read_metadata(run_dir: Path) -> dict[str, str]:
    metadata_path = run_dir / "metadata.env"
    metadata: dict[str, str] = {}
    if not metadata_path.exists():
        return metadata
    for line in metadata_path.read_text().splitlines():
        if "=" not in line:
            continue
        key, value = line.split("=", 1)
        metadata[key] = value
    return metadata


def probe_map(vcpu: dict[str, Any]) -> dict[int, dict[str, Any]]:
    return {int(probe["probe_id"]): probe for probe in vcpu.get("probes", [])}


def is_complete_cold_sample(entry: dict[str, Any]) -> bool:
    vcpus = entry.get("vcpus") or []
    if not vcpus:
        return False
    vcpu = vcpus[0]
    startup = vcpu.get("startup") or {}
    durations = startup.get("durations_ns") or {}
    raw_host = startup.get("raw_host_tsc") or {}
    probes = probe_map(vcpu)
    return (
        startup.get("canonical_vcpu") is True
        and startup.get("startup_mode") == "cold"
        and startup.get("warm_pool_hit_tier") == "none"
        and int(raw_host.get("guest_admit") or 0) > 0
        and int(startup.get("boot_complete_host_ns") or 0) > 0
        and int(durations.get("guest_boot") or 0) > 0
        and 5 in probes
    )


def host_ns_for_probe(vcpu: dict[str, Any], probe_id: int) -> int | None:
    probes = probe_map(vcpu)
    probe = probes.get(probe_id)
    if not probe:
        return None
    return int(probe["host_ns"])


def extract_guest_probe_phases(vcpu: dict[str, Any]) -> dict[str, int]:
    startup = vcpu["startup"]
    durations = startup["durations_ns"]
    guest_admit_host_ns = int(startup["boot_complete_host_ns"]) - int(durations["guest_boot"])
    boot_entry = host_ns_for_probe(vcpu, 1)
    boot_bss = host_ns_for_probe(vcpu, 2)
    boot_pgalloc = host_ns_for_probe(vcpu, 3)
    boot_sched = host_ns_for_probe(vcpu, 4)
    boot_complete = host_ns_for_probe(vcpu, 5)

    phases: dict[str, int] = {}
    if boot_entry is not None:
        phases["admit_to_boot_entry"] = max(0, boot_entry - guest_admit_host_ns)
    if boot_entry is not None and boot_bss is not None:
        phases["boot_entry_to_bss"] = max(0, boot_bss - boot_entry)
    if boot_bss is not None and boot_pgalloc is not None:
        phases["bss_to_pgalloc"] = max(0, boot_pgalloc - boot_bss)
    if boot_pgalloc is not None and boot_sched is not None:
        phases["pgalloc_to_sched_init"] = max(0, boot_sched - boot_pgalloc)
    if boot_sched is not None and boot_complete is not None:
        phases["sched_init_to_boot_complete"] = max(0, boot_complete - boot_sched)
    return phases


def load_run(run_dir: Path) -> tuple[dict[str, str], list[dict[str, Any]], list[dict[str, Any]]]:
    metrics_path = run_dir / "raw_metrics.json"
    if not metrics_path.exists():
        raise SystemExit(f"missing {metrics_path}")
    all_entries = json.loads(metrics_path.read_text())
    complete = [entry for entry in all_entries if is_complete_cold_sample(entry)]
    return read_metadata(run_dir), all_entries, complete


def post_warmup_samples(
    run_dir: Path, metadata: dict[str, str], complete: list[dict[str, Any]]
) -> list[dict[str, Any]]:
    raw_ns_path = run_dir / "raw_ns.txt"
    warmup = int(metadata.get("WARMUP", "0") or 0)
    samples = complete[warmup:]

    if raw_ns_path.exists():
        raw_ns = [
            int(line.strip())
            for line in raw_ns_path.read_text().splitlines()
            if line.strip()
        ]
        if len(raw_ns) <= len(complete):
            suffix = complete[-len(raw_ns) :] if raw_ns else []
            suffix_totals = [
                int(s["vcpus"][0]["startup"]["durations_ns"]["total"]) for s in suffix
            ]
            if suffix_totals == raw_ns:
                samples = suffix
    return samples


def format_ns(value: float) -> str:
    if math.isnan(value):
        return "nan"
    if abs(value) >= 1_000_000:
        return f"{value / 1_000_000:.3f} ms"
    if abs(value) >= 1_000:
        return f"{value / 1_000:.3f} us"
    return f"{value:.0f} ns"


def print_table(title: str, rows: list[tuple[str, dict[str, float], float | None]]) -> None:
    print(f"\n## {title}")
    print("| item | n | min | p50 | p95 | p99 | max | mean | mean 95% CI | share |")
    print("|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|")
    for name, stats, share in rows:
        ci = stats["mean_ci95_half_width"]
        share_text = "" if share is None else f"{share * 100.0:.1f}%"
        print(
            "| "
            + " | ".join(
                [
                    name,
                    str(int(stats["n"])),
                    format_ns(stats["min"]),
                    format_ns(stats["p50"]),
                    format_ns(stats["p95"]),
                    format_ns(stats["p99"]),
                    format_ns(stats["max"]),
                    format_ns(stats["mean"]),
                    f"+/- {format_ns(ci)}",
                    share_text,
                ]
            )
            + " |"
        )


def format_count(value: float) -> str:
    if math.isnan(value):
        return "nan"
    if abs(value - round(value)) < 0.001:
        return str(int(round(value)))
    return f"{value:.1f}"


def print_count_table(title: str, rows: list[tuple[str, dict[str, float]]]) -> None:
    print(f"\n## {title}")
    print("| item | n | min | p50 | p95 | p99 | max | mean | mean 95% CI |")
    print("|---|---:|---:|---:|---:|---:|---:|---:|---:|")
    for name, stats in rows:
        ci = stats["mean_ci95_half_width"]
        print(
            "| "
            + " | ".join(
                [
                    name,
                    str(int(stats["n"])),
                    format_count(stats["min"]),
                    format_count(stats["p50"]),
                    format_count(stats["p95"]),
                    format_count(stats["p99"]),
                    format_count(stats["max"]),
                    format_count(stats["mean"]),
                    f"+/- {format_count(ci)}",
                ]
            )
            + " |"
        )


def collect_nested(
    samples: list[dict[str, Any]], section: str, keys: list[tuple[str, str]]
) -> dict[str, list[int]]:
    values: dict[str, list[int]] = {key: [] for key, _ in keys}
    for sample in samples:
        durations = sample["vcpus"][0]["startup"]["durations_ns"]
        nested = durations.get(section) or {}
        for key, _ in keys:
            if key in nested:
                values[key].append(int(nested[key]))
    return values


def collect_scheduler_trace_counts(samples: list[dict[str, Any]]) -> dict[str, list[int]]:
    values: dict[str, list[int]] = {
        "wake_attempts": [],
        "waiter_not_ready_deferrals": [],
        "decisions_seen": [],
    }
    for sample in samples:
        trace = (
            sample["vcpus"][0]
            .get("startup", {})
            .get("raw_host_tsc", {})
            .get("scheduler_admission_trace", {})
        )
        for key in values:
            if key in trace:
                values[key].append(int(trace[key]))
    return values


def collect_scheduler_thread_readiness_path(samples: list[dict[str, Any]]) -> dict[str, list[int]]:
    values: dict[str, list[int]] = {key: [] for key, _ in SCHEDULER_THREAD_READINESS_PATH}
    for sample in samples:
        startup = sample["vcpus"][0].get("startup", {})
        durations = startup.get("durations_ns") or {}
        raw_host = startup.get("raw_host_tsc") or {}
        trace = raw_host.get("scheduler_admission_trace") or {}

        post_elf_ns = int(durations.get("boot_host_post_elf") or 0)
        post_elf_cycles = int(raw_host.get("guest_admit") or 0) - int(
            raw_host.get("boot_after_elf_load") or 0
        )
        if post_elf_ns <= 0 or post_elf_cycles <= 0:
            continue
        ns_per_cycle = post_elf_ns / post_elf_cycles

        def span(start: int, end: int) -> int | None:
            if start <= 0 or end <= 0:
                return None
            return int(round(max(0, end - start) * ns_per_cycle))

        boot_after_spawn_return = int(raw_host.get("boot_after_spawn_return") or 0)
        boot_after_thread_release = int(raw_host.get("boot_after_thread_release") or 0)
        vcpu_after_barrier = int(trace.get("vcpu_after_barrier") or 0)
        vcpu_waiter_ready = int(trace.get("vcpu_waiter_ready") or 0)
        vcpu_kflux_start_enter = int(trace.get("vcpu_kflux_start_enter") or 0)
        waiter_ready_observed = int(trace.get("waiter_ready_observed") or 0)

        spans = {
            "spawn_return_to_vcpu_after_barrier": span(
                boot_after_spawn_return, vcpu_after_barrier
            ),
            "thread_release_to_vcpu_after_barrier": span(
                boot_after_thread_release, vcpu_after_barrier
            ),
            "vcpu_after_barrier_to_waiter_ready": span(
                vcpu_after_barrier, vcpu_waiter_ready
            ),
            "vcpu_waiter_ready_to_kflux_start_enter": span(
                vcpu_waiter_ready, vcpu_kflux_start_enter
            ),
            "vcpu_waiter_ready_to_dataplane_observed": span(
                vcpu_waiter_ready, waiter_ready_observed
            ),
        }
        for key, value in spans.items():
            if value is not None:
                values[key].append(value)

    return values


def rows_for_nested(
    values: dict[str, list[int]],
    keys: list[tuple[str, str]],
    denominator_mean: float,
) -> list[tuple[str, dict[str, float], float | None]]:
    rows = []
    for key, label in keys:
        if not values.get(key):
            continue
        stats = summary([float(v) for v in values[key]])
        share = stats["mean"] / denominator_mean if denominator_mean > 0 else None
        rows.append((label, stats, share))
    return rows


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("run_dir", type=Path)
    parser.add_argument("--json-out", type=Path)
    args = parser.parse_args()

    run_dir = args.run_dir
    metadata, all_entries, complete = load_run(run_dir)
    samples = post_warmup_samples(run_dir, metadata, complete)
    if not samples:
        raise SystemExit("no complete post-warmup cold samples")

    phase_values: dict[str, list[int]] = {key: [] for key, _ in PHASES}
    guest_values: dict[str, list[int]] = {key: [] for key, _ in GUEST_PROBES}
    for sample in samples:
        vcpu = sample["vcpus"][0]
        durations = vcpu["startup"]["durations_ns"]
        for key, _ in PHASES:
            phase_values[key].append(int(durations[key]))
        guest_phases = extract_guest_probe_phases(vcpu)
        for key in guest_values:
            if key in guest_phases:
                guest_values[key].append(guest_phases[key])

    total_mean = statistics.fmean(phase_values["total"])
    phase_rows = []
    for key, label in PHASES:
        stats = summary([float(v) for v in phase_values[key]])
        share = None if key == "total" else stats["mean"] / total_mean
        phase_rows.append((label, stats, share))

    guest_rows = []
    guest_total = statistics.fmean(phase_values["guest_boot"])
    for key, label in GUEST_PROBES:
        values = guest_values[key]
        if not values:
            continue
        stats = summary([float(v) for v in values])
        guest_rows.append((label, stats, stats["mean"] / guest_total))

    total_values = [float(v) for v in phase_values["total"]]
    total_mean_ci = bootstrap_ci(total_values, statistics.fmean)
    total_p50_ci = bootstrap_ci(total_values, lambda xs: percentile(xs, 50.0))

    create_values = collect_nested(samples, "create_breakdown", CREATE_BREAKDOWN)
    boot_load_values = collect_nested(samples, "boot_load_elf_breakdown", BOOT_LOAD_ELF_BREAKDOWN)
    post_elf_values = collect_nested(
        samples, "boot_host_post_elf_breakdown", HOST_POST_ELF_BREAKDOWN
    )
    sched_values = collect_nested(
        samples, "scheduler_admission_breakdown", SCHEDULER_ADMISSION_BREAKDOWN
    )
    sched_thread_values = collect_nested(
        samples, "scheduler_admission_breakdown", SCHEDULER_ADMISSION_THREAD_MARKERS
    )
    sched_thread_readiness_values = collect_scheduler_thread_readiness_path(samples)
    sched_trace_counts = collect_scheduler_trace_counts(samples)
    page_values = collect_nested(samples, "page_setup", PAGE_SETUP)

    create_rows = rows_for_nested(
        create_values, CREATE_BREAKDOWN, statistics.fmean(phase_values["create_active"])
    )
    boot_load_rows = rows_for_nested(
        boot_load_values, BOOT_LOAD_ELF_BREAKDOWN, statistics.fmean(phase_values["boot_load_elf"])
    )
    post_elf_rows = rows_for_nested(
        post_elf_values,
        HOST_POST_ELF_BREAKDOWN,
        statistics.fmean(phase_values["boot_host_post_elf"]),
    )
    scheduler_admission_mean = statistics.fmean(post_elf_values["scheduler_admission"])
    sched_rows = rows_for_nested(
        sched_values,
        SCHEDULER_ADMISSION_BREAKDOWN,
        scheduler_admission_mean,
    )
    sched_thread_rows = rows_for_nested(
        sched_thread_values,
        SCHEDULER_ADMISSION_THREAD_MARKERS,
        scheduler_admission_mean,
    )
    sched_thread_readiness_rows = rows_for_nested(
        sched_thread_readiness_values,
        SCHEDULER_THREAD_READINESS_PATH,
        scheduler_admission_mean,
    )
    page_rows = rows_for_nested(page_values, PAGE_SETUP, total_mean)

    invalid_count = len(all_entries) - len(complete)
    analyzed_count = len(samples)
    print(f"# HyperFlux cold VM startup analysis: {run_dir}")
    print("")
    print(f"- total metrics entries: {len(all_entries)}")
    print(f"- complete canonical cold entries: {len(complete)}")
    print(f"- analyzed post-warmup samples: {analyzed_count}")
    print(f"- incomplete/non-canonical entries skipped: {invalid_count}")
    if metadata:
        for key in ["HOSTNAME", "KERNEL", "GIT_COMMIT", "ITERATIONS", "WARMUP", "VCPUS", "MEMORY_MB"]:
            if key in metadata:
                print(f"- {key}: {metadata[key]}")
    print(
        f"- total mean bootstrap 95% CI: {format_ns(total_mean_ci[0])} to {format_ns(total_mean_ci[1])}"
    )
    print(
        f"- total p50 bootstrap 95% CI: {format_ns(total_p50_ci[0])} to {format_ns(total_p50_ci[1])}"
    )

    print_table("Host and Guest Decomposition", phase_rows)
    if create_rows:
        print_table("Create Internal Breakdown (Share of Create)", create_rows)
    if boot_load_rows:
        print_table("ELF Load Breakdown (Share of ELF Load)", boot_load_rows)
    if post_elf_rows:
        print_table("Host Post-ELF Breakdown (Share of Host Post-ELF)", post_elf_rows)
    if sched_rows:
        print_table("Scheduler Admission Breakdown (Share of Scheduler Admission)", sched_rows)
    if sched_thread_rows:
        print_table("Scheduler Admission Thread Markers (Non-additive)", sched_thread_rows)
    if sched_thread_readiness_rows:
        print_table(
            "Scheduler Admission Thread Readiness Path (Raw TSC Derived)",
            sched_thread_readiness_rows,
        )
    if sched_trace_counts.get("wake_attempts"):
        count_rows = []
        for key, label in [
            ("wake_attempts", "wake_attempts"),
            ("waiter_not_ready_deferrals", "waiter_not_ready_deferrals"),
            ("decisions_seen", "decisions_seen"),
        ]:
            count_rows.append((label, summary([float(v) for v in sched_trace_counts[key]])))
        print_count_table("Scheduler Admission Event Counts", count_rows)
    if page_rows:
        print_table("Page Setup Breakdown (Share of Total)", page_rows)
    print_table("Guest Boot Probe Decomposition", guest_rows)

    if args.json_out:
        output = {
            "run_dir": os.fspath(run_dir),
            "metadata": metadata,
            "entry_counts": {
                "total": len(all_entries),
                "complete_canonical_cold": len(complete),
                "post_warmup_analyzed": analyzed_count,
                "skipped_incomplete_or_noncanonical": invalid_count,
            },
            "total_bootstrap_ci": {
                "mean_95": total_mean_ci,
                "p50_95": total_p50_ci,
            },
            "phases": {
                label: {"stats": stats, "share": share}
                for label, stats, share in phase_rows
            },
            "guest_probes": {
                label: {"stats": stats, "share": share}
                for label, stats, share in guest_rows
            },
            "create_breakdown": {
                label: {"stats": stats, "share": share}
                for label, stats, share in create_rows
            },
            "boot_load_elf_breakdown": {
                label: {"stats": stats, "share": share}
                for label, stats, share in boot_load_rows
            },
            "host_post_elf_breakdown": {
                label: {"stats": stats, "share": share}
                for label, stats, share in post_elf_rows
            },
            "scheduler_admission_breakdown": {
                label: {"stats": stats, "share": share}
                for label, stats, share in sched_rows
            },
            "scheduler_admission_thread_markers": {
                label: {"stats": stats, "share": share}
                for label, stats, share in sched_thread_rows
            },
            "scheduler_admission_thread_readiness_path": {
                label: {"stats": stats, "share": share}
                for label, stats, share in sched_thread_readiness_rows
            },
            "scheduler_admission_counts": {
                key: summary([float(v) for v in values])
                for key, values in sched_trace_counts.items()
            },
            "page_setup": {
                label: {"stats": stats, "share": share}
                for label, stats, share in page_rows
            },
        }
        args.json_out.write_text(json.dumps(output, indent=2, sort_keys=True) + "\n")


if __name__ == "__main__":
    main()
