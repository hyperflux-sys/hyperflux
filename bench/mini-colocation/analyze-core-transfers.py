#!/usr/bin/env python3
"""Measured-window core transfer statistics, with retained per-attempt exclusions."""

import argparse
import sys
from collections import Counter, defaultdict
import csv
import json
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "eval/scenarios/scripts"))
from runtime_transfer_analysis import (
    attempt_key,
    distribution,
    guest_endpoint,
    observation_timing_valid,
)


def stats(values):
    result = distribution(values)
    result["n"] = result.pop("count")
    result.pop("median_us")  # Campaign percentiles use nearest rank, not midpoint.
    return result


def harvest_key(row):
    # Legacy harvest records lack daemon UUIDs. Start TSC disambiguates reused
    # harvest IDs across daemon lifetimes without treating restoration as success.
    return row["harvest_id"], row.get("harvest_start_tsc", row.get("start_tsc"))


def load_records(raw):
    attempts, harvests = defaultdict(list), defaultdict(list)
    closed = []
    malformed = 0
    with raw.open() as source:
        for line in source:
            try:
                row = json.loads(line)
            except json.JSONDecodeError:
                malformed += 1
                continue
            if not isinstance(row, dict):
                malformed += 1
                continue
            kind = row.get("kind")
            if kind == "runtime_transfer":
                attempts[attempt_key(row)].append(row)
            elif kind == "harvest_event":
                harvests[harvest_key(row)].append(row)
            elif kind == "runtime_transfer_collection":
                closed.append(row)
    return attempts, harvests, closed, malformed


def analyze_attempt(records, harvests, windows, snapshot):
    hid = records[0]["harvest_id"]
    start = records[0]["start_tsc"]
    end = next((b for a, b in windows if a <= start < b), None)
    if end is None:
        return None
    terminal = [r for r in records if r["outcome"] != "started"]
    r = terminal[0] if len(terminal) == 1 else records[0]
    outcome = (
        r["outcome"]
        if len(terminal) == 1
        else ("incomplete" if not terminal else "duplicate_terminal")
    )
    host_us = runtime_us = lag_us = None
    timing_valid = type(r.get("host_tsc_khz")) is int and r["host_tsc_khz"] > 0
    if not timing_valid:
        outcome = "invalid_timing"
    hs = harvests[harvest_key(records[0])] if timing_valid else []
    # A donor-restore success is preceded by a failure under the same ID.
    # Only a first, successful actuation event supplies host completion.
    host_outcome = "no_successful_host_actuation"
    if hs and hs[0]["cores_transferred"] == 1:
        h = hs[0]
        if h["harvest_end_tsc"] < end and h["harvest_end_tsc"] >= start:
            host_us = (h["harvest_end_tsc"] - start) * 1000 / r["host_tsc_khz"]
            host_outcome = "observed"
        else:
            host_outcome = "crosses_measurement_boundary"
    if outcome == "observed" and not observation_timing_valid(r):
        outcome = "invalid_timing"
    guest_us = observation_delay_us = None
    guest_outcome = outcome
    if outcome == "observed":
        mapped, guest_outcome = guest_endpoint(r)
        if mapped is not None:
            if not (start <= mapped < end):
                guest_outcome = "crosses_measurement_boundary"
            elif host_us is None:
                guest_outcome = "no_successful_host_actuation"
            else:
                guest_us = (mapped - start) * 1000 / r["host_tsc_khz"]
                observation_delay_us = (
                    (r["observed_tsc"] - mapped) * 1000 / r["host_tsc_khz"]
                )
    if outcome == "observed":
        if not (start <= r["observed_tsc"] < end):
            outcome = "crosses_measurement_boundary"
        elif host_us is None:
            outcome = "no_successful_host_actuation"
        else:
            runtime_us = (r["observed_tsc"] - start) * 1000 / r["host_tsc_khz"]
            lag_us = (
                (r["observed_tsc"] - r["last_unobserved_tsc"])
                * 1000
                / r["host_tsc_khz"]
            )
    return dict(
        snapshot=str(snapshot),
        harvest_id=hid,
        token=r["token"],
        daemon_uuid=r.get("daemon_uuid"),
        recipient_incarnation=r.get("recipient_incarnation"),
        donor_vm_id=r["donor_vm_id"],
        recipient_vm_id=r["recipient_vm_id"],
        recipient_vcpu=r["recipient_vcpu"],
        backend=r["backend"],
        outcome=outcome,
        host_outcome=host_outcome,
        host_us=host_us,
        runtime_us=runtime_us,
        observation_interval_us=lag_us,
        guest_outcome=guest_outcome,
        guest_resume_us=guest_us,
        host_observation_delay_us=observation_delay_us,
    )


def analyze(snapshot):
    phases = json.loads((snapshot / "raw/phase_windows.json").read_text())["phases"]
    windows = [
        (p["start_tsc"], p["end_tsc"])
        for p in phases
        if p["measured"] and p["lc_pressure"]
    ]
    raw = snapshot / "raw/telemetry.jsonl"
    attempts, harvests, closed, malformed = load_records(raw)
    samples = []
    for records in attempts.values():
        sample = analyze_attempt(records, harvests, windows, snapshot)
        if sample is not None:
            samples.append(sample)
    result = summarize(samples)
    observed_daemons = {records[0].get("daemon_uuid") for records in attempts.values()}
    closed_daemons = {row.get("daemon_uuid") for row in closed}
    collection_closed = bool(closed_daemons) and observed_daemons <= closed_daemons
    result.update(
        snapshot=str(snapshot),
        collection_closed=collection_closed,
        malformed_lines=malformed,
        dropped_records=sum(r["dropped_records"] for r in closed),
        write_errors=sum(r.get("write_errors", 0) for r in closed),
    )
    result["complete"] = (
        collection_closed
        and malformed == 0
        and result["dropped_records"] == 0
        and result["write_errors"] == 0
        and not any(
            result["outcomes"].get(reason, 0)
            for reason in ["incomplete", "duplicate_terminal", "invalid_timing"]
        )
    )
    for name in ["memcached", "x264"]:
        p = snapshot / name / "summary.json"
        result[name] = json.loads(p.read_text()) if p.exists() else None
    return result, samples


def summarize(samples):
    return dict(
        attempts=len(samples),
        outcomes=dict(Counter(r["outcome"] for r in samples)),
        host_outcomes=dict(Counter(r["host_outcome"] for r in samples)),
        guest_timestamp_outcomes=dict(Counter(r["guest_outcome"] for r in samples)),
        guest_stamped_runtime_resume=stats(
            [r["guest_resume_us"] for r in samples if r["guest_resume_us"] is not None]
        ),
        host_observation_delay=stats(
            [
                r["host_observation_delay_us"]
                for r in samples
                if r["host_observation_delay_us"] is not None
            ]
        ),
        host_actuation=stats(
            [r["host_us"] for r in samples if r["host_us"] is not None]
        ),
        runtime_resume_upper_bound=stats(
            [r["runtime_us"] for r in samples if r["runtime_us"] is not None]
        ),
        observation_interval=stats(
            [
                r["observation_interval_us"]
                for r in samples
                if r["observation_interval_us"] is not None
            ]
        ),
    )


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("root", type=Path)
    p.add_argument("--output-dir", type=Path)
    args = p.parse_args()
    runs = []
    samples = []
    for phase in sorted(
        args.root.glob(
            "rep-*/rate-*/hyperflux-memcached-x264/mini-colocation-memcached-x264/*/raw/phase_windows.json"
        )
    ):
        result, records = analyze(phase.parent.parent)
        runs.append(result)
        samples.extend(records)
    if not runs:
        p.error("no colocation snapshots found")
    output = args.output_dir or args.root
    output.mkdir(parents=True, exist_ok=True)
    result = dict(
        complete=all(run["complete"] for run in runs),
        quantile="nearest-rank: sorted[ceil(p*n)-1]",
        unit="microseconds",
        selection="actuation start and endpoint within measured LC-pressure phase",
        runs=runs,
        pooled=summarize(samples),
        by_recipient={
            str(vm): summarize([r for r in samples if r["recipient_vm_id"] == vm])
            for vm in sorted({r["recipient_vm_id"] for r in samples})
        },
    )
    (output / "core-transfer-summary.json").write_text(
        json.dumps(result, indent=2) + "\n"
    )
    if samples:
        with (output / "core-transfer-attempts.csv").open("w") as f:
            w = csv.DictWriter(f, fieldnames=list(samples[0]))
            w.writeheader()
            w.writerows(samples)
    print(json.dumps(result["pooled"], indent=2))


if __name__ == "__main__":
    main()
