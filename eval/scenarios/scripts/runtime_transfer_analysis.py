"""Shared transfer identity, clock validation, statistics, and collection reporting.

No file I/O occurs on import. Both CLI reports use these definitions so that
runtime execution, host observation, and collection completeness stay distinct.
"""

from collections import Counter
import math
import statistics


def attempt_key(row):
    return (
        row.get("daemon_uuid"),
        row.get("recipient_incarnation"),
        row.get("recipient_vcpu"),
        row["token"],
        row["harvest_id"],
    )


def distribution(values):
    ordered = sorted(values)
    count = len(ordered)
    return {
        "count": count,
        "mean_us": statistics.mean(ordered) if count else None,
        "p50_us": ordered[math.ceil(0.5 * count) - 1] if count else None,
        "p99_us": ordered[math.ceil(0.99 * count) - 1] if count else None,
        "median_us": statistics.median(ordered) if count else None,
        "max_us": ordered[-1] if count else None,
    }


def observation_timing_valid(row):
    """Check host observation bounds independently of guest clock mapping."""
    fields = ("start_tsc", "observed_tsc", "last_unobserved_tsc", "host_tsc_khz")
    return (
        all(type(row.get(key)) is int for key in fields)
        and row["host_tsc_khz"] > 0
        and row["start_tsc"] <= row["last_unobserved_tsc"] <= row["observed_tsc"]
    )


def guest_endpoint(row):
    """Validate schema-2 guest clock evidence; old records remain observation-only."""
    if row.get("schema_version") != 2:
        return None, "missing_clock_mapping"
    if row.get("guest_clock_status") != "valid":
        return None, row.get("guest_clock_status", "missing_clock_mapping")
    keys = (
        "guest_resume_tsc_raw",
        "guest_to_host_tsc_offset",
        "guest_resume_host_tsc",
        "start_tsc",
        "observed_tsc",
        "host_tsc_khz",
    )
    if any(type(row.get(k)) is not int for k in keys) or row["host_tsc_khz"] <= 0:
        return None, "invalid_clock_mapping"
    mapped = (row["guest_resume_tsc_raw"] + row["guest_to_host_tsc_offset"]) % (1 << 64)
    if (
        mapped != row["guest_resume_host_tsc"]
        or not row["start_tsc"] <= mapped <= row["observed_tsc"]
    ):
        return None, "invalid_clock_mapping"
    return mapped, "valid"


def summarize(rows):
    attempts = {}
    dropped = 0
    write_errors = 0
    closed_daemons = set()
    observed_daemons = set()
    for row in rows:
        if row.get("kind") == "runtime_transfer_collection":
            dropped += row["dropped_records"]
            write_errors += row.get("write_errors", 0)
            closed_daemons.add(row.get("daemon_uuid"))
        if row.get("kind") != "runtime_transfer":
            continue
        observed_daemons.add(row.get("daemon_uuid"))
        key = attempt_key(row)
        entry = attempts.setdefault(key, [])
        entry.append(row)
    outcomes = Counter()
    end_to_end, host, host_all, gaps = [], [], [], []
    guest, observation_delay = [], []
    guest_outcomes = Counter()
    for records in attempts.values():
        terminal = [r for r in records if r["outcome"] != "started"]
        if len(terminal) != 1:
            outcomes["incomplete" if not terminal else "duplicate_terminal"] += 1
            continue
        r = terminal[0]
        outcome = r["outcome"]
        host_timing_valid = (
            isinstance(r.get("host_end_tsc"), int)
            and isinstance(r.get("start_tsc"), int)
            and isinstance(r.get("host_tsc_khz"), int)
            and r["host_tsc_khz"] > 0
            and r["host_end_tsc"] >= r["start_tsc"]
        )
        if host_timing_valid:
            host_all.append((r["host_end_tsc"] - r["start_tsc"]) * 1000 / r["host_tsc_khz"])
        if outcome == "observed":
            if not host_timing_valid or not observation_timing_valid(r):
                outcome = "invalid_timing"
            else:
                scale = 1000 / r["host_tsc_khz"]
                end_to_end.append((r["observed_tsc"] - r["start_tsc"]) * scale)
                host.append((r["host_end_tsc"] - r["start_tsc"]) * scale)
                gaps.append((r["observed_tsc"] - r["last_unobserved_tsc"]) * scale)
                mapped, clock_status = guest_endpoint(r)
                guest_outcomes[clock_status] += 1
                if mapped is not None:
                    guest.append((mapped - r["start_tsc"]) * scale)
                    observation_delay.append((r["observed_tsc"] - mapped) * scale)
        outcomes[outcome] += 1
    collection_closed = bool(closed_daemons) and observed_daemons <= closed_daemons
    return {
        "endpoint": "guest_runtime_resume",
        "attempts_retained": len(attempts),
        "outcomes": dict(outcomes),
        "dropped_records": dropped,
        "write_errors": write_errors,
        "collection_closed": collection_closed,
        "complete": collection_closed
        and dropped == 0
        and write_errors == 0
        and not outcomes["invalid_timing"]
        and not outcomes["incomplete"]
        and not outcomes["duplicate_terminal"],
        "guest_timestamp_outcomes": dict(guest_outcomes),
        "guest_stamped_runtime_resume": distribution(guest),
        "host_observation_delay": distribution(observation_delay),
        "host_observed_runtime_resume_upper_bound": distribution(end_to_end),
        "host_actuation": distribution(host),
        "host_actuation_all_terminal_attempts": distribution(host_all),
        "observation_interval": distribution(gaps),
    }
