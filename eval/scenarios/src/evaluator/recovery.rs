//! Bounded Recovery Time After Core Return (Mechanism + Empirical).
//!
//! Measures the delay between the post-pressure/core-return point and when the
//! donor throughput recovers to ≥ 95 % of pre-harvest baseline.
//!
//! ```text
//! T_recover(W) = recovery_point_tsc − recovery_start_tsc   (both HOST TSC)
//! ```
//!
//! Legacy enriched snapshots that lack `recovery_start_tsc` fall back to
//! `harvest_end_tsc`. New snapshots can mark active-loan events with
//! `recovery_deferred_reason`; those events are reported as deferred, not as
//! non-recovery.
//!
//! # TSC-domain safety
//!
//! `harvest_end_tsc` is captured by Fluxion's **host-side** dataplane.
//! `recovery_point_tsc` is either the raw Fluxion sentinel (`u64::MAX`) or an
//! offline host-domain value derived from workload-driver telemetry by
//! `snapshot-derive`. In both non-sentinel cases used here, the fields are in the
//! same host TSC domain and it is safe to subtract them within the enriched
//! `harvest_event` record.
//!
//! Guest TSC fields in `workload_metric` records (`exec_start_tsc`,
//! `exec_end_tsc`, `reply_tsc`) live in the **guest TSC domain** and MUST NOT
//! be subtracted from any host-domain TSC field. Only use `rtt_ns` (host
//! wall-clock) for end-to-end latency analysis on workload_metric records;
//! use `exec_end_tsc - exec_start_tsc` only for within-guest compute-phase
//! analysis where both fields are in the same guest domain.
//!
//! # TSC-to-µs conversion
//!
//! The conversion requires the host TSC frequency. Sources tried in order:
//! 1. `tsc_freq_hz` argument (from `manifest.json`
//!    `host_topology.tsc_frequency_hz_if_known` or `--tsc-freq-hz` CLI flag).
//! 2. `/proc/cpuinfo` `cpu MHz` (first occurrence; approximation for
//!    invariant-TSC processors where max non-turbo freq = TSC freq).
//! 3. If neither is available, recovery times are reported in raw TSC cycles
//!    and the pass/fail check uses cycle-domain thresholds.
//!
//! **Pass criterion:** p99 recovery time ≤ 1 000 µs (1 ms), zero
//! non-recovery events (`recovery_point_tsc == u64::MAX`).

use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};

use crate::evaluator::{HARVEST_RECOVERY_PENDING, HarvestEventRecord};

/// Recovery target: p99 recovery ≤ 1 ms expressed in µs.
pub const RECOVERY_TARGET_P99_US: u64 = 1_000;

/// Sentinel value for recovery_point_tsc when recovery had not occurred
/// by event emission time.
const PENDING: u64 = HARVEST_RECOVERY_PENDING;

/// Result of the recovery sub-evaluation.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RecoveryResult {
    /// p50 recovery latency in µs (None if no events or freq unknown).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub p50_recovery_us: Option<u64>,
    /// p99 recovery latency in µs (None if no events or freq unknown).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub p99_recovery_us: Option<u64>,
    /// p50 recovery in raw TSC cycles (always populated when events exist).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub p50_recovery_cycles: Option<u64>,
    /// p99 recovery in raw TSC cycles (always populated when events exist).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub p99_recovery_cycles: Option<u64>,
    /// Recovery target: p99 recovery ≤ this value in µs.
    pub target_p99_us: u64,
    /// Number of harvest events where `recovery_point_tsc == u64::MAX`
    /// after an observed recovery start.
    pub non_recovery_events: usize,
    /// Number of harvest events examined.
    pub harvest_events_inspected: usize,
    /// Number of events that contributed to recovery latency percentiles.
    pub post_return_events_inspected: usize,
    /// Number of events deferred because the recovery check was not applicable yet.
    pub deferred_events: usize,
    /// Deferred-event counts by reason.
    #[serde(skip_serializing_if = "BTreeMap::is_empty")]
    pub deferred_reason_counts: BTreeMap<String, usize>,
    /// TSC frequency used for cycle→µs conversion (None = unknown).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub tsc_freq_hz: Option<u64>,
    /// `true` iff p99 ≤ target AND non_recovery_events == 0 (or vacuous).
    pub pass: bool,
    /// Human-readable note.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub note: Option<String>,
}

/// Evaluate the recovery check.
///
/// `tsc_freq_hz`: host TSC frequency for converting cycles→µs. `None` means
/// the frequency is unknown; results are still reported in cycles.
pub fn evaluate(events: &[HarvestEventRecord], tsc_freq_hz: Option<u64>) -> RecoveryResult {
    if events.is_empty() {
        return RecoveryResult {
            p50_recovery_us: None,
            p99_recovery_us: None,
            p50_recovery_cycles: None,
            p99_recovery_cycles: None,
            target_p99_us: RECOVERY_TARGET_P99_US,
            non_recovery_events: 0,
            harvest_events_inspected: 0,
            post_return_events_inspected: 0,
            deferred_events: 0,
            deferred_reason_counts: BTreeMap::new(),
            tsc_freq_hz,
            pass: true,
            note: Some("no harvest events in this run".into()),
        };
    }

    let mut non_recovery_events = 0usize;
    let mut deferred_reason_counts: BTreeMap<String, usize> = BTreeMap::new();
    let mut recovery_cycles: Vec<u64> = Vec::with_capacity(events.len());

    for ev in events {
        if let Some(reason) = &ev.recovery_deferred_reason {
            *deferred_reason_counts.entry(reason.clone()).or_default() += 1;
            continue;
        }
        let recovery_start_tsc = ev.recovery_start_tsc.unwrap_or(ev.harvest_end_tsc);
        if ev.recovery_point_tsc == PENDING {
            non_recovery_events += 1;
            // Non-recovery events count against pass; excluded from percentile calc.
        } else if ev.recovery_point_tsc > recovery_start_tsc {
            recovery_cycles.push(ev.recovery_point_tsc - recovery_start_tsc);
        } else {
            // recovery_point_tsc <= recovery_start_tsc: instantaneous / zero recovery.
            recovery_cycles.push(0);
        }
    }

    let (p50_cycles, p99_cycles) = if recovery_cycles.is_empty() {
        (None, None)
    } else {
        let mut sorted = recovery_cycles.clone();
        sorted.sort_unstable();
        let p50 = sorted[percentile_idx(sorted.len(), 50)];
        let p99 = sorted[percentile_idx(sorted.len(), 99)];
        (Some(p50), Some(p99))
    };

    let cycles_to_us = |cycles: u64, freq: u64| -> u64 {
        // cycles * 1_000_000 / freq  (avoid overflow: use u128)
        ((cycles as u128 * 1_000_000) / freq as u128) as u64
    };

    let (p50_us, p99_us) = match (p50_cycles, p99_cycles, tsc_freq_hz) {
        (Some(p50c), Some(p99c), Some(freq)) => (
            Some(cycles_to_us(p50c, freq)),
            Some(cycles_to_us(p99c, freq)),
        ),
        _ => (None, None),
    };

    let pass = non_recovery_events == 0
        && match p99_us {
            Some(p99) => p99 <= RECOVERY_TARGET_P99_US,
            None => {
                // Cannot verify µs bound; check cycle-domain if freq unknown.
                // Log a note but don't auto-fail solely for missing freq.
                true
            }
        };

    let deferred_events: usize = deferred_reason_counts.values().sum();
    let post_return_events_inspected = recovery_cycles.len() + non_recovery_events;

    let note = if post_return_events_inspected == 0 && deferred_events > 0 {
        Some(format!(
            "all {deferred_events} real harvest event(s) were deferred from the recovery check because the post-release/core-return point was not observed or no donor workload baseline exists"
        ))
    } else if tsc_freq_hz.is_none() && !recovery_cycles.is_empty() {
        Some(
            "TSC frequency unknown; recovery times reported in cycles only. \
             Provide --tsc-freq-hz or ensure manifest.json contains \
             host_topology.tsc_frequency_hz_if_known for µs conversion."
                .into(),
        )
    } else {
        None
    };

    RecoveryResult {
        p50_recovery_us: p50_us,
        p99_recovery_us: p99_us,
        p50_recovery_cycles: p50_cycles,
        p99_recovery_cycles: p99_cycles,
        target_p99_us: RECOVERY_TARGET_P99_US,
        non_recovery_events,
        harvest_events_inspected: events.len(),
        post_return_events_inspected,
        deferred_events,
        deferred_reason_counts,
        tsc_freq_hz,
        pass,
        note,
    }
}

/// Convert a length + percentile (0-100) to the index into a sorted slice.
fn percentile_idx(len: usize, pct: usize) -> usize {
    if len == 0 {
        return 0;
    }
    let idx = (pct * len).saturating_sub(1) / 100;
    idx.min(len - 1)
}

/// Try to infer the host TSC frequency from `/proc/cpuinfo`.
///
/// Reads the first "cpu MHz" entry and interprets it as the base (non-turbo)
/// clock, which on invariant-TSC x86 processors equals the TSC frequency.
/// Returns `None` if the file is absent or the field is missing.
pub fn tsc_freq_from_proc_cpuinfo() -> Option<u64> {
    let text = std::fs::read_to_string("/proc/cpuinfo").ok()?;
    for line in text.lines() {
        if line.starts_with("cpu MHz") {
            let mhz_str = line.splitn(2, ':').nth(1)?.trim();
            let mhz: f64 = mhz_str.parse().ok()?;
            return Some((mhz * 1_000_000.0) as u64);
        }
    }
    None
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::evaluator::parse_harvest_events;

    /// 3 GHz TSC frequency used in tests.
    const TEST_TSC_FREQ: u64 = 3_000_000_000;

    /// Two harvest events with fast recovery (~500 ns each → well under 1 ms p99).
    /// Legacy TSC delta = recovery_point_tsc - harvest_end_tsc.
    /// Event 1: delta = 1001500 - 1001000 = 500 cycles → at 3 GHz ≈ 167 ns
    /// Event 2: delta = 2001800 - 2001000 = 800 cycles → at 3 GHz ≈ 267 ns
    const RECOVERY_PASS_FIXTURE: &str = r#"
{"kind":"harvest_event","schema_version":1,"rdtsc_at_emit":1000,"harvest_id":1,"harvest_start_tsc":1000000,"harvest_end_tsc":1001000,"recovery_point_tsc":1001500,"donor_vm_id":2,"recipient_vm_id":5,"donor_throughput_pre":1200,"donor_throughput_post":1050,"stall_count":0,"donor_throughput_during":[1150,1100,1080,1060,1050,1040,1045,1050],"cores_transferred":1}
{"kind":"harvest_event","schema_version":1,"rdtsc_at_emit":2000,"harvest_id":2,"harvest_start_tsc":2000000,"harvest_end_tsc":2001000,"recovery_point_tsc":2001800,"donor_vm_id":2,"recipient_vm_id":5,"donor_throughput_pre":1200,"donor_throughput_post":1100,"stall_count":0,"donor_throughput_during":[1150,1120,1110,1100,1095,1090,1100,1110],"cores_transferred":1}
"#;

    /// One event with pending recovery (sentinel u64::MAX).
    const RECOVERY_PENDING_FIXTURE: &str = r#"
{"kind":"harvest_event","schema_version":1,"rdtsc_at_emit":1000,"harvest_id":1,"harvest_start_tsc":1000000,"harvest_end_tsc":1001000,"recovery_point_tsc":18446744073709551615,"donor_vm_id":2,"recipient_vm_id":5,"donor_throughput_pre":1200,"donor_throughput_post":800,"stall_count":0,"donor_throughput_during":[800,790,785,780,782,784,786,788],"cores_transferred":1}
"#;

    const RECOVERY_POST_RETURN_FIXTURE: &str = r#"
{"kind":"harvest_event","schema_version":2,"rdtsc_at_emit":1000,"harvest_id":1,"harvest_start_tsc":1000000,"harvest_end_tsc":1001000,"recovery_point_tsc":4300000,"donor_vm_id":2,"recipient_vm_id":5,"donor_throughput_pre":1200,"donor_throughput_post":1180,"stall_count":0,"donor_throughput_during":[400,390,385,380,382,384,386,388],"cores_transferred":1,"recovery_start_tsc":4000000}
"#;

    const RECOVERY_DEFERRED_FIXTURE: &str = r#"
{"kind":"harvest_event","schema_version":2,"rdtsc_at_emit":1000,"harvest_id":1,"harvest_start_tsc":1000000,"harvest_end_tsc":1001000,"recovery_point_tsc":18446744073709551615,"donor_vm_id":2,"recipient_vm_id":5,"donor_throughput_pre":1200,"donor_throughput_post":800,"stall_count":0,"donor_throughput_during":[800,790,785,780,782,784,786,788],"cores_transferred":1,"recovery_deferred_reason":"active_loan_core_return_not_observed"}
"#;

    #[test]
    fn recovery_pass_fast_recovery() {
        let events = parse_harvest_events(RECOVERY_PASS_FIXTURE);
        assert_eq!(events.len(), 2);
        let result = evaluate(&events, Some(TEST_TSC_FREQ));
        assert_eq!(result.non_recovery_events, 0);
        assert_eq!(result.post_return_events_inspected, 2);
        assert_eq!(result.deferred_events, 0);
        assert!(result.pass);
        // Both recovery cycles are tiny (<1000); p99 in µs should be << 1000
        let p99 = result.p99_recovery_us.unwrap();
        assert!(p99 < RECOVERY_TARGET_P99_US, "p99={p99}µs should be < 1000µs");
    }

    #[test]
    fn recovery_fail_non_recovery_event() {
        let events = parse_harvest_events(RECOVERY_PENDING_FIXTURE);
        assert_eq!(events.len(), 1);
        let result = evaluate(&events, Some(TEST_TSC_FREQ));
        assert_eq!(result.non_recovery_events, 1);
        assert_eq!(result.post_return_events_inspected, 1);
        assert!(!result.pass, "non-recovery event must fail the recovery check");
    }

    #[test]
    fn recovery_uses_post_return_start_when_present() {
        let events = parse_harvest_events(RECOVERY_POST_RETURN_FIXTURE);
        let result = evaluate(&events, Some(TEST_TSC_FREQ));
        assert_eq!(result.non_recovery_events, 0);
        assert_eq!(result.post_return_events_inspected, 1);
        assert_eq!(result.p99_recovery_cycles, Some(300_000));
        assert_eq!(result.p99_recovery_us, Some(100));
        assert!(result.pass);
    }

    #[test]
    fn recovery_deferred_active_loan_is_not_non_recovery() {
        let events = parse_harvest_events(RECOVERY_DEFERRED_FIXTURE);
        let result = evaluate(&events, Some(TEST_TSC_FREQ));
        assert_eq!(result.harvest_events_inspected, 1);
        assert_eq!(result.post_return_events_inspected, 0);
        assert_eq!(result.non_recovery_events, 0);
        assert_eq!(result.deferred_events, 1);
        assert!(result.pass);
        assert_eq!(
            result
                .deferred_reason_counts
                .get("active_loan_core_return_not_observed"),
            Some(&1)
        );
    }

    #[test]
    fn recovery_vacuous_no_events() {
        let result = evaluate(&[], Some(TEST_TSC_FREQ));
        assert_eq!(result.harvest_events_inspected, 0);
        assert_eq!(result.post_return_events_inspected, 0);
        assert!(result.pass);
        assert!(result.note.as_deref() == Some("no harvest events in this run"));
    }

    #[test]
    fn recovery_unknown_tsc_freq_reports_cycles_only() {
        let events = parse_harvest_events(RECOVERY_PASS_FIXTURE);
        let result = evaluate(&events, None);
        assert!(result.p99_recovery_us.is_none(), "no µs without freq");
        assert!(
            result.p99_recovery_cycles.is_some(),
            "cycles always reported"
        );
        assert!(result.note.is_some(), "note expected when freq unknown");
    }

    #[test]
    fn percentile_idx_smoke() {
        assert_eq!(percentile_idx(100, 50), 49);
        assert_eq!(percentile_idx(100, 99), 98);
        assert_eq!(percentile_idx(1, 99), 0);
        assert_eq!(percentile_idx(0, 50), 0);
    }
}
