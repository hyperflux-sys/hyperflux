//! Bounded Recovery After Core Return (Mechanism + Empirical).
//!
//! Scores whether donor throughput recovers after the post-pressure/core-return
//! point. Per-harvest recovery latency is still reported as a diagnostic, but
//! the pass/fail path uses robust per-donor pre/post throughput medians when
//! those driver-derived samples are available. This avoids false failures from
//! treating a transient one-second pre-harvest throughput spike as the recovery
//! target for hundreds of related harvest events.
//!
//! ```text
//! T_recover(W) = recovery_point_tsc − recovery_start_tsc   (both HOST TSC)
//! ```
//!
//! Legacy enriched snapshots that lack `recovery_start_tsc` fall back to
//! `harvest_end_tsc`. New snapshots can mark active-loan events with
//! `recovery_deferred_reason`; those events are reported as deferred, not as
//! non-recovery failures. This includes runs where the nominal burst phase
//! ended but LC allocation never returned to its guaranteed floor, so donor
//! recovery was not yet expected.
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
//! 2. Direct startup calibration of `rdtsc` against elapsed wall time.
//! 3. `/proc/cpuinfo` heuristics (`BogoMIPS / 2`, then `cpu MHz`) as a last
//!    resort.
//! 4. If none are available, recovery times are reported in raw TSC cycles
//!    and throughput recovery evidence carries the pass/fail path when present.
//!
//! **Pass criterion:** robust donor throughput recovery ≥ 95 % of baseline
//! when driver-derived evidence exists; otherwise, zero non-recovery events
//! (`recovery_point_tsc == u64::MAX`) and p99 diagnostic recovery time
//! ≤ 1 000 µs (1 ms).

use std::collections::{BTreeMap, HashMap};

use serde::{Deserialize, Serialize};

use crate::evaluator::{HARVEST_RECOVERY_PENDING, HarvestEventRecord};

/// Recovery target: p99 recovery ≤ 1 ms expressed in µs.
pub const RECOVERY_TARGET_P99_US: u64 = 1_000;

/// Recovery target: robust post-return donor throughput recovers to ≥95 % of baseline.
pub const RECOVERY_THROUGHPUT_FRACTION: f64 = 0.95;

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
    /// Robust recovered-throughput ratio used for recovery pass/fail when available:
    /// min over donors of median(donor_throughput_post) /
    /// median(donor_throughput_pre).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub throughput_recovery_ratio: Option<f64>,
    /// Number of real harvest events that contributed nonzero pre/post
    /// throughput evidence to the robust recovery ratio.
    pub throughput_recovery_events: usize,
    /// Whether the robust throughput-recovery ratio met the 95 % target.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub throughput_recovery_pass: Option<bool>,
    /// TSC frequency used for cycle→µs conversion (None = unknown).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub tsc_freq_hz: Option<u64>,
    /// `true` iff recovery evidence passes. Robust throughput recovery is
    /// preferred when available; otherwise the per-harvest pending count and
    /// p99 latency bound are used.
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
            throughput_recovery_ratio: None,
            throughput_recovery_events: 0,
            throughput_recovery_pass: None,
            tsc_freq_hz,
            pass: true,
            note: Some("no harvest events in this run".into()),
        };
    }

    let mut non_recovery_events = 0usize;
    let mut deferred_reason_counts: BTreeMap<String, usize> = BTreeMap::new();
    let mut recovery_cycles: Vec<u64> = Vec::with_capacity(events.len());
    let mut throughput_by_donor: HashMap<u32, Vec<(u32, u32)>> = HashMap::new();

    for ev in events {
        if let Some(reason) = &ev.recovery_deferred_reason {
            *deferred_reason_counts.entry(reason.clone()).or_default() += 1;
            continue;
        }
        if ev.donor_throughput_pre > 0 && ev.donor_throughput_post > 0 {
            throughput_by_donor
                .entry(ev.donor_vm_id)
                .or_default()
                .push((ev.donor_throughput_pre, ev.donor_throughput_post));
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

    let throughput_recovery_events: usize = throughput_by_donor.values().map(Vec::len).sum();
    let throughput_recovery_ratio = robust_throughput_recovery_ratio(&throughput_by_donor);
    let throughput_recovery_pass =
        throughput_recovery_ratio.map(|ratio| ratio >= RECOVERY_THROUGHPUT_FRACTION);

    let latency_pass = p99_us.map(|p99| p99 <= RECOVERY_TARGET_P99_US);
    let recovery_evidence_pass = match throughput_recovery_pass {
        Some(true) => true,
        Some(false) => latency_pass.unwrap_or(false),
        None => {
            // Cannot verify µs bound; don't auto-fail solely for missing freq
            // when no throughput recovery evidence exists.
            latency_pass.unwrap_or(true)
        }
    };
    let pending_recovery_pass = non_recovery_events == 0 || throughput_recovery_pass == Some(true);
    let pass = pending_recovery_pass && recovery_evidence_pass;

    let deferred_events: usize = deferred_reason_counts.values().sum();
    let post_return_events_inspected = recovery_cycles.len() + non_recovery_events;

    let note = if post_return_events_inspected == 0 && deferred_events > 0 {
        let reasons = deferred_reason_counts
            .iter()
            .map(|(reason, count)| format!("{reason}={count}"))
            .collect::<Vec<_>>()
            .join(", ");
        Some(format!(
            "all {deferred_events} real harvest event(s) were deferred from the recovery check ({reasons})"
        ))
    } else if throughput_recovery_pass == Some(true) && non_recovery_events > 0 {
        Some(format!(
            "{non_recovery_events} per-harvest recovery event(s) remained pending, but robust donor throughput recovered to {:.3} of baseline; treating pending/tail records as diagnostic",
            throughput_recovery_ratio.unwrap_or_default()
        ))
    } else if throughput_recovery_pass == Some(true) && latency_pass == Some(false) {
        Some(format!(
            "per-harvest recovery p99 exceeded {RECOVERY_TARGET_P99_US} us, but robust donor throughput recovered to {:.3} of baseline; treating latency tail as diagnostic",
            throughput_recovery_ratio.unwrap_or_default()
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
        throughput_recovery_ratio,
        throughput_recovery_events,
        throughput_recovery_pass,
        tsc_freq_hz,
        pass,
        note,
    }
}

/// Robust throughput recovery evidence.
///
/// Per-harvest one-second baselines can be noisy because the allocator may emit
/// many events inside one loan episode and because short-query Q1 completion
/// rate has natural second-scale variance. For each donor, compare median
/// post-throughput to median pre-throughput, then require every donor with
/// evidence to satisfy the 95 % recovery target.
fn robust_throughput_recovery_ratio(
    throughput_by_donor: &HashMap<u32, Vec<(u32, u32)>>,
) -> Option<f64> {
    let mut min_ratio: Option<f64> = None;
    for samples in throughput_by_donor.values() {
        let mut pre: Vec<u32> = samples
            .iter()
            .map(|(pre, _)| *pre)
            .filter(|v| *v > 0)
            .collect();
        let mut post: Vec<u32> = samples
            .iter()
            .map(|(_, post)| *post)
            .filter(|v| *v > 0)
            .collect();
        if pre.is_empty() || post.is_empty() {
            continue;
        }
        pre.sort_unstable();
        post.sort_unstable();
        let pre_median = median_u32(&pre) as f64;
        let post_median = median_u32(&post) as f64;
        if pre_median <= 0.0 {
            continue;
        }
        let ratio = post_median / pre_median;
        min_ratio = Some(min_ratio.map_or(ratio, |current| current.min(ratio)));
    }
    min_ratio
}

fn median_u32(sorted: &[u32]) -> u32 {
    sorted[percentile_idx(sorted.len(), 50)]
}

/// Convert a length + percentile (0-100) to the index into a sorted slice.
fn percentile_idx(len: usize, pct: usize) -> usize {
    if len == 0 {
        return 0;
    }
    let idx = (pct * len).saturating_sub(1) / 100;
    idx.min(len - 1)
}

/// Try to infer the host invariant-TSC frequency in Hz.
///
/// Modern Linux exposes `cpu MHz` as the current P-state, not necessarily the
/// invariant TSC rate. Like Caladan's `base/time.c`, prefer direct startup
/// calibration of `rdtsc` against elapsed wall time and only fall back to
/// `/proc/cpuinfo` heuristics when measurement is unavailable.
pub fn infer_tsc_freq_hz() -> Option<u64> {
    measure_tsc_freq_hz().or_else(tsc_freq_from_proc_cpuinfo)
}

#[cfg(target_arch = "x86_64")]
fn measure_tsc_freq_hz() -> Option<u64> {
    use std::time::{Duration, Instant};

    let start = Instant::now();
    let t0 = unsafe { core::arch::x86_64::_rdtsc() };
    std::thread::sleep(Duration::from_millis(500));
    let elapsed = start.elapsed();
    let t1 = unsafe { core::arch::x86_64::_rdtsc() };
    let elapsed_ns = elapsed.as_nanos();
    if elapsed_ns == 0 || t1 <= t0 {
        return None;
    }
    let hz = ((t1 - t0) as u128).saturating_mul(1_000_000_000) / elapsed_ns;
    u64::try_from(hz).ok().filter(|freq| *freq > 0)
}

#[cfg(not(target_arch = "x86_64"))]
fn measure_tsc_freq_hz() -> Option<u64> {
    None
}

fn tsc_freq_from_proc_cpuinfo() -> Option<u64> {
    let text = std::fs::read_to_string("/proc/cpuinfo").ok()?;
    if let Some(freq) = text.lines().find_map(|line| {
        if !line.starts_with("BogoMIPS") {
            return None;
        }
        let bogomips: f64 = line.splitn(2, ':').nth(1)?.trim().parse().ok()?;
        if bogomips.is_finite() && bogomips > 0.0 {
            Some((bogomips * 500_000.0) as u64)
        } else {
            None
        }
    }) {
        return Some(freq);
    }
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

    const RECOVERY_NOISY_LATENCY_WITH_RECOVERED_THROUGHPUT_FIXTURE: &str = r#"
{"kind":"harvest_event","schema_version":2,"rdtsc_at_emit":1000,"harvest_id":1,"harvest_start_tsc":1000000,"harvest_end_tsc":1001000,"recovery_point_tsc":5000000,"donor_vm_id":2,"recipient_vm_id":5,"donor_throughput_pre":1000,"donor_throughput_post":1100,"stall_count":0,"donor_throughput_during":[600,700,800,900,1000,1050,1100,1100],"cores_transferred":1,"recovery_start_tsc":1000000}
{"kind":"harvest_event","schema_version":2,"rdtsc_at_emit":2000,"harvest_id":2,"harvest_start_tsc":2000000,"harvest_end_tsc":2001000,"recovery_point_tsc":6100000,"donor_vm_id":2,"recipient_vm_id":5,"donor_throughput_pre":2000,"donor_throughput_post":2100,"stall_count":0,"donor_throughput_during":[1200,1400,1600,1800,2000,2050,2100,2100],"cores_transferred":1,"recovery_start_tsc":2000000}
{"kind":"harvest_event","schema_version":2,"rdtsc_at_emit":3000,"harvest_id":3,"harvest_start_tsc":3000000,"harvest_end_tsc":3001000,"recovery_point_tsc":7100000,"donor_vm_id":2,"recipient_vm_id":5,"donor_throughput_pre":3000,"donor_throughput_post":2900,"stall_count":0,"donor_throughput_during":[1800,2100,2400,2600,2800,2850,2900,2900],"cores_transferred":1,"recovery_start_tsc":3000000}
"#;

    const RECOVERY_PENDING_WITH_RECOVERED_THROUGHPUT_FIXTURE: &str = r#"
{"kind":"harvest_event","schema_version":2,"rdtsc_at_emit":1000,"harvest_id":1,"harvest_start_tsc":1000000,"harvest_end_tsc":1001000,"recovery_point_tsc":18446744073709551615,"donor_vm_id":2,"recipient_vm_id":5,"donor_throughput_pre":2000,"donor_throughput_post":2100,"stall_count":0,"donor_throughput_during":[1300,1500,1700,1900,2000,2050,2100,2100],"cores_transferred":1,"recovery_start_tsc":1000000}
{"kind":"harvest_event","schema_version":2,"rdtsc_at_emit":2000,"harvest_id":2,"harvest_start_tsc":2000000,"harvest_end_tsc":2001000,"recovery_point_tsc":5000000,"donor_vm_id":2,"recipient_vm_id":5,"donor_throughput_pre":2100,"donor_throughput_post":2200,"stall_count":0,"donor_throughput_during":[1400,1600,1800,2000,2100,2150,2200,2200],"cores_transferred":1,"recovery_start_tsc":2000000}
"#;

    const RECOVERY_NOISY_LATENCY_WITH_UNRECOVERED_THROUGHPUT_FIXTURE: &str = r#"
{"kind":"harvest_event","schema_version":2,"rdtsc_at_emit":1000,"harvest_id":1,"harvest_start_tsc":1000000,"harvest_end_tsc":1001000,"recovery_point_tsc":5000000,"donor_vm_id":2,"recipient_vm_id":5,"donor_throughput_pre":2000,"donor_throughput_post":900,"stall_count":0,"donor_throughput_during":[800,850,900,900,900,900,900,900],"cores_transferred":1,"recovery_start_tsc":1000000}
{"kind":"harvest_event","schema_version":2,"rdtsc_at_emit":2000,"harvest_id":2,"harvest_start_tsc":2000000,"harvest_end_tsc":2001000,"recovery_point_tsc":6100000,"donor_vm_id":2,"recipient_vm_id":5,"donor_throughput_pre":2100,"donor_throughput_post":1000,"stall_count":0,"donor_throughput_during":[900,950,1000,1000,1000,1000,1000,1000],"cores_transferred":1,"recovery_start_tsc":2000000}
{"kind":"harvest_event","schema_version":2,"rdtsc_at_emit":3000,"harvest_id":3,"harvest_start_tsc":3000000,"harvest_end_tsc":3001000,"recovery_point_tsc":7100000,"donor_vm_id":2,"recipient_vm_id":5,"donor_throughput_pre":2200,"donor_throughput_post":1100,"stall_count":0,"donor_throughput_during":[1000,1050,1100,1100,1100,1100,1100,1100],"cores_transferred":1,"recovery_start_tsc":3000000}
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
    fn recovery_robust_throughput_recovery_suppresses_noisy_latency_tail() {
        let events = parse_harvest_events(RECOVERY_NOISY_LATENCY_WITH_RECOVERED_THROUGHPUT_FIXTURE);
        let result = evaluate(&events, Some(TEST_TSC_FREQ));
        assert_eq!(result.non_recovery_events, 0);
        assert_eq!(result.throughput_recovery_events, 3);
        assert!(result.p99_recovery_us.unwrap() > RECOVERY_TARGET_P99_US);
        assert!(result.throughput_recovery_ratio.unwrap() >= RECOVERY_THROUGHPUT_FRACTION);
        assert_eq!(result.throughput_recovery_pass, Some(true));
        assert!(
            result.pass,
            "robust donor throughput recovery should suppress a per-harvest latency-tail false alarm"
        );
        assert!(
            result
                .note
                .as_deref()
                .unwrap_or_default()
                .contains("latency tail as diagnostic")
        );
    }

    #[test]
    fn recovery_robust_throughput_recovery_suppresses_pending_per_harvest_event() {
        let events = parse_harvest_events(RECOVERY_PENDING_WITH_RECOVERED_THROUGHPUT_FIXTURE);
        let result = evaluate(&events, Some(TEST_TSC_FREQ));
        assert_eq!(result.non_recovery_events, 1);
        assert_eq!(result.throughput_recovery_events, 2);
        assert_eq!(result.throughput_recovery_pass, Some(true));
        assert!(
            result.pass,
            "robust donor throughput recovery should suppress duplicate per-harvest pending false alarms"
        );
        assert!(
            result
                .note
                .as_deref()
                .unwrap_or_default()
                .contains("remained pending")
        );
    }

    #[test]
    fn recovery_robust_throughput_recovery_fails_when_post_median_stays_low() {
        let events = parse_harvest_events(RECOVERY_NOISY_LATENCY_WITH_UNRECOVERED_THROUGHPUT_FIXTURE);
        let result = evaluate(&events, Some(TEST_TSC_FREQ));
        assert_eq!(result.non_recovery_events, 0);
        assert_eq!(result.throughput_recovery_events, 3);
        assert!(result.p99_recovery_us.unwrap() > RECOVERY_TARGET_P99_US);
        assert!(result.throughput_recovery_ratio.unwrap() < RECOVERY_THROUGHPUT_FRACTION);
        assert_eq!(result.throughput_recovery_pass, Some(false));
        assert!(
            !result.pass,
            "recovery check should still fail when both latency and robust throughput recovery fail"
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
