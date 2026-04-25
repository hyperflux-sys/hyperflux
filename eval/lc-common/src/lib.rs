//! Shared LC-microservice driver helpers.
//!
//! This crate is the single source-of-truth for arrival-process RNG,
//! latency percentile analysis, and the per-request telemetry sample
//! struct consumed by:
//!
//! * `hyperflux/hyperflux-vmm/tests/lc_pattern_a_driver.rs`
//! * `hyperflux/hyperflux-vmm/tests/lc_pattern_b_driver.rs`
//! * `eval/scenarios/src/workloads/lc.rs` (scenario adapter)
//!
//! Extracted from `hyperflux/hyperflux-vmm/tests/common/lc_workload.rs`
//! into this crate. Keeping the helpers in one crate prevents
//! cadence drift between the legacy smoke drivers and the scenario
//! runner — silent drift would be an analysis hazard for colocation
//! snapshots.
//!
//! ## What lives here
//!
//! * RNG + arrival-process generators: [`xorshift64`], [`next_unit`],
//!   [`poisson_intervals`], [`step_function_intervals`].
//! * Latency analysis: [`percentiles`], [`assert_slo`].
//! * Telemetry struct: [`RequestSample`] (carries `host_submit_tsc`
//!   for Pattern A).
//! * Small utility: [`unix_ts_seconds`].
//!
//! ## What does NOT live here
//!
//! * `write_artifact` + `results_dir` — test-side only; write to a
//!   hardcoded `/results/sliceN/*` path that is meaningless outside the
//!   `hyperflux-vmm` dev-test tree. Kept in `tests/common/lc_workload.rs`.
//! * Wire-protocol helpers — pattern-specific framing (40-byte reply
//!   for Pattern A, 56-byte reply for Pattern B). Stay with their
//!   respective test files.

#![forbid(unsafe_code)]
#![warn(missing_docs)]

use std::time::Duration;

// ---------------------------------------------------------------------
// RNG + arrival-process helpers
// ---------------------------------------------------------------------

/// xorshift64 step. Well-known constants (Marsaglia 2003). Advances
/// `state` in place and returns the new value.
pub fn xorshift64(state: &mut u64) -> u64 {
    let mut x = *state;
    x ^= x << 13;
    x ^= x >> 7;
    x ^= x << 17;
    *state = x;
    x
}

/// Uniform sample in (0, 1]. Shifts to guarantee nonzero so `ln(1-u)`
/// is always finite for callers using inverse-CDF sampling.
pub fn next_unit(state: &mut u64) -> f64 {
    // Take 53 bits for a full-precision f64 mantissa; add 1 in numerator
    // to exclude 0 and divide by 2^53 + 1 to map to (0, 1].
    let bits = xorshift64(state) >> 11; // 53 bits
    (bits as f64 + 1.0) / ((1u64 << 53) as f64 + 1.0)
}

/// Generate `count` Poisson inter-arrival intervals with mean rate
/// `mean_rate_hz`. Uses inverse-CDF sampling: `-ln(1 - u) / λ`.
///
/// # Panics
///
/// Panics if `mean_rate_hz` is non-positive.
pub fn poisson_intervals(mean_rate_hz: f64, count: usize, seed: u64) -> Vec<Duration> {
    assert!(mean_rate_hz > 0.0, "mean_rate_hz must be positive");
    let mut state = if seed == 0 {
        0xDEAD_BEEF_CAFE_F00D
    } else {
        seed
    };
    let mut out = Vec::with_capacity(count);
    for _ in 0..count {
        let u = next_unit(&mut state);
        let gap_s = -(1.0 - u).ln() / mean_rate_hz;
        out.push(Duration::from_secs_f64(gap_s));
    }
    out
}

/// Step-function arrival: `low_count` Poisson gaps at `rate_low_hz`,
/// then `high_count` gaps at `rate_high_hz`. Concatenated in phase order
/// so callers can split on `request_id <= low_count` for per-phase
/// analysis.
pub fn step_function_intervals(
    rate_low_hz: f64,
    rate_high_hz: f64,
    low_count: usize,
    high_count: usize,
    seed: u64,
) -> Vec<Duration> {
    let mut state = if seed == 0 {
        0xF00D_BABE_1234_5678
    } else {
        seed
    };
    let mut out = Vec::with_capacity(low_count + high_count);
    for _ in 0..low_count {
        let u = next_unit(&mut state);
        out.push(Duration::from_secs_f64(-(1.0 - u).ln() / rate_low_hz));
    }
    for _ in 0..high_count {
        let u = next_unit(&mut state);
        out.push(Duration::from_secs_f64(-(1.0 - u).ln() / rate_high_hz));
    }
    out
}

// ---------------------------------------------------------------------
// Latency analysis
// ---------------------------------------------------------------------

/// Compute percentiles via `floor(q * (n-1))` nearest-rank indexing.
/// Mutates `samples` (sorts in place). If empty, returns zeros for each
/// requested quantile.
pub fn percentiles(samples: &mut [u64], quantiles: &[f64]) -> Vec<u64> {
    if samples.is_empty() {
        return vec![0; quantiles.len()];
    }
    samples.sort_unstable();
    let n = samples.len();
    let mut out = Vec::with_capacity(quantiles.len());
    for &q in quantiles {
        let q_clamped = q.clamp(0.0, 1.0);
        let idx = (q_clamped * (n as f64 - 1.0)).floor() as usize;
        out.push(samples[idx.min(n - 1)]);
    }
    out
}

/// Asserts that the violation fraction over `samples` is ≤
/// `violation_fraction_max`, where a violation is a sample >
/// `slo_cycles`. Returns the observed violation fraction.
///
/// # Panics
///
/// Panics if `samples` is empty or the violation fraction exceeds
/// `violation_fraction_max`.
pub fn assert_slo(samples: &[u64], slo_cycles: u64, violation_fraction_max: f64) -> f64 {
    if samples.is_empty() {
        panic!("assert_slo: empty sample set");
    }
    let violations = samples.iter().filter(|c| **c > slo_cycles).count();
    let fraction = violations as f64 / samples.len() as f64;
    assert!(
        fraction <= violation_fraction_max,
        "SLO violated: {}/{} samples > {} cycles (fraction {:.4} > {:.4})",
        violations,
        samples.len(),
        slo_cycles,
        fraction,
        violation_fraction_max
    );
    fraction
}

// ---------------------------------------------------------------------
// Telemetry struct
// ---------------------------------------------------------------------

/// Single-request telemetry sample emitted by both Pattern A and
/// Pattern B drivers for the scenario runner.
///
/// TSC fields come from the guest reply; `host_submit_ns` and
/// `host_reply_recv_ns` are host-side `Instant` deltas (ns since
/// driver start) for coarse wall-clock context. `host_submit_tsc` is
/// the host `rdtsc` read immediately before the request write; it
/// becomes the driver-side `submit_tsc` field in the
/// emitted `WorkloadMetric` record.
///
/// `rtt_ns` is the host-wall-clock round-trip time measured by a
/// short-lived `Instant` captured immediately before the TCP write and
/// elapsed immediately after the reply read. It is intentionally kept
/// in the host-wall-clock domain and must NOT be derived from TSC
/// subtraction.
///
/// Host vs guest TSC do not share a clock domain, so
/// `accept_tsc - host_submit_tsc` is a spawn+schedule-delay proxy, not
/// an absolute cycle count.
#[derive(Debug, Clone, Copy)]
pub struct RequestSample {
    /// Client-side request id echoed back in the reply.
    pub request_id: u32,
    /// Guest TSC at the TCP accept() return.
    pub accept_tsc: u64,
    /// Guest TSC immediately before `synthetic_compute` entry.
    pub compute_start_tsc: u64,
    /// Guest TSC immediately after `synthetic_compute` exit.
    pub compute_end_tsc: u64,
    /// Guest TSC immediately before the reply `send`.
    pub reply_done_tsc: u64,
    /// Host `Instant::elapsed().as_nanos()` at submit (ns since driver start).
    pub host_submit_ns: u64,
    /// Host `Instant::elapsed().as_nanos()` at reply receive.
    pub host_reply_recv_ns: u64,
    /// Host `rdtsc` at submit. Feeds `WorkloadMetric.submit_tsc` per
    /// the Pattern A TSC mapping (row "submit_tsc").
    pub host_submit_tsc: u64,
    /// Host-wall-clock round-trip time in nanoseconds. Measured from a
    /// short-lived `Instant::now()` captured immediately before the TCP
    /// write to `elapsed()` immediately after the reply read. Feeds
    /// `WorkloadMetric.rtt_ns` directly — never derived from TSC.
    pub rtt_ns: u64,
}

// ---------------------------------------------------------------------
// Small utility
// ---------------------------------------------------------------------

/// Seconds since the Unix epoch (best-effort; returns 0 on clock skew).
/// Used by test drivers to build deterministic tag strings and by the
/// scenario adapter for similar reasons.
pub fn unix_ts_seconds() -> u64 {
    use std::time::{SystemTime, UNIX_EPOCH};
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_secs())
        .unwrap_or(0)
}

// ---------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn xorshift_is_deterministic() {
        let mut s1 = 42u64;
        let mut s2 = 42u64;
        assert_eq!(xorshift64(&mut s1), xorshift64(&mut s2));
        assert_eq!(xorshift64(&mut s1), xorshift64(&mut s2));
    }

    #[test]
    fn next_unit_in_open_unit_interval() {
        let mut s = 1u64;
        for _ in 0..10_000 {
            let u = next_unit(&mut s);
            assert!(u > 0.0, "next_unit produced 0: bug in inclusion shift");
            assert!(u <= 1.0, "next_unit produced >1.0: {}", u);
        }
    }

    #[test]
    fn poisson_count_matches() {
        let gaps = poisson_intervals(1000.0, 128, 7);
        assert_eq!(gaps.len(), 128);
    }

    #[test]
    fn step_function_count_matches() {
        let gaps = step_function_intervals(500.0, 5000.0, 64, 32, 7);
        assert_eq!(gaps.len(), 96);
    }

    #[test]
    fn percentiles_on_sorted_range() {
        let mut v: Vec<u64> = (0..=100).collect();
        let p = percentiles(&mut v, &[0.0, 0.5, 0.99, 1.0]);
        assert_eq!(p, vec![0, 50, 99, 100]);
    }

    #[test]
    fn percentiles_empty_returns_zeros() {
        let mut empty: Vec<u64> = Vec::new();
        let p = percentiles(&mut empty, &[0.5, 0.99]);
        assert_eq!(p, vec![0, 0]);
    }

    #[test]
    fn assert_slo_passes_when_all_below() {
        let samples = vec![100u64, 200, 300, 400];
        let frac = assert_slo(&samples, 1000, 0.0);
        assert_eq!(frac, 0.0);
    }

    #[test]
    #[should_panic(expected = "SLO violated")]
    fn assert_slo_panics_over_budget() {
        let samples = vec![100u64, 200, 2000, 3000];
        // 2 of 4 samples > 1000 → fraction 0.5 > max 0.1
        assert_slo(&samples, 1000, 0.1);
    }
}
