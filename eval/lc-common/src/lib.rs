//! Arrival times and the per-request sample of the LC scenario workload
//! (`eval/scenarios/src/workloads/lc.rs`).
//!
//! * Arrival times: [`xorshift64`], [`next_unit`], [`poisson_intervals`].
//! * Per-request sample: [`RequestSample`].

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
}
