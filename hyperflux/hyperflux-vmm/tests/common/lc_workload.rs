//! Shared workload-driver helpers for LC-microservice integration tests.
//!
//! ## What lives here (shared across Pattern A, Pattern B, …)
//!
//! - RNG + arrival-process generators: `xorshift64`, `next_unit`,
//!   `poisson_intervals`, `step_function_intervals`
//! - Latency analysis: `percentiles`, `assert_slo`
//! - Telemetry struct: `RequestSample`
//! - Artifact I/O: `write_artifact` (hand-rolled JSON, no extra deps)
//!
//! ## What does NOT live here (pattern-specific)
//!
//! Wire-protocol helpers (`send_one_request`, `send_shutdown_sentinel`,
//! `run_pattern_a_workload`) depend on Pattern A's specific framing
//! (8-byte request header, 40-byte reply). Pattern B will use a different
//! connection model (persistent worker-pool connections), so those helpers
//! live in their respective test files.  If the wire protocol converges
//! across patterns in the future, move the shared send helpers here.
//!
//! Test scaffolding (`spawn_task`, `recv_task`, `connect_any_with_timeout`,
//! `normalize_host_affinity`) is also pattern-specific and stays in the
//! individual test files.

#![allow(dead_code)]

use std::fs;
use std::io::Write;
use std::path::PathBuf;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

// -----------------------------------------------------------------------
// RNG + arrival-process helpers
// -----------------------------------------------------------------------

/// xorshift64 step. Well-known constants (Marsaglia 2003).
pub fn xorshift64(state: &mut u64) -> u64 {
    let mut x = *state;
    x ^= x << 13;
    x ^= x >> 7;
    x ^= x << 17;
    *state = x;
    x
}

/// Uniform sample in (0, 1). We shift to guarantee nonzero so ln(1-u) is
/// always finite.
pub fn next_unit(state: &mut u64) -> f64 {
    // Take 53 bits for a full-precision f64 mantissa; add 1 in numerator
    // to exclude 0 and divide by 2^53 to map to (0, 1].
    let bits = xorshift64(state) >> 11; // 53 bits
    (bits as f64 + 1.0) / ((1u64 << 53) as f64 + 1.0)
}

/// Generate `count` Poisson inter-arrival intervals with mean rate
/// `mean_rate_hz`. Uses `-ln(1 - u) / λ`.
pub fn poisson_intervals(mean_rate_hz: f64, count: usize, seed: u64) -> Vec<Duration> {
    assert!(mean_rate_hz > 0.0, "mean_rate_hz must be positive");
    let mut state = if seed == 0 { 0xDEAD_BEEF_CAFE_F00D } else { seed };
    let mut out = Vec::with_capacity(count);
    for _ in 0..count {
        let u = next_unit(&mut state);
        let gap_s = -(1.0 - u).ln() / mean_rate_hz;
        out.push(Duration::from_secs_f64(gap_s));
    }
    out
}

/// Step-function arrival: `low_count` Poisson gaps at `rate_low_hz`,
/// then `high_count` at `rate_high_hz`. Concatenated.
pub fn step_function_intervals(
    rate_low_hz: f64,
    rate_high_hz: f64,
    low_count: usize,
    high_count: usize,
    seed: u64,
) -> Vec<Duration> {
    let mut state = if seed == 0 { 0xF00D_BABE_1234_5678 } else { seed };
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

// -----------------------------------------------------------------------
// Latency analysis
// -----------------------------------------------------------------------

/// Compute percentiles via floor(q * (n-1)) nearest-rank indexing.
/// Mutates `samples` (sorts in place). If empty, returns zeros.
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

// -----------------------------------------------------------------------
// Telemetry struct
// -----------------------------------------------------------------------

/// Single-request telemetry sample.
///
/// TSC fields come from the guest reply; `host_submit_ns` and
/// `host_reply_recv_ns` are host-side `Instant` deltas (in nanoseconds
/// since the driver start) for coarse wall-clock context. `host_submit_tsc`
/// is the host `rdtsc` read immediately before the request write; it
/// becomes the driver-side `submit_tsc` field in the emitted
/// `WorkloadMetric` record. Host vs guest TSC do not share a clock domain,
/// so `accept_tsc - host_submit_tsc` is a proxy, not an absolute cycle
/// count.
#[derive(Debug, Clone, Copy)]
pub struct RequestSample {
    pub request_id: u32,
    pub accept_tsc: u64,
    pub compute_start_tsc: u64,
    pub compute_end_tsc: u64,
    pub reply_done_tsc: u64,
    pub host_submit_ns: u64,
    pub host_reply_recv_ns: u64,
    pub host_submit_tsc: u64,
}

// -----------------------------------------------------------------------
// Artifact writer — hand-rolled JSON (no new deps)
// -----------------------------------------------------------------------

pub fn unix_ts_seconds() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_secs())
        .unwrap_or(0)
}

pub fn results_dir(subdir: &str, tag: &str) -> PathBuf {
    // Working dir for cargo test is the package dir
    // (hyperflux-vmm). Walk up to the repo root (where /results/ lives).
    let mut p = PathBuf::from(env!("CARGO_MANIFEST_DIR"));
    // hyperflux-vmm -> hyperflux -> repo root
    p.pop();
    p.pop();
    p.push("results");
    p.push("lc-pattern-a");
    p.push(subdir);
    p.push(tag);
    p
}

pub fn write_artifact(
    subdir: &str,
    tag: &str,
    pattern: &str,
    samples: &[RequestSample],
    e2e_cycles: &[u64],
    percentile_labels: &[&str],
    percentile_values: &[u64],
) -> PathBuf {
    let dir = results_dir(subdir, tag);
    fs::create_dir_all(&dir).expect("create results dir");
    let path = dir.join("latency_samples.json");

    let mut s = String::new();
    s.push_str("{\n");
    s.push_str(&format!("  \"schema_version\": 1,\n"));
    s.push_str(&format!("  \"subdir\": \"{}\",\n", subdir));
    s.push_str(&format!("  \"tag\": \"{}\",\n", tag));
    s.push_str(&format!("  \"pattern\": \"{}\",\n", pattern));
    s.push_str(&format!("  \"sample_count\": {},\n", samples.len()));

    s.push_str("  \"percentiles\": {\n");
    for (i, (label, value)) in percentile_labels
        .iter()
        .zip(percentile_values.iter())
        .enumerate()
    {
        s.push_str(&format!("    \"{}\": {}", label, value));
        if i + 1 < percentile_labels.len() {
            s.push(',');
        }
        s.push('\n');
    }
    s.push_str("  },\n");

    s.push_str("  \"e2e_cycles\": [");
    for (i, c) in e2e_cycles.iter().enumerate() {
        if i > 0 {
            s.push(',');
        }
        s.push_str(&c.to_string());
    }
    s.push_str("],\n");

    s.push_str("  \"samples\": [\n");
    for (i, sm) in samples.iter().enumerate() {
        s.push_str(&format!(
            "    {{\"request_id\": {}, \"accept_tsc\": {}, \"compute_start_tsc\": {}, \"compute_end_tsc\": {}, \"reply_done_tsc\": {}, \"host_submit_ns\": {}, \"host_reply_recv_ns\": {}, \"host_submit_tsc\": {}}}",
            sm.request_id,
            sm.accept_tsc,
            sm.compute_start_tsc,
            sm.compute_end_tsc,
            sm.reply_done_tsc,
            sm.host_submit_ns,
            sm.host_reply_recv_ns,
            sm.host_submit_tsc
        ));
        if i + 1 < samples.len() {
            s.push(',');
        }
        s.push('\n');
    }
    s.push_str("  ]\n");
    s.push_str("}\n");

    let mut f = fs::File::create(&path).expect("create artifact file");
    f.write_all(s.as_bytes()).expect("write artifact");
    path
}
