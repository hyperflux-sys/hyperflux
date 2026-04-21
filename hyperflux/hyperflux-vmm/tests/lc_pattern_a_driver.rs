//! Host-side load driver + smoke tests for `lc_microservice_pattern_a`
//! (spawn-per-request LC pattern).
//!
//! Drives Poisson and step-function arrival processes against the guest,
//! collects per-request TSC samples, computes latency percentiles, and
//! writes CDF artifacts under `/results/lc-pattern-a/`.

use std::fs;
use std::io::{Read, Write};
use std::net::{SocketAddr, TcpStream};
use std::path::PathBuf;
use std::sync::mpsc;
use std::thread;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use hyperflux_vmm::VCpu;
use tracing::info;

mod common;
use common::{init_tracing, load_guest_app_binary, run_app_all_active};

// The Pattern A driver uses a distinct port block from the skeleton test
// to keep parallel test runs (and slot-based retries) from colliding.
const LC_PATTERN_A_PORTS: &[u16] = &[32301, 32311, 32321, 32331];

/// Single-request telemetry sample.
///
/// TSC fields come from the guest reply; `host_submit_ns` and
/// `host_reply_recv_ns` are host-side `Instant` deltas (in nanoseconds
/// since the driver start) for coarse wall-clock context.
#[derive(Debug, Clone, Copy)]
#[allow(dead_code)]
pub struct RequestSample {
    pub request_id: u32,
    pub accept_tsc: u64,
    pub compute_start_tsc: u64,
    pub compute_end_tsc: u64,
    pub reply_done_tsc: u64,
    pub host_submit_ns: u64,
    pub host_reply_recv_ns: u64,
}

// -----------------------------------------------------------------------
// RNG + arrival-process helpers
// -----------------------------------------------------------------------

/// xorshift64 step. Well-known constants (Marsaglia 2003).
fn xorshift64(state: &mut u64) -> u64 {
    let mut x = *state;
    x ^= x << 13;
    x ^= x >> 7;
    x ^= x << 17;
    *state = x;
    x
}

/// Uniform sample in (0, 1). We shift to guarantee nonzero so ln(1-u) is
/// always finite.
fn next_unit(state: &mut u64) -> f64 {
    // Take 53 bits for a full-precision f64 mantissa; add 1 in numerator
    // to exclude 0 and divide by 2^53 to map to (0, 1].
    let bits = xorshift64(state) >> 11; // 53 bits
    (bits as f64 + 1.0) / ((1u64 << 53) as f64 + 1.0)
}

/// Generate `count` Poisson inter-arrival intervals with mean rate
/// `mean_rate_hz`. Uses `-ln(1 - u) / λ`.
///
/// Public to tests only (tests live in this same file, but we keep the
/// helpers free functions for readability).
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

// -----------------------------------------------------------------------
// SLO gate
// -----------------------------------------------------------------------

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
// Host test scaffolding (mirrors fluxos_net.rs conventions)
// -----------------------------------------------------------------------

fn normalize_host_affinity() {
    VCpu::unpin().expect("failed to restore host thread affinity before pattern-a test");
}

fn spawn_task<T, F>(task: F) -> mpsc::Receiver<Result<T, String>>
where
    T: Send + 'static,
    F: FnOnce() -> T + Send + 'static,
{
    let (tx, rx) = mpsc::channel();
    std::thread::spawn(move || {
        normalize_host_affinity();
        let result =
            std::panic::catch_unwind(std::panic::AssertUnwindSafe(task)).map_err(panic_message);
        let _ = tx.send(result);
    });
    rx
}

fn recv_task<T>(label: &str, rx: mpsc::Receiver<Result<T, String>>, timeout: Duration) -> T {
    match rx.recv_timeout(timeout) {
        Ok(Ok(value)) => value,
        Ok(Err(msg)) => panic!("{label} panicked: {msg}"),
        Err(e) => panic!("{label} recv timeout: {e}"),
    }
}

fn panic_message(payload: Box<dyn std::any::Any + Send>) -> String {
    if let Some(msg) = payload.downcast_ref::<&str>() {
        (*msg).to_string()
    } else if let Some(msg) = payload.downcast_ref::<String>() {
        msg.clone()
    } else {
        "non-string panic payload".to_string()
    }
}

fn connect_any_with_timeout(ports: &[u16], timeout: Duration) -> (TcpStream, u16) {
    let deadline = Instant::now() + timeout;
    loop {
        for &port in ports {
            let addr: SocketAddr = format!("127.0.0.1:{port}")
                .parse()
                .expect("loopback socket address should parse");
            if let Ok(stream) = TcpStream::connect(addr) {
                return (stream, port);
            }
        }
        if Instant::now() > deadline {
            panic!("Timed out connecting to any port in {:?}", ports);
        }
        thread::sleep(Duration::from_millis(10));
    }
}

// -----------------------------------------------------------------------
// Request driver
// -----------------------------------------------------------------------

/// Send exactly one request and read exactly one 40-byte reply on a new
/// TCP connection. Returns a fully populated sample.
///
/// Blocks the calling thread for the duration of the request.
fn send_one_request(
    ports: &[u16],
    iterations: u32,
    request_id: u32,
    driver_start: Instant,
) -> RequestSample {
    let (mut stream, _port) = connect_any_with_timeout(ports, Duration::from_secs(10));
    stream
        .set_read_timeout(Some(Duration::from_secs(30)))
        .expect("set_read_timeout");
    stream
        .set_write_timeout(Some(Duration::from_secs(30)))
        .expect("set_write_timeout");

    let mut header = [0u8; 8];
    header[0..4].copy_from_slice(&iterations.to_le_bytes());
    header[4..8].copy_from_slice(&request_id.to_le_bytes());

    let host_submit_ns = driver_start.elapsed().as_nanos() as u64;
    stream.write_all(&header).expect("write request header");
    stream.flush().expect("flush request header");

    let mut reply = [0u8; 40];
    stream.read_exact(&mut reply).expect("read reply");
    let host_reply_recv_ns = driver_start.elapsed().as_nanos() as u64;

    // Drain trailing FIN byte if present.
    let mut eof = [0u8; 1];
    let _ = stream.read(&mut eof);

    let rid = u64::from_le_bytes(reply[0..8].try_into().unwrap()) as u32;
    let accept_tsc = u64::from_le_bytes(reply[8..16].try_into().unwrap());
    let compute_start_tsc = u64::from_le_bytes(reply[16..24].try_into().unwrap());
    let compute_end_tsc = u64::from_le_bytes(reply[24..32].try_into().unwrap());
    let reply_done_tsc = u64::from_le_bytes(reply[32..40].try_into().unwrap());

    RequestSample {
        request_id: rid,
        accept_tsc,
        compute_start_tsc,
        compute_end_tsc,
        reply_done_tsc,
        host_submit_ns,
        host_reply_recv_ns,
    }
}

/// Send the shutdown sentinel (`iterations = 0`). Guest closes the listener
/// and returns from `main`; no reply is expected.
fn send_shutdown_sentinel(ports: &[u16]) {
    let (mut stream, _port) = connect_any_with_timeout(ports, Duration::from_secs(10));
    stream
        .set_write_timeout(Some(Duration::from_secs(5)))
        .expect("set_write_timeout");
    let mut header = [0u8; 8];
    // iterations = 0, request_id = 0xFFFF_FFFF for visibility in logs.
    header[4..8].copy_from_slice(&0xFFFF_FFFFu32.to_le_bytes());
    let _ = stream.write_all(&header);
    let _ = stream.flush();
    // Best-effort: don't require the guest to respond.
    drop(stream);
}

/// Core workload driver. Sequential request-response (one in-flight at a
/// time) scheduled against the supplied inter-arrival `intervals`. Between
/// request `i` and request `i+1` we sleep for `intervals[i+1]`, yielding
/// the Poisson / step-function arrival pattern on the wire. A single host
/// driver thread keeps the VMM net backend under deterministic load —
/// which matches the "closed-loop" measurement convention used by
/// mcperf-style LC benchmarks. Guest-side TSC timestamps (which are what
/// we report) are unaffected by host-side scheduling granularity.
pub fn run_pattern_a_workload(
    ports: &[u16],
    intervals: &[Duration],
    iterations_per_request: u32,
    seed_base: u32,
) -> Vec<RequestSample> {
    let count = intervals.len();
    let driver_start = Instant::now();
    let mut samples = Vec::with_capacity(count);

    for i in 0..count {
        let gap = intervals[i];
        if gap > Duration::from_nanos(0) {
            thread::sleep(gap);
        }
        let request_id = seed_base.wrapping_add(i as u32);
        let sample = send_one_request(
            ports,
            iterations_per_request,
            request_id,
            driver_start,
        );
        samples.push(sample);
    }

    // Sort by request_id so phase-splits (step function) work on stable
    // ordering rather than completion order — sequential submission
    // already produces this ordering, but keep the sort for robustness.
    samples.sort_by_key(|s| s.request_id);
    samples
}

// -----------------------------------------------------------------------
// Artifact writer — hand-rolled JSON (no new deps)
// -----------------------------------------------------------------------

fn unix_ts_seconds() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_secs())
        .unwrap_or(0)
}

fn results_dir(subdir: &str, tag: &str) -> PathBuf {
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

fn write_artifact(
    subdir: &str,
    tag: &str,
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
            "    {{\"request_id\": {}, \"accept_tsc\": {}, \"compute_start_tsc\": {}, \"compute_end_tsc\": {}, \"reply_done_tsc\": {}, \"host_submit_ns\": {}, \"host_reply_recv_ns\": {}}}",
            sm.request_id,
            sm.accept_tsc,
            sm.compute_start_tsc,
            sm.compute_end_tsc,
            sm.reply_done_tsc,
            sm.host_submit_ns,
            sm.host_reply_recv_ns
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

// -----------------------------------------------------------------------
// Tests
// -----------------------------------------------------------------------

const PATTERN_A_ITERATIONS: u32 = 30_000;

// Sanity bounds, cycles-valued.
const SANITY_P50_LOWER: u64 = 30_000; // compute alone ~30k cycles
const SANITY_P99_UPPER_POISSON: u64 = 5_000_000;
const SANITY_P99_UPPER_STEP: u64 = 10_000_000;

#[test]
fn lc_pattern_a_poisson_smoke() {
    init_tracing();
    normalize_host_affinity();

    let binary = match load_guest_app_binary("lc_microservice_pattern_a") {
        Some(b) => b,
        None => {
            info!("lc_microservice_pattern_a binary not found, skipping test");
            return;
        }
    };

    const COUNT: usize = 200;
    const MEAN_RATE_HZ: f64 = 5000.0; // 200 µs mean inter-arrival
    const SEED: u64 = 42;

    let intervals = poisson_intervals(MEAN_RATE_HZ, COUNT, SEED);
    assert_eq!(intervals.len(), COUNT);

    let test_start = Instant::now();

    let host_client = spawn_task(move || {
        // Brief pause so the guest has time to bind its listener before
        // the first connect attempt races.
        thread::sleep(Duration::from_millis(200));
        let samples = run_pattern_a_workload(LC_PATTERN_A_PORTS, &intervals, PATTERN_A_ITERATIONS, 1);
        // Shutdown sentinel so the guest returns from main.
        send_shutdown_sentinel(LC_PATTERN_A_PORTS);
        samples
    });

    let guest_vm = spawn_task(move || run_app_all_active(&binary, 1));

    let samples = recv_task(
        "lc_pattern_a poisson host client",
        host_client,
        Duration::from_secs(120),
    );
    let output = recv_task(
        "lc_pattern_a poisson guest VM",
        guest_vm,
        Duration::from_secs(120),
    );

    let elapsed = test_start.elapsed();

    assert_eq!(
        samples.len(),
        COUNT,
        "expected {} replies, got {}. Guest output: '{}'",
        COUNT,
        samples.len(),
        output.serial_output
    );

    // End-to-end cycles = reply_done_tsc - accept_tsc
    let mut e2e: Vec<u64> = samples
        .iter()
        .map(|s| s.reply_done_tsc.wrapping_sub(s.accept_tsc))
        .collect();

    let raw_e2e = e2e.clone();
    let quantiles = [0.50, 0.95, 0.99, 0.999];
    let labels = ["p50", "p95", "p99", "p99_9"];
    let values = percentiles(&mut e2e, &quantiles);

    println!(
        "lc_pattern_a_poisson_smoke: count={} p50={} p95={} p99={} p99.9={} cycles (elapsed={:?})",
        COUNT, values[0], values[1], values[2], values[3], elapsed
    );
    info!(
        p50 = values[0],
        p95 = values[1],
        p99 = values[2],
        p99_9 = values[3],
        "lc_pattern_a poisson percentiles"
    );

    assert!(
        values[0] > SANITY_P50_LOWER,
        "p50 {} ≤ lower bound {} — compute may have been elided. Guest output: '{}'",
        values[0],
        SANITY_P50_LOWER,
        output.serial_output
    );
    assert!(
        values[2] < SANITY_P99_UPPER_POISSON,
        "p99 {} ≥ sanity upper {} — runaway latency",
        values[2],
        SANITY_P99_UPPER_POISSON
    );
    assert!(
        values[3] >= values[2],
        "p99.9 {} < p99 {} — percentile ordering broken",
        values[3],
        values[2]
    );

    // SLO gate: generous under no contention; verifies the helper.
    let fraction = assert_slo(&raw_e2e, 5_000_000, 0.01);
    println!(
        "lc_pattern_a_poisson_smoke: SLO fraction = {:.4} (threshold 0.01)",
        fraction
    );

    // Write artifact.
    let tag = format!("{}_seed{}", unix_ts_seconds(), SEED);
    let path = write_artifact("poisson", &tag, &samples, &raw_e2e, &labels, &values);
    println!("lc_pattern_a_poisson_smoke: artifact {}", path.display());

    assert!(
        output
            .serial_output
            .contains("lc_microservice_pattern_a: success"),
        "expected success marker. Guest output: '{}'",
        output.serial_output
    );
}

#[test]
fn lc_pattern_a_step_function_smoke() {
    init_tracing();
    normalize_host_affinity();

    let binary = match load_guest_app_binary("lc_microservice_pattern_a") {
        Some(b) => b,
        None => {
            info!("lc_microservice_pattern_a binary not found, skipping test");
            return;
        }
    };

    const LOW_COUNT: usize = 100;
    const HIGH_COUNT: usize = 100;
    const TOTAL: usize = LOW_COUNT + HIGH_COUNT;
    const RATE_LOW_HZ: f64 = 2000.0;
    const RATE_HIGH_HZ: f64 = 10000.0;
    const SEED: u64 = 7;

    let intervals =
        step_function_intervals(RATE_LOW_HZ, RATE_HIGH_HZ, LOW_COUNT, HIGH_COUNT, SEED);
    assert_eq!(intervals.len(), TOTAL);

    let test_start = Instant::now();

    let host_client = spawn_task(move || {
        thread::sleep(Duration::from_millis(200));
        let samples = run_pattern_a_workload(LC_PATTERN_A_PORTS, &intervals, PATTERN_A_ITERATIONS, 1);
        send_shutdown_sentinel(LC_PATTERN_A_PORTS);
        samples
    });

    let guest_vm = spawn_task(move || run_app_all_active(&binary, 1));

    let samples = recv_task(
        "lc_pattern_a step host client",
        host_client,
        Duration::from_secs(120),
    );
    let output = recv_task(
        "lc_pattern_a step guest VM",
        guest_vm,
        Duration::from_secs(120),
    );

    let elapsed = test_start.elapsed();

    assert_eq!(
        samples.len(),
        TOTAL,
        "expected {} replies, got {}. Guest output: '{}'",
        TOTAL,
        samples.len(),
        output.serial_output
    );

    // Phase split is by request_id (sorted). request_ids 1..=100 are the
    // low phase, 101..=200 the high phase (seed_base=1).
    let mut low_e2e: Vec<u64> = samples
        .iter()
        .filter(|s| (s.request_id as usize) <= LOW_COUNT)
        .map(|s| s.reply_done_tsc.wrapping_sub(s.accept_tsc))
        .collect();
    let mut high_e2e: Vec<u64> = samples
        .iter()
        .filter(|s| (s.request_id as usize) > LOW_COUNT)
        .map(|s| s.reply_done_tsc.wrapping_sub(s.accept_tsc))
        .collect();

    assert_eq!(low_e2e.len(), LOW_COUNT, "low-phase sample count");
    assert_eq!(high_e2e.len(), HIGH_COUNT, "high-phase sample count");

    let raw_low = low_e2e.clone();
    let raw_high = high_e2e.clone();
    let quantiles = [0.50, 0.95, 0.99, 0.999];
    let low_vals = percentiles(&mut low_e2e, &quantiles);
    let high_vals = percentiles(&mut high_e2e, &quantiles);

    println!(
        "lc_pattern_a_step_function_smoke: low p50={} p99={} | high p50={} p99={} cycles (elapsed={:?})",
        low_vals[0], low_vals[2], high_vals[0], high_vals[2], elapsed
    );
    info!(
        low_p50 = low_vals[0],
        low_p99 = low_vals[2],
        high_p50 = high_vals[0],
        high_p99 = high_vals[2],
        "lc_pattern_a step percentiles"
    );

    assert!(
        low_vals[0] > SANITY_P50_LOWER,
        "low-phase p50 {} ≤ {} — compute elided?",
        low_vals[0],
        SANITY_P50_LOWER
    );
    assert!(
        high_vals[0] > SANITY_P50_LOWER,
        "high-phase p50 {} ≤ {} — compute elided?",
        high_vals[0],
        SANITY_P50_LOWER
    );
    assert!(
        low_vals[2] < SANITY_P99_UPPER_STEP,
        "low-phase p99 {} ≥ {}",
        low_vals[2],
        SANITY_P99_UPPER_STEP
    );
    assert!(
        high_vals[2] < SANITY_P99_UPPER_STEP,
        "high-phase p99 {} ≥ {}",
        high_vals[2],
        SANITY_P99_UPPER_STEP
    );
    assert!(
        low_vals[3] >= low_vals[2],
        "low p99.9 < p99"
    );
    assert!(
        high_vals[3] >= high_vals[2],
        "high p99.9 < p99"
    );

    // Combined artifact (all 200 samples + per-phase percentiles).
    let tag = format!("{}_seed{}", unix_ts_seconds(), SEED);
    let mut combined_e2e: Vec<u64> = raw_low.iter().chain(raw_high.iter()).copied().collect();
    let combined_labels = [
        "low_p50",
        "low_p95",
        "low_p99",
        "low_p99_9",
        "high_p50",
        "high_p95",
        "high_p99",
        "high_p99_9",
    ];
    let combined_values: Vec<u64> = low_vals.iter().chain(high_vals.iter()).copied().collect();
    let path = write_artifact(
        "step_function",
        &tag,
        &samples,
        &combined_e2e,
        &combined_labels,
        &combined_values,
    );
    // Avoid unused warning if artifact write reorders.
    combined_e2e.clear();
    println!(
        "lc_pattern_a_step_function_smoke: artifact {}",
        path.display()
    );

    assert!(
        output
            .serial_output
            .contains("lc_microservice_pattern_a: success"),
        "expected success marker. Guest output: '{}'",
        output.serial_output
    );
}
