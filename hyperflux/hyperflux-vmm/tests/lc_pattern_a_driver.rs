//! Host-side load driver + smoke tests for `lc_microservice_pattern_a`
//! (spawn-per-request LC pattern).
//!
//! Drives Poisson and step-function arrival processes against the guest,
//! collects per-request TSC samples, computes latency percentiles, and
//! writes CDF artifacts under `/results/lc-pattern-a/`.

use std::io::{Read, Write};
use std::net::{SocketAddr, TcpStream};
use std::sync::{mpsc, Mutex, MutexGuard};
use std::thread;
use std::time::{Duration, Instant};

use hyperflux_vmm::VCpu;
use tracing::info;

mod common;
use common::{init_tracing, load_guest_app_binary, run_app_all_active};
use common::lc_workload::{
    assert_slo, percentiles, poisson_intervals, step_function_intervals, unix_ts_seconds,
    write_artifact, RequestSample,
};

// The Pattern A driver uses a distinct port block from the skeleton test
// to keep parallel test runs (and slot-based retries) from colliding.
const LC_PATTERN_A_PORTS: &[u16] = &[32301, 32311, 32321, 32331];

// Both tests in this binary share LC_PATTERN_A_PORTS and the guest's
// hardcoded listen-port list. Running them concurrently caused host drivers
// to cross-talk with the wrong VM and the first finisher's shutdown sentinel
// would tear down the VM mid-read for the sibling. Serialize within this
// binary (cross-binary parallelism is unaffected).
static LC_PATTERN_A_TEST_LOCK: Mutex<()> = Mutex::new(());

fn acquire_test_lock() -> MutexGuard<'static, ()> {
    LC_PATTERN_A_TEST_LOCK
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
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
// Pattern-A request driver (8-byte request, 40-byte reply wire protocol)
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
// Tests
// -----------------------------------------------------------------------

const PATTERN_A_ITERATIONS: u32 = 30_000;

// Sanity bounds, cycles-valued.
const SANITY_P50_LOWER: u64 = 30_000; // compute alone ~30k cycles
const SANITY_P99_UPPER_POISSON: u64 = 5_000_000;
const SANITY_P99_UPPER_STEP: u64 = 10_000_000;

#[test]
fn lc_pattern_a_poisson_smoke() {
    let _test_lock = acquire_test_lock();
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
    let path = write_artifact("poisson", &tag, "a", &samples, &raw_e2e, &labels, &values);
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
    let _test_lock = acquire_test_lock();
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
        "a",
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
