#![cfg(feature = "legacy-host-socket-tests")]

//! Host-side load driver + smoke tests for `lc_microservice_pattern_a`
//! (spawn-per-request LC pattern).
//!
//! Drives Poisson and step-function arrival processes against the guest,
//! collects per-request TSC samples, computes latency percentiles, and
//! writes CDF artifacts under `/results/lc-pattern-a/`.

use std::fs;
use std::io::{Read, Write};
use std::net::{Shutdown, SocketAddr, TcpStream};
use std::path::{Path, PathBuf};
use std::sync::{Mutex, MutexGuard, mpsc};
use std::thread;
use std::time::{Duration, Instant};

use hyperflux_common::telemetry::{JsonlSink, WorkloadMetric, WorkloadMetricSink};
use hyperflux_vmm::VCpu;
use tracing::info;

mod common;
use common::lc_workload::{
    RequestSample, assert_slo, percentiles, poisson_intervals, step_function_intervals,
    unix_ts_seconds, write_artifact,
};
use common::{init_tracing, load_guest_app_binary, run_app_all_active};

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
    // Host rdtsc captured immediately before the write so the emitted
    // WorkloadMetric.submit_tsc field carries a driver-side TSC (Pattern A
    // `submit_tsc`). Host/guest TSCs are not in
    // the same clock domain, so `accept_tsc - host_submit_tsc` is a
    // "spawn + schedule delay" proxy, not an absolute cycle count.
    let host_submit_tsc = unsafe { core::arch::x86_64::_rdtsc() };
    // Short-lived Instant for host-wall-clock RTT (invariant:
    // rtt_ns must not be derived from TSC subtraction).
    let rtt_start = Instant::now();
    stream.write_all(&header).expect("write request header");
    stream.flush().expect("flush request header");
    stream
        .shutdown(Shutdown::Write)
        .expect("shutdown request write side");

    let mut reply = [0u8; 40];
    stream.read_exact(&mut reply).expect("read reply");
    let rtt_ns = rtt_start.elapsed().as_nanos() as u64;
    let host_reply_recv_ns = driver_start.elapsed().as_nanos() as u64;

    // Drain trailing FIN byte if present.
    let mut eof = [0u8; 1];
    let _ = stream.read(&mut eof);

    let rid = u64::from_le_bytes(reply[0..8].try_into().unwrap()) as u32;
    let accept_tsc = u64::from_le_bytes(reply[8..16].try_into().unwrap());
    let compute_start_tsc = u64::from_le_bytes(reply[16..24].try_into().unwrap());
    let compute_end_tsc = u64::from_le_bytes(reply[24..32].try_into().unwrap());
    let reply_done_tsc = u64::from_le_bytes(reply[32..40].try_into().unwrap());
    assert_eq!(rid, request_id, "Pattern A reply id mismatch");

    RequestSample {
        request_id: rid,
        accept_tsc,
        compute_start_tsc,
        compute_end_tsc,
        reply_done_tsc,
        host_submit_ns,
        host_reply_recv_ns,
        host_submit_tsc,
        rtt_ns,
    }
}

fn send_one_persistent_request(
    stream: &mut TcpStream,
    iterations: u32,
    request_id: u32,
    driver_start: Instant,
) -> RequestSample {
    let mut header = [0u8; 8];
    header[0..4].copy_from_slice(&iterations.to_le_bytes());
    header[4..8].copy_from_slice(&request_id.to_le_bytes());

    let host_submit_ns = driver_start.elapsed().as_nanos() as u64;
    let host_submit_tsc = unsafe { core::arch::x86_64::_rdtsc() };
    let rtt_start = Instant::now();
    stream.write_all(&header).expect("write request header");
    stream.flush().expect("flush request header");

    let mut reply = [0u8; 40];
    stream.read_exact(&mut reply).expect("read reply");
    let rtt_ns = rtt_start.elapsed().as_nanos() as u64;
    let host_reply_recv_ns = driver_start.elapsed().as_nanos() as u64;

    let rid = u64::from_le_bytes(reply[0..8].try_into().unwrap()) as u32;
    let accept_tsc = u64::from_le_bytes(reply[8..16].try_into().unwrap());
    let compute_start_tsc = u64::from_le_bytes(reply[16..24].try_into().unwrap());
    let compute_end_tsc = u64::from_le_bytes(reply[24..32].try_into().unwrap());
    let reply_done_tsc = u64::from_le_bytes(reply[32..40].try_into().unwrap());
    assert_eq!(rid, request_id, "Pattern A persistent reply id mismatch");

    RequestSample {
        request_id: rid,
        accept_tsc,
        compute_start_tsc,
        compute_end_tsc,
        reply_done_tsc,
        host_submit_ns,
        host_reply_recv_ns,
        host_submit_tsc,
        rtt_ns,
    }
}

/// Send the shutdown sentinel (`iterations = 0`). Guest closes the listener
/// and returns from `main`; no reply is expected.
fn send_shutdown_sentinel(ports: &[u16]) {
    fn send_one(ports: &[u16], timeout: Duration) {
        let (mut stream, _port) = connect_any_with_timeout(ports, timeout);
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

    send_one(ports, Duration::from_secs(10));
    // The first sentinel sets the guest shutdown flag in a reader uThread.
    // A second best-effort connection wakes the accept loop if it re-entered
    // accept after that flag became visible.
    thread::sleep(Duration::from_millis(20));
    let _ = std::panic::catch_unwind(|| send_one(ports, Duration::from_millis(250)));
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
        let sample = send_one_request(ports, iterations_per_request, request_id, driver_start);
        samples.push(sample);
    }

    // Sort by request_id so phase-splits (step function) work on stable
    // ordering rather than completion order — sequential submission
    // already produces this ordering, but keep the sort for robustness.
    samples.sort_by_key(|s| s.request_id);
    samples
}

// -----------------------------------------------------------------------
// WorkloadMetric telemetry emission
//
// Emits one `workload_metric` NDJSON record per Pattern-A sample into the
// unified telemetry log consumed by `JsonlSink`. Mirrors the TPC-H
// driver's post-reply emission (`eval/tpch/src/bin/driver.rs:295-310`) and
// the Pattern-B emission in `lc_pattern_b_driver.rs` with the following
// LC-specific semantic overloading of `WorkloadMetric`:
//
//   - `target`          = "lc_a"
//   - `query_id`        = Pattern-A request_id (repurposed — TPC-H-only comment)
//   - `rtt_ns`          = host_reply_recv_ns - host_submit_ns
//   - `submit_tsc`      = host_submit_tsc       (driver-side host rdtsc)
//   - `exec_start_tsc`  = accept_tsc            (guest TCP accept,
//                                                 "guest accept tsc
//                                                 (just before compute starts)";
//                                                 Pattern A has no queue,
//                                                 so accept ≈ "just before
//                                                 compute starts")
//   - `exec_end_tsc`    = compute_end_tsc       (compute finished)
//   - `reply_tsc`       = reply_done_tsc        (reply wire send done)
//
// The reply's `compute_start_tsc` is unused by the canonical 7-field
// `WorkloadMetric`. It remains in
// the standalone artifact written by `write_artifact` for
// analyst deep-dives.
//
// Host vs guest TSC domains: `host_submit_tsc` is host rdtsc while
// `accept_tsc` is guest rdtsc; the two clocks are not synchronized.
// `exec_start_tsc - submit_tsc` is a "spawn + schedule delay" proxy
// (still useful, just a different phase), not an absolute
// cycle count. Analysts aware of the domain split can still use the
// ordering and relative magnitudes.
// -----------------------------------------------------------------------

/// Build a per-test telemetry log path under the system temp dir. Matches
/// the coverage-regression convention in
/// `hyperflux/fluxion/tests/dataplane_tests.rs` (uses `std::env::temp_dir`
/// + pid + monotonic nanos for uniqueness; no extra dev-dep needed).
fn per_test_telemetry_path(tag: &str) -> PathBuf {
    let unique = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    let dir = std::env::temp_dir().join(format!(
        "hyperflux-lc-a-t16a-{tag}-{}-{unique}",
        std::process::id()
    ));
    fs::create_dir_all(&dir).expect("create temp telemetry dir");
    dir.join("telemetry.jsonl")
}

/// Emit one `workload_metric` record per sample into `telemetry_path`.
/// `rdtsc_at_emit` is passed as 0 per the telemetry.rs docstring — the
/// driver has no stable host-rdtsc path at the point of emission-building
/// (`host_submit_tsc` already captures the host clock at submit time).
fn emit_pattern_a_workload_metrics(telemetry_path: &Path, samples: &[RequestSample]) {
    let sink = JsonlSink::open(telemetry_path).expect("open JsonlSink for lc_a telemetry");
    for sm in samples {
        let rtt_ns = sm.host_reply_recv_ns.saturating_sub(sm.host_submit_ns);
        let metric = WorkloadMetric {
            target: String::from("lc_a"),
            query_id: sm.request_id,
            rtt_ns,
            submit_tsc: sm.host_submit_tsc,
            exec_start_tsc: sm.accept_tsc,
            exec_end_tsc: sm.compute_end_tsc,
            reply_tsc: sm.reply_done_tsc,
        };
        sink.emit_metric(0, &metric)
            .expect("emit lc_a workload_metric");
    }
    sink.flush().expect("flush lc_a telemetry sink");
}

/// Parse `telemetry.jsonl`, return all lines containing `"target":"lc_a"`.
fn read_lc_a_records(telemetry_path: &Path) -> Vec<String> {
    let contents = fs::read_to_string(telemetry_path).expect("read telemetry.jsonl");
    contents
        .lines()
        .filter(|l| !l.is_empty() && l.contains("\"target\":\"lc_a\""))
        .map(|l| l.to_string())
        .collect()
}

/// Extract a `u64` field from a single NDJSON line (hand-rolled — telemetry
/// crate intentionally has no serde_json dep; tests follow suit). Panics if
/// the key is missing or malformed, which is the correct behaviour for a
/// schema regression assertion.
fn extract_u64_field(line: &str, key: &str) -> u64 {
    let needle = format!("\"{}\":", key);
    let start = line
        .find(&needle)
        .unwrap_or_else(|| panic!("key {:?} not found in line: {}", key, line))
        + needle.len();
    let tail = &line[start..];
    let end = tail
        .find(|c: char| !c.is_ascii_digit())
        .unwrap_or(tail.len());
    tail[..end]
        .parse::<u64>()
        .unwrap_or_else(|e| panic!("parse {:?} from {:?}: {}", key, &tail[..end], e))
}

/// Assert the telemetry log holds ≥`expected_min` `target:"lc_a"` records
/// with schema discriminator + version pinned. Unlike Pattern B, we do NOT
/// assert `exec_start_tsc >= submit_tsc` because `submit_tsc` is host TSC
/// and `exec_start_tsc` (= guest `accept_tsc`) is guest TSC — the two live
/// in separate clock domains and their subtraction is a proxy, not a
/// physical invariant (see emission comment above).
fn assert_lc_a_telemetry_invariants(telemetry_path: &Path, expected_min: usize) {
    let records = read_lc_a_records(telemetry_path);
    assert!(
        records.len() >= expected_min,
        "expected ≥{} lc_a records in {}, got {}. File contents truncated below:\n{}",
        expected_min,
        telemetry_path.display(),
        records.len(),
        records.join("\n").chars().take(2048).collect::<String>()
    );
    for line in &records {
        assert!(
            line.contains("\"kind\":\"workload_metric\""),
            "lc_a record missing workload_metric kind: {}",
            line
        );
        assert!(
            line.contains("\"schema_version\":1"),
            "lc_a record missing schema_version:1: {}",
            line
        );
        // Guest-side causal ordering: compute must end after reply is sent,
        // i.e. `reply_tsc >= exec_end_tsc`. Actually reply happens AFTER
        // compute_end, so reply_tsc >= exec_end_tsc. Both are guest TSCs —
        // same clock domain — so this IS a physical invariant.
        let exec_end = extract_u64_field(line, "exec_end_tsc");
        let reply_tsc = extract_u64_field(line, "reply_tsc");
        assert!(
            reply_tsc >= exec_end,
            "reply_tsc={} < exec_end_tsc={} (guest-domain causal invariant) in: {}",
            reply_tsc,
            exec_end,
            line
        );
    }
}

// -----------------------------------------------------------------------
// Tests
// -----------------------------------------------------------------------

const PATTERN_A_ITERATIONS: u32 = 30_000;

// Sanity bounds, cycles-valued.
// Conservative elision guard. Live kFlux runs can execute this small
// Fibonacci kernel around 25k cycles, while an actually elided kernel is
// orders of magnitude lower.
const SANITY_P50_LOWER: u64 = 20_000;
const SANITY_P99_UPPER_POISSON: u64 = 5_000_000;
const SANITY_P99_UPPER_STEP: u64 = 10_000_000;

#[test]
fn lc_pattern_a_persistent_gap_smoke() {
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

    const COUNT: usize = 16;
    const GAP: Duration = Duration::from_millis(75);

    let host_client = spawn_task(move || {
        thread::sleep(Duration::from_millis(200));
        let (mut stream, _port) =
            connect_any_with_timeout(LC_PATTERN_A_PORTS, Duration::from_secs(10));
        stream
            .set_read_timeout(Some(Duration::from_secs(30)))
            .expect("set_read_timeout");
        stream
            .set_write_timeout(Some(Duration::from_secs(30)))
            .expect("set_write_timeout");

        let driver_start = Instant::now();
        let mut samples = Vec::with_capacity(COUNT);
        for i in 0..COUNT {
            if i > 0 {
                thread::sleep(GAP);
            }
            samples.push(send_one_persistent_request(
                &mut stream,
                PATTERN_A_ITERATIONS,
                10_000 + i as u32,
                driver_start,
            ));
        }
        drop(stream);
        send_shutdown_sentinel(LC_PATTERN_A_PORTS);
        samples
    });

    let guest_vm = spawn_task(move || run_app_all_active(&binary, 1));

    let samples = recv_task(
        "lc_pattern_a persistent-gap host client",
        host_client,
        Duration::from_secs(120),
    );
    let output = recv_task(
        "lc_pattern_a persistent-gap guest VM",
        guest_vm,
        Duration::from_secs(120),
    );

    assert_eq!(samples.len(), COUNT);
    for (idx, sample) in samples.iter().enumerate() {
        assert_eq!(sample.request_id, 10_000 + idx as u32);
        assert!(
            sample
                .compute_end_tsc
                .wrapping_sub(sample.compute_start_tsc)
                > SANITY_P50_LOWER,
            "compute window too small for request {}",
            sample.request_id
        );
    }
    assert!(
        output
            .serial_output
            .contains("lc_microservice_pattern_a: success"),
        "expected success marker. Guest output: '{}'",
        output.serial_output
    );
}

#[test]
fn lc_pattern_a_multi_persistent_connections_smoke() {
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

    const CLIENTS: usize = 11;
    const REQUESTS_PER_CLIENT: usize = 80;
    const GAP: Duration = Duration::from_millis(22);

    let host_client = spawn_task(move || {
        thread::sleep(Duration::from_millis(200));
        let driver_start = Instant::now();
        let mut handles = Vec::with_capacity(CLIENTS);

        for client_idx in 0..CLIENTS {
            handles.push(thread::spawn(move || {
                normalize_host_affinity();
                let (mut stream, _port) =
                    connect_any_with_timeout(LC_PATTERN_A_PORTS, Duration::from_secs(10));
                stream
                    .set_read_timeout(Some(Duration::from_secs(5)))
                    .expect("set_read_timeout");
                stream
                    .set_write_timeout(Some(Duration::from_secs(5)))
                    .expect("set_write_timeout");

                let mut samples = Vec::with_capacity(REQUESTS_PER_CLIENT);
                for request_idx in 0..REQUESTS_PER_CLIENT {
                    if request_idx > 0 {
                        thread::sleep(GAP);
                    }
                    let request_id = 100_000 + (client_idx as u32) * 1_000 + request_idx as u32;
                    samples.push(send_one_persistent_request(
                        &mut stream,
                        PATTERN_A_ITERATIONS,
                        request_id,
                        driver_start,
                    ));
                }
                drop(stream);
                samples
            }));
        }

        let mut all = Vec::with_capacity(CLIENTS * REQUESTS_PER_CLIENT);
        for handle in handles {
            all.extend(handle.join().expect("persistent client thread panicked"));
        }
        send_shutdown_sentinel(LC_PATTERN_A_PORTS);
        all
    });

    let guest_vm = spawn_task(move || run_app_all_active(&binary, 4));

    let samples = recv_task(
        "lc_pattern_a multi-persistent host client",
        host_client,
        Duration::from_secs(60),
    );
    let output = recv_task(
        "lc_pattern_a multi-persistent guest VM",
        guest_vm,
        Duration::from_secs(60),
    );

    assert_eq!(samples.len(), CLIENTS * REQUESTS_PER_CLIENT);
    assert!(
        output
            .serial_output
            .contains("lc_microservice_pattern_a: success"),
        "expected success marker. Guest output: '{}'",
        output.serial_output
    );
}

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

    // Emit one workload_metric per sample into the unified
    // telemetry log and assert the lc_a records land with the expected
    // schema discriminators + guest-domain causal invariant. Emission is
    // batch-after-collection (off the latency path) — same shape as
    // Pattern B's `lc_pattern_b_poisson_smoke` emission block.
    let telemetry_path = per_test_telemetry_path("poisson");
    emit_pattern_a_workload_metrics(&telemetry_path, &samples);
    assert_lc_a_telemetry_invariants(&telemetry_path, COUNT);
    println!(
        "lc_pattern_a_poisson_smoke: telemetry {} ({} lc_a records)",
        telemetry_path.display(),
        COUNT
    );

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

    let intervals = step_function_intervals(RATE_LOW_HZ, RATE_HIGH_HZ, LOW_COUNT, HIGH_COUNT, SEED);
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
    assert!(low_vals[3] >= low_vals[2], "low p99.9 < p99");
    assert!(high_vals[3] >= high_vals[2], "high p99.9 < p99");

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
