#![cfg(feature = "legacy-host-socket-tests")]

//! Host-side load driver + smoke tests for `lc_microservice_pattern_b`
//! (worker-pool LC pattern).
//!
//! Drives Poisson and step-function arrival processes against the
//! Pattern B guest, collects per-request TSC samples (7-u64 reply
//! schema including enqueue_tsc / dequeue_tsc), computes end-to-end
//! and queue-wait percentiles, and writes latency artifacts under
//! `/results/lc-pattern-b/`.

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
    assert_slo, percentiles, poisson_intervals, step_function_intervals, unix_ts_seconds,
};
use common::{init_tracing, load_guest_app_binary, run_app_all_active};

// The Pattern B driver uses a distinct port block from the skeleton test
// (3220x) and the Pattern A driver (3230x) to keep parallel test runs from colliding.
const LC_PATTERN_B_PORTS: &[u16] = &[32401, 32411, 32421, 32431];

// Both tests share LC_PATTERN_B_PORTS and the guest's hardcoded listen-port
// list. Serialize within this binary for the same reason as pattern_a.
static LC_PATTERN_B_TEST_LOCK: Mutex<()> = Mutex::new(());

fn acquire_test_lock() -> MutexGuard<'static, ()> {
    LC_PATTERN_B_TEST_LOCK
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
}

// -----------------------------------------------------------------------
// Pattern-B telemetry sample (7 TSC fields from the 56-byte reply)
// -----------------------------------------------------------------------

#[derive(Debug, Clone, Copy)]
struct PatternBSample {
    request_id: u32,
    accept_tsc: u64,
    enqueue_tsc: u64,
    dequeue_tsc: u64,
    compute_start_tsc: u64,
    compute_end_tsc: u64,
    reply_done_tsc: u64,
    host_submit_ns: u64,
    host_reply_recv_ns: u64,
}

// -----------------------------------------------------------------------
// Host test scaffolding (mirrors fluxos_net.rs / lc_pattern_a_driver.rs)
// -----------------------------------------------------------------------

fn normalize_host_affinity() {
    VCpu::unpin().expect("failed to restore host thread affinity before pattern-b test");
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
// Pattern-B request driver (8-byte request, 56-byte reply wire protocol)
// -----------------------------------------------------------------------

/// Send exactly one request and read exactly one 56-byte reply on a new
/// TCP connection. Returns a fully populated Pattern-B sample.
///
/// Pattern B lives in-driver rather than in `common/` because its wire
/// protocol (7-u64 reply) is distinct from Pattern A's (5-u64 reply)
/// and the sample struct is pattern-specific.
fn send_one_request_pattern_b(
    ports: &[u16],
    iterations: u32,
    request_id: u32,
    driver_start: Instant,
) -> PatternBSample {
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
    stream
        .shutdown(Shutdown::Write)
        .expect("shutdown request write side");

    let mut reply = [0u8; 56];
    stream.read_exact(&mut reply).expect("read reply");
    let host_reply_recv_ns = driver_start.elapsed().as_nanos() as u64;

    // Drain trailing FIN byte if present.
    let mut eof = [0u8; 1];
    let _ = stream.read(&mut eof);

    let rid = u64::from_le_bytes(reply[0..8].try_into().unwrap()) as u32;
    let accept_tsc = u64::from_le_bytes(reply[8..16].try_into().unwrap());
    let enqueue_tsc = u64::from_le_bytes(reply[16..24].try_into().unwrap());
    let dequeue_tsc = u64::from_le_bytes(reply[24..32].try_into().unwrap());
    let compute_start_tsc = u64::from_le_bytes(reply[32..40].try_into().unwrap());
    let compute_end_tsc = u64::from_le_bytes(reply[40..48].try_into().unwrap());
    let reply_done_tsc = u64::from_le_bytes(reply[48..56].try_into().unwrap());
    assert_eq!(rid, request_id, "Pattern B reply id mismatch");

    PatternBSample {
        request_id: rid,
        accept_tsc,
        enqueue_tsc,
        dequeue_tsc,
        compute_start_tsc,
        compute_end_tsc,
        reply_done_tsc,
        host_submit_ns,
        host_reply_recv_ns,
    }
}

fn send_one_persistent_request_pattern_b(
    stream: &mut TcpStream,
    iterations: u32,
    request_id: u32,
    driver_start: Instant,
) -> PatternBSample {
    let mut header = [0u8; 8];
    header[0..4].copy_from_slice(&iterations.to_le_bytes());
    header[4..8].copy_from_slice(&request_id.to_le_bytes());

    let host_submit_ns = driver_start.elapsed().as_nanos() as u64;
    stream.write_all(&header).expect("write request header");
    stream.flush().expect("flush request header");

    let mut reply = [0u8; 56];
    stream.read_exact(&mut reply).expect("read reply");
    let host_reply_recv_ns = driver_start.elapsed().as_nanos() as u64;

    let rid = u64::from_le_bytes(reply[0..8].try_into().unwrap()) as u32;
    let accept_tsc = u64::from_le_bytes(reply[8..16].try_into().unwrap());
    let enqueue_tsc = u64::from_le_bytes(reply[16..24].try_into().unwrap());
    let dequeue_tsc = u64::from_le_bytes(reply[24..32].try_into().unwrap());
    let compute_start_tsc = u64::from_le_bytes(reply[32..40].try_into().unwrap());
    let compute_end_tsc = u64::from_le_bytes(reply[40..48].try_into().unwrap());
    let reply_done_tsc = u64::from_le_bytes(reply[48..56].try_into().unwrap());
    assert_eq!(rid, request_id, "Pattern B persistent reply id mismatch");

    PatternBSample {
        request_id: rid,
        accept_tsc,
        enqueue_tsc,
        dequeue_tsc,
        compute_start_tsc,
        compute_end_tsc,
        reply_done_tsc,
        host_submit_ns,
        host_reply_recv_ns,
    }
}

/// Send the shutdown sentinel (`iterations = 0`). Guest accept loop
/// breaks, drops sender, workers exit as queue drains, main returns.
fn send_shutdown_sentinel_pattern_b(ports: &[u16]) {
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

/// Core Pattern-B workload driver. Sequential (closed-loop) submission
/// — same rationale as Pattern A: one in-flight request at a time keeps
/// the VMM net backend under deterministic load. Queue contention in
/// Pattern B is therefore driven by the worker pool only (not by
/// multiple concurrent host connections).
fn run_pattern_b_workload(
    ports: &[u16],
    intervals: &[Duration],
    iterations_per_request: u32,
    seed_base: u32,
) -> Vec<PatternBSample> {
    let count = intervals.len();
    let driver_start = Instant::now();
    let mut samples = Vec::with_capacity(count);

    for i in 0..count {
        let gap = intervals[i];
        if gap > Duration::from_nanos(0) {
            thread::sleep(gap);
        }
        let request_id = seed_base.wrapping_add(i as u32);
        let sample =
            send_one_request_pattern_b(ports, iterations_per_request, request_id, driver_start);
        samples.push(sample);
    }

    // Keep sort for robustness — sequential submission already yields
    // request_id order, but worker-pool dispatch could in principle
    // race at reply time.
    samples.sort_by_key(|s| s.request_id);
    samples
}

// -----------------------------------------------------------------------
// Pattern-B artifact writer — lc-pattern-b/ path, queue_wait_cycles key
// -----------------------------------------------------------------------

fn pattern_b_results_dir(subdir: &str, tag: &str) -> PathBuf {
    let mut p = PathBuf::from(env!("CARGO_MANIFEST_DIR"));
    // hyperflux-vmm -> hyperflux -> repo root
    p.pop();
    p.pop();
    p.push("results");
    p.push("lc-pattern-b");
    p.push(subdir);
    p.push(tag);
    p
}

fn write_pattern_b_artifact(
    subdir: &str,
    tag: &str,
    samples: &[PatternBSample],
    e2e_cycles: &[u64],
    queue_wait_cycles: &[u64],
    percentile_labels: &[&str],
    percentile_values: &[u64],
) -> PathBuf {
    let dir = pattern_b_results_dir(subdir, tag);
    fs::create_dir_all(&dir).expect("create results dir");
    let path = dir.join("latency_samples.json");

    let mut s = String::new();
    s.push_str("{\n");
    s.push_str("  \"schema_version\": 1,\n");
    s.push_str(&format!("  \"subdir\": \"{}\",\n", subdir));
    s.push_str(&format!("  \"tag\": \"{}\",\n", tag));
    s.push_str("  \"pattern\": \"b\",\n");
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

    s.push_str("  \"queue_wait_cycles\": [");
    for (i, c) in queue_wait_cycles.iter().enumerate() {
        if i > 0 {
            s.push(',');
        }
        s.push_str(&c.to_string());
    }
    s.push_str("],\n");

    s.push_str("  \"samples\": [\n");
    for (i, sm) in samples.iter().enumerate() {
        s.push_str(&format!(
            "    {{\"request_id\": {}, \"accept_tsc\": {}, \"enqueue_tsc\": {}, \"dequeue_tsc\": {}, \"compute_start_tsc\": {}, \"compute_end_tsc\": {}, \"reply_done_tsc\": {}, \"host_submit_ns\": {}, \"host_reply_recv_ns\": {}}}",
            sm.request_id,
            sm.accept_tsc,
            sm.enqueue_tsc,
            sm.dequeue_tsc,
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
// WorkloadMetric telemetry emission
//
// Emits one `workload_metric` NDJSON record per Pattern-B sample into the
// unified telemetry log consumed by `JsonlSink`. This mirrors the
// TPC-H driver's post-reply emission (`eval/tpch/src/bin/driver.rs:295-310`)
// with the following LC-specific semantic overloading of `WorkloadMetric`:
//
//   - `target`          = "lc_b"
//   - `query_id`        = Pattern-B request_id (repurposed — TPC-H-only comment)
//   - `rtt_ns`          = host_reply_recv_ns - host_submit_ns
//   - `submit_tsc`      = enqueue_tsc         (channel enqueue on guest)
//   - `exec_start_tsc`  = dequeue_tsc         (worker dequeue — queue-wait ends)
//   - `exec_end_tsc`    = compute_end_tsc     (compute finished)
//   - `reply_tsc`       = reply_done_tsc      (reply wire send done)
//
// The reply's `accept_tsc` and `compute_start_tsc` are unused by the
// canonical 7-field `WorkloadMetric`.
// They remain in the standalone artifact written by
// `write_pattern_b_artifact` for analyst deep-dives.
//
// Queue-wait non-negativity: `exec_start_tsc - submit_tsc = dequeue - enqueue`
// is a physical invariant (worker can only dequeue after enqueue). The
// smoke test asserts it explicitly as an end-to-end emission regression.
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
        "hyperflux-lc-b-t16b-{tag}-{}-{unique}",
        std::process::id()
    ));
    fs::create_dir_all(&dir).expect("create temp telemetry dir");
    dir.join("telemetry.jsonl")
}

/// Emit one `workload_metric` record per sample into `telemetry_path`.
/// `rdtsc_at_emit` is passed as 0 per the telemetry.rs docstring — the
/// driver has no stable host-rdtsc path and uses the documented placeholder.
fn emit_pattern_b_workload_metrics(telemetry_path: &Path, samples: &[PatternBSample]) {
    let sink = JsonlSink::open(telemetry_path).expect("open JsonlSink for lc_b telemetry");
    for sm in samples {
        let rtt_ns = sm.host_reply_recv_ns.saturating_sub(sm.host_submit_ns);
        let metric = WorkloadMetric {
            target: String::from("lc_b"),
            query_id: sm.request_id,
            rtt_ns,
            submit_tsc: sm.enqueue_tsc,
            exec_start_tsc: sm.dequeue_tsc,
            exec_end_tsc: sm.compute_end_tsc,
            reply_tsc: sm.reply_done_tsc,
        };
        sink.emit_metric(0, &metric)
            .expect("emit lc_b workload_metric");
    }
    sink.flush().expect("flush lc_b telemetry sink");
}

/// Parse `telemetry.jsonl`, return all lines containing `"target":"lc_b"`.
fn read_lc_b_records(telemetry_path: &Path) -> Vec<String> {
    let contents = fs::read_to_string(telemetry_path).expect("read telemetry.jsonl");
    contents
        .lines()
        .filter(|l| !l.is_empty() && l.contains("\"target\":\"lc_b\""))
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

/// Assert the telemetry log holds ≥1 `target:"lc_b"` record AND that every
/// record has `exec_start_tsc >= submit_tsc` (queue-wait non-negative —
/// a request cannot start before it was submitted).
fn assert_lc_b_telemetry_invariants(telemetry_path: &Path, expected_min: usize) {
    let records = read_lc_b_records(telemetry_path);
    assert!(
        records.len() >= expected_min,
        "expected ≥{} lc_b records in {}, got {}. File contents truncated below:\n{}",
        expected_min,
        telemetry_path.display(),
        records.len(),
        records.join("\n").chars().take(2048).collect::<String>()
    );
    for line in &records {
        // Schema discriminator + version (defense-in-depth).
        assert!(
            line.contains("\"kind\":\"workload_metric\""),
            "lc_b record missing workload_metric kind: {}",
            line
        );
        assert!(
            line.contains("\"schema_version\":1"),
            "lc_b record missing schema_version:1: {}",
            line
        );
        let submit = extract_u64_field(line, "submit_tsc");
        let exec_start = extract_u64_field(line, "exec_start_tsc");
        assert!(
            exec_start >= submit,
            "queue-wait negative: exec_start_tsc={} < submit_tsc={} in: {}",
            exec_start,
            submit,
            line
        );
    }
}

// -----------------------------------------------------------------------
// Tests
// -----------------------------------------------------------------------

const PATTERN_B_ITERATIONS: u32 = 30_000;

// Sanity bounds, cycles-valued. End-to-end is wider than Pattern A
// because of the extra channel dispatch hop and worker wake-up; queue
// wait should be small under no contention (closed-loop, one in-flight).
// Conservative elision guard. Live kFlux runs can execute this small
// Fibonacci kernel around 25k cycles, while an actually elided kernel is
// orders of magnitude lower.
const SANITY_P50_LOWER: u64 = 20_000;
const SANITY_P99_UPPER_POISSON: u64 = 10_000_000;
const SANITY_P99_UPPER_STEP: u64 = 15_000_000;
const SANITY_QUEUE_WAIT_P50_UPPER: u64 = 500_000;
const SANITY_QUEUE_WAIT_P99_UPPER: u64 = 5_000_000;

#[test]
fn lc_pattern_b_persistent_gap_smoke() {
    let _test_lock = acquire_test_lock();
    init_tracing();
    normalize_host_affinity();

    let binary = match load_guest_app_binary("lc_microservice_pattern_b") {
        Some(b) => b,
        None => {
            info!("lc_microservice_pattern_b binary not found, skipping test");
            return;
        }
    };

    const COUNT: usize = 16;
    const GAP: Duration = Duration::from_millis(75);

    let host_client = spawn_task(move || {
        thread::sleep(Duration::from_millis(200));
        let (mut stream, _port) =
            connect_any_with_timeout(LC_PATTERN_B_PORTS, Duration::from_secs(10));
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
            samples.push(send_one_persistent_request_pattern_b(
                &mut stream,
                PATTERN_B_ITERATIONS,
                20_000 + i as u32,
                driver_start,
            ));
        }
        drop(stream);
        send_shutdown_sentinel_pattern_b(LC_PATTERN_B_PORTS);
        samples
    });

    let guest_vm = spawn_task(move || run_app_all_active(&binary, 1));

    let samples = recv_task(
        "lc_pattern_b persistent-gap host client",
        host_client,
        Duration::from_secs(120),
    );
    let output = recv_task(
        "lc_pattern_b persistent-gap guest VM",
        guest_vm,
        Duration::from_secs(120),
    );

    assert_eq!(samples.len(), COUNT);
    for (idx, sample) in samples.iter().enumerate() {
        assert_eq!(sample.request_id, 20_000 + idx as u32);
        assert!(
            sample.dequeue_tsc >= sample.enqueue_tsc,
            "negative queue wait for request {}",
            sample.request_id
        );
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
            .contains("lc_microservice_pattern_b: success"),
        "expected success marker. Guest output: '{}'",
        output.serial_output
    );
}

#[test]
fn lc_pattern_b_poisson_smoke() {
    let _test_lock = acquire_test_lock();
    init_tracing();
    normalize_host_affinity();

    let binary = match load_guest_app_binary("lc_microservice_pattern_b") {
        Some(b) => b,
        None => {
            info!("lc_microservice_pattern_b binary not found, skipping test");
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
        let samples = run_pattern_b_workload(LC_PATTERN_B_PORTS, &intervals, PATTERN_B_ITERATIONS, 1);
        send_shutdown_sentinel_pattern_b(LC_PATTERN_B_PORTS);
        samples
    });

    let guest_vm = spawn_task(move || run_app_all_active(&binary, 1));

    let samples = recv_task(
        "lc_pattern_b poisson host client",
        host_client,
        Duration::from_secs(120),
    );
    let output = recv_task(
        "lc_pattern_b poisson guest VM",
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
    // Queue wait = dequeue_tsc - enqueue_tsc
    let mut queue_wait: Vec<u64> = samples
        .iter()
        .map(|s| s.dequeue_tsc.wrapping_sub(s.enqueue_tsc))
        .collect();

    let raw_e2e = e2e.clone();
    let raw_queue_wait = queue_wait.clone();
    let quantiles = [0.50, 0.95, 0.99, 0.999];
    let labels = [
        "p50",
        "p95",
        "p99",
        "p99_9",
        "queue_wait_p50",
        "queue_wait_p95",
        "queue_wait_p99",
        "queue_wait_p99_9",
    ];
    let e2e_values = percentiles(&mut e2e, &quantiles);
    let queue_values = percentiles(&mut queue_wait, &quantiles);
    let values: Vec<u64> = e2e_values
        .iter()
        .chain(queue_values.iter())
        .copied()
        .collect();

    println!(
        "lc_pattern_b_poisson_smoke: count={} e2e p50={} p95={} p99={} p99.9={} | qwait p50={} p99={} cycles (elapsed={:?})",
        COUNT,
        e2e_values[0],
        e2e_values[1],
        e2e_values[2],
        e2e_values[3],
        queue_values[0],
        queue_values[2],
        elapsed
    );
    info!(
        p50 = e2e_values[0],
        p95 = e2e_values[1],
        p99 = e2e_values[2],
        p99_9 = e2e_values[3],
        qwait_p50 = queue_values[0],
        qwait_p99 = queue_values[2],
        "lc_pattern_b poisson percentiles"
    );

    assert!(
        e2e_values[0] > SANITY_P50_LOWER,
        "p50 {} ≤ lower bound {} — compute may have been elided. Guest output: '{}'",
        e2e_values[0],
        SANITY_P50_LOWER,
        output.serial_output
    );
    assert!(
        e2e_values[2] < SANITY_P99_UPPER_POISSON,
        "p99 {} ≥ sanity upper {} — runaway latency",
        e2e_values[2],
        SANITY_P99_UPPER_POISSON
    );
    assert!(
        e2e_values[3] >= e2e_values[2],
        "p99.9 {} < p99 {} — percentile ordering broken",
        e2e_values[3],
        e2e_values[2]
    );
    assert!(
        queue_values[0] < SANITY_QUEUE_WAIT_P50_UPPER,
        "queue-wait p50 {} ≥ {} — unexpected queuing under no contention",
        queue_values[0],
        SANITY_QUEUE_WAIT_P50_UPPER
    );
    assert!(
        queue_values[2] < SANITY_QUEUE_WAIT_P99_UPPER,
        "queue-wait p99 {} ≥ {} — runaway queue-wait",
        queue_values[2],
        SANITY_QUEUE_WAIT_P99_UPPER
    );

    // SLO gate: generous under no contention; verifies the helper.
    let fraction = assert_slo(&raw_e2e, SANITY_P99_UPPER_POISSON, 0.01);
    println!(
        "lc_pattern_b_poisson_smoke: SLO fraction = {:.4} (threshold 0.01)",
        fraction
    );

    // Write artifact.
    let tag = format!("{}_seed{}", unix_ts_seconds(), SEED);
    let path = write_pattern_b_artifact(
        "poisson",
        &tag,
        &samples,
        &raw_e2e,
        &raw_queue_wait,
        &labels,
        &values,
    );
    println!("lc_pattern_b_poisson_smoke: artifact {}", path.display());

    // Emit one workload_metric per sample into the unified
    // telemetry log and assert the lc_b records land with non-negative
    // queue-wait. Emission is batch-after-collection (off the latency
    // path) rather than interleaved with the workload loop — same analytical
    // content, simpler wiring into the existing test.
    let telemetry_path = per_test_telemetry_path("poisson");
    emit_pattern_b_workload_metrics(&telemetry_path, &samples);
    assert_lc_b_telemetry_invariants(&telemetry_path, COUNT);
    println!(
        "lc_pattern_b_poisson_smoke: telemetry {} ({} lc_b records)",
        telemetry_path.display(),
        COUNT
    );

    assert!(
        output
            .serial_output
            .contains("lc_microservice_pattern_b: success"),
        "expected success marker. Guest output: '{}'",
        output.serial_output
    );
}

#[test]
fn lc_pattern_b_step_function_smoke() {
    let _test_lock = acquire_test_lock();
    init_tracing();
    normalize_host_affinity();

    let binary = match load_guest_app_binary("lc_microservice_pattern_b") {
        Some(b) => b,
        None => {
            info!("lc_microservice_pattern_b binary not found, skipping test");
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
        let samples = run_pattern_b_workload(LC_PATTERN_B_PORTS, &intervals, PATTERN_B_ITERATIONS, 1);
        send_shutdown_sentinel_pattern_b(LC_PATTERN_B_PORTS);
        samples
    });

    let guest_vm = spawn_task(move || run_app_all_active(&binary, 1));

    let samples = recv_task(
        "lc_pattern_b step host client",
        host_client,
        Duration::from_secs(120),
    );
    let output = recv_task(
        "lc_pattern_b step guest VM",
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

    // Phase split by request_id (1..=100 low, 101..=200 high).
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
    let mut low_qwait: Vec<u64> = samples
        .iter()
        .filter(|s| (s.request_id as usize) <= LOW_COUNT)
        .map(|s| s.dequeue_tsc.wrapping_sub(s.enqueue_tsc))
        .collect();
    let mut high_qwait: Vec<u64> = samples
        .iter()
        .filter(|s| (s.request_id as usize) > LOW_COUNT)
        .map(|s| s.dequeue_tsc.wrapping_sub(s.enqueue_tsc))
        .collect();

    assert_eq!(low_e2e.len(), LOW_COUNT, "low-phase sample count");
    assert_eq!(high_e2e.len(), HIGH_COUNT, "high-phase sample count");

    let raw_low = low_e2e.clone();
    let raw_high = high_e2e.clone();
    let raw_low_qwait = low_qwait.clone();
    let raw_high_qwait = high_qwait.clone();
    let quantiles = [0.50, 0.95, 0.99, 0.999];
    let low_vals = percentiles(&mut low_e2e, &quantiles);
    let high_vals = percentiles(&mut high_e2e, &quantiles);
    let low_qvals = percentiles(&mut low_qwait, &quantiles);
    let high_qvals = percentiles(&mut high_qwait, &quantiles);

    println!(
        "lc_pattern_b_step_function_smoke: low e2e p50={} p99={} qwait p50={} p99={} | high e2e p50={} p99={} qwait p50={} p99={} cycles (elapsed={:?})",
        low_vals[0],
        low_vals[2],
        low_qvals[0],
        low_qvals[2],
        high_vals[0],
        high_vals[2],
        high_qvals[0],
        high_qvals[2],
        elapsed
    );
    info!(
        low_p50 = low_vals[0],
        low_p99 = low_vals[2],
        high_p50 = high_vals[0],
        high_p99 = high_vals[2],
        "lc_pattern_b step percentiles"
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

    // Combined artifact
    let tag = format!("{}_seed{}", unix_ts_seconds(), SEED);
    let combined_e2e: Vec<u64> = raw_low.iter().chain(raw_high.iter()).copied().collect();
    let combined_qwait: Vec<u64> = raw_low_qwait
        .iter()
        .chain(raw_high_qwait.iter())
        .copied()
        .collect();
    let combined_labels = [
        "low_p50",
        "low_p95",
        "low_p99",
        "low_p99_9",
        "high_p50",
        "high_p95",
        "high_p99",
        "high_p99_9",
        "low_qwait_p50",
        "low_qwait_p95",
        "low_qwait_p99",
        "low_qwait_p99_9",
        "high_qwait_p50",
        "high_qwait_p95",
        "high_qwait_p99",
        "high_qwait_p99_9",
    ];
    let combined_values: Vec<u64> = low_vals
        .iter()
        .chain(high_vals.iter())
        .chain(low_qvals.iter())
        .chain(high_qvals.iter())
        .copied()
        .collect();
    let path = write_pattern_b_artifact(
        "step_function",
        &tag,
        &samples,
        &combined_e2e,
        &combined_qwait,
        &combined_labels,
        &combined_values,
    );
    println!(
        "lc_pattern_b_step_function_smoke: artifact {}",
        path.display()
    );

    assert!(
        output
            .serial_output
            .contains("lc_microservice_pattern_b: success"),
        "expected success marker. Guest output: '{}'",
        output.serial_output
    );
}
