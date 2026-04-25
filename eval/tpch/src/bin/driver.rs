//! tpch-driver — host-side TPC-H query driver loop.
//!
//! Drives one TCP query per connection against any combination of Q1/Q6 guest
//! apps declared in a scenario JSON file. Collects per-target RTT latencies
//! into an HDR histogram and prints P50/P95/P99/max summaries at the end.
//!
//! ## Usage
//!
//! ```
//! tpch-driver --scenario eval/scenarios/tpch-smoke.json
//! tpch-driver --scenario eval/scenarios/tpch-smoke.json \
//!             --telemetry-log eval/tpch/runs/run-01/telemetry.jsonl
//! ```
//!
//! ## Scenario JSON format
//!
//! ```json
//! {
//!   "host":       "127.0.0.1",
//!   "iterations": 20,
//!   "targets": [
//!     { "name": "q1", "port": 9091, "query_type": "Q1" },
//!     { "name": "q6", "port": 9092, "query_type": "Q6" }
//!   ]
//! }
//! ```
//!
//! ## Shutdown
//!
//! After all iterations the driver sends a shutdown sentinel
//! (`query_id = 0xFFFF`) to each target so the guest accept loop exits cleanly.

use std::io::{Read, Write};
use std::net::TcpStream;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Instant;

use hdrhistogram::Histogram;
use serde::Deserialize;

use tpch_dataset_gen::{
    parse_q1_reply, parse_q6_reply, NullSink, TelemetrySink, WorkloadMetricFileSink,
};

// ── Scenario config ───────────────────────────────────────────────────────────

#[derive(Debug, Deserialize)]
struct ScenarioConfig {
    /// IP address or hostname of the VM running the guest apps.
    host: String,
    /// Number of query iterations to run per target.
    iterations: u32,
    /// Ordered list of query targets to drive.
    targets: Vec<TargetConfig>,
}

#[derive(Debug, Deserialize)]
struct TargetConfig {
    /// Symbolic label used in log output (e.g. "q1", "q6").
    name: String,
    /// TCP port the guest app listens on.
    port: u16,
    /// Query type string; must be "Q1" or "Q6".
    query_type: String,
}

// ── CLI ───────────────────────────────────────────────────────────────────────

struct Args {
    scenario: PathBuf,
    /// Path for the JSONL telemetry log; wired to FileSink.
    telemetry_log: Option<PathBuf>,
}

fn print_usage() {
    eprintln!("tpch-driver — host-side TPC-H query driver");
    eprintln!();
    eprintln!("USAGE:");
    eprintln!("  tpch-driver --scenario <PATH> [--telemetry-log <PATH>]");
    eprintln!();
    eprintln!("OPTIONS:");
    eprintln!("  --scenario <PATH>      scenario JSON config (required)");
    eprintln!("  --telemetry-log <PATH> JSONL telemetry output path");
    eprintln!("                         [default: eval/tpch/runs/<timestamp>/telemetry.jsonl]");
    eprintln!("  --help, -h             show this message");
}

fn parse_args() -> Args {
    let raw: Vec<String> = std::env::args().collect();
    let mut scenario: Option<PathBuf> = None;
    let mut telemetry_log: Option<PathBuf> = None;

    let mut i = 1usize;
    while i < raw.len() {
        match raw[i].as_str() {
            "--help" | "-h" => {
                print_usage();
                std::process::exit(0);
            }
            "--scenario" => {
                i += 1;
                require_next("--scenario", &raw, i);
                scenario = Some(PathBuf::from(&raw[i]));
            }
            "--telemetry-log" => {
                i += 1;
                require_next("--telemetry-log", &raw, i);
                telemetry_log = Some(PathBuf::from(&raw[i]));
            }
            other => {
                eprintln!("error: unknown argument {:?}", other);
                eprintln!("Run with --help for usage.");
                std::process::exit(1);
            }
        }
        i += 1;
    }

    let scenario = scenario.unwrap_or_else(|| {
        eprintln!("error: --scenario <PATH> is required");
        std::process::exit(1);
    });

    Args {
        scenario,
        telemetry_log,
    }
}

fn require_next(flag: &str, args: &[String], i: usize) {
    if i >= args.len() {
        eprintln!("error: {} requires a value", flag);
        std::process::exit(1);
    }
}

// ── Request builders ──────────────────────────────────────────────────────────

/// Build a 12-byte Q1 request: `u32 query_id` (LE) + `u64 submit_tsc` (LE).
fn q1_request(query_id: u32, submit_tsc: u64) -> [u8; 12] {
    let mut buf = [0u8; 12];
    buf[0..4].copy_from_slice(&query_id.to_le_bytes());
    buf[4..12].copy_from_slice(&submit_tsc.to_le_bytes());
    buf
}

/// Build an 8-byte Q6 request: `u32 query_id` (LE) + `u32 _pad=0`.
fn q6_request(query_id: u32) -> [u8; 8] {
    let mut buf = [0u8; 8];
    buf[0..4].copy_from_slice(&query_id.to_le_bytes());
    // buf[4..8] is already zeroed
    buf
}

// ── I/O helpers ───────────────────────────────────────────────────────────────

/// Read exactly `buf.len()` bytes from `stream`. Returns `false` on EOF or error.
fn read_exact(stream: &mut TcpStream, buf: &mut [u8]) -> bool {
    let mut got = 0;
    while got < buf.len() {
        match stream.read(&mut buf[got..]) {
            Ok(0) => return false,
            Ok(n) => got += n,
            Err(_) => return false,
        }
    }
    true
}

// ── Per-target driver loop ────────────────────────────────────────────────────

/// Drive `iters` queries against one target on a single persistent TCP
/// connection, populate a latency histogram, and call `sink.on_reply` for
/// each successfully parsed reply.
///
/// One TCP connection is opened before the query loop and reused for all
/// iterations.  The shutdown sentinel (`query_id = 0xFFFF`) is sent on the
/// same stream at the end so the guest accept loop exits cleanly.
fn run_target(cfg: &TargetConfig, host: &str, iters: u32, sink: &Arc<dyn TelemetrySink>) {
    let addr = format!("{}:{}", host, cfg.port);

    // Histogram: 1 ns to 60 s, 3 significant figures.
    let mut hist: Histogram<u64> =
        Histogram::new_with_bounds(1, 60_000_000_000, 3).expect("histogram bounds");

    // Open ONE persistent connection for the full batch.
    let mut stream = match TcpStream::connect(&addr) {
        Ok(s) => s,
        Err(e) => {
            eprintln!("[{}] connect failed: {}", cfg.name, e);
            return;
        }
    };

    for seq in 0..iters {
        let query_id = seq + 1;

        let t0 = Instant::now();

        // Send request.
        let send_ok = match cfg.query_type.as_str() {
            "Q1" => stream.write_all(&q1_request(query_id, 0)).is_ok(),
            "Q6" => stream.write_all(&q6_request(query_id)).is_ok(),
            other => {
                eprintln!("[{}] unknown query_type {:?}", cfg.name, other);
                false
            }
        };
        if !send_ok {
            eprintln!("[{}] send failed (iter {})", cfg.name, seq);
            continue;
        }

        // Receive and parse reply.
        let reply_opt = match cfg.query_type.as_str() {
            "Q1" => {
                let mut buf = [0u8; 264];
                if read_exact(&mut stream, &mut buf) {
                    let rtt = t0.elapsed();
                    parse_q1_reply(&buf, &cfg.name, rtt)
                } else {
                    eprintln!("[{}] short or broken Q1 reply (iter {})", cfg.name, seq);
                    None
                }
            }
            "Q6" => {
                let mut buf = [0u8; 48];
                if read_exact(&mut stream, &mut buf) {
                    let rtt = t0.elapsed();
                    parse_q6_reply(&buf, &cfg.name, rtt)
                } else {
                    eprintln!("[{}] short or broken Q6 reply (iter {})", cfg.name, seq);
                    None
                }
            }
            _ => None,
        };

        if let Some(reply) = reply_opt {
            let rtt_ns = (reply.rtt.as_nanos() as u64).max(1);
            let _ = hist.record(rtt_ns);
            sink.on_reply(&reply);
        }
    }

    // Send shutdown sentinel on the same stream so the guest accept loop exits.
    match cfg.query_type.as_str() {
        "Q1" => {
            let _ = stream.write_all(&q1_request(0xFFFF, 0));
        }
        "Q6" => {
            let _ = stream.write_all(&q6_request(0xFFFF));
        }
        _ => {}
    }
    drop(stream);

    // Print per-target summary.
    if hist.len() == 0 {
        eprintln!(
            "[{}] no successful replies — cannot print latency summary",
            cfg.name
        );
        return;
    }
    println!(
        "[{}] {} queries  P50={:.3}ms  P95={:.3}ms  P99={:.3}ms  max={:.3}ms",
        cfg.name,
        hist.len(),
        hist.value_at_quantile(0.50) as f64 / 1_000_000.0,
        hist.value_at_quantile(0.95) as f64 / 1_000_000.0,
        hist.value_at_quantile(0.99) as f64 / 1_000_000.0,
        hist.max() as f64 / 1_000_000.0,
    );
}

// ── Telemetry path helper ─────────────────────────────────────────────────────

/// Default telemetry log path: `eval/tpch/runs/<unix-seconds>/telemetry.jsonl`.
fn default_telemetry_path() -> PathBuf {
    use std::time::{SystemTime, UNIX_EPOCH};
    let ts = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs();
    PathBuf::from(format!("eval/tpch/runs/{}/telemetry.jsonl", ts))
}

// ── main ─────────────────────────────────────────────────────────────────────

fn main() {
    let args = parse_args();

    // Load scenario config.
    let raw = std::fs::read_to_string(&args.scenario).unwrap_or_else(|e| {
        eprintln!("error: cannot read scenario {:?}: {}", args.scenario, e);
        std::process::exit(1);
    });
    let cfg: ScenarioConfig = serde_json::from_str(&raw).unwrap_or_else(|e| {
        eprintln!("error: invalid scenario JSON in {:?}: {}", args.scenario, e);
        std::process::exit(1);
    });

    // Build the telemetry sink: WorkloadMetricFileSink when --telemetry-log is
    // supplied, NullSink otherwise.
    let telemetry_path = args.telemetry_log.unwrap_or_else(default_telemetry_path);
    let sink: Arc<dyn TelemetrySink> = match WorkloadMetricFileSink::new(&telemetry_path) {
        Ok(s) => {
            eprintln!("tpch-driver: telemetry → {:?}", telemetry_path);
            Arc::new(s)
        }
        Err(e) => {
            eprintln!(
                "warning: cannot open telemetry log {:?}: {} — using NullSink",
                telemetry_path, e
            );
            Arc::new(NullSink)
        }
    };

    println!(
        "tpch-driver: scenario {:?}  iterations={}  targets={}",
        args.scenario,
        cfg.iterations,
        cfg.targets.len()
    );

    for target in &cfg.targets {
        println!(
            "[{}] → {}:{}  {} iterations",
            target.name, cfg.host, target.port, cfg.iterations
        );
        run_target(target, &cfg.host, cfg.iterations, &sink);
    }

    println!("tpch-driver: done");
}
