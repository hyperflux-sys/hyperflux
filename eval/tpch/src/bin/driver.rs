//! tpch-driver: host-side TPC-H query load generator.
//!
//! Supports the original fixed-iteration mode and an open-loop target-rate
//! mode. In target-rate mode one producer samples aggregate inter-arrivals
//! from an exponential distribution and dispatches to persistent connection
//! workers.

use std::io::{Read, Write};
use std::net::TcpStream;
use std::path::PathBuf;
use std::sync::mpsc;
use std::sync::Arc;
use std::thread;
use std::time::{Duration, Instant};

use hdrhistogram::Histogram;
use serde::{Deserialize, Serialize};

use tpch_dataset_gen::{
    parse_q1_reply, parse_q6_reply, NullSink, TelemetrySink, WorkloadMetricFileSink,
};
use tpch_q1_common::{build_q1_request, Q1_REPLY_LEN, SHUTDOWN_SENTINEL};

#[derive(Debug, Deserialize)]
struct ScenarioConfig {
    host: String,
    #[serde(default)]
    iterations: Option<u32>,
    #[serde(default)]
    rate_rps: Option<f64>,
    #[serde(default)]
    duration_s: Option<f64>,
    #[serde(default)]
    connections: Option<u32>,
    #[serde(default)]
    seed: Option<u64>,
    targets: Vec<TargetConfig>,
}

#[derive(Debug, Clone, Deserialize)]
struct TargetConfig {
    name: String,
    port: u16,
    query_type: String,
}

struct Args {
    scenario: PathBuf,
    telemetry_log: Option<PathBuf>,
    summary_json: Option<PathBuf>,
    rate_rps: Option<f64>,
    duration_s: Option<f64>,
    connections: Option<u32>,
    seed: Option<u64>,
}

#[derive(Clone, Copy)]
struct RateMode {
    rate_rps: f64,
    duration: Duration,
    connections: u32,
    seed: u64,
}

#[derive(Serialize)]
struct DriverRunSummary {
    scenario: String,
    mode: String,
    iterations: Option<u32>,
    rate_rps: Option<f64>,
    duration_sec: Option<f64>,
    connections: Option<u32>,
    seed: Option<u64>,
    targets: Vec<TargetRunSummary>,
}

#[derive(Serialize)]
struct TargetRunSummary {
    name: String,
    host: String,
    port: u16,
    query_type: String,
    successful_queries: u64,
    p50_ms: Option<f64>,
    p95_ms: Option<f64>,
    p99_ms: Option<f64>,
    max_ms: Option<f64>,
}

fn print_usage() {
    eprintln!("tpch-driver --scenario PATH [options]");
    eprintln!();
    eprintln!("Options:");
    eprintln!("  --telemetry-log PATH     JSONL telemetry output path");
    eprintln!("  --summary-json PATH      Machine-readable run summary path");
    eprintln!("  --rate-rps N             Open-loop target RPS per target");
    eprintln!("  --duration-sec N         Open-loop duration in seconds");
    eprintln!("  --connections N          Open-loop persistent TCP connections [default: 1]");
    eprintln!("  --seed N                 Deterministic inter-arrival seed [default: 1]");
    eprintln!("  --help, -h               Show this message");
}

fn parse_args() -> Args {
    let raw: Vec<String> = std::env::args().collect();
    let mut scenario = None;
    let mut telemetry_log = None;
    let mut summary_json = None;
    let mut rate_rps = None;
    let mut duration_s = None;
    let mut connections = None;
    let mut seed = None;

    let mut i = 1usize;
    while i < raw.len() {
        match raw[i].as_str() {
            "--help" | "-h" => {
                print_usage();
                std::process::exit(0);
            }
            "--scenario" => {
                i += 1;
                scenario = Some(PathBuf::from(value("--scenario", &raw, i)));
            }
            "--telemetry-log" => {
                i += 1;
                telemetry_log = Some(PathBuf::from(value("--telemetry-log", &raw, i)));
            }
            "--summary-json" => {
                i += 1;
                summary_json = Some(PathBuf::from(value("--summary-json", &raw, i)));
            }
            "--rate-rps" => {
                i += 1;
                rate_rps = Some(parse_positive_f64(
                    "--rate-rps",
                    value("--rate-rps", &raw, i),
                ));
            }
            "--duration-sec" => {
                i += 1;
                duration_s = Some(parse_positive_f64(
                    "--duration-sec",
                    value("--duration-sec", &raw, i),
                ));
            }
            "--connections" => {
                i += 1;
                let parsed = value("--connections", &raw, i)
                    .parse::<u32>()
                    .unwrap_or_else(|_| die("--connections must be a positive integer"));
                if parsed == 0 {
                    die("--connections must be a positive integer");
                }
                connections = Some(parsed);
            }
            "--seed" => {
                i += 1;
                seed = Some(
                    value("--seed", &raw, i)
                        .parse::<u64>()
                        .unwrap_or_else(|_| die("--seed must be an integer")),
                );
            }
            other => die(&format!("unknown argument {other:?}")),
        }
        i += 1;
    }

    let scenario = scenario.unwrap_or_else(|| die("--scenario PATH is required"));
    Args {
        scenario,
        telemetry_log,
        summary_json,
        rate_rps,
        duration_s,
        connections,
        seed,
    }
}

fn value<'a>(flag: &str, args: &'a [String], i: usize) -> &'a str {
    if i >= args.len() {
        die(&format!("{flag} requires a value"));
    }
    &args[i]
}

fn parse_positive_f64(flag: &str, raw: &str) -> f64 {
    let value = raw
        .parse::<f64>()
        .unwrap_or_else(|_| die(&format!("{flag} must be a positive number")));
    if !value.is_finite() || value <= 0.0 {
        die(&format!("{flag} must be a positive number"));
    }
    value
}

fn die(message: &str) -> ! {
    eprintln!("error: {message}");
    eprintln!("Run with --help for usage.");
    std::process::exit(2);
}

fn q6_request(query_id: u32) -> [u8; 8] {
    let mut buf = [0u8; 8];
    buf[0..4].copy_from_slice(&query_id.to_le_bytes());
    buf
}

fn read_exact(stream: &mut TcpStream, buf: &mut [u8]) -> bool {
    let mut got = 0;
    while got < buf.len() {
        match stream.read(&mut buf[got..]) {
            Ok(0) | Err(_) => return false,
            Ok(n) => got += n,
        }
    }
    true
}

fn drive_one_query(
    stream: &mut TcpStream,
    cfg: &TargetConfig,
    query_id: u32,
    sink: &Arc<dyn TelemetrySink>,
) -> Option<u64> {
    let t0 = Instant::now();
    let send_ok = match cfg.query_type.as_str() {
        "Q1" => stream
            .write_all(&build_q1_request(query_id, host_submit_ticks()))
            .is_ok(),
        "Q6" => stream.write_all(&q6_request(query_id)).is_ok(),
        other => {
            eprintln!("[{}] unknown query_type {:?}", cfg.name, other);
            false
        }
    };
    if !send_ok {
        eprintln!("[{}] send failed (query_id={})", cfg.name, query_id);
        return None;
    }

    let reply = match cfg.query_type.as_str() {
        "Q1" => {
            let mut buf = [0u8; Q1_REPLY_LEN];
            if read_exact(stream, &mut buf) {
                parse_q1_reply(&buf, &cfg.name, t0.elapsed())
            } else {
                eprintln!("[{}] short or broken Q1 reply", cfg.name);
                None
            }
        }
        "Q6" => {
            let mut buf = [0u8; 48];
            if read_exact(stream, &mut buf) {
                parse_q6_reply(&buf, &cfg.name, t0.elapsed())
            } else {
                eprintln!("[{}] short or broken Q6 reply", cfg.name);
                None
            }
        }
        _ => None,
    }?;

    let rtt_ns = (reply.rtt.as_nanos() as u64).max(1);
    sink.on_reply(&reply);
    Some(rtt_ns)
}

fn send_shutdown(host: &str, cfg: &TargetConfig) {
    let addr = format!("{}:{}", host, cfg.port);
    if let Ok(mut stream) = TcpStream::connect(&addr) {
        match cfg.query_type.as_str() {
            "Q1" => {
                let _ = stream.write_all(&build_q1_request(SHUTDOWN_SENTINEL, 0));
            }
            "Q6" => {
                let _ = stream.write_all(&q6_request(SHUTDOWN_SENTINEL));
            }
            _ => {}
        }
    }
}

fn run_target_iterations(
    cfg: &TargetConfig,
    host: &str,
    iters: u32,
    sink: &Arc<dyn TelemetrySink>,
) -> TargetRunSummary {
    let addr = format!("{}:{}", host, cfg.port);
    let mut hist = new_histogram();
    let mut stream = match TcpStream::connect(&addr) {
        Ok(s) => s,
        Err(e) => {
            eprintln!("[{}] connect failed: {}", cfg.name, e);
            return summarize_target(cfg, host, &hist);
        }
    };

    for seq in 0..iters {
        if let Some(rtt_ns) = drive_one_query(&mut stream, cfg, seq + 1, sink) {
            let _ = hist.record(rtt_ns);
        }
    }

    send_shutdown(host, cfg);
    print_summary(&cfg.name, &hist);
    summarize_target(cfg, host, &hist)
}

fn run_target_rate(
    cfg: &TargetConfig,
    host: &str,
    mode: RateMode,
    sink: &Arc<dyn TelemetrySink>,
) -> TargetRunSummary {
    let mut threads = Vec::with_capacity(mode.connections as usize);
    let mut senders = Vec::with_capacity(mode.connections as usize);
    let deadline = Instant::now() + mode.duration;

    for conn_idx in 0..mode.connections {
        let (tx, rx) = mpsc::channel::<u32>();
        senders.push(tx);
        let cfg = cfg.clone();
        let host = host.to_string();
        let sink = Arc::clone(sink);
        threads.push(thread::spawn(move || {
            let addr = format!("{}:{}", host, cfg.port);
            let mut hist = new_histogram();
            let mut stream = match TcpStream::connect(&addr) {
                Ok(s) => s,
                Err(e) => {
                    eprintln!("[{}:{}] connect failed: {}", cfg.name, conn_idx, e);
                    return hist;
                }
            };

            for query_id in rx {
                if let Some(rtt_ns) = drive_one_query(&mut stream, &cfg, query_id, &sink) {
                    let _ = hist.record(rtt_ns);
                } else {
                    break;
                }
            }
            hist
        }));
    }

    let mut rng = Lcg::new(mode.seed);
    let mut query_id = 1u32;
    let mut next_conn = 0usize;
    while Instant::now() < deadline && !senders.is_empty() {
        let sleep_for = rng.exponential_interval(mode.rate_rps);
        if sleep_for > Duration::ZERO {
            thread::sleep(sleep_for);
        }
        if Instant::now() >= deadline {
            break;
        }

        let mut sent = false;
        for _ in 0..senders.len() {
            let idx = next_conn % senders.len();
            next_conn += 1;
            if senders[idx].send(query_id).is_ok() {
                sent = true;
                break;
            }
        }
        if !sent {
            break;
        }

        query_id = query_id.wrapping_add(1);
        if query_id == SHUTDOWN_SENTINEL {
            query_id = query_id.wrapping_add(1);
        }
    }
    drop(senders);

    let mut merged = new_histogram();
    for handle in threads {
        match handle.join() {
            Ok(hist) => {
                let _ = merged.add(&hist);
            }
            Err(_) => eprintln!("[{}] loadgen thread panicked", cfg.name),
        }
    }

    send_shutdown(host, cfg);
    print_summary(&cfg.name, &merged);
    summarize_target(cfg, host, &merged)
}

struct Lcg {
    state: u64,
}

impl Lcg {
    fn new(seed: u64) -> Self {
        Self { state: seed.max(1) }
    }

    fn next_u64(&mut self) -> u64 {
        self.state = self
            .state
            .wrapping_mul(6_364_136_223_846_793_005)
            .wrapping_add(1);
        self.state
    }

    fn next_open_unit(&mut self) -> f64 {
        let v = self.next_u64() >> 11;
        ((v as f64) + 1.0) / ((1u64 << 53) as f64 + 1.0)
    }

    fn exponential_interval(&mut self, rate_per_sec: f64) -> Duration {
        let u = self.next_open_unit();
        let seconds = -u.ln() / rate_per_sec;
        Duration::from_secs_f64(seconds)
    }
}

fn new_histogram() -> Histogram<u64> {
    Histogram::new_with_bounds(1, 60_000_000_000, 3).expect("histogram bounds")
}

fn print_summary(name: &str, hist: &Histogram<u64>) {
    if hist.len() == 0 {
        eprintln!("[{}] no successful replies", name);
        return;
    }
    println!(
        "[{}] {} queries  P50={:.3}ms  P95={:.3}ms  P99={:.3}ms  max={:.3}ms",
        name,
        hist.len(),
        hist.value_at_quantile(0.50) as f64 / 1_000_000.0,
        hist.value_at_quantile(0.95) as f64 / 1_000_000.0,
        hist.value_at_quantile(0.99) as f64 / 1_000_000.0,
        hist.max() as f64 / 1_000_000.0,
    );
}

fn summarize_target(cfg: &TargetConfig, host: &str, hist: &Histogram<u64>) -> TargetRunSummary {
    let to_ms = |ns: u64| ns as f64 / 1_000_000.0;
    let has_samples = hist.len() > 0;
    TargetRunSummary {
        name: cfg.name.clone(),
        host: host.to_string(),
        port: cfg.port,
        query_type: cfg.query_type.clone(),
        successful_queries: hist.len(),
        p50_ms: has_samples.then(|| to_ms(hist.value_at_quantile(0.50))),
        p95_ms: has_samples.then(|| to_ms(hist.value_at_quantile(0.95))),
        p99_ms: has_samples.then(|| to_ms(hist.value_at_quantile(0.99))),
        max_ms: has_samples.then(|| to_ms(hist.max())),
    }
}

fn default_telemetry_path() -> PathBuf {
    use std::time::{SystemTime, UNIX_EPOCH};
    let ts = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs();
    PathBuf::from(format!("eval/tpch/runs/{}/telemetry.jsonl", ts))
}

#[inline]
fn host_submit_ticks() -> u64 {
    #[cfg(target_arch = "x86_64")]
    unsafe {
        core::arch::x86_64::_rdtsc()
    }
    #[cfg(not(target_arch = "x86_64"))]
    {
        0
    }
}

fn main() {
    let args = parse_args();
    let raw = std::fs::read_to_string(&args.scenario).unwrap_or_else(|e| {
        eprintln!("error: cannot read scenario {:?}: {}", args.scenario, e);
        std::process::exit(1);
    });
    let cfg: ScenarioConfig = serde_json::from_str(&raw).unwrap_or_else(|e| {
        eprintln!("error: invalid scenario JSON in {:?}: {}", args.scenario, e);
        std::process::exit(1);
    });

    let telemetry_path = args.telemetry_log.unwrap_or_else(default_telemetry_path);
    let sink: Arc<dyn TelemetrySink> = match WorkloadMetricFileSink::new(&telemetry_path) {
        Ok(s) => {
            eprintln!("tpch-driver: telemetry -> {:?}", telemetry_path);
            Arc::new(s)
        }
        Err(e) => {
            eprintln!(
                "warning: cannot open telemetry log {:?}: {} - using NullSink",
                telemetry_path, e
            );
            Arc::new(NullSink)
        }
    };

    let rate_mode = args.rate_rps.or(cfg.rate_rps).map(|rate_rps| RateMode {
        rate_rps,
        duration: Duration::from_secs_f64(args.duration_s.or(cfg.duration_s).unwrap_or(30.0)),
        connections: args.connections.or(cfg.connections).unwrap_or(1).max(1),
        seed: args.seed.or(cfg.seed).unwrap_or(1),
    });
    let iterations = cfg.iterations.unwrap_or(20);

    println!(
        "tpch-driver: scenario {:?} targets={} mode={}",
        args.scenario,
        cfg.targets.len(),
        if rate_mode.is_some() {
            "target-rate"
        } else {
            "fixed-iterations"
        }
    );

    let mut summaries = Vec::with_capacity(cfg.targets.len());
    for target in &cfg.targets {
        let summary = match rate_mode {
            Some(mode) => {
                println!(
                    "[{}] -> {}:{} rate={} rps duration={:.3}s connections={}",
                    target.name,
                    cfg.host,
                    target.port,
                    mode.rate_rps,
                    mode.duration.as_secs_f64(),
                    mode.connections
                );
                run_target_rate(target, &cfg.host, mode, &sink)
            }
            None => {
                println!(
                    "[{}] -> {}:{} {} iterations",
                    target.name, cfg.host, target.port, iterations
                );
                run_target_iterations(target, &cfg.host, iterations, &sink)
            }
        };
        summaries.push(summary);
    }

    if let Some(path) = args.summary_json {
        if let Some(parent) = path.parent() {
            if !parent.as_os_str().is_empty() {
                std::fs::create_dir_all(parent).unwrap_or_else(|e| {
                    eprintln!("error: cannot create summary directory {:?}: {}", parent, e);
                    std::process::exit(1);
                });
            }
        }
        let summary = DriverRunSummary {
            scenario: args.scenario.display().to_string(),
            mode: if rate_mode.is_some() {
                "target-rate".to_string()
            } else {
                "fixed-iterations".to_string()
            },
            iterations: rate_mode.is_none().then_some(iterations),
            rate_rps: rate_mode.map(|mode| mode.rate_rps),
            duration_sec: rate_mode.map(|mode| mode.duration.as_secs_f64()),
            connections: rate_mode.map(|mode| mode.connections),
            seed: rate_mode.map(|mode| mode.seed),
            targets: summaries,
        };
        let encoded = serde_json::to_string_pretty(&summary).unwrap_or_else(|e| {
            eprintln!("error: cannot encode summary JSON: {}", e);
            std::process::exit(1);
        });
        std::fs::write(&path, format!("{encoded}\n")).unwrap_or_else(|e| {
            eprintln!("error: cannot write summary {:?}: {}", path, e);
            std::process::exit(1);
        });
        eprintln!("tpch-driver: summary -> {:?}", path);
    }

    println!("tpch-driver: done");
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn exponential_intervals_are_positive_and_deterministic() {
        let mut a = Lcg::new(7);
        let mut b = Lcg::new(7);
        for _ in 0..16 {
            let ia = a.exponential_interval(1000.0);
            let ib = b.exponential_interval(1000.0);
            assert!(ia > Duration::ZERO);
            assert_eq!(ia, ib);
        }
    }
}
