//! tpch-selfloop-driver — host-side telemetry collector for guest self-loop runs.
//!
//! Writes a `run.cfg` to a temp directory, waits for the self-loop guest VM
//! to finish its query loop and connect to the drain port, reads the binary
//! drain packet, verifies the header, and emits one `WorkloadMetric` JSONL
//! record per `PerQueryMetric` to a telemetry log file.
//!
//! ## Typical workflow
//!
//! ```text
//! # 1. Start the driver — it prints the config dir path and blocks.
//! tpch-selfloop-driver --query q1 --queries 100 --duration-ms 30000 &
//!
//! # 2. Boot the guest VM using the printed config dir as attached_dirs["config"],
//! #    your dataset dir as attached_dirs["data"].
//! #    The driver will unblock automatically when the VM drains.
//! ```
//!
//! ## Drain port mapping
//!
//! | Query | Port |
//! |-------|------|
//! | q1    | 9093 |
//! | q6    | 9094 |
//!
//! ## Drain packet wire format (mirrors tpch_common)
//!
//! `DrainHeader` (32 B LE) followed by `record_count × PerQueryMetric` (32 B LE each).
//!
//! ## JSONL output
//!
//! One `WorkloadMetric` object per line, in the format of
//! `docs/reference/telemetry-format.md`.

use std::fs;
use std::io::{BufWriter, Write};
use std::path::PathBuf;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use tpch_dataset_gen::{connect_drain, read_drain, WorkloadMetric, WORKLOAD_METRIC_SCHEMA_VERSION};

// ── Drain protocol constants (mirror of tpch_common) ─────────────────────────

const Q1_SELFLOOP_DRAIN_PORT: u16 = 9093;
const Q6_SELFLOOP_DRAIN_PORT: u16 = 9094;
const QUERY_KIND_Q1: u32 = 1;
const QUERY_KIND_Q6: u32 = 2;

// ── Query type ────────────────────────────────────────────────────────────────

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum QueryType {
    Q1,
    Q6,
}

impl QueryType {
    fn drain_port(self) -> u16 {
        match self {
            QueryType::Q1 => Q1_SELFLOOP_DRAIN_PORT,
            QueryType::Q6 => Q6_SELFLOOP_DRAIN_PORT,
        }
    }
    fn query_kind(self) -> u32 {
        match self {
            QueryType::Q1 => QUERY_KIND_Q1,
            QueryType::Q6 => QUERY_KIND_Q6,
        }
    }
    fn target_name(self) -> &'static str {
        match self {
            QueryType::Q1 => "q1_selfloop",
            QueryType::Q6 => "q6_selfloop",
        }
    }
}

// ── CLI ───────────────────────────────────────────────────────────────────────

struct Args {
    query: QueryType,
    queries: u32,
    duration_ms: u64,
    telemetry_log: Option<PathBuf>,
    connect_timeout_ms: u64,
}

fn print_usage() {
    eprintln!("tpch-selfloop-driver — self-loop drain collector and telemetry emitter");
    eprintln!();
    eprintln!("USAGE:");
    eprintln!("  tpch-selfloop-driver --query {{q1|q6}} [OPTIONS]");
    eprintln!();
    eprintln!("OPTIONS:");
    eprintln!("  --query <q1|q6>           query to collect  (required)");
    eprintln!("  --queries <N>             max query count written to run.cfg  [default: 1000]");
    eprintln!("  --duration-ms <D>         max run time (ms) written to run.cfg [default: 30000]");
    eprintln!("  --telemetry-log <PATH>    JSONL output  [default: eval/tpch/runs/<ts>/selfloop-telemetry.jsonl]");
    eprintln!(
        "  --connect-timeout-ms <T>  drain connect timeout ms  [default: duration_ms×2 + 30 000]"
    );
    eprintln!("  --help, -h                show this message");
    eprintln!();
    eprintln!("The driver writes run.cfg to a tempdir, prints the path, then polls");
    eprintln!("127.0.0.1:<port> (9093=q1, 9094=q6) until the guest VM connects.");
    eprintln!("Boot the VM with attached_dirs[\"config\"] = printed path.");
}

fn require_next(flag: &str, args: &[String], i: usize) {
    if i >= args.len() {
        eprintln!("error: {} requires a value", flag);
        std::process::exit(1);
    }
}

fn parse_args() -> Args {
    let raw: Vec<String> = std::env::args().collect();
    let mut query: Option<QueryType> = None;
    let mut queries: u32 = 1_000;
    let mut duration_ms: u64 = 30_000;
    let mut telemetry_log = None;
    let mut connect_timeout_ms: u64 = 0; // 0 = derive

    let mut i = 1usize;
    while i < raw.len() {
        match raw[i].as_str() {
            "--help" | "-h" => {
                print_usage();
                std::process::exit(0);
            }
            "--query" => {
                i += 1;
                require_next("--query", &raw, i);
                query = Some(match raw[i].as_str() {
                    "q1" => QueryType::Q1,
                    "q6" => QueryType::Q6,
                    other => {
                        eprintln!("error: --query must be q1 or q6, got {:?}", other);
                        std::process::exit(1);
                    }
                });
            }
            "--queries" => {
                i += 1;
                require_next("--queries", &raw, i);
                queries = raw[i].parse::<u32>().unwrap_or_else(|_| {
                    eprintln!("error: --queries must be a u32");
                    std::process::exit(1);
                });
            }
            "--duration-ms" => {
                i += 1;
                require_next("--duration-ms", &raw, i);
                duration_ms = raw[i].parse::<u64>().unwrap_or_else(|_| {
                    eprintln!("error: --duration-ms must be a u64");
                    std::process::exit(1);
                });
            }
            "--telemetry-log" => {
                i += 1;
                require_next("--telemetry-log", &raw, i);
                telemetry_log = Some(PathBuf::from(&raw[i]));
            }
            "--connect-timeout-ms" => {
                i += 1;
                require_next("--connect-timeout-ms", &raw, i);
                connect_timeout_ms = raw[i].parse::<u64>().unwrap_or_else(|_| {
                    eprintln!("error: --connect-timeout-ms must be a u64");
                    std::process::exit(1);
                });
            }
            other => {
                eprintln!("error: unknown argument {:?}", other);
                std::process::exit(1);
            }
        }
        i += 1;
    }

    let query = query.unwrap_or_else(|| {
        eprintln!("error: --query <q1|q6> is required");
        std::process::exit(1);
    });

    if connect_timeout_ms == 0 {
        // duration_ms × 2 + 30 s slack, minimum 60 s.
        connect_timeout_ms = duration_ms
            .saturating_mul(2)
            .saturating_add(30_000)
            .max(60_000);
    }

    Args {
        query,
        queries,
        duration_ms,
        telemetry_log,
        connect_timeout_ms,
    }
}

// ── Config directory ──────────────────────────────────────────────────────────

/// Create a tempdir containing `run.cfg`; return the directory path.
fn make_config_dir(queries: u32, duration_ms: u64) -> PathBuf {
    let ns = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .subsec_nanos();
    let dir = std::env::temp_dir().join(format!("hf-selfloop-cfg-{}-{}", std::process::id(), ns));
    fs::create_dir_all(&dir).unwrap_or_else(|e| {
        eprintln!("error: cannot create config dir {:?}: {}", dir, e);
        std::process::exit(1);
    });
    let content = format!("queries={}\nduration_ms={}\n", queries, duration_ms);
    fs::write(dir.join("run.cfg"), &content).unwrap_or_else(|e| {
        eprintln!("error: cannot write run.cfg: {}", e);
        std::process::exit(1);
    });
    dir
}

// TCP helpers and drain parser extracted to tpch_dataset_gen::connect_drain / read_drain.

// ── Telemetry writer ──────────────────────────────────────────────────────────

fn default_telemetry_path() -> PathBuf {
    let ts = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs();
    PathBuf::from(format!("eval/tpch/runs/{}/selfloop-telemetry.jsonl", ts))
}

fn open_telemetry_writer(path: &PathBuf) -> BufWriter<fs::File> {
    if let Some(parent) = path.parent() {
        if !parent.as_os_str().is_empty() {
            fs::create_dir_all(parent).unwrap_or_else(|e| {
                eprintln!("warning: cannot create telemetry parent dir: {}", e);
            });
        }
    }
    let file = fs::OpenOptions::new()
        .create(true)
        .append(true)
        .open(path)
        .unwrap_or_else(|e| {
            eprintln!("error: cannot open telemetry log {:?}: {}", path, e);
            std::process::exit(1);
        });
    BufWriter::new(file)
}

// ── main ─────────────────────────────────────────────────────────────────────

fn main() {
    let args = parse_args();

    // ── 1. Write run.cfg ──────────────────────────────────────────────────────
    let config_dir = make_config_dir(args.queries, args.duration_ms);
    println!("config_dir={}", config_dir.display());
    eprintln!(
        "tpch-selfloop-driver: run.cfg written → {:?}",
        config_dir.join("run.cfg")
    );
    eprintln!(
        "  queries={} duration_ms={}",
        args.queries, args.duration_ms
    );
    eprintln!(
        "  Boot guest with attached_dirs[\"config\"] = {:?}",
        config_dir
    );

    // ── 2. Open telemetry writer ──────────────────────────────────────────────
    let telemetry_path = args
        .telemetry_log
        .clone()
        .unwrap_or_else(default_telemetry_path);
    let mut writer = open_telemetry_writer(&telemetry_path);
    eprintln!("tpch-selfloop-driver: telemetry → {:?}", telemetry_path);

    // ── 3. Poll drain port ────────────────────────────────────────────────────
    let port = args.query.drain_port();
    let timeout = Duration::from_millis(args.connect_timeout_ms);
    eprintln!(
        "tpch-selfloop-driver: waiting on 127.0.0.1:{} (timeout {}ms) …",
        port, args.connect_timeout_ms
    );

    let mut stream = match connect_drain(port, timeout) {
        Some(s) => s,
        None => {
            eprintln!(
                "error: timed out waiting for drain on port {} after {:?}",
                port, timeout
            );
            let _ = fs::remove_dir_all(&config_dir);
            std::process::exit(1);
        }
    };
    stream.set_read_timeout(Some(Duration::from_secs(30))).ok();
    eprintln!("tpch-selfloop-driver: drain connected");

    // ── 4. Parse drain packet ─────────────────────────────────────────────────
    let drain = match read_drain(&mut stream) {
        Ok(d) => d,
        Err(msg) => {
            eprintln!("error: drain parse failed: {}", msg);
            let _ = fs::remove_dir_all(&config_dir);
            std::process::exit(1);
        }
    };
    drop(stream);

    if drain.query_kind != args.query.query_kind() {
        eprintln!(
            "error: drain query_kind={} ≠ expected {} (--query {:?})",
            drain.query_kind,
            args.query.query_kind(),
            args.query
        );
        let _ = fs::remove_dir_all(&config_dir);
        std::process::exit(1);
    }
    if drain.records.len() > args.queries as usize {
        eprintln!(
            "error: drain record_count {} > --queries {}",
            drain.records.len(),
            args.queries
        );
        let _ = fs::remove_dir_all(&config_dir);
        std::process::exit(1);
    }
    eprintln!(
        "tpch-selfloop-driver: drain ok — {} records, total_wall_tsc={}",
        drain.records.len(),
        drain.total_wall_tsc
    );

    // ── 5. Emit WorkloadMetric JSONL ──────────────────────────────────────────
    let target = args.query.target_name();
    for rec in &drain.records {
        let metric = WorkloadMetric {
            kind: "workload_metric".to_string(),
            schema_version: WORKLOAD_METRIC_SCHEMA_VERSION,
            rdtsc_at_emit: 0, // no host TSC available in this crate
            target: target.to_string(),
            query_id: rec.seq,
            rtt_ns: 0, // no host round-trip in self-loop mode
            submit_tsc: rec.submit_tsc,
            exec_start_tsc: rec.exec_start_tsc,
            exec_end_tsc: rec.exec_end_tsc,
            reply_tsc: rec.exec_end_tsc, // no reply phase; use exec_end as proxy
        };
        match serde_json::to_string(&metric) {
            Ok(json) => {
                let _ = writer.write_all(json.as_bytes());
                let _ = writer.write_all(b"\n");
            }
            Err(e) => eprintln!("warning: serialize WorkloadMetric failed: {}", e),
        }
    }
    let _ = writer.flush();

    println!(
        "tpch-selfloop-driver: done — {} records → {}",
        drain.records.len(),
        telemetry_path.display()
    );

    // Clean up tempdir.
    let _ = fs::remove_dir_all(&config_dir);
}
