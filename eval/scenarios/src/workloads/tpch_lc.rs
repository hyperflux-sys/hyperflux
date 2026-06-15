use std::fs;
use std::io::{Read, Write};
use std::net::{SocketAddr, TcpStream};
use std::path::{Path, PathBuf};
use std::sync::atomic::Ordering;
use std::sync::{Arc, Mutex, mpsc};
use std::thread;
use std::time::{Duration, Instant};

use hyperflux_common::telemetry::{WorkloadMetric as CommonWorkloadMetric, WorkloadMetricSink};
use hyperflux_vmm::AttachedDirSpec;
use serde_json::json;
use tpch_dataset_gen::parse_q1_reply;

use super::{Workload, WorkloadContext, WorkloadError};
use crate::config::{LoadShape, TpchQuery, VmConfig, WorkloadKind};

const Q1_PORT: u16 = 9091;
const Q1_REQUEST_LEN: usize = 12;
const Q1_REPLY_LEN: usize = 264;
const SHUTDOWN_SENTINEL: u32 = 0xFFFF;
const SERVER_READY_TIMEOUT: Duration = Duration::from_secs(60);
const SERVER_READY_ATTEMPT_TIMEOUT: Duration = Duration::from_millis(100);
const SERVER_READY_RETRY_INTERVAL: Duration = Duration::from_millis(100);

pub struct TpchLcWorkload {
    query: TpchQuery,
    sf: f64,
    dataset_dir_override: Option<PathBuf>,
    load: LoadShape,
    connections: u32,
    seed: u64,
}

#[derive(Clone)]
struct Request {
    phase_idx: usize,
    query_id: u32,
}

struct PhaseStats {
    name: String,
    measured: bool,
    duration_s: f64,
    target_rps: f64,
    scheduled: u64,
    sent: u64,
    successful: u64,
    errors: u64,
    latencies_ns: Vec<u64>,
}

impl TpchLcWorkload {
    pub fn from_vm(vm: &VmConfig) -> Result<Self, WorkloadError> {
        let WorkloadKind::TpchLc {
            query,
            sf,
            dataset_dir_override,
            load,
            connections,
            seed,
        } = &vm.workload
        else {
            return Err(WorkloadError::Other(
                "TpchLcWorkload::from_vm called for non-tpch-lc VM".into(),
            ));
        };
        Ok(Self {
            query: *query,
            sf: *sf,
            dataset_dir_override: dataset_dir_override.clone(),
            load: load.clone(),
            connections: *connections,
            seed: *seed,
        })
    }

    fn target_rate(&self) -> f64 {
        fallback_rate(&self.load)
    }
}

impl Workload for TpchLcWorkload {
    fn kind(&self) -> &'static str {
        "tpch_lc"
    }

    fn attached_dirs(
        &mut self,
        _ctx: &WorkloadContext,
    ) -> Result<Vec<AttachedDirSpec>, WorkloadError> {
        let dataset_dir = self
            .dataset_dir_override
            .clone()
            .or_else(|| std::env::var("TPCH_DATASET_DIR").ok().map(PathBuf::from))
            .ok_or_else(|| {
                WorkloadError::Other(
                    "tpch_lc requires dataset_dir_override or TPCH_DATASET_DIR".into(),
                )
            })?;
        Ok(vec![AttachedDirSpec {
            label: "data".into(),
            host_path: resolve_repo_path(&dataset_dir),
        }])
    }

    fn run(&mut self, ctx: &WorkloadContext) -> Result<(), WorkloadError> {
        if self.query != TpchQuery::Q1 {
            return Err(WorkloadError::Other(
                "tpch_lc currently supports only q1".into(),
            ));
        }

        if ctx.vm_id.is_none() {
            ctx.mark_ready();
            return drain_idle(ctx);
        }

        let addr = format!("{}:{}", ctx.network_target_host, Q1_PORT);
        wait_for_server_ready(&addr)?;
        ctx.mark_ready();
        let Some(anchor) = ctx.wait_for_phase_start() else {
            return Ok(());
        };

        let phase_stats = Arc::new(
            ctx.phase_plan
                .phases
                .iter()
                .map(|phase| {
                    let duration_ns = phase.end_offset_ns.saturating_sub(phase.start_offset_ns);
                    let duration_s = duration_ns as f64 / 1_000_000_000.0;
                    let target_rps = phase.lc_rate_qps.unwrap_or(0.0);
                    Mutex::new(PhaseStats {
                        name: phase.name.clone(),
                        measured: phase.measured,
                        duration_s,
                        target_rps,
                        scheduled: (duration_s * target_rps).round().max(0.0) as u64,
                        sent: 0,
                        successful: 0,
                        errors: 0,
                        latencies_ns: Vec::new(),
                    })
                })
                .collect::<Vec<_>>(),
        );

        let mut senders = Vec::with_capacity(self.connections as usize);
        let mut handles = Vec::with_capacity(self.connections as usize);
        for conn_idx in 0..self.connections {
            let (tx, rx) = mpsc::channel::<Request>();
            senders.push(tx);
            let worker_addr = addr.clone();
            let worker_stats = Arc::clone(&phase_stats);
            let sink = ctx.telemetry_sink.clone();
            handles.push(thread::spawn(move || {
                run_worker(conn_idx, &worker_addr, rx, worker_stats, sink)
            }));
        }

        let mut rng = Lcg::new(self.seed);
        let mut next_conn = 0usize;
        let mut query_id = 1u32;
        for (phase_idx, phase) in ctx.phase_plan.phases.iter().enumerate() {
            if ctx.stop_flag.load(Ordering::Relaxed) {
                break;
            }
            let phase_start = anchor.instant + Duration::from_nanos(phase.start_offset_ns);
            let phase_end = anchor.instant + Duration::from_nanos(phase.end_offset_ns);
            sleep_until_or_stop(phase_start, &ctx.stop_flag);
            if ctx.stop_flag.load(Ordering::Relaxed) || Instant::now() >= phase_end {
                continue;
            }

            let rate = phase.lc_rate_qps.unwrap_or(0.0);
            if rate <= 0.0 {
                sleep_until_or_stop(phase_end, &ctx.stop_flag);
                continue;
            }

            while !ctx.stop_flag.load(Ordering::Relaxed) {
                let sleep_for = rng.exponential_interval(rate);
                if sleep_for > Duration::ZERO {
                    thread::sleep(sleep_for);
                }
                if ctx.stop_flag.load(Ordering::Relaxed) || Instant::now() >= phase_end {
                    break;
                }
                let req = Request {
                    phase_idx,
                    query_id,
                };
                query_id = next_query_id(query_id);
                let mut sent = false;
                for _ in 0..senders.len() {
                    let idx = next_conn % senders.len();
                    next_conn += 1;
                    if senders[idx].send(req.clone()).is_ok() {
                        sent = true;
                        break;
                    }
                }
                let mut stats = phase_stats[phase_idx].lock().expect("phase stats poisoned");
                if sent {
                    stats.sent = stats.sent.saturating_add(1);
                } else {
                    stats.errors = stats.errors.saturating_add(1);
                    break;
                }
            }
        }

        drop(senders);
        for handle in handles {
            if handle.join().is_err() {
                return Err(WorkloadError::Other(
                    "tpch_lc worker thread panicked".into(),
                ));
            }
        }
        send_shutdown(&addr);
        write_summary(ctx, self, &phase_stats)?;

        eprintln!(
            "[tpch-lc] vm={} complete: query={} target_rate={:.2}rps connections={}",
            ctx.scenario_vm_id,
            self.query.target(),
            self.target_rate(),
            self.connections
        );
        Ok(())
    }
}

fn run_worker(
    conn_idx: u32,
    addr: &str,
    rx: mpsc::Receiver<Request>,
    phase_stats: Arc<Vec<Mutex<PhaseStats>>>,
    sink: Option<Arc<dyn WorkloadMetricSink>>,
) {
    let mut stream = match TcpStream::connect(addr) {
        Ok(stream) => stream,
        Err(error) => {
            eprintln!("[tpch-lc:{conn_idx}] connect {addr} failed: {error}");
            for req in rx {
                let mut stats = phase_stats[req.phase_idx]
                    .lock()
                    .expect("phase stats poisoned");
                stats.errors = stats.errors.saturating_add(1);
            }
            return;
        }
    };

    for req in rx {
        match drive_q1(&mut stream, req.query_id, sink.as_ref()) {
            Ok(rtt_ns) => {
                let mut stats = phase_stats[req.phase_idx]
                    .lock()
                    .expect("phase stats poisoned");
                stats.successful = stats.successful.saturating_add(1);
                stats.latencies_ns.push(rtt_ns);
            }
            Err(error) => {
                eprintln!(
                    "[tpch-lc:{conn_idx}] query {} failed: {error}",
                    req.query_id
                );
                let mut stats = phase_stats[req.phase_idx]
                    .lock()
                    .expect("phase stats poisoned");
                stats.errors = stats.errors.saturating_add(1);
                return;
            }
        }
    }
}

fn drive_q1(
    stream: &mut TcpStream,
    query_id: u32,
    sink: Option<&Arc<dyn WorkloadMetricSink>>,
) -> Result<u64, WorkloadError> {
    let submit_tsc = read_host_tsc();
    let t0 = Instant::now();
    stream.write_all(&q1_request(query_id, submit_tsc))?;
    let mut buf = [0u8; Q1_REPLY_LEN];
    read_exact(stream, &mut buf)?;
    let rtt_ns = (t0.elapsed().as_nanos() as u64).max(1);
    let reply = parse_q1_reply(&buf, "q1", Duration::from_nanos(rtt_ns))
        .ok_or_else(|| WorkloadError::Other("failed to parse Q1 reply".into()))?;
    if let Some(sink) = sink {
        let metric = CommonWorkloadMetric {
            target: "q1".to_string(),
            query_id: reply.query_id,
            rtt_ns,
            submit_tsc: reply.submit_tsc,
            exec_start_tsc: reply.exec_start_tsc,
            exec_end_tsc: reply.exec_end_tsc,
            reply_tsc: reply.reply_tsc,
        };
        sink.emit_metric(read_host_tsc(), &metric)
            .map_err(WorkloadError::Io)?;
    }
    Ok(rtt_ns)
}

fn q1_request(query_id: u32, submit_tsc: u64) -> [u8; Q1_REQUEST_LEN] {
    let mut buf = [0u8; Q1_REQUEST_LEN];
    buf[0..4].copy_from_slice(&query_id.to_le_bytes());
    buf[4..12].copy_from_slice(&submit_tsc.to_le_bytes());
    buf
}

fn read_exact(stream: &mut TcpStream, buf: &mut [u8]) -> Result<(), WorkloadError> {
    let mut got = 0usize;
    while got < buf.len() {
        match stream.read(&mut buf[got..]) {
            Ok(0) => {
                return Err(WorkloadError::Other(format!(
                    "short Q1 reply: {got}/{} bytes",
                    buf.len()
                )));
            }
            Ok(n) => got += n,
            Err(error) => return Err(WorkloadError::Io(error)),
        }
    }
    Ok(())
}

fn send_shutdown(addr: &str) {
    if let Ok(mut stream) = TcpStream::connect(addr) {
        let _ = stream.write_all(&q1_request(SHUTDOWN_SENTINEL, 0));
    }
}

fn wait_for_server_ready(addr: &str) -> Result<(), WorkloadError> {
    let socket: SocketAddr = addr
        .parse()
        .map_err(|e| WorkloadError::Other(format!("invalid TPC-H LC address {addr}: {e}")))?;
    let deadline = Instant::now() + SERVER_READY_TIMEOUT;
    let mut last_error = None;
    while Instant::now() < deadline {
        match TcpStream::connect_timeout(&socket, SERVER_READY_ATTEMPT_TIMEOUT) {
            Ok(stream) => {
                drop(stream);
                return Ok(());
            }
            Err(error) => {
                last_error = Some(error);
                thread::sleep(SERVER_READY_RETRY_INTERVAL);
            }
        }
    }
    Err(WorkloadError::Other(format!(
        "TPC-H LC readiness connect {addr} failed before {:?}: {}",
        SERVER_READY_TIMEOUT,
        last_error
            .map(|e| e.to_string())
            .unwrap_or_else(|| "no attempts made".to_string())
    )))
}

fn write_summary(
    ctx: &WorkloadContext,
    workload: &TpchLcWorkload,
    phase_stats: &Arc<Vec<Mutex<PhaseStats>>>,
) -> Result<(), WorkloadError> {
    let out_dir = ctx.snapshot_dir.join("tpch-lc");
    fs::create_dir_all(&out_dir)?;

    let mut measured_latencies = Vec::new();
    let mut measured_successful = 0u64;
    let mut measured_errors = 0u64;
    let mut measured_duration_s = 0.0f64;
    let mut phases = Vec::new();
    for stats in phase_stats.iter() {
        let stats = stats.lock().expect("phase stats poisoned");
        if stats.measured {
            measured_latencies.extend_from_slice(&stats.latencies_ns);
            measured_successful = measured_successful.saturating_add(stats.successful);
            measured_errors = measured_errors.saturating_add(stats.errors);
            measured_duration_s += stats.duration_s;
        }
        phases.push(json!({
            "name": stats.name,
            "measured": stats.measured,
            "duration_s": stats.duration_s,
            "target_rps": stats.target_rps,
            "scheduled": stats.scheduled,
            "sent": stats.sent,
            "successful_queries": stats.successful,
            "errors": stats.errors,
            "p50_ns": quantile(&stats.latencies_ns, 0.50),
            "p95_ns": quantile(&stats.latencies_ns, 0.95),
            "p99_ns": quantile(&stats.latencies_ns, 0.99),
            "p999_ns": quantile(&stats.latencies_ns, 0.999),
            "max_ns": stats.latencies_ns.iter().copied().max()
        }));
    }

    let throughput_qps = if measured_duration_s > 0.0 {
        measured_successful as f64 / measured_duration_s
    } else {
        0.0
    };
    let payload = json!({
        "schema_version": 1,
        "backend_label": "hyperflux",
        "workload": "tpch_lc",
        "query": workload.query.target(),
        "sf": workload.sf,
        "connections": workload.connections,
        "seed": workload.seed,
        "rate_rps": workload.target_rate(),
        "duration_s": ctx.duration.as_secs_f64(),
        "successful_queries": measured_successful,
        "errors": measured_errors,
        "throughput_qps": throughput_qps,
        "p50_ns": quantile(&measured_latencies, 0.50),
        "p95_ns": quantile(&measured_latencies, 0.95),
        "p99_ns": quantile(&measured_latencies, 0.99),
        "p999_ns": quantile(&measured_latencies, 0.999),
        "max_ns": measured_latencies.iter().copied().max(),
        "phases": phases
    });
    let bytes = serde_json::to_vec_pretty(&payload)
        .map_err(|e| WorkloadError::Other(format!("serialize tpch_lc summary failed: {e}")))?;
    fs::write(out_dir.join("summary.json"), bytes)?;
    Ok(())
}

fn quantile(values: &[u64], q: f64) -> Option<u64> {
    if values.is_empty() {
        return None;
    }
    let mut sorted = values.to_vec();
    sorted.sort_unstable();
    let rank = ((sorted.len() as f64) * q).ceil() as usize;
    let idx = rank.saturating_sub(1).min(sorted.len() - 1);
    Some(sorted[idx])
}

fn fallback_rate(load: &LoadShape) -> f64 {
    match load {
        LoadShape::Poisson { mean_qps, .. } => *mean_qps,
        LoadShape::StepFunction { rate_high_qps, .. } => *rate_high_qps,
        LoadShape::PhasedStepFunction { phases, .. } => phases
            .iter()
            .find(|phase| phase.measured && phase.lc_pressure)
            .or_else(|| phases.iter().find(|phase| phase.measured))
            .map(|phase| phase.rate_qps)
            .unwrap_or(1.0),
    }
}

fn sleep_until_or_stop(deadline: Instant, stop_flag: &std::sync::atomic::AtomicBool) {
    while Instant::now() < deadline && !stop_flag.load(Ordering::Relaxed) {
        let remaining = deadline.saturating_duration_since(Instant::now());
        thread::sleep(remaining.min(Duration::from_millis(25)));
    }
}

fn drain_idle(ctx: &WorkloadContext) -> Result<(), WorkloadError> {
    let Some(anchor) = ctx.wait_for_phase_start() else {
        return Ok(());
    };
    let deadline = anchor.instant + ctx.duration;
    while !ctx.stop_flag.load(Ordering::Relaxed) && Instant::now() < deadline {
        thread::sleep(Duration::from_millis(50));
    }
    eprintln!("[tpch-lc] vm={} drained idle", ctx.scenario_vm_id);
    Ok(())
}

fn resolve_repo_path(path: &Path) -> PathBuf {
    if path.is_absolute() || path.exists() {
        return normalize_existing_path(path);
    }
    normalize_existing_path(&repo_root().join(path))
}

fn repo_root() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .parent()
        .and_then(Path::parent)
        .map(Path::to_path_buf)
        .unwrap_or_else(|| PathBuf::from("."))
}

fn normalize_existing_path(path: &Path) -> PathBuf {
    path.canonicalize().unwrap_or_else(|_| path.to_path_buf())
}

fn next_query_id(query_id: u32) -> u32 {
    let next = query_id.wrapping_add(1);
    if next == SHUTDOWN_SENTINEL {
        next.wrapping_add(1)
    } else {
        next
    }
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

#[inline]
fn read_host_tsc() -> u64 {
    #[cfg(target_arch = "x86_64")]
    unsafe {
        core::arch::x86_64::_rdtsc()
    }
    #[cfg(not(target_arch = "x86_64"))]
    {
        0
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn quantile_uses_nearest_rank() {
        let values = [10, 20, 30, 40];
        assert_eq!(quantile(&values, 0.50), Some(20));
        assert_eq!(quantile(&values, 0.99), Some(40));
    }

    #[test]
    fn next_query_id_skips_shutdown_sentinel() {
        assert_eq!(next_query_id(SHUTDOWN_SENTINEL - 1), SHUTDOWN_SENTINEL + 1);
    }
}
