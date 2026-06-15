use std::fs;
use std::io::Write;
use std::net::{SocketAddr, TcpStream};
use std::sync::atomic::Ordering;
use std::thread;
use std::time::{Duration, Instant};

use eval_webserver::{DriverConfig, RatePhase, RunSummary, run_wrk2};
use serde_json::json;
use webserver_common::DEFAULT_PORT;

use super::{Workload, WorkloadContext, WorkloadError};
use crate::config::{LoadShape, VmConfig, WebserverEndpoint, WorkloadKind};

const SERVER_READY_TIMEOUT: Duration = Duration::from_secs(30);
const SERVER_READY_ATTEMPT_TIMEOUT: Duration = Duration::from_millis(100);
const SERVER_READY_RETRY_INTERVAL: Duration = Duration::from_millis(50);

pub struct WebserverWorkload {
    endpoint: WebserverEndpoint,
    compute_iters: u32,
    load: LoadShape,
    wrk_threads: u32,
    connections: u32,
    warmup_seconds: u64,
    telemetry_interval: Option<Duration>,
}

impl WebserverWorkload {
    pub fn from_vm(vm: &VmConfig) -> Result<Self, WorkloadError> {
        let WorkloadKind::WebserverLc {
            endpoint,
            compute_iters,
            load,
            wrk_threads,
            connections,
            warmup_seconds,
            telemetry_interval_s,
        } = &vm.workload
        else {
            return Err(WorkloadError::Other(
                "WebserverWorkload::from_vm called for non-webserver VM".into(),
            ));
        };
        Ok(Self {
            endpoint: *endpoint,
            compute_iters: *compute_iters,
            load: load.clone(),
            wrk_threads: *wrk_threads,
            connections: *connections,
            warmup_seconds: *warmup_seconds,
            telemetry_interval: telemetry_interval_s.map(Duration::from_secs),
        })
    }

    fn driver_config(&self, ctx: &WorkloadContext) -> DriverConfig {
        let addr = format!("{}:{}", ctx.network_target_host, DEFAULT_PORT);
        DriverConfig {
            addr,
            endpoint: self.endpoint.to_common(self.compute_iters),
            threads: self.wrk_threads as usize,
            connections: self.connections as usize,
            rate_rps: fallback_rate(&self.load),
            rate_phases: rate_phases_from_ctx(ctx),
            duration: ctx.duration,
            warmup_seconds: 0,
            backend_label: "hyperflux".to_string(),
            out_dir: ctx.snapshot_dir.join("webserver"),
            wrk2_path: None,
            sample_interval: self.telemetry_interval,
        }
    }

    fn warmup_config(&self, cfg: &DriverConfig, ctx: &WorkloadContext) -> DriverConfig {
        DriverConfig {
            rate_rps: cfg.rate_rps.min(1000.0).max(1.0),
            rate_phases: Vec::new(),
            duration: Duration::from_secs(self.warmup_seconds),
            warmup_seconds: 0,
            backend_label: "hyperflux-warmup".to_string(),
            out_dir: ctx.snapshot_dir.join("webserver-warmup"),
            sample_interval: None,
            ..cfg.clone()
        }
    }
}

impl Workload for WebserverWorkload {
    fn kind(&self) -> &'static str {
        "webserver_lc"
    }

    fn run(&mut self, ctx: &WorkloadContext) -> Result<(), WorkloadError> {
        if ctx.vm_id.is_none() {
            ctx.mark_ready();
            let Some(anchor) = ctx.wait_for_phase_start() else {
                return Ok(());
            };
            let deadline = anchor.instant + ctx.duration;
            while Instant::now() < deadline && !ctx.stop_flag.load(Ordering::Relaxed) {
                thread::sleep(Duration::from_millis(50));
            }
            return Ok(());
        }

        let cfg = self.driver_config(ctx);
        wait_for_server_ready(&cfg.addr)?;
        if self.warmup_seconds > 0 {
            let warmup = self.warmup_config(&cfg, ctx);
            run_wrk2(&warmup).map_err(WorkloadError::Other)?;
        }

        ctx.mark_ready();
        let Some(_anchor) = ctx.wait_for_phase_start() else {
            return Ok(());
        };
        let summary = run_wrk2(&cfg).map_err(WorkloadError::Other)?;
        write_interval_telemetry(ctx, &summary)?;
        write_lc_driver_summary(ctx, &summary)?;
        eprintln!(
            "[webserver] vm={} complete: requests={} throughput={:.2}req/s p99={}ns errors={}",
            ctx.scenario_vm_id,
            summary.measured_requests,
            summary.measured_requests_per_sec,
            summary.p99_ns,
            summary.errors
        );
        Ok(())
    }
}

fn wait_for_server_ready(addr: &str) -> Result<(), WorkloadError> {
    let socket: SocketAddr = addr
        .parse()
        .map_err(|e| WorkloadError::Other(format!("invalid webserver address {addr}: {e}")))?;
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
        "webserver readiness connect {addr} failed before {:?}: {}",
        SERVER_READY_TIMEOUT,
        last_error
            .map(|e| e.to_string())
            .unwrap_or_else(|| "no attempts made".to_string())
    )))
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

fn rate_phases_from_ctx(ctx: &WorkloadContext) -> Vec<RatePhase> {
    ctx.phase_plan
        .phases
        .iter()
        .filter_map(|phase| {
            let duration_ns = phase.end_offset_ns.checked_sub(phase.start_offset_ns)?;
            if duration_ns == 0 {
                return None;
            }
            let rate = phase.lc_rate_qps?;
            Some(RatePhase {
                name: phase.name.clone(),
                duration: Duration::from_nanos(duration_ns),
                rate_rps: rate,
                measured: phase.measured,
            })
        })
        .collect()
}

fn write_interval_telemetry(
    ctx: &WorkloadContext,
    summary: &RunSummary,
) -> Result<(), WorkloadError> {
    let raw = ctx.snapshot_dir.join("raw");
    fs::create_dir_all(&raw)?;
    let path = raw.join(format!("webserver-intervals-{}.jsonl", ctx.scenario_vm_id));
    let mut file = fs::File::create(&path)?;
    for interval in &summary.intervals {
        let start_offset_ns = (interval.start_offset_s * 1_000_000_000.0).round() as u64;
        let end_offset_ns = (interval.end_offset_s * 1_000_000_000.0).round() as u64;
        let value = json!({
            "kind": "webserver_interval",
            "schema_version": 1,
            "target": "webserver_lc",
            "scenario_vm_id": ctx.scenario_vm_id,
            "phase": interval.phase_name,
            "interval": interval.interval_name,
            "bin_index": interval.bin_index,
            "measured": interval.measured,
            "start_offset_ns": start_offset_ns,
            "end_offset_ns": end_offset_ns,
            "duration_s": interval.duration_s,
            "target_rps": interval.target_rps,
            "requests": interval.requests,
            "requests_per_sec": interval.requests_per_sec,
            "p50_ns": interval.p50_ns,
            "p95_ns": interval.p95_ns,
            "p99_ns": interval.p99_ns,
            "p999_ns": interval.p999_ns,
            "max_ns": interval.max_ns,
            "socket_errors": interval.socket_errors,
        });
        serde_json::to_writer(&mut file, &value).map_err(|e| {
            WorkloadError::Other(format!("serialize webserver interval failed: {e}"))
        })?;
        file.write_all(b"\n")?;
    }
    Ok(())
}

fn write_lc_driver_summary(
    ctx: &WorkloadContext,
    summary: &RunSummary,
) -> Result<(), WorkloadError> {
    let raw = ctx.snapshot_dir.join("raw");
    fs::create_dir_all(&raw)?;
    let mut phase_stats = serde_json::Map::new();
    for phase in &summary.phases {
        let scheduled = (phase.target_rps * phase.duration_s).round().max(0.0) as u64;
        let matched = phase.requests.saturating_sub(phase.socket_errors);
        phase_stats.insert(
            phase.name.clone(),
            json!({
                "scheduled": scheduled,
                "sent": phase.requests,
                "matched": matched,
                "emitted": matched,
                "late_dropped": 0,
                "in_flight": 0,
                "matched_unemitted": 0,
                "unaccounted": scheduled.saturating_sub(matched),
                "source": "wrk2",
                "p50_ns": phase.p50_ns,
                "p95_ns": phase.p95_ns,
                "p99_ns": phase.p99_ns,
                "p999_ns": phase.p999_ns,
                "max_ns": phase.max_ns
            }),
        );
    }
    let payload = json!({
        "schema_version": 1,
        "workload": "webserver_lc",
        "phase_stats": phase_stats
    });
    let bytes = serde_json::to_vec_pretty(&payload)
        .map_err(|e| WorkloadError::Other(format!("serialize webserver summary failed: {e}")))?;
    fs::write(raw.join("lc-driver-summary-webserver.json"), bytes)?;
    Ok(())
}
