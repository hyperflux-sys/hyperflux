use std::fs;
use std::net::{SocketAddr, TcpStream};
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::thread;
use std::time::{Duration, Instant};

use eval_x264::{DriverConfig, LatencyRecord, RunSummary, run_closed_loop_with_records};
use hyperflux_common::telemetry::{WorkloadMetric, WorkloadMetricSink};
use hyperflux_vmm::AttachedDirSpec;
use x264_common::{DEFAULT_PORT, RunConfig};

use super::{Workload, WorkloadContext, WorkloadError};
use crate::config::{VmConfig, WorkloadKind};

const SERVER_READY_TIMEOUT: Duration = Duration::from_secs(30);
const SERVER_READY_ATTEMPT_TIMEOUT: Duration = Duration::from_millis(100);
const SERVER_READY_RETRY_INTERVAL: Duration = Duration::from_millis(50);
const TARGET: &str = "x264_be";

pub struct X264Workload {
    elf_path: Option<PathBuf>,
    width: u16,
    height: u16,
    frames: u16,
    qp: u8,
    search_range: u8,
    connections: usize,
    workers: usize,
    seed: u64,
    max_connections: usize,
    active_start: Duration,
    active_duration: Option<Duration>,
}

impl X264Workload {
    pub fn from_vm(vm: &VmConfig) -> Result<Self, WorkloadError> {
        let WorkloadKind::X264Be {
            width,
            height,
            frames,
            qp,
            search_range,
            connections,
            workers,
            seed,
            max_connections,
            active_start_s,
            active_duration_s,
        } = &vm.workload
        else {
            return Err(WorkloadError::Other(
                "X264Workload::from_vm called for non-x264 VM".into(),
            ));
        };
        let elf_path = if vm.guest_elf.is_none()
            && vm.hyperflux_config.is_none()
            && vm.guest_elf_by_lc_pattern.is_empty()
        {
            find_x264_elf()
        } else {
            None
        };
        Ok(Self {
            elf_path,
            width: *width,
            height: *height,
            frames: *frames,
            qp: *qp,
            search_range: *search_range,
            connections: *connections,
            workers: *workers,
            seed: *seed,
            max_connections: (*max_connections).max((*connections).saturating_add(1)),
            active_start: Duration::from_secs(active_start_s.unwrap_or(0)),
            active_duration: active_duration_s.map(Duration::from_secs),
        })
    }

    fn run_config(&self) -> RunConfig {
        RunConfig {
            port: DEFAULT_PORT,
            max_connections: self.max_connections,
            workers: self.workers,
            default_width: self.width,
            default_height: self.height,
            default_frames: self.frames,
            default_qp: self.qp,
            default_search_range: self.search_range,
        }
    }

    fn driver_config(&self, ctx: &WorkloadContext) -> DriverConfig {
        DriverConfig {
            addr: format!("{}:{}", ctx.network_target_host, DEFAULT_PORT),
            duration: self.active_duration.unwrap_or_else(|| {
                ctx.duration
                    .checked_sub(self.active_start)
                    .unwrap_or(Duration::ZERO)
            }),
            connections: self.connections,
            width: self.width,
            height: self.height,
            frames: self.frames,
            qp: self.qp,
            search_range: self.search_range,
            seed: self.seed,
            backend_label: "hyperflux".to_string(),
            out_dir: ctx.snapshot_dir.join("x264"),
            summary_json: Some(ctx.snapshot_dir.join("x264/summary.json")),
            telemetry_log: Some(ctx.snapshot_dir.join("x264/raw/driver-telemetry.jsonl")),
            stop_flag: Some(Arc::clone(&ctx.stop_flag)),
        }
    }
}

impl Workload for X264Workload {
    fn kind(&self) -> &'static str {
        TARGET
    }

    fn guest_elf(&self, _ctx: &WorkloadContext) -> Option<PathBuf> {
        self.elf_path.clone()
    }

    fn attached_dirs(
        &mut self,
        ctx: &WorkloadContext,
    ) -> Result<Vec<AttachedDirSpec>, WorkloadError> {
        let dir = ctx
            .snapshot_dir
            .join(format!("x264-config-{}", ctx.scenario_vm_id));
        fs::create_dir_all(&dir)?;
        let run_cfg = self.run_config();
        fs::write(dir.join("run.cfg"), render_run_cfg(run_cfg))?;
        Ok(vec![AttachedDirSpec {
            label: "config".to_string(),
            host_path: dir,
        }])
    }

    fn run(&mut self, ctx: &WorkloadContext) -> Result<(), WorkloadError> {
        if ctx.vm_id.is_none() {
            ctx.mark_ready();
            return drain_idle(ctx);
        }

        let cfg = self.driver_config(ctx);
        wait_for_server_ready(&cfg.addr)?;
        ctx.mark_ready();
        let Some(anchor) = ctx.wait_for_phase_start() else {
            return Ok(());
        };
        if !self.active_start.is_zero() {
            let active_start = anchor.instant + self.active_start;
            while Instant::now() < active_start && !ctx.stop_flag.load(Ordering::Relaxed) {
                let remaining = active_start.saturating_duration_since(Instant::now());
                thread::sleep(remaining.min(Duration::from_millis(50)));
            }
        }
        if cfg.duration.is_zero() || ctx.stop_flag.load(Ordering::Relaxed) {
            return Ok(());
        }
        let (summary, records) =
            run_closed_loop_with_records(&cfg).map_err(WorkloadError::Other)?;
        if let Some(sink) = ctx.telemetry_sink.as_ref() {
            emit_metrics(sink, &records)?;
        }
        log_summary(ctx, &summary);
        validate_summary(ctx, &summary)?;
        Ok(())
    }
}

fn render_run_cfg(cfg: RunConfig) -> String {
    format!(
        "port={}\nmax_connections={}\nworkers={}\ndefault_width={}\ndefault_height={}\ndefault_frames={}\ndefault_qp={}\ndefault_search_range={}\n",
        cfg.port,
        cfg.max_connections,
        cfg.workers,
        cfg.default_width,
        cfg.default_height,
        cfg.default_frames,
        cfg.default_qp,
        cfg.default_search_range
    )
}

fn wait_for_server_ready(addr: &str) -> Result<(), WorkloadError> {
    let socket: SocketAddr = addr
        .parse()
        .map_err(|e| WorkloadError::Other(format!("invalid x264 address {addr}: {e}")))?;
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
        "x264 readiness connect {addr} failed before {:?}: {}",
        SERVER_READY_TIMEOUT,
        last_error
            .map(|e| e.to_string())
            .unwrap_or_else(|| "no attempts made".to_string())
    )))
}

fn emit_metrics(
    sink: &Arc<dyn WorkloadMetricSink>,
    records: &[LatencyRecord],
) -> Result<(), WorkloadError> {
    for rec in records {
        let metric = WorkloadMetric {
            target: TARGET.to_string(),
            query_id: rec.request_id.min(u32::MAX as u64) as u32,
            rtt_ns: rec.rtt_ns,
            submit_tsc: rec.submit_tsc,
            exec_start_tsc: rec.exec_start_tsc,
            exec_end_tsc: rec.exec_end_tsc,
            reply_tsc: rec.reply_tsc,
        };
        sink.emit_metric(rec.complete_tsc, &metric)
            .map_err(WorkloadError::Io)?;
    }
    Ok(())
}

fn drain_idle(ctx: &WorkloadContext) -> Result<(), WorkloadError> {
    let Some(anchor) = ctx.wait_for_phase_start() else {
        return Ok(());
    };
    let deadline = anchor.instant + ctx.duration;
    while Instant::now() < deadline && !ctx.stop_flag.load(Ordering::Relaxed) {
        thread::sleep(Duration::from_millis(50));
    }
    eprintln!(
        "[x264] vm={} drained idle (guest ELF missing)",
        ctx.scenario_vm_id
    );
    Ok(())
}

fn log_summary(ctx: &WorkloadContext, summary: &RunSummary) {
    eprintln!(
        "[x264] vm={} complete: requests={} throughput={:.2}req/s p99={}ns errors={}",
        ctx.scenario_vm_id,
        summary.successful_requests,
        summary.throughput_req_s,
        summary.p99_ns,
        summary.errors
    );
}

fn validate_summary(ctx: &WorkloadContext, summary: &RunSummary) -> Result<(), WorkloadError> {
    if summary.successful_requests == 0 {
        return Err(WorkloadError::Other(format!(
            "x264 vm={} completed zero successful requests",
            ctx.scenario_vm_id
        )));
    }
    if summary.errors != 0 {
        return Err(WorkloadError::Other(format!(
            "x264 vm={} reported {} driver errors",
            ctx.scenario_vm_id, summary.errors
        )));
    }
    Ok(())
}

fn find_x264_elf() -> Option<PathBuf> {
    if let Ok(p) = std::env::var("X264_HYPERFLUX_PATH") {
        let path = PathBuf::from(&p);
        if path.exists() {
            return Some(path);
        }
        eprintln!(
            "[x264] WARNING: env X264_HYPERFLUX_PATH={} not found on disk",
            p
        );
    }

    let candidate = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("../../hyperflux/apps/x264/target/x86_64-unknown-none/release/x264_hyperflux");
    if candidate.exists() {
        Some(candidate)
    } else {
        eprintln!(
            "[x264] WARNING: x264_hyperflux ELF not found; build with: cargo build --manifest-path hyperflux/apps/x264/Cargo.toml -p x264-hyperflux --release --target x86_64-unknown-none"
        );
        None
    }
}
