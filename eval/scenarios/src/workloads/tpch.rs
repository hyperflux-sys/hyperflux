//! TPC-H self-loop (Mode B) workload adapter.
//!
//! Implements [`Workload`] for the `tpch_selfloop` scenario VM slot.
//!
//! ## Design: daemon-owned VM
//!
//! Originally this adapter bypassed the Fluxion daemon and called
//! [`hyperflux_vmm::Vm::new`] directly, because `ApiCommand::Boot` had
//! no `attached_dirs` field.  The daemon protocol was later extended to
//! carry `attached_dirs` on Boot, so this adapter now follows the
//! same daemon-Create → daemon-Boot path as the LC and adversarial
//! adapters.  One host process hosts at most one KVM reactor (the
//! daemon's); mixing a daemon VM with a standalone library VM is no
//! longer possible, which was the root cause of an earlier end-to-end hang.
//!
//! ## Q1+Q6 handling — Q1 only
//!
//! The canonical scenario config lists `queries: ["q1", "q6"]` for the
//! BE slot.  This adapter runs **Q1 only**.  Q6 parallel execution is
//! deferred to a future enhancement.  If the config contains more than
//! one query, a warning is logged.
//!
//! ## Run loop
//!
//! Single boot, single drain:
//! 1. [`TpchWorkload::attached_dirs`] writes `run.cfg`
//!    (`duration_ms ≈ ctx.duration - margin`, `queries = u32::MAX`) to
//!    a per-run temp dir, returns the data + config specs.  The
//!    orchestrator threads them into `ApiCommand::Boot::attached_dirs`.
//! 2. Daemon boots the guest; the guest runs its query loop for
//!    `duration_ms` and then opens the drain listener.
//! 3. [`TpchWorkload::run`] polls `ctx.stop_flag`, connects to the
//!    drain port, reads all records, emits `WorkloadMetric` rows.
//! 4. `Drop` removes the temp dir.

use std::fs;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::thread;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use hyperflux_common::telemetry::{WorkloadMetric as CommonWorkloadMetric, WorkloadMetricSink};
use hyperflux_vmm::AttachedDirSpec;
use tpch_dataset_gen::{DrainResult, connect_drain, read_drain};

use super::{Workload, WorkloadContext, WorkloadError};
use crate::config::TpchQuery;

// ── Constants ─────────────────────────────────────────────────────────────────

/// TCP port on which `tpch_q1_selfloop` opens its drain listener.
const Q1_SELFLOOP_DRAIN_PORT: u16 = 9093;

/// Written to `run.cfg` as the query count limit.  Setting to `u32::MAX`
/// makes the `duration_ms` field the effective exit condition.
const MAX_QUERIES_PER_RUN: u32 = u32::MAX;

/// Safety margin subtracted from `ctx.duration` before writing the
/// guest-visible `duration_ms`.  Leaves the guest enough headroom to
/// open its drain listener before the orchestrator sends stop_flag.
const GUEST_DURATION_MARGIN: Duration = Duration::from_secs(5);

/// Minimum `duration_ms` to write; anything shorter would not yield a
/// meaningful number of query records.
const MIN_GUEST_DURATION_MS: u64 = 1_000;

/// Per-record read timeout applied to the drain stream after connect.
const DRAIN_READ_TIMEOUT: Duration = Duration::from_secs(30);

// ── TpchWorkload ──────────────────────────────────────────────────────────────

/// TPC-H Mode B self-loop workload adapter.
///
/// Daemon-owned: the orchestrator creates + boots the VM via
/// `ApiCommand::Create`/`ApiCommand::Boot`.  This adapter supplies the
/// guest ELF + `attached_dirs`, then drives the drain TCP interface
/// after boot.
pub struct TpchWorkload {
    /// Path to `tpch_q1_selfloop` guest ELF. `None` → skip gracefully.
    elf_path: Option<PathBuf>,
    /// Path to the TPC-H dataset directory. `None` → skip gracefully.
    dataset_dir: Option<PathBuf>,
    /// Temp directory that holds `run.cfg`; created lazily in
    /// `attached_dirs` and removed in `Drop`. `None` until the
    /// orchestrator queries `attached_dirs`.
    config_dir: Option<PathBuf>,
}

impl TpchWorkload {
    /// Construct from scenario config fields.
    ///
    /// Called by [`crate::workloads::DefaultFactory`].  The `sf` field
    /// is accepted but not validated here — callers may pass it for
    /// future use.
    pub fn new(queries: &[TpchQuery], _sf: f64, dataset_dir_override: Option<PathBuf>) -> Self {
        // Q1 only. Warn if more queries are configured.
        if queries.len() > 1 {
            eprintln!(
                "[tpch] WARNING: {} queries configured but only q1 will run; \
                 q6 is not supported by this adapter",
                queries.len()
            );
        }

        let elf_path = find_selfloop_elf("tpch_q1_selfloop");
        if elf_path.is_none() {
            eprintln!(
                "[tpch] WARNING: tpch_q1_selfloop ELF not found; \
                 TPC-H workload will be skipped.\n\
                 Build with: cargo build -p tpch_q1 --bin tpch_q1_selfloop \
                 --target x86_64-unknown-none --release"
            );
        }

        let dataset_dir = dataset_dir_override
            .or_else(|| std::env::var("TPCH_DATASET_DIR").ok().map(PathBuf::from));
        if dataset_dir.is_none() {
            eprintln!(
                "[tpch] WARNING: no dataset directory available; \
                 TPC-H workload will be skipped.\n\
                 Set TPCH_DATASET_DIR env var or use dataset_dir_override in the scenario JSON."
            );
        }

        Self {
            elf_path,
            dataset_dir,
            config_dir: None,
        }
    }

    /// Compute the `duration_ms` to write into `run.cfg` given the
    /// scenario-level `ctx.duration`.  Subtracts the safety margin so
    /// the guest opens its drain listener before the orchestrator
    /// raises `stop_flag`.
    fn guest_duration_ms(scenario_duration: Duration) -> u64 {
        let raw_ms = scenario_duration
            .saturating_sub(GUEST_DURATION_MARGIN)
            .as_millis() as u64;
        raw_ms.max(MIN_GUEST_DURATION_MS)
    }
}

impl Drop for TpchWorkload {
    fn drop(&mut self) {
        if let Some(dir) = self.config_dir.take() {
            let _ = fs::remove_dir_all(&dir);
        }
    }
}

impl Workload for TpchWorkload {
    fn kind(&self) -> &'static str {
        "tpch_selfloop"
    }

    fn guest_elf(&self, _ctx: &WorkloadContext) -> Option<PathBuf> {
        // Skip boot unless BOTH the ELF and the dataset are present;
        // the guest can't run without either.
        if self.elf_path.is_some() && self.dataset_dir.is_some() {
            self.elf_path.clone()
        } else {
            None
        }
    }

    fn attached_dirs(
        &mut self,
        ctx: &WorkloadContext,
    ) -> Result<Vec<AttachedDirSpec>, WorkloadError> {
        let Some(dataset_dir) = self.dataset_dir.clone() else {
            return Ok(Vec::new());
        };

        let duration_ms = Self::guest_duration_ms(ctx.duration);
        let config_dir = make_config_dir(duration_ms)?;
        self.config_dir = Some(config_dir.clone());

        Ok(vec![
            AttachedDirSpec {
                label: "data".into(),
                host_path: dataset_dir,
            },
            AttachedDirSpec {
                label: "config".into(),
                host_path: config_dir,
            },
        ])
    }

    fn run(&mut self, ctx: &WorkloadContext) -> Result<(), WorkloadError> {
        // Orchestrator skipped VM creation (no ELF or no dataset).
        if ctx.vm_id.is_none() {
            return drain_idle(ctx);
        }

        // Connect budget: the guest opens its listener only after its
        // query loop exits, i.e. near `ctx.duration`.  Use the full
        // scenario duration + a healthy margin to cover boot + query
        // loop + listener accept.
        let connect_budget = ctx.duration + Duration::from_secs(30);
        let deadline = Instant::now() + ctx.duration + Duration::from_secs(45);

        let drain_result = match connect_with_stop(&ctx.stop_flag, connect_budget) {
            Some(mut stream) => {
                stream.set_read_timeout(Some(DRAIN_READ_TIMEOUT)).ok();
                match read_drain(&mut stream) {
                    Ok(r) => r,
                    Err(e) => {
                        eprintln!("[tpch] vm={} drain read error: {}", ctx.scenario_vm_id, e);
                        return Ok(());
                    }
                }
            }
            None => {
                eprintln!(
                    "[tpch] vm={} drain connect timed out (stop_flag={}, elapsed≈{:?})",
                    ctx.scenario_vm_id,
                    ctx.stop_flag.load(Ordering::Relaxed),
                    ctx.duration
                );
                return Ok(());
            }
        };

        let n = drain_result.records.len() as u64;
        if let Some(sink) = ctx.telemetry_sink.as_ref() {
            emit_metrics(sink, &drain_result, "q1")?;
        }
        eprintln!("[tpch] vm={} complete: {} records", ctx.scenario_vm_id, n);

        // Honor the stop flag for any trailing time so the orchestrator's
        // deadline-driven shutdown sees a clean exit.
        while !ctx.stop_flag.load(Ordering::Relaxed) && Instant::now() < deadline {
            thread::sleep(Duration::from_millis(50));
        }
        Ok(())
    }
}

// ── Helpers ───────────────────────────────────────────────────────────────────

/// Locate the `tpch_q1_selfloop` guest ELF.
///
/// Search order:
/// 1. `TPCH_<NAME>_PATH` env var (uppercase, hyphens→underscores).
/// 2. Compile-time path relative to this crate's `CARGO_MANIFEST_DIR`:
///    `../../hyperflux/hyperflux-guest-apps/target/x86_64-unknown-none/release/<name>`.
fn find_selfloop_elf(name: &str) -> Option<PathBuf> {
    let env_key = format!("TPCH_{}_PATH", name.to_uppercase().replace('-', "_"));
    if let Ok(p) = std::env::var(&env_key) {
        let pb = PathBuf::from(&p);
        if pb.exists() {
            return Some(pb);
        }
        eprintln!("[tpch] WARNING: env {}={} not found on disk", env_key, p);
    }

    let candidate = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("../../hyperflux/hyperflux-guest-apps/target/x86_64-unknown-none/release")
        .join(name);
    if candidate.exists() {
        return Some(candidate);
    }

    None
}

/// Create a temp directory containing `run.cfg` for the full run.
///
/// Directory name: `hf-tpch-cfg-<pid>-<ns>` in the system temp dir.
/// The [`TpchWorkload::Drop`] impl removes it on adapter teardown.
fn make_config_dir(duration_ms: u64) -> Result<PathBuf, WorkloadError> {
    let ns = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .subsec_nanos();
    let dir = std::env::temp_dir().join(format!("hf-tpch-cfg-{}-{}", std::process::id(), ns));
    fs::create_dir_all(&dir)?;
    let content = format!(
        "queries={}\nduration_ms={}\n",
        MAX_QUERIES_PER_RUN, duration_ms
    );
    fs::write(dir.join("run.cfg"), &content)?;
    Ok(dir)
}

/// Connect to the Q1 drain port, polling `stop_flag` while we wait.
/// Returns `None` if the stop flag rises or the budget elapses.
fn connect_with_stop(
    stop_flag: &std::sync::atomic::AtomicBool,
    budget: Duration,
) -> Option<std::net::TcpStream> {
    let tick = Duration::from_millis(200);
    let deadline = Instant::now() + budget;
    while Instant::now() < deadline {
        if stop_flag.load(Ordering::Relaxed) {
            return None;
        }
        if let Some(stream) = connect_drain(Q1_SELFLOOP_DRAIN_PORT, tick) {
            return Some(stream);
        }
    }
    None
}

/// Idle wait when the orchestrator skipped VM creation (ELF or
/// dataset missing).  Matches the LC / NoopWorkload shutdown cadence.
fn drain_idle(ctx: &WorkloadContext) -> Result<(), WorkloadError> {
    let deadline = Instant::now() + ctx.duration;
    while !ctx.stop_flag.load(Ordering::Relaxed) && Instant::now() < deadline {
        thread::sleep(Duration::from_millis(50));
    }
    eprintln!(
        "[tpch] vm={} drained idle (no ELF or dataset)",
        ctx.scenario_vm_id
    );
    Ok(())
}

/// Emit one `WorkloadMetric` per drain record through the
/// orchestrator's shared [`WorkloadMetricSink`].
///
/// The on-disk bytes are byte-identical to the serde-backed format
/// emitted by the legacy `selfloop_driver` binary.
fn emit_metrics(
    sink: &Arc<dyn WorkloadMetricSink>,
    drain: &DrainResult,
    target: &str,
) -> Result<(), WorkloadError> {
    for rec in &drain.records {
        let metric = CommonWorkloadMetric {
            target: target.to_string(),
            query_id: rec.seq,
            rtt_ns: 0, // self-loop: no host round-trip
            submit_tsc: rec.submit_tsc,
            exec_start_tsc: rec.exec_start_tsc,
            exec_end_tsc: rec.exec_end_tsc,
            reply_tsc: rec.exec_end_tsc, // no reply phase; proxy with exec_end
        };
        sink.emit_metric(0, &metric).map_err(WorkloadError::Io)?;
    }
    Ok(())
}
