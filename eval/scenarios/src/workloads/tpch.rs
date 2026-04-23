//! TPC-H self-loop (Mode B) workload adapter.
//!
//! Implements [`Workload`] for the `tpch_selfloop` scenario VM slot.
//!
//! ## Design: direct VM management (bypasses Fluxion daemon)
//!
//! `ApiCommand::Boot` does not accept `attached_dirs`, which the
//! `tpch_q1_selfloop` guest needs to read `run.cfg` (config dir) and the
//! lineitem column files (data dir).  The adapter therefore returns `None`
//! from [`Workload::guest_elf`] — skipping daemon VM creation — and manages
//! the VM lifecycle directly via [`hyperflux_vmm::Vm::new`] with
//! [`hyperflux_vmm::AttachedDirSpec`], the same approach used by the
//! `tpch_selfloop_smoke` integration test.
//!
//! ## Q1+Q6 handling — Q1 only
//!
//! The canonical scenario config lists `queries: ["q1", "q6"]` for the BE
//! slot.  This adapter runs **Q1 only**.  Q6 parallel execution is deferred
//! to a future enhancement.  If the config contains more than one query, a
//! warning is logged:
//! ```text
//! [tpch] WARNING: 2 queries configured but only q1 will run; q6 deferred
//! ```
//!
//! ## Run loop
//!
//! Each iteration of the run loop:
//! 1. Writes `run.cfg` (queries=u32::MAX, duration_ms=cycle_ms) to a temp dir.
//! 2. Spawns a drain-collector thread polling port 9093.
//! 3. Spawns a VM thread (`Vm::new` + `load_elf` + `setup_vcpus` + `run`).
//! 4. Waits for drain; emits `WorkloadMetric` JSONL records.
//! 5. Cleans up the temp config dir.
//! 6. Repeats until `ctx.duration` elapses or `ctx.stop_flag` is raised.

use std::fs;
use std::path::PathBuf;
use std::sync::atomic::Ordering;
use std::sync::mpsc;
use std::sync::Arc;
use std::thread;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use hyperflux_common::telemetry::{
    WorkloadMetric as CommonWorkloadMetric, WorkloadMetricSink,
};
use hyperflux_vmm::{AttachedDirSpec, Vm, VmConfig};
use tpch_dataset_gen::{DrainResult, connect_drain, read_drain};

use super::{Workload, WorkloadContext, WorkloadError};
use crate::config::TpchQuery;

// ── Constants ─────────────────────────────────────────────────────────────────

/// TCP port on which `tpch_q1_selfloop` opens its drain listener.
const Q1_SELFLOOP_DRAIN_PORT: u16 = 9093;

/// Guest VM memory: 1 GiB — sufficient for SF-1 lineitem data (~228 MB).
const VM_MEMORY_SIZE: u64 = 0x4000_0000;

/// Written to `run.cfg` as the query count limit.  Setting to `u32::MAX`
/// makes the `duration_ms` field the effective exit condition each cycle.
const MAX_QUERIES_PER_CYCLE: u32 = u32::MAX;

/// Maximum duration of a single self-loop cycle.  Shorter than 30 s keeps
/// each VM boot–drain round-trip snappy and lets the stop_flag be observed
/// between cycles without waiting a full scenario duration.
const MAX_CYCLE_SECS: u64 = 30;

// ── TpchWorkload ──────────────────────────────────────────────────────────────

/// TPC-H Mode B self-loop workload adapter.
///
/// Manages its own VM lifecycle (bypasses the Fluxion daemon because
/// `ApiCommand::Boot` does not support `attached_dirs`).
pub struct TpchWorkload {
    /// Path to `tpch_q1_selfloop` guest ELF. `None` → skip gracefully.
    elf_path: Option<PathBuf>,
    /// Path to the TPC-H dataset directory. `None` → skip gracefully.
    dataset_dir: Option<PathBuf>,
}

impl TpchWorkload {
    /// Construct from scenario config fields.
    ///
    /// Called by [`crate::workloads::DefaultFactory`].  The `sf` field is
    /// accepted but not validated here — callers may pass it for future use.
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

        Self { elf_path, dataset_dir }
    }
}

impl Workload for TpchWorkload {
    fn kind(&self) -> &'static str {
        "tpch_selfloop"
    }

    /// Return `None`: this adapter manages its own VM lifecycle because
    /// `ApiCommand::Boot` does not support `attached_dirs`.  The orchestrator
    /// will not create or boot a daemon VM for this slot; `ctx.vm_id` will be
    /// `None` when `run` is called.
    fn guest_elf(&self, _ctx: &WorkloadContext) -> Option<PathBuf> {
        None
    }

    fn run(&mut self, ctx: &WorkloadContext) -> Result<(), WorkloadError> {
        let (Some(elf_path), Some(dataset_dir)) = (&self.elf_path, &self.dataset_dir)
        else {
            eprintln!(
                "[tpch] vm={} skipping — ELF or dataset not available",
                ctx.scenario_vm_id
            );
            return Ok(());
        };

        let elf_bytes = fs::read(elf_path)?;
        let dataset_dir = dataset_dir.clone();
        let deadline = Instant::now() + ctx.duration;
        let mut cycle: u32 = 0;
        let mut total_records: u64 = 0;

        while Instant::now() < deadline && !ctx.stop_flag.load(Ordering::Relaxed) {
            let remaining = match deadline.checked_duration_since(Instant::now()) {
                Some(d) if d > Duration::from_secs(3) => d,
                _ => break,
            };

            // Cycle duration: at most MAX_CYCLE_SECS, leaving ≥3 s for drain.
            let cycle_ms = remaining
                .saturating_sub(Duration::from_secs(2))
                .min(Duration::from_secs(MAX_CYCLE_SECS))
                .as_millis() as u64;

            if cycle_ms < 1_000 {
                break; // Not enough time for a meaningful cycle.
            }

            let config_dir = make_cycle_config_dir(cycle, cycle_ms)?;
            let config_path = config_dir.clone();
            let data_path = dataset_dir.clone();
            let elf = elf_bytes.clone();

            // Drain connect timeout: 2× cycle duration + 30 s slack.
            let drain_timeout = Duration::from_millis(
                cycle_ms.saturating_mul(2).saturating_add(30_000).max(60_000),
            );

            // ── Spawn drain collector BEFORE booting VM ──────────────────────
            // The guest opens its TCP listener only after its query loop exits,
            // so the collector must be polling before the loop finishes.
            let collector = thread::Builder::new()
                .name(format!("tpch-drain-{}", cycle))
                .spawn(move || {
                    connect_drain(Q1_SELFLOOP_DRAIN_PORT, drain_timeout)
                        .ok_or_else(|| {
                            format!(
                                "timed out connecting to drain port {}",
                                Q1_SELFLOOP_DRAIN_PORT
                            )
                        })
                        .and_then(|mut stream| {
                            stream.set_read_timeout(Some(Duration::from_secs(30))).ok();
                            read_drain(&mut stream)
                        })
                })
                .map_err(WorkloadError::Io)?;

            // ── Spawn VM ─────────────────────────────────────────────────────
            let vm_core = pick_vm_core();
            let vm_handle = thread::Builder::new()
                .name(format!("tpch-vm-{}", cycle))
                .spawn(move || -> Result<(), String> {
                    let config = VmConfig {
                        num_vcpus: 1,
                        memory_size: VM_MEMORY_SIZE,
                        attached_dirs: vec![
                            AttachedDirSpec {
                                label: "data".into(),
                                host_path: data_path,
                            },
                            AttachedDirSpec {
                                label: "config".into(),
                                host_path: config_path,
                            },
                        ],
                        ..VmConfig::default()
                    };
                    let mut vm = Vm::new(config).map_err(|e| e.to_string())?;
                    let loaded = vm.load_elf(&elf).map_err(|e| e.to_string())?;
                    vm.setup_vcpus(loaded.entry_point).map_err(|e| e.to_string())?;
                    vm.activate_on_core(0, vm_core);
                    vm.run().map(|_| ()).map_err(|e| e.to_string())
                })
                .map_err(WorkloadError::Io)?;

            // Bounded VM join timeout: 15 s after drain completes.  The VM
            // exits naturally when its `duration_ms` elapses; 15 s gives it
            // ample time even under core pressure.  No clean shutdown API
            // exists in hyperflux_vmm — if the VM is still running after the
            // timeout, the joiner thread is detached and the VM will exit on
            // its own.  (See `bounded_vm_join` for the deviation note.)
            let vm_join_timeout = Duration::from_secs(15);
            let vm_label = format!("vm={} cycle={}", ctx.scenario_vm_id, cycle);

            // ── Wait for drain ────────────────────────────────────────────────
            let drain_result = match collector.join() {
                Ok(Ok(r))   => r,
                Ok(Err(msg)) => {
                    eprintln!(
                        "[tpch] vm={} cycle={} drain error: {}",
                        ctx.scenario_vm_id, cycle, msg
                    );
                    bounded_vm_join(vm_handle, vm_join_timeout, &vm_label);
                    let _ = fs::remove_dir_all(&config_dir);
                    cycle += 1;
                    continue;
                }
                Err(_) => {
                    eprintln!(
                        "[tpch] vm={} cycle={} drain thread panicked",
                        ctx.scenario_vm_id, cycle
                    );
                    bounded_vm_join(vm_handle, vm_join_timeout, &vm_label);
                    let _ = fs::remove_dir_all(&config_dir);
                    cycle += 1;
                    continue;
                }
            };

            // ── Wait for VM (bounded) ─────────────────────────────────────────
            bounded_vm_join(vm_handle, vm_join_timeout, &vm_label);

            // ── Emit WorkloadMetric records ───────────────────────────────────
            let n = drain_result.records.len() as u64;
            if let Some(sink) = ctx.telemetry_sink.as_ref() {
                emit_metrics(sink, &drain_result, "q1")?;
            }
            total_records += n;

            let _ = fs::remove_dir_all(&config_dir);
            eprintln!(
                "[tpch] vm={} cycle={} complete: {} records",
                ctx.scenario_vm_id, cycle, n
            );
            cycle += 1;
        }

        eprintln!(
            "[tpch] vm={} done: {} cycles, {} total records",
            ctx.scenario_vm_id, cycle, total_records
        );
        Ok(())
    }
}

// ── Helpers ───────────────────────────────────────────────────────────────────

/// Locate the `tpch_q1_selfloop` (or `tpch_q6_selfloop`) guest ELF.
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

/// Select a physical core for the TPC-H VM, avoiding cores 0/1 (reserved for
/// the Fluxion daemon's control and dataplane threads).
fn pick_vm_core() -> usize {
    hyperflux_vmm::vcpu::VCpu::get_current_affinity()
        .unwrap_or_else(|_| vec![0, 1, 2])
        .into_iter()
        .find(|&c| c >= 2)
        .unwrap_or(2)
}

/// Create a temp directory containing `run.cfg` for one self-loop cycle.
///
/// Directory name: `hf-tpch-cfg-<pid>-<cycle>-<ns>` in the system temp dir.
/// The caller must delete the directory after the VM exits.
fn make_cycle_config_dir(cycle: u32, duration_ms: u64) -> Result<PathBuf, WorkloadError> {
    let ns = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .subsec_nanos();
    let dir = std::env::temp_dir().join(format!(
        "hf-tpch-cfg-{}-{}-{}",
        std::process::id(),
        cycle,
        ns
    ));
    fs::create_dir_all(&dir)?;
    let content = format!("queries={}\nduration_ms={}\n", MAX_QUERIES_PER_CYCLE, duration_ms);
    fs::write(dir.join("run.cfg"), &content)?;
    Ok(dir)
}

/// Join the VM thread with a bounded timeout.
///
/// `hyperflux_vmm::Vm` exposes no clean shutdown API — `Vm::run()` blocks
/// until the guest halts naturally.  To prevent the cycle loop from blocking
/// past `ctx.duration`, this function moves `vm_handle` into a dedicated
/// joiner thread and waits on an [`mpsc`] channel with `recv_timeout`.
///
/// If the VM has not exited by `timeout`, the joiner thread is **detached**
/// (allowed to run in the background).  The VM will exit on its own once the
/// `duration_ms` written to `run.cfg` elapses — typically within the next
/// `MAX_CYCLE_SECS` seconds.
///
/// **Design note**: a true "forcible abort" would
/// require a `Vm::force_exit()` or similar.  No such API exists in
/// `hyperflux_vmm`; detachment is the cleanest safe alternative.
fn bounded_vm_join(
    vm_handle: thread::JoinHandle<Result<(), String>>,
    timeout: Duration,
    label: &str,
) {
    let label_owned = label.to_string();
    let (tx, rx) = mpsc::channel::<Result<(), String>>();
    let _ = thread::Builder::new()
        .name(format!("tpch-vm-joiner-{}", label))
        .spawn(move || {
            let result = match vm_handle.join() {
                Ok(Ok(())) => Ok(()),
                Ok(Err(e)) => Err(e),
                Err(_)     => Err("VM thread panicked".to_string()),
            };
            let _ = tx.send(result);
        });
    match rx.recv_timeout(timeout) {
        Ok(Ok(())) => {}
        Ok(Err(e)) => eprintln!("[tpch] {} VM error: {}", label_owned, e),
        Err(mpsc::RecvTimeoutError::Timeout) => {
            eprintln!(
                "[tpch] {} VM join timed out after {:?}; joiner detached \
                 (no hyperflux_vmm shutdown API — VM exits per duration_ms)",
                label_owned, timeout
            );
        }
        Err(mpsc::RecvTimeoutError::Disconnected) => {
            eprintln!("[tpch] {} VM joiner thread disconnected", label_owned);
        }
    }
}

/// Emit one `WorkloadMetric` per drain record through the orchestrator's
/// shared [`WorkloadMetricSink`] (single source-of-truth sink —
/// legacy per-adapter `BufWriter` path replaced).
///
/// Records serialize as the canonical hand-rolled NDJSON format from
/// `hyperflux_common::telemetry::serialize_workload_metric_jsonl`; the
/// on-disk bytes are byte-identical to the serde-backed format emitted
/// by the legacy `selfloop_driver` binary (both carry
/// `{"kind":"workload_metric","schema_version":1,...}` key order).
fn emit_metrics(
    sink: &Arc<dyn WorkloadMetricSink>,
    drain: &DrainResult,
    target: &str,
) -> Result<(), WorkloadError> {
    for rec in &drain.records {
        let metric = CommonWorkloadMetric {
            target:         target.to_string(),
            query_id:       rec.seq,
            rtt_ns:         0, // self-loop: no host round-trip
            submit_tsc:     rec.submit_tsc,
            exec_start_tsc: rec.exec_start_tsc,
            exec_end_tsc:   rec.exec_end_tsc,
            reply_tsc:      rec.exec_end_tsc, // no reply phase; proxy with exec_end
        };
        sink.emit_metric(0, &metric).map_err(WorkloadError::Io)?;
    }
    Ok(())
}
