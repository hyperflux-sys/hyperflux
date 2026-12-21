//! Daemon + 3-VM lifecycle glue.
//!
//! The [`Orchestrator`] walks this sequence:
//!
//! 1. Parse scenario (performed upstream by [`Scenario::load`]).
//! 2. Create snapshot dir + seed manifest + open shared [`JsonlSink`].
//! 3. Spawn Fluxion daemon via
//!    [`fluxion::testing::FluxionDaemonHandle::spawn_with_harvest_sink`],
//!    wiring the shared sink as the dataplane's `HarvestSink`.
//! 4. For each VM: `create_vm` → `boot` → spawn driver thread. Each
//!    driver receives the same shared sink through its
//!    [`WorkloadContext::telemetry_sink`].
//! 5. Wait for `duration_s` (or until every driver exits).
//! 6. Raise `stop_flag`; join driver threads.
//! 7. Destroy VMs, stop daemon.
//! 8. `snapshot::finalize(...)`:
//!    - flushes the shared sink
//!    - writes `raw/telemetry_summary.txt`
//!    - rewrites `manifest.json` with actuation/lc_pattern/vm_ids.
//!
//! On any failure path after step 2, the `IncompleteGuard` writes a
//! `raw/INCOMPLETE` sentinel so downstream tooling can tell the
//! snapshot is unusable.

use std::collections::{BTreeMap, HashSet};
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::atomic::AtomicBool;
use std::sync::{Arc, Mutex, mpsc};
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant};

use fluxion::client;
use fluxion::control::{ApiCommand, ApiResponse};
use fluxion::testing::FluxionDaemonHandle;
use hyperflux_common::telemetry::{HarvestSink, WorkloadMetricSink};
use hyperflux_vmm::orchestrator::VmPriorityClass;
use hyperflux_vmm::vcpu::VCpu;
use hyperflux_vmm::{AttachedDirSpec, VmNetConfig as HostVmNetConfig};
use serde::Deserialize;

use crate::client_clock::{self, ClockMap, ServerClockConfig};
use crate::config::{
    ActuationMode, EffectivePhasePlan, LcPattern, Scenario, VmConfig, VmRole, WorkloadKind,
};
use crate::snapshot::{self, ServerClockFinalize, SnapshotError, SnapshotPaths};
use crate::workloads::deferred_metrics::{
    MetricRecords, run_with_deferred_metrics, run_with_retained_metrics,
};
use crate::workloads::{
    DefaultFactory, PhaseStart, StubFactory, Workload, WorkloadContext, WorkloadError,
    WorkloadFactory, WorkloadReadyNotifier,
};

/// Controls the top-level orchestration mode.
///
/// `Noop` short-circuits the daemon + VM lifecycle: it still creates
/// the snapshot dir + manifest and spawns driver threads with
/// [`crate::workloads::noop::NoopWorkload`] so join + shutdown
/// plumbing is exercised, but no VMs are booted. Used by plumbing
/// tests and by developers iterating on the orchestration spine.
///
/// `Full` exercises the complete daemon + VM lifecycle. Requires
/// guest ELFs for each workload to be built and each workload
/// adapter to be implemented (LC, TPC-H, and adversarial).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RunMode {
    Noop,
    Full,
}

/// Errors surfaced by the orchestrator. Intentionally coarse-grained
/// — callers log + exit nonzero.
#[derive(Debug)]
pub enum OrchestratorError {
    Snapshot(SnapshotError),
    Workload(WorkloadError),
    DaemonCreateFailed(String),
    DaemonBootFailed(String),
    InvalidGuestEnv(String),
    /// Issued when a driver thread panics; the string is the panic payload.
    DriverPanicked(String),
    Io(std::io::Error),
}

impl std::fmt::Display for OrchestratorError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Snapshot(e) => write!(f, "snapshot error: {}", e),
            Self::Workload(e) => write!(f, "workload error: {}", e),
            Self::DaemonCreateFailed(m) => write!(f, "daemon VM create failed: {}", m),
            Self::DaemonBootFailed(m) => write!(f, "daemon VM boot failed: {}", m),
            Self::InvalidGuestEnv(m) => write!(f, "invalid guest env: {}", m),
            Self::DriverPanicked(m) => write!(f, "driver thread panicked: {}", m),
            Self::Io(e) => write!(f, "i/o error: {}", e),
        }
    }
}

impl std::error::Error for OrchestratorError {}

impl From<SnapshotError> for OrchestratorError {
    fn from(e: SnapshotError) -> Self {
        Self::Snapshot(e)
    }
}
impl From<WorkloadError> for OrchestratorError {
    fn from(e: WorkloadError) -> Self {
        Self::Workload(e)
    }
}
impl From<std::io::Error> for OrchestratorError {
    fn from(e: std::io::Error) -> Self {
        Self::Io(e)
    }
}

/// Post-run report. Populated by [`Orchestrator::run`] and surfaced
/// to CLI callers for exit-code + logging decisions.
#[derive(Debug)]
pub struct RunReport {
    pub scenario_name: String,
    pub snapshot_dir: PathBuf,
    pub telemetry_path: PathBuf,
    pub actuation_mode: ActuationMode,
    pub lc_pattern: LcPattern,
    pub mode: RunMode,
    /// Wall-clock elapsed from start to finalize.
    pub elapsed: Duration,
    /// One entry per driver thread. `Ok` = clean exit, `Err` = driver
    /// error returned from [`Workload::run`].
    pub driver_results: Vec<(String, Result<(), String>)>,
    /// Counts of telemetry records keyed by `"<kind>[:<target>]"`.
    /// Mirrors `manifest.telemetry_summary` and
    /// `raw/telemetry_summary.txt`.
    pub telemetry_counts: std::collections::BTreeMap<String, u64>,
}

/// Orchestrator entry point. Construct with [`Orchestrator::new`] +
/// drive with [`Orchestrator::run`].
pub struct Orchestrator {
    scenario: Scenario,
    mode: RunMode,
    actuation_mode: ActuationMode,
    lc_pattern: LcPattern,
    results_root: PathBuf,
    factory: Box<dyn WorkloadFactory>,
    /// External fluxion daemon socket. When `Some`, the
    /// orchestrator connects to an already-running fluxion process at
    /// this socket path instead of spawning a daemon in-process.
    /// `None` = legacy in-process spawn via [`FluxionDaemonHandle`]
    /// (preserved verbatim for the CI regression).
    external_daemon_socket: Option<PathBuf>,
    /// Optional Packet-network workload gate configuration. When set,
    /// scenario VMs are created with Packet identities and host-side
    /// workload drivers connect to the configured guest IPs.
    packet_net: Option<PacketNetRunConfig>,
    /// Optional Fluxion core-pool metadata supplied by the outer runner.
    /// The orchestrator enriches this with the daemon's observed core
    /// assignment from `Info` before finalizing the manifest.
    fluxion_core_config: Option<eval_snapshots::FluxionCoreConfig>,
    /// Two-host testbeds only: where to measure the server's TSC so that
    /// client-stamped TSCs can be mapped into the server's domain. `None`
    /// means the runner shares a host (and TSC) with Fluxion.
    server_clock: Option<ServerClockConfig>,
}

#[derive(Debug, Clone, Copy)]
pub struct PacketNetRunConfig {
    pub base_octet: u8,
    pub profile: bool,
}

#[derive(Debug, Clone)]
struct PacketVmAssignment {
    ip_u32: u32,
    ip_string: String,
    mac: [u8; 6],
}

const PACKET_WORKLOAD_NETMASK: u32 = 0xffff_ff00;
const PACKET_WORKLOAD_GATEWAY: u32 = 0;
const DEFAULT_PACKET_WORKLOAD_BASE_OCTET: u8 = 40;
const PACKET_WORKLOAD_MIN_MEMORY_MB: usize = 128;
// Canonical Packet benchmark runtime: softirq workers on, legacy app-miss
// kicks off. Per-run guest env overlays remain available only for diagnostics.
const PACKET_CANONICAL_GUEST_ENV: [(&str, &str); 2] = [
    ("HYPERFLUX_PACKET_SOFTIRQ_WORKERS", "1"),
    ("HYPERFLUX_PACKET_APP_MISS_KICKS", "0"),
];
const LC_PACKET_RESIDENT_HOLD_US: &str = "5000";
const SCENARIO_PHASE_ZERO_DELAY: Duration = Duration::from_secs(1);
const WORKLOAD_READY_TIMEOUT: Duration = Duration::from_secs(60);

#[derive(Debug, Clone)]
struct PhaseClock {
    zero_instant: Instant,
    zero_tsc: u64,
    windows: Vec<eval_snapshots::PhaseWindow>,
}

impl Orchestrator {
    /// Build an orchestrator for the given scenario. CLI overrides for
    /// `actuation_mode` / `lc_pattern` / `snapshot_root` go through
    /// the setter chain.
    pub fn new(scenario: Scenario) -> Self {
        let actuation_mode = scenario.actuation_mode;
        let lc_pattern = scenario.lc_pattern;
        let results_root = scenario.snapshot_root.clone();
        Self {
            scenario,
            mode: RunMode::Full,
            actuation_mode,
            lc_pattern,
            results_root,
            factory: Box::new(DefaultFactory::with_lc_pattern(lc_pattern)),
            external_daemon_socket: None,
            packet_net: Some(PacketNetRunConfig {
                base_octet: DEFAULT_PACKET_WORKLOAD_BASE_OCTET,
                profile: true,
            }),
            fluxion_core_config: None,
            server_clock: None,
        }
    }

    /// Switch into external-daemon mode: instead of
    /// spawning a Fluxion daemon in-process, the orchestrator
    /// connects to an already-running daemon at `socket_path` and
    /// issues `Create`/`Boot`/`Destroy` over the same JSON wire
    /// protocol. Use this for the four-run colocation gate (real
    /// processes; leave it unset for the CI short-variant regression,
    /// which keeps the in-process path.
    ///
    /// Limitation: when external mode is active, the orchestrator
    /// cannot wire its `HarvestSink` into the daemon's dataplane
    /// (the dataplane lives in another process). Workload-metric
    /// records still land in the snapshot's `telemetry.jsonl`;
    /// harvest-event records are emitted by the daemon process and
    /// are not currently captured into the same file. The colocation
    /// evaluator gates on `attribution` for harvest events
    /// emitted by the in-process path; external-mode runs surface
    /// `attribution = 0/0` (vacuous) until the daemon gains a
    /// `--telemetry-output <path>` flag.

    pub fn with_mode(mut self, mode: RunMode) -> Self {
        self.mode = mode;
        // Noop mode always uses the stub factory.
        if mode == RunMode::Noop {
            self.factory = Box::new(StubFactory);
        }
        self
    }

    pub fn with_actuation_mode(mut self, mode: ActuationMode) -> Self {
        self.actuation_mode = mode;
        self
    }

    pub fn with_lc_pattern(mut self, pattern: LcPattern) -> Self {
        self.lc_pattern = pattern;
        // Keep the default factory in sync with the runner's selected
        // pattern so the LC adapter builds against the correct guest
        // ELF. Preserve `StubFactory` under `RunMode::Noop` so the
        // CLI order `--workload-noop --lc-pattern a` still reaches
        // the stub path — without this guard, a later pattern set
        // silently reverts to `DefaultFactory` (a past regression).
        // Custom factories supplied via `with_factory` are untouched —
        // the caller is responsible for pattern wiring.
        if self.mode != RunMode::Noop {
            self.factory = Box::new(DefaultFactory::with_lc_pattern(pattern));
        }
        self
    }

    pub fn with_results_root(mut self, root: PathBuf) -> Self {
        self.results_root = root;
        self
    }

    pub fn with_factory(mut self, factory: Box<dyn WorkloadFactory>) -> Self {
        self.factory = factory;
        self
    }

    /// Set the external-daemon socket path. See struct field docs for
    /// semantics + harvest-sink limitation.
    pub fn with_external_daemon(mut self, socket_path: PathBuf) -> Self {
        self.external_daemon_socket = Some(socket_path);
        self
    }

    /// Attach runner-known Fluxion core-pool metadata to the snapshot manifest.
    pub fn with_fluxion_core_config(
        mut self,
        core_config: eval_snapshots::FluxionCoreConfig,
    ) -> Self {
        self.fluxion_core_config = Some(core_config);
        self
    }

    /// Run as the client half of a two-host testbed: the workload drivers
    /// run here, Fluxion and the guests on the server whose TSC `config`
    /// describes. See [`crate::client_clock`].
    pub fn with_server_clock(mut self, config: ServerClockConfig) -> Self {
        self.server_clock = Some(config);
        self
    }

    /// Enable Packet networking for workload-gate scenarios.
    ///
    /// This is the default for full workload runs. LC/TPC-H drivers are
    /// host processes that need AF_PACKET external I/O to reach guest-owned
    /// Packet IPs. In-process Fluxion has no DPDK backend, so [`run`]
    /// rejects this mode unless `with_external_daemon` was also supplied.
    pub fn with_packet_net_profile(mut self, base_octet: u8) -> Self {
        self.packet_net = Some(PacketNetRunConfig {
            base_octet,
            profile: true,
        });
        self
    }

    /// Execute the scenario end-to-end. Returns a [`RunReport`] on
    /// every control-flow-normal exit (clean or driver-error) so the
    /// CLI can decide exit-code policy. Infra-level failures
    /// (snapshot, daemon spawn) surface as [`OrchestratorError`].
    pub fn run(self) -> Result<RunReport, OrchestratorError> {
        let started = Instant::now();
        let mut scenario = self.scenario.clone();
        apply_runner_guest_env_to_scenario(&mut scenario)?;

        // ── Step 2: create snapshot dir + seed manifest + open sink ─
        let paths = snapshot::create(&scenario, &self.results_root)?;
        eprintln!("[scenarios] snapshot dir: {}", paths.root.display());

        // Arm an INCOMPLETE guard before any fallible step. It writes
        // `raw/INCOMPLETE` on Drop unless explicitly disarmed at the
        // successful finalize point. Catches panics via stack unwind
        // and `?`-early-returns alike.
        let mut guard = IncompleteGuard::arm(&paths.root);

        // Build per-VM workload adapters up-front so config errors
        // surface before any daemon cost.
        let mut adapters: Vec<(String, Box<dyn Workload>)> = Vec::with_capacity(scenario.vms.len());
        for vm in &scenario.vms {
            let w = self.factory.build(vm)?;
            adapters.push((vm.id.clone(), w));
        }

        // Noop mode: skip daemon + VMs entirely, still run drivers.
        // Full mode: daemon + per-VM create/boot/drive/destroy.
        let (driver_results, vm_id_mappings, phase_windows, fluxion_core_config, clock_map) =
            match self.mode {
                RunMode::Noop => {
                    let (results, phase_windows) = run_noop_drivers(
                        &scenario,
                        &paths,
                        self.lc_pattern,
                        self.actuation_mode,
                        adapters,
                    )?;
                    // In noop mode no VMs are booted — mappings reflect
                    // that so downstream evaluation can distinguish run modes.
                    let mappings = scenario
                        .vms
                        .iter()
                        .map(|v| {
                            snapshot::vm_id_mapping(
                                v.id.clone(),
                                None,
                                workload_kind_str(&v.workload),
                            )
                        })
                        .collect();
                    (
                        results,
                        mappings,
                        phase_windows,
                        self.fluxion_core_config.clone(),
                        None,
                    )
                }
                RunMode::Full => run_full_drivers(
                    &scenario,
                    &paths,
                    self.lc_pattern,
                    self.actuation_mode,
                    adapters,
                    self.external_daemon_socket.as_deref(),
                    self.packet_net,
                    self.fluxion_core_config.clone(),
                    self.server_clock.as_ref(),
                )?,
            };
        let server_clock = match (&self.server_clock, clock_map) {
            (Some(config), Some(map)) => Some(ServerClockFinalize {
                start_tsc: map.to_server(snapshot::read_start_tsc(&paths)?),
                tsc_hz: config.server_tsc_hz,
                testbed: client_clock::testbed_manifest_entry(config, &map),
            }),
            _ => None,
        };

        // ── Step 8: finalize (flush, summary, manifest rewrite) ────
        let counts = snapshot::finalize(
            &paths,
            self.actuation_mode,
            self.lc_pattern,
            vm_id_mappings,
            Some(phase_windows),
            fluxion_core_config,
            server_clock,
        )?;
        guard.disarm();

        let elapsed = started.elapsed();
        Ok(RunReport {
            scenario_name: scenario.name.clone(),
            snapshot_dir: paths.root,
            telemetry_path: paths.telemetry_path,
            actuation_mode: self.actuation_mode,
            lc_pattern: self.lc_pattern,
            mode: self.mode,
            elapsed,
            driver_results,
            telemetry_counts: counts,
        })
    }
}

/// Build a [`WorkloadContext`] for a VM slot + shared shutdown flag.
#[allow(clippy::too_many_arguments)]
fn build_context(
    vm: &VmConfig,
    vm_id: Option<usize>,
    snapshot_dir: &Path,
    telemetry_sink: Option<Arc<dyn WorkloadMetricSink>>,
    duration: Duration,
    phase_plan: EffectivePhasePlan,
    phase_zero_instant: Instant,
    phase_zero_tsc: u64,
    phase_start: PhaseStart,
    ready_notifier: Option<WorkloadReadyNotifier>,
    stop_flag: Arc<AtomicBool>,
    lc_pattern: LcPattern,
    actuation_mode: ActuationMode,
    network_target_host: String,
    server_tsc_khz: Option<u64>,
) -> WorkloadContext {
    WorkloadContext {
        vm_id,
        scenario_vm_id: vm.id.clone(),
        role: vm.role,
        duration,
        phase_plan,
        phase_zero_instant,
        phase_zero_tsc,
        phase_start,
        ready_notifier,
        stop_flag,
        snapshot_dir: snapshot_dir.to_path_buf(),
        telemetry_sink,
        lc_pattern,
        actuation_mode,
        network_target_host,
        server_tsc_khz,
    }
}

fn build_phase_clock_from_plan(plan: EffectivePhasePlan) -> Result<PhaseClock, OrchestratorError> {
    let tsc_hz = calibrated_host_tsc_hz()?;
    let anchor_instant = Instant::now();
    let anchor_tsc = read_host_tsc();
    let zero_instant = anchor_instant + SCENARIO_PHASE_ZERO_DELAY;
    let zero_tsc = anchor_tsc.saturating_add(duration_to_cycles(SCENARIO_PHASE_ZERO_DELAY, tsc_hz));
    let windows = phase_windows_from_plan(&plan, zero_tsc, tsc_hz);
    Ok(PhaseClock {
        zero_instant,
        zero_tsc,
        windows,
    })
}

fn calibrated_host_tsc_hz() -> Result<u64, OrchestratorError> {
    hyperflux_vmm::calibrated_host_tsc_khz()
        .map_err(|e| OrchestratorError::Snapshot(SnapshotError::HostTsc(e)))?
        .hz()
        .ok_or_else(|| {
            OrchestratorError::Snapshot(SnapshotError::HostTsc(
                hyperflux_vmm::HostTscCalibrationError::Overflow,
            ))
        })
}

fn phase_windows_from_plan(
    plan: &EffectivePhasePlan,
    phase_zero_tsc: u64,
    tsc_hz: u64,
) -> Vec<eval_snapshots::PhaseWindow> {
    plan.phases
        .iter()
        .map(|phase| eval_snapshots::PhaseWindow {
            name: phase.name.clone(),
            measured: phase.measured,
            lc_pressure: phase.lc_pressure,
            lc_rate_qps: phase.lc_rate_qps,
            start_offset_ns: phase.start_offset_ns,
            end_offset_ns: phase.end_offset_ns,
            start_tsc: phase_zero_tsc
                .saturating_add(nanos_to_cycles(phase.start_offset_ns, tsc_hz)),
            end_tsc: phase_zero_tsc.saturating_add(nanos_to_cycles(phase.end_offset_ns, tsc_hz)),
        })
        .collect()
}

fn probe_phase_plan(duration: Duration) -> EffectivePhasePlan {
    EffectivePhasePlan {
        total_duration_s: duration.as_secs(),
        phases: Vec::new(),
    }
}

pub(crate) fn write_phase_windows(
    paths: &SnapshotPaths,
    phase_zero_tsc: u64,
    windows: &[eval_snapshots::PhaseWindow],
) -> std::io::Result<()> {
    let raw_dir = paths.root.join("raw");
    fs::create_dir_all(&raw_dir)?;
    let value = serde_json::json!({
        "schema_version": 1,
        "phase_zero_tsc": phase_zero_tsc,
        "phases": windows,
    });
    let bytes = serde_json::to_vec_pretty(&value).map_err(std::io::Error::other)?;
    fs::write(raw_dir.join("phase_windows.json"), bytes)
}

fn wait_for_workload_readiness(
    slot_ids: &[String],
    mut finished_slots: impl FnMut() -> Vec<String>,
    ready_rx: &mpsc::Receiver<String>,
) -> Result<(), OrchestratorError> {
    let expected = slot_ids.len();
    let deadline = Instant::now() + WORKLOAD_READY_TIMEOUT;
    let mut ready = std::collections::BTreeSet::new();
    while ready.len() < expected {
        let finished = finished_slots();
        if !finished.is_empty() {
            return Err(OrchestratorError::Workload(WorkloadError::Other(format!(
                "workload driver exited before phase-zero readiness; finished={finished:?}"
            ))));
        }
        let now = Instant::now();
        if now >= deadline {
            let missing: Vec<_> = slot_ids
                .iter()
                .map(String::as_str)
                .filter(|slot| !ready.contains(*slot))
                .collect();
            return Err(OrchestratorError::Workload(WorkloadError::Other(format!(
                "timed out waiting for workload readiness before phase zero; missing={missing:?}"
            ))));
        }
        let timeout = deadline
            .saturating_duration_since(now)
            .min(Duration::from_millis(50));
        match ready_rx.recv_timeout(timeout) {
            Ok(slot) => {
                ready.insert(slot);
            }
            Err(mpsc::RecvTimeoutError::Timeout) => {}
            Err(mpsc::RecvTimeoutError::Disconnected) => {
                return Err(OrchestratorError::Workload(WorkloadError::Other(
                    "workload readiness channel disconnected before phase zero".to_string(),
                )));
            }
        }
    }
    Ok(())
}

fn duration_to_cycles(duration: Duration, tsc_hz: u64) -> u64 {
    let cycles = duration
        .as_nanos()
        .saturating_mul(tsc_hz as u128)
        .checked_div(1_000_000_000)
        .unwrap_or(0);
    cycles.min(u64::MAX as u128) as u64
}

fn nanos_to_cycles(ns: u64, tsc_hz: u64) -> u64 {
    let cycles = (ns as u128)
        .saturating_mul(tsc_hz as u128)
        .checked_div(1_000_000_000)
        .unwrap_or(0);
    cycles.min(u64::MAX as u128) as u64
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

/// Build the optional workload-metric sink handle to hand to adapters.
/// `None` when the scenario disables workload-metric emission.
fn adapter_sink(scenario: &Scenario, paths: &SnapshotPaths) -> Option<Arc<dyn WorkloadMetricSink>> {
    if scenario.telemetry.emit_workload_metrics {
        Some(paths.sink.clone() as Arc<dyn WorkloadMetricSink>)
    } else {
        None
    }
}

/// Build the optional harvest sink handle to hand to the daemon.
/// `None` when the scenario disables harvest-event emission.
fn harvest_sink(scenario: &Scenario, paths: &SnapshotPaths) -> Option<Arc<dyn HarvestSink>> {
    if scenario.telemetry.emit_runtime_transfers {
        paths.sink.enable_runtime_transfers();
    }
    if scenario.telemetry.emit_harvest_events || scenario.telemetry.emit_runtime_transfers {
        Some(paths.sink.clone() as Arc<dyn HarvestSink>)
    } else {
        None
    }
}

/// Drive adapters in noop mode: no daemon, no VMs. Just exercises the
/// threading + snapshot-paths plumbing.
fn run_noop_drivers(
    scenario: &Scenario,
    paths: &SnapshotPaths,
    lc_pattern: LcPattern,
    actuation_mode: ActuationMode,
    adapters: Vec<(String, Box<dyn Workload>)>,
) -> Result<
    (
        Vec<(String, Result<(), String>)>,
        Vec<eval_snapshots::PhaseWindow>,
    ),
    OrchestratorError,
> {
    let stop_flag = Arc::new(AtomicBool::new(false));
    let phase_plan = scenario.effective_phase_plan();
    let duration = Duration::from_secs(phase_plan.total_duration_s);
    let phase_start = PhaseStart::pending();
    let (ready_tx, ready_rx) = mpsc::channel();
    let sink = adapter_sink(scenario, paths);

    let mut handles: Vec<(String, JoinHandle<Result<(), WorkloadError>>)> = Vec::new();
    for (slot_id, mut adapter) in adapters {
        let vm = scenario
            .vms
            .iter()
            .find(|v| v.id == slot_id)
            .expect("adapter vm id always matches scenario vms");
        let vm_phase_plan = scenario.effective_phase_plan_for_vm(vm);
        let ctx = build_context(
            vm,
            None, // noop = no vm_id
            &paths.root,
            sink.clone(),
            duration,
            vm_phase_plan,
            Instant::now(),
            read_host_tsc(),
            phase_start.clone(),
            Some(WorkloadReadyNotifier::new(
                slot_id.clone(),
                ready_tx.clone(),
            )),
            stop_flag.clone(),
            lc_pattern,
            actuation_mode,
            "127.0.0.1".to_string(),
            None,
        );
        let handle = thread::Builder::new()
            .name(format!("driver-{}", slot_id))
            .spawn(move || run_with_deferred_metrics(adapter.as_mut(), ctx))
            .expect("spawn driver thread");
        handles.push((slot_id, handle));
    }
    drop(ready_tx);

    let slot_ids: Vec<String> = handles.iter().map(|(slot, _)| slot.clone()).collect();
    wait_for_workload_readiness(
        &slot_ids,
        || {
            handles
                .iter()
                .filter(|(_, handle)| handle.is_finished())
                .map(|(slot, _)| slot.clone())
                .collect()
        },
        &ready_rx,
    )?;
    let phase_clock = build_phase_clock_from_plan(phase_plan)?;
    write_phase_windows(paths, phase_clock.zero_tsc, &phase_clock.windows)?;
    phase_start.release(phase_clock.zero_instant, phase_clock.zero_tsc);

    // Wait for the full phase timeline. A single early-finishing driver
    // must not truncate later phases for the other workloads.
    let deadline = phase_clock.zero_instant + duration;
    while Instant::now() < deadline {
        if handles.iter().all(|(_, h)| h.is_finished()) {
            break;
        }
        thread::sleep(Duration::from_millis(50));
    }
    // Raise shutdown so any stragglers exit promptly.
    stop_flag.store(true, std::sync::atomic::Ordering::Relaxed);

    let results = handles
        .into_iter()
        .map(|(id, h)| {
            let res = h
                .join()
                .map_err(panic_payload_str)
                .and_then(|inner| inner.map_err(|e| e.to_string()));
            (id, res)
        })
        .collect();
    Ok((results, phase_clock.windows))
}

/// Drive adapters in full mode: connect to a Fluxion daemon (either
/// in-process via [`FluxionDaemonHandle::spawn_with_harvest_sink`], or
/// external via the supplied socket path), create + boot
/// each VM that has a guest ELF, then run drivers. Returns driver
/// results + observed vm_id mappings for manifest finalization.
fn run_full_drivers(
    scenario: &Scenario,
    paths: &SnapshotPaths,
    lc_pattern: LcPattern,
    actuation_mode: ActuationMode,
    adapters: Vec<(String, Box<dyn Workload>)>,
    external_daemon_socket: Option<&Path>,
    packet_net: Option<PacketNetRunConfig>,
    requested_core_config: Option<eval_snapshots::FluxionCoreConfig>,
    server_clock: Option<&ServerClockConfig>,
) -> Result<
    (
        Vec<(String, Result<(), String>)>,
        Vec<eval_snapshots::VmIdMapping>,
        Vec<eval_snapshots::PhaseWindow>,
        Option<eval_snapshots::FluxionCoreConfig>,
        Option<ClockMap>,
    ),
    OrchestratorError,
> {
    if packet_net.is_some() && external_daemon_socket.is_none() {
        return Err(OrchestratorError::DaemonCreateFailed(
            "Packet workload networking requires --fluxion-socket connected to a Fluxion daemon with AF_PACKET/dpdk-net; run through scripts/run-colocation-scenario.sh"
                .to_string(),
        ));
    }

    // ── Step 3: open the daemon transport ─────────────────────────
    let daemon = match external_daemon_socket {
        Some(socket_path) => {
            // External: assume the daemon is already running. Probe it
            // with an Info call so we fail fast on a wrong path rather
            // than dying mid-Boot.
            if !socket_path.exists() {
                return Err(OrchestratorError::DaemonCreateFailed(format!(
                    "external fluxion socket not found at {}",
                    socket_path.display()
                )));
            }
            let probe = client::send_command(socket_path, &ApiCommand::Info).map_err(|e| {
                OrchestratorError::DaemonCreateFailed(format!(
                    "external fluxion daemon probe (Info) failed at {}: {e}",
                    socket_path.display()
                ))
            })?;
            if !probe.success {
                return Err(OrchestratorError::DaemonCreateFailed(format!(
                    "external fluxion daemon probe (Info) returned failure: {:?}",
                    probe.message
                )));
            }
            eprintln!(
                "[scenarios] external daemon connected, socket={} (harvest-sink wiring skipped — daemon owns its own emission path)",
                socket_path.display()
            );
            DaemonTransport::External {
                socket_path: socket_path.to_path_buf(),
            }
        }
        None => {
            let vm_cores = available_vm_cores();
            if vm_cores.is_empty() {
                return Err(OrchestratorError::DaemonCreateFailed(
                    "no VM-safe cores available after reserving cores 0/1 for the daemon"
                        .to_string(),
                ));
            }
            let handle = FluxionDaemonHandle::spawn_with_harvest_sink(
                vm_cores,
                harvest_sink(scenario, paths),
            );
            eprintln!(
                "[scenarios] daemon spawned (in-process), socket={} harvest_sink={}",
                handle.socket_path().display(),
                scenario.telemetry.emit_harvest_events
            );
            DaemonTransport::InProcess(handle)
        }
    };

    // ── Step 4: create + boot each VM; spawn driver threads ──────
    let stop_flag = Arc::new(AtomicBool::new(false));
    let sink = adapter_sink(scenario, paths);
    let phase_plan = scenario.effective_phase_plan();
    let duration = Duration::from_secs(phase_plan.total_duration_s);
    let phase_start = PhaseStart::pending();
    let (ready_tx, ready_rx) = mpsc::channel();

    let mut handles: Vec<(String, Option<usize>, JoinHandle<Result<(), WorkloadError>>)> =
        Vec::new();
    let mut vm_id_mappings: Vec<eval_snapshots::VmIdMapping> = Vec::new();
    let mut booted_adapters: Vec<(
        String,
        VmConfig,
        Box<dyn Workload>,
        Option<usize>,
        Option<PacketVmAssignment>,
    )> = Vec::new();

    let info_before = daemon.send_cmd(&ApiCommand::Info);
    write_daemon_info(paths, "packet-info-before.json", &info_before);
    let fluxion_core_config = fluxion_core_config_from_info(
        requested_core_config,
        &info_before,
        if external_daemon_socket.is_some() {
            "external"
        } else {
            "in-process"
        },
    );

    for (slot_idx, (slot_id, mut adapter)) in adapters.into_iter().enumerate() {
        let vm = scenario
            .vms
            .iter()
            .find(|v| v.id == slot_id)
            .expect("adapter vm id always matches scenario vms")
            .clone();

        let packet_assignment = packet_net
            .map(|cfg| packet_assignment_for_slot(cfg.base_octet, slot_idx))
            .transpose()?;
        let vm_id = maybe_create_and_boot(
            &daemon,
            &vm,
            adapter.as_mut(),
            duration,
            lc_pattern,
            actuation_mode,
            packet_assignment.as_ref(),
            packet_net.is_some_and(|cfg| cfg.profile),
        )?;
        vm_id_mappings.push(snapshot::vm_id_mapping(
            vm.id.clone(),
            vm_id,
            workload_kind_str(&vm.workload),
        ));
        booted_adapters.push((slot_id, vm, adapter, vm_id, packet_assignment));
    }

    // Two-host: first anchor of the client-to-server TSC map, taken once the
    // VMs are up and before any driver runs. Drivers then hand their
    // metrics back instead of writing them, so they can be rebased.
    let clock_before = server_clock
        .map(|config| {
            client_clock::probe(&config.endpoint).map_err(|e| {
                OrchestratorError::Io(std::io::Error::other(format!(
                    "server clock probe before drivers failed: {e}"
                )))
            })
        })
        .transpose()?;
    let mut retained_metrics: Vec<client_clock::Retained> = Vec::new();

    for (slot_id, vm, mut adapter, vm_id, packet_assignment) in booted_adapters {
        let vm_phase_plan = scenario.effective_phase_plan_for_vm(&vm);
        let ctx = build_context(
            &vm,
            vm_id,
            &paths.root,
            sink.clone(),
            duration,
            vm_phase_plan,
            Instant::now(),
            read_host_tsc(),
            phase_start.clone(),
            Some(WorkloadReadyNotifier::new(
                slot_id.clone(),
                ready_tx.clone(),
            )),
            stop_flag.clone(),
            lc_pattern,
            actuation_mode,
            packet_assignment
                .as_ref()
                .map(|assignment| assignment.ip_string.clone())
                .unwrap_or_else(|| "127.0.0.1".to_string()),
            server_clock.map(|config| config.server_tsc_hz / 1000),
        );
        let slot_label = slot_id.clone();
        let retained = server_clock.map(|_| {
            let records = Arc::new(Mutex::new(MetricRecords::new()));
            retained_metrics.push((
                client_clock::submit_tsc_is_client_stamped(&vm.workload, lc_pattern),
                records.clone(),
            ));
            records
        });
        let handle = thread::Builder::new()
            .name(format!("driver-{}", slot_label))
            .spawn(move || match retained {
                Some(records) => run_with_retained_metrics(adapter.as_mut(), ctx, records),
                None => run_with_deferred_metrics(adapter.as_mut(), ctx),
            })
            .expect("spawn driver thread");
        handles.push((slot_id, vm_id, handle));
    }
    drop(ready_tx);

    let slot_ids: Vec<String> = handles.iter().map(|(slot, _, _)| slot.clone()).collect();
    wait_for_workload_readiness(
        &slot_ids,
        || {
            handles
                .iter()
                .filter(|(_, _, handle)| handle.is_finished())
                .map(|(slot, _, _)| slot.clone())
                .collect()
        },
        &ready_rx,
    )?;
    let phase_clock = build_phase_clock_from_plan(phase_plan)?;
    write_phase_windows(paths, phase_clock.zero_tsc, &phase_clock.windows)?;
    phase_start.release(phase_clock.zero_instant, phase_clock.zero_tsc);

    // ── Step 5: wait for the full phase timeline ──────────────────
    let deadline = phase_clock.zero_instant + duration;
    while Instant::now() < deadline {
        if handles.iter().all(|(_, _, h)| h.is_finished()) {
            break;
        }
        thread::sleep(Duration::from_millis(50));
    }

    // ── Step 6: raise stop flag, join drivers ─────────────────────
    let pause_resp = daemon.send_cmd(&ApiCommand::SetPolicyPaused { paused: true });
    if !pause_resp.success {
        eprintln!(
            "[scenarios] WARN: failed to pause Fluxion policy before post-run drain guard: {:?}",
            pause_resp.message
        );
    }
    ensure_post_run_drain_cores(&daemon, &handles);
    stop_flag.store(true, std::sync::atomic::Ordering::Relaxed);
    let mut driver_results: Vec<(String, Result<(), String>)> = Vec::with_capacity(handles.len());
    let mut booted_vm_ids: Vec<usize> = Vec::new();
    for (slot_id, vm_id, handle) in handles {
        if let Some(id) = vm_id {
            booted_vm_ids.push(id);
        }
        let res = handle
            .join()
            .map_err(panic_payload_str)
            .and_then(|inner| inner.map_err(|e| e.to_string()));
        if res.is_err() {
            if let Some(id) = vm_id {
                dump_vm_serial_on_driver_error(&daemon, &slot_id, id);
            }
        }
        driver_results.push((slot_id, res));
    }

    let mut phase_windows = phase_clock.windows;
    let clock_map = match (server_clock, clock_before) {
        (Some(config), Some(before)) => Some(client_clock::rebase(
            config,
            before,
            paths,
            adapter_sink(scenario, paths),
            &retained_metrics,
            phase_clock.zero_tsc,
            &mut phase_windows,
        )?),
        _ => None,
    };

    let info_after = daemon.send_cmd(&ApiCommand::Info);
    write_daemon_info(paths, "packet-info-after.json", &info_after);
    if packet_net.is_some() {
        write_vm_serial_logs(paths, &daemon, &booted_vm_ids);
    }
    if packet_net.is_some() {
        write_packet_workload_verdict(paths, &info_before, &info_after);
    }

    // ── Step 7: destroy VMs, stop daemon ──────────────────────────
    for vm_id in booted_vm_ids {
        let Some(vm) = daemon_vm_name_for_id(&daemon, vm_id) else {
            eprintln!("[scenarios] WARN: Destroy vm_id={vm_id} skipped; VM name not found");
            continue;
        };
        let resp = daemon.send_cmd(&ApiCommand::Destroy { vm: vm.into() });
        if !resp.success {
            eprintln!(
                "[scenarios] WARN: Destroy vm_id={} failed: {:?}",
                vm_id, resp.message
            );
        }
    }
    match daemon.stop() {
        Some(shutdown) => eprintln!("[scenarios] daemon stopped in {:?}", shutdown),
        None => eprintln!("[scenarios] external daemon left running — managed by upstream script"),
    }

    Ok((
        driver_results,
        vm_id_mappings,
        phase_windows,
        fluxion_core_config,
        clock_map,
    ))
}

#[derive(Debug, Clone)]
struct DrainCoreMetric {
    vm_id: usize,
    priority: String,
    guaranteed_cores: usize,
    num_vcpus: usize,
    vcpus: Vec<DrainCoreVcpu>,
}

#[derive(Debug, Clone, Copy)]
struct DrainCoreVcpu {
    vcpu_id: usize,
    core_id: Option<usize>,
    state: DrainCoreVcpuState,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum DrainCoreVcpuState {
    Dormant,
    Active,
    Activating,
    Parking,
    Parked,
    Yielded,
    Unknown,
}

impl DrainCoreMetric {
    fn active_count(&self) -> usize {
        self.vcpus
            .iter()
            .filter(|vcpu| vcpu.state == DrainCoreVcpuState::Active)
            .count()
    }

    fn explicit_wake_waiter(&self, skipped_vcpus: &HashSet<usize>) -> Option<usize> {
        self.vcpus
            .iter()
            .find(|vcpu| vcpu.state.needs_post_run_wake() && !skipped_vcpus.contains(&vcpu.vcpu_id))
            .map(|vcpu| vcpu.vcpu_id)
    }
}

impl DrainCoreVcpuState {
    fn needs_post_run_wake(self) -> bool {
        matches!(self, Self::Dormant | Self::Parked | Self::Yielded)
    }
}

fn ensure_post_run_drain_cores(
    daemon: &DaemonTransport,
    handles: &[(String, Option<usize>, JoinHandle<Result<(), WorkloadError>>)],
) {
    let mut targets: Vec<(String, usize)> = handles
        .iter()
        .filter_map(|(slot_id, vm_id, handle)| {
            vm_id
                .filter(|_| !handle.is_finished())
                .map(|id| (slot_id.clone(), id))
        })
        .collect();
    if targets.is_empty() {
        return;
    }

    targets.sort_by_key(|(slot_id, _)| if slot_id == "be" { 0 } else { 1 });

    let vm_cores = fetch_vm_core_pool(daemon);
    for (slot_id, target_vm_id) in targets {
        let mut attempts = 0usize;
        let mut skipped_donors = HashSet::new();
        let mut skipped_cores = HashSet::new();
        let mut skipped_target_vcpus = HashSet::new();
        loop {
            attempts += 1;
            let Some(metrics) = fetch_drain_core_metrics(daemon) else {
                eprintln!(
                    "[scenarios] WARN: unable to query metrics before post-run drain core guard"
                );
                return;
            };
            let Some(target) = metrics.iter().find(|m| m.vm_id == target_vm_id) else {
                break;
            };
            let active = target.active_count();
            let desired_active = post_run_drain_desired_active(&slot_id, target);
            if desired_active == 0 || active >= desired_active {
                break;
            }
            if attempts > target.num_vcpus.saturating_mul(2).max(2) {
                eprintln!(
                    "[scenarios] WARN: post-run drain core guard exhausted attempts for vm_id={} slot={}",
                    target_vm_id, slot_id
                );
                break;
            }
            let Some(target_vcpu_id) = target.explicit_wake_waiter(&skipped_target_vcpus) else {
                eprintln!(
                    "[scenarios] WARN: VM {} slot={} needs {} active post-run vCPUs but has no explicit-wake waiter",
                    target_vm_id, slot_id, desired_active
                );
                break;
            };

            if let Some(core_id) = find_unassigned_core(&vm_cores, &metrics, &skipped_cores) {
                let Some(target_vm) = daemon_vm_name_for_id(daemon, target_vm_id) else {
                    eprintln!(
                        "[scenarios] WARN: post-run drain core guard could not resolve vm_id={} slot={}",
                        target_vm_id, slot_id
                    );
                    break;
                };
                let resp = daemon.send_cmd(&ApiCommand::Schedule {
                    vm: (target_vm).into(),
                    vcpu_id: target_vcpu_id,
                    core_id,
                });
                if resp.success {
                    skipped_target_vcpus.insert(target_vcpu_id);
                    skipped_cores.insert(core_id);
                    eprintln!(
                        "[scenarios] post-run drain core guard: scheduled vm_id={} slot={} vcpu_id={} on core {} (active {}/{})",
                        target_vm_id,
                        slot_id,
                        target_vcpu_id,
                        core_id,
                        active + 1,
                        desired_active
                    );
                } else {
                    eprintln!(
                        "[scenarios] WARN: post-run drain core guard failed for vm_id={} slot={} vcpu_id={} core={}: {:?}",
                        target_vm_id, slot_id, target_vcpu_id, core_id, resp.message
                    );
                    skipped_cores.insert(core_id);
                    let message = resp.message.as_deref().unwrap_or_default();
                    let retry_core_only =
                        message.starts_with("Core ") || message.contains("pending kFlux grant");
                    if !retry_core_only {
                        skipped_target_vcpus.insert(target_vcpu_id);
                    }
                    continue;
                }
            } else if transfer_post_run_core(
                daemon,
                target_vm_id,
                target_vcpu_id,
                &metrics,
                &mut skipped_donors,
            ) {
                skipped_target_vcpus.insert(target_vcpu_id);
                eprintln!(
                    "[scenarios] post-run drain core guard: transferred donor core to vm_id={} slot={} vcpu_id={} (active {}/{})",
                    target_vm_id,
                    slot_id,
                    target_vcpu_id,
                    active + 1,
                    desired_active
                );
            } else {
                eprintln!(
                    "[scenarios] WARN: no core available for post-run drain guard on VM {} slot={}",
                    target_vm_id, slot_id
                );
                break;
            }
        }
    }
}

fn post_run_drain_desired_active(slot_id: &str, target: &DrainCoreMetric) -> usize {
    if slot_id == "be" {
        return target.num_vcpus.min(4);
    }
    target.num_vcpus.min(target.guaranteed_cores.max(1))
}

fn fetch_vm_core_pool(daemon: &DaemonTransport) -> Vec<usize> {
    let resp = daemon.send_cmd(&ApiCommand::Info);
    if !resp.success {
        eprintln!(
            "[scenarios] WARN: Info failed before post-run drain core guard: {:?}",
            resp.message
        );
        return Vec::new();
    }
    resp.data
        .as_ref()
        .and_then(|data| data.get("vm_cores"))
        .and_then(serde_json::Value::as_array)
        .map(|cores| {
            cores
                .iter()
                .filter_map(serde_json::Value::as_u64)
                .map(|core| core as usize)
                .collect()
        })
        .unwrap_or_default()
}

fn daemon_vm_name_for_id(daemon: &DaemonTransport, vm_id: usize) -> Option<String> {
    let resp = daemon.send_cmd(&ApiCommand::List {
        labels: Default::default(),
    });
    if !resp.success {
        return None;
    }
    resp.data
        .as_ref()
        .and_then(|data| data.as_array())
        .and_then(|vms| {
            vms.iter().find_map(|vm| {
                (vm.get("id").and_then(serde_json::Value::as_u64) == Some(vm_id as u64))
                    .then(|| vm.get("name").and_then(serde_json::Value::as_str))
                    .flatten()
            })
        })
        .map(ToOwned::to_owned)
}

fn fetch_drain_core_metrics(daemon: &DaemonTransport) -> Option<Vec<DrainCoreMetric>> {
    let resp = daemon.send_cmd(&ApiCommand::Metrics { vm: None });
    if !resp.success {
        eprintln!(
            "[scenarios] WARN: Metrics failed before post-run drain core guard: {:?}",
            resp.message
        );
        return None;
    }
    let data = resp.data.as_ref()?.as_array()?;
    let mut out = Vec::with_capacity(data.len());
    for item in data {
        let vm_id = item.get("vm_id")?.as_u64()? as usize;
        let priority = item
            .get("priority")
            .and_then(serde_json::Value::as_str)
            .unwrap_or("")
            .to_string();
        let guaranteed_cores = item
            .get("guaranteed_cores")
            .and_then(serde_json::Value::as_u64)
            .unwrap_or(0) as usize;
        let num_vcpus = item
            .get("num_vcpus")
            .and_then(serde_json::Value::as_u64)
            .unwrap_or(0) as usize;
        let vcpus = item
            .get("vcpus")
            .and_then(serde_json::Value::as_array)
            .map(|vcpus| {
                vcpus
                    .iter()
                    .filter_map(|vcpu| {
                        Some(DrainCoreVcpu {
                            vcpu_id: vcpu.get("vcpu_id")?.as_u64()? as usize,
                            core_id: vcpu
                                .get("core_id")
                                .and_then(serde_json::Value::as_u64)
                                .map(|core| core as usize),
                            state: parse_drain_vcpu_state(vcpu.get("state")),
                        })
                    })
                    .collect()
            })
            .unwrap_or_default();
        out.push(DrainCoreMetric {
            vm_id,
            priority,
            guaranteed_cores,
            num_vcpus,
            vcpus,
        });
    }
    Some(out)
}

fn parse_drain_vcpu_state(value: Option<&serde_json::Value>) -> DrainCoreVcpuState {
    let Some(value) = value else {
        return DrainCoreVcpuState::Unknown;
    };
    let label = if let Some(label) = value.as_str() {
        label
    } else if let Some(object) = value.as_object() {
        object.keys().next().map(String::as_str).unwrap_or("")
    } else {
        ""
    };
    match label {
        "Dormant" => DrainCoreVcpuState::Dormant,
        "Active" => DrainCoreVcpuState::Active,
        "Activating" => DrainCoreVcpuState::Activating,
        "Parking" => DrainCoreVcpuState::Parking,
        "Parked" => DrainCoreVcpuState::Parked,
        "Yielded" => DrainCoreVcpuState::Yielded,
        _ => DrainCoreVcpuState::Unknown,
    }
}

fn find_unassigned_core(
    vm_cores: &[usize],
    metrics: &[DrainCoreMetric],
    skipped_cores: &HashSet<usize>,
) -> Option<usize> {
    if vm_cores.is_empty() {
        return None;
    }
    let assigned: HashSet<usize> = metrics
        .iter()
        .flat_map(|m| m.vcpus.iter().filter_map(|v| v.core_id))
        .collect();
    vm_cores
        .iter()
        .copied()
        .find(|core| !assigned.contains(core) && !skipped_cores.contains(core))
}

fn transfer_post_run_core(
    daemon: &DaemonTransport,
    target_vm_id: usize,
    target_vcpu_id: usize,
    metrics: &[DrainCoreMetric],
    skipped_donors: &mut HashSet<(usize, usize)>,
) -> bool {
    let mut donors: Vec<_> = metrics
        .iter()
        .filter(|m| m.vm_id != target_vm_id && m.active_count() > 0)
        .flat_map(|m| {
            m.vcpus
                .iter()
                .filter(move |v| v.state == DrainCoreVcpuState::Active)
                .filter(|v| !skipped_donors.contains(&(m.vm_id, v.vcpu_id)))
                .filter_map(move |v| v.core_id.map(|core_id| (m, v.vcpu_id, core_id)))
        })
        .collect();
    donors.sort_by_key(|(m, _, _)| {
        let priority_rank = if m.priority == "best_effort" { 0 } else { 1 };
        let above_floor = usize::from(m.active_count() <= m.guaranteed_cores);
        (above_floor, priority_rank)
    });

    for (donor, donor_vcpu_id, core_id) in donors {
        skipped_donors.insert((donor.vm_id, donor_vcpu_id));
        let Some(donor_vm) = daemon_vm_name_for_id(daemon, donor.vm_id) else {
            eprintln!(
                "[scenarios] WARN: post-run drain core guard could not resolve donor vm_id={}",
                donor.vm_id
            );
            continue;
        };
        let Some(recipient_vm) = daemon_vm_name_for_id(daemon, target_vm_id) else {
            eprintln!(
                "[scenarios] WARN: post-run drain core guard could not resolve recipient vm_id={}",
                target_vm_id
            );
            return false;
        };
        let resp = daemon.send_cmd(&ApiCommand::CoreTransfer {
            donor_vm: donor_vm.into(),
            donor_vcpu: donor_vcpu_id,
            recipient_vm: recipient_vm.into(),
            recipient_vcpu: target_vcpu_id,
            measure_guest_progress: false,
        });
        if resp.success {
            eprintln!(
                "[scenarios] post-run drain core guard: transferred core {} from vm_id={} vcpu_id={}",
                core_id, donor.vm_id, donor_vcpu_id
            );
            return true;
        }
        eprintln!(
            "[scenarios] WARN: post-run drain core guard could not transfer from vm_id={} vcpu_id={}: {:?}",
            donor.vm_id, donor_vcpu_id, resp.message
        );
    }
    false
}

fn dump_vm_serial_on_driver_error(daemon: &DaemonTransport, slot_id: &str, vm_id: usize) {
    let Some(vm) = daemon_vm_name_for_id(daemon, vm_id) else {
        eprintln!(
            "[scenarios] WARN: SerialOutput vm_id={} slot={} skipped; VM name not found",
            vm_id, slot_id
        );
        return;
    };
    let resp = daemon.send_cmd(&ApiCommand::SerialOutput { vm: vm.into() });
    if !resp.success {
        eprintln!(
            "[scenarios] WARN: SerialOutput vm_id={} slot={} failed: {:?}",
            vm_id, slot_id, resp.message
        );
        return;
    }

    let output = resp
        .data
        .as_ref()
        .and_then(|d| d.get("output"))
        .and_then(|v| v.as_str())
        .unwrap_or("");
    eprintln!(
        "[scenarios] serial vm_id={} slot={} after driver error:\n{}",
        vm_id, slot_id, output
    );
}

#[derive(Debug)]
struct ResolvedVmBootConfig {
    elf_path: PathBuf,
    attached_dirs: Vec<AttachedDirSpec>,
}

#[derive(Debug)]
struct HyperfluxVmBootConfig {
    source: PathBuf,
    max_cores: usize,
    memory_mb: usize,
    guaranteed_cores: usize,
    spinning_vcpus: usize,
    priority: Option<String>,
    elf_path: PathBuf,
    attached_dirs: Vec<AttachedDirSpec>,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct HyperfluxVmToml {
    /// Control-plane name for standalone launches. Scenarios name VMs by `id`.
    #[serde(default, rename = "name")]
    _name: Option<String>,
    max_cores: usize,
    memory: usize,
    elf: PathBuf,
    #[serde(default)]
    priority: Option<String>,
    #[serde(default)]
    guaranteed_cores: usize,
    #[serde(default)]
    spinning_vcpus: usize,
    #[serde(default)]
    attached_dirs: Vec<HyperfluxAttachedDirToml>,
    #[serde(default)]
    net: Option<HyperfluxNetToml>,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct HyperfluxAttachedDirToml {
    label: String,
    host_path: PathBuf,
}

#[allow(dead_code)]
#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct HyperfluxNetToml {
    mode: String,
    #[serde(default)]
    ipv4: Option<String>,
    #[serde(default)]
    netmask: Option<String>,
    #[serde(default)]
    gateway: Option<String>,
    #[serde(default)]
    mac: Option<String>,
    #[serde(default)]
    mtu: Option<u16>,
}

fn resolve_vm_boot_config(
    vm: &VmConfig,
    adapter: &mut dyn Workload,
    ctx: &WorkloadContext,
) -> Result<Option<ResolvedVmBootConfig>, OrchestratorError> {
    let (elf_path, mut attached_dirs) = if let Some(path) = &vm.hyperflux_config {
        let boot = load_hyperflux_vm_config(path)?;
        validate_vm_matches_imported_boot_config(vm, &boot)?;
        (boot.elf_path, boot.attached_dirs)
    } else if let Some(path) = explicit_vm_guest_elf(vm, ctx.lc_pattern)? {
        (
            resolve_repo_path(path),
            vm.attached_dirs
                .iter()
                .map(|dir| AttachedDirSpec {
                    label: dir.label.clone(),
                    host_path: resolve_repo_path(&dir.host_path),
                })
                .collect(),
        )
    } else {
        let Some(elf_path) = adapter.guest_elf(ctx) else {
            return Ok(None);
        };
        (elf_path, Vec::new())
    };

    // Query adapter attachments only after we know this VM will boot. Static
    // VM-level attachments and dynamic workload attachments share the Boot
    // payload, so duplicate labels are rejected before reaching Fluxion.
    attached_dirs.extend(adapter.attached_dirs(ctx)?);
    validate_attached_dir_labels(vm, &attached_dirs)?;
    Ok(Some(ResolvedVmBootConfig {
        elf_path,
        attached_dirs,
    }))
}

fn explicit_vm_guest_elf(
    vm: &VmConfig,
    lc_pattern: LcPattern,
) -> Result<Option<&Path>, OrchestratorError> {
    if let Some(path) = &vm.guest_elf {
        return Ok(Some(path.as_path()));
    }
    if vm.guest_elf_by_lc_pattern.is_empty() {
        return Ok(None);
    }
    vm.guest_elf_by_lc_pattern
        .get(&lc_pattern)
        .map(PathBuf::as_path)
        .map(Some)
        .ok_or_else(|| {
            OrchestratorError::Workload(WorkloadError::Other(format!(
                "VM '{}' has guest_elf_by_lc_pattern but no entry for effective lc_pattern={:?}",
                vm.id, lc_pattern
            )))
        })
}

fn load_hyperflux_vm_config(path: &Path) -> Result<HyperfluxVmBootConfig, OrchestratorError> {
    let source = resolve_repo_path(path);
    let bytes = fs::read_to_string(&source).map_err(|e| {
        OrchestratorError::Workload(WorkloadError::Other(format!(
            "read HyperFlux VM config {} failed: {e}",
            source.display()
        )))
    })?;
    let raw: HyperfluxVmToml = toml::from_str(&bytes).map_err(|e| {
        OrchestratorError::Workload(WorkloadError::Other(format!(
            "parse HyperFlux VM config {} failed: {e}",
            source.display()
        )))
    })?;
    // Scenario import only needs boot-shape fields; network identity is still
    // assigned by the scenario harness so multi-VM runs do not inherit a
    // single standalone config's static IP.
    let _standalone_net_config = raw.net.as_ref();
    let base_dir = source
        .parent()
        .unwrap_or_else(|| Path::new("."))
        .to_path_buf();
    let attached_dirs = raw
        .attached_dirs
        .into_iter()
        .map(|dir| AttachedDirSpec {
            label: dir.label,
            host_path: resolve_config_relative_path(&base_dir, &dir.host_path),
        })
        .collect();
    Ok(HyperfluxVmBootConfig {
        source,
        max_cores: raw.max_cores,
        memory_mb: raw.memory,
        guaranteed_cores: raw.guaranteed_cores,
        spinning_vcpus: raw.spinning_vcpus,
        priority: raw.priority,
        elf_path: resolve_config_relative_path(&base_dir, &raw.elf),
        attached_dirs,
    })
}

fn validate_vm_matches_imported_boot_config(
    vm: &VmConfig,
    boot: &HyperfluxVmBootConfig,
) -> Result<(), OrchestratorError> {
    let expected_guaranteed = effective_guaranteed_cores(vm);
    let mut mismatches = Vec::new();
    if vm.vcpus_max != boot.max_cores {
        mismatches.push(format!(
            "vcpus_max={} but {} has max_cores={}",
            vm.vcpus_max,
            boot.source.display(),
            boot.max_cores
        ));
    }
    if vm.memory_mb != boot.memory_mb {
        mismatches.push(format!(
            "memory_mb={} but {} has memory={}",
            vm.memory_mb,
            boot.source.display(),
            boot.memory_mb
        ));
    }
    if expected_guaranteed != boot.guaranteed_cores {
        mismatches.push(format!(
            "guaranteed_cores={} but {} has guaranteed_cores={}",
            expected_guaranteed,
            boot.source.display(),
            boot.guaranteed_cores
        ));
    }
    let expected_spinning = effective_spinning_vcpus(vm);
    if expected_spinning != boot.spinning_vcpus {
        mismatches.push(format!(
            "spinning_vcpus={} but {} has spinning_vcpus={}",
            expected_spinning,
            boot.source.display(),
            boot.spinning_vcpus
        ));
    }
    if let Some(priority) = &boot.priority {
        let expected = match vm.role {
            VmRole::LatencyCritical => "latency-critical",
            VmRole::BestEffort => "best-effort",
        };
        if !priority_matches(priority, expected) {
            mismatches.push(format!(
                "role={:?} but {} has priority={}",
                vm.role,
                boot.source.display(),
                priority
            ));
        }
    }
    if mismatches.is_empty() {
        Ok(())
    } else {
        Err(OrchestratorError::Workload(WorkloadError::Other(format!(
            "scenario/HyperFlux TOML mismatch for VM '{}': {}",
            vm.id,
            mismatches.join("; ")
        ))))
    }
}

fn validate_attached_dir_labels(
    vm: &VmConfig,
    attached_dirs: &[AttachedDirSpec],
) -> Result<(), OrchestratorError> {
    let mut labels = std::collections::HashSet::new();
    for dir in attached_dirs {
        if !labels.insert(dir.label.as_str()) {
            return Err(OrchestratorError::Workload(WorkloadError::Other(format!(
                "VM '{}' has duplicate attached_dir label '{}'",
                vm.id, dir.label
            ))));
        }
    }
    Ok(())
}

fn priority_matches(actual: &str, expected: &str) -> bool {
    let normalize = |value: &str| value.replace('_', "-").to_ascii_lowercase();
    normalize(actual) == normalize(expected)
}

fn effective_guaranteed_cores(vm: &VmConfig) -> usize {
    vm.guaranteed_cores.unwrap_or(match vm.role {
        VmRole::LatencyCritical => vm.vcpus_max,
        VmRole::BestEffort => 0,
    })
}

fn effective_spinning_vcpus(vm: &VmConfig) -> usize {
    vm.spinning_vcpus.unwrap_or(0)
}

fn parse_guest_env_override(raw: &str) -> Result<BTreeMap<String, String>, OrchestratorError> {
    let mut env = BTreeMap::new();
    for entry in raw
        .split(',')
        .map(str::trim)
        .filter(|entry| !entry.is_empty())
    {
        let (key, value) = entry.split_once('=').ok_or_else(|| {
            OrchestratorError::InvalidGuestEnv(format!(
                "COLOCATION_GUEST_ENV entry '{entry}' must use KEY=VALUE syntax"
            ))
        })?;
        if key.is_empty() {
            return Err(OrchestratorError::InvalidGuestEnv(
                "COLOCATION_GUEST_ENV key must not be empty".to_string(),
            ));
        }
        if key.contains('=') {
            return Err(OrchestratorError::InvalidGuestEnv(format!(
                "COLOCATION_GUEST_ENV key '{key}' must not contain '='"
            )));
        }
        if env.insert(key.to_string(), value.to_string()).is_some() {
            return Err(OrchestratorError::InvalidGuestEnv(format!(
                "COLOCATION_GUEST_ENV contains duplicate key '{key}'"
            )));
        }
    }
    Ok(env)
}

fn runner_guest_env_override() -> Result<BTreeMap<String, String>, OrchestratorError> {
    match std::env::var("COLOCATION_GUEST_ENV") {
        Ok(raw) => parse_guest_env_override(&raw),
        Err(std::env::VarError::NotPresent) => Ok(BTreeMap::new()),
        Err(std::env::VarError::NotUnicode(_)) => Err(OrchestratorError::InvalidGuestEnv(
            "COLOCATION_GUEST_ENV must be valid UTF-8".to_string(),
        )),
    }
}

fn apply_runner_guest_env_to_scenario(scenario: &mut Scenario) -> Result<(), OrchestratorError> {
    let override_env = runner_guest_env_override()?;
    if override_env.is_empty() {
        return Ok(());
    }
    for vm in &mut scenario.vms {
        for (key, value) in &override_env {
            insert_guest_env(
                &mut vm.env,
                key.clone(),
                value.clone(),
                "COLOCATION_GUEST_ENV",
            )?;
        }
    }
    Ok(())
}

fn insert_guest_env(
    env: &mut BTreeMap<String, String>,
    key: impl Into<String>,
    value: impl Into<String>,
    source: &str,
) -> Result<(), OrchestratorError> {
    let key = key.into();
    let value = value.into();
    if let Some(existing) = env.get(&key) {
        if existing == &value {
            return Ok(());
        }
        return Err(OrchestratorError::InvalidGuestEnv(format!(
            "{source} wants {key}={value}, but scenario already sets {key}={existing}"
        )));
    }
    env.insert(key, value);
    Ok(())
}

fn build_vm_boot_env(
    vm: &VmConfig,
    packet_assignment: Option<&PacketVmAssignment>,
    packet_profile: bool,
) -> Result<Vec<(String, String)>, OrchestratorError> {
    let mut env = vm.env.clone();
    for (key, value) in runner_guest_env_override()? {
        insert_guest_env(&mut env, key, value, "COLOCATION_GUEST_ENV")?;
    }
    if packet_assignment.is_some() {
        for (key, value) in PACKET_CANONICAL_GUEST_ENV {
            env.entry(key.to_string())
                .or_insert_with(|| value.to_string());
        }
        if vm.role == VmRole::LatencyCritical {
            env.entry("HYPERFLUX_PACKET_RESIDENT_HOLD_US".to_string())
                .or_insert_with(|| LC_PACKET_RESIDENT_HOLD_US.to_string());
        }
    }
    if packet_profile {
        insert_guest_env(&mut env, "HYPERFLUX_NET_PROFILE", "1", "Packet profile")?;
    }
    if let Some(assignment) = packet_assignment {
        insert_guest_env(
            &mut env,
            "COLOCATION_PACKET_GUEST_IP",
            assignment.ip_string.clone(),
            "Packet assignment",
        )?;
    }
    if let Ok(shards) = std::env::var("COLOCATION_PACKET_SHARDS") {
        insert_guest_env(
            &mut env,
            "HYPERFLUX_PACKET_SHARDS",
            shards,
            "COLOCATION_PACKET_SHARDS",
        )?;
    }
    Ok(env.into_iter().collect())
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

fn resolve_config_relative_path(base_dir: &Path, path: &Path) -> PathBuf {
    let resolved = if path.is_absolute() {
        path.to_path_buf()
    } else {
        base_dir.join(path)
    };
    normalize_existing_path(&resolved)
}

fn normalize_existing_path(path: &Path) -> PathBuf {
    path.canonicalize().unwrap_or_else(|_| path.to_path_buf())
}

/// Best-effort VM create + boot against the daemon. Returns the
/// daemon-assigned VM ID, or `None` if the adapter opted out of VM
/// creation (noop/host-side workloads).
///
/// Takes `&mut dyn Workload` + the scenario duration so
/// adapters can materialize host-side `attached_dirs` (e.g. TPC-H's
/// `run.cfg` temp dir) sized to the scenario before Boot is sent.
fn maybe_create_and_boot(
    daemon: &DaemonTransport,
    vm: &VmConfig,
    adapter: &mut dyn Workload,
    duration: Duration,
    lc_pattern: LcPattern,
    actuation_mode: ActuationMode,
    packet_assignment: Option<&PacketVmAssignment>,
    packet_profile: bool,
) -> Result<Option<usize>, OrchestratorError> {
    // Build a probe context carrying the scenario duration. Adapters
    // that need to size a `run.cfg` to the scenario (TPC-H) key on
    // this; adapters that only inspect VmConfig-derived fields ignore.
    let probe_ctx = WorkloadContext {
        vm_id: None,
        scenario_vm_id: vm.id.clone(),
        role: vm.role,
        duration,
        phase_plan: probe_phase_plan(duration),
        phase_zero_instant: Instant::now(),
        phase_zero_tsc: read_host_tsc(),
        phase_start: PhaseStart::released(Instant::now(), read_host_tsc()),
        ready_notifier: None,
        stop_flag: Arc::new(AtomicBool::new(false)),
        snapshot_dir: PathBuf::new(),
        telemetry_sink: None,
        lc_pattern,
        actuation_mode,
        network_target_host: packet_assignment
            .map(|assignment| assignment.ip_string.clone())
            .unwrap_or_else(|| "127.0.0.1".to_string()),
        // Boot-time probe only; no driver runs against this context.
        server_tsc_khz: None,
    };
    let Some(boot_config) = resolve_vm_boot_config(vm, adapter, &probe_ctx)? else {
        return Ok(None);
    };

    let priority = match vm.role {
        VmRole::LatencyCritical => VmPriorityClass::LatencyCritical,
        VmRole::BestEffort => VmPriorityClass::BestEffort,
    };
    // Derive `guaranteed_cores` from the VmConfig override,
    // falling back to priority-based defaults (LC → vcpus_max sized,
    // BE → 0). Clamp to `[0, vcpus_max]` for defence in depth — the
    // scenario validator already rejects `Some(n) > vcpus_max` via
    // Rule 9, so the `min` here is only a guard for malformed callers.
    let guaranteed_cores = vm
        .guaranteed_cores
        .unwrap_or(match vm.role {
            VmRole::LatencyCritical => vm.vcpus_max,
            VmRole::BestEffort => 0,
        })
        .min(vm.vcpus_max);
    let memory_mb = if packet_assignment.is_some() {
        vm.memory_mb.max(PACKET_WORKLOAD_MIN_MEMORY_MB)
    } else {
        vm.memory_mb
    };
    if memory_mb != vm.memory_mb {
        eprintln!(
            "[scenarios] Packet workload VM '{}' memory floor: {} MiB -> {} MiB",
            vm.id, vm.memory_mb, memory_mb
        );
    }
    let create_resp = daemon.send_cmd(&ApiCommand::Create {
        name: Some(vm.id.clone()),
        uuid: None,
        labels: Default::default(),
        max_cores: vm.vcpus_max,
        memory_mb,
        priority,
        guaranteed_cores,
        spinning_vcpus: effective_spinning_vcpus(vm),
        allowed_cores: None,
        net: packet_assignment.map(|assignment| {
            HostVmNetConfig::packet(
                assignment.ip_u32,
                PACKET_WORKLOAD_NETMASK,
                PACKET_WORKLOAD_GATEWAY,
                assignment.mac,
            )
        }),
    });
    if !create_resp.success {
        return Err(OrchestratorError::DaemonCreateFailed(format!(
            "vm '{}' create: {:?}",
            vm.id, create_resp.message
        )));
    }
    let vm_id = create_resp
        .data
        .as_ref()
        .and_then(|d| d.get("vm_id"))
        .and_then(|v| v.as_u64())
        .ok_or_else(|| {
            OrchestratorError::DaemonCreateFailed(format!(
                "vm '{}' create response missing vm_id",
                vm.id
            ))
        })? as usize;

    let env = build_vm_boot_env(vm, packet_assignment, packet_profile)?;

    let boot_resp = daemon.send_cmd(&ApiCommand::Boot {
        vm: (vm.id.clone()).into(),
        elf_path: boot_config.elf_path.to_string_lossy().into_owned(),
        attached_dirs: boot_config.attached_dirs,
        args: Vec::new(),
        env,
    });
    if !boot_resp.success {
        return Err(OrchestratorError::DaemonBootFailed(format!(
            "vm '{}' (daemon id {}) boot: {:?}",
            vm.id, vm_id, boot_resp.message
        )));
    }
    Ok(Some(vm_id))
}

fn packet_assignment_for_slot(
    base_octet: u8,
    slot_idx: usize,
) -> Result<PacketVmAssignment, OrchestratorError> {
    let idx = u16::try_from(slot_idx).map_err(|_| {
        OrchestratorError::DaemonCreateFailed(format!(
            "too many Packet workload VMs for base octet {base_octet}"
        ))
    })?;
    let octet = u16::from(base_octet).saturating_add(idx);
    if !(2..=254).contains(&octet) {
        return Err(OrchestratorError::DaemonCreateFailed(format!(
            "Packet workload VM octet {octet} is outside 10.77.0.2-254"
        )));
    }
    let octet = octet as u8;
    Ok(PacketVmAssignment {
        ip_u32: ipv4_u32(10, 77, 0, octet),
        ip_string: format!("10.77.0.{octet}"),
        mac: [0x02, 0x00, 0x00, 0x00, 0x77, octet],
    })
}

fn ipv4_u32(a: u8, b: u8, c: u8, d: u8) -> u32 {
    ((a as u32) << 24) | ((b as u32) << 16) | ((c as u32) << 8) | d as u32
}

fn write_daemon_info(paths: &SnapshotPaths, filename: &str, response: &ApiResponse) {
    let raw_dir = paths.root.join("raw");
    if let Err(error) = fs::create_dir_all(&raw_dir) {
        eprintln!("[scenarios] WARN: failed to create raw snapshot dir for daemon info: {error}");
        return;
    }
    let value = if response.success {
        response.data.clone().unwrap_or(serde_json::Value::Null)
    } else {
        serde_json::json!({
            "success": false,
            "message": response.message,
        })
    };
    match serde_json::to_vec_pretty(&value) {
        Ok(bytes) => {
            if let Err(error) = fs::write(raw_dir.join(filename), bytes) {
                eprintln!(
                    "[scenarios] WARN: failed to write {}: {error}",
                    raw_dir.join(filename).display()
                );
            }
        }
        Err(error) => eprintln!("[scenarios] WARN: failed to encode daemon info: {error}"),
    }
}

fn fluxion_core_config_from_info(
    requested: Option<eval_snapshots::FluxionCoreConfig>,
    info: &ApiResponse,
    daemon_mode: &str,
) -> Option<eval_snapshots::FluxionCoreConfig> {
    let mut config = requested.unwrap_or_default();
    config.daemon_mode = Some(daemon_mode.to_string());

    if info.success {
        if let Some(data) = info.data.as_ref() {
            config.control_core = json_usize(data.get("control_core"));
            config.dataplane_core = json_usize(data.get("dataplane_core"));
            config.net_core = json_usize(data.get("net_core"));
            config.vm_cores = json_usize_array(data.get("vm_cores"));
            config.num_vm_cores = json_usize(data.get("num_vm_cores"))
                .or_else(|| config.vm_cores.as_ref().map(Vec::len));

            let mut effective = Vec::new();
            if let Some(core) = config.control_core {
                effective.push(core);
            }
            if let Some(core) = config.dataplane_core {
                effective.push(core);
            }
            if let Some(core) = config.net_core {
                effective.push(core);
            }
            if let Some(vm_cores) = config.vm_cores.as_ref() {
                effective.extend(vm_cores.iter().copied());
            }
            effective.sort_unstable();
            effective.dedup();
            if !effective.is_empty() {
                config.effective_allowed_cores = Some(effective);
            }
        }
    }

    if config == eval_snapshots::FluxionCoreConfig::default() {
        None
    } else {
        Some(config)
    }
}

fn json_usize(value: Option<&serde_json::Value>) -> Option<usize> {
    value
        .and_then(|value| value.as_u64())
        .and_then(|value| usize::try_from(value).ok())
}

fn json_usize_array(value: Option<&serde_json::Value>) -> Option<Vec<usize>> {
    let values = value?.as_array()?;
    Some(
        values
            .iter()
            .filter_map(|value| value.as_u64())
            .filter_map(|value| usize::try_from(value).ok())
            .collect(),
    )
}

fn write_vm_serial_logs(paths: &SnapshotPaths, daemon: &DaemonTransport, vm_ids: &[usize]) {
    let raw_dir = paths.root.join("raw");
    if let Err(error) = fs::create_dir_all(&raw_dir) {
        eprintln!("[scenarios] WARN: failed to create raw snapshot dir for serial logs: {error}");
        return;
    }
    for &vm_id in vm_ids {
        let Some(vm) = daemon_vm_name_for_id(daemon, vm_id) else {
            eprintln!(
                "[scenarios] WARN: SerialOutput vm_id={} skipped while writing serial log; VM name not found",
                vm_id
            );
            continue;
        };
        let resp = daemon.send_cmd(&ApiCommand::SerialOutput { vm: vm.into() });
        if !resp.success {
            eprintln!(
                "[scenarios] WARN: SerialOutput vm_id={} failed while writing serial log: {:?}",
                vm_id, resp.message
            );
            continue;
        }
        let output = resp
            .data
            .as_ref()
            .and_then(|d| d.get("output"))
            .and_then(|v| v.as_str())
            .unwrap_or_default();
        let path = raw_dir.join(format!("serial-{vm_id}.log"));
        if let Err(error) = fs::write(&path, output.as_bytes()) {
            eprintln!(
                "[scenarios] WARN: failed to write serial log {}: {error}",
                path.display()
            );
        }
    }
}

fn write_packet_workload_verdict(paths: &SnapshotPaths, before: &ApiResponse, after: &ApiResponse) {
    let before = before.data.as_ref().unwrap_or(&serde_json::Value::Null);
    let after = after.data.as_ref().unwrap_or(&serde_json::Value::Null);
    let delta = packet_workload_delta(before, after);
    let classification = classify_packet_workload_delta(&delta);
    let runtime_progress_pressure = packet_runtime_progress_pressure(&delta);
    let global_stack_owner_pressure = packet_global_stack_owner_pressure(&delta);
    let stop_signal = match classification {
        "clean" => "workload Packet counters are clean; no tuning matrix required for this run",
        "policy-limited" => {
            "Packet counters are clean but allocator policy counters show LC-first violations"
        }
        "low-load-wake-limited" => {
            "Packet counters are clean but runtime congestion counters show missed fast-rewake opportunities"
        }
        "timer-limited" => "Packet counters are clean but runtime TCP timer lateness was observed",
        "guest-runtime-limited" => {
            "Packet counters are clean but guest Packet softirq/progress budgets were exhausted"
        }
        _ => "run the bounded Packet tuning matrix before considering architecture changes",
    };
    let value = serde_json::json!({
        "classification": classification,
        "clean": classification == "clean",
        "runtime_progress_pressure": runtime_progress_pressure,
        "global_stack_owner_pressure": global_stack_owner_pressure,
        "stop_signal": stop_signal,
        "delta": delta,
        "notes": [
            "This verdict is counter-based. It does not judge workload latency or throughput.",
            "network-limited means Packet drops, guest TX-ring-full, or DPDK partial/unsent TX was observed.",
            "policy-limited means Packet counters were clean but core policy granted non-LC cores or cooldown-blocked LC during congestion.",
            "low-load-wake-limited means Packet work arrived around voluntary yield but fast-rewake could not use the recent core.",
            "timer-limited means Packet TCP timer deadlines were observed late without backend drops.",
            "guest-runtime-limited means guest Packet softirq/progress budget or global-owner pressure remains visible.",
            "runtime_progress_pressure records guest Packet progress budget use; it is diagnostic pressure, not a hard failure without drops, TX-ring-full, DPDK TX pressure, or workload failure."
        ],
    });

    let derived_dir = paths.root.join("derived");
    if let Err(error) = fs::create_dir_all(&derived_dir) {
        eprintln!(
            "[scenarios] WARN: failed to create derived snapshot dir for Packet verdict: {error}"
        );
        return;
    }
    match serde_json::to_vec_pretty(&value) {
        Ok(bytes) => {
            if let Err(error) =
                fs::write(derived_dir.join("packet-net-workload-verdict.json"), bytes)
            {
                eprintln!("[scenarios] WARN: failed to write Packet verdict: {error}");
            }
        }
        Err(error) => eprintln!("[scenarios] WARN: failed to encode Packet verdict: {error}"),
    }
}

fn packet_workload_delta(
    before: &serde_json::Value,
    after: &serde_json::Value,
) -> serde_json::Value {
    let packet_keys = [
        "vm_tx_bytes",
        "vm_rx_bytes",
        "local_switch_bytes",
        "external_rx_bytes",
        "external_tx_bytes",
        "dropped_frames",
        "external_rx_dropped_frames",
        "wake_callbacks",
        "rx_wake_callbacks",
        "tx_space_wake_callbacks",
        "wake_callbacks_coalesced",
        "flow_hashable_frames",
        "flow_unhashable_frames",
        "flow_table_recomputes",
        "lane_progress_requests",
        "fallback_progress_requests",
        "zero_core_preferred_wakes",
        "external_tx_budget_exhausted",
    ];
    let dpdk_keys = [
        "rx_frames",
        "rx_bytes",
        "tx_frames",
        "tx_bytes",
        "tx_partial_bursts",
        "tx_unsent_frames",
        "tx_full_bursts",
    ];
    let profile_keys = [
        "poll_iterations",
        "poll_budget_exhausted",
        "active_poll_iterations",
        "active_poll_budget_exhausted",
        "softirq_lane_progress_observations",
        "softirq_not_targeted_skips",
        "softirq_owner_contention",
        "softirq_budget_exhausted",
        "rx_frames_consumed",
        "tx_frames_published",
        "tx_token_ring_full",
        "rx_dispatch_calls",
        "rx_dispatch_frames",
        "rx_dispatch_drops",
        "rx_dispatch_contention",
        "rx_dispatch_arp_fanout",
        "recv_waits",
        "send_waits",
        "try_recv_would_block",
        "try_send_would_block",
    ];
    let policy_keys = [
        "plan_calls",
        "lc_congested_ticks",
        "lc_congested_vm_observations",
        "lc_pool_grants",
        "non_lc_pool_grants",
        "non_lc_pool_suppressed_while_lc_congested",
        "pool_to_non_lc_while_lc_congested",
        "lc_harvest_grants",
        "multi_harvest_grants",
        "pair_cooldown_blocks",
        "lc_pair_cooldown_blocks",
        "min_hold_blocks",
        "no_donor_surplus_blocks",
        "donor_floor_blocks",
        "donor_burst_floor_blocks",
    ];
    let runtime_congestion_keys = [
        "observations",
        "packet_rx_observations",
        "packet_tx_backpressure_observations",
        "packet_tx_waiter_observations",
        "packet_timer_due_observations",
        "external_wake_observations",
        "packet_rx_max_delay_ns",
        "packet_tx_max_delay_ns",
        "packet_timer_max_delay_ns",
        "fast_rewake_eligible",
        "fast_rewake_taken",
        "fast_rewake_missed_no_recent_yield",
        "fast_rewake_missed_core_busy",
        "fast_rewake_missed_not_packet",
    ];

    let packet = packet_keys
        .into_iter()
        .map(|key| {
            (
                key.to_string(),
                serde_json::json!(
                    info_stat(after, "packet_service", key).saturating_sub(info_stat(
                        before,
                        "packet_service",
                        key
                    ))
                ),
            )
        })
        .collect::<serde_json::Map<_, _>>();
    let dpdk = dpdk_keys
        .into_iter()
        .map(|key| {
            (
                key.to_string(),
                serde_json::json!(
                    info_stat(after, "dpdk", key).saturating_sub(info_stat(before, "dpdk", key))
                ),
            )
        })
        .collect::<serde_json::Map<_, _>>();
    let guest_profile = profile_keys
        .into_iter()
        .map(|key| {
            (
                key.to_string(),
                serde_json::json!(
                    packet_vm_profile_stat(after, key)
                        .saturating_sub(packet_vm_profile_stat(before, key))
                ),
            )
        })
        .collect::<serde_json::Map<_, _>>();
    let core_policy = policy_keys
        .into_iter()
        .map(|key| {
            (
                key.to_string(),
                serde_json::json!(
                    info_stat(after, "core_policy", key).saturating_sub(info_stat(
                        before,
                        "core_policy",
                        key
                    ))
                ),
            )
        })
        .collect::<serde_json::Map<_, _>>();
    let runtime_congestion = runtime_congestion_keys
        .into_iter()
        .map(|key| {
            (
                key.to_string(),
                serde_json::json!(
                    info_stat(after, "runtime_congestion", key).saturating_sub(info_stat(
                        before,
                        "runtime_congestion",
                        key
                    ))
                ),
            )
        })
        .collect::<serde_json::Map<_, _>>();

    serde_json::json!({
        "packet_service": packet,
        "dpdk": dpdk,
        "guest_profile": guest_profile,
        "core_policy": core_policy,
        "runtime_congestion": runtime_congestion,
        "packet_vms_after": after.get("packet_vms").cloned().unwrap_or(serde_json::Value::Null),
    })
}

fn classify_packet_workload_delta(delta: &serde_json::Value) -> &'static str {
    let packet = &delta["packet_service"];
    let dpdk = &delta["dpdk"];
    let guest = &delta["guest_profile"];
    let policy = &delta["core_policy"];
    let runtime = &delta["runtime_congestion"];
    if packet["dropped_frames"].as_u64().unwrap_or(0) > 0
        || packet["external_rx_dropped_frames"].as_u64().unwrap_or(0) > 0
        || guest["tx_token_ring_full"].as_u64().unwrap_or(0) > 0
        || dpdk["tx_partial_bursts"].as_u64().unwrap_or(0) > 0
        || dpdk["tx_unsent_frames"].as_u64().unwrap_or(0) > 0
    {
        "network-limited"
    } else if policy["pool_to_non_lc_while_lc_congested"]
        .as_u64()
        .unwrap_or(0)
        > 0
        || policy["lc_pair_cooldown_blocks"].as_u64().unwrap_or(0) > 0
    {
        "policy-limited"
    } else if packet_runtime_progress_pressure(delta) || packet_global_stack_owner_pressure(delta) {
        "guest-runtime-limited"
    } else if runtime["packet_timer_due_observations"]
        .as_u64()
        .unwrap_or(0)
        > 0
        && runtime["packet_timer_max_delay_ns"].as_u64().unwrap_or(0) > 0
    {
        "timer-limited"
    } else if (runtime["packet_rx_observations"].as_u64().unwrap_or(0) > 0
        || runtime["packet_timer_due_observations"]
            .as_u64()
            .unwrap_or(0)
            > 0)
        && (runtime["fast_rewake_missed_no_recent_yield"]
            .as_u64()
            .unwrap_or(0)
            > 0
            || runtime["fast_rewake_missed_core_busy"]
                .as_u64()
                .unwrap_or(0)
                > 0)
    {
        "low-load-wake-limited"
    } else {
        "clean"
    }
}

fn packet_runtime_progress_pressure(delta: &serde_json::Value) -> bool {
    let guest = &delta["guest_profile"];
    guest["poll_budget_exhausted"].as_u64().unwrap_or(0) > 0
        || guest["active_poll_budget_exhausted"].as_u64().unwrap_or(0) > 0
        || guest["softirq_budget_exhausted"].as_u64().unwrap_or(0) > 0
}

fn packet_global_stack_owner_pressure(delta: &serde_json::Value) -> bool {
    delta["guest_profile"]["softirq_owner_contention"]
        .as_u64()
        .unwrap_or(0)
        > 0
}

fn info_stat(info: &serde_json::Value, section: &str, key: &str) -> u64 {
    info.get(section)
        .and_then(|section| section.get(key))
        .and_then(serde_json::Value::as_u64)
        .unwrap_or(0)
}

fn packet_vm_profile_stat(info: &serde_json::Value, key: &str) -> u64 {
    info.get("packet_vms")
        .and_then(serde_json::Value::as_array)
        .map(|vms| {
            vms.iter()
                .filter_map(|vm| vm.get("profile").and_then(|profile| profile.get(key)))
                .filter_map(serde_json::Value::as_u64)
                .fold(0u64, u64::saturating_add)
        })
        .unwrap_or(0)
}

/// Pluggable Fluxion-daemon transport. Both arms speak the same JSON
/// wire protocol — only the spawn/teardown lifecycle differs.
///
/// * [`DaemonTransport::InProcess`] — owns a [`FluxionDaemonHandle`]
///   spawned via [`FluxionDaemonHandle::spawn_with_harvest_sink`].
///   This is the legacy in-process path used by the CI regression
///   (`just test-colocation-short`); the orchestrator can wire its
///   shared `HarvestSink` into the daemon's dataplane.
/// * [`DaemonTransport::External`] — connects to an already-running
///   `fluxion` process at `socket_path`. Cannot wire a `HarvestSink`
///   (the daemon owns its own dataplane in another process). Used by
///   `scripts/run-colocation-scenario.sh`.
enum DaemonTransport {
    InProcess(FluxionDaemonHandle),
    External { socket_path: PathBuf },
}

impl DaemonTransport {
    fn command_timeout(cmd: &ApiCommand) -> Duration {
        match cmd {
            ApiCommand::Boot { .. } | ApiCommand::Destroy { .. } | ApiCommand::Shutdown => {
                Duration::from_secs(30)
            }
            _ => Duration::from_secs(5),
        }
    }

    /// Issue one [`ApiCommand`] over the daemon's Unix socket and
    /// return the parsed [`ApiResponse`]. Errors from the external
    /// transport are mapped to `ApiResponse::error(...)` so callers
    /// see a uniform shape regardless of mode.
    fn send_cmd(&self, cmd: &ApiCommand) -> ApiResponse {
        match self {
            Self::InProcess(h) => h.send_cmd(cmd),
            Self::External { socket_path } => match client::send_command_with_timeout(
                socket_path,
                cmd,
                Self::command_timeout(cmd),
            ) {
                Ok(resp) => resp,
                Err(e) => ApiResponse::error(format!(
                    "external daemon client error (socket={}): {e}",
                    socket_path.display()
                )),
            },
        }
    }

    /// Stop the daemon if owned, returning the shutdown elapsed.
    /// External daemons are left running — the upstream script that
    /// started them is responsible for teardown.
    fn stop(self) -> Option<Duration> {
        match self {
            Self::InProcess(h) => Some(h.stop()),
            Self::External { .. } => None,
        }
    }
}

/// Convert a `Box<dyn Any>` panic payload to a string (best-effort).
fn panic_payload_str(payload: Box<dyn std::any::Any + Send>) -> String {
    if let Some(s) = payload.downcast_ref::<&'static str>() {
        (*s).to_string()
    } else if let Some(s) = payload.downcast_ref::<String>() {
        s.clone()
    } else {
        "non-string panic payload".to_string()
    }
}

/// Returns the VM-safe cores visible to this process after pinning
/// away from cores 0/1 (the daemon's control/dataplane pair).
///
/// Mirrors the `available_cores()` helper in
/// `hyperflux/fluxion/tests/daemon_e2e.rs` so the orchestrator's core
/// reservation matches what the daemon-e2e tests use.
fn available_vm_cores() -> Vec<usize> {
    let affinity = VCpu::get_current_affinity().unwrap_or_else(|_| vec![0]);
    let reserved_anchor: Option<usize> = affinity
        .iter()
        .copied()
        .find(|core| *core == 0 || *core == 1);
    if let Some(core) = reserved_anchor {
        let _ = VCpu::pin_to_core(core);
    }
    affinity
        .into_iter()
        .filter(|core| *core != 0 && *core != 1)
        .collect()
}

/// Map a [`WorkloadKind`] variant onto its schema discriminator. Used
/// when populating the manifest's `vm_ids[*].workload_kind`.
fn workload_kind_str(wk: &WorkloadKind) -> &'static str {
    match wk {
        WorkloadKind::LcMicroservice { .. } => "lc_microservice",
        WorkloadKind::TpchContinuous { .. } => "tpch_continuous",
        WorkloadKind::TpchLc { .. } => "tpch_lc",
        WorkloadKind::MemcachedLc { .. } => "memcached_lc",
        WorkloadKind::WebserverLc { .. } => "webserver_lc",
        WorkloadKind::X264Be { .. } => "x264_be",
        WorkloadKind::AdversarialDonor { .. } => "adversarial_donor",
    }
}

/// Sentinel guard that writes `raw/INCOMPLETE` on Drop unless
/// explicitly disarmed. Arms at snapshot-creation time and disarms on
/// successful `finalize_snapshot`. Covers both `?`-early-return and
/// panic-unwind paths.
struct IncompleteGuard {
    snapshot_root: PathBuf,
    completed: bool,
}

impl IncompleteGuard {
    fn arm(root: &Path) -> Self {
        Self {
            snapshot_root: root.to_path_buf(),
            completed: false,
        }
    }

    fn disarm(&mut self) {
        self.completed = true;
    }
}

impl Drop for IncompleteGuard {
    fn drop(&mut self) {
        if !self.completed {
            let reason = if std::thread::panicking() {
                "runner panicked during scenario execution"
            } else {
                "runner exited before finalize_snapshot completed"
            };
            if let Err(e) = snapshot::mark_incomplete(&self.snapshot_root, reason) {
                eprintln!("[scenarios] WARN: failed to write INCOMPLETE sentinel: {e}");
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::{LoadPhase, LoadShape};

    #[test]
    fn phase_windows_match_offsets_and_are_monotonic() {
        let plan = LoadShape::PhasedStepFunction {
            seed: 1,
            phases: vec![
                LoadPhase {
                    name: "warmup".into(),
                    duration_s: 2,
                    rate_qps: 10.0,
                    measured: false,
                    lc_pressure: false,
                },
                LoadPhase {
                    name: "measured".into(),
                    duration_s: 3,
                    rate_qps: 20.0,
                    measured: true,
                    lc_pressure: true,
                },
            ],
        }
        .effective_phase_plan(5);
        let windows = phase_windows_from_plan(&plan, 1_000, 1_000_000_000);

        assert_eq!(windows.len(), 2);
        assert_eq!(windows[0].start_tsc, 1_000);
        assert_eq!(windows[0].end_tsc, 2_000_001_000);
        assert_eq!(windows[1].start_tsc, windows[0].end_tsc);
        assert_eq!(windows[1].end_tsc, 5_000_001_000);
        assert!(windows[1].measured);
        assert!(windows[1].lc_pressure);
    }

    #[test]
    fn orchestrator_defaults_to_packet_workload_networking() {
        let scenario: Scenario =
            serde_json::from_str(include_str!("../colocation-canonical-short.json"))
                .expect("short scenario parses");
        let orchestrator = Orchestrator::new(scenario);

        assert!(orchestrator.packet_net.is_some());
        let cfg = orchestrator.packet_net.unwrap();
        assert_eq!(cfg.base_octet, DEFAULT_PACKET_WORKLOAD_BASE_OCTET);
        assert!(cfg.profile);
    }

    #[test]
    fn vm_pattern_map_selects_effective_lc_guest_elf() {
        let scenario: Scenario =
            serde_json::from_str(include_str!("../colocation-canonical-short.json"))
                .expect("short scenario parses");
        let lc = scenario.vms.iter().find(|vm| vm.id == "lc").expect("lc VM");

        let path = explicit_vm_guest_elf(lc, LcPattern::B)
            .expect("pattern map resolves")
            .expect("pattern map has B");

        assert!(path.ends_with("lc_microservice_pattern_b"));
    }

    #[test]
    fn parses_runner_guest_env_override() {
        let parsed = parse_guest_env_override(
            "HYPERFLUX_PACKET_SOFTIRQ_WORKERS=1, HYPERFLUX_PACKET_ACTIVE_POLL_US=16",
        )
        .expect("guest env parses");

        assert_eq!(
            parsed.get("HYPERFLUX_PACKET_SOFTIRQ_WORKERS"),
            Some(&"1".to_string())
        );
        assert_eq!(
            parsed.get("HYPERFLUX_PACKET_ACTIVE_POLL_US"),
            Some(&"16".to_string())
        );
    }

    #[test]
    fn rejects_duplicate_runner_guest_env_keys() {
        let err = parse_guest_env_override("A=1,A=2")
            .expect_err("duplicate guest env key should fail")
            .to_string();
        assert!(err.contains("duplicate key 'A'"), "{err}");
    }

    #[test]
    fn boot_env_rejects_conflicting_automatic_packet_env() {
        let scenario: Scenario =
            serde_json::from_str(include_str!("../colocation-canonical-short.json"))
                .expect("short scenario parses");
        let mut lc = scenario
            .vms
            .iter()
            .find(|vm| vm.id == "lc")
            .expect("lc VM")
            .clone();
        lc.env
            .insert("HYPERFLUX_NET_PROFILE".to_string(), "0".to_string());

        let err = build_vm_boot_env(&lc, None, true)
            .expect_err("automatic packet profile conflict should fail")
            .to_string();
        assert!(err.contains("HYPERFLUX_NET_PROFILE"), "{err}");
    }

    #[test]
    fn packet_boot_env_inserts_canonical_progress_knobs() {
        let scenario: Scenario =
            serde_json::from_str(include_str!("../webserver-canonical-short.json"))
                .expect("webserver scenario parses");
        let lc = scenario.vms.iter().find(|vm| vm.id == "lc").expect("lc VM");
        let assignment =
            packet_assignment_for_slot(DEFAULT_PACKET_WORKLOAD_BASE_OCTET, 0).expect("assignment");
        let env = build_vm_boot_env(lc, Some(&assignment), true).expect("boot env");
        let env: BTreeMap<_, _> = env.into_iter().collect();

        assert_eq!(
            env.get("HYPERFLUX_PACKET_SOFTIRQ_WORKERS"),
            Some(&"1".to_string())
        );
        assert_eq!(
            env.get("HYPERFLUX_PACKET_APP_MISS_KICKS"),
            Some(&"0".to_string())
        );
        assert_eq!(
            env.get("HYPERFLUX_PACKET_RESIDENT_HOLD_US"),
            Some(&LC_PACKET_RESIDENT_HOLD_US.to_string())
        );
        assert_eq!(env.get("HYPERFLUX_NET_PROFILE"), Some(&"1".to_string()));
        assert_eq!(
            env.get("COLOCATION_PACKET_GUEST_IP"),
            Some(&"10.77.0.40".to_string())
        );

        let be = scenario.vms.iter().find(|vm| vm.id == "be").expect("be VM");
        let env = build_vm_boot_env(be, Some(&assignment), true).expect("boot env");
        let env: BTreeMap<_, _> = env.into_iter().collect();
        assert!(
            !env.contains_key("HYPERFLUX_PACKET_RESIDENT_HOLD_US"),
            "BE Packet guests should not retain LC resident-hold leases"
        );
    }

    #[test]
    fn runner_guest_env_overlay_updates_effective_scenario() {
        let mut scenario: Scenario =
            serde_json::from_str(include_str!("../colocation-canonical-short.json"))
                .expect("short scenario parses");
        let override_env =
            parse_guest_env_override("HYPERFLUX_PACKET_SOFTIRQ_WORKERS=1").expect("env");
        for vm in &mut scenario.vms {
            for (key, value) in &override_env {
                insert_guest_env(
                    &mut vm.env,
                    key.clone(),
                    value.clone(),
                    "COLOCATION_GUEST_ENV",
                )
                .expect("overlay inserts");
            }
        }

        assert!(scenario.vms.iter().all(|vm| {
            vm.env.get("HYPERFLUX_PACKET_SOFTIRQ_WORKERS") == Some(&"1".to_string())
        }));
    }

    #[test]
    fn hyperflux_toml_import_resolves_paths_and_rejects_vm_drift() {
        let scenario: Scenario =
            serde_json::from_str(include_str!("../memcached-canonical-short.json"))
                .expect("memcached short scenario parses");
        let lc = scenario.vms.iter().find(|vm| vm.id == "lc").expect("lc VM");
        let boot =
            load_hyperflux_vm_config(Path::new("configs/hyperflux/memcached-hyperflux.toml"))
                .expect("HyperFlux TOML loads");

        validate_vm_matches_imported_boot_config(lc, &boot).expect("matching config validates");
        assert!(boot.elf_path.ends_with(
            "hyperflux/apps/memcached_hyperflux/target/x86_64-unknown-none/release/memcached_hyperflux"
        ));
        assert!(boot.attached_dirs.iter().any(
            |dir| dir.label == "config" && dir.host_path.ends_with("configs/memcached/default")
        ));

        let mut drift = lc.clone();
        drift.guaranteed_cores = Some(8);
        let err = validate_vm_matches_imported_boot_config(&drift, &boot)
            .expect_err("core drift must fail")
            .to_string();
        assert!(err.contains("scenario/HyperFlux TOML mismatch"), "{err}");
        assert!(err.contains("guaranteed_cores=8"), "{err}");
    }

    #[test]
    fn fluxion_core_config_merges_requested_and_observed_core_pool() {
        let requested = eval_snapshots::FluxionCoreConfig {
            core_policy: Some("bounded".to_string()),
            bounded_cores: Some(14),
            requested_allowed_cores_raw: Some("0,1,2,3,4".to_string()),
            requested_allowed_cores: Some(vec![0, 1, 2, 3, 4]),
            fluxion_launch_affinity_cores_raw: Some("0,1,2".to_string()),
            fluxion_launch_affinity_cores: Some(vec![0, 1, 2]),
            host_affinity_cores_raw: Some("5,6".to_string()),
            host_affinity_cores: Some(vec![5, 6]),
            ..eval_snapshots::FluxionCoreConfig::default()
        };
        let info = ApiResponse::ok_with_data(
            "Fluxion status",
            serde_json::json!({
                "control_core": 0,
                "dataplane_core": 1,
                "net_core": 2,
                "num_vm_cores": 2,
                "vm_cores": [3, 4],
            }),
        );

        let config =
            fluxion_core_config_from_info(Some(requested), &info, "external").expect("config");

        assert_eq!(config.daemon_mode.as_deref(), Some("external"));
        assert_eq!(config.core_policy.as_deref(), Some("bounded"));
        assert_eq!(config.bounded_cores, Some(14));
        assert_eq!(config.requested_allowed_cores, Some(vec![0, 1, 2, 3, 4]));
        assert_eq!(config.fluxion_launch_affinity_cores, Some(vec![0, 1, 2]));
        assert_eq!(config.host_affinity_cores, Some(vec![5, 6]));
        assert_eq!(config.effective_allowed_cores, Some(vec![0, 1, 2, 3, 4]));
        assert_eq!(config.control_core, Some(0));
        assert_eq!(config.dataplane_core, Some(1));
        assert_eq!(config.net_core, Some(2));
        assert_eq!(config.vm_cores, Some(vec![3, 4]));
        assert_eq!(config.num_vm_cores, Some(2));
    }

    #[test]
    fn packet_workload_delta_includes_runtime_congestion_counters() {
        let before = serde_json::json!({
            "runtime_congestion": {
                "packet_rx_observations": 4,
                "fast_rewake_eligible": 2,
            }
        });
        let after = serde_json::json!({
            "runtime_congestion": {
                "packet_rx_observations": 9,
                "fast_rewake_eligible": 7,
            }
        });

        let delta = packet_workload_delta(&before, &after);

        assert_eq!(
            delta["runtime_congestion"]["packet_rx_observations"].as_u64(),
            Some(5)
        );
        assert_eq!(
            delta["runtime_congestion"]["fast_rewake_eligible"].as_u64(),
            Some(5)
        );
    }

    #[test]
    fn packet_workload_verdict_classifies_low_load_wake_pressure() {
        let delta = serde_json::json!({
            "packet_service": {},
            "dpdk": {},
            "guest_profile": {},
            "core_policy": {},
            "runtime_congestion": {
                "packet_rx_observations": 10,
                "fast_rewake_missed_no_recent_yield": 3,
            }
        });

        assert_eq!(
            classify_packet_workload_delta(&delta),
            "low-load-wake-limited"
        );
    }

    #[test]
    fn packet_workload_verdict_classifies_timer_pressure() {
        let delta = serde_json::json!({
            "packet_service": {},
            "dpdk": {},
            "guest_profile": {},
            "core_policy": {},
            "runtime_congestion": {
                "packet_timer_due_observations": 10,
                "packet_timer_max_delay_ns": 42,
            }
        });

        assert_eq!(classify_packet_workload_delta(&delta), "timer-limited");
    }

    #[test]
    fn packet_workload_verdict_prefers_guest_runtime_over_timer_pressure() {
        let delta = serde_json::json!({
            "packet_service": {},
            "dpdk": {},
            "guest_profile": {
                "softirq_budget_exhausted": 1,
            },
            "core_policy": {},
            "runtime_congestion": {
                "packet_timer_due_observations": 10,
                "packet_timer_max_delay_ns": 42,
            }
        });

        assert_eq!(
            classify_packet_workload_delta(&delta),
            "guest-runtime-limited"
        );
    }

    #[test]
    fn post_run_drain_desired_active_uses_lc_guarantee_floor() {
        let lc_target = drain_metric_with_states(
            0,
            "latency_critical",
            4,
            8,
            &[DrainCoreVcpuState::Yielded; 8],
        );
        assert_eq!(post_run_drain_desired_active("lc", &lc_target), 4);

        let zero_floor_lc =
            drain_metric_with_states(0, "latency_critical", 0, 8, &[DrainCoreVcpuState::Yielded]);
        assert_eq!(post_run_drain_desired_active("lc", &zero_floor_lc), 1);

        let capped_lc = drain_metric_with_states(
            0,
            "latency_critical",
            16,
            8,
            &[DrainCoreVcpuState::Yielded; 8],
        );
        assert_eq!(post_run_drain_desired_active("lc", &capped_lc), 8);
    }

    #[test]
    fn post_run_drain_desired_active_caps_be_drain_to_four() {
        let be_target =
            drain_metric_with_states(1, "best_effort", 0, 8, &[DrainCoreVcpuState::Yielded; 8]);
        assert_eq!(post_run_drain_desired_active("be", &be_target), 4);

        let narrow_be =
            drain_metric_with_states(1, "best_effort", 0, 2, &[DrainCoreVcpuState::Yielded; 2]);
        assert_eq!(post_run_drain_desired_active("be", &narrow_be), 2);
    }

    #[test]
    fn explicit_wake_waiter_skips_successfully_attempted_vcpus() {
        let metric = drain_metric_with_states(
            0,
            "latency_critical",
            4,
            4,
            &[
                DrainCoreVcpuState::Yielded,
                DrainCoreVcpuState::Yielded,
                DrainCoreVcpuState::Yielded,
                DrainCoreVcpuState::Active,
            ],
        );

        let skipped = HashSet::from([0]);
        assert_eq!(metric.explicit_wake_waiter(&skipped), Some(1));

        let skipped = HashSet::from([0, 1, 2]);
        assert_eq!(metric.explicit_wake_waiter(&skipped), None);
    }

    #[test]
    fn post_run_drain_core_selection_skips_in_flight_schedule_cores() {
        let metric = drain_metric_with_states(
            0,
            "latency_critical",
            4,
            8,
            &[DrainCoreVcpuState::Yielded; 8],
        );
        let metrics = vec![metric];

        let skipped = HashSet::new();
        assert_eq!(
            find_unassigned_core(&[3, 4, 5, 6], &metrics, &skipped),
            Some(3)
        );

        let skipped = HashSet::from([3]);
        assert_eq!(
            find_unassigned_core(&[3, 4, 5, 6], &metrics, &skipped),
            Some(4)
        );
    }

    fn drain_metric_with_states(
        vm_id: usize,
        priority: &str,
        guaranteed_cores: usize,
        num_vcpus: usize,
        states: &[DrainCoreVcpuState],
    ) -> DrainCoreMetric {
        DrainCoreMetric {
            vm_id,
            priority: priority.to_string(),
            guaranteed_cores,
            num_vcpus,
            vcpus: states
                .iter()
                .copied()
                .enumerate()
                .map(|(vcpu_id, state)| DrainCoreVcpu {
                    vcpu_id,
                    core_id: (state == DrainCoreVcpuState::Active).then_some(vcpu_id),
                    state,
                })
                .collect(),
        }
    }
}
