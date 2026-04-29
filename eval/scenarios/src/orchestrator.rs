//! Daemon + 3-VM lifecycle glue.
//!
//! The [`Orchestrator`] walks this sequence:
//!
//! 1. Parse scenario (performed upstream by [`Scenario::load`]).
//! 2. Create snapshot dir + seed manifest + open shared [`FileSink`].
//! 3. Spawn Fluxion daemon via
//!    [`fluxion::testing::FluxionDaemonHandle::spawn_with_harvest_sink`],
//!    wiring the shared sink as the dataplane's `HarvestSink`.
//! 4. For each VM: `create_vm` → `boot` → spawn driver thread. Each
//!    driver receives the same shared sink through its
//!    [`WorkloadContext::telemetry_sink`].
//! 5. Wait for `duration_s` (or a driver thread exit, whichever first).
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

use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::AtomicBool;
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant};

use fluxion::client;
use fluxion::control::{ApiCommand, ApiResponse};
use fluxion::testing::FluxionDaemonHandle;
use hyperflux_common::telemetry::{HarvestSink, WorkloadMetricSink};
use hyperflux_vmm::orchestrator::VmPriorityClass;
use hyperflux_vmm::vcpu::VCpu;

use crate::config::{ActuationMode, LcPattern, Scenario, VmConfig, VmRole, WorkloadKind};
use crate::snapshot::{self, SnapshotError, SnapshotPaths};
use crate::workloads::{
    DefaultFactory, StubFactory, Workload, WorkloadContext, WorkloadError, WorkloadFactory,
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

    /// Execute the scenario end-to-end. Returns a [`RunReport`] on
    /// every control-flow-normal exit (clean or driver-error) so the
    /// CLI can decide exit-code policy. Infra-level failures
    /// (snapshot, daemon spawn) surface as [`OrchestratorError`].
    pub fn run(self) -> Result<RunReport, OrchestratorError> {
        let started = Instant::now();

        // ── Step 2: create snapshot dir + seed manifest + open sink ─
        let paths = snapshot::create(&self.scenario, &self.results_root)?;
        eprintln!("[scenarios] snapshot dir: {}", paths.root.display());

        // Arm an INCOMPLETE guard before any fallible step. It writes
        // `raw/INCOMPLETE` on Drop unless explicitly disarmed at the
        // successful finalize point. Catches panics via stack unwind
        // and `?`-early-returns alike.
        let mut guard = IncompleteGuard::arm(&paths.root);

        // Build per-VM workload adapters up-front so config errors
        // surface before any daemon cost.
        let mut adapters: Vec<(String, Box<dyn Workload>)> =
            Vec::with_capacity(self.scenario.vms.len());
        for vm in &self.scenario.vms {
            let w = self.factory.build(vm)?;
            adapters.push((vm.id.clone(), w));
        }

        // Noop mode: skip daemon + VMs entirely, still run drivers.
        // Full mode: daemon + per-VM create/boot/drive/destroy.
        let (driver_results, vm_id_mappings) = match self.mode {
            RunMode::Noop => {
                let results = run_noop_drivers(
                    &self.scenario,
                    &paths,
                    self.lc_pattern,
                    self.actuation_mode,
                    adapters,
                );
                // In noop mode no VMs are booted — mappings reflect
                // that so downstream evaluation can distinguish run modes.
                let mappings = self
                    .scenario
                    .vms
                    .iter()
                    .map(|v| {
                        snapshot::vm_id_mapping(v.id.clone(), None, workload_kind_str(&v.workload))
                    })
                    .collect();
                (results, mappings)
            }
            RunMode::Full => run_full_drivers(
                &self.scenario,
                &paths,
                self.lc_pattern,
                self.actuation_mode,
                adapters,
                self.external_daemon_socket.as_deref(),
            )?,
        };

        // ── Step 8: finalize (flush, summary, manifest rewrite) ────
        let counts =
            snapshot::finalize(&paths, self.actuation_mode, self.lc_pattern, vm_id_mappings)?;
        guard.disarm();

        let elapsed = started.elapsed();
        Ok(RunReport {
            scenario_name: self.scenario.name.clone(),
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
    stop_flag: Arc<AtomicBool>,
    lc_pattern: LcPattern,
    actuation_mode: ActuationMode,
) -> WorkloadContext {
    WorkloadContext {
        vm_id,
        scenario_vm_id: vm.id.clone(),
        role: vm.role,
        duration,
        stop_flag,
        snapshot_dir: snapshot_dir.to_path_buf(),
        telemetry_sink,
        lc_pattern,
        actuation_mode,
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
    if scenario.telemetry.emit_harvest_events {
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
) -> Vec<(String, Result<(), String>)> {
    let stop_flag = Arc::new(AtomicBool::new(false));
    let duration = Duration::from_secs(scenario.duration_s);
    let sink = adapter_sink(scenario, paths);

    let mut handles: Vec<(String, JoinHandle<Result<(), WorkloadError>>)> = Vec::new();
    for (slot_id, mut adapter) in adapters {
        let vm = scenario
            .vms
            .iter()
            .find(|v| v.id == slot_id)
            .expect("adapter vm id always matches scenario vms");
        let ctx = build_context(
            vm,
            None, // noop = no vm_id
            &paths.root,
            sink.clone(),
            duration,
            stop_flag.clone(),
            lc_pattern,
            actuation_mode,
        );
        let handle = thread::Builder::new()
            .name(format!("driver-{}", slot_id))
            .spawn(move || adapter.run(&ctx))
            .expect("spawn driver thread");
        handles.push((slot_id, handle));
    }

    // Wait for the scenario duration OR for any driver to error out.
    let deadline = Instant::now() + duration;
    while Instant::now() < deadline {
        if handles.iter().any(|(_, h)| h.is_finished()) {
            break;
        }
        thread::sleep(Duration::from_millis(50));
    }
    // Raise shutdown so any stragglers exit promptly.
    stop_flag.store(true, std::sync::atomic::Ordering::Relaxed);

    handles
        .into_iter()
        .map(|(id, h)| {
            let res = h
                .join()
                .map_err(panic_payload_str)
                .and_then(|inner| inner.map_err(|e| e.to_string()));
            (id, res)
        })
        .collect()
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
) -> Result<
    (
        Vec<(String, Result<(), String>)>,
        Vec<eval_snapshots::VmIdMapping>,
    ),
    OrchestratorError,
> {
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
    let duration = Duration::from_secs(scenario.duration_s);
    let sink = adapter_sink(scenario, paths);

    let mut handles: Vec<(String, Option<usize>, JoinHandle<Result<(), WorkloadError>>)> =
        Vec::new();
    let mut vm_id_mappings: Vec<eval_snapshots::VmIdMapping> = Vec::new();
    let mut booted_adapters: Vec<(String, VmConfig, Box<dyn Workload>, Option<usize>)> = Vec::new();

    for (slot_id, mut adapter) in adapters {
        let vm = scenario
            .vms
            .iter()
            .find(|v| v.id == slot_id)
            .expect("adapter vm id always matches scenario vms")
            .clone();

        let vm_id = maybe_create_and_boot(&daemon, &vm, adapter.as_mut(), duration)?;
        vm_id_mappings.push(snapshot::vm_id_mapping(
            vm.id.clone(),
            vm_id,
            workload_kind_str(&vm.workload),
        ));
        booted_adapters.push((slot_id, vm, adapter, vm_id));
    }

    for (slot_id, vm, mut adapter, vm_id) in booted_adapters {
        let ctx = build_context(
            &vm,
            vm_id,
            &paths.root,
            sink.clone(),
            duration,
            stop_flag.clone(),
            lc_pattern,
            actuation_mode,
        );
        let slot_label = slot_id.clone();
        let handle = thread::Builder::new()
            .name(format!("driver-{}", slot_label))
            .spawn(move || adapter.run(&ctx))
            .expect("spawn driver thread");
        handles.push((slot_id, vm_id, handle));
    }

    // ── Step 5: wait for duration or early driver exit ────────────
    let deadline = Instant::now() + duration;
    while Instant::now() < deadline {
        if handles.iter().any(|(_, _, h)| h.is_finished()) {
            break;
        }
        thread::sleep(Duration::from_millis(50));
    }

    // ── Step 6: raise stop flag, join drivers ─────────────────────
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

    // ── Step 7: destroy VMs, stop daemon ──────────────────────────
    for vm_id in booted_vm_ids {
        let resp = daemon.send_cmd(&ApiCommand::Destroy { vm_id });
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

    Ok((driver_results, vm_id_mappings))
}

fn dump_vm_serial_on_driver_error(daemon: &DaemonTransport, slot_id: &str, vm_id: usize) {
    let resp = daemon.send_cmd(&ApiCommand::SerialOutput { vm_id });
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
) -> Result<Option<usize>, OrchestratorError> {
    // Build a probe context carrying the scenario duration. Adapters
    // that need to size a `run.cfg` to the scenario (TPC-H) key on
    // this; adapters that only inspect VmConfig-derived fields ignore.
    let probe_ctx = WorkloadContext {
        vm_id: None,
        scenario_vm_id: vm.id.clone(),
        role: vm.role,
        duration,
        stop_flag: Arc::new(AtomicBool::new(false)),
        snapshot_dir: PathBuf::new(),
        telemetry_sink: None,
        lc_pattern: LcPattern::A,
        actuation_mode: ActuationMode::Affinity,
    };
    let Some(elf_path) = adapter.guest_elf(&probe_ctx) else {
        return Ok(None);
    };

    // Query attached_dirs AFTER guest_elf confirmed we intend to boot,
    // so adapters that materialize host state only pay the cost when
    // the VM is actually being created.
    let attached_dirs = adapter.attached_dirs(&probe_ctx)?;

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
    let create_resp = daemon.send_cmd(&ApiCommand::Create {
        max_cores: vm.vcpus_max,
        memory_mb: vm.memory_mb,
        priority,
        guaranteed_cores,
        net: None,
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

    let boot_resp = daemon.send_cmd(&ApiCommand::Boot {
        vm_id,
        elf_path: elf_path.to_string_lossy().into_owned(),
        attached_dirs,
        args: Vec::new(),
        env: Vec::new(),
    });
    if !boot_resp.success {
        return Err(OrchestratorError::DaemonBootFailed(format!(
            "vm '{}' (daemon id {}) boot: {:?}",
            vm.id, vm_id, boot_resp.message
        )));
    }
    Ok(Some(vm_id))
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
///   `scripts/run-colocation-gate.sh`.
enum DaemonTransport {
    InProcess(FluxionDaemonHandle),
    External { socket_path: PathBuf },
}

impl DaemonTransport {
    /// Issue one [`ApiCommand`] over the daemon's Unix socket and
    /// return the parsed [`ApiResponse`]. Errors from the external
    /// transport are mapped to `ApiResponse::error(...)` so callers
    /// see a uniform shape regardless of mode.
    fn send_cmd(&self, cmd: &ApiCommand) -> ApiResponse {
        match self {
            Self::InProcess(h) => h.send_cmd(cmd),
            Self::External { socket_path } => match client::send_command(socket_path, cmd) {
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
