//! Daemon + 3-VM lifecycle glue.
//!
//! The [`Orchestrator`] walks this sequence:
//!
//! 1. Parse scenario (performed upstream by [`Scenario::load`]).
//! 2. Create snapshot dir + seed manifest.
//! 3. Spawn Fluxion daemon in-process via
//!    [`fluxion::testing::FluxionDaemonHandle`].
//! 4. For each VM: `create_vm` → `boot` → spawn driver thread.
//! 5. Wait for `duration_s` (or a driver thread exit, whichever first).
//! 6. Raise `stop_flag`; join driver threads.
//! 7. Destroy VMs, stop daemon.
//! 8. Return a [`RunReport`].
//!
//! Steps 2 and 8 also handle telemetry-sink wiring + manifest
//! finalization. The colocation evaluator consumes the output snapshot.

use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::AtomicBool;
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant};

use fluxion::control::ApiCommand;
use fluxion::testing::FluxionDaemonHandle;
use hyperflux_vmm::orchestrator::VmPriorityClass;
use hyperflux_vmm::vcpu::VCpu;

use crate::config::{ActuationMode, LcPattern, Scenario, VmConfig, VmRole};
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
        }
    }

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
        // ELF. Custom factories supplied via `with_factory` are
        // untouched — the caller is responsible for pattern wiring.
        self.factory = Box::new(DefaultFactory::with_lc_pattern(pattern));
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

    /// Execute the scenario end-to-end. Returns a [`RunReport`] on
    /// every control-flow-normal exit (clean or driver-error) so the
    /// CLI can decide exit-code policy. Infra-level failures
    /// (snapshot, daemon spawn) surface as [`OrchestratorError`].
    pub fn run(self) -> Result<RunReport, OrchestratorError> {
        let started = Instant::now();

        // ── Step 2: create snapshot dir + seed manifest ───────────────
        let SnapshotPaths { root, telemetry_path } =
            snapshot::create(&self.scenario, &self.results_root)?;
        eprintln!(
            "[scenarios] snapshot dir: {}",
            root.display()
        );

        // Build per-VM workload adapters up-front so config errors
        // surface before any daemon cost.
        let mut adapters: Vec<(String, Box<dyn Workload>)> = Vec::with_capacity(self.scenario.vms.len());
        for vm in &self.scenario.vms {
            let w = self.factory.build(vm)?;
            adapters.push((vm.id.clone(), w));
        }

        // Noop mode: skip daemon + VMs entirely, still run drivers.
        // This is what the plumbing tests exercise. Full mode is covered
        // by the real workload adapters once they land.
        let driver_results = match self.mode {
            RunMode::Noop => run_noop_drivers(
                &self.scenario,
                &root,
                &telemetry_path,
                self.lc_pattern,
                self.actuation_mode,
                adapters,
            ),
            RunMode::Full => run_full_drivers(
                &self.scenario,
                &root,
                &telemetry_path,
                self.lc_pattern,
                self.actuation_mode,
                adapters,
            )?,
        };

        let elapsed = started.elapsed();
        Ok(RunReport {
            scenario_name: self.scenario.name.clone(),
            snapshot_dir: root,
            telemetry_path,
            actuation_mode: self.actuation_mode,
            lc_pattern: self.lc_pattern,
            mode: self.mode,
            elapsed,
            driver_results,
        })
    }
}

/// Build a [`WorkloadContext`] for a VM slot + shared shutdown flag.
fn build_context(
    vm: &VmConfig,
    vm_id: Option<usize>,
    snapshot_dir: &Path,
    telemetry_path: &Path,
    emit_workload_metrics: bool,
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
        telemetry_path: if emit_workload_metrics {
            Some(telemetry_path.to_path_buf())
        } else {
            None
        },
        lc_pattern,
        actuation_mode,
    }
}

/// Drive adapters in noop mode: no daemon, no VMs. Just exercises the
/// threading + snapshot-paths plumbing.
fn run_noop_drivers(
    scenario: &Scenario,
    snapshot_dir: &Path,
    telemetry_path: &Path,
    lc_pattern: LcPattern,
    actuation_mode: ActuationMode,
    adapters: Vec<(String, Box<dyn Workload>)>,
) -> Vec<(String, Result<(), String>)> {
    let stop_flag = Arc::new(AtomicBool::new(false));
    let duration = Duration::from_secs(scenario.duration_s);
    let emit = scenario.telemetry.emit_workload_metrics;

    let mut handles: Vec<(String, JoinHandle<Result<(), WorkloadError>>)> = Vec::new();
    for (slot_id, mut adapter) in adapters {
        // Find the matching VmConfig for context construction.
        let vm = scenario
            .vms
            .iter()
            .find(|v| v.id == slot_id)
            .expect("adapter vm id always matches scenario vms");
        let ctx = build_context(
            vm,
            None, // noop = no vm_id
            snapshot_dir,
            telemetry_path,
            emit,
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
    // A noop driver shouldn't error, but keep the contract identical
    // to the full path.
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
                .map_err(|payload| panic_payload_str(payload))
                .and_then(|inner| inner.map_err(|e| e.to_string()));
            (id, res)
        })
        .collect()
}

/// Drive adapters in full mode: spawn a real Fluxion daemon, create +
/// boot each VM that has a guest ELF, then run drivers. The VM IDs
/// assigned by the daemon are propagated into each
/// [`WorkloadContext`].
fn run_full_drivers(
    scenario: &Scenario,
    snapshot_dir: &Path,
    telemetry_path: &Path,
    lc_pattern: LcPattern,
    actuation_mode: ActuationMode,
    adapters: Vec<(String, Box<dyn Workload>)>,
) -> Result<Vec<(String, Result<(), String>)>, OrchestratorError> {
    // ── Step 3: spawn daemon ──────────────────────────────────────────
    //
    // Daemon honors `actuation_mode` implicitly via the kFlux-available
    // path inside `Dataplane::new`. Setting `actuation_mode = Kflux`
    // without the kernel module loaded falls back to affinity with a
    // tracing warning, which matches existing daemon_e2e behavior.
    let vm_cores = available_vm_cores();
    if vm_cores.is_empty() {
        return Err(OrchestratorError::DaemonCreateFailed(
            "no VM-safe cores available after reserving cores 0/1 for the daemon".to_string(),
        ));
    }
    let daemon = FluxionDaemonHandle::spawn(vm_cores);
    eprintln!(
        "[scenarios] daemon spawned, socket={}",
        daemon.socket_path().display()
    );

    // ── Step 4: create + boot each VM; spawn driver threads ─────────
    let stop_flag = Arc::new(AtomicBool::new(false));
    let duration = Duration::from_secs(scenario.duration_s);
    let emit = scenario.telemetry.emit_workload_metrics;

    let mut handles: Vec<(String, Option<usize>, JoinHandle<Result<(), WorkloadError>>)> =
        Vec::new();

    for (slot_id, adapter) in adapters {
        let vm = scenario
            .vms
            .iter()
            .find(|v| v.id == slot_id)
            .expect("adapter vm id always matches scenario vms")
            .clone();

        let vm_id = maybe_create_and_boot(&daemon, &vm, adapter.as_ref())?;
        let ctx = build_context(
            &vm,
            vm_id,
            snapshot_dir,
            telemetry_path,
            emit,
            duration,
            stop_flag.clone(),
            lc_pattern,
            actuation_mode,
        );
        let mut adapter = adapter;
        let slot_label = slot_id.clone();
        let handle = thread::Builder::new()
            .name(format!("driver-{}", slot_label))
            .spawn(move || adapter.run(&ctx))
            .expect("spawn driver thread");
        handles.push((slot_id, vm_id, handle));
    }

    // ── Step 5: wait for duration or early driver exit ──────────────
    let deadline = Instant::now() + duration;
    while Instant::now() < deadline {
        if handles.iter().any(|(_, _, h)| h.is_finished()) {
            break;
        }
        thread::sleep(Duration::from_millis(50));
    }

    // ── Step 6: raise stop flag, join drivers ───────────────────────
    stop_flag.store(true, std::sync::atomic::Ordering::Relaxed);
    let mut driver_results: Vec<(String, Result<(), String>)> = Vec::with_capacity(handles.len());
    let mut booted_vm_ids: Vec<usize> = Vec::new();
    for (slot_id, vm_id, handle) in handles {
        if let Some(id) = vm_id {
            booted_vm_ids.push(id);
        }
        let res = handle
            .join()
            .map_err(|payload| panic_payload_str(payload))
            .and_then(|inner| inner.map_err(|e| e.to_string()));
        driver_results.push((slot_id, res));
    }

    // ── Step 7: destroy VMs, stop daemon ────────────────────────────
    for vm_id in booted_vm_ids {
        let resp = daemon.send_cmd(&ApiCommand::Destroy { vm_id });
        if !resp.success {
            eprintln!(
                "[scenarios] WARN: Destroy vm_id={} failed: {:?}",
                vm_id, resp.message
            );
        }
    }
    let shutdown = daemon.stop();
    eprintln!("[scenarios] daemon stopped in {:?}", shutdown);

    Ok(driver_results)
}

/// Best-effort VM create + boot against the daemon. Returns the
/// daemon-assigned VM ID, or `None` if the adapter opted out of VM
/// creation (noop/host-side workloads).
fn maybe_create_and_boot(
    daemon: &FluxionDaemonHandle,
    vm: &VmConfig,
    adapter: &dyn Workload,
) -> Result<Option<usize>, OrchestratorError> {
    // Build the pre-boot context to query guest_elf. A fully-populated
    // context isn't needed here; the adapter only uses VmConfig-derived
    // fields to pick its binary.
    let probe_ctx = WorkloadContext {
        vm_id: None,
        scenario_vm_id: vm.id.clone(),
        role: vm.role,
        duration: Duration::from_secs(0),
        stop_flag: Arc::new(AtomicBool::new(false)),
        snapshot_dir: PathBuf::new(),
        telemetry_path: None,
        lc_pattern: LcPattern::A,
        actuation_mode: ActuationMode::Affinity,
    };
    let Some(elf_path) = adapter.guest_elf(&probe_ctx) else {
        return Ok(None);
    };

    let priority = match vm.role {
        VmRole::LatencyCritical => VmPriorityClass::LatencyCritical,
        VmRole::BestEffort => VmPriorityClass::BestEffort,
    };
    let create_resp = daemon.send_cmd(&ApiCommand::Create {
        max_cores: vm.vcpus_max,
        memory_mb: vm.memory_mb,
        priority,
        guaranteed_cores: 0,
        initial_cores: None,
        autostart: false,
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
    });
    if !boot_resp.success {
        return Err(OrchestratorError::DaemonBootFailed(format!(
            "vm '{}' (daemon id {}) boot: {:?}",
            vm.id, vm_id, boot_resp.message
        )));
    }
    Ok(Some(vm_id))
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
