//! Workload adapter trait + types.
//!
//! Each per-VM workload (LC microservice, TPC-H self-loop, adversarial
//! donor) implements the [`Workload`] trait so the orchestrator can
//! drive them uniformly. The trait is intentionally minimal: the
//! orchestrator owns daemon lifecycle, VM boot, and snapshot plumbing;
//! adapters own the workload-specific driving loop + telemetry
//! emission.
//!
//! ## Stability contract for workload adapters
//!
//! This trait shape is **locked**: the workload adapters
//! (LC, TPC-H, adversarial) implement against it
//! without renegotiation. If a missing capability surfaces, it goes
//! onto [`WorkloadContext`] rather than changing [`Workload`].
//!
//! ## Lifecycle
//!
//! 1. Orchestrator calls `factory()` on each VM's [`WorkloadFactory`]
//!    to get a boxed [`Workload`] trait object.
//! 2. Orchestrator asks the adapter for a guest ELF via
//!    [`Workload::guest_elf`]. If `Some`, the orchestrator issues
//!    `ApiCommand::Create` + `ApiCommand::Boot` against the daemon. If
//!    `None`, the orchestrator skips VM creation (used by the noop
//!    stub in `--workload-noop` mode).
//! 3. Orchestrator constructs a [`WorkloadContext`] and spawns a
//!    dedicated `std::thread` running [`Workload::run`]. The run
//!    method blocks until `ctx.duration` elapses or `ctx.stop_flag`
//!    is observed.
//! 4. After all drivers exit, orchestrator issues `ApiCommand::Destroy`
//!    per VM and stops the daemon.

use std::path::PathBuf;
use std::sync::atomic::AtomicBool;
use std::sync::{Arc, Condvar, Mutex, mpsc};
use std::time::{Duration, Instant};

use hyperflux_common::telemetry::WorkloadMetricSink;
use hyperflux_vmm::AttachedDirSpec;

use crate::config::{ActuationMode, EffectivePhasePlan, LcPattern, VmConfig, VmRole};

/// Common scenario phase-zero release shared by every workload driver.
///
/// Drivers may perform workload-specific readiness work first (for example,
/// LC opens persistent TCP connections), then block here until the
/// orchestrator publishes the authoritative phase-zero instant/TSC.
#[derive(Clone)]
pub struct PhaseStart {
    inner: Arc<PhaseStartInner>,
}

struct PhaseStartInner {
    state: Mutex<Option<PhaseStartAnchor>>,
    cv: Condvar,
}

#[derive(Clone, Copy, Debug)]
pub struct PhaseStartAnchor {
    pub instant: Instant,
    pub tsc: u64,
}

impl PhaseStart {
    pub fn pending() -> Self {
        Self {
            inner: Arc::new(PhaseStartInner {
                state: Mutex::new(None),
                cv: Condvar::new(),
            }),
        }
    }

    pub fn released(instant: Instant, tsc: u64) -> Self {
        let start = Self::pending();
        start.release(instant, tsc);
        start
    }

    pub fn release(&self, instant: Instant, tsc: u64) {
        let mut guard = self.inner.state.lock().unwrap();
        *guard = Some(PhaseStartAnchor { instant, tsc });
        self.inner.cv.notify_all();
    }

    pub fn wait(&self, stop_flag: &AtomicBool) -> Option<PhaseStartAnchor> {
        let mut guard = self.inner.state.lock().unwrap();
        loop {
            if let Some(anchor) = *guard {
                return Some(anchor);
            }
            if stop_flag.load(std::sync::atomic::Ordering::Relaxed) {
                return None;
            }
            let (next_guard, _) = self
                .inner
                .cv
                .wait_timeout(guard, Duration::from_millis(50))
                .unwrap();
            guard = next_guard;
        }
    }
}

#[derive(Clone)]
pub struct WorkloadReadyNotifier {
    slot_id: String,
    tx: mpsc::Sender<String>,
    sent: Arc<AtomicBool>,
}

impl WorkloadReadyNotifier {
    pub fn new(slot_id: String, tx: mpsc::Sender<String>) -> Self {
        Self {
            slot_id,
            tx,
            sent: Arc::new(AtomicBool::new(false)),
        }
    }

    pub fn mark_ready(&self) {
        if self
            .sent
            .compare_exchange(
                false,
                true,
                std::sync::atomic::Ordering::AcqRel,
                std::sync::atomic::Ordering::Acquire,
            )
            .is_ok()
        {
            let _ = self.tx.send(self.slot_id.clone());
        }
    }
}

pub mod adversarial;
pub(crate) mod deferred_metrics;
pub mod lc;
pub mod memcached;
pub mod noop;
pub mod tpch;
pub mod tpch_lc;
pub mod webserver;
pub mod x264;

/// Implemented by per-workload adapters under
/// `eval/scenarios/src/workloads/`. Each adapter owns the
/// workload-specific driving loop + telemetry emission.
pub trait Workload: Send {
    /// Workload discriminator for log messages + manifest metadata
    /// (e.g. `"lc_microservice"`, `"tpch_continuous"`, `"adversarial_donor"`,
    /// `"noop"`). Must match one of the schema's `workload` enum values
    /// or a known stub identifier.
    fn kind(&self) -> &'static str;

    /// Guest ELF binary to boot into this VM, if any. Called once by
    /// the orchestrator before issuing `Boot`.
    ///
    /// Returning `None` tells the orchestrator **not** to create or
    /// boot a VM for this workload slot — useful for stubs and for
    /// drivers that run entirely host-side. `run` still executes in
    /// that case; `ctx.vm_id` will be `None`.
    fn guest_elf(&self, _ctx: &WorkloadContext) -> Option<PathBuf> {
        None
    }

    /// Host-side directories to expose to the guest via the
    /// `attached_dir` subsystem at Boot time. The
    /// orchestrator calls this **after** `guest_elf` returned `Some(_)`
    /// and threads the result into `ApiCommand::Boot::attached_dirs`.
    ///
    /// Adapters that need host files (e.g. TPC-H's dataset + `run.cfg`)
    /// implement this; everything else inherits the empty-vec default
    /// and the daemon leaves the VM's attachment table dormant. May
    /// materialize state on the host (temp dirs, config files) which
    /// the adapter is responsible for cleaning up in `run`.
    fn attached_dirs(
        &mut self,
        _ctx: &WorkloadContext,
    ) -> Result<Vec<AttachedDirSpec>, WorkloadError> {
        Ok(Vec::new())
    }

    /// Drive the workload. Runs inside a dedicated `std::thread`
    /// spawned by the orchestrator. Implementations MUST:
    ///
    /// * Return after `ctx.duration` elapses, OR
    /// * Return promptly (≤ ~2s) after observing
    ///   `ctx.stop_flag.load(Ordering::Relaxed) == true`.
    ///
    /// Any returned error is surfaced in the orchestrator's
    /// [`RunReport`](crate::orchestrator::RunReport) so operators can
    /// triage post-mortem.
    fn run(&mut self, ctx: &WorkloadContext) -> Result<(), WorkloadError>;
}

/// Per-thread context handed to [`Workload::run`]. Populated by the
/// orchestrator once the VM has been created + booted. Fields here are
/// intentionally additive: new capabilities come as new fields, not as
/// new trait methods.
///
/// Note: the legacy `telemetry_path: Option<PathBuf>` was
/// replaced by `telemetry_sink: Option<Arc<dyn WorkloadMetricSink>>`
/// so every adapter writes through the **same** `JsonlSink` instance
/// the orchestrator wired into the Fluxion dataplane for harvest
/// events. This keeps `workload_metric` and `harvest_event` records
/// interleaved in a single `telemetry.jsonl`.
#[derive(Clone)]
pub struct WorkloadContext {
    /// Fluxion-assigned VM ID returned by `ApiCommand::Create`. `None`
    /// when the orchestrator skipped VM creation (e.g. noop stub, or a
    /// driver that returned `None` from `guest_elf`).
    pub vm_id: Option<usize>,
    /// Scenario-level VM identifier from the JSON config
    /// (e.g. `"lc"`, `"be"`, `"adv"`). Used as the `vm_id` field on
    /// emitted `WorkloadMetric` / `HarvestEvent` records so downstream tools (the colocation
    /// evaluator) can correlate across record kinds.
    pub scenario_vm_id: String,
    /// VM role from the scenario JSON.
    pub role: VmRole,
    /// Total workload duration. Drivers SHOULD return when elapsed
    /// even if `stop_flag` is not yet raised.
    pub duration: Duration,
    /// Runner-effective phase timeline shared by every workload. Warmup
    /// phases are real workload time but evaluators use `measured` for
    /// headline summaries.
    pub phase_plan: EffectivePhasePlan,
    /// Common host wall-clock anchor for phase offset zero. Workloads should
    /// schedule sends and drains relative to this, not thread spawn time.
    pub phase_zero_instant: Instant,
    /// Common host-TSC anchor corresponding to `phase_zero_instant`.
    pub phase_zero_tsc: u64,
    /// Shared release gate for the authoritative phase-zero anchor.
    pub phase_start: PhaseStart,
    /// Optional one-shot readiness notification consumed by the orchestrator
    /// before it releases `phase_start`.
    pub ready_notifier: Option<WorkloadReadyNotifier>,
    /// Shared shutdown signal. Raised by the orchestrator when the
    /// run phase ends. Drivers MUST poll it at sub-2s granularity.
    pub stop_flag: Arc<AtomicBool>,
    /// Absolute path of the per-run snapshot directory
    /// (e.g. `results/colocation-canonical/20260423T143022Z/`).
    pub snapshot_dir: PathBuf,
    /// Shared `WorkloadMetricSink` the orchestrator created once at
    /// snapshot-dir creation time and passed into every workload
    /// adapter **and** the Fluxion dataplane (via `HarvestSink`). Emit
    /// through `sink.emit_metric(rdtsc_at_emit, &metric)`. `None` when
    /// the scenario has `telemetry.emit_workload_metrics == false` OR
    /// the adapter emits no workload-side records (e.g. adversarial).
    pub telemetry_sink: Option<Arc<dyn WorkloadMetricSink>>,
    /// LC-pattern discriminator. Only meaningful for the LC workload;
    /// other adapters should ignore.
    pub lc_pattern: LcPattern,
    /// Daemon actuation mode (`affinity` | `kflux`) as set at spawn
    /// time. Adapters may use this to toggle behavior (e.g. LC driver
    /// chooses a different policy knob under kflux).
    pub actuation_mode: ActuationMode,
    /// Host-side address that workload drivers should connect to for
    /// this VM. Packet workload gates set this to the VM's static Packet
    /// IPv4 address.
    pub network_target_host: String,
    /// TSC frequency of the host that runs the guests, when it is not the
    /// host running this driver (two-host testbeds). Drivers that convert
    /// guest TSC deltas to time use it instead of their local calibration.
    pub server_tsc_khz: Option<u64>,
}

impl WorkloadContext {
    pub fn mark_ready(&self) {
        if let Some(notifier) = &self.ready_notifier {
            notifier.mark_ready();
        }
    }

    pub fn wait_for_phase_start(&self) -> Option<PhaseStartAnchor> {
        self.phase_start.wait(&self.stop_flag)
    }
}

impl std::fmt::Debug for WorkloadContext {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("WorkloadContext")
            .field("vm_id", &self.vm_id)
            .field("scenario_vm_id", &self.scenario_vm_id)
            .field("role", &self.role)
            .field("duration", &self.duration)
            .field("phase_count", &self.phase_plan.phases.len())
            .field("phase_zero_tsc", &self.phase_zero_tsc)
            .field("stop_flag", &"<AtomicBool>")
            .field("snapshot_dir", &self.snapshot_dir)
            .field(
                "telemetry_sink",
                &self
                    .telemetry_sink
                    .as_ref()
                    .map(|_| "<dyn WorkloadMetricSink>"),
            )
            .field("lc_pattern", &self.lc_pattern)
            .field("actuation_mode", &self.actuation_mode)
            .field("network_target_host", &self.network_target_host)
            .field("server_tsc_khz", &self.server_tsc_khz)
            .finish()
    }
}

/// Error surface for [`Workload::run`]. Intentionally lightweight —
/// the orchestrator logs + propagates errors but does not branch on
/// them.
#[derive(Debug)]
pub enum WorkloadError {
    /// I/O failure while driving or emitting telemetry.
    Io(std::io::Error),
    /// The adapter is not yet implemented. Returned by the adapter stub
    /// placeholders before those tasks land.
    NotImplemented(&'static str),
    /// A freeform workload-specific error captured at runtime.
    Other(String),
}

impl std::fmt::Display for WorkloadError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Io(e) => write!(f, "workload i/o error: {}", e),
            Self::NotImplemented(tag) => {
                write!(f, "workload '{}' adapter not implemented yet", tag)
            }
            Self::Other(msg) => write!(f, "workload error: {}", msg),
        }
    }
}

impl std::error::Error for WorkloadError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Io(e) => Some(e),
            _ => None,
        }
    }
}

impl From<std::io::Error> for WorkloadError {
    fn from(e: std::io::Error) -> Self {
        Self::Io(e)
    }
}

/// Builds a boxed [`Workload`] for a given [`VmConfig`] slot. Kept as
/// a separate trait (rather than folded into [`Workload`]) so adapter authors
/// can wire their adapters in without touching the orchestrator.
///
/// [`StubFactory`] returns [`noop::NoopWorkload`] for
/// every slot in `--workload-noop` mode. The default factory will be
/// [`DefaultFactory`], which dispatches by [`crate::config::WorkloadKind`]
/// and is wired up as the real adapters land.
pub trait WorkloadFactory: Send + Sync {
    fn build(&self, vm: &VmConfig) -> Result<Box<dyn Workload>, WorkloadError>;
}

/// Factory used when the runner is invoked with `--workload-noop`. It
/// substitutes [`noop::NoopWorkload`] for every VM slot so the
/// scenario runner can exercise its full daemon + snapshot plumbing
/// end-to-end before the real workload adapters land.
pub struct StubFactory;

impl WorkloadFactory for StubFactory {
    fn build(&self, vm: &VmConfig) -> Result<Box<dyn Workload>, WorkloadError> {
        Ok(Box::new(noop::NoopWorkload::new(vm.id.clone())))
    }
}

/// Production factory. Dispatches by [`crate::config::WorkloadKind`]
/// to the LC / TPC-H / adversarial adapter. The LC arm comes first;
/// the TPC-H + adversarial arms follow. Until then each arm
/// returns `WorkloadError::NotImplemented`.
pub struct DefaultFactory {
    /// Pattern selector threaded into LC adapters. Defaults to
    /// [`LcPattern::A`] so a factory built without an explicit pattern
    /// still compiles; the orchestrator always injects the
    /// scenario-resolved pattern via [`DefaultFactory::with_lc_pattern`].
    lc_pattern: LcPattern,
}

impl Default for DefaultFactory {
    fn default() -> Self {
        Self {
            lc_pattern: LcPattern::A,
        }
    }
}

impl DefaultFactory {
    /// Build a factory with a specific LC pattern selector. The
    /// orchestrator calls this with the scenario's effective
    /// `lc_pattern` (CLI override applied) so every LC adapter built
    /// this run drives the same pattern.
    pub fn with_lc_pattern(pattern: LcPattern) -> Self {
        Self {
            lc_pattern: pattern,
        }
    }
}

impl WorkloadFactory for DefaultFactory {
    fn build(&self, vm: &VmConfig) -> Result<Box<dyn Workload>, WorkloadError> {
        use crate::config::WorkloadKind;
        match &vm.workload {
            WorkloadKind::LcMicroservice { .. } => {
                let adapter = lc::LcWorkload::from_vm(vm, self.lc_pattern)?;
                Ok(Box::new(adapter))
            }
            WorkloadKind::TpchContinuous {
                queries,
                sf,
                dataset_dir_override,
                mode,
            } => {
                let adapter =
                    tpch::TpchWorkload::new(queries, *sf, dataset_dir_override.clone(), *mode);
                Ok(Box::new(adapter))
            }
            WorkloadKind::TpchLc { .. } => {
                let adapter = tpch_lc::TpchLcWorkload::from_vm(vm)?;
                Ok(Box::new(adapter))
            }
            WorkloadKind::MemcachedLc { .. } => {
                let adapter = memcached::MemcachedWorkload::from_vm(vm)?;
                Ok(Box::new(adapter))
            }
            WorkloadKind::WebserverLc { .. } => {
                let adapter = webserver::WebserverWorkload::from_vm(vm)?;
                Ok(Box::new(adapter))
            }
            WorkloadKind::X264Be { .. } => {
                let adapter = x264::X264Workload::from_vm(vm)?;
                Ok(Box::new(adapter))
            }
            WorkloadKind::AdversarialDonor { variant } => {
                let adapter = adversarial::AdversarialWorkload::new(*variant);
                Ok(Box::new(adapter))
            }
        }
    }
}
