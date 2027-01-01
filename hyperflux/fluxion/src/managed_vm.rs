//! Managed VM wrapper.
//!
//! Wraps a `Vm` instance with the additional state the dataplane needs for
//! orchestration: vCPU thread IDs, priority class, and lifecycle tracking.

use std::collections::BTreeMap;
use std::fs;
use std::io;
use std::path::Path;
#[cfg(any(test, feature = "testing"))]
use std::sync::atomic::AtomicU32;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Condvar, Mutex, OnceLock, mpsc};
use std::thread::JoinHandle;
use std::time::{Duration, Instant};

use crate::monitor::{MonitoredVm, PublishedStatus};
use crate::topology::set_thread_affinity_to_cores;
use crate::vcpu_spawner::{
    VcpuThreadSpawnError, VcpuThreadSpawnPartialError, VcpuThreadSpawner, VcpuThreadSpec,
    spawn_vcpu_thread_specs,
};
use crate::warm_pool::{PersistentVcpuThread, SharedVcpuState, WarmVmShell};
use fixedbitset::FixedBitSet;
#[cfg(feature = "kvm-shutdown-pte-diag")]
use hyperflux_common::PML4_ADDR;
use hyperflux_common::{
    CONTROL_PLANE_BASE, CONTROL_PORT, ControlCommand, ControlStatus, SHUTDOWN_CODE_PANIC,
    SHUTDOWN_PORT, attached_dir::ATTACHED_DIR_PORT, packet_progress_owner_for_logical_lane,
};
use hyperflux_vmm::control::{ControlPlane, GuestStatusAction, SupersedeParkResult, VcpuState};
use hyperflux_vmm::host_tsc::host_tsc_now_fence;
use hyperflux_vmm::kflux::{KfluxCommand, KfluxGrantState, KfluxHandle, KfluxParkResult};
use hyperflux_vmm::metrics::{
    StartupHostTimestamps, StartupMode, StartupSchedulerAdmissionTrace, WarmPoolHitTier,
};
use hyperflux_vmm::net_backend::NetBackendHandle;
use hyperflux_vmm::orchestrator::{VmPriorityClass, VmSchedulingConfig};
use hyperflux_vmm::vcpu::VcpuRunResult;
use hyperflux_vmm::vcpu::{ForcedPreemptionStats, VcpuResetState};
use hyperflux_vmm::vm::{Vm, VmConfig};
use hyperflux_vmm::{AttachedDirState, ForcedPreemption, HostCall, control::TransitionError};
use tracing::{debug, error, info, warn};
use uuid::Uuid;

/// Upper bound on the per-VM reserved-core bitmap width.
///
/// Reservation bitmap width sized to accommodate any physical core id a host
/// could plausibly expose. Callers that know `managed_host_cores` at attach
/// time can (and should) populate a narrower set; this constant only fixes
/// the *maximum* addressable bit. 256 is roomy for any dev/test/prod host
/// HyperFlux currently targets and keeps the bitmap at a single cache line
/// (4 × u64 = 32 B) — zero heap growth during hot-path intersections.
pub const RESERVED_CORES_CAPACITY: usize = 256;

/// Serial port for output.
const SERIAL_PORT: u16 = 0x3F8;
// Production should surface any >1ms kFlux handoff as a performance issue,
// but the failure watchdog still needs a small amount of slack above that.
#[cfg(not(any(test, feature = "testing")))]
const KFLUX_LATENCY_WARN_THRESHOLD: Duration = Duration::from_millis(1);
#[cfg(not(any(test, feature = "testing")))]
const KFLUX_GRANT_CONSUME_TIMEOUT_PRODUCTION: Duration = Duration::from_millis(10);
#[cfg(any(test, feature = "testing"))]
const KFLUX_GRANT_CONSUME_TIMEOUT: Duration = Duration::from_secs(2);
#[cfg(not(any(test, feature = "testing")))]
const KFLUX_GRANT_CONSUME_TIMEOUT: Duration = KFLUX_GRANT_CONSUME_TIMEOUT_PRODUCTION;
const DEFAULT_COLD_KFLUX_WAITER_READY_TIMEOUT: Duration = Duration::from_secs(1);
/// How often to repeat the request to the vCPU threads of a stopping VM. The
/// dataplane thread sends it, between forwarding packets for the other VMs.
const SHUTDOWN_NUDGE_INTERVAL: Duration = Duration::from_millis(1);
const COLD_KFLUX_WAITER_READY_SPINS: u32 = 256;
// Use helper-based birth affinity only once the measured many-vCPU benefit
// outweighs the helper handoff cost seen on narrow cold starts.
const COLD_BIRTH_AFFINITY_MIN_VCPUS: usize = 8;
const DEFAULT_VCPU_THREAD_STACK_SIZE_BYTES: usize = 512 * 1024;
const VCPU_THREAD_STACK_KB_ENV: &str = "FLUXION_VCPU_THREAD_STACK_KB";
const STARTUP_ADMISSION_PROFILE_ENV: &str = "FLUXION_STARTUP_ADMISSION_PROFILE";
const COLD_KFLUX_WAITER_TIMEOUT_MS_ENV: &str = "FLUXION_COLD_KFLUX_WAITER_TIMEOUT_MS";

/// Daemon-local runtime identifier for a managed VM.
pub type VmId = usize;

/// Status of a managed VM.
#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize)]
#[serde(rename_all = "snake_case")]
pub enum VmStatus {
    /// VM is created but not yet booted.
    Created,
    /// VM has loaded its guest and armed vCPU threads, but no vCPU has been
    /// admitted by the scheduler yet.
    BootPending,
    /// VM is running (vCPU threads active).
    Running,
    /// VM hit a host-detected fault and has been quarantined.
    Faulted,
    /// The VM has stopped and has given back its cores and its network addresses. What is
    /// left is for those who want to know how it went, until they destroy it.
    Stopped,
}

/// How a VM stopped by itself. The record of the VM keeps it until someone destroys it.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize)]
#[serde(tag = "reason", rename_all = "snake_case")]
pub enum VmEnding {
    /// The program returned from `main` or called `exit`.
    Exited { status: u8 },
    /// A thread of the program panicked or aborted.
    Panicked { message: String },
    /// The CPU or KVM could not go on.
    Crashed { message: String },
}

/// The latest panic message in a guest's serial output. The guest controls the text, so
/// log it escaped.
fn last_panic_message(serial_output: &[u8]) -> String {
    const MARKER: &[u8] = b"PANIC: ";
    const MAX_LEN: usize = 1024;
    let tail = &serial_output[serial_output.len().saturating_sub(MAX_LEN)..];
    let start = tail
        .windows(MARKER.len())
        .rposition(|window| window == MARKER)
        .map_or(tail.len(), |at| at + MARKER.len());
    String::from_utf8_lossy(&tail[start..])
        .trim_end()
        .to_owned()
}

/// Host-detected fault details for API responses and operator debugging.
#[derive(Debug, Clone, serde::Serialize)]
pub struct VmFaultInfo {
    pub kind: &'static str,
    pub message: String,
    pub vcpu_id: usize,
    pub preferred_core: usize,
    pub retry_count: u32,
}

/// Runtime info about a managed VM, serializable for API responses.
#[derive(Debug, Clone, serde::Serialize)]
pub struct VmInfo {
    pub id: VmId,
    pub uuid: Uuid,
    pub name: String,
    pub labels: BTreeMap<String, String>,
    pub status: VmStatus,
    pub priority: VmPriorityClass,
    pub guaranteed_cores: usize,
    pub spinning_vcpus: usize,
    /// 0 if the VM has no time slices.
    pub time_slice_us: u64,
    pub max_cores: usize,
    pub effective_max_cores: usize,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub allowed_cores: Option<Vec<usize>>,
    pub num_vcpus: usize,
    pub memory_mb: usize,
    pub elf_path: Option<String>,
    pub packet_same_core_resume_enabled: bool,
    pub packet_same_core_resume_attempts: u64,
    pub packet_same_core_resume_taken: u64,
    pub packet_same_core_resume_missed: u64,
    pub forced_preemption: Vec<ForcedPreemptionStats>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub fault: Option<VmFaultInfo>,
    /// How it ended, if the status is `Stopped`.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub ending: Option<VmEnding>,
}

#[derive(Debug, Default, Clone, Copy)]
struct PacketYieldResumeProgressCache {
    initialized: bool,
    lane_rx_seq: u64,
    lane_tx_space_seq: u64,
    lane_timer_seq: u64,
    global_rx_seq: u64,
    global_tx_space_seq: u64,
    global_timer_seq: u64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PacketSameCoreResumeEvent {
    pub vm_id: VmId,
    pub vcpu_id: usize,
    pub core_id: usize,
}

#[derive(Clone)]
struct ColdAdmissionGate {
    admitted: Arc<AtomicBool>,
    wake_flag: Arc<AtomicBool>,
    wake_condvar: Arc<(Mutex<()>, Condvar)>,
}

impl ColdAdmissionGate {
    fn new(admitted: bool) -> Self {
        Self {
            admitted: Arc::new(AtomicBool::new(admitted)),
            wake_flag: Arc::new(AtomicBool::new(admitted)),
            wake_condvar: Arc::new((Mutex::new(()), Condvar::new())),
        }
    }

    fn is_pending(&self) -> bool {
        !self.admitted.load(Ordering::Acquire)
    }

    fn wait_until_admitted(&self, shutdown: &AtomicBool) -> bool {
        if self.admitted.load(Ordering::Acquire) {
            return true;
        }

        let (lock, cvar) = &*self.wake_condvar;
        let mut guard = lock.lock().unwrap();
        while !self.wake_flag.load(Ordering::Acquire) && !shutdown.load(Ordering::Acquire) {
            guard = cvar.wait(guard).unwrap();
        }
        self.admitted.load(Ordering::Acquire) && !shutdown.load(Ordering::Acquire)
    }

    fn admit(&self) {
        self.admitted.store(true, Ordering::Release);
        self.wake_flag.store(true, Ordering::Release);
        let (lock, cvar) = &*self.wake_condvar;
        let _guard = lock.lock().unwrap();
        cvar.notify_one();
    }

    fn abort(&self) {
        self.wake_flag.store(true, Ordering::Release);
        let (lock, cvar) = &*self.wake_condvar;
        let _guard = lock.lock().unwrap();
        cvar.notify_one();
    }
}

struct KfluxWaiterReadyGuard<'a> {
    ready: &'a AtomicBool,
}

impl<'a> KfluxWaiterReadyGuard<'a> {
    fn new(ready: &'a AtomicBool) -> Self {
        ready.store(true, Ordering::Release);
        Self { ready }
    }
}

impl Drop for KfluxWaiterReadyGuard<'_> {
    fn drop(&mut self) {
        self.ready.store(false, Ordering::Release);
    }
}

#[cfg(any(test, feature = "testing"))]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[doc(hidden)]
pub enum ExplicitWakeOutcome {
    Pending,
    KfluxCoreGranted(i32),
    KfluxWakeAlreadyCompleted,
    ShutdownAbort,
    ShutdownObservedBeforePark,
    InterruptedNoGrant,
    KfluxShutdownError,
    AffinityWakeCompleted,
    AffinityWakeCancelled,
}

#[cfg(any(test, feature = "testing"))]
pub(crate) type ExplicitWakeTrace = Arc<std::sync::Mutex<Vec<Vec<ExplicitWakeOutcome>>>>;
#[cfg(not(any(test, feature = "testing")))]
pub(crate) type ExplicitWakeTrace = ();

#[cfg(any(test, feature = "testing"))]
pub(crate) fn new_explicit_wake_trace(num_vcpus: usize) -> ExplicitWakeTrace {
    Arc::new(std::sync::Mutex::new(vec![Vec::new(); num_vcpus]))
}

#[cfg(not(any(test, feature = "testing")))]
pub(crate) fn new_explicit_wake_trace(_num_vcpus: usize) -> ExplicitWakeTrace {}

#[cfg(any(test, feature = "testing"))]
fn record_explicit_wake_outcome(
    trace: &ExplicitWakeTrace,
    vcpu_id: usize,
    outcome: ExplicitWakeOutcome,
) {
    let mut trace = trace.lock().expect("explicit wake trace mutex poisoned");
    if let Some(slot) = trace.get_mut(vcpu_id) {
        slot.push(outcome);
    }
}

/// Holds vCPU threads at one place in their loop until a test lets them go on.
#[cfg(any(test, feature = "testing"))]
struct TestGate {
    state: std::sync::Mutex<TestGateState>,
    changed: std::sync::Condvar,
}

#[cfg(any(test, feature = "testing"))]
struct TestGateState {
    enabled: bool,
    entered: usize,
    release: bool,
    gave_up: bool,
}

/// Before a vCPU's thread waits in kFlux for a wake.
#[cfg(any(test, feature = "testing"))]
static PRE_PARK_GATE: TestGate = TestGate::new();
/// Before a vCPU's thread looks at what the host asked of it and enters the guest.
#[cfg(any(test, feature = "testing"))]
static PRE_KVM_RUN_GATE: TestGate = TestGate::new();
/// In a wait on the host, like one for the disk.
#[cfg(any(test, feature = "testing"))]
static HOST_WAIT_GATE: TestGate = TestGate::new();

#[cfg(any(test, feature = "testing"))]
impl TestGate {
    const fn new() -> Self {
        Self {
            state: std::sync::Mutex::new(TestGateState {
                enabled: false,
                entered: 0,
                release: true,
                gave_up: false,
            }),
            changed: std::sync::Condvar::new(),
        }
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, TestGateState> {
        self.state.lock().expect("test gate mutex poisoned")
    }

    /// Called by a vCPU's thread. It gives up after a while, so that a test in which something
    /// waits for this thread by mistake fails instead of hanging.
    fn pass(&self) {
        let mut state = self.lock();
        if !state.enabled {
            return;
        }
        state.entered += 1;
        self.changed.notify_all();
        let (mut state, _) = self
            .changed
            .wait_timeout_while(state, Duration::from_secs(20), |state| !state.release)
            .expect("test gate mutex poisoned");
        state.gave_up |= !state.release;
    }

    fn configure(&self, enabled: bool) {
        let last = std::mem::replace(
            &mut *self.lock(),
            TestGateState {
                enabled,
                entered: 0,
                release: !enabled,
                gave_up: false,
            },
        );
        self.changed.notify_all();
        assert!(
            !last.gave_up || std::thread::panicking(),
            "a thread waited too long for the test to open the gate"
        );
    }

    fn wait_for_entry(&self, timeout: Duration) -> bool {
        let (state, _) = self
            .changed
            .wait_timeout_while(self.lock(), timeout, |state| state.entered == 0)
            .expect("test gate mutex poisoned");
        state.entered != 0
    }

    fn release(&self) {
        self.lock().release = true;
        self.changed.notify_all();
    }
}

#[cfg(any(test, feature = "testing"))]
fn shutdown_snapshot_interval_override() -> &'static AtomicU32 {
    static SHUTDOWN_SNAPSHOT_INTERVAL_OVERRIDE: std::sync::OnceLock<AtomicU32> =
        std::sync::OnceLock::new();
    SHUTDOWN_SNAPSHOT_INTERVAL_OVERRIDE.get_or_init(|| AtomicU32::new(0))
}

fn shutdown_snapshot_interval_loops() -> u32 {
    #[cfg(any(test, feature = "testing"))]
    {
        let override_loops = shutdown_snapshot_interval_override().load(Ordering::Relaxed);
        if override_loops != 0 {
            return override_loops;
        }
    }

    1000
}

/// Work that the host does for a guest, on a core that it can take away meanwhile.
struct PreemptibleCall<'a> {
    vcpu_id: usize,
    control: &'a ControlPlane,
    shutdown: &'a AtomicBool,
    forced_preemption: &'a ForcedPreemption,
    wait_for_wake: &'a mut dyn FnMut(u64) -> bool,
}

impl PreemptibleCall<'_> {
    fn pause(&mut self) -> io::Result<()> {
        match stop_until_woken(
            self.vcpu_id,
            self.control,
            self.forced_preemption,
            self.wait_for_wake,
        ) {
            Some(false) => Err(shuts_down()),
            Some(true) | None => self.go_on(),
        }
    }

    fn go_on(&self) -> io::Result<()> {
        if self.shutdown.load(Ordering::Acquire) {
            return Err(shuts_down());
        }
        Ok(())
    }
}

impl HostCall for PreemptibleCall<'_> {
    fn wait(&mut self, system_call: &mut dyn FnMut()) -> io::Result<()> {
        let has_core = self.control.host_wait(self.vcpu_id, || {
            #[cfg(any(test, feature = "testing"))]
            HOST_WAIT_GATE.pass();
            system_call();
        });
        if has_core { self.go_on() } else { self.pause() }
    }

    fn step(&mut self) -> io::Result<()> {
        // The guest cannot park before the call is done. So this does not wait until the
        // host asks for a stop.
        let must_leave = self.forced_preemption.take_stop(self.vcpu_id)
            || self.forced_preemption.is_pending(self.vcpu_id)
                && matches!(self.control.vcpu_state(self.vcpu_id), VcpuState::Parking(_));
        if must_leave {
            self.pause()
        } else {
            self.go_on()
        }
    }
}

fn shuts_down() -> io::Error {
    io::Error::other("the VM shuts down")
}

/// Stop a vCPU and wait until it has a core again. Its own thread calls this, outside the
/// guest.
///
/// Returns whether it has a core: it does not if the VM shuts down. Returns `None` without
/// waiting if the vCPU has left its core by itself.
fn stop_until_woken(
    vcpu_id: usize,
    control: &ControlPlane,
    forced_preemption: &ForcedPreemption,
    wait_for_wake: &mut dyn FnMut(u64) -> bool,
) -> Option<bool> {
    // No wake is possible before the stop.
    let observed_seq = control.wake_completion_seq(vcpu_id);
    if !control.stop_vcpu(vcpu_id) {
        return None;
    }
    forced_preemption.clear(vcpu_id);
    Some(wait_for_wake(observed_seq))
}

/// A VM managed by the Fluxion dataplane.
///
/// # Safety invariant (field ordering)
///
/// `control` holds a `ControlPlane` whose internal `control_region` pointer
/// points into `vm.memory`. Rust drops fields in declaration order, so `vm`
/// (and its `MemoryRegion`) must be declared **before** `control` to ensure
/// it outlives it. **Do not reorder these fields.**
pub struct ManagedVm {
    pub id: VmId,
    /// Persistent identity.
    pub uuid: Uuid,
    /// Unique operator-facing alias within this daemon.
    pub name: String,
    /// Non-unique operator metadata for grouping and filtering.
    pub labels: BTreeMap<String, String>,
    pub vm: Vm,
    /// Lock-free control plane. All methods take `&self` — no Mutex needed.
    pub control: Arc<ControlPlane>,
    pub config: VmConfig,
    /// Change it with [`Self::set_status`], which also tells monitoring.
    pub status: VmStatus,
    published_status: Arc<PublishedStatus>,
    pub elf_path: Option<String>,
    /// TIDs of vCPU host threads (populated after boot).
    pub vcpu_tids: Vec<i32>,
    /// Static host-side priority class for orchestrator decisions.
    pub priority: VmPriorityClass,
    /// Host-side startup and elasticity policy.
    pub scheduling: VmSchedulingConfig,
    /// Raw host-side startup markers and benchmark provenance.
    startup_timestamps: StartupHostTimestamps,
    pub fault: Option<VmFaultInfo>,
    /// The vCPU thread that stops the VM sets it before the shutdown flag. The first counts.
    ending: Arc<OnceLock<VmEnding>>,
    /// Shared shutdown flag for vCPU threads.
    shutdown: Arc<AtomicBool>,
    /// Pending forced-preempt requests, consumed by the owner vCPU threads.
    forced_preemption: Arc<ForcedPreemption>,
    /// Handles to vCPU threads (populated after boot).
    vcpu_handles: Vec<JoinHandle<()>>,
    /// Serial output collected from the VM.
    pub serial_output: Arc<std::sync::Mutex<Vec<u8>>>,
    /// kFlux handle for vCPU parking (None if kernel module not loaded).
    kflux: Option<Arc<KfluxHandle>>,
    /// Per-vCPU host-side readiness bit for the kFlux waiter path.
    ///
    /// Fluxion may publish an ACTIVATE only after the target host thread has
    /// actually entered the blocking kFlux wait boundary. Reading this bit
    /// avoids an `is_parked_tid` ioctl on the hot path.
    kflux_waiter_ready: Vec<Arc<AtomicBool>>,
    /// Optional benchmark-only host timestamps for cold vCPU admission setup.
    startup_admission_profile_enabled: bool,
    cold_start_after_barrier_tsc: Vec<Arc<AtomicU64>>,
    cold_start_waiter_ready_tsc: Vec<Arc<AtomicU64>>,
    cold_start_kflux_start_enter_tsc: Vec<Arc<AtomicU64>>,
    /// Test-only trace of how each explicit wake boundary completed.
    explicit_wake_trace: ExplicitWakeTrace,
    /// Packet same-core resume attempts made at the explicit-yield boundary.
    packet_same_core_resume_attempts: Arc<AtomicU64>,
    /// Packet same-core resumes that transitioned Yielded → Active without a
    /// backend park/grant cycle.
    packet_same_core_resume_taken: Arc<AtomicU64>,
    /// Packet same-core resume attempts that found work but could not safely
    /// complete the state transition.
    packet_same_core_resume_missed: Arc<AtomicU64>,
    /// A/B switch for the Packet same-core yield-return fast path.
    packet_same_core_resume_enabled: bool,
    /// Dataplane reconciliation channel for successful same-core resumes.
    packet_same_core_resume_tx: Option<mpsc::Sender<PacketSameCoreResumeEvent>>,
    /// Whether this VM was created from a warm pool shell.
    warm_origin: bool,
    /// Golden vCPU register state from the warm shell (used when returning to pool).
    warm_reset_state: Option<VcpuResetState>,
    /// Persistent vCPU threads from warm pool (empty for cold-created VMs).
    persistent_threads: Vec<PersistentVcpuThread>,
    /// Number of shutdown nudges to suppress for deterministic race tests.
    #[cfg(any(test, feature = "testing"))]
    shutdown_nudge_suppressions: AtomicU32,
    /// Per-vCPU admission gates for cold affinity boots. These keep cold vCPU
    /// threads parked until the scheduler assigns their first physical core.
    cold_admission_gates: Vec<ColdAdmissionGate>,
    shutdown_started_at: Option<Instant>,
    last_shutdown_nudge: Option<Instant>,
    shutdown_nudges: u32,
    /// Host wall-clock instant at which this VM most recently transitioned to
    /// `VmStatus::Running`. Used by the orchestrator's needer-warmup grace
    /// filter to suppress boot-transient harvests.
    /// `None` when the VM is not currently Running (Created / Stopped / Faulted,
    /// or a warm-pool shell that has been released). The orchestrator treats
    /// `None` as "still warming up" (safe default).
    pub(crate) running_since: Option<Instant>,
    /// Physical cores reserved for this VM's `guaranteed_cores` floor.
    ///
    /// Populated at attach time by the dataplane via
    /// `Orchestrator::acquire_reserved_cores`, which picks
    /// `guaranteed_cores` bits from the orchestrator-global
    /// `ias_reserved_cores` bitmap. A newly
    /// constructed `ManagedVm` has an empty bitmap; the dataplane overwrites
    /// it just before the VM is pushed onto `Dataplane::vms`. Sized to
    /// [`RESERVED_CORES_CAPACITY`] so per-tick bitwise intersections against
    /// `free_core_pool` are a constant-time AND over a single cache line.
    pub(crate) reserved_cores: FixedBitSet,
    /// Optional per-VM placement constraint over physical core IDs.
    ///
    /// With `None`, Fluxion may place this VM on any core in the daemon-wide VM
    /// core pool. `Some(bits)` caps all future
    /// active placement to the set bits.
    pub(crate) allowed_cores: Option<FixedBitSet>,
    /// How long a thread may run while other threads of this VM wait for the vCPU. With
    /// `None`, the host never interrupts it for them.
    pub time_slice: Option<Duration>,
    /// For each vCPU, the host TSC before which its thread cannot have used up its slice.
    ///
    /// Until then, the host does not read the vCPU's `RuntimeYieldLane`. The guest writes
    /// that cache line on every context switch, and each read by the host slows it down.
    pub time_slice_checks: Vec<u64>,
}

impl ManagedVm {
    fn new_kflux_waiter_ready_flags(num_vcpus: usize) -> Vec<Arc<AtomicBool>> {
        (0..num_vcpus)
            .map(|_| Arc::new(AtomicBool::new(false)))
            .collect()
    }

    fn startup_admission_profile_enabled_from_env() -> bool {
        std::env::var(STARTUP_ADMISSION_PROFILE_ENV)
            .map(|value| {
                let trimmed = value.trim();
                !(trimmed.is_empty() || trimmed == "0" || trimmed.eq_ignore_ascii_case("false"))
            })
            .unwrap_or(false)
    }

    fn cold_kflux_waiter_ready_timeout_from_env() -> Duration {
        std::env::var(COLD_KFLUX_WAITER_TIMEOUT_MS_ENV)
            .ok()
            .and_then(|value| value.trim().parse::<u64>().ok())
            .filter(|millis| *millis > 0)
            .map(Duration::from_millis)
            .unwrap_or(DEFAULT_COLD_KFLUX_WAITER_READY_TIMEOUT)
    }

    fn new_startup_thread_tsc_slots(num_vcpus: usize, enabled: bool) -> Vec<Arc<AtomicU64>> {
        if enabled {
            (0..num_vcpus)
                .map(|_| Arc::new(AtomicU64::new(0)))
                .collect()
        } else {
            Vec::new()
        }
    }

    fn reset_startup_thread_profile(&self) {
        if !self.startup_admission_profile_enabled {
            return;
        }
        for slot in &self.cold_start_after_barrier_tsc {
            slot.store(0, Ordering::Release);
        }
        for slot in &self.cold_start_waiter_ready_tsc {
            slot.store(0, Ordering::Release);
        }
        for slot in &self.cold_start_kflux_start_enter_tsc {
            slot.store(0, Ordering::Release);
        }
    }

    fn first_nonzero_tsc(slots: &[Arc<AtomicU64>]) -> u64 {
        slots
            .iter()
            .filter_map(|slot| {
                let value = slot.load(Ordering::Acquire);
                (value != 0).then_some(value)
            })
            .min()
            .unwrap_or(0)
    }

    fn refresh_startup_thread_profile(&mut self) {
        if !self.startup_admission_profile_enabled {
            return;
        }
        let trace = &mut self.startup_timestamps.scheduler_admission_trace;
        if trace.vcpu_after_barrier_tsc == 0 {
            trace.vcpu_after_barrier_tsc =
                Self::first_nonzero_tsc(&self.cold_start_after_barrier_tsc);
        }
        if trace.vcpu_waiter_ready_tsc == 0 {
            trace.vcpu_waiter_ready_tsc =
                Self::first_nonzero_tsc(&self.cold_start_waiter_ready_tsc);
        }
        if trace.vcpu_kflux_start_enter_tsc == 0 {
            trace.vcpu_kflux_start_enter_tsc =
                Self::first_nonzero_tsc(&self.cold_start_kflux_start_enter_tsc);
        }
    }

    fn record_startup_thread_tsc(slot: &Option<Arc<AtomicU64>>) {
        if let Some(slot) = slot {
            slot.store(host_tsc_now_fence(), Ordering::Release);
        }
    }

    fn packet_same_core_resume_enabled_from_env() -> bool {
        // Yield-boundary fast path. Fluxion installs a reconciliation channel
        // so every successful private transition is reflected in dataplane core
        // ownership before policy uses the pool.
        std::env::var("FLUXION_PACKET_SAME_CORE_RESUME")
            .map(|value| value != "0" && !value.eq_ignore_ascii_case("false"))
            .unwrap_or(true)
    }

    #[cfg(feature = "kvm-shutdown-pte-diag")]
    fn kvm_shutdown_pte_diag_enabled() -> bool {
        std::env::var("FLUXION_KVM_SHUTDOWN_PTE_DIAG")
            .map(|value| value != "0" && !value.eq_ignore_ascii_case("false"))
            .unwrap_or(false)
    }

    fn explicit_wake_already_completed(
        control: &ControlPlane,
        vcpu_id: usize,
        observed_seq: u64,
    ) -> bool {
        control.wake_completion_seq(vcpu_id) != observed_seq
            || matches!(control.vcpu_state(vcpu_id), VcpuState::Active(_))
    }

    fn handle_halt_shared_yield(control: &ControlPlane, vcpu_id: usize) -> Option<u64> {
        if control.check_status(vcpu_id) != ControlStatus::Yield {
            return None;
        }

        let observed_seq = control.wake_completion_seq(vcpu_id);
        match control.handle_guest_status(vcpu_id, ControlStatus::Yield) {
            Ok(GuestStatusAction::WaitForWake) => Some(observed_seq),
            Ok(GuestStatusAction::Continue) => None,
            Err(error) => {
                debug!(vcpu_id, ?error, "shared-memory yield status ignored on HLT");
                None
            }
        }
    }

    fn current_cpu() -> Option<usize> {
        let cpu = unsafe { libc::sched_getcpu() };
        (cpu >= 0).then_some(cpu as usize)
    }

    fn packet_progress_changed_for_resume(
        control: &ControlPlane,
        vcpu_id: usize,
        cache: &mut PacketYieldResumeProgressCache,
    ) -> bool {
        let lane_snapshot = control.try_read_runtime_progress_lane_snapshot(vcpu_id);
        let mut changed = false;

        if let Some(snapshot) = lane_snapshot {
            changed |= snapshot.packet_rx_seq != cache.lane_rx_seq;
            changed |= snapshot.packet_tx_space_seq != cache.lane_tx_space_seq;
            changed |= snapshot.packet_timer_seq != cache.lane_timer_seq;
            cache.lane_rx_seq = snapshot.packet_rx_seq;
            cache.lane_tx_space_seq = snapshot.packet_tx_space_seq;
            cache.lane_timer_seq = snapshot.packet_timer_seq;
        } else if let Some(snapshot) = control.try_read_runtime_progress_snapshot() {
            changed |= snapshot.packet_rx_seq != cache.global_rx_seq;
            changed |= snapshot.packet_tx_space_seq != cache.global_tx_space_seq;
            changed |= snapshot.packet_timer_seq != cache.global_timer_seq;
            cache.global_rx_seq = snapshot.packet_rx_seq;
            cache.global_tx_space_seq = snapshot.packet_tx_space_seq;
            cache.global_timer_seq = snapshot.packet_timer_seq;
        }

        if !cache.initialized {
            cache.initialized = true;
            return false;
        }
        changed
    }

    fn packet_executor_lane_mask(control: &ControlPlane, lane_count: usize) -> u64 {
        let mut mask = 0u64;
        for lane in 0..control.num_vcpus().min(lane_count).min(64) {
            if matches!(
                control.vcpu_state(lane),
                VcpuState::Active(_) | VcpuState::Activating(_) | VcpuState::Parking(_)
            ) {
                mask |= 1u64 << lane;
            }
        }
        mask
    }

    fn packet_lane_has_host_queue_pressure(
        vcpu_id: usize,
        control: &ControlPlane,
        net: &NetBackendHandle,
    ) -> bool {
        if vcpu_id >= 64 {
            return false;
        }
        let Ok(mut backend) = net.lock() else {
            return false;
        };
        let Some(pressure) = backend.packet_queue_pressure_snapshot(host_tsc_now_fence()) else {
            return false;
        };
        let executor_lane_mask = Self::packet_executor_lane_mask(control, pressure.lane_count);
        let mut logical_mask = pressure.rx_busy_lane_mask;
        while logical_mask != 0 {
            let logical_lane = logical_mask.trailing_zeros() as usize;
            logical_mask &= logical_mask - 1;
            if packet_progress_owner_for_logical_lane(
                pressure.lane_count,
                executor_lane_mask,
                logical_lane,
            ) == vcpu_id
            {
                return true;
            }
        }
        false
    }

    #[allow(clippy::too_many_arguments)]
    fn try_same_core_packet_resume(
        vcpu_id: usize,
        control: &ControlPlane,
        net: &NetBackendHandle,
        packet_resume_cache: &mut PacketYieldResumeProgressCache,
        attempts: &AtomicU64,
        taken: &AtomicU64,
        missed: &AtomicU64,
        enabled: bool,
        vm_id: VmId,
        resume_tx: Option<&mpsc::Sender<PacketSameCoreResumeEvent>>,
    ) -> bool {
        if !enabled {
            return false;
        }
        if control.vcpu_state(vcpu_id) != VcpuState::Yielded {
            return false;
        }

        let progress_changed =
            Self::packet_progress_changed_for_resume(control, vcpu_id, packet_resume_cache);
        let queue_pressure = Self::packet_lane_has_host_queue_pressure(vcpu_id, control, net);
        if !progress_changed && !queue_pressure {
            return false;
        }

        attempts.fetch_add(1, Ordering::AcqRel);
        let Some(core_id) = Self::current_cpu() else {
            missed.fetch_add(1, Ordering::AcqRel);
            return false;
        };

        if control.resume_yielded_on_core(vcpu_id, core_id) {
            if let Some(tx) = resume_tx {
                let _ = tx.send(PacketSameCoreResumeEvent {
                    vm_id,
                    vcpu_id,
                    core_id,
                });
            }
            taken.fetch_add(1, Ordering::AcqRel);
            return true;
        }

        missed.fetch_add(1, Ordering::AcqRel);
        false
    }

    pub fn new_named(id: VmId, name: String, config: VmConfig) -> hyperflux_vmm::Result<Self> {
        Self::new_named_with_priority_and_scheduling(
            id,
            name,
            config,
            VmPriorityClass::BestEffort,
            VmSchedulingConfig::default(),
        )
    }

    pub(crate) fn startup_admission_profile_enabled(&self) -> bool {
        self.startup_admission_profile_enabled
    }

    /// Create a new managed VM with explicit name and host-side scheduling policy.
    pub fn new_named_with_priority_and_scheduling(
        id: VmId,
        name: String,
        config: VmConfig,
        priority: VmPriorityClass,
        scheduling: VmSchedulingConfig,
    ) -> hyperflux_vmm::Result<Self> {
        let num_vcpus = config.num_vcpus;
        let vm = Vm::new(config.clone())?;
        let control = Arc::new(ControlPlane::empty());
        let startup_admission_profile_enabled = Self::startup_admission_profile_enabled_from_env();

        Ok(Self {
            id,
            uuid: Uuid::new_v4(),
            name,
            labels: BTreeMap::new(),
            vm,
            control,
            config,
            status: VmStatus::Created,
            published_status: Arc::new(PublishedStatus::new(VmStatus::Created)),
            elf_path: None,
            vcpu_tids: Vec::new(),
            priority,
            scheduling,
            startup_timestamps: StartupHostTimestamps::default(),
            fault: None,
            ending: Arc::default(),
            shutdown: Arc::new(AtomicBool::new(false)),
            forced_preemption: Arc::new(ForcedPreemption::new(num_vcpus)),
            vcpu_handles: Vec::new(),
            serial_output: Arc::new(std::sync::Mutex::new(Vec::new())),
            kflux: None,
            kflux_waiter_ready: Self::new_kflux_waiter_ready_flags(num_vcpus),
            startup_admission_profile_enabled,
            cold_start_after_barrier_tsc: Self::new_startup_thread_tsc_slots(
                num_vcpus,
                startup_admission_profile_enabled,
            ),
            cold_start_waiter_ready_tsc: Self::new_startup_thread_tsc_slots(
                num_vcpus,
                startup_admission_profile_enabled,
            ),
            cold_start_kflux_start_enter_tsc: Self::new_startup_thread_tsc_slots(
                num_vcpus,
                startup_admission_profile_enabled,
            ),
            explicit_wake_trace: new_explicit_wake_trace(num_vcpus),
            packet_same_core_resume_attempts: Arc::new(AtomicU64::new(0)),
            packet_same_core_resume_taken: Arc::new(AtomicU64::new(0)),
            packet_same_core_resume_missed: Arc::new(AtomicU64::new(0)),
            packet_same_core_resume_enabled: Self::packet_same_core_resume_enabled_from_env(),
            packet_same_core_resume_tx: None,
            warm_origin: false,
            warm_reset_state: None,
            persistent_threads: Vec::new(),
            #[cfg(any(test, feature = "testing"))]
            shutdown_nudge_suppressions: AtomicU32::new(0),
            cold_admission_gates: Vec::new(),
            shutdown_started_at: None,
            last_shutdown_nudge: None,
            shutdown_nudges: 0,
            running_since: None,
            // Empty bitmap by default; the dataplane overwrites this at
            // attach time via `Orchestrator::acquire_reserved_cores`. Pre-sized to `RESERVED_CORES_CAPACITY` so the attach
            // path can `insert` without a grow.
            reserved_cores: FixedBitSet::with_capacity(RESERVED_CORES_CAPACITY),
            allowed_cores: None,
            time_slice: Some(priority.default_time_slice()),
            time_slice_checks: vec![0; hyperflux_common::MAX_SUPPORTED_VCPUS],
        })
    }

    /// Create a ManagedVm from a pre-warmed pool shell.
    ///
    /// The VM memory is reset for the new config and vCPU registers are
    /// restored to the golden long-mode baseline. Threads are not yet
    /// started — `boot()` must be called next.
    pub fn from_warm_shell_named(
        id: VmId,
        name: String,
        mut shell: WarmVmShell,
        config: VmConfig,
        priority: VmPriorityClass,
        scheduling: VmSchedulingConfig,
    ) -> hyperflux_vmm::Result<Self> {
        let num_vcpus = config.num_vcpus;

        shell.vm.reset_warm(config.clone())?;

        // Re-apply golden register state to each active vCPU slot.
        // When persistent threads own the VCpus (handle is Some), the vcpus
        // are inside thread closures and can't be accessed here — boot_warm
        // passes reset_state through SharedVcpuState so threads reset their
        // own registers after wake. Only reset here for the cold fallback path.
        let has_persistent_threads = shell.persistent_threads.iter().any(|t| t.handle.is_some());
        if !has_persistent_threads {
            for i in 0..num_vcpus {
                let stack_offset = (i as u64) * hyperflux_common::VCPU_BOOT_STACK_SIZE;
                let vcpu_stack_top = hyperflux_common::STACK_TOP - stack_offset;
                if let Some(vcpu) = shell.vm.vcpu(i) {
                    shell.reset_state.apply(
                        vcpu,
                        hyperflux_common::GUEST_CODE_START,
                        vcpu_stack_top,
                    )?;
                }
            }
        }

        let control = Arc::new(ControlPlane::empty());
        let reset_state = shell.reset_state.clone();
        let persistent_threads = shell.persistent_threads;
        let startup_admission_profile_enabled = Self::startup_admission_profile_enabled_from_env();
        let kflux_waiter_ready = (0..num_vcpus)
            .map(|vcpu_id| {
                persistent_threads
                    .get(vcpu_id)
                    .map(|thread| thread.kflux_waiter_ready.clone())
                    .unwrap_or_else(|| Arc::new(AtomicBool::new(false)))
            })
            .collect();

        Ok(Self {
            id,
            uuid: Uuid::new_v4(),
            name,
            labels: BTreeMap::new(),
            vm: shell.vm,
            control,
            config,
            status: VmStatus::Created,
            published_status: Arc::new(PublishedStatus::new(VmStatus::Created)),
            elf_path: None,
            vcpu_tids: Vec::new(),
            priority,
            scheduling,
            startup_timestamps: StartupHostTimestamps::default(),
            fault: None,
            ending: Arc::default(),
            shutdown: Arc::new(AtomicBool::new(false)),
            forced_preemption: Arc::new(ForcedPreemption::new(num_vcpus)),
            vcpu_handles: Vec::new(),
            serial_output: Arc::new(std::sync::Mutex::new(Vec::new())),
            kflux: None,
            kflux_waiter_ready,
            startup_admission_profile_enabled,
            cold_start_after_barrier_tsc: Self::new_startup_thread_tsc_slots(
                num_vcpus,
                startup_admission_profile_enabled,
            ),
            cold_start_waiter_ready_tsc: Self::new_startup_thread_tsc_slots(
                num_vcpus,
                startup_admission_profile_enabled,
            ),
            cold_start_kflux_start_enter_tsc: Self::new_startup_thread_tsc_slots(
                num_vcpus,
                startup_admission_profile_enabled,
            ),
            explicit_wake_trace: new_explicit_wake_trace(num_vcpus),
            packet_same_core_resume_attempts: Arc::new(AtomicU64::new(0)),
            packet_same_core_resume_taken: Arc::new(AtomicU64::new(0)),
            packet_same_core_resume_missed: Arc::new(AtomicU64::new(0)),
            packet_same_core_resume_enabled: Self::packet_same_core_resume_enabled_from_env(),
            packet_same_core_resume_tx: None,
            warm_origin: true,
            warm_reset_state: Some(reset_state),
            persistent_threads,
            #[cfg(any(test, feature = "testing"))]
            shutdown_nudge_suppressions: AtomicU32::new(0),
            cold_admission_gates: Vec::new(),
            shutdown_started_at: None,
            last_shutdown_nudge: None,
            shutdown_nudges: 0,
            running_since: None,
            // Attach-time reservation is orchestrator-driven;
            // warm reattaches start with an empty set just like cold ones.
            reserved_cores: FixedBitSet::with_capacity(RESERVED_CORES_CAPACITY),
            allowed_cores: None,
            time_slice: Some(priority.default_time_slice()),
            time_slice_checks: vec![0; hyperflux_common::MAX_SUPPORTED_VCPUS],
        })
    }

    pub fn set_packet_same_core_resume_tx(
        &mut self,
        tx: Option<mpsc::Sender<PacketSameCoreResumeEvent>>,
    ) {
        self.packet_same_core_resume_tx = tx;
    }

    pub(crate) fn record_startup_create_timestamps(
        &mut self,
        create_started_tsc: u64,
        create_after_reserve_tsc: u64,
        create_finished_tsc: u64,
        startup_mode: StartupMode,
        warm_pool_hit_tier: WarmPoolHitTier,
        warm_watermark_bytes: u64,
    ) {
        self.startup_timestamps = StartupHostTimestamps {
            create_started_tsc,
            create_after_reserve_tsc,
            create_finished_tsc,
            create_trace: self.vm.startup_create_trace(),
            boot_started_tsc: 0,
            boot_after_fs_read_tsc: 0,
            boot_after_elf_load_tsc: 0,
            elf_load_trace: Default::default(),
            boot_after_setup_vcpus_tsc: 0,
            boot_after_control_setup_tsc: 0,
            boot_after_thread_spawn_tsc: 0,
            boot_after_tid_collect_tsc: 0,
            cold_birth_affinity_eligible: false,
            cold_birth_affinity_used: false,
            cold_birth_affinity_core_count: 0,
            vcpu_thread_stack_size_bytes: 0,
            boot_after_thread_release_tsc: 0,
            boot_after_spawn_return_tsc: 0,
            guest_admit_tsc: 0,
            scheduler_admission_trace: StartupSchedulerAdmissionTrace::default(),
            startup_mode,
            warm_pool_hit_tier,
            warm_watermark_bytes,
            requested_memory_bytes: self.config.memory_size,
        };
    }

    pub(crate) fn startup_timestamps(&self) -> &StartupHostTimestamps {
        &self.startup_timestamps
    }

    pub(crate) fn startup_admission_trace_mut(&mut self) -> &mut StartupSchedulerAdmissionTrace {
        &mut self.startup_timestamps.scheduler_admission_trace
    }

    pub(crate) fn refresh_startup_admission_thread_profile(&mut self) {
        self.refresh_startup_thread_profile();
    }

    #[cfg(any(test, feature = "testing"))]
    #[doc(hidden)]
    pub fn test_startup_timestamps(&self) -> StartupHostTimestamps {
        self.startup_timestamps
    }

    #[cfg(any(test, feature = "testing"))]
    #[doc(hidden)]
    pub fn test_set_startup_timestamps(&mut self, startup_timestamps: StartupHostTimestamps) {
        self.startup_timestamps = startup_timestamps;
    }

    #[cfg(any(test, feature = "testing"))]
    #[doc(hidden)]
    pub fn test_set_startup_boot_timestamps(
        &mut self,
        boot_started_tsc: u64,
        boot_after_elf_load_tsc: u64,
        guest_admit_tsc: u64,
    ) {
        self.startup_timestamps.boot_started_tsc = boot_started_tsc;
        self.startup_timestamps.boot_after_elf_load_tsc = boot_after_elf_load_tsc;
        self.startup_timestamps.guest_admit_tsc = guest_admit_tsc;
    }

    /// Extract this VM's resources back into a warm pool shell.
    ///
    /// Returns `(WarmVmShell, served_size)` or `None` if the VM was not from
    /// a warm pool. Must only be called after `wait_shutdown()`.
    pub fn take_warm_shell(&mut self) -> Option<(WarmVmShell, u64)> {
        if !self.warm_origin {
            return None;
        }
        let reset_state = self.warm_reset_state.take()?;
        self.warm_origin = false;

        let served_size = self.config.memory_size;
        let max_vcpus = self.persistent_threads.len().max(self.config.num_vcpus);

        // Clear shared state so persistent threads don't hold stale Arcs
        // from the prior VM lifecycle (control, serial_output, etc.).
        for thread in &self.persistent_threads {
            *thread.shared_state.lock().unwrap() = None;
        }

        let persistent_threads = std::mem::take(&mut self.persistent_threads);

        // Replace vm with a minimal dummy so the real Vm can be returned to
        // the pool. The recycler drops the ManagedVm (holding the dummy) right
        // after this call, so the dummy lifetime is very short.
        let dummy_config = VmConfig {
            num_vcpus: 1,
            memory_size: 0x800000,
            host_tsc: self.config.host_tsc,
            ..VmConfig::default()
        };
        let dummy_vm = Vm::new(dummy_config).ok()?;
        let vm = std::mem::replace(&mut self.vm, dummy_vm);

        Some((
            WarmVmShell {
                vm,
                reset_state,
                warm_watermark: 0, // release() updates this
                persistent_threads,
                max_vcpus,
            },
            served_size,
        ))
    }

    /// Load an ELF binary and arm the VM without any active cores. vCPU
    /// threads do not enter guest execution until the dataplane scheduler
    /// grants the first core through the normal wake path.
    pub fn boot(
        &mut self,
        elf_path: &Path,
        kflux: Option<Arc<KfluxHandle>>,
    ) -> hyperflux_vmm::Result<()> {
        self.boot_internal(elf_path, kflux, &[], None)
    }

    /// Load an ELF binary and arm the VM with a startup CPU affinity mask for
    /// cold vCPU waiter threads.
    ///
    /// The mask is applied after vCPU TIDs are known but before the cold
    /// barrier is released. This is the fallback path for callers that do not
    /// provide a dedicated birth-affinity helper.
    pub fn boot_with_startup_affinity(
        &mut self,
        elf_path: &Path,
        kflux: Option<Arc<KfluxHandle>>,
        startup_affinity_cores: &[usize],
    ) -> hyperflux_vmm::Result<()> {
        self.boot_internal(elf_path, kflux, startup_affinity_cores, None)
    }

    /// Load an ELF binary and arm the VM using a dedicated parent thread for
    /// cold vCPU birth affinity.
    ///
    /// The helper, not the Fluxion control/dataplane thread, temporarily moves
    /// onto the VM core pool before creating child vCPU threads. If the helper
    /// cannot set its affinity before any child is spawned, boot falls back to
    /// the post-TID affinity path.
    pub(crate) fn boot_with_startup_affinity_and_spawner(
        &mut self,
        elf_path: &Path,
        kflux: Option<Arc<KfluxHandle>>,
        startup_affinity_cores: &[usize],
        vcpu_spawner: &VcpuThreadSpawner,
    ) -> hyperflux_vmm::Result<()> {
        self.boot_internal(elf_path, kflux, startup_affinity_cores, Some(vcpu_spawner))
    }

    pub fn set_boot_config(
        &mut self,
        args: Vec<String>,
        env: Vec<(String, String)>,
    ) -> hyperflux_vmm::Result<()> {
        self.config.args = args.clone();
        self.config.env = env.clone();
        self.vm.set_boot_config(args, env, Vec::new())
    }

    fn boot_internal(
        &mut self,
        elf_path: &Path,
        kflux: Option<Arc<KfluxHandle>>,
        startup_affinity_cores: &[usize],
        vcpu_spawner: Option<&VcpuThreadSpawner>,
    ) -> hyperflux_vmm::Result<()> {
        self.startup_timestamps.clear_boot_timestamps();
        self.startup_timestamps.boot_started_tsc = host_tsc_now_fence();

        // Read the ELF file
        let elf_bytes = fs::read(elf_path).map_err(|e| {
            hyperflux_vmm::Error::InvalidConfig(format!(
                "Failed to read ELF at {}: {e}",
                elf_path.display()
            ))
        })?;
        self.startup_timestamps.boot_after_fs_read_tsc = host_tsc_now_fence();

        // Load ELF into VM memory
        let loaded = self.vm.load_elf(&elf_bytes)?;
        self.elf_path = Some(elf_path.to_string_lossy().into_owned());
        self.startup_timestamps.elf_load_trace = self.vm.last_elf_load_trace();
        self.startup_timestamps.boot_after_elf_load_tsc = host_tsc_now_fence();

        // Setup vCPUs with the entry point
        self.vm.setup_vcpus(loaded.entry_point)?;
        self.startup_timestamps.boot_after_setup_vcpus_tsc = host_tsc_now_fence();

        // After this point the next wake may run untrusted guest application
        // code. BootInfo has already captured any one-time clean-stack-pool
        // assertion, so future metadata rewrites must not reuse it without a
        // full reset.
        self.vm.mark_guest_memory_dirty();

        // Extract control plane for shared access.
        //
        // SAFETY: The ControlPlane's `control_region` pointer points into
        // `self.vm.memory`. This is safe because `self.vm` (and its
        // MemoryRegion) lives for the lifetime of this ManagedVm, and
        // field drop order ensures `vm` outlives `control` (see struct doc).
        let vm_control = std::mem::replace(&mut self.vm.control, ControlPlane::empty());
        self.control = Arc::new(vm_control);
        self.kflux = kflux;
        self.startup_timestamps.boot_after_control_setup_tsc = host_tsc_now_fence();

        // Spawn vCPU threads. The cold kFlux path does not publish BootPending
        // until the initial scheduler-admission vCPU has reached the kFlux
        // waiter boundary instead of relying on pending-waiter rescue.
        // The fallback path uses host-side admission gates so zero-core boot
        // cannot run guest code before the scheduler's first grant.
        let guest_admit_tsc = {
            if !self.persistent_threads.is_empty() {
                self.boot_warm()
            } else {
                self.spawn_vcpu_threads(startup_affinity_cores, vcpu_spawner)
            }
        };
        let guest_admit_tsc = match guest_admit_tsc {
            Ok(guest_admit_tsc) => guest_admit_tsc,
            Err(error) => {
                self.set_status(VmStatus::Faulted);
                return Err(error);
            }
        };
        self.startup_timestamps.boot_after_spawn_return_tsc = host_tsc_now_fence();
        self.startup_timestamps.guest_admit_tsc = guest_admit_tsc;

        if guest_admit_tsc == 0 {
            self.running_since = None;
            self.set_status(VmStatus::BootPending);
            info!(
                vm_id = self.id,
                "VM boot armed; waiting for scheduler admission"
            );
        } else {
            // Record the Running-transition wall-clock instant BEFORE flipping
            // the status so that a reader observing `VmStatus::Running` never
            // sees a stale/None `running_since`.
            self.running_since = Some(Instant::now());
            self.set_status(VmStatus::Running);
            info!(vm_id = self.id, "VM booted successfully");
        }

        Ok(())
    }

    /// Spawn a thread per vCPU, mirroring the existing `Vm::run()` pattern
    /// but without blocking — threads run detached and report via shared state.
    ///
    /// A [Barrier] holds every cold vCPU thread until all TIDs are known.
    /// Threads then arm the backend-specific scheduler admission boundary:
    /// kFlux threads enter `KFLUX_IOC_START`; affinity threads wait on a
    /// host-side admission gate.
    fn spawn_vcpu_threads(
        &mut self,
        startup_affinity_cores: &[usize],
        vcpu_spawner: Option<&VcpuThreadSpawner>,
    ) -> hyperflux_vmm::Result<u64> {
        self.reset_startup_thread_profile();
        let mut vcpus = std::mem::take(&mut self.vm.vcpus);
        let num_vcpus = vcpus.len();

        // Use a barrier so every cold thread has published its TID before
        // the host arms zero-core scheduler admission.
        let barrier = Arc::new(std::sync::Barrier::new(num_vcpus + 1));

        // Shared state across all vCPU threads
        let shutdown = self.shutdown.clone();
        let ending = self.ending.clone();
        let control = self.control.clone();
        let serial_output = self.serial_output.clone();
        let kflux = self.kflux.clone();
        let forced_preemption = self.forced_preemption.clone();
        let kflux_waiter_ready = self.kflux_waiter_ready.clone();
        let explicit_wake_trace = self.explicit_wake_trace.clone();
        let packet_same_core_resume_attempts = self.packet_same_core_resume_attempts.clone();
        let packet_same_core_resume_taken = self.packet_same_core_resume_taken.clone();
        let packet_same_core_resume_missed = self.packet_same_core_resume_missed.clone();
        let packet_same_core_resume_enabled = self.packet_same_core_resume_enabled;
        let packet_same_core_resume_tx = self.packet_same_core_resume_tx.clone();
        let net = self.vm.net_backend();
        let attached_dir = self.vm.attached_dir().clone();
        let vm_id = self.id;
        self.cold_admission_gates = if self.kflux.is_none() {
            (0..num_vcpus)
                .map(|_| ColdAdmissionGate::new(false))
                .collect()
        } else {
            Vec::new()
        };
        let cold_admission_gates = self.cold_admission_gates.clone();

        // Collect TIDs via a channel
        let (tid_tx, tid_rx) = std::sync::mpsc::channel();
        let birth_affinity_eligible =
            cold_birth_affinity_eligible(num_vcpus, startup_affinity_cores);
        let vcpu_thread_stack_size = configured_vcpu_thread_stack_size();
        let mut specs = Vec::with_capacity(num_vcpus);

        for vcpu in vcpus.drain(..) {
            let vcpu_id = vcpu.id();
            let shutdown = shutdown.clone();
            let ending = ending.clone();
            let control = control.clone();
            let serial_output = serial_output.clone();
            let kflux = kflux.clone();
            let forced_preemption = forced_preemption.clone();
            let kflux_waiter_ready = kflux_waiter_ready[vcpu_id].clone();
            let explicit_wake_trace = explicit_wake_trace.clone();
            let packet_same_core_resume_attempts = packet_same_core_resume_attempts.clone();
            let packet_same_core_resume_taken = packet_same_core_resume_taken.clone();
            let packet_same_core_resume_missed = packet_same_core_resume_missed.clone();
            let packet_same_core_resume_tx = packet_same_core_resume_tx.clone();
            let net = net.clone();
            let attached_dir = attached_dir.clone();
            let tid_tx = tid_tx.clone();
            let barrier = barrier.clone();
            let cold_admission_gate = cold_admission_gates.get(vcpu_id).cloned();
            let cold_after_barrier_tsc = self.cold_start_after_barrier_tsc.get(vcpu_id).cloned();
            let cold_waiter_ready_tsc = self.cold_start_waiter_ready_tsc.get(vcpu_id).cloned();
            let cold_kflux_start_enter_tsc =
                self.cold_start_kflux_start_enter_tsc.get(vcpu_id).cloned();

            specs.push(VcpuThreadSpec::new_with_stack_size(
                format!("vcpu-{}-{}", vm_id, vcpu_id),
                vcpu_thread_stack_size,
                move || {
                    let mut vcpu = vcpu;
                    let vcpu_id = vcpu.id();
                    // Record this thread's TID
                    let tid = unsafe { libc::syscall(libc::SYS_gettid) } as i32;
                    let _ = tid_tx.send((vcpu_id, tid));

                    // Wait for the main thread to collect all TIDs before
                    // arming scheduler admission. No guest code runs before
                    // this rendezvous.
                    barrier.wait();
                    Self::record_startup_thread_tsc(&cold_after_barrier_tsc);

                    if shutdown.load(Ordering::Acquire) {
                        return;
                    }

                    if let Some(kflux) = kflux.as_ref() {
                        loop {
                            if matches!(control.vcpu_state(vcpu_id), VcpuState::Active(_)) {
                                break;
                            }
                            Self::record_startup_thread_tsc(&cold_waiter_ready_tsc);
                            let _ready = KfluxWaiterReadyGuard::new(&kflux_waiter_ready);
                            Self::record_startup_thread_tsc(&cold_kflux_start_enter_tsc);
                            match kflux.start() {
                                Ok(hyperflux_vmm::kflux::KfluxParkResult::CoreGranted(core)) => {
                                    let core_id = usize::try_from(core).ok();
                                    if core_id.is_some_and(|core_id| {
                                        control.complete_backend_grant_on_core(vcpu_id, core_id)
                                            || matches!(
                                                control.vcpu_state(vcpu_id),
                                                VcpuState::Active(active_core_id)
                                                    if active_core_id == core_id
                                            )
                                    }) {
                                        break;
                                    }
                                    warn!(
                                        vm_id,
                                        vcpu_id,
                                        core,
                                        state = ?control.vcpu_state(vcpu_id),
                                        "cold kFlux grant could not be reconciled with host admission; continuing to wait"
                                    );
                                }
                                Ok(hyperflux_vmm::kflux::KfluxParkResult::ShutdownAbort) => return,
                                Ok(hyperflux_vmm::kflux::KfluxParkResult::InterruptedNoGrant) => {
                                    if shutdown.load(Ordering::Acquire) {
                                        return;
                                    }
                                    if matches!(control.vcpu_state(vcpu_id), VcpuState::Active(_)) {
                                        break;
                                    }
                                }
                                Err(error) => {
                                    error!(
                                        vm_id,
                                        vcpu_id,
                                        %error,
                                        "cold kFlux bootstrap attach failed"
                                    );
                                    shutdown.store(true, Ordering::Release);
                                    return;
                                }
                            }
                        }
                    }

                    if shutdown.load(Ordering::Acquire) {
                        return;
                    }

                    if let Some(gate) = cold_admission_gate.as_ref()
                        && !gate.wait_until_admitted(&shutdown)
                    {
                        return;
                    }

                    Self::vcpu_thread_main(
                        vm_id,
                        &mut vcpu,
                        shutdown,
                        ending,
                        control,
                        serial_output,
                        net,
                        attached_dir,
                        kflux,
                        forced_preemption,
                        explicit_wake_trace,
                        packet_same_core_resume_attempts,
                        packet_same_core_resume_taken,
                        packet_same_core_resume_missed,
                        packet_same_core_resume_enabled,
                        packet_same_core_resume_tx,
                        kflux_waiter_ready,
                    );
                },
            ));
        }

        let cold_birth_affinity = self.spawn_cold_vcpu_thread_specs(
            specs,
            birth_affinity_eligible,
            startup_affinity_cores,
            vcpu_spawner,
        )?;
        self.startup_timestamps.boot_after_thread_spawn_tsc = host_tsc_now_fence();

        // ── Phase 1: collect TIDs (all threads are alive, blocked on barrier) ──
        drop(tid_tx);
        self.vcpu_tids = vec![0i32; self.config.num_vcpus];
        for _ in 0..num_vcpus {
            let (vcpu_id, tid) = tid_rx.recv().map_err(|e| {
                hyperflux_vmm::Error::InvalidConfig(format!(
                    "Failed to collect vCPU thread id during boot: {e}"
                ))
            })?;
            if vcpu_id < self.vcpu_tids.len() {
                self.vcpu_tids[vcpu_id] = tid;
            }
        }
        self.startup_timestamps.boot_after_tid_collect_tsc = host_tsc_now_fence();
        self.startup_timestamps.cold_birth_affinity_eligible = birth_affinity_eligible;
        self.startup_timestamps.cold_birth_affinity_used = cold_birth_affinity;
        self.startup_timestamps.cold_birth_affinity_core_count =
            startup_affinity_cores.len().min(u32::MAX as usize) as u32;
        self.startup_timestamps.vcpu_thread_stack_size_bytes =
            vcpu_thread_stack_size.unwrap_or(0) as u64;

        if cold_birth_affinity {
            debug!(
                vm_id = self.id,
                cores = ?startup_affinity_cores,
                "cold vCPU threads inherited startup affinity at birth"
            );
        } else {
            self.apply_cold_startup_affinity(startup_affinity_cores);
        }

        debug!(
            vm_id = self.id,
            tids = ?self.vcpu_tids,
            "vCPU threads spawned and armed for scheduler admission"
        );

        // ── Phase 2: release all vCPU threads to wait for scheduler admission ──
        barrier.wait();
        self.startup_timestamps.boot_after_thread_release_tsc = host_tsc_now_fence();

        if self.kflux.is_some() {
            self.wait_for_initial_kflux_waiter_ready()?;
        }

        Ok(0)
    }

    fn spawn_cold_vcpu_thread_specs(
        &mut self,
        specs: Vec<VcpuThreadSpec>,
        birth_affinity_eligible: bool,
        startup_affinity_cores: &[usize],
        vcpu_spawner: Option<&VcpuThreadSpawner>,
    ) -> hyperflux_vmm::Result<bool> {
        if birth_affinity_eligible && let Some(vcpu_spawner) = vcpu_spawner {
            match vcpu_spawner.spawn_with_affinity(startup_affinity_cores, specs) {
                Ok(handles) => {
                    self.vcpu_handles.extend(handles);
                    return Ok(true);
                }
                Err(VcpuThreadSpawnError::AffinityFailed { specs, error }) => {
                    warn!(
                        vm_id = self.id,
                        cores = ?startup_affinity_cores,
                        error = %error,
                        "failed to set helper cold vCPU birth affinity; falling back to post-TID affinity"
                    );
                    return self
                        .spawn_cold_vcpu_thread_specs_locally(specs)
                        .map(|()| false);
                }
                Err(VcpuThreadSpawnError::HelperUnavailable { specs, error }) => {
                    warn!(
                        vm_id = self.id,
                        cores = ?startup_affinity_cores,
                        error = %error,
                        "cold vCPU spawner helper unavailable; falling back to post-TID affinity"
                    );
                    return self
                        .spawn_cold_vcpu_thread_specs_locally(specs)
                        .map(|()| false);
                }
                Err(VcpuThreadSpawnError::HelperResponseLost(error)) => {
                    return Err(hyperflux_vmm::Error::InvalidConfig(format!(
                        "vCPU spawner helper failed to report spawned threads: {error}"
                    )));
                }
                Err(VcpuThreadSpawnError::SpawnFailed { spawned, error }) => {
                    self.vcpu_handles.extend(spawned);
                    return Err(hyperflux_vmm::Error::InvalidConfig(format!(
                        "Failed to spawn vCPU thread through helper: {error}"
                    )));
                }
            }
        }

        self.spawn_cold_vcpu_thread_specs_locally(specs)
            .map(|()| false)
    }

    fn spawn_cold_vcpu_thread_specs_locally(
        &mut self,
        specs: Vec<VcpuThreadSpec>,
    ) -> hyperflux_vmm::Result<()> {
        match spawn_vcpu_thread_specs(specs) {
            Ok(handles) => {
                self.vcpu_handles.extend(handles);
                Ok(())
            }
            Err(VcpuThreadSpawnPartialError { spawned, error }) => {
                self.vcpu_handles.extend(spawned);
                Err(hyperflux_vmm::Error::InvalidConfig(format!(
                    "Failed to spawn vCPU thread: {error}"
                )))
            }
        }
    }

    fn apply_cold_startup_affinity(&self, startup_affinity_cores: &[usize]) {
        if startup_affinity_cores.is_empty() {
            return;
        }

        for (vcpu_id, &tid) in self.vcpu_tids.iter().enumerate() {
            if tid <= 0 {
                warn!(
                    vm_id = self.id,
                    vcpu_id, tid, "skipping cold vCPU startup affinity for invalid TID"
                );
                continue;
            }

            if let Err(error) =
                set_thread_affinity_to_cores(tid as libc::pid_t, startup_affinity_cores)
            {
                warn!(
                    vm_id = self.id,
                    vcpu_id,
                    tid,
                    cores = ?startup_affinity_cores,
                    error = %error,
                    "failed to set cold vCPU startup affinity; continuing with inherited affinity"
                );
            } else {
                debug!(
                    vm_id = self.id,
                    vcpu_id,
                    tid,
                    cores = ?startup_affinity_cores,
                    "cold vCPU startup affinity set before barrier release"
                );
            }
        }
    }

    pub(crate) fn cold_start_admission_vcpu(&self) -> Option<usize> {
        (self.config.num_vcpus > 0).then_some(0)
    }

    fn wait_for_initial_kflux_waiter_ready(&self) -> hyperflux_vmm::Result<()> {
        let Some(vcpu_id) = self.cold_start_admission_vcpu() else {
            return Ok(());
        };
        let timeout = Self::cold_kflux_waiter_ready_timeout_from_env();
        let deadline = Instant::now() + timeout;
        let mut spins = 0u32;

        loop {
            if self.shutdown.load(Ordering::Acquire) {
                return Err(hyperflux_vmm::Error::InvalidConfig(format!(
                    "VM {} cold kFlux waiter startup aborted before vCPU {} became ready",
                    self.id, vcpu_id
                )));
            }
            if self.kflux_waiter_ready(vcpu_id) {
                debug!(
                    vm_id = self.id,
                    vcpu_id, "cold kFlux waiter reached scheduler admission boundary"
                );
                return Ok(());
            }
            if Instant::now() >= deadline {
                return Err(hyperflux_vmm::Error::InvalidConfig(format!(
                    "timed out waiting for VM {} vCPU {} to enter cold kFlux waiter",
                    self.id, vcpu_id
                )));
            }

            if spins < COLD_KFLUX_WAITER_READY_SPINS {
                std::hint::spin_loop();
                spins = spins.saturating_add(1);
            } else {
                std::thread::yield_now();
            }
        }
    }

    /// Arm a warm-origin VM for scheduler-owned admission.
    ///
    /// Instead of spawning new threads, this updates the shared state that
    /// persistent threads read when the dataplane later wakes them. No
    /// persistent thread enters guest execution during boot.
    fn boot_warm(&mut self) -> hyperflux_vmm::Result<u64> {
        let (ready_tx, ready_rx) = std::sync::mpsc::channel::<usize>();
        drop(ready_rx);

        let reset_state = self
            .warm_reset_state
            .as_ref()
            .ok_or_else(|| {
                hyperflux_vmm::Error::InvalidConfig("warm boot without reset state".into())
            })?
            .clone();
        let entry_point = hyperflux_common::GUEST_CODE_START;

        for vcpu_id in 0..self.config.num_vcpus {
            let stack_offset = (vcpu_id as u64) * hyperflux_common::VCPU_BOOT_STACK_SIZE;
            let vcpu_stack_top = hyperflux_common::STACK_TOP - stack_offset;
            let thread = &self.persistent_threads[vcpu_id];

            *thread.shared_state.lock().unwrap() = Some(SharedVcpuState {
                vm_id: self.id,
                shutdown: self.shutdown.clone(),
                ending: self.ending.clone(),
                control: self.control.clone(),
                serial_output: self.serial_output.clone(),
                net: self.vm.net_backend(),
                attached_dir: self.vm.attached_dir().clone(),
                kflux: self.kflux.clone(),
                forced_preemption: self.forced_preemption.clone(),
                ready_tx: ready_tx.clone(),
                reset_state: reset_state.clone(),
                entry_point,
                vcpu_stack_top,
                explicit_wake_trace: self.explicit_wake_trace.clone(),
                packet_same_core_resume_attempts: self.packet_same_core_resume_attempts.clone(),
                packet_same_core_resume_taken: self.packet_same_core_resume_taken.clone(),
                packet_same_core_resume_missed: self.packet_same_core_resume_missed.clone(),
                packet_same_core_resume_enabled: self.packet_same_core_resume_enabled,
                packet_same_core_resume_tx: self.packet_same_core_resume_tx.clone(),
                kflux_waiter_ready: self.kflux_waiter_ready[vcpu_id].clone(),
            });
        }
        drop(ready_tx);

        self.vcpu_tids = self
            .persistent_threads
            .iter()
            .take(self.config.num_vcpus)
            .map(|thread| thread.tid)
            .collect();

        debug!(
            vm_id = self.id,
            tids = ?self.vcpu_tids,
            "Persistent vCPU threads armed for scheduler admission"
        );

        Ok(0)
    }

    pub(crate) fn has_persistent_thread(&self, vcpu_id: usize) -> bool {
        self.warm_origin && self.persistent_threads.get(vcpu_id).is_some()
    }

    pub(crate) fn kflux_waiter_ready(&self, vcpu_id: usize) -> bool {
        let host_thread_at_wait_boundary = self
            .kflux_waiter_ready
            .get(vcpu_id)
            .is_some_and(|ready| ready.load(Ordering::Acquire));
        if !host_thread_at_wait_boundary {
            return false;
        }

        let Some(kflux) = self.kflux.as_ref() else {
            return true;
        };
        let Some(&tid) = self.vcpu_tids.get(vcpu_id) else {
            return false;
        };
        kflux.tid_waiter_ready(tid)
    }

    #[cfg(any(test, feature = "testing"))]
    #[doc(hidden)]
    pub fn test_set_kflux_waiter_ready(&self, vcpu_id: usize, ready: bool) {
        if let Some(flag) = self.kflux_waiter_ready.get(vcpu_id) {
            flag.store(ready, Ordering::Release);
        }
    }

    /// For a test that plays the vCPU's host thread.
    #[cfg(any(test, feature = "testing"))]
    #[doc(hidden)]
    pub fn test_kflux_waiter_ready_flag(&self, vcpu_id: usize) -> Arc<AtomicBool> {
        Arc::clone(&self.kflux_waiter_ready[vcpu_id])
    }

    pub(crate) fn has_pending_cold_admission_gate(&self, vcpu_id: usize) -> bool {
        self.cold_admission_gates
            .get(vcpu_id)
            .is_some_and(ColdAdmissionGate::is_pending)
    }

    pub(crate) fn admit_cold_affinity_vcpu(&self, vcpu_id: usize) -> bool {
        let Some(gate) = self.cold_admission_gates.get(vcpu_id) else {
            return false;
        };
        gate.admit();
        true
    }

    pub(crate) fn mark_scheduler_admitted(&mut self) {
        if self.status != VmStatus::BootPending {
            return;
        }

        self.refresh_startup_thread_profile();
        let admitted_tsc = host_tsc_now_fence();
        self.startup_timestamps.guest_admit_tsc = admitted_tsc;
        self.startup_timestamps
            .scheduler_admission_trace
            .admitted_tsc = admitted_tsc;
        self.running_since = Some(Instant::now());
        self.set_status(VmStatus::Running);
        info!(vm_id = self.id, "VM admitted by scheduler");
    }

    pub(crate) fn wake_dormant_persistent_vcpu(&self, vcpu_id: usize, core_id: usize) -> bool {
        let Some(thread) = self.persistent_threads.get(vcpu_id) else {
            return false;
        };
        if thread.tid <= 0 {
            warn!(
                vm_id = self.id,
                vcpu_id, core_id, "cannot wake persistent vCPU without a valid host thread tid"
            );
            return false;
        }
        if thread.shared_state.lock().unwrap().is_none() {
            warn!(
                vm_id = self.id,
                vcpu_id, core_id, "cannot wake persistent vCPU before boot state is armed"
            );
            return false;
        }

        if self.kflux.is_some() {
            if !self.kflux_waiter_ready(vcpu_id) {
                debug!(
                    vm_id = self.id,
                    vcpu_id, core_id, "persistent kFlux waiter not ready for hot-path wake yet"
                );
                return false;
            }
            match self.try_grant_kflux_waiter_on_core(vcpu_id, core_id, "warm dormant wake") {
                Ok(true) => return true,
                Ok(false) => {
                    debug!(
                        vm_id = self.id,
                        vcpu_id, core_id, "persistent kFlux waiter not ready for hot-path wake yet"
                    );
                    return false;
                }
                Err(error) => {
                    warn!(
                        vm_id = self.id,
                        vcpu_id,
                        core_id,
                        %error,
                        "persistent kFlux wake failed"
                    );
                    return false;
                }
            }
        }

        if !Self::pin_tid_to_core(thread.tid, core_id) {
            return false;
        }

        if let Err(error) = thread.wake(None, "warm dormant wake") {
            warn!(
                vm_id = self.id,
                vcpu_id,
                core_id,
                %error,
                "persistent affinity wake failed"
            );
            return false;
        }
        true
    }

    pub(crate) fn stage_kflux_activation(
        &self,
        vcpu_id: usize,
        core_id: usize,
        context: &str,
    ) -> hyperflux_vmm::Result<KfluxCommand> {
        let started = Instant::now();
        let Some(kflux) = self.kflux.as_ref() else {
            return Err(hyperflux_vmm::Error::InvalidConfig(format!(
                "{context}: kFlux handle unavailable for vCPU {vcpu_id}"
            )));
        };
        let Some(&tid) = self.vcpu_tids.get(vcpu_id) else {
            return Err(hyperflux_vmm::Error::InvalidConfig(format!(
                "{context}: missing vCPU tid for vCPU {vcpu_id}"
            )));
        };
        if tid <= 0 {
            return Err(hyperflux_vmm::Error::InvalidConfig(format!(
                "{context}: invalid vCPU tid {tid} for vCPU {vcpu_id}"
            )));
        }

        let command = kflux.stage_activate(tid, core_id)?;
        Self::maybe_warn_on_slow_kflux_grant_consumption(
            context,
            vcpu_id,
            core_id,
            started.elapsed(),
        );
        Ok(command)
    }

    pub(crate) fn kflux_grant_state(&self, command: KfluxCommand) -> KfluxGrantState {
        self.kflux
            .as_ref()
            .map(|kflux| kflux.grant_state(command))
            .unwrap_or(KfluxGrantState::Failed(u32::MAX))
    }

    pub(crate) fn cancel_kflux_activation(
        &self,
        vcpu_id: usize,
        core_id: usize,
        context: &str,
    ) -> hyperflux_vmm::Result<Option<KfluxCommand>> {
        let Some(kflux) = self.kflux.as_ref() else {
            return Ok(None);
        };
        let Some(&tid) = self.vcpu_tids.get(vcpu_id) else {
            return Ok(None);
        };
        if tid <= 0 {
            return Ok(None);
        }
        let _ = context;
        Ok(Some(kflux.cancel_pending_activate(tid, core_id)?))
    }

    pub(crate) fn wait_for_kflux_grant_complete(
        &self,
        command: KfluxCommand,
        context: &str,
    ) -> hyperflux_vmm::Result<()> {
        let deadline = Instant::now() + KFLUX_GRANT_CONSUME_TIMEOUT;
        let mut spins = 0u32;

        loop {
            match self.kflux_grant_state(command) {
                KfluxGrantState::Complete => {
                    return Ok(());
                }
                KfluxGrantState::Pending => {}
                KfluxGrantState::Cancelled => {
                    return Err(hyperflux_vmm::Error::InvalidConfig(format!(
                        "{context}: kFlux grant for core {} generation {} was cancelled",
                        command.core_id, command.generation
                    )));
                }
                KfluxGrantState::Failed(status) => {
                    return Err(hyperflux_vmm::Error::InvalidConfig(format!(
                        "{context}: kFlux grant for core {} generation {} failed with status {}",
                        command.core_id, command.generation, status
                    )));
                }
            }

            if Instant::now() >= deadline {
                let snapshot = self
                    .kflux
                    .as_ref()
                    .map(|kflux| kflux.snapshot(command.core_id));
                return Err(hyperflux_vmm::Error::InvalidConfig(format!(
                    "{context}: timed out waiting for kFlux grant generation {} on core {} to complete; snapshot={snapshot:?}",
                    command.generation, command.core_id
                )));
            }

            if spins < 128 {
                std::hint::spin_loop();
            } else {
                std::thread::yield_now();
            }
            spins = spins.saturating_add(1);
        }
    }

    fn maybe_warn_on_slow_kflux_grant_consumption(
        context: &str,
        vcpu_id: usize,
        core_id: usize,
        elapsed: Duration,
    ) {
        #[cfg(any(test, feature = "testing"))]
        let _ = (context, vcpu_id, core_id, elapsed);

        #[cfg(not(any(test, feature = "testing")))]
        if elapsed > KFLUX_LATENCY_WARN_THRESHOLD {
            warn!(
                context,
                vcpu_id,
                core_id,
                elapsed_us = elapsed.as_micros() as u64,
                threshold_us = KFLUX_LATENCY_WARN_THRESHOLD.as_micros() as u64,
                "kFlux grant consumption exceeded latency budget"
            );
        }
    }

    pub(crate) fn try_grant_kflux_waiter_on_core(
        &self,
        vcpu_id: usize,
        core_id: usize,
        context: &str,
    ) -> hyperflux_vmm::Result<bool> {
        if !self.kflux_waiter_ready(vcpu_id) {
            return Ok(false);
        }
        let command = self.stage_kflux_activation(vcpu_id, core_id, context)?;
        self.wait_for_kflux_grant_complete(command, context)?;
        Ok(true)
    }

    pub(crate) fn try_stage_kflux_waiter_on_core(
        &self,
        vcpu_id: usize,
        core_id: usize,
        context: &str,
    ) -> hyperflux_vmm::Result<Option<KfluxCommand>> {
        if !self.kflux_waiter_ready(vcpu_id) {
            return Ok(None);
        }
        self.stage_kflux_activation(vcpu_id, core_id, context)
            .map(Some)
    }

    /// Pin a thread to a physical core via `sched_setaffinity`.
    fn pin_tid_to_core(tid: i32, core_id: usize) -> bool {
        if let Err(error) = set_thread_affinity_to_cores(tid as libc::pid_t, &[core_id]) {
            warn!(
                tid, core_id,
                %error,
                "vCPU sched_setaffinity failed"
            );
            return false;
        }
        true
    }

    /// Main loop for a single vCPU thread.
    ///
    /// This is essentially `Vm::run()`'s inner loop extracted into a function
    /// that can run independently within the Fluxion process.
    ///
    /// The `control` parameter is `Arc<ControlPlane>` — all methods are `&self`,
    /// so no Mutex is needed for vCPU threads to report status changes.
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn vcpu_thread_main(
        vm_id: usize,
        vcpu: &mut hyperflux_vmm::vcpu::VCpu,
        shutdown: Arc<AtomicBool>,
        ending: Arc<OnceLock<VmEnding>>,
        control: Arc<ControlPlane>,
        serial_output: Arc<std::sync::Mutex<Vec<u8>>>,
        net: NetBackendHandle,
        attached_dir: Arc<AttachedDirState>,
        kflux: Option<Arc<KfluxHandle>>,
        forced_preemption: Arc<ForcedPreemption>,
        explicit_wake_trace: ExplicitWakeTrace,
        packet_same_core_resume_attempts: Arc<AtomicU64>,
        packet_same_core_resume_taken: Arc<AtomicU64>,
        packet_same_core_resume_missed: Arc<AtomicU64>,
        packet_same_core_resume_enabled: bool,
        packet_same_core_resume_tx: Option<mpsc::Sender<PacketSameCoreResumeEvent>>,
        kflux_waiter_ready: Arc<AtomicBool>,
    ) {
        let vcpu_id = vcpu.id();
        let mut packet_resume_cache = PacketYieldResumeProgressCache::default();
        let mut wait_for_wake = |observed_seq| {
            Self::wait_for_explicit_wake(
                vm_id,
                vcpu_id,
                observed_seq,
                &shutdown,
                &control,
                kflux.as_ref(),
                &explicit_wake_trace,
                &net,
                &mut packet_resume_cache,
                &packet_same_core_resume_attempts,
                &packet_same_core_resume_taken,
                &packet_same_core_resume_missed,
                packet_same_core_resume_enabled,
                packet_same_core_resume_tx.as_ref(),
                &kflux_waiter_ready,
            )
        };
        let stop_vm = |how: VmEnding| {
            let _ = ending.set(how);
            shutdown.store(true, Ordering::Release);
        };
        loop {
            // Test-only deterministic seam for requests delivered after a VM
            // exit but before the owner thread re-enters KVM_RUN.
            #[cfg(any(test, feature = "testing"))]
            PRE_KVM_RUN_GATE.pass();

            if shutdown.load(Ordering::Acquire) {
                break;
            }
            if forced_preemption.take_stop(vcpu_id)
                && stop_until_woken(vcpu_id, &control, &forced_preemption, &mut wait_for_wake)
                    .is_some()
            {
                vcpu.request_interrupt_window(false);
                continue;
            }
            if forced_preemption.is_pending(vcpu_id) {
                forced_preemption.record_pending_observation(vcpu_id);
                if !Self::forced_preempt_delivery_is_coherent(&control, vcpu_id) {
                    forced_preemption.clear(vcpu_id);
                    vcpu.request_interrupt_window(false);
                    continue;
                }
                if vcpu.interrupt_window_ready() {
                    if let Err(error) = vcpu.inject_forced_preempt_interrupt() {
                        forced_preemption.record_injection_failure(vcpu_id);
                        error!(
                            vm_id,
                            vcpu_id,
                            error = %error,
                            "failed to inject forced-preempt interrupt"
                        );
                        stop_vm(VmEnding::Crashed {
                            message: format!("KVM could not interrupt vCPU {vcpu_id}: {error}"),
                        });
                        break;
                    }
                    forced_preemption.record_injected_interrupt(vcpu_id);
                    forced_preemption.clear(vcpu_id);
                    vcpu.request_interrupt_window(false);
                } else {
                    forced_preemption.record_interrupt_window_request(vcpu_id);
                    vcpu.request_interrupt_window(true);
                }
            }

            match vcpu.run() {
                Ok(VcpuRunResult::Halt) => {
                    if let Some(observed_seq) = Self::handle_halt_shared_yield(&control, vcpu_id)
                        && wait_for_wake(observed_seq)
                    {
                        continue;
                    }

                    if let Some(observed_seq) = control
                        .needs_explicit_wake(vcpu_id)
                        .then(|| control.wake_completion_seq(vcpu_id))
                    {
                        // FluxOS writes status (IO VMExit) then HLTs (Halt VMExit)
                        // in separate operations. Carry the wait boundary across
                        // both exits so staged wakes cannot release the vCPU
                        // before the host publishes completion.
                        if wait_for_wake(observed_seq) {
                            continue;
                        }
                    }

                    if shutdown.load(Ordering::Acquire) {
                        break;
                    }

                    // Managed VMs are long-lived FluxOS guests. A plain HLT on
                    // any vCPU, including the BSP, is typically an idle / yield
                    // boundary rather than a VM-lifetime exit signal, so re-enter
                    // KVM unless shutdown has been requested.
                }
                Ok(VcpuRunResult::IoOut { port, data }) => {
                    if port == SERIAL_PORT {
                        let mut output = serial_output.lock().unwrap();
                        output.extend_from_slice(&data);
                    } else if port == CONTROL_PORT && data.len() >= 2 {
                        let value = u16::from_le_bytes([data[0], data[1]]);
                        let guest_vcpu_id = (value >> 8) as usize;
                        let status = (value & 0xFF) as u8;
                        let observed_seq = control.wake_completion_seq(guest_vcpu_id);
                        debug!(vcpu_id, guest_vcpu_id, status, "Control port IO");
                        // Lock-free: handle_io_status takes &self
                        let action = control.handle_io_status(guest_vcpu_id, status);

                        // If this vCPU just signaled a quiescing guest event
                        // (voluntary cede or reclaim ack), wait for the host to
                        // complete an explicit wake before allowing progress to resume.
                        if guest_vcpu_id == vcpu_id
                            && matches!(action, GuestStatusAction::WaitForWake)
                        {
                            let _ = wait_for_wake(observed_seq);
                        }
                    } else if port == SHUTDOWN_PORT {
                        if data.first() == Some(&SHUTDOWN_CODE_PANIC) {
                            let message = last_panic_message(&serial_output.lock().unwrap());
                            warn!(vm_id, vcpu_id, panic = ?message, "guest panicked; stopping the VM");
                            stop_vm(VmEnding::Panicked { message });
                        } else {
                            let status = data.get(1).copied().unwrap_or(0);
                            info!(vm_id, status, "the program ended; stopping the VM");
                            stop_vm(VmEnding::Exited { status });
                        }
                        break;
                    } else if port == ATTACHED_DIR_PORT {
                        let mut call = PreemptibleCall {
                            vcpu_id,
                            control: &control,
                            shutdown: &shutdown,
                            forced_preemption: &forced_preemption,
                            wait_for_wake: &mut wait_for_wake,
                        };
                        attached_dir.handle_doorbell(&data, &mut call);
                        // A request to preempt the guest ends if the call paused.
                        if !forced_preemption.is_pending(vcpu_id) {
                            vcpu.request_interrupt_window(false);
                        }
                    }
                }
                Ok(VcpuRunResult::MmioWrite { addr, data }) => {
                    if addr >= CONTROL_PLANE_BASE {
                        // Lock-free: handle_mmio_write takes &self
                        control.handle_mmio_write(addr, &data);
                    }
                }
                Ok(VcpuRunResult::MmioRead { addr }) => {
                    if addr >= CONTROL_PLANE_BASE {
                        let _ = control.handle_mmio_read(addr);
                    }
                }
                Ok(VcpuRunResult::Shutdown) => {
                    match vcpu.get_regs() {
                        Ok(regs) => {
                            #[cfg(feature = "kvm-shutdown-pte-diag")]
                            if Self::kvm_shutdown_pte_diag_enabled() {
                                let sregs = vcpu.get_sregs().ok();
                                let pml4_addr =
                                    sregs.as_ref().map(|sregs| sregs.cr3).unwrap_or(PML4_ADDR);
                                let pte_diag = {
                                    let backend = net.lock().unwrap();
                                    format!(
                                        "root={:#x} rip={:?} rsp={:?} rsi={:?} rdi={:?} r10={:?}",
                                        pml4_addr,
                                        backend.guest_pte_snapshot_from_root(pml4_addr, regs.rip),
                                        backend.guest_pte_snapshot_from_root(pml4_addr, regs.rsp),
                                        backend.guest_pte_snapshot_from_root(pml4_addr, regs.rsi),
                                        backend.guest_pte_snapshot_from_root(pml4_addr, regs.rdi),
                                        backend.guest_pte_snapshot_from_root(pml4_addr, regs.r10)
                                    )
                                };
                                let sregs_diag = sregs
                                    .as_ref()
                                    .map(|sregs| {
                                        format!(
                                            "cr0={:#x} cr2={:#x} cr3={:#x} cr4={:#x} efer={:#x} idt_base={:#x} idt_limit={:#x}",
                                            sregs.cr0,
                                            sregs.cr2,
                                            sregs.cr3,
                                            sregs.cr4,
                                            sregs.efer,
                                            sregs.idt.base,
                                            sregs.idt.limit
                                        )
                                    })
                                    .unwrap_or_else(|| "unavailable".to_string());
                                warn!(
                                    vm_id,
                                    vcpu_id,
                                    rip = format_args!("{:#x}", regs.rip),
                                    rsp = format_args!("{:#x}", regs.rsp),
                                    rbp = format_args!("{:#x}", regs.rbp),
                                    rax = format_args!("{:#x}", regs.rax),
                                    rbx = format_args!("{:#x}", regs.rbx),
                                    rcx = format_args!("{:#x}", regs.rcx),
                                    rdx = format_args!("{:#x}", regs.rdx),
                                    rsi = format_args!("{:#x}", regs.rsi),
                                    rdi = format_args!("{:#x}", regs.rdi),
                                    r8 = format_args!("{:#x}", regs.r8),
                                    r9 = format_args!("{:#x}", regs.r9),
                                    r10 = format_args!("{:#x}", regs.r10),
                                    r11 = format_args!("{:#x}", regs.r11),
                                    r12 = format_args!("{:#x}", regs.r12),
                                    r13 = format_args!("{:#x}", regs.r13),
                                    r14 = format_args!("{:#x}", regs.r14),
                                    r15 = format_args!("{:#x}", regs.r15),
                                    sregs_diag = %sregs_diag,
                                    pte_diag = %pte_diag,
                                    "guest vCPU reported KVM shutdown; marking VM shutdown"
                                );
                            } else {
                                warn!(
                                    vm_id,
                                    vcpu_id,
                                    rip = format_args!("{:#x}", regs.rip),
                                    rsp = format_args!("{:#x}", regs.rsp),
                                    rbp = format_args!("{:#x}", regs.rbp),
                                    rax = format_args!("{:#x}", regs.rax),
                                    rbx = format_args!("{:#x}", regs.rbx),
                                    rcx = format_args!("{:#x}", regs.rcx),
                                    rdx = format_args!("{:#x}", regs.rdx),
                                    rsi = format_args!("{:#x}", regs.rsi),
                                    rdi = format_args!("{:#x}", regs.rdi),
                                    r8 = format_args!("{:#x}", regs.r8),
                                    r9 = format_args!("{:#x}", regs.r9),
                                    r10 = format_args!("{:#x}", regs.r10),
                                    r11 = format_args!("{:#x}", regs.r11),
                                    r12 = format_args!("{:#x}", regs.r12),
                                    r13 = format_args!("{:#x}", regs.r13),
                                    r14 = format_args!("{:#x}", regs.r14),
                                    r15 = format_args!("{:#x}", regs.r15),
                                    "guest vCPU reported KVM shutdown; marking VM shutdown"
                                );
                            }
                            #[cfg(not(feature = "kvm-shutdown-pte-diag"))]
                            warn!(
                                vm_id,
                                vcpu_id,
                                rip = format_args!("{:#x}", regs.rip),
                                rsp = format_args!("{:#x}", regs.rsp),
                                rbp = format_args!("{:#x}", regs.rbp),
                                rax = format_args!("{:#x}", regs.rax),
                                rbx = format_args!("{:#x}", regs.rbx),
                                rcx = format_args!("{:#x}", regs.rcx),
                                rdx = format_args!("{:#x}", regs.rdx),
                                rsi = format_args!("{:#x}", regs.rsi),
                                rdi = format_args!("{:#x}", regs.rdi),
                                r8 = format_args!("{:#x}", regs.r8),
                                r9 = format_args!("{:#x}", regs.r9),
                                r10 = format_args!("{:#x}", regs.r10),
                                r11 = format_args!("{:#x}", regs.r11),
                                r12 = format_args!("{:#x}", regs.r12),
                                r13 = format_args!("{:#x}", regs.r13),
                                r14 = format_args!("{:#x}", regs.r14),
                                r15 = format_args!("{:#x}", regs.r15),
                                "guest vCPU reported KVM shutdown; marking VM shutdown"
                            );
                        }
                        Err(error) => warn!(
                            vm_id,
                            vcpu_id,
                            %error,
                            "guest vCPU reported KVM shutdown; failed to read registers"
                        ),
                    }
                    stop_vm(VmEnding::Crashed {
                        message: format!("vCPU {vcpu_id} had a fault that the guest cannot handle"),
                    });
                    break;
                }
                Ok(VcpuRunResult::IrqWindowOpen) => continue,
                Ok(
                    VcpuRunResult::Interrupted
                    | VcpuRunResult::Retry
                    | VcpuRunResult::IoIn { .. }
                    | VcpuRunResult::Unknown(_),
                ) => {}
                Err(e) => {
                    error!(vm_id, vcpu_id, error = %e, "vCPU error");
                    stop_vm(VmEnding::Crashed {
                        message: format!("KVM could not run vCPU {vcpu_id}: {e}"),
                    });
                    break;
                }
            }
        }
    }

    fn forced_preempt_delivery_is_coherent(control: &ControlPlane, vcpu_id: usize) -> bool {
        match control.vcpu_state(vcpu_id) {
            VcpuState::Parking(_) => control.check_command(vcpu_id) == ControlCommand::ParkRequest,
            VcpuState::Active(_) => {
                control.check_command(vcpu_id) == ControlCommand::None
                    && control.check_status(vcpu_id) == ControlStatus::Running
            }
            VcpuState::Dormant
            | VcpuState::Activating(_)
            | VcpuState::Parked
            | VcpuState::Yielded
            | VcpuState::Stopped
            | VcpuState::Detached => false,
        }
    }

    #[allow(clippy::too_many_arguments)]
    fn wait_for_explicit_wake(
        vm_id: VmId,
        vcpu_id: usize,
        observed_seq: u64,
        shutdown: &Arc<AtomicBool>,
        control: &Arc<ControlPlane>,
        kflux: Option<&Arc<KfluxHandle>>,
        #[cfg(any(test, feature = "testing"))] explicit_wake_trace: &ExplicitWakeTrace,
        #[cfg(not(any(test, feature = "testing")))] _explicit_wake_trace: &ExplicitWakeTrace,
        net: &NetBackendHandle,
        packet_resume_cache: &mut PacketYieldResumeProgressCache,
        packet_same_core_resume_attempts: &AtomicU64,
        packet_same_core_resume_taken: &AtomicU64,
        packet_same_core_resume_missed: &AtomicU64,
        packet_same_core_resume_enabled: bool,
        packet_same_core_resume_tx: Option<&mpsc::Sender<PacketSameCoreResumeEvent>>,
        kflux_waiter_ready: &AtomicBool,
    ) -> bool {
        #[cfg(any(test, feature = "testing"))]
        record_explicit_wake_outcome(explicit_wake_trace, vcpu_id, ExplicitWakeOutcome::Pending);

        // Only kFlux decides in one place who runs on a core. With affinity, the
        // dataplane may have given this core away since the yield.
        if kflux.is_some()
            && Self::try_same_core_packet_resume(
                vcpu_id,
                control,
                net,
                packet_resume_cache,
                packet_same_core_resume_attempts,
                packet_same_core_resume_taken,
                packet_same_core_resume_missed,
                packet_same_core_resume_enabled,
                vm_id,
                packet_same_core_resume_tx,
            )
        {
            return true;
        }

        if let Some(kflux) = kflux {
            loop {
                if shutdown.load(Ordering::Acquire) {
                    #[cfg(any(test, feature = "testing"))]
                    record_explicit_wake_outcome(
                        explicit_wake_trace,
                        vcpu_id,
                        ExplicitWakeOutcome::ShutdownObservedBeforePark,
                    );
                    return false;
                }

                if Self::explicit_wake_already_completed(control, vcpu_id, observed_seq) {
                    #[cfg(any(test, feature = "testing"))]
                    record_explicit_wake_outcome(
                        explicit_wake_trace,
                        vcpu_id,
                        ExplicitWakeOutcome::KfluxWakeAlreadyCompleted,
                    );
                    return true;
                }

                if Self::try_same_core_packet_resume(
                    vcpu_id,
                    control,
                    net,
                    packet_resume_cache,
                    packet_same_core_resume_attempts,
                    packet_same_core_resume_taken,
                    packet_same_core_resume_missed,
                    packet_same_core_resume_enabled,
                    vm_id,
                    packet_same_core_resume_tx,
                ) {
                    return true;
                }

                #[cfg(any(test, feature = "testing"))]
                PRE_PARK_GATE.pass();

                if shutdown.load(Ordering::Acquire) {
                    #[cfg(any(test, feature = "testing"))]
                    record_explicit_wake_outcome(
                        explicit_wake_trace,
                        vcpu_id,
                        ExplicitWakeOutcome::ShutdownObservedBeforePark,
                    );
                    return false;
                }

                if Self::explicit_wake_already_completed(control, vcpu_id, observed_seq) {
                    #[cfg(any(test, feature = "testing"))]
                    record_explicit_wake_outcome(
                        explicit_wake_trace,
                        vcpu_id,
                        ExplicitWakeOutcome::KfluxWakeAlreadyCompleted,
                    );
                    return true;
                }

                if Self::try_same_core_packet_resume(
                    vcpu_id,
                    control,
                    net,
                    packet_resume_cache,
                    packet_same_core_resume_attempts,
                    packet_same_core_resume_taken,
                    packet_same_core_resume_missed,
                    packet_same_core_resume_enabled,
                    vm_id,
                    packet_same_core_resume_tx,
                ) {
                    return true;
                }

                let _ready = KfluxWaiterReadyGuard::new(kflux_waiter_ready);
                if Self::explicit_wake_already_completed(control, vcpu_id, observed_seq) {
                    #[cfg(any(test, feature = "testing"))]
                    record_explicit_wake_outcome(
                        explicit_wake_trace,
                        vcpu_id,
                        ExplicitWakeOutcome::KfluxWakeAlreadyCompleted,
                    );
                    return true;
                }

                match kflux.park() {
                    Ok(KfluxParkResult::CoreGranted(core)) => {
                        let core_id = usize::try_from(core).ok();
                        if !core_id.is_some_and(|core_id| {
                            control.complete_explicit_backend_grant_on_core(vcpu_id, core_id)
                        }) {
                            warn!(
                                vcpu_id,
                                core,
                                state = ?control.vcpu_state(vcpu_id),
                                "kFlux park grant could not be reconciled with host admission; continuing to wait"
                            );
                            continue;
                        }
                        #[cfg(any(test, feature = "testing"))]
                        record_explicit_wake_outcome(
                            explicit_wake_trace,
                            vcpu_id,
                            ExplicitWakeOutcome::KfluxCoreGranted(core),
                        );
                        #[cfg(not(any(test, feature = "testing")))]
                        let _ = core;
                        // A kFlux CoreGranted result completes an explicit
                        // wake from a parked/yielded boundary. Forced-preempt
                        // delivery is only for reclaiming a running vCPU; doing
                        // it here can inject into FluxOS scheduler/boot-stack
                        // code immediately after the wake handoff.
                        return true;
                    }
                    Ok(KfluxParkResult::ShutdownAbort) => {
                        #[cfg(any(test, feature = "testing"))]
                        record_explicit_wake_outcome(
                            explicit_wake_trace,
                            vcpu_id,
                            ExplicitWakeOutcome::ShutdownAbort,
                        );
                        return false;
                    }
                    Ok(KfluxParkResult::InterruptedNoGrant) => {
                        #[cfg(any(test, feature = "testing"))]
                        record_explicit_wake_outcome(
                            explicit_wake_trace,
                            vcpu_id,
                            ExplicitWakeOutcome::InterruptedNoGrant,
                        );
                        if Self::explicit_wake_already_completed(control, vcpu_id, observed_seq) {
                            #[cfg(any(test, feature = "testing"))]
                            record_explicit_wake_outcome(
                                explicit_wake_trace,
                                vcpu_id,
                                ExplicitWakeOutcome::KfluxWakeAlreadyCompleted,
                            );
                            return true;
                        }
                    }
                    Err(error) => {
                        #[cfg(any(test, feature = "testing"))]
                        record_explicit_wake_outcome(
                            explicit_wake_trace,
                            vcpu_id,
                            ExplicitWakeOutcome::KfluxShutdownError,
                        );
                        error!(
                            vcpu_id,
                            error = %error,
                            "kFlux explicit-wake wait failed"
                        );
                        shutdown.store(true, Ordering::Release);
                        return false;
                    }
                }
            }
        }

        let woke = control
            .wait_for_wake_completion(vcpu_id, observed_seq, || shutdown.load(Ordering::Acquire));
        #[cfg(any(test, feature = "testing"))]
        record_explicit_wake_outcome(
            explicit_wake_trace,
            vcpu_id,
            if woke {
                ExplicitWakeOutcome::AffinityWakeCompleted
            } else {
                ExplicitWakeOutcome::AffinityWakeCancelled
            },
        );
        woke
    }

    pub(crate) fn set_status(&mut self, status: VmStatus) {
        self.status = status;
        self.published_status.set(status);
    }

    /// Stop counting run time. Call it when all vCPU threads have exited.
    pub(crate) fn close_core_usage(&self) {
        self.control.core_usage().close();
    }

    /// This VM as monitoring clients see it. Call it before the VM boots, while
    /// `vm` still holds the control plane that the vCPU threads will use.
    pub(crate) fn monitored(&self) -> MonitoredVm {
        MonitoredVm {
            id: self.id,
            uuid: self.uuid,
            name: self.name.clone(),
            priority: self.priority,
            max_cores: self.config.num_vcpus,
            guaranteed_cores: self.scheduling.guaranteed_cores,
            memory_mb: (self.config.memory_size / (1024 * 1024)) as usize,
            status: self.published_status.clone(),
            usage: self.vm.control.core_usage().clone(),
        }
    }

    /// Check if the VM is still running.
    pub fn is_running(&self) -> bool {
        self.status == VmStatus::Running && !self.shutdown.load(Ordering::Acquire)
    }

    pub fn is_schedulable(&self) -> bool {
        matches!(self.status, VmStatus::BootPending | VmStatus::Running)
            && !self.shutdown.load(Ordering::Acquire)
    }

    pub fn net_backend(&self) -> NetBackendHandle {
        self.vm.net_backend()
    }

    pub fn retains_assigned_cores(&self) -> bool {
        if self.status == VmStatus::Faulted && !self.persistent_threads.is_empty() {
            return !self.persistent_threads_all_parked();
        }

        self.status == VmStatus::Running
            || (self.status == VmStatus::Faulted && !self.vcpu_handles.is_empty())
    }

    fn signal_vcpu_thread(&self, vcpu_id: usize) {
        let Some(&tid) = self.vcpu_tids.get(vcpu_id) else {
            return;
        };
        if tid > 0 {
            unsafe {
                libc::syscall(libc::SYS_tgkill, libc::getpid(), tid, libc::SIGUSR1);
            }
        }
    }

    fn nudge_vcpu_threads_for_shutdown(&self) {
        #[cfg(any(test, feature = "testing"))]
        if self
            .shutdown_nudge_suppressions
            .try_update(Ordering::AcqRel, Ordering::Acquire, |remaining| {
                remaining.checked_sub(1)
            })
            .is_ok()
        {
            return;
        }

        for (vcpu_id, &tid) in self.vcpu_tids.iter().enumerate() {
            // The ID of a thread that is gone can belong to one of another VM by now.
            if tid <= 0 || self.vcpu_thread_has_ended(vcpu_id) {
                continue;
            }
            let Some(kflux) = self.kflux.as_ref() else {
                self.signal_vcpu_thread(vcpu_id);
                continue;
            };

            match kflux.is_parked_tid(tid) {
                Ok(true) => {
                    if let Err(error) = kflux.abort_park(tid) {
                        warn!(
                            vm_id = self.id,
                            vcpu_id,
                            tid,
                            %error,
                            "shutdown kFlux abort failed"
                        );
                    }
                }
                Ok(false) => unsafe {
                    libc::syscall(libc::SYS_tgkill, libc::getpid(), tid, libc::SIGUSR1);
                },
                Err(error) => {
                    warn!(
                        vm_id = self.id,
                        vcpu_id,
                        tid,
                        %error,
                        "shutdown waiter-state query failed; falling back to signal nudge"
                    );
                    unsafe {
                        libc::syscall(libc::SYS_tgkill, libc::getpid(), tid, libc::SIGUSR1);
                    }
                }
            }
        }
    }

    fn log_shutdown_wait_snapshot(&self, wait_loops: u32, shutdown_started_at: Instant) {
        let mut per_vcpu = Vec::with_capacity(self.vcpu_tids.len());
        for (vcpu_id, &tid) in self.vcpu_tids.iter().enumerate() {
            let finished = self
                .vcpu_handles
                .get(vcpu_id)
                .is_some_and(std::thread::JoinHandle::is_finished);
            let persistent_parked = self
                .persistent_threads
                .get(vcpu_id)
                .map(|thread| thread.is_parked());
            let state = self.control.vcpu_state(vcpu_id);
            let parked = self
                .kflux
                .as_ref()
                .and_then(|kflux| kflux.is_parked_tid(tid).ok());
            #[cfg(any(test, feature = "testing"))]
            let last_outcome = self.test_wake_outcomes(vcpu_id).last().copied();
            #[cfg(not(any(test, feature = "testing")))]
            let last_outcome = None::<&'static str>;
            per_vcpu.push(format!(
                "vcpu={vcpu_id} tid={tid} state={state:?} finished={finished} persistent_parked={persistent_parked:?} kflux_parked={parked:?} last_wake={last_outcome:?}"
            ));
        }

        warn!(
            vm_id = self.id,
            wait_loops,
            elapsed_ms = shutdown_started_at.elapsed().as_millis(),
            vcpus = %per_vcpu.join("; "),
            "shutdown still waiting on vCPU threads after repeated abort nudges"
        );
    }

    /// Publish a park request and wake the remembered vCPU host thread.
    ///
    /// This is the notification path for the affinity backend and low-level
    /// tests. Production kFlux callers separate publication from
    /// core-addressed delivery through the dataplane.
    pub fn request_forced_park(&self, vcpu_id: usize) -> std::result::Result<(), TransitionError> {
        self.control.try_request_park(vcpu_id)?;
        // Cooperative-only ablation: skip queueing
        // the forced-preempt IPI so the guest only receives the cooperative
        // `ParkRequest` command.
        // See `docs/reference/cooperative-only-ablation.md` §3.1.
        #[cfg(not(feature = "cooperative-only"))]
        self.forced_preemption.request(vcpu_id);
        self.signal_vcpu_thread(vcpu_id);
        Ok(())
    }

    /// Publish a reclaim request and arm guest injection without selecting
    /// how the current owner is interrupted. The dataplane must follow with
    /// the selected backend's notification mechanism.
    pub(crate) fn publish_forced_park(
        &self,
        vcpu_id: usize,
    ) -> std::result::Result<(), TransitionError> {
        self.control.try_request_park(vcpu_id)?;
        #[cfg(not(feature = "cooperative-only"))]
        self.forced_preemption.request(vcpu_id);
        Ok(())
    }

    pub(crate) fn publish_forced_park_superseding_activate(
        &self,
        vcpu_id: usize,
    ) -> std::result::Result<SupersedeParkResult, TransitionError> {
        let result = self.control.supersede_pending_activate_with_park(vcpu_id)?;
        if result == SupersedeParkResult::LateParkAckAccepted {
            return Ok(result);
        }
        #[cfg(not(feature = "cooperative-only"))]
        self.forced_preemption.request(vcpu_id);
        Ok(result)
    }

    pub(crate) fn queue_forced_preempt(&self, vcpu_id: usize) -> bool {
        if vcpu_id >= self.vcpu_tids.len() {
            return false;
        }
        #[cfg(not(feature = "cooperative-only"))]
        {
            self.forced_preemption.request(vcpu_id);
            true
        }
        #[cfg(feature = "cooperative-only")]
        {
            false
        }
    }

    /// Queue forced guest preemption and wake the remembered vCPU host thread.
    /// Production kFlux callers use [`Self::queue_forced_preempt`] followed by
    /// the dataplane's core-addressed notification.
    pub fn request_forced_preempt(&self, vcpu_id: usize) -> bool {
        if vcpu_id >= self.vcpu_tids.len() {
            return false;
        }
        #[cfg(not(feature = "cooperative-only"))]
        {
            self.forced_preemption.request(vcpu_id);
            self.signal_vcpu_thread(vcpu_id);
            true
        }
        #[cfg(feature = "cooperative-only")]
        {
            false
        }
    }

    pub(crate) fn clear_forced_preempt(&self, vcpu_id: usize) {
        self.forced_preemption.clear(vcpu_id);
    }

    /// Ask the vCPU's thread to leave the guest and wait for a wake. Takes
    /// effect at its next VM exit, so follow it with an interrupt.
    pub(crate) fn request_stop(&self, vcpu_id: usize) {
        self.forced_preemption.request_stop(vcpu_id);
    }

    pub(crate) fn clear_stop(&self, vcpu_id: usize) {
        self.forced_preemption.clear_stop(vcpu_id);
    }

    /// Request shutdown of all vCPU threads.
    pub fn request_shutdown(&mut self) {
        self.shutdown.store(true, Ordering::Release);
        for gate in &self.cold_admission_gates {
            gate.abort();
        }
    }

    fn join_vcpu_threads(&mut self) {
        for handle in self.vcpu_handles.drain(..) {
            let _ = handle.join();
        }
    }

    fn persistent_threads_all_parked(&self) -> bool {
        self.persistent_threads
            .iter()
            .all(|thread| thread.is_parked())
    }

    /// Whether the thread is gone, or is one of a warm shell and does nothing any more.
    fn vcpu_thread_has_ended(&self, vcpu_id: usize) -> bool {
        match self.persistent_threads.get(vcpu_id) {
            Some(thread) => thread.is_parked(),
            None => self
                .vcpu_handles
                .get(vcpu_id)
                .is_none_or(std::thread::JoinHandle::is_finished),
        }
    }

    pub fn try_reap_vcpu_threads(&mut self) -> bool {
        if self.warm_origin && !self.persistent_threads.is_empty() {
            return self.persistent_threads_all_parked();
        }

        if self
            .vcpu_handles
            .iter()
            .all(std::thread::JoinHandle::is_finished)
        {
            self.join_vcpu_threads();
            return true;
        }
        false
    }

    /// Ask the vCPU threads that are left to exit, without waiting for them.
    ///
    /// Call this until they are gone: a signal that lands just before `KVM_RUN` does not
    /// interrupt it.
    pub(crate) fn nudge_shutdown(&mut self) {
        if self
            .last_shutdown_nudge
            .is_some_and(|at| at.elapsed() < SHUTDOWN_NUDGE_INTERVAL)
        {
            return;
        }
        let started_at = *self.shutdown_started_at.get_or_insert_with(Instant::now);
        self.last_shutdown_nudge = Some(Instant::now());
        self.shutdown_nudges = self.shutdown_nudges.wrapping_add(1);
        self.request_shutdown();
        self.nudge_vcpu_threads_for_shutdown();
        if self
            .shutdown_nudges
            .is_multiple_of(shutdown_snapshot_interval_loops())
        {
            self.log_shutdown_wait_snapshot(self.shutdown_nudges, started_at);
        }
    }

    /// Start fault shutdown without blocking the dataplane thread on joins.
    pub fn quarantine(&mut self) {
        self.request_shutdown();
        self.nudge_vcpu_threads_for_shutdown();
        info!(vm_id = self.id, "VM entered fault shutdown");
    }

    pub fn mark_faulted(&mut self, fault: VmFaultInfo) {
        self.fault = Some(fault);
        self.set_status(VmStatus::Faulted);
        // A faulted VM is no longer eligible for needer-warmup accounting.
        // Clearing here also keeps the invariant "running_since is Some iff
        // status == Running".
        self.running_since = None;
    }

    /// Whether this VM, which shuts down, needs no core any more.
    ///
    /// Its vCPU threads have ended, except those in a system call that lost their core
    /// during it. These can only end after that call, which can take any time. The VM must
    /// stay in memory until [`Self::try_reap_vcpu_threads`] succeeds.
    pub(crate) fn has_left_its_cores(&self) -> bool {
        let num_threads = self.vcpu_handles.len().max(self.persistent_threads.len());
        (0..num_threads).all(|vcpu_id| {
            self.vcpu_thread_has_ended(vcpu_id)
                || self.control.vcpu_state(vcpu_id) == VcpuState::Detached
        })
    }

    /// Record that the VM has stopped.
    pub(crate) fn mark_stopped(&mut self) {
        self.set_status(VmStatus::Stopped);
        // Some only while the VM runs. A VM that starts again gets a new warm-up.
        self.running_since = None;
    }

    /// Stop the VM and wait until all its vCPU threads have ended.
    pub fn wait_shutdown(&mut self) {
        self.request_shutdown();
        while !self.try_reap_vcpu_threads() {
            self.nudge_shutdown();
            std::thread::sleep(SHUTDOWN_NUDGE_INTERVAL);
        }
        self.mark_stopped();
        info!(vm_id = self.id, "VM stopped");
    }

    /// Get a snapshot of VM info for API responses.
    pub fn info(&self) -> VmInfo {
        VmInfo {
            id: self.id,
            uuid: self.uuid,
            name: self.name.clone(),
            labels: self.labels.clone(),
            status: self.status,
            priority: self.priority,
            guaranteed_cores: self.scheduling.guaranteed_cores,
            spinning_vcpus: self.config.spinning_vcpus,
            time_slice_us: self.time_slice.map_or(0, |slice| slice.as_micros() as u64),
            max_cores: self.config.num_vcpus,
            effective_max_cores: self.effective_max_cores(),
            allowed_cores: self.allowed_core_list(),
            num_vcpus: self.config.num_vcpus,
            memory_mb: (self.config.memory_size / (1024 * 1024)) as usize,
            elf_path: self.elf_path.clone(),
            packet_same_core_resume_enabled: self.packet_same_core_resume_enabled,
            packet_same_core_resume_attempts: self
                .packet_same_core_resume_attempts
                .load(Ordering::Acquire),
            packet_same_core_resume_taken: self
                .packet_same_core_resume_taken
                .load(Ordering::Acquire),
            packet_same_core_resume_missed: self
                .packet_same_core_resume_missed
                .load(Ordering::Acquire),
            forced_preemption: self.forced_preemption.stats(),
            fault: self.fault.clone(),
            ending: (self.status == VmStatus::Stopped).then(|| {
                self.ending
                    .get()
                    .cloned()
                    .unwrap_or_else(|| VmEnding::Crashed {
                        message: "a vCPU could not go on; Fluxion's log has the reason".to_string(),
                    })
            }),
        }
    }

    pub fn scheduling(&self) -> VmSchedulingConfig {
        self.scheduling
    }

    pub(crate) fn allows_core(&self, core_id: usize) -> bool {
        match self.allowed_cores.as_ref() {
            Some(allowed) => core_id < allowed.len() && allowed.contains(core_id),
            None => true,
        }
    }

    pub(crate) fn allowed_core_list(&self) -> Option<Vec<usize>> {
        self.allowed_cores
            .as_ref()
            .map(|allowed| allowed.ones().collect())
    }

    pub(crate) fn effective_max_cores(&self) -> usize {
        let placement_cap = self
            .allowed_cores
            .as_ref()
            .map(|allowed| allowed.count_ones(..))
            .unwrap_or(self.config.num_vcpus);
        self.config.num_vcpus.min(placement_cap)
    }

    #[cfg(any(test, feature = "testing"))]
    #[doc(hidden)]
    pub fn test_push_vcpu_handle(&mut self, handle: JoinHandle<()>) {
        self.vcpu_handles.push(handle);
    }

    #[cfg(any(test, feature = "testing"))]
    #[doc(hidden)]
    pub fn test_wake_outcomes(&self, vcpu_id: usize) -> Vec<ExplicitWakeOutcome> {
        self.explicit_wake_trace
            .lock()
            .expect("explicit wake trace mutex poisoned")
            .get(vcpu_id)
            .cloned()
            .unwrap_or_default()
    }

    #[cfg(any(test, feature = "testing"))]
    #[doc(hidden)]
    pub fn test_configure_pre_park_gate(enabled: bool) {
        PRE_PARK_GATE.configure(enabled);
    }

    #[cfg(any(test, feature = "testing"))]
    #[doc(hidden)]
    pub fn test_wait_for_pre_park_gate_entry(timeout: Duration) -> bool {
        PRE_PARK_GATE.wait_for_entry(timeout)
    }

    #[cfg(any(test, feature = "testing"))]
    #[doc(hidden)]
    pub fn test_release_pre_park_gate() {
        PRE_PARK_GATE.release();
    }

    #[cfg(any(test, feature = "testing"))]
    #[doc(hidden)]
    pub fn test_configure_pre_kvm_run_gate(enabled: bool) {
        PRE_KVM_RUN_GATE.configure(enabled);
    }

    #[cfg(any(test, feature = "testing"))]
    #[doc(hidden)]
    pub fn test_wait_for_pre_kvm_run_gate_entry(timeout: Duration) -> bool {
        PRE_KVM_RUN_GATE.wait_for_entry(timeout)
    }

    #[cfg(any(test, feature = "testing"))]
    #[doc(hidden)]
    pub fn test_release_pre_kvm_run_gate() {
        PRE_KVM_RUN_GATE.release();
    }

    /// What a vCPU's thread does before it enters the guest.
    #[cfg(any(test, feature = "testing"))]
    #[doc(hidden)]
    pub fn test_take_stop(&self, vcpu_id: usize) -> bool {
        self.forced_preemption.take_stop(vcpu_id)
    }

    #[cfg(any(test, feature = "testing"))]
    #[doc(hidden)]
    pub fn test_configure_host_wait_gate(enabled: bool) {
        HOST_WAIT_GATE.configure(enabled);
    }

    #[cfg(any(test, feature = "testing"))]
    #[doc(hidden)]
    pub fn test_wait_for_host_wait_gate_entry(timeout: Duration) -> bool {
        HOST_WAIT_GATE.wait_for_entry(timeout)
    }

    #[cfg(any(test, feature = "testing"))]
    #[doc(hidden)]
    pub fn test_release_host_wait_gate() {
        HOST_WAIT_GATE.release();
    }

    #[cfg(any(test, feature = "testing"))]
    #[doc(hidden)]
    pub fn test_configure_shutdown_snapshot_interval(interval_loops: Option<u32>) {
        let raw = match interval_loops {
            Some(loops) => {
                assert!(loops > 0, "shutdown snapshot interval must be positive");
                loops
            }
            None => 0,
        };
        shutdown_snapshot_interval_override().store(raw, Ordering::Relaxed);
    }

    #[cfg(any(test, feature = "testing"))]
    #[doc(hidden)]
    pub fn test_suppress_shutdown_nudges(&self, count: u32) {
        self.shutdown_nudge_suppressions
            .store(count, Ordering::Release);
    }

    #[cfg(any(test, feature = "testing"))]
    #[doc(hidden)]
    pub fn test_wake_dormant_persistent_vcpu(&self, vcpu_id: usize, core_id: usize) -> bool {
        self.wake_dormant_persistent_vcpu(vcpu_id, core_id)
    }

    #[cfg(any(test, feature = "testing"))]
    #[doc(hidden)]
    pub fn test_persistent_shared_state_ready(&self, vcpu_id: usize) -> bool {
        self.persistent_threads
            .get(vcpu_id)
            .is_some_and(|thread| thread.shared_state.lock().unwrap().is_some())
    }

    #[cfg(any(test, feature = "testing"))]
    #[doc(hidden)]
    pub fn test_persistent_wake_generation(&self, vcpu_id: usize) -> Option<u64> {
        self.persistent_threads
            .get(vcpu_id)
            .map(|thread| thread.wake_generation.load(Ordering::Acquire))
    }
}

impl Drop for ManagedVm {
    fn drop(&mut self) {
        // Its threads use the memory of the VM.
        if matches!(self.status, VmStatus::Running | VmStatus::Faulted)
            || !self.try_reap_vcpu_threads()
        {
            self.wait_shutdown();
        }
    }
}

fn configured_vcpu_thread_stack_size() -> Option<usize> {
    let Ok(raw) = std::env::var(VCPU_THREAD_STACK_KB_ENV) else {
        return Some(DEFAULT_VCPU_THREAD_STACK_SIZE_BYTES);
    };
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return Some(DEFAULT_VCPU_THREAD_STACK_SIZE_BYTES);
    }
    if trimmed == "0" {
        return None;
    }
    match trimmed.parse::<usize>() {
        Ok(kib) => match kib.checked_mul(1024) {
            Some(bytes) => Some(bytes),
            None => {
                warn!(
                    env = VCPU_THREAD_STACK_KB_ENV,
                    value = %raw,
                    "ignoring oversized vCPU thread stack size"
                );
                Some(DEFAULT_VCPU_THREAD_STACK_SIZE_BYTES)
            }
        },
        Err(_) => {
            warn!(
                env = VCPU_THREAD_STACK_KB_ENV,
                value = %raw,
                "ignoring invalid vCPU thread stack size"
            );
            Some(DEFAULT_VCPU_THREAD_STACK_SIZE_BYTES)
        }
    }
}

fn cold_birth_affinity_eligible(num_vcpus: usize, startup_affinity_cores: &[usize]) -> bool {
    num_vcpus >= COLD_BIRTH_AFFINITY_MIN_VCPUS && !startup_affinity_cores.is_empty()
}

#[cfg(test)]
mod tests {
    use super::*;
    use hyperflux_common::ControlStatus;
    use hyperflux_common::control::{CONTROL_BLOCK_SIZE, VcpuControlBlock};
    use hyperflux_vmm::net_backend::NetBackend;
    use hyperflux_vmm::vm::VmNetConfig;

    struct AlignedMemory {
        ptr: *mut u8,
        layout: std::alloc::Layout,
    }

    impl AlignedMemory {
        fn new(size: usize) -> Self {
            let layout = std::alloc::Layout::from_size_align(size, 64).expect("aligned layout");
            let ptr = unsafe { std::alloc::alloc_zeroed(layout) };
            assert!(!ptr.is_null(), "failed to allocate aligned test memory");
            Self { ptr, layout }
        }

        fn as_mut_ptr(&mut self) -> *mut u8 {
            self.ptr
        }

        fn len(&self) -> usize {
            self.layout.size()
        }
    }

    impl Drop for AlignedMemory {
        fn drop(&mut self) {
            unsafe {
                std::alloc::dealloc(self.ptr, self.layout);
            }
        }
    }

    fn packet_net_memory(packet_lanes: u16) -> AlignedMemory {
        AlignedMemory::new(hyperflux_common::net_region_size_for_lanes(packet_lanes) as usize)
    }

    struct TestControlPlane {
        _memory: AlignedMemory,
        control: ControlPlane,
    }

    fn test_control_plane() -> TestControlPlane {
        let mut memory = AlignedMemory::new(0x20_0000);
        let control = ControlPlane::new(1, memory.as_mut_ptr());
        TestControlPlane {
            _memory: memory,
            control,
        }
    }

    fn write_guest_status(fixture: &TestControlPlane, vcpu_id: usize, status: ControlStatus) {
        unsafe {
            let block_ptr = fixture
                ._memory
                .ptr
                .add(CONTROL_PLANE_BASE as usize + vcpu_id * CONTROL_BLOCK_SIZE)
                as *mut VcpuControlBlock;
            std::ptr::write_volatile(std::ptr::addr_of_mut!((*block_ptr).status), status as u8);
        }
    }

    #[test]
    fn last_panic_message_takes_the_end_of_the_output() {
        assert_eq!(last_panic_message(b"no panic\n"), "");
        assert_eq!(
            last_panic_message(b"PANIC: first\nPANIC: second\nline two\n"),
            "second\nline two"
        );
        let mut long = vec![b'x'; 5000];
        long.extend_from_slice(b"\nPANIC: \xff!\n");
        assert_eq!(last_panic_message(&long), "\u{fffd}!");
    }

    #[test]
    fn cold_birth_affinity_uses_helper_only_for_wide_vms() {
        assert!(
            !cold_birth_affinity_eligible(1, &[2, 3, 4]),
            "single-vCPU cold starts should avoid helper handoff"
        );
        assert!(
            !cold_birth_affinity_eligible(COLD_BIRTH_AFFINITY_MIN_VCPUS - 1, &[2, 3, 4]),
            "sub-threshold cold starts should use the local spawn path"
        );
        assert!(
            !cold_birth_affinity_eligible(COLD_BIRTH_AFFINITY_MIN_VCPUS, &[]),
            "helper path requires a concrete startup affinity mask"
        );
        assert!(
            cold_birth_affinity_eligible(COLD_BIRTH_AFFINITY_MIN_VCPUS, &[2, 3, 4]),
            "8+ vCPU cold starts should use helper birth affinity"
        );
    }

    #[test]
    fn explicit_wake_completion_detects_sequence_advance() {
        let fixture = test_control_plane();
        let observed_seq = fixture.control.wake_completion_seq(0);

        assert!(!ManagedVm::explicit_wake_already_completed(
            &fixture.control,
            0,
            observed_seq
        ));

        fixture
            .control
            .publish_wake_on_core(0, 3)
            .expect("publish staged wake");

        assert!(ManagedVm::explicit_wake_already_completed(
            &fixture.control,
            0,
            observed_seq
        ));
    }

    #[test]
    fn explicit_wake_completion_treats_active_state_as_complete() {
        let fixture = test_control_plane();
        fixture
            .control
            .publish_wake_on_core(0, 3)
            .expect("publish staged wake");
        let observed_seq = fixture.control.wake_completion_seq(0);

        assert!(ManagedVm::explicit_wake_already_completed(
            &fixture.control,
            0,
            observed_seq
        ));
    }

    #[test]
    fn explicit_wake_completion_remains_false_for_quiesced_same_epoch() {
        let fixture = test_control_plane();
        fixture
            .control
            .publish_wake_on_core(0, 3)
            .expect("publish staged wake");
        fixture
            .control
            .handle_guest_status(0, ControlStatus::Running)
            .expect("guest observes activate command");
        fixture
            .control
            .handle_guest_status(0, ControlStatus::Yield)
            .expect("guest yields");
        let observed_seq = fixture.control.wake_completion_seq(0);

        assert!(!ManagedVm::explicit_wake_already_completed(
            &fixture.control,
            0,
            observed_seq
        ));
    }

    #[test]
    fn forced_preempt_delivery_requires_coherent_control_state() {
        let fixture = test_control_plane();

        fixture
            .control
            .publish_wake_on_core(0, 3)
            .expect("publish initial wake");
        assert_eq!(fixture.control.check_command(0), ControlCommand::Activate);
        assert!(
            fixture.control.try_request_park(0).is_err(),
            "forced park must not overwrite an unconsumed Activate from a fresh wake"
        );
        assert!(
            !ManagedVm::forced_preempt_delivery_is_coherent(&fixture.control, 0),
            "freshly activated vCPU is not a forced-preempt injection point"
        );

        fixture
            .control
            .handle_guest_status(0, ControlStatus::Running)
            .expect("guest enters running state");
        write_guest_status(&fixture, 0, ControlStatus::Running);

        assert!(ManagedVm::forced_preempt_delivery_is_coherent(
            &fixture.control,
            0
        ));

        fixture.control.try_request_park(0).expect("request park");
        assert!(ManagedVm::forced_preempt_delivery_is_coherent(
            &fixture.control,
            0
        ));

        fixture
            .control
            .handle_guest_status(0, ControlStatus::ParkAck)
            .expect("guest parks");
        assert!(
            !ManagedVm::forced_preempt_delivery_is_coherent(&fixture.control, 0),
            "explicit wake boundaries are not forced-preempt injection points"
        );
    }

    #[test]
    fn a_host_call_goes_on_only_with_a_core() {
        let fixture = test_control_plane();
        let control = &fixture.control;
        let forced_preemption = ForcedPreemption::new(1);
        let pauses = std::cell::Cell::new(0);
        let shutdown = AtomicBool::new(false);
        let run_on = |core| {
            control.publish_wake_on_core(0, core).expect("wake");
            control
                .handle_guest_status(0, ControlStatus::Running)
                .expect("guest runs");
        };
        run_on(3);

        // The dataplane gives the vCPU a core while the call pauses.
        let mut wait_for_wake = |observed_seq| {
            assert_eq!(control.vcpu_state(0), VcpuState::Stopped);
            assert_eq!(control.wake_completion_seq(0), observed_seq);
            pauses.set(pauses.get() + 1);
            if shutdown.load(Ordering::Acquire) {
                return false;
            }
            run_on(4);
            true
        };
        let mut call = PreemptibleCall {
            vcpu_id: 0,
            control,
            shutdown: &shutdown,
            forced_preemption: &forced_preemption,
            wait_for_wake: &mut wait_for_wake,
        };
        let long_wait = Duration::from_millis(1);

        call.wait(&mut || std::thread::sleep(long_wait)).unwrap();
        call.step().unwrap();
        forced_preemption.request(0);
        call.step().unwrap();
        assert_eq!(pauses.get(), 0, "the core did not have to go");

        control.try_request_park(0).expect("request park");
        call.step().unwrap();
        assert_eq!(pauses.get(), 1);
        assert!(!forced_preemption.is_pending(0));
        assert_eq!(control.vcpu_state(0), VcpuState::Active(4));

        forced_preemption.request_stop(0);
        call.step().unwrap();
        assert_eq!(pauses.get(), 2);
        call.step().unwrap();
        assert_eq!(pauses.get(), 2, "a request counts once");

        let mut lose_core = || {
            std::thread::sleep(long_wait);
            assert!(control.detach_during_host_wait(0, 4));
        };
        call.wait(&mut lose_core).unwrap();
        assert_eq!(pauses.get(), 3);
        assert_eq!(control.vcpu_state(0), VcpuState::Active(4));

        shutdown.store(true, Ordering::Release);
        assert!(call.step().is_err(), "a VM that ends does not finish it");
        assert!(call.wait(&mut || ()).is_err());
        assert_eq!(pauses.get(), 3);
        assert!(call.wait(&mut lose_core).is_err());
        assert_eq!(control.vcpu_state(0), VcpuState::Stopped);
    }

    #[test]
    fn packet_same_core_resume_reactivates_yielded_lane_with_rx_pressure() {
        let fixture = test_control_plane();
        fixture
            .control
            .publish_wake_on_core(0, 3)
            .expect("publish staged wake");
        fixture
            .control
            .handle_guest_status(0, ControlStatus::Running)
            .expect("guest observes activate command");
        fixture
            .control
            .handle_guest_status(0, ControlStatus::Yield)
            .expect("guest yields");

        let mut net_memory = packet_net_memory(1);
        let net = Arc::new(std::sync::Mutex::new(
            NetBackend::new_with_config_and_vcpus(
                net_memory.as_mut_ptr(),
                net_memory.len() as u64,
                VmNetConfig::packet(0x0a00_0002, 0xffff_ff00, 0, [2, 0, 0, 0, 0, 2]),
                1,
            ),
        ));
        {
            let frame = [0u8; 64];
            let mut backend = net.lock().expect("packet backend lock");
            let stats = backend.push_packet_rx_batch_to_lane(0, [frame.as_slice()]);
            assert_eq!(stats.delivered_frames, 1);
        }

        let attempts = AtomicU64::new(0);
        let taken = AtomicU64::new(0);
        let missed = AtomicU64::new(0);
        let mut cache = PacketYieldResumeProgressCache::default();

        assert!(ManagedVm::try_same_core_packet_resume(
            0,
            &fixture.control,
            &net,
            &mut cache,
            &attempts,
            &taken,
            &missed,
            true,
            0,
            None,
        ));

        assert!(matches!(
            fixture.control.vcpu_state(0),
            VcpuState::Active(_)
        ));
        assert_eq!(attempts.load(Ordering::Acquire), 1);
        assert_eq!(taken.load(Ordering::Acquire), 1);
        assert_eq!(missed.load(Ordering::Acquire), 0);
    }

    /// The affinity backend may give the core away as soon as the vCPU yields,
    /// so the vCPU must wait for a wake even when packets are queued for it.
    #[test]
    fn affinity_vcpu_with_queued_packets_waits_for_a_wake() {
        let TestControlPlane { _memory, control } = test_control_plane();
        let control = Arc::new(control);
        control
            .publish_wake_on_core(0, 3)
            .expect("publish staged wake");
        control
            .handle_guest_status(0, ControlStatus::Running)
            .expect("guest observes activate command");
        let observed_seq = control.wake_completion_seq(0);
        control
            .handle_guest_status(0, ControlStatus::Yield)
            .expect("guest yields");

        let mut net_memory = packet_net_memory(1);
        let net = Arc::new(std::sync::Mutex::new(
            NetBackend::new_with_config_and_vcpus(
                net_memory.as_mut_ptr(),
                net_memory.len() as u64,
                VmNetConfig::packet(0x0a00_0002, 0xffff_ff00, 0, [2, 0, 0, 0, 0, 2]),
                1,
            ),
        ));
        let frame = [0u8; 64];
        let stats = net
            .lock()
            .expect("packet backend lock")
            .push_packet_rx_batch_to_lane(0, [frame.as_slice()]);
        assert_eq!(stats.delivered_frames, 1);

        // Nothing wakes the vCPU, so the wait ends only through shutdown.
        let woke = ManagedVm::wait_for_explicit_wake(
            0,
            0,
            observed_seq,
            &Arc::new(AtomicBool::new(true)),
            &control,
            None,
            &new_explicit_wake_trace(1),
            &net,
            &mut PacketYieldResumeProgressCache::default(),
            &AtomicU64::new(0),
            &AtomicU64::new(0),
            &AtomicU64::new(0),
            true,
            None,
            &AtomicBool::new(false),
        );

        assert!(!woke);
        assert_eq!(control.vcpu_state(0), VcpuState::Yielded);
    }

    #[test]
    fn packet_same_core_resume_reports_dataplane_event() {
        let fixture = test_control_plane();
        fixture
            .control
            .publish_wake_on_core(0, 3)
            .expect("publish staged wake");
        fixture
            .control
            .handle_guest_status(0, ControlStatus::Running)
            .expect("guest observes activate command");
        fixture
            .control
            .handle_guest_status(0, ControlStatus::Yield)
            .expect("guest yields");

        let mut net_memory = packet_net_memory(1);
        let net = Arc::new(std::sync::Mutex::new(
            NetBackend::new_with_config_and_vcpus(
                net_memory.as_mut_ptr(),
                net_memory.len() as u64,
                VmNetConfig::packet(0x0a00_0002, 0xffff_ff00, 0, [2, 0, 0, 0, 0, 2]),
                1,
            ),
        ));
        {
            let frame = [0u8; 64];
            let mut backend = net.lock().expect("packet backend lock");
            let stats = backend.push_packet_rx_batch_to_lane(0, [frame.as_slice()]);
            assert_eq!(stats.delivered_frames, 1);
        }

        let (tx, rx) = mpsc::channel();
        let attempts = AtomicU64::new(0);
        let taken = AtomicU64::new(0);
        let missed = AtomicU64::new(0);
        let mut cache = PacketYieldResumeProgressCache::default();

        assert!(ManagedVm::try_same_core_packet_resume(
            0,
            &fixture.control,
            &net,
            &mut cache,
            &attempts,
            &taken,
            &missed,
            true,
            42,
            Some(&tx),
        ));

        let event = rx.try_recv().expect("same-core resume event");
        assert_eq!(event.vm_id, 42);
        assert_eq!(event.vcpu_id, 0);
        assert!(matches!(
            fixture.control.vcpu_state(0),
            VcpuState::Active(core_id) if core_id == event.core_id
        ));
    }

    #[test]
    fn packet_same_core_resume_ignores_pressure_owned_by_active_sibling() {
        let mut control_memory = AlignedMemory::new(0x20_0000);
        let control = ControlPlane::new(3, control_memory.as_mut_ptr());
        control
            .publish_wake_on_core(0, 3)
            .expect("publish staged wake for yielded vCPU");
        control
            .handle_guest_status(0, ControlStatus::Running)
            .expect("yielded vCPU observes activate command");
        control
            .handle_guest_status(0, ControlStatus::Yield)
            .expect("vCPU yields");
        control
            .publish_wake_on_core(2, 5)
            .expect("publish staged wake for active sibling");
        control
            .handle_guest_status(2, ControlStatus::Running)
            .expect("active sibling observes activate command");

        let mut net_memory = packet_net_memory(3);
        let net = Arc::new(std::sync::Mutex::new(
            NetBackend::new_with_config_and_vcpus(
                net_memory.as_mut_ptr(),
                net_memory.len() as u64,
                VmNetConfig::packet(0x0a00_0002, 0xffff_ff00, 0, [2, 0, 0, 0, 0, 2]),
                3,
            ),
        ));
        {
            let frame = [0u8; 64];
            let mut backend = net.lock().expect("packet backend lock");
            let stats = backend.push_packet_rx_batch_to_lane(0, [frame.as_slice()]);
            assert_eq!(stats.delivered_frames, 1);
        }

        let attempts = AtomicU64::new(0);
        let taken = AtomicU64::new(0);
        let missed = AtomicU64::new(0);
        let mut cache = PacketYieldResumeProgressCache::default();

        assert!(!ManagedVm::try_same_core_packet_resume(
            0, &control, &net, &mut cache, &attempts, &taken, &missed, true, 0, None,
        ));

        assert!(matches!(control.vcpu_state(0), VcpuState::Yielded));
        assert_eq!(attempts.load(Ordering::Acquire), 0);
        assert_eq!(taken.load(Ordering::Acquire), 0);
        assert_eq!(missed.load(Ordering::Acquire), 0);
    }

    #[test]
    fn packet_same_core_resume_ignores_unrelated_lane_progress() {
        let mut control_memory = AlignedMemory::new(0x20_0000);
        let control = ControlPlane::new(2, control_memory.as_mut_ptr());
        control
            .publish_wake_on_core(0, 3)
            .expect("publish staged wake for yielded vCPU");
        control
            .handle_guest_status(0, ControlStatus::Running)
            .expect("yielded vCPU observes activate command");
        control
            .handle_guest_status(0, ControlStatus::Yield)
            .expect("vCPU yields");

        let mut net_memory = packet_net_memory(2);
        let net = Arc::new(std::sync::Mutex::new(
            NetBackend::new_with_config_and_vcpus(
                net_memory.as_mut_ptr(),
                net_memory.len() as u64,
                VmNetConfig::packet(0x0a00_0002, 0xffff_ff00, 0, [2, 0, 0, 0, 0, 2]),
                2,
            ),
        ));
        let attempts = AtomicU64::new(0);
        let taken = AtomicU64::new(0);
        let missed = AtomicU64::new(0);
        let mut cache = PacketYieldResumeProgressCache::default();

        assert!(!ManagedVm::try_same_core_packet_resume(
            0, &control, &net, &mut cache, &attempts, &taken, &missed, true, 0, None,
        ));
        assert!(control.publish_runtime_progress_to_lane(
            hyperflux_common::RUNTIME_PROGRESS_SOURCE_PACKET_RX,
            Some(1),
        ));
        assert!(!ManagedVm::try_same_core_packet_resume(
            0, &control, &net, &mut cache, &attempts, &taken, &missed, true, 0, None,
        ));

        assert!(matches!(control.vcpu_state(0), VcpuState::Yielded));
        assert_eq!(attempts.load(Ordering::Acquire), 0);
        assert_eq!(taken.load(Ordering::Acquire), 0);
        assert_eq!(missed.load(Ordering::Acquire), 0);
    }
}
