//! Multi-VM Core Reallocation Orchestrator
//!
//! Implements a polling loop that reads per-vCPU metrics from shared memory,
//! identifies VMs with surplus/deficit cores, and executes core reallocations
//! via the kFlux kernel module.
//!
//! This mirrors Caladan's iokernel dataplane:
//! - Runs on a dedicated core
//! - Polls shared memory at ~5–50μs intervals
//! - Makes queue-delay-driven allocation decisions
//! - Actuates via kFlux shared memory (no syscalls in the hot path)

use std::cell::RefCell;
use std::cmp::Ordering;
use std::collections::HashMap;
use std::fmt;
use std::str::FromStr;
use std::time::{Duration, Instant};

use crate::control::{ControlPlane, VcpuState};

/// Static priority classes for host-side scheduling decisions.
///
/// This mirrors Caladan's latency-critical vs best-effort distinction and
/// stays entirely on the host side; it does not change the guest ABI.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum VmPriorityClass {
    #[serde(alias = "lc")]
    LatencyCritical,
    #[default]
    #[serde(alias = "be")]
    BestEffort,
}

impl VmPriorityClass {
    pub fn grant_rank(self) -> u8 {
        match self {
            Self::LatencyCritical => 1,
            Self::BestEffort => 0,
        }
    }

    fn donor_rank(self) -> u8 {
        match self {
            Self::BestEffort => 0,
            Self::LatencyCritical => 1,
        }
    }

    pub fn can_preempt(self, donor: Self) -> bool {
        !matches!((self, donor), (Self::BestEffort, Self::LatencyCritical))
    }
}

impl fmt::Display for VmPriorityClass {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let value = match self {
            Self::LatencyCritical => "latency_critical",
            Self::BestEffort => "best_effort",
        };
        f.write_str(value)
    }
}

impl FromStr for VmPriorityClass {
    type Err = String;

    fn from_str(value: &str) -> Result<Self, Self::Err> {
        match value {
            "latency_critical" | "lc" => Ok(Self::LatencyCritical),
            "best_effort" | "be" => Ok(Self::BestEffort),
            _ => Err(format!("invalid VM priority class '{value}'")),
        }
    }
}

/// Selects which published queue-delay signal the policy engine consumes.
///
/// Introduced with the oldest-ready-TSC primitive (see
/// `queue_delay_ns_oldest`). Both signals are
/// published unconditionally by the guest and aggregated unconditionally on
/// the host; this enum only toggles which one the policy entry points
/// (`needs_cores`, `can_donate`, `grant_pressure_ns`) read.
///
/// `Avg` is the legacy `VmMetrics::avg_queue_delay_ns` derived from FluxOS
/// `metric_snapshot`; it averages across runnable threads and dilutes
/// single-worker head-of-queue pressure. `OldestReadyMax` is the new
/// `VmMetrics::max_queue_delay_ns` derived from per-vCPU `oldest_ready_tsc`
/// with MAX aggregation across active vCPUs. Default is `OldestReadyMax`;
/// the `Avg` variant is kept as an A/B bridge and will be dropped at the
/// next ABI bump.
#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum QueueDelaySignal {
    /// Legacy averaged signal. Kept for A/B comparison only.
    Avg,
    /// New default: MAX across active vCPUs of per-vCPU oldest-ready TSC delay.
    OldestReadyMax,
}

impl Default for QueueDelaySignal {
    fn default() -> Self {
        Self::OldestReadyMax
    }
}

/// Host-side scheduling contract for a VM.
///
/// This is not guest ABI. It is purely provider-controlled scheduling policy.
/// The elastic ceiling (max active cores) is always equal to `num_vcpus` and
/// is NOT stored here — it lives in `VmConfig::num_vcpus`.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct VmSchedulingConfig {
    pub guaranteed_cores: usize,
    pub initial_cores: usize,
}

/// Policy configuration for the orchestrator.
#[derive(Debug, Clone)]
pub struct OrchestratorConfig {
    /// Poll interval for checking metrics (microseconds).
    /// Lower = more responsive but higher CPU cost.
    pub poll_interval_us: u64,

    /// Queue delay threshold (ns) above which a VM needs more cores.
    /// When a vCPU's queue_delay_ns exceeds this, it's a "needer".
    pub queue_delay_grant_threshold_ns: u64,

    /// Queue delay threshold (ns) below which a VM can donate cores.
    /// When all vCPUs of a VM have queue_delay_ns below this, it's a "donor".
    pub queue_delay_reclaim_threshold_ns: u64,

    /// Minimum time a core must be held before it can be preempted.
    /// Prevents thrashing (hysteresis).
    pub min_hold_time: Duration,

    /// Minimum number of cores a VM must retain (never preempt below this).
    pub min_cores_per_vm: usize,

    /// Maximum number of cores a VM can hold.
    pub active_core_limit: usize,

    /// Grace period after a VM transitions to Running during which it is NOT
    /// eligible to be selected as a needer. Suppresses boot-transient harvests
    /// that would otherwise fire on the first policy tick after guest admit.
    /// Default chosen to cover observed ~1 s boot pressure window with safety margin.
    pub needer_warmup_grace_ms: u64,

    /// Pair-level cooldown after a completed harvest or reclaim.
    ///
    /// After a (donor_vm, recipient_vm) pair completes a core transfer,
    /// that same directed pair is suppressed for `cooldown_ms` milliseconds
    /// to prevent oscillation when the needer's pressure dips briefly and
    /// then recovers. This is an additional hysteresis layer alongside the
    /// per-core `min_hold_time` guard — `min_hold_time` tracks individual
    /// core movements while this tracks the VM-pair relationship.
    ///
    /// Default `500` ms. Setting `= 0`
    /// disables pair-level cooldown entirely.
    pub cooldown_ms: u64,

    /// Which published queue-delay signal the policy engine consumes on the
    /// active-vCPU branch of `needs_cores` / `can_donate` / `grant_pressure_ns`.
    /// See [`QueueDelaySignal`]. Default is `OldestReadyMax`.
    pub queue_delay_signal: QueueDelaySignal,
}

impl Default for OrchestratorConfig {
    fn default() -> Self {
        Self {
            poll_interval_us: 10,
            queue_delay_grant_threshold_ns: 10_000,  // 10μs
            queue_delay_reclaim_threshold_ns: 1_000, // 1μs
            min_hold_time: Duration::from_micros(100),
            min_cores_per_vm: 0, // Protocol-based safety, no floor needed.
            // Actuation uses bounded_wait_park_ack + cancel_park
            // to ensure safe preemption (S3).
            // Host-side auto-wake detects stranded 0-core VMs (Caladan pattern).
            active_core_limit: 16,
            needer_warmup_grace_ms: 2000,
            // 500 ms suppresses oscillation when the
            // needer's pressure dips briefly after a harvest and recovers on
            // the next tick.
            cooldown_ms: 500,
            queue_delay_signal: QueueDelaySignal::OldestReadyMax,
        }
    }
}

/// Snapshot of a single vCPU's metrics, read from shared memory.
#[derive(Debug, Clone, Copy, Default, serde::Serialize)]
pub struct VcpuMetrics {
    pub vcpu_id: usize,
    pub state: VcpuState,
    pub core_id: Option<usize>,
    pub runqueue_depth: u32,
    pub queue_delay_ns: u64,
    pub inactive_queue_delay_ns: u64,
    pub yield_count: u64,
    pub steal_count: u64,
    /// Host-computed queue delay derived from the guest-published
    /// `oldest_ready_tsc` (raw guest TSC of the head-of-queue thread) via
    /// [`crate::metrics::vcpu_queue_delay_ns`]. Populated by
    /// [`Orchestrator::read_vm_metrics`]. Distinct from the legacy averaged
    /// `queue_delay_ns` so both signals can coexist during the A/B window.
    pub queue_delay_ns_oldest: u64,
}

/// Snapshot of an entire VM's metrics.
#[derive(Debug, Clone, serde::Serialize)]
pub struct VmMetrics {
    pub vm_id: usize,
    pub priority: VmPriorityClass,
    pub guaranteed_cores: usize,
    pub initial_cores: usize,
    /// Total vCPU count — the elastic ceiling for this VM.
    pub num_vcpus: usize,
    pub vcpus: Vec<VcpuMetrics>,
    pub active_core_count: usize,
    pub avg_queue_delay_ns: u64,
    /// MAX across active vCPUs of per-vCPU `queue_delay_ns_oldest`; the
    /// Caladan-style trigger fidelity signal (see
    /// [`QueueDelaySignal`]). Exposed via serde
    /// for observability in telemetry.
    pub max_queue_delay_ns: u64,
    pub max_inactive_queue_delay_ns: u64,
    pub total_runqueue_depth: u32,
    pub total_yield_count: u64,
    pub total_steal_count: u64,
    /// True when the VM is still within its needer-warmup grace window. Set by
    /// `read_vm_metrics` based on the ManagedVm's Running-transition timestamp.
    /// Orchestrator uses this to skip the VM from the needers set only.
    pub is_warming_up: bool,
}

impl VmMetrics {
    /// Compute aggregate metrics from per-vCPU data.
    pub fn from_vcpus(vm_id: usize, vcpus: Vec<VcpuMetrics>) -> Self {
        let num_vcpus = vcpus.len();
        Self::from_vcpus_with_priority_and_scheduling(
            vm_id,
            VmPriorityClass::BestEffort,
            VmSchedulingConfig::default(),
            num_vcpus,
            vcpus,
        )
    }

    /// Compute aggregate metrics from per-vCPU data with an explicit priority class.
    pub fn from_vcpus_with_priority(
        vm_id: usize,
        priority: VmPriorityClass,
        vcpus: Vec<VcpuMetrics>,
    ) -> Self {
        let num_vcpus = vcpus.len();
        Self::from_vcpus_with_priority_and_scheduling(
            vm_id,
            priority,
            VmSchedulingConfig::default(),
            num_vcpus,
            vcpus,
        )
    }

    /// Compute aggregate metrics from per-vCPU data with explicit host scheduling policy.
    pub fn from_vcpus_with_priority_and_scheduling(
        vm_id: usize,
        priority: VmPriorityClass,
        scheduling: VmSchedulingConfig,
        num_vcpus: usize,
        vcpus: Vec<VcpuMetrics>,
    ) -> Self {
        let active_core_count = vcpus
            .iter()
            .filter(|v| matches!(v.state, VcpuState::Active(_)))
            .count();

        let total_runqueue_depth: u32 = vcpus.iter().map(|v| v.runqueue_depth).sum();
        let total_yield_count: u64 = vcpus.iter().map(|v| v.yield_count).sum();
        let total_steal_count: u64 = vcpus.iter().map(|v| v.steal_count).sum();
        let max_inactive_queue_delay_ns = vcpus
            .iter()
            .map(|v| v.inactive_queue_delay_ns)
            .max()
            .unwrap_or(0);

        let active_delays: Vec<u64> = vcpus
            .iter()
            .filter(|v| matches!(v.state, VcpuState::Active(_)))
            .map(|v| v.queue_delay_ns)
            .collect();

        let avg_queue_delay_ns = if active_delays.is_empty() {
            0
        } else {
            active_delays.iter().sum::<u64>() / active_delays.len() as u64
        };

        // MAX across active vCPUs of the oldest-ready-TSC-derived
        // delay. Captures the worst-case head-of-queue wait so a single stuck
        // worker is not diluted by idle siblings. Filters on Active(_) to
        // ignore dormant / parked vCPUs whose `queue_delay_ns_oldest` is
        // unmaintained by the guest publisher.
        let max_queue_delay_ns = vcpus
            .iter()
            .filter(|v| matches!(v.state, VcpuState::Active(_)))
            .map(|v| v.queue_delay_ns_oldest)
            .max()
            .unwrap_or(0);

        Self {
            vm_id,
            priority,
            guaranteed_cores: scheduling.guaranteed_cores,
            initial_cores: scheduling.initial_cores,
            num_vcpus,
            vcpus,
            active_core_count,
            avg_queue_delay_ns,
            max_queue_delay_ns,
            max_inactive_queue_delay_ns,
            total_runqueue_depth,
            total_yield_count,
            total_steal_count,
            is_warming_up: false,
        }
    }

    /// Select the active-branch delay metric based on the caller's signal
    /// choice. Centralised here so `needs_cores`, `can_donate`, and
    /// `grant_pressure_ns` stay in lock-step on the A/B switchover.
    #[inline]
    fn active_branch_delay_ns(&self, signal: QueueDelaySignal) -> u64 {
        match signal {
            QueueDelaySignal::OldestReadyMax => self.max_queue_delay_ns,
            QueueDelaySignal::Avg => self.avg_queue_delay_ns,
        }
    }

    /// Does this VM need more cores?
    ///
    /// The stranded branch (`active_core_count == 0`) continues to consume
    /// `max_inactive_queue_delay_ns` — that path is unchanged. The
    /// active branch dispatches on `signal`: `OldestReadyMax`
    /// reads the new `max_queue_delay_ns`, `Avg` preserves the legacy
    /// `avg_queue_delay_ns` behaviour for one-release A/B comparison.
    pub fn needs_cores(&self, threshold_ns: u64, signal: QueueDelaySignal) -> bool {
        if self.total_runqueue_depth == 0 {
            return false;
        }

        if self.active_core_count == 0 {
            self.max_inactive_queue_delay_ns > threshold_ns
        } else {
            self.active_branch_delay_ns(signal) > threshold_ns
        }
    }

    pub fn has_stranded_work(&self) -> bool {
        self.active_core_count == 0
            && self.total_runqueue_depth > 0
            && self.max_inactive_queue_delay_ns > 0
    }

    /// Pressure signal used for grant ordering. See `needs_cores` for the
    /// stranded-vs-active branch semantics.
    pub fn grant_pressure_ns(&self, signal: QueueDelaySignal) -> u64 {
        if self.active_core_count == 0 {
            self.max_inactive_queue_delay_ns
        } else {
            self.active_branch_delay_ns(signal)
        }
    }

    /// Can this VM donate cores?
    ///
    /// SAFETY: With `min_cores == 0`, a VM with 1 active core and low queue
    /// delay will be selected as a donor. If work has just been enqueued but
    /// the delay hasn't been measured yet, the VM may be incorrectly selected.
    /// The ACK-based protocol mitigates this: the guest won't ACK park if it
    /// has pending work, causing the host to timeout and skip the decision.
    ///
    /// The delay comparison uses the configured signal — `OldestReadyMax`
    /// by default — so a single stuck worker on a donor-VM blocks donation
    /// even when the average looks calm.
    pub fn can_donate(&self, threshold_ns: u64, signal: QueueDelaySignal) -> bool {
        self.active_core_count > self.guaranteed_cores
            && self.active_branch_delay_ns(signal) < threshold_ns
    }

    /// Pick the best vCPU to park (lowest queue depth among active vCPUs).
    pub fn pick_donor_vcpu(&self) -> Option<usize> {
        self.vcpus
            .iter()
            .filter(|v| matches!(v.state, VcpuState::Active(_)))
            .min_by_key(|v| v.runqueue_depth)
            .map(|v| v.vcpu_id)
    }

    /// Pick the best inactive vCPU to wake.
    pub fn pick_dormant_vcpu(&self) -> Option<usize> {
        self.vcpus
            .iter()
            .find(|v| v.state == VcpuState::Dormant || v.state.needs_explicit_wake())
            .map(|v| v.vcpu_id)
    }

    pub fn can_receive_preempted_core_from(&self, donor: &Self) -> bool {
        self.priority.can_preempt(donor.priority)
    }

    pub fn surplus_cores(&self) -> usize {
        self.active_core_count.saturating_sub(self.guaranteed_cores)
    }
}

/// Sentinel value stamped into [`ReallocationDecision::donor_vm`] and
/// [`ReallocationDecision::donor_vcpu`] when `from_pool = true`. Pool activations
/// have no donor, so the two donor fields carry sentinels that must never be
/// dereferenced as a real VM id; `actuate()` branches on `from_pool` BEFORE any
/// donor-facing code runs. Exposed so callers / tests can pattern-match
/// explicitly rather than guessing.
pub const POOL_ACTIVATION_SENTINEL: usize = usize::MAX;

/// A reallocation decision produced by the policy engine.
///
/// Two shapes share this struct:
///
/// * **Harvest** (`from_pool = false`): take a core from an active donor VM
///   (`donor_vm`, `donor_vcpu`) and hand it to the recipient. This is the
///   classic Caladan-style preemption path and is the only event kind that
///   produces a `HarvestEvent` record.
/// * **Pool activation** (`from_pool = true`): assign an unowned core from
///   the orchestrator's free-core pool to the recipient. No donor is
///   involved, no donor harm to attribute, and no `HarvestEvent` is emitted.
///   `donor_vm` / `donor_vcpu` carry [`POOL_ACTIVATION_SENTINEL`] and MUST
///   NOT be read as real VM ids — `actuate()` branches on `from_pool`
///   before any donor-facing code runs. Mirrors Caladan's
///   `ias_idle_cores` bitmap: an idle core is free for the taking with no
///   donor-harm attribution (`deps/caladan/iokernel/ias.c:265-300`,
///   `sched.c` `ias_idle_cores`).
#[derive(Debug, Clone)]
pub struct ReallocationDecision {
    pub donor_vm: usize,
    pub donor_vcpu: usize,
    pub recipient_vm: usize,
    pub recipient_vcpu: usize,
    pub core_id: usize,
    /// When `true`, this is a pool activation: the core came from the
    /// orchestrator's free-core pool, and `donor_vm`/`donor_vcpu` are
    /// [`POOL_ACTIVATION_SENTINEL`] placeholders. Defaults to `false` so
    /// legacy harvest construction sites stay correct (see
    /// `ReallocationDecision::harvest`).
    pub from_pool: bool,
}

impl ReallocationDecision {
    /// Construct a harvest decision (core taken from an active donor).
    pub fn harvest(
        donor_vm: usize,
        donor_vcpu: usize,
        recipient_vm: usize,
        recipient_vcpu: usize,
        core_id: usize,
    ) -> Self {
        Self {
            donor_vm,
            donor_vcpu,
            recipient_vm,
            recipient_vcpu,
            core_id,
            from_pool: false,
        }
    }

    /// Construct a pool-activation decision (core from the free-core pool).
    ///
    /// No donor is involved; `donor_vm`/`donor_vcpu` are stamped with
    /// [`POOL_ACTIVATION_SENTINEL`] to make accidental reads crash fast rather
    /// than silently treating `usize::MAX` as a valid VM id.
    pub fn pool_activation(recipient_vm: usize, recipient_vcpu: usize, core_id: usize) -> Self {
        Self {
            donor_vm: POOL_ACTIVATION_SENTINEL,
            donor_vcpu: POOL_ACTIVATION_SENTINEL,
            recipient_vm,
            recipient_vcpu,
            core_id,
            from_pool: true,
        }
    }
}

/// A record of a core allocation, for hysteresis tracking.
#[derive(Debug, Clone)]
#[allow(dead_code)]
pub(crate) struct CoreAllocation {
    vm_id: usize,
    vcpu_id: usize,
    core_id: usize,
    assigned_at: Instant,
}

/// The core reallocation orchestrator.
///
/// This operates on a single VM's vCPUs (vertical scaling).
/// Multi-VM support adds cross-VM core movement.
pub struct Orchestrator {
    config: OrchestratorConfig,
    /// Track when each core was last assigned (for hysteresis)
    core_allocations: Vec<CoreAllocation>,
    /// Pair-level cooldown map. Keyed by (donor_vm_id, recipient_vm_id);
    /// value is the `Instant` at which the most recent transfer for that
    /// directed pair was recorded. Entries are pruned opportunistically in
    /// `plan_reallocations` to keep the map bounded.
    ///
    /// `RefCell` provides interior mutability so `plan_reallocations` can
    /// record and check cooldowns within its `&self` signature, matching the
    /// single-threaded dedicated-core model of the dataplane loop.
    pair_cooldowns: RefCell<HashMap<(usize, usize), Instant>>,
    /// Physical cores that are currently unowned (free for the taking) — the
    /// HyperFlux analogue of Caladan's `ias_idle_cores` bitmap
    /// (`deps/caladan/iokernel/ias.c:20`, sched.c `ias_idle_cores`).
    ///
    /// The dataplane rebuilds this set each tick (via [`set_free_pool`]) from
    /// the live VM state AFTER `wake_stranded_vms` has consumed any cores it
    /// needs, so the pool only contains managed cores not pinned to any
    /// Active/Parking vCPU at the start of a plan_reallocations call.
    ///
    /// `plan_reallocations` drains entries from this pool BEFORE running the
    /// donor-hunt loop, producing [`ReallocationDecision::pool_activation`]
    /// decisions that carry no donor (and therefore emit no `HarvestEvent`
    /// record). `RefCell` matches the single-threaded dedicated-core model
    /// used by `pair_cooldowns`.
    free_core_pool: RefCell<Vec<usize>>,
}

impl Orchestrator {
    /// Create a new orchestrator with the given configuration.
    pub fn new(config: OrchestratorConfig) -> Self {
        Self {
            config,
            core_allocations: Vec::new(),
            pair_cooldowns: RefCell::new(HashMap::new()),
            free_core_pool: RefCell::new(Vec::new()),
        }
    }

    /// Create an orchestrator with default configuration.
    pub fn with_defaults() -> Self {
        Self::new(OrchestratorConfig::default())
    }

    /// Read metrics from a VM's control plane.
    ///
    /// Following Caladan's iokernel pattern: reads metrics directly from the
    /// mmap'd shared VcpuControlBlock memory. The guest runtime publishes
    /// runqueue_depth, queue_delay_ns, yield_count, steal_count, and the
    /// `oldest_ready_tsc` head-of-queue TSC via volatile writes; we read
    /// them back via volatile reads.
    ///
    /// `tsc_offsets` and `host_tsc_khz` feed the host-side translation of
    /// the raw guest TSC into nanoseconds (see
    /// [`crate::metrics::vcpu_queue_delay_ns`]). `host_tsc_now()` is sampled
    /// ONCE per call, outside the per-vCPU loop, to keep the TSC read cost
    /// down.
    pub fn read_vm_metrics(
        &self,
        vm_id: usize,
        priority: VmPriorityClass,
        scheduling: VmSchedulingConfig,
        control: &ControlPlane,
        tsc_offsets: &[i64],
        host_tsc_khz: u64,
        is_warming_up: bool,
    ) -> VmMetrics {
        let num_vcpus = control.num_vcpus();
        let mut vcpus = Vec::with_capacity(num_vcpus);

        // Sample host TSC once per tick, before the vCPU loop.
        let host_now_tsc = crate::metrics::host_tsc_now();

        for i in 0..num_vcpus {
            let state = control.vcpu_state(i);
            let core_id = control.core_assignment(i);
            let (runqueue_depth, queue_delay_ns, yield_count, steal_count) =
                control.read_metrics(i);
            let timing = control.read_timing_snapshot(i);
            let oldest_ready_tsc = control.read_oldest_ready_tsc(i);
            let tsc_offset = tsc_offsets.get(i).copied().unwrap_or(0);
            let queue_delay_ns_oldest = crate::metrics::vcpu_queue_delay_ns(
                oldest_ready_tsc,
                host_now_tsc,
                tsc_offset,
                host_tsc_khz,
            );

            vcpus.push(VcpuMetrics {
                vcpu_id: i,
                state,
                core_id,
                runqueue_depth,
                queue_delay_ns,
                inactive_queue_delay_ns: timing.inactive_queue_delay_ns,
                yield_count,
                steal_count,
                queue_delay_ns_oldest,
            });
        }

        let mut metrics = VmMetrics::from_vcpus_with_priority_and_scheduling(
            vm_id, priority, scheduling, num_vcpus, vcpus,
        );
        metrics.is_warming_up = is_warming_up;
        metrics
    }

    pub fn can_vm_donate(&self, metrics: &VmMetrics) -> bool {
        metrics.can_donate(
            self.config.queue_delay_reclaim_threshold_ns,
            self.config.queue_delay_signal,
        )
    }

    pub fn can_vm_receive_more(&self, metrics: &VmMetrics) -> bool {
        metrics.active_core_count < metrics.num_vcpus.min(self.config.active_core_limit)
    }

    pub fn donor_sort_order(&self, a: &VmMetrics, b: &VmMetrics) -> Ordering {
        let signal = self.config.queue_delay_signal;
        a.priority
            .donor_rank()
            .cmp(&b.priority.donor_rank())
            .then_with(|| {
                a.grant_pressure_ns(signal)
                    .cmp(&b.grant_pressure_ns(signal))
            })
            .then_with(|| b.surplus_cores().cmp(&a.surplus_cores()))
    }

    pub fn core_meets_min_hold_time(&self, core_id: usize, now: Instant) -> bool {
        !self.core_allocations.iter().any(|alloc| {
            alloc.core_id == core_id
                && now.duration_since(alloc.assigned_at) < self.config.min_hold_time
        })
    }

    /// Push a physical core into the free-core pool.
    ///
    /// Called by the dataplane (or tests) when a core becomes unowned — for
    /// example, after a voluntary park transitions a VM's
    /// `active_core_count` to 0. Does NOT emit any harvest event: a pool
    /// entry has no donor to attribute harm to. Idempotent with respect to
    /// duplicates: the dataplane's per-tick [`set_free_pool`] rebuild is the
    /// primary mechanism and clears the pool anyway; this method is exposed
    /// for direct-pushes and unit-test scenarios.
    pub fn return_core_to_pool(&self, core_id: usize) {
        let mut pool = self.free_core_pool.borrow_mut();
        if !pool.contains(&core_id) {
            pool.push(core_id);
        }
    }

    /// Pop a core from the free-core pool, if any are available.
    ///
    /// `plan_reallocations` uses this to satisfy needers pool-first, before
    /// falling through to the donor-hunt loop. Returns `None` when the pool
    /// is empty (i.e. every managed core is currently owned by some VM's
    /// Active/Parking vCPU).
    pub fn try_take_core_from_pool(&self) -> Option<usize> {
        self.free_core_pool.borrow_mut().pop()
    }

    /// Replace the free-core pool with the given set of unowned cores.
    ///
    /// The dataplane calls this once per tick (after `wake_stranded_vms`
    /// has consumed any cores it needed) so the pool reflects ground truth
    /// going into `plan_reallocations`. Any entries left over from the
    /// previous tick are discarded — they may no longer be free.
    pub fn set_free_pool<I: IntoIterator<Item = usize>>(&self, cores: I) {
        let mut pool = self.free_core_pool.borrow_mut();
        pool.clear();
        pool.extend(cores);
        // Deduplicate in case the caller passed a set with repeats; cheap
        // for the small managed-pool sizes HyperFlux targets.
        pool.sort_unstable();
        pool.dedup();
    }

    /// Current number of cores in the free-core pool. Test-facing observability.
    pub fn free_core_pool_len(&self) -> usize {
        self.free_core_pool.borrow().len()
    }

    /// Run one iteration of the reallocation policy.
    ///
    /// Given metrics from multiple VMs, produces a list of reallocation
    /// decisions. Two decision kinds may appear in the returned vector:
    ///
    /// * **Pool activation** — a needer receives a core from the free-core
    ///   pool (`from_pool = true`, no donor). The pool is drained first,
    ///   before the donor-hunt loop runs, mirroring Caladan's treatment of
    ///   an idle core as free-for-the-taking
    ///   (`deps/caladan/iokernel/ias.c:265-300`).
    /// * **Harvest** — a needer takes an active donor's core
    ///   (`from_pool = false`). Classic preemption path; subject to
    ///   priority, hysteresis, and pair-cooldown gates.
    ///
    /// Also records each emitted (donor_vm, recipient_vm) harvest pair in
    /// the `pair_cooldowns` map and prunes expired entries. Pool activations
    /// do NOT record into `pair_cooldowns` — there is no donor, so there is
    /// no pair to suppress.
    pub fn plan_reallocations(&self, vm_metrics: &[VmMetrics]) -> Vec<ReallocationDecision> {
        let mut decisions = Vec::new();
        let now = Instant::now();
        let pair_cooldown = Duration::from_millis(self.config.cooldown_ms);

        // Opportunistic prune: drop expired pair-cooldown entries so the map
        // stays bounded even under sustained harvest traffic.
        self.pair_cooldowns
            .borrow_mut()
            .retain(|_, ts| now.duration_since(*ts) < pair_cooldown);

        // Identify needers and donors
        let signal = self.config.queue_delay_signal;
        let mut needers: Vec<&VmMetrics> = vm_metrics
            .iter()
            .filter(|m| {
                !m.is_warming_up
                    && m.needs_cores(self.config.queue_delay_grant_threshold_ns, signal)
            })
            .collect();

        let mut donors: Vec<&VmMetrics> = vm_metrics
            .iter()
            .filter(|m| self.can_vm_donate(m))
            .collect();

        // Sort: neediest VMs first, least-loaded donors first
        needers.sort_by(|a, b| {
            b.priority
                .grant_rank()
                .cmp(&a.priority.grant_rank())
                .then_with(|| b.grant_pressure_ns(signal).cmp(&a.grant_pressure_ns(signal)))
        });
        donors.sort_by(|a, b| self.donor_sort_order(a, b));

        // ── Phase 1: Drain the free-core pool (pool activations) ──
        //
        // An idle/unowned core is donor-harm-free: any needer can take it
        // with no preemption and no attribution. Mirrors Caladan's
        // `ias_can_preempt_core` early return when `cur == NULL`
        // (`deps/caladan/iokernel/ias.c:270-272`).
        //
        // We iterate needers in priority order; for each needer with a
        // dormant vCPU and headroom below its num_vcpus ceiling, pop one
        // core from the pool. Needers that received a pool core are tagged
        // in `satisfied_by_pool` so the donor-hunt loop below skips them.
        let mut satisfied_by_pool: std::collections::HashSet<usize> =
            std::collections::HashSet::new();
        for needer in &needers {
            if self.free_core_pool.borrow().is_empty() {
                break;
            }
            // Needer must have a dormant vCPU to activate and must not be
            // at its num_vcpus ceiling. These mirror the same gates the
            // harvest loop enforces below.
            let Some(recipient_vcpu) = needer.pick_dormant_vcpu() else {
                continue;
            };
            if !self.can_vm_receive_more(needer) {
                continue;
            }
            let Some(core_id) = self.try_take_core_from_pool() else {
                break;
            };
            decisions.push(ReallocationDecision::pool_activation(
                needer.vm_id,
                recipient_vcpu,
                core_id,
            ));
            satisfied_by_pool.insert(needer.vm_id);
        }

        // ── Phase 2: Match donors to (remaining) needers ──
        let mut donor_idx = 0;
        for needer in &needers {
            // Skip needers already satisfied by the pool on this tick.
            if satisfied_by_pool.contains(&needer.vm_id) {
                continue;
            }
            if donor_idx >= donors.len() {
                break;
            }

            let donor = donors[donor_idx];

            // Skip if donor and needer are the same VM
            if donor.vm_id == needer.vm_id {
                donor_idx += 1;
                if donor_idx >= donors.len() {
                    break;
                }
                continue;
            }

            // Best-effort VMs must not preempt latency-critical donors.
            if !needer.can_receive_preempted_core_from(donor) {
                donor_idx += 1;
                continue;
            }

            // Check hysteresis: don't preempt recently assigned cores
            let donor_vcpu = match donor.pick_donor_vcpu() {
                Some(v) => v,
                None => {
                    donor_idx += 1;
                    continue;
                }
            };

            // Safely find the vCPU by ID (vcpu_id may not equal Vec index)
            let core_id = match donor.vcpus.iter().find(|v| v.vcpu_id == donor_vcpu) {
                Some(v) => match v.core_id {
                    Some(c) => c,
                    None => {
                        donor_idx += 1;
                        continue;
                    }
                },
                None => {
                    donor_idx += 1;
                    continue;
                }
            };

            // Check minimum hold time
            if !self.core_meets_min_hold_time(core_id, now) {
                donor_idx += 1;
                continue;
            }

            // Check needer has a dormant vCPU to activate
            let recipient_vcpu = match needer.pick_dormant_vcpu() {
                Some(v) => v,
                None => continue, // No available vCPU to activate
            };

            // Check max cores constraint for recipient
            if !self.can_vm_receive_more(needer) {
                continue;
            }

            // Pair-level cooldown check: suppress the same (donor, recipient)
            // directed pair for `cooldown_ms` after a completed transfer to
            // prevent oscillation when needer pressure dips briefly and recovers.
            let pair_key = (donor.vm_id, needer.vm_id);
            if let Some(&cooldown_start) = self.pair_cooldowns.borrow().get(&pair_key) {
                if now.duration_since(cooldown_start) < pair_cooldown {
                    donor_idx += 1;
                    continue;
                }
            }

            decisions.push(ReallocationDecision::harvest(
                donor.vm_id,
                donor_vcpu,
                needer.vm_id,
                recipient_vcpu,
                core_id,
            ));

            // Record the pair so subsequent calls within the cooldown window
            // are suppressed.
            self.pair_cooldowns.borrow_mut().insert(pair_key, now);

            donor_idx += 1;
        }

        decisions
    }

    /// Record a core allocation for hysteresis tracking.
    ///
    /// Also prunes expired entries to prevent unbounded growth.
    pub fn record_allocation(&mut self, vm_id: usize, vcpu_id: usize, core_id: usize) {
        let now = Instant::now();

        // Remove previous allocation for this core AND prune expired entries.
        // Entries older than 10x min_hold_time are stale and can be removed.
        let prune_threshold = self.config.min_hold_time * 10;
        self.core_allocations.retain(|a| {
            a.core_id != core_id && now.duration_since(a.assigned_at) < prune_threshold
        });

        self.core_allocations.push(CoreAllocation {
            vm_id,
            vcpu_id,
            core_id,
            assigned_at: now,
        });
    }

    /// Get the orchestrator's configuration.
    pub fn config(&self) -> &OrchestratorConfig {
        &self.config
    }

    /// Get the current core allocation records (for internal/unit tests).
    #[cfg(test)]
    pub(crate) fn allocations(&self) -> &[CoreAllocation] {
        &self.core_allocations
    }

    /// Get the number of tracked core allocations.
    pub fn allocation_count(&self) -> usize {
        self.core_allocations.len()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn make_active_vcpu(id: usize, core: usize, queue_delay: u64, depth: u32) -> VcpuMetrics {
        VcpuMetrics {
            vcpu_id: id,
            state: VcpuState::Active(core),
            core_id: Some(core),
            runqueue_depth: depth,
            queue_delay_ns: queue_delay,
            inactive_queue_delay_ns: queue_delay,
            yield_count: 0,
            steal_count: 0,
            // Seed the oldest-ready delay identically so older tests that
            // encoded queue pressure through `queue_delay` continue to exercise
            // the new default signal (`OldestReadyMax`).
            queue_delay_ns_oldest: queue_delay,
        }
    }

    fn make_dormant_vcpu(id: usize) -> VcpuMetrics {
        VcpuMetrics {
            vcpu_id: id,
            state: VcpuState::Dormant,
            core_id: None,
            runqueue_depth: 0,
            queue_delay_ns: 0,
            inactive_queue_delay_ns: 0,
            yield_count: 0,
            steal_count: 0,
            queue_delay_ns_oldest: 0,
        }
    }

    #[test]
    fn test_default_config() {
        let config = OrchestratorConfig::default();
        assert_eq!(config.poll_interval_us, 10);
        assert_eq!(config.queue_delay_grant_threshold_ns, 10_000);
        assert_eq!(config.queue_delay_reclaim_threshold_ns, 1_000);
        assert_eq!(config.min_cores_per_vm, 0); // Protocol-based safety
        assert_eq!(config.active_core_limit, 16);
        assert_eq!(config.queue_delay_signal, QueueDelaySignal::OldestReadyMax);
    }

    #[test]
    fn test_vm_metrics_aggregation() {
        let vcpus = vec![
            make_active_vcpu(0, 0, 5000, 3),
            make_active_vcpu(1, 1, 15000, 7),
            make_dormant_vcpu(2),
        ];

        let metrics = VmMetrics::from_vcpus(0, vcpus);
        assert_eq!(metrics.active_core_count, 2);
        assert_eq!(metrics.total_runqueue_depth, 10);
        assert_eq!(metrics.avg_queue_delay_ns, 10000); // (5000+15000)/2
    }

    #[test]
    fn test_needs_cores_when_queue_delay_high() {
        let vcpus = vec![
            make_active_vcpu(0, 0, 20_000, 5), // 20μs delay
        ];
        let metrics = VmMetrics::from_vcpus(0, vcpus);
        assert!(metrics.needs_cores(10_000, QueueDelaySignal::OldestReadyMax));
    }

    #[test]
    fn test_does_not_need_cores_when_delay_low() {
        let vcpus = vec![
            make_active_vcpu(0, 0, 500, 1), // 0.5μs delay
        ];
        let metrics = VmMetrics::from_vcpus(0, vcpus);
        assert!(!metrics.needs_cores(10_000, QueueDelaySignal::OldestReadyMax));
    }

    #[test]
    fn test_can_donate_when_surplus_and_low_delay() {
        let vcpus = vec![
            make_active_vcpu(0, 0, 100, 0),
            make_active_vcpu(1, 1, 200, 0),
        ];
        let metrics = VmMetrics::from_vcpus(0, vcpus);
        let metrics = VmMetrics {
            guaranteed_cores: 1,
            ..metrics
        };
        assert!(metrics.can_donate(1_000, QueueDelaySignal::OldestReadyMax)); // 2 active, floor 1
    }

    #[test]
    fn test_cannot_donate_at_min_cores() {
        let vcpus = vec![make_active_vcpu(0, 0, 100, 0)];
        let metrics = VmMetrics::from_vcpus(0, vcpus);
        let metrics = VmMetrics {
            guaranteed_cores: 1,
            ..metrics
        };
        assert!(!metrics.can_donate(1_000, QueueDelaySignal::OldestReadyMax)); // 1 active = floor
    }

    #[test]
    fn test_pick_donor_vcpu_selects_lowest_depth() {
        let vcpus = vec![
            make_active_vcpu(0, 0, 100, 5), // depth 5
            make_active_vcpu(1, 1, 200, 2), // depth 2 ← should pick this
            make_active_vcpu(2, 2, 150, 8), // depth 8
        ];
        let metrics = VmMetrics::from_vcpus(0, vcpus);
        assert_eq!(metrics.pick_donor_vcpu(), Some(1));
    }

    #[test]
    fn test_pick_dormant_vcpu() {
        let vcpus = vec![
            make_active_vcpu(0, 0, 100, 0),
            make_dormant_vcpu(1),
            make_dormant_vcpu(2),
        ];
        let metrics = VmMetrics::from_vcpus(0, vcpus);
        assert_eq!(metrics.pick_dormant_vcpu(), Some(1)); // First dormant
    }

    #[test]
    fn test_plan_reallocations_moves_core() {
        let orch = Orchestrator::with_defaults();

        let donor_metrics = VmMetrics::from_vcpus(
            0,
            vec![
                make_active_vcpu(0, 0, 100, 0), // Low delay, can donate
                make_active_vcpu(1, 1, 200, 0),
            ],
        );

        let needer_metrics = VmMetrics::from_vcpus(
            1,
            vec![
                make_active_vcpu(0, 2, 50_000, 10), // High delay, needs cores
                make_dormant_vcpu(1),               // Has dormant vCPU to activate
            ],
        );

        let decisions = orch.plan_reallocations(&[donor_metrics, needer_metrics]);
        assert_eq!(decisions.len(), 1);
        assert_eq!(decisions[0].donor_vm, 0);
        assert_eq!(decisions[0].recipient_vm, 1);
        assert_eq!(decisions[0].recipient_vcpu, 1); // Dormant vCPU
    }

    #[test]
    fn test_plan_reallocations_no_action_when_balanced() {
        let orch = Orchestrator::with_defaults();

        let vm0 = VmMetrics::from_vcpus(
            0,
            vec![
                make_active_vcpu(0, 0, 5000, 2), // Moderate delay
            ],
        );

        let vm1 = VmMetrics::from_vcpus(
            1,
            vec![
                make_active_vcpu(0, 1, 5000, 2), // Same moderate delay
            ],
        );

        let decisions = orch.plan_reallocations(&[vm0, vm1]);
        assert_eq!(decisions.len(), 0, "No reallocation when VMs are balanced");
    }

    #[test]
    fn test_plan_reallocations_respects_max_cores() {
        let config = OrchestratorConfig {
            active_core_limit: 2,
            ..Default::default()
        };
        let orch = Orchestrator::new(config);

        let donor = VmMetrics::from_vcpus(
            0,
            vec![
                make_active_vcpu(0, 0, 100, 0),
                make_active_vcpu(1, 1, 100, 0),
            ],
        );

        // Needer already at max (2 active), even though it has high delay
        let needer = VmMetrics::from_vcpus(
            1,
            vec![
                make_active_vcpu(0, 2, 50_000, 10),
                make_active_vcpu(1, 3, 50_000, 10),
                make_dormant_vcpu(2),
            ],
        );

        let decisions = orch.plan_reallocations(&[donor, needer]);
        assert_eq!(decisions.len(), 0, "Should not exceed active_core_limit");
    }

    #[test]
    fn test_plan_reallocations_respects_vm_guaranteed_floor() {
        let orch = Orchestrator::with_defaults();

        let donor = VmMetrics {
            guaranteed_cores: 1,
            ..VmMetrics::from_vcpus_with_priority(
                0,
                VmPriorityClass::BestEffort,
                vec![make_active_vcpu(0, 0, 100, 0)],
            )
        };
        let needer = VmMetrics::from_vcpus_with_priority(
            1,
            VmPriorityClass::LatencyCritical,
            vec![make_active_vcpu(0, 1, 20_000, 3), make_dormant_vcpu(1)],
        );

        let decisions = orch.plan_reallocations(&[donor, needer]);
        assert!(
            decisions.is_empty(),
            "donor must not drop below its guarantee"
        );
    }

    #[test]
    fn test_plan_reallocations_respects_vm_vcpu_ceiling() {
        let orch = Orchestrator::with_defaults();

        let donor = VmMetrics::from_vcpus_with_priority(
            0,
            VmPriorityClass::BestEffort,
            vec![
                make_active_vcpu(0, 0, 100, 0),
                make_active_vcpu(1, 1, 100, 0),
            ],
        );
        let needer = VmMetrics {
            num_vcpus: 1,
            ..VmMetrics::from_vcpus_with_priority(
                1,
                VmPriorityClass::LatencyCritical,
                vec![make_active_vcpu(0, 2, 20_000, 4), make_dormant_vcpu(1)],
            )
        };

        let decisions = orch.plan_reallocations(&[donor, needer]);
        assert!(
            decisions.is_empty(),
            "recipient must not exceed its per-VM num_vcpus ceiling"
        );
    }

    #[test]
    fn test_hysteresis_prevents_thrashing() {
        let mut orch = Orchestrator::with_defaults();

        // Record a recent allocation on core 1
        orch.record_allocation(0, 1, 1);

        let donor = VmMetrics::from_vcpus(
            0,
            vec![
                make_active_vcpu(0, 0, 100, 0),
                make_active_vcpu(1, 1, 100, 0), // Core 1 was just assigned
            ],
        );

        let needer = VmMetrics::from_vcpus(
            1,
            vec![make_active_vcpu(0, 2, 50_000, 10), make_dormant_vcpu(1)],
        );

        let decisions = orch.plan_reallocations(&[donor, needer]);
        // The recently-assigned core should be skipped
        // Core 0 might be picked instead if policy allows
        for d in &decisions {
            assert_ne!(d.core_id, 1, "Should not preempt recently assigned core");
        }
    }

    #[test]
    fn test_record_allocation_replaces_old() {
        let mut orch = Orchestrator::with_defaults();
        orch.record_allocation(0, 0, 5);
        orch.record_allocation(1, 1, 5); // Same core, different VM

        assert_eq!(orch.allocations().len(), 1);
        assert_eq!(orch.allocations()[0].vm_id, 1);
    }

    // ───────────────────────────────────────────────────────────────
    // MAX-aggregation host tests (oldest-ready-TSC primitive)
    // ───────────────────────────────────────────────────────────────

    /// Builds a VcpuMetrics whose oldest-ready delay is independent of the
    /// legacy `queue_delay_ns`. Used by the oldest-ready tests to probe the MAX
    /// aggregation without leaking the averaged-signal semantics.
    fn make_active_vcpu_oldest(
        id: usize,
        core: usize,
        queue_delay_ns_oldest: u64,
        depth: u32,
    ) -> VcpuMetrics {
        VcpuMetrics {
            vcpu_id: id,
            state: VcpuState::Active(core),
            core_id: Some(core),
            runqueue_depth: depth,
            queue_delay_ns: 0,
            inactive_queue_delay_ns: 0,
            yield_count: 0,
            steal_count: 0,
            queue_delay_ns_oldest,
        }
    }

    /// MAX picks the worst head-of-queue wait across active vCPUs
    /// (not average, not the first vCPU, not a sum).
    #[test]
    fn test_max_queue_delay_across_active() {
        let vcpus = vec![
            make_active_vcpu_oldest(0, 0, 1_000, 1),
            make_active_vcpu_oldest(1, 1, 5_000, 1),
            make_active_vcpu_oldest(2, 2, 500, 1),
        ];
        let metrics = VmMetrics::from_vcpus(0, vcpus);
        assert_eq!(metrics.max_queue_delay_ns, 5_000);
    }

    /// dormant / parked vCPUs must not pollute `max_queue_delay_ns`
    /// — only Active(_) samples are aggregated.
    #[test]
    fn test_max_queue_delay_skips_dormant() {
        let vcpus = vec![
            make_active_vcpu_oldest(0, 0, 200, 1),
            make_active_vcpu_oldest(1, 1, 300, 1),
            VcpuMetrics {
                vcpu_id: 2,
                state: VcpuState::Dormant,
                core_id: None,
                runqueue_depth: 0,
                queue_delay_ns: 0,
                inactive_queue_delay_ns: 0,
                yield_count: 0,
                steal_count: 0,
                // Dormant vCPUs are not guaranteed to carry a sentinel here
                // — this test asserts the host aggregation ignores them
                // entirely, regardless of value.
                queue_delay_ns_oldest: 9_999,
            },
        ];
        let metrics = VmMetrics::from_vcpus(0, vcpus);
        assert_eq!(metrics.max_queue_delay_ns, 300);
    }

    /// when every active vCPU publishes the empty-queue sentinel,
    /// `vcpu_queue_delay_ns` returns 0 for each and the aggregate is 0.
    #[test]
    fn test_max_queue_delay_empty_sentinel() {
        // Host-side test: the sentinel is surfaced by the helper producing 0;
        // we model that here by setting queue_delay_ns_oldest to 0 for every
        // active vCPU (equivalent to all heads being sentinel post-helper).
        let vcpus = vec![
            make_active_vcpu_oldest(0, 0, 0, 1),
            make_active_vcpu_oldest(1, 1, 0, 1),
        ];
        let metrics = VmMetrics::from_vcpus(0, vcpus);
        assert_eq!(metrics.max_queue_delay_ns, 0);
    }

    /// a single active vCPU with high MAX drives `needs_cores=true`
    /// under the default `OldestReadyMax` signal, even though the averaged
    /// signal on a one-vCPU VM collapses to the same value.
    #[test]
    fn test_needs_cores_triggers_on_max() {
        let vcpus = vec![make_active_vcpu_oldest(0, 0, 20_000, 3)];
        let metrics = VmMetrics::from_vcpus(0, vcpus);
        assert!(metrics.needs_cores(10_000, QueueDelaySignal::OldestReadyMax));
    }

    /// uniformly low MAX across four active vCPUs must NOT fire the
    /// grant threshold. Guards against a regression that flips the comparator.
    #[test]
    fn test_needs_cores_no_false_positive_when_max_low() {
        let vcpus = vec![
            make_active_vcpu_oldest(0, 0, 500, 1),
            make_active_vcpu_oldest(1, 1, 500, 1),
            make_active_vcpu_oldest(2, 2, 500, 1),
            make_active_vcpu_oldest(3, 3, 500, 1),
        ];
        let metrics = VmMetrics::from_vcpus(0, vcpus);
        assert!(!metrics.needs_cores(10_000, QueueDelaySignal::OldestReadyMax));
    }

    /// one bad worker at 20 µs blocks donation even when the VM's
    /// other vCPUs are calm — this is the key regression the averaged signal
    /// introduced (a stuck worker was invisible to `can_donate`).
    #[test]
    fn test_can_donate_blocked_by_high_max() {
        let vcpus = vec![
            make_active_vcpu_oldest(0, 0, 20_000, 5), // the stuck worker
            make_active_vcpu_oldest(1, 1, 100, 0),
            make_active_vcpu_oldest(2, 2, 100, 0),
        ];
        let metrics = VmMetrics::from_vcpus(0, vcpus);
        let metrics = VmMetrics {
            guaranteed_cores: 1,
            ..metrics
        };
        assert!(!metrics.can_donate(10_000, QueueDelaySignal::OldestReadyMax));
    }

    /// the A/B fallback path — when the operator flips the config
    /// to `Avg`, `needs_cores` must consume `avg_queue_delay_ns`, not
    /// `max_queue_delay_ns`. This test isolates a single active vCPU whose
    /// averaged signal (from `queue_delay_ns`) is high but whose MAX is 0,
    /// so only the Avg branch can flip the outcome.
    #[test]
    fn test_ab_fallback_avg_signal_respected() {
        // One active vCPU with a high averaged queue delay but zero oldest
        // signal. Under `OldestReadyMax` it should look idle; under `Avg`
        // it should look congested.
        let vcpus = vec![VcpuMetrics {
            vcpu_id: 0,
            state: VcpuState::Active(0),
            core_id: Some(0),
            runqueue_depth: 3,
            queue_delay_ns: 20_000,
            inactive_queue_delay_ns: 0,
            yield_count: 0,
            steal_count: 0,
            queue_delay_ns_oldest: 0,
        }];
        let metrics = VmMetrics::from_vcpus(0, vcpus);

        assert!(!metrics.needs_cores(10_000, QueueDelaySignal::OldestReadyMax));
        assert!(metrics.needs_cores(10_000, QueueDelaySignal::Avg));
    }

    /// Extra coverage: the stranded branch must ignore
    /// the signal entirely — active_core_count == 0 always consults
    /// `max_inactive_queue_delay_ns` regardless of OldestReadyMax vs Avg.
    #[test]
    fn test_stranded_branch_signal_independent() {
        let vcpus = vec![
            VcpuMetrics {
                vcpu_id: 0,
                state: VcpuState::Parked,
                core_id: None,
                runqueue_depth: 4,
                queue_delay_ns: 0,
                inactive_queue_delay_ns: 50_000,
                yield_count: 0,
                steal_count: 0,
                queue_delay_ns_oldest: 0,
            },
            make_dormant_vcpu(1),
        ];
        let metrics = VmMetrics::from_vcpus(0, vcpus);
        assert_eq!(metrics.active_core_count, 0);
        // Both signals collapse to the same stranded path output.
        assert!(metrics.needs_cores(10_000, QueueDelaySignal::OldestReadyMax));
        assert!(metrics.needs_cores(10_000, QueueDelaySignal::Avg));
    }

    /// Guards single-worker backpressure under MAX aggregation: 4 active vCPUs,
    /// one at 500 µs, the others at 0 — per-VM MAX must be 500 µs (proves
    /// MAX not mean, so one slow vCPU is not diluted).
    ///
    /// Uses `make_active_vcpu` which seeds both the legacy `queue_delay_ns`
    /// and the newer `queue_delay_ns_oldest` identically, so we can directly
    /// compare MAX vs AVG on the same input set.
    #[test]
    fn test_max_agg_preserves_single_worker_backpressure() {
        let vcpus = vec![
            make_active_vcpu(0, 0, 500_000, 1), // 500 µs head-of-queue
            make_active_vcpu(1, 1, 0, 0),
            make_active_vcpu(2, 2, 0, 0),
            make_active_vcpu(3, 3, 0, 0),
        ];
        let metrics = VmMetrics::from_vcpus(0, vcpus);
        assert_eq!(metrics.max_queue_delay_ns, 500_000);
        // The averaged signal dilutes to 125_000 ns on the same input —
        // confirm MAX preserves the full 500 µs signal.
        assert_eq!(metrics.avg_queue_delay_ns, 125_000);
    }
}
