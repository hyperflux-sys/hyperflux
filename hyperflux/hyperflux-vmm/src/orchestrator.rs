//! Multi-VM Core Reallocation Orchestrator
//!
//! Implements a polling loop that reads per-vCPU metrics from shared memory,
//! identifies VMs with surplus/deficit cores, and executes core reallocations
//! via the kFlux kernel module.
//!
//! The dataplane-facing policy model:
//! - Runs on a dedicated core
//! - Polls shared memory at ~5–50μs intervals
//! - Makes queue-delay-driven allocation decisions
//! - Actuates via kFlux shared memory (no syscalls in the hot path)

use std::cell::RefCell;
use std::cmp::{Ordering, Reverse};
use std::collections::{HashMap, HashSet};
use std::fmt;
use std::str::FromStr;
use std::time::{Duration, Instant};

use fixedbitset::FixedBitSet;

use hyperflux_common::telemetry::HarvestMechanism;
use hyperflux_common::{ControlStatus, VcpuControlMetrics};

use crate::control::{ControlPlane, VcpuState};

const LC_FAST_RECLAIM_PRESSURE_NS: u64 = 500_000;

pub const RUNTIME_CONGESTION_SOURCE_APP_RUNQUEUE: u64 = 1 << 0;
pub const RUNTIME_CONGESTION_SOURCE_INACTIVE_RUNNABLE: u64 = 1 << 1;
pub const RUNTIME_CONGESTION_SOURCE_PACKET_RX: u64 = 1 << 2;
pub const RUNTIME_CONGESTION_SOURCE_PACKET_TX_BACKPRESSURE: u64 = 1 << 3;
pub const RUNTIME_CONGESTION_SOURCE_PACKET_TX_WAITER: u64 = 1 << 4;
pub const RUNTIME_CONGESTION_SOURCE_PACKET_TIMER: u64 = 1 << 5;
pub const RUNTIME_CONGESTION_SOURCE_EXTERNAL_WAKE: u64 = 1 << 6;

/// Static priority classes for host-side scheduling decisions.
///
/// Host-side latency-critical vs best-effort class. This stays entirely on the
/// host side; it does not change the guest ABI.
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

    /// How long a thread may run while other threads of its VM wait for the vCPU, unless
    /// the VM sets its own time slice.
    ///
    /// The host interrupts a thread only if another one waits. Each interrupt takes the
    /// guest several microseconds, and how many depends on the machine. A
    /// latency-critical VM pays for short waits. A best-effort VM gets a slice that is so
    /// long that the interrupts take little of its time on any machine.
    pub fn default_time_slice(self) -> Duration {
        match self {
            Self::LatencyCritical => Duration::from_micros(100),
            Self::BestEffort => Duration::from_millis(1),
        }
    }

    /// Latency-critical class predicate. Centralized here so idle-distribution
    /// scoring stays in lock-step with other LC-vs-BE policy branches.
    #[inline]
    pub fn is_lc(self) -> bool {
        matches!(self, Self::LatencyCritical)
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
/// Both signals are
/// published unconditionally by the guest and aggregated unconditionally on
/// the host; this enum only toggles which one the policy entry points
/// (`needs_cores`, `can_donate`, `grant_pressure_ns`) read.
///
/// `Avg` is `VmMetrics::avg_queue_delay_ns` derived from FluxOS
/// `metric_snapshot`; it averages across runnable threads and dilutes
/// single-worker head-of-queue pressure. `OldestReadyMax` is
/// `VmMetrics::max_queue_delay_ns` derived from per-vCPU `oldest_ready_tsc`
/// with MAX aggregation across active vCPUs. Default is `OldestReadyMax`;
/// `Avg` is there for A/B comparison.
#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "snake_case")]
#[derive(Default)]
pub enum QueueDelaySignal {
    /// Averaged signal, for A/B comparison only.
    Avg,
    /// Default: MAX across active vCPUs of per-vCPU oldest-ready TSC delay.
    #[default]
    OldestReadyMax,
}

/// Host-side scheduling contract for a VM.
///
/// This is not guest ABI. It is purely provider-controlled scheduling policy.
/// The elastic ceiling (max active cores) is always equal to `num_vcpus` and
/// is NOT stored here — it lives in `VmConfig::num_vcpus`.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct VmSchedulingConfig {
    pub guaranteed_cores: usize,
}

/// Policy configuration for the orchestrator.
#[derive(Debug, Clone)]
pub struct OrchestratorConfig {
    /// Slow-pass interval for the dataplane policy loop (microseconds).
    ///
    /// Gates `collect_metrics` + `plan_reallocations_with_reserved` (and the
    /// surrounding policy housekeeping) to fire at most every
    /// `poll_interval_us` microseconds.
    /// Fast-pass work (control commands, packet/network wakes, kFlux grant
    /// polling) continues to run every dataplane iteration.
    ///
    /// Lower = more responsive but higher CPU cost on the dataplane core.
    /// `0` disables the gate: the policy runs on every iteration.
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

    /// Pair-level cooldown after a completed harvest or reclaim.
    ///
    /// After a (donor_vm, recipient_vm) pair completes a core transfer,
    /// that same directed pair is suppressed for `cooldown_ms` milliseconds
    /// to prevent oscillation when the needer's pressure dips briefly and
    /// then recovers. This is an additional hysteresis layer alongside the
    /// per-core `min_hold_time` guard — `min_hold_time` tracks individual
    /// core movements while this tracks the VM-pair relationship.
    ///
    /// It holds back extra cores. A recipient with work and no core at all only waits until
    /// the donor VM has had the core for 1 ms.
    ///
    /// Default `500` ms. Setting `= 0`
    /// disables pair-level cooldown entirely.
    pub cooldown_ms: u64,

    /// Short retry guard reserved for high-pressure LC fast-reclaim attempts.
    ///
    /// Normal LC reclaim from non-LC surplus bypasses [`Self::cooldown_ms`]
    /// once the LC exceeds the configured grant threshold. This knob is
    /// intentionally not that gate; it
    /// only bounds repeated high-pressure retry behavior.
    pub lc_fast_reclaim_retry_cooldown_ms: u64,

    /// Extra active cores beyond a latency-critical VM's guaranteed floor that
    /// are considered sufficient for the fast reclaim path before donor-harm
    /// guards become stricter. This is an internal burst target, not a
    /// user-facing workload knob.
    pub lc_fast_reclaim_burst_target_cores: usize,

    /// Extra cores above a best-effort donor's guaranteed floor to preserve
    /// once an LC has reached [`Self::lc_fast_reclaim_burst_target_cores`].
    /// This prevents the fast path from creating thousands of short BE→LC
    /// loans that satisfy LC latency but violate donor throughput bounds.
    pub be_fast_reclaim_burst_floor_cores: usize,

    /// Which published queue-delay signal the policy engine consumes on the
    /// active-vCPU branch of `needs_cores` / `can_donate` / `grant_pressure_ns`.
    /// See [`QueueDelaySignal`]. Default is `OldestReadyMax`.
    pub queue_delay_signal: QueueDelaySignal,

    /// Donation/Preemption A/B switch. When
    /// [`HarvestMechanism::Preemption`] (default), Phase 3 of
    /// [`Orchestrator::plan_reallocations_with_reserved`] uses the
    /// `select_donor_for_needer` preempt path: donor eligibility is purely
    /// structural (`donatable_cores > 0`) and the delay signal is a sort
    /// tiebreaker only — NOT a gate. When [`HarvestMechanism::Donation`]
    /// (feature-gated behind `harvest-mechanism-donation`, for comparison
    /// only), Phase 3 uses the `can_donate` path, which also requires the
    /// donor's own queue-delay to be below `queue_delay_reclaim_threshold_ns`.
    pub harvest_mechanism: HarvestMechanism,
}

impl Default for OrchestratorConfig {
    fn default() -> Self {
        Self {
            poll_interval_us: 10,
            queue_delay_grant_threshold_ns: 10_000,  // 10μs
            queue_delay_reclaim_threshold_ns: 1_000, // 1μs
            min_hold_time: Duration::from_micros(100),
            min_cores_per_vm: 0, // Protocol-based safety, no floor needed.
            // Host-side auto-wake detects stranded 0-core VMs.
            active_core_limit: 16,
            // 500 ms suppresses oscillation when the
            // needer's pressure dips briefly after a harvest and recovers on
            // the next tick.
            cooldown_ms: 500,
            lc_fast_reclaim_retry_cooldown_ms: 50,
            lc_fast_reclaim_burst_target_cores: 2,
            be_fast_reclaim_burst_floor_cores: 1,
            queue_delay_signal: QueueDelaySignal::OldestReadyMax,
            // Default to the new preempt path. `HarvestMechanism`
            // implements `Default = Preemption` in `hyperflux-common`.
            harvest_mechanism: HarvestMechanism::default(),
        }
    }
}

/// How long a vCPU can keep its core while work waits on another vCPU of the same VM, or a
/// VM its core while another VM with work has none.
/// To hand over a core takes tens of microseconds, so much shorter turns would waste
/// a good part of it.
const VCPU_TURN: Duration = Duration::from_millis(1);

/// Snapshot of a single vCPU's metrics, read from shared memory.
#[derive(Debug, Clone, Copy, Default, serde::Serialize)]
pub struct VcpuMetrics {
    pub vcpu_id: usize,
    pub state: VcpuState,
    pub core_id: Option<usize>,
    /// Its thread sleeps on the host, for example until a disk answers. Meanwhile the
    /// vCPU does not use its core.
    pub sleeps_on_host: bool,
    pub runqueue_depth: u32,
    /// Threads that only this vCPU can run, also one that runs now.
    pub pinned_depth: u32,
    pub queue_delay_ns: u64,
    /// How long work has waited on this vCPU, if it has no core. It can cover threads
    /// that are in no queue; see [`Self::count_unqueued_thread`].
    pub inactive_queue_delay_ns: u64,
    pub yield_count: u64,
    /// Host-computed queue delay derived from the guest-published
    /// `oldest_ready_tsc` (raw guest TSC of the head-of-queue thread) via
    /// [`crate::metrics::vcpu_queue_delay_ns`]. Populated by
    /// [`Orchestrator::read_vm_metrics`]. Distinct from the averaged
    /// `queue_delay_ns` so both signals can coexist for A/B comparison.
    pub queue_delay_ns_oldest: u64,
}

impl VcpuMetrics {
    /// The vCPU with the lowest cost is the best one to take a core from.
    ///
    /// One that sleeps on the host does not use its core. Other vCPUs of the VM take
    /// over the movable threads of the one that loses its core. Its pinned ones wait
    /// until it gets a core again, so one of these costs more than any number of movable
    /// ones.
    fn parking_cost(&self) -> (bool, u32, u32) {
        (!self.sleeps_on_host, self.pinned_depth, self.runqueue_depth)
    }

    /// Queued threads that another vCPU could run now. While this vCPU runs a pinned
    /// thread, the result can be one too low.
    fn movable_depth(&self) -> u32 {
        self.runqueue_depth.saturating_sub(self.pinned_depth)
    }

    /// Count only the threads that another vCPU could run now.
    ///
    /// A detached vCPU gets no core before its wait on the host ends. A core for its
    /// pinned threads would go to an empty vCPU, again and again.
    fn count_only_movable_threads(&mut self) {
        self.runqueue_depth = self.movable_depth();
        if self.runqueue_depth == 0 {
            self.queue_delay_ns = 0;
            self.inactive_queue_delay_ns = 0;
            self.queue_delay_ns_oldest = 0;
        }
    }

    /// An inactive vCPU can hold a thread that has to run but is in no run queue.
    /// Report it as work that has waited for `delay_ns` and that no other vCPU can
    /// run, so that this vCPU gets a core.
    fn count_unqueued_thread(&mut self, delay_ns: u64) {
        self.runqueue_depth += 1;
        self.pinned_depth += 1;
        self.inactive_queue_delay_ns = self.inactive_queue_pressure_ns().max(delay_ns);
    }

    fn has_no_core(&self) -> bool {
        !matches!(self.state, VcpuState::Active(_) | VcpuState::Activating(_))
    }

    /// How long the threads in this vCPU's queues have waited, while it has no core.
    ///
    /// The guest writes its delay when the queues change, so it stays the same while a
    /// thread waits. Only the delay that the host computes keeps growing.
    fn inactive_queue_pressure_ns(&self) -> u64 {
        if self.runqueue_depth == 0 {
            return 0;
        }
        self.inactive_queue_delay_ns.max(self.queue_delay_ns_oldest)
    }

    /// Whether this vCPU, which has no core, can claim one from its own VM.
    ///
    /// Before that, a sibling that runs out of work can still take over the waiting
    /// threads, unless they are pinned. No sibling can take over the thread frozen on a
    /// stopped vCPU, so the turn of such a vCPU is due at once.
    fn turn_is_due(&self) -> bool {
        self.state == VcpuState::Stopped
            || u128::from(self.inactive_queue_pressure_ns()) >= VCPU_TURN.as_nanos()
    }
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, serde::Serialize)]
pub struct RuntimeCongestionSignal {
    pub source_mask: u64,
    pub has_executor_work: bool,
    pub has_donor_protection_work: bool,
    pub standing_queue: bool,
    pub max_grant_delay_ns: u64,
    pub max_donor_delay_ns: u64,
    pub app_runqueue_depth: u32,
    pub app_queue_delay_ns: u64,
    pub inactive_queue_delay_ns: u64,
    pub packet_rx_occupancy: u32,
    pub packet_rx_delay_ns: u64,
    pub packet_tx_occupancy: u32,
    pub packet_tx_delay_ns: u64,
    pub packet_rx_waiters: u32,
    pub packet_tx_waiters: u32,
    pub packet_timer_delay_ns: u64,
    pub external_wake_pending: bool,
    pub packet_parked_executor_busy: bool,
    pub packet_parked_executor_busy_lane_mask: u64,
    /// The vCPUs that should look at the network again: a lane they handle has unread
    /// packets and the guest has taken none for a time slice, or a Packet timer is due.
    pub packet_neglected_vcpu_mask: u64,
}

impl RuntimeCongestionSignal {
    #[inline]
    pub fn add_source(&mut self, source: u64) {
        self.source_mask |= source;
    }

    #[inline]
    pub fn add_executor_source(&mut self, source: u64, delay_ns: u64) {
        self.add_source(source);
        self.has_executor_work = true;
        self.has_donor_protection_work = true;
        self.max_grant_delay_ns = self.max_grant_delay_ns.max(delay_ns);
        self.max_donor_delay_ns = self.max_donor_delay_ns.max(delay_ns);
        self.standing_queue |= delay_ns > 0;
    }

    #[inline]
    pub fn add_donor_protection_source(&mut self, source: u64, delay_ns: u64) {
        self.add_source(source);
        self.has_donor_protection_work = true;
        self.max_donor_delay_ns = self.max_donor_delay_ns.max(delay_ns);
        self.standing_queue |= delay_ns > 0;
    }
}

/// Snapshot of an entire VM's metrics.
#[derive(Debug, Clone, serde::Serialize)]
pub struct VmMetrics {
    pub vm_id: usize,
    pub priority: VmPriorityClass,
    pub guaranteed_cores: usize,
    /// True while Fluxion has loaded the guest and armed vCPU threads, but the
    /// core scheduler has not yet admitted the first vCPU.
    pub startup_pending: bool,
    /// Total vCPU count — the elastic ceiling for this VM.
    pub num_vcpus: usize,
    pub vcpus: Vec<VcpuMetrics>,
    /// Reserved admission slots: Active plus Activating. Pending grants consume
    /// headroom but cannot satisfy a committed donor floor.
    pub active_core_count: usize,
    pub avg_queue_delay_ns: u64,
    /// MAX across active vCPUs of per-vCPU `queue_delay_ns_oldest`; the
    /// trigger-fidelity signal. Exposed via serde for observability.
    pub max_queue_delay_ns: u64,
    pub max_inactive_queue_delay_ns: u64,
    pub total_runqueue_depth: u32,
    pub total_yield_count: u64,
    /// Host-side wake intent for work that is not visible in the guest
    /// runqueue metrics yet, such as a packet for a zero-core VM.
    /// This is internal policy state, not control-plane or telemetry ABI.
    #[serde(skip_serializing)]
    pub external_wake_pending: bool,
    /// The vCPU that got a core last; see [`pick_dormant_vcpu_excluding`].
    #[serde(skip_serializing)]
    pub last_woken: usize,
    /// When this VM got a core last, as a value of the host's TSC. 0 means never.
    #[serde(skip_serializing)]
    pub last_woken_at: u64,
    /// A vCPU has got a core but has not started to look for work yet.
    #[serde(skip_serializing)]
    pub is_waking: bool,
    pub runtime_congestion: RuntimeCongestionSignal,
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
            .filter(|v| matches!(v.state, VcpuState::Active(_) | VcpuState::Activating(_)))
            .count();

        let total_runqueue_depth: u32 = vcpus.iter().map(|v| v.runqueue_depth).sum();
        let total_yield_count: u64 = vcpus.iter().map(|v| v.yield_count).sum();
        let max_inactive_queue_delay_ns = vcpus
            .iter()
            .map(|v| v.inactive_queue_delay_ns)
            .max()
            .unwrap_or(0);

        let (active_delay_sum, active_vcpus) = vcpus
            .iter()
            .filter(|v| matches!(v.state, VcpuState::Active(_)))
            .fold((0u64, 0u64), |(sum, count), v| {
                (sum + v.queue_delay_ns, count + 1)
            });
        let avg_queue_delay_ns = active_delay_sum.checked_div(active_vcpus).unwrap_or(0);

        // MAX across active vCPUs of the oldest-ready-TSC-derived
        // delay. Captures the worst-case head-of-queue wait so a single stuck
        // worker is not diluted by idle siblings. Work on inactive vCPUs counts
        // separately, in `inactive_runnable_pressure_ns`.
        let max_queue_delay_ns = vcpus
            .iter()
            .filter(|v| matches!(v.state, VcpuState::Active(_)))
            .map(|v| v.queue_delay_ns_oldest)
            .max()
            .unwrap_or(0);

        let is_waking = vcpus
            .iter()
            .any(|v| matches!(v.state, VcpuState::Activating(_)));

        let mut metrics = Self {
            vm_id,
            priority,
            guaranteed_cores: scheduling.guaranteed_cores,
            num_vcpus,
            vcpus,
            active_core_count,
            avg_queue_delay_ns,
            max_queue_delay_ns,
            max_inactive_queue_delay_ns,
            total_runqueue_depth,
            total_yield_count,
            startup_pending: false,
            external_wake_pending: false,
            // The first turn is the first vCPU's.
            last_woken: num_vcpus.saturating_sub(1),
            last_woken_at: 0,
            is_waking,
            runtime_congestion: RuntimeCongestionSignal::default(),
        };
        metrics.refresh_app_congestion(QueueDelaySignal::OldestReadyMax);
        metrics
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

    pub fn refresh_app_congestion(&mut self, signal: QueueDelaySignal) {
        let mut congestion = self.runtime_congestion;
        congestion.app_runqueue_depth = self.total_runqueue_depth;
        congestion.app_queue_delay_ns = self.active_branch_delay_ns(signal);
        congestion.inactive_queue_delay_ns = self.inactive_runnable_pressure_ns();

        if self.total_runqueue_depth > 0 {
            congestion.add_executor_source(
                RUNTIME_CONGESTION_SOURCE_APP_RUNQUEUE,
                congestion.app_queue_delay_ns,
            );
        }
        if congestion.inactive_queue_delay_ns > 0 {
            congestion.add_executor_source(
                RUNTIME_CONGESTION_SOURCE_INACTIVE_RUNNABLE,
                congestion.inactive_queue_delay_ns,
            );
        }
        if self.external_wake_pending {
            congestion.external_wake_pending = true;
            let delay_ns = if self.active_core_count == 0 {
                u64::MAX - 1
            } else {
                0
            };
            congestion.add_executor_source(RUNTIME_CONGESTION_SOURCE_EXTERNAL_WAKE, delay_ns);
        }

        self.runtime_congestion = congestion;
    }

    pub fn set_runtime_congestion(&mut self, mut congestion: RuntimeCongestionSignal) {
        congestion.app_runqueue_depth = self.total_runqueue_depth;
        congestion.app_queue_delay_ns = self.max_queue_delay_ns;
        congestion.inactive_queue_delay_ns = self.inactive_runnable_pressure_ns();
        self.runtime_congestion = congestion;
        self.refresh_app_congestion(QueueDelaySignal::OldestReadyMax);
    }

    pub fn runtime_grant_pressure_ns(&self, signal: QueueDelaySignal) -> u64 {
        self.active_branch_delay_ns(signal)
            .max(self.inactive_runnable_pressure_ns())
            .max(self.runtime_congestion.max_grant_delay_ns)
    }

    pub fn runtime_donor_pressure_ns(&self, signal: QueueDelaySignal) -> u64 {
        self.active_branch_delay_ns(signal)
            .max(self.inactive_runnable_pressure_ns())
            .max(self.runtime_congestion.max_donor_delay_ns)
    }

    pub fn has_runtime_executor_work(&self) -> bool {
        self.total_runqueue_depth > 0
            || self.has_stranded_work()
            || self.runtime_congestion.has_executor_work
            || self.external_wake_pending
    }

    pub fn has_packet_donor_protection_pressure(&self, threshold_ns: u64) -> bool {
        let packet_sources = RUNTIME_CONGESTION_SOURCE_PACKET_RX
            | RUNTIME_CONGESTION_SOURCE_PACKET_TX_BACKPRESSURE
            | RUNTIME_CONGESTION_SOURCE_PACKET_TX_WAITER
            | RUNTIME_CONGESTION_SOURCE_PACKET_TIMER;
        self.runtime_congestion.source_mask & packet_sources != 0
            && self.runtime_congestion.max_donor_delay_ns > threshold_ns
    }

    /// Maximum queued-work delay on vCPUs that cannot currently run. Active
    /// VMs can still be congested if work is stuck behind yielded/parked vCPUs.
    #[inline]
    pub fn inactive_runnable_pressure_ns(&self) -> u64 {
        self.vcpus
            .iter()
            .filter(|v| v.has_no_core())
            .map(VcpuMetrics::inactive_queue_pressure_ns)
            .max()
            .unwrap_or(0)
    }

    /// Does a thread wait on a vCPU without a core that any running vCPU could take over?
    pub fn has_movable_work_without_core(&self) -> bool {
        self.vcpus
            .iter()
            .any(|v| v.has_no_core() && v.runqueue_depth > v.pinned_depth)
    }

    #[inline]
    pub fn has_inactive_runnable_pressure(&self, threshold_ns: u64) -> bool {
        self.inactive_runnable_pressure_ns() > threshold_ns
    }

    #[inline]
    pub fn has_current_lc_reclaim_pressure(
        &self,
        threshold_ns: u64,
        signal: QueueDelaySignal,
    ) -> bool {
        self.priority.is_lc()
            && !self.startup_pending
            && self.active_core_count < self.num_vcpus
            && self.has_runtime_executor_work()
            && (self.runtime_grant_pressure_ns(signal) > threshold_ns
                || self.has_inactive_runnable_pressure(threshold_ns))
    }

    /// Does this VM need more cores?
    ///
    /// The zero-core stranded branch is an executor-admission path, not an
    /// elastic-fill path: a VM without an active vCPU gets one recovery core for
    /// any runnable work. The active branch dispatches on `signal`
    /// (`OldestReadyMax` reads `max_queue_delay_ns`, `Avg` reads
    /// `avg_queue_delay_ns`).
    pub fn needs_cores(&self, threshold_ns: u64, signal: QueueDelaySignal) -> bool {
        if self.startup_pending {
            return self.active_core_count == 0;
        }

        if (self.external_wake_pending || self.runtime_congestion.has_executor_work)
            && self.active_core_count == 0
        {
            return true;
        }

        if !self.has_runtime_executor_work() {
            return false;
        }

        if self.active_core_count == 0 {
            self.has_stranded_work() || self.runtime_congestion.has_executor_work
        } else {
            self.runtime_grant_pressure_ns(signal) > threshold_ns
                || self.has_inactive_runnable_pressure(threshold_ns)
        }
    }

    /// Sorts VMs of the same priority that want a core. The lowest one is next.
    ///
    /// VMs without a core go first and take turns, whatever they need it for. A packet
    /// counts as urgent from the start. By urgency, two VMs with many packets would pass a
    /// core to each other, and one that only computes would never get it.
    fn turn_order(&self, granted: usize) -> (bool, u64) {
        match self.active_core_count + granted {
            0 => (false, self.last_woken_at),
            _ => (true, 0),
        }
    }

    pub fn has_stranded_work(&self) -> bool {
        self.active_core_count == 0 && self.total_runqueue_depth > 0
    }

    /// Pressure signal used for grant ordering. See `needs_cores` for the
    /// stranded-vs-active branch semantics.
    pub fn grant_pressure_ns(&self, signal: QueueDelaySignal) -> u64 {
        if self.startup_pending {
            return u64::MAX;
        }

        if (self.external_wake_pending || self.runtime_congestion.has_executor_work)
            && self.active_core_count == 0
        {
            return u64::MAX - 1;
        }

        if self.active_core_count == 0 {
            self.inactive_runnable_pressure_ns()
                .max(self.runtime_congestion.max_grant_delay_ns)
        } else {
            self.runtime_grant_pressure_ns(signal)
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
    ///
    /// Not part of the default build. The preempt-mode policy
    /// uses [`Self::is_eligible_donor`] / [`Self::donatable_cores`]
    /// and consults the delay signal only as a sort tiebreaker inside
    /// [`Orchestrator::select_donor_for_needer`]. This method is compiled in
    /// only under the `harvest-mechanism-donation` feature, for preemption vs
    /// donation comparisons.
    #[cfg(feature = "harvest-mechanism-donation")]
    pub fn can_donate(&self, threshold_ns: u64, signal: QueueDelaySignal) -> bool {
        self.committed_core_count() > self.guaranteed_cores
            && self.runtime_donor_pressure_ns(signal) < threshold_ns
    }

    /// Pick the best vCPU to park (lowest queue depth among active vCPUs).
    pub fn pick_donor_vcpu(&self) -> Option<usize> {
        self.vcpus
            .iter()
            .filter(|v| matches!(v.state, VcpuState::Active(_)))
            .min_by_key(|v| v.parking_cost())
            .map(|v| v.vcpu_id)
    }

    fn vcpu(&self, vcpu_id: usize) -> Option<&VcpuMetrics> {
        self.vcpus.iter().find(|v| v.vcpu_id == vcpu_id)
    }

    /// The vCPUs that have a core which this VM may use, with that core.
    fn vcpus_with_core(
        &self,
        allowed_by_vm: &HashMap<usize, &FixedBitSet>,
    ) -> impl Iterator<Item = (&VcpuMetrics, usize)> {
        self.vcpus
            .iter()
            .filter(|v| matches!(v.state, VcpuState::Active(_)))
            .filter_map(|v| v.core_id.map(|core_id| (v, core_id)))
            .filter(|&(_, core_id)| core_allowed_for_vm(allowed_by_vm, self.vm_id, core_id))
    }

    /// Pick the best inactive vCPU to wake.
    pub fn pick_dormant_vcpu(&self) -> Option<usize> {
        pick_dormant_vcpu_excluding(self, &HashSet::new())
    }

    pub fn can_receive_preempted_core_from(&self, donor: &Self) -> bool {
        self.priority.can_preempt(donor.priority)
    }

    /// Backend-confirmed capacity. Pending grants reserve headroom separately.
    pub fn committed_core_count(&self) -> usize {
        self.vcpus
            .iter()
            .filter(|v| matches!(v.state, VcpuState::Active(_)))
            .count()
    }

    pub fn surplus_cores(&self) -> usize {
        self.committed_core_count()
            .saturating_sub(self.guaranteed_cores)
    }

    /// Number of cores this VM can donate WITHOUT dropping below its
    /// `guaranteed_cores` floor. An alias of [`Self::surplus_cores`]
    /// that expresses the "structural donor eligibility" intent — the preempt
    /// path (`select_donor_for_needer`) reads only this, never the delay
    /// signal.
    #[inline]
    pub fn donatable_cores(&self) -> usize {
        self.committed_core_count()
            .saturating_sub(self.guaranteed_cores)
    }

    /// Structural donor eligibility: has surplus cores above
    /// the guaranteed floor, nothing else. The delay signal is consulted ONLY
    /// as a sort tiebreaker inside `select_donor_for_needer`, never as a gate.
    #[inline]
    pub fn is_eligible_donor(&self) -> bool {
        self.donatable_cores() > 0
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
/// Three shapes share this struct:
///
/// * **Harvest** (`from_pool = false`): take a core from an active donor VM
///   (`donor_vm`, `donor_vcpu`) and hand it to the recipient. This is the only
///   event kind that produces a `HarvestEvent` record.
/// * **Turn** (a harvest with `donor_vm == recipient_vm`): hand a core of a VM to
///   another of its vCPUs. The VM keeps as many cores as it had, so no
///   `HarvestEvent` is emitted.
/// * **Pool activation** (`from_pool = true`): assign an unowned core from
///   the orchestrator's free-core pool to the recipient. No donor is
///   involved, no donor harm to attribute, and no `HarvestEvent` is emitted.
///   `donor_vm` / `donor_vcpu` carry [`POOL_ACTIVATION_SENTINEL`] and MUST
///   NOT be read as real VM ids — `actuate()` branches on `from_pool`
///   before any donor-facing code runs. An idle core is free for the taking
///   with no donor-harm attribution.
#[derive(Debug, Clone)]
pub struct ReallocationDecision {
    pub donor_vm: usize,
    pub donor_vcpu: usize,
    pub recipient_vm: usize,
    pub recipient_vcpu: usize,
    pub core_id: usize,
    /// When `true`, this is a pool activation: the core came from the
    /// orchestrator's free-core pool, and `donor_vm`/`donor_vcpu` are
    /// [`POOL_ACTIVATION_SENTINEL`] placeholders. `false` for a
    /// harvest (see `ReallocationDecision::harvest`).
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

    /// Hand a core from one vCPU to another of the same VM.
    fn turn(vm_id: usize, from_vcpu: usize, to_vcpu: usize, core_id: usize) -> Self {
        Self::harvest(vm_id, from_vcpu, vm_id, to_vcpu, core_id)
    }

    /// Whether the core stays with its VM and only changes the vCPU.
    pub fn is_turn(&self) -> bool {
        !self.from_pool && self.donor_vm == self.recipient_vm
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

/// Cumulative host-side observability for core-allocation policy decisions.
///
/// This is not guest ABI. It exists so workload gates can distinguish
/// Packet/backend pressure from allocator-policy pressure.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, serde::Serialize)]
pub struct PolicyCounters {
    pub plan_calls: u64,
    pub lc_congested_ticks: u64,
    pub lc_congested_vm_observations: u64,
    pub lc_pool_grants: u64,
    pub non_lc_pool_grants: u64,
    pub non_lc_pool_suppressed_while_lc_congested: u64,
    pub pool_to_non_lc_while_lc_congested: u64,
    pub lc_harvest_grants: u64,
    pub multi_harvest_grants: u64,
    pub pair_cooldown_blocks: u64,
    pub lc_pair_cooldown_blocks: u64,
    pub min_hold_blocks: u64,
    pub no_donor_surplus_blocks: u64,
    pub donor_floor_blocks: u64,
    pub donor_burst_floor_blocks: u64,
    /// Cores that went from one vCPU to another of the same VM.
    pub vcpu_turns: u64,
}

impl PolicyCounters {
    fn add_assign_saturating(&mut self, other: Self) {
        macro_rules! add {
            ($field:ident) => {
                self.$field = self.$field.saturating_add(other.$field);
            };
        }
        add!(plan_calls);
        add!(lc_congested_ticks);
        add!(lc_congested_vm_observations);
        add!(lc_pool_grants);
        add!(non_lc_pool_grants);
        add!(non_lc_pool_suppressed_while_lc_congested);
        add!(pool_to_non_lc_while_lc_congested);
        add!(lc_harvest_grants);
        add!(multi_harvest_grants);
        add!(pair_cooldown_blocks);
        add!(lc_pair_cooldown_blocks);
        add!(min_hold_blocks);
        add!(no_donor_surplus_blocks);
        add!(donor_floor_blocks);
        add!(donor_burst_floor_blocks);
        add!(vcpu_turns);
    }
}

/// Does the given VM "want more" idle-pool cores on the current tick?
///
/// This is demand-driven admission, not eager fill: a VM below its elastic
/// ceiling qualifies only when it has explicit startup/external wake intent,
/// one zero-core stranded-work recovery need, or real queue-delay pressure.
/// A nonempty runqueue on an already-active VM is insufficient.
/// `guaranteed_cores` remains a reservation/floor/scoring input, not an
/// idle-core claim.
#[inline]
pub fn wants_more(vm: &VmMetrics, threshold_ns: u64, signal: QueueDelaySignal) -> bool {
    wants_more_effective(vm, 0, threshold_ns, signal)
}

/// Generalised [`wants_more`] that lets callers account for pool-core grants
/// already emitted earlier on the same tick. `extra_granted` is the number
/// of pool-activation decisions the current plan has issued for `vm` so
/// far; the effective active-core count is `vm.active_core_count + extra`.
///
/// Kept package-private because the only caller is the multi-core Phase 2
/// loop in `plan_reallocations_with_reserved`: the outer `wants_more` wrapper
/// is the test-facing API.
#[inline]
fn wants_more_effective(
    vm: &VmMetrics,
    extra_granted: usize,
    threshold_ns: u64,
    signal: QueueDelaySignal,
) -> bool {
    let effective_active = vm.active_core_count + extra_granted;
    if effective_active >= vm.num_vcpus {
        return false;
    }
    if vm.startup_pending {
        return effective_active == 0;
    }
    if (vm.external_wake_pending || vm.runtime_congestion.has_executor_work)
        && effective_active == 0
    {
        return effective_active == 0;
    }
    let has_demand = vm.has_runtime_executor_work();
    if !has_demand {
        return false;
    }

    if effective_active == 0 {
        vm.has_stranded_work() || vm.runtime_congestion.has_executor_work
    } else {
        vm.runtime_grant_pressure_ns(signal) > threshold_ns
            || vm.has_inactive_runnable_pressure(threshold_ns)
    }
}

/// Pick the best inactive vCPU on `vm` whose `vcpu_id` is not in `excluded`.
///
/// Some threads can only run on one vCPU, so the order matters. First are the stopped
/// vCPUs and those whose work has waited for a whole turn, next the others with queued
/// threads. Within each group they take turns, from the one after `last_woken` on:
/// threads of two vCPUs can wake each other all the time, and a third vCPU would hardly
/// ever get the core. An empty vCPU goes last. It would find nothing to run and yield,
/// and the next pass would wake it again.
///
/// Skips vCPUs that have already been allocated pool cores earlier in the
/// current tick (tracked in `excluded`). Used by the Phase 2 loop so a
/// single VM can claim multiple pool cores without aliasing on the stale
/// pre-tick snapshot — `VmMetrics::vcpus` is not mutated as decisions are
/// emitted.
#[inline]
fn pick_dormant_vcpu_excluding(vm: &VmMetrics, excluded: &HashSet<usize>) -> Option<usize> {
    vm.vcpus
        .iter()
        .filter(|v| v.state == VcpuState::Dormant || v.state.needs_explicit_wake())
        .filter(|v| !excluded.contains(&v.vcpu_id))
        .min_by_key(|v| {
            let turn = if v.runqueue_depth > 0 {
                (v.vcpu_id + vm.num_vcpus - vm.last_woken - 1) % vm.num_vcpus
            } else {
                0
            };
            (!v.turn_is_due(), v.runqueue_depth == 0, turn)
        })
        .map(|v| v.vcpu_id)
}

#[inline]
fn pick_donor_vcpu_for_recipient(
    donor: &VmMetrics,
    excluded: &HashSet<usize>,
    allowed_by_vm: &HashMap<usize, &FixedBitSet>,
    recipient_vm_id: usize,
) -> Option<(usize, usize)> {
    donor
        .vcpus
        .iter()
        .filter(|v| matches!(v.state, VcpuState::Active(_)))
        .filter(|v| !excluded.contains(&v.vcpu_id))
        .filter_map(|v| v.core_id.map(|core_id| (v, core_id)))
        .filter(|(_, core_id)| core_allowed_for_vm(allowed_by_vm, recipient_vm_id, *core_id))
        .min_by_key(|(v, _)| v.parking_cost())
        .map(|(v, core_id)| (v.vcpu_id, core_id))
}

#[inline]
fn effective_active_count(vm: &VmMetrics, extra_granted: usize, donor_taken: usize) -> usize {
    vm.active_core_count
        .saturating_add(extra_granted)
        .saturating_sub(donor_taken)
}

#[inline]
fn lc_fast_reclaim_recipient_target_met(
    needer: &VmMetrics,
    extra_granted: usize,
    burst_target_cores: usize,
) -> bool {
    effective_active_count(needer, extra_granted, 0)
        >= needer.guaranteed_cores.saturating_add(burst_target_cores)
}

#[inline]
fn can_receive_with_grants(vm: &VmMetrics, extra_granted: usize, active_limit: usize) -> bool {
    vm.active_core_count + extra_granted < vm.num_vcpus.min(active_limit)
}

#[inline]
fn can_receive_with_allowed(
    vm: &VmMetrics,
    extra_granted: usize,
    active_limit: usize,
    allowed_cores: Option<&FixedBitSet>,
) -> bool {
    let allowed_cap = allowed_cores
        .map(|cores| cores.count_ones(..))
        .unwrap_or(active_limit);
    vm.active_core_count + extra_granted < vm.num_vcpus.min(active_limit).min(allowed_cap)
}

#[inline]
fn core_allowed_for_vm(
    allowed_by_vm: &HashMap<usize, &FixedBitSet>,
    vm_id: usize,
    core_id: usize,
) -> bool {
    match allowed_by_vm.get(&vm_id) {
        Some(allowed) => core_id < allowed.len() && allowed.contains(core_id),
        None => true,
    }
}

#[inline]
fn has_dormant_vcpu_with_grants(
    vm: &VmMetrics,
    consumed_dormant: &HashMap<usize, HashSet<usize>>,
) -> bool {
    let empty = HashSet::new();
    let consumed = consumed_dormant.get(&vm.vm_id).unwrap_or(&empty);
    pick_dormant_vcpu_excluding(vm, consumed).is_some()
}

/// Score a candidate VM for receiving a specific idle core.
///
/// Terms (all weighted by `n_cores = active_core_limit` so that a weaker
/// term cannot outweigh a stronger one at the per-VM / per-tick scales we
/// operate on):
///
/// * `has_resv * n_cores * 4` — this VM reserved `core` for its
///   `guaranteed_cores` floor. Dominant term: if ANY
///   candidate reserved the specific core under evaluation, that candidate
///   wins regardless of priority or burst.
/// * `is_lc  * n_cores * 2` — priority tiebreaker. LC beats BE at equal
///   reservation.
/// * `burst_score = n_cores - max(active - guaranteed, 0)` — within the
///   same (reservation, priority) bucket, VMs furthest below their
///   guaranteed floor score highest. A VM at its burst ceiling scores less
///   than one holding only its floor, preserving fairness across BE VMs.
///
/// `reserved_cores` is passed by reference rather than lived on
/// [`VmMetrics`] because the reservation lives on [`fluxion::ManagedVm`] and
/// VmMetrics is a tick-time snapshot — copying the bitmap into every
/// snapshot would add allocator traffic on the hot path. Callers that do
/// not track reservations (most unit tests) can pass an empty bitmap; the
/// scoring degrades gracefully to `is_lc * n_cores * 2 + burst_score`.
///
/// Returns an `i32`; at realistic `active_core_limit` values (≤ 1024 in
/// practice) the sum cannot overflow. `core` is compared against the
/// bitmap's capacity via [`FixedBitSet::contains`] which returns `false`
/// out-of-range — no panic on cores past the bitmap's width.
pub fn score_vm_for_core(
    vm: &VmMetrics,
    reserved_cores: &FixedBitSet,
    core: usize,
    n_cores: usize,
) -> i32 {
    let has_resv = (core < reserved_cores.len() && reserved_cores.contains(core)) as i32;
    let is_lc = vm.priority.is_lc() as i32;
    let burst = vm.active_core_count.saturating_sub(vm.guaranteed_cores) as i32;
    let burst_score = (n_cores as i32) - burst.max(0);
    has_resv * (n_cores as i32) * 4 + is_lc * (n_cores as i32) * 2 + burst_score
}

/// Failure modes for [`Orchestrator::acquire_reserved_cores`].
///
/// Returned when the global `ias_reserved_cores` bitmap cannot satisfy the
/// requested guaranteed-core count; the attach is rejected, and the partial
/// per-VM bitmap is rolled back.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ReservedCoresError {
    /// Fewer than `requested` unreserved cores exist among the caller's
    /// candidate set. `available` is the count the scan managed to find
    /// before running out of candidates.
    NotEnoughUnreserved { requested: usize, available: usize },
}

impl ReservedCoresError {
    /// Default capacity for the per-VM reserved-core bitmap returned by
    /// [`Orchestrator::acquire_reserved_cores`]. Matches
    /// `fluxion::managed_vm::RESERVED_CORES_CAPACITY`; kept in sync at this
    /// layer so `hyperflux-vmm` doesn't need a fluxion dep.
    pub const CAPACITY: usize = 256;
}

impl fmt::Display for ReservedCoresError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::NotEnoughUnreserved {
                requested,
                available,
            } => write!(
                f,
                "not enough unreserved cores: requested {requested}, available {available}"
            ),
        }
    }
}

impl std::error::Error for ReservedCoresError {}

/// A record of a core allocation, for hysteresis tracking.
#[derive(Debug, Clone)]
#[allow(dead_code)]
pub(crate) struct CoreAllocation {
    vm_id: usize,
    vcpu_id: usize,
    core_id: usize,
    assigned_at: Instant,
    /// When the VM got the core. A turn within the VM does not change this.
    vm_since: Instant,
}

/// The core reallocation orchestrator.
///
/// Plans which vCPUs of the attached VMs get the managed cores, including moves
/// of a core from one VM to another.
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
    /// Physical cores that are currently unowned and free for the taking.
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
    ///
    /// Stored as a [`FixedBitSet`] rather than `Vec<usize>` so
    /// membership tests and reserved-affinity intersections collapse to a
    /// single bitwise AND instead of O(N) linear probes. The set grows on
    /// demand as cores are inserted — the orchestrator does not know
    /// `managed_host_cores` at construction time, so callers (or the
    /// dataplane's per-tick rebuild) implicitly size the bitmap.
    free_core_pool: RefCell<FixedBitSet>,
    /// Union of every attached VM's `reserved_cores`.
    ///
    /// Each bit set here means "some attached VM has reserved this core as
    /// part of its `guaranteed_cores` floor". By
    /// invariant, reserved sets are disjoint across VMs, so the bit count is
    /// exactly `∑ guaranteed_cores` over currently-attached VMs.
    ///
    /// Mutated by [`Self::acquire_reserved_cores`] at attach and
    /// [`Self::release_reserved_cores`] at detach. `RefCell` matches the
    /// single-threaded dedicated-core model used by `free_core_pool` and
    /// `pair_cooldowns`. The bitmap grows on demand via
    /// `FixedBitSet::grow_and_insert`, so the orchestrator does not need to
    /// know `managed_host_cores` at construction time.
    ias_reserved_cores: RefCell<FixedBitSet>,
    /// Current LC congestion set.
    ///
    /// A VM is present only while the latest policy sample shows queue-delay
    /// pressure or parked-executor pressure. Congestion clears immediately on a
    /// below-threshold sample; keeping this state current instead of
    /// timed/sticky avoids converting
    /// sparse Packet microbursts into durable core demand.
    congested_lc_vms: RefCell<HashSet<usize>>,
    /// Cumulative policy observability counters.
    policy_counters: RefCell<PolicyCounters>,
}

impl Orchestrator {
    /// Create a new orchestrator with the given configuration.
    pub fn new(config: OrchestratorConfig) -> Self {
        Self {
            config,
            core_allocations: Vec::new(),
            pair_cooldowns: RefCell::new(HashMap::new()),
            // Start with a zero-width bitmap; grows on first insert via
            // `FixedBitSet::grow_and_insert` in `return_core_to_pool` /
            // `set_free_pool`. The dataplane's per-tick rebuild quickly
            // saturates capacity to `managed_host_cores`.
            free_core_pool: RefCell::new(FixedBitSet::new()),
            // Start empty; grows on demand as VMs attach and reserve cores
            // (see `acquire_reserved_cores`). The orchestrator does not know
            // managed_host_cores at construction time.
            ias_reserved_cores: RefCell::new(FixedBitSet::new()),
            congested_lc_vms: RefCell::new(HashSet::new()),
            policy_counters: RefCell::new(PolicyCounters::default()),
        }
    }

    /// Create an orchestrator with default configuration.
    pub fn with_defaults() -> Self {
        Self::new(OrchestratorConfig::default())
    }

    /// Read metrics from a VM's control plane.
    ///
    /// Reads metrics directly from the mmap'd shared VcpuControlBlock memory.
    /// The guest runtime publishes runqueue_depth, queue_delay_ns, yield_count, and the
    /// `oldest_ready_tsc` head-of-queue TSC via volatile writes; we read
    /// them back via volatile reads.
    ///
    /// `tsc_offsets` and `host_tsc_khz` feed the host-side translation of
    /// the raw guest TSC into nanoseconds (see
    /// [`crate::metrics::vcpu_queue_delay_ns`]). `host_tsc_now()` is sampled
    /// ONCE per call, outside the per-vCPU loop, to keep the TSC read cost
    /// down.
    #[allow(clippy::too_many_arguments)]
    pub fn read_vm_metrics(
        &self,
        vm_id: usize,
        priority: VmPriorityClass,
        scheduling: VmSchedulingConfig,
        control: &ControlPlane,
        tsc_offsets: &[i64],
        host_tsc_khz: u64,
        startup_pending: bool,
    ) -> VmMetrics {
        let num_vcpus = control.num_vcpus();
        let mut vcpus = Vec::with_capacity(num_vcpus);

        // Sample host TSC once per tick, before the vCPU loop.
        let host_now_tsc = crate::host_tsc::host_tsc_now();

        for i in 0..num_vcpus {
            let state = control.vcpu_state(i);
            let core_id = control.core_assignment(i);
            let VcpuControlMetrics {
                runqueue_depth,
                pinned_depth,
                queue_delay_ns,
                yield_count,
            } = control.read_metrics_snapshot(i);
            let oldest_ready_tsc = control.read_oldest_ready_tsc(i);
            let tsc_offset = tsc_offsets.get(i).copied().unwrap_or(0);
            let queue_delay_ns_oldest = crate::metrics::vcpu_queue_delay_ns(
                oldest_ready_tsc,
                host_now_tsc,
                tsc_offset,
                host_tsc_khz,
            );

            let mut vcpu = VcpuMetrics {
                vcpu_id: i,
                state,
                core_id,
                sleeps_on_host: control.sleeps_on_host(i),
                runqueue_depth,
                pinned_depth,
                queue_delay_ns,
                inactive_queue_delay_ns: queue_delay_ns,
                yield_count,
                queue_delay_ns_oldest,
            };
            if state == VcpuState::Stopped {
                // The thread that ran when the host stopped the vCPU.
                vcpu.count_unqueued_thread(control.stopped_for(i).as_nanos() as u64);
            } else if state == VcpuState::Detached {
                vcpu.count_only_movable_threads();
            } else if state.needs_explicit_wake() {
                // The threads that sleep there, once the first one's time is up.
                let overdue_ns = crate::metrics::vcpu_queue_delay_ns(
                    control.read_sleep_deadline(i),
                    host_now_tsc,
                    tsc_offset,
                    host_tsc_khz,
                );
                if overdue_ns > 0 {
                    vcpu.count_unqueued_thread(overdue_ns);
                }
            }
            vcpus.push(vcpu);
        }

        let mut metrics = VmMetrics::from_vcpus_with_priority_and_scheduling(
            vm_id, priority, scheduling, num_vcpus, vcpus,
        );
        metrics.startup_pending = startup_pending;
        metrics.last_woken = control.last_woken();
        metrics.last_woken_at = control.last_woken_at();
        metrics.is_waking |= self.wake_is_pending(&metrics, control, host_now_tsc, host_tsc_khz);
        metrics.refresh_app_congestion(self.config.queue_delay_signal);
        metrics
    }

    /// Whether the guest has yet to notice that its last woken vCPU has a core.
    ///
    /// This has a time limit, because the guest decides when it notices. One that never
    /// does, or that first goes on with the thread in which the host had stopped it, can
    /// still get more cores.
    fn wake_is_pending(
        &self,
        vm: &VmMetrics,
        control: &ControlPlane,
        host_now_tsc: u64,
        host_tsc_khz: u64,
    ) -> bool {
        // Both times are the host's, so there is no offset.
        let woken_for_ns =
            crate::metrics::vcpu_queue_delay_ns(vm.last_woken_at, host_now_tsc, 0, host_tsc_khz);
        vm.vcpu(vm.last_woken)
            .is_some_and(|v| matches!(v.state, VcpuState::Active(_)))
            && control.check_status(vm.last_woken) == ControlStatus::Idle
            && u128::from(woken_for_ns) < self.config.min_hold_time.as_nanos()
    }

    /// Feature-gated alongside [`VmMetrics::can_donate`]. The only
    /// caller is the `HarvestMechanism::Donation` branch of
    /// [`Self::plan_reallocations_with_reserved`], which is itself gated
    /// behind `harvest-mechanism-donation`.
    #[cfg(feature = "harvest-mechanism-donation")]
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
                a.runtime_donor_pressure_ns(signal)
                    .cmp(&b.runtime_donor_pressure_ns(signal))
            })
            .then_with(|| b.surplus_cores().cmp(&a.surplus_cores()))
    }

    pub fn core_meets_min_hold_time(&self, core_id: usize, now: Instant) -> bool {
        self.core_assigned_at(core_id)
            .is_none_or(|at| now.duration_since(at) >= self.config.min_hold_time)
    }

    /// When the core got its current vCPU, if this was recorded.
    fn core_assigned_at(&self, core_id: usize) -> Option<Instant> {
        self.core_allocation(core_id).map(|alloc| alloc.assigned_at)
    }

    /// Whether the VM with this core has had it for a whole turn.
    fn vm_had_its_turn(&self, core_id: usize, now: Instant) -> bool {
        self.core_allocation(core_id)
            .is_none_or(|alloc| now.duration_since(alloc.vm_since) >= VCPU_TURN)
    }

    fn core_allocation(&self, core_id: usize) -> Option<&CoreAllocation> {
        self.core_allocations
            .iter()
            .find(|alloc| alloc.core_id == core_id)
    }

    /// Return cumulative policy counters for Fluxion Info and telemetry.
    pub fn policy_counters(&self) -> PolicyCounters {
        *self.policy_counters.borrow()
    }

    fn add_policy_counters(&self, delta: PolicyCounters) {
        self.policy_counters
            .borrow_mut()
            .add_assign_saturating(delta);
    }

    fn refresh_lc_congestion_state(&self, vm_metrics: &[VmMetrics]) {
        let signal = self.config.queue_delay_signal;
        let threshold = self.config.queue_delay_grant_threshold_ns;
        let active_limit = self.config.active_core_limit;
        let mut congested = self.congested_lc_vms.borrow_mut();
        congested.retain(|vm_id| vm_metrics.iter().any(|vm| vm.vm_id == *vm_id));
        for vm in vm_metrics {
            if !vm.priority.is_lc() || vm.startup_pending {
                congested.remove(&vm.vm_id);
                continue;
            }
            let has_headroom = vm.active_core_count < vm.num_vcpus.min(active_limit);
            let has_demand = vm.has_runtime_executor_work();
            let pressure = vm.runtime_grant_pressure_ns(signal) > threshold
                || vm.has_inactive_runnable_pressure(threshold);
            if has_headroom && has_demand && pressure {
                congested.insert(vm.vm_id);
            } else {
                congested.remove(&vm.vm_id);
            }
        }
    }

    fn is_lc_congested_effective(&self, vm: &VmMetrics, extra_granted: usize) -> bool {
        if !vm.priority.is_lc() || vm.startup_pending {
            return false;
        }
        if !can_receive_with_grants(vm, extra_granted, self.config.active_core_limit) {
            return false;
        }
        if !vm.has_runtime_executor_work() {
            return false;
        }
        let threshold = self.config.queue_delay_grant_threshold_ns;
        let signal = self.config.queue_delay_signal;
        vm.runtime_grant_pressure_ns(signal) > threshold
            || vm.has_inactive_runnable_pressure(threshold)
            || self.congested_lc_vms.borrow().contains(&vm.vm_id)
    }

    fn has_current_lc_fast_reclaim_pressure(&self, vm: &VmMetrics, extra_granted: usize) -> bool {
        if !vm.priority.is_lc() || vm.startup_pending {
            return false;
        }
        if !can_receive_with_grants(vm, extra_granted, self.config.active_core_limit) {
            return false;
        }
        if !vm.has_runtime_executor_work() {
            return false;
        }
        let threshold = self
            .config
            .queue_delay_grant_threshold_ns
            .max(LC_FAST_RECLAIM_PRESSURE_NS);
        let signal = self.config.queue_delay_signal;
        vm.runtime_grant_pressure_ns(signal) > threshold
            || vm.has_inactive_runnable_pressure(threshold)
    }

    /// Whether a VM has to wait until its last grant has had an effect.
    ///
    /// A grant lowers the delay only once its vCPU runs. A second one before then answers
    /// the same delay twice and wakes a vCPU that finds nothing to do. So a VM gets one
    /// core at a time. Caladan skips the next congestion check of a process after adding a
    /// core for the same reason. An LC VM with a delay at the fast-reclaim level is losing
    /// a burst and may get several at once.
    fn grant_must_wait(&self, vm: &VmMetrics, granted_this_pass: usize) -> bool {
        (granted_this_pass > 0 || vm.is_waking)
            && !self.has_current_lc_fast_reclaim_pressure(vm, granted_this_pass)
    }

    fn has_current_lc_reclaim_pressure(&self, vm: &VmMetrics, extra_granted: usize) -> bool {
        if !vm.priority.is_lc() || vm.startup_pending {
            return false;
        }
        if !can_receive_with_grants(vm, extra_granted, self.config.active_core_limit) {
            return false;
        }
        if !vm.has_runtime_executor_work() {
            return false;
        }
        let threshold = self.config.queue_delay_grant_threshold_ns;
        let signal = self.config.queue_delay_signal;
        vm.runtime_grant_pressure_ns(signal) > threshold
            || vm.has_inactive_runnable_pressure(threshold)
    }

    /// Pick the least-disruptive donor for `needer` under the preempt
    /// mechanism. Eligibility is purely structural: any VM with
    /// `donatable_cores > 0` whose priority permits preemption and whose
    /// directed pair with the needer is not in cooldown. The donor's own
    /// queue-delay does NOT gate eligibility: a congested BE VM with surplus
    /// cores can still give one up.
    ///
    /// Sort order: primary `grant_pressure_ns` ascending
    /// (least-congested donor first — smaller disruption cost), tiebreak on
    /// `donatable_cores` descending (donor with more surplus is preferred —
    /// preserves more buffer) inside an already-priority-filtered candidate
    /// set.
    ///
    /// `used_donors` carries the donor `vm_id`s already consumed on the
    /// current tick so a single donor can contribute at most one core per
    /// tick. The function
    /// also enforces `min_hold_time` on the donor's selected core; a failed
    /// hold-time check returns `None` rather than probing the next-best
    /// donor: the policy yields this tick and retries next tick.
    ///
    /// LC protection: an LC recipient with current grant-threshold pressure
    /// bypasses the full directed pair cooldown when reclaiming surplus BE
    /// cores. The structural donor floor, priority gate, and min-hold check
    /// still apply; only the anti-oscillation cooldown is relaxed.
    #[cfg(test)]
    pub(crate) fn select_donor_for_needer<'a>(
        &self,
        needer: &VmMetrics,
        vms: &'a [VmMetrics],
        now: Instant,
        used_donors: &HashSet<usize>,
    ) -> Option<(&'a VmMetrics, usize, usize)> {
        let pair_cooldown = Duration::from_millis(self.config.cooldown_ms);
        let signal = self.config.queue_delay_signal;
        let pair_cooldowns = self.pair_cooldowns.borrow();

        let mut candidates: Vec<&'a VmMetrics> = vms
            .iter()
            .filter(|d| d.vm_id != needer.vm_id)
            .filter(|d| !used_donors.contains(&d.vm_id))
            .filter(|d| d.donatable_cores() > 0)
            .filter(|d| needer.can_receive_preempted_core_from(d))
            .filter(|d| {
                let lc_reclaim_pressure = needer.has_current_lc_reclaim_pressure(
                    self.config.queue_delay_grant_threshold_ns,
                    signal,
                ) && !d.priority.is_lc();
                let pair_key = (d.vm_id, needer.vm_id);
                match pair_cooldowns.get(&pair_key) {
                    Some(_) if lc_reclaim_pressure => true,
                    Some(&ts) => now.duration_since(ts) >= pair_cooldown,
                    None => true,
                }
            })
            .collect();

        if candidates.is_empty() {
            return None;
        }

        // Pressure-asc → surplus-desc tiebreak. The delay
        // signal is an ORDERING input, not an ELIGIBILITY gate.
        candidates.sort_by(|a, b| {
            a.runtime_donor_pressure_ns(signal)
                .cmp(&b.runtime_donor_pressure_ns(signal))
                .then_with(|| b.donatable_cores().cmp(&a.donatable_cores()))
        });

        let donor = candidates[0];
        let donor_vcpu = donor.pick_donor_vcpu()?;
        let core_id = donor
            .vcpus
            .iter()
            .find(|v| v.vcpu_id == donor_vcpu)
            .and_then(|v| v.core_id)?;
        if !self.core_meets_min_hold_time(core_id, now) {
            return None;
        }
        Some((donor, donor_vcpu, core_id))
    }

    /// Push a physical core into the free-core pool.
    ///
    /// Called by the dataplane (or tests) when a core becomes unowned — for
    /// example, after a voluntary park transitions a VM's
    /// `active_core_count` to 0. Does NOT emit any harvest event: a pool
    /// entry has no donor to attribute harm to. Idempotent with respect to
    /// duplicates: the bitmap repr makes re-insertion a no-op at the bit
    /// level. The dataplane's per-tick [`set_free_pool`] rebuild is the
    /// primary mechanism and clears the bitmap anyway; this method is
    /// exposed for direct-pushes and unit-test scenarios.
    pub fn return_core_to_pool(&self, core_id: usize) {
        let mut pool = self.free_core_pool.borrow_mut();
        // Grow the bitmap on demand — `FixedBitSet::grow_and_insert` is the
        // standard pattern for "set this bit, extending if needed".
        pool.grow_and_insert(core_id);
    }

    /// Pop a core from the free-core pool, if any are available.
    ///
    /// `plan_reallocations` uses this to satisfy needers pool-first, before
    /// falling through to the donor-hunt loop. Returns `None` when the pool
    /// is empty (i.e. every managed core is currently owned by some VM's
    /// Active/Parking vCPU).
    ///
    /// Returns the lowest set bit (deterministic core-id order). Callers treat
    /// the pool as a set and must not rely on the order.
    pub fn try_take_core_from_pool(&self) -> Option<usize> {
        let mut pool = self.free_core_pool.borrow_mut();
        let first = pool.ones().next()?;
        pool.remove(first);
        Some(first)
    }

    pub fn try_take_specific_core_from_pool(&self, core_id: usize) -> bool {
        let mut pool = self.free_core_pool.borrow_mut();
        if !pool.contains(core_id) {
            return false;
        }
        pool.remove(core_id);
        true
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
        for core in cores {
            // `grow_and_insert` handles the "bit exceeds current capacity"
            // case and deduplicates repeats implicitly (setting an already-
            // set bit is a no-op).
            pool.grow_and_insert(core);
        }
    }

    /// Current number of cores in the free-core pool. Test-facing observability.
    pub fn free_core_pool_len(&self) -> usize {
        self.free_core_pool.borrow().count_ones(..)
    }

    /// Reserve `count` physical cores from `candidate_cores` for a newly
    /// attaching VM.
    ///
    /// Iterates `candidate_cores` in the order given, picking the first
    /// `count` cores not yet set in [`Self::ias_reserved_cores`]. On success,
    /// returns a [`FixedBitSet`] sized to [`ReservedCoresError::CAPACITY`]
    /// (i.e. the caller's `RESERVED_CORES_CAPACITY`-wide ManagedVm field) with
    /// exactly `count` bits set, AND marks those same bits in the orchestrator-
    /// global bitmap so subsequent attaches cannot double-reserve.
    ///
    /// Fails with `Err(ReservedCoresError::NotEnoughUnreserved { .. })` when
    /// fewer than `count` unreserved candidates exist; the global bitmap is
    /// left untouched on failure.
    ///
    /// `count == 0` is a no-op that returns an empty bitmap without growing
    /// the global set.
    pub fn acquire_reserved_cores(
        &self,
        count: usize,
        candidate_cores: &[usize],
    ) -> Result<FixedBitSet, ReservedCoresError> {
        // Work on a scratch copy so the rollback semantics ("global untouched
        // on failure") are automatic — we only commit at the end.
        let mut global = self.ias_reserved_cores.borrow_mut();
        let mut assigned = FixedBitSet::with_capacity(ReservedCoresError::CAPACITY);
        if count == 0 {
            return Ok(assigned);
        }
        let mut picks = Vec::with_capacity(count);
        for &core in candidate_cores {
            // `candidate_cores` may exceed `global`'s current width — grow
            // before testing so `contains` does not trip the out-of-range
            // branch.
            if core >= global.len() {
                global.grow(core + 1);
            }
            if !global.contains(core) && !picks.contains(&core) {
                picks.push(core);
                if picks.len() == count {
                    break;
                }
            }
        }
        if picks.len() < count {
            return Err(ReservedCoresError::NotEnoughUnreserved {
                requested: count,
                available: picks.len(),
            });
        }
        for core in picks {
            global.insert(core);
            // Same capacity-grow logic for the per-VM bitmap: the caller
            // allocates `RESERVED_CORES_CAPACITY` bits but a pathological
            // `candidate_cores` value past that bound must still be
            // representable.
            if core >= assigned.len() {
                assigned.grow(core + 1);
            }
            assigned.insert(core);
        }
        Ok(assigned)
    }

    /// Atomically replace one VM's reservation bitmap with a new allocation.
    ///
    /// Used by live per-VM core-set updates: the VM's old reservations should
    /// not block the new candidate scan, but if the new set cannot satisfy the
    /// requested floor the global reservation bitmap must remain unchanged.
    pub fn replace_reserved_cores(
        &self,
        old_reserved: &FixedBitSet,
        count: usize,
        candidate_cores: &[usize],
    ) -> Result<FixedBitSet, ReservedCoresError> {
        let mut global = self.ias_reserved_cores.borrow_mut();
        let original = global.clone();
        for core in old_reserved.ones() {
            if core < global.len() {
                global.remove(core);
            }
        }

        let mut assigned = FixedBitSet::with_capacity(ReservedCoresError::CAPACITY);
        if count == 0 {
            return Ok(assigned);
        }

        let mut picks = Vec::with_capacity(count);
        for &core in candidate_cores {
            if core >= global.len() {
                global.grow(core + 1);
            }
            if !global.contains(core) && !picks.contains(&core) {
                picks.push(core);
                if picks.len() == count {
                    break;
                }
            }
        }
        if picks.len() < count {
            *global = original;
            return Err(ReservedCoresError::NotEnoughUnreserved {
                requested: count,
                available: picks.len(),
            });
        }
        for core in picks {
            global.insert(core);
            if core >= assigned.len() {
                assigned.grow(core + 1);
            }
            assigned.insert(core);
        }
        Ok(assigned)
    }

    /// Release a VM's reserved bits back to the orchestrator-global bitmap,
    /// clearing each set bit of `vm_reserved` from
    /// [`Self::ias_reserved_cores`].
    ///
    /// Called on VM detach. Idempotent: clearing a bit that was never set is
    /// a no-op.
    pub fn release_reserved_cores(&self, vm_reserved: &FixedBitSet) {
        let mut global = self.ias_reserved_cores.borrow_mut();
        for core in vm_reserved.ones() {
            if core < global.len() {
                global.remove(core);
            }
        }
    }

    /// Number of cores currently marked in the orchestrator-global
    /// `ias_reserved_cores`. Test-facing observability.
    pub fn ias_reserved_cores_len(&self) -> usize {
        self.ias_reserved_cores.borrow().count_ones(..)
    }

    /// Is the given core currently reserved by some attached VM? Test-facing
    /// observability.
    pub fn ias_reserved_contains(&self, core: usize) -> bool {
        let bitmap = self.ias_reserved_cores.borrow();
        core < bitmap.len() && bitmap.contains(core)
    }

    /// Run one iteration of the reallocation policy.
    ///
    /// Given metrics from multiple VMs, produces a list of reallocation
    /// decisions. Two decision kinds may appear in the returned vector:
    ///
    /// * **Pool activation** — a needer receives a core from the free-core
    ///   pool (`from_pool = true`, no donor). The pool is drained first,
    ///   before the donor-hunt loop runs; an idle core is free-for-the-taking.
    /// * **Harvest** — a needer takes an active donor's core
    ///   (`from_pool = false`). Classic preemption path; subject to
    ///   priority, hysteresis, and pair-cooldown gates.
    ///
    /// Also records each emitted (donor_vm, recipient_vm) harvest pair in
    /// the `pair_cooldowns` map and prunes expired entries. Pool activations
    /// do NOT record into `pair_cooldowns` — there is no donor, so there is
    /// no pair to suppress.
    pub fn plan_reallocations(&self, vm_metrics: &[VmMetrics]) -> Vec<ReallocationDecision> {
        // Thin wrapper that defers to `plan_reallocations_with_reserved` with
        // an empty reservation map. Kept for tests and callers that do not
        // thread per-VM `reserved_cores` bitmaps through; the scoring
        // function degrades to `is_lc + burst_score` under an empty bitmap
        // (see `score_vm_for_core`), so the distribute-idle pass still
        // orders candidates correctly without reservation affinity.
        self.plan_reallocations_with_reserved(vm_metrics, &HashMap::new())
    }

    /// Identical to [`Self::plan_reallocations`] but threads per-VM
    /// `reserved_cores` bitmaps through to the idle-distribution scoring
    /// function. `reserved_by_vm` maps `vm_id →
    /// &reserved_cores`; VMs absent from the map are scored as if they have
    /// an empty reservation. Called by the dataplane tick with the live
    /// [`fluxion::ManagedVm::reserved_cores`] references; called with
    /// `&HashMap::new()` by `plan_reallocations` for backward-compatible
    /// callers.
    pub fn plan_reallocations_with_reserved(
        &self,
        vm_metrics: &[VmMetrics],
        reserved_by_vm: &HashMap<usize, &FixedBitSet>,
    ) -> Vec<ReallocationDecision> {
        self.plan_reallocations_with_constraints(vm_metrics, reserved_by_vm, &HashMap::new())
    }

    /// Identical to [`Self::plan_reallocations_with_reserved`] but also
    /// applies per-VM allowed-core placement constraints. A VM absent from
    /// `allowed_by_vm` is unconstrained and may receive any free/donor core.
    pub fn plan_reallocations_with_constraints(
        &self,
        vm_metrics: &[VmMetrics],
        reserved_by_vm: &HashMap<usize, &FixedBitSet>,
        allowed_by_vm: &HashMap<usize, &FixedBitSet>,
    ) -> Vec<ReallocationDecision> {
        let mut decisions = self.plan_cores_per_vm(vm_metrics, reserved_by_vm, allowed_by_vm);
        self.plan_turns(vm_metrics, allowed_by_vm, &mut decisions);
        decisions
    }

    /// Let the vCPUs of each VM take turns on the cores that the VM has.
    ///
    /// How many cores that is has been planned before. It can be fewer than the VM has
    /// vCPUs with work, and a running guest thread need not ever give way. A vCPU whose
    /// turn is due then gets the core of the sibling that has had its core the longest.
    /// So every vCPU with work runs after a bounded time, no matter what the threads of
    /// the others do. For pinned threads and stopped vCPUs, this is the only way.
    fn plan_turns(
        &self,
        vm_metrics: &[VmMetrics],
        allowed_by_vm: &HashMap<usize, &FixedBitSet>,
        decisions: &mut Vec<ReallocationDecision>,
    ) {
        for vm in vm_metrics {
            let Some(turn) = self
                .unused_core_turn(vm, allowed_by_vm)
                .or_else(|| self.due_turn(vm, allowed_by_vm))
            else {
                continue;
            };
            // One change at a time. The next pass sees what this one has led to.
            let is_changing = vm
                .vcpus
                .iter()
                .any(|v| matches!(v.state, VcpuState::Activating(_) | VcpuState::Parking(_)))
                || decisions
                    .iter()
                    .any(|d| d.recipient_vm == vm.vm_id || d.donor_vm == vm.vm_id);
            if !is_changing {
                decisions.push(turn);
                self.add_policy_counters(PolicyCounters {
                    vcpu_turns: 1,
                    ..PolicyCounters::default()
                });
            }
        }
    }

    /// Give the core of a vCPU that sleeps on the host to one that can use it, also for
    /// threads that wait behind the sleeping one.
    fn unused_core_turn(
        &self,
        vm: &VmMetrics,
        allowed_by_vm: &HashMap<usize, &FixedBitSet>,
    ) -> Option<ReallocationDecision> {
        let (donor, core_id) = vm
            .vcpus_with_core(allowed_by_vm)
            .find(|(v, _)| v.sleeps_on_host)?;
        let recipient = vm.vcpu(vm.pick_dormant_vcpu()?)?;
        (recipient.runqueue_depth > 0 || donor.movable_depth() > 0).then(|| {
            ReallocationDecision::turn(vm.vm_id, donor.vcpu_id, recipient.vcpu_id, core_id)
        })
    }

    /// If the turn of a vCPU is due, give it the core that a sibling has had the longest.
    fn due_turn(
        &self,
        vm: &VmMetrics,
        allowed_by_vm: &HashMap<usize, &FixedBitSet>,
    ) -> Option<ReallocationDecision> {
        let recipient = vm
            .vcpu(vm.pick_dormant_vcpu()?)
            .filter(|v| v.turn_is_due())?;
        // A stopped vCPU can hold a lock that the running ones wait for. Or it is back
        // from a wait on the host, during which the others had the core.
        let min_turn = if recipient.state == VcpuState::Stopped {
            self.config.min_hold_time
        } else {
            VCPU_TURN.max(self.config.min_hold_time)
        };
        let (donor, core_id) = vm
            .vcpus_with_core(allowed_by_vm)
            .min_by_key(|&(_, core_id)| self.core_assigned_at(core_id))?;
        self.core_assigned_at(core_id)
            .is_none_or(|at| at.elapsed() >= min_turn)
            .then(|| {
                ReallocationDecision::turn(vm.vm_id, donor.vcpu_id, recipient.vcpu_id, core_id)
            })
    }

    /// Plan how many cores each VM gets: free ones, and those of VMs with a surplus.
    fn plan_cores_per_vm(
        &self,
        vm_metrics: &[VmMetrics],
        reserved_by_vm: &HashMap<usize, &FixedBitSet>,
        allowed_by_vm: &HashMap<usize, &FixedBitSet>,
    ) -> Vec<ReallocationDecision> {
        let mut decisions = Vec::new();
        let now = Instant::now();
        let pair_cooldown = Duration::from_millis(self.config.cooldown_ms);
        let mut policy_delta = PolicyCounters {
            plan_calls: 1,
            ..PolicyCounters::default()
        };

        // Opportunistic prune: drop expired pair-cooldown entries so the map
        // stays bounded even under sustained harvest traffic.
        self.pair_cooldowns
            .borrow_mut()
            .retain(|_, ts| now.duration_since(*ts) < pair_cooldown);
        self.refresh_lc_congestion_state(vm_metrics);
        let lc_congested_observations = {
            let congested = self.congested_lc_vms.borrow();
            vm_metrics
                .iter()
                .filter(|vm| congested.contains(&vm.vm_id))
                .count() as u64
        };
        if lc_congested_observations > 0 {
            policy_delta.lc_congested_ticks = 1;
            policy_delta.lc_congested_vm_observations = lc_congested_observations;
        }

        // Identify needers and donors
        let signal = self.config.queue_delay_signal;
        let mut needers: Vec<&VmMetrics> = vm_metrics
            .iter()
            .filter(|m| m.needs_cores(self.config.queue_delay_grant_threshold_ns, signal))
            .collect();

        // Most passes find no VM asking for a core. Free cores go only to a
        // VM that wants more or is a congested LC, and donors are sought only
        // for needers, so such a pass has nothing to plan.
        let threshold = self.config.queue_delay_grant_threshold_ns;
        if needers.is_empty()
            && !vm_metrics.iter().any(|vm| {
                wants_more_effective(vm, 0, threshold, signal)
                    || self.is_lc_congested_effective(vm, 0)
            })
        {
            self.add_policy_counters(policy_delta);
            return decisions;
        }

        // The `donors` Vec is ONLY consumed by the donation
        // branch (`harvest_mechanism == HarvestMechanism::Donation`, gated
        // behind `harvest-mechanism-donation`). Under the default preempt-mode build
        // the donor-hunt loop calls `select_donor_for_needer` which filters
        // on `donatable_cores > 0` directly against `vm_metrics`, so we skip
        // the allocation entirely.
        #[cfg(feature = "harvest-mechanism-donation")]
        let mut donors: Vec<&VmMetrics> = vm_metrics
            .iter()
            .filter(|m| self.can_vm_donate(m))
            .collect();

        // Sort: neediest VMs first, least-loaded donors first
        needers.sort_by(|a, b| {
            b.priority
                .grant_rank()
                .cmp(&a.priority.grant_rank())
                .then_with(|| a.turn_order(0).cmp(&b.turn_order(0)))
                .then_with(|| {
                    b.runtime_grant_pressure_ns(signal)
                        .cmp(&a.runtime_grant_pressure_ns(signal))
                })
        });
        #[cfg(feature = "harvest-mechanism-donation")]
        donors.sort_by(|a, b| self.donor_sort_order(a, b));

        // ── Phase 1: LC-first free-core distribution ──
        //
        // Free cores are donor-harm-free, but they are not neutral during LC
        // pressure. Restrict pool distribution to congested LCs while any such
        // LC can still receive a dormant vCPU. Only after LC headroom is
        // exhausted do BE/ADV startup, stranded-wake, and ordinary wants-more
        // candidates compete.
        let mut consumed_dormant: HashMap<usize, HashSet<usize>> = HashMap::new();
        let mut pool_granted_by_vm: HashMap<usize, usize> = HashMap::new();
        if !self.free_core_pool.borrow().is_clear() {
            let n_cores = self.config.active_core_limit;
            let pool_snapshot: Vec<usize> = self.free_core_pool.borrow().ones().collect();
            let empty_reserved = FixedBitSet::new();
            let empty_consumed: HashSet<usize> = HashSet::new();
            let active_limit = self.config.active_core_limit;
            for core in pool_snapshot {
                let lc_candidate_exists = vm_metrics.iter().any(|vm| {
                    let granted = consumed_dormant
                        .get(&vm.vm_id)
                        .map(|s| s.len())
                        .unwrap_or(0);
                    self.is_lc_congested_effective(vm, granted)
                        && can_receive_with_allowed(
                            vm,
                            granted,
                            active_limit,
                            allowed_by_vm.get(&vm.vm_id).copied(),
                        )
                        && has_dormant_vcpu_with_grants(vm, &consumed_dormant)
                });
                if lc_candidate_exists {
                    let suppressed = vm_metrics
                        .iter()
                        .filter(|vm| !vm.priority.is_lc())
                        .filter(|vm| {
                            let granted = consumed_dormant
                                .get(&vm.vm_id)
                                .map(|s| s.len())
                                .unwrap_or(0);
                            wants_more_effective(
                                vm,
                                granted,
                                self.config.queue_delay_grant_threshold_ns,
                                signal,
                            ) && can_receive_with_grants(vm, granted, active_limit)
                                && can_receive_with_allowed(
                                    vm,
                                    granted,
                                    active_limit,
                                    allowed_by_vm.get(&vm.vm_id).copied(),
                                )
                                && has_dormant_vcpu_with_grants(vm, &consumed_dormant)
                        })
                        .count() as u64;
                    policy_delta.non_lc_pool_suppressed_while_lc_congested = policy_delta
                        .non_lc_pool_suppressed_while_lc_congested
                        .saturating_add(suppressed);
                }
                let best_vm = vm_metrics
                    .iter()
                    .filter(|vm| {
                        let granted = consumed_dormant
                            .get(&vm.vm_id)
                            .map(|s| s.len())
                            .unwrap_or(0);
                        if lc_candidate_exists {
                            self.is_lc_congested_effective(vm, granted)
                        } else {
                            wants_more_effective(
                                vm,
                                granted,
                                self.config.queue_delay_grant_threshold_ns,
                                signal,
                            )
                        }
                    })
                    .filter(|vm| core_allowed_for_vm(allowed_by_vm, vm.vm_id, core))
                    .filter(|vm| {
                        let granted = consumed_dormant
                            .get(&vm.vm_id)
                            .map(|s| s.len())
                            .unwrap_or(0);
                        !self.grant_must_wait(vm, granted)
                    })
                    .filter(|vm| {
                        let granted = consumed_dormant
                            .get(&vm.vm_id)
                            .map(|s| s.len())
                            .unwrap_or(0);
                        can_receive_with_allowed(
                            vm,
                            granted,
                            active_limit,
                            allowed_by_vm.get(&vm.vm_id).copied(),
                        )
                    })
                    .filter(|vm| {
                        let consumed = consumed_dormant.get(&vm.vm_id).unwrap_or(&empty_consumed);
                        pick_dormant_vcpu_excluding(vm, consumed).is_some()
                    })
                    .max_by_key(|vm| {
                        let resv = reserved_by_vm
                            .get(&vm.vm_id)
                            .copied()
                            .unwrap_or(&empty_reserved);
                        let granted = consumed_dormant.get(&vm.vm_id).map_or(0, HashSet::len);
                        (
                            score_vm_for_core(vm, resv, core, n_cores),
                            Reverse(vm.turn_order(granted)),
                        )
                    });
                let Some(best_vm) = best_vm else {
                    continue;
                };
                let consumed = consumed_dormant
                    .get(&best_vm.vm_id)
                    .unwrap_or(&empty_consumed);
                let recipient_vcpu = pick_dormant_vcpu_excluding(best_vm, consumed)
                    .expect("filter asserts dormant vCPU present");
                let recipient_vm_id = best_vm.vm_id;
                decisions.push(ReallocationDecision::pool_activation(
                    recipient_vm_id,
                    recipient_vcpu,
                    core,
                ));
                consumed_dormant
                    .entry(recipient_vm_id)
                    .or_default()
                    .insert(recipient_vcpu);
                *pool_granted_by_vm.entry(recipient_vm_id).or_default() += 1;
                if best_vm.priority.is_lc() {
                    policy_delta.lc_pool_grants = policy_delta.lc_pool_grants.saturating_add(1);
                } else {
                    policy_delta.non_lc_pool_grants =
                        policy_delta.non_lc_pool_grants.saturating_add(1);
                    if lc_candidate_exists {
                        policy_delta.pool_to_non_lc_while_lc_congested = policy_delta
                            .pool_to_non_lc_while_lc_congested
                            .saturating_add(1);
                    }
                }
                self.free_core_pool.borrow_mut().remove(core);
            }
        }

        // ── Phase 3: Match donors to (remaining) needers ──
        //
        // The default build runs ONLY the preempt path.
        // The donation branch is feature-gated behind
        // `harvest-mechanism-donation` and is reached only when the operator
        // explicitly sets `harvest_mechanism = HarvestMechanism::Donation`
        // under that feature, for preemption vs donation comparisons.
        #[cfg(feature = "harvest-mechanism-donation")]
        if matches!(self.config.harvest_mechanism, HarvestMechanism::Donation) {
            // Donation path: iterate over `can_donate`-filtered donors sorted
            // by donor_sort_order and match them greedily to needers.
            let mut donor_idx = 0;
            for needer in &needers {
                let granted = consumed_dormant
                    .get(&needer.vm_id)
                    .map(|s| s.len())
                    .unwrap_or(0);
                if pool_granted_by_vm.contains_key(&needer.vm_id)
                    && !self.is_lc_congested_effective(needer, granted)
                {
                    continue;
                }
                if self.grant_must_wait(needer, granted) {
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
                let empty_taken = HashSet::new();
                let (donor_vcpu, core_id) = match pick_donor_vcpu_for_recipient(
                    donor,
                    &empty_taken,
                    allowed_by_vm,
                    needer.vm_id,
                ) {
                    Some(pick) => pick,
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
                let empty_consumed = HashSet::new();
                let consumed = consumed_dormant
                    .get(&needer.vm_id)
                    .unwrap_or(&empty_consumed);
                let recipient_vcpu = match pick_dormant_vcpu_excluding(needer, consumed) {
                    Some(v) => v,
                    None => continue, // No available vCPU to activate
                };

                // Check max cores constraint for recipient
                if !can_receive_with_allowed(
                    needer,
                    granted,
                    self.config.active_core_limit,
                    allowed_by_vm.get(&needer.vm_id).copied(),
                ) {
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
                consumed_dormant
                    .entry(needer.vm_id)
                    .or_default()
                    .insert(recipient_vcpu);
                if needer.priority.is_lc() {
                    policy_delta.lc_harvest_grants =
                        policy_delta.lc_harvest_grants.saturating_add(1);
                }

                donor_idx += 1;
            }

            self.add_policy_counters(policy_delta);
            return decisions;
        }

        // Preempt path (default): donor eligibility is purely structural
        // (`donatable_cores > 0`). Packet/runtime pressure on a BE donor is a
        // demand and ordering signal, not donor protection against LC reclaim;
        // RX/timer backlog marks the owning runtime congested but does not
        // protect non-reserved BE surplus from LC reclaim. LC recipients with
        // grant-threshold pressure may reclaim surplus non-LC cores through
        // pair cooldown; the stronger fast-reclaim pressure still controls
        // same-pass multi-core harvests.
        let mut used_donors: HashSet<usize> = HashSet::new();
        let mut donor_taken: HashMap<usize, HashSet<usize>> = HashMap::new();
        let mut harvest_granted_by_vm: HashMap<usize, usize> = HashMap::new();
        for needer in &needers {
            // It has a core that it does not use, and gets that one instead.
            if self.unused_core_turn(needer, allowed_by_vm).is_some() {
                continue;
            }
            loop {
                let granted = consumed_dormant
                    .get(&needer.vm_id)
                    .map(|s| s.len())
                    .unwrap_or(0);
                let congested_lc = self.is_lc_congested_effective(needer, granted);
                let lc_reclaim_pressure = self.has_current_lc_reclaim_pressure(needer, granted);
                let lc_fast_reclaim = self.has_current_lc_fast_reclaim_pressure(needer, granted);
                if pool_granted_by_vm.contains_key(&needer.vm_id) && !congested_lc {
                    break;
                }
                if self.grant_must_wait(needer, granted) {
                    break;
                }
                if !can_receive_with_allowed(
                    needer,
                    granted,
                    self.config.active_core_limit,
                    allowed_by_vm.get(&needer.vm_id).copied(),
                ) {
                    break;
                }
                let empty_consumed = HashSet::new();
                let consumed = consumed_dormant
                    .get(&needer.vm_id)
                    .unwrap_or(&empty_consumed);
                let Some(recipient_vcpu) = pick_dormant_vcpu_excluding(needer, consumed) else {
                    break;
                };

                let allow_multi_from_donor = lc_fast_reclaim;
                let picked = {
                    let pair_cooldowns = self.pair_cooldowns.borrow();
                    let mut candidates: Vec<(usize, usize, usize, u64, usize, usize)> = Vec::new();
                    for donor in vm_metrics {
                        if donor.vm_id == needer.vm_id {
                            continue;
                        }
                        if !needer.can_receive_preempted_core_from(donor) {
                            continue;
                        }
                        if !allow_multi_from_donor && used_donors.contains(&donor.vm_id) {
                            continue;
                        }
                        let empty_taken = HashSet::new();
                        let taken = donor_taken.get(&donor.vm_id).unwrap_or(&empty_taken);
                        let simulated_active =
                            donor.committed_core_count().saturating_sub(taken.len());
                        let simulated_donatable =
                            simulated_active.saturating_sub(donor.guaranteed_cores);
                        if simulated_donatable == 0 {
                            policy_delta.donor_floor_blocks =
                                policy_delta.donor_floor_blocks.saturating_add(1);
                            continue;
                        }
                        if congested_lc
                            && !donor.priority.is_lc()
                            && donor.guaranteed_cores > 0
                            && self.config.be_fast_reclaim_burst_floor_cores > 0
                            && lc_fast_reclaim_recipient_target_met(
                                needer,
                                granted,
                                self.config.lc_fast_reclaim_burst_target_cores,
                            )
                        {
                            let donor_floor = donor
                                .guaranteed_cores
                                .saturating_add(self.config.be_fast_reclaim_burst_floor_cores);
                            if simulated_active <= donor_floor {
                                policy_delta.donor_burst_floor_blocks =
                                    policy_delta.donor_burst_floor_blocks.saturating_add(1);
                                continue;
                            }
                        }
                        let Some((donor_vcpu, core_id)) = pick_donor_vcpu_for_recipient(
                            donor,
                            taken,
                            allowed_by_vm,
                            needer.vm_id,
                        ) else {
                            continue;
                        };
                        let pair_key = (donor.vm_id, needer.vm_id);
                        if let Some(&cooldown_start) = pair_cooldowns.get(&pair_key) {
                            let has_no_core = needer.active_core_count + granted == 0;
                            let bypass_pair_cooldown = lc_reclaim_pressure
                                && !donor.priority.is_lc()
                                || has_no_core && self.vm_had_its_turn(core_id, now);
                            if !bypass_pair_cooldown
                                && now.duration_since(cooldown_start) < pair_cooldown
                            {
                                if needer.priority.is_lc() && lc_fast_reclaim {
                                    policy_delta.lc_pair_cooldown_blocks =
                                        policy_delta.lc_pair_cooldown_blocks.saturating_add(1);
                                } else {
                                    policy_delta.pair_cooldown_blocks =
                                        policy_delta.pair_cooldown_blocks.saturating_add(1);
                                }
                                continue;
                            }
                        }
                        if !self.core_meets_min_hold_time(core_id, now) {
                            policy_delta.min_hold_blocks =
                                policy_delta.min_hold_blocks.saturating_add(1);
                            continue;
                        }
                        candidates.push((
                            donor.vm_id,
                            donor_vcpu,
                            core_id,
                            donor.runtime_donor_pressure_ns(signal),
                            simulated_active,
                            simulated_donatable,
                        ));
                    }
                    // First a VM that keeps another core. One without any would take one back.
                    candidates.sort_by_key(|&(.., pressure, active, donatable)| {
                        (active == 1, pressure, Reverse(donatable))
                    });
                    candidates.into_iter().next()
                };
                let Some((donor_vm, donor_vcpu, core_id, ..)) = picked else {
                    policy_delta.no_donor_surplus_blocks =
                        policy_delta.no_donor_surplus_blocks.saturating_add(1);
                    break;
                };

                decisions.push(ReallocationDecision::harvest(
                    donor_vm,
                    donor_vcpu,
                    needer.vm_id,
                    recipient_vcpu,
                    core_id,
                ));
                self.pair_cooldowns
                    .borrow_mut()
                    .insert((donor_vm, needer.vm_id), now);
                donor_taken.entry(donor_vm).or_default().insert(donor_vcpu);
                consumed_dormant
                    .entry(needer.vm_id)
                    .or_default()
                    .insert(recipient_vcpu);
                let prior_harvests = harvest_granted_by_vm.entry(needer.vm_id).or_default();
                if *prior_harvests > 0 {
                    policy_delta.multi_harvest_grants =
                        policy_delta.multi_harvest_grants.saturating_add(1);
                }
                *prior_harvests += 1;
                if needer.priority.is_lc() {
                    policy_delta.lc_harvest_grants =
                        policy_delta.lc_harvest_grants.saturating_add(1);
                }
                if !lc_fast_reclaim {
                    used_donors.insert(donor_vm);
                    break;
                }
            }
        }

        self.add_policy_counters(policy_delta);
        decisions
    }

    /// Record which vCPU got a core and when. Every core has one record at most.
    pub fn record_allocation(&mut self, vm_id: usize, vcpu_id: usize, core_id: usize) {
        let now = Instant::now();
        let vm_since = self
            .core_allocation(core_id)
            .filter(|a| a.vm_id == vm_id)
            .map_or(now, |a| a.vm_since);

        // Remove the previous record of this core and of this vCPU. A late kFlux grant
        // can put a vCPU on another core; retaining the old record leaves the
        // hold-time map inconsistent with the real owner.
        self.core_allocations
            .retain(|a| a.core_id != core_id && !(a.vm_id == vm_id && a.vcpu_id == vcpu_id));

        self.core_allocations.push(CoreAllocation {
            vm_id,
            vcpu_id,
            core_id,
            assigned_at: now,
            vm_since,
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
    use hyperflux_common::SLEEP_DEADLINE_NONE;

    use super::*;

    fn make_active_vcpu(id: usize, core: usize, queue_delay: u64, depth: u32) -> VcpuMetrics {
        VcpuMetrics {
            vcpu_id: id,
            state: VcpuState::Active(core),
            core_id: Some(core),
            sleeps_on_host: false,
            runqueue_depth: depth,
            pinned_depth: 0,
            queue_delay_ns: queue_delay,
            inactive_queue_delay_ns: queue_delay,
            yield_count: 0,
            // Seed the oldest-ready delay identically, so `queue_delay` drives
            // the default signal (`OldestReadyMax`) as well.
            queue_delay_ns_oldest: queue_delay,
        }
    }

    fn make_dormant_vcpu(id: usize) -> VcpuMetrics {
        VcpuMetrics {
            vcpu_id: id,
            state: VcpuState::Dormant,
            core_id: None,
            runqueue_depth: 0,
            pinned_depth: 0,
            queue_delay_ns: 0,
            inactive_queue_delay_ns: 0,
            yield_count: 0,
            queue_delay_ns_oldest: 0,
            sleeps_on_host: false,
        }
    }

    fn make_yielded_vcpu(id: usize, inactive_delay: u64, depth: u32) -> VcpuMetrics {
        VcpuMetrics {
            vcpu_id: id,
            state: VcpuState::Yielded,
            core_id: None,
            runqueue_depth: depth,
            pinned_depth: 0,
            queue_delay_ns: 0,
            inactive_queue_delay_ns: inactive_delay,
            yield_count: 1,
            queue_delay_ns_oldest: inactive_delay,
            sleeps_on_host: false,
        }
    }

    #[test]
    fn a_stopped_vcpu_asks_for_a_core_and_is_woken_first() {
        let mut stopped = make_dormant_vcpu(1);
        stopped.state = VcpuState::Stopped;
        stopped.count_unqueued_thread(0);
        // The guest publishes no queued work: the thread is frozen, not queued.
        let metrics = VmMetrics::from_vcpus(1, vec![make_dormant_vcpu(0), stopped]);

        assert!(metrics.has_stranded_work());
        assert!(wants_more(
            &metrics,
            10_000,
            QueueDelaySignal::OldestReadyMax
        ));
        assert_eq!(metrics.pick_dormant_vcpu(), Some(1));
        assert_eq!(
            pick_dormant_vcpu_excluding(&metrics, &HashSet::new()),
            Some(1)
        );
    }

    #[test]
    fn a_vcpu_with_queued_threads_is_woken_before_an_empty_one() {
        let metrics = VmMetrics::from_vcpus(
            1,
            vec![
                make_yielded_vcpu(0, 0, 0),
                make_dormant_vcpu(1),
                make_yielded_vcpu(2, 25_000, 1),
                make_yielded_vcpu(3, 50_000, 2),
            ],
        );

        assert_eq!(metrics.pick_dormant_vcpu(), Some(2));
        let pick = |excluded: &[usize]| {
            pick_dormant_vcpu_excluding(&metrics, &excluded.iter().copied().collect())
        };
        assert_eq!(pick(&[]), Some(2));
        assert_eq!(pick(&[2]), Some(3));
        assert_eq!(pick(&[2, 3]), Some(0));
    }

    /// No other vCPU can run a pinned thread, so the VM needs a core for the vCPU
    /// on which it sleeps, but only once the time is up.
    #[test]
    fn a_vcpu_is_woken_for_the_sleeper_whose_time_is_up() {
        const TSC_KHZ: u64 = 1_000_000;
        #[repr(C, align(4096))]
        #[derive(Clone)]
        struct Page([u8; 4096]);
        let mut memory = vec![Page([0; 4096]); 256];
        let control = ControlPlane::new(2, memory.as_mut_ptr().cast());
        for vcpu_id in 0..2 {
            control.activate_on_core(vcpu_id, vcpu_id);
            control
                .handle_guest_status(vcpu_id, ControlStatus::Running)
                .unwrap();
        }
        let orchestrator = Orchestrator::new(OrchestratorConfig::default());
        // The offset makes the guest's clock differ from the host's.
        let tsc_offset = 5_000;
        let metrics = || {
            orchestrator.read_vm_metrics(
                1,
                VmPriorityClass::BestEffort,
                VmSchedulingConfig::default(),
                &control,
                &[tsc_offset; 2],
                TSC_KHZ,
                false,
            )
        };
        let guest_now = || crate::host_tsc::host_tsc_now() - tsc_offset as u64;

        control.publish_sleep_deadline(1, guest_now());
        assert!(
            !metrics().has_stranded_work(),
            "a running vCPU looks itself"
        );

        for vcpu_id in 0..2 {
            control
                .handle_guest_status(vcpu_id, ControlStatus::Yield)
                .unwrap();
        }
        assert!(metrics().has_stranded_work());
        assert_eq!(metrics().pick_dormant_vcpu(), Some(1));

        control.publish_sleep_deadline(1, u64::MAX / 4);
        assert!(!metrics().has_stranded_work(), "the time is not up yet");
        control.publish_sleep_deadline(1, SLEEP_DEADLINE_NONE);
        assert!(!metrics().has_stranded_work(), "nothing sleeps there");
    }

    /// Another vCPU can take over movable threads from one that lost its core during a
    /// wait on the host. A core for the pinned ones would find nothing to run.
    #[test]
    fn a_detached_vcpu_asks_for_a_core_for_its_movable_threads_only() {
        #[repr(C, align(4096))]
        #[derive(Clone)]
        struct Page([u8; 4096]);
        let mut memory = vec![Page([0; 4096]); 256];
        let base: *mut u8 = memory.as_mut_ptr().cast();
        let control = ControlPlane::new(2, base);
        control.publish_wake_on_core(0, 3).unwrap();
        let publish_queues = |depth, pinned_depth| {
            let block = base
                .wrapping_add(hyperflux_common::CONTROL_PLANE_BASE as usize)
                .cast::<hyperflux_common::VcpuControlBlock>();
            // SAFETY: the block of vCPU 0 is inside `memory`, and nothing else uses it now.
            unsafe {
                (*block).runqueue_depth = depth;
                (*block).pinned_depth = pinned_depth;
                (*block).queue_delay_ns = 50_000;
            }
        };
        let orchestrator = Orchestrator::new(OrchestratorConfig::default());
        let metrics = || {
            orchestrator.read_vm_metrics(
                1,
                VmPriorityClass::BestEffort,
                VmSchedulingConfig::default(),
                &control,
                &[0; 2],
                1_000_000,
                false,
            )
        };

        let has_core = control.host_wait(0, || {
            assert!(!metrics().vcpus[0].sleeps_on_host);
            std::thread::sleep(Duration::from_micros(50));
            assert!(metrics().vcpus[0].sleeps_on_host);
            assert!(control.detach_during_host_wait(0, 3));
            publish_queues(2, 2);
            assert!(!metrics().has_stranded_work());
            assert_eq!(metrics().inactive_runnable_pressure_ns(), 0);
            publish_queues(3, 2);
            assert!(metrics().has_stranded_work());
            assert_eq!(metrics().pick_dormant_vcpu(), Some(1), "0 is in its wait");
        });
        assert!(!has_core);

        // From now on this vCPU can get a core itself, so all of its threads count, also
        // the one that waited. How long the wait took does not matter.
        publish_queues(0, 0);
        assert!(control.stop_vcpu(0));
        assert!(metrics().has_stranded_work());
        assert_eq!(metrics().pick_dormant_vcpu(), Some(0));
        std::thread::sleep(Duration::from_micros(50));
        assert!(metrics().inactive_runnable_pressure_ns() >= 50_000);
    }

    #[test]
    fn metrics_tell_which_vcpu_got_a_core_last_and_when() {
        #[repr(C, align(4096))]
        #[derive(Clone)]
        struct Page([u8; 4096]);
        let mut memory = vec![Page([0; 4096]); 256];
        let control = ControlPlane::new(2, memory.as_mut_ptr().cast());
        let orchestrator = Orchestrator::with_defaults();
        let last_woken = || {
            let metrics = orchestrator.read_vm_metrics(
                1,
                VmPriorityClass::BestEffort,
                VmSchedulingConfig::default(),
                &control,
                &[0; 2],
                1_000_000,
                false,
            );
            (metrics.last_woken, metrics.last_woken_at)
        };
        assert_eq!(last_woken(), (1, 0), "vCPU 0 is next");
        let before = crate::host_tsc::host_tsc_now();
        control.activate_on_core(0, 5);
        let (vcpu_id, at) = last_woken();
        assert_eq!(vcpu_id, 0);
        assert!(at >= before);
        control.activate_on_core(1, 6);
        assert_eq!(last_woken().0, 1);
        assert!(last_woken().1 > at);
    }

    /// A vCPU without a core whose guest wrote a delay of `published_ns` when it
    /// queued the thread, `waited_ns` ago.
    fn vcpu_with_waiting_thread(id: usize, published_ns: u64, waited_ns: u64) -> VcpuMetrics {
        VcpuMetrics {
            queue_delay_ns: published_ns,
            queue_delay_ns_oldest: waited_ns,
            ..make_yielded_vcpu(id, published_ns, 1)
        }
    }

    #[test]
    fn a_waiting_thread_gets_a_core_although_its_vm_has_a_busy_one() {
        let needs_cores = |waited_ns| {
            let vcpus = vec![
                make_active_vcpu(0, 10, 0, 0),
                vcpu_with_waiting_thread(1, 200, waited_ns),
            ];
            VmMetrics::from_vcpus(1, vcpus).needs_cores(10_000, QueueDelaySignal::OldestReadyMax)
        };
        assert!(!needs_cores(5_000), "below the threshold");
        assert!(needs_cores(20_000));
    }

    #[test]
    fn a_waiting_thread_of_an_lc_vm_without_cores_skips_the_pair_cooldown() {
        let mut orch = Orchestrator::new(OrchestratorConfig {
            min_hold_time: Duration::ZERO,
            ..Default::default()
        });
        orch.record_allocation(1, 0, 10);
        let donor = VmMetrics::from_vcpus(1, vec![make_active_vcpu(0, 10, 0, 0)]);
        let grants = |waited_ns| {
            let lc = VmMetrics::from_vcpus_with_priority(
                0,
                VmPriorityClass::LatencyCritical,
                vec![vcpu_with_waiting_thread(0, 200, waited_ns)],
            );
            orch.plan_reallocations(&[donor.clone(), lc]).len()
        };
        assert_eq!(grants(5_000), 1, "the first one starts the cooldown");
        assert_eq!(grants(5_000), 0, "a short wait does not end it");
        assert_eq!(grants(20_000), 1);
    }

    fn fixed_bitset(cores: &[usize]) -> FixedBitSet {
        let mut bits = FixedBitSet::with_capacity(
            cores
                .iter()
                .copied()
                .max()
                .map(|core| core + 1)
                .unwrap_or(0),
        );
        for &core in cores {
            bits.grow_and_insert(core);
        }
        bits
    }

    #[test]
    fn test_default_config() {
        let config = OrchestratorConfig::default();
        assert_eq!(config.poll_interval_us, 10);
        assert_eq!(config.queue_delay_grant_threshold_ns, 10_000);
        assert_eq!(config.queue_delay_reclaim_threshold_ns, 1_000);
        assert_eq!(config.min_cores_per_vm, 0); // Protocol-based safety
        assert_eq!(config.active_core_limit, 16);
        assert_eq!(config.lc_fast_reclaim_retry_cooldown_ms, 50);
        assert_eq!(config.lc_fast_reclaim_burst_target_cores, 2);
        assert_eq!(config.be_fast_reclaim_burst_floor_cores, 1);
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

    // `can_donate` is gated behind `harvest-mechanism-donation`.
    // The two tests that exercise it directly are feature-gated alongside.
    #[cfg(feature = "harvest-mechanism-donation")]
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
    fn vcpus_with_queued_threads_take_turns() {
        let mut metrics = VmMetrics::from_vcpus(
            1,
            vec![
                make_yielded_vcpu(0, 50_000, 3),
                make_yielded_vcpu(1, 0, 0),
                make_yielded_vcpu(2, 10_000, 1),
                make_yielded_vcpu(3, 20_000, 1),
            ],
        );
        let mut turns = Vec::new();
        for _ in 0..5 {
            metrics.last_woken = metrics.pick_dormant_vcpu().unwrap();
            turns.push(metrics.last_woken);
        }
        assert_eq!(turns, [0, 2, 3, 0, 2]);

        // Several cores at once go to different vCPUs, the one with no work last.
        let mut excluded = HashSet::new();
        let mut granted = Vec::new();
        while let Some(vcpu_id) = pick_dormant_vcpu_excluding(&metrics, &excluded) {
            excluded.insert(vcpu_id);
            granted.push(vcpu_id);
        }
        assert_eq!(granted, [3, 0, 2, 1]);
    }

    /// vCPUs whose work is due go before the others, also before stopped ones that keep
    /// coming.
    #[test]
    fn a_vcpu_that_waited_for_a_whole_turn_is_not_passed_over() {
        const DUE: u64 = VCPU_TURN.as_nanos() as u64;
        let mut metrics = VmMetrics::from_vcpus(
            1,
            vec![
                stopped_vcpu(0),
                make_yielded_vcpu(1, DUE - 1, 1),
                make_yielded_vcpu(2, DUE, 1),
                stopped_vcpu(3),
            ],
        );
        let mut turns = Vec::new();
        for _ in 0..4 {
            metrics.last_woken = metrics.pick_dormant_vcpu().unwrap();
            turns.push(metrics.last_woken);
        }
        assert_eq!(turns, [0, 2, 3, 0], "1 is not due yet");
    }

    fn stopped_vcpu(id: usize) -> VcpuMetrics {
        let mut vcpu = make_dormant_vcpu(id);
        vcpu.state = VcpuState::Stopped;
        vcpu.count_unqueued_thread(0);
        vcpu
    }

    /// Record that `vcpu_id` of VM 1 got the core `held` ago.
    fn hold(orch: &mut Orchestrator, vcpu_id: usize, core_id: usize, held: Duration) {
        orch.record_allocation(1, vcpu_id, core_id);
        orch.core_allocations.last_mut().unwrap().assigned_at -= held;
    }

    fn plan_one_vm(orch: &Orchestrator, vcpus: &[VcpuMetrics]) -> Option<(usize, usize, usize)> {
        let vm = VmMetrics::from_vcpus(1, vcpus.to_vec());
        let decisions = orch.plan_reallocations_with_reserved(&[vm], &HashMap::new());
        assert!(decisions.len() <= 1, "{decisions:?}");
        let turn = decisions.first().filter(|decision| decision.is_turn())?;
        Some((turn.donor_vcpu, turn.recipient_vcpu, turn.core_id))
    }

    #[test]
    fn waiting_work_gets_the_core_that_a_sibling_has_had_the_longest() {
        const DUE: u64 = VCPU_TURN.as_nanos() as u64;
        let mut orch = Orchestrator::with_defaults();
        let running = [make_active_vcpu(0, 4, 0, 0), make_active_vcpu(1, 5, 0, 0)];
        let with = |waiting: VcpuMetrics| [running[0], running[1], waiting];

        hold(&mut orch, 0, 4, 2 * VCPU_TURN);
        hold(&mut orch, 1, 5, 3 * VCPU_TURN);
        let waiting = with(make_yielded_vcpu(2, DUE, 1));
        assert_eq!(plan_one_vm(&orch, &waiting), Some((1, 2, 5)));
        assert_eq!(orch.policy_counters().vcpu_turns, 1);

        let not_due = with(make_yielded_vcpu(2, DUE - 1, 1));
        assert_eq!(
            plan_one_vm(&orch, &not_due),
            None,
            "a sibling can take it over"
        );
        let idle = with(make_yielded_vcpu(2, 0, 0));
        assert_eq!(plan_one_vm(&orch, &idle), None);

        // Nobody has had a whole turn yet.
        hold(&mut orch, 0, 4, VCPU_TURN / 2);
        hold(&mut orch, 1, 5, VCPU_TURN / 4);
        assert_eq!(plan_one_vm(&orch, &waiting), None);
        // The thread on a stopped vCPU can hold a lock, so this one waits less.
        assert_eq!(plan_one_vm(&orch, &with(stopped_vcpu(2))), Some((0, 2, 4)));
        hold(&mut orch, 0, 4, Duration::ZERO);
        hold(&mut orch, 1, 5, Duration::ZERO);
        assert_eq!(plan_one_vm(&orch, &with(stopped_vcpu(2))), None);
    }

    #[test]
    fn a_vm_changes_one_vcpu_at_a_time_and_takes_a_free_core_first() {
        const DUE: u64 = VCPU_TURN.as_nanos() as u64;
        let orch = Orchestrator::with_defaults();
        let waiting = make_yielded_vcpu(2, DUE, 1);
        for state in [VcpuState::Parking(5), VcpuState::Activating(5)] {
            let mut changing = make_active_vcpu(1, 5, 0, 0);
            changing.state = state;
            let vcpus = [make_active_vcpu(0, 4, 0, 0), changing, waiting];
            assert_eq!(plan_one_vm(&orch, &vcpus), None, "{state:?}");
        }

        orch.return_core_to_pool(9);
        let vm = VmMetrics::from_vcpus(1, vec![make_active_vcpu(0, 4, 0, 0), waiting]);
        let decisions = orch.plan_reallocations_with_reserved(&[vm], &HashMap::new());
        assert_eq!(decisions.len(), 1);
        assert!(decisions[0].from_pool);
        assert_eq!(decisions[0].core_id, 9);
    }

    #[test]
    fn a_core_that_sleeps_on_the_host_goes_to_a_vcpu_that_can_use_it() {
        let mut orch = Orchestrator::with_defaults();
        hold(&mut orch, 0, 4, Duration::ZERO);
        hold(&mut orch, 1, 5, Duration::ZERO);
        let busy = make_active_vcpu(0, 4, 0, 0);
        let mut asleep = make_active_vcpu(1, 5, 0, 0);
        asleep.sleeps_on_host = true;

        // Neither the time that work has waited nor that the core was held matters.
        let waiting = make_yielded_vcpu(2, 0, 1);
        let vcpus = [busy, asleep, waiting];
        assert_eq!(plan_one_vm(&orch, &vcpus), Some((1, 2, 5)));
        let idle = make_yielded_vcpu(2, 0, 0);
        assert_eq!(plan_one_vm(&orch, &[busy, asleep, idle]), None);

        // An idle vCPU can take over what is queued behind the sleeping thread.
        asleep.runqueue_depth = 2;
        asleep.pinned_depth = 1;
        assert_eq!(plan_one_vm(&orch, &[busy, asleep, idle]), Some((1, 2, 5)));
        asleep.pinned_depth = 2;
        assert_eq!(plan_one_vm(&orch, &[busy, asleep, idle]), None);
    }

    #[test]
    fn a_vm_uses_its_own_cores_before_it_takes_one_from_another_vm() {
        let mut asleep = make_active_vcpu(0, 4, 0, 0);
        let plan = |asleep: VcpuMetrics| {
            let orch = Orchestrator::with_defaults();
            let needer = VmMetrics::from_vcpus_with_priority(
                1,
                VmPriorityClass::LatencyCritical,
                vec![asleep, make_yielded_vcpu(1, 50_000, 1)],
            );
            let mut sleeping_donor = make_active_vcpu(1, 6, 50_000, 3);
            sleeping_donor.sleeps_on_host = true;
            let donor =
                VmMetrics::from_vcpus(2, vec![make_active_vcpu(0, 5, 0, 0), sleeping_donor]);
            let decisions =
                orch.plan_reallocations_with_reserved(&[needer, donor], &HashMap::new());
            assert_eq!(decisions.len(), 1, "{decisions:?}");
            (decisions[0].donor_vm, decisions[0].core_id)
        };
        assert_eq!(plan(asleep), (2, 6), "the core that is not in use");
        asleep.sleeps_on_host = true;
        assert_eq!(plan(asleep), (1, 4));
    }

    /// More vCPUs than cores, and no guest thread ever gives way.
    #[test]
    fn busy_vcpus_share_the_cores_of_their_vm_equally() {
        const ROUNDS: usize = 70;
        for (num_vcpus, num_cores) in [(2, 1), (5, 1), (4, 2), (5, 3), (7, 4)] {
            let mut orch = Orchestrator::with_defaults();
            let mut vcpus: Vec<_> = (0..num_vcpus)
                .map(|id| match id < num_cores {
                    true => make_active_vcpu(id, id, 0, 0),
                    false => make_yielded_vcpu(id, 0, 1),
                })
                .collect();
            let mut last_woken = num_cores - 1;
            let mut rounds_with_core = vec![0_usize; num_vcpus];
            let mut waited = vec![0; num_vcpus];
            for _ in 0..num_vcpus * ROUNDS {
                // Time for one turn passes. Every core can change its vCPU once.
                for allocation in &mut orch.core_allocations {
                    allocation.assigned_at -= VCPU_TURN;
                }
                for vcpu in vcpus.iter_mut().filter(|vcpu| vcpu.core_id.is_none()) {
                    vcpu.inactive_queue_delay_ns += VCPU_TURN.as_nanos() as u64;
                }
                for _ in 0..num_cores {
                    let mut vm = VmMetrics::from_vcpus(1, vcpus.clone());
                    vm.last_woken = last_woken;
                    let decisions = orch.plan_reallocations_with_reserved(&[vm], &HashMap::new());
                    for turn in decisions {
                        assert!(turn.is_turn());
                        vcpus[turn.donor_vcpu] = make_yielded_vcpu(turn.donor_vcpu, 0, 1);
                        vcpus[turn.recipient_vcpu] =
                            make_active_vcpu(turn.recipient_vcpu, turn.core_id, 0, 0);
                        orch.record_allocation(1, turn.recipient_vcpu, turn.core_id);
                        last_woken = turn.recipient_vcpu;
                    }
                }
                for vcpu in &vcpus {
                    let id = vcpu.vcpu_id;
                    if vcpu.core_id.is_some() {
                        rounds_with_core[id] += 1;
                        waited[id] = 0;
                    } else {
                        waited[id] += 1;
                        assert!(waited[id] < num_vcpus, "vCPU {id} of {num_vcpus} starves");
                    }
                }
            }
            let share = ROUNDS * num_cores;
            assert!(
                rounds_with_core
                    .iter()
                    .all(|&rounds| rounds.abs_diff(share) <= num_vcpus),
                "{num_vcpus} vCPUs on {num_cores} cores: {rounds_with_core:?}"
            );
        }
    }

    /// What a VM does with a core in [`share_cores`]. All of them always have work.
    #[derive(Clone, Copy, Debug, PartialEq)]
    enum Load {
        /// Threads that run until somebody takes the core.
        Computes,
        /// As `Computes`, and its own vCPUs change places all the time.
        ComputesInTurns,
        /// Packets, each of which takes only a moment. The next one comes right after.
        Packets,
        /// So many packets that the VM never gives its core back.
        ManyPackets,
    }

    /// Let best-effort VMs run on `num_cores` cores for `rounds` times a quarter of a turn.
    /// Returns for each VM how many rounds it had a core and the longest wait for one, and
    /// how often a VM took a core from another.
    fn share_cores(
        loads: &[Load],
        num_cores: usize,
        rounds: usize,
    ) -> (Vec<(usize, usize)>, usize) {
        const STEP: Duration = Duration::from_micros(250);
        let mut orch = Orchestrator::with_defaults();
        for core_id in 0..num_cores {
            orch.return_core_to_pool(core_id);
        }
        let mut cores: Vec<Option<usize>> = vec![None; loads.len()];
        let mut last_woken_at = vec![0; loads.len()];
        let mut waits = vec![0; loads.len()];
        let mut results = vec![(0, 0); loads.len()];
        let mut time = 0;
        let mut taken = 0;
        let mut round_start = Instant::now();
        for _ in 0..rounds {
            for (vm_id, load) in loads.iter().enumerate() {
                match (load, cores[vm_id]) {
                    (Load::Packets, Some(core_id)) => {
                        cores[vm_id] = None;
                        orch.return_core_to_pool(core_id);
                    }
                    (Load::ComputesInTurns, Some(core_id)) => {
                        orch.record_allocation(vm_id, 0, core_id);
                    }
                    _ => {}
                }
            }
            // The time that the test itself takes does not count.
            let real_time = std::mem::replace(&mut round_start, Instant::now()).elapsed();
            let pass_step = |at: &mut Instant| *at = *at + real_time - STEP;
            for allocation in &mut orch.core_allocations {
                pass_step(&mut allocation.assigned_at);
                pass_step(&mut allocation.vm_since);
            }
            orch.pair_cooldowns
                .borrow_mut()
                .values_mut()
                .for_each(pass_step);
            for _ in 0..loads.len() {
                let vms: Vec<_> = loads
                    .iter()
                    .enumerate()
                    .map(|(vm_id, &load)| {
                        let wakes_on_packets = matches!(load, Load::Packets | Load::ManyPackets);
                        let vcpu = match cores[vm_id] {
                            Some(core_id) => make_active_vcpu(0, core_id, 0, 0),
                            None if wakes_on_packets => make_yielded_vcpu(0, 0, 0),
                            None => make_yielded_vcpu(0, waits[vm_id] as u64 * 250_000, 1),
                        };
                        let mut vm = VmMetrics::from_vcpus(vm_id, vec![vcpu]);
                        vm.external_wake_pending = wakes_on_packets && cores[vm_id].is_none();
                        vm.last_woken_at = last_woken_at[vm_id];
                        vm.refresh_app_congestion(QueueDelaySignal::OldestReadyMax);
                        vm
                    })
                    .collect();
                for decision in orch.plan_reallocations(&vms) {
                    if !decision.from_pool {
                        taken += 1;
                        cores[decision.donor_vm] = None;
                    }
                    let to = decision.recipient_vm;
                    assert_eq!(cores[to].replace(decision.core_id), None);
                    orch.record_allocation(to, 0, decision.core_id);
                    time += 1;
                    last_woken_at[to] = time;
                }
            }
            for (vm_id, (with_core, longest_wait)) in results.iter_mut().enumerate() {
                if cores[vm_id].is_some() {
                    *with_core += 1;
                    waits[vm_id] = 0;
                } else {
                    waits[vm_id] += 1;
                    *longest_wait = waits[vm_id].max(*longest_wait);
                }
            }
        }
        (results, taken)
    }

    #[test]
    fn busy_vms_share_too_few_cores_equally() {
        const ROUNDS: usize = 4_000;
        for (num_vms, num_cores) in [(2, 1), (3, 1), (5, 1), (3, 2), (5, 3)] {
            for load in [Load::Computes, Load::ComputesInTurns, Load::ManyPackets] {
                let (results, taken) = share_cores(&vec![load; num_vms], num_cores, ROUNDS);
                let turns = ROUNDS / 4 * num_cores;
                // The first move from one VM to another need not wait for a whole turn.
                let first_moves = num_vms * num_vms;
                assert!(
                    taken <= turns + first_moves,
                    "{taken} moves in {turns} turns"
                );
                let share = ROUNDS * num_cores / num_vms;
                for &(with_core, longest_wait) in &results {
                    assert!(
                        with_core.abs_diff(share) <= share / 20 && longest_wait <= 8 * num_vms,
                        "{num_vms} VMs on {num_cores} cores, {load:?}: {results:?}"
                    );
                }
            }
        }
    }

    /// The VM that loses its only core would take one back, and so on.
    #[test]
    fn a_vm_takes_a_core_from_one_that_keeps_another() {
        let one_core = VmMetrics::from_vcpus(1, vec![make_active_vcpu(0, 4, 0, 0)]);
        let three_cores = (0..3).map(|id| make_active_vcpu(id, 5 + id, 50_000, 3));
        let three_cores = VmMetrics::from_vcpus(2, three_cores.collect());
        let no_core = VmMetrics::from_vcpus(3, vec![make_yielded_vcpu(0, 5_000, 1)]);
        let decisions =
            Orchestrator::with_defaults().plan_reallocations(&[one_core, three_cores, no_core]);
        assert_eq!(decisions.len(), 1, "{decisions:?}");
        assert_eq!(decisions[0].donor_vm, 2);
    }

    /// A packet asks for a core at once. Two VMs with many packets must not pass the core
    /// to each other all the time.
    #[test]
    fn vms_with_packets_do_not_keep_the_core_from_others() {
        use Load::{Computes, ManyPackets, Packets};
        const ROUNDS: usize = 4_000;
        for loads in [
            vec![Computes, Packets],
            vec![Computes, Packets, Packets],
            vec![Packets, Computes, Packets],
            vec![Computes, ManyPackets, ManyPackets],
            vec![ManyPackets, Packets, Packets, Computes, Computes],
        ] {
            let (results, _) = share_cores(&loads, 1, ROUNDS);
            for (load, &(with_core, longest_wait)) in loads.iter().zip(&results) {
                // The others leave some of their share.
                let share = if *load == Packets {
                    0
                } else {
                    ROUNDS / loads.len()
                };
                assert!(
                    with_core >= share - share / 20 && longest_wait <= 8 * loads.len(),
                    "{loads:?}: {results:?}"
                );
            }
        }
    }

    #[test]
    fn a_vm_with_work_and_no_core_gets_one() {
        let orch = Orchestrator::with_defaults();
        let waiting = VmMetrics::from_vcpus(1, vec![make_yielded_vcpu(0, 1_000, 1)]);
        let plan = |vms: &[VmMetrics]| orch.plan_reallocations_with_reserved(vms, &HashMap::new());

        let busy = VmMetrics::from_vcpus(2, vec![make_active_vcpu(0, 4, 0, 0)]);
        let decisions = plan(&[waiting.clone(), busy]);
        assert_eq!(decisions.len(), 1, "no free core, so one of the other VM");
        assert_eq!((decisions[0].donor_vm, decisions[0].recipient_vm), (2, 1));

        orch.set_free_pool([8, 9]);
        let decisions = plan(&[waiting]);
        assert_eq!(decisions.len(), 1, "one core is enough");
        assert!(decisions[0].from_pool);

        let asleep = VmMetrics::from_vcpus(1, vec![make_yielded_vcpu(0, 0, 0)]);
        assert!(plan(&[asleep]).is_empty());
    }

    #[cfg(feature = "harvest-mechanism-donation")]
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
    fn a_vcpu_with_a_pinned_thread_keeps_its_core() {
        let pinned = VcpuMetrics {
            pinned_depth: 1,
            ..make_active_vcpu(0, 4, 0, 0)
        };
        let donor = VmMetrics::from_vcpus(1, vec![pinned, make_active_vcpu(1, 5, 0, 3)]);
        assert_eq!(donor.pick_donor_vcpu(), Some(1));
        let pick = |excluded: &[usize]| {
            pick_donor_vcpu_for_recipient(
                &donor,
                &excluded.iter().copied().collect(),
                &HashMap::new(),
                0,
            )
        };
        assert_eq!(pick(&[]), Some((1, 5)));
        assert_eq!(pick(&[1]), Some((0, 4)), "there is no other one");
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
    fn pass_with_no_vm_asking_for_a_core_leaves_free_cores_and_counts_the_call() {
        let orch = Orchestrator::with_defaults();
        orch.return_core_to_pool(2);
        let idle = VmMetrics::from_vcpus(0, vec![make_active_vcpu(0, 0, 0, 0)]);

        assert!(
            orch.plan_reallocations(std::slice::from_ref(&idle))
                .is_empty()
        );
        assert_eq!(orch.free_core_pool_len(), 1);
        assert_eq!(orch.policy_counters().plan_calls, 1);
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
    fn test_pool_allocation_skips_disallowed_core() {
        let orch = Orchestrator::new(OrchestratorConfig {
            cooldown_ms: 0,
            ..Default::default()
        });
        orch.return_core_to_pool(10);
        orch.return_core_to_pool(11);

        let needer = VmMetrics::from_vcpus_with_priority_and_scheduling(
            0,
            VmPriorityClass::BestEffort,
            VmSchedulingConfig {
                guaranteed_cores: 0,
            },
            2,
            vec![make_active_vcpu(0, 1, 50_000, 1), make_dormant_vcpu(1)],
        );
        let allowed = fixed_bitset(&[1, 11]);
        let allowed_by_vm = HashMap::from([(0, &allowed)]);

        let decisions =
            orch.plan_reallocations_with_constraints(&[needer], &HashMap::new(), &allowed_by_vm);

        assert_eq!(decisions.len(), 1);
        assert!(decisions[0].from_pool);
        assert_eq!(decisions[0].core_id, 11);
    }

    #[test]
    fn test_donor_transfer_skips_disallowed_donor_core() {
        let orch = Orchestrator::new(OrchestratorConfig {
            cooldown_ms: 0,
            ..Default::default()
        });
        let donor = VmMetrics::from_vcpus_with_priority_and_scheduling(
            0,
            VmPriorityClass::BestEffort,
            VmSchedulingConfig {
                guaranteed_cores: 0,
            },
            2,
            vec![
                make_active_vcpu(0, 10, 100, 0),
                make_active_vcpu(1, 11, 200, 5),
            ],
        );
        let needer = VmMetrics::from_vcpus_with_priority_and_scheduling(
            1,
            VmPriorityClass::LatencyCritical,
            VmSchedulingConfig {
                guaranteed_cores: 0,
            },
            2,
            vec![make_active_vcpu(0, 12, 50_000, 5), make_dormant_vcpu(1)],
        );
        let allowed = fixed_bitset(&[11, 12]);
        let allowed_by_vm = HashMap::from([(1, &allowed)]);

        let decisions = orch.plan_reallocations_with_constraints(
            &[donor, needer],
            &HashMap::new(),
            &allowed_by_vm,
        );

        assert_eq!(decisions.len(), 1);
        assert!(!decisions[0].from_pool);
        assert_eq!(decisions[0].core_id, 11);
        assert_eq!(decisions[0].donor_vcpu, 1);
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

    #[test]
    fn test_record_allocation_replaces_same_vcpu_on_new_core() {
        let mut orch = Orchestrator::with_defaults();
        orch.record_allocation(0, 0, 5);
        orch.record_allocation(0, 0, 6);

        assert_eq!(orch.allocations().len(), 1);
        assert_eq!(orch.allocations()[0].vm_id, 0);
        assert_eq!(orch.allocations()[0].vcpu_id, 0);
        assert_eq!(orch.allocations()[0].core_id, 6);
    }

    // ───────────────────────────────────────────────────────────────
    // MAX-aggregation host tests (oldest-ready-TSC primitive)
    // ───────────────────────────────────────────────────────────────

    /// Builds a VcpuMetrics whose oldest-ready delay is independent of the
    /// averaged `queue_delay_ns`. Used by these tests to probe the MAX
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
            sleeps_on_host: false,
            runqueue_depth: depth,
            pinned_depth: 0,
            queue_delay_ns: 0,
            inactive_queue_delay_ns: 0,
            yield_count: 0,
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
                pinned_depth: 0,
                queue_delay_ns: 0,
                inactive_queue_delay_ns: 0,
                yield_count: 0,
                // Dormant vCPUs are not guaranteed to carry a sentinel here
                // — this test asserts the host aggregation ignores them
                // entirely, regardless of value.
                queue_delay_ns_oldest: 9_999,
                sleeps_on_host: false,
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

    /// One bad worker at 20 µs blocks donation even when the VM's
    /// other vCPUs are calm. The averaged signal would hide it from
    /// `can_donate`.
    ///
    /// Gated with `can_donate`: the preempt path does not consult the delay
    /// signal for eligibility, so this applies only to
    /// `harvest-mechanism-donation` builds.
    #[cfg(feature = "harvest-mechanism-donation")]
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
            pinned_depth: 0,
            queue_delay_ns: 20_000,
            inactive_queue_delay_ns: 0,
            yield_count: 0,
            queue_delay_ns_oldest: 0,
            sleeps_on_host: false,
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
                pinned_depth: 0,
                queue_delay_ns: 0,
                inactive_queue_delay_ns: 50_000,
                yield_count: 0,
                queue_delay_ns_oldest: 0,
                sleeps_on_host: false,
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
    /// Uses `make_active_vcpu` which seeds both `queue_delay_ns`
    /// and the `queue_delay_ns_oldest` identically, so we can directly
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

    // ───────────────────────────────────────────────────────────────
    // distribute_idle_cores + score_vm_for_core
    //
    // Pins Phase 2 of `plan_reallocations` (the idle-distribution pass)
    // against its contract. Each test exercises a distinct decision branch:
    //
    //   - LC beats BE when both want more (priority term)
    //   - reserved affinity beats priority (reservation term)
    //   - VM with runqueue=0 is excluded from candidates (wants_more)
    //   - lower burst (closer to guaranteed floor) wins at tie
    //   - empty pool ⇒ no-op (early return)
    //
    // The tests call `plan_reallocations_with_reserved` directly so the
    // per-VM reservation map can be asserted against `score_vm_for_core`.
    // ───────────────────────────────────────────────────────────────

    /// Build a minimal VmMetrics with one active vCPU + one dormant vCPU,
    /// configurable priority / guaranteed / runqueue. The active vCPU has
    /// real queue-delay pressure so it satisfies pressure-gated `wants_more`.
    fn c2_vm(
        vm_id: usize,
        priority: VmPriorityClass,
        guaranteed_cores: usize,
        active_core: usize,
        runqueue: u32,
    ) -> VmMetrics {
        VmMetrics::from_vcpus_with_priority_and_scheduling(
            vm_id,
            priority,
            VmSchedulingConfig { guaranteed_cores },
            2,
            vec![
                make_active_vcpu(0, active_core, 50_000, runqueue),
                make_dormant_vcpu(1),
            ],
        )
    }

    /// Two wants-more VMs, equal reservation (none), differ only in
    /// priority. LC must win the pool core via the `is_lc * n_cores * 2`
    /// scoring term.
    #[test]
    fn test_distribute_activates_highest_scoring_vm() {
        let orch = Orchestrator::new(OrchestratorConfig {
            cooldown_ms: 0,
            ..Default::default()
        });
        orch.return_core_to_pool(42);

        let be = c2_vm(0, VmPriorityClass::BestEffort, 0, 10, 3);
        let lc = c2_vm(1, VmPriorityClass::LatencyCritical, 0, 11, 3);

        let decisions = orch.plan_reallocations_with_reserved(&[be, lc], &HashMap::new());
        assert_eq!(decisions.len(), 1, "expected 1 pool activation");
        let d = &decisions[0];
        assert!(d.from_pool, "distribute must emit a pool activation");
        assert_eq!(d.recipient_vm, 1, "LC must win over BE when both want more");
        assert_eq!(d.core_id, 42);
        assert_eq!(orch.free_core_pool_len(), 0);
    }

    /// Two wants-more BE VMs, identical priority. One VM has the
    /// pool core in its `reserved_cores` bitmap — the reservation-affinity
    /// term dominates (`has_resv * n_cores * 4`), so that VM wins even
    /// though priority is equal.
    #[test]
    fn test_distribute_prefers_reserved_affinity() {
        let orch = Orchestrator::new(OrchestratorConfig {
            cooldown_ms: 0,
            ..Default::default()
        });
        orch.return_core_to_pool(7);

        let vm_a = c2_vm(0, VmPriorityClass::BestEffort, 1, 20, 2);
        let vm_b = c2_vm(1, VmPriorityClass::BestEffort, 1, 21, 2);

        // VM 1 reserved core 7; VM 0 reserved nothing.
        let mut reserved_b = FixedBitSet::with_capacity(64);
        reserved_b.insert(7);
        let reserved_a = FixedBitSet::with_capacity(64);
        let mut map: HashMap<usize, &FixedBitSet> = HashMap::new();
        map.insert(0, &reserved_a);
        map.insert(1, &reserved_b);

        let decisions = orch.plan_reallocations_with_reserved(&[vm_a, vm_b], &map);
        assert_eq!(decisions.len(), 1);
        let d = &decisions[0];
        assert!(d.from_pool);
        assert_eq!(
            d.recipient_vm, 1,
            "reserved-affinity VM must win regardless of priority tie"
        );
        assert_eq!(d.core_id, 7);
    }

    /// A VM that is below its ceiling but has `runqueue_depth == 0`
    /// must NOT be a wants_more candidate. With no other candidate present,
    /// the pool core stays parked.
    #[test]
    fn test_distribute_skips_vms_with_no_runqueue() {
        let orch = Orchestrator::new(OrchestratorConfig {
            cooldown_ms: 0,
            ..Default::default()
        });
        orch.return_core_to_pool(3);

        // Active vCPU with runqueue_depth=0 ⇒ wants_more is false even
        // though active < num_vcpus.
        let idle_vm = c2_vm(0, VmPriorityClass::LatencyCritical, 0, 5, 0);

        let decisions = orch.plan_reallocations_with_reserved(&[idle_vm], &HashMap::new());
        assert!(
            decisions.is_empty(),
            "idle VM must not receive a pool core via distribute"
        );
        assert_eq!(
            orch.free_core_pool_len(),
            1,
            "pool core must survive when no VM wants it"
        );
    }

    /// Two wants-more VMs of equal priority and no reservation. The
    /// VM further below its `guaranteed_cores` floor scores higher via the
    /// burst_score term (`n_cores - max(active - guaranteed, 0)`).
    #[test]
    fn test_distribute_respects_burst_score() {
        let orch = Orchestrator::new(OrchestratorConfig {
            cooldown_ms: 0,
            ..Default::default()
        });
        orch.return_core_to_pool(55);

        // Both BE, both active=1 runqueue=4 and pressure above the grant
        // threshold. VM 0 has guaranteed=2 (room
        // to grow toward floor → burst term = n_cores - max(1-2,0) =
        // n_cores). VM 1 has guaranteed=0 (already 1 above floor → burst
        // term = n_cores - 1). VM 0 should score higher by 1.
        let below_floor = VmMetrics::from_vcpus_with_priority_and_scheduling(
            0,
            VmPriorityClass::BestEffort,
            VmSchedulingConfig {
                guaranteed_cores: 2,
            },
            2,
            vec![make_active_vcpu(0, 10, 50_000, 4), make_dormant_vcpu(1)],
        );
        let above_floor = VmMetrics::from_vcpus_with_priority_and_scheduling(
            1,
            VmPriorityClass::BestEffort,
            VmSchedulingConfig {
                guaranteed_cores: 0,
            },
            2,
            vec![make_active_vcpu(0, 11, 50_000, 4), make_dormant_vcpu(1)],
        );

        let decisions =
            orch.plan_reallocations_with_reserved(&[below_floor, above_floor], &HashMap::new());
        assert_eq!(decisions.len(), 1);
        assert_eq!(
            decisions[0].recipient_vm, 0,
            "burst_score must favor the VM below its guaranteed floor"
        );
    }

    /// The idle-distribution pass is a no-op when the free pool is
    /// empty (it returns early to avoid the per-tick
    /// candidate-scan cost under steady state).
    #[test]
    fn test_distribute_empty_pool_is_noop() {
        let orch = Orchestrator::new(OrchestratorConfig {
            cooldown_ms: 0,
            ..Default::default()
        });
        assert_eq!(orch.free_core_pool_len(), 0);

        // A wants-more VM is present, but the pool is empty and no donor
        // exists either — so plan_reallocations must emit nothing and
        // leave the pool untouched.
        let vm = c2_vm(0, VmPriorityClass::LatencyCritical, 0, 5, 3);
        let decisions = orch.plan_reallocations_with_reserved(&[vm], &HashMap::new());
        assert!(
            decisions.is_empty(),
            "distribute must be a no-op on an empty pool"
        );
        assert_eq!(orch.free_core_pool_len(), 0);
    }

    // ───────────────────────────────────────────────────────────────
    // Pressure-gated wants_more +
    //             multi-core-per-VM-per-tick pool distribution
    // ───────────────────────────────────────────────────────────────

    /// An LC VM below its `guaranteed_cores` floor with no runqueue
    /// work does not consume pool cores. Guarantees are reservation/floor
    /// policy, not eager activation.
    #[test]
    fn test_distribute_lc_below_guaranteed_without_work_gets_nothing() {
        let orch = Orchestrator::new(OrchestratorConfig {
            cooldown_ms: 0,
            ..Default::default()
        });
        orch.return_core_to_pool(9);

        // LC VM: active=1, guaranteed=2, runqueue=0. The guarantee remains a
        // floor once there is demand; it is not an idle core sink.
        let lc = c2_vm(0, VmPriorityClass::LatencyCritical, 2, 4, 0);
        assert!(
            !wants_more(&lc, 10_000, QueueDelaySignal::OldestReadyMax),
            "idle LC below its guaranteed floor must not want more"
        );

        let decisions = orch.plan_reallocations_with_reserved(&[lc], &HashMap::new());
        assert_eq!(
            decisions.len(),
            0,
            "idle LC floor should not trigger pool activation"
        );
        assert_eq!(orch.free_core_pool_len(), 1);
    }

    /// A BE VM with `runqueue_depth == 0` never wants more cores —
    /// being below its guaranteed floor does not trigger allocation. The
    /// pool core survives.
    #[test]
    fn test_distribute_be_idle_gets_nothing() {
        let orch = Orchestrator::new(OrchestratorConfig {
            cooldown_ms: 0,
            ..Default::default()
        });
        orch.return_core_to_pool(4);

        // BE VM: active=1, guaranteed=2 (below floor), runqueue=0. A BE
        // guarantee does not become eager idle-core admission.
        let be = c2_vm(0, VmPriorityClass::BestEffort, 2, 6, 0);
        assert!(
            !wants_more(&be, 10_000, QueueDelaySignal::OldestReadyMax),
            "BE with empty runqueue must not want more even below guaranteed"
        );

        let decisions = orch.plan_reallocations_with_reserved(&[be], &HashMap::new());
        assert!(decisions.is_empty(), "idle BE must not receive a pool core");
        assert_eq!(
            orch.free_core_pool_len(),
            1,
            "pool core must survive when no VM wants it"
        );
    }

    #[test]
    fn test_runqueue_only_below_threshold_does_not_want_more_for_lc_or_be() {
        let orch = Orchestrator::new(OrchestratorConfig {
            cooldown_ms: 0,
            ..Default::default()
        });
        orch.return_core_to_pool(10);
        orch.return_core_to_pool(11);

        let lc = VmMetrics::from_vcpus_with_priority_and_scheduling(
            0,
            VmPriorityClass::LatencyCritical,
            VmSchedulingConfig {
                guaranteed_cores: 4,
            },
            4,
            vec![make_active_vcpu(0, 20, 1_000, 8), make_dormant_vcpu(1)],
        );
        let be = VmMetrics::from_vcpus_with_priority_and_scheduling(
            1,
            VmPriorityClass::BestEffort,
            VmSchedulingConfig {
                guaranteed_cores: 0,
            },
            4,
            vec![make_active_vcpu(0, 21, 1_000, 8), make_dormant_vcpu(1)],
        );

        assert!(
            !wants_more(&lc, 10_000, QueueDelaySignal::OldestReadyMax),
            "LC runqueue below the grant threshold must not consume pool cores"
        );
        assert!(
            !wants_more(&be, 10_000, QueueDelaySignal::OldestReadyMax),
            "BE runqueue below the grant threshold must not consume pool cores"
        );

        let decisions = orch.plan_reallocations_with_reserved(&[lc, be], &HashMap::new());
        assert!(
            decisions.is_empty(),
            "runqueue-only below-threshold demand must not trigger pool activation"
        );
        assert_eq!(orch.free_core_pool_len(), 2);
    }

    #[test]
    fn test_zero_core_stranded_work_gets_exactly_one_recovery_core() {
        let orch = Orchestrator::new(OrchestratorConfig {
            cooldown_ms: 0,
            ..Default::default()
        });
        orch.return_core_to_pool(10);
        orch.return_core_to_pool(11);

        let stranded = VmMetrics::from_vcpus_with_priority_and_scheduling(
            0,
            VmPriorityClass::BestEffort,
            VmSchedulingConfig::default(),
            4,
            vec![
                make_yielded_vcpu(0, 1_000, 5),
                make_dormant_vcpu(1),
                make_dormant_vcpu(2),
                make_dormant_vcpu(3),
            ],
        );

        assert!(
            stranded.needs_cores(10_000, QueueDelaySignal::OldestReadyMax),
            "zero-core stranded work needs one executor even below the grant threshold"
        );
        assert!(wants_more(
            &stranded,
            10_000,
            QueueDelaySignal::OldestReadyMax
        ));
        let decisions = orch.plan_reallocations_with_reserved(&[stranded], &HashMap::new());
        assert_eq!(
            decisions.len(),
            1,
            "stranded zero-core recovery must not turn into elastic fill"
        );
        assert!(decisions[0].from_pool);
        assert_eq!(decisions[0].recipient_vm, 0);
        assert_eq!(decisions[0].recipient_vcpu, 0);
        assert_eq!(decisions[0].core_id, 10);
        assert_eq!(orch.free_core_pool_len(), 1);
    }

    #[test]
    fn test_external_wake_pending_gets_exactly_one_pool_core() {
        let orch = Orchestrator::new(OrchestratorConfig {
            cooldown_ms: 0,
            ..Default::default()
        });
        orch.return_core_to_pool(3);
        orch.return_core_to_pool(4);

        let mut wake = VmMetrics::from_vcpus_with_priority_and_scheduling(
            0,
            VmPriorityClass::BestEffort,
            VmSchedulingConfig::default(),
            4,
            vec![
                make_dormant_vcpu(0),
                make_dormant_vcpu(1),
                make_dormant_vcpu(2),
                make_dormant_vcpu(3),
            ],
        );
        wake.external_wake_pending = true;

        assert!(wants_more(&wake, 10_000, QueueDelaySignal::OldestReadyMax));
        let decisions = orch.plan_reallocations_with_reserved(&[wake], &HashMap::new());
        assert_eq!(
            decisions.len(),
            1,
            "external wake admission should grant only the first vCPU"
        );
        assert!(decisions[0].from_pool);
        assert_eq!(decisions[0].recipient_vm, 0);
        assert_eq!(decisions[0].recipient_vcpu, 0);
        assert_eq!(decisions[0].core_id, 3);
        assert_eq!(orch.free_core_pool_len(), 1);
    }

    #[test]
    fn test_packet_rx_congestion_wakes_zero_core_vm_without_app_runqueue() {
        let orch = Orchestrator::new(OrchestratorConfig {
            cooldown_ms: 0,
            ..Default::default()
        });
        orch.return_core_to_pool(7);

        let mut packet_vm = VmMetrics::from_vcpus_with_priority(
            0,
            VmPriorityClass::LatencyCritical,
            vec![make_yielded_vcpu(0, 0, 0), make_dormant_vcpu(1)],
        );
        let mut congestion = RuntimeCongestionSignal {
            packet_rx_occupancy: 1,
            packet_rx_delay_ns: 20_000,
            ..RuntimeCongestionSignal::default()
        };
        congestion.add_executor_source(RUNTIME_CONGESTION_SOURCE_PACKET_RX, 20_000);
        packet_vm.set_runtime_congestion(congestion);

        assert_eq!(packet_vm.total_runqueue_depth, 0);
        assert!(packet_vm.needs_cores(10_000, QueueDelaySignal::OldestReadyMax));

        let decisions = orch.plan_reallocations_with_reserved(&[packet_vm], &HashMap::new());
        assert_eq!(decisions.len(), 1);
        assert!(decisions[0].from_pool);
        assert_eq!(decisions[0].recipient_vm, 0);
    }

    #[test]
    fn test_packet_tx_backpressure_does_not_block_lc_reclaim() {
        let orch = Orchestrator::new(OrchestratorConfig {
            cooldown_ms: 0,
            queue_delay_reclaim_threshold_ns: 1_000,
            ..Default::default()
        });

        let mut donor = VmMetrics::from_vcpus_with_priority_and_scheduling(
            0,
            VmPriorityClass::BestEffort,
            VmSchedulingConfig {
                guaranteed_cores: 1,
            },
            2,
            vec![make_active_vcpu(0, 0, 0, 0), make_active_vcpu(1, 1, 0, 0)],
        );
        let mut donor_congestion = RuntimeCongestionSignal {
            packet_tx_occupancy: 8,
            packet_tx_delay_ns: 20_000,
            ..RuntimeCongestionSignal::default()
        };
        donor_congestion
            .add_donor_protection_source(RUNTIME_CONGESTION_SOURCE_PACKET_TX_BACKPRESSURE, 20_000);
        donor.set_runtime_congestion(donor_congestion);
        assert!(!donor.needs_cores(10_000, QueueDelaySignal::OldestReadyMax));
        assert!(donor.has_packet_donor_protection_pressure(1_000));

        let needer = VmMetrics::from_vcpus_with_priority(
            1,
            VmPriorityClass::LatencyCritical,
            vec![make_active_vcpu(0, 2, 20_000, 4), make_dormant_vcpu(1)],
        );
        let decisions = orch.plan_reallocations_with_reserved(&[donor, needer], &HashMap::new());
        assert_eq!(
            decisions.len(),
            1,
            "packet-backpressured BE donor should remain harvestable by a congested LC"
        );
        assert_eq!(decisions[0].donor_vm, 0);
        assert_eq!(decisions[0].recipient_vm, 1);
    }

    #[test]
    fn test_external_wake_pending_does_not_mask_active_pressure() {
        let orch = Orchestrator::new(OrchestratorConfig {
            cooldown_ms: 0,
            ..Default::default()
        });
        orch.return_core_to_pool(4);

        let mut wake = VmMetrics::from_vcpus_with_priority_and_scheduling(
            0,
            VmPriorityClass::LatencyCritical,
            VmSchedulingConfig::default(),
            4,
            vec![make_active_vcpu(0, 3, 50_000, 4), make_dormant_vcpu(1)],
        );
        wake.external_wake_pending = true;

        assert!(wake.needs_cores(10_000, QueueDelaySignal::OldestReadyMax));
        assert_eq!(
            wake.grant_pressure_ns(QueueDelaySignal::OldestReadyMax),
            50_000
        );
        let decisions = orch.plan_reallocations_with_reserved(&[wake], &HashMap::new());
        assert_eq!(
            decisions.len(),
            1,
            "active VM pressure must still be eligible while a stale external wake is pending"
        );
        assert!(decisions[0].from_pool);
        assert_eq!(decisions[0].recipient_vm, 0);
        assert_eq!(decisions[0].recipient_vcpu, 1);
        assert_eq!(decisions[0].core_id, 4);
    }

    #[test]
    fn test_startup_pending_gets_exactly_one_pool_core() {
        let orch = Orchestrator::new(OrchestratorConfig {
            cooldown_ms: 0,
            ..Default::default()
        });
        orch.return_core_to_pool(3);
        orch.return_core_to_pool(4);

        let mut startup = VmMetrics::from_vcpus_with_priority_and_scheduling(
            0,
            VmPriorityClass::BestEffort,
            VmSchedulingConfig::default(),
            4,
            vec![
                make_dormant_vcpu(0),
                make_dormant_vcpu(1),
                make_dormant_vcpu(2),
                make_dormant_vcpu(3),
            ],
        );
        startup.startup_pending = true;

        assert!(startup.needs_cores(10_000, QueueDelaySignal::OldestReadyMax));
        assert!(wants_more(
            &startup,
            10_000,
            QueueDelaySignal::OldestReadyMax
        ));

        let decisions = orch.plan_reallocations_with_reserved(&[startup], &HashMap::new());
        assert_eq!(
            decisions.len(),
            1,
            "startup admission should grant only the first vCPU"
        );
        assert!(decisions[0].from_pool);
        assert_eq!(decisions[0].recipient_vm, 0);
        assert_eq!(decisions[0].recipient_vcpu, 0);
        assert_eq!(decisions[0].core_id, 3);
        assert_eq!(
            orch.free_core_pool_len(),
            1,
            "second pool core should remain available until guest publishes real demand"
        );
    }

    #[test]
    fn test_startup_pending_can_preempt_surplus_donor() {
        let orch = Orchestrator::new(OrchestratorConfig {
            cooldown_ms: 0,
            min_hold_time: Duration::ZERO,
            ..Default::default()
        });

        let donor = VmMetrics::from_vcpus_with_priority_and_scheduling(
            0,
            VmPriorityClass::BestEffort,
            VmSchedulingConfig {
                guaranteed_cores: 0,
            },
            2,
            vec![make_active_vcpu(0, 7, 0, 0), make_active_vcpu(1, 8, 0, 0)],
        );
        let mut startup = VmMetrics::from_vcpus_with_priority_and_scheduling(
            1,
            VmPriorityClass::LatencyCritical,
            VmSchedulingConfig {
                guaranteed_cores: 1,
            },
            1,
            vec![make_dormant_vcpu(0)],
        );
        startup.startup_pending = true;

        let decisions = orch.plan_reallocations_with_reserved(&[donor, startup], &HashMap::new());
        assert_eq!(decisions.len(), 1);
        let d = &decisions[0];
        assert!(!d.from_pool);
        assert_eq!(d.donor_vm, 0);
        assert_eq!(d.recipient_vm, 1);
        assert_eq!(d.recipient_vcpu, 0);
    }

    /// An LC VM with 4 dormant vCPUs and 4 free-pool cores receives
    /// all 4 pool cores in a single tick. The consumed-dormant tracking must
    /// give each core its own vCPU.
    #[test]
    fn test_distribute_multiple_cores_to_same_lc_in_one_tick() {
        let orch = Orchestrator::new(OrchestratorConfig {
            cooldown_ms: 0,
            ..Default::default()
        });
        // Seed 4 pool cores; deterministic iteration in bitmap order.
        for core in [20, 21, 22, 23] {
            orch.return_core_to_pool(core);
        }
        assert_eq!(orch.free_core_pool_len(), 4);

        // LC VM: 1 active vCPU, 4 dormant vCPUs (num_vcpus=5), runqueue>0,
        // and queue-delay pressure at the fast-reclaim level: a burst. All 4
        // pool cores must go to this VM — different dormant vCPU IDs each time.
        let lc = VmMetrics::from_vcpus_with_priority_and_scheduling(
            0,
            VmPriorityClass::LatencyCritical,
            VmSchedulingConfig {
                guaranteed_cores: 0,
            },
            5,
            vec![
                make_active_vcpu(0, 10, 800_000, 8),
                make_dormant_vcpu(1),
                make_dormant_vcpu(2),
                make_dormant_vcpu(3),
                make_dormant_vcpu(4),
            ],
        );

        let decisions = orch.plan_reallocations_with_reserved(&[lc], &HashMap::new());
        assert_eq!(
            decisions.len(),
            4,
            "LC with 4 dormant vCPUs and 4 pool cores must receive all 4 this tick"
        );

        // Every decision must be a pool activation for VM 0.
        for d in &decisions {
            assert!(d.from_pool, "distribute emits pool activations");
            assert_eq!(d.recipient_vm, 0);
        }

        // All 4 recipient_vcpu IDs must be distinct — the consumed-dormant
        // tracking prevents aliasing on pick_dormant_vcpu's stale snapshot.
        let mut vcpus: Vec<usize> = decisions.iter().map(|d| d.recipient_vcpu).collect();
        vcpus.sort();
        assert_eq!(
            vcpus,
            vec![1, 2, 3, 4],
            "each dormant vCPU claimed exactly once"
        );

        // All 4 pool cores must be consumed.
        let mut cores: Vec<usize> = decisions.iter().map(|d| d.core_id).collect();
        cores.sort();
        assert_eq!(cores, vec![20, 21, 22, 23]);
        assert_eq!(orch.free_core_pool_len(), 0);
    }

    #[test]
    fn test_distribute_pool_cores_to_yielded_lc_vcpus() {
        let orch = Orchestrator::new(OrchestratorConfig {
            cooldown_ms: 0,
            ..Default::default()
        });
        for core in [20, 21, 22] {
            orch.return_core_to_pool(core);
        }

        let lc = VmMetrics::from_vcpus_with_priority_and_scheduling(
            0,
            VmPriorityClass::LatencyCritical,
            VmSchedulingConfig {
                guaranteed_cores: 8,
            },
            11,
            vec![
                make_active_vcpu(0, 10, 5_000_000, 10),
                make_yielded_vcpu(1, 3_000_000, 1),
                make_yielded_vcpu(2, 3_000_000, 1),
                make_yielded_vcpu(3, 3_000_000, 1),
            ],
        );

        let decisions = orch.plan_reallocations_with_reserved(&[lc], &HashMap::new());
        assert_eq!(
            decisions.len(),
            3,
            "yielded vCPUs behind explicit wake boundaries must be eligible for idle-core distribution"
        );
        assert!(decisions.iter().all(|d| d.from_pool));
        assert!(decisions.iter().all(|d| d.recipient_vm == 0));

        let mut vcpus: Vec<usize> = decisions.iter().map(|d| d.recipient_vcpu).collect();
        vcpus.sort_unstable();
        assert_eq!(vcpus, vec![1, 2, 3]);
    }

    #[test]
    fn test_active_lc_with_inactive_pressure_is_needer() {
        let lc = VmMetrics::from_vcpus_with_priority_and_scheduling(
            0,
            VmPriorityClass::LatencyCritical,
            VmSchedulingConfig {
                guaranteed_cores: 1,
            },
            3,
            vec![
                make_active_vcpu(0, 10, 0, 0),
                make_yielded_vcpu(1, 50_000, 2),
                make_dormant_vcpu(2),
            ],
        );

        assert!(lc.needs_cores(10_000, QueueDelaySignal::OldestReadyMax));
        assert_eq!(lc.inactive_runnable_pressure_ns(), 50_000);
        assert_eq!(
            lc.grant_pressure_ns(QueueDelaySignal::OldestReadyMax),
            50_000
        );
    }

    #[test]
    fn test_lc_inactive_pressure_gets_pool_core_before_be_stranded_wake() {
        let orch = Orchestrator::new(OrchestratorConfig {
            cooldown_ms: 0,
            ..Default::default()
        });
        orch.return_core_to_pool(30);

        let lc = VmMetrics::from_vcpus_with_priority_and_scheduling(
            0,
            VmPriorityClass::LatencyCritical,
            VmSchedulingConfig {
                guaranteed_cores: 1,
            },
            3,
            vec![
                make_active_vcpu(0, 10, 0, 0),
                make_yielded_vcpu(1, 15_000, 1),
                make_dormant_vcpu(2),
            ],
        );
        let be_stranded = VmMetrics::from_vcpus_with_priority_and_scheduling(
            1,
            VmPriorityClass::BestEffort,
            VmSchedulingConfig {
                guaranteed_cores: 0,
            },
            1,
            vec![make_yielded_vcpu(0, 100_000, 8)],
        );

        let decisions = orch.plan_reallocations_with_reserved(&[lc, be_stranded], &HashMap::new());
        assert_eq!(decisions.len(), 1);
        assert!(decisions[0].from_pool);
        assert_eq!(decisions[0].recipient_vm, 0);
        assert_eq!(decisions[0].recipient_vcpu, 1);
        assert_eq!(decisions[0].core_id, 30);
    }

    #[test]
    fn test_congested_lc_drains_pool_before_non_lc_recovery() {
        let orch = Orchestrator::new(OrchestratorConfig {
            cooldown_ms: 0,
            ..Default::default()
        });
        orch.return_core_to_pool(30);
        orch.return_core_to_pool(31);

        let lc = VmMetrics::from_vcpus_with_priority_and_scheduling(
            0,
            VmPriorityClass::LatencyCritical,
            VmSchedulingConfig {
                guaranteed_cores: 1,
            },
            3,
            vec![
                make_active_vcpu(0, 10, 60_000, 8),
                make_yielded_vcpu(1, 800_000, 2),
                make_dormant_vcpu(2),
            ],
        );
        let mut be_wake = VmMetrics::from_vcpus_with_priority_and_scheduling(
            1,
            VmPriorityClass::BestEffort,
            VmSchedulingConfig {
                guaranteed_cores: 0,
            },
            2,
            vec![make_dormant_vcpu(0), make_dormant_vcpu(1)],
        );
        be_wake.external_wake_pending = true;

        let decisions = orch.plan_reallocations_with_reserved(&[lc, be_wake], &HashMap::new());
        assert_eq!(decisions.len(), 2);
        assert!(decisions.iter().all(|d| d.from_pool));
        assert!(
            decisions.iter().all(|d| d.recipient_vm == 0),
            "BE recovery must wait while congested LC can still receive pool cores: {decisions:?}"
        );
        let policy = orch.policy_counters();
        assert_eq!(policy.lc_pool_grants, 2);
        assert_eq!(policy.pool_to_non_lc_while_lc_congested, 0);
        assert!(
            policy.non_lc_pool_suppressed_while_lc_congested > 0,
            "suppression counter should prove BE was intentionally held back"
        );
    }

    fn pressed_vm(priority: VmPriorityClass, second_vcpu: VcpuMetrics) -> VmMetrics {
        VmMetrics::from_vcpus_with_priority_and_scheduling(
            0,
            priority,
            VmSchedulingConfig {
                guaranteed_cores: 0,
            },
            4,
            vec![
                make_active_vcpu(0, 10, 50_000, 8),
                second_vcpu,
                make_dormant_vcpu(2),
                make_dormant_vcpu(3),
            ],
        )
    }

    fn activating_vcpu(id: usize, core: usize) -> VcpuMetrics {
        VcpuMetrics {
            state: VcpuState::Activating(core),
            core_id: Some(core),
            ..make_dormant_vcpu(id)
        }
    }

    #[test]
    fn a_vm_under_ordinary_pressure_gets_one_core_at_a_time() {
        for priority in [
            VmPriorityClass::LatencyCritical,
            VmPriorityClass::BestEffort,
        ] {
            let orch = Orchestrator::with_defaults();
            orch.set_free_pool([20, 21, 22]);
            let plan = |second_vcpu| {
                orch.plan_reallocations_with_reserved(
                    &[pressed_vm(priority, second_vcpu)],
                    &HashMap::new(),
                )
            };

            let decisions = plan(make_dormant_vcpu(1));
            assert_eq!(decisions.len(), 1, "one grant per pass: {decisions:?}");

            // The granted vCPU has not run yet, so the delay still shows the
            // congestion it was granted for.
            let decisions = plan(activating_vcpu(1, 20));
            assert!(decisions.is_empty(), "grant still landing: {decisions:?}");

            let decisions = plan(make_active_vcpu(1, 20, 50_000, 8));
            assert_eq!(
                decisions.len(),
                1,
                "landed and still congested: {decisions:?}"
            );
        }
    }

    /// One core for each VM, not one core for each pass.
    #[test]
    fn two_vms_under_pressure_both_get_a_core_in_one_pass() {
        let orch = Orchestrator::with_defaults();
        orch.set_free_pool([20, 21, 22]);
        let vm = |vm_id| VmMetrics {
            vm_id,
            ..pressed_vm(VmPriorityClass::BestEffort, make_dormant_vcpu(1))
        };
        let decisions = orch.plan_reallocations_with_reserved(&[vm(1), vm(2)], &HashMap::new());
        let mut recipients: Vec<_> = decisions.iter().map(|d| d.recipient_vm).collect();
        recipients.sort_unstable();
        assert_eq!(recipients, [1, 2]);
        assert_eq!(orch.free_core_pool_len(), 1);
    }

    /// The guest says when a woken vCPU runs. One that never says so gets its next core
    /// later, but it does get it.
    #[test]
    fn a_wake_is_pending_until_the_guest_runs_or_the_time_is_up() {
        #[repr(C, align(4096))]
        #[derive(Clone)]
        struct Page([u8; 4096]);
        let mut memory = vec![Page([0; 4096]); 256];
        let base: *mut u8 = memory.as_mut_ptr().cast();
        let control = ControlPlane::new(2, base);
        let set_status = |vcpu_id, status: ControlStatus| {
            let block = base
                .wrapping_add(hyperflux_common::CONTROL_PLANE_BASE as usize)
                .cast::<hyperflux_common::VcpuControlBlock>()
                .wrapping_add(vcpu_id);
            // SAFETY: the block is inside `memory`, and nothing else uses it now.
            unsafe { (*block).status = status as u8 };
            control.handle_guest_status(vcpu_id, status).unwrap();
        };
        let is_waking = |min_hold_time| {
            let orchestrator = Orchestrator::new(OrchestratorConfig {
                min_hold_time,
                ..Default::default()
            });
            orchestrator
                .read_vm_metrics(
                    1,
                    VmPriorityClass::BestEffort,
                    VmSchedulingConfig::default(),
                    &control,
                    &[0; 2],
                    1_000_000,
                    false,
                )
                .is_waking
        };
        const LONG: Duration = Duration::from_secs(3600);

        assert!(!is_waking(LONG), "no vCPU has ever run");
        control.publish_wake_on_core(0, 3).unwrap();
        assert!(is_waking(LONG));
        assert!(!is_waking(Duration::ZERO), "the time is up");
        set_status(0, ControlStatus::Running);
        assert!(!is_waking(LONG));

        control.publish_wake_on_core(1, 4).unwrap();
        assert!(is_waking(LONG), "another vCPU");
        set_status(1, ControlStatus::Running);
        set_status(1, ControlStatus::Yield);
        assert!(!is_waking(LONG), "it has given up its core");

        // With kFlux, the core itself can come later.
        control.wake_on_core(1, 4).unwrap();
        assert!(is_waking(Duration::ZERO));
    }

    #[test]
    fn test_lc_does_not_take_from_be_while_a_grant_is_landing() {
        let orch = Orchestrator::new(OrchestratorConfig {
            cooldown_ms: 0,
            min_hold_time: Duration::ZERO,
            ..Default::default()
        });
        let donor = || {
            VmMetrics::from_vcpus_with_priority_and_scheduling(
                1,
                VmPriorityClass::BestEffort,
                VmSchedulingConfig {
                    guaranteed_cores: 0,
                },
                2,
                vec![make_active_vcpu(0, 30, 0, 0), make_active_vcpu(1, 31, 0, 0)],
            )
        };

        let decisions = orch.plan_reallocations_with_reserved(
            &[
                donor(),
                pressed_vm(VmPriorityClass::LatencyCritical, activating_vcpu(1, 20)),
            ],
            &HashMap::new(),
        );
        assert!(decisions.is_empty(), "grant still landing: {decisions:?}");

        let decisions = orch.plan_reallocations_with_reserved(
            &[
                donor(),
                pressed_vm(VmPriorityClass::LatencyCritical, make_dormant_vcpu(1)),
            ],
            &HashMap::new(),
        );
        assert_eq!(decisions.len(), 1);
        assert_eq!((decisions[0].donor_vm, decisions[0].recipient_vm), (1, 0));
    }

    #[test]
    fn test_lc_congestion_clears_when_pressure_drops_even_if_work_remains() {
        let orch = Orchestrator::new(OrchestratorConfig {
            cooldown_ms: 0,
            ..Default::default()
        });

        let high_pressure_lc = VmMetrics::from_vcpus_with_priority_and_scheduling(
            0,
            VmPriorityClass::LatencyCritical,
            VmSchedulingConfig {
                guaranteed_cores: 1,
            },
            3,
            vec![
                make_active_vcpu(0, 10, 80_000, 4),
                make_dormant_vcpu(1),
                make_dormant_vcpu(2),
            ],
        );
        assert!(
            orch.plan_reallocations_with_reserved(&[high_pressure_lc], &HashMap::new())
                .is_empty(),
            "first tick only records LC congestion because no core is available"
        );

        orch.return_core_to_pool(30);
        let low_pressure_lc = VmMetrics::from_vcpus_with_priority_and_scheduling(
            0,
            VmPriorityClass::LatencyCritical,
            VmSchedulingConfig {
                guaranteed_cores: 1,
            },
            3,
            vec![
                make_active_vcpu(0, 10, 0, 1),
                make_dormant_vcpu(1),
                make_dormant_vcpu(2),
            ],
        );
        let mut be_wake = VmMetrics::from_vcpus_with_priority_and_scheduling(
            1,
            VmPriorityClass::BestEffort,
            VmSchedulingConfig {
                guaranteed_cores: 0,
            },
            1,
            vec![make_dormant_vcpu(0)],
        );
        be_wake.external_wake_pending = true;

        let decisions =
            orch.plan_reallocations_with_reserved(&[low_pressure_lc, be_wake], &HashMap::new());
        assert_eq!(decisions.len(), 1);
        assert!(decisions[0].from_pool);
        assert_eq!(
            decisions[0].recipient_vm, 1,
            "LC congestion clears on the first below-threshold sample; low-delay Packet work alone must not keep suppressing BE recovery"
        );
        assert_eq!(orch.policy_counters().pool_to_non_lc_while_lc_congested, 0);
    }

    #[test]
    fn test_lc_congestion_state_is_current_not_timed_sticky() {
        let orch = Orchestrator::new(OrchestratorConfig {
            cooldown_ms: 0,
            ..Default::default()
        });
        let high_pressure_lc = VmMetrics::from_vcpus_with_priority_and_scheduling(
            0,
            VmPriorityClass::LatencyCritical,
            VmSchedulingConfig {
                guaranteed_cores: 1,
            },
            3,
            vec![
                make_active_vcpu(0, 10, 80_000, 4),
                make_dormant_vcpu(1),
                make_dormant_vcpu(2),
            ],
        );
        let low_pressure_lc = VmMetrics::from_vcpus_with_priority_and_scheduling(
            0,
            VmPriorityClass::LatencyCritical,
            VmSchedulingConfig {
                guaranteed_cores: 1,
            },
            3,
            vec![
                make_active_vcpu(0, 10, 0, 1),
                make_dormant_vcpu(1),
                make_dormant_vcpu(2),
            ],
        );

        orch.refresh_lc_congestion_state(std::slice::from_ref(&high_pressure_lc));
        assert!(
            orch.is_lc_congested_effective(&low_pressure_lc, 0),
            "high-pressure sample should mark the LC congested"
        );

        orch.refresh_lc_congestion_state(std::slice::from_ref(&low_pressure_lc));
        assert!(
            !orch.is_lc_congested_effective(&low_pressure_lc, 0),
            "LC congestion must clear immediately once the current sample is below threshold"
        );
    }

    #[test]
    fn test_lc_congestion_clears_when_demand_clears() {
        let orch = Orchestrator::new(OrchestratorConfig {
            cooldown_ms: 0,
            ..Default::default()
        });

        let high_pressure_lc = VmMetrics::from_vcpus_with_priority_and_scheduling(
            0,
            VmPriorityClass::LatencyCritical,
            VmSchedulingConfig {
                guaranteed_cores: 1,
            },
            3,
            vec![
                make_active_vcpu(0, 10, 80_000, 4),
                make_dormant_vcpu(1),
                make_dormant_vcpu(2),
            ],
        );
        assert!(
            orch.plan_reallocations_with_reserved(&[high_pressure_lc], &HashMap::new())
                .is_empty(),
            "first tick only records LC congestion because no core is available"
        );

        orch.return_core_to_pool(30);
        let idle_lc = VmMetrics::from_vcpus_with_priority_and_scheduling(
            0,
            VmPriorityClass::LatencyCritical,
            VmSchedulingConfig {
                guaranteed_cores: 1,
            },
            3,
            vec![
                make_active_vcpu(0, 10, 0, 0),
                make_dormant_vcpu(1),
                make_dormant_vcpu(2),
            ],
        );
        let mut be_wake = VmMetrics::from_vcpus_with_priority_and_scheduling(
            1,
            VmPriorityClass::BestEffort,
            VmSchedulingConfig {
                guaranteed_cores: 0,
            },
            1,
            vec![make_dormant_vcpu(0)],
        );
        be_wake.external_wake_pending = true;

        let decisions = orch.plan_reallocations_with_reserved(&[idle_lc, be_wake], &HashMap::new());
        assert_eq!(decisions.len(), 1);
        assert!(decisions[0].from_pool);
        assert_eq!(
            decisions[0].recipient_vm, 1,
            "LC congestion must clear once the LC has no runnable demand"
        );
        assert_eq!(orch.policy_counters().pool_to_non_lc_while_lc_congested, 0);
    }

    #[test]
    fn test_lc_inactive_pressure_can_preempt_surplus_be_donor() {
        let orch = Orchestrator::new(OrchestratorConfig {
            cooldown_ms: 0,
            min_hold_time: Duration::ZERO,
            ..Default::default()
        });
        let donor = VmMetrics::from_vcpus_with_priority_and_scheduling(
            1,
            VmPriorityClass::BestEffort,
            VmSchedulingConfig {
                guaranteed_cores: 0,
            },
            2,
            vec![make_active_vcpu(0, 20, 0, 0), make_active_vcpu(1, 21, 0, 0)],
        );
        let lc = VmMetrics::from_vcpus_with_priority_and_scheduling(
            0,
            VmPriorityClass::LatencyCritical,
            VmSchedulingConfig {
                guaranteed_cores: 1,
            },
            3,
            vec![
                make_active_vcpu(0, 10, 0, 0),
                make_yielded_vcpu(1, 800_000, 2),
                make_dormant_vcpu(2),
            ],
        );

        let decisions = orch.plan_reallocations_with_reserved(&[donor, lc], &HashMap::new());
        assert_eq!(
            decisions.len(),
            2,
            "congested LC should take both surplus donor cores in one pass"
        );
        assert!(decisions.iter().all(|d| !d.from_pool));
        assert!(decisions.iter().all(|d| d.donor_vm == 1));
        assert!(decisions.iter().all(|d| d.recipient_vm == 0));
    }

    #[test]
    fn test_congested_lc_can_harvest_multiple_surplus_cores_in_one_pass() {
        let orch = Orchestrator::new(OrchestratorConfig {
            cooldown_ms: 60_000,
            min_hold_time: Duration::ZERO,
            ..Default::default()
        });
        let donor = VmMetrics::from_vcpus_with_priority_and_scheduling(
            1,
            VmPriorityClass::BestEffort,
            VmSchedulingConfig {
                guaranteed_cores: 1,
            },
            4,
            vec![
                make_active_vcpu(0, 20, 0, 0),
                make_active_vcpu(1, 21, 0, 0),
                make_active_vcpu(2, 22, 0, 0),
                make_active_vcpu(3, 23, 0, 0),
            ],
        );
        let lc = VmMetrics::from_vcpus_with_priority_and_scheduling(
            0,
            VmPriorityClass::LatencyCritical,
            VmSchedulingConfig {
                guaranteed_cores: 1,
            },
            5,
            vec![
                make_active_vcpu(0, 10, 800_000, 16),
                make_yielded_vcpu(1, 700_000, 4),
                make_dormant_vcpu(2),
                make_dormant_vcpu(3),
                make_dormant_vcpu(4),
            ],
        );

        let decisions = orch.plan_reallocations_with_reserved(&[donor, lc], &HashMap::new());
        assert_eq!(
            decisions.len(),
            2,
            "LC should take the fast burst target while preserving one BE burst core"
        );
        assert!(decisions.iter().all(|d| !d.from_pool));
        assert!(decisions.iter().all(|d| d.donor_vm == 1));
        assert!(decisions.iter().all(|d| d.recipient_vm == 0));
        let mut donor_vcpus: Vec<_> = decisions.iter().map(|d| d.donor_vcpu).collect();
        donor_vcpus.sort_unstable();
        donor_vcpus.dedup();
        assert_eq!(donor_vcpus.len(), 2, "donor vCPUs must not alias");
        let mut recipient_vcpus: Vec<_> = decisions.iter().map(|d| d.recipient_vcpu).collect();
        recipient_vcpus.sort_unstable();
        recipient_vcpus.dedup();
        assert_eq!(recipient_vcpus.len(), 2, "recipient vCPUs must not alias");
        let policy = orch.policy_counters();
        assert_eq!(policy.lc_harvest_grants, 2);
        assert_eq!(policy.multi_harvest_grants, 1);
        assert!(
            policy.donor_burst_floor_blocks > 0,
            "donor burst guard should preserve BE throughput once LC reaches its fast target"
        );
    }

    #[test]
    fn test_lc_inactive_pressure_bypasses_pair_cooldown_for_be_donor() {
        let orch = Orchestrator::new(OrchestratorConfig {
            cooldown_ms: 60_000,
            lc_fast_reclaim_retry_cooldown_ms: 0,
            min_hold_time: Duration::ZERO,
            ..Default::default()
        });
        let donor = VmMetrics::from_vcpus_with_priority_and_scheduling(
            1,
            VmPriorityClass::BestEffort,
            VmSchedulingConfig {
                guaranteed_cores: 0,
            },
            2,
            vec![make_active_vcpu(0, 20, 0, 0), make_active_vcpu(1, 21, 0, 0)],
        );
        let lc = VmMetrics::from_vcpus_with_priority_and_scheduling(
            0,
            VmPriorityClass::LatencyCritical,
            VmSchedulingConfig {
                guaranteed_cores: 1,
            },
            3,
            vec![
                make_active_vcpu(0, 10, 0, 0),
                make_yielded_vcpu(1, 800_000, 2),
                make_dormant_vcpu(2),
            ],
        );

        let first =
            orch.plan_reallocations_with_reserved(&[donor.clone(), lc.clone()], &HashMap::new());
        assert_eq!(first.len(), 2);
        let second = orch.plan_reallocations_with_reserved(&[donor, lc], &HashMap::new());
        assert_eq!(
            second.len(),
            2,
            "current LC pressure should not wait for the directed BE->LC cooldown"
        );
        assert_eq!(second[0].donor_vm, 1);
        assert_eq!(second[0].recipient_vm, 0);
    }

    #[test]
    fn test_successful_lc_fast_reclaim_is_not_retry_throttled() {
        let orch = Orchestrator::new(OrchestratorConfig {
            cooldown_ms: 60_000,
            lc_fast_reclaim_retry_cooldown_ms: 50,
            min_hold_time: Duration::ZERO,
            ..Default::default()
        });
        let donor = VmMetrics::from_vcpus_with_priority_and_scheduling(
            1,
            VmPriorityClass::BestEffort,
            VmSchedulingConfig {
                guaranteed_cores: 0,
            },
            2,
            vec![make_active_vcpu(0, 20, 0, 0), make_active_vcpu(1, 21, 0, 0)],
        );
        let lc = VmMetrics::from_vcpus_with_priority_and_scheduling(
            0,
            VmPriorityClass::LatencyCritical,
            VmSchedulingConfig {
                guaranteed_cores: 1,
            },
            3,
            vec![
                make_active_vcpu(0, 10, 0, 0),
                make_yielded_vcpu(1, 800_000, 2),
                make_dormant_vcpu(2),
            ],
        );

        let first =
            orch.plan_reallocations_with_reserved(&[donor.clone(), lc.clone()], &HashMap::new());
        assert_eq!(first.len(), 2);
        let second = orch.plan_reallocations_with_reserved(&[donor, lc], &HashMap::new());
        assert_eq!(
            second.len(),
            2,
            "successful LC reclaim must not be throttled by the retry guard"
        );
        assert_eq!(second[0].donor_vm, 1);
        assert_eq!(orch.policy_counters().lc_pair_cooldown_blocks, 0);
    }

    #[test]
    fn test_lc_grant_threshold_pressure_bypasses_pair_cooldown_for_be_donor() {
        let orch = Orchestrator::new(OrchestratorConfig {
            cooldown_ms: 60_000,
            min_hold_time: Duration::ZERO,
            ..Default::default()
        });
        let donor = VmMetrics::from_vcpus_with_priority_and_scheduling(
            1,
            VmPriorityClass::BestEffort,
            VmSchedulingConfig {
                guaranteed_cores: 0,
            },
            1,
            vec![make_active_vcpu(0, 20, 0, 0)],
        );
        let high_pressure_lc = VmMetrics::from_vcpus_with_priority_and_scheduling(
            0,
            VmPriorityClass::LatencyCritical,
            VmSchedulingConfig {
                guaranteed_cores: 1,
            },
            2,
            vec![make_active_vcpu(0, 10, 800_000, 4), make_dormant_vcpu(1)],
        );

        let first = orch
            .plan_reallocations_with_reserved(&[donor.clone(), high_pressure_lc], &HashMap::new());
        assert_eq!(first.len(), 1);
        assert_eq!(first[0].donor_vm, 1);
        assert_eq!(first[0].recipient_vm, 0);

        let grant_threshold_lc = VmMetrics::from_vcpus_with_priority_and_scheduling(
            0,
            VmPriorityClass::LatencyCritical,
            VmSchedulingConfig {
                guaranteed_cores: 1,
            },
            2,
            vec![make_active_vcpu(0, 10, 80_000, 1), make_dormant_vcpu(1)],
        );
        let second =
            orch.plan_reallocations_with_reserved(&[donor, grant_threshold_lc], &HashMap::new());
        assert_eq!(
            second.len(),
            1,
            "LC reclaim should bypass BE->LC cooldown at normal grant-threshold pressure"
        );
        assert_eq!(second[0].donor_vm, 1);
        assert_eq!(second[0].recipient_vm, 0);
        assert_eq!(orch.policy_counters().pair_cooldown_blocks, 0);
        assert_eq!(
            orch.policy_counters().lc_pair_cooldown_blocks,
            0,
            "LC reclaim from BE surplus should not be counted as cooldown-limited"
        );
    }

    #[test]
    fn test_be_needer_still_respects_pair_cooldown() {
        let orch = Orchestrator::new(OrchestratorConfig {
            cooldown_ms: 60_000,
            min_hold_time: Duration::ZERO,
            ..Default::default()
        });
        let donor = VmMetrics::from_vcpus_with_priority_and_scheduling(
            0,
            VmPriorityClass::BestEffort,
            VmSchedulingConfig {
                guaranteed_cores: 0,
            },
            2,
            vec![make_active_vcpu(0, 20, 0, 0), make_active_vcpu(1, 21, 0, 0)],
        );
        let needer = VmMetrics::from_vcpus_with_priority_and_scheduling(
            1,
            VmPriorityClass::BestEffort,
            VmSchedulingConfig {
                guaranteed_cores: 0,
            },
            2,
            vec![make_active_vcpu(0, 10, 50_000, 4), make_dormant_vcpu(1)],
        );

        let first = orch
            .plan_reallocations_with_reserved(&[donor.clone(), needer.clone()], &HashMap::new());
        assert_eq!(first.len(), 1);
        let second = orch.plan_reallocations_with_reserved(&[donor, needer], &HashMap::new());
        assert!(
            second.is_empty(),
            "non-LC needers must still observe directed pair cooldown"
        );
    }

    // ───────────────────────────────────────────────────────────────
    // Preempt-style donor selection
    //
    // Pins `select_donor_for_needer`
    // against the behavioural contract:
    //
    //   - congested donor with surplus is still eligible
    //   - BE needer cannot preempt an LC donor (priority gate)
    //   - disruption-cost order — lower `grant_pressure_ns` wins
    //   - surplus-desc tiebreak at equal pressure
    //   - returns None when no donor has `donatable_cores > 0`
    //
    // Each test exercises `Orchestrator::select_donor_for_needer`
    // directly. Phase 3 wiring is covered separately by the broader
    // `plan_reallocations` suite.
    // ───────────────────────────────────────────────────────────────

    /// Build a BE VM with `active` active vCPUs (cores `base..base+active`)
    /// at the given `queue_delay_ns_oldest`, plus one trailing dormant
    /// vCPU. `guaranteed_cores` is configurable so donatable_cores can be
    /// steered independently of active count.
    fn d1_donor(
        vm_id: usize,
        priority: VmPriorityClass,
        guaranteed_cores: usize,
        base_core: usize,
        active: usize,
        queue_delay: u64,
    ) -> VmMetrics {
        let mut vcpus = Vec::with_capacity(active + 1);
        for i in 0..active {
            vcpus.push(make_active_vcpu_oldest(i, base_core + i, queue_delay, 1));
        }
        vcpus.push(make_dormant_vcpu(active));
        VmMetrics::from_vcpus_with_priority_and_scheduling(
            vm_id,
            priority,
            VmSchedulingConfig { guaranteed_cores },
            active + 1,
            vcpus,
        )
    }

    /// Build a needer VM with a single congested active vCPU + one
    /// dormant vCPU; the needer is LC by default so it can preempt BE
    /// donors.
    fn d1_needer(vm_id: usize, priority: VmPriorityClass, core: usize) -> VmMetrics {
        VmMetrics::from_vcpus_with_priority_and_scheduling(
            vm_id,
            priority,
            VmSchedulingConfig::default(),
            2,
            vec![
                make_active_vcpu_oldest(0, core, 50_000, 8),
                make_dormant_vcpu(1),
            ],
        )
    }

    /// Under preemption, a donor with `active > guaranteed` is
    /// eligible EVEN IF its own queue_delay exceeds
    /// `queue_delay_reclaim_threshold_ns`: `donatable_cores > 0` is enough.
    #[test]
    fn test_preempt_selects_donor_with_surplus_regardless_of_own_queue_delay() {
        let orch = Orchestrator::new(OrchestratorConfig {
            cooldown_ms: 0,
            ..Default::default()
        });
        // BE donor: active=4, guaranteed=0, own queue_delay=50_000 ns (way
        // above reclaim threshold 1_000). Under Donation this would fail
        // `can_donate`; under Preemption it still has donatable=4 > 0.
        let donor = d1_donor(0, VmPriorityClass::BestEffort, 0, 10, 4, 50_000);
        let needer = d1_needer(1, VmPriorityClass::LatencyCritical, 20);
        let vms = [donor, needer];
        let used: HashSet<usize> = HashSet::new();

        let picked = orch.select_donor_for_needer(&vms[1], &vms, Instant::now(), &used);
        assert!(
            picked.is_some(),
            "preempt path must select a donor with surplus despite high own queue_delay"
        );
        let (d, _, _) = picked.unwrap();
        assert_eq!(d.vm_id, 0);
    }

    /// `can_receive_preempted_core_from` must block a BE needer
    /// from taking cores off an LC donor — the preempt path checks
    /// priorities as well as surplus. `LatencyCritical.can_preempt(BestEffort)`
    /// is true; the reverse is false (see `VmPriorityClass::can_preempt`).
    #[test]
    fn test_preempt_respects_priority_gate() {
        let orch = Orchestrator::new(OrchestratorConfig {
            cooldown_ms: 0,
            ..Default::default()
        });
        // LC donor with surplus — donatable=3 via active=3 > guaranteed=0.
        // guaranteed=0 is intentional so the donatable check passes and
        // ONLY the priority gate can cause rejection.
        let donor = d1_donor(0, VmPriorityClass::LatencyCritical, 0, 10, 3, 100);
        let needer = d1_needer(1, VmPriorityClass::BestEffort, 20);
        let vms = [donor, needer];
        let used: HashSet<usize> = HashSet::new();

        let picked = orch.select_donor_for_needer(&vms[1], &vms, Instant::now(), &used);
        assert!(
            picked.is_none(),
            "BE needer must not preempt an LC donor regardless of donatable_cores"
        );
    }

    /// With two donors of equal donatable_cores but different
    /// pressure signals, `select_donor_for_needer` picks the lower-
    /// pressure donor — minimising disruption cost.
    #[test]
    fn test_preempt_picks_lowest_queue_delay_among_eligible_donors() {
        let orch = Orchestrator::new(OrchestratorConfig {
            cooldown_ms: 0,
            ..Default::default()
        });
        // Both BE, active=2 guaranteed=0 → donatable=2 each.
        // donor 0 has MAX queue_delay=30_000; donor 1 has MAX=500.
        // Under pressure-asc sort, donor 1 wins.
        let hot = d1_donor(0, VmPriorityClass::BestEffort, 0, 10, 2, 30_000);
        let cool = d1_donor(1, VmPriorityClass::BestEffort, 0, 30, 2, 500);
        let needer = d1_needer(2, VmPriorityClass::LatencyCritical, 50);
        let vms = [hot, cool, needer];
        let used: HashSet<usize> = HashSet::new();

        let picked = orch.select_donor_for_needer(&vms[2], &vms, Instant::now(), &used);
        let (d, _, _) = picked.expect("some donor must be eligible");
        assert_eq!(
            d.vm_id, 1,
            "lower-pressure donor must win (disruption cost)"
        );
    }

    /// At equal pressure, the donor with more `donatable_cores`
    /// wins the tiebreak — more surplus = more buffer. The
    /// secondary sort key is surplus-desc.
    #[test]
    fn test_preempt_breaks_ties_by_surplus_desc() {
        let orch = Orchestrator::new(OrchestratorConfig {
            cooldown_ms: 0,
            ..Default::default()
        });
        // Both donors: MAX queue_delay=100 (equal pressure).
        // donor 0: active=2, guaranteed=1 → donatable=1.
        // donor 1: active=4, guaranteed=1 → donatable=3.
        // donor 1 wins on surplus-desc.
        let slim = d1_donor(0, VmPriorityClass::BestEffort, 1, 10, 2, 100);
        let fat = d1_donor(1, VmPriorityClass::BestEffort, 1, 30, 4, 100);
        let needer = d1_needer(2, VmPriorityClass::LatencyCritical, 50);
        let vms = [slim, fat, needer];
        let used: HashSet<usize> = HashSet::new();

        let picked = orch.select_donor_for_needer(&vms[2], &vms, Instant::now(), &used);
        let (d, _, _) = picked.expect("some donor must be eligible");
        assert_eq!(
            d.vm_id, 1,
            "at equal pressure, donor with more donatable_cores must win"
        );
    }

    /// Every candidate is at its floor (`donatable_cores = 0`),
    /// so no eligible donor exists. The preempt path returns None
    /// rather than forcing a donation below the guaranteed floor.
    #[test]
    fn test_preempt_returns_none_when_no_eligible_donor() {
        let orch = Orchestrator::new(OrchestratorConfig {
            cooldown_ms: 0,
            ..Default::default()
        });
        // Both BE donors pinned at their floor: active == guaranteed ⇒
        // donatable = 0.
        let at_floor_a = d1_donor(0, VmPriorityClass::BestEffort, 2, 10, 2, 100);
        let at_floor_b = d1_donor(1, VmPriorityClass::BestEffort, 3, 30, 3, 100);
        let needer = d1_needer(2, VmPriorityClass::LatencyCritical, 50);
        let vms = [at_floor_a, at_floor_b, needer];
        let used: HashSet<usize> = HashSet::new();

        let picked = orch.select_donor_for_needer(&vms[2], &vms, Instant::now(), &used);
        assert!(
            picked.is_none(),
            "no donor may be selected when every candidate is at its guaranteed floor"
        );
    }

    /// Targeted guard for `score_vm_for_core` shape: the reservation term
    /// dominates priority, and priority dominates burst. Pins the weight
    /// hierarchy at `has_resv * 4 > is_lc * 2 > burst_score`.
    #[test]
    fn test_score_vm_for_core_weight_hierarchy() {
        let n_cores = 16;
        let be = VmMetrics::from_vcpus_with_priority_and_scheduling(
            0,
            VmPriorityClass::BestEffort,
            VmSchedulingConfig {
                guaranteed_cores: 0,
            },
            2,
            vec![make_active_vcpu(0, 10, 0, 1), make_dormant_vcpu(1)],
        );
        let lc = VmMetrics::from_vcpus_with_priority_and_scheduling(
            1,
            VmPriorityClass::LatencyCritical,
            VmSchedulingConfig {
                guaranteed_cores: 0,
            },
            2,
            vec![make_active_vcpu(0, 11, 0, 1), make_dormant_vcpu(1)],
        );
        let empty = FixedBitSet::new();
        let mut resv_be = FixedBitSet::with_capacity(8);
        resv_be.insert(3);

        // BE with reservation on core 3 MUST beat LC without reservation
        // on core 3: `has_resv * 16 * 4` outweighs `is_lc * 16 * 2`.
        let be_score = score_vm_for_core(&be, &resv_be, 3, n_cores);
        let lc_score = score_vm_for_core(&lc, &empty, 3, n_cores);
        assert!(
            be_score > lc_score,
            "reserved-BE (={be_score}) must outscore unreserved-LC (={lc_score})"
        );

        // On a different core, BE's reservation no longer applies; LC
        // wins by the priority term alone.
        let be_score_other = score_vm_for_core(&be, &resv_be, 4, n_cores);
        let lc_score_other = score_vm_for_core(&lc, &empty, 4, n_cores);
        assert!(
            lc_score_other > be_score_other,
            "unreserved-LC (={lc_score_other}) must outscore unreserved-BE (={be_score_other})"
        );
    }
    #[test]
    fn pending_activation_cannot_replace_guaranteed_donor_capacity() {
        let orch = Orchestrator::new(OrchestratorConfig {
            cooldown_ms: 0,
            ..Default::default()
        });
        let mut pending = make_active_vcpu(1, 5, 0, 0);
        pending.state = VcpuState::Activating(5);
        let mut donor = VmMetrics::from_vcpus_with_priority_and_scheduling(
            0,
            VmPriorityClass::BestEffort,
            VmSchedulingConfig {
                guaranteed_cores: 1,
            },
            2,
            vec![make_active_vcpu(0, 4, 0, 0), pending],
        );
        let needer = c2_vm(1, VmPriorityClass::LatencyCritical, 1, 6, 3);
        let before = orch
            .plan_reallocations_with_reserved(&[donor.clone(), needer.clone()], &HashMap::new());
        assert!(
            before.is_empty(),
            "pending replacement allowed last guaranteed core to be donated: {before:?}"
        );
        donor.vcpus[1].state = VcpuState::Active(5);
        let after = orch.plan_reallocations_with_reserved(&[donor, needer], &HashMap::new());
        assert_eq!(after.len(), 1, "committed surplus must remain reclaimable");
        assert_eq!(after[0].donor_vm, 0);
    }

    #[test]
    fn pending_activation_reserves_headroom_without_donor_capacity() {
        let mut pending = make_active_vcpu(1, 5, 0, 0);
        pending.state = VcpuState::Activating(5);
        let vm = VmMetrics::from_vcpus_with_priority_and_scheduling(
            0,
            VmPriorityClass::BestEffort,
            VmSchedulingConfig {
                guaranteed_cores: 1,
            },
            3,
            vec![make_active_vcpu(0, 4, 0, 0), pending, make_dormant_vcpu(2)],
        );
        assert_eq!(vm.active_core_count, 2);
        assert_eq!(vm.committed_core_count(), 1);
        assert_eq!(vm.donatable_cores(), 0);
        assert_eq!(vm.surplus_cores(), 0);
        assert!(!can_receive_with_grants(&vm, 0, 2));
        assert!(can_receive_with_grants(&vm, 0, 3));
        #[cfg(feature = "harvest-mechanism-donation")]
        assert!(!vm.can_donate(u64::MAX, QueueDelaySignal::OldestReadyMax));
    }

    #[test]
    fn pending_activation_cannot_expand_multi_harvest_budget() {
        let orch = Orchestrator::new(OrchestratorConfig {
            cooldown_ms: 0,
            ..Default::default()
        });
        let mut pending = make_active_vcpu(3, 7, 0, 0);
        pending.state = VcpuState::Activating(7);
        let donor = VmMetrics::from_vcpus_with_priority_and_scheduling(
            0,
            VmPriorityClass::BestEffort,
            VmSchedulingConfig {
                guaranteed_cores: 2,
            },
            4,
            vec![
                make_active_vcpu(0, 4, 0, 0),
                make_active_vcpu(1, 5, 0, 0),
                make_active_vcpu(2, 6, 0, 0),
                pending,
            ],
        );
        let needer = VmMetrics::from_vcpus_with_priority_and_scheduling(
            1,
            VmPriorityClass::LatencyCritical,
            VmSchedulingConfig {
                guaranteed_cores: 1,
            },
            4,
            vec![
                make_active_vcpu(0, 8, 1_000_000, 64),
                make_dormant_vcpu(1),
                make_dormant_vcpu(2),
                make_dormant_vcpu(3),
            ],
        );
        let decisions = orch.plan_reallocations_with_reserved(&[donor, needer], &HashMap::new());
        assert_eq!(
            decisions.len(),
            1,
            "only one committed surplus core may be reclaimed: {decisions:?}"
        );
    }
}
