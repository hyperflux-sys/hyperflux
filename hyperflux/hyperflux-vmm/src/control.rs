use std::ptr;
use std::sync::atomic::{AtomicBool, AtomicU8, AtomicU64, AtomicUsize, Ordering, compiler_fence};
use std::sync::{Arc, Condvar, Mutex};
use std::time::{Duration, Instant};

use hyperflux_common::{
    CONTROL_BLOCK_SIZE, CONTROL_PLANE_ABI_VERSION, CONTROL_PLANE_BASE, ControlCommand,
    ControlStatus, GuestSignal, PACKET_TIMER_DEADLINE_ABI_VERSION, PACKET_TIMER_DEADLINE_BASE,
    PacketTimerDeadline, PacketTimerDeadlineSnapshot, RUNTIME_CAPACITY_ABI_VERSION,
    RUNTIME_CAPACITY_BASE, RUNTIME_PROGRESS_ABI_VERSION, RUNTIME_PROGRESS_BASE,
    RUNTIME_PROGRESS_LANE_ABI_VERSION, RUNTIME_PROGRESS_LANE_BASE,
    RUNTIME_PROGRESS_SOURCE_PACKET_RX, RUNTIME_PROGRESS_SOURCE_PACKET_TIMER,
    RUNTIME_PROGRESS_SOURCE_PACKET_TX_SPACE, RUNTIME_YIELD_ABI_VERSION, RUNTIME_YIELD_BASE,
    RuntimeCapacityBlock, RuntimeCapacitySnapshot, RuntimeProgressBlock, RuntimeProgressLaneBlock,
    RuntimeProgressLaneSnapshot, RuntimeProgressSnapshot, RuntimeYieldBlock,
    RuntimeYieldLaneSnapshot, SLEEP_DEADLINES_BASE, SleepDeadlines, VCPU_STATS_BASE,
    VcpuControlBlock, VcpuControlMetrics, VcpuStats,
};
use tracing::warn;

use crate::core_usage::CoreUsage;

/// Default timeout for waiting for a ParkAck from the guest.
pub const DEFAULT_PARK_ACK_TIMEOUT: Duration = Duration::from_micros(1_000);

// --- Packed VcpuState encoding ---
//
// Each vCPU's lifecycle state is stored in an AtomicU64:
//   bits  0-7:  state discriminant
//   bits 8-62:  core_id (only meaningful for Active/Activating/Parking)
//   bit  63:    the vCPU's thread waits for something on the host
//
// This enables fully lock-free reads and writes on per-vCPU state. The last bit is not
// part of the state, but it is in the same word: whether the host takes the core during
// a wait or the wait ends first is then one compare-exchange.

const STATE_DORMANT: u64 = 0;
const STATE_ACTIVE: u64 = 1;
const STATE_PARKING: u64 = 2;
const STATE_PARKED: u64 = 3;
const STATE_YIELDED: u64 = 4;
const STATE_ACTIVATING: u64 = 5;
const STATE_STOPPED: u64 = 6;
const STATE_DETACHED: u64 = 7;

const HOST_WAIT: u64 = 1 << 63;

/// A thread that has been in a wait for this long sleeps. Shorter ones are often system
/// calls that found everything in memory: they end sooner than the host can act.
const LONG_HOST_WAIT: Duration = Duration::from_micros(20);

#[inline(always)]
fn pack_state(discriminant: u64, core_id: usize) -> u64 {
    discriminant | ((core_id as u64) << 8)
}

#[inline(always)]
fn unpack_state(val: u64) -> (u64, usize) {
    (val & 0xFF, ((val & !HOST_WAIT) >> 8) as usize)
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, serde::Serialize)]
pub enum VcpuState {
    /// vCPU is not active, no core assigned.
    #[default]
    Dormant,
    /// vCPU is active and pinned to the given physical core.
    Active(usize),
    /// A backend wake/grant has been staged for this core but not completed.
    Activating(usize),
    /// vCPU has been asked to park but hasn't acknowledged yet.
    Parking(usize),
    /// vCPU has acknowledged park request and is safely stopped.
    Parked,
    /// vCPU has voluntarily yielded its core.
    Yielded,
    /// The host took the vCPU out of the guest because it did not park in time.
    ///
    /// The thread it was running is frozen with it, along with any lock that
    /// thread holds, so only waking this vCPU lets that work continue.
    Stopped,
    /// The host took the core while the vCPU's thread waited for something on the host,
    /// such as a disk. When the wait is over, the thread changes this to `Stopped`. No
    /// wake is possible before.
    Detached,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum QuiesceReason {
    VoluntaryCede,
    ReclaimAcked,
    HostStopped,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LifecycleOp {
    RequestPark,
    ConfirmPark,
    WakeOnCore(usize),
    CompleteWake,
    Deactivate,
    GuestStatus(ControlStatus),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum GuestStatusAction {
    Continue,
    WaitForWake,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SupersedeParkResult {
    ParkRequestArmed,
    LateParkAckAccepted,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BackendGrantCompletion {
    Active,
    SelfQuiesced,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TransitionError {
    IllegalTransition { from: VcpuState, op: LifecycleOp },
}

impl VcpuState {
    /// Decode from packed AtomicU64 representation.
    fn from_packed(val: u64) -> Self {
        let (disc, core_id) = unpack_state(val);
        match disc {
            STATE_DORMANT => VcpuState::Dormant,
            STATE_ACTIVE => VcpuState::Active(core_id),
            STATE_ACTIVATING => VcpuState::Activating(core_id),
            STATE_PARKING => VcpuState::Parking(core_id),
            STATE_PARKED => VcpuState::Parked,
            STATE_YIELDED => VcpuState::Yielded,
            STATE_STOPPED => VcpuState::Stopped,
            STATE_DETACHED => VcpuState::Detached,
            _ => VcpuState::Dormant, // defensive fallback
        }
    }

    /// Encode to packed AtomicU64 representation.
    fn to_packed(self) -> u64 {
        match self {
            VcpuState::Dormant => pack_state(STATE_DORMANT, 0),
            VcpuState::Active(c) => pack_state(STATE_ACTIVE, c),
            VcpuState::Activating(c) => pack_state(STATE_ACTIVATING, c),
            VcpuState::Parking(c) => pack_state(STATE_PARKING, c),
            VcpuState::Parked => pack_state(STATE_PARKED, 0),
            VcpuState::Yielded => pack_state(STATE_YIELDED, 0),
            VcpuState::Stopped => pack_state(STATE_STOPPED, 0),
            VcpuState::Detached => pack_state(STATE_DETACHED, 0),
        }
    }

    /// The core this vCPU runs on. A vCPU that is asked to park still runs, and
    /// one that is being activated does not run yet.
    fn running_core(self) -> Option<usize> {
        match self {
            VcpuState::Active(core) | VcpuState::Parking(core) => Some(core),
            _ => None,
        }
    }

    pub fn quiesce_reason(self) -> Option<QuiesceReason> {
        match self {
            VcpuState::Parked => Some(QuiesceReason::ReclaimAcked),
            VcpuState::Yielded => Some(QuiesceReason::VoluntaryCede),
            VcpuState::Stopped => Some(QuiesceReason::HostStopped),
            _ => None,
        }
    }

    pub fn needs_explicit_wake(self) -> bool {
        self.quiesce_reason().is_some()
    }

    pub fn is_reclaim_safe_for_transfer(self) -> bool {
        matches!(self.quiesce_reason(), Some(QuiesceReason::ReclaimAcked))
    }

    pub fn is_voluntary_idle(self) -> bool {
        matches!(self.quiesce_reason(), Some(QuiesceReason::VoluntaryCede))
    }
}

/// Lock-free control plane for managing vCPU lifecycle states.
///
/// All methods take `&self` — no Mutex, RwLock, or `&mut self` needed.
/// Per-vCPU state is stored in `AtomicU64` (packed discriminant + core_id).
/// Shared memory reads use volatile reads on the mmap'd control region.
///
/// # Concurrency model
///
/// - **Dataplane thread**: calls `request_park`, `confirm_park`,
///   `activate_on_core`, and reads `core_assignment`/`vcpu_state`/`read_metrics`.
/// - **vCPU threads**: call `handle_io_status` and `handle_mmio_write` in response
///   to guest IO/MMIO VMExits.
///
/// Each vCPU's `AtomicU64` is independent — no cross-vCPU invariants.
/// Shared memory writes (command bytes) are safe because only the dataplane
/// thread writes commands, and each vCPU thread reads its own control block.
pub struct ControlPlane {
    /// Per-vCPU lifecycle state, packed into AtomicU64.
    vcpu_states: Vec<AtomicU64>,
    /// Run time per core, for monitoring. Outlives the VM while a reader has it.
    core_usage: Arc<CoreUsage>,
    /// Host-owned wake completion epoch for each vCPU. Affinity-backed wait
    /// paths only resume guest execution after this advances.
    wake_completions: Vec<AtomicU64>,
    /// Bounded allowance for stale ParkAck statuses that can still arrive
    /// after a wake of a previously parked or stopped vCPU.
    stale_park_status_budget: Vec<AtomicU64>,
    /// Pending Activate commands may be superseded only for vCPUs that are
    /// known to have already reached a coherent FluxOS runtime in this VM
    /// lifetime. Fresh boot/Dormant wakes keep this false.
    activate_supersede_allowed: Vec<AtomicBool>,
    /// Host-side wait surface for affinity-backed explicit-wake waits.
    wake_waiters: Vec<WakeCompletionWaiter>,
    /// Raw pointer to the mmap'd control region in VM memory.
    control_region: *mut u8,
    /// Raw pointer to the host-owned runtime-capacity block in VM memory.
    runtime_capacity_region: *mut RuntimeCapacityBlock,
    /// Raw pointer to the guest-owned packet-timer-deadline block in VM memory.
    packet_timer_deadline_region: *mut PacketTimerDeadline,
    /// Raw pointer to the host-owned runtime-progress block in VM memory.
    runtime_progress_region: *mut RuntimeProgressBlock,
    /// Raw pointer to the host-owned lane-scoped runtime-progress block in VM memory.
    runtime_progress_lane_region: *mut RuntimeProgressLaneBlock,
    /// Raw pointer to the guest-owned sleep deadlines in VM memory.
    sleep_deadlines: *mut SleepDeadlines,
    /// Raw pointer to the shared runtime-yield request block in VM memory.
    runtime_yield_region: *mut RuntimeYieldBlock,
    /// Raw pointer to the guest-owned statistics of the first vCPU in VM memory.
    vcpu_stats: *mut VcpuStats,
    /// The vCPU that got a core last. The planner goes on from there, so that all vCPUs
    /// with waiting threads have a turn.
    last_woken: AtomicUsize,
    /// When that was, as a value of the host's TSC. 0 means never.
    last_woken_at: AtomicU64,
    host_times: Vec<HostTimes>,
    /// The epoch of `host_times`.
    created: Instant,
    /// Number of vCPUs managed.
    num_vcpus: usize,
}

/// When something last happened to a vCPU, in nanoseconds since the control plane was
/// created.
#[derive(Default)]
struct HostTimes {
    /// Its thread began to wait on the host.
    wait_began: AtomicU64,
    /// It was stopped.
    stopped: AtomicU64,
}

struct WakeCompletionWaiter {
    lock: Mutex<()>,
    cvar: Condvar,
}

impl ControlPlane {
    #[allow(clippy::not_unsafe_ptr_arg_deref)]
    pub fn new(num_vcpus: usize, memory_base: *mut u8) -> Self {
        let control_region = unsafe { memory_base.add(CONTROL_PLANE_BASE as usize) };
        let runtime_capacity_region =
            unsafe { memory_base.add(RUNTIME_CAPACITY_BASE as usize) as *mut RuntimeCapacityBlock };
        let packet_timer_deadline_region = unsafe {
            memory_base.add(PACKET_TIMER_DEADLINE_BASE as usize) as *mut PacketTimerDeadline
        };
        let runtime_progress_region =
            unsafe { memory_base.add(RUNTIME_PROGRESS_BASE as usize) as *mut RuntimeProgressBlock };
        let runtime_progress_lane_region = unsafe {
            memory_base.add(RUNTIME_PROGRESS_LANE_BASE as usize) as *mut RuntimeProgressLaneBlock
        };
        let sleep_deadlines =
            unsafe { memory_base.add(SLEEP_DEADLINES_BASE as usize) as *mut SleepDeadlines };
        let runtime_yield_region =
            unsafe { memory_base.add(RUNTIME_YIELD_BASE as usize) as *mut RuntimeYieldBlock };
        let vcpu_stats = unsafe { memory_base.add(VCPU_STATS_BASE as usize) as *mut VcpuStats };

        for i in 0..num_vcpus {
            let block = unsafe {
                &mut *(control_region.add(i * CONTROL_BLOCK_SIZE) as *mut VcpuControlBlock)
            };
            *block = VcpuControlBlock::new(i as u8);
            unsafe { *vcpu_stats.add(i) = VcpuStats::new() };
        }
        unsafe {
            *runtime_capacity_region = RuntimeCapacityBlock::new();
            *packet_timer_deadline_region = PacketTimerDeadline::new();
            *runtime_progress_region = RuntimeProgressBlock::new();
            *runtime_progress_lane_region = RuntimeProgressLaneBlock::new();
            *sleep_deadlines = SleepDeadlines::new();
            *runtime_yield_region = RuntimeYieldBlock::new();
        }

        let vcpu_states: Vec<AtomicU64> = (0..num_vcpus)
            .map(|_| AtomicU64::new(pack_state(STATE_DORMANT, 0)))
            .collect();
        let wake_completions: Vec<AtomicU64> = (0..num_vcpus).map(|_| AtomicU64::new(0)).collect();
        let stale_park_status_budget: Vec<AtomicU64> =
            (0..num_vcpus).map(|_| AtomicU64::new(0)).collect();
        let activate_supersede_allowed: Vec<AtomicBool> =
            (0..num_vcpus).map(|_| AtomicBool::new(false)).collect();
        let wake_waiters: Vec<WakeCompletionWaiter> = (0..num_vcpus)
            .map(|_| WakeCompletionWaiter {
                lock: Mutex::new(()),
                cvar: Condvar::new(),
            })
            .collect();

        Self {
            vcpu_states,
            core_usage: Arc::new(CoreUsage::new()),
            wake_completions,
            stale_park_status_budget,
            activate_supersede_allowed,
            wake_waiters,
            control_region,
            runtime_capacity_region,
            packet_timer_deadline_region,
            runtime_progress_region,
            runtime_progress_lane_region,
            sleep_deadlines,
            runtime_yield_region,
            vcpu_stats,
            last_woken: AtomicUsize::new(num_vcpus.saturating_sub(1)),
            last_woken_at: AtomicU64::new(0),
            host_times: (0..num_vcpus).map(|_| HostTimes::default()).collect(),
            created: Instant::now(),
            num_vcpus,
        }
    }

    /// Create an empty placeholder ControlPlane for the take/replace pattern.
    /// The returned instance must not be used for actual control plane operations.
    pub fn empty() -> Self {
        Self {
            vcpu_states: Vec::new(),
            core_usage: Arc::default(),
            wake_completions: Vec::new(),
            stale_park_status_budget: Vec::new(),
            activate_supersede_allowed: Vec::new(),
            wake_waiters: Vec::new(),
            control_region: std::ptr::null_mut(),
            runtime_capacity_region: std::ptr::null_mut(),
            packet_timer_deadline_region: std::ptr::null_mut(),
            runtime_progress_region: std::ptr::null_mut(),
            runtime_progress_lane_region: std::ptr::null_mut(),
            sleep_deadlines: std::ptr::null_mut(),
            runtime_yield_region: std::ptr::null_mut(),
            vcpu_stats: std::ptr::null_mut(),
            last_woken: AtomicUsize::new(0),
            last_woken_at: AtomicU64::new(0),
            host_times: Vec::new(),
            created: Instant::now(),
            num_vcpus: 0,
        }
    }

    /// Re-initialize per-vCPU control blocks after a destructive memory write
    /// (e.g. ELF load, which zeros `memsz - filesz` and can overlap
    /// `CONTROL_PLANE_BASE` for guest binaries with large BSS sections).
    ///
    /// This rewrites `vcpu_id` and `abi_version` back to their canonical values
    /// while leaving the host-side atomic lifecycle state untouched. Must only
    /// be called before the guest vCPUs begin running.
    pub fn reinit_blocks(&self) {
        if self.control_region.is_null() {
            return;
        }
        for i in 0..self.num_vcpus {
            let block = unsafe {
                &mut *(self.control_region.add(i * CONTROL_BLOCK_SIZE) as *mut VcpuControlBlock)
            };
            *block = VcpuControlBlock::new(i as u8);
            unsafe { *self.vcpu_stats.add(i) = VcpuStats::new() };
        }
        if !self.runtime_capacity_region.is_null() {
            unsafe {
                *self.runtime_capacity_region = RuntimeCapacityBlock::new();
            }
        }
        if !self.packet_timer_deadline_region.is_null() {
            unsafe {
                *self.packet_timer_deadline_region = PacketTimerDeadline::new();
            }
        }
        if !self.runtime_progress_region.is_null() {
            unsafe {
                *self.runtime_progress_region = RuntimeProgressBlock::new();
            }
        }
        if !self.runtime_progress_lane_region.is_null() {
            unsafe {
                *self.runtime_progress_lane_region = RuntimeProgressLaneBlock::new();
            }
        }
        if !self.sleep_deadlines.is_null() {
            unsafe {
                *self.sleep_deadlines = SleepDeadlines::new();
            }
        }
        if !self.runtime_yield_region.is_null() {
            unsafe {
                *self.runtime_yield_region = RuntimeYieldBlock::new();
            }
        }
        self.refresh_runtime_capacity();
    }

    // --- Shared memory access (volatile reads/writes) ---

    #[inline(always)]
    fn get_block(&self, vcpu_id: usize) -> &VcpuControlBlock {
        assert!(vcpu_id < self.num_vcpus);
        let block = unsafe {
            &*(self.control_region.add(vcpu_id * CONTROL_BLOCK_SIZE) as *const VcpuControlBlock)
        };
        assert_eq!(
            block.abi_version, CONTROL_PLANE_ABI_VERSION,
            "control-plane ABI version mismatch for vCPU {vcpu_id}"
        );
        block
    }

    #[inline(always)]
    fn get_runtime_capacity_block(&self) -> &RuntimeCapacityBlock {
        let block = unsafe { &*self.runtime_capacity_region };
        assert_eq!(
            block.abi_version, RUNTIME_CAPACITY_ABI_VERSION,
            "runtime-capacity ABI version mismatch"
        );
        block
    }

    #[inline(always)]
    fn get_packet_timer_deadline_block(&self) -> &PacketTimerDeadline {
        let block = unsafe { &*self.packet_timer_deadline_region };
        assert_eq!(
            block.abi_version, PACKET_TIMER_DEADLINE_ABI_VERSION,
            "packet-timer-deadline ABI version mismatch"
        );
        block
    }

    #[inline(always)]
    fn try_get_packet_timer_deadline_block(&self) -> Option<&PacketTimerDeadline> {
        if self.packet_timer_deadline_region.is_null() {
            return None;
        }
        let block = unsafe { &*self.packet_timer_deadline_region };
        (block.abi_version == PACKET_TIMER_DEADLINE_ABI_VERSION).then_some(block)
    }

    #[inline(always)]
    fn get_runtime_progress_block(&self) -> &RuntimeProgressBlock {
        let block = unsafe { &*self.runtime_progress_region };
        assert_eq!(
            block.abi_version, RUNTIME_PROGRESS_ABI_VERSION,
            "runtime-progress ABI version mismatch"
        );
        block
    }

    #[inline(always)]
    fn try_get_runtime_progress_block(&self) -> Option<&RuntimeProgressBlock> {
        if self.runtime_progress_region.is_null() {
            return None;
        }
        let block = unsafe { &*self.runtime_progress_region };
        (block.abi_version == RUNTIME_PROGRESS_ABI_VERSION).then_some(block)
    }

    #[inline(always)]
    fn get_runtime_progress_lane_block(&self) -> &RuntimeProgressLaneBlock {
        let block = unsafe { &*self.runtime_progress_lane_region };
        assert_eq!(
            block.abi_version, RUNTIME_PROGRESS_LANE_ABI_VERSION,
            "runtime-progress-lane ABI version mismatch"
        );
        block
    }

    #[inline(always)]
    fn try_get_runtime_progress_lane_block(&self) -> Option<&RuntimeProgressLaneBlock> {
        if self.runtime_progress_lane_region.is_null() {
            return None;
        }
        let block = unsafe { &*self.runtime_progress_lane_region };
        (block.abi_version == RUNTIME_PROGRESS_LANE_ABI_VERSION).then_some(block)
    }

    #[inline(always)]
    fn try_get_runtime_yield_block(&self) -> Option<&RuntimeYieldBlock> {
        if self.runtime_yield_region.is_null() {
            return None;
        }
        let block = unsafe { &*self.runtime_yield_region };
        (block.abi_version == RUNTIME_YIELD_ABI_VERSION).then_some(block)
    }

    /// Write a command byte to a vCPU's control block in shared memory.
    ///
    /// SAFETY: Only called by the dataplane thread. Each vCPU has its own
    /// control block at a distinct offset, so no cross-vCPU aliasing.
    #[inline(always)]
    fn write_command(&self, vcpu_id: usize, cmd: ControlCommand) {
        assert!(vcpu_id < self.num_vcpus);
        unsafe {
            let block_ptr =
                self.control_region.add(vcpu_id * CONTROL_BLOCK_SIZE) as *mut VcpuControlBlock;
            VcpuControlBlock::publish_command(block_ptr, cmd);
        }
    }

    #[inline(always)]
    fn write_status(&self, vcpu_id: usize, status: ControlStatus) {
        assert!(vcpu_id < self.num_vcpus);
        unsafe {
            let block_ptr =
                self.control_region.add(vcpu_id * CONTROL_BLOCK_SIZE) as *mut VcpuControlBlock;
            ptr::write_volatile(&raw mut (*block_ptr).status, status as u8);
        }
    }

    fn compute_runtime_capacity_masks(&self) -> (u64, u64) {
        let mut active_mask = 0u64;
        let mut quiesced_mask = 0u64;

        for vcpu_id in 0..self.num_vcpus.min(64) {
            match self.vcpu_state(vcpu_id) {
                VcpuState::Active(_) | VcpuState::Parking(_) => active_mask |= 1u64 << vcpu_id,
                VcpuState::Activating(_) | VcpuState::Detached => {}
                VcpuState::Parked | VcpuState::Yielded | VcpuState::Stopped => {
                    quiesced_mask |= 1u64 << vcpu_id
                }
                VcpuState::Dormant => {}
            }
        }

        (active_mask, quiesced_mask)
    }

    fn refresh_runtime_capacity(&self) {
        if self.runtime_capacity_region.is_null() {
            return;
        }

        let block = self.get_runtime_capacity_block();
        loop {
            let raw_generation = block.raw_generation.load(Ordering::Acquire);
            if RuntimeCapacityBlock::raw_generation_in_progress(raw_generation) {
                std::hint::spin_loop();
                continue;
            }

            let locked_generation = raw_generation.wrapping_add(1);
            match block.raw_generation.compare_exchange(
                raw_generation,
                locked_generation,
                Ordering::AcqRel,
                Ordering::Acquire,
            ) {
                Ok(_) => {
                    // Read the states only now. Another thread can change one and
                    // publish it while this one waits, and masks from before that
                    // would undo its change.
                    let (active_mask, quiesced_mask) = self.compute_runtime_capacity_masks();
                    let previous_active = block.active_mask.load(Ordering::Relaxed);
                    let previous_quiesced = block.quiesced_mask.load(Ordering::Relaxed);

                    if previous_active != active_mask || previous_quiesced != quiesced_mask {
                        compiler_fence(Ordering::Release);
                        block.active_mask.store(active_mask, Ordering::Relaxed);
                        block.quiesced_mask.store(quiesced_mask, Ordering::Relaxed);
                        compiler_fence(Ordering::Release);
                        block
                            .raw_generation
                            .store(raw_generation.wrapping_add(2), Ordering::Release);
                    } else {
                        block
                            .raw_generation
                            .store(raw_generation, Ordering::Release);
                    }
                    return;
                }
                Err(_) => std::hint::spin_loop(),
            }
        }
    }

    fn publish_runtime_progress_locked(block: &RuntimeProgressBlock, source_mask: u64) {
        if source_mask == 0 {
            return;
        }

        loop {
            let raw_generation = block.raw_generation.load(Ordering::Acquire);
            if RuntimeProgressBlock::raw_generation_in_progress(raw_generation) {
                std::hint::spin_loop();
                continue;
            }

            let locked_generation = raw_generation.wrapping_add(1);
            match block.raw_generation.compare_exchange(
                raw_generation,
                locked_generation,
                Ordering::AcqRel,
                Ordering::Acquire,
            ) {
                Ok(_) => {
                    let previous_mask = block.source_mask.load(Ordering::Relaxed);
                    let next_mask = previous_mask | source_mask;

                    compiler_fence(Ordering::Release);
                    block.source_mask.store(next_mask, Ordering::Relaxed);
                    if source_mask & RUNTIME_PROGRESS_SOURCE_PACKET_RX != 0 {
                        block.packet_rx_seq.fetch_add(1, Ordering::Relaxed);
                    }
                    if source_mask & RUNTIME_PROGRESS_SOURCE_PACKET_TX_SPACE != 0 {
                        block.packet_tx_space_seq.fetch_add(1, Ordering::Relaxed);
                    }
                    if source_mask & RUNTIME_PROGRESS_SOURCE_PACKET_TIMER != 0 {
                        block.packet_timer_seq.fetch_add(1, Ordering::Relaxed);
                    }
                    block.publish_count.fetch_add(1, Ordering::Relaxed);
                    compiler_fence(Ordering::Release);

                    block
                        .raw_generation
                        .store(raw_generation.wrapping_add(2), Ordering::Release);
                    return;
                }
                Err(_) => std::hint::spin_loop(),
            }
        }
    }

    fn publish_runtime_progress_lane_locked(
        block: &RuntimeProgressLaneBlock,
        source_mask: u64,
        lane_id: usize,
    ) -> bool {
        if source_mask == 0 || lane_id >= hyperflux_common::RUNTIME_PROGRESS_LANE_COUNT {
            return false;
        }

        loop {
            let raw_generation = block.raw_generation.load(Ordering::Acquire);
            if RuntimeProgressLaneBlock::raw_generation_in_progress(raw_generation) {
                std::hint::spin_loop();
                continue;
            }

            let locked_generation = raw_generation.wrapping_add(1);
            match block.raw_generation.compare_exchange(
                raw_generation,
                locked_generation,
                Ordering::AcqRel,
                Ordering::Acquire,
            ) {
                Ok(_) => {
                    let previous_mask = block.source_mask.load(Ordering::Relaxed);
                    let next_mask = previous_mask | source_mask;
                    let lane_bit = if lane_id < 64 { 1u64 << lane_id } else { 0 };
                    let previous_lane_mask = block.lane_mask.load(Ordering::Relaxed);

                    compiler_fence(Ordering::Release);
                    block.source_mask.store(next_mask, Ordering::Relaxed);
                    block
                        .lane_mask
                        .store(previous_lane_mask | lane_bit, Ordering::Relaxed);
                    let lane = &block.lanes[lane_id];
                    if source_mask & RUNTIME_PROGRESS_SOURCE_PACKET_RX != 0 {
                        lane.packet_rx_seq.fetch_add(1, Ordering::Relaxed);
                    }
                    if source_mask & RUNTIME_PROGRESS_SOURCE_PACKET_TX_SPACE != 0 {
                        lane.packet_tx_space_seq.fetch_add(1, Ordering::Relaxed);
                    }
                    if source_mask & RUNTIME_PROGRESS_SOURCE_PACKET_TIMER != 0 {
                        lane.packet_timer_seq.fetch_add(1, Ordering::Relaxed);
                    }
                    block.publish_count.fetch_add(1, Ordering::Relaxed);
                    compiler_fence(Ordering::Release);

                    block
                        .raw_generation
                        .store(raw_generation.wrapping_add(2), Ordering::Release);
                    return true;
                }
                Err(_) => std::hint::spin_loop(),
            }
        }
    }

    /// Clear an Activate the guest has consumed, unless the host has already
    /// replaced it with a newer command.
    fn clear_activate_command(&self, vcpu_id: usize) {
        assert!(vcpu_id < self.num_vcpus);
        // SAFETY: the byte is inside this vCPU's control block, which lives as
        // long as `self`, and `AtomicU8` has no alignment requirement.
        let command = unsafe {
            let block_ptr =
                self.control_region.add(vcpu_id * CONTROL_BLOCK_SIZE) as *mut VcpuControlBlock;
            AtomicU8::from_ptr(&raw mut (*block_ptr).command)
        };
        let _ = command.compare_exchange(
            ControlCommand::Activate as u8,
            ControlCommand::None as u8,
            Ordering::AcqRel,
            Ordering::Acquire,
        );
    }

    #[cfg(test)]
    fn set_state(&self, vcpu_id: usize, state: VcpuState) {
        self.vcpu_states[vcpu_id].store(state.to_packed(), Ordering::Release);
        self.refresh_runtime_capacity();
    }

    /// Move a vCPU from the state the caller read to `next`.
    ///
    /// The dataplane and the vCPU's own thread both change this state. A plain
    /// store could erase the other side's transition, such as a yield after
    /// which the thread sleeps until it is woken. On failure, read the state
    /// again and decide again.
    fn compare_exchange_state(&self, vcpu_id: usize, current: VcpuState, next: VcpuState) -> bool {
        self.compare_exchange_state_if(vcpu_id, current, next, |_in_host_wait| true)
    }

    /// Like [`Self::compare_exchange_state`], but only if `allowed` accepts whether
    /// the vCPU's thread waits on the host at that moment. The mark itself stays.
    fn compare_exchange_state_if(
        &self,
        vcpu_id: usize,
        current: VcpuState,
        next: VcpuState,
        allowed: impl Fn(bool) -> bool,
    ) -> bool {
        let updated = self.vcpu_states[vcpu_id]
            .try_update(Ordering::AcqRel, Ordering::Acquire, |word| {
                let host_wait = word & HOST_WAIT;
                (VcpuState::from_packed(word) == current && allowed(host_wait != 0))
                    .then(|| next.to_packed() | host_wait)
            })
            .is_ok();
        if updated {
            self.core_usage
                .record(current.running_core(), next.running_core());
            self.refresh_runtime_capacity();
        }
        updated
    }

    /// Wait for something on the host, such as a disk, on the vCPU's own thread.
    ///
    /// The VM keeps the core, but the host can give it to another vCPU meanwhile; see
    /// [`Self::detach_during_host_wait`]. Returns whether the vCPU still has its core.
    /// If not, its thread has to call [`Self::stop_vcpu`] and wait to be woken before it
    /// does anything else: it is on a core of the host now. So `wait` should contain the
    /// system call that can sleep, and not the work before or after it.
    #[must_use]
    pub fn host_wait(&self, vcpu_id: usize, wait: impl FnOnce()) -> bool {
        self.host_times[vcpu_id]
            .wait_began
            .store(self.now(), Ordering::Relaxed);
        let word = &self.vcpu_states[vcpu_id];
        word.fetch_or(HOST_WAIT, Ordering::AcqRel);
        wait();
        let word = word.fetch_and(!HOST_WAIT, Ordering::AcqRel);
        VcpuState::from_packed(word) != VcpuState::Detached
    }

    /// Whether the vCPU's thread sleeps on the host, so that its core is not in use.
    pub fn sleeps_on_host(&self, vcpu_id: usize) -> bool {
        if self.vcpu_states[vcpu_id].load(Ordering::Acquire) & HOST_WAIT == 0 {
            return false;
        }
        // If another wait has begun since, this is the time of that one, so too late.
        let began = self.host_times[vcpu_id].wait_began.load(Ordering::Relaxed);
        self.now().saturating_sub(began) >= LONG_HOST_WAIT.as_nanos() as u64
    }

    /// Take the core from a vCPU whose thread waits on the host.
    ///
    /// Fails if the wait has ended, or if the vCPU is not on `core_id`. On success, the
    /// core is free for another vCPU, and the caller has to move the thread off it.
    pub fn detach_during_host_wait(&self, vcpu_id: usize, core_id: usize) -> bool {
        let current = self.vcpu_state(vcpu_id);
        current.running_core() == Some(core_id)
            && self.compare_exchange_state_if(
                vcpu_id,
                current,
                VcpuState::Detached,
                |in_host_wait| in_host_wait,
            )
    }

    fn now(&self) -> u64 {
        self.created.elapsed().as_nanos() as u64
    }

    fn illegal_transition(from: VcpuState, op: LifecycleOp) -> TransitionError {
        TransitionError::IllegalTransition { from, op }
    }

    fn allow_stale_park_statuses(&self, vcpu_id: usize) {
        // A stopped or superseded park can still surface duplicate ParkAck
        // notifications from the prior epoch. Keep the tolerance bounded so
        // unsolicited park statuses while Active are still rejected.
        const STALE_PARK_STATUS_BUDGET: u64 = 2;
        self.stale_park_status_budget[vcpu_id].store(STALE_PARK_STATUS_BUDGET, Ordering::Release);
    }

    fn allow_activate_supersede(&self, vcpu_id: usize) {
        self.activate_supersede_allowed[vcpu_id].store(true, Ordering::Release);
    }

    fn clear_activate_supersede(&self, vcpu_id: usize) {
        self.activate_supersede_allowed[vcpu_id].store(false, Ordering::Release);
    }

    fn consume_activate_supersede(&self, vcpu_id: usize) -> bool {
        self.activate_supersede_allowed[vcpu_id].swap(false, Ordering::AcqRel)
    }

    fn consume_stale_park_status(&self, vcpu_id: usize) -> bool {
        let budget = &self.stale_park_status_budget[vcpu_id];
        let mut remaining = budget.load(Ordering::Acquire);
        while remaining > 0 {
            match budget.compare_exchange_weak(
                remaining,
                remaining - 1,
                Ordering::AcqRel,
                Ordering::Acquire,
            ) {
                Ok(_) => return true,
                Err(observed) => remaining = observed,
            }
        }
        false
    }

    /// Fails if the vCPU left `Active(core_id)` after the caller read it.
    fn arm_park_request(
        &self,
        vcpu_id: usize,
        core_id: usize,
    ) -> std::result::Result<(), TransitionError> {
        if !self.compare_exchange_state(
            vcpu_id,
            VcpuState::Active(core_id),
            VcpuState::Parking(core_id),
        ) {
            return Err(Self::illegal_transition(
                self.vcpu_state(vcpu_id),
                LifecycleOp::RequestPark,
            ));
        }
        self.clear_activate_supersede(vcpu_id);
        self.write_status(vcpu_id, ControlStatus::Idle);
        self.write_command(vcpu_id, ControlCommand::ParkRequest);
        Ok(())
    }

    /// This VM's run time per core.
    pub fn core_usage(&self) -> &Arc<CoreUsage> {
        &self.core_usage
    }

    // --- Per-vCPU atomic state operations ---

    /// Request a vCPU to park. Transitions Active → Parking.
    pub fn request_park(&self, vcpu_id: usize) {
        if let Err(error) = self.try_request_park(vcpu_id) {
            warn!(vcpu_id, ?error, "park request rejected");
        }
    }

    pub fn try_request_park(&self, vcpu_id: usize) -> std::result::Result<(), TransitionError> {
        match self.vcpu_state(vcpu_id) {
            VcpuState::Active(core_id) => {
                let pending_command = self.check_command(vcpu_id);
                if pending_command == ControlCommand::ParkRequest
                    || (pending_command == ControlCommand::Activate
                        && self.check_status(vcpu_id) != ControlStatus::Running)
                {
                    // Do not overwrite an unconsumed Activate before the guest
                    // publishes Running. A backend wake can make the host state
                    // Active before FluxOS has reached its per-vCPU
                    // scheduler/IDT-ready point. Forced-preempt delivery over
                    // that window can inject into runtime-stack initialization.
                    //
                    // Running is sufficient even if the command byte is still
                    // Activate: FluxOS publishes Running with a fast shared
                    // memory store, so the host may observe runtime readiness
                    // before a VMExit gives it a chance to clear the command.
                    // The narrow supersede API below is only for parked-wake
                    // epochs with explicit stale-status tolerance.
                    return Err(Self::illegal_transition(
                        VcpuState::Active(core_id),
                        LifecycleOp::RequestPark,
                    ));
                }
                self.arm_park_request(vcpu_id, core_id)
            }
            state => Err(Self::illegal_transition(state, LifecycleOp::RequestPark)),
        }
    }

    /// Replace an unconsumed scheduler-owned Activate with a fresh ParkRequest.
    ///
    /// This is deliberately narrower than [`Self::try_request_park`]. Normal
    /// callers must not overwrite an Activate from a fresh boot/Dormant wake
    /// before the guest reaches runtime readiness. The scheduler can use this
    /// method only when a later forced-preempt decision supersedes an Activate
    /// from a known runtime epoch: the wake of a parked, yielded or stopped vCPU.
    pub fn supersede_pending_activate_with_park(
        &self,
        vcpu_id: usize,
    ) -> std::result::Result<SupersedeParkResult, TransitionError> {
        match self.vcpu_state(vcpu_id) {
            VcpuState::Active(core_id)
                if self.check_command(vcpu_id) == ControlCommand::Activate
                    && self.consume_activate_supersede(vcpu_id) =>
            {
                if self.poll_park_status(vcpu_id)
                    && self.compare_exchange_state(
                        vcpu_id,
                        VcpuState::Active(core_id),
                        VcpuState::Parked,
                    )
                {
                    self.write_command(vcpu_id, ControlCommand::None);
                    self.stale_park_status_budget[vcpu_id].store(0, Ordering::Release);
                    return Ok(SupersedeParkResult::LateParkAckAccepted);
                }
                self.arm_park_request(vcpu_id, core_id)?;
                Ok(SupersedeParkResult::ParkRequestArmed)
            }
            state => Err(Self::illegal_transition(state, LifecycleOp::RequestPark)),
        }
    }

    /// Poll the shared-memory status byte for a park ACK.
    ///
    /// Reads from the VcpuControlBlock via volatile read. Lock-free.
    pub fn poll_park_status(&self, vcpu_id: usize) -> bool {
        let status = self.check_status(vcpu_id);
        status == ControlStatus::ParkAck
    }

    /// Finalize a park transition after poll_park_status returned true.
    pub fn confirm_park(&self, vcpu_id: usize) -> std::result::Result<(), TransitionError> {
        loop {
            let current = self.vcpu_state(vcpu_id);
            match current {
                VcpuState::Parking(_) => {
                    if self.compare_exchange_state(vcpu_id, current, VcpuState::Parked) {
                        return Ok(());
                    }
                }
                VcpuState::Parked => return Ok(()),
                state => return Err(Self::illegal_transition(state, LifecycleOp::ConfirmPark)),
            }
        }
    }

    /// Record that a vCPU stands still outside the guest, because its core did not come
    /// back in time or was taken during a wait on the host. Called by the vCPU's own
    /// thread between two `KVM_RUN` calls, so no guest code runs afterwards until it is
    /// woken.
    ///
    /// Fails if the vCPU left its core by itself first.
    pub fn stop_vcpu(&self, vcpu_id: usize) -> bool {
        let current = self.vcpu_state(vcpu_id);
        self.host_times[vcpu_id]
            .stopped
            .store(self.now(), Ordering::Relaxed);
        matches!(
            current,
            VcpuState::Active(_) | VcpuState::Parking(_) | VcpuState::Detached
        ) && self.compare_exchange_state(vcpu_id, current, VcpuState::Stopped)
    }

    /// How long a `Stopped` vCPU has been ready to go on.
    pub fn stopped_for(&self, vcpu_id: usize) -> Duration {
        let stopped = self.host_times[vcpu_id].stopped.load(Ordering::Relaxed);
        Duration::from_nanos(self.now().saturating_sub(stopped))
    }

    /// Activate a vCPU without core tracking.
    pub fn activate(&self, vcpu_id: usize) {
        if let Err(error) = self.publish_wake_on_core(vcpu_id, 0) {
            warn!(vcpu_id, ?error, "activate rejected");
        }
    }

    /// Activate a vCPU and record which physical core it is assigned to.
    pub fn activate_on_core(&self, vcpu_id: usize, core_id: usize) {
        if let Err(error) = self.publish_wake_on_core(vcpu_id, core_id) {
            warn!(vcpu_id, core_id, ?error, "activate_on_core rejected");
        }
    }

    /// Stage a wake transition.
    ///
    /// This moves the lifecycle state into `Activating(core_id)` and writes the
    /// guest-visible activate command, but it does not publish wake completion.
    /// Callers that do not need a staged/actuated split should prefer
    /// `publish_wake_on_core()`.
    pub fn wake_on_core(
        &self,
        vcpu_id: usize,
        core_id: usize,
    ) -> std::result::Result<VcpuState, TransitionError> {
        let previous = self.vcpu_state(vcpu_id);
        match previous {
            VcpuState::Dormant | VcpuState::Parked | VcpuState::Yielded | VcpuState::Stopped => {
                if !self.compare_exchange_state(vcpu_id, previous, VcpuState::Activating(core_id)) {
                    return Err(Self::illegal_transition(
                        self.vcpu_state(vcpu_id),
                        LifecycleOp::WakeOnCore(core_id),
                    ));
                }
                self.last_woken.store(vcpu_id, Ordering::Relaxed);
                self.last_woken_at
                    .store(crate::host_tsc::host_tsc_now(), Ordering::Relaxed);
                self.write_status(vcpu_id, ControlStatus::Idle);
                self.write_command(vcpu_id, ControlCommand::Activate);
                // A stopped guest may have read the park request already and
                // still acknowledge it after this wake.
                if matches!(previous, VcpuState::Parked | VcpuState::Stopped) {
                    self.allow_stale_park_statuses(vcpu_id);
                }
                if previous.needs_explicit_wake() {
                    self.allow_activate_supersede(vcpu_id);
                } else {
                    self.clear_activate_supersede(vcpu_id);
                }
                Ok(previous)
            }
            state => Err(Self::illegal_transition(
                state,
                LifecycleOp::WakeOnCore(core_id),
            )),
        }
    }

    /// Publish a completed wake in one step for callers that do not need to
    /// separate lifecycle staging from backend actuation.
    pub fn publish_wake_on_core(
        &self,
        vcpu_id: usize,
        core_id: usize,
    ) -> std::result::Result<VcpuState, TransitionError> {
        let previous = self.wake_on_core(vcpu_id, core_id)?;
        self.complete_wake(vcpu_id);
        Ok(previous)
    }

    pub fn rollback_wake(&self, vcpu_id: usize, previous: VcpuState, core_id: usize) -> bool {
        let rolled_back =
            self.compare_exchange_state(vcpu_id, VcpuState::Activating(core_id), previous);
        if rolled_back {
            self.clear_activate_supersede(vcpu_id);
            self.write_command(vcpu_id, ControlCommand::None);
        }
        rolled_back
    }

    /// Deactivate a vCPU (transition to Dormant). Only valid from Parked or Yielded.
    pub fn deactivate(&self, vcpu_id: usize) -> bool {
        self.try_deactivate(vcpu_id).is_ok()
    }

    pub fn try_deactivate(&self, vcpu_id: usize) -> std::result::Result<(), TransitionError> {
        match self.vcpu_state(vcpu_id) {
            current @ (VcpuState::Parked | VcpuState::Yielded) => {
                if !self.compare_exchange_state(vcpu_id, current, VcpuState::Dormant) {
                    return Err(Self::illegal_transition(
                        self.vcpu_state(vcpu_id),
                        LifecycleOp::Deactivate,
                    ));
                }
                self.clear_activate_supersede(vcpu_id);
                self.write_command(vcpu_id, ControlCommand::None);
                Ok(())
            }
            state => Err(Self::illegal_transition(state, LifecycleOp::Deactivate)),
        }
    }

    /// Get the physical core assigned to a vCPU, if active, activating, or parking.
    pub fn core_assignment(&self, vcpu_id: usize) -> Option<usize> {
        let val = self.vcpu_states[vcpu_id].load(Ordering::Acquire);
        let (disc, core_id) = unpack_state(val);
        if disc == STATE_ACTIVE || disc == STATE_ACTIVATING || disc == STATE_PARKING {
            Some(core_id)
        } else {
            None
        }
    }

    /// Read metrics from a vCPU's control block using volatile reads.
    ///
    /// The guest runtime writes metrics to the shared VcpuControlBlock, and
    /// the host orchestrator reads them via volatile reads on the mmap'd memory
    /// region.
    ///
    /// Returns the guest-published metrics snapshot for a vCPU.
    pub fn read_metrics_snapshot(&self, vcpu_id: usize) -> VcpuControlMetrics {
        assert!(vcpu_id < self.num_vcpus);
        let block = self.get_block(vcpu_id);
        unsafe {
            VcpuControlMetrics {
                runqueue_depth: ptr::read_volatile(&block.runqueue_depth),
                pinned_depth: ptr::read_volatile(&block.pinned_depth),
                queue_delay_ns: ptr::read_volatile(&block.queue_delay_ns),
                yield_count: ptr::read_volatile(&block.yield_count),
            }
        }
    }

    /// Wake one voluntarily yielded vCPU that still has guest-published
    /// runnable work.
    ///
    /// A yielded vCPU is normally behind an explicit host wake boundary. FluxOS
    /// can still enqueue movable work on that inactive lane so active siblings
    /// may drain it. The direct `Vm::run()` test runner has no Fluxion policy
    /// loop, so this is its bounded progress backstop for the case where the
    /// only available runnable work is stranded behind a voluntary-yield
    /// boundary.
    pub fn wake_runnable_yielded_vcpu(&self) -> Option<usize> {
        for vcpu_id in 0..self.num_vcpus {
            if self.vcpu_state(vcpu_id) != VcpuState::Yielded {
                continue;
            }
            if self.read_metrics_snapshot(vcpu_id).runqueue_depth == 0 {
                continue;
            }
            if self.publish_wake_on_core(vcpu_id, vcpu_id).is_ok() {
                return Some(vcpu_id);
            }
        }
        None
    }

    /// Wake one voluntarily yielded vCPU.
    ///
    /// This is intentionally broader than `wake_runnable_yielded_vcpu()` and
    /// exists for direct unmanaged VM runs that do not have Fluxion's policy
    /// loop. It should only be called after the runner has evidence that an
    /// active vCPU is making no progress, because an actually idle yielded vCPU
    /// will simply re-yield.
    pub fn wake_any_yielded_vcpu(&self) -> Option<usize> {
        for vcpu_id in 0..self.num_vcpus {
            if self.vcpu_state(vcpu_id) != VcpuState::Yielded {
                continue;
            }
            if self.publish_wake_on_core(vcpu_id, vcpu_id).is_ok() {
                return Some(vcpu_id);
            }
        }
        None
    }

    pub fn last_woken(&self) -> usize {
        self.last_woken.load(Ordering::Relaxed)
    }

    pub fn last_woken_at(&self) -> u64 {
        self.last_woken_at.load(Ordering::Relaxed)
    }

    /// What the guest counts and measures for people and tests. Nothing decides by it.
    pub fn vcpu_stats(&self, vcpu_id: usize) -> &VcpuStats {
        assert!(vcpu_id < self.num_vcpus);
        // SAFETY: `new` got the VM's memory, which outlives this control plane, and
        // the guest accesses the block only with atomic operations.
        unsafe { &*self.vcpu_stats.add(vcpu_id) }
    }

    /// Volatile-read the guest-published `oldest_ready_tsc` (raw guest TSC of
    /// the head-of-queue thread) for a vCPU.
    ///
    /// Returns `u64::MAX` sentinel when the vCPU's runqueue is empty. The
    /// host translates this raw guest TSC into a nanosecond queue delay via
    /// [`crate::metrics::vcpu_queue_delay_ns`].
    pub fn read_oldest_ready_tsc(&self, vcpu_id: usize) -> u64 {
        assert!(vcpu_id < self.num_vcpus);
        unsafe { ptr::read_volatile(&self.get_block(vcpu_id).oldest_ready_tsc) }
    }

    /// When this vCPU, if it is inactive, has to run for a thread that sleeps on
    /// it, in guest TSC, or [`hyperflux_common::SLEEP_DEADLINE_NONE`].
    pub fn read_sleep_deadline(&self, vcpu_id: usize) -> u64 {
        assert!(vcpu_id < self.num_vcpus);
        self.sleep_deadlines().get(vcpu_id)
    }

    pub(crate) fn sleep_deadlines(&self) -> &SleepDeadlines {
        assert!(!self.sleep_deadlines.is_null());
        // SAFETY: `new` got the VM's memory, which outlives this control plane, and
        // the guest accesses the block only with atomic operations.
        unsafe { &*self.sleep_deadlines }
    }

    pub fn read_runtime_capacity_snapshot(&self) -> RuntimeCapacitySnapshot {
        self.get_runtime_capacity_block().stable_snapshot()
    }

    pub fn read_packet_timer_deadline_snapshot(&self) -> PacketTimerDeadlineSnapshot {
        self.get_packet_timer_deadline_block().stable_snapshot()
    }

    pub fn try_read_packet_timer_deadline_snapshot(&self) -> Option<PacketTimerDeadlineSnapshot> {
        self.try_get_packet_timer_deadline_block()
            .and_then(PacketTimerDeadline::try_stable_snapshot)
    }

    pub fn read_runtime_progress_snapshot(&self) -> RuntimeProgressSnapshot {
        self.get_runtime_progress_block().stable_snapshot()
    }

    pub fn try_read_runtime_progress_snapshot(&self) -> Option<RuntimeProgressSnapshot> {
        self.try_get_runtime_progress_block()
            .and_then(RuntimeProgressBlock::try_stable_snapshot)
    }

    pub fn read_runtime_progress_lane_snapshot(
        &self,
        lane_id: usize,
    ) -> Option<RuntimeProgressLaneSnapshot> {
        self.get_runtime_progress_lane_block()
            .stable_lane_snapshot(lane_id)
    }

    pub fn try_read_runtime_progress_lane_snapshot(
        &self,
        lane_id: usize,
    ) -> Option<RuntimeProgressLaneSnapshot> {
        self.try_get_runtime_progress_lane_block()
            .and_then(|block| block.try_stable_lane_snapshot(lane_id))
    }

    pub fn publish_runtime_progress(&self, source_mask: u64) {
        if self.runtime_progress_region.is_null() || source_mask == 0 {
            return;
        }
        Self::publish_runtime_progress_locked(self.get_runtime_progress_block(), source_mask);
    }

    pub fn publish_runtime_progress_to_lane(
        &self,
        source_mask: u64,
        lane_id: Option<usize>,
    ) -> bool {
        if source_mask == 0 {
            return false;
        }

        let Some(lane_id) = lane_id else {
            self.publish_runtime_progress(source_mask);
            return false;
        };
        let Some(block) = self.try_get_runtime_progress_lane_block() else {
            self.publish_runtime_progress(source_mask);
            return false;
        };
        if Self::publish_runtime_progress_lane_locked(block, source_mask, lane_id) {
            true
        } else {
            self.publish_runtime_progress(source_mask);
            false
        }
    }

    /// Publish a runtime-yield request for one vCPU lane.
    ///
    /// Returns `Some(true)` when the caller should inject a forced-preempt
    /// interrupt, `Some(false)` when a request for the current guest scheduler
    /// generation is already pending, and `None` for invalid lanes or missing
    /// ABI support.
    pub fn request_runtime_yield(&self, vcpu_id: usize) -> Option<bool> {
        if vcpu_id >= self.num_vcpus {
            return None;
        }
        self.try_get_runtime_yield_block()
            .and_then(|block| block.request_yield_for_lane(vcpu_id))
    }

    pub fn read_runtime_yield_lane_snapshot(
        &self,
        vcpu_id: usize,
    ) -> Option<RuntimeYieldLaneSnapshot> {
        if vcpu_id >= self.num_vcpus {
            return None;
        }
        self.try_get_runtime_yield_block()
            .and_then(|block| block.lane_snapshot(vcpu_id))
    }

    /// Get the number of vCPUs managed by this control plane.
    pub fn num_vcpus(&self) -> usize {
        self.num_vcpus
    }

    /// Get the current state of a vCPU.
    pub fn vcpu_state(&self, vcpu_id: usize) -> VcpuState {
        VcpuState::from_packed(self.vcpu_states[vcpu_id].load(Ordering::Acquire))
    }

    /// Wait for a vCPU to acknowledge a park request, with bounded timeout.
    ///
    /// Returns `true` if park was acknowledged within timeout, `false` if timed out.
    /// The request stays pending after a timeout.
    /// This polls the control block status byte in a tight loop.
    pub fn bounded_wait_park_ack(&self, vcpu_id: usize, timeout: Duration) -> bool {
        let deadline = Instant::now() + timeout;

        loop {
            if self.poll_park_status(vcpu_id) {
                let _ = self.confirm_park(vcpu_id);
                return true;
            }

            if Instant::now() >= deadline {
                return false;
            }

            std::thread::yield_now();
        }
    }

    pub fn check_status(&self, vcpu_id: usize) -> ControlStatus {
        let block = self.get_block(vcpu_id);
        ControlStatus::from(unsafe { ptr::read_volatile(&block.status) })
    }

    pub fn check_command(&self, vcpu_id: usize) -> ControlCommand {
        let block = self.get_block(vcpu_id);
        ControlCommand::from(unsafe { ptr::read_volatile(&block.command) })
    }

    pub fn check_parked(&self, vcpu_id: usize) -> bool {
        let val = self.vcpu_states[vcpu_id].load(Ordering::Acquire);
        let (disc, _) = unpack_state(val);
        disc == STATE_PARKED
    }

    pub fn check_yielded(&self, vcpu_id: usize) -> bool {
        let val = self.vcpu_states[vcpu_id].load(Ordering::Acquire);
        let (disc, _) = unpack_state(val);
        disc == STATE_YIELDED
    }

    pub fn should_wait_for_wake(&self, vcpu_id: usize) -> bool {
        self.needs_explicit_wake(vcpu_id)
    }

    pub fn quiesce_reason(&self, vcpu_id: usize) -> Option<QuiesceReason> {
        self.vcpu_state(vcpu_id).quiesce_reason()
    }

    pub fn needs_explicit_wake(&self, vcpu_id: usize) -> bool {
        self.vcpu_state(vcpu_id).needs_explicit_wake()
    }

    pub fn is_reclaim_safe_for_transfer(&self, vcpu_id: usize) -> bool {
        self.vcpu_state(vcpu_id).is_reclaim_safe_for_transfer()
    }

    pub fn is_voluntary_idle(&self, vcpu_id: usize) -> bool {
        self.vcpu_state(vcpu_id).is_voluntary_idle()
    }

    pub fn wake_completion_seq(&self, vcpu_id: usize) -> u64 {
        self.wake_completions[vcpu_id].load(Ordering::Acquire)
    }

    fn signal_wake_completed(&self, vcpu_id: usize) {
        self.wake_completions[vcpu_id].fetch_add(1, Ordering::AcqRel);
        if let Some(waiter) = self.wake_waiters.get(vcpu_id) {
            waiter.cvar.notify_all();
        }
    }

    pub fn complete_wake(&self, vcpu_id: usize) {
        if let current @ VcpuState::Activating(core_id) = self.vcpu_state(vcpu_id) {
            self.compare_exchange_state(vcpu_id, current, VcpuState::Active(core_id));
        }
        self.signal_wake_completed(vcpu_id);
    }

    pub fn complete_backend_wake(&self, vcpu_id: usize) -> bool {
        let VcpuState::Activating(core_id) = self.vcpu_state(vcpu_id) else {
            return false;
        };
        if self.compare_exchange_state(
            vcpu_id,
            VcpuState::Activating(core_id),
            VcpuState::Active(core_id),
        ) {
            self.signal_wake_completed(vcpu_id);
            return true;
        }
        false
    }

    pub fn complete_backend_grant_on_core(&self, vcpu_id: usize, core_id: usize) -> bool {
        matches!(
            self.complete_backend_grant_on_core_result(vcpu_id, core_id),
            Some(BackendGrantCompletion::Active)
        )
    }

    /// Complete a backend grant on the actual core reported by the backend.
    ///
    /// kFlux completion means the backend handoff reached a terminal state, not
    /// necessarily that the vCPU is still running by the time Fluxion observes it.
    /// Under short LC bursts a vCPU can consume the grant, process work, and cede
    /// again before the dataplane poll catches up. Treat that as a successful
    /// self-quiesced grant instead of republishing another Activate over the
    /// quiesce boundary.
    pub fn complete_backend_grant_on_core_result(
        &self,
        vcpu_id: usize,
        core_id: usize,
    ) -> Option<BackendGrantCompletion> {
        loop {
            match self.vcpu_state(vcpu_id) {
                VcpuState::Active(_) | VcpuState::Activating(_) => {
                    return self
                        .complete_staged_backend_grant_on_core(vcpu_id, core_id)
                        .then_some(BackendGrantCompletion::Active);
                }
                current @ (VcpuState::Parked | VcpuState::Yielded) => {
                    if self.check_status(vcpu_id) == ControlStatus::Running {
                        if !self.compare_exchange_state(
                            vcpu_id,
                            current,
                            VcpuState::Active(core_id),
                        ) {
                            continue;
                        }
                        self.clear_activate_supersede(vcpu_id);
                        self.clear_activate_command(vcpu_id);
                        self.signal_wake_completed(vcpu_id);
                        return Some(BackendGrantCompletion::Active);
                    }
                    return Some(BackendGrantCompletion::SelfQuiesced);
                }
                VcpuState::Stopped => return Some(BackendGrantCompletion::SelfQuiesced),
                VcpuState::Dormant | VcpuState::Parking(_) | VcpuState::Detached => return None,
            }
        }
    }

    fn complete_staged_backend_grant_on_core(&self, vcpu_id: usize, core_id: usize) -> bool {
        loop {
            match self.vcpu_state(vcpu_id) {
                current @ VcpuState::Active(active_core_id) => {
                    if active_core_id == core_id
                        || self.compare_exchange_state(vcpu_id, current, VcpuState::Active(core_id))
                    {
                        return true;
                    }
                }
                VcpuState::Activating(staged_core_id) => {
                    if self.compare_exchange_state(
                        vcpu_id,
                        VcpuState::Activating(staged_core_id),
                        VcpuState::Active(core_id),
                    ) {
                        self.signal_wake_completed(vcpu_id);
                        return true;
                    }
                }
                VcpuState::Parked
                | VcpuState::Yielded
                | VcpuState::Stopped
                | VcpuState::Dormant
                | VcpuState::Parking(_)
                | VcpuState::Detached => {
                    return false;
                }
            }
        }
    }

    /// Resume a vCPU that just voluntarily yielded without waiting for an
    /// external backend grant.
    ///
    /// This is used only by a same-core Packet fast path where the host vCPU
    /// thread is still running on its previously assigned core and can prove
    /// there is Packet runtime work available before entering the explicit
    /// wake wait. It preserves the normal wake-completion sequence so the
    /// vCPU thread leaves the same boundary as an ordinary host wake.
    pub fn resume_yielded_on_core(&self, vcpu_id: usize, core_id: usize) -> bool {
        if self.vcpu_state(vcpu_id) != VcpuState::Yielded {
            return false;
        }
        self.wake_on_core(vcpu_id, core_id).is_ok() && self.complete_backend_wake(vcpu_id)
    }

    /// Reconcile a backend grant already delivered to this vCPU thread.
    ///
    /// This is narrower than dataplane-side grant polling. When kFlux returns
    /// `CoreGranted` from the vCPU thread's explicit park/yield wait, the
    /// backend has already assigned a physical core to the waiting thread. The
    /// guest may still publish `Yield` or `ParkAck` because it cannot observe
    /// `Activate` until this path re-enters the guest, so a self-quiesced state
    /// is not a terminal success here.
    pub fn complete_explicit_backend_grant_on_core(&self, vcpu_id: usize, core_id: usize) -> bool {
        if self.complete_backend_grant_on_core(vcpu_id, core_id) {
            return true;
        }
        // The dataplane can see the grant first, and even ask for the core back
        // before this thread returns. The guest then runs and takes the request.
        if matches!(
            self.vcpu_state(vcpu_id),
            VcpuState::Active(granted) | VcpuState::Parking(granted) if granted == core_id
        ) {
            return true;
        }
        if !self.needs_explicit_wake(vcpu_id) {
            return false;
        }
        self.wake_on_core(vcpu_id, core_id).is_ok() && self.complete_backend_wake(vcpu_id)
    }

    /// Block the caller while this vCPU remains in the explicit wait-for-wake
    /// boundary until the host publishes a completed wake. Returns `true` if a
    /// wake completion was observed and `false` if the caller requested an
    /// early stop.
    pub fn wait_for_wake_completion<F>(
        &self,
        vcpu_id: usize,
        observed_seq: u64,
        mut should_stop: F,
    ) -> bool
    where
        F: FnMut() -> bool,
    {
        let waiter = &self.wake_waiters[vcpu_id];
        let mut guard = waiter.lock.lock().expect("wake waiter mutex poisoned");
        loop {
            if self.wake_completion_seq(vcpu_id) != observed_seq {
                return true;
            }
            if should_stop() {
                return false;
            }
            let (next_guard, _) = waiter
                .cvar
                .wait_timeout(guard, Duration::from_micros(200))
                .expect("wake waiter mutex poisoned during wait");
            guard = next_guard;
        }
    }

    /// Alias for `vcpu_state()` — prefer `vcpu_state()` in new code.
    #[inline]
    pub fn state(&self, vcpu_id: usize) -> VcpuState {
        self.vcpu_state(vcpu_id)
    }

    /// Handle a status update from a vCPU thread (IO port path).
    ///
    /// Called by vCPU threads when the guest writes to the control port.
    /// Uses atomic load/store — no lock needed.
    pub fn handle_io_status(&self, vcpu_id: usize, status_byte: u8) -> GuestStatusAction {
        if vcpu_id >= self.num_vcpus {
            return GuestStatusAction::Continue;
        }

        let status = ControlStatus::from(status_byte);
        match self.handle_guest_status(vcpu_id, status) {
            Ok(action) => action,
            Err(error) => {
                warn!(vcpu_id, ?status, ?error, "guest status rejected");
                GuestStatusAction::Continue
            }
        }
    }

    pub fn handle_guest_status(
        &self,
        vcpu_id: usize,
        status: ControlStatus,
    ) -> std::result::Result<GuestStatusAction, TransitionError> {
        let signal = status.guest_signal();
        loop {
            let current = self.vcpu_state(vcpu_id);
            match (current, signal) {
                (_, GuestSignal::Idle) => return Ok(GuestStatusAction::Continue),
                (VcpuState::Active(_), GuestSignal::Running) => {
                    if self.check_command(vcpu_id) == ControlCommand::Activate {
                        self.clear_activate_supersede(vcpu_id);
                        self.clear_activate_command(vcpu_id);
                    }
                    return Ok(GuestStatusAction::Continue);
                }
                (VcpuState::Activating(core_id), GuestSignal::Running) => {
                    if self.compare_exchange_state(vcpu_id, current, VcpuState::Active(core_id)) {
                        self.clear_activate_supersede(vcpu_id);
                        self.clear_activate_command(vcpu_id);
                        self.complete_wake(vcpu_id);
                        return Ok(GuestStatusAction::Continue);
                    }
                }
                (VcpuState::Parking(_), GuestSignal::Running) => {
                    return Ok(GuestStatusAction::Continue);
                }
                (_, GuestSignal::ReclaimAck) => return self.handle_reclaim_ack(vcpu_id, current),
                // The host asked for a park first. The guest re-enters, finds
                // the request and acknowledges it.
                (VcpuState::Parking(_), GuestSignal::VoluntaryCede) => {
                    return Ok(GuestStatusAction::Continue);
                }
                (VcpuState::Active(_), GuestSignal::VoluntaryCede)
                    if self.check_command(vcpu_id) == ControlCommand::Activate =>
                {
                    return Ok(GuestStatusAction::Continue);
                }
                (VcpuState::Activating(_), GuestSignal::VoluntaryCede)
                    if self.check_command(vcpu_id) == ControlCommand::Activate =>
                {
                    return Ok(GuestStatusAction::WaitForWake);
                }
                // No command is pending here. Clearing one after the state
                // change could erase the Activate of a wake that follows it.
                (VcpuState::Active(_) | VcpuState::Activating(_), GuestSignal::VoluntaryCede) => {
                    if self.compare_exchange_state(vcpu_id, current, VcpuState::Yielded) {
                        return Ok(GuestStatusAction::WaitForWake);
                    }
                }
                (VcpuState::Yielded, GuestSignal::VoluntaryCede) => {
                    return Ok(GuestStatusAction::WaitForWake);
                }
                (state, _) => {
                    return Err(Self::illegal_transition(
                        state,
                        LifecycleOp::GuestStatus(status),
                    ));
                }
            }
        }
    }

    // `observed` can be stale: the dataplane may confirm the shared ParkAck
    // and publish a new wake before the vCPU thread handles the matching PIO.
    fn handle_reclaim_ack(
        &self,
        vcpu_id: usize,
        mut observed: VcpuState,
    ) -> std::result::Result<GuestStatusAction, TransitionError> {
        // FluxOS consumes ParkRequest before publishing ParkAck. A delayed
        // host command clear here could erase a new wake.
        loop {
            match observed {
                VcpuState::Parking(_) => {
                    if !self.compare_exchange_state(vcpu_id, observed, VcpuState::Parked) {
                        observed = self.vcpu_state(vcpu_id);
                        continue;
                    }
                    return Ok(GuestStatusAction::WaitForWake);
                }
                // Neither a duplicate ACK nor an ACK racing wake publication
                // may revert the state or clear a newer Activate command.
                // Activating precedes the command store in wake_on_core.
                VcpuState::Parked | VcpuState::Activating(_) => {
                    return Ok(GuestStatusAction::WaitForWake);
                }
                VcpuState::Active(_) if self.consume_stale_park_status(vcpu_id) => {
                    return Ok(GuestStatusAction::Continue);
                }
                state => {
                    return Err(Self::illegal_transition(
                        state,
                        LifecycleOp::GuestStatus(ControlStatus::ParkAck),
                    ));
                }
            }
        }
    }

    /// Handle an MMIO write from a vCPU thread.
    ///
    /// Called by vCPU threads on MMIO VMExits to the control plane region.
    /// Uses atomic load/store — no lock needed.
    pub fn handle_mmio_write(&self, addr: u64, data: &[u8]) {
        if addr < CONTROL_PLANE_BASE {
            return;
        }

        let offset = (addr - CONTROL_PLANE_BASE) as usize;
        let vcpu_id = offset / CONTROL_BLOCK_SIZE;

        if vcpu_id >= self.num_vcpus {
            return;
        }

        let field_offset = offset % CONTROL_BLOCK_SIZE;

        if field_offset == 1 && !data.is_empty() {
            // Status byte write — delegate to handle_io_status
            self.handle_io_status(vcpu_id, data[0]);
        }
    }

    pub fn handle_mmio_read(&self, addr: u64) -> Vec<u8> {
        if addr < CONTROL_PLANE_BASE {
            return vec![0];
        }

        let offset = (addr - CONTROL_PLANE_BASE) as usize;
        let vcpu_id = offset / CONTROL_BLOCK_SIZE;

        if vcpu_id >= self.num_vcpus {
            return vec![0];
        }

        let field_offset = offset % CONTROL_BLOCK_SIZE;

        if field_offset == 0 {
            let block = self.get_block(vcpu_id);
            vec![unsafe { ptr::read_volatile(&block.command) }]
        } else {
            vec![0]
        }
    }
}

// SAFETY: ControlPlane uses AtomicU64 for per-vCPU state (inherently Sync)
// and raw pointers to mmap'd memory (volatile reads/writes, no Rust aliasing).
unsafe impl Send for ControlPlane {}
unsafe impl Sync for ControlPlane {}

#[cfg(test)]
mod tests {
    use super::*;
    use std::alloc::{Layout, alloc_zeroed, dealloc};

    fn write_guest_status(cp: &ControlPlane, vcpu_id: usize, status: ControlStatus) {
        unsafe {
            let block_ptr =
                cp.control_region.add(vcpu_id * CONTROL_BLOCK_SIZE) as *mut VcpuControlBlock;
            std::ptr::write_volatile(std::ptr::addr_of_mut!((*block_ptr).status), status as u8);
        }
    }

    fn write_abi_version(cp: &ControlPlane, vcpu_id: usize, abi_version: u32) {
        unsafe {
            let block_ptr =
                cp.control_region.add(vcpu_id * CONTROL_BLOCK_SIZE) as *mut VcpuControlBlock;
            std::ptr::write_volatile(
                std::ptr::addr_of_mut!((*block_ptr).abi_version),
                abi_version,
            );
        }
    }

    fn write_runqueue_depth(cp: &ControlPlane, vcpu_id: usize, depth: u32) {
        unsafe {
            let block_ptr =
                cp.control_region.add(vcpu_id * CONTROL_BLOCK_SIZE) as *mut VcpuControlBlock;
            std::ptr::write_volatile(std::ptr::addr_of_mut!((*block_ptr).runqueue_depth), depth);
        }
    }

    fn runtime_capacity(cp: &ControlPlane) -> RuntimeCapacitySnapshot {
        cp.read_runtime_capacity_snapshot()
    }

    fn packet_timer_deadline(cp: &ControlPlane) -> PacketTimerDeadlineSnapshot {
        cp.read_packet_timer_deadline_snapshot()
    }

    fn runtime_progress(cp: &ControlPlane) -> RuntimeProgressSnapshot {
        cp.read_runtime_progress_snapshot()
    }

    fn runtime_progress_lane(
        cp: &ControlPlane,
        lane_id: usize,
    ) -> Option<RuntimeProgressLaneSnapshot> {
        cp.read_runtime_progress_lane_snapshot(lane_id)
    }

    struct AlignedMemory {
        ptr: *mut u8,
        layout: Layout,
    }

    impl AlignedMemory {
        fn new(size: usize) -> Self {
            let layout = Layout::from_size_align(size, 64).unwrap();
            let ptr = unsafe { alloc_zeroed(layout) };
            Self { ptr, layout }
        }

        fn as_mut_ptr(&mut self) -> *mut u8 {
            self.ptr
        }
    }

    impl Drop for AlignedMemory {
        fn drop(&mut self) {
            unsafe { dealloc(self.ptr, self.layout) };
        }
    }

    #[test]
    fn test_control_plane_init() {
        let mut memory = AlignedMemory::new(0x100000);
        let cp = ControlPlane::new(2, memory.as_mut_ptr());

        assert_eq!(cp.state(0), VcpuState::Dormant);
        assert_eq!(cp.state(1), VcpuState::Dormant);
        assert_eq!(runtime_capacity(&cp), RuntimeCapacitySnapshot::default());
        assert_eq!(
            packet_timer_deadline(&cp),
            PacketTimerDeadlineSnapshot::default()
        );
        assert_eq!(runtime_progress(&cp), RuntimeProgressSnapshot::default());
        assert_eq!(
            runtime_progress_lane(&cp, 0),
            Some(RuntimeProgressLaneSnapshot::default())
        );
        unsafe {
            assert_eq!(
                (*cp.runtime_yield_region).abi_version,
                RUNTIME_YIELD_ABI_VERSION
            );
        }
    }

    #[test]
    fn test_runtime_yield_request_suppresses_duplicate_generation() {
        let mut memory = AlignedMemory::new(0x100000);
        let cp = ControlPlane::new(2, memory.as_mut_ptr());
        let block = unsafe { &*cp.runtime_yield_region };

        assert!(block.publish_running_generation(1, 9, 100));
        assert_eq!(cp.request_runtime_yield(1), Some(true));
        assert_eq!(cp.request_runtime_yield(1), Some(false));

        assert!(block.publish_running_generation(1, 10, 200));
        assert_eq!(cp.request_runtime_yield(1), Some(true));
        assert_eq!(cp.request_runtime_yield(2), None);
    }

    #[test]
    fn test_runtime_yield_lane_snapshot_tracks_runner_state() {
        let mut memory = AlignedMemory::new(0x100000);
        let cp = ControlPlane::new(2, memory.as_mut_ptr());
        let block = unsafe { &*cp.runtime_yield_region };

        assert!(block.publish_scheduler_generation(1, 11));
        let idle = cp.read_runtime_yield_lane_snapshot(1).unwrap();
        assert_eq!(idle.scheduler_generation, 11);
        assert!(!idle.is_running());

        assert!(block.publish_running_generation(1, 12, 9_000));
        let running = cp.read_runtime_yield_lane_snapshot(1).unwrap();
        assert_eq!(running.scheduler_generation, 12);
        assert_eq!(running.current_run_start_tsc, 9_000);
        assert!(running.is_running());
        assert_eq!(cp.read_runtime_yield_lane_snapshot(2), None);
    }

    #[test]
    fn test_runtime_yield_request_ignores_version_mismatch() {
        let mut memory = AlignedMemory::new(0x100000);
        let cp = ControlPlane::new(1, memory.as_mut_ptr());
        unsafe {
            (*cp.runtime_yield_region).abi_version = RUNTIME_YIELD_ABI_VERSION + 1;
        }

        assert_eq!(cp.request_runtime_yield(0), None);
    }

    #[test]
    fn test_runtime_capacity_snapshot_tracks_yield_and_wake() {
        let mut memory = AlignedMemory::new(0x100000);
        let cp = ControlPlane::new(1, memory.as_mut_ptr());

        cp.activate_on_core(0, 0);
        assert_eq!(
            runtime_capacity(&cp),
            RuntimeCapacitySnapshot {
                active_mask: 0b1,
                quiesced_mask: 0,
                generation: 1,
            }
        );
        cp.handle_guest_status(0, ControlStatus::Running)
            .expect("running status should clear the activate command");

        cp.handle_guest_status(0, ControlStatus::Yield)
            .expect("yield status should succeed");
        assert_eq!(
            runtime_capacity(&cp),
            RuntimeCapacitySnapshot {
                active_mask: 0,
                quiesced_mask: 0b1,
                generation: 2,
            }
        );

        cp.publish_wake_on_core(0, 0)
            .expect("wake from yielded should succeed");
        assert_eq!(
            runtime_capacity(&cp),
            RuntimeCapacitySnapshot {
                active_mask: 0b1,
                quiesced_mask: 0,
                generation: 4,
            }
        );
        cp.handle_guest_status(0, ControlStatus::Running)
            .expect("running status should clear the wake command");
    }

    #[test]
    fn test_wake_runnable_yielded_vcpu_ignores_empty_yield() {
        let mut memory = AlignedMemory::new(0x100000);
        let cp = ControlPlane::new(1, memory.as_mut_ptr());

        cp.activate_on_core(0, 0);
        cp.handle_guest_status(0, ControlStatus::Running)
            .expect("running status should clear the wake command");
        cp.handle_guest_status(0, ControlStatus::Yield)
            .expect("yield status should succeed");

        assert_eq!(cp.wake_runnable_yielded_vcpu(), None);
        assert_eq!(cp.vcpu_state(0), VcpuState::Yielded);
    }

    #[test]
    fn test_wake_runnable_yielded_vcpu_publishes_explicit_wake() {
        let mut memory = AlignedMemory::new(0x100000);
        let cp = ControlPlane::new(2, memory.as_mut_ptr());

        cp.activate_on_core(0, 0);
        cp.handle_guest_status(0, ControlStatus::Running)
            .expect("running status should clear the first wake command");
        cp.activate_on_core(1, 1);
        cp.handle_guest_status(1, ControlStatus::Running)
            .expect("running status should clear the second wake command");
        cp.handle_guest_status(1, ControlStatus::Yield)
            .expect("yield status should succeed");
        let observed_seq = cp.wake_completion_seq(1);
        write_runqueue_depth(&cp, 1, 3);

        assert_eq!(cp.wake_runnable_yielded_vcpu(), Some(1));
        assert_eq!(cp.vcpu_state(1), VcpuState::Active(1));
        assert_ne!(cp.wake_completion_seq(1), observed_seq);
        assert_eq!(
            runtime_capacity(&cp),
            RuntimeCapacitySnapshot {
                active_mask: 0b11,
                quiesced_mask: 0,
                generation: 5,
            }
        );
    }

    #[test]
    fn test_wake_any_yielded_vcpu_is_explicit_runner_backstop() {
        let mut memory = AlignedMemory::new(0x100000);
        let cp = ControlPlane::new(2, memory.as_mut_ptr());

        cp.activate_on_core(0, 0);
        cp.handle_guest_status(0, ControlStatus::Running)
            .expect("running status should clear the first wake command");
        cp.activate_on_core(1, 1);
        cp.handle_guest_status(1, ControlStatus::Running)
            .expect("running status should clear the second wake command");
        cp.handle_guest_status(1, ControlStatus::Yield)
            .expect("yield status should succeed");

        assert_eq!(cp.read_metrics_snapshot(1).runqueue_depth, 0);
        assert_eq!(cp.wake_any_yielded_vcpu(), Some(1));
        assert_eq!(cp.vcpu_state(1), VcpuState::Active(1));
    }

    /// The dataplane and the vCPU threads publish the masks at the same time. A guest
    /// vCPU that finds itself missing from the active mask takes no work from others.
    #[test]
    fn test_runtime_capacity_keeps_changes_published_at_the_same_time() {
        const VCPUS: usize = 4;
        const ROUNDS: usize = 20_000;

        let mut memory = AlignedMemory::new(0x100000);
        let cp = ControlPlane::new(VCPUS, memory.as_mut_ptr());
        let start = std::sync::Barrier::new(VCPUS);

        std::thread::scope(|scope| {
            for vcpu_id in 0..VCPUS {
                let (cp, start) = (&cp, &start);
                scope.spawn(move || {
                    let bit = 1u64 << vcpu_id;
                    start.wait();
                    for round in 0..ROUNDS {
                        cp.publish_wake_on_core(vcpu_id, vcpu_id).expect("wake");
                        cp.handle_guest_status(vcpu_id, ControlStatus::Running)
                            .expect("running");
                        let masks = runtime_capacity(cp);
                        assert_ne!(masks.active_mask & bit, 0, "wake {round} got lost");

                        cp.handle_guest_status(vcpu_id, ControlStatus::Yield)
                            .expect("yield");
                        let masks = runtime_capacity(cp);
                        assert_eq!(masks.active_mask & bit, 0, "yield {round} got lost");
                        assert_ne!(masks.quiesced_mask & bit, 0, "yield {round} got lost");
                    }
                });
            }
        });
    }

    #[test]
    fn test_runtime_capacity_excludes_activation_until_backend_completion() {
        let mut memory = AlignedMemory::new(0x100000);
        let cp = ControlPlane::new(1, memory.as_mut_ptr());

        cp.activate_on_core(0, 0);
        cp.handle_guest_status(0, ControlStatus::Running)
            .expect("guest should report running after activation");
        cp.handle_guest_status(0, ControlStatus::Yield)
            .expect("yield status should succeed");

        cp.wake_on_core(0, 0).expect("stage backend wake");
        assert_eq!(cp.state(0), VcpuState::Activating(0));
        assert_eq!(
            runtime_capacity(&cp),
            RuntimeCapacitySnapshot {
                active_mask: 0,
                quiesced_mask: 0,
                generation: 3,
            }
        );

        assert!(cp.complete_backend_wake(0));
        assert_eq!(
            runtime_capacity(&cp),
            RuntimeCapacitySnapshot {
                active_mask: 0b1,
                quiesced_mask: 0,
                generation: 4,
            }
        );
    }

    #[test]
    fn test_packet_timer_deadline_snapshot_reads_guest_publication() {
        let mut memory = AlignedMemory::new(0x100000);
        let cp = ControlPlane::new(1, memory.as_mut_ptr());
        let block = unsafe { &*cp.packet_timer_deadline_region };

        block.raw_generation.store(
            PacketTimerDeadline::encode_generation(4, true),
            Ordering::Release,
        );
        block
            .next_deadline_guest_tsc
            .store(55_000, Ordering::Relaxed);
        block.armed_count.store(6, Ordering::Relaxed);
        block.fired_count.store(2, Ordering::Relaxed);
        block.cleared_count.store(1, Ordering::Relaxed);
        block.raw_generation.store(
            PacketTimerDeadline::encode_generation(4, false),
            Ordering::Release,
        );

        assert_eq!(
            packet_timer_deadline(&cp),
            PacketTimerDeadlineSnapshot {
                next_deadline_guest_tsc: 55_000,
                armed_count: 6,
                fired_count: 2,
                cleared_count: 1,
                generation: 4,
            }
        );
    }

    #[test]
    fn test_packet_timer_deadline_try_read_ignores_version_mismatch() {
        let mut memory = AlignedMemory::new(0x100000);
        let cp = ControlPlane::new(1, memory.as_mut_ptr());
        unsafe {
            (*cp.packet_timer_deadline_region).abi_version = PACKET_TIMER_DEADLINE_ABI_VERSION + 1;
        }

        assert_eq!(cp.try_read_packet_timer_deadline_snapshot(), None);
    }

    #[test]
    fn test_packet_timer_deadline_try_read_returns_none_while_guest_writer_active() {
        let mut memory = AlignedMemory::new(0x100000);
        let cp = ControlPlane::new(1, memory.as_mut_ptr());
        unsafe {
            (*cp.packet_timer_deadline_region).raw_generation.store(
                PacketTimerDeadline::encode_generation(5, true),
                Ordering::Release,
            );
        }

        assert_eq!(cp.try_read_packet_timer_deadline_snapshot(), None);
    }

    #[test]
    fn test_runtime_progress_publish_updates_source_sequences() {
        let mut memory = AlignedMemory::new(0x100000);
        let cp = ControlPlane::new(1, memory.as_mut_ptr());

        cp.publish_runtime_progress(
            hyperflux_common::RUNTIME_PROGRESS_SOURCE_PACKET_RX
                | hyperflux_common::RUNTIME_PROGRESS_SOURCE_PACKET_TIMER,
        );
        cp.publish_runtime_progress(hyperflux_common::RUNTIME_PROGRESS_SOURCE_PACKET_TX_SPACE);
        cp.publish_runtime_progress(0);

        assert_eq!(
            runtime_progress(&cp),
            RuntimeProgressSnapshot {
                source_mask: hyperflux_common::RUNTIME_PROGRESS_SOURCE_PACKET_RX
                    | hyperflux_common::RUNTIME_PROGRESS_SOURCE_PACKET_TX_SPACE
                    | hyperflux_common::RUNTIME_PROGRESS_SOURCE_PACKET_TIMER,
                packet_rx_seq: 1,
                packet_tx_space_seq: 1,
                packet_timer_seq: 1,
                publish_count: 2,
                generation: 2,
            }
        );
    }

    #[test]
    fn test_runtime_progress_lane_publish_updates_only_target_lane() {
        let mut memory = AlignedMemory::new(0x100000);
        let cp = ControlPlane::new(4, memory.as_mut_ptr());

        assert!(cp.publish_runtime_progress_to_lane(
            hyperflux_common::RUNTIME_PROGRESS_SOURCE_PACKET_RX
                | hyperflux_common::RUNTIME_PROGRESS_SOURCE_PACKET_TX_SPACE,
            Some(2),
        ));
        assert!(!cp.publish_runtime_progress_to_lane(
            hyperflux_common::RUNTIME_PROGRESS_SOURCE_PACKET_TIMER,
            Some(hyperflux_common::RUNTIME_PROGRESS_LANE_COUNT),
        ));

        assert_eq!(
            runtime_progress(&cp),
            RuntimeProgressSnapshot {
                source_mask: hyperflux_common::RUNTIME_PROGRESS_SOURCE_PACKET_TIMER,
                packet_rx_seq: 0,
                packet_tx_space_seq: 0,
                packet_timer_seq: 1,
                publish_count: 1,
                generation: 1,
            }
        );
        assert_eq!(
            runtime_progress_lane(&cp, 2),
            Some(RuntimeProgressLaneSnapshot {
                packet_rx_seq: 1,
                packet_tx_space_seq: 1,
                packet_timer_seq: 0,
                publish_count: 1,
                generation: 1,
            })
        );
        assert_eq!(
            runtime_progress_lane(&cp, 1),
            Some(RuntimeProgressLaneSnapshot {
                publish_count: 1,
                generation: 1,
                ..RuntimeProgressLaneSnapshot::default()
            })
        );
    }

    #[test]
    fn test_runtime_progress_try_read_ignores_version_mismatch() {
        let mut memory = AlignedMemory::new(0x100000);
        let cp = ControlPlane::new(1, memory.as_mut_ptr());
        unsafe {
            (*cp.runtime_progress_region).abi_version = RUNTIME_PROGRESS_ABI_VERSION + 1;
        }

        assert_eq!(cp.try_read_runtime_progress_snapshot(), None);
    }

    #[test]
    fn test_runtime_progress_try_read_returns_none_while_writer_active() {
        let mut memory = AlignedMemory::new(0x100000);
        let cp = ControlPlane::new(1, memory.as_mut_ptr());
        unsafe {
            (*cp.runtime_progress_region).raw_generation.store(
                RuntimeProgressBlock::encode_generation(7, true),
                Ordering::Release,
            );
        }

        assert_eq!(cp.try_read_runtime_progress_snapshot(), None);
    }

    #[test]
    fn test_runtime_progress_lane_try_read_ignores_version_mismatch() {
        let mut memory = AlignedMemory::new(0x100000);
        let cp = ControlPlane::new(1, memory.as_mut_ptr());
        unsafe {
            (*cp.runtime_progress_lane_region).abi_version = RUNTIME_PROGRESS_LANE_ABI_VERSION + 1;
        }

        assert_eq!(cp.try_read_runtime_progress_lane_snapshot(0), None);
    }

    #[test]
    fn test_runtime_progress_lane_try_read_returns_none_while_writer_active() {
        let mut memory = AlignedMemory::new(0x100000);
        let cp = ControlPlane::new(1, memory.as_mut_ptr());
        unsafe {
            (*cp.runtime_progress_lane_region).raw_generation.store(
                RuntimeProgressLaneBlock::encode_generation(9, true),
                Ordering::Release,
            );
        }

        assert_eq!(cp.try_read_runtime_progress_lane_snapshot(0), None);
    }

    #[test]
    fn test_reinit_blocks_resets_packet_timer_deadline() {
        let mut memory = AlignedMemory::new(0x100000);
        let cp = ControlPlane::new(1, memory.as_mut_ptr());
        let block = unsafe { &*cp.packet_timer_deadline_region };

        block
            .next_deadline_guest_tsc
            .store(55_000, Ordering::Relaxed);

        cp.reinit_blocks();

        assert_eq!(runtime_capacity(&cp), RuntimeCapacitySnapshot::default());
        assert_eq!(
            packet_timer_deadline(&cp),
            PacketTimerDeadlineSnapshot::default()
        );
    }

    #[test]
    fn test_reinit_blocks_resets_runtime_progress() {
        let mut memory = AlignedMemory::new(0x100000);
        let cp = ControlPlane::new(1, memory.as_mut_ptr());

        cp.publish_runtime_progress(hyperflux_common::RUNTIME_PROGRESS_SOURCE_PACKET_RX);
        assert_ne!(runtime_progress(&cp), RuntimeProgressSnapshot::default());

        cp.reinit_blocks();

        assert_eq!(runtime_progress(&cp), RuntimeProgressSnapshot::default());
        assert_eq!(
            runtime_progress_lane(&cp, 0),
            Some(RuntimeProgressLaneSnapshot::default())
        );
    }

    #[test]
    fn test_runtime_capacity_snapshot_tracks_parked_and_dormant_states() {
        let mut memory = AlignedMemory::new(0x100000);
        let cp = ControlPlane::new(1, memory.as_mut_ptr());

        cp.activate_on_core(0, 0);
        cp.handle_guest_status(0, ControlStatus::Running)
            .expect("guest consumes activate");
        let after_activate = runtime_capacity(&cp);

        cp.request_park(0);
        assert_eq!(
            runtime_capacity(&cp),
            after_activate,
            "Active -> Parking should not change guest-visible capacity"
        );

        cp.handle_guest_status(0, ControlStatus::ParkAck)
            .expect("park ack should succeed");
        assert_eq!(
            runtime_capacity(&cp),
            RuntimeCapacitySnapshot {
                active_mask: 0,
                quiesced_mask: 0b1,
                generation: after_activate.generation + 1,
            }
        );

        cp.publish_wake_on_core(0, 0)
            .expect("wake from parked should succeed");
        assert_eq!(
            runtime_capacity(&cp),
            RuntimeCapacitySnapshot {
                active_mask: 0b1,
                quiesced_mask: 0,
                generation: after_activate.generation + 3,
            }
        );
        cp.handle_guest_status(0, ControlStatus::Running)
            .expect("running status should clear the wake command");

        cp.handle_guest_status(0, ControlStatus::Yield)
            .expect("yield status should succeed after waking the parked vCPU");
        assert_eq!(
            runtime_capacity(&cp),
            RuntimeCapacitySnapshot {
                active_mask: 0,
                quiesced_mask: 0b1,
                generation: after_activate.generation + 4,
            }
        );

        assert!(cp.deactivate(0));
        assert_eq!(
            runtime_capacity(&cp),
            RuntimeCapacitySnapshot {
                active_mask: 0,
                quiesced_mask: 0,
                generation: after_activate.generation + 5,
            }
        );
    }

    #[test]
    fn test_read_metrics_snapshot_is_named_and_zeroed() {
        let mut memory = AlignedMemory::new(0x100000);
        let cp = ControlPlane::new(1, memory.as_mut_ptr());

        let metrics = cp.read_metrics_snapshot(0);

        assert_eq!(metrics, VcpuControlMetrics::default());
    }

    #[test]
    fn stopping_a_vcpu_lets_a_wake_resume_it() {
        let mut memory = AlignedMemory::new(0x100000);
        let cp = ControlPlane::new(1, memory.as_mut_ptr());
        cp.activate_on_core(0, 3);
        cp.handle_guest_status(0, ControlStatus::Running).unwrap();
        cp.try_request_park(0).unwrap();
        assert!(cp.stop_vcpu(0));
        assert_eq!(cp.vcpu_state(0), VcpuState::Stopped);
        assert!(cp.needs_explicit_wake(0));
        assert!(!cp.is_voluntary_idle(0));
        assert!(!cp.is_reclaim_safe_for_transfer(0));
        assert_eq!(cp.core_assignment(0), None);

        assert_eq!(cp.wake_on_core(0, 5), Ok(VcpuState::Stopped));
        assert!(cp.complete_backend_wake(0));
        // The guest read the old park request before it was stopped.
        assert_eq!(
            cp.handle_guest_status(0, ControlStatus::ParkAck),
            Ok(GuestStatusAction::Continue)
        );
        assert_eq!(cp.vcpu_state(0), VcpuState::Active(5));
        assert_eq!(cp.check_command(0), ControlCommand::Activate);
    }

    #[test]
    fn a_park_ack_wins_over_a_late_stop() {
        let mut memory = AlignedMemory::new(0x100000);
        let cp = ControlPlane::new(1, memory.as_mut_ptr());
        cp.activate_on_core(0, 3);
        cp.handle_guest_status(0, ControlStatus::Running).unwrap();
        cp.try_request_park(0).unwrap();
        cp.handle_guest_status(0, ControlStatus::ParkAck).unwrap();
        assert!(!cp.stop_vcpu(0));
        assert_eq!(cp.vcpu_state(0), VcpuState::Parked);
    }

    #[test]
    fn the_host_can_take_a_core_while_the_thread_sleeps() {
        let mut memory = AlignedMemory::new(0x100000);
        let cp = ControlPlane::new(1, memory.as_mut_ptr());
        running_vcpu(&cp, 3);
        assert!(!cp.detach_during_host_wait(0, 3), "the guest runs");

        let has_core = cp.host_wait(0, || {
            assert!(!cp.sleeps_on_host(0), "the call can end soon");
            std::thread::sleep(LONG_HOST_WAIT);
            assert!(cp.sleeps_on_host(0));
            assert!(!cp.detach_during_host_wait(0, 4), "not its core");
            assert_eq!(cp.vcpu_state(0), VcpuState::Active(3));
            assert!(cp.detach_during_host_wait(0, 3));
            assert_eq!(cp.vcpu_state(0), VcpuState::Detached);
            assert_eq!(cp.core_assignment(0), None);
            assert!(cp.wake_on_core(0, 5).is_err(), "nothing to go on with");
        });
        assert!(!has_core);
        assert!(!cp.sleeps_on_host(0));

        // The thread goes on when the vCPU gets a core, wherever that is.
        assert!(cp.wake_on_core(0, 5).is_err(), "its thread has yet to stop");
        assert!(cp.stop_vcpu(0));
        assert!(cp.stopped_for(0) < cp.created.elapsed());
        assert_eq!(cp.publish_wake_on_core(0, 5), Ok(VcpuState::Stopped));
        assert_eq!(cp.vcpu_state(0), VcpuState::Active(5));
        assert!(cp.host_wait(0, || {}), "nobody took the core");
    }

    #[test]
    fn a_wait_on_the_host_lasts_through_other_state_changes() {
        let mut memory = AlignedMemory::new(0x100000);
        let cp = ControlPlane::new(1, memory.as_mut_ptr());
        // Under kFlux the guest can run before the host has noticed the grant.
        cp.wake_on_core(0, 3).unwrap();
        let has_core = cp.host_wait(0, || {
            assert_eq!(cp.vcpu_state(0), VcpuState::Activating(3));
            assert!(!cp.detach_during_host_wait(0, 3), "it may not run yet");
            assert!(cp.complete_backend_wake(0));
            assert_eq!(cp.vcpu_state(0), VcpuState::Active(3));
            assert_eq!(cp.core_assignment(0), Some(3));
            std::thread::sleep(LONG_HOST_WAIT);
            assert!(cp.sleeps_on_host(0));
        });
        assert!(has_core);
        assert!(!cp.sleeps_on_host(0));
        assert_eq!(cp.vcpu_state(0), VcpuState::Active(3));
    }

    /// Either the host takes the core during the wait, and then the thread knows it
    /// afterwards, or the wait ends first and the core stays.
    #[test]
    fn the_end_of_a_wait_races_with_the_loss_of_the_core() {
        let mut memory = AlignedMemory::new(0x100000);
        let cp = ControlPlane::new(1, memory.as_mut_ptr());
        running_vcpu(&cp, 3);
        let mut taken = 0;
        for _ in 0..1_000 {
            let started = AtomicBool::new(false);
            let (has_core, detached) = std::thread::scope(|scope| {
                let vcpu =
                    scope.spawn(|| cp.host_wait(0, || started.store(true, Ordering::Release)));
                while !started.load(Ordering::Acquire) {
                    std::hint::spin_loop();
                }
                let detached = cp.detach_during_host_wait(0, 3);
                (vcpu.join().unwrap(), detached)
            });
            assert_eq!(has_core, !detached);
            if detached {
                taken += 1;
                assert!(cp.stop_vcpu(0));
                cp.publish_wake_on_core(0, 3).unwrap();
            }
            assert_eq!(cp.vcpu_state(0), VcpuState::Active(3));
        }
        eprintln!("the host took the core in {taken} of 1000 waits");
    }

    #[test]
    fn test_vcpu_state_semantic_helpers_distinguish_idle_from_reclaim_safe() {
        assert!(!VcpuState::Dormant.needs_explicit_wake());
        assert!(!VcpuState::Active(0).needs_explicit_wake());
        assert!(!VcpuState::Parking(0).needs_explicit_wake());

        assert!(VcpuState::Yielded.needs_explicit_wake());
        assert!(VcpuState::Yielded.is_voluntary_idle());
        assert!(!VcpuState::Yielded.is_reclaim_safe_for_transfer());
        assert_eq!(
            VcpuState::Yielded.quiesce_reason(),
            Some(QuiesceReason::VoluntaryCede)
        );

        assert!(VcpuState::Parked.needs_explicit_wake());
        assert!(!VcpuState::Parked.is_voluntary_idle());
        assert!(VcpuState::Parked.is_reclaim_safe_for_transfer());
        assert_eq!(
            VcpuState::Parked.quiesce_reason(),
            Some(QuiesceReason::ReclaimAcked)
        );
    }

    #[test]
    fn test_control_plane_semantic_helpers_follow_guest_signal_reason() {
        let mut memory = AlignedMemory::new(0x100000);
        let cp = ControlPlane::new(1, memory.as_mut_ptr());

        cp.activate_on_core(0, 3);
        cp.handle_guest_status(0, ControlStatus::Running)
            .expect("running should clear activate");
        let action = cp
            .handle_guest_status(0, ControlStatus::Yield)
            .expect("yield should be accepted");
        assert_eq!(action, GuestStatusAction::WaitForWake);
        assert!(cp.needs_explicit_wake(0));
        assert!(cp.is_voluntary_idle(0));
        assert!(!cp.is_reclaim_safe_for_transfer(0));
        assert_eq!(cp.quiesce_reason(0), Some(QuiesceReason::VoluntaryCede));

        cp.activate_on_core(0, 3);
        cp.handle_guest_status(0, ControlStatus::Running)
            .expect("running should clear activate");
        cp.request_park(0);
        let action = cp
            .handle_guest_status(0, ControlStatus::ParkAck)
            .expect("park ack should be accepted");
        assert_eq!(action, GuestStatusAction::WaitForWake);
        assert!(cp.needs_explicit_wake(0));
        assert!(!cp.is_voluntary_idle(0));
        assert!(cp.is_reclaim_safe_for_transfer(0));
        assert_eq!(cp.quiesce_reason(0), Some(QuiesceReason::ReclaimAcked));
    }

    #[test]
    #[should_panic(expected = "control-plane ABI version mismatch")]
    fn test_read_metrics_snapshot_rejects_abi_version_mismatch() {
        let mut memory = AlignedMemory::new(0x100000);
        let cp = ControlPlane::new(1, memory.as_mut_ptr());

        write_abi_version(&cp, 0, 0);

        let _ = cp.read_metrics_snapshot(0);
    }

    #[test]
    fn test_control_state_transitions() {
        let mut memory = AlignedMemory::new(0x100000);
        let cp = ControlPlane::new(2, memory.as_mut_ptr());

        cp.activate(0);
        assert_eq!(cp.state(0), VcpuState::Active(0));
        cp.handle_guest_status(0, ControlStatus::Running)
            .expect("guest consumes activate");

        cp.request_park(0);
        assert_eq!(cp.state(0), VcpuState::Parking(0));
    }

    #[test]
    fn test_handle_mmio_write_park_ack() {
        let mut memory = AlignedMemory::new(0x100000);
        let cp = ControlPlane::new(2, memory.as_mut_ptr());

        cp.activate(0);
        cp.handle_guest_status(0, ControlStatus::Running)
            .expect("guest consumes activate");
        cp.request_park(0);

        cp.handle_mmio_write(CONTROL_PLANE_BASE + 1, &[ControlStatus::ParkAck as u8]);

        assert!(cp.check_parked(0));
    }

    #[test]
    fn test_duplicate_park_ack_is_tolerated_after_parked() {
        let mut memory = AlignedMemory::new(0x100000);
        let cp = ControlPlane::new(1, memory.as_mut_ptr());

        cp.activate(0);
        cp.handle_guest_status(0, ControlStatus::Running)
            .expect("guest consumes activate");
        cp.request_park(0);
        cp.handle_guest_status(0, ControlStatus::ParkAck)
            .expect("initial park ack");
        cp.handle_guest_status(0, ControlStatus::ParkAck)
            .expect("duplicate park ack");

        assert!(cp.check_parked(0));
        assert_eq!(cp.state(0), VcpuState::Parked);
    }

    #[test]
    fn test_handle_mmio_write_yield() {
        let mut memory = AlignedMemory::new(0x100000);
        let cp = ControlPlane::new(2, memory.as_mut_ptr());

        cp.activate(0);
        cp.handle_guest_status(0, ControlStatus::Running)
            .expect("guest should report running after activation");
        cp.handle_mmio_write(CONTROL_PLANE_BASE + 1, &[ControlStatus::Yield as u8]);

        assert!(cp.check_yielded(0));
    }

    #[test]
    fn test_request_park_rejects_dormant_vcpu() {
        let mut memory = AlignedMemory::new(0x100000);
        let cp = ControlPlane::new(1, memory.as_mut_ptr());

        assert!(cp.try_request_park(0).is_err());
        assert_eq!(cp.state(0), VcpuState::Dormant);
    }

    #[test]
    fn test_request_park_rejects_unconsumed_initial_activate() {
        let mut memory = AlignedMemory::new(0x100000);
        let cp = ControlPlane::new(1, memory.as_mut_ptr());

        cp.activate_on_core(0, 7);
        assert_eq!(cp.state(0), VcpuState::Active(7));
        assert_eq!(cp.check_command(0), ControlCommand::Activate);

        assert!(
            cp.try_request_park(0).is_err(),
            "ParkRequest must not overwrite Activate before the guest reaches runtime-ready Running"
        );
        assert!(
            cp.supersede_pending_activate_with_park(0).is_err(),
            "fresh boot/Dormant Activate is not a supersedable runtime wake"
        );
        assert_eq!(cp.state(0), VcpuState::Active(7));
        assert_eq!(cp.check_command(0), ControlCommand::Activate);

        cp.handle_guest_status(0, ControlStatus::Running)
            .expect("guest consumes initial activate");
        cp.try_request_park(0)
            .expect("park request after guest consumed Activate");
    }

    #[test]
    fn test_request_park_allows_activate_after_fast_running_status() {
        let mut memory = AlignedMemory::new(0x100000);
        let cp = ControlPlane::new(1, memory.as_mut_ptr());

        cp.activate_on_core(0, 7);
        write_guest_status(&cp, 0, ControlStatus::Running);
        assert_eq!(
            cp.check_command(0),
            ControlCommand::Activate,
            "fast Running publication does not require a host VMExit to clear Activate first"
        );

        cp.try_request_park(0)
            .expect("Running status proves the guest has reached the runtime-ready epoch");
        assert_eq!(cp.state(0), VcpuState::Parking(7));
        assert_eq!(cp.check_command(0), ControlCommand::ParkRequest);
    }

    #[test]
    fn test_supersede_pending_activate_with_park_rearms_after_yielded_wake() {
        let mut memory = AlignedMemory::new(0x100000);
        let cp = ControlPlane::new(1, memory.as_mut_ptr());

        cp.activate_on_core(0, 7);
        cp.handle_guest_status(0, ControlStatus::Running)
            .expect("guest consumes initial activate");
        cp.handle_guest_status(0, ControlStatus::Yield)
            .expect("guest enters yielded boundary");
        cp.publish_wake_on_core(0, 7)
            .expect("host wakes yielded vCPU");

        assert_eq!(cp.check_command(0), ControlCommand::Activate);
        assert_eq!(
            cp.supersede_pending_activate_with_park(0)
                .expect("yielded wake comes from a runtime-ready vCPU"),
            SupersedeParkResult::ParkRequestArmed
        );
        assert_eq!(cp.state(0), VcpuState::Parking(7));
        assert_eq!(cp.check_command(0), ControlCommand::ParkRequest);
    }

    #[test]
    fn test_supersede_pending_activate_with_park_rejects_plain_active() {
        let mut memory = AlignedMemory::new(0x100000);
        let cp = ControlPlane::new(1, memory.as_mut_ptr());

        cp.activate_on_core(0, 7);
        cp.handle_guest_status(0, ControlStatus::Running)
            .expect("guest consumes initial activate");

        assert!(
            cp.supersede_pending_activate_with_park(0).is_err(),
            "supersede is only valid for a pending scheduler-owned Activate"
        );
        assert_eq!(cp.state(0), VcpuState::Active(7));
        assert_eq!(cp.check_command(0), ControlCommand::None);
    }

    fn running_vcpu(cp: &ControlPlane, core_id: usize) {
        cp.activate_on_core(0, core_id);
        cp.handle_guest_status(0, ControlStatus::Running)
            .expect("guest consumes activate");
        assert_eq!(cp.state(0), VcpuState::Active(core_id));
    }

    #[test]
    fn park_request_does_not_erase_a_yield_that_came_first() {
        let mut memory = AlignedMemory::new(0x100000);
        let cp = ControlPlane::new(1, memory.as_mut_ptr());
        running_vcpu(&cp, 7);

        // The dataplane read Active(7), then the vCPU thread handled a yield
        // and went to sleep.
        assert_eq!(
            cp.handle_guest_status(0, ControlStatus::Yield).unwrap(),
            GuestStatusAction::WaitForWake
        );
        assert_eq!(
            cp.arm_park_request(0, 7),
            Err(TransitionError::IllegalTransition {
                from: VcpuState::Yielded,
                op: LifecycleOp::RequestPark,
            })
        );
        assert_eq!(cp.state(0), VcpuState::Yielded);
        assert_eq!(cp.check_command(0), ControlCommand::None);
    }

    #[test]
    fn yield_after_a_park_request_returns_to_the_guest() {
        let mut memory = AlignedMemory::new(0x100000);
        let cp = ControlPlane::new(1, memory.as_mut_ptr());
        running_vcpu(&cp, 7);

        cp.try_request_park(0).unwrap();
        assert_eq!(
            cp.handle_guest_status(0, ControlStatus::Yield).unwrap(),
            GuestStatusAction::Continue
        );
        assert_eq!(cp.state(0), VcpuState::Parking(7));
        assert_eq!(cp.check_command(0), ControlCommand::ParkRequest);
    }

    /// Runs `guest` on a second thread at the same moment as `host`, many
    /// times, each time from a vCPU prepared by `prepare`. A vCPU thread told
    /// to wait sleeps until it is woken, so the state must show it stopped.
    fn race_vcpu_thread(
        prepare: impl Fn(&ControlPlane),
        host: impl Fn(&ControlPlane),
        guest: ControlStatus,
    ) {
        const ROUNDS: u64 = 100_000;
        let mut memory = AlignedMemory::new(0x100000);
        let cp = ControlPlane::new(1, memory.as_mut_ptr());
        let (start, done, waits) = (AtomicU64::new(0), AtomicU64::new(0), AtomicU64::new(0));
        let wait_for = |counter: &AtomicU64, round| {
            let mut spins = 0u32;
            while counter.load(Ordering::Acquire) != round {
                spins += 1;
                if spins < 10_000 {
                    std::hint::spin_loop();
                } else {
                    std::thread::yield_now();
                }
            }
        };
        std::thread::scope(|scope| {
            scope.spawn(|| {
                for round in 1..=ROUNDS {
                    wait_for(&start, round);
                    for _ in 0..round % 64 {
                        std::hint::spin_loop();
                    }
                    let action = cp.handle_guest_status(0, guest);
                    let wait = matches!(action, Ok(GuestStatusAction::WaitForWake));
                    waits.store(u64::from(wait), Ordering::Relaxed);
                    done.store(round, Ordering::Release);
                }
            });
            let mut lost = 0;
            for round in 1..=ROUNDS {
                cp.reinit_blocks();
                cp.set_state(0, VcpuState::Dormant);
                cp.stale_park_status_budget[0].store(0, Ordering::Release);
                running_vcpu(&cp, 7);
                prepare(&cp);
                start.store(round, Ordering::Release);
                for _ in 0..(round / 64) % 64 {
                    std::hint::spin_loop();
                }
                host(&cp);
                wait_for(&done, round);
                if waits.load(Ordering::Relaxed) == 1 && !cp.needs_explicit_wake(0) {
                    lost += 1;
                }
            }
            assert_eq!(lost, 0, "stopped vCPUs recorded as running");
        });
    }

    #[test]
    fn racing_park_request_never_hides_a_yield() {
        race_vcpu_thread(
            |_| {},
            |cp| {
                let _ = cp.try_request_park(0);
            },
            ControlStatus::Yield,
        );
    }

    #[test]
    fn late_running_status_keeps_a_newer_park_request() {
        let mut memory = AlignedMemory::new(0x100000);
        let cp = ControlPlane::new(1, memory.as_mut_ptr());
        running_vcpu(&cp, 7);
        cp.try_request_park(0).unwrap();

        // A status handler that saw the old Activate clears it only now.
        cp.clear_activate_command(0);
        assert_eq!(cp.check_command(0), ControlCommand::ParkRequest);
    }

    #[test]
    fn test_unsolicited_park_status_while_active_is_rejected() {
        let mut memory = AlignedMemory::new(0x100000);
        let cp = ControlPlane::new(1, memory.as_mut_ptr());

        cp.activate_on_core(0, 3);

        let err = cp.handle_guest_status(0, ControlStatus::ParkAck);

        assert!(err.is_err());
        assert_eq!(cp.state(0), VcpuState::Active(3));
        assert_eq!(
            cp.handle_mmio_read(CONTROL_PLANE_BASE),
            vec![ControlCommand::Activate as u8]
        );
    }

    #[test]
    fn test_illegal_guest_status_is_rejected() {
        let mut memory = AlignedMemory::new(0x100000);
        let cp = ControlPlane::new(1, memory.as_mut_ptr());

        assert!(cp.handle_guest_status(0, ControlStatus::ParkAck).is_err());
        assert_eq!(cp.state(0), VcpuState::Dormant);
    }

    #[test]
    fn test_wake_on_core_from_yielded_is_allowed() {
        let mut memory = AlignedMemory::new(0x100000);
        let cp = ControlPlane::new(1, memory.as_mut_ptr());

        cp.activate_on_core(0, 1);
        cp.handle_guest_status(0, ControlStatus::Running)
            .expect("guest should report running after activation");
        cp.handle_guest_status(0, ControlStatus::Yield)
            .expect("yield transition");
        cp.wake_on_core(0, 5).expect("wake yielded vcpu");

        assert_eq!(cp.state(0), VcpuState::Activating(5));
        assert_eq!(cp.core_assignment(0), Some(5));
    }

    #[test]
    fn delayed_park_ack_preserves_a_completed_wake() {
        for observed in [VcpuState::Parking(3), VcpuState::Parked] {
            let mut memory = AlignedMemory::new(0x100000);
            let cp = ControlPlane::new(1, memory.as_mut_ptr());
            cp.activate_on_core(0, 3);
            cp.handle_guest_status(0, ControlStatus::Running).unwrap();
            cp.try_request_park(0).unwrap();
            // Simulate the guest consuming ParkRequest and publishing its ACK.
            cp.write_command(0, ControlCommand::None);
            write_guest_status(&cp, 0, ControlStatus::ParkAck);
            let before_wake = cp.wake_completion_seq(0);
            cp.confirm_park(0).unwrap();
            cp.publish_wake_on_core(0, 4).unwrap();

            // Deterministically resume a PIO handler whose state read preceded
            // the dataplane's shared-ACK confirmation and subsequent wake.
            cp.handle_reclaim_ack(0, observed).unwrap();
            assert_eq!(cp.state(0), VcpuState::Active(4));
            assert_eq!(cp.check_command(0), ControlCommand::Activate);
            assert_ne!(cp.wake_completion_seq(0), before_wake);
        }
    }

    #[test]
    fn park_ack_during_wake_publication_preserves_activation() {
        let mut memory = AlignedMemory::new(0x100000);
        let cp = ControlPlane::new(1, memory.as_mut_ptr());
        // Pause wake_on_core after publishing Activating but before writing
        // Activate. A delayed ACK must not treat the old None as a new park.
        cp.set_state(0, VcpuState::Activating(4));
        assert_eq!(cp.check_command(0), ControlCommand::None);
        assert_eq!(
            cp.handle_guest_status(0, ControlStatus::ParkAck).unwrap(),
            GuestStatusAction::WaitForWake
        );
        assert_eq!(cp.state(0), VcpuState::Activating(4));
        cp.write_command(0, ControlCommand::Activate);
        cp.complete_wake(0);
        assert_eq!(cp.state(0), VcpuState::Active(4));
        assert_eq!(cp.check_command(0), ControlCommand::Activate);
    }

    #[test]
    fn test_yield_status_requests_explicit_wake_wait() {
        let mut memory = AlignedMemory::new(0x100000);
        let cp = ControlPlane::new(1, memory.as_mut_ptr());

        cp.activate_on_core(0, 1);
        cp.handle_guest_status(0, ControlStatus::Running)
            .expect("guest should report running after activation");

        let action = cp
            .handle_guest_status(0, ControlStatus::Yield)
            .expect("yield transition");

        assert_eq!(action, GuestStatusAction::WaitForWake);
        assert_eq!(cp.state(0), VcpuState::Yielded);
    }

    #[test]
    fn test_duplicate_yield_keeps_vcpu_behind_explicit_wake_boundary() {
        let mut memory = AlignedMemory::new(0x100000);
        let cp = ControlPlane::new(1, memory.as_mut_ptr());

        cp.activate_on_core(0, 1);
        cp.handle_guest_status(0, ControlStatus::Running)
            .expect("guest should report running after activation");
        cp.handle_guest_status(0, ControlStatus::Yield)
            .expect("initial yield transition");

        let action = cp
            .handle_guest_status(0, ControlStatus::Yield)
            .expect("duplicate yield should still wait for explicit wake");

        assert_eq!(action, GuestStatusAction::WaitForWake);
        assert_eq!(cp.state(0), VcpuState::Yielded);
        assert_eq!(cp.check_command(0), ControlCommand::None);
    }

    #[test]
    fn test_wait_for_wake_completion_returns_after_complete_wake() {
        let mut memory = AlignedMemory::new(0x100000);
        let cp = std::sync::Arc::new(ControlPlane::new(1, memory.as_mut_ptr()));

        cp.activate_on_core(0, 1);
        cp.handle_guest_status(0, ControlStatus::Running)
            .expect("guest should report running after activation");
        cp.handle_guest_status(0, ControlStatus::Yield)
            .expect("yield transition");
        let observed_seq = cp.wake_completion_seq(0);

        let waiter = cp.clone();
        let handle =
            std::thread::spawn(move || waiter.wait_for_wake_completion(0, observed_seq, || false));

        std::thread::sleep(Duration::from_millis(1));
        cp.wake_on_core(0, 3).expect("stage wake");
        cp.complete_wake(0);

        assert!(handle.join().expect("wait thread should complete"));
    }

    #[test]
    fn test_stale_yield_after_wake_preserves_in_flight_backend_activation() {
        let mut memory = AlignedMemory::new(0x100000);
        let cp = ControlPlane::new(1, memory.as_mut_ptr());

        cp.activate_on_core(0, 1);
        cp.handle_guest_status(0, ControlStatus::Running)
            .expect("guest should report running after activation");
        cp.handle_guest_status(0, ControlStatus::Yield)
            .expect("initial yield transition");
        cp.wake_on_core(0, 5).expect("stage wake");

        let action = cp
            .handle_guest_status(0, ControlStatus::Yield)
            .expect("ignore stale yield after wake");

        assert_eq!(action, GuestStatusAction::WaitForWake);
        assert_eq!(cp.state(0), VcpuState::Activating(5));
        assert_eq!(cp.check_command(0), ControlCommand::Activate);
    }

    #[test]
    fn test_stale_park_ack_after_wake_preserves_in_flight_backend_activation() {
        let mut memory = AlignedMemory::new(0x100000);
        let cp = ControlPlane::new(1, memory.as_mut_ptr());

        cp.activate_on_core(0, 1);
        cp.handle_guest_status(0, ControlStatus::Running)
            .expect("guest should report running after activation");
        cp.request_park(0);
        cp.handle_guest_status(0, ControlStatus::ParkAck)
            .expect("initial park ack");
        cp.wake_on_core(0, 5).expect("stage wake");

        let action = cp
            .handle_guest_status(0, ControlStatus::ParkAck)
            .expect("ignore stale park ack after wake");

        assert_eq!(action, GuestStatusAction::WaitForWake);
        assert_eq!(cp.state(0), VcpuState::Activating(5));
        assert_eq!(cp.check_command(0), ControlCommand::Activate);
    }

    #[test]
    fn test_publish_wake_on_core_advances_completion_epoch() {
        let mut memory = AlignedMemory::new(0x100000);
        let cp = ControlPlane::new(1, memory.as_mut_ptr());

        cp.activate_on_core(0, 1);
        cp.handle_guest_status(0, ControlStatus::Running)
            .expect("guest should report running after activation");
        cp.handle_guest_status(0, ControlStatus::Yield)
            .expect("yield transition");
        let observed_seq = cp.wake_completion_seq(0);

        cp.publish_wake_on_core(0, 4).expect("publish yielded wake");

        assert_eq!(cp.state(0), VcpuState::Active(4));
        assert!(cp.wake_completion_seq(0) > observed_seq);
    }

    #[test]
    fn test_resume_yielded_on_core_completes_explicit_wake_boundary() {
        let mut memory = AlignedMemory::new(0x100000);
        let cp = ControlPlane::new(1, memory.as_mut_ptr());

        cp.activate_on_core(0, 1);
        cp.handle_guest_status(0, ControlStatus::Running)
            .expect("guest should report running after activation");
        cp.handle_guest_status(0, ControlStatus::Yield)
            .expect("yield transition");
        let observed_seq = cp.wake_completion_seq(0);

        assert!(cp.resume_yielded_on_core(0, 4));
        let completed_seq = cp.wake_completion_seq(0);
        assert_eq!(cp.state(0), VcpuState::Active(4));
        assert_eq!(cp.check_command(0), ControlCommand::Activate);
        assert!(completed_seq > observed_seq);

        cp.handle_guest_status(0, ControlStatus::Running)
            .expect("resumed vCPU should clear activate command");
        assert_eq!(cp.check_command(0), ControlCommand::None);

        assert!(!cp.resume_yielded_on_core(0, 4));
        assert_eq!(cp.wake_completion_seq(0), completed_seq);
        assert_eq!(cp.state(0), VcpuState::Active(4));
    }

    #[test]
    fn test_explicit_backend_grant_reconciles_yielded_waiter_without_running_status() {
        let mut memory = AlignedMemory::new(0x100000);
        let cp = ControlPlane::new(1, memory.as_mut_ptr());

        cp.activate_on_core(0, 1);
        cp.handle_guest_status(0, ControlStatus::Running)
            .expect("guest should report running after activation");
        cp.handle_guest_status(0, ControlStatus::Yield)
            .expect("yield transition");
        let observed_seq = cp.wake_completion_seq(0);

        assert!(cp.complete_explicit_backend_grant_on_core(0, 4));
        let completed_seq = cp.wake_completion_seq(0);
        assert_eq!(cp.state(0), VcpuState::Active(4));
        assert_eq!(cp.check_command(0), ControlCommand::Activate);
        assert!(completed_seq > observed_seq);

        cp.handle_guest_status(0, ControlStatus::Running)
            .expect("resumed vCPU should clear activate command");
        assert_eq!(cp.check_command(0), ControlCommand::None);

        assert!(cp.complete_explicit_backend_grant_on_core(0, 4));
        assert_eq!(cp.wake_completion_seq(0), completed_seq);
        assert_eq!(cp.state(0), VcpuState::Active(4));
    }

    #[test]
    fn test_explicit_backend_grant_is_accepted_when_the_core_is_already_asked_back() {
        let mut memory = AlignedMemory::new(0x100000);
        let cp = ControlPlane::new(1, memory.as_mut_ptr());

        cp.activate_on_core(0, 4);
        cp.handle_guest_status(0, ControlStatus::Running)
            .expect("guest should report running after activation");
        cp.try_request_park(0).expect("park request");

        assert!(cp.complete_explicit_backend_grant_on_core(0, 4));
        assert_eq!(cp.state(0), VcpuState::Parking(4));
        assert_eq!(cp.check_command(0), ControlCommand::ParkRequest);
        assert!(!cp.complete_explicit_backend_grant_on_core(0, 5));
    }

    #[test]
    fn test_explicit_backend_grant_reconciles_parked_waiter_without_running_status() {
        let mut memory = AlignedMemory::new(0x100000);
        let cp = ControlPlane::new(1, memory.as_mut_ptr());

        cp.activate_on_core(0, 1);
        cp.handle_guest_status(0, ControlStatus::Running)
            .expect("guest should report running after activation");
        cp.try_request_park(0).expect("park request");
        cp.handle_guest_status(0, ControlStatus::ParkAck)
            .expect("park ack transition");
        let observed_seq = cp.wake_completion_seq(0);

        assert!(cp.complete_explicit_backend_grant_on_core(0, 5));
        let completed_seq = cp.wake_completion_seq(0);
        assert_eq!(cp.state(0), VcpuState::Active(5));
        assert_eq!(cp.check_command(0), ControlCommand::Activate);
        assert!(completed_seq > observed_seq);

        cp.handle_guest_status(0, ControlStatus::Running)
            .expect("resumed vCPU should clear activate command");
        assert_eq!(cp.check_command(0), ControlCommand::None);
    }

    #[test]
    fn test_backend_wake_completion_promotes_exactly_once() {
        let mut memory = AlignedMemory::new(0x100000);
        let cp = ControlPlane::new(1, memory.as_mut_ptr());

        cp.activate_on_core(0, 1);
        cp.handle_guest_status(0, ControlStatus::Running)
            .expect("guest should report running after activation");
        cp.handle_guest_status(0, ControlStatus::Yield)
            .expect("yield transition");
        let observed_seq = cp.wake_completion_seq(0);
        cp.wake_on_core(0, 4).expect("stage yielded wake");

        assert!(cp.complete_backend_wake(0));
        let completed_seq = cp.wake_completion_seq(0);
        assert_eq!(cp.state(0), VcpuState::Active(4));
        assert!(completed_seq > observed_seq);

        assert!(!cp.complete_backend_wake(0));
        assert_eq!(cp.wake_completion_seq(0), completed_seq);
        assert_eq!(cp.state(0), VcpuState::Active(4));
    }

    #[test]
    fn test_backend_grant_accepts_self_quiesced_yielded_state() {
        let mut memory = AlignedMemory::new(0x100000);
        let cp = ControlPlane::new(1, memory.as_mut_ptr());

        cp.activate_on_core(0, 1);
        cp.handle_guest_status(0, ControlStatus::Running)
            .expect("guest should report running after activation");
        cp.handle_guest_status(0, ControlStatus::Yield)
            .expect("yield transition");
        let observed_seq = cp.wake_completion_seq(0);

        assert_eq!(
            cp.complete_backend_grant_on_core_result(0, 6),
            Some(BackendGrantCompletion::SelfQuiesced)
        );

        assert_eq!(cp.state(0), VcpuState::Yielded);
        assert_eq!(cp.check_command(0), ControlCommand::None);
        assert_eq!(cp.wake_completion_seq(0), observed_seq);
    }

    #[test]
    fn test_backend_grant_accepts_guest_running_race_after_staged_wake() {
        let mut memory = AlignedMemory::new(0x100000);
        let cp = ControlPlane::new(1, memory.as_mut_ptr());

        cp.activate_on_core(0, 1);
        cp.handle_guest_status(0, ControlStatus::Running)
            .expect("guest should report running after activation");
        cp.handle_guest_status(0, ControlStatus::Yield)
            .expect("yield transition");

        cp.wake_on_core(0, 6).expect("stage yielded wake");
        cp.handle_guest_status(0, ControlStatus::Running)
            .expect("guest may consume Activate before backend poll reconciles");
        let completed_seq = cp.wake_completion_seq(0);

        assert!(
            cp.complete_staged_backend_grant_on_core(0, 6),
            "backend poll must accept a wake already completed by the guest"
        );
        assert_eq!(cp.state(0), VcpuState::Active(6));
        assert_eq!(cp.wake_completion_seq(0), completed_seq);
    }

    #[test]
    fn test_backend_grant_accepts_self_quiesced_parked_state() {
        let mut memory = AlignedMemory::new(0x100000);
        let cp = ControlPlane::new(1, memory.as_mut_ptr());

        cp.activate_on_core(0, 1);
        cp.handle_guest_status(0, ControlStatus::Running)
            .expect("guest should report running after activation");
        cp.request_park(0);
        cp.write_command(0, ControlCommand::None); // Guest consumes ParkRequest.
        cp.handle_guest_status(0, ControlStatus::ParkAck)
            .expect("park transition");
        let observed_seq = cp.wake_completion_seq(0);

        assert_eq!(
            cp.complete_backend_grant_on_core_result(0, 7),
            Some(BackendGrantCompletion::SelfQuiesced)
        );

        assert_eq!(cp.state(0), VcpuState::Parked);
        assert_eq!(cp.check_command(0), ControlCommand::None);
        assert_eq!(cp.wake_completion_seq(0), observed_seq);
    }

    #[test]
    fn test_backend_grant_reconciles_active_core_mismatch() {
        let mut memory = AlignedMemory::new(0x100000);
        let cp = ControlPlane::new(1, memory.as_mut_ptr());

        cp.activate_on_core(0, 1);
        cp.handle_guest_status(0, ControlStatus::Running)
            .expect("guest should report running after activation");
        let observed_seq = cp.wake_completion_seq(0);

        assert!(cp.complete_backend_grant_on_core(0, 6));

        assert_eq!(cp.state(0), VcpuState::Active(6));
        assert_eq!(cp.wake_completion_seq(0), observed_seq);
    }

    #[test]
    fn test_new_park_request_ignores_stale_park_ack_status() {
        let mut memory = AlignedMemory::new(0x100000);
        let cp = ControlPlane::new(1, memory.as_mut_ptr());

        cp.activate_on_core(0, 2);
        cp.handle_guest_status(0, ControlStatus::Running)
            .expect("guest consumes activate");
        write_guest_status(&cp, 0, ControlStatus::ParkAck);

        cp.try_request_park(0).expect("park request");

        assert_eq!(cp.check_status(0), ControlStatus::Idle);
        assert!(!cp.poll_park_status(0));
        assert_eq!(cp.state(0), VcpuState::Parking(2));
    }

    #[test]
    fn test_running_while_parking_is_ignored_and_request_remains_armed() {
        let mut memory = AlignedMemory::new(0x100000);
        let cp = ControlPlane::new(1, memory.as_mut_ptr());

        cp.activate_on_core(0, 4);
        cp.handle_guest_status(0, ControlStatus::Running)
            .expect("guest consumes activate");
        cp.try_request_park(0).expect("park request");

        cp.handle_guest_status(0, ControlStatus::Running)
            .expect("ignore late running status while parking");
        assert_eq!(cp.state(0), VcpuState::Parking(4));
        assert_eq!(
            cp.handle_mmio_read(CONTROL_PLANE_BASE),
            vec![ControlCommand::ParkRequest as u8]
        );
    }

    #[test]
    fn test_running_does_not_clear_park_request_command_while_active() {
        let mut memory = AlignedMemory::new(0x100000);
        let cp = ControlPlane::new(1, memory.as_mut_ptr());

        cp.activate_on_core(0, 4);
        cp.handle_guest_status(0, ControlStatus::Running)
            .expect("guest running after activation");
        cp.write_command(0, ControlCommand::ParkRequest);

        cp.handle_guest_status(0, ControlStatus::Running)
            .expect("ignore running status while park request is armed");

        assert_eq!(cp.state(0), VcpuState::Active(4));
        assert_eq!(
            cp.handle_mmio_read(CONTROL_PLANE_BASE),
            vec![ControlCommand::ParkRequest as u8]
        );
    }
}
