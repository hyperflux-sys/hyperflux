//! Control plane structures for FluxOS-VMM communication.
//!
//! Memory layout: `CONTROL_PLANE_BASE` contains per-vCPU control blocks,
//! each 64 bytes, used for MMIO-based bidirectional communication.
//!
//! I/O port signaling: guest writes to `CONTROL_PORT` to notify the VMM of
//! status changes.
//! Format: `(vcpu_id << 8) | status`

use core::sync::atomic::{AtomicU8, AtomicU64, Ordering, compiler_fence};

use crate::layout::{BOOT_CONFIG_BASE, BOOT_CONFIG_SIZE};

const RUNTIME_SEQLOCK_SNAPSHOT_RETRIES: usize = 64;

/// Fixed base address for per-vCPU control blocks in infrastructure zone (PD[0]).
pub const CONTROL_PLANE_BASE: u64 = 0x000F_0000;

/// Size of each per-vCPU control block in bytes (cache-line aligned)
pub const CONTROL_BLOCK_SIZE: usize = 64;

/// Fixed base address for the host-owned runtime-capacity block.
pub const RUNTIME_CAPACITY_BASE: u64 = 0x000D_0000;

/// Size of the runtime-capacity block in bytes (cache-line aligned).
pub const RUNTIME_CAPACITY_BLOCK_SIZE: usize = 64;

/// Shared ABI version for the runtime-capacity block layout.
pub const RUNTIME_CAPACITY_ABI_VERSION: u32 = 1;

/// Fixed base address for the guest-owned runtime-deadline block: the first Packet
/// TCP timer of the VM. Sleeping threads have [`SleepDeadlines`].
pub const RUNTIME_DEADLINE_BASE: u64 = RUNTIME_CAPACITY_BASE + RUNTIME_CAPACITY_BLOCK_SIZE as u64;

/// Size of the runtime-deadline block in bytes (cache-line aligned).
pub const RUNTIME_DEADLINE_BLOCK_SIZE: usize = 64;

/// Shared ABI version for the runtime-deadline block layout.
pub const RUNTIME_DEADLINE_ABI_VERSION: u32 = 1;

/// Sentinel published when the guest runtime has no host-visible deadline.
pub const RUNTIME_DEADLINE_NONE: u64 = u64::MAX;

/// Runtime deadline source bit for Packet/smoltcp TCP timers.
pub const RUNTIME_DEADLINE_SOURCE_PACKET_TCP: u64 = 1 << 0;

/// Fixed base address for the host-owned runtime-progress block.
pub const RUNTIME_PROGRESS_BASE: u64 = RUNTIME_DEADLINE_BASE + RUNTIME_DEADLINE_BLOCK_SIZE as u64;

/// Size of the runtime-progress block in bytes (cache-line aligned).
pub const RUNTIME_PROGRESS_BLOCK_SIZE: usize = 64;

/// Shared ABI version for the runtime-progress block layout.
pub const RUNTIME_PROGRESS_ABI_VERSION: u32 = 1;

/// Runtime progress source bit for Packet RX delivery.
pub const RUNTIME_PROGRESS_SOURCE_PACKET_RX: u64 = 1 << 0;

/// Runtime progress source bit for Packet TX ring-space availability.
pub const RUNTIME_PROGRESS_SOURCE_PACKET_TX_SPACE: u64 = 1 << 1;

/// Runtime progress source bit for Packet/smoltcp TCP timer expiry.
pub const RUNTIME_PROGRESS_SOURCE_PACKET_TIMER: u64 = 1 << 2;

/// Maximum Packet TCP lanes enabled by the current network ABI.
///
/// Packet lanes track the architectural vCPU lane space. Queue count is a
/// runtime-topology property, not a benchmark-selected knob.
pub const PACKET_RUNTIME_MAX_LANES: usize = 64;

/// Fixed base address for the host-owned lane-scoped runtime-progress block.
pub const RUNTIME_PROGRESS_LANE_BASE: u64 =
    RUNTIME_PROGRESS_BASE + RUNTIME_PROGRESS_BLOCK_SIZE as u64;

/// Number of vCPU lanes provisioned by the lane-scoped progress ABI.
pub const RUNTIME_PROGRESS_LANE_COUNT: usize = 64;

/// Size of the lane-scoped runtime-progress block.
pub const RUNTIME_PROGRESS_LANE_BLOCK_SIZE: usize = 64 + RUNTIME_PROGRESS_LANE_COUNT * 24;

/// Shared ABI version for the lane-scoped runtime-progress block layout.
pub const RUNTIME_PROGRESS_LANE_ABI_VERSION: u32 = 1;

/// Fixed base address for the guest-owned sleep deadlines, right after the
/// lane-scoped runtime-progress block.
pub const SLEEP_DEADLINES_BASE: u64 =
    RUNTIME_PROGRESS_LANE_BASE + RUNTIME_PROGRESS_LANE_BLOCK_SIZE as u64;

/// Number of vCPUs that have a sleep deadline.
pub const SLEEP_DEADLINE_COUNT: usize = 64;

/// No thread sleeps on the vCPU, or the vCPU runs and watches the time itself.
pub const SLEEP_DEADLINE_NONE: u64 = u64::MAX;

/// Fixed base address for the host-requested runtime-yield block, right after
/// the boot configuration.
pub const RUNTIME_YIELD_BASE: u64 = BOOT_CONFIG_BASE + BOOT_CONFIG_SIZE as u64;

/// Number of vCPU lanes provisioned by the runtime-yield ABI.
pub const RUNTIME_YIELD_LANE_COUNT: usize = 64;

/// Size of the runtime-yield block.
pub const RUNTIME_YIELD_BLOCK_SIZE: usize = 64 + RUNTIME_YIELD_LANE_COUNT * 64;

/// Shared ABI version for the runtime-yield block layout.
pub const RUNTIME_YIELD_ABI_VERSION: u32 = 3;

/// Sentinel used before a runtime-yield request is armed.
pub const RUNTIME_YIELD_NONE: u64 = u64::MAX;

/// Sentinel published while a vCPU is in the scheduler rather than running a
/// uThread.
pub const RUNTIME_YIELD_NO_RUNNER_TSC: u64 = u64::MAX;

/// Derive the default Packet lane count from the configured VM vCPU count.
///
/// Network queues are a property of runtime lanes rather than per-benchmark
/// knobs.
#[inline]
pub const fn packet_default_lane_count(configured_vcpus: usize) -> usize {
    if configured_vcpus == 0 {
        1
    } else if configured_vcpus < PACKET_RUNTIME_MAX_LANES {
        configured_vcpus
    } else {
        PACKET_RUNTIME_MAX_LANES
    }
}

#[inline]
pub const fn packet_lane_count_clamped(lane_count: usize) -> usize {
    if lane_count == 0 {
        1
    } else if lane_count > PACKET_RUNTIME_MAX_LANES {
        PACKET_RUNTIME_MAX_LANES
    } else {
        lane_count
    }
}

#[inline]
pub const fn packet_lane_mask(lane_count: usize) -> u64 {
    let lane_count = packet_lane_count_clamped(lane_count);
    if lane_count >= RUNTIME_PROGRESS_LANE_COUNT {
        u64::MAX
    } else {
        (1u64 << lane_count) - 1
    }
}

#[inline]
pub const fn packet_logical_lane_for_hash(hash: u64, lane_count: usize) -> usize {
    (hash as usize) % packet_lane_count_clamped(lane_count)
}

#[inline]
pub const fn packet_lane_for_active_ordinal(active_lane_mask: u64, ordinal: usize) -> usize {
    let mut lane = 0usize;
    let mut seen = 0usize;
    while lane < RUNTIME_PROGRESS_LANE_COUNT {
        if active_lane_mask & (1u64 << lane) != 0 {
            if seen == ordinal {
                return lane;
            }
            seen += 1;
        }
        lane += 1;
    }
    0
}

/// Map a stable logical Packet lane to the vCPU lane that should run its
/// progress work right now.
///
/// If the logical lane is active, it owns itself. If it is inactive but other
/// vCPUs are active, the lane is remapped round-robin across active vCPUs.
/// With zero active vCPUs, the logical lane is returned as a preferred wake
/// hint; TCP state is not moved.
#[inline]
pub const fn packet_progress_owner_for_logical_lane(
    lane_count: usize,
    active_lane_mask: u64,
    logical_lane: usize,
) -> usize {
    let lane_count = packet_lane_count_clamped(lane_count);
    let logical_lane = logical_lane % lane_count;
    if active_lane_mask & (1u64 << logical_lane) != 0 {
        return logical_lane;
    }
    let visible_active_mask = active_lane_mask & packet_lane_mask(lane_count);
    let active_count = visible_active_mask.count_ones() as usize;
    if active_count == 0 {
        return logical_lane;
    }

    let mut lane = 0usize;
    let mut active_ordinal = 0usize;
    while lane < lane_count {
        if visible_active_mask & (1u64 << lane) == 0 {
            if lane == logical_lane {
                return packet_lane_for_active_ordinal(visible_active_mask, active_ordinal);
            }
            active_ordinal += 1;
            if active_ordinal == active_count {
                active_ordinal = 0;
            }
        }
        lane += 1;
    }

    logical_lane
}

#[inline]
pub const fn packet_vcpu_owns_logical_lane(
    lane_count: usize,
    active_lane_mask: u64,
    vcpu_id: usize,
    logical_lane: usize,
) -> bool {
    packet_progress_owner_for_logical_lane(lane_count, active_lane_mask, logical_lane) == vcpu_id
}

/// Shared ABI version for the control-plane block layout.
///
/// Bump this when field ownership, units, or reserved-byte semantics change.
pub const CONTROL_PLANE_ABI_VERSION: u32 = 4;

/// Byte offset of the `oldest_ready_tsc` field within `VcpuControlBlock::extension_bytes`.
///
/// The field occupies `extension_bytes[OLDEST_READY_TSC_EXT_OFFSET..OLDEST_READY_TSC_EXT_OFFSET + 8]`,
/// which is block offset 36 + 20 = 56 — 8-byte aligned within the cache-line-aligned block.
///
/// Owned exclusively by the guest scheduler; the host is the sole reader.
/// The sentinel value `u64::MAX` indicates the vCPU has no runnable work.
pub const OLDEST_READY_TSC_EXT_OFFSET: usize = 20;

/// Boot stack size per vCPU (16KB)
pub const VCPU_BOOT_STACK_SIZE: u64 = 0x4000;

/// I/O port for control plane signaling (guest -> host)
pub const CONTROL_PORT: u16 = 0x510;

/// I/O port for explicit VM shutdown (guest -> host).
/// The guest writes one of the `SHUTDOWN_CODE_*` bytes.
pub const SHUTDOWN_PORT: u16 = 0x520;

/// `main()` returned.
pub const SHUTDOWN_CODE_OK: u8 = 0;

/// The guest panicked. Its message is on the serial port.
pub const SHUTDOWN_CODE_PANIC: u8 = 1;

/// I/O port of the host's wall clock (host -> guest). One read of two 32-bit
/// values (`rep insd`) returns the nanoseconds since 1970-01-01 00:00 UTC as a
/// little-endian `u64`.
pub const CLOCK_PORT: u16 = 0x530;

/// Guest-published metrics snapshot for a vCPU's control block.
///
/// The fields are guest-owned and host-readable:
/// - `runqueue_depth`: runnable uThread count
/// - `queue_delay_ns`: active runnable queueing delay in nanoseconds
/// - `yield_count`: cumulative voluntary yields
/// - `steal_count`: cumulative work steals
#[repr(C)]
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct VcpuControlMetrics {
    pub runqueue_depth: u32,
    pub queue_delay_ns: u64,
    pub yield_count: u64,
    pub steal_count: u64,
}

/// Version-gated extension payload for control-plane timing metadata.
///
/// These bytes are stored in `VcpuControlBlock::extension_bytes` and are kept in
/// a raw `[u8; 28]` because the extension starts at offset 36B, which is not
/// naturally aligned for direct `u64` field access.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct VcpuControlTiming {
    /// Sticky guest hint for runnable delay that remains readable after a vCPU
    /// transitions out of the Active state.
    pub inactive_queue_delay_ns: u64,
    /// Guest-published scheduler-observed ParkRequest->ParkAck latency.
    pub last_park_latency_ns: u64,
    /// Monotonic counter incremented on every semantic timing update, including
    /// setting a new non-zero sample and clearing a stale one back to zero.
    ///
    /// On the raw wire image, the low bit is reserved as an in-progress marker
    /// for stable snapshot publication. `event_seq` is the decoded semantic
    /// counter seen by readers and tests.
    pub event_seq: u32,
    pub reserved: [u8; 8],
}

impl VcpuControlTiming {
    pub const INACTIVE_QUEUE_DELAY_OFFSET: usize = 0;
    pub const INACTIVE_QUEUE_DELAY_END: usize =
        Self::INACTIVE_QUEUE_DELAY_OFFSET + core::mem::size_of::<u64>();
    pub const LAST_PARK_LATENCY_OFFSET: usize = Self::INACTIVE_QUEUE_DELAY_END;
    pub const LAST_PARK_LATENCY_END: usize =
        Self::LAST_PARK_LATENCY_OFFSET + core::mem::size_of::<u64>();
    pub const EVENT_SEQ_OFFSET: usize = Self::LAST_PARK_LATENCY_END;
    pub const EVENT_SEQ_END: usize = Self::EVENT_SEQ_OFFSET + core::mem::size_of::<u32>();
    pub const RESERVED_OFFSET: usize = Self::EVENT_SEQ_END;
    pub const BYTE_LEN: usize = Self::RESERVED_OFFSET + core::mem::size_of::<[u8; 8]>();
    pub const WORD_BYTE_LEN: usize = core::mem::size_of::<u32>();
    pub const EVENT_SEQ_WORD_INDEX: usize = Self::EVENT_SEQ_OFFSET / Self::WORD_BYTE_LEN;
    pub const PAYLOAD_WORD_COUNT: usize = Self::EVENT_SEQ_WORD_INDEX;

    #[inline]
    pub const fn word_byte_offset(word_idx: usize) -> usize {
        word_idx * Self::WORD_BYTE_LEN
    }

    #[inline]
    pub const fn word_index(byte_offset: usize) -> usize {
        byte_offset / Self::WORD_BYTE_LEN
    }

    #[inline]
    pub const fn encode_event_seq(event_seq: u32, in_progress: bool) -> u32 {
        (event_seq << 1) | in_progress as u32
    }

    #[inline]
    pub const fn decode_event_seq(raw_event_seq: u32) -> u32 {
        raw_event_seq >> 1
    }

    #[inline]
    pub const fn raw_event_seq_in_progress(raw_event_seq: u32) -> bool {
        (raw_event_seq & 1) != 0
    }

    pub fn from_bytes(bytes: [u8; Self::BYTE_LEN]) -> Self {
        Self {
            inactive_queue_delay_ns: u64::from_le_bytes(
                bytes[Self::INACTIVE_QUEUE_DELAY_OFFSET..Self::INACTIVE_QUEUE_DELAY_END]
                    .try_into()
                    .unwrap(),
            ),
            last_park_latency_ns: u64::from_le_bytes(
                bytes[Self::LAST_PARK_LATENCY_OFFSET..Self::LAST_PARK_LATENCY_END]
                    .try_into()
                    .unwrap(),
            ),
            event_seq: Self::decode_event_seq(u32::from_le_bytes(
                bytes[Self::EVENT_SEQ_OFFSET..Self::EVENT_SEQ_END]
                    .try_into()
                    .unwrap(),
            )),
            reserved: bytes[Self::RESERVED_OFFSET..Self::BYTE_LEN]
                .try_into()
                .unwrap(),
        }
    }

    pub fn to_bytes(self) -> [u8; Self::BYTE_LEN] {
        let mut bytes = [0u8; Self::BYTE_LEN];
        bytes[Self::INACTIVE_QUEUE_DELAY_OFFSET..Self::INACTIVE_QUEUE_DELAY_END]
            .copy_from_slice(&self.inactive_queue_delay_ns.to_le_bytes());
        bytes[Self::LAST_PARK_LATENCY_OFFSET..Self::LAST_PARK_LATENCY_END]
            .copy_from_slice(&self.last_park_latency_ns.to_le_bytes());
        bytes[Self::EVENT_SEQ_OFFSET..Self::EVENT_SEQ_END]
            .copy_from_slice(&Self::encode_event_seq(self.event_seq, false).to_le_bytes());
        bytes[Self::RESERVED_OFFSET..Self::BYTE_LEN].copy_from_slice(&self.reserved);
        bytes
    }
}

const _: () = assert!(VcpuControlTiming::BYTE_LEN == 28);
const _: () = assert!(VcpuControlTiming::EVENT_SEQ_OFFSET == 16);
const _: () = assert!(VcpuControlTiming::EVENT_SEQ_WORD_INDEX == 4);

/// Commands from host (VMM) to guest (FluxOS)
#[repr(u8)]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ControlCommand {
    /// No command pending
    None = 0,
    /// Request vCPU to park (safe stop)
    ParkRequest = 1,
    /// Activate a dormant/parked vCPU
    Activate = 2,
}

impl From<u8> for ControlCommand {
    fn from(value: u8) -> Self {
        match value {
            1 => ControlCommand::ParkRequest,
            2 => ControlCommand::Activate,
            _ => ControlCommand::None,
        }
    }
}

/// Status from guest (FluxOS) to host (VMM)
#[repr(u8)]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ControlStatus {
    /// vCPU is idle/initial state
    Idle = 0,
    /// vCPU is actively running uThreads
    Running = 1,
    /// vCPU acknowledges a host reclaim request and is now reclaim-safe.
    ParkAck = 2,
    /// vCPU voluntarily enters the explicit idle/wait boundary.
    ///
    /// This still requires a host-owned wake to resume execution, but it does
    /// not imply that the vCPU is reclaim-safe for donor transfer.
    Yield = 3,
    /// vCPU remains host-active but has entered guest `hlt` with no runnable
    /// uThread. This is not an explicit yield boundary; it lets host-side
    /// Packet code distinguish "executing" from "active but halted" so it can
    /// deliver a virtual-NIC style wake without treating the vCPU as yielded.
    ActiveHalt = 4,
}

impl From<u8> for ControlStatus {
    fn from(value: u8) -> Self {
        match value {
            1 => ControlStatus::Running,
            2 => ControlStatus::ParkAck,
            3 => ControlStatus::Yield,
            4 => ControlStatus::ActiveHalt,
            _ => ControlStatus::Idle,
        }
    }
}

/// Semantic guest-side lifecycle signal derived from the raw wire status byte.
///
/// This keeps the ABI stable while letting host code reason in terms that
/// better reflect the protocol:
/// - `VoluntaryCede` means the guest reached an explicit idle/wait boundary.
/// - `ReclaimAck` means the guest reached the reclaim-safe park boundary.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum GuestSignal {
    Idle,
    Running,
    VoluntaryCede,
    ReclaimAck,
}

impl From<ControlStatus> for GuestSignal {
    fn from(status: ControlStatus) -> Self {
        match status {
            ControlStatus::Idle => GuestSignal::Idle,
            ControlStatus::Running | ControlStatus::ActiveHalt => GuestSignal::Running,
            ControlStatus::ParkAck => GuestSignal::ReclaimAck,
            ControlStatus::Yield => GuestSignal::VoluntaryCede,
        }
    }
}

impl ControlStatus {
    #[inline]
    pub fn guest_signal(self) -> GuestSignal {
        GuestSignal::from(self)
    }
}

/// Host-owned live-capacity snapshot derived from vCPU lifecycle state.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct RuntimeCapacitySnapshot {
    pub active_mask: u64,
    pub quiesced_mask: u64,
    pub generation: u64,
}

/// Guest-published runtime deadline snapshot.
///
/// `next_deadline_guest_tsc == RUNTIME_DEADLINE_NONE` means no deadline is
/// currently armed. Otherwise the value is a raw guest TSC deadline in the
/// same guest clock domain used by vCPU metrics.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RuntimeDeadlineSnapshot {
    pub next_deadline_guest_tsc: u64,
    pub source_mask: u64,
    pub armed_count: u64,
    pub fired_count: u64,
    pub cleared_count: u64,
    pub generation: u64,
}

impl RuntimeDeadlineSnapshot {
    #[inline]
    pub const fn no_deadline(&self) -> bool {
        self.next_deadline_guest_tsc == RUNTIME_DEADLINE_NONE || self.source_mask == 0
    }
}

impl Default for RuntimeDeadlineSnapshot {
    fn default() -> Self {
        Self {
            next_deadline_guest_tsc: RUNTIME_DEADLINE_NONE,
            source_mask: 0,
            armed_count: 0,
            fired_count: 0,
            cleared_count: 0,
            generation: 0,
        }
    }
}

/// Host-published runtime progress snapshot.
///
/// The host publishes source-specific sequence counters whenever a runtime
/// subsystem has work that should be serviced by scheduler-owned guest runtime
/// progress rather than normal app-thread runqueue work.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct RuntimeProgressSnapshot {
    pub source_mask: u64,
    pub packet_rx_seq: u64,
    pub packet_tx_space_seq: u64,
    pub packet_timer_seq: u64,
    pub publish_count: u64,
    pub generation: u64,
}

/// Host-published lane-scoped runtime progress snapshot.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct RuntimeProgressLaneSnapshot {
    pub packet_rx_seq: u64,
    pub packet_tx_space_seq: u64,
    pub packet_timer_seq: u64,
    pub publish_count: u64,
    pub generation: u64,
}

/// Host-owned runtime-capacity block shared with the guest.
///
/// `raw_generation` implements a seqlock-style stable snapshot protocol:
/// even values are stable snapshots, odd values indicate an in-progress write.
#[repr(C, align(64))]
pub struct RuntimeCapacityBlock {
    pub raw_generation: AtomicU64,
    pub active_mask: AtomicU64,
    pub quiesced_mask: AtomicU64,
    pub abi_version: u32,
    pub reserved: [u8; 36],
}

impl RuntimeCapacityBlock {
    pub const fn new() -> Self {
        Self {
            raw_generation: AtomicU64::new(0),
            active_mask: AtomicU64::new(0),
            quiesced_mask: AtomicU64::new(0),
            abi_version: RUNTIME_CAPACITY_ABI_VERSION,
            reserved: [0u8; 36],
        }
    }

    #[inline]
    pub const fn encode_generation(generation: u64, in_progress: bool) -> u64 {
        (generation << 1) | in_progress as u64
    }

    #[inline]
    pub const fn decode_generation(raw_generation: u64) -> u64 {
        raw_generation >> 1
    }

    #[inline]
    pub const fn raw_generation_in_progress(raw_generation: u64) -> bool {
        (raw_generation & 1) != 0
    }

    pub fn stable_snapshot(&self) -> RuntimeCapacitySnapshot {
        loop {
            let raw_before = self.raw_generation.load(Ordering::Acquire);
            if Self::raw_generation_in_progress(raw_before) {
                core::hint::spin_loop();
                continue;
            }

            compiler_fence(Ordering::Acquire);
            let active_mask = self.active_mask.load(Ordering::Relaxed);
            let quiesced_mask = self.quiesced_mask.load(Ordering::Relaxed);
            compiler_fence(Ordering::Acquire);

            let raw_after = self.raw_generation.load(Ordering::Acquire);
            if raw_before == raw_after && !Self::raw_generation_in_progress(raw_after) {
                return RuntimeCapacitySnapshot {
                    active_mask,
                    quiesced_mask,
                    generation: Self::decode_generation(raw_after),
                };
            }

            core::hint::spin_loop();
        }
    }
}

impl Default for RuntimeCapacityBlock {
    fn default() -> Self {
        Self::new()
    }
}

/// Guest-owned runtime deadline block shared with the host.
///
/// It holds one deadline for the whole VM, the first TCP timer of all Packet lanes,
/// and the host reads it only for VMs in `Packet` mode. It does not name a vCPU: the
/// host picks a lane to wake. For threads that sleep, see [`SleepDeadlines`].
///
/// `raw_generation` implements a seqlock-style stable snapshot protocol:
/// even values are stable snapshots, odd values indicate an in-progress write.
#[repr(C, align(64))]
pub struct RuntimeDeadlineBlock {
    pub raw_generation: AtomicU64,
    pub next_deadline_guest_tsc: AtomicU64,
    pub source_mask: AtomicU64,
    pub armed_count: AtomicU64,
    pub fired_count: AtomicU64,
    pub cleared_count: AtomicU64,
    pub abi_version: u32,
    pub flags: u32,
    pub reserved: [u8; 8],
}

impl RuntimeDeadlineBlock {
    pub const fn new() -> Self {
        Self {
            raw_generation: AtomicU64::new(0),
            next_deadline_guest_tsc: AtomicU64::new(RUNTIME_DEADLINE_NONE),
            source_mask: AtomicU64::new(0),
            armed_count: AtomicU64::new(0),
            fired_count: AtomicU64::new(0),
            cleared_count: AtomicU64::new(0),
            abi_version: RUNTIME_DEADLINE_ABI_VERSION,
            flags: 0,
            reserved: [0u8; 8],
        }
    }

    #[inline]
    pub const fn encode_generation(generation: u64, in_progress: bool) -> u64 {
        (generation << 1) | in_progress as u64
    }

    #[inline]
    pub const fn decode_generation(raw_generation: u64) -> u64 {
        raw_generation >> 1
    }

    #[inline]
    pub const fn raw_generation_in_progress(raw_generation: u64) -> bool {
        (raw_generation & 1) != 0
    }

    /// Try to read a bounded seqlock snapshot.
    ///
    /// Host dataplanes use this for guest-owned publications so a guest that is
    /// parked or preempted mid-write cannot spin the host forever.
    pub fn try_stable_snapshot(&self) -> Option<RuntimeDeadlineSnapshot> {
        for _ in 0..RUNTIME_SEQLOCK_SNAPSHOT_RETRIES {
            let raw_before = self.raw_generation.load(Ordering::Acquire);
            if Self::raw_generation_in_progress(raw_before) {
                core::hint::spin_loop();
                continue;
            }

            compiler_fence(Ordering::Acquire);
            let next_deadline_guest_tsc = self.next_deadline_guest_tsc.load(Ordering::Relaxed);
            let source_mask = self.source_mask.load(Ordering::Relaxed);
            let armed_count = self.armed_count.load(Ordering::Relaxed);
            let fired_count = self.fired_count.load(Ordering::Relaxed);
            let cleared_count = self.cleared_count.load(Ordering::Relaxed);
            compiler_fence(Ordering::Acquire);

            let raw_after = self.raw_generation.load(Ordering::Acquire);
            if raw_before == raw_after && !Self::raw_generation_in_progress(raw_after) {
                return Some(RuntimeDeadlineSnapshot {
                    next_deadline_guest_tsc,
                    source_mask,
                    armed_count,
                    fired_count,
                    cleared_count,
                    generation: Self::decode_generation(raw_after),
                });
            }

            core::hint::spin_loop();
        }
        None
    }

    pub fn stable_snapshot(&self) -> RuntimeDeadlineSnapshot {
        loop {
            if let Some(snapshot) = self.try_stable_snapshot() {
                return snapshot;
            }
        }
    }
}

impl Default for RuntimeDeadlineBlock {
    fn default() -> Self {
        Self::new()
    }
}

/// Host-owned runtime progress block shared with the guest.
///
/// `raw_generation` implements a seqlock-style stable snapshot protocol:
/// even values are stable snapshots, odd values indicate an in-progress write.
#[repr(C, align(64))]
pub struct RuntimeProgressBlock {
    pub raw_generation: AtomicU64,
    pub source_mask: AtomicU64,
    pub packet_rx_seq: AtomicU64,
    pub packet_tx_space_seq: AtomicU64,
    pub packet_timer_seq: AtomicU64,
    pub publish_count: AtomicU64,
    pub abi_version: u32,
    pub flags: u32,
    pub reserved: [u8; 8],
}

impl RuntimeProgressBlock {
    pub const fn new() -> Self {
        Self {
            raw_generation: AtomicU64::new(0),
            source_mask: AtomicU64::new(0),
            packet_rx_seq: AtomicU64::new(0),
            packet_tx_space_seq: AtomicU64::new(0),
            packet_timer_seq: AtomicU64::new(0),
            publish_count: AtomicU64::new(0),
            abi_version: RUNTIME_PROGRESS_ABI_VERSION,
            flags: 0,
            reserved: [0u8; 8],
        }
    }

    #[inline]
    pub const fn encode_generation(generation: u64, in_progress: bool) -> u64 {
        (generation << 1) | in_progress as u64
    }

    #[inline]
    pub const fn decode_generation(raw_generation: u64) -> u64 {
        raw_generation >> 1
    }

    #[inline]
    pub const fn raw_generation_in_progress(raw_generation: u64) -> bool {
        (raw_generation & 1) != 0
    }

    /// Try to read a bounded seqlock snapshot.
    ///
    /// This keeps host pollers robust if a writer is interrupted while the
    /// generation word is marked in progress.
    pub fn try_stable_snapshot(&self) -> Option<RuntimeProgressSnapshot> {
        for _ in 0..RUNTIME_SEQLOCK_SNAPSHOT_RETRIES {
            let raw_before = self.raw_generation.load(Ordering::Acquire);
            if Self::raw_generation_in_progress(raw_before) {
                core::hint::spin_loop();
                continue;
            }

            compiler_fence(Ordering::Acquire);
            let source_mask = self.source_mask.load(Ordering::Relaxed);
            let packet_rx_seq = self.packet_rx_seq.load(Ordering::Relaxed);
            let packet_tx_space_seq = self.packet_tx_space_seq.load(Ordering::Relaxed);
            let packet_timer_seq = self.packet_timer_seq.load(Ordering::Relaxed);
            let publish_count = self.publish_count.load(Ordering::Relaxed);
            compiler_fence(Ordering::Acquire);

            let raw_after = self.raw_generation.load(Ordering::Acquire);
            if raw_before == raw_after && !Self::raw_generation_in_progress(raw_after) {
                return Some(RuntimeProgressSnapshot {
                    source_mask,
                    packet_rx_seq,
                    packet_tx_space_seq,
                    packet_timer_seq,
                    publish_count,
                    generation: Self::decode_generation(raw_after),
                });
            }

            core::hint::spin_loop();
        }
        None
    }

    pub fn stable_snapshot(&self) -> RuntimeProgressSnapshot {
        loop {
            if let Some(snapshot) = self.try_stable_snapshot() {
                return snapshot;
            }
        }
    }
}

impl Default for RuntimeProgressBlock {
    fn default() -> Self {
        Self::new()
    }
}

/// Per-lane source sequence counters in [`RuntimeProgressLaneBlock`].
#[repr(C)]
pub struct RuntimeProgressLane {
    pub packet_rx_seq: AtomicU64,
    pub packet_tx_space_seq: AtomicU64,
    pub packet_timer_seq: AtomicU64,
}

impl RuntimeProgressLane {
    pub const fn new() -> Self {
        Self {
            packet_rx_seq: AtomicU64::new(0),
            packet_tx_space_seq: AtomicU64::new(0),
            packet_timer_seq: AtomicU64::new(0),
        }
    }
}

impl Default for RuntimeProgressLane {
    fn default() -> Self {
        Self::new()
    }
}

/// Host-owned lane-scoped runtime progress block shared with the guest.
///
/// The global [`RuntimeProgressBlock`] remains the aggregate/fallback surface.
/// This block lets the host steer progress to a preferred scheduler lane while
/// preserving one stable seqlock snapshot around all lane counters.
#[repr(C, align(64))]
pub struct RuntimeProgressLaneBlock {
    pub raw_generation: AtomicU64,
    pub publish_count: AtomicU64,
    pub source_mask: AtomicU64,
    pub lane_mask: AtomicU64,
    pub abi_version: u32,
    pub lane_count: u32,
    pub flags: u32,
    pub reserved: [u8; 20],
    pub lanes: [RuntimeProgressLane; RUNTIME_PROGRESS_LANE_COUNT],
}

impl RuntimeProgressLaneBlock {
    pub const fn new() -> Self {
        Self {
            raw_generation: AtomicU64::new(0),
            publish_count: AtomicU64::new(0),
            source_mask: AtomicU64::new(0),
            lane_mask: AtomicU64::new(0),
            abi_version: RUNTIME_PROGRESS_LANE_ABI_VERSION,
            lane_count: RUNTIME_PROGRESS_LANE_COUNT as u32,
            flags: 0,
            reserved: [0u8; 20],
            lanes: [const { RuntimeProgressLane::new() }; RUNTIME_PROGRESS_LANE_COUNT],
        }
    }

    #[inline]
    pub const fn encode_generation(generation: u64, in_progress: bool) -> u64 {
        (generation << 1) | in_progress as u64
    }

    #[inline]
    pub const fn decode_generation(raw_generation: u64) -> u64 {
        raw_generation >> 1
    }

    #[inline]
    pub const fn raw_generation_in_progress(raw_generation: u64) -> bool {
        (raw_generation & 1) != 0
    }

    /// Try to read a bounded seqlock snapshot for one lane.
    pub fn try_stable_lane_snapshot(&self, lane_id: usize) -> Option<RuntimeProgressLaneSnapshot> {
        let lane = self.lanes.get(lane_id)?;
        for _ in 0..RUNTIME_SEQLOCK_SNAPSHOT_RETRIES {
            let raw_before = self.raw_generation.load(Ordering::Acquire);
            if Self::raw_generation_in_progress(raw_before) {
                core::hint::spin_loop();
                continue;
            }

            compiler_fence(Ordering::Acquire);
            let packet_rx_seq = lane.packet_rx_seq.load(Ordering::Relaxed);
            let packet_tx_space_seq = lane.packet_tx_space_seq.load(Ordering::Relaxed);
            let packet_timer_seq = lane.packet_timer_seq.load(Ordering::Relaxed);
            let publish_count = self.publish_count.load(Ordering::Relaxed);
            compiler_fence(Ordering::Acquire);

            let raw_after = self.raw_generation.load(Ordering::Acquire);
            if raw_before == raw_after && !Self::raw_generation_in_progress(raw_after) {
                return Some(RuntimeProgressLaneSnapshot {
                    packet_rx_seq,
                    packet_tx_space_seq,
                    packet_timer_seq,
                    publish_count,
                    generation: Self::decode_generation(raw_after),
                });
            }

            core::hint::spin_loop();
        }
        None
    }

    pub fn stable_lane_snapshot(&self, lane_id: usize) -> Option<RuntimeProgressLaneSnapshot> {
        self.lanes.get(lane_id)?;
        loop {
            if let Some(snapshot) = self.try_stable_lane_snapshot(lane_id) {
                return Some(snapshot);
            }
        }
    }
}

impl Default for RuntimeProgressLaneBlock {
    fn default() -> Self {
        Self::new()
    }
}

/// Per-lane runtime-yield generation state.
///
/// The guest publishes `scheduler_generation` whenever it changes runtime
/// execution generation, and publishes `current_run_start_tsc` when the current
/// generation represents a running uThread. The host requests a time-share yield
/// by copying the current generation into `yield_request_generation` and
/// injecting one preempt interrupt. Until the guest advances the generation,
/// duplicate host requests are suppressed without putting an ioctl or syscall
/// in the scheduler loop.
///
/// The vCPU writes its lane on every context switch, so each lane has a cache
/// line of its own.
#[repr(C, align(64))]
pub struct RuntimeYieldLane {
    pub yield_request_generation: AtomicU64,
    pub scheduler_generation: AtomicU64,
    pub current_run_start_tsc: AtomicU64,
}

impl RuntimeYieldLane {
    pub const fn new() -> Self {
        Self {
            yield_request_generation: AtomicU64::new(RUNTIME_YIELD_NONE),
            scheduler_generation: AtomicU64::new(0),
            current_run_start_tsc: AtomicU64::new(RUNTIME_YIELD_NO_RUNNER_TSC),
        }
    }
}

impl Default for RuntimeYieldLane {
    fn default() -> Self {
        Self::new()
    }
}

/// Shared runtime-yield request block.
#[repr(C, align(64))]
pub struct RuntimeYieldBlock {
    pub request_count: AtomicU64,
    pub suppressed_pending_count: AtomicU64,
    pub abi_version: u32,
    pub lane_count: u32,
    pub flags: u32,
    pub reserved: [u8; 36],
    pub lanes: [RuntimeYieldLane; RUNTIME_YIELD_LANE_COUNT],
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct RuntimeYieldLaneSnapshot {
    pub yield_request_generation: u64,
    pub scheduler_generation: u64,
    pub current_run_start_tsc: u64,
}

impl RuntimeYieldLaneSnapshot {
    #[inline]
    pub const fn is_running(self) -> bool {
        self.current_run_start_tsc != RUNTIME_YIELD_NO_RUNNER_TSC
    }
}

impl RuntimeYieldBlock {
    pub const fn new() -> Self {
        Self {
            request_count: AtomicU64::new(0),
            suppressed_pending_count: AtomicU64::new(0),
            abi_version: RUNTIME_YIELD_ABI_VERSION,
            lane_count: RUNTIME_YIELD_LANE_COUNT as u32,
            flags: 0,
            reserved: [0u8; 36],
            lanes: [const { RuntimeYieldLane::new() }; RUNTIME_YIELD_LANE_COUNT],
        }
    }

    pub fn publish_scheduler_generation(&self, lane_id: usize, generation: u64) -> bool {
        let Some(lane) = self.lanes.get(lane_id) else {
            return false;
        };
        lane.current_run_start_tsc
            .store(RUNTIME_YIELD_NO_RUNNER_TSC, Ordering::Release);
        lane.scheduler_generation
            .store(generation, Ordering::Release);
        true
    }

    pub fn publish_running_generation(
        &self,
        lane_id: usize,
        generation: u64,
        run_start_tsc: u64,
    ) -> bool {
        let Some(lane) = self.lanes.get(lane_id) else {
            return false;
        };
        lane.current_run_start_tsc
            .store(run_start_tsc, Ordering::Release);
        lane.scheduler_generation
            .store(generation, Ordering::Release);
        true
    }

    pub fn lane_snapshot(&self, lane_id: usize) -> Option<RuntimeYieldLaneSnapshot> {
        let lane = self.lanes.get(lane_id)?;
        let scheduler_generation = lane.scheduler_generation.load(Ordering::Acquire);
        let current_run_start_tsc = lane.current_run_start_tsc.load(Ordering::Acquire);
        let yield_request_generation = lane.yield_request_generation.load(Ordering::Acquire);
        Some(RuntimeYieldLaneSnapshot {
            yield_request_generation,
            scheduler_generation,
            current_run_start_tsc,
        })
    }

    /// Publish a host yield request for the lane's current guest scheduler
    /// generation.
    ///
    /// Returns `true` only when the caller should inject a preempt interrupt.
    /// A `false` return means a request for the current scheduler generation is
    /// already pending and the host should wait for the guest to advance.
    pub fn request_yield_for_lane(&self, lane_id: usize) -> Option<bool> {
        let lane = self.lanes.get(lane_id)?;
        let scheduler_generation = lane.scheduler_generation.load(Ordering::Acquire);
        if lane.current_run_start_tsc.load(Ordering::Acquire) == RUNTIME_YIELD_NO_RUNNER_TSC {
            return Some(false);
        }
        if lane.yield_request_generation.load(Ordering::Acquire) == scheduler_generation {
            self.suppressed_pending_count
                .fetch_add(1, Ordering::Relaxed);
            return Some(false);
        }

        lane.yield_request_generation
            .store(scheduler_generation, Ordering::Release);
        self.request_count.fetch_add(1, Ordering::Relaxed);
        Some(true)
    }

    pub fn yield_requested_for_generation(&self, lane_id: usize, generation: u64) -> bool {
        self.lanes
            .get(lane_id)
            .is_some_and(|lane| lane.yield_request_generation.load(Ordering::Acquire) == generation)
    }
}

impl Default for RuntimeYieldBlock {
    fn default() -> Self {
        Self::new()
    }
}

/// Per-vCPU control block for MMIO communication.
///
/// Layout (64 bytes total, cache-line aligned):
/// - Offset 0: `command` (u8) - host-owned, guest-readable
/// - Offset 1: `status` (u8) - guest-owned, host-readable
/// - Offset 2: `vcpu_id` (u8) - immutable identity byte
/// - Offset 3: `_pad0` (u8) - alignment padding
/// - Offset 4: `runqueue_depth` (u32) - guest-owned, count of runnable uThreads
/// - Offset 8: `queue_delay_ns` (u64) - guest-owned, nanoseconds
/// - Offset 16: `yield_count` (u64) - guest-owned, cumulative voluntary yields
/// - Offset 24: `steal_count` (u64) - guest-owned, cumulative work steals
/// - Offset 32: `abi_version` (u32) - shared ABI version, set once at init
/// - Offset 36: `extension_bytes` (28 bytes) - reserved extension budget
#[repr(C, align(64))]
#[derive(Debug, Clone, Copy)]
pub struct VcpuControlBlock {
    /// Command from host to guest.
    pub command: u8,
    /// Status from guest to host.
    pub status: u8,
    /// vCPU identifier.
    pub vcpu_id: u8,
    /// Padding for alignment.
    pub _pad0: u8,

    // --- Metrics fields (guest writes, host reads) ---
    /// Number of runnable uThreads in this vCPU's run queue.
    /// High values indicate demand for more cores.
    pub runqueue_depth: u32,
    /// Latest average uThread queueing delay in nanoseconds.
    /// Primary signal for active-core granting decisions.
    pub queue_delay_ns: u64,
    /// Cumulative count of voluntary yields (vCPU had no work).
    /// High rates indicate surplus cores.
    pub yield_count: u64,
    /// Cumulative count of work steals from other vCPUs.
    /// High rates indicate load imbalance.
    pub steal_count: u64,

    /// Shared ABI version for this block.
    pub abi_version: u32,
    /// Reserved extension budget for future control-plane fields.
    pub extension_bytes: [u8; 28],
}

impl VcpuControlBlock {
    /// Create a new control block with given vCPU ID
    pub const fn new(vcpu_id: u8) -> Self {
        // Initialize `extension_bytes` with the `oldest_ready_tsc` sentinel
        // (`u64::MAX` LE) at offset `OLDEST_READY_TSC_EXT_OFFSET`. Initializing
        // to sentinel — rather than zero — prevents bring-up false positives
        // where the host would compute `delay = guest_now - 0 ≈ entire guest
        // uptime` and immediately flag the VM as congested.
        let mut extension_bytes = [0u8; 28];
        let sentinel = u64::MAX.to_le_bytes();
        let mut i = 0;
        while i < 8 {
            extension_bytes[OLDEST_READY_TSC_EXT_OFFSET + i] = sentinel[i];
            i += 1;
        }

        Self {
            command: ControlCommand::None as u8,
            status: ControlStatus::Idle as u8,
            vcpu_id,
            _pad0: 0,
            runqueue_depth: 0,
            queue_delay_ns: 0,
            yield_count: 0,
            steal_count: 0,
            abi_version: CONTROL_PLANE_ABI_VERSION,
            extension_bytes,
        }
    }

    /// Volatile-read the guest-published `oldest_ready_tsc` (raw guest TSC of
    /// the oldest runnable thread on this vCPU).
    ///
    /// Returns `u64::MAX` when the vCPU's runqueue is empty. This is a sentinel:
    /// host callers must short-circuit on it.
    ///
    /// The value is a single 8-byte aligned word at block offset 56 and is
    /// atomic under x86-64 semantics (SDM Vol 3A §8.1.1); `Relaxed` ordering is
    /// sufficient because each vCPU is the sole writer of its own field.
    pub fn oldest_ready_tsc(&self) -> u64 {
        // SAFETY: `extension_bytes` is `[u8; 28]` and
        // `OLDEST_READY_TSC_EXT_OFFSET + 8 == 28` is within bounds. The block
        // is `repr(C, align(64))`; `extension_bytes` starts at block offset 36,
        // so `extension_bytes + 20` lands at block offset 56 which is 8-byte
        // aligned — safe for a `*const u64` volatile read.
        let base = core::ptr::addr_of!(self.extension_bytes).cast::<u8>();
        let ptr = unsafe { base.add(OLDEST_READY_TSC_EXT_OFFSET) }.cast::<u64>();
        unsafe { core::ptr::read_volatile(ptr) }
    }

    /// Volatile-write the guest-published `oldest_ready_tsc` value.
    ///
    /// See `oldest_ready_tsc` for alignment/ordering rationale. Writing the
    /// sentinel `u64::MAX` signals an empty runqueue.
    pub fn set_oldest_ready_tsc(&mut self, tsc: u64) {
        let base = core::ptr::addr_of_mut!(self.extension_bytes).cast::<u8>();
        let ptr = unsafe { base.add(OLDEST_READY_TSC_EXT_OFFSET) }.cast::<u64>();
        unsafe { core::ptr::write_volatile(ptr, tsc) };
    }

    /// Publish a command to the guest, replacing one it has not taken yet.
    ///
    /// # Safety
    /// `block` must point to a live control block.
    #[inline(always)]
    pub unsafe fn publish_command(block: *mut Self, command: ControlCommand) {
        unsafe { AtomicU8::from_ptr(&raw mut (*block).command) }
            .store(command as u8, Ordering::Release);
    }

    /// Take the pending command, leaving `None` in its place.
    ///
    /// Reading the command and clearing it is one step. A separate clear would
    /// erase a newer command that the host published in between.
    ///
    /// # Safety
    /// `block` must point to a live control block.
    #[inline(always)]
    pub unsafe fn take_command(block: *mut Self) -> ControlCommand {
        let command = unsafe { AtomicU8::from_ptr(&raw mut (*block).command) };
        // Polled on every scheduler pass, so leave the cache line shared when idle.
        if command.load(Ordering::Relaxed) == ControlCommand::None as u8 {
            return ControlCommand::None;
        }
        ControlCommand::from(command.swap(ControlCommand::None as u8, Ordering::AcqRel))
    }

    /// Get the command as enum
    pub fn command(&self) -> ControlCommand {
        ControlCommand::from(self.command)
    }

    /// Get the status as enum
    pub fn status(&self) -> ControlStatus {
        ControlStatus::from(self.status)
    }

    /// Return the guest-published metrics snapshot for this block.
    pub fn metrics(&self) -> VcpuControlMetrics {
        VcpuControlMetrics {
            runqueue_depth: self.runqueue_depth,
            queue_delay_ns: self.queue_delay_ns,
            yield_count: self.yield_count,
            steal_count: self.steal_count,
        }
    }

    /// Return the version-gated timing extension for this block.
    ///
    /// Bytes [`VcpuControlTiming::RESERVED_OFFSET`..`VcpuControlTiming::BYTE_LEN`]
    /// of the extension now belong to `oldest_ready_tsc` (see
    /// `OLDEST_READY_TSC_EXT_OFFSET`). They are masked out here so that the
    /// returned `VcpuControlTiming.reserved` stays zero — `VcpuControlTiming`
    /// only owns bytes [0..`RESERVED_OFFSET`] on the wire.
    pub fn timing(&self) -> VcpuControlTiming {
        let mut bytes = [0u8; VcpuControlTiming::BYTE_LEN];
        bytes[..VcpuControlTiming::RESERVED_OFFSET]
            .copy_from_slice(&self.extension_bytes[..VcpuControlTiming::RESERVED_OFFSET]);
        VcpuControlTiming::from_bytes(bytes)
    }

    /// Replace the version-gated timing extension for this block.
    ///
    /// Only writes bytes [0..`VcpuControlTiming::RESERVED_OFFSET`] — the trailing
    /// 8 bytes at [`RESERVED_OFFSET`..`BYTE_LEN`] belong to `oldest_ready_tsc`
    /// and must not be clobbered via this path. Use `set_oldest_ready_tsc` for
    /// that field.
    pub fn set_timing(&mut self, timing: VcpuControlTiming) {
        let bytes = timing.to_bytes();
        self.extension_bytes[..VcpuControlTiming::RESERVED_OFFSET]
            .copy_from_slice(&bytes[..VcpuControlTiming::RESERVED_OFFSET]);
    }
}

impl Default for VcpuControlBlock {
    fn default() -> Self {
        Self::new(0)
    }
}

/// When an inactive vCPU has to run again for a thread that sleeps on it, in
/// guest TSC.
///
/// A vCPU ends the timed waits of its threads itself, and no other vCPU can do it
/// for the pinned ones. While it has no core it cannot see that the time is up,
/// so the host has to wake it then.
///
/// Only the vCPU itself writes its entry, before it reports that it stops and
/// after it resumes. The queue metrics are not suited for this: other vCPUs write
/// them too when they enqueue or steal threads, and could erase the deadline.
/// Neither is [`RuntimeDeadlineBlock`]: it has one deadline for the whole VM, so it
/// cannot tell which vCPU has to run, and it exists only for Packet TCP timers.
#[repr(C, align(64))]
pub struct SleepDeadlines {
    by_vcpu: [AtomicU64; SLEEP_DEADLINE_COUNT],
}

impl SleepDeadlines {
    pub const fn new() -> Self {
        Self {
            by_vcpu: [const { AtomicU64::new(SLEEP_DEADLINE_NONE) }; SLEEP_DEADLINE_COUNT],
        }
    }

    pub fn get(&self, vcpu_id: usize) -> u64 {
        self.by_vcpu[vcpu_id].load(Ordering::Acquire)
    }

    pub fn set(&self, vcpu_id: usize, deadline_guest_tsc: u64) {
        self.by_vcpu[vcpu_id].store(deadline_guest_tsc, Ordering::Release);
    }
}

impl Default for SleepDeadlines {
    fn default() -> Self {
        Self::new()
    }
}

/// Calculate the address of a vCPU's control block
#[inline]
pub const fn control_block_addr(vcpu_id: usize) -> u64 {
    CONTROL_PLANE_BASE + (vcpu_id as u64 * CONTROL_BLOCK_SIZE as u64)
}

/// Return the fixed address of the runtime-capacity block.
#[inline]
pub const fn runtime_capacity_block_addr() -> u64 {
    RUNTIME_CAPACITY_BASE
}

/// Return the fixed address of the runtime-deadline block.
#[inline]
pub const fn runtime_deadline_block_addr() -> u64 {
    RUNTIME_DEADLINE_BASE
}

/// Return the fixed address of the runtime-progress block.
#[inline]
pub const fn runtime_progress_block_addr() -> u64 {
    RUNTIME_PROGRESS_BASE
}

pub const fn runtime_progress_lane_block_addr() -> u64 {
    RUNTIME_PROGRESS_LANE_BASE
}

pub const fn runtime_yield_block_addr() -> u64 {
    RUNTIME_YIELD_BASE
}

#[cfg(test)]
mod tests {
    use super::*;
    use core::sync::atomic::AtomicPtr;

    #[test]
    fn taking_a_command_never_erases_a_newer_one() {
        const ROUNDS: u64 = 200_000;
        let mut block = unsafe { core::mem::zeroed::<VcpuControlBlock>() };
        let block = AtomicPtr::new(&raw mut block);
        let published = AtomicU64::new(0);
        let finished = AtomicU64::new(0);

        let erased = std::thread::scope(|scope| {
            let guest = scope.spawn(|| {
                let block = block.load(Ordering::Relaxed);
                let mut erased = 0u64;
                for round in 1..=ROUNDS {
                    loop {
                        // Read before taking: once set, `Activate` is already there.
                        let activate_published = published.load(Ordering::Acquire) == round;
                        match unsafe { VcpuControlBlock::take_command(block) } {
                            ControlCommand::Activate => break,
                            ControlCommand::None if activate_published => {
                                erased += 1;
                                break;
                            }
                            _ => core::hint::spin_loop(),
                        }
                    }
                    finished.store(round, Ordering::Release);
                }
                erased
            });

            let block = block.load(Ordering::Relaxed);
            for round in 1..=ROUNDS {
                unsafe {
                    VcpuControlBlock::publish_command(block, ControlCommand::ParkRequest);
                    for _ in 0..round % 64 {
                        core::hint::spin_loop();
                    }
                    VcpuControlBlock::publish_command(block, ControlCommand::Activate);
                }
                published.store(round, Ordering::Release);
                while finished.load(Ordering::Acquire) != round {
                    core::hint::spin_loop();
                }
            }
            guest.join().unwrap()
        });

        assert_eq!(erased, 0, "Activate erased in {erased} of {ROUNDS} rounds");
    }

    #[test]
    fn test_control_block_size() {
        assert_eq!(core::mem::size_of::<VcpuControlBlock>(), 64);
    }

    #[test]
    fn test_control_block_alignment() {
        assert_eq!(core::mem::align_of::<VcpuControlBlock>(), 64);
    }

    #[test]
    fn test_runtime_capacity_block_size() {
        assert_eq!(
            core::mem::size_of::<RuntimeCapacityBlock>(),
            RUNTIME_CAPACITY_BLOCK_SIZE
        );
    }

    #[test]
    fn test_runtime_capacity_block_alignment() {
        assert_eq!(core::mem::align_of::<RuntimeCapacityBlock>(), 64);
    }

    #[test]
    fn test_runtime_deadline_block_size() {
        assert_eq!(
            core::mem::size_of::<RuntimeDeadlineBlock>(),
            RUNTIME_DEADLINE_BLOCK_SIZE
        );
    }

    #[test]
    fn test_runtime_deadline_block_alignment() {
        assert_eq!(core::mem::align_of::<RuntimeDeadlineBlock>(), 64);
    }

    #[test]
    fn test_runtime_progress_block_size() {
        assert_eq!(
            core::mem::size_of::<RuntimeProgressBlock>(),
            RUNTIME_PROGRESS_BLOCK_SIZE
        );
    }

    #[test]
    fn test_runtime_progress_block_alignment() {
        assert_eq!(core::mem::align_of::<RuntimeProgressBlock>(), 64);
    }

    #[test]
    fn test_runtime_progress_lane_block_size() {
        assert_eq!(
            core::mem::size_of::<RuntimeProgressLaneBlock>(),
            RUNTIME_PROGRESS_LANE_BLOCK_SIZE
        );
        assert_eq!(RUNTIME_PROGRESS_LANE_BLOCK_SIZE, 1600);
    }

    #[test]
    fn test_runtime_progress_lane_block_alignment() {
        assert_eq!(core::mem::align_of::<RuntimeProgressLaneBlock>(), 64);
    }

    #[test]
    fn test_runtime_yield_block_size() {
        assert_eq!(
            core::mem::size_of::<RuntimeYieldBlock>(),
            RUNTIME_YIELD_BLOCK_SIZE
        );
        assert_eq!(RUNTIME_YIELD_BLOCK_SIZE, 4160);
    }

    #[test]
    fn test_runtime_yield_block_alignment() {
        assert_eq!(core::mem::align_of::<RuntimeYieldBlock>(), 64);
    }

    #[test]
    fn test_packet_default_lane_count_tracks_vcpu_lanes() {
        assert_eq!(packet_default_lane_count(0), 1);
        assert_eq!(packet_default_lane_count(1), 1);
        assert_eq!(packet_default_lane_count(2), 2);
        assert_eq!(packet_default_lane_count(4), 4);
        assert_eq!(packet_default_lane_count(63), 63);
        assert_eq!(packet_default_lane_count(64), PACKET_RUNTIME_MAX_LANES);
        assert_eq!(packet_default_lane_count(65), PACKET_RUNTIME_MAX_LANES);
    }

    #[test]
    fn test_packet_lane_mask_handles_full_lane_space() {
        assert_eq!(packet_lane_mask(63), (1u64 << 63) - 1);
        assert_eq!(packet_lane_mask(64), u64::MAX);
        assert_eq!(packet_lane_mask(65), u64::MAX);
    }

    #[test]
    fn test_packet_lane_owner_keeps_active_logical_lane() {
        assert_eq!(packet_progress_owner_for_logical_lane(4, 0b0101, 0), 0);
        assert_eq!(packet_progress_owner_for_logical_lane(4, 0b0101, 2), 2);
    }

    #[test]
    fn test_packet_lane_owner_remaps_inactive_lanes_to_active_vcpus() {
        assert_eq!(packet_progress_owner_for_logical_lane(4, 0b0101, 1), 0);
        assert_eq!(packet_progress_owner_for_logical_lane(4, 0b0101, 3), 2);
        assert!(packet_vcpu_owns_logical_lane(4, 0b0101, 0, 1));
        assert!(!packet_vcpu_owns_logical_lane(4, 0b0101, 1, 1));
    }

    #[test]
    fn test_packet_lane_owner_round_robins_only_inactive_lanes() {
        assert_eq!(packet_progress_owner_for_logical_lane(6, 0b101010, 0), 1);
        assert_eq!(packet_progress_owner_for_logical_lane(6, 0b101010, 2), 3);
        assert_eq!(packet_progress_owner_for_logical_lane(6, 0b101010, 4), 5);
        assert_eq!(packet_progress_owner_for_logical_lane(6, 0b101010, 1), 1);
        assert_eq!(packet_progress_owner_for_logical_lane(6, 0b101010, 3), 3);
        assert_eq!(packet_progress_owner_for_logical_lane(6, 0b101010, 5), 5);
    }

    #[test]
    fn test_packet_lane_owner_zero_active_returns_logical_hint() {
        assert_eq!(packet_progress_owner_for_logical_lane(4, 0, 3), 3);
        assert_eq!(packet_progress_owner_for_logical_lane(2, 0, 3), 1);
    }

    #[test]
    fn test_command_conversion() {
        assert_eq!(ControlCommand::from(0), ControlCommand::None);
        assert_eq!(ControlCommand::from(1), ControlCommand::ParkRequest);
        assert_eq!(ControlCommand::from(2), ControlCommand::Activate);
        assert_eq!(ControlCommand::from(255), ControlCommand::None);
    }

    #[test]
    fn test_status_conversion() {
        assert_eq!(ControlStatus::from(0), ControlStatus::Idle);
        assert_eq!(ControlStatus::from(1), ControlStatus::Running);
        assert_eq!(ControlStatus::from(2), ControlStatus::ParkAck);
        assert_eq!(ControlStatus::from(3), ControlStatus::Yield);
        assert_eq!(ControlStatus::from(4), ControlStatus::ActiveHalt);
        assert_eq!(ControlStatus::from(5), ControlStatus::Idle);
    }

    #[test]
    fn test_control_status_maps_to_semantic_guest_signal() {
        assert_eq!(ControlStatus::Idle.guest_signal(), GuestSignal::Idle);
        assert_eq!(ControlStatus::Running.guest_signal(), GuestSignal::Running);
        assert_eq!(
            ControlStatus::ActiveHalt.guest_signal(),
            GuestSignal::Running
        );
        assert_eq!(
            ControlStatus::Yield.guest_signal(),
            GuestSignal::VoluntaryCede
        );
        assert_eq!(
            ControlStatus::ParkAck.guest_signal(),
            GuestSignal::ReclaimAck
        );
    }

    #[test]
    fn test_control_block_addr() {
        assert_eq!(control_block_addr(0), CONTROL_PLANE_BASE);
        assert_eq!(control_block_addr(1), CONTROL_PLANE_BASE + 64);
        assert_eq!(control_block_addr(2), CONTROL_PLANE_BASE + 128);
    }

    #[test]
    fn test_runtime_capacity_block_addr() {
        assert_eq!(runtime_capacity_block_addr(), RUNTIME_CAPACITY_BASE);
    }

    #[test]
    fn test_runtime_deadline_block_addr() {
        assert_eq!(
            runtime_deadline_block_addr(),
            RUNTIME_CAPACITY_BASE + RUNTIME_CAPACITY_BLOCK_SIZE as u64
        );
    }

    #[test]
    fn test_runtime_progress_block_addr() {
        assert_eq!(
            runtime_progress_block_addr(),
            RUNTIME_DEADLINE_BASE + RUNTIME_DEADLINE_BLOCK_SIZE as u64
        );
    }

    #[test]
    fn test_runtime_progress_lane_block_addr() {
        assert_eq!(
            runtime_progress_lane_block_addr(),
            RUNTIME_PROGRESS_BASE + RUNTIME_PROGRESS_BLOCK_SIZE as u64
        );
    }

    #[test]
    fn sleep_deadlines_start_empty_and_are_per_vcpu() {
        let deadlines = SleepDeadlines::new();
        deadlines.set(SLEEP_DEADLINE_COUNT - 1, 7);
        assert_eq!(deadlines.get(SLEEP_DEADLINE_COUNT - 1), 7);
        assert_eq!(deadlines.get(0), SLEEP_DEADLINE_NONE);
    }

    #[test]
    fn runtime_yield_lanes_do_not_share_cache_lines() {
        let line = |lane: usize| {
            (runtime_yield_block_addr() as usize
                + core::mem::offset_of!(RuntimeYieldBlock, lanes)
                + lane * core::mem::size_of::<RuntimeYieldLane>())
                / 64
        };
        assert_eq!(core::mem::size_of::<RuntimeYieldLane>(), 64);
        for lane in 1..RUNTIME_YIELD_LANE_COUNT {
            assert_eq!(line(lane), line(lane - 1) + 1);
        }
    }

    #[test]
    fn test_runtime_yield_request_coalesces_until_scheduler_advances() {
        let block = RuntimeYieldBlock::new();
        assert!(block.publish_running_generation(2, 7, 100));
        assert_eq!(block.request_yield_for_lane(2), Some(true));
        assert!(block.yield_requested_for_generation(2, 7));
        assert_eq!(block.request_yield_for_lane(2), Some(false));

        assert!(block.publish_running_generation(2, 8, 200));
        assert_eq!(block.request_yield_for_lane(2), Some(true));
        assert!(block.yield_requested_for_generation(2, 8));
        assert_eq!(block.request_count.load(Ordering::Relaxed), 2);
        assert_eq!(block.suppressed_pending_count.load(Ordering::Relaxed), 1);
    }

    #[test]
    fn test_runtime_yield_snapshot_tracks_runner_state() {
        let block = RuntimeYieldBlock::new();
        assert!(block.publish_scheduler_generation(3, 4));
        let idle = block.lane_snapshot(3).unwrap();
        assert_eq!(idle.scheduler_generation, 4);
        assert!(!idle.is_running());
        assert_eq!(block.request_yield_for_lane(3), Some(false));

        assert!(block.publish_running_generation(3, 5, 9_000));
        let running = block.lane_snapshot(3).unwrap();
        assert_eq!(running.scheduler_generation, 5);
        assert_eq!(running.current_run_start_tsc, 9_000);
        assert!(running.is_running());
        assert_eq!(block.request_yield_for_lane(3), Some(true));
    }

    #[test]
    fn test_control_block_layout_and_version() {
        assert_eq!(core::mem::offset_of!(VcpuControlBlock, command), 0);
        assert_eq!(core::mem::offset_of!(VcpuControlBlock, status), 1);
        assert_eq!(core::mem::offset_of!(VcpuControlBlock, vcpu_id), 2);
        assert_eq!(core::mem::offset_of!(VcpuControlBlock, runqueue_depth), 4);
        assert_eq!(core::mem::offset_of!(VcpuControlBlock, queue_delay_ns), 8);
        assert_eq!(core::mem::offset_of!(VcpuControlBlock, yield_count), 16);
        assert_eq!(core::mem::offset_of!(VcpuControlBlock, steal_count), 24);
        assert_eq!(core::mem::offset_of!(VcpuControlBlock, abi_version), 32);
        assert_eq!(core::mem::offset_of!(VcpuControlBlock, extension_bytes), 36);

        let block = VcpuControlBlock::new(7);
        assert_eq!(block.vcpu_id, 7);
        assert_eq!(block.abi_version, CONTROL_PLANE_ABI_VERSION);
        // bytes 0..20 remain zeroed; bytes 20..28 carry the oldest_ready_tsc
        // sentinel (`u64::MAX` LE) — see `OLDEST_READY_TSC_EXT_OFFSET`.
        let mut expected_ext = [0u8; 28];
        expected_ext[OLDEST_READY_TSC_EXT_OFFSET..OLDEST_READY_TSC_EXT_OFFSET + 8]
            .copy_from_slice(&u64::MAX.to_le_bytes());
        assert_eq!(block.extension_bytes, expected_ext);
    }

    #[test]
    fn test_control_block_size_unchanged() {
        // Guard against accidental layout growth when adding `oldest_ready_tsc`.
        assert_eq!(core::mem::size_of::<VcpuControlBlock>(), 64);
    }

    #[test]
    fn test_oldest_ready_tsc_offset() {
        let block = VcpuControlBlock::new(0);
        let block_base = &block as *const VcpuControlBlock as usize;
        let ext_base = core::ptr::addr_of!(block.extension_bytes) as *const u8 as usize;
        let oldest_field_offset = ext_base - block_base + OLDEST_READY_TSC_EXT_OFFSET;
        assert_eq!(oldest_field_offset, 56);
    }

    #[test]
    fn test_oldest_ready_tsc_init_sentinel() {
        let block = VcpuControlBlock::new(0);
        assert_eq!(block.oldest_ready_tsc(), u64::MAX);
    }

    #[test]
    fn test_oldest_ready_tsc_roundtrip() {
        let mut block = VcpuControlBlock::new(0);
        block.set_oldest_ready_tsc(0xDEAD_BEEF);
        assert_eq!(block.oldest_ready_tsc(), 0xDEAD_BEEF);
    }

    #[test]
    fn test_metrics_snapshot_is_named_and_zeroed() {
        let block = VcpuControlBlock::new(0);
        let metrics = block.metrics();

        assert_eq!(metrics, VcpuControlMetrics::default());
        assert_eq!(metrics.runqueue_depth, 0);
        assert_eq!(metrics.queue_delay_ns, 0);
        assert_eq!(metrics.yield_count, 0);
        assert_eq!(metrics.steal_count, 0);
    }

    #[test]
    fn test_timing_extension_roundtrips_through_bytes() {
        let timing = VcpuControlTiming {
            inactive_queue_delay_ns: 2_400,
            last_park_latency_ns: 1_750,
            event_seq: 7,
            reserved: [0u8; 8],
        };

        let bytes = timing.to_bytes();

        assert_eq!(bytes.len(), VcpuControlTiming::BYTE_LEN);
        assert_eq!(VcpuControlTiming::from_bytes(bytes), timing);
    }

    #[test]
    fn test_timing_extension_layout_helpers_match_wire_image() {
        assert_eq!(VcpuControlTiming::INACTIVE_QUEUE_DELAY_OFFSET, 0);
        assert_eq!(VcpuControlTiming::LAST_PARK_LATENCY_OFFSET, 8);
        assert_eq!(VcpuControlTiming::EVENT_SEQ_OFFSET, 16);
        assert_eq!(VcpuControlTiming::RESERVED_OFFSET, 20);
        assert_eq!(VcpuControlTiming::EVENT_SEQ_WORD_INDEX, 4);
        assert_eq!(VcpuControlTiming::PAYLOAD_WORD_COUNT, 4);
        assert_eq!(VcpuControlTiming::word_byte_offset(3), 12);
        assert_eq!(
            VcpuControlTiming::word_index(VcpuControlTiming::EVENT_SEQ_OFFSET),
            4
        );
    }

    #[test]
    fn test_control_block_timing_extension_defaults_to_zeroed() {
        let block = VcpuControlBlock::new(1);

        assert_eq!(block.timing(), VcpuControlTiming::default());
    }

    #[test]
    fn test_runtime_capacity_generation_encoding() {
        let raw = RuntimeCapacityBlock::encode_generation(7, true);
        assert_eq!(RuntimeCapacityBlock::decode_generation(raw), 7);
        assert!(RuntimeCapacityBlock::raw_generation_in_progress(raw));
        assert!(!RuntimeCapacityBlock::raw_generation_in_progress(
            RuntimeCapacityBlock::encode_generation(7, false)
        ));
    }

    #[test]
    fn test_runtime_capacity_block_defaults_to_zeroed_snapshot() {
        let block = RuntimeCapacityBlock::new();

        assert_eq!(block.abi_version, RUNTIME_CAPACITY_ABI_VERSION);
        assert_eq!(block.stable_snapshot(), RuntimeCapacitySnapshot::default());
    }

    #[test]
    fn test_runtime_capacity_block_stable_snapshot_reads_published_state() {
        let block = RuntimeCapacityBlock::new();

        block.raw_generation.store(
            RuntimeCapacityBlock::encode_generation(1, true),
            Ordering::Release,
        );
        block.active_mask.store(0b101, Ordering::Relaxed);
        block.quiesced_mask.store(0b010, Ordering::Relaxed);
        block.raw_generation.store(
            RuntimeCapacityBlock::encode_generation(1, false),
            Ordering::Release,
        );

        assert_eq!(
            block.stable_snapshot(),
            RuntimeCapacitySnapshot {
                active_mask: 0b101,
                quiesced_mask: 0b010,
                generation: 1,
            }
        );
    }

    #[test]
    fn test_runtime_deadline_generation_encoding() {
        let raw = RuntimeDeadlineBlock::encode_generation(11, true);
        assert_eq!(RuntimeDeadlineBlock::decode_generation(raw), 11);
        assert!(RuntimeDeadlineBlock::raw_generation_in_progress(raw));
        assert!(!RuntimeDeadlineBlock::raw_generation_in_progress(
            RuntimeDeadlineBlock::encode_generation(11, false)
        ));
    }

    #[test]
    fn test_runtime_deadline_block_defaults_to_no_deadline() {
        let block = RuntimeDeadlineBlock::new();
        let snapshot = block.stable_snapshot();

        assert_eq!(block.abi_version, RUNTIME_DEADLINE_ABI_VERSION);
        assert_eq!(snapshot, RuntimeDeadlineSnapshot::default());
        assert!(snapshot.no_deadline());
    }

    #[test]
    fn test_runtime_deadline_block_stable_snapshot_reads_published_state() {
        let block = RuntimeDeadlineBlock::new();

        block.raw_generation.store(
            RuntimeDeadlineBlock::encode_generation(2, true),
            Ordering::Release,
        );
        block
            .next_deadline_guest_tsc
            .store(123_456, Ordering::Relaxed);
        block
            .source_mask
            .store(RUNTIME_DEADLINE_SOURCE_PACKET_TCP, Ordering::Relaxed);
        block.armed_count.store(3, Ordering::Relaxed);
        block.fired_count.store(1, Ordering::Relaxed);
        block.cleared_count.store(2, Ordering::Relaxed);
        block.raw_generation.store(
            RuntimeDeadlineBlock::encode_generation(2, false),
            Ordering::Release,
        );

        assert_eq!(
            block.stable_snapshot(),
            RuntimeDeadlineSnapshot {
                next_deadline_guest_tsc: 123_456,
                source_mask: RUNTIME_DEADLINE_SOURCE_PACKET_TCP,
                armed_count: 3,
                fired_count: 1,
                cleared_count: 2,
                generation: 2,
            }
        );
    }

    #[test]
    fn test_runtime_deadline_try_stable_snapshot_returns_none_while_writer_active() {
        let block = RuntimeDeadlineBlock::new();
        block.raw_generation.store(
            RuntimeDeadlineBlock::encode_generation(3, true),
            Ordering::Release,
        );

        assert_eq!(block.try_stable_snapshot(), None);
    }

    #[test]
    fn test_runtime_progress_generation_encoding() {
        let raw = RuntimeProgressBlock::encode_generation(13, true);
        assert_eq!(RuntimeProgressBlock::decode_generation(raw), 13);
        assert!(RuntimeProgressBlock::raw_generation_in_progress(raw));
        assert!(!RuntimeProgressBlock::raw_generation_in_progress(
            RuntimeProgressBlock::encode_generation(13, false)
        ));
    }

    #[test]
    fn test_runtime_progress_block_defaults_to_zeroed_snapshot() {
        let block = RuntimeProgressBlock::new();

        assert_eq!(block.abi_version, RUNTIME_PROGRESS_ABI_VERSION);
        assert_eq!(block.stable_snapshot(), RuntimeProgressSnapshot::default());
    }

    #[test]
    fn test_runtime_progress_block_stable_snapshot_reads_published_state() {
        let block = RuntimeProgressBlock::new();
        let source_mask =
            RUNTIME_PROGRESS_SOURCE_PACKET_RX | RUNTIME_PROGRESS_SOURCE_PACKET_TX_SPACE;

        block.raw_generation.store(
            RuntimeProgressBlock::encode_generation(5, true),
            Ordering::Release,
        );
        block.source_mask.store(source_mask, Ordering::Relaxed);
        block.packet_rx_seq.store(7, Ordering::Relaxed);
        block.packet_tx_space_seq.store(11, Ordering::Relaxed);
        block.packet_timer_seq.store(13, Ordering::Relaxed);
        block.publish_count.store(17, Ordering::Relaxed);
        block.raw_generation.store(
            RuntimeProgressBlock::encode_generation(5, false),
            Ordering::Release,
        );

        assert_eq!(
            block.stable_snapshot(),
            RuntimeProgressSnapshot {
                source_mask,
                packet_rx_seq: 7,
                packet_tx_space_seq: 11,
                packet_timer_seq: 13,
                publish_count: 17,
                generation: 5,
            }
        );
    }

    #[test]
    fn test_runtime_progress_try_stable_snapshot_returns_none_while_writer_active() {
        let block = RuntimeProgressBlock::new();
        block.raw_generation.store(
            RuntimeProgressBlock::encode_generation(7, true),
            Ordering::Release,
        );

        assert_eq!(block.try_stable_snapshot(), None);
    }

    #[test]
    fn test_runtime_progress_lane_generation_encoding() {
        let raw = RuntimeProgressLaneBlock::encode_generation(9, true);
        assert_eq!(RuntimeProgressLaneBlock::decode_generation(raw), 9);
        assert!(RuntimeProgressLaneBlock::raw_generation_in_progress(raw));
        assert!(!RuntimeProgressLaneBlock::raw_generation_in_progress(
            RuntimeProgressLaneBlock::encode_generation(9, false)
        ));
    }

    #[test]
    fn test_runtime_progress_lane_block_defaults_to_zeroed_snapshot() {
        let block = RuntimeProgressLaneBlock::new();

        assert_eq!(block.abi_version, RUNTIME_PROGRESS_LANE_ABI_VERSION);
        assert_eq!(block.lane_count, RUNTIME_PROGRESS_LANE_COUNT as u32);
        assert_eq!(
            block.stable_lane_snapshot(0),
            Some(RuntimeProgressLaneSnapshot::default())
        );
        assert_eq!(
            block.stable_lane_snapshot(RUNTIME_PROGRESS_LANE_COUNT),
            None
        );
    }

    #[test]
    fn test_runtime_progress_lane_snapshot_reads_only_target_lane() {
        let block = RuntimeProgressLaneBlock::new();

        block.raw_generation.store(
            RuntimeProgressLaneBlock::encode_generation(7, true),
            Ordering::Release,
        );
        block.publish_count.store(3, Ordering::Relaxed);
        block.source_mask.store(
            RUNTIME_PROGRESS_SOURCE_PACKET_RX | RUNTIME_PROGRESS_SOURCE_PACKET_TIMER,
            Ordering::Relaxed,
        );
        block.lane_mask.store(1 << 3, Ordering::Relaxed);
        block.lanes[3].packet_rx_seq.store(11, Ordering::Relaxed);
        block.lanes[3].packet_timer_seq.store(12, Ordering::Relaxed);
        block.lanes[4].packet_rx_seq.store(99, Ordering::Relaxed);
        block.raw_generation.store(
            RuntimeProgressLaneBlock::encode_generation(7, false),
            Ordering::Release,
        );

        assert_eq!(
            block.stable_lane_snapshot(3),
            Some(RuntimeProgressLaneSnapshot {
                packet_rx_seq: 11,
                packet_tx_space_seq: 0,
                packet_timer_seq: 12,
                publish_count: 3,
                generation: 7,
            })
        );
        assert_eq!(
            block.stable_lane_snapshot(4),
            Some(RuntimeProgressLaneSnapshot {
                packet_rx_seq: 99,
                packet_tx_space_seq: 0,
                packet_timer_seq: 0,
                publish_count: 3,
                generation: 7,
            })
        );
    }

    #[test]
    fn test_runtime_progress_lane_try_snapshot_returns_none_while_writer_active() {
        let block = RuntimeProgressLaneBlock::new();
        block.raw_generation.store(
            RuntimeProgressLaneBlock::encode_generation(9, true),
            Ordering::Release,
        );

        assert_eq!(block.try_stable_lane_snapshot(0), None);
    }
}
