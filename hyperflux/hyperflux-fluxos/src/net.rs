//! FluxOS guest-side networking.
//!
//! FluxOS owns the TCP/IP stack and exchanges Ethernet frames with the host
//! through shared-memory rings (Packet mode). Blocking TCP operations park guest
//! uThreads on per-socket events, while `try_*` calls poll once and return
//! without parking. Without networking, connecting and listening fail with
//! [`NetError::NetworkUnreachable`].

extern crate alloc;

use alloc::boxed::Box;
use alloc::collections::{BTreeMap, BTreeSet, VecDeque};
use alloc::sync::Arc;
use alloc::vec::Vec;
use core::ptr;
use core::sync::atomic::{self, AtomicBool, AtomicPtr, AtomicU8, AtomicU64, AtomicUsize, Ordering};
use hyperflux_common::cache::CachePadded;

use hyperflux_common::{
    NET_ABI_VERSION, NET_DEFAULT_MTU, NET_DEVICE_CONFIG_OFFSET, NET_DEVICE_PROFILE_OFFSET,
    NET_DEVICE_STATUS_OFFSET, NET_PACKET_MAX_LANES, NET_PACKET_RX_DECOUPLED_BUFFER_RELEASE,
    NET_REGION_HEADER_OFFSET, NET_TX_ACTIVITY_OFFSET, NET_WAKE_INTEREST_OFFSET,
    NET_WAKE_INTEREST_RX, NET_WAKE_INTEREST_TX, NetDeviceConfig, NetDeviceProfile, NetDeviceState,
    NetDeviceStatus, NetError, NetMode, NetPacketDesc, NetPacketLane, NetPacketRxReleaseBitmap,
    NetPacketTxActivity, NetPacketTxReleaseBitmap, NetQueueHeader, NetRegionHeader,
    NetWakeInterest, PACKET_RUNTIME_MAX_LANES, RUNTIME_PROGRESS_LANE_COUNT,
    RUNTIME_PROGRESS_SOURCE_PACKET_RX, RUNTIME_PROGRESS_SOURCE_PACKET_TIMER,
    RUNTIME_PROGRESS_SOURCE_PACKET_TX_SPACE, packet_buf_size_for_mtu, packet_default_lane_count,
    packet_progress_owner_for_logical_lane, packet_vcpu_owns_logical_lane,
};

use crate::sync::{Mutex, SpinLock};
use crate::thread::spawn_closure;
use crate::time::{Duration, Instant};
use crate::wait_list::{ThreadRef, WaitList, still_waiting};

mod packet_stack;
mod poller;

use packet_stack::{
    ArpRoute as PacketArpRoute, FlowKey as PacketFlowKey, FluxTcpStack, PacketRxBuffer,
    PacketTxPayloadSlot, PacketTxPreparedRetainedFrame, ReadyState as StackReadyState, SendOutcome,
    StackConfig, TcpConnHandle, TcpProgress, TxFrameEmit, TxFramePublisher, hash_flow_key,
    packet_ipv4_dst_hint, tcp_flow_key, tcp_frame_flow_hash,
};
use poller::PollSlot;
pub use poller::{
    POLL_ERROR, POLL_READ_CLOSED, POLL_READABLE, POLL_WRITABLE, POLL_WRITE_CLOSED, PollError,
    PollEvent, PollWaker, Poller,
};

/// Dynamic net region base address, set once during `init_net`.
#[unsafe(link_section = ".data.fluxos_read_mostly")]
static NET_BASE: AtomicU64 = AtomicU64::new(0);
#[unsafe(link_section = ".data.fluxos_read_mostly")]
static NET_SIZE: AtomicU64 = AtomicU64::new(0);

/// Active networking mode, written by `init_net`.
#[unsafe(link_section = ".data.fluxos_read_mostly")]
static NET_MODE: AtomicU8 = AtomicU8::new(NetMode::Disabled as u8);

/// Packet profiling is opt-in because these counters sit on hot RX/TX paths.
#[unsafe(link_section = ".data.fluxos_read_mostly")]
static PACKET_PROFILE_ENABLED: AtomicU8 = AtomicU8::new(0);
#[unsafe(link_section = ".data.fluxos_read_mostly")]
static PACKET_RETRANSMIT_TRACE_LIMIT: AtomicU64 = AtomicU64::new(0);
static PACKET_RETRANSMIT_TRACE_COUNT: AtomicU64 = AtomicU64::new(0);

/// Parked Packet softirq worker path. This is the canonical Packet progress
/// mechanism for benchmarks; `HYPERFLUX_PACKET_SOFTIRQ_WORKERS=0` is a
/// diagnostic fallback to inline scheduler polling.
#[unsafe(link_section = ".data.fluxos_read_mostly")]
static PACKET_SOFTIRQ_WORKERS_ENABLED: AtomicU8 = AtomicU8::new(0);
/// App-miss worker kick gate. Keep disabled for benchmark runs: host
/// RX/timer progress plus scheduler-owned softirq workers are the canonical
/// path, while app-miss kicks add redundant wake traffic.
#[unsafe(link_section = ".data.fluxos_read_mostly")]
static PACKET_APP_MISS_KICKS_ENABLED: AtomicU8 = AtomicU8::new(0);
/// Runtime-configured Packet idle-poll window before external-I/O yield.
#[unsafe(link_section = ".data.fluxos_read_mostly")]
static PACKET_IDLE_POLL_US_CONFIG: AtomicU64 = AtomicU64::new(PACKET_IDLE_POLL_US);

/// Runtime-configured Packet resident-hold window before external-I/O yield.
#[unsafe(link_section = ".data.fluxos_read_mostly")]
static PACKET_RESIDENT_HOLD_US_CONFIG: AtomicU64 = AtomicU64::new(PACKET_RESIDENT_HOLD_US);

/// Temporary VM-local Packet resident owner. This keeps one runtime vCPU
/// resident after recent packet progress instead of letting every quiet logical
/// lane independently retain a core. Every vCPU reads the pair before it
/// yields and the holder rewrites `owner_tsc`, so the pair has its own cache
/// lines.
struct PacketResidentHold {
    owner: AtomicUsize,
    owner_tsc: AtomicU64,
}

static PACKET_RESIDENT_HOLD: CachePadded<PacketResidentHold> =
    CachePadded::new(PacketResidentHold {
        owner: AtomicUsize::new(usize::MAX),
        owner_tsc: AtomicU64::new(0),
    });

/// Serialize guest-owned wake-interest updates observed by Fluxion.
static PACKET_WAKE_INTEREST_LOCK: CachePadded<SpinLock<()>> = CachePadded::new(SpinLock::new(()));

/// Guest-owned packet-mode TCP/IP runtime. The outer mutex is only the
/// initialization anchor; hot Packet paths load `PACKET_RUNTIME_PTR` and lock
/// individual shard/listener structures.
static PACKET_RUNTIME: Mutex<Option<PacketRuntime>> = Mutex::new(None);
#[unsafe(link_section = ".data.fluxos_read_mostly")]
static PACKET_RUNTIME_PTR: AtomicPtr<PacketRuntime> = AtomicPtr::new(ptr::null_mut());

// Every vCPU writes these two on the Packet fast path. Each gets its own
// cache lines so that it does not share one with the read-mostly
// configuration above or with whatever the linker places next to it.

/// Single-owner guard for the shared RX dispatcher.
static PACKET_RX_DISPATCH_OWNER: CachePadded<AtomicU8> = CachePadded::new(AtomicU8::new(0));

static PACKET_SOFTIRQ_ACTIVE_LANES: CachePadded<AtomicU64> = CachePadded::new(AtomicU64::new(0));

/// Packet state of one runtime lane.
///
/// The vCPU that runs a lane's softirq worker writes these fields, and so do
/// the vCPUs that queue work for it or wake it. `PACKET_LANES` gives each lane
/// its own cache lines, so lanes never contend through false sharing wherever
/// the linker places the array.
struct PacketLaneState {
    /// Last host-published progress sequences observed by FluxOS. These are
    /// indexed by host progress lane, the other fields by runtime lane.
    progress_rx_seq_seen: AtomicU64,
    progress_tx_space_seq_seen: AtomicU64,
    progress_timer_seq_seen: AtomicU64,
    timer_deadline: AtomicU64,
    recent_progress_tsc: AtomicU64,
    ingress_queued: AtomicU64,
    tx_full: AtomicU8,
    /// `TxSpaceWaiters::streams` of the lane is not empty.
    tx_refused: AtomicU8,
    /// Guest-local Packet TX slots retained as TCP unacked payload backing.
    tx_retained: [AtomicU64; hyperflux_common::NET_PACKET_LANE_TX_SLOT_BITMAP_WORDS],
    tx_retained_cursor: AtomicU64,
    /// Softirq worker state: 0 absent, 1 spawning, 2 registered. Workers are
    /// pinned to their owning vCPU and park when no Packet RX/TX/timer work
    /// remains.
    softirq_worker_state: AtomicU8,
    softirq_thread: AtomicPtr<crate::thread::Thread>,
    /// Per-runtime-vCPU softirq ownership. This coalesces wakeups for one
    /// runnable Packet worker without serializing unrelated logical TCP lanes
    /// across active-mask remaps.
    softirq_busy: AtomicU8,
    softirq_parked: AtomicU8,
    softirq_pending_source_mask: AtomicU64,
    softirq_last_ready_tsc: AtomicU64,
    softirq_last_run_tsc: AtomicU64,
    softirq_last_progress_tsc: AtomicU64,
}

impl PacketLaneState {
    const fn new() -> Self {
        Self {
            progress_rx_seq_seen: AtomicU64::new(0),
            progress_tx_space_seq_seen: AtomicU64::new(0),
            progress_timer_seq_seen: AtomicU64::new(0),
            timer_deadline: AtomicU64::new(0),
            recent_progress_tsc: AtomicU64::new(0),
            ingress_queued: AtomicU64::new(0),
            tx_full: AtomicU8::new(0),
            tx_refused: AtomicU8::new(0),
            tx_retained: [const { AtomicU64::new(0) };
                hyperflux_common::NET_PACKET_LANE_TX_SLOT_BITMAP_WORDS],
            tx_retained_cursor: AtomicU64::new(0),
            softirq_worker_state: AtomicU8::new(0),
            softirq_thread: AtomicPtr::new(ptr::null_mut()),
            softirq_busy: AtomicU8::new(0),
            softirq_parked: AtomicU8::new(0),
            softirq_pending_source_mask: AtomicU64::new(0),
            softirq_last_ready_tsc: AtomicU64::new(0),
            softirq_last_run_tsc: AtomicU64::new(0),
            softirq_last_progress_tsc: AtomicU64::new(0),
        }
    }
}

// One slot serves a progress lane and a runtime lane of the same index.
const _: () = assert!(RUNTIME_PROGRESS_LANE_COUNT == PACKET_MAX_SHARDS);

static PACKET_LANES: [CachePadded<PacketLaneState>; PACKET_MAX_SHARDS] =
    [const { CachePadded::new(PacketLaneState::new()) }; PACKET_MAX_SHARDS];

const PACKET_SOFTIRQ_WORKER_ABSENT: u8 = 0;
const PACKET_SOFTIRQ_WORKER_SPAWNING: u8 = 1;
const PACKET_SOFTIRQ_WORKER_REGISTERED: u8 = 2;
const PACKET_SOFTIRQ_SOURCE_EXTERNAL_WAKE: u64 = 1 << 63;
const PACKET_TX_OWNER_FREE: u8 = 0;
const PACKET_TX_OWNER_BUSY: u8 = 1;

macro_rules! profile_inc {
    ($field:ident) => {
        profile_inc!($field, 1u64)
    };
    ($field:ident, $delta:expr) => {{
        if packet_profile_enabled() {
            unsafe {
                let field = core::ptr::addr_of_mut!((*device_profile_ptr()).$field);
                profile_add_slow(field, $delta as u64);
            }
        }
    }};
}

macro_rules! profile_max {
    ($field:ident, $value:expr) => {{
        if packet_profile_enabled() {
            unsafe {
                let field = core::ptr::addr_of_mut!((*device_profile_ptr()).$field);
                profile_max_slow(field, $value as u64);
            }
        }
    }};
}

#[cold]
#[inline(never)]
fn profile_add_slow(field: *mut u64, delta: u64) {
    unsafe {
        let value = ptr::read_volatile(field);
        ptr::write_volatile(field, value.saturating_add(delta));
    }
}

#[cold]
#[inline(never)]
fn profile_max_slow(field: *mut u64, value: u64) {
    unsafe {
        let current = ptr::read_volatile(field);
        ptr::write_volatile(field, current.max(value));
    }
}

#[inline(always)]
pub(crate) fn profile_packet_rx_slot_copy(len: usize) {
    if !packet_profile_enabled() {
        return;
    }
    profile_packet_rx_slot_copy_slow(len);
}

#[cold]
#[inline(never)]
fn profile_packet_rx_slot_copy_slow(len: usize) {
    unsafe {
        let frames = core::ptr::addr_of_mut!((*device_profile_ptr()).rx_slot_copied_frames);
        let bytes = core::ptr::addr_of_mut!((*device_profile_ptr()).rx_slot_copied_bytes);
        ptr::write_volatile(frames, ptr::read_volatile(frames).saturating_add(1));
        ptr::write_volatile(bytes, ptr::read_volatile(bytes).saturating_add(len as u64));
    }
}

#[inline(always)]
pub(crate) fn profile_packet_tcp_rx_payload_copy(len: usize) {
    if len == 0 || !packet_profile_enabled() {
        return;
    }
    profile_packet_tcp_rx_payload_copy_slow(len);
}

#[cold]
#[inline(never)]
fn profile_packet_tcp_rx_payload_copy_slow(len: usize) {
    unsafe {
        let chunks = core::ptr::addr_of_mut!((*device_profile_ptr()).tcp_rx_payload_copied_chunks);
        let bytes = core::ptr::addr_of_mut!((*device_profile_ptr()).tcp_rx_payload_copied_bytes);
        ptr::write_volatile(chunks, ptr::read_volatile(chunks).saturating_add(1));
        ptr::write_volatile(bytes, ptr::read_volatile(bytes).saturating_add(len as u64));
    }
}

#[inline(always)]
pub(crate) fn profile_packet_tcp_app_rx_copy(len: usize) {
    if len == 0 || !packet_profile_enabled() {
        return;
    }
    profile_packet_tcp_app_rx_copy_slow(len);
}

#[cold]
#[inline(never)]
fn profile_packet_tcp_app_rx_copy_slow(len: usize) {
    unsafe {
        let chunks = core::ptr::addr_of_mut!((*device_profile_ptr()).tcp_app_rx_copied_chunks);
        let bytes = core::ptr::addr_of_mut!((*device_profile_ptr()).tcp_app_rx_copied_bytes);
        ptr::write_volatile(chunks, ptr::read_volatile(chunks).saturating_add(1));
        ptr::write_volatile(bytes, ptr::read_volatile(bytes).saturating_add(len as u64));
    }
}

#[inline(always)]
pub(crate) fn profile_packet_tcp_tx_payload_copy(len: usize) {
    if len == 0 || !packet_profile_enabled() {
        return;
    }
    profile_packet_tcp_tx_payload_copy_slow(len);
}

#[cold]
#[inline(never)]
fn profile_packet_tcp_tx_payload_copy_slow(len: usize) {
    unsafe {
        let chunks = core::ptr::addr_of_mut!((*device_profile_ptr()).tcp_tx_payload_copied_chunks);
        let bytes = core::ptr::addr_of_mut!((*device_profile_ptr()).tcp_tx_payload_copied_bytes);
        ptr::write_volatile(chunks, ptr::read_volatile(chunks).saturating_add(1));
        ptr::write_volatile(bytes, ptr::read_volatile(bytes).saturating_add(len as u64));
    }
}

#[inline(always)]
pub(crate) fn profile_packet_tcp_tx_frame_render_copy(len: usize) {
    if len == 0 || !packet_profile_enabled() {
        return;
    }
    profile_packet_tcp_tx_frame_render_copy_slow(len);
}

#[cold]
#[inline(never)]
fn profile_packet_tcp_tx_frame_render_copy_slow(len: usize) {
    unsafe {
        let chunks =
            core::ptr::addr_of_mut!((*device_profile_ptr()).tcp_tx_frame_render_copied_chunks);
        let bytes =
            core::ptr::addr_of_mut!((*device_profile_ptr()).tcp_tx_frame_render_copied_bytes);
        ptr::write_volatile(chunks, ptr::read_volatile(chunks).saturating_add(1));
        ptr::write_volatile(bytes, ptr::read_volatile(bytes).saturating_add(len as u64));
    }
}

#[inline(always)]
pub(crate) fn profile_packet_tcp_rx_ip_checksum_unnecessary() {
    profile_inc!(tcp_rx_ip_checksum_unnecessary);
}

#[inline(always)]
pub(crate) fn profile_packet_tcp_rx_tcp_checksum_unnecessary() {
    profile_inc!(tcp_rx_tcp_checksum_unnecessary);
}

#[inline(always)]
pub(crate) fn profile_packet_tcp_mbuf_pool_hit() {
    profile_inc!(tcp_mbuf_pool_hits);
}

#[inline(always)]
pub(crate) fn profile_packet_tcp_mbuf_pool_miss() {
    profile_inc!(tcp_mbuf_pool_misses);
}

#[inline(always)]
pub(crate) fn profile_packet_tcp_mbuf_pool_recycle(free_len: usize) {
    profile_inc!(tcp_mbuf_pool_recycles);
    profile_max!(tcp_mbuf_pool_free_high_water, free_len);
}

#[inline(always)]
pub(crate) fn profile_packet_tcp_mbuf_pool_drop() {
    profile_inc!(tcp_mbuf_pool_drops);
}

#[inline(always)]
fn profile_packet_tx_retained_alloc_attempt() {
    profile_inc!(tx_retained_alloc_attempts);
}

#[inline(always)]
fn profile_packet_tx_retained_alloc_success() {
    profile_inc!(tx_retained_alloc_successes);
}

#[inline(always)]
fn profile_packet_tx_retained_alloc_miss() {
    profile_inc!(tx_retained_alloc_misses);
}

#[inline(always)]
fn profile_packet_tx_retained_release_scan() {
    profile_inc!(tx_retained_release_scans);
}

#[inline(always)]
pub(crate) fn profile_packet_tcp_rxq_high_water(len: usize) {
    profile_max!(tcp_rxq_high_water, len);
}

#[inline(always)]
pub(crate) fn profile_packet_tcp_rx_ooo_high_water(len: usize) {
    profile_max!(tcp_rx_ooo_high_water, len);
}

#[inline(always)]
pub(crate) fn profile_packet_tcp_pending_tx_high_water(len: usize) {
    profile_max!(tcp_pending_tx_high_water, len);
}

#[inline(always)]
pub(crate) fn profile_packet_tcp_tx_limits(
    inflight: usize,
    remote_window: usize,
    write_budget: usize,
    window_limited: bool,
    stack_limited: bool,
    zero_write_budget: bool,
) {
    if !packet_profile_enabled() {
        return;
    }
    profile_packet_tcp_tx_limits_slow(
        inflight,
        remote_window,
        write_budget,
        window_limited,
        stack_limited,
        zero_write_budget,
    );
}

#[cold]
#[inline(never)]
fn profile_packet_tcp_tx_limits_slow(
    inflight: usize,
    remote_window: usize,
    write_budget: usize,
    window_limited: bool,
    stack_limited: bool,
    zero_write_budget: bool,
) {
    unsafe {
        let profile = device_profile_ptr();
        profile_max_slow(
            core::ptr::addr_of_mut!((*profile).tcp_tx_inflight_high_water),
            inflight as u64,
        );
        profile_max_slow(
            core::ptr::addr_of_mut!((*profile).tcp_tx_remote_window_high_water),
            remote_window as u64,
        );
        profile_max_slow(
            core::ptr::addr_of_mut!((*profile).tcp_tx_write_budget_high_water),
            write_budget as u64,
        );
        if window_limited {
            profile_add_slow(core::ptr::addr_of_mut!((*profile).tcp_tx_window_limited), 1);
        }
        if stack_limited {
            profile_add_slow(core::ptr::addr_of_mut!((*profile).tcp_tx_stack_limited), 1);
        }
        if zero_write_budget {
            profile_add_slow(
                core::ptr::addr_of_mut!((*profile).tcp_tx_zero_write_budget),
                1,
            );
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum TcpAckProfileReason {
    Immediate,
    DelayedThreshold,
    DelayedTimer,
    WindowUpdate,
    ZeroWindowProbe,
    Control,
    Other,
}

#[inline(always)]
pub(crate) fn profile_packet_tcp_ack_data_frame() {
    profile_inc!(tcp_ack_data_frames);
}

#[inline(always)]
pub(crate) fn profile_packet_tcp_ack_control(reason: TcpAckProfileReason) {
    if !packet_profile_enabled() {
        return;
    }
    profile_packet_tcp_ack_control_slow(reason);
}

#[cold]
#[inline(never)]
fn profile_packet_tcp_ack_control_slow(reason: TcpAckProfileReason) {
    unsafe {
        let profile = device_profile_ptr();
        let field = match reason {
            TcpAckProfileReason::Immediate => {
                core::ptr::addr_of_mut!((*profile).tcp_ack_pure_immediate)
            }
            TcpAckProfileReason::DelayedThreshold => {
                core::ptr::addr_of_mut!((*profile).tcp_ack_pure_delayed_threshold)
            }
            TcpAckProfileReason::DelayedTimer => {
                core::ptr::addr_of_mut!((*profile).tcp_ack_pure_delayed_timer)
            }
            TcpAckProfileReason::WindowUpdate => {
                core::ptr::addr_of_mut!((*profile).tcp_ack_pure_window_update)
            }
            TcpAckProfileReason::ZeroWindowProbe => {
                core::ptr::addr_of_mut!((*profile).tcp_ack_pure_zero_window_probe)
            }
            TcpAckProfileReason::Control => {
                core::ptr::addr_of_mut!((*profile).tcp_ack_control_frames)
            }
            TcpAckProfileReason::Other => core::ptr::addr_of_mut!((*profile).tcp_ack_pure_other),
        };
        profile_add_slow(field, 1);
    }
}

#[inline(always)]
pub(crate) fn profile_packet_try_send_publish_shape(retained_frames: usize, queued_frames: usize) {
    if (retained_frames == 0 && queued_frames == 0) || !packet_profile_enabled() {
        return;
    }
    profile_packet_try_send_publish_shape_slow(retained_frames, queued_frames);
}

#[cold]
#[inline(never)]
fn profile_packet_try_send_publish_shape_slow(retained_frames: usize, queued_frames: usize) {
    unsafe {
        let profile = device_profile_ptr();
        if retained_frames != 0 {
            profile_add_slow(
                core::ptr::addr_of_mut!((*profile).try_send_retained_frames),
                retained_frames as u64,
            );
            profile_max_slow(
                core::ptr::addr_of_mut!((*profile).try_send_retained_max_frames),
                retained_frames as u64,
            );
        }
        if queued_frames != 0 {
            profile_add_slow(
                core::ptr::addr_of_mut!((*profile).try_send_queued_frames),
                queued_frames as u64,
            );
            profile_max_slow(
                core::ptr::addr_of_mut!((*profile).try_send_queued_max_frames),
                queued_frames as u64,
            );
        }
    }
}

#[inline(always)]
pub(crate) fn profile_packet_flush_tx_shape(frames: usize) {
    if !packet_profile_enabled() {
        return;
    }
    profile_packet_flush_tx_shape_slow(frames);
}

#[cold]
#[inline(never)]
fn profile_packet_flush_tx_shape_slow(frames: usize) {
    unsafe {
        let profile = device_profile_ptr();
        profile_add_slow(core::ptr::addr_of_mut!((*profile).flush_tx_calls), 1);
        if frames != 0 {
            profile_add_slow(
                core::ptr::addr_of_mut!((*profile).flush_tx_frames),
                frames as u64,
            );
            profile_max_slow(
                core::ptr::addr_of_mut!((*profile).flush_tx_max_frames),
                frames as u64,
            );
        }
    }
}

pub(crate) fn profile_tcp_retransmit_timer(
    local_port: u16,
    remote_port: u16,
    seq: u32,
    ack: u32,
    flags: u16,
    payload_len: usize,
) {
    profile_inc!(tcp_retransmit_timer_segments);
    profile_inc!(tcp_retransmit_timer_bytes, payload_len as u64);
    let limit = PACKET_RETRANSMIT_TRACE_LIMIT.load(Ordering::Relaxed);
    if limit == 0 {
        return;
    }
    let idx = PACKET_RETRANSMIT_TRACE_COUNT.fetch_add(1, Ordering::Relaxed);
    if idx < limit {
        crate::serial_println!(
            "packet_tcp_retransmit idx={} local_port={} remote_port={} seq={} ack={} flags=0x{:x} payload_len={}",
            idx,
            local_port,
            remote_port,
            seq,
            ack,
            flags,
            payload_len
        );
    }
}

#[derive(Clone, Copy)]
struct PacketNetConfig {
    mac: [u8; 6],
    ipv4: u32,
    netmask: u32,
    gateway: u32,
    mtu: u16,
    packet_buf_size: usize,
    shard_count: usize,
}

struct SharedMemDevice {
    shard_id: usize,
    ingress: VecDeque<Vec<u8>>,
}

/// Per-shard stack batch cap. One softirq activation drains a shard until the
/// stack reports no work or this cap is reached. If work remains, the
/// scheduler/worker re-enters the softirq path instead of spinning inside a
/// separate time window.
const PACKET_STACK_POLL_BUDGET: usize = 64;

/// Scheduler poll window before a vCPU with only Packet waiters yields to the
/// host. This bound is calibrated to the VM park/wake cost so near-arrival
/// network progress is handled in the guest instead of costing a park and a
/// wake.
const PACKET_IDLE_POLL_US: u64 = 10;

/// Resident-hold window before a vCPU with only Packet waiters yields to the
/// host. Unlike active polling, this keeps one recent Packet owner in the
/// normal Running path for a short post-progress quiet window.
const PACKET_RESIDENT_HOLD_US: u64 = 5_000;

/// Application-requested backlog is an admission hint, not a buffer allocation
/// multiplier. The custom stack stores it as credits and allocates connection
/// state only after a valid SYN consumes one credit.
const PACKET_LISTEN_BACKLOG_CAP: usize = 4096;
const PACKET_MAX_SHARDS: usize = PACKET_RUNTIME_MAX_LANES;
const PACKET_SHARD_INGRESS_CAP: usize = 512;
const PACKET_RX_DISPATCH_BUDGET: usize = 256;
const PACKET_HANDLE_LOCAL_BITS: u32 = 24;

/// From here on, FluxOS picks ports itself.
const EPHEMERAL_PORT_FIRST: u16 = 49152;

const fn packet_per_shard_listen_backlog(backlog: usize, shard_count: usize) -> usize {
    let shard_count = if shard_count == 0 { 1 } else { shard_count };
    let capped = if backlog == 0 {
        1
    } else if backlog > PACKET_LISTEN_BACKLOG_CAP {
        PACKET_LISTEN_BACKLOG_CAP
    } else {
        backlog
    };
    let per_shard = capped.div_ceil(shard_count);
    if per_shard == 0 { 1 } else { per_shard }
}

const _: () = assert!(packet_per_shard_listen_backlog(4096, 8) == 512);
const _: () = assert!(packet_per_shard_listen_backlog(4096, 8) * 8 == PACKET_LISTEN_BACKLOG_CAP);
const _: () = assert!(packet_per_shard_listen_backlog(8, 8) == 1);
const _: () = assert!(packet_per_shard_listen_backlog(0, 8) == 1);
const _: () = assert!(packet_per_shard_listen_backlog(4096, 1) == 4096);
const PACKET_HANDLE_LOCAL_MASK: u32 = (1u32 << PACKET_HANDLE_LOCAL_BITS) - 1;
const PACKET_RX_OWNER_FREE: u8 = 0;
const PACKET_RX_OWNER_BUSY: u8 = 1;

struct PacketRxFrame {
    data: Vec<u8>,
    flags: u16,
}

#[derive(Clone, Copy)]
struct PacketRxFrameView<'a> {
    data: &'a [u8],
    flags: u16,
    packet_buf: Option<PacketRxBuffer>,
}

enum PacketRxPoll {
    Frame(PacketRxFrame),
    Empty,
    Busy,
    ConsumedInvalid,
}

enum PacketRxConsumeResult<R> {
    Frame(R),
    Empty,
    Busy,
    ConsumedInvalid,
}

struct SharedMemTxToken {
    ring: *mut NetQueueHeader,
    desc_slot: *mut NetPacketDesc,
    slot: u32,
    size: u32,
    queue_id: u16,
    buf_idx: u32,
    data: *mut u8,
    buf_size: usize,
}

/// Single-producer guard for a logical Packet TX lane.
///
/// FluxOS has multiple uThreads that can flush the same logical Packet lane, so
/// the lane owner enforces single-producer TX: exactly one publisher may
/// reserve/fill/advance a shared TX-ring slot at a time, and the publication
/// window is non-preemptible.
struct PacketTxLaneOwner {
    lane_id: usize,
    /// VMs with many lanes have no slots that keep sent data until its ACK.
    /// Their connections keep a copy of it.
    has_retained_slots: bool,
    state: AtomicU8,
}

struct PacketTxLanePublisher<'a> {
    owner: &'a PacketTxLaneOwner,
    batch_permit: Option<PacketTxPublishPermit<'a>>,
    batch_state: Option<PacketTxCommitBatchState>,
}

struct PacketTxCommitBatchState {
    meta: NetPacketLane,
    ring: *mut NetQueueHeader,
    next_slot: u32,
    tail: u32,
    size: u32,
    queue_id: u16,
    final_head: u32,
    published_frames: u64,
}

struct PacketTxPublishPermit<'a> {
    owner: &'a PacketTxLaneOwner,
    published_frames: u64,
    released: bool,
}

impl PacketTxLanePublisher<'_> {
    fn publish_host_released_frame_in_batch(
        &mut self,
        fill: &mut dyn FnMut(&mut [u8]) -> Option<usize>,
    ) -> TxFrameEmit {
        let lane_id = self.owner.lane_id;
        let Some(state) = self.batch_state.as_mut() else {
            return TxFrameEmit::Busy;
        };
        let next_head = (state.next_slot + 1) & (state.size - 1);
        if next_head == state.tail {
            if lane_id < PACKET_MAX_SHARDS {
                PACKET_LANES[lane_id].tx_full.store(1, Ordering::Release);
                PACKET_LANES[lane_id]
                    .timer_deadline
                    .store(0, Ordering::Release);
            }
            profile_inc!(tx_token_ring_full);
            profile_max!(tx_ring_high_water_guest, state.size as u64 - 1);
            return TxFrameEmit::Full;
        }

        let mut retained_slot = None;
        let mut buf_idx = state.meta.tx_packet_base_idx + state.next_slot;
        let mut extra_hint_flags = 0;
        if state.meta.tx_release_ring_len != 0
            && let Some(slot) = alloc_packet_tx_retained_slot(lane_id, state.meta)
        {
            retained_slot = Some(slot);
            buf_idx = state.meta.tx_packet_base_idx + slot;
            extra_hint_flags = hyperflux_common::NET_PACKET_HINT_TX_HOST_RELEASE;
        }

        let buf_size = packet_buf_size_from_header();
        let buf = unsafe { core::slice::from_raw_parts_mut(packet_buf_ptr(buf_idx), buf_size) };
        let Some(tx_len) = fill(buf) else {
            if let Some(slot) = retained_slot {
                let _ = release_packet_tx_retained_slot(lane_id, slot);
            }
            increment_device_status(|status| {
                status.tx_drops = status.tx_drops.saturating_add(1);
                status.last_error = NetError::InvalidArg as u32;
            });
            return TxFrameEmit::Invalid;
        };
        if tx_len == 0 || tx_len > buf_size {
            if let Some(slot) = retained_slot {
                let _ = release_packet_tx_retained_slot(lane_id, slot);
            }
            increment_device_status(|status| {
                status.tx_drops = status.tx_drops.saturating_add(1);
                status.last_error = NetError::InvalidArg as u32;
            });
            return TxFrameEmit::Invalid;
        }

        let flow_hash_hint = if packet_lane_count_from_header() > 1 {
            tcp_frame_flow_hash(&buf[..tx_len])
        } else {
            None
        };
        let dst_ipv4_hint = packet_ipv4_dst_hint(&buf[..tx_len]);
        let slot = state.next_slot;
        write_packet_tx_desc(
            packet_lane_tx_packet_desc_slot(state.meta, slot),
            state.queue_id,
            buf_idx,
            tx_len,
            flow_hash_hint,
            dst_ipv4_hint,
            extra_hint_flags,
        );
        state.next_slot = next_head;
        state.final_head = next_head;
        state.published_frames = state.published_frames.saturating_add(1);
        if let Some(permit) = self.batch_permit.as_mut() {
            permit.record_published_frame();
        }
        TxFrameEmit::Published
    }
}

/// Single-consumer guard for a logical Packet RX lane.
///
/// FluxOS direct Packet RX can be polled by multiple uThreads after work
/// stealing, so the lane owner enforces single-consumer RX: exactly one poller
/// may copy a shared RX descriptor and advance the lane tail at a time, and
/// that claim window is non-preemptible.
struct PacketRxLaneOwner {
    lane_id: usize,
    state: AtomicU8,
}

struct PacketRxConsumePermit<'a> {
    owner: &'a PacketRxLaneOwner,
    released: bool,
}

impl PacketTxLaneOwner {
    const fn new(lane_id: usize, has_retained_slots: bool) -> Self {
        Self {
            lane_id,
            has_retained_slots,
            state: AtomicU8::new(PACKET_TX_OWNER_FREE),
        }
    }

    fn publisher(&self) -> PacketTxLanePublisher<'_> {
        PacketTxLanePublisher {
            owner: self,
            batch_permit: None,
            batch_state: None,
        }
    }

    fn try_begin_publish(&self) -> Option<PacketTxPublishPermit<'_>> {
        packet_lane_preempt_disable();
        match self.state.compare_exchange(
            PACKET_TX_OWNER_FREE,
            PACKET_TX_OWNER_BUSY,
            Ordering::AcqRel,
            Ordering::Acquire,
        ) {
            Ok(_) => Some(PacketTxPublishPermit {
                owner: self,
                published_frames: 0,
                released: false,
            }),
            Err(_) => {
                profile_inc!(tx_publish_permit_busy);
                packet_lane_preempt_enable();
                None
            }
        }
    }
}

impl TxFramePublisher for PacketTxLanePublisher<'_> {
    fn supports_prepared_retained_frame(&self) -> bool {
        self.owner.has_retained_slots
    }

    fn publish_frame(&mut self, fill: &mut dyn FnMut(&mut [u8]) -> Option<usize>) -> TxFrameEmit {
        let lane_id = self.owner.lane_id;
        let Some(mut permit) = self.owner.try_begin_publish() else {
            return TxFrameEmit::Busy;
        };
        let result = publish_packet_frame_fill(lane_id, fill);
        if result == TxFrameEmit::Published {
            permit.record_published_frame();
        }
        result
    }

    fn publish_host_released_frame(
        &mut self,
        fill: &mut dyn FnMut(&mut [u8]) -> Option<usize>,
    ) -> TxFrameEmit {
        if self.batch_state.is_some() {
            return self.publish_host_released_frame_in_batch(fill);
        }
        let lane_id = self.owner.lane_id;
        let Some(mut permit) = self.owner.try_begin_publish() else {
            return TxFrameEmit::Busy;
        };
        let result = publish_packet_frame_fill_host_released(lane_id, fill);
        if result == TxFrameEmit::Published {
            permit.record_published_frame();
        }
        result
    }

    fn publish_retained_frame(
        &mut self,
        fill: &mut dyn FnMut(&mut [u8]) -> Option<(usize, usize, usize)>,
    ) -> Result<PacketTxPayloadSlot, TxFrameEmit> {
        if !self.owner.has_retained_slots {
            return Err(TxFrameEmit::Invalid);
        }
        let lane_id = self.owner.lane_id;
        let Some(mut permit) = self.owner.try_begin_publish() else {
            return Err(TxFrameEmit::Busy);
        };
        let result = publish_packet_frame_fill_retained(lane_id, fill);
        if result.is_ok() {
            permit.record_published_frame();
        }
        result
    }

    fn prepare_retained_frame(
        &mut self,
        fill: &mut dyn FnMut(&mut [u8]) -> Option<(usize, usize, usize)>,
    ) -> Result<PacketTxPreparedRetainedFrame, TxFrameEmit> {
        prepare_packet_frame_fill_retained(self.owner.lane_id, fill)
    }

    fn begin_prepared_retained_commit_batch(&mut self) -> bool {
        if self.batch_permit.is_some() {
            return true;
        }
        let Some(permit) = self.owner.try_begin_publish() else {
            return false;
        };
        let Some(state) = begin_packet_tx_commit_batch(self.owner.lane_id) else {
            drop(permit);
            return false;
        };
        self.batch_permit = Some(permit);
        self.batch_state = Some(state);
        true
    }

    fn finish_prepared_retained_commit_batch(&mut self) {
        if let Some(state) = self.batch_state.take()
            && state.published_frames != 0
        {
            publish_packet_tx_batch(state, true);
        }
        self.batch_permit = None;
    }

    fn commit_prepared_retained_frame(
        &mut self,
        frame: PacketTxPreparedRetainedFrame,
        before_publish: &mut dyn FnMut(PacketTxPayloadSlot) -> bool,
    ) -> Result<PacketTxPayloadSlot, TxFrameEmit> {
        let lane_id = self.owner.lane_id;
        if frame.slot.lane_id != lane_id {
            return Err(TxFrameEmit::Invalid);
        }
        let mut local_permit = None;
        if self.batch_permit.is_none() {
            let Some(permit) = self.owner.try_begin_publish() else {
                return Err(TxFrameEmit::Busy);
            };
            local_permit = Some(permit);
        }
        let permit = self
            .batch_permit
            .as_mut()
            .or(local_permit.as_mut())
            .expect("prepared retained commit requires an active permit");
        let payload_slot = frame.payload_slot();
        if let Some(state) = self.batch_state.as_mut() {
            let next_head = (state.next_slot + 1) & (state.size - 1);
            if next_head == state.tail {
                if lane_id < PACKET_MAX_SHARDS {
                    PACKET_LANES[lane_id].tx_full.store(1, Ordering::Release);
                    PACKET_LANES[lane_id]
                        .timer_deadline
                        .store(0, Ordering::Release);
                }
                profile_inc!(tx_token_ring_full);
                profile_max!(tx_ring_high_water_guest, state.size as u64 - 1);
                return Err(TxFrameEmit::Full);
            }
            if !before_publish(payload_slot) {
                return Err(TxFrameEmit::Busy);
            }
            let slot = state.next_slot;
            write_packet_tx_desc(
                packet_lane_tx_packet_desc_slot(state.meta, slot),
                state.queue_id,
                frame.slot.buf_idx,
                frame.tx_len,
                frame.flow_hash_hint,
                frame.dst_ipv4_hint,
                0,
            );
            state.next_slot = next_head;
            state.final_head = next_head;
            state.published_frames = state.published_frames.saturating_add(1);
            permit.record_published_frame();
            return Ok(frame.into_payload_slot());
        }
        let Some(token) = reserve_packet_tx_token(lane_id) else {
            return Err(TxFrameEmit::Full);
        };
        if !before_publish(payload_slot) {
            return Err(TxFrameEmit::Busy);
        }
        publish_packet_tx_slot(
            token,
            frame.slot.buf_idx,
            frame.tx_len,
            frame.flow_hash_hint,
            frame.dst_ipv4_hint,
        );
        permit.record_published_frame();
        Ok(frame.into_payload_slot())
    }
}

impl PacketTxPublishPermit<'_> {
    fn record_published_frame(&mut self) {
        self.published_frames = self.published_frames.saturating_add(1);
    }
}

impl Drop for PacketTxPublishPermit<'_> {
    fn drop(&mut self) {
        if self.released {
            return;
        }
        self.owner
            .state
            .store(PACKET_TX_OWNER_FREE, Ordering::Release);
        profile_inc!(tx_publish_permit_acquires);
        if self.published_frames != 0 {
            profile_inc!(tx_publish_permit_frames, self.published_frames);
            profile_max!(tx_publish_permit_max_frames, self.published_frames);
        }
        self.released = true;
        packet_lane_preempt_enable();
    }
}

impl PacketRxLaneOwner {
    const fn new(lane_id: usize) -> Self {
        Self {
            lane_id,
            state: AtomicU8::new(PACKET_RX_OWNER_FREE),
        }
    }

    fn try_begin_consume(&self) -> Option<PacketRxConsumePermit<'_>> {
        packet_lane_preempt_disable();
        match self.state.compare_exchange(
            PACKET_RX_OWNER_FREE,
            PACKET_RX_OWNER_BUSY,
            Ordering::AcqRel,
            Ordering::Acquire,
        ) {
            Ok(_) => Some(PacketRxConsumePermit {
                owner: self,
                released: false,
            }),
            Err(_) => {
                packet_lane_preempt_enable();
                None
            }
        }
    }

    fn try_pop_frame(&self) -> PacketRxPoll {
        let Some(_permit) = self.try_begin_consume() else {
            return PacketRxPoll::Busy;
        };
        pop_packet_rx_frame(self.lane_id)
    }

    fn try_consume_frame<R>(
        &self,
        f: impl FnOnce(PacketRxFrameView<'_>) -> (R, bool),
    ) -> PacketRxConsumeResult<R> {
        let Some(_permit) = self.try_begin_consume() else {
            return PacketRxConsumeResult::Busy;
        };
        consume_packet_rx_frame(self.lane_id, f)
    }
}

impl Drop for PacketRxConsumePermit<'_> {
    fn drop(&mut self) {
        if self.released {
            return;
        }
        self.owner
            .state
            .store(PACKET_RX_OWNER_FREE, Ordering::Release);
        self.released = true;
        packet_lane_preempt_enable();
    }
}

#[inline]
fn packet_lane_preempt_disable() {
    crate::interrupts::local_irq_disable();
    crate::percpu::preempt_disable();
    crate::interrupts::local_irq_enable();
}

#[inline]
fn packet_lane_preempt_enable() {
    crate::interrupts::local_irq_disable();
    crate::percpu::preempt_enable();
    crate::interrupts::local_irq_enable();
}

impl SharedMemDevice {
    fn new(shard_id: usize) -> Self {
        Self {
            shard_id,
            ingress: VecDeque::new(),
        }
    }

    fn pop_queued_rx_frame(&mut self) -> PacketRxPoll {
        if let Some(data) = self.ingress.pop_front() {
            if self.shard_id < PACKET_MAX_SHARDS {
                PACKET_LANES[self.shard_id]
                    .ingress_queued
                    .store(self.ingress.len() as u64, Ordering::Release);
            }
            return PacketRxPoll::Frame(PacketRxFrame { data, flags: 0 });
        }
        PacketRxPoll::Empty
    }

    fn push_ingress(&mut self, frame: Vec<u8>) -> bool {
        if self.ingress.len() >= PACKET_SHARD_INGRESS_CAP {
            return false;
        }
        self.ingress.push_back(frame);
        if self.shard_id < PACKET_MAX_SHARDS {
            PACKET_LANES[self.shard_id]
                .ingress_queued
                .store(self.ingress.len() as u64, Ordering::Release);
        }
        true
    }

    fn ingress_pending(&self) -> bool {
        !self.ingress.is_empty()
    }
}

impl PacketRxFrame {
    fn consume<R>(self, f: impl FnOnce(PacketRxFrameView<'_>) -> R) -> R {
        f(PacketRxFrameView {
            data: &self.data,
            flags: self.flags,
            packet_buf: None,
        })
    }
}

impl SharedMemTxToken {
    fn publish_fill(self, fill: &mut dyn FnMut(&mut [u8]) -> Option<usize>) -> TxFrameEmit {
        let buf = unsafe { core::slice::from_raw_parts_mut(self.data, self.buf_size) };
        let Some(tx_len) = fill(buf) else {
            return TxFrameEmit::Invalid;
        };
        if tx_len == 0 || tx_len > self.buf_size {
            return TxFrameEmit::Invalid;
        }
        let flow_hash_hint = if packet_lane_count_from_header() > 1 {
            tcp_frame_flow_hash(&buf[..tx_len])
        } else {
            None
        };
        let dst_ipv4_hint = packet_ipv4_dst_hint(&buf[..tx_len]);
        let buf_idx = self.buf_idx;
        publish_packet_tx_slot(self, buf_idx, tx_len, flow_hash_hint, dst_ipv4_hint);
        TxFrameEmit::Published
    }

    fn publish_host_released_retained_or_ring_fill(
        self,
        fill: &mut dyn FnMut(&mut [u8]) -> Option<usize>,
    ) -> TxFrameEmit {
        let lane_id = self.queue_id as usize;
        let Some(meta) = packet_lane_meta(lane_id) else {
            return TxFrameEmit::Invalid;
        };
        if meta.tx_release_ring_len != 0
            && let Some(retained_slot) = alloc_packet_tx_retained_slot(lane_id, meta)
        {
            let retained_buf_idx = meta.tx_packet_base_idx + retained_slot;
            let buf = unsafe {
                core::slice::from_raw_parts_mut(packet_buf_ptr(retained_buf_idx), self.buf_size)
            };
            let Some(tx_len) = fill(buf) else {
                let _ = release_packet_tx_retained_slot(lane_id, retained_slot);
                return TxFrameEmit::Invalid;
            };
            if tx_len == 0 || tx_len > self.buf_size {
                let _ = release_packet_tx_retained_slot(lane_id, retained_slot);
                return TxFrameEmit::Invalid;
            }
            let flow_hash_hint = if packet_lane_count_from_header() > 1 {
                tcp_frame_flow_hash(&buf[..tx_len])
            } else {
                None
            };
            let dst_ipv4_hint = packet_ipv4_dst_hint(&buf[..tx_len]);
            publish_packet_tx_slot_with_hint_flags(
                self,
                retained_buf_idx,
                tx_len,
                flow_hash_hint,
                dst_ipv4_hint,
                hyperflux_common::NET_PACKET_HINT_TX_HOST_RELEASE,
            );
            return TxFrameEmit::Published;
        }

        self.publish_fill(fill)
    }

    fn publish_retained_fill(
        self,
        fill: &mut dyn FnMut(&mut [u8]) -> Option<(usize, usize, usize)>,
    ) -> Result<PacketTxPayloadSlot, TxFrameEmit> {
        let lane_id = self.queue_id as usize;
        let Some(meta) = packet_lane_meta(lane_id) else {
            return Err(TxFrameEmit::Invalid);
        };
        let Some(retained_slot) = alloc_packet_tx_retained_slot(lane_id, meta) else {
            return Err(TxFrameEmit::Full);
        };
        let retained_buf_idx = meta.tx_packet_base_idx + retained_slot;
        let buf = unsafe {
            core::slice::from_raw_parts_mut(packet_buf_ptr(retained_buf_idx), self.buf_size)
        };
        let Some((tx_len, payload_offset, payload_len)) = fill(buf) else {
            let _ = release_packet_tx_retained_slot(lane_id, retained_slot);
            return Err(TxFrameEmit::Invalid);
        };
        if tx_len == 0
            || tx_len > self.buf_size
            || payload_offset > tx_len
            || payload_len > tx_len.saturating_sub(payload_offset)
        {
            let _ = release_packet_tx_retained_slot(lane_id, retained_slot);
            return Err(TxFrameEmit::Invalid);
        }
        let flow_hash_hint = if packet_lane_count_from_header() > 1 {
            tcp_frame_flow_hash(&buf[..tx_len])
        } else {
            None
        };
        let dst_ipv4_hint = packet_ipv4_dst_hint(&buf[..tx_len]);
        publish_packet_tx_slot(
            self,
            retained_buf_idx,
            tx_len,
            flow_hash_hint,
            dst_ipv4_hint,
        );
        Ok(PacketTxPayloadSlot {
            lane_id,
            slot: retained_slot,
            buf_idx: retained_buf_idx,
            payload_offset,
            len: payload_len,
        })
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum PacketDispatchResult {
    Dispatched,
    Dropped,
}

struct PacketWaitState {
    generation: u64,
    waiters: WaitList,
}

struct PacketWaitEvent {
    state: SpinLock<PacketWaitState>,
    /// Whether threads wait, to find out without the lock. Written under the lock.
    has_waiters: AtomicBool,
}

impl PacketWaitEvent {
    const fn new() -> Self {
        Self {
            state: SpinLock::new(PacketWaitState {
                generation: 0,
                waiters: WaitList::new(),
            }),
            has_waiters: AtomicBool::new(false),
        }
    }

    /// Wakes the next thread if what the threads wait for is still there after one of
    /// them took its part. A signal wakes only one of them.
    ///
    /// Read `still_ready` from the connection after that part was taken. A thread
    /// checks the connection under its lock when it starts to wait, so it is either
    /// seen here or sees what is left itself.
    fn pass_on(&self, still_ready: impl FnOnce() -> bool) {
        if self.has_waiters.load(Ordering::Acquire) && still_ready() {
            self.signal();
        }
    }

    fn note_waiters(&self, state: &PacketWaitState) {
        self.has_waiters
            .store(!state.waiters.is_empty(), Ordering::Release);
    }

    fn snapshot(&self) -> u64 {
        self.state.lock().generation
    }

    fn signal(&self) {
        self.signal_with_notify_all(false);
    }

    fn signal_all(&self) {
        self.signal_with_notify_all(true);
    }

    fn signal_with_notify_all(&self, notify_all: bool) {
        let owner = self.owner_key();
        if notify_all {
            // Wake under the lock: a woken thread that waits here again has to
            // take it, so this loop ends after the threads that wait now.
            let mut state = self.state.lock();
            state.generation = state.generation.wrapping_add(1);
            while let Some(waiter) = state.waiters.pop() {
                let _ = packet_wait_wake_one(owner, &waiter);
            }
            self.note_waiters(&state);
            drop(state);
            profile_inc!(readiness_wake_signals);
            profile_inc!(readiness_wake_all_signals);
            return;
        }

        let mut woken = false;
        loop {
            let waiter = {
                let mut state = self.state.lock();
                if !woken {
                    state.generation = state.generation.wrapping_add(1);
                    woken = true;
                }
                let waiter = state.waiters.pop();
                self.note_waiters(&state);
                waiter
            };
            let Some(waiter) = waiter else {
                break;
            };
            if packet_wait_wake_one(owner, &waiter) {
                break;
            }
        }
        profile_inc!(readiness_wake_signals);
        profile_inc!(readiness_wake_one_signals);
    }

    /// Returns after a signal, or once `deadline` has passed.
    fn wait_for_change(&self, observed: u64, deadline: Option<Instant>) {
        let current = crate::sched::current_thread_ptr();
        let owner = self.owner_key();
        assert!(
            !current.is_null(),
            "PacketWaitEvent::wait_for_change() requires a running guest thread"
        );

        loop {
            let should_park = {
                let mut state = self.state.lock();
                if state.generation != observed {
                    return;
                }
                unsafe {
                    if (*current).consume_park_permit() {
                        return;
                    }
                    (*current).set_wait_queue_waiting_for(owner);
                }
                unsafe { state.waiters.push(current) };
                self.note_waiters(&state);
                true
            };

            if should_park {
                self.park_registered(current, deadline);
            }
            if has_passed(deadline) {
                return;
            }
        }
    }

    fn prepare_wait_after_snapshot(&self, observed: u64) -> Option<*mut crate::thread::Thread> {
        let owner = self.owner_key();
        let mut state = self.state.lock();
        if state.generation != observed {
            return None;
        }

        let current = crate::sched::current_thread_ptr();
        assert!(
            !current.is_null(),
            "PacketWaitEvent::prepare_wait_after_snapshot() requires a running guest thread"
        );

        unsafe {
            if (*current).consume_park_permit() {
                return None;
            }
            (*current).set_wait_queue_waiting_for(owner);
        }
        unsafe { state.waiters.push(current) };
        self.note_waiters(&state);
        Some(current)
    }

    fn park_registered(&self, current: *mut crate::thread::Thread, deadline: Option<Instant>) {
        if current.is_null() {
            return;
        }
        let timeout = deadline.map(|deadline| deadline.saturating_duration_since(Instant::now()));
        let _ = crate::sched::park_current_external_io(timeout);
        self.finish_wait(current);
    }

    /// Normal Packet wakeups pop the waiter before unparking it. A park permit
    /// from elsewhere can return the thread while it is still in the list. Any
    /// unpark clears the owner key, so only the list itself says which it was.
    fn finish_wait(&self, current: *mut crate::thread::Thread) {
        let _ = unsafe { (*current).take_wait_queue_waiting_for(self.owner_key()) };
        if still_waiting(current) {
            let mut state = self.state.lock();
            unsafe { state.waiters.remove(current) };
            self.note_waiters(&state);
        }
    }

    fn owner_key(&self) -> usize {
        self as *const Self as usize
    }
}

/// Callers look for what they wait for once more before they give up, so nothing is
/// lost if it arrives just as the time is up.
fn has_passed(deadline: Option<Instant>) -> bool {
    deadline.is_some_and(|deadline| Instant::now() >= deadline)
}

/// When a wait of at most `timeout` ends. `None` means that it never does.
fn deadline_after(timeout: Duration) -> Option<Instant> {
    Instant::now().checked_add(timeout)
}

fn packet_wait_wake_one(owner: usize, waiter: &ThreadRef) -> bool {
    let thread = waiter.as_ptr();
    let registered = unsafe { (*thread).take_wait_queue_waiting_for(owner) };
    registered && crate::sched::unpark_thread(thread)
}

struct PacketStreamWaiters {
    rx_ready: PacketWaitEvent,
    tx_ready: PacketWaitEvent,
    connect_ready: PacketWaitEvent,
    closed: PacketWaitEvent,
    rx_ready_tsc: AtomicU64,
    poll: PollSlot,
}

impl PacketStreamWaiters {
    const fn new() -> Self {
        Self {
            rx_ready: PacketWaitEvent::new(),
            tx_ready: PacketWaitEvent::new(),
            connect_ready: PacketWaitEvent::new(),
            closed: PacketWaitEvent::new(),
            rx_ready_tsc: AtomicU64::new(0),
            poll: PollSlot::new(),
        }
    }

    fn signal_all(&self) {
        self.rx_ready.signal_all();
        self.tx_ready.signal_all();
        self.connect_ready.signal_all();
        self.closed.signal_all();
        self.poll.notify(POLL_READABLE | POLL_WRITABLE);
    }

    fn note_rx_ready(&self) {
        self.note_rx_ready_at(crate::metrics::read_tsc_serialized());
    }

    fn note_rx_ready_at(&self, tsc: u64) {
        if tsc == 0 {
            return;
        }
        let _ = self
            .rx_ready_tsc
            .compare_exchange(0, tsc, Ordering::AcqRel, Ordering::Acquire);
    }

    fn take_rx_ready_tsc(&self) -> Option<u64> {
        match self.rx_ready_tsc.swap(0, Ordering::AcqRel) {
            0 => None,
            tsc => Some(tsc),
        }
    }
}

#[derive(Clone)]
struct PacketStreamHandle {
    stream_id: u32,
    shard_id: usize,
    local_id: u32,
    waiters: Arc<PacketStreamWaiters>,
    conn: TcpConnHandle,
}

struct PacketListenerWaiters {
    accept_ready: PacketWaitEvent,
    closed: PacketWaitEvent,
    poll: PollSlot,
}

impl PacketListenerWaiters {
    const fn new() -> Self {
        Self {
            accept_ready: PacketWaitEvent::new(),
            closed: PacketWaitEvent::new(),
            poll: PollSlot::new(),
        }
    }

    fn signal_all(&self) {
        self.accept_ready.signal_all();
        self.closed.signal_all();
    }
}

enum PacketDeferredSignal {
    StreamRx(Arc<PacketStreamWaiters>),
    StreamTx(Arc<PacketStreamWaiters>),
    StreamConnect(Arc<PacketStreamWaiters>),
    StreamAll(Arc<PacketStreamWaiters>),
    ListenerAccept(Arc<PacketListenerWaiters>),
}

#[derive(Default)]
struct PacketDeferredSignals {
    signals: Vec<PacketDeferredSignal>,
}

impl PacketDeferredSignals {
    fn stream_rx(&mut self, waiters: Arc<PacketStreamWaiters>) {
        self.signals.push(PacketDeferredSignal::StreamRx(waiters));
    }

    fn stream_tx(&mut self, waiters: Arc<PacketStreamWaiters>) {
        self.signals.push(PacketDeferredSignal::StreamTx(waiters));
    }

    fn stream_connect(&mut self, waiters: Arc<PacketStreamWaiters>) {
        self.signals
            .push(PacketDeferredSignal::StreamConnect(waiters));
    }

    fn stream_all(&mut self, waiters: Arc<PacketStreamWaiters>) {
        self.signals.push(PacketDeferredSignal::StreamAll(waiters));
    }

    fn listener_accept(&mut self, waiters: Arc<PacketListenerWaiters>) {
        self.signals
            .push(PacketDeferredSignal::ListenerAccept(waiters));
    }

    fn extend(&mut self, mut other: PacketDeferredSignals) {
        self.signals.append(&mut other.signals);
    }

    fn fire(self) {
        for signal in self.signals {
            match signal {
                PacketDeferredSignal::StreamRx(waiters) => {
                    waiters.rx_ready.signal();
                    waiters.poll.notify(POLL_READABLE);
                }
                PacketDeferredSignal::StreamTx(waiters) => {
                    waiters.tx_ready.signal();
                    waiters.poll.notify(POLL_WRITABLE);
                }
                PacketDeferredSignal::StreamConnect(waiters) => {
                    waiters.connect_ready.signal();
                    waiters.poll.notify(POLL_WRITABLE);
                }
                PacketDeferredSignal::StreamAll(waiters) => waiters.signal_all(),
                PacketDeferredSignal::ListenerAccept(waiters) => {
                    waiters.accept_ready.signal();
                    waiters.poll.notify(POLL_READABLE);
                }
            }
        }
    }
}

struct PacketStreamState {
    handle: TcpConnHandle,
    waiters: Arc<PacketStreamWaiters>,
}

struct PacketListener {
    waiters: Arc<PacketListenerWaiters>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum PacketStreamWaitKind {
    Rx,
    Tx,
    Connect,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum PacketRecvMode {
    Take,
    /// The data stays for the next call.
    Peek,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum PacketPreparedWait {
    Ready,
    Closed,
    Park(*mut crate::thread::Thread),
}

#[derive(Clone, Copy, Default)]
struct PacketPollOutcome {
    made_progress: bool,
    iterations: u64,
    budget_exhausted: bool,
    lock_contended: bool,
}

#[derive(Default)]
struct PacketPollReport {
    outcome: PacketPollOutcome,
    signals: PacketDeferredSignals,
}

/// Senders that the lane turned away although their connections could send. The
/// lane was in use, its ring was full, or acknowledgements of any connection
/// had to free slots first.
#[derive(Default)]
struct TxSpaceWaiters {
    streams: BTreeSet<u32>,
    /// What the host was told last.
    interest: TxSpaceInterest,
}

/// Why a lane needs space, with or without a waiting thread. The host reports free space
/// then, and it interrupts a computing thread if the guest does not look at it.
#[derive(Clone, Copy, Default, PartialEq, Eq)]
struct TxSpaceInterest {
    /// The ring was full at the last look.
    full: bool,
    /// Senders were turned away.
    refused: bool,
}

impl TxSpaceInterest {
    fn any(self) -> bool {
        self.full || self.refused
    }
}

struct PacketShard {
    shard_id: usize,
    shard_count: usize,
    direct_rx: bool,
    device: SpinLock<SharedMemDevice>,
    rx_owner: PacketRxLaneOwner,
    tx_owner: PacketTxLaneOwner,
    tx_space: SpinLock<TxSpaceWaiters>,
    stack: FluxTcpStack,
    state: SpinLock<PacketShardState>,
}

struct PacketShardState {
    streams: BTreeMap<u32, PacketStreamState>,
    listeners: BTreeMap<u32, PacketListener>,
    next_ephemeral_port: u16,
}

impl PacketShard {
    fn new(config: PacketNetConfig, shard_id: usize, shard_count: usize, direct_rx: bool) -> Self {
        Self {
            shard_id,
            shard_count: shard_count.max(1),
            direct_rx,
            device: SpinLock::new(SharedMemDevice::new(shard_id)),
            rx_owner: PacketRxLaneOwner::new(shard_id),
            tx_owner: PacketTxLaneOwner::new(shard_id, packet_lane_has_retained_slots(shard_id)),
            tx_space: SpinLock::new(TxSpaceWaiters::default()),
            stack: FluxTcpStack::new(StackConfig {
                mac: config.mac,
                ipv4: config.ipv4,
                netmask: config.netmask,
                gateway: config.gateway,
                mtu: config.mtu,
                packet_buf_size: config.packet_buf_size,
                shard_id,
            }),
            state: SpinLock::new(PacketShardState {
                streams: BTreeMap::new(),
                listeners: BTreeMap::new(),
                next_ephemeral_port: EPHEMERAL_PORT_FIRST.saturating_add(shard_id as u16),
            }),
        }
    }

    fn poll_report(&self) -> PacketPollReport {
        let mut made_progress = false;
        let mut iterations = 0u64;
        let mut hit_iteration_budget = true;
        let mut lock_contended = false;
        let mut signals = PacketDeferredSignals::default();
        for _ in 0..PACKET_STACK_POLL_BUDGET {
            iterations = iterations.saturating_add(1);
            let now_us = packet_now_us();
            let mut rx_timer_progressed = false;
            if self.direct_rx {
                match self.rx_owner.try_consume_frame(|frame| {
                    let (frame_progress, tcp_progress, retained) = self
                        .stack
                        .process_frame_progress_with_rx_flags_and_packet_buf(
                            frame.data,
                            frame.flags,
                            frame.packet_buf,
                            now_us,
                        );
                    ((frame_progress, tcp_progress), retained)
                }) {
                    PacketRxConsumeResult::Frame((frame_progress, tcp_progress)) => {
                        if tcp_progress.has_readiness() {
                            self.signal_tcp_progress(tcp_progress, &mut signals);
                        }
                        rx_timer_progressed |= frame_progress;
                    }
                    PacketRxConsumeResult::ConsumedInvalid => {
                        rx_timer_progressed = true;
                    }
                    PacketRxConsumeResult::Busy => {
                        lock_contended = true;
                        hit_iteration_budget = false;
                        break;
                    }
                    PacketRxConsumeResult::Empty => {}
                }
            } else {
                match self.device.lock().pop_queued_rx_frame() {
                    PacketRxPoll::Frame(frame) => {
                        let frame_progressed = frame.consume(|frame| {
                            let (frame_progress, tcp_progress) =
                                self.stack.process_frame_progress_with_rx_flags(
                                    frame.data,
                                    frame.flags,
                                    now_us,
                                );
                            if tcp_progress.has_readiness() {
                                self.signal_tcp_progress(tcp_progress, &mut signals);
                            }
                            frame_progress
                        });
                        rx_timer_progressed |= frame_progressed;
                    }
                    PacketRxPoll::ConsumedInvalid => {
                        rx_timer_progressed = true;
                    }
                    PacketRxPoll::Busy => {
                        lock_contended = true;
                        hit_iteration_budget = false;
                        break;
                    }
                    PacketRxPoll::Empty => {}
                }
            }
            rx_timer_progressed |= self.stack.poll_timers_progress(now_us, |progress| {
                self.signal_tcp_progress(progress, &mut signals);
            });
            rx_timer_progressed |= self.flush_tx_owned();
            if !rx_timer_progressed {
                hit_iteration_budget = false;
                break;
            }
            made_progress = true;
        }
        self.settle_tx_lane(None, &mut signals);
        let ingress_pending = self.device.lock().ingress_pending();
        let budget_exhausted = hit_iteration_budget
            && (ingress_pending
                || (self.direct_rx && packet_lane_rx_pending(self.shard_id))
                || self.has_due_runtime_timer()
                || self.stack.pending_tx());
        profile_inc!(poll_calls);
        profile_inc!(poll_iterations, iterations);
        if made_progress {
            profile_inc!(poll_progress_calls);
        }
        if budget_exhausted {
            profile_inc!(poll_budget_exhausted);
        }
        self.refresh_timer_deadline();
        PacketPollReport {
            outcome: PacketPollOutcome {
                made_progress,
                iterations,
                budget_exhausted,
                lock_contended,
            },
            signals,
        }
    }

    fn flush_tx_after_app_io(&self, signals: &mut PacketDeferredSignals) {
        let _ = self.flush_tx_owned();
        self.settle_tx_lane(None, signals);
        self.refresh_timer_deadline();
    }

    /// Sends, or arranges that the sender is signalled when it can try again.
    fn try_send(
        &self,
        handle: &PacketStreamHandle,
        data: &[u8],
        signals: &mut PacketDeferredSignals,
    ) -> Result<Option<usize>, NetError> {
        let attempt = || {
            let mut publisher = self.tx_owner.publisher();
            self.stack.try_send_handle_with_publisher(
                &handle.conn,
                data,
                packet_now_us(),
                &mut publisher,
            )
        };
        let mut outcome = attempt();
        if matches!(outcome, Ok(SendOutcome::LaneRefused)) {
            // The lane may have become free before it knew of this sender, so
            // try once more after telling it.
            self.wait_for_tx_lane(handle.local_id);
            outcome = attempt();
            if !matches!(outcome, Ok(SendOutcome::LaneRefused)) {
                self.stop_waiting_for_tx_lane(handle, signals);
            }
        }
        if !matches!(outcome, Ok(SendOutcome::Sent(_))) {
            // This attempt used the lane for a moment and can have been the
            // reason why another sender was turned away.
            self.settle_tx_lane(Some(handle.local_id), signals);
        } else if packet_shard_tx_full(self.shard_id) {
            // There is room again, and this sender is the first one to notice.
            self.settle_tx_lane(None, signals);
        }
        outcome.map(SendOutcome::sent)
    }

    fn wait_for_tx_lane(&self, stream_id: u32) {
        let mut tx_space = self.tx_space.lock();
        tx_space.streams.insert(stream_id);
        self.update_tx_space_waiters(&mut tx_space);
    }

    /// Other threads may wait for the lane on behalf of the same connection, so
    /// this wakes one of them.
    fn stop_waiting_for_tx_lane(
        &self,
        handle: &PacketStreamHandle,
        signals: &mut PacketDeferredSignals,
    ) {
        let waited = {
            let mut tx_space = self.tx_space.lock();
            let waited = tx_space.streams.remove(&handle.local_id);
            self.update_tx_space_waiters(&mut tx_space);
            waited
        };
        if waited {
            signals.stream_tx(Arc::clone(&handle.waiters));
        }
    }

    fn waits_for_tx_lane(&self, stream_id: u32) -> bool {
        packet_lane_tx_refused(self.shard_id) && self.tx_space.lock().streams.contains(&stream_id)
    }

    fn update_tx_space_waiters(&self, tx_space: &mut TxSpaceWaiters) {
        let interest = TxSpaceInterest {
            full: packet_shard_tx_full(self.shard_id),
            refused: !tx_space.streams.is_empty(),
        };
        if let Some(lane) = PACKET_LANES.get(self.shard_id) {
            lane.tx_refused
                .store(interest.refused as u8, Ordering::Release);
        }
        if interest != tx_space.interest {
            publish_tx_space_interest(self.shard_id, tx_space.interest, interest);
            tx_space.interest = interest;
        }
        // The caller looks at the lane next. Whoever frees it does so first and
        // then looks for waiters.
        atomic::fence(Ordering::SeqCst);
    }

    /// Call it after using the lane or freeing slots. It wakes the senders that
    /// the lane turned away, except `current`, if there is room for them now.
    fn settle_tx_lane(&self, current: Option<u32>, signals: &mut PacketDeferredSignals) {
        atomic::fence(Ordering::SeqCst);
        while packet_shard_tx_full(self.shard_id)
            // The last frame that fits does not mark the ring as full.
            || (packet_lane_tx_refused(self.shard_id)
                && !packet_lane_tx_ring_has_room(self.shard_id))
        {
            PACKET_LANES[self.shard_id]
                .tx_full
                .store(1, Ordering::Release);
            self.update_tx_space_waiters(&mut self.tx_space.lock());
            if !packet_lane_tx_ring_has_room(self.shard_id) {
                break;
            }
            PACKET_LANES[self.shard_id]
                .tx_full
                .store(0, Ordering::Release);
            // Frames may have stayed behind when the ring was full.
            let _ = self.flush_tx_owned();
            self.update_tx_space_waiters(&mut self.tx_space.lock());
        }
        if !packet_lane_tx_refused(self.shard_id) || !packet_lane_accepts_data(self.shard_id) {
            return;
        }
        let ready = {
            let mut tx_space = self.tx_space.lock();
            let mut ready = core::mem::take(&mut tx_space.streams);
            if let Some(current) = current
                && ready.remove(&current)
            {
                tx_space.streams.insert(current);
            }
            self.update_tx_space_waiters(&mut tx_space);
            ready
        };
        let state = self.state.lock();
        for stream_id in ready {
            if let Some(stream) = state.streams.get(&stream_id) {
                signals.stream_tx(Arc::clone(&stream.waiters));
            }
        }
    }

    fn flush_tx_owned(&self) -> bool {
        let mut publisher = self.tx_owner.publisher();
        self.stack.flush_tx(&mut publisher)
    }

    fn runtime_poll_deadline_tsc(&self) -> Option<u64> {
        let khz = crate::sched::current_tsc_khz().max(1);
        self.stack
            .next_timer_deadline_us()
            .map(|deadline_us| deadline_us.saturating_mul(khz).saturating_div(1_000))
    }

    fn has_due_runtime_timer(&self) -> bool {
        if packet_shard_tx_full(self.shard_id) {
            return false;
        }
        self.runtime_poll_deadline_tsc()
            .is_some_and(|deadline| deadline <= crate::metrics::read_tsc_serialized())
    }

    fn refresh_timer_deadline(&self) {
        let deadline = if packet_shard_tx_full(self.shard_id) {
            0
        } else {
            self.runtime_poll_deadline_tsc().unwrap_or(0)
        };
        if self.shard_id < PACKET_MAX_SHARDS {
            PACKET_LANES[self.shard_id]
                .timer_deadline
                .store(deadline, Ordering::Release);
        }
    }

    fn stream_ready_for_handle(&self, handle: &TcpConnHandle) -> Result<StackReadyState, NetError> {
        self.stack.ready_state_for_handle(handle)
    }

    fn prepare_stream_wait(
        &self,
        stream_id: u32,
        handle: &TcpConnHandle,
        waiters: &PacketStreamWaiters,
        kind: PacketStreamWaitKind,
    ) -> Result<PacketPreparedWait, NetError> {
        let wait_event = match kind {
            PacketStreamWaitKind::Rx => &waiters.rx_ready,
            PacketStreamWaitKind::Tx => &waiters.tx_ready,
            PacketStreamWaitKind::Connect => &waiters.connect_ready,
        };
        let observed = wait_event.snapshot();
        Ok(self
            .stack
            .with_ready_state_for_handle(handle, |ready| match kind {
                PacketStreamWaitKind::Rx if ready.rx => PacketPreparedWait::Ready,
                PacketStreamWaitKind::Tx if ready.tx && !self.waits_for_tx_lane(stream_id) => {
                    PacketPreparedWait::Ready
                }
                PacketStreamWaitKind::Connect if ready.connect => PacketPreparedWait::Ready,
                PacketStreamWaitKind::Connect if ready.closed => PacketPreparedWait::Closed,
                PacketStreamWaitKind::Rx | PacketStreamWaitKind::Tx if ready.closed => {
                    PacketPreparedWait::Ready
                }
                PacketStreamWaitKind::Rx
                | PacketStreamWaitKind::Tx
                | PacketStreamWaitKind::Connect => wait_event
                    .prepare_wait_after_snapshot(observed)
                    .map_or(PacketPreparedWait::Ready, PacketPreparedWait::Park),
            }))
    }

    fn signal_tcp_progress(&self, progress: TcpProgress, signals: &mut PacketDeferredSignals) {
        if let Some(conn_id) = progress.conn_id {
            let state = self.state.lock();
            if let Some(stream) = state.streams.get(&conn_id) {
                let waiters = Arc::clone(&stream.waiters);
                drop(state);
                if progress.closed {
                    signals.stream_all(waiters);
                    return;
                }
                if progress.rx_ready {
                    waiters.note_rx_ready();
                    signals.stream_rx(Arc::clone(&waiters));
                }
                if progress.tx_ready {
                    signals.stream_tx(Arc::clone(&waiters));
                }
                if progress.connect_ready {
                    signals.stream_connect(waiters);
                }
            }
        }

        if progress.accept_ready
            && let Some(listener_id) = progress.listener_id
        {
            let state = self.state.lock();
            if let Some(listener) = state.listeners.get(&listener_id) {
                signals.listener_accept(Arc::clone(&listener.waiters));
            }
        }
    }

    fn register_stream(&self, id: u32, handle: TcpConnHandle) -> Result<u32, NetError> {
        let ready = self.stream_ready_for_handle(&handle)?;
        let waiters = Arc::new(PacketStreamWaiters::new());
        if ready.rx {
            waiters.note_rx_ready();
        }
        self.state
            .lock()
            .streams
            .insert(id, PacketStreamState { handle, waiters });
        Ok(id)
    }

    fn alloc_ephemeral_port(&self) -> u16 {
        let mut state = self.state.lock();
        let port = state.next_ephemeral_port;
        let next = state.next_ephemeral_port as usize + self.shard_count;
        state.next_ephemeral_port = if next > 65535 {
            EPHEMERAL_PORT_FIRST.saturating_add(self.shard_id as u16)
        } else {
            next as u16
        };
        port
    }

    fn connect(&self, addr: SocketAddrV4, local_port: u16) -> Result<u32, NetError> {
        let id = self.stack.connect(
            addr.ip().into_u32(),
            addr.port(),
            local_port,
            packet_now_us(),
        )?;
        let handle = self.stack.conn_handle(id).ok_or(NetError::BadConnId)?;
        self.register_stream(id, handle)
    }

    fn alloc_ephemeral_port_for_reply_lane(
        &self,
        local_ip: u32,
        remote_ip: u32,
        remote_port: u16,
        desired_shard: usize,
    ) -> u16 {
        let max_attempts = usize::from(u16::MAX - EPHEMERAL_PORT_FIRST) + 1;
        for _ in 0..max_attempts {
            let port = self.alloc_ephemeral_port();
            if tcp_reply_lane_for_packet_service_hash(
                local_ip,
                port,
                remote_ip,
                remote_port,
                self.shard_count,
            ) == desired_shard
            {
                return port;
            }
        }
        self.alloc_ephemeral_port()
    }

    fn listen(
        &self,
        port: u16,
        backlog: usize,
        waiters: Arc<PacketListenerWaiters>,
    ) -> Result<u32, NetError> {
        let backlog = backlog.clamp(1, PACKET_LISTEN_BACKLOG_CAP);
        let listener_id = self.stack.listen(port, backlog)?;
        self.state
            .lock()
            .listeners
            .insert(listener_id, PacketListener { waiters });
        Ok(listener_id)
    }

    fn try_accept(
        &self,
        listener_id: u32,
    ) -> Result<(Option<u32>, PacketDeferredSignals), NetError> {
        let mut signals = PacketDeferredSignals::default();
        signals.extend(self.poll_report().signals);
        let Some((stream_id, handle)) = self.stack.try_accept(listener_id)? else {
            return Ok((None, signals));
        };
        self.register_stream(stream_id, handle)?;
        self.refresh_timer_deadline();
        Ok((Some(stream_id), signals))
    }

    fn stream_endpoint(
        &self,
        stream_id: u32,
    ) -> Result<(Arc<PacketStreamWaiters>, TcpConnHandle), NetError> {
        self.state
            .lock()
            .streams
            .get(&stream_id)
            .map(|stream| (Arc::clone(&stream.waiters), stream.handle.clone()))
            .ok_or(NetError::BadConnId)
    }

    fn close_stream(&self, stream_id: u32) -> Option<PacketStreamState> {
        if let Some(stream) = self.state.lock().streams.remove(&stream_id) {
            let _ = self.stack.close_handle(&stream.handle, packet_now_us());
            self.refresh_timer_deadline();
            return Some(stream);
        }
        None
    }

    fn close_listener(&self, listener_id: u32) -> Option<Arc<PacketListenerWaiters>> {
        // The lock is free again after this line. Waking senders takes it.
        let listener = self.state.lock().listeners.remove(&listener_id)?;
        let mut signals = PacketDeferredSignals::default();
        let _ = self.stack.close_listener(listener_id, packet_now_us());
        self.flush_tx_after_app_io(&mut signals);
        signals.fire();
        Some(listener.waiters)
    }
}

struct PacketListenerGroup {
    port: u16,
    local_ids: Vec<(usize, u32)>,
    waiters: Arc<PacketListenerWaiters>,
    next_accept_shard: usize,
}

struct PacketListenerTable {
    listeners: BTreeMap<u32, PacketListenerGroup>,
    next_listener_id: u32,
}

struct PacketRuntime {
    config: PacketNetConfig,
    shard_count: usize,
    direct_rx: bool,
    shards: Vec<PacketShard>,
    listeners: Mutex<PacketListenerTable>,
    next_connect_shard: AtomicUsize,
    next_unhashable_shard: AtomicUsize,
    flow_shards: Mutex<BTreeMap<PacketFlowKey, usize>>,
}

impl PacketRuntime {
    fn new(config: PacketNetConfig) -> Self {
        let shard_count = config.shard_count.clamp(1, PACKET_MAX_SHARDS);
        let mut shards = Vec::with_capacity(shard_count);
        for shard_id in 0..shard_count {
            shards.push(PacketShard::new(config, shard_id, shard_count, true));
        }
        Self {
            config,
            shard_count,
            direct_rx: true,
            shards,
            listeners: Mutex::new(PacketListenerTable {
                listeners: BTreeMap::new(),
                next_listener_id: 1,
            }),
            next_connect_shard: AtomicUsize::new(0),
            next_unhashable_shard: AtomicUsize::new(0),
            flow_shards: Mutex::new(BTreeMap::new()),
        }
    }

    fn encode_handle(&self, shard_id: usize, local_id: u32) -> u32 {
        if self.shard_count == 1 {
            return local_id;
        }
        debug_assert!(shard_id < self.shard_count);
        debug_assert!(local_id <= PACKET_HANDLE_LOCAL_MASK);
        (((shard_id as u32) + 1) << PACKET_HANDLE_LOCAL_BITS)
            | (local_id & PACKET_HANDLE_LOCAL_MASK)
    }

    fn decode_handle(&self, id: u32) -> Result<(usize, u32), NetError> {
        if self.shard_count == 1 {
            return (id != 0).then_some((0, id)).ok_or(NetError::BadConnId);
        }
        let shard = (id >> PACKET_HANDLE_LOCAL_BITS)
            .checked_sub(1)
            .ok_or(NetError::BadConnId)? as usize;
        let local = id & PACKET_HANDLE_LOCAL_MASK;
        if shard >= self.shard_count || local == 0 {
            return Err(NetError::BadConnId);
        }
        Ok((shard, local))
    }

    fn poll(&self) -> bool {
        self.dispatch_rx();
        let mut made_progress = false;
        for shard_id in 0..self.shard_count {
            made_progress |= self.poll_shard(shard_id).made_progress;
        }
        made_progress
    }

    fn poll_shard(&self, shard_id: usize) -> PacketPollOutcome {
        let Some(shard) = self.shards.get(shard_id) else {
            return PacketPollOutcome::default();
        };
        let report = shard.poll_report();
        let outcome = report.outcome;
        report.signals.fire();
        publish_packet_timer_deadline_from_shards(self.shard_count);
        outcome
    }

    fn try_poll_shard(&self, shard_id: usize) -> Option<PacketPollOutcome> {
        let shard = self.shards.get(shard_id)?;
        let report = shard.poll_report();
        let outcome = report.outcome;
        report.signals.fire();
        Some(outcome)
    }

    fn poll_assigned_shards(&self, vcpu_id: usize, active_lane_mask: u64) -> PacketPollOutcome {
        self.dispatch_rx();
        let mut outcome = PacketPollOutcome::default();
        for shard_id in 0..self.shard_count {
            if !packet_vcpu_owns_logical_lane(self.shard_count, active_lane_mask, vcpu_id, shard_id)
            {
                continue;
            }
            let Some(shard_outcome) = self.try_poll_shard(shard_id) else {
                outcome.lock_contended = true;
                outcome.budget_exhausted = true;
                continue;
            };
            outcome.made_progress |= shard_outcome.made_progress;
            outcome.iterations = outcome.iterations.saturating_add(shard_outcome.iterations);
            outcome.budget_exhausted |= shard_outcome.budget_exhausted;
            outcome.lock_contended |= shard_outcome.lock_contended;
        }
        publish_packet_timer_deadline_from_shards(self.shard_count);
        outcome
    }

    fn assigned_lane_mask(&self, vcpu_id: usize, active_lane_mask: u64) -> u64 {
        let mut mask = 0u64;
        for shard_id in 0..self.shard_count {
            if packet_vcpu_owns_logical_lane(self.shard_count, active_lane_mask, vcpu_id, shard_id)
            {
                mask |= 1u64 << shard_id;
            }
        }
        mask
    }

    fn has_pending_ingress(&self, shard_id: usize) -> bool {
        PACKET_LANES
            .get(shard_id)
            .is_some_and(|lane| lane.ingress_queued.load(Ordering::Acquire) != 0)
    }

    fn dispatch_rx(&self) -> bool {
        if self.direct_rx {
            return false;
        }
        if self.shard_count == 1 {
            return false;
        }
        if PACKET_RX_DISPATCH_OWNER
            .compare_exchange(0, 1, Ordering::AcqRel, Ordering::Acquire)
            .is_err()
        {
            profile_inc!(rx_dispatch_contention);
            return false;
        }

        let mut dispatched = false;
        let mut frames = 0u64;
        let Some(rx_owner) = self.shards.first().map(|shard| &shard.rx_owner) else {
            PACKET_RX_DISPATCH_OWNER.store(0, Ordering::Release);
            return false;
        };
        for _ in 0..PACKET_RX_DISPATCH_BUDGET {
            match rx_owner.try_pop_frame() {
                PacketRxPoll::Frame(frame) => match self.dispatch_frame(frame.data) {
                    PacketDispatchResult::Dispatched => {
                        dispatched = true;
                        frames = frames.saturating_add(1);
                    }
                    PacketDispatchResult::Dropped => {}
                },
                PacketRxPoll::ConsumedInvalid => {
                    dispatched = true;
                }
                PacketRxPoll::Empty | PacketRxPoll::Busy => break,
            }
        }
        PACKET_RX_DISPATCH_OWNER.store(0, Ordering::Release);

        if dispatched {
            profile_inc!(rx_dispatch_calls);
            profile_inc!(rx_dispatch_frames, frames);
        }
        dispatched
    }

    fn dispatch_frame(&self, frame: Vec<u8>) -> PacketDispatchResult {
        let mut targets = [usize::MAX; PACKET_MAX_SHARDS];
        let target_count = self.route_frame(&frame, &mut targets);
        if target_count == 0 {
            return PacketDispatchResult::Dropped;
        }

        let mut frame = Some(frame);
        let mut result = PacketDispatchResult::Dispatched;
        for (idx, &shard_id) in targets.iter().take(target_count).enumerate() {
            let data = if idx + 1 == target_count {
                frame.take().unwrap_or_default()
            } else {
                frame.as_ref().cloned().unwrap_or_default()
            };
            let shard_result = self.push_frame_to_shard(shard_id, data);
            if shard_result == PacketDispatchResult::Dropped
                && result == PacketDispatchResult::Dispatched
            {
                result = PacketDispatchResult::Dropped;
            }
        }
        result
    }

    fn push_frame_to_shard(&self, shard_id: usize, frame: Vec<u8>) -> PacketDispatchResult {
        let Some(shard) = self.shards.get(shard_id) else {
            increment_device_status(|status| {
                status.rx_drops = status.rx_drops.saturating_add(1);
                status.last_error = NetError::BadConnId as u32;
            });
            profile_inc!(rx_dispatch_drops);
            return PacketDispatchResult::Dropped;
        };
        let pushed = shard.device.lock().push_ingress(frame);
        if !pushed {
            increment_device_status(|status| {
                status.rx_drops = status.rx_drops.saturating_add(1);
                status.last_error = NetError::TooManyConns as u32;
            });
            profile_inc!(rx_dispatch_drops);
            return PacketDispatchResult::Dropped;
        }
        if shard_id < 64 {
            PACKET_SOFTIRQ_ACTIVE_LANES.fetch_or(1u64 << shard_id, Ordering::AcqRel);
        }
        PacketDispatchResult::Dispatched
    }

    fn route_frame(&self, frame: &[u8], targets: &mut [usize; PACKET_MAX_SHARDS]) -> usize {
        if let Some(route) =
            FluxTcpStack::classify_arp_route(frame, self.config.ipv4, self.shard_count)
        {
            match route {
                PacketArpRoute::Owner => {
                    targets[0] = 0;
                    return 1;
                }
                PacketArpRoute::Fanout => {
                    profile_inc!(rx_dispatch_arp_fanout);
                    for (idx, slot) in targets.iter_mut().enumerate().take(self.shard_count) {
                        *slot = idx;
                    }
                    return self.shard_count;
                }
            }
        }

        let shard_id = if let Some(key) = tcp_flow_key(frame, self.config.ipv4) {
            let mut flow_shards = self.flow_shards.lock();
            *flow_shards
                .entry(key)
                .or_insert_with(|| hash_flow_key(key) as usize % self.shard_count)
        } else {
            self.next_unhashable_shard.fetch_add(1, Ordering::Relaxed) % self.shard_count
        };
        targets[0] = shard_id;
        1
    }

    fn connect(&self, addr: SocketAddrV4) -> Result<u32, NetError> {
        let shard_id = self.next_connect_shard.fetch_add(1, Ordering::Relaxed) % self.shard_count;
        let (local_id, key, signals) = {
            let shard = &self.shards[shard_id];
            let local_port = shard.alloc_ephemeral_port_for_reply_lane(
                self.config.ipv4,
                addr.ip().into_u32(),
                addr.port(),
                shard_id,
            );
            let local_id = shard.connect(addr, local_port)?;
            let key = Self::stream_flow_key_from_shard(shard, local_id);
            let signals = shard.poll_report().signals;
            (local_id, key, signals)
        };
        if let Some(key) = key {
            self.flow_shards.lock().insert(key, shard_id);
        }
        signals.fire();
        publish_packet_timer_deadline_from_shards(self.shard_count);
        Ok(self.encode_handle(shard_id, local_id))
    }

    fn stream_flow_key_from_shard(shard: &PacketShard, local_id: u32) -> Option<PacketFlowKey> {
        shard.stack.flow_key(local_id)
    }

    /// Port 0 means any free port.
    fn listen(&self, port: u16, backlog: usize) -> Result<u32, NetError> {
        if port != 0 {
            return self.listen_on(port, backlog);
        }
        (EPHEMERAL_PORT_FIRST..=u16::MAX)
            .map(|port| self.listen_on(port, backlog))
            .find(|result| *result != Err(NetError::AddrInUse))
            .unwrap_or(Err(NetError::AddrInUse))
    }

    fn listen_on(&self, port: u16, backlog: usize) -> Result<u32, NetError> {
        let listener_id = {
            let mut table = self.listeners.lock();
            let listener_id = table.next_listener_id;
            table.next_listener_id = table.next_listener_id.wrapping_add(1).max(1);
            listener_id
        };
        let per_shard_backlog = packet_per_shard_listen_backlog(backlog, self.shard_count);
        let waiters = Arc::new(PacketListenerWaiters::new());
        let mut local_ids = Vec::with_capacity(self.shard_count);
        for shard_id in 0..self.shard_count {
            let result = {
                let shard = &self.shards[shard_id];
                shard.listen(port, per_shard_backlog, Arc::clone(&waiters))
            };
            match result {
                Ok(local_id) => local_ids.push((shard_id, local_id)),
                Err(err) => {
                    for (rollback_shard, rollback_id) in local_ids {
                        let _ = {
                            let shard = &self.shards[rollback_shard];
                            shard.close_listener(rollback_id)
                        };
                    }
                    return Err(err);
                }
            }
        }
        self.listeners.lock().listeners.insert(
            listener_id,
            PacketListenerGroup {
                port,
                local_ids,
                waiters,
                next_accept_shard: 0,
            },
        );
        publish_packet_timer_deadline_from_shards(self.shard_count);
        Ok(listener_id)
    }

    fn try_accept(&self, listener_id: u32) -> Result<Option<u32>, NetError> {
        let (local_ids, start) = {
            let table = self.listeners.lock();
            let group = table
                .listeners
                .get(&listener_id)
                .ok_or(NetError::BadConnId)?;
            (group.local_ids.clone(), group.next_accept_shard)
        };
        self.dispatch_rx();
        for offset in 0..local_ids.len() {
            let idx = (start + offset) % local_ids.len();
            let (shard_id, local_id) = local_ids[idx];
            let (accepted, key, signals) = {
                let shard = &self.shards[shard_id];
                let (accepted, signals) = shard.try_accept(local_id)?;
                let key = accepted.and_then(|local_stream_id| {
                    Self::stream_flow_key_from_shard(shard, local_stream_id)
                });
                (accepted, key, signals)
            };
            signals.fire();
            publish_packet_timer_deadline_from_shards(self.shard_count);
            if let Some(local_stream_id) = accepted {
                if let Some(key) = key {
                    self.flow_shards.lock().insert(key, shard_id);
                }
                if let Some(group) = self.listeners.lock().listeners.get_mut(&listener_id) {
                    group.next_accept_shard = (idx + 1) % local_ids.len();
                }
                return Ok(Some(self.encode_handle(shard_id, local_stream_id)));
            }
        }
        Ok(None)
    }

    fn stream_handle(&self, stream_id: u32) -> Result<PacketStreamHandle, NetError> {
        let (shard_id, local_id) = self.decode_handle(stream_id)?;
        let (waiters, conn) = self.shards[shard_id].stream_endpoint(local_id)?;
        Ok(PacketStreamHandle {
            stream_id,
            shard_id,
            local_id,
            waiters,
            conn,
        })
    }

    fn listener_waiters(&self, listener_id: u32) -> Result<Arc<PacketListenerWaiters>, NetError> {
        self.listeners
            .lock()
            .listeners
            .get(&listener_id)
            .map(|group| Arc::clone(&group.waiters))
            .ok_or(NetError::BadConnId)
    }

    fn stream_ready_state(&self, handle: &PacketStreamHandle) -> Result<StackReadyState, NetError> {
        let (ready, signals) = {
            let shard = &self.shards[handle.shard_id];
            let signals = shard.poll_report().signals;
            (shard.stream_ready_for_handle(&handle.conn)?, signals)
        };
        signals.fire();
        publish_packet_timer_deadline_from_shards(self.shard_count);
        Ok(ready)
    }

    /// Like `stream_ready_state`, but does not look for new packets first.
    fn stream_ready(&self, handle: &PacketStreamHandle) -> StackReadyState {
        self.shards[handle.shard_id]
            .stack
            .with_ready_state_for_handle(&handle.conn, |ready| ready)
    }

    fn stream_error(&self, handle: &PacketStreamHandle) -> Option<NetError> {
        self.shards[handle.shard_id]
            .stack
            .error_for_handle(&handle.conn)
    }

    fn prepare_stream_wait(
        &self,
        handle: &PacketStreamHandle,
        kind: PacketStreamWaitKind,
    ) -> Result<PacketPreparedWait, NetError> {
        let shard = self
            .shards
            .get(handle.shard_id)
            .ok_or(NetError::BadConnId)?;
        shard.prepare_stream_wait(handle.local_id, &handle.conn, &handle.waiters, kind)
    }

    fn try_send(
        &self,
        handle: &PacketStreamHandle,
        data: &[u8],
    ) -> Result<Option<usize>, NetError> {
        let (result, signals, schedule_worker) = {
            let shard = &self.shards[handle.shard_id];
            let mut signals = PacketDeferredSignals::default();
            let mut schedule_worker = false;
            let mut written = shard.try_send(handle, data, &mut signals);
            // In worker mode, miss-side polling belongs to the Packet softirq
            // worker. Let the application park so the worker can run at the
            // runqueue head instead of racing it on the same shard lock.
            if matches!(written, Ok(None)) {
                if packet_softirq_workers_enabled() {
                    schedule_worker = true;
                } else {
                    signals.extend(shard.poll_report().signals);
                    written = shard.try_send(handle, data, &mut signals);
                }
            }
            match written {
                Ok(Some(written)) => {
                    if written > 0 {
                        profile_inc!(try_send_bytes, written as u64);
                    }
                    // Transmit from the connection path and leave network/timer
                    // progress to softirqs. Avoid the full Packet poll here; it
                    // would run on every HTTP response.
                    shard.flush_tx_after_app_io(&mut signals);
                    (
                        Ok((written > 0).then_some(written)),
                        signals,
                        schedule_worker,
                    )
                }
                Ok(None) => {
                    profile_inc!(try_send_would_block);
                    (Ok(None), signals, schedule_worker)
                }
                // The poll above may have collected signals for other
                // connections, so they have to fire in this case too.
                Err(error) => (Err(error), signals, schedule_worker),
            }
        };
        signals.fire();
        if matches!(result, Ok(Some(_))) {
            handle
                .waiters
                .tx_ready
                .pass_on(|| self.stream_ready(handle).tx);
            packet_softirq_checkpoint_runtime_yield_after_app_progress(handle.shard_id);
        }
        if let Ok(sent) = result {
            let shard = &self.shards[handle.shard_id];
            handle.waiters.poll.after_send(sent.is_some(), || {
                self.stream_ready(handle).tx && !shard.waits_for_tx_lane(handle.local_id)
            });
        }
        if schedule_worker {
            packet_softirq_schedule_target_lane_after_app_miss(handle.shard_id);
        }
        publish_packet_timer_deadline_from_shards(self.shard_count);
        result
    }

    fn try_recv(
        &self,
        handle: &PacketStreamHandle,
        buf: &mut [u8],
        mode: PacketRecvMode,
    ) -> Result<Option<usize>, NetError> {
        let (result, signals, schedule_worker) = {
            let shard = &self.shards[handle.shard_id];
            let recv = |buf: &mut [u8]| match mode {
                PacketRecvMode::Take => {
                    shard
                        .stack
                        .try_recv_handle(&handle.conn, buf, packet_now_us())
                }
                PacketRecvMode::Peek => shard.stack.try_peek_handle(&handle.conn, buf),
            };
            let mut signals = PacketDeferredSignals::default();
            let mut schedule_worker = false;
            let mut recv_result = recv(buf);
            // In worker mode, miss-side polling belongs to the Packet softirq
            // worker. Let the application park so the worker can run at the
            // runqueue head instead of racing it on the same shard lock.
            if matches!(recv_result, Ok(None)) {
                if packet_softirq_workers_enabled() {
                    schedule_worker = true;
                } else {
                    signals.extend(shard.poll_report().signals);
                    recv_result = recv(buf);
                }
            }
            match recv_result {
                Ok(Some(read)) => {
                    if read > 0 {
                        profile_inc!(try_recv_bytes, read as u64);
                    }
                    if read > 0 && mode == PacketRecvMode::Take {
                        // Reads can enqueue a window-update ACK, but they should
                        // not run full shard progress. The connection path owns
                        // ACK/window updates; softirqs own broader RX, timer, and
                        // readiness progress.
                        shard.flush_tx_after_app_io(&mut signals);
                    }
                }
                Ok(None) => profile_inc!(try_recv_would_block),
                // As in `try_send`, signals of other connections have to fire.
                Err(_) => {}
            }
            (recv_result, signals, schedule_worker)
        };
        signals.fire();
        if matches!(result, Ok(Some(_))) {
            handle
                .waiters
                .rx_ready
                .pass_on(|| self.stream_ready(handle).rx);
            packet_softirq_checkpoint_runtime_yield_after_app_progress(handle.shard_id);
        }
        if schedule_worker {
            packet_softirq_schedule_target_lane_after_app_miss(handle.shard_id);
        }
        publish_packet_timer_deadline_from_shards(self.shard_count);
        result
    }

    fn shutdown_send(&self, handle: &PacketStreamHandle) {
        let shard = &self.shards[handle.shard_id];
        let mut signals = PacketDeferredSignals::default();
        shard.stack.close_sending(&handle.conn, packet_now_us());
        shard.flush_tx_after_app_io(&mut signals);
        // Its senders fail now and need no room in the lane.
        shard.stop_waiting_for_tx_lane(handle, &mut signals);
        signals.fire();
        handle.waiters.tx_ready.signal_all();
        handle.waiters.poll.notify(POLL_WRITABLE);
        publish_packet_timer_deadline_from_shards(self.shard_count);
    }

    fn shutdown_recv(&self, handle: &PacketStreamHandle) {
        let shard = &self.shards[handle.shard_id];
        shard.stack.close_receiving(&handle.conn);
        handle.waiters.rx_ready.signal_all();
        handle.waiters.poll.notify(POLL_READABLE);
    }

    fn flow_key(&self, handle: &PacketStreamHandle) -> PacketFlowKey {
        self.shards[handle.shard_id]
            .stack
            .flow_key_for_handle(&handle.conn)
    }

    /// Whether there is a connection to accept.
    fn listener_has_accepted(&self, listener_id: u32) -> bool {
        let table = self.listeners.lock();
        table.listeners.get(&listener_id).is_some_and(|group| {
            group
                .local_ids
                .iter()
                .any(|&(shard_id, id)| self.shards[shard_id].stack.listener_has_accepted(id))
        })
    }

    fn listener_port(&self, listener_id: u32) -> Result<u16, NetError> {
        self.listeners
            .lock()
            .listeners
            .get(&listener_id)
            .map(|group| group.port)
            .ok_or(NetError::BadConnId)
    }

    fn close_stream(&self, stream_id: u32) {
        if let Ok((shard_id, local_id)) = self.decode_handle(stream_id) {
            let shard = &self.shards[shard_id];
            let stream = shard.close_stream(local_id);
            let signals = shard.poll_report().signals;
            if let Some(stream) = stream {
                // From the handle, because the stack may have removed the connection.
                let key = shard.stack.flow_key_for_handle(&stream.handle);
                self.flow_shards.lock().remove(&key);
                stream.waiters.poll.close();
                stream.waiters.signal_all();
            }
            signals.fire();
            publish_packet_timer_deadline_from_shards(self.shard_count);
        }
    }

    fn close_listener(&self, listener_id: u32) {
        let group = self.listeners.lock().listeners.remove(&listener_id);
        if let Some(group) = group {
            for (shard_id, local_id) in group.local_ids {
                let _ = {
                    let shard = &self.shards[shard_id];
                    shard.close_listener(local_id)
                };
            }
            group.waiters.poll.close();
            group.waiters.signal_all();
            publish_packet_timer_deadline_from_shards(self.shard_count);
        }
    }
}

fn packet_service_tcp_hash(src_ip: u32, dst_ip: u32, src_port: u16, dst_port: u16) -> u64 {
    let mut hash = 0xcbf2_9ce4_8422_2325u64;
    for byte in src_ip
        .to_be_bytes()
        .into_iter()
        .chain(dst_ip.to_be_bytes())
        .chain(src_port.to_be_bytes())
        .chain(dst_port.to_be_bytes())
        .chain([6])
    {
        hash ^= byte as u64;
        hash = hash.wrapping_mul(0x0000_0100_0000_01b3);
    }
    hash
}

fn tcp_reply_lane_for_packet_service_hash(
    local_ip: u32,
    local_port: u16,
    remote_ip: u32,
    remote_port: u16,
    shard_count: usize,
) -> usize {
    let shard_count = shard_count.max(1);
    (packet_service_tcp_hash(remote_ip, local_ip, remote_port, local_port) as usize) % shard_count
}

fn packet_shard_timer_due(shard_id: usize) -> bool {
    if packet_shard_tx_full(shard_id) {
        return false;
    }
    let Some(lane) = PACKET_LANES.get(shard_id) else {
        return false;
    };
    let deadline = lane.timer_deadline.load(Ordering::Acquire);
    deadline != 0 && deadline <= crate::metrics::read_tsc_serialized()
}

fn packet_shard_tx_full(shard_id: usize) -> bool {
    PACKET_LANES
        .get(shard_id)
        .is_some_and(|lane| lane.tx_full.load(Ordering::Acquire) != 0)
}

fn packet_lane_tx_refused(lane_id: usize) -> bool {
    PACKET_LANES
        .get(lane_id)
        .is_some_and(|lane| lane.tx_refused.load(Ordering::Acquire) != 0)
}

fn packet_lane_wants_tx_space(lane_id: usize) -> bool {
    packet_shard_tx_full(lane_id) || packet_lane_tx_refused(lane_id)
}

fn packet_lane_has_retained_slots(lane_id: usize) -> bool {
    packet_lane_meta(lane_id).is_some_and(|meta| meta.tx_packet_slots > meta.ring_len)
}

fn packet_lane_tx_ring_has_room(lane_id: usize) -> bool {
    let Some(meta) = packet_lane_meta(lane_id) else {
        return false;
    };
    let ring = packet_lane_tx_ring_header(meta);
    let head = unsafe { ptr::read_volatile(&(*ring).head) };
    let tail = unsafe { ptr::read_volatile(&(*ring).tail) };
    (head.wrapping_add(1) & (meta.ring_len - 1)) != tail
}

fn packet_lane_tx_ring_is_empty(lane_id: usize) -> bool {
    packet_lane_meta(lane_id).is_none_or(|meta| {
        let ring = packet_lane_tx_ring_header(meta);
        let head = unsafe { ptr::read_volatile(&(*ring).head) };
        let tail = unsafe { ptr::read_volatile(&(*ring).tail) };
        head == tail
    })
}

/// Whether the ring and the slots of the lane have room for a data frame.
fn packet_lane_accepts_data(lane_id: usize) -> bool {
    let (Some(meta), Some(lane)) = (packet_lane_meta(lane_id), PACKET_LANES.get(lane_id)) else {
        return false;
    };
    let has_free_slot = || {
        (meta.ring_len..meta.tx_packet_slots).any(|slot| {
            packet_tx_retained_word_and_mask(slot).is_some_and(|(word, mask)| {
                lane.tx_retained[word].load(Ordering::Acquire) & mask == 0
            })
        })
    };
    packet_lane_tx_ring_has_room(lane_id)
        && (meta.tx_packet_slots <= meta.ring_len || has_free_slot() || {
            drain_packet_tx_retained_releases_for_lane(lane_id, meta);
            has_free_slot()
        })
}

fn publish_packet_timer_deadline_from_shards(shard_count: usize) {
    let mut min_deadline = u64::MAX;
    for (shard_id, lane) in PACKET_LANES
        .iter()
        .enumerate()
        .take(shard_count.min(PACKET_MAX_SHARDS))
    {
        if packet_shard_tx_full(shard_id) {
            continue;
        }
        let deadline = lane.timer_deadline.load(Ordering::Acquire);
        if deadline != 0 {
            min_deadline = min_deadline.min(deadline);
        }
    }

    if min_deadline == u64::MAX {
        crate::packet_timer_deadline::clear();
        profile_inc!(timer_deadline_clears);
        return;
    }

    crate::packet_timer_deadline::publish(min_deadline);
    if min_deadline <= crate::metrics::read_tsc_serialized() {
        profile_inc!(timer_immediate_deadlines);
    } else {
        profile_inc!(timer_future_deadlines);
    }
}

#[inline]
fn net_base() -> u64 {
    NET_BASE.load(Ordering::Acquire)
}

#[inline]
fn active_net_mode() -> NetMode {
    NetMode::from(NET_MODE.load(Ordering::Acquire))
}

#[inline]
fn packet_mode_active() -> bool {
    active_net_mode() == NetMode::Packet
}

#[inline]
fn region_header() -> *mut NetRegionHeader {
    (net_base() + NET_REGION_HEADER_OFFSET) as *mut NetRegionHeader
}

#[inline]
fn device_config_ptr() -> *mut NetDeviceConfig {
    (net_base() + NET_DEVICE_CONFIG_OFFSET) as *mut NetDeviceConfig
}

#[inline]
fn device_status_ptr() -> *mut NetDeviceStatus {
    (net_base() + NET_DEVICE_STATUS_OFFSET) as *mut NetDeviceStatus
}

#[inline]
fn device_profile_ptr() -> *mut NetDeviceProfile {
    (net_base() + NET_DEVICE_PROFILE_OFFSET) as *mut NetDeviceProfile
}

fn increment_device_status(update: impl FnOnce(&mut NetDeviceStatus)) {
    unsafe {
        let mut status = ptr::read_volatile(device_status_ptr());
        update(&mut status);
        ptr::write_volatile(device_status_ptr(), status);
    }
}

#[inline]
fn packet_profile_enabled() -> bool {
    PACKET_PROFILE_ENABLED.load(Ordering::Relaxed) != 0
}

#[inline]
fn packet_softirq_workers_enabled() -> bool {
    PACKET_SOFTIRQ_WORKERS_ENABLED.load(Ordering::Relaxed) != 0
}

#[inline]
fn packet_app_miss_kicks_enabled() -> bool {
    PACKET_APP_MISS_KICKS_ENABLED.load(Ordering::Relaxed) != 0
}

pub(crate) fn packet_softirq_workers_active() -> bool {
    packet_softirq_workers_enabled()
}

#[inline]
fn wake_interest_ptr() -> *mut NetWakeInterest {
    (net_base() + NET_WAKE_INTEREST_OFFSET) as *mut NetWakeInterest
}

fn tx_activity_ptr() -> *mut NetPacketTxActivity {
    (net_base() + NET_TX_ACTIVITY_OFFSET) as *mut NetPacketTxActivity
}

fn mark_packet_tx_lane_active(queue_id: u16) {
    let lane = queue_id as usize;
    if lane >= 64 {
        return;
    }
    profile_inc!(tx_active_mark_calls);
    let mut already_set = false;
    let mut newly_set = false;
    unsafe {
        let activity = tx_activity_ptr();
        if ptr::read_volatile(&(*activity).abi_version) != NET_ABI_VERSION {
            return;
        }
        let bit = 1u64 << lane;
        let mask_ptr = core::ptr::addr_of!((*activity).lane_mask) as *const AtomicU64;
        // The host clear path re-checks the TX ring after clearing, so a set
        // bit observed after publishing is enough to avoid a locked RMW here.
        if (*mask_ptr).load(Ordering::Acquire) & bit != 0 {
            already_set = true;
        } else if (*mask_ptr).fetch_or(bit, Ordering::Release) & bit == 0 {
            let set_count_ptr = core::ptr::addr_of!((*activity).set_count) as *const AtomicU64;
            (*set_count_ptr).fetch_add(1, Ordering::Relaxed);
            newly_set = true;
        } else {
            already_set = true;
        }
    }
    if already_set {
        profile_inc!(tx_active_mark_already_set);
    }
    if newly_set {
        profile_inc!(tx_active_mark_sets);
    }
}

fn update_packet_wake_interest(bits: u32, arm: bool) {
    change_packet_wake_interest(|interest| count_packet_waiter(interest, bits, arm));
}

/// Tells the host what a lane needs, which was `before` and is `now`.
fn publish_tx_space_interest(lane_id: usize, before: TxSpaceInterest, now: TxSpaceInterest) {
    let lane = if lane_id < 64 { 1u64 << lane_id } else { 0 };
    let mark = |lanes: &mut u64, on: bool| *lanes = if on { *lanes | lane } else { *lanes & !lane };
    change_packet_wake_interest(|interest| {
        mark(&mut interest.tx_full_lanes, now.full);
        mark(&mut interest.tx_refused_lanes, now.refused);
        if before.any() != now.any() {
            count_packet_waiter(interest, NET_WAKE_INTEREST_TX, now.any());
        }
    });
}

fn count_packet_waiter(interest: &mut NetWakeInterest, bits: u32, arm: bool) {
    let count = |waiters: &mut u32| {
        *waiters = if arm {
            waiters.saturating_add(1)
        } else {
            waiters.saturating_sub(1)
        };
    };
    if bits & NET_WAKE_INTEREST_RX != 0 {
        count(&mut interest.rx_waiters);
    }
    if bits & NET_WAKE_INTEREST_TX != 0 {
        count(&mut interest.tx_waiters);
    }
    if arm {
        interest.arm_count = interest.arm_count.saturating_add(1);
    } else {
        interest.clear_count = interest.clear_count.saturating_add(1);
    }
}

fn change_packet_wake_interest(change: impl FnOnce(&mut NetWakeInterest)) {
    if !packet_mode_active() {
        return;
    }

    let _guard = PACKET_WAKE_INTEREST_LOCK.lock();
    unsafe {
        let mut interest = ptr::read_volatile(wake_interest_ptr());
        if interest.abi_version != NET_ABI_VERSION {
            interest = NetWakeInterest::new();
        }
        change(&mut interest);
        interest.generation = interest.generation.wrapping_add(1);
        atomic::fence(Ordering::Release);
        ptr::write_volatile(wake_interest_ptr(), interest);
    }
}

struct PacketWakeInterestGuard {
    bits: u32,
}

impl PacketWakeInterestGuard {
    fn arm(bits: u32) -> Self {
        update_packet_wake_interest(bits, true);
        Self { bits }
    }
}

impl Drop for PacketWakeInterestGuard {
    fn drop(&mut self) {
        update_packet_wake_interest(self.bits, false);
    }
}

#[inline]
fn packet_buf_ptr(buf_idx: u32) -> *mut u8 {
    let header = unsafe { ptr::read_volatile(region_header()) };
    let base = net_base() + header.packet_arena_offset as u64;
    (base + (buf_idx as u64) * header.packet_buf_size as u64) as *mut u8
}

#[inline]
fn packet_buf_size_from_header() -> usize {
    unsafe { ptr::read_volatile(&(*region_header()).packet_buf_size) as usize }
}

#[inline]
fn packet_lane_count_from_header() -> usize {
    let header = unsafe { ptr::read_volatile(region_header()) };
    let count = header.packet_lane_count as usize;
    count.clamp(1, NET_PACKET_MAX_LANES as usize)
}

#[inline]
fn packet_lane_ptr(lane: usize) -> *mut NetPacketLane {
    let header = unsafe { ptr::read_volatile(region_header()) };
    let base = net_base() + header.packet_lane_table_offset as u64;
    (base + (lane as u64) * header.packet_lane_entry_size as u64) as *mut NetPacketLane
}

fn packet_lane_meta(lane: usize) -> Option<NetPacketLane> {
    if lane >= packet_lane_count_from_header() {
        return None;
    }
    let meta = unsafe { ptr::read_volatile(packet_lane_ptr(lane)) };
    let header = unsafe { ptr::read_volatile(region_header()) };
    let tx_end = meta.tx_packet_base_idx.saturating_add(meta.tx_packet_slots);
    let rx_end = meta.rx_packet_base_idx.saturating_add(meta.rx_packet_slots);
    let expected_tx_release_ring_len = if meta.tx_packet_slots > meta.ring_len {
        meta.tx_packet_slots
    } else {
        0
    };
    if meta.abi_version != NET_ABI_VERSION
        || meta.lane_id as usize != lane
        || meta.ring_len == 0
        || meta.ring_len > hyperflux_common::NET_PACKET_LANE_DESC_RING_LEN
        || !meta.ring_len.is_power_of_two()
        || meta.tx_packet_slots < meta.ring_len
        || meta.rx_packet_slots != meta.ring_len
        || meta.rx_release_ring_len
            != if NET_PACKET_RX_DECOUPLED_BUFFER_RELEASE {
                meta.ring_len
            } else {
                0
            }
        || meta.tx_release_ring_len != expected_tx_release_ring_len
        || (meta.tx_release_ring_len == 0 && meta.tx_release_bitmap_offset != 0)
        || (meta.tx_release_ring_len != 0 && meta.tx_release_bitmap_offset == 0)
        || tx_end > header.tx_packet_slots
        || meta.rx_packet_base_idx < header.tx_packet_slots
        || rx_end > header.packet_slot_count
    {
        return None;
    }
    Some(meta)
}

#[inline]
fn packet_lane_tx_ring_header(meta: NetPacketLane) -> *mut NetQueueHeader {
    (net_base() + meta.tx_queue_offset as u64) as *mut NetQueueHeader
}

#[inline]
fn packet_lane_rx_ring_header(meta: NetPacketLane) -> *mut NetQueueHeader {
    (net_base() + meta.rx_queue_offset as u64) as *mut NetQueueHeader
}

#[inline]
fn packet_lane_rx_release_bitmap(meta: NetPacketLane) -> *mut NetPacketRxReleaseBitmap {
    (net_base() + meta.rx_release_queue_offset as u64) as *mut NetPacketRxReleaseBitmap
}

#[inline]
fn packet_lane_tx_release_bitmap(meta: NetPacketLane) -> *mut NetPacketTxReleaseBitmap {
    (net_base() + meta.tx_release_bitmap_offset as u64) as *mut NetPacketTxReleaseBitmap
}

#[inline]
fn packet_lane_tx_packet_desc_slot(meta: NetPacketLane, index: u32) -> *mut NetPacketDesc {
    (net_base()
        + meta.tx_desc_offset as u64
        + (index as u64) * core::mem::size_of::<NetPacketDesc>() as u64) as *mut NetPacketDesc
}

#[inline]
fn packet_lane_rx_packet_desc_slot(meta: NetPacketLane, index: u32) -> *mut NetPacketDesc {
    (net_base()
        + meta.rx_desc_offset as u64
        + (index as u64) * core::mem::size_of::<NetPacketDesc>() as u64) as *mut NetPacketDesc
}

#[inline]
fn packet_lane_buf_idx_valid(meta: NetPacketLane, buf_idx: u32, tx: bool) -> bool {
    let (base, slots) = if tx {
        (meta.tx_packet_base_idx, meta.tx_packet_slots)
    } else {
        (meta.rx_packet_base_idx, meta.rx_packet_slots)
    };
    buf_idx >= base && buf_idx < base.saturating_add(slots)
}

fn release_packet_rx_buffer(meta: NetPacketLane, buf_idx: u32) -> bool {
    if !NET_PACKET_RX_DECOUPLED_BUFFER_RELEASE {
        return true;
    }
    if !packet_lane_buf_idx_valid(meta, buf_idx, false) {
        return false;
    }
    let slot_offset = buf_idx.saturating_sub(meta.rx_packet_base_idx) as usize;
    if slot_offset >= meta.rx_release_ring_len as usize {
        return false;
    }
    let word = slot_offset / 64;
    if word >= hyperflux_common::NET_PACKET_RX_RELEASE_BITMAP_WORDS {
        return false;
    }
    let mask = 1u64 << (slot_offset % 64);

    unsafe {
        let bitmap = packet_lane_rx_release_bitmap(meta);
        let word_ptr = core::ptr::addr_of!((*bitmap).words[word]) as *const AtomicU64;
        let previous = (*word_ptr).fetch_or(mask, Ordering::Release);
        previous & mask == 0
    }
}

pub(crate) fn release_packet_rx_buffer_for_lane(lane_id: usize, buf_idx: u32) -> bool {
    let Some(meta) = packet_lane_meta(lane_id) else {
        return false;
    };
    if NET_PACKET_RX_DECOUPLED_BUFFER_RELEASE {
        release_packet_rx_buffer(meta, buf_idx)
    } else {
        true
    }
}

fn packet_now_us() -> u64 {
    let khz = crate::sched::current_tsc_khz().max(1);
    crate::metrics::read_tsc_serialized()
        .saturating_mul(1_000)
        .saturating_div(khz)
}

fn packet_tx_retained_word_and_mask(slot: u32) -> Option<(usize, u64)> {
    let slot = slot as usize;
    let word = slot / 64;
    if word >= hyperflux_common::NET_PACKET_LANE_TX_SLOT_BITMAP_WORDS {
        return None;
    }
    Some((word, 1u64 << (slot % 64)))
}

#[cfg(test)]
fn packet_tx_slot_retained(lane_id: usize, slot: u32) -> bool {
    let Some(words) = PACKET_LANES.get(lane_id).map(|lane| &lane.tx_retained) else {
        return true;
    };
    let Some((word, mask)) = packet_tx_retained_word_and_mask(slot) else {
        return true;
    };
    words[word].load(Ordering::Acquire) & mask != 0
}

fn retain_packet_tx_slot(lane_id: usize, slot: u32) -> bool {
    let Some(words) = PACKET_LANES.get(lane_id).map(|lane| &lane.tx_retained) else {
        return false;
    };
    let Some((word, mask)) = packet_tx_retained_word_and_mask(slot) else {
        return false;
    };
    words[word].fetch_or(mask, Ordering::AcqRel) & mask == 0
}

fn drain_packet_tx_retained_releases_for_lane(lane_id: usize, meta: NetPacketLane) {
    if meta.tx_release_ring_len == 0 {
        return;
    }
    let Some(words) = PACKET_LANES.get(lane_id).map(|lane| &lane.tx_retained) else {
        return;
    };
    let bitmap = packet_lane_tx_release_bitmap(meta);
    let start = meta.ring_len as usize;
    let end = meta.tx_release_ring_len as usize;
    for word_idx in 0..hyperflux_common::NET_PACKET_TX_RELEASE_BITMAP_WORDS {
        let word = unsafe {
            let word_ptr = core::ptr::addr_of!((*bitmap).words[word_idx]) as *const AtomicU64;
            (*word_ptr).swap(0, Ordering::Acquire)
        };
        let mut bits = word;
        while bits != 0 {
            let bit = bits.trailing_zeros() as usize;
            bits &= bits - 1;
            let slot = word_idx * 64 + bit;
            if slot < start || slot >= end {
                continue;
            }
            let Some((retained_word, mask)) = packet_tx_retained_word_and_mask(slot as u32) else {
                continue;
            };
            words[retained_word].fetch_and(!mask, Ordering::AcqRel);
        }
    }
}

fn alloc_packet_tx_retained_slot(lane_id: usize, meta: NetPacketLane) -> Option<u32> {
    let start = meta.ring_len as usize;
    let end = meta.tx_packet_slots as usize;
    if start >= end {
        return None;
    }
    profile_packet_tx_retained_alloc_attempt();
    let count = end - start;
    let cursor = PACKET_LANES
        .get(lane_id)
        .map(|lane| lane.tx_retained_cursor.fetch_add(1, Ordering::Relaxed) as usize)
        .unwrap_or(0);
    if cursor.is_multiple_of(count) {
        profile_packet_tx_retained_release_scan();
        drain_packet_tx_retained_releases_for_lane(lane_id, meta);
    }
    for offset in 0..count {
        let slot = start + ((cursor + offset) % count);
        if retain_packet_tx_slot(lane_id, slot as u32) {
            profile_packet_tx_retained_alloc_success();
            return Some(slot as u32);
        }
    }
    profile_packet_tx_retained_release_scan();
    drain_packet_tx_retained_releases_for_lane(lane_id, meta);
    for offset in 0..count {
        let slot = start + ((cursor + offset) % count);
        if retain_packet_tx_slot(lane_id, slot as u32) {
            profile_packet_tx_retained_alloc_success();
            return Some(slot as u32);
        }
    }
    profile_packet_tx_retained_alloc_miss();
    None
}

pub(crate) fn release_packet_tx_retained_slot(lane_id: usize, slot: u32) -> bool {
    let Some(words) = PACKET_LANES.get(lane_id).map(|lane| &lane.tx_retained) else {
        return false;
    };
    let Some((word, mask)) = packet_tx_retained_word_and_mask(slot) else {
        return false;
    };
    words[word].fetch_and(!mask, Ordering::AcqRel) & mask != 0
}

/// Consume one shared-memory RX descriptor for a Packet lane.
///
/// Callers must hold that lane's `PacketRxLaneOwner`; this function copies the
/// frame into guest-owned memory before advancing the shared RX tail.
fn pop_packet_rx_frame(lane_id: usize) -> PacketRxPoll {
    let Some(meta) = packet_lane_meta(lane_id) else {
        return PacketRxPoll::Empty;
    };
    let ring = packet_lane_rx_ring_header(meta);
    let head = unsafe { ptr::read_volatile(&(*ring).head) };
    let tail = unsafe { ptr::read_volatile(&(*ring).tail) };
    let size = unsafe { ptr::read_volatile(&(*ring).size) };
    if size == 0 || !size.is_power_of_two() || head >= size || tail >= size {
        return PacketRxPoll::Empty;
    }
    if head == tail {
        profile_inc!(rx_token_empty);
        return PacketRxPoll::Empty;
    }
    let occupancy = head.wrapping_sub(tail) & (size - 1);
    profile_max!(rx_ring_high_water_guest, occupancy as u64);

    atomic::fence(Ordering::Acquire);
    let desc = unsafe { ptr::read_volatile(packet_lane_rx_packet_desc_slot(meta, tail)) };
    let packet_buf_size = packet_buf_size_from_header();
    let len = (desc.len as usize).min(packet_buf_size);
    if !packet_lane_buf_idx_valid(meta, desc.buf_idx, false) || desc.len as usize > packet_buf_size
    {
        let next_tail = (tail + 1) & (size - 1);
        unsafe {
            ptr::write_volatile(&mut (*ring).tail, next_tail);
        }
        if packet_lane_buf_idx_valid(meta, desc.buf_idx, false) {
            let _ = release_packet_rx_buffer(meta, desc.buf_idx);
        }
        increment_device_status(|status| {
            status.rx_drops = status.rx_drops.saturating_add(1);
            status.last_error = NetError::InvalidArg as u32;
        });
        profile_inc!(rx_token_invalid_desc);
        return PacketRxPoll::ConsumedInvalid;
    }

    let mut data = Vec::with_capacity(len);
    unsafe {
        if len != 0 {
            ptr::copy_nonoverlapping(packet_buf_ptr(desc.buf_idx), data.as_mut_ptr(), len);
        }
        data.set_len(len);
    }
    profile_packet_rx_slot_copy(len);
    let next_tail = (tail + 1) & (size - 1);
    atomic::fence(Ordering::Release);
    unsafe {
        ptr::write_volatile(&mut (*ring).tail, next_tail);
    }
    let _ = release_packet_rx_buffer(meta, desc.buf_idx);
    profile_inc!(rx_frames_consumed);
    PacketRxPoll::Frame(PacketRxFrame {
        data,
        flags: desc.flags,
    })
}

/// Consume one shared-memory RX descriptor without materializing an owned frame.
///
/// Callers must hold that lane's `PacketRxLaneOwner`; the callback receives a
/// slice backed by the receiving VM's RX Packet slot. The slice must not escape
/// the callback. The shared RX tail advances only after the callback returns.
fn consume_packet_rx_frame<R>(
    lane_id: usize,
    f: impl FnOnce(PacketRxFrameView<'_>) -> (R, bool),
) -> PacketRxConsumeResult<R> {
    let Some(meta) = packet_lane_meta(lane_id) else {
        return PacketRxConsumeResult::Empty;
    };
    let ring = packet_lane_rx_ring_header(meta);
    let head = unsafe { ptr::read_volatile(&(*ring).head) };
    let tail = unsafe { ptr::read_volatile(&(*ring).tail) };
    let size = unsafe { ptr::read_volatile(&(*ring).size) };
    if size == 0 || !size.is_power_of_two() || head >= size || tail >= size {
        return PacketRxConsumeResult::Empty;
    }
    if head == tail {
        profile_inc!(rx_token_empty);
        return PacketRxConsumeResult::Empty;
    }
    let occupancy = head.wrapping_sub(tail) & (size - 1);
    profile_max!(rx_ring_high_water_guest, occupancy as u64);

    atomic::fence(Ordering::Acquire);
    let desc = unsafe { ptr::read_volatile(packet_lane_rx_packet_desc_slot(meta, tail)) };
    let packet_buf_size = packet_buf_size_from_header();
    let len = (desc.len as usize).min(packet_buf_size);
    if !packet_lane_buf_idx_valid(meta, desc.buf_idx, false) || desc.len as usize > packet_buf_size
    {
        let next_tail = (tail + 1) & (size - 1);
        unsafe {
            ptr::write_volatile(&mut (*ring).tail, next_tail);
        }
        if packet_lane_buf_idx_valid(meta, desc.buf_idx, false) {
            let _ = release_packet_rx_buffer(meta, desc.buf_idx);
        }
        increment_device_status(|status| {
            status.rx_drops = status.rx_drops.saturating_add(1);
            status.last_error = NetError::InvalidArg as u32;
        });
        profile_inc!(rx_token_invalid_desc);
        return PacketRxConsumeResult::ConsumedInvalid;
    }

    let data = unsafe { core::slice::from_raw_parts(packet_buf_ptr(desc.buf_idx), len) };
    let (result, retain_buffer) = f(PacketRxFrameView {
        data,
        flags: desc.flags,
        packet_buf: NET_PACKET_RX_DECOUPLED_BUFFER_RELEASE.then_some(PacketRxBuffer {
            lane_id,
            buf_idx: desc.buf_idx,
        }),
    });
    let next_tail = (tail + 1) & (size - 1);
    atomic::fence(Ordering::Release);
    unsafe {
        ptr::write_volatile(&mut (*ring).tail, next_tail);
    }
    if NET_PACKET_RX_DECOUPLED_BUFFER_RELEASE && !retain_buffer {
        let _ = release_packet_rx_buffer(meta, desc.buf_idx);
    }
    profile_inc!(rx_frames_consumed);
    PacketRxConsumeResult::Frame(result)
}

fn reserve_packet_tx_token(queue_id: usize) -> Option<SharedMemTxToken> {
    let lane_id = queue_id.min(packet_lane_count_from_header().saturating_sub(1));
    let Some(meta) = packet_lane_meta(lane_id) else {
        profile_inc!(tx_token_invalid_ring);
        return None;
    };
    let ring = packet_lane_tx_ring_header(meta);
    let head = unsafe { ptr::read_volatile(&(*ring).head) };
    let tail = unsafe { ptr::read_volatile(&(*ring).tail) };
    let size = unsafe { ptr::read_volatile(&(*ring).size) };
    if size == 0 || !size.is_power_of_two() || head >= size || tail >= size {
        profile_inc!(tx_token_invalid_ring);
        return None;
    }
    let next_head = (head + 1) & (size - 1);
    if next_head == tail {
        if lane_id < PACKET_MAX_SHARDS {
            PACKET_LANES[lane_id].tx_full.store(1, Ordering::Release);
            PACKET_LANES[lane_id]
                .timer_deadline
                .store(0, Ordering::Release);
        }
        profile_inc!(tx_token_ring_full);
        profile_max!(tx_ring_high_water_guest, size as u64 - 1);
        return None;
    }
    let occupancy = head.wrapping_sub(tail) & (size - 1);
    profile_max!(tx_ring_high_water_guest, occupancy as u64);
    let buf_idx = meta.tx_packet_base_idx + head;
    let buf_size = packet_buf_size_from_header();
    Some(SharedMemTxToken {
        ring,
        desc_slot: packet_lane_tx_packet_desc_slot(meta, head),
        slot: head,
        size,
        queue_id: lane_id.min(u16::MAX as usize) as u16,
        buf_idx,
        data: packet_buf_ptr(buf_idx),
        buf_size,
    })
}

fn begin_packet_tx_commit_batch(queue_id: usize) -> Option<PacketTxCommitBatchState> {
    let lane_id = queue_id.min(packet_lane_count_from_header().saturating_sub(1));
    let Some(meta) = packet_lane_meta(lane_id) else {
        profile_inc!(tx_token_invalid_ring);
        return None;
    };
    let ring = packet_lane_tx_ring_header(meta);
    let head = unsafe { ptr::read_volatile(&(*ring).head) };
    let tail = unsafe { ptr::read_volatile(&(*ring).tail) };
    let size = unsafe { ptr::read_volatile(&(*ring).size) };
    if size == 0 || !size.is_power_of_two() || head >= size || tail >= size {
        profile_inc!(tx_token_invalid_ring);
        return None;
    }
    let next_head = (head + 1) & (size - 1);
    if next_head == tail {
        if lane_id < PACKET_MAX_SHARDS {
            PACKET_LANES[lane_id].tx_full.store(1, Ordering::Release);
            PACKET_LANES[lane_id]
                .timer_deadline
                .store(0, Ordering::Release);
        }
        profile_inc!(tx_token_ring_full);
        profile_max!(tx_ring_high_water_guest, size as u64 - 1);
        return None;
    }
    let occupancy = head.wrapping_sub(tail) & (size - 1);
    profile_max!(tx_ring_high_water_guest, occupancy as u64);
    Some(PacketTxCommitBatchState {
        meta,
        ring,
        next_slot: head,
        tail,
        size,
        queue_id: lane_id.min(u16::MAX as usize) as u16,
        final_head: head,
        published_frames: 0,
    })
}

fn publish_packet_frame_fill(
    queue_id: usize,
    fill: &mut dyn FnMut(&mut [u8]) -> Option<usize>,
) -> TxFrameEmit {
    debug_assert!(crate::percpu::preempt_is_disabled());
    let Some(token) = reserve_packet_tx_token(queue_id) else {
        return TxFrameEmit::Full;
    };
    let result = token.publish_fill(fill);
    if result == TxFrameEmit::Invalid {
        increment_device_status(|status| {
            status.tx_drops = status.tx_drops.saturating_add(1);
            status.last_error = NetError::InvalidArg as u32;
        });
    }
    result
}

fn publish_packet_frame_fill_host_released(
    queue_id: usize,
    fill: &mut dyn FnMut(&mut [u8]) -> Option<usize>,
) -> TxFrameEmit {
    debug_assert!(crate::percpu::preempt_is_disabled());
    let Some(token) = reserve_packet_tx_token(queue_id) else {
        return TxFrameEmit::Full;
    };
    let result = token.publish_host_released_retained_or_ring_fill(fill);
    if result == TxFrameEmit::Invalid {
        increment_device_status(|status| {
            status.tx_drops = status.tx_drops.saturating_add(1);
            status.last_error = NetError::InvalidArg as u32;
        });
    }
    result
}

fn publish_packet_frame_fill_retained(
    queue_id: usize,
    fill: &mut dyn FnMut(&mut [u8]) -> Option<(usize, usize, usize)>,
) -> Result<PacketTxPayloadSlot, TxFrameEmit> {
    debug_assert!(crate::percpu::preempt_is_disabled());
    let Some(token) = reserve_packet_tx_token(queue_id) else {
        return Err(TxFrameEmit::Full);
    };
    let result = token.publish_retained_fill(fill);
    if matches!(result, Err(TxFrameEmit::Invalid)) {
        increment_device_status(|status| {
            status.tx_drops = status.tx_drops.saturating_add(1);
            status.last_error = NetError::InvalidArg as u32;
        });
    }
    result
}

fn prepare_packet_frame_fill_retained(
    queue_id: usize,
    fill: &mut dyn FnMut(&mut [u8]) -> Option<(usize, usize, usize)>,
) -> Result<PacketTxPreparedRetainedFrame, TxFrameEmit> {
    let Some(meta) = packet_lane_meta(queue_id) else {
        return Err(TxFrameEmit::Invalid);
    };
    let Some(retained_slot) = alloc_packet_tx_retained_slot(queue_id, meta) else {
        return Err(TxFrameEmit::Full);
    };
    let retained_buf_idx = meta.tx_packet_base_idx + retained_slot;
    let buf_size = packet_buf_size_from_header();
    let buf =
        unsafe { core::slice::from_raw_parts_mut(packet_buf_ptr(retained_buf_idx), buf_size) };
    let Some((tx_len, payload_offset, payload_len)) = fill(buf) else {
        let _ = release_packet_tx_retained_slot(queue_id, retained_slot);
        return Err(TxFrameEmit::Invalid);
    };
    if tx_len == 0
        || tx_len > buf_size
        || payload_offset > tx_len
        || payload_len > tx_len.saturating_sub(payload_offset)
    {
        let _ = release_packet_tx_retained_slot(queue_id, retained_slot);
        return Err(TxFrameEmit::Invalid);
    }
    let flow_hash_hint = if packet_lane_count_from_header() > 1 {
        tcp_frame_flow_hash(&buf[..tx_len])
    } else {
        None
    };
    let dst_ipv4_hint = packet_ipv4_dst_hint(&buf[..tx_len]);
    Ok(PacketTxPreparedRetainedFrame::new(
        PacketTxPayloadSlot {
            lane_id: queue_id,
            slot: retained_slot,
            buf_idx: retained_buf_idx,
            payload_offset,
            len: payload_len,
        },
        tx_len,
        flow_hash_hint,
        dst_ipv4_hint,
    ))
}

fn publish_packet_tx_slot(
    token: SharedMemTxToken,
    buf_idx: u32,
    len: usize,
    flow_hash_hint: Option<u64>,
    dst_ipv4_hint: Option<u32>,
) {
    publish_packet_tx_slot_with_hint_flags(token, buf_idx, len, flow_hash_hint, dst_ipv4_hint, 0);
}

fn publish_packet_tx_slot_with_hint_flags(
    token: SharedMemTxToken,
    buf_idx: u32,
    len: usize,
    flow_hash_hint: Option<u64>,
    dst_ipv4_hint: Option<u32>,
    extra_hint_flags: u16,
) {
    write_packet_tx_desc(
        token.desc_slot,
        token.queue_id,
        buf_idx,
        len,
        flow_hash_hint,
        dst_ipv4_hint,
        extra_hint_flags,
    );
    unsafe {
        atomic::fence(Ordering::Release);
        ptr::write_volatile(&mut (*token.ring).head, (token.slot + 1) & (token.size - 1));
    }
    mark_packet_tx_lane_active(token.queue_id);
    increment_device_status(|status| {
        status.tx_doorbells_suppressed = status.tx_doorbells_suppressed.saturating_add(1);
    });
    profile_inc!(tx_frames_published);
}

fn publish_packet_tx_batch(state: PacketTxCommitBatchState, mark_activity: bool) {
    unsafe {
        atomic::fence(Ordering::Release);
        ptr::write_volatile(&mut (*state.ring).head, state.final_head);
    }
    if mark_activity {
        mark_packet_tx_lane_active(state.queue_id);
    }
    increment_device_status(|status| {
        status.tx_doorbells_suppressed = status
            .tx_doorbells_suppressed
            .saturating_add(state.published_frames);
    });
    profile_inc!(tx_frames_published, state.published_frames);
}

fn write_packet_tx_desc(
    desc_slot: *mut NetPacketDesc,
    queue_id: u16,
    buf_idx: u32,
    len: usize,
    flow_hash_hint: Option<u64>,
    dst_ipv4_hint: Option<u32>,
    extra_hint_flags: u16,
) {
    let mut desc = NetPacketDesc {
        buf_idx,
        len: len as u16,
        queue_id,
        ..NetPacketDesc::empty()
    };
    desc.hint_flags |= extra_hint_flags;
    if let Some(flow_hash) = flow_hash_hint {
        desc = desc.with_flow_hash_hint(flow_hash);
    }
    if let Some(dst_ip) = dst_ipv4_hint {
        desc = desc.with_dst_ipv4_hint(dst_ip);
    }
    unsafe {
        ptr::write_volatile(desc_slot, desc);
    }
}

fn packet_runtime() -> Result<&'static PacketRuntime, NetError> {
    let runtime = PACKET_RUNTIME_PTR.load(Ordering::Acquire);
    if runtime.is_null() {
        return Err(NetError::NetworkUnreachable);
    }
    Ok(unsafe { &*runtime })
}

fn with_packet_runtime<R>(
    f: impl FnOnce(&PacketRuntime) -> Result<R, NetError>,
) -> Result<R, NetError> {
    f(packet_runtime()?)
}

fn packet_listener_waiters(listener_id: u32) -> Result<Arc<PacketListenerWaiters>, NetError> {
    with_packet_runtime(|runtime| runtime.listener_waiters(listener_id))
}

fn packet_connect(addr: SocketAddrV4, deadline: Option<Instant>) -> Result<TcpStream, NetError> {
    // Dropping it closes the connection, also when connecting fails.
    let stream = TcpStream::start_connect(addr)?;
    let handle = &stream.handle;

    loop {
        if packet_connect_finished(handle)? {
            break;
        }
        let _interest = PacketWakeInterestGuard::arm(NET_WAKE_INTEREST_RX | NET_WAKE_INTEREST_TX);
        if packet_softirq_progress_stream_before_block(
            PacketSoftirqReason::ExternalIoBlocked,
            handle.stream_id,
        ) && packet_connect_finished(handle)?
        {
            break;
        }
        if has_passed(deadline) {
            return Err(NetError::TimedOut);
        }
        match with_packet_runtime(|runtime| {
            runtime.prepare_stream_wait(handle, PacketStreamWaitKind::Connect)
        })? {
            PacketPreparedWait::Ready | PacketPreparedWait::Closed => continue,
            PacketPreparedWait::Park(thread) => handle
                .waiters
                .connect_ready
                .park_registered(thread, deadline),
        }
    }
    Ok(stream)
}

/// Whether the peer has accepted the connection, or the reason why it never will.
fn packet_connect_finished(handle: &PacketStreamHandle) -> Result<bool, NetError> {
    with_packet_runtime(|runtime| {
        let ready = runtime.stream_ready_state(handle)?;
        if ready.closed {
            let error = runtime.stream_error(handle);
            return Err(error.unwrap_or(NetError::ConnectionReset));
        }
        Ok(ready.connect)
    })
}

/// Adds to `sent` what it sends, also if it fails later. That is less than all of `data`
/// only then, or if the deadline has passed.
fn packet_stream_send(
    handle: &PacketStreamHandle,
    data: &[u8],
    deadline: Option<Instant>,
    sent: &mut usize,
) -> Result<(), NetError> {
    let mut remaining = data;
    while !remaining.is_empty() {
        // The stack accepts application bytes into bounded MSS-sized packet
        // queues. The shared packet-buffer size only constrains emitted
        // Ethernet frames, not the amount of application data accepted here.
        loop {
            match packet_stream_try_send(handle, remaining)? {
                Some(written) => {
                    *sent += written;
                    remaining = &remaining[written..];
                    break;
                }
                None => {
                    let _interest =
                        PacketWakeInterestGuard::arm(NET_WAKE_INTEREST_RX | NET_WAKE_INTEREST_TX);
                    if packet_softirq_progress_stream_before_block(
                        PacketSoftirqReason::ExternalIoBlocked,
                        handle.stream_id,
                    ) && let Some(written) = packet_stream_try_send(handle, remaining)?
                    {
                        *sent += written;
                        remaining = &remaining[written..];
                        break;
                    }
                    if has_passed(deadline) {
                        return Ok(());
                    }
                    profile_inc!(send_waits);
                    match with_packet_runtime(|runtime| {
                        runtime.prepare_stream_wait(handle, PacketStreamWaitKind::Tx)
                    })? {
                        PacketPreparedWait::Ready | PacketPreparedWait::Closed => continue,
                        PacketPreparedWait::Park(thread) => {
                            handle.waiters.tx_ready.park_registered(thread, deadline)
                        }
                    }
                }
            }
        }
    }
    Ok(())
}

fn packet_stream_try_send(
    handle: &PacketStreamHandle,
    data: &[u8],
) -> Result<Option<usize>, NetError> {
    if data.is_empty() {
        return Ok(Some(0));
    }
    profile_inc!(try_send_calls);
    with_packet_runtime(|runtime| runtime.try_send(handle, data))
}

/// Returns `None` if the deadline has passed.
fn packet_stream_recv(
    handle: &PacketStreamHandle,
    buf: &mut [u8],
    mode: PacketRecvMode,
    deadline: Option<Instant>,
) -> Result<Option<usize>, NetError> {
    if buf.is_empty() {
        return Ok(Some(0));
    }
    loop {
        match packet_stream_try_recv(handle, buf, mode)? {
            Some(read) => {
                return Ok(Some(read));
            }
            None => {
                let _interest = PacketWakeInterestGuard::arm(NET_WAKE_INTEREST_RX);
                if packet_softirq_progress_stream_before_block(
                    PacketSoftirqReason::ExternalIoBlocked,
                    handle.stream_id,
                ) && let Some(read) = packet_stream_try_recv(handle, buf, mode)?
                {
                    return Ok(Some(read));
                }
                if has_passed(deadline) {
                    return Ok(None);
                }
                profile_inc!(recv_waits);
                match with_packet_runtime(|runtime| {
                    runtime.prepare_stream_wait(handle, PacketStreamWaitKind::Rx)
                })? {
                    PacketPreparedWait::Ready | PacketPreparedWait::Closed => continue,
                    PacketPreparedWait::Park(thread) => {
                        handle.waiters.rx_ready.park_registered(thread, deadline)
                    }
                }
            }
        }
    }
}

fn packet_stream_try_recv(
    handle: &PacketStreamHandle,
    buf: &mut [u8],
    mode: PacketRecvMode,
) -> Result<Option<usize>, NetError> {
    if buf.is_empty() {
        return Ok(Some(0));
    }
    profile_inc!(try_recv_calls);
    with_packet_runtime(|runtime| runtime.try_recv(handle, buf, mode))
}

fn packet_stream_take_rx_ready_tsc(handle: &PacketStreamHandle) -> Option<u64> {
    handle.waiters.take_rx_ready_tsc()
}

fn packet_stream_close(stream_id: u32) {
    let _ = with_packet_runtime(|runtime| {
        runtime.close_stream(stream_id);
        Ok(())
    });
}

/// For the end of the program: closes all connections and listeners, whoever has them.
///
/// It takes no `Mutex`, here and in [`everything_is_delivered`], because a thread that the
/// end of the program has stopped may hold it.
pub(crate) fn close_everything() {
    let _ = with_packet_runtime(|runtime| {
        for shard in &runtime.shards {
            let mut signals = PacketDeferredSignals::default();
            shard.stack.close_all(packet_now_us());
            shard.flush_tx_after_app_io(&mut signals);
            signals.fire();
        }
        publish_packet_timer_deadline_from_shards(runtime.shard_count);
        Ok(())
    });
}

/// Whether the peers have received everything that was sent before [`close_everything`],
/// and the host has taken all frames. Also handles what has arrived.
pub(crate) fn everything_is_delivered() -> bool {
    let Ok(runtime) = packet_runtime() else {
        return true;
    };
    runtime.poll();
    (runtime.shards.iter()).all(|shard| {
        shard.stack.everything_is_delivered() && packet_lane_tx_ring_is_empty(shard.shard_id)
    })
}

fn packet_listener_bind(port: u16, backlog: u32) -> Result<TcpListener, NetError> {
    let listener_id = with_packet_runtime(|runtime| runtime.listen(port, backlog as usize))?;
    Ok(TcpListener { listener_id })
}

fn packet_listener_try_accept(listener_id: u32) -> Result<Option<TcpStream>, NetError> {
    with_packet_runtime(|runtime| {
        runtime.try_accept(listener_id).and_then(|stream_id| {
            stream_id
                .map(|stream_id| runtime.stream_handle(stream_id).map(TcpStream::packet))
                .transpose()
        })
    })
}

/// Returns `None` if the deadline has passed.
fn packet_listener_accept(
    listener_id: u32,
    deadline: Option<Instant>,
) -> Result<Option<TcpStream>, NetError> {
    let waiters = packet_listener_waiters(listener_id)?;
    loop {
        match packet_listener_try_accept(listener_id)? {
            Some(stream) => {
                return Ok(Some(stream));
            }
            None => {
                let _interest = PacketWakeInterestGuard::arm(NET_WAKE_INTEREST_RX);
                let observed = waiters.accept_ready.snapshot();
                match packet_listener_try_accept(listener_id)? {
                    Some(stream) => return Ok(Some(stream)),
                    None => {
                        if packet_softirq_schedule_listener_if_pending(
                            PacketSoftirqReason::ExternalIoBlocked,
                            listener_id,
                        ) && let Some(stream) = packet_listener_try_accept(listener_id)?
                        {
                            return Ok(Some(stream));
                        }
                        if has_passed(deadline) {
                            return Ok(None);
                        }
                        waiters.accept_ready.wait_for_change(observed, deadline);
                    }
                }
            }
        }
    }
}

fn packet_listener_close(listener_id: u32) {
    let _ = with_packet_runtime(|runtime| {
        runtime.close_listener(listener_id);
        Ok(())
    });
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Ipv4Addr {
    octets: [u8; 4],
}

impl Ipv4Addr {
    pub const fn new(a: u8, b: u8, c: u8, d: u8) -> Self {
        Self {
            octets: [a, b, c, d],
        }
    }

    pub const fn octets(self) -> [u8; 4] {
        self.octets
    }

    pub const fn into_u32(self) -> u32 {
        ((self.octets[0] as u32) << 24)
            | ((self.octets[1] as u32) << 16)
            | ((self.octets[2] as u32) << 8)
            | (self.octets[3] as u32)
    }
}

impl From<u32> for Ipv4Addr {
    fn from(value: u32) -> Self {
        Self {
            octets: [
                ((value >> 24) & 0xFF) as u8,
                ((value >> 16) & 0xFF) as u8,
                ((value >> 8) & 0xFF) as u8,
                (value & 0xFF) as u8,
            ],
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SocketAddrV4 {
    ip: Ipv4Addr,
    port: u16,
}

impl SocketAddrV4 {
    pub const fn new(ip: Ipv4Addr, port: u16) -> Self {
        Self { ip, port }
    }

    pub const fn ip(self) -> Ipv4Addr {
        self.ip
    }

    pub const fn port(self) -> u16 {
        self.port
    }
}

impl From<(u32, u16)> for SocketAddrV4 {
    fn from(value: (u32, u16)) -> Self {
        Self::new(Ipv4Addr::from(value.0), value.1)
    }
}

pub struct TcpStream {
    handle: PacketStreamHandle,
}

impl TcpStream {
    fn packet(handle: PacketStreamHandle) -> Self {
        Self { handle }
    }

    /// Waits until the peer accepts the connection.
    ///
    /// Fails with [`NetError::ConnectionRefused`] if nothing listens on the port, with
    /// [`NetError::HostUnreachable`] after 3 seconds if nobody has the address, and with
    /// [`NetError::TimedOut`] after about 2 minutes if the machine does not answer.
    pub fn connect(addr: impl Into<SocketAddrV4>) -> Result<Self, NetError> {
        packet_connect(addr.into(), None)
    }

    /// Like [`connect`](Self::connect), but fails with [`NetError::TimedOut`] after
    /// `timeout` at the latest.
    pub fn connect_timeout(
        addr: impl Into<SocketAddrV4>,
        timeout: Duration,
    ) -> Result<Self, NetError> {
        packet_connect(addr.into(), deadline_after(timeout))
    }

    /// Like [`connect`](Self::connect), but does not wait. Until the peer accepts the
    /// connection, [`try_send`](Self::try_send) and [`try_recv`](Self::try_recv) return
    /// `None`, and a [`Poller`] reports `POLL_WRITABLE` when it does. If connecting fails,
    /// the poller reports that too, and [`error`](Self::error) says why.
    pub fn start_connect(addr: impl Into<SocketAddrV4>) -> Result<Self, NetError> {
        let addr = addr.into();
        with_packet_runtime(|runtime| {
            let stream_id = runtime.connect(addr)?;
            runtime.stream_handle(stream_id).map(Self::packet)
        })
    }

    /// Whether the peer has neither accepted nor refused the connection yet.
    pub fn is_connecting(&self) -> bool {
        let ready = FluxTcpStack::ready_state_of(&self.handle.conn);
        !ready.connect && !ready.closed
    }

    pub fn connect_raw(ip: u32, port: u16) -> Result<Self, NetError> {
        Self::connect((ip, port))
    }

    /// Sends all of `data`, and waits while the peer has no room for more.
    ///
    /// Fails with [`NetError::ConnectionReset`] if the peer resets the
    /// connection, and with [`NetError::TimedOut`] if it does not answer for about
    /// 15 minutes. Some of `data` may have been sent by then.
    pub fn send(&self, data: &[u8]) -> Result<usize, NetError> {
        let mut sent = 0;
        packet_stream_send(&self.handle, data, None, &mut sent)?;
        Ok(sent)
    }

    /// Like [`send`](Self::send), but stops after `timeout`. Returns how much of `data`
    /// it sent by then, which can be 0.
    pub fn send_timeout(&self, data: &[u8], timeout: Duration) -> Result<usize, NetError> {
        let mut sent = 0;
        packet_stream_send(&self.handle, data, deadline_after(timeout), &mut sent)?;
        Ok(sent)
    }

    /// Sends as much of `data` as fits now. `None` means to try again later;
    /// after a reset it fails like [`send`](Self::send).
    pub fn try_send(&self, data: &[u8]) -> Result<Option<usize>, NetError> {
        packet_stream_try_send(&self.handle, data)
    }

    /// Waits for data and returns how much it stored in `buf`. 0 means that the peer
    /// has sent everything.
    ///
    /// Fails with [`NetError::ConnectionReset`] if the peer resets the connection.
    /// What arrived before that comes first.
    pub fn recv(&self, buf: &mut [u8]) -> Result<usize, NetError> {
        let read = packet_stream_recv(&self.handle, buf, PacketRecvMode::Take, None)?;
        Ok(read.expect("without a deadline, it waits until there is something"))
    }

    /// Like [`recv`](Self::recv), but waits for at most `timeout`. `None` means that
    /// nothing arrived by then.
    pub fn recv_timeout(
        &self,
        buf: &mut [u8],
        timeout: Duration,
    ) -> Result<Option<usize>, NetError> {
        packet_stream_recv(
            &self.handle,
            buf,
            PacketRecvMode::Take,
            deadline_after(timeout),
        )
    }

    /// Like [`recv`](Self::recv), but the data stays for the next call.
    pub fn peek(&self, buf: &mut [u8]) -> Result<usize, NetError> {
        let read = packet_stream_recv(&self.handle, buf, PacketRecvMode::Peek, None)?;
        Ok(read.expect("without a deadline, it waits until there is something"))
    }

    /// Like [`try_recv`](Self::try_recv), but the data stays for the next call.
    pub fn try_peek(&self, buf: &mut [u8]) -> Result<Option<usize>, NetError> {
        packet_stream_try_recv(&self.handle, buf, PacketRecvMode::Peek)
    }

    /// Like [`recv_timeout`](Self::recv_timeout). `None` waits for as long as it takes.
    #[cfg(feature = "std")]
    pub(crate) fn recv_within(
        &self,
        buf: &mut [u8],
        peek: bool,
        timeout: Option<Duration>,
    ) -> Result<Option<usize>, NetError> {
        let mode = if peek {
            PacketRecvMode::Peek
        } else {
            PacketRecvMode::Take
        };
        match timeout {
            Some(Duration::ZERO) => packet_stream_try_recv(&self.handle, buf, mode),
            _ => packet_stream_recv(&self.handle, buf, mode, timeout.and_then(deadline_after)),
        }
    }

    /// Like [`send_timeout`](Self::send_timeout), but returns `None` if it sent nothing
    /// in time, and fails only if it sent nothing.
    #[cfg(feature = "std")]
    pub(crate) fn send_within(
        &self,
        data: &[u8],
        timeout: Option<Duration>,
    ) -> Result<Option<usize>, NetError> {
        if data.is_empty() || timeout == Some(Duration::ZERO) {
            return packet_stream_try_send(&self.handle, data);
        }
        let mut sent = 0;
        let deadline = timeout.and_then(deadline_after);
        let result = packet_stream_send(&self.handle, data, deadline, &mut sent);
        if sent == 0 {
            result?;
        }
        Ok((sent != 0).then_some(sent))
    }

    /// Tells the peer that nothing more is sent. Receiving goes on.
    ///
    /// Sending fails with [`NetError::BrokenPipe`] from now on, also in other threads
    /// that wait to send. What was sent before still arrives.
    pub fn shutdown_send(&self) {
        let _ = with_packet_runtime(|runtime| {
            runtime.shutdown_send(&self.handle);
            Ok(())
        });
    }

    /// Stops waiting for data, also in other threads. Receiving returns what has
    /// arrived and then 0. The peer does not learn of it.
    pub fn shutdown_recv(&self) {
        let _ = with_packet_runtime(|runtime| {
            runtime.shutdown_recv(&self.handle);
            Ok(())
        });
    }

    /// The address of this end of the connection.
    pub fn local_addr(&self) -> Result<SocketAddrV4, NetError> {
        with_packet_runtime(|runtime| {
            let port = runtime.flow_key(&self.handle).local_port;
            Ok((runtime.config.ipv4, port).into())
        })
    }

    /// The address of the other end.
    pub fn peer_addr(&self) -> Result<SocketAddrV4, NetError> {
        with_packet_runtime(|runtime| {
            let key = runtime.flow_key(&self.handle);
            Ok((key.remote_ip, key.remote_port).into())
        })
    }

    /// Why the connection ended, unless it is open or was closed normally.
    pub fn error(&self) -> Option<NetError> {
        packet_runtime().ok()?.stream_error(&self.handle)
    }

    /// Like [`recv`](Self::recv), but does not wait. `None` means that there is
    /// nothing now.
    pub fn try_recv(&self, buf: &mut [u8]) -> Result<Option<usize>, NetError> {
        packet_stream_try_recv(&self.handle, buf, PacketRecvMode::Take)
    }

    /// Ends the connection, as dropping it does. What was sent still arrives.
    ///
    /// If something arrived that was not received, or arrives later, the peer gets a
    /// reset, as on Linux. That can make it lose the end of what was sent.
    pub fn close(self) {
        drop(self);
    }

    pub fn conn_id(&self) -> u32 {
        self.handle.stream_id
    }

    pub(crate) fn take_rx_ready_tsc(&self) -> Option<u64> {
        packet_stream_take_rx_ready_tsc(&self.handle)
    }
}

impl Drop for TcpStream {
    fn drop(&mut self) {
        packet_stream_close(self.handle.stream_id);
    }
}

pub struct TcpListener {
    listener_id: u32,
}

impl TcpListener {
    /// Port 0 means any free port; [`port`](Self::port) tells which.
    pub fn bind(port: u16, backlog: u32) -> Result<Self, NetError> {
        packet_listener_bind(port, backlog)
    }

    pub fn port(&self) -> Result<u16, NetError> {
        with_packet_runtime(|runtime| runtime.listener_port(self.listener_id))
    }

    pub fn accept(&self) -> Result<TcpStream, NetError> {
        let stream = packet_listener_accept(self.listener_id, None)?;
        Ok(stream.expect("without a deadline, it waits until there is a connection"))
    }

    /// Like [`accept`](Self::accept), but waits for at most `timeout`. `None` means
    /// that nobody connected by then.
    pub fn accept_timeout(&self, timeout: Duration) -> Result<Option<TcpStream>, NetError> {
        packet_listener_accept(self.listener_id, deadline_after(timeout))
    }

    pub fn try_accept(&self) -> Result<Option<TcpStream>, NetError> {
        packet_listener_try_accept(self.listener_id)
    }

    /// Runs `handler` for every connection, each on a thread of its own. It
    /// returns only when `accept` fails, with that error.
    ///
    /// If `max_open` connections are open, or there is no stack for another
    /// thread, it closes the new connection and goes on. The stacks of all
    /// threads have to fit in a quarter of the VM's memory. Each has
    /// [`THREAD_STACK_SIZE`](crate::thread::THREAD_STACK_SIZE) bytes.
    pub fn serve(
        &self,
        max_open: usize,
        handler: impl Fn(TcpStream) + Send + Sync + 'static,
    ) -> NetError {
        // Each open connection holds one more reference.
        let handler = Arc::new(handler);
        // Report only the first of several, not to slow down the others.
        let mut reported = false;
        loop {
            let stream = match self.accept() {
                Ok(stream) => stream,
                Err(error) => return error,
            };
            let open = Arc::strong_count(&handler) - 1;
            let problem = if open >= max_open {
                Some("that is the limit")
            } else {
                let handler = Arc::clone(&handler);
                spawn_closure(Box::new(move || handler(stream)))
                    .err()
                    .map(|_| "the VM has no memory for another thread")
            };
            if let Some(problem) = problem
                && !reported
            {
                crate::serial_println!(
                    "net: closed a new connection: {} are open and {}",
                    open,
                    problem
                );
            }
            reported = problem.is_some();
        }
    }

    pub fn close(self) {
        drop(self);
    }
}

impl Drop for TcpListener {
    fn drop(&mut self) {
        packet_listener_close(self.listener_id);
    }
}

/// The address of the VM, if it has a network.
#[cfg(feature = "std")]
pub(crate) fn local_ip() -> Option<Ipv4Addr> {
    packet_runtime()
        .ok()
        .map(|runtime| runtime.config.ipv4.into())
}

pub fn tcp_connect(addr: impl Into<SocketAddrV4>) -> Result<TcpStream, NetError> {
    TcpStream::connect(addr)
}

pub fn tcp_listen(port: u16, backlog: u32) -> Result<TcpListener, NetError> {
    TcpListener::bind(port, backlog)
}

fn parse_ipv4(value: &str) -> Option<u32> {
    let mut parts = value.split('.');
    let mut out = 0u32;
    for _ in 0..4 {
        let octet = parts.next()?.parse::<u8>().ok()? as u32;
        out = (out << 8) | octet;
    }
    parts.next().is_none().then_some(out)
}

fn parse_mac(value: &str) -> Option<[u8; 6]> {
    let mut mac = [0u8; 6];
    let mut parts = value.split(':');
    for byte in &mut mac {
        *byte = u8::from_str_radix(parts.next()?, 16).ok()?;
    }
    parts.next().is_none().then_some(mac)
}

fn packet_config_from_boot_env() -> Option<PacketNetConfig> {
    (crate::fluxos::runtime::internal_env_var("HYPERFLUX_NET_MODE") == Some("packet")).then(|| {
        let ipv4 = crate::fluxos::runtime::internal_env_var("HYPERFLUX_NET_IPV4")
            .and_then(parse_ipv4)
            .unwrap_or(0);
        let netmask = crate::fluxos::runtime::internal_env_var("HYPERFLUX_NET_NETMASK")
            .and_then(parse_ipv4)
            .unwrap_or(0xffff_ff00);
        let gateway = crate::fluxos::runtime::internal_env_var("HYPERFLUX_NET_GATEWAY")
            .and_then(parse_ipv4)
            .unwrap_or(0);
        let mac = crate::fluxos::runtime::internal_env_var("HYPERFLUX_NET_MAC")
            .and_then(parse_mac)
            .unwrap_or([0x02, 0x00, 0x00, 0x00, 0x00, 0x01]);
        let mtu = crate::fluxos::runtime::internal_env_var("HYPERFLUX_NET_MTU")
            .and_then(|value| value.parse::<u16>().ok())
            .unwrap_or(NET_DEFAULT_MTU);
        let configured_vcpus = crate::fluxos::runtime::configured_vcpus().max(1);
        let shard_count = packet_default_lane_count(configured_vcpus)
            .min(PACKET_MAX_SHARDS)
            .min(configured_vcpus);
        PacketNetConfig {
            mac,
            ipv4,
            netmask,
            gateway,
            mtu,
            packet_buf_size: packet_buf_size_for_mtu(mtu) as usize,
            shard_count,
        }
    })
}

fn packet_profile_from_boot_env() -> bool {
    crate::fluxos::runtime::internal_env_var("HYPERFLUX_NET_PROFILE")
        .map(|value| matches!(value, "1" | "true" | "TRUE" | "yes" | "YES" | "on" | "ON"))
        .unwrap_or(false)
}

fn packet_retransmit_trace_limit_from_boot_env() -> u64 {
    if let Some(value) =
        crate::fluxos::runtime::internal_env_var("HYPERFLUX_NET_TRACE_RETRANSMIT_LIMIT")
        && let Ok(limit) = value.parse::<u64>()
    {
        return limit;
    }
    crate::fluxos::runtime::internal_env_var("HYPERFLUX_NET_TRACE_RETRANSMIT")
        .map(|value| {
            if matches!(value, "1" | "true" | "TRUE" | "yes" | "YES" | "on" | "ON") {
                2048
            } else {
                0
            }
        })
        .unwrap_or(0)
}

fn packet_softirq_workers_from_boot_env() -> bool {
    crate::fluxos::runtime::internal_env_var("HYPERFLUX_PACKET_SOFTIRQ_WORKERS")
        .map(|value| !matches!(value, "0" | "false" | "FALSE" | "no" | "NO" | "off" | "OFF"))
        .unwrap_or(true)
}

fn packet_app_miss_kicks_from_boot_env() -> bool {
    crate::fluxos::runtime::internal_env_var("HYPERFLUX_PACKET_APP_MISS_KICKS")
        .map(|value| !matches!(value, "0" | "false" | "FALSE" | "no" | "NO" | "off" | "OFF"))
        .unwrap_or(false)
}

fn packet_idle_poll_us_from_boot_env() -> u64 {
    crate::fluxos::runtime::internal_env_var("HYPERFLUX_PACKET_IDLE_POLL_US")
        .and_then(|value| value.parse::<u64>().ok())
        .map(|value| value.min(100))
        .unwrap_or(PACKET_IDLE_POLL_US)
}

fn packet_resident_hold_us_from_boot_env() -> u64 {
    crate::fluxos::runtime::internal_env_var("HYPERFLUX_PACKET_RESIDENT_HOLD_US")
        .and_then(|value| value.parse::<u64>().ok())
        // Keep runaway values from pinning a vCPU indefinitely, but allow
        // millisecond-scale post-progress holds.
        .map(|value| value.min(10_000))
        .unwrap_or(PACKET_RESIDENT_HOLD_US)
}

pub fn poll() -> bool {
    if !packet_mode_active() {
        return false;
    }
    with_packet_runtime(|runtime| Ok(runtime.poll())).unwrap_or(false)
}

fn packet_poll_outcome_for_lane(vcpu_id: usize) -> Option<PacketPollOutcome> {
    if !packet_mode_active() {
        return None;
    }
    let active_lane_mask = crate::thread::read_runtime_capacity_snapshot().active_mask;
    with_packet_runtime(|runtime| Ok(runtime.poll_assigned_shards(vcpu_id, active_lane_mask))).ok()
}

fn packet_assigned_logical_lane_mask_with(
    runtime: &PacketRuntime,
    vcpu_id: usize,
    active_lane_mask: u64,
) -> u64 {
    runtime.assigned_lane_mask(vcpu_id, active_lane_mask)
}

fn packet_softirq_context(vcpu_id: usize) -> Option<(&'static PacketRuntime, u64)> {
    if !packet_mode_active() {
        return None;
    }
    let runtime = packet_runtime().ok()?;
    let active_lane_mask = crate::thread::read_runtime_capacity_snapshot().active_mask;
    let assigned = packet_assigned_logical_lane_mask_with(runtime, vcpu_id, active_lane_mask);
    Some((runtime, assigned))
}

fn packet_lane_rx_pending(lane_id: usize) -> bool {
    packet_lane_meta(lane_id).is_some_and(|meta| {
        let ring = packet_lane_rx_ring_header(meta);
        let head = unsafe { ptr::read_volatile(&(*ring).head) };
        let tail = unsafe { ptr::read_volatile(&(*ring).tail) };
        head != tail
    })
}

fn packet_rx_pending_for_assigned(runtime: &PacketRuntime, assigned: u64) -> bool {
    if assigned == 0 {
        return false;
    }
    for shard_id in 0..runtime.shard_count {
        if assigned & (1u64 << shard_id) != 0
            && (runtime.has_pending_ingress(shard_id) || packet_lane_rx_pending(shard_id))
        {
            return true;
        }
    }
    false
}

fn packet_due_timer_for_assigned(assigned: u64) -> bool {
    if assigned == 0 {
        return false;
    }
    for shard_id in 0..PACKET_MAX_SHARDS {
        if assigned & (1u64 << shard_id) != 0 && packet_shard_timer_due(shard_id) {
            return true;
        }
    }
    false
}

fn packet_lane_active_assigned(assigned: u64) -> bool {
    assigned != 0 && (PACKET_SOFTIRQ_ACTIVE_LANES.load(Ordering::Acquire) & assigned) != 0
}

fn packet_lane_progress_available_assigned(assigned: u64) -> bool {
    for logical_lane in 0..PACKET_MAX_SHARDS.min(RUNTIME_PROGRESS_LANE_COUNT) {
        if assigned & (1u64 << logical_lane) != 0
            && crate::runtime_progress::lane_snapshot(logical_lane).is_some()
        {
            return true;
        }
    }
    false
}

fn observe_packet_progress_assigned(assigned: u64) -> u64 {
    if assigned != 0 {
        let mut observed_mask = 0u64;
        for (logical_lane, lane) in PACKET_LANES
            .iter()
            .enumerate()
            .take(RUNTIME_PROGRESS_LANE_COUNT)
        {
            if assigned & (1u64 << logical_lane) == 0 {
                continue;
            }
            let Some(snapshot) = crate::runtime_progress::lane_snapshot(logical_lane) else {
                continue;
            };
            if snapshot.packet_rx_seq != lane.progress_rx_seq_seen.load(Ordering::Acquire) {
                lane.progress_rx_seq_seen
                    .store(snapshot.packet_rx_seq, Ordering::Release);
                observed_mask |= RUNTIME_PROGRESS_SOURCE_PACKET_RX;
            }
            if snapshot.packet_tx_space_seq
                != lane.progress_tx_space_seq_seen.load(Ordering::Acquire)
            {
                lane.progress_tx_space_seq_seen
                    .store(snapshot.packet_tx_space_seq, Ordering::Release);
                if packet_lane_wants_tx_space(logical_lane) {
                    observed_mask |= RUNTIME_PROGRESS_SOURCE_PACKET_TX_SPACE;
                }
            }
            if snapshot.packet_timer_seq != lane.progress_timer_seq_seen.load(Ordering::Acquire) {
                lane.progress_timer_seq_seen
                    .store(snapshot.packet_timer_seq, Ordering::Release);
                observed_mask |= RUNTIME_PROGRESS_SOURCE_PACKET_TIMER;
            }
        }

        if observed_mask != 0 {
            record_packet_recent_progress(assigned, observed_mask);
            PACKET_SOFTIRQ_ACTIVE_LANES.fetch_or(assigned, Ordering::AcqRel);
            profile_inc!(softirq_progress_calls);
            profile_inc!(softirq_lane_progress_observations);
            if observed_mask & RUNTIME_PROGRESS_SOURCE_PACKET_RX != 0 {
                profile_inc!(softirq_progress_rx);
            }
            if observed_mask & RUNTIME_PROGRESS_SOURCE_PACKET_TX_SPACE != 0 {
                profile_inc!(softirq_progress_tx_space);
            }
            if observed_mask & RUNTIME_PROGRESS_SOURCE_PACKET_TIMER != 0 {
                profile_inc!(softirq_progress_timer);
            }
        }

        return observed_mask;
    }

    0
}

fn record_packet_recent_progress(assigned_lane_mask: u64, observed_mask: u64) {
    if observed_mask & (RUNTIME_PROGRESS_SOURCE_PACKET_RX | RUNTIME_PROGRESS_SOURCE_PACKET_TIMER)
        == 0
    {
        return;
    }
    let now = crate::metrics::read_tsc_serialized();
    for (logical_lane, lane) in PACKET_LANES.iter().enumerate() {
        if assigned_lane_mask & (1u64 << logical_lane) != 0 {
            lane.recent_progress_tsc.store(now, Ordering::Release);
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum PacketSoftirqReason {
    BeforeDequeue,
    ExternalIoBlocked,
    BeforeYield,
    Idle,
    Worker,
}

fn assigned_packet_progress_source_mask_changed_assigned(assigned: u64) -> u64 {
    if assigned == 0 {
        return 0;
    };

    let mut mask = 0u64;
    for (logical_lane, lane) in PACKET_LANES
        .iter()
        .enumerate()
        .take(RUNTIME_PROGRESS_LANE_COUNT)
    {
        if assigned & (1u64 << logical_lane) == 0 {
            continue;
        }
        let Some(snapshot) = crate::runtime_progress::lane_snapshot(logical_lane) else {
            continue;
        };
        if snapshot.packet_rx_seq != lane.progress_rx_seq_seen.load(Ordering::Acquire) {
            mask |= RUNTIME_PROGRESS_SOURCE_PACKET_RX;
        }
        if snapshot.packet_tx_space_seq != lane.progress_tx_space_seq_seen.load(Ordering::Acquire) {
            if packet_lane_wants_tx_space(logical_lane) {
                mask |= RUNTIME_PROGRESS_SOURCE_PACKET_TX_SPACE;
            } else {
                lane.progress_tx_space_seq_seen
                    .store(snapshot.packet_tx_space_seq, Ordering::Release);
            }
        }
        if snapshot.packet_timer_seq != lane.progress_timer_seq_seen.load(Ordering::Acquire) {
            mask |= RUNTIME_PROGRESS_SOURCE_PACKET_TIMER;
        }
    }
    mask
}

fn packet_softirq_source_mask_for_assigned(runtime: &PacketRuntime, assigned: u64) -> u64 {
    let mut mask = 0u64;
    if packet_rx_pending_for_assigned(runtime, assigned) {
        mask |= RUNTIME_PROGRESS_SOURCE_PACKET_RX;
    }
    if packet_due_timer_for_assigned(assigned) {
        mask |= RUNTIME_PROGRESS_SOURCE_PACKET_TIMER;
    }
    mask | assigned_packet_progress_source_mask_changed_assigned(assigned)
}

fn packet_softirq_source_mask_for_lane(vcpu_id: usize) -> u64 {
    packet_softirq_context(vcpu_id).map_or(0, |(runtime, assigned)| {
        packet_softirq_source_mask_for_assigned(runtime, assigned)
    })
}

fn packet_softirq_due_for_lane(vcpu_id: usize) -> bool {
    let Some((runtime, assigned)) = packet_softirq_context(vcpu_id) else {
        return false;
    };
    let source_due = packet_softirq_source_mask_for_assigned(runtime, assigned) != 0;
    if packet_softirq_workers_enabled() {
        if vcpu_id < PACKET_MAX_SHARDS
            && PACKET_LANES[vcpu_id].softirq_busy.load(Ordering::Acquire) != 0
        {
            return false;
        }
        source_due
    } else {
        packet_lane_active_assigned(assigned) || source_due
    }
}

pub(crate) fn packet_softirq_needed(vcpu_id: usize) -> bool {
    if !packet_mode_active() {
        return false;
    }
    profile_inc!(softirq_needed_checks);
    packet_softirq_due_for_lane(vcpu_id)
}

pub(crate) fn packet_softirq_due_before_yield(vcpu_id: usize) -> bool {
    if !packet_mode_active() {
        return false;
    }
    packet_softirq_due_for_lane(vcpu_id)
}

fn packet_softirq_worker_lane_is_valid(vcpu_id: usize) -> bool {
    packet_runtime()
        .ok()
        .is_some_and(|runtime| vcpu_id < runtime.shard_count.min(PACKET_MAX_SHARDS))
}

fn profile_packet_softirq_schedule_sources(source_mask: u64) {
    if source_mask & RUNTIME_PROGRESS_SOURCE_PACKET_RX != 0 {
        profile_inc!(softirq_schedule_rx);
    }
    if source_mask & RUNTIME_PROGRESS_SOURCE_PACKET_TX_SPACE != 0 {
        profile_inc!(softirq_schedule_tx_space);
    }
    if source_mask & RUNTIME_PROGRESS_SOURCE_PACKET_TIMER != 0 {
        profile_inc!(softirq_schedule_timer);
    }
    if source_mask & PACKET_SOFTIRQ_SOURCE_EXTERNAL_WAKE != 0 {
        profile_inc!(softirq_schedule_external_wake);
    }
}

fn packet_softirq_take_external_wake(vcpu_id: usize) -> bool {
    vcpu_id < PACKET_MAX_SHARDS
        && PACKET_LANES[vcpu_id]
            .softirq_pending_source_mask
            .fetch_and(!PACKET_SOFTIRQ_SOURCE_EXTERNAL_WAKE, Ordering::AcqRel)
            & PACKET_SOFTIRQ_SOURCE_EXTERNAL_WAKE
            != 0
}

fn packet_softirq_publish_recomputed_sources(vcpu_id: usize, source_mask: u64) -> u64 {
    if vcpu_id >= PACKET_MAX_SHARDS {
        return 0;
    }
    let mut observed = PACKET_LANES[vcpu_id]
        .softirq_pending_source_mask
        .load(Ordering::Acquire);
    loop {
        let next = (observed & PACKET_SOFTIRQ_SOURCE_EXTERNAL_WAKE) | source_mask;
        match PACKET_LANES[vcpu_id]
            .softirq_pending_source_mask
            .compare_exchange_weak(observed, next, Ordering::AcqRel, Ordering::Acquire)
        {
            Ok(_) => return next,
            Err(current) => observed = current,
        }
    }
}

pub(crate) fn packet_softirq_ensure_lane_worker(vcpu_id: usize) {
    if !packet_softirq_workers_enabled() || !packet_mode_active() || vcpu_id >= PACKET_MAX_SHARDS {
        return;
    }
    if crate::sched::get_vcpu_id() != vcpu_id {
        return;
    }
    if !packet_softirq_worker_lane_is_valid(vcpu_id) {
        return;
    }
    if PACKET_LANES[vcpu_id]
        .softirq_worker_state
        .load(Ordering::Acquire)
        != PACKET_SOFTIRQ_WORKER_ABSENT
    {
        return;
    }
    if PACKET_LANES[vcpu_id]
        .softirq_worker_state
        .compare_exchange(
            PACKET_SOFTIRQ_WORKER_ABSENT,
            PACKET_SOFTIRQ_WORKER_SPAWNING,
            Ordering::AcqRel,
            Ordering::Acquire,
        )
        .is_err()
    {
        return;
    }

    if crate::sched::spawn_pinned_detached(packet_softirq_worker_entry).is_err() {
        PACKET_LANES[vcpu_id]
            .softirq_worker_state
            .store(PACKET_SOFTIRQ_WORKER_ABSENT, Ordering::Release);
    }
}

pub(crate) fn packet_softirq_schedule_if_pending(
    reason: PacketSoftirqReason,
    vcpu_id: usize,
) -> bool {
    if !packet_mode_active() || vcpu_id >= PACKET_MAX_SHARDS {
        return false;
    }
    if !packet_softirq_workers_enabled() {
        return run_packet_softirq(reason, vcpu_id);
    }

    packet_softirq_ensure_lane_worker(vcpu_id);

    let source_mask = packet_softirq_source_mask_for_lane(vcpu_id);
    if source_mask == 0 {
        return false;
    }
    PACKET_LANES[vcpu_id]
        .softirq_pending_source_mask
        .fetch_or(source_mask, Ordering::AcqRel);
    profile_packet_softirq_schedule_sources(source_mask);

    let thread = PACKET_LANES[vcpu_id].softirq_thread.load(Ordering::Acquire);
    if thread.is_null()
        || PACKET_LANES[vcpu_id]
            .softirq_worker_state
            .load(Ordering::Acquire)
            != PACKET_SOFTIRQ_WORKER_REGISTERED
    {
        return run_packet_softirq(reason, vcpu_id);
    }

    if PACKET_LANES[vcpu_id]
        .softirq_busy
        .compare_exchange(0, 1, Ordering::AcqRel, Ordering::Acquire)
        .is_err()
    {
        profile_inc!(softirq_schedule_coalesced);
        return false;
    }

    PACKET_LANES[vcpu_id]
        .softirq_last_ready_tsc
        .store(crate::metrics::read_tsc_serialized(), Ordering::Release);
    if crate::sched::unpark_thread_front(thread) {
        profile_inc!(softirq_ready_head_enqueues);
    }
    true
}

/// Handles pending packets and timers of this vCPU at once instead of in its worker. The
/// threads that they wake are queued when this returns.
///
/// The worker may be queued already, but older threads can still run before it. It then
/// finds nothing left to do.
///
/// The scheduler calls this while an interrupted thread is in no queue, so nothing here may
/// wait for a thread that can be interrupted. It may lock a `SpinLock`, but no `Mutex`.
pub(crate) fn packet_softirq_run_if_pending(vcpu_id: usize) {
    if packet_softirq_source_mask_for_lane(vcpu_id) != 0 {
        run_packet_softirq(PacketSoftirqReason::BeforeDequeue, vcpu_id);
    }
}

fn packet_softirq_owner_for_logical_lane(logical_lane: usize) -> Option<usize> {
    if !packet_mode_active() {
        return None;
    }
    let active_lane_mask = crate::thread::read_runtime_capacity_snapshot().active_mask;
    let runtime = packet_runtime().ok()?;
    Some(packet_progress_owner_for_logical_lane(
        runtime.shard_count,
        active_lane_mask,
        logical_lane,
    ))
}

fn packet_softirq_schedule_logical_lane_if_pending(
    reason: PacketSoftirqReason,
    logical_lane: usize,
) -> bool {
    let Some(owner_vcpu) = packet_softirq_owner_for_logical_lane(logical_lane) else {
        return false;
    };
    packet_softirq_schedule_if_pending(reason, owner_vcpu)
}

fn packet_softirq_progress_stream_before_block(
    reason: PacketSoftirqReason,
    stream_id: u32,
) -> bool {
    let Ok(runtime) = packet_runtime() else {
        return false;
    };
    let Ok((logical_lane, _)) = runtime.decode_handle(stream_id) else {
        return false;
    };
    let Some(owner_vcpu) = packet_softirq_owner_for_logical_lane(logical_lane) else {
        return false;
    };
    if owner_vcpu == crate::sched::get_vcpu_id()
        && packet_softirq_source_mask_for_lane(owner_vcpu) != 0
    {
        let progressed = run_packet_softirq(reason, owner_vcpu);
        if progressed || packet_softirq_source_mask_for_lane(owner_vcpu) == 0 {
            return progressed;
        }
    }
    packet_softirq_schedule_logical_lane_if_pending(reason, logical_lane)
}

fn packet_softirq_checkpoint_runtime_yield_after_app_progress(logical_lane: usize) -> bool {
    if !crate::sched::runtime_yield_requested_for_current_generation() {
        profile_inc!(runtime_yield_checkpoint_post_progress_no_request);
        return false;
    }
    profile_inc!(runtime_yield_checkpoint_requests);
    let Some(owner_vcpu) = packet_softirq_owner_for_logical_lane(logical_lane) else {
        profile_inc!(runtime_yield_checkpoint_owner_missing);
        return false;
    };
    if owner_vcpu != crate::sched::get_vcpu_id() {
        profile_inc!(runtime_yield_checkpoint_wrong_owner);
        return false;
    }
    if packet_softirq_source_mask_for_lane(owner_vcpu) == 0 {
        profile_inc!(runtime_yield_checkpoint_no_source);
        return false;
    }

    let progressed = run_packet_softirq(PacketSoftirqReason::ExternalIoBlocked, owner_vcpu);
    if progressed {
        crate::sched::complete_runtime_yield_checkpoint();
        profile_inc!(runtime_yield_checkpoint_completed);
    } else {
        profile_inc!(runtime_yield_checkpoint_no_progress);
    }
    progressed
}

fn packet_softirq_schedule_listener_if_pending(
    reason: PacketSoftirqReason,
    listener_id: u32,
) -> bool {
    let Ok(runtime) = packet_runtime() else {
        return false;
    };
    if !runtime
        .listeners
        .lock()
        .listeners
        .contains_key(&listener_id)
    {
        return false;
    }
    let shard_count = runtime.shard_count;
    let mut scheduled = false;
    for logical_lane in 0..shard_count {
        scheduled |= packet_softirq_schedule_logical_lane_if_pending(reason, logical_lane);
    }
    scheduled
}

fn packet_softirq_schedule_target_lane_after_app_miss(vcpu_id: usize) -> bool {
    // Diagnostic only. Benchmark defaults keep app-miss kicks disabled:
    // the app should park and let host-published Packet progress wake the
    // runtime through the normal softirq path, keeping blocking application
    // code separate from runtime network progress.
    if packet_app_miss_kicks_enabled() {
        return packet_softirq_kick_lane_worker(vcpu_id);
    }
    false
}

fn packet_softirq_kick_lane_worker(vcpu_id: usize) -> bool {
    if !packet_softirq_workers_enabled()
        || !packet_mode_active()
        || vcpu_id >= PACKET_MAX_SHARDS
        || !packet_softirq_worker_lane_is_valid(vcpu_id)
    {
        return false;
    }

    packet_softirq_ensure_lane_worker(vcpu_id);
    let previous = PACKET_LANES[vcpu_id]
        .softirq_pending_source_mask
        .fetch_or(PACKET_SOFTIRQ_SOURCE_EXTERNAL_WAKE, Ordering::AcqRel);
    if previous & PACKET_SOFTIRQ_SOURCE_EXTERNAL_WAKE == 0 {
        profile_packet_softirq_schedule_sources(PACKET_SOFTIRQ_SOURCE_EXTERNAL_WAKE);
    }

    let thread = PACKET_LANES[vcpu_id].softirq_thread.load(Ordering::Acquire);
    if thread.is_null()
        || PACKET_LANES[vcpu_id]
            .softirq_worker_state
            .load(Ordering::Acquire)
            != PACKET_SOFTIRQ_WORKER_REGISTERED
    {
        return false;
    }

    if PACKET_LANES[vcpu_id]
        .softirq_busy
        .compare_exchange(0, 1, Ordering::AcqRel, Ordering::Acquire)
        .is_err()
    {
        profile_inc!(softirq_schedule_coalesced);
        return true;
    }

    PACKET_LANES[vcpu_id]
        .softirq_last_ready_tsc
        .store(crate::metrics::read_tsc_serialized(), Ordering::Release);
    if crate::sched::unpark_thread_front(thread) {
        profile_inc!(softirq_ready_head_enqueues);
    }
    true
}

fn packet_softirq_worker_entry() {
    let vcpu_id = crate::sched::get_vcpu_id();
    if vcpu_id >= PACKET_MAX_SHARDS {
        return;
    }
    let thread = crate::sched::current_thread_ptr();
    if thread.is_null() {
        return;
    }
    PACKET_LANES[vcpu_id]
        .softirq_thread
        .store(thread, Ordering::Release);
    PACKET_LANES[vcpu_id]
        .softirq_worker_state
        .store(PACKET_SOFTIRQ_WORKER_REGISTERED, Ordering::Release);
    profile_inc!(softirq_workers_created);

    loop {
        PACKET_LANES[vcpu_id]
            .softirq_parked
            .store(1, Ordering::Release);
        profile_inc!(softirq_worker_parks);
        crate::sched::park_packet_worker();
        PACKET_LANES[vcpu_id]
            .softirq_parked
            .store(0, Ordering::Release);

        loop {
            PACKET_LANES[vcpu_id]
                .softirq_last_run_tsc
                .store(crate::metrics::read_tsc_serialized(), Ordering::Release);
            let made_progress = run_packet_softirq(PacketSoftirqReason::Worker, vcpu_id);
            if made_progress {
                PACKET_LANES[vcpu_id]
                    .softirq_last_progress_tsc
                    .store(crate::metrics::read_tsc_serialized(), Ordering::Release);
                profile_inc!(softirq_worker_progress_runs);
            } else {
                profile_inc!(softirq_worker_no_progress_runs);
            }

            // A softirq uThread keeps ownership while real work remains, then
            // parks. This closes the coalesced-wake race where work can arrive
            // while BUSY=1 and would be lost if the worker clears BUSY and
            // parks without a final rescan. The synthetic app-miss external
            // wake is deliberately one-shot, so it cannot self-sustain
            // no-progress worker churn.
            let source_mask = packet_softirq_source_mask_for_lane(vcpu_id);
            packet_softirq_publish_recomputed_sources(vcpu_id, source_mask);
            if made_progress && source_mask != 0 {
                continue;
            }
            PACKET_LANES[vcpu_id]
                .softirq_busy
                .store(0, Ordering::Release);
            let rescan_mask = packet_softirq_source_mask_for_lane(vcpu_id)
                | PACKET_LANES[vcpu_id]
                    .softirq_pending_source_mask
                    .load(Ordering::Acquire);
            if packet_softirq_reacquire_after_busy_clear(vcpu_id, rescan_mask) {
                packet_softirq_publish_recomputed_sources(vcpu_id, rescan_mask);
                continue;
            }
            break;
        }
    }
}

fn packet_softirq_reacquire_after_busy_clear(vcpu_id: usize, rescan_mask: u64) -> bool {
    if vcpu_id >= PACKET_MAX_SHARDS || rescan_mask == 0 {
        return false;
    }
    PACKET_LANES[vcpu_id]
        .softirq_busy
        .compare_exchange(0, 1, Ordering::AcqRel, Ordering::Acquire)
        .is_ok()
}

pub(crate) fn run_packet_softirq(reason: PacketSoftirqReason, vcpu_id: usize) -> bool {
    let Some((runtime, assigned_lane_mask)) = packet_softirq_context(vcpu_id) else {
        return false;
    };
    let external_kick = packet_softirq_take_external_wake(vcpu_id);
    if assigned_lane_mask == 0 {
        if external_kick && vcpu_id < PACKET_MAX_SHARDS {
            PACKET_LANES[vcpu_id]
                .softirq_pending_source_mask
                .store(0, Ordering::Release);
        }
        profile_inc!(softirq_not_targeted_skips);
        return false;
    }
    if packet_lane_progress_available_assigned(assigned_lane_mask)
        && !packet_lane_active_assigned(assigned_lane_mask)
        && !packet_rx_pending_for_assigned(runtime, assigned_lane_mask)
        && !packet_due_timer_for_assigned(assigned_lane_mask)
        && !external_kick
        && packet_softirq_source_mask_for_assigned(runtime, assigned_lane_mask) == 0
    {
        profile_inc!(softirq_not_targeted_skips);
        return false;
    }
    profile_inc!(softirq_runs);
    match reason {
        PacketSoftirqReason::BeforeDequeue => profile_inc!(softirq_before_dequeue_runs),
        PacketSoftirqReason::ExternalIoBlocked => {
            profile_inc!(softirq_external_io_blocked_runs)
        }
        PacketSoftirqReason::BeforeYield => profile_inc!(softirq_before_yield_runs),
        PacketSoftirqReason::Idle => profile_inc!(softirq_idle_runs),
        PacketSoftirqReason::Worker => profile_inc!(softirq_worker_runs),
    }

    let mut made_progress = false;
    let mut stack_iterations = 0u64;
    let mut budget_exhausted = false;
    let mut lock_contended = false;
    let should_poll = observe_packet_progress_assigned(assigned_lane_mask) != 0
        || external_kick
        || packet_lane_active_assigned(assigned_lane_mask)
        || packet_rx_pending_for_assigned(runtime, assigned_lane_mask)
        || packet_due_timer_for_assigned(assigned_lane_mask);

    if should_poll {
        if let Some(outcome) = packet_poll_outcome_for_lane(vcpu_id) {
            made_progress |= outcome.made_progress;
            stack_iterations = stack_iterations.saturating_add(outcome.iterations);
            budget_exhausted |= outcome.budget_exhausted;
            lock_contended |= outcome.lock_contended;
        }
        observe_packet_progress_assigned(assigned_lane_mask);
    }

    profile_inc!(softirq_poll_iterations, stack_iterations);
    if budget_exhausted {
        profile_inc!(softirq_budget_exhausted);
        if matches!(reason, PacketSoftirqReason::Worker) {
            profile_inc!(softirq_worker_budget_exhausted);
        }
    }

    let still_due = if packet_lane_progress_available_assigned(assigned_lane_mask) {
        packet_due_timer_for_assigned(assigned_lane_mask)
    } else {
        has_due_timer()
    };
    if vcpu_id < 64
        && !lock_contended
        && packet_softirq_source_mask_for_assigned(runtime, assigned_lane_mask) == 0
        && !packet_rx_pending_for_assigned(runtime, assigned_lane_mask)
        && !still_due
    {
        PACKET_SOFTIRQ_ACTIVE_LANES.fetch_and(!assigned_lane_mask, Ordering::AcqRel);
    }
    made_progress
}

pub(crate) fn packet_idle_poll_before_yield(vcpu_id: usize, tsc_khz: u64) -> bool {
    if !packet_mode_active() {
        return false;
    }
    let budget_us = PACKET_IDLE_POLL_US_CONFIG.load(Ordering::Relaxed);
    if budget_us == 0 {
        return false;
    }

    profile_inc!(active_poll_calls);
    let budget_cycles = budget_us
        .saturating_mul(tsc_khz)
        .saturating_div(1_000)
        .max(1);
    let start = crate::metrics::read_tsc_serialized();
    let mut made_progress = false;
    let mut iterations = 0u64;

    loop {
        iterations = iterations.saturating_add(1);
        if packet_softirq_due_before_yield(vcpu_id) {
            let progressed = run_packet_softirq(PacketSoftirqReason::BeforeYield, vcpu_id);
            made_progress |= progressed;
            if progressed {
                profile_inc!(active_poll_progress_calls);
            }
        }

        if crate::metrics::read_tsc_serialized().saturating_sub(start) >= budget_cycles {
            if packet_softirq_due_before_yield(vcpu_id) {
                profile_inc!(active_poll_budget_exhausted);
            }
            break;
        }
        if !packet_softirq_due_before_yield(vcpu_id) {
            core::hint::spin_loop();
        }
    }

    profile_inc!(active_poll_iterations, iterations);
    if !packet_softirq_due_before_yield(vcpu_id) {
        profile_inc!(active_poll_interest_cleared);
    }
    made_progress
}

pub(crate) fn packet_resident_hold_before_yield(vcpu_id: usize, tsc_khz: u64) -> bool {
    if !packet_mode_active() {
        return false;
    }
    let hold_us = PACKET_RESIDENT_HOLD_US_CONFIG.load(Ordering::Relaxed);
    if hold_us == 0 {
        return false;
    }
    let hold_cycles = hold_us.saturating_mul(tsc_khz).saturating_div(1_000);
    if hold_cycles == 0 {
        return false;
    }

    let mut last_progress = 0u64;
    for lane in &PACKET_LANES {
        last_progress = last_progress.max(lane.recent_progress_tsc.load(Ordering::Acquire));
    }
    if last_progress == 0 {
        return false;
    }
    let hold = &PACKET_RESIDENT_HOLD;
    let now = crate::metrics::read_tsc_serialized();
    if now.saturating_sub(last_progress) > hold_cycles {
        hold.owner.store(usize::MAX, Ordering::Release);
        hold.owner_tsc.store(0, Ordering::Release);
        return false;
    }

    loop {
        let owner = hold.owner.load(Ordering::Acquire);
        let owner_tsc = hold.owner_tsc.load(Ordering::Acquire);
        if owner == vcpu_id {
            hold.owner_tsc.store(now, Ordering::Release);
            return true;
        }
        if owner != usize::MAX && now.saturating_sub(owner_tsc) <= hold_cycles {
            return false;
        }
        if hold
            .owner
            .compare_exchange(owner, vcpu_id, Ordering::AcqRel, Ordering::Acquire)
            .is_ok()
        {
            hold.owner_tsc.store(now, Ordering::Release);
            return true;
        }
    }
}

pub(crate) fn has_due_timer() -> bool {
    if !packet_mode_active() {
        return false;
    }
    crate::packet_timer_deadline::has_due_deadline()
}

fn configured_packet_lane_count() -> usize {
    let configured_vcpus = crate::fluxos::runtime::configured_vcpus().max(1);
    packet_default_lane_count(configured_vcpus)
        .min(PACKET_MAX_SHARDS)
        .min(configured_vcpus)
}

fn assert_host_net_region_size(packet_lane_count: usize, packet_buf_size: u32) {
    let required = hyperflux_common::net_region_size_for_lanes_and_buf_size(
        packet_lane_count as u16,
        packet_buf_size,
    );
    let actual = NET_SIZE.load(Ordering::Acquire);
    require_host_net(actual >= required);
}

#[cold]
#[inline(never)]
fn invalid_host_net_region() -> ! {
    panic!("invalid host-initialized net region")
}

#[inline]
fn require_host_net(condition: bool) {
    if !condition {
        invalid_host_net_region();
    }
}

fn assert_host_region_header(
    header: NetRegionHeader,
    mode: NetMode,
    packet_lane_count: usize,
    packet_buf_size: u32,
) {
    let expected = NetRegionHeader::new_with_mode_lanes_and_packet_buf_size(
        mode,
        packet_lane_count as u16,
        packet_buf_size,
    );
    require_host_net(header.abi_version == NET_ABI_VERSION);
    require_host_net(header.flags == expected.flags);
    require_host_net(header.mode == expected.mode);
    require_host_net(header.packet_arena_offset == expected.packet_arena_offset);
    require_host_net(header.packet_buf_size == expected.packet_buf_size);
    require_host_net(header.packet_slot_count == expected.packet_slot_count);
    require_host_net(header.tx_packet_slots == expected.tx_packet_slots);
    require_host_net(header.rx_packet_slots == expected.rx_packet_slots);
    require_host_net(header.tx_activity_offset == expected.tx_activity_offset);
    require_host_net(header.packet_lane_count == expected.packet_lane_count);
    require_host_net(header.packet_lane_ring_len == expected.packet_lane_ring_len);
    require_host_net(header.packet_lane_table_offset == expected.packet_lane_table_offset);
    require_host_net(header.packet_lane_entry_size == expected.packet_lane_entry_size);
}

fn assert_clean_queue_header(header: NetQueueHeader, expected_size: u32, name: &str) {
    let _ = name;
    require_host_net(header.head == 0);
    require_host_net(header.tail == 0);
    require_host_net(header.size == expected_size);
    require_host_net(header.flags == 0);
}

fn assert_host_rx_queue_header(header: NetQueueHeader, expected_size: u32) {
    // The host owns RX publication and may enqueue packets before guest boot.
    // Preserve its bounded producer cursor. The guest has not consumed any
    // descriptor yet, so its tail must still be at the initial position.
    require_host_net(header.head < expected_size);
    require_host_net(header.tail == 0);
    require_host_net(header.size == expected_size);
    require_host_net(header.flags == 0);
}

fn assert_host_tx_activity() {
    let activity = unsafe { ptr::read_volatile(tx_activity_ptr()) };
    require_host_net(activity.abi_version == NET_ABI_VERSION);
    require_host_net(activity.lane_mask == 0);
}

fn assert_host_packet_lanes(packet_lane_count: usize) {
    for lane in 0..packet_lane_count {
        let expected = NetPacketLane::new_with_lane_count(lane as u16, packet_lane_count as u16);
        let meta = unsafe { ptr::read_volatile(packet_lane_ptr(lane)) };
        require_host_net(meta == expected);
        let tx_ring = unsafe { ptr::read_volatile(packet_lane_tx_ring_header(meta)) };
        assert_clean_queue_header(tx_ring, meta.ring_len, "host Packet tx ring");
        let rx_ring = unsafe { ptr::read_volatile(packet_lane_rx_ring_header(meta)) };
        assert_host_rx_queue_header(rx_ring, meta.ring_len);
        if NET_PACKET_RX_DECOUPLED_BUFFER_RELEASE {
            let rx_release_bitmap =
                unsafe { ptr::read_volatile(packet_lane_rx_release_bitmap(meta)) };
            require_host_net(rx_release_bitmap.words.iter().all(|word| *word == 0));
        }
        if meta.tx_release_ring_len != 0 {
            let tx_release_bitmap =
                unsafe { ptr::read_volatile(packet_lane_tx_release_bitmap(meta)) };
            require_host_net(tx_release_bitmap.words.iter().all(|word| *word == 0));
        }
    }
}

fn packet_config_from_host_region() -> (NetMode, Option<PacketNetConfig>) {
    let header = unsafe { ptr::read_volatile(region_header()) };
    let mode = match header.mode {
        value if value == NetMode::Disabled as u8 => NetMode::Disabled,
        value if value == NetMode::Packet as u8 => NetMode::Packet,
        _ => invalid_host_net_region(),
    };

    match mode {
        NetMode::Packet => {
            let packet_lane_count = configured_packet_lane_count();
            let config = unsafe { ptr::read_volatile(device_config_ptr()) };
            require_host_net(config.mode() == NetMode::Packet);
            require_host_net(config.mtu != 0);
            let packet_buf_size = packet_buf_size_for_mtu(config.mtu);
            assert_host_net_region_size(packet_lane_count, packet_buf_size);
            assert_host_region_header(header, NetMode::Packet, packet_lane_count, packet_buf_size);
            unsafe {
                require_host_net(
                    ptr::read_volatile(&(*device_status_ptr()).abi_version) == NET_ABI_VERSION,
                );
                require_host_net(
                    NetDeviceState::from(ptr::read_volatile(&(*device_status_ptr()).state))
                        == NetDeviceState::LinkUp,
                );
                require_host_net(ptr::read_volatile(&(*device_status_ptr()).mtu) == config.mtu);
                require_host_net(
                    ptr::read_volatile(&(*wake_interest_ptr()).abi_version) == NET_ABI_VERSION,
                );
                require_host_net(
                    ptr::read_volatile(&(*device_profile_ptr()).abi_version) == NET_ABI_VERSION,
                );
            }
            assert_host_tx_activity();
            assert_host_packet_lanes(packet_lane_count);
            (
                NetMode::Packet,
                Some(PacketNetConfig {
                    mac: config.mac,
                    ipv4: config.ipv4,
                    netmask: config.netmask,
                    gateway: config.gateway,
                    mtu: config.mtu,
                    packet_buf_size: packet_buf_size as usize,
                    shard_count: packet_lane_count,
                }),
            )
        }
        NetMode::Disabled => {
            let packet_buf_size = packet_buf_size_for_mtu(NET_DEFAULT_MTU);
            assert_host_net_region_size(1, packet_buf_size);
            assert_host_region_header(header, NetMode::Disabled, 1, packet_buf_size);
            let config = unsafe { ptr::read_volatile(device_config_ptr()) };
            require_host_net(config == NetDeviceConfig::disabled());
            unsafe {
                require_host_net(
                    ptr::read_volatile(&(*device_status_ptr()).abi_version) == NET_ABI_VERSION,
                );
                require_host_net(
                    NetDeviceState::from(ptr::read_volatile(&(*device_status_ptr()).state))
                        == NetDeviceState::Down,
                );
            }
            (NetMode::Disabled, None)
        }
    }
}

fn init_packet_lane_headers(packet_lane_count: usize) {
    unsafe {
        for lane in 0..packet_lane_count {
            let meta = NetPacketLane::new_with_lane_count(lane as u16, packet_lane_count as u16);
            ptr::write_volatile(packet_lane_ptr(lane), meta);
            ptr::write_volatile(
                packet_lane_tx_ring_header(meta),
                NetQueueHeader::new(meta.ring_len),
            );
            ptr::write_volatile(
                packet_lane_rx_ring_header(meta),
                NetQueueHeader::new(meta.ring_len),
            );
            if NET_PACKET_RX_DECOUPLED_BUFFER_RELEASE {
                ptr::write_volatile(
                    packet_lane_rx_release_bitmap(meta),
                    NetPacketRxReleaseBitmap::new(),
                );
            }
        }
    }
}

fn init_net_region_from_guest(mode: NetMode, packet_config: Option<PacketNetConfig>) {
    let packet_lane_count = packet_config
        .map(|config| config.shard_count)
        .unwrap_or(1)
        .clamp(1, NET_PACKET_MAX_LANES as usize);
    unsafe {
        let header = region_header();
        ptr::write_volatile(
            header,
            NetRegionHeader::new_with_mode_lanes_and_packet_buf_size(
                mode,
                packet_lane_count as u16,
                packet_config
                    .map(|config| config.packet_buf_size as u32)
                    .unwrap_or_else(|| packet_buf_size_for_mtu(NET_DEFAULT_MTU)),
            ),
        );
        assert_eq!(
            ptr::read_volatile(&(*header).abi_version),
            NET_ABI_VERSION,
            "host/guest net ABI mismatch"
        );
        if let Some(config) = packet_config {
            ptr::write_volatile(
                device_config_ptr(),
                NetDeviceConfig::packet(
                    config.mac,
                    config.ipv4,
                    config.netmask,
                    config.gateway,
                    config.mtu,
                ),
            );
            ptr::write_volatile(
                device_status_ptr(),
                NetDeviceStatus::new(NetDeviceState::LinkUp, config.mtu),
            );
        } else {
            ptr::write_volatile(device_config_ptr(), NetDeviceConfig::disabled());
            ptr::write_volatile(
                device_status_ptr(),
                NetDeviceStatus::new(NetDeviceState::Down, NET_DEFAULT_MTU),
            );
        }
        ptr::write_volatile(wake_interest_ptr(), NetWakeInterest::new());
        ptr::write_volatile(tx_activity_ptr(), NetPacketTxActivity::new());
        ptr::write_volatile(device_profile_ptr(), NetDeviceProfile::new());
    }

    init_packet_lane_headers(packet_lane_count);
}

/// Initialize the guest networking region.
pub fn init_net(base: u64, size: u64, host_initialized: bool) {
    NET_BASE.store(base, Ordering::Release);
    NET_SIZE.store(size, Ordering::Release);
    let (mode, packet_config) = if host_initialized {
        packet_config_from_host_region()
    } else {
        let packet_config = packet_config_from_boot_env();
        let mode = if packet_config.is_some() {
            NetMode::Packet
        } else {
            NetMode::Disabled
        };
        (mode, packet_config)
    };
    PACKET_PROFILE_ENABLED.store(packet_profile_from_boot_env() as u8, Ordering::Release);
    PACKET_RETRANSMIT_TRACE_LIMIT.store(
        packet_retransmit_trace_limit_from_boot_env(),
        Ordering::Release,
    );
    PACKET_RETRANSMIT_TRACE_COUNT.store(0, Ordering::Release);
    PACKET_SOFTIRQ_WORKERS_ENABLED.store(
        packet_softirq_workers_from_boot_env() as u8,
        Ordering::Release,
    );
    PACKET_APP_MISS_KICKS_ENABLED.store(
        packet_app_miss_kicks_from_boot_env() as u8,
        Ordering::Release,
    );
    PACKET_IDLE_POLL_US_CONFIG.store(packet_idle_poll_us_from_boot_env(), Ordering::Release);
    PACKET_RESIDENT_HOLD_US_CONFIG
        .store(packet_resident_hold_us_from_boot_env(), Ordering::Release);
    let hold = &PACKET_RESIDENT_HOLD;
    hold.owner.store(usize::MAX, Ordering::Release);
    hold.owner_tsc.store(0, Ordering::Release);
    NET_MODE.store(mode as u8, Ordering::Release);

    if !host_initialized {
        init_net_region_from_guest(mode, packet_config);
    }

    let mut packet_guard = PACKET_RUNTIME.lock();
    *packet_guard = packet_config.map(PacketRuntime::new);
    let packet_ptr = packet_guard
        .as_mut()
        .map(|runtime| runtime as *mut PacketRuntime)
        .unwrap_or(ptr::null_mut());
    PACKET_RUNTIME_PTR.store(packet_ptr, Ordering::Release);
    PACKET_SOFTIRQ_ACTIVE_LANES.store(0, Ordering::Release);
    PACKET_RX_DISPATCH_OWNER.store(0, Ordering::Release);
    for lane in PACKET_LANES.iter() {
        lane.timer_deadline.store(0, Ordering::Release);
        lane.ingress_queued.store(0, Ordering::Release);
        lane.tx_full.store(0, Ordering::Release);
        lane.tx_refused.store(0, Ordering::Release);
        for word in &lane.tx_retained {
            word.store(0, Ordering::Release);
        }
        lane.tx_retained_cursor.store(0, Ordering::Release);
        lane.progress_rx_seq_seen.store(0, Ordering::Release);
        lane.progress_tx_space_seq_seen.store(0, Ordering::Release);
        lane.progress_timer_seq_seen.store(0, Ordering::Release);
    }
    if !packet_mode_active() {
        crate::packet_timer_deadline::clear();
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use alloc::vec;
    use core::sync::atomic::AtomicBool;

    static NET_TEST_LOCK: AtomicBool = AtomicBool::new(false);

    struct NetTestLockGuard;

    impl Drop for NetTestLockGuard {
        fn drop(&mut self) {
            NET_TEST_LOCK.store(false, Ordering::Release);
        }
    }

    fn lock_net_test_region() -> NetTestLockGuard {
        while NET_TEST_LOCK
            .compare_exchange(false, true, Ordering::Acquire, Ordering::Relaxed)
            .is_err()
        {
            core::hint::spin_loop();
        }
        NetTestLockGuard
    }

    #[test]
    fn packet_softirq_worker_reacquires_late_pending_source() {
        let _guard = lock_net_test_region();
        let lane = 0;
        PACKET_LANES[lane].softirq_busy.store(0, Ordering::Release);

        assert!(packet_softirq_reacquire_after_busy_clear(
            lane,
            RUNTIME_PROGRESS_SOURCE_PACKET_RX
        ));
        assert_eq!(PACKET_LANES[lane].softirq_busy.load(Ordering::Acquire), 1);

        PACKET_LANES[lane].softirq_busy.store(0, Ordering::Release);
        assert!(!packet_softirq_reacquire_after_busy_clear(lane, 0));
        assert_eq!(PACKET_LANES[lane].softirq_busy.load(Ordering::Acquire), 0);

        PACKET_LANES[lane].softirq_busy.store(1, Ordering::Release);
        assert!(!packet_softirq_reacquire_after_busy_clear(
            lane,
            RUNTIME_PROGRESS_SOURCE_PACKET_RX
        ));
        assert_eq!(PACKET_LANES[lane].softirq_busy.load(Ordering::Acquire), 1);
        PACKET_LANES[lane].softirq_busy.store(0, Ordering::Release);
    }

    #[derive(Clone, Copy)]
    #[repr(align(64))]
    #[allow(dead_code)]
    struct AlignedNetBlock([u8; 64]);

    struct TestPercpuGuard {
        previous: *mut crate::percpu::PerVcpu,
    }

    impl Drop for TestPercpuGuard {
        fn drop(&mut self) {
            unsafe {
                crate::percpu::set_percpu(self.previous);
            }
        }
    }

    fn install_test_percpu(percpu: &mut crate::percpu::PerVcpu) -> TestPercpuGuard {
        let previous = crate::percpu::rdgsbase();
        percpu.self_ptr = percpu as *mut crate::percpu::PerVcpu;
        unsafe {
            crate::percpu::set_percpu(percpu);
        }
        TestPercpuGuard { previous }
    }

    struct PacketProfileGuard {
        previous: u8,
    }

    impl PacketProfileGuard {
        fn enabled() -> Self {
            let previous = PACKET_PROFILE_ENABLED.swap(1, Ordering::AcqRel);
            Self { previous }
        }
    }

    impl Drop for PacketProfileGuard {
        fn drop(&mut self) {
            PACKET_PROFILE_ENABLED.store(self.previous, Ordering::Release);
        }
    }

    struct NetTestRegionReset;

    impl Drop for NetTestRegionReset {
        fn drop(&mut self) {
            NET_BASE.store(0, Ordering::Release);
            NET_SIZE.store(0, Ordering::Release);
            NET_MODE.store(NetMode::Disabled as u8, Ordering::Release);
            PACKET_RUNTIME_PTR.store(ptr::null_mut(), Ordering::Release);
            crate::thread::set_runtime_configured_vcpus(0);
        }
    }

    fn test_packet_config(shard_count: usize) -> PacketNetConfig {
        PacketNetConfig {
            mac: [0x02, 0x00, 0x00, 0x00, 0x77, shard_count as u8],
            ipv4: u32::from_be_bytes([10, 77, 0, shard_count as u8]),
            netmask: u32::from_be_bytes([255, 255, 255, 0]),
            gateway: u32::from_be_bytes([10, 77, 0, 1]),
            mtu: 1460,
            packet_buf_size: packet_buf_size_for_mtu(1460) as usize,
            shard_count,
        }
    }

    fn test_jumbo_packet_config(shard_count: usize) -> PacketNetConfig {
        let mut config = test_packet_config(shard_count);
        config.mtu = 9000;
        config.packet_buf_size = packet_buf_size_for_mtu(config.mtu) as usize;
        config
    }

    fn write_host_initialized_packet_region(lane_count: u16, config: PacketNetConfig) {
        unsafe {
            ptr::write_volatile(
                region_header(),
                NetRegionHeader::new_with_mode_lanes_and_packet_buf_size(
                    NetMode::Packet,
                    lane_count,
                    config.packet_buf_size as u32,
                ),
            );
            ptr::write_volatile(
                device_config_ptr(),
                NetDeviceConfig::packet(
                    config.mac,
                    config.ipv4,
                    config.netmask,
                    config.gateway,
                    config.mtu,
                ),
            );
            ptr::write_volatile(
                device_status_ptr(),
                NetDeviceStatus::new(NetDeviceState::LinkUp, config.mtu),
            );
            ptr::write_volatile(wake_interest_ptr(), NetWakeInterest::new());
            ptr::write_volatile(tx_activity_ptr(), NetPacketTxActivity::new());
            ptr::write_volatile(device_profile_ptr(), NetDeviceProfile::new());
            for lane in 0..lane_count as usize {
                let meta = NetPacketLane::new_with_lane_count(lane as u16, lane_count);
                ptr::write_volatile(packet_lane_ptr(lane), meta);
                ptr::write_volatile(
                    packet_lane_tx_ring_header(meta),
                    NetQueueHeader::new(meta.ring_len),
                );
                ptr::write_volatile(
                    packet_lane_rx_ring_header(meta),
                    NetQueueHeader::new(meta.ring_len),
                );
                if NET_PACKET_RX_DECOUPLED_BUFFER_RELEASE {
                    ptr::write_volatile(
                        packet_lane_rx_release_bitmap(meta),
                        NetPacketRxReleaseBitmap::new(),
                    );
                }
                if meta.tx_release_ring_len != 0 {
                    ptr::write_volatile(
                        packet_lane_tx_release_bitmap(meta),
                        NetPacketTxReleaseBitmap::new(),
                    );
                }
            }
        }
    }

    fn with_host_initialized_packet_test_region_config(
        lane_count: u16,
        configured_vcpus: usize,
        config: PacketNetConfig,
        f: impl FnOnce(u64, u64, PacketNetConfig),
    ) {
        let _guard = lock_net_test_region();
        let size = hyperflux_common::net_region_size_for_lanes_and_buf_size(
            lane_count,
            config.packet_buf_size as u32,
        ) as usize;
        let blocks = size.div_ceil(core::mem::size_of::<AlignedNetBlock>());
        let mut mem = vec![AlignedNetBlock([0u8; 64]); blocks];
        NET_BASE.store(mem.as_mut_ptr() as *mut u8 as u64, Ordering::Release);
        NET_SIZE.store(size as u64, Ordering::Release);
        crate::thread::set_runtime_configured_vcpus(configured_vcpus);
        let _reset = NetTestRegionReset;

        write_host_initialized_packet_region(lane_count, config);

        f(mem.as_mut_ptr() as *mut u8 as u64, size as u64, config);
    }

    fn with_host_initialized_packet_test_region(
        lane_count: u16,
        configured_vcpus: usize,
        f: impl FnOnce(u64, u64, PacketNetConfig),
    ) {
        let config = test_packet_config(lane_count as usize);
        with_host_initialized_packet_test_region_config(lane_count, configured_vcpus, config, f);
    }

    fn with_packet_test_region(lane_count: u16, f: impl FnOnce()) {
        let _guard = lock_net_test_region();
        let size = hyperflux_common::net_region_size_for_lanes(lane_count) as usize;
        let blocks = size.div_ceil(core::mem::size_of::<AlignedNetBlock>());
        let mut mem = vec![AlignedNetBlock([0u8; 64]); blocks];
        NET_BASE.store(mem.as_mut_ptr() as *mut u8 as u64, Ordering::Release);
        NET_SIZE.store(size as u64, Ordering::Release);
        let _reset = NetTestRegionReset;

        unsafe {
            ptr::write_volatile(
                region_header(),
                NetRegionHeader::new_with_mode_and_packet_lanes(NetMode::Packet, lane_count),
            );
            for lane in 0..lane_count as usize {
                let meta = NetPacketLane::new_with_lane_count(lane as u16, lane_count);
                ptr::write_volatile(packet_lane_ptr(lane), meta);
                ptr::write_volatile(
                    packet_lane_rx_ring_header(meta),
                    NetQueueHeader::new(meta.ring_len),
                );
                if NET_PACKET_RX_DECOUPLED_BUFFER_RELEASE {
                    ptr::write_volatile(
                        packet_lane_rx_release_bitmap(meta),
                        NetPacketRxReleaseBitmap::new(),
                    );
                }
            }
        }

        f();
    }

    #[test]
    fn init_net_uses_host_published_packet_device_config() {
        with_host_initialized_packet_test_region(4, 4, |base, size, config| {
            init_net(base, size, true);

            assert_eq!(active_net_mode(), NetMode::Packet);
            let runtime_guard = PACKET_RUNTIME.lock();
            let runtime = runtime_guard.as_ref().expect("Packet runtime");
            assert_eq!(runtime.shard_count, 4);
            assert_eq!(runtime.config.mac, config.mac);
            assert_eq!(runtime.config.ipv4, config.ipv4);
            assert_eq!(runtime.config.netmask, config.netmask);
            assert_eq!(runtime.config.gateway, config.gateway);
            assert_eq!(runtime.config.mtu, config.mtu);
        });
    }

    #[test]
    fn host_initialized_packet_init_preserves_early_rx_frame() {
        with_host_initialized_packet_test_region(1, 1, |base, size, _config| {
            let meta = unsafe { ptr::read_volatile(packet_lane_ptr(0)) };
            let ring = packet_lane_rx_ring_header(meta);
            let payload = [0xde, 0xad, 0xbe, 0xef, 0x42];
            // The host may publish ingress after preparing the region but
            // before the guest reaches network initialization.
            unsafe {
                ptr::copy_nonoverlapping(
                    payload.as_ptr(),
                    packet_buf_ptr(meta.rx_packet_base_idx),
                    payload.len(),
                );
                ptr::write_volatile(
                    packet_lane_rx_packet_desc_slot(meta, 0),
                    NetPacketDesc {
                        buf_idx: meta.rx_packet_base_idx,
                        len: payload.len() as u16,
                        queue_id: 0,
                        ..NetPacketDesc::empty()
                    },
                );
                atomic::fence(Ordering::Release);
                ptr::write_volatile(&mut (*ring).head, 1);
            }

            init_net(base, size, true);

            assert_eq!(unsafe { ptr::read_volatile(&(*ring).head) }, 1);
            assert_eq!(unsafe { ptr::read_volatile(&(*ring).tail) }, 0);
            let owner = PacketRxLaneOwner::new(0);
            let frame = match owner.try_pop_frame() {
                PacketRxPoll::Frame(frame) => frame,
                _ => panic!("early RX frame must survive initialization"),
            };
            assert_eq!(frame.data.as_slice(), &payload);
            assert_eq!(unsafe { ptr::read_volatile(&(*ring).tail) }, 1);
            assert!(matches!(owner.try_pop_frame(), PacketRxPoll::Empty));
        });
    }

    #[test]
    #[should_panic(expected = "invalid host-initialized net region")]
    fn host_initialized_packet_init_rejects_out_of_range_rx_head() {
        with_host_initialized_packet_test_region(1, 1, |base, size, _config| {
            let meta = unsafe { ptr::read_volatile(packet_lane_ptr(0)) };
            let ring = packet_lane_rx_ring_header(meta);
            unsafe {
                ptr::write_volatile(&mut (*ring).head, meta.ring_len);
            }
            init_net(base, size, true);
        });
    }

    #[test]
    #[should_panic(expected = "invalid host-initialized net region")]
    fn host_initialized_packet_init_rejects_nonzero_rx_tail() {
        with_host_initialized_packet_test_region(1, 1, |base, size, _config| {
            let meta = unsafe { ptr::read_volatile(packet_lane_ptr(0)) };
            let ring = packet_lane_rx_ring_header(meta);
            unsafe {
                ptr::write_volatile(&mut (*ring).tail, 1);
            }
            init_net(base, size, true);
        });
    }

    #[test]
    #[should_panic(expected = "invalid host-initialized net region")]
    fn host_initialized_packet_init_rejects_wrong_rx_capacity() {
        with_host_initialized_packet_test_region(1, 1, |base, size, _config| {
            let meta = unsafe { ptr::read_volatile(packet_lane_ptr(0)) };
            let ring = packet_lane_rx_ring_header(meta);
            unsafe {
                ptr::write_volatile(&mut (*ring).size, meta.ring_len / 2);
            }
            init_net(base, size, true);
        });
    }

    #[test]
    #[should_panic(expected = "invalid host-initialized net region")]
    fn host_initialized_packet_init_rejects_unknown_rx_flags() {
        with_host_initialized_packet_test_region(1, 1, |base, size, _config| {
            let meta = unsafe { ptr::read_volatile(packet_lane_ptr(0)) };
            let ring = packet_lane_rx_ring_header(meta);
            unsafe {
                ptr::write_volatile(&mut (*ring).flags, 1);
            }
            init_net(base, size, true);
        });
    }

    #[test]
    #[should_panic(expected = "invalid host-initialized net region")]
    fn host_initialized_packet_init_rejects_nonzero_tx_head() {
        with_host_initialized_packet_test_region(1, 1, |base, size, _config| {
            let meta = unsafe { ptr::read_volatile(packet_lane_ptr(0)) };
            let ring = packet_lane_tx_ring_header(meta);
            unsafe {
                ptr::write_volatile(&mut (*ring).head, 1);
            }
            init_net(base, size, true);
        });
    }

    #[test]
    fn init_net_accepts_host_published_jumbo_packet_device_config() {
        let config = test_jumbo_packet_config(2);
        with_host_initialized_packet_test_region_config(2, 2, config, |base, size, _config| {
            init_net(base, size, true);

            assert_eq!(active_net_mode(), NetMode::Packet);
            let runtime_guard = PACKET_RUNTIME.lock();
            let runtime = runtime_guard.as_ref().expect("Packet runtime");
            assert_eq!(runtime.shard_count, 2);
            assert_eq!(runtime.config.mtu, 9000);
            assert_eq!(
                runtime.config.packet_buf_size,
                packet_buf_size_for_mtu(9000) as usize
            );
            assert!(
                runtime.config.packet_buf_size > packet_buf_size_for_mtu(NET_DEFAULT_MTU) as usize
            );
        });
    }

    #[test]
    #[should_panic]
    fn host_initialized_packet_init_rejects_lane_count_mismatch() {
        with_host_initialized_packet_test_region(1, 2, |base, size, _config| {
            init_net(base, size, true);
        });
    }

    // The acceptor scans every shard and can take a connection after the
    // stack queued it but before this shard signalled it. The signal then finds
    // an empty queue, and the shard's next completion must still wake the
    // acceptor.
    #[test]
    fn every_listener_completion_signals() {
        with_packet_test_region(1, || {
            let shard = PacketShard::new(
                PacketNetConfig {
                    mac: [0x02, 0, 0, 0, 0, 2],
                    ipv4: u32::from_be_bytes([10, 0, 0, 2]),
                    netmask: 0xffff_ff00,
                    gateway: 0,
                    mtu: 1500,
                    packet_buf_size: packet_buf_size_from_header(),
                    shard_count: 1,
                },
                0,
                1,
                false,
            );
            let listener_id = shard
                .listen(80, 4, Arc::new(PacketListenerWaiters::new()))
                .expect("listen");
            for _ in 0..2 {
                let mut signals = PacketDeferredSignals::default();
                shard.signal_tcp_progress(
                    TcpProgress {
                        listener_id: Some(listener_id),
                        accept_ready: true,
                        ..TcpProgress::default()
                    },
                    &mut signals,
                );

                assert!(
                    signals
                        .signals
                        .iter()
                        .any(|signal| matches!(signal, PacketDeferredSignal::ListenerAccept(_)))
                );
            }
        });
    }

    /// A shard of lane 0 with accepted connections that can send.
    pub(super) fn with_sending_streams(
        lane_count: u16,
        stream_count: usize,
        f: impl FnOnce(&PacketShard, &[PacketStreamHandle]),
    ) {
        struct LaneReset;
        impl Drop for LaneReset {
            fn drop(&mut self) {
                let lane = &PACKET_LANES[0];
                lane.tx_full.store(0, Ordering::Release);
                lane.tx_refused.store(0, Ordering::Release);
                for word in &lane.tx_retained {
                    word.store(0, Ordering::Release);
                }
            }
        }

        with_host_initialized_packet_test_region(lane_count, 1, |_, _, _| {
            let mut percpu = crate::percpu::PerVcpu::new(0);
            // Time passes so slowly that no retransmission timer expires.
            percpu.scheduler.tsc_khz = 3_000_000_000;
            let _percpu_guard = install_test_percpu(&mut percpu);
            NET_MODE.store(NetMode::Packet as u8, Ordering::Release);
            drop(LaneReset);
            let _lane_reset = LaneReset;

            let config = PacketNetConfig {
                mac: [0x02, 0, 0, 0, 0, 2],
                ipv4: u32::from_be_bytes([10, 0, 0, 2]),
                netmask: 0xffff_ff00,
                gateway: 0,
                mtu: 1500,
                packet_buf_size: packet_buf_size_from_header(),
                shard_count: 1,
            };
            let shard = PacketShard::new(config, 0, 1, false);
            let listener = shard
                .listen(80, stream_count, Arc::new(PacketListenerWaiters::new()))
                .expect("listen");
            let streams: Vec<_> = (0..stream_count)
                .map(|index| {
                    let from_client = |ack, flags| {
                        let seq = if flags == 0x02 { 1000 } else { 1001 };
                        let mut frame = tcp_ipv4_data_test_frame(seq, ack, flags, &[]);
                        frame[34..36].copy_from_slice(&(2000 + index as u16).to_be_bytes());
                        frame
                    };
                    assert!(shard.stack.process_frame(&from_client(0, 0x02), 10));
                    let syn_ack = shard
                        .stack
                        .pop_pending_tx_frame_for_test()
                        .expect("SYN/ACK");
                    let server_isn = u32::from_be_bytes(syn_ack[38..42].try_into().unwrap());
                    assert!(
                        shard
                            .stack
                            .process_frame(&from_client(server_isn + 1, 0x10), 20)
                    );
                    let (id, conn) = shard
                        .stack
                        .try_accept(listener)
                        .expect("accept")
                        .expect("accepted connection");
                    shard.register_stream(id, conn).expect("register");
                    let (waiters, conn) = shard.stream_endpoint(id).expect("endpoint");
                    PacketStreamHandle {
                        stream_id: id,
                        shard_id: 0,
                        local_id: id,
                        waiters,
                        conn,
                    }
                })
                .collect();
            f(&shard, &streams);
        });
    }

    pub(super) fn try_send_byte(shard: &PacketShard, stream: &PacketStreamHandle) -> Option<usize> {
        shard
            .try_send(stream, b"x", &mut PacketDeferredSignals::default())
            .expect("send")
    }

    fn wakes_senders_of(signals: &PacketDeferredSignals, stream: &PacketStreamHandle) -> bool {
        signals.signals.iter().any(|signal| {
            matches!(signal, PacketDeferredSignal::StreamTx(waiters)
                if Arc::ptr_eq(waiters, &stream.waiters))
        })
    }

    /// Whether the host knows that lane 0 waits, that its ring was full, and that it turned
    /// senders away.
    fn tx_interest() -> (u32, u64, u64) {
        let interest = unsafe { ptr::read_volatile(wake_interest_ptr()) };
        (
            interest.tx_waiters,
            interest.tx_full_lanes,
            interest.tx_refused_lanes,
        )
    }

    /// Does what the host does after it has sent all frames of lane 0.
    pub(super) fn drain_tx_ring_as_host() {
        let ring = packet_lane_tx_ring_header(packet_lane_meta(0).expect("lane metadata"));
        unsafe {
            let head = ptr::read_volatile(&(*ring).head);
            ptr::write_volatile(&mut (*ring).tail, head);
        }
    }

    #[test]
    fn a_full_ring_wakes_the_senders_it_turned_away() {
        with_sending_streams(1, 2, |shard, streams| {
            while try_send_byte(shard, &streams[0]).is_some() {}
            assert_eq!(try_send_byte(shard, &streams[1]), None);
            for stream in streams {
                // Only the lane is in the way, so a sender has to wait for it.
                let ready = shard.stream_ready_for_handle(&stream.conn).unwrap();
                assert!(ready.tx);
                assert!(shard.waits_for_tx_lane(stream.local_id));
            }
            assert!(packet_lane_wants_tx_space(0));
            assert_eq!(tx_interest(), (1, 1, 1));
            let signals = shard.poll_report().signals;
            assert!(!streams.iter().any(|s| wakes_senders_of(&signals, s)));

            drain_tx_ring_as_host();
            let signals = shard.poll_report().signals;
            for stream in streams {
                assert!(wakes_senders_of(&signals, stream));
                assert!(!shard.waits_for_tx_lane(stream.local_id));
            }
            assert!(!packet_lane_wants_tx_space(0));
            assert_eq!(tx_interest(), (0, 0, 0));
            assert_eq!(try_send_byte(shard, &streams[1]), Some(1));
        });
    }

    #[test]
    fn an_ack_wakes_senders_of_other_connections_that_need_its_slots() {
        with_sending_streams(1, 2, |shard, streams| {
            let mut sent = 0;
            while try_send_byte(shard, &streams[0]).is_some() {
                drain_tx_ring_as_host();
                sent += 1;
            }
            assert_eq!(try_send_byte(shard, &streams[1]), None);
            let signals = shard.poll_report().signals;
            assert!(!wakes_senders_of(&signals, &streams[1]));
            assert!(shard.waits_for_tx_lane(streams[1].local_id));
            // The ring is empty, so an interrupt for free space would not help.
            assert_eq!(tx_interest(), (1, 0, 1));

            let first_seq = {
                let meta = packet_lane_meta(0).unwrap();
                let desc = unsafe { ptr::read_volatile(packet_lane_tx_packet_desc_slot(meta, 0)) };
                let frame = unsafe {
                    core::slice::from_raw_parts(packet_buf_ptr(desc.buf_idx), desc.len as usize)
                };
                u32::from_be_bytes(frame[38..42].try_into().unwrap())
            };
            let mut ack = tcp_ipv4_data_test_frame(1001, first_seq + sent, 0x10, &[]);
            ack[34..36].copy_from_slice(&2000u16.to_be_bytes());
            assert!(shard.stack.process_frame(&ack, packet_now_us()));
            let signals = shard.poll_report().signals;
            assert!(wakes_senders_of(&signals, &streams[1]));
            assert_eq!(tx_interest(), (0, 0, 0));
            assert_eq!(try_send_byte(shard, &streams[1]), Some(1));
        });
    }

    /// Otherwise the host would go on waking the VM for room that nobody waits for.
    #[test]
    fn a_sender_that_finds_room_tells_the_host() {
        with_sending_streams(1, 1, |shard, streams| {
            // Connections to one address would share the requests for it.
            for host in 100..230 {
                let nobody = SocketAddrV4::new(Ipv4Addr::new(10, 0, 0, host), 80);
                shard.connect(nobody, 50_000).expect("connect");
            }
            let _ = shard.poll_report();
            assert_eq!(tx_interest(), (1, 1, 0));
            assert!(shard.stack.pending_tx());

            drain_tx_ring_as_host();
            assert_eq!(try_send_byte(shard, &streams[0]), Some(1));
            assert_eq!(tx_interest(), (0, 0, 0));
            assert!(!shard.stack.pending_tx());
        });
    }

    /// The sender fills the ring only later, so nothing has found it full yet.
    #[test]
    fn the_host_learns_that_a_ring_became_full_while_a_sender_waited() {
        with_sending_streams(1, 2, |shard, streams| {
            let permit = shard.tx_owner.try_begin_publish().expect("lane is free");
            assert_eq!(try_send_byte(shard, &streams[0]), None);
            drop(permit);
            assert_eq!(tx_interest(), (1, 0, 1));

            while packet_lane_tx_ring_has_room(0) {
                assert_eq!(try_send_byte(shard, &streams[1]), Some(1));
            }
            let _ = shard.poll_report();
            assert_eq!(tx_interest(), (1, 1, 1));
        });
    }

    #[test]
    fn the_user_of_a_lane_wakes_the_senders_it_kept_out() {
        with_sending_streams(1, 1, |shard, streams| {
            let permit = shard.tx_owner.try_begin_publish().expect("lane is free");
            assert_eq!(try_send_byte(shard, &streams[0]), None);
            assert!(shard.waits_for_tx_lane(streams[0].local_id));
            drop(permit);

            let mut signals = PacketDeferredSignals::default();
            shard.flush_tx_after_app_io(&mut signals);
            assert!(wakes_senders_of(&signals, &streams[0]));
            assert_eq!(try_send_byte(shard, &streams[0]), Some(1));
            assert_eq!(tx_interest(), (0, 0, 0));
        });
    }

    #[test]
    fn closing_a_listener_can_wake_senders() {
        with_sending_streams(1, 1, |shard, streams| {
            while try_send_byte(shard, &streams[0]).is_some() {}
            drain_tx_ring_as_host();

            let listener = *shard.state.lock().listeners.keys().next().unwrap();
            assert!(shard.close_listener(listener).is_some());
            assert!(!shard.waits_for_tx_lane(streams[0].local_id));
            assert_eq!(tx_interest(), (0, 0, 0));
        });
    }

    #[test]
    fn lanes_without_retained_slots_can_send() {
        with_sending_streams(33, 1, |shard, streams| {
            assert!(!packet_lane_has_retained_slots(0));
            assert_eq!(try_send_byte(shard, &streams[0]), Some(1));
        });
    }

    #[test]
    fn a_connection_that_ends_without_an_answer_wakes_its_waiters() {
        with_packet_test_region(1, || {
            let mut percpu = crate::percpu::PerVcpu::new(0);
            let _percpu_guard = install_test_percpu(&mut percpu);
            let shard = PacketShard::new(
                PacketNetConfig {
                    mac: [0x02, 0, 0, 0, 0, 2],
                    ipv4: u32::from_be_bytes([10, 0, 0, 2]),
                    netmask: 0xffff_ff00,
                    gateway: 0,
                    mtu: 1500,
                    packet_buf_size: packet_buf_size_from_header(),
                    shard_count: 1,
                },
                0,
                1,
                false,
            );
            let nobody = SocketAddrV4::new(Ipv4Addr::new(10, 0, 0, 9), 80);
            shard.connect(nobody, 50_000).expect("connect");
            let mut signals = PacketDeferredSignals::default();
            while let Some(now_us) = shard.stack.next_timer_deadline_us()
                && signals.signals.is_empty()
            {
                shard.stack.poll_timers_progress(now_us, |progress| {
                    shard.signal_tcp_progress(progress, &mut signals);
                });
            }
            assert!(matches!(
                signals.signals[..],
                [PacketDeferredSignal::StreamAll(_)]
            ));
        });
    }

    #[test]
    fn packet_wait_prepare_rechecks_after_racing_signal() {
        let event = PacketWaitEvent::new();
        let observed = event.snapshot();

        event.signal();

        assert_eq!(event.prepare_wait_after_snapshot(observed), None);
    }

    #[test]
    fn packet_stream_rx_ready_tsc_preserves_first_delivery_until_taken() {
        let waiters = PacketStreamWaiters::new();

        waiters.note_rx_ready_at(100);
        waiters.note_rx_ready_at(200);

        assert_eq!(waiters.take_rx_ready_tsc(), Some(100));
        assert_eq!(waiters.take_rx_ready_tsc(), None);

        waiters.note_rx_ready_at(300);
        assert_eq!(waiters.take_rx_ready_tsc(), Some(300));
    }

    #[test]
    fn packet_tx_lane_owner_allows_one_publisher_at_a_time() {
        let owner = PacketTxLaneOwner::new(0, true);
        let first = owner
            .try_begin_publish()
            .expect("first publisher owns lane");

        assert!(
            owner.try_begin_publish().is_none(),
            "second publisher must not share a lane TX head"
        );

        drop(first);
        assert!(
            owner.try_begin_publish().is_some(),
            "lane ownership is reusable after publisher drops"
        );
    }

    #[test]
    fn packet_rx_lane_owner_allows_one_consumer_at_a_time() {
        let owner = PacketRxLaneOwner::new(0);
        let first = owner.try_begin_consume().expect("first consumer owns lane");

        assert!(
            owner.try_begin_consume().is_none(),
            "second consumer must not share a lane RX tail"
        );

        drop(first);
        assert!(
            owner.try_begin_consume().is_some(),
            "lane ownership is reusable after consumer drops"
        );
    }

    fn test_ipv4_checksum(header: &[u8]) -> u16 {
        let mut sum = 0u32;
        let mut chunks = header.chunks_exact(2);
        for chunk in &mut chunks {
            sum = sum.saturating_add(u16::from_be_bytes([chunk[0], chunk[1]]) as u32);
        }
        if let Some(&last) = chunks.remainder().first() {
            sum = sum.saturating_add(((last as u16) << 8) as u32);
        }
        while sum >> 16 != 0 {
            sum = (sum & 0xffff) + (sum >> 16);
        }
        !(sum as u16)
    }

    fn tcp_ipv4_test_frame(
        src_ip: [u8; 4],
        dst_ip: [u8; 4],
        src_port: u16,
        dst_port: u16,
    ) -> Vec<u8> {
        let mut frame = vec![0u8; 14 + 20 + 20];
        frame[0..6].copy_from_slice(&[0x02, 0, 0, 0, 0, 2]);
        frame[6..12].copy_from_slice(&[0x02, 0, 0, 0, 0, 1]);
        frame[12..14].copy_from_slice(&0x0800u16.to_be_bytes());

        let ip = 14;
        frame[ip] = 0x45;
        frame[ip + 2..ip + 4].copy_from_slice(&(40u16).to_be_bytes());
        frame[ip + 8] = 64;
        frame[ip + 9] = 6;
        frame[ip + 12..ip + 16].copy_from_slice(&src_ip);
        frame[ip + 16..ip + 20].copy_from_slice(&dst_ip);
        let ip_sum = test_ipv4_checksum(&frame[ip..ip + 20]);
        frame[ip + 10..ip + 12].copy_from_slice(&ip_sum.to_be_bytes());

        let tcp = ip + 20;
        frame[tcp..tcp + 2].copy_from_slice(&src_port.to_be_bytes());
        frame[tcp + 2..tcp + 4].copy_from_slice(&dst_port.to_be_bytes());
        frame[tcp + 12] = 5 << 4;
        frame[tcp + 13] = 0x02;
        frame[tcp + 14..tcp + 16].copy_from_slice(&4096u16.to_be_bytes());
        frame
    }

    pub(super) fn tcp_ipv4_data_test_frame(
        seq: u32,
        ack: u32,
        flags: u16,
        payload: &[u8],
    ) -> Vec<u8> {
        let ip_len = 20 + 20 + payload.len();
        let mut frame = vec![0u8; 14 + ip_len];
        frame[0..6].copy_from_slice(&[0x02, 0, 0, 0, 0, 2]);
        frame[6..12].copy_from_slice(&[0x02, 0, 0, 0, 0, 1]);
        frame[12..14].copy_from_slice(&0x0800u16.to_be_bytes());

        let ip = 14;
        frame[ip] = 0x45;
        frame[ip + 2..ip + 4].copy_from_slice(&(ip_len as u16).to_be_bytes());
        frame[ip + 8] = 64;
        frame[ip + 9] = 6;
        frame[ip + 12..ip + 16].copy_from_slice(&[10, 0, 0, 1]);
        frame[ip + 16..ip + 20].copy_from_slice(&[10, 0, 0, 2]);
        let ip_sum = test_ipv4_checksum(&frame[ip..ip + 20]);
        frame[ip + 10..ip + 12].copy_from_slice(&ip_sum.to_be_bytes());

        let tcp = ip + 20;
        frame[tcp..tcp + 2].copy_from_slice(&1234u16.to_be_bytes());
        frame[tcp + 2..tcp + 4].copy_from_slice(&80u16.to_be_bytes());
        frame[tcp + 4..tcp + 8].copy_from_slice(&seq.to_be_bytes());
        frame[tcp + 8..tcp + 12].copy_from_slice(&ack.to_be_bytes());
        frame[tcp + 12] = 5 << 4;
        frame[tcp + 13] = flags as u8;
        frame[tcp + 14..tcp + 16].copy_from_slice(&4096u16.to_be_bytes());
        frame[tcp + 20..].copy_from_slice(payload);
        frame
    }

    #[test]
    fn packet_tx_publisher_writes_tcp_flow_hash_hint() {
        with_packet_test_region(2, || {
            let mut percpu = crate::percpu::PerVcpu::new(0);
            let _percpu_guard = install_test_percpu(&mut percpu);
            let meta = packet_lane_meta(0).expect("lane metadata");
            unsafe {
                ptr::write_volatile(
                    packet_lane_tx_ring_header(meta),
                    NetQueueHeader::new(meta.ring_len),
                );
            }
            let frame = tcp_ipv4_test_frame([10, 0, 0, 1], [10, 0, 0, 2], 1234, 80);
            let expected_hash =
                hyperflux_common::net::packet_tcp_flow_hash([10, 0, 0, 1], [10, 0, 0, 2], 1234, 80);

            let owner = PacketTxLaneOwner::new(0, true);
            let mut publisher = owner.publisher();
            let result = publisher.publish_frame(&mut |buf| {
                buf[..frame.len()].copy_from_slice(&frame);
                Some(frame.len())
            });

            assert_eq!(result, TxFrameEmit::Published);
            let ring = packet_lane_tx_ring_header(meta);
            assert_eq!(unsafe { ptr::read_volatile(&(*ring).head) }, 1);
            let desc = unsafe { ptr::read_volatile(packet_lane_tx_packet_desc_slot(meta, 0)) };
            assert_eq!(desc.len, frame.len() as u16);
            assert_eq!(desc.queue_id, 0);
            assert_eq!(desc.flow_hash_hint(), Some(expected_hash));
            assert_eq!(desc.dst_ipv4_hint(), Some(0x0a00_0002));
        });
    }

    #[test]
    fn packet_tx_publisher_skips_tcp_flow_hash_hint_for_single_lane() {
        with_packet_test_region(1, || {
            let mut percpu = crate::percpu::PerVcpu::new(0);
            let _percpu_guard = install_test_percpu(&mut percpu);
            let meta = packet_lane_meta(0).expect("lane metadata");
            unsafe {
                ptr::write_volatile(
                    packet_lane_tx_ring_header(meta),
                    NetQueueHeader::new(meta.ring_len),
                );
            }
            let frame = tcp_ipv4_test_frame([10, 0, 0, 1], [10, 0, 0, 2], 1234, 80);

            let owner = PacketTxLaneOwner::new(0, true);
            let mut publisher = owner.publisher();
            let result = publisher.publish_frame(&mut |buf| {
                buf[..frame.len()].copy_from_slice(&frame);
                Some(frame.len())
            });

            assert_eq!(result, TxFrameEmit::Published);
            let desc = unsafe { ptr::read_volatile(packet_lane_tx_packet_desc_slot(meta, 0)) };
            assert_eq!(desc.flow_hash_hint(), None);
            assert_eq!(desc.dst_ipv4_hint(), Some(0x0a00_0002));
        });
    }

    #[test]
    fn packet_tx_publisher_retains_slot_until_tcp_ack_release() {
        with_packet_test_region(1, || {
            let mut percpu = crate::percpu::PerVcpu::new(0);
            let _percpu_guard = install_test_percpu(&mut percpu);
            let meta = packet_lane_meta(0).expect("lane metadata");
            unsafe {
                ptr::write_volatile(
                    packet_lane_tx_ring_header(meta),
                    NetQueueHeader::new(meta.ring_len),
                );
            }
            let frame = tcp_ipv4_test_frame([10, 0, 0, 1], [10, 0, 0, 2], 1234, 80);
            let payload_offset = frame.len().saturating_sub(8);

            let owner = PacketTxLaneOwner::new(0, true);
            let mut publisher = owner.publisher();
            let slot = publisher
                .publish_retained_frame(&mut |buf| {
                    buf[..frame.len()].copy_from_slice(&frame);
                    Some((frame.len(), payload_offset, frame.len() - payload_offset))
                })
                .expect("retained publish succeeds");

            assert_eq!(slot.lane_id, 0);
            assert!(slot.slot >= meta.ring_len);
            assert!(slot.slot < meta.tx_packet_slots);
            assert_eq!(slot.buf_idx, meta.tx_packet_base_idx + slot.slot);
            assert!(packet_tx_slot_retained(0, slot.slot));
            let ring = packet_lane_tx_ring_header(meta);
            assert_eq!(unsafe { ptr::read_volatile(&(*ring).head) }, 1);
            let desc = unsafe { ptr::read_volatile(packet_lane_tx_packet_desc_slot(meta, 0)) };
            assert_eq!(desc.buf_idx, slot.buf_idx);
            assert_eq!(desc.len, frame.len() as u16);

            unsafe {
                ptr::write_volatile(&mut (*ring).tail, 1);
            }
            let normal = publisher.publish_frame(&mut |buf| {
                buf[..frame.len()].copy_from_slice(&frame);
                Some(frame.len())
            });
            assert_eq!(normal, TxFrameEmit::Published);
            assert_eq!(unsafe { ptr::read_volatile(&(*ring).head) }, 2);
            let normal_desc =
                unsafe { ptr::read_volatile(packet_lane_tx_packet_desc_slot(meta, 1)) };
            assert_eq!(normal_desc.buf_idx, meta.tx_packet_base_idx + 1);

            assert!(release_packet_tx_retained_slot(0, slot.slot));
            assert!(!packet_tx_slot_retained(0, slot.slot));
            assert!(!release_packet_tx_retained_slot(0, slot.slot));
        });
    }

    #[test]
    fn packet_tx_host_released_frame_uses_retained_slot_until_host_release() {
        with_packet_test_region(1, || {
            let mut percpu = crate::percpu::PerVcpu::new(0);
            let _percpu_guard = install_test_percpu(&mut percpu);
            let meta = packet_lane_meta(0).expect("lane metadata");
            unsafe {
                ptr::write_volatile(
                    packet_lane_tx_ring_header(meta),
                    NetQueueHeader::new(meta.ring_len),
                );
            }
            let frame = tcp_ipv4_test_frame([10, 0, 0, 1], [10, 0, 0, 2], 1234, 80);

            let owner = PacketTxLaneOwner::new(0, true);
            let mut publisher = owner.publisher();
            let result = publisher.publish_host_released_frame(&mut |buf| {
                buf[..frame.len()].copy_from_slice(&frame);
                Some(frame.len())
            });

            assert_eq!(result, TxFrameEmit::Published);
            let ring = packet_lane_tx_ring_header(meta);
            assert_eq!(unsafe { ptr::read_volatile(&(*ring).head) }, 1);
            let desc = unsafe { ptr::read_volatile(packet_lane_tx_packet_desc_slot(meta, 0)) };
            assert!(desc.tx_host_release_hint());
            assert!(desc.buf_idx >= meta.tx_packet_base_idx + meta.ring_len);
            let slot = desc.buf_idx - meta.tx_packet_base_idx;
            assert!(packet_tx_slot_retained(0, slot));

            let (word, mask) = packet_tx_retained_word_and_mask(slot).expect("release word");
            unsafe {
                let bitmap = packet_lane_tx_release_bitmap(meta);
                let word_ptr = core::ptr::addr_of!((*bitmap).words[word]) as *const AtomicU64;
                (*word_ptr).fetch_or(mask, Ordering::Release);
            }
            drain_packet_tx_retained_releases_for_lane(0, meta);
            assert!(!packet_tx_slot_retained(0, slot));
        });
    }

    #[test]
    fn packet_tx_host_released_batch_publishes_once_at_finish() {
        with_packet_test_region(1, || {
            let mut percpu = crate::percpu::PerVcpu::new(0);
            let _percpu_guard = install_test_percpu(&mut percpu);
            let meta = packet_lane_meta(0).expect("lane metadata");
            unsafe {
                ptr::write_volatile(
                    packet_lane_tx_ring_header(meta),
                    NetQueueHeader::new(meta.ring_len),
                );
                ptr::write_volatile(tx_activity_ptr(), NetPacketTxActivity::new());
            }
            let frame_a = tcp_ipv4_test_frame([10, 0, 0, 1], [10, 0, 0, 2], 1234, 80);
            let frame_b = tcp_ipv4_test_frame([10, 0, 0, 1], [10, 0, 0, 2], 1234, 80);

            let owner = PacketTxLaneOwner::new(0, true);
            let mut publisher = owner.publisher();
            assert!(publisher.begin_prepared_retained_commit_batch());
            assert_eq!(
                publisher.publish_host_released_frame(&mut |buf| {
                    buf[..frame_a.len()].copy_from_slice(&frame_a);
                    Some(frame_a.len())
                }),
                TxFrameEmit::Published
            );
            assert_eq!(
                publisher.publish_host_released_frame(&mut |buf| {
                    buf[..frame_b.len()].copy_from_slice(&frame_b);
                    Some(frame_b.len())
                }),
                TxFrameEmit::Published
            );

            let ring = packet_lane_tx_ring_header(meta);
            assert_eq!(unsafe { ptr::read_volatile(&(*ring).head) }, 0);
            let activity_before = unsafe { ptr::read_volatile(tx_activity_ptr()) };
            assert_eq!(activity_before.lane_mask, 0);
            assert_eq!(activity_before.set_count, 0);

            publisher.finish_prepared_retained_commit_batch();

            assert_eq!(unsafe { ptr::read_volatile(&(*ring).head) }, 2);
            let desc_a = unsafe { ptr::read_volatile(packet_lane_tx_packet_desc_slot(meta, 0)) };
            let desc_b = unsafe { ptr::read_volatile(packet_lane_tx_packet_desc_slot(meta, 1)) };
            assert!(desc_a.tx_host_release_hint());
            assert!(desc_b.tx_host_release_hint());
            assert!(desc_a.buf_idx >= meta.tx_packet_base_idx + meta.ring_len);
            assert!(desc_b.buf_idx >= meta.tx_packet_base_idx + meta.ring_len);
            let activity_after = unsafe { ptr::read_volatile(tx_activity_ptr()) };
            assert_eq!(activity_after.lane_mask & 1, 1);
            assert_eq!(activity_after.set_count, 1);

            assert!(release_packet_tx_retained_slot(
                0,
                desc_a.buf_idx - meta.tx_packet_base_idx
            ));
            assert!(release_packet_tx_retained_slot(
                0,
                desc_b.buf_idx - meta.tx_packet_base_idx
            ));
        });
    }

    #[test]
    fn packet_tx_prepared_retained_batch_publishes_once_at_finish() {
        with_packet_test_region(1, || {
            let mut percpu = crate::percpu::PerVcpu::new(0);
            let _percpu_guard = install_test_percpu(&mut percpu);
            let meta = packet_lane_meta(0).expect("lane metadata");
            unsafe {
                ptr::write_volatile(
                    packet_lane_tx_ring_header(meta),
                    NetQueueHeader::new(meta.ring_len),
                );
                ptr::write_volatile(tx_activity_ptr(), NetPacketTxActivity::new());
            }
            let frame_a = tcp_ipv4_data_test_frame(1, 1, 0x18, b"alpha");
            let frame_b = tcp_ipv4_data_test_frame(6, 1, 0x18, b"bravo");

            let owner = PacketTxLaneOwner::new(0, true);
            let mut publisher = owner.publisher();
            let prepared_a = publisher
                .prepare_retained_frame(&mut |buf| {
                    buf[..frame_a.len()].copy_from_slice(&frame_a);
                    Some((frame_a.len(), frame_a.len() - 5, 5))
                })
                .expect("first prepared frame");
            let prepared_b = publisher
                .prepare_retained_frame(&mut |buf| {
                    buf[..frame_b.len()].copy_from_slice(&frame_b);
                    Some((frame_b.len(), frame_b.len() - 5, 5))
                })
                .expect("second prepared frame");

            assert!(publisher.begin_prepared_retained_commit_batch());
            let slot_a = publisher
                .commit_prepared_retained_frame(prepared_a, &mut |_slot| true)
                .expect("first commit");
            let slot_b = publisher
                .commit_prepared_retained_frame(prepared_b, &mut |_slot| true)
                .expect("second commit");

            let ring = packet_lane_tx_ring_header(meta);
            assert_eq!(unsafe { ptr::read_volatile(&(*ring).head) }, 0);
            let activity_before = unsafe { ptr::read_volatile(tx_activity_ptr()) };
            assert_eq!(activity_before.lane_mask, 0);
            assert_eq!(activity_before.set_count, 0);

            publisher.finish_prepared_retained_commit_batch();

            assert_eq!(unsafe { ptr::read_volatile(&(*ring).head) }, 2);
            let desc_a = unsafe { ptr::read_volatile(packet_lane_tx_packet_desc_slot(meta, 0)) };
            let desc_b = unsafe { ptr::read_volatile(packet_lane_tx_packet_desc_slot(meta, 1)) };
            assert_eq!(desc_a.buf_idx, slot_a.buf_idx);
            assert_eq!(desc_a.len, frame_a.len() as u16);
            assert_eq!(desc_b.buf_idx, slot_b.buf_idx);
            assert_eq!(desc_b.len, frame_b.len() as u16);
            let activity_after = unsafe { ptr::read_volatile(tx_activity_ptr()) };
            assert_eq!(activity_after.lane_mask & 1, 1);
            assert_eq!(activity_after.set_count, 1);

            assert!(release_packet_tx_retained_slot(0, slot_a.slot));
            assert!(release_packet_tx_retained_slot(0, slot_b.slot));
        });
    }

    #[test]
    fn packet_rx_owner_copies_frame_and_advances_tail_once() {
        with_packet_test_region(1, || {
            let _profile_guard = PacketProfileGuard::enabled();
            let meta = packet_lane_meta(0).expect("lane metadata");
            let ring = packet_lane_rx_ring_header(meta);
            let payload = [0xde, 0xad, 0xbe, 0xef, 0x42];

            unsafe {
                ptr::write_volatile(device_profile_ptr(), NetDeviceProfile::new());
                ptr::copy_nonoverlapping(
                    payload.as_ptr(),
                    packet_buf_ptr(meta.rx_packet_base_idx),
                    payload.len(),
                );
                ptr::write_volatile(
                    packet_lane_rx_packet_desc_slot(meta, 0),
                    NetPacketDesc {
                        buf_idx: meta.rx_packet_base_idx,
                        len: payload.len() as u16,
                        flags: hyperflux_common::NET_PACKET_FLAG_RX_IP_CSUM_UNNECESSARY,
                        queue_id: 0,
                        ..NetPacketDesc::empty()
                    },
                );
                ptr::write_volatile(&mut (*ring).head, 1);
                ptr::write_volatile(&mut (*ring).tail, 0);
            }

            let owner = PacketRxLaneOwner::new(0);
            let held = owner.try_begin_consume().expect("first consumer owns lane");
            assert!(matches!(owner.try_pop_frame(), PacketRxPoll::Busy));
            assert_eq!(unsafe { ptr::read_volatile(&(*ring).tail) }, 0);
            assert_eq!(
                unsafe { ptr::read_volatile(&(*device_profile_ptr()).rx_slot_copied_frames) },
                0
            );
            assert_eq!(
                unsafe { ptr::read_volatile(&(*device_profile_ptr()).rx_slot_copied_bytes) },
                0
            );
            drop(held);

            let frame = match owner.try_pop_frame() {
                PacketRxPoll::Frame(frame) => frame,
                PacketRxPoll::Empty => panic!("expected RX frame"),
                PacketRxPoll::Busy => panic!("unexpected owner contention"),
                PacketRxPoll::ConsumedInvalid => panic!("unexpected invalid descriptor"),
            };
            assert_eq!(frame.data.as_slice(), &payload);
            assert_eq!(
                frame.flags,
                hyperflux_common::NET_PACKET_FLAG_RX_IP_CSUM_UNNECESSARY
            );
            assert_eq!(unsafe { ptr::read_volatile(&(*ring).tail) }, 1);
            if NET_PACKET_RX_DECOUPLED_BUFFER_RELEASE {
                let release_bitmap = packet_lane_rx_release_bitmap(meta);
                assert_eq!(
                    unsafe { ptr::read_volatile(&(*release_bitmap).words[0]) } & 1,
                    1
                );
            }
            assert_eq!(
                unsafe { ptr::read_volatile(&(*device_profile_ptr()).rx_slot_copied_frames) },
                1
            );
            assert_eq!(
                unsafe { ptr::read_volatile(&(*device_profile_ptr()).rx_slot_copied_bytes) },
                payload.len() as u64
            );

            unsafe {
                ptr::write_bytes(packet_buf_ptr(meta.rx_packet_base_idx), 0xaa, payload.len());
            }
            assert_eq!(
                frame.data.as_slice(),
                &payload,
                "RX frame must be guest-owned"
            );
            assert!(matches!(owner.try_pop_frame(), PacketRxPoll::Empty));
            assert_eq!(unsafe { ptr::read_volatile(&(*ring).tail) }, 1);
            assert_eq!(
                unsafe { ptr::read_volatile(&(*device_profile_ptr()).rx_slot_copied_frames) },
                1
            );
            assert_eq!(
                unsafe { ptr::read_volatile(&(*device_profile_ptr()).rx_slot_copied_bytes) },
                payload.len() as u64
            );
        });
    }

    #[test]
    fn packet_rx_owner_direct_consume_borrows_slot_and_advances_tail_once() {
        with_packet_test_region(1, || {
            let _profile_guard = PacketProfileGuard::enabled();
            let meta = packet_lane_meta(0).expect("lane metadata");
            let ring = packet_lane_rx_ring_header(meta);
            let payload = [0x10, 0x20, 0x30, 0x40, 0x50];

            unsafe {
                ptr::write_volatile(device_profile_ptr(), NetDeviceProfile::new());
                ptr::copy_nonoverlapping(
                    payload.as_ptr(),
                    packet_buf_ptr(meta.rx_packet_base_idx),
                    payload.len(),
                );
                ptr::write_volatile(
                    packet_lane_rx_packet_desc_slot(meta, 0),
                    NetPacketDesc {
                        buf_idx: meta.rx_packet_base_idx,
                        len: payload.len() as u16,
                        flags: hyperflux_common::NET_PACKET_FLAG_RX_IP_CSUM_UNNECESSARY,
                        queue_id: 0,
                        ..NetPacketDesc::empty()
                    },
                );
                ptr::write_volatile(&mut (*ring).head, 1);
                ptr::write_volatile(&mut (*ring).tail, 0);
            }

            let owner = PacketRxLaneOwner::new(0);
            let held = owner.try_begin_consume().expect("first consumer owns lane");
            assert!(matches!(
                owner.try_consume_frame(|_| ((), false)),
                PacketRxConsumeResult::Busy
            ));
            assert_eq!(unsafe { ptr::read_volatile(&(*ring).tail) }, 0);
            drop(held);

            let mut observed = [0u8; 5];
            let result = owner.try_consume_frame(|frame| {
                observed.copy_from_slice(frame.data);
                assert_eq!(
                    frame.flags,
                    hyperflux_common::NET_PACKET_FLAG_RX_IP_CSUM_UNNECESSARY
                );
                (frame.data.len(), false)
            });
            match result {
                PacketRxConsumeResult::Frame(len) => assert_eq!(len, payload.len()),
                PacketRxConsumeResult::Empty => panic!("expected RX frame"),
                PacketRxConsumeResult::Busy => panic!("unexpected owner contention"),
                PacketRxConsumeResult::ConsumedInvalid => panic!("unexpected invalid descriptor"),
            }
            assert_eq!(observed, payload);
            assert_eq!(unsafe { ptr::read_volatile(&(*ring).tail) }, 1);
            if NET_PACKET_RX_DECOUPLED_BUFFER_RELEASE {
                let release_bitmap = packet_lane_rx_release_bitmap(meta);
                assert_eq!(
                    unsafe { ptr::read_volatile(&(*release_bitmap).words[0]) } & 1,
                    1
                );
            }
            assert_eq!(
                unsafe { ptr::read_volatile(&(*device_profile_ptr()).rx_frames_consumed) },
                1
            );
            assert_eq!(
                unsafe { ptr::read_volatile(&(*device_profile_ptr()).rx_slot_copied_frames) },
                0
            );
            assert_eq!(
                unsafe { ptr::read_volatile(&(*device_profile_ptr()).rx_slot_copied_bytes) },
                0
            );
            assert!(matches!(
                owner.try_consume_frame(|_| ((), false)),
                PacketRxConsumeResult::Empty
            ));
        });
    }

    #[test]
    fn packet_rx_owner_direct_consume_invalid_desc_advances_tail_without_callback() {
        with_packet_test_region(1, || {
            let _profile_guard = PacketProfileGuard::enabled();
            let meta = packet_lane_meta(0).expect("lane metadata");
            let ring = packet_lane_rx_ring_header(meta);
            let mut callback_called = false;

            unsafe {
                ptr::write_volatile(device_profile_ptr(), NetDeviceProfile::new());
                ptr::write_volatile(
                    packet_lane_rx_packet_desc_slot(meta, 0),
                    NetPacketDesc {
                        buf_idx: meta.rx_packet_base_idx + meta.rx_packet_slots,
                        len: 4,
                        queue_id: 0,
                        ..NetPacketDesc::empty()
                    },
                );
                ptr::write_volatile(&mut (*ring).head, 1);
                ptr::write_volatile(&mut (*ring).tail, 0);
            }

            let owner = PacketRxLaneOwner::new(0);
            let result = owner.try_consume_frame(|_| {
                callback_called = true;
                ((), false)
            });
            assert!(matches!(result, PacketRxConsumeResult::ConsumedInvalid));
            assert!(!callback_called);
            assert_eq!(unsafe { ptr::read_volatile(&(*ring).tail) }, 1);
            assert_eq!(
                unsafe { ptr::read_volatile(&(*device_profile_ptr()).rx_token_invalid_desc) },
                1
            );
            assert_eq!(
                unsafe { ptr::read_volatile(&(*device_profile_ptr()).rx_slot_copied_frames) },
                0
            );
        });
    }

    #[test]
    fn packet_tcp_direct_rx_packet_buf_release_is_immediate_by_default() {
        with_packet_test_region(1, || {
            let _profile_guard = PacketProfileGuard::enabled();
            unsafe {
                ptr::write_volatile(device_profile_ptr(), NetDeviceProfile::new());
            }
            let meta = packet_lane_meta(0).expect("lane metadata");
            let local_ip = u32::from_be_bytes([10, 0, 0, 2]);
            let stack = FluxTcpStack::new(StackConfig {
                mac: [0x02, 0, 0, 0, 0, 2],
                ipv4: local_ip,
                netmask: 0xffff_ff00,
                gateway: 0,
                mtu: 1500,
                packet_buf_size: packet_buf_size_from_header(),
                shard_id: 0,
            });

            let listener = stack.listen(80, 1).expect("listen");
            let client_isn = 1000u32;
            let server_isn = 0x8000_0000u32 ^ local_ip;
            let syn = tcp_ipv4_data_test_frame(client_isn, 0, 0x02, &[]);
            assert!(stack.process_frame(&syn, 10));
            let ack = tcp_ipv4_data_test_frame(client_isn + 1, server_isn + 1, 0x10, &[]);
            assert!(stack.process_frame(&ack, 20));
            let (conn, _) = stack
                .try_accept(listener)
                .expect("accept result")
                .expect("accepted conn");

            let payload = vec![0x5au8; 384];
            let data = tcp_ipv4_data_test_frame(client_isn + 1, server_isn + 1, 0x10, &payload);
            unsafe {
                ptr::copy_nonoverlapping(
                    data.as_ptr(),
                    packet_buf_ptr(meta.rx_packet_base_idx),
                    data.len(),
                );
                ptr::write_volatile(
                    packet_lane_rx_packet_desc_slot(meta, 0),
                    NetPacketDesc {
                        buf_idx: meta.rx_packet_base_idx,
                        len: data.len() as u16,
                        queue_id: 0,
                        ..NetPacketDesc::empty()
                    },
                );
                ptr::write_volatile(&mut (*packet_lane_rx_ring_header(meta)).head, 1);
                ptr::write_volatile(&mut (*packet_lane_rx_ring_header(meta)).tail, 0);
            }
            let owner = PacketRxLaneOwner::new(0);
            let result = owner.try_consume_frame(|frame| {
                let (made_progress, tcp_progress, retained) = stack
                    .process_frame_progress_with_rx_flags_and_packet_buf(
                        frame.data,
                        frame.flags,
                        frame.packet_buf,
                        30,
                    );
                ((made_progress, tcp_progress, retained), retained)
            });
            let (made_progress, tcp_progress, retained) = match result {
                PacketRxConsumeResult::Frame(result) => result,
                PacketRxConsumeResult::Empty => panic!("expected RX frame"),
                PacketRxConsumeResult::Busy => panic!("unexpected owner contention"),
                PacketRxConsumeResult::ConsumedInvalid => panic!("unexpected invalid descriptor"),
            };

            assert!(made_progress);
            assert!(tcp_progress.has_readiness());
            if NET_PACKET_RX_DECOUPLED_BUFFER_RELEASE {
                assert!(retained);
                assert_eq!(
                    unsafe {
                        ptr::read_volatile(&(*device_profile_ptr()).tcp_rx_payload_copied_bytes)
                    },
                    0
                );
            } else {
                assert!(!retained);
                assert_eq!(
                    unsafe {
                        ptr::read_volatile(&(*device_profile_ptr()).tcp_rx_payload_copied_bytes)
                    },
                    payload.len() as u64
                );
            }

            let mut observed = vec![0u8; payload.len()];
            assert_eq!(
                stack.try_recv(conn, &mut observed[..64], 40).unwrap(),
                Some(64)
            );
            assert_eq!(
                stack.try_recv(conn, &mut observed[64..], 50).unwrap(),
                Some(payload.len() - 64)
            );
            assert_eq!(observed, payload);
            assert_eq!(
                unsafe { ptr::read_volatile(&(*packet_lane_rx_ring_header(meta)).tail) },
                1,
                "direct RX parsing releases the descriptor when the callback returns"
            );
            if NET_PACKET_RX_DECOUPLED_BUFFER_RELEASE {
                let release_bitmap = packet_lane_rx_release_bitmap(meta);
                assert_eq!(
                    unsafe { ptr::read_volatile(&(*release_bitmap).words[0]) } & 1,
                    1
                );
            }
            assert_eq!(
                unsafe { ptr::read_volatile(&(*device_profile_ptr()).tcp_app_rx_copied_bytes) },
                payload.len() as u64
            );
        });
    }
}
