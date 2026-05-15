//! FluxOS guest-side networking.
//!
//! The stable TCP API remains unchanged, but the transport now uses:
//!
//! - a command ring for cold-path operations
//! - a completion ring for host replies
//! - one TX descriptor ring backed by fixed packet buffers
//! - one RX descriptor ring backed by fixed packet buffers
//!
//! Packet mode uses smoltcp plus Caladan-style readiness waits: blocking TCP
//! operations park guest uThreads on per-socket events, while `try_*` calls poll
//! once and return without parking. New benchmark workloads should use Packet.

extern crate alloc;

use alloc::collections::{BTreeMap, VecDeque};
use alloc::sync::Arc;
use alloc::vec;
use alloc::vec::Vec;
use core::arch::asm;
use core::ptr;
use core::sync::atomic::{self, AtomicPtr, AtomicU8, AtomicU64, AtomicUsize, Ordering};

use hyperflux_common::{
    NET_ABI_VERSION, NET_CTRL_PORT, NET_CTRL_RING_LEN, NET_DEFAULT_MTU, NET_DESC_RING_LEN,
    NET_DEVICE_CONFIG_OFFSET, NET_DEVICE_PROFILE_OFFSET, NET_DEVICE_STATUS_OFFSET,
    NET_DOORBELL_PORT, NET_MAX_CONNS, NET_PACKET_BUF_SIZE, NET_PACKET_MAX_LANES,
    NET_REGION_HEADER_OFFSET, NET_WAKE_INTEREST_OFFSET, NET_WAKE_INTEREST_RX, NET_WAKE_INTEREST_TX,
    NetCmdKind, NetCommand, NetCompletion, NetCompletionStatus, NetConnEntry, NetDesc,
    NetDeviceConfig, NetDeviceProfile, NetDeviceState, NetDeviceStatus, NetError, NetMode,
    NetPacketDesc, NetPacketLane, NetQueueHeader, NetRegionHeader, NetWakeInterest,
    PACKET_RUNTIME_MAX_LANES, RUNTIME_PROGRESS_LANE_COUNT, RUNTIME_PROGRESS_SOURCE_PACKET_RX,
    RUNTIME_PROGRESS_SOURCE_PACKET_TIMER, RUNTIME_PROGRESS_SOURCE_PACKET_TX_SPACE,
    packet_default_lane_count, packet_vcpu_owns_logical_lane,
};
use smoltcp::iface::{Config as SmolConfig, Interface, PollResult, SocketHandle, SocketSet};
use smoltcp::phy::{Device, DeviceCapabilities, Medium, RxToken, TxToken};
use smoltcp::socket::tcp;
use smoltcp::time::Instant as SmolInstant;
use smoltcp::wire::{
    ArpOperation, ArpPacket, ArpRepr, EthernetAddress, EthernetFrame, EthernetProtocol,
    HardwareAddress, IpAddress, IpCidr, IpEndpoint, IpProtocol, Ipv4Address, Ipv4Packet, TcpPacket,
};

use crate::sync::{Condvar, Mutex};

/// Dynamic net region base address, set once during `init_net`.
static NET_BASE: AtomicU64 = AtomicU64::new(0);
static NET_SIZE: AtomicU64 = AtomicU64::new(0);

/// Active networking mode, written by `init_net`.
static NET_MODE: AtomicU8 = AtomicU8::new(NetMode::Disabled as u8);

/// Packet profiling is opt-in because these counters sit on hot RX/TX paths.
static PACKET_PROFILE_ENABLED: AtomicU8 = AtomicU8::new(0);

/// Caladan-style parked Packet softirq worker path. This is the default Packet
/// progress mechanism; set `HYPERFLUX_PACKET_SOFTIRQ_WORKERS=0` only for
/// diagnostics against the legacy inline scheduler-polling fallback.
static PACKET_SOFTIRQ_WORKERS_ENABLED: AtomicU8 = AtomicU8::new(0);
static PACKET_APP_MISS_KICKS_ENABLED: AtomicU8 = AtomicU8::new(0);

/// Runtime-configured Packet softirq poll hold window, in microseconds.
static PACKET_ACTIVE_POLL_US_CONFIG: AtomicU64 = AtomicU64::new(PACKET_ACTIVE_POLL_US);

/// Runtime-configured Packet idle-poll window before external-I/O yield.
static PACKET_IDLE_POLL_US_CONFIG: AtomicU64 = AtomicU64::new(PACKET_IDLE_POLL_US);

/// Runtime-configured Packet resident-hold window before external-I/O yield.
static PACKET_RESIDENT_HOLD_US_CONFIG: AtomicU64 = AtomicU64::new(PACKET_RESIDENT_HOLD_US);

/// Serialize command submission and completion waits.
static CMD_LOCK: Mutex<()> = Mutex::new(());

/// Serialize TX descriptor publication.
static TX_LOCK: Mutex<()> = Mutex::new(());

/// Serialize RX descriptor consumption. Multiple movable reader uThreads can
/// call `try_recv` on different vCPUs after work stealing; the shared RX ring
/// tail is single-consumer state and must be advanced by one pump at a time.
static RX_LOCK: Mutex<()> = Mutex::new(());

/// Serialize guest-owned wake-interest updates observed by Fluxion.
static PACKET_WAKE_INTEREST_LOCK: Mutex<()> = Mutex::new(());

/// Guest-local networking state.
static NET_STATE: Mutex<Option<NetState>> = Mutex::new(None);

/// Guest-owned packet-mode TCP/IP runtime. The outer mutex is only the
/// initialization anchor; hot Packet paths load `PACKET_RUNTIME_PTR` and lock
/// individual shard/listener structures.
static PACKET_RUNTIME: Mutex<Option<PacketRuntime>> = Mutex::new(None);
static PACKET_RUNTIME_PTR: AtomicPtr<PacketRuntime> = AtomicPtr::new(ptr::null_mut());

/// Single-owner guard for the shared RX dispatcher.
static PACKET_RX_DISPATCH_OWNER: AtomicU8 = AtomicU8::new(0);

/// Per-shard single-owner guards for scheduler-owned Packet softirq progress.
static PACKET_SHARD_SOFTIRQ_OWNERS: [AtomicU8; PACKET_MAX_SHARDS] =
    [const { AtomicU8::new(0) }; PACKET_MAX_SHARDS];

/// Last host-published progress sequences observed by FluxOS.
static PACKET_PROGRESS_RX_SEQ_SEEN: AtomicU64 = AtomicU64::new(0);
static PACKET_PROGRESS_TX_SPACE_SEQ_SEEN: AtomicU64 = AtomicU64::new(0);
static PACKET_PROGRESS_TIMER_SEQ_SEEN: AtomicU64 = AtomicU64::new(0);
static PACKET_PROGRESS_LANE_RX_SEQ_SEEN: [AtomicU64; RUNTIME_PROGRESS_LANE_COUNT] =
    [const { AtomicU64::new(0) }; RUNTIME_PROGRESS_LANE_COUNT];
static PACKET_PROGRESS_LANE_TX_SPACE_SEQ_SEEN: [AtomicU64; RUNTIME_PROGRESS_LANE_COUNT] =
    [const { AtomicU64::new(0) }; RUNTIME_PROGRESS_LANE_COUNT];
static PACKET_PROGRESS_LANE_TIMER_SEQ_SEEN: [AtomicU64; RUNTIME_PROGRESS_LANE_COUNT] =
    [const { AtomicU64::new(0) }; RUNTIME_PROGRESS_LANE_COUNT];
static PACKET_SOFTIRQ_ACTIVE_LANES: AtomicU64 = AtomicU64::new(0);
static PACKET_SHARD_TIMER_DEADLINES: [AtomicU64; PACKET_MAX_SHARDS] =
    [const { AtomicU64::new(0) }; PACKET_MAX_SHARDS];
static PACKET_SHARD_RECENT_PROGRESS_TSC: [AtomicU64; PACKET_MAX_SHARDS] =
    [const { AtomicU64::new(0) }; PACKET_MAX_SHARDS];
static PACKET_SHARD_INGRESS_QUEUED: [AtomicU64; PACKET_MAX_SHARDS] =
    [const { AtomicU64::new(0) }; PACKET_MAX_SHARDS];
static PACKET_SHARD_TX_FULL: [AtomicU8; PACKET_MAX_SHARDS] =
    [const { AtomicU8::new(0) }; PACKET_MAX_SHARDS];

/// Per-lane Packet softirq workers. State values: 0 absent, 1 spawning,
/// 2 registered. Workers are pinned to their owning vCPU and park when no
/// Packet RX/TX/timer work remains.
static PACKET_SOFTIRQ_WORKER_STATE: [AtomicU8; PACKET_MAX_SHARDS] =
    [const { AtomicU8::new(0) }; PACKET_MAX_SHARDS];
static PACKET_SOFTIRQ_THREAD_PTRS: [AtomicPtr<crate::thread::Thread>; PACKET_MAX_SHARDS] =
    [const { AtomicPtr::new(ptr::null_mut()) }; PACKET_MAX_SHARDS];
static PACKET_SOFTIRQ_BUSY: [AtomicU8; PACKET_MAX_SHARDS] =
    [const { AtomicU8::new(0) }; PACKET_MAX_SHARDS];
static PACKET_SOFTIRQ_PARKED: [AtomicU8; PACKET_MAX_SHARDS] =
    [const { AtomicU8::new(0) }; PACKET_MAX_SHARDS];
static PACKET_SOFTIRQ_PENDING_SOURCE_MASK: [AtomicU64; PACKET_MAX_SHARDS] =
    [const { AtomicU64::new(0) }; PACKET_MAX_SHARDS];
static PACKET_SOFTIRQ_LAST_READY_TSC: [AtomicU64; PACKET_MAX_SHARDS] =
    [const { AtomicU64::new(0) }; PACKET_MAX_SHARDS];
static PACKET_SOFTIRQ_LAST_RUN_TSC: [AtomicU64; PACKET_MAX_SHARDS] =
    [const { AtomicU64::new(0) }; PACKET_MAX_SHARDS];
static PACKET_SOFTIRQ_LAST_PROGRESS_TSC: [AtomicU64; PACKET_MAX_SHARDS] =
    [const { AtomicU64::new(0) }; PACKET_MAX_SHARDS];

const PACKET_SOFTIRQ_WORKER_ABSENT: u8 = 0;
const PACKET_SOFTIRQ_WORKER_SPAWNING: u8 = 1;
const PACKET_SOFTIRQ_WORKER_REGISTERED: u8 = 2;
const PACKET_SOFTIRQ_SOURCE_EXTERNAL_WAKE: u64 = 1 << 63;

macro_rules! profile_inc {
    ($field:ident) => {
        profile_inc!($field, 1u64)
    };
    ($field:ident, $delta:expr) => {{
        if packet_profile_enabled() {
            unsafe {
                let field = core::ptr::addr_of_mut!((*device_profile_ptr()).$field);
                let value = ptr::read_volatile(field);
                ptr::write_volatile(field, value.saturating_add($delta as u64));
            }
        }
    }};
}

macro_rules! profile_max {
    ($field:ident, $value:expr) => {{
        if packet_profile_enabled() {
            unsafe {
                let field = core::ptr::addr_of_mut!((*device_profile_ptr()).$field);
                let current = ptr::read_volatile(field);
                ptr::write_volatile(field, current.max($value as u64));
            }
        }
    }};
}

#[derive(Debug, Clone)]
struct QueuedPacket {
    data: Vec<u8>,
    flags: u16,
    offset: usize,
}

struct NetState {
    next_seq: u32,
    completed: BTreeMap<u32, NetCompletion>,
    pending_accept: BTreeMap<u32, u32>,
    rx_queues: Vec<VecDeque<QueuedPacket>>,
}

impl NetState {
    fn new() -> Self {
        let mut rx_queues = Vec::with_capacity(NET_MAX_CONNS as usize + 1);
        for _ in 0..=NET_MAX_CONNS {
            rx_queues.push(VecDeque::new());
        }

        Self {
            next_seq: 1,
            completed: BTreeMap::new(),
            pending_accept: BTreeMap::new(),
            rx_queues,
        }
    }

    fn alloc_seq(&mut self) -> u32 {
        let seq = self.next_seq;
        self.next_seq = self.next_seq.wrapping_add(1).max(1);
        seq
    }
}

fn ensure_net_state(state: &mut Option<NetState>) -> &mut NetState {
    if state.is_none() {
        *state = Some(NetState::new());
    }
    state.as_mut().unwrap()
}

#[derive(Clone, Copy)]
struct PacketNetConfig {
    mac: [u8; 6],
    ipv4: u32,
    netmask: u32,
    gateway: u32,
    mtu: u16,
    shard_count: usize,
}

struct SharedMemDevice {
    shard_id: usize,
    mtu: u16,
    direct_rx: bool,
    ingress: VecDeque<Vec<u8>>,
}

/// A single smoltcp poll emits at most one egress packet per socket. Keep a
/// bounded Caladan-style drain budget so bulk TCP progress batches without
/// turning idle waits back into runnable spin.
const PACKET_STACK_POLL_BUDGET: usize = 64;

/// Caladan keeps a runtime core active for a tiny polling window before
/// parking so I/O bursts can complete without one host wake per packet. Keep
/// the same shape here, but gate it on explicit Packet waiter interest so idle
/// VMs still cede promptly. The 16us default is calibrated from small-message
/// Packet TCP: 2us caused avoidable HLT/PIO churn, while 32us over-held.
const PACKET_ACTIVE_POLL_US: u64 = 16;

/// Optional diagnostic busy-poll window before a vCPU with only Packet waiters
/// yields to the host. Default off: unconditional spinning regresses sparse LC
/// traffic and must be enabled only for controlled A/B runs.
const PACKET_IDLE_POLL_US: u64 = 0;

/// Optional diagnostic resident-hold window before a vCPU with only Packet
/// waiters yields to the host. Unlike active polling, this keeps the vCPU in
/// the normal Running/HLT path for a short post-progress quiet window. Default
/// off until benchmark data proves a safe workload-agnostic value.
const PACKET_RESIDENT_HOLD_US: u64 = 0;

/// Keep Packet softirq progress bounded in the scheduler. A call into
/// `PacketStack::poll()` already contains `PACKET_STACK_POLL_BUDGET`
/// smoltcp iterations, so this limit is deliberately small.
const PACKET_SOFTIRQ_POLL_CALL_BUDGET: u64 = 8;

/// smoltcp uses this value to cap TCP advertised windows. Advertising one
/// packet made bulk transfers run as one-MSS-per-wake despite a 256-slot ring.
const PACKET_DEVICE_MAX_BURST: usize = (NET_DESC_RING_LEN as usize) / 2;

/// Keep enough TCP data in flight to amortize zero-core wake and same-host
/// switching latency. 16 KiB made bulk throughput sensitive to one wake cycle.
const PACKET_TCP_BUFFER_BYTES: usize = 256 * 1024;

/// smoltcp exposes listening via TCP sockets; allocating one 256 KiB RX/TX pair
/// for every guest-requested backlog entry would let application-level backlog
/// hints consume gigabytes inside small VMs. Keep the Packet listener's actual
/// socket pool bounded and let host/client retries absorb larger admission
/// bursts until we add a lighter-weight SYN backlog.
const PACKET_LISTEN_BACKLOG_CAP: usize = 64;
const PACKET_MAX_SHARDS: usize = PACKET_RUNTIME_MAX_LANES;
const PACKET_SHARD_INGRESS_CAP: usize = 512;
const PACKET_RX_DISPATCH_BUDGET: usize = NET_DESC_RING_LEN as usize;
const PACKET_HANDLE_LOCAL_BITS: u32 = 24;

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

const _: () = assert!(packet_per_shard_listen_backlog(4096, 8) == 8);
const _: () = assert!(packet_per_shard_listen_backlog(4096, 8) * 8 == PACKET_LISTEN_BACKLOG_CAP);
const _: () = assert!(packet_per_shard_listen_backlog(8, 8) == 1);
const _: () = assert!(packet_per_shard_listen_backlog(0, 8) == 1);
const _: () = assert!(packet_per_shard_listen_backlog(4096, 1) == 64);
const PACKET_HANDLE_LOCAL_MASK: u32 = (1u32 << PACKET_HANDLE_LOCAL_BITS) - 1;

struct SharedMemRxToken {
    ring: *mut NetQueueHeader,
    tail: u32,
    size: u32,
    data: *const u8,
    len: usize,
    released: bool,
}

struct QueuedRxToken {
    data: Vec<u8>,
}

enum PacketRxToken {
    Shared(SharedMemRxToken),
    Queued(QueuedRxToken),
}

struct SharedMemTxToken {
    ring: *mut NetQueueHeader,
    desc_slot: *mut NetPacketDesc,
    slot: u32,
    size: u32,
    queue_id: u16,
    buf_idx: u32,
    data: *mut u8,
}

impl Device for SharedMemDevice {
    type RxToken<'a>
        = PacketRxToken
    where
        Self: 'a;
    type TxToken<'a>
        = SharedMemTxToken
    where
        Self: 'a;

    fn receive(
        &mut self,
        _timestamp: SmolInstant,
    ) -> Option<(Self::RxToken<'_>, Self::TxToken<'_>)> {
        let tx = reserve_packet_tx_token(self.shard_id)?;
        let rx = self.reserve_rx_token()?;
        Some((rx, tx))
    }

    fn transmit(&mut self, _timestamp: SmolInstant) -> Option<Self::TxToken<'_>> {
        reserve_packet_tx_token(self.shard_id)
    }

    fn capabilities(&self) -> DeviceCapabilities {
        let mut caps = DeviceCapabilities::default();
        caps.max_transmission_unit = self.mtu as usize + 14;
        caps.max_burst_size = Some(PACKET_DEVICE_MAX_BURST);
        caps.medium = Medium::Ethernet;
        caps
    }
}

impl SharedMemDevice {
    fn new(shard_id: usize, mtu: u16, direct_rx: bool) -> Self {
        Self {
            shard_id,
            mtu,
            direct_rx,
            ingress: VecDeque::new(),
        }
    }

    fn reserve_rx_token(&mut self) -> Option<PacketRxToken> {
        if let Some(data) = self.ingress.pop_front() {
            if self.shard_id < PACKET_MAX_SHARDS {
                PACKET_SHARD_INGRESS_QUEUED[self.shard_id]
                    .store(self.ingress.len() as u64, Ordering::Release);
            }
            return Some(PacketRxToken::Queued(QueuedRxToken { data }));
        }
        if self.direct_rx {
            return reserve_packet_rx_token(self.shard_id).map(PacketRxToken::Shared);
        }
        None
    }

    fn push_ingress(&mut self, frame: Vec<u8>) -> bool {
        if self.ingress.len() >= PACKET_SHARD_INGRESS_CAP {
            return false;
        }
        self.ingress.push_back(frame);
        if self.shard_id < PACKET_MAX_SHARDS {
            PACKET_SHARD_INGRESS_QUEUED[self.shard_id]
                .store(self.ingress.len() as u64, Ordering::Release);
        }
        true
    }

    fn ingress_pending(&self) -> bool {
        !self.ingress.is_empty()
    }
}

impl RxToken for PacketRxToken {
    fn consume<R, F>(self, f: F) -> R
    where
        F: FnOnce(&[u8]) -> R,
    {
        match self {
            PacketRxToken::Shared(rx) => rx.consume(f),
            PacketRxToken::Queued(rx) => rx.consume(f),
        }
    }
}

impl RxToken for QueuedRxToken {
    fn consume<R, F>(self, f: F) -> R
    where
        F: FnOnce(&[u8]) -> R,
    {
        f(&self.data)
    }
}

impl RxToken for SharedMemRxToken {
    fn consume<R, F>(mut self, f: F) -> R
    where
        F: FnOnce(&[u8]) -> R,
    {
        let data = unsafe { core::slice::from_raw_parts(self.data, self.len) };
        let result = f(data);
        self.release();
        result
    }
}

impl TxToken for SharedMemTxToken {
    fn consume<R, F>(self, len: usize, f: F) -> R
    where
        F: FnOnce(&mut [u8]) -> R,
    {
        let tx_len = len.min(NET_PACKET_BUF_SIZE);
        let buf = unsafe { core::slice::from_raw_parts_mut(self.data, tx_len) };
        let result = f(buf);
        publish_packet_tx_slot(
            self.ring,
            self.desc_slot,
            self.slot,
            self.size,
            self.queue_id,
            self.buf_idx,
            tx_len,
        );
        result
    }
}

impl SharedMemRxToken {
    fn as_slice(&self) -> &[u8] {
        unsafe { core::slice::from_raw_parts(self.data, self.len) }
    }

    fn release(&mut self) {
        if self.released {
            return;
        }
        let next_tail = (self.tail + 1) & (self.size - 1);
        atomic::fence(Ordering::Release);
        unsafe {
            ptr::write_volatile(&mut (*self.ring).tail, next_tail);
        }
        self.released = true;
    }
}

impl Drop for SharedMemRxToken {
    fn drop(&mut self) {
        self.release();
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum PacketDispatchResult {
    Dispatched,
    Contended,
    Dropped,
}

struct PacketWaitEvent {
    generation: Mutex<u64>,
    condvar: Condvar,
}

impl PacketWaitEvent {
    const fn new() -> Self {
        Self {
            generation: Mutex::new(0),
            condvar: Condvar::new(),
        }
    }

    fn snapshot(&self) -> u64 {
        *self.generation.lock()
    }

    fn signal(&self) {
        self.signal_with_notify_all(false);
    }

    fn signal_all(&self) {
        self.signal_with_notify_all(true);
    }

    fn signal_with_notify_all(&self, notify_all: bool) {
        let mut generation = self.generation.lock();
        *generation = generation.wrapping_add(1);
        if notify_all {
            self.condvar.notify_all();
        } else {
            self.condvar.notify_one();
        }
        profile_inc!(readiness_wake_signals);
        if notify_all {
            profile_inc!(readiness_wake_all_signals);
        } else {
            profile_inc!(readiness_wake_one_signals);
        }
    }

    fn wait_for_change(&self, observed: u64) {
        let mut generation = self.generation.lock();
        while *generation == observed {
            generation = self.condvar.wait_external_io(generation);
        }
    }
}

struct PacketStreamWaiters {
    rx_ready: PacketWaitEvent,
    tx_ready: PacketWaitEvent,
    connect_ready: PacketWaitEvent,
    closed: PacketWaitEvent,
}

impl PacketStreamWaiters {
    const fn new() -> Self {
        Self {
            rx_ready: PacketWaitEvent::new(),
            tx_ready: PacketWaitEvent::new(),
            connect_ready: PacketWaitEvent::new(),
            closed: PacketWaitEvent::new(),
        }
    }

    fn signal_all(&self) {
        self.rx_ready.signal_all();
        self.tx_ready.signal_all();
        self.connect_ready.signal_all();
        self.closed.signal_all();
    }
}

struct PacketListenerWaiters {
    accept_ready: PacketWaitEvent,
    closed: PacketWaitEvent,
}

impl PacketListenerWaiters {
    const fn new() -> Self {
        Self {
            accept_ready: PacketWaitEvent::new(),
            closed: PacketWaitEvent::new(),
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
                PacketDeferredSignal::StreamRx(waiters) => waiters.rx_ready.signal(),
                PacketDeferredSignal::StreamTx(waiters) => waiters.tx_ready.signal(),
                PacketDeferredSignal::StreamConnect(waiters) => waiters.connect_ready.signal(),
                PacketDeferredSignal::StreamAll(waiters) => waiters.signal_all(),
                PacketDeferredSignal::ListenerAccept(waiters) => waiters.accept_ready.signal(),
            }
        }
    }
}

#[derive(Clone, Copy, Default)]
struct PacketStreamReady {
    rx: bool,
    tx: bool,
    connect: bool,
    closed: bool,
}

struct PacketStreamState {
    handle: SocketHandle,
    waiters: Arc<PacketStreamWaiters>,
    ready: PacketStreamReady,
}

struct PacketListener {
    port: u16,
    backlog: usize,
    listen_handles: Vec<SocketHandle>,
    accepted: VecDeque<SocketHandle>,
    waiters: Arc<PacketListenerWaiters>,
    accept_ready: bool,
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

#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd)]
struct PacketFlowKey {
    local_port: u16,
    remote_ip: u32,
    remote_port: u16,
}

struct PacketShard {
    shard_id: usize,
    shard_count: usize,
    device: SharedMemDevice,
    iface: Interface,
    sockets: SocketSet<'static>,
    streams: BTreeMap<u32, PacketStreamState>,
    listeners: BTreeMap<u32, PacketListener>,
    next_stream_id: u32,
    next_listener_id: u32,
    next_ephemeral_port: u16,
}

impl PacketShard {
    fn new(config: PacketNetConfig, shard_id: usize, shard_count: usize, direct_rx: bool) -> Self {
        let mut device = SharedMemDevice::new(shard_id, config.mtu, direct_rx);
        let mut smol_config =
            SmolConfig::new(HardwareAddress::Ethernet(EthernetAddress(config.mac)));
        smol_config.random_seed =
            crate::metrics::read_tsc_serialized() ^ ((shard_id as u64 + 1) << 32);
        let mut iface = Interface::new(smol_config, &mut device, smol_now());
        let ipv4 = ipv4_from_u32(config.ipv4);
        let netmask = ipv4_from_u32(config.netmask);
        let cidr = smoltcp::wire::Ipv4Cidr::from_netmask(ipv4, netmask)
            .map(IpCidr::Ipv4)
            .unwrap_or_else(|_| IpCidr::new(IpAddress::Ipv4(ipv4), 24));
        iface.update_ip_addrs(|addrs| {
            let _ = addrs.push(cidr);
        });
        if config.gateway != 0 {
            let _ = iface
                .routes_mut()
                .add_default_ipv4_route(ipv4_from_u32(config.gateway));
        }

        Self {
            shard_id,
            shard_count: shard_count.max(1),
            device,
            iface,
            sockets: SocketSet::new(Vec::new()),
            streams: BTreeMap::new(),
            listeners: BTreeMap::new(),
            next_stream_id: 1,
            next_listener_id: 1,
            next_ephemeral_port: 49152u16.saturating_add(shard_id as u16),
        }
    }

    fn poll_report(&mut self) -> PacketPollReport {
        let mut made_progress = false;
        let mut iterations = 0u64;
        let mut hit_iteration_budget = true;
        for _ in 0..PACKET_STACK_POLL_BUDGET {
            iterations = iterations.saturating_add(1);
            match self
                .iface
                .poll(smol_now(), &mut self.device, &mut self.sockets)
            {
                PollResult::None => {
                    hit_iteration_budget = false;
                    break;
                }
                PollResult::SocketStateChanged => made_progress = true,
            }
        }
        let budget_exhausted = hit_iteration_budget
            && (self.device.ingress_pending()
                || (self.device.direct_rx && packet_lane_rx_pending(self.shard_id))
                || self.has_due_runtime_timer());
        profile_inc!(poll_calls);
        profile_inc!(poll_iterations, iterations);
        if made_progress {
            profile_inc!(poll_progress_calls);
        }
        if budget_exhausted {
            profile_inc!(poll_budget_exhausted);
        }
        let mut signals = PacketDeferredSignals::default();
        self.signal_readiness(&mut signals);
        self.drain_listener_accepts(&mut signals);
        self.refresh_timer_deadline();
        PacketPollReport {
            outcome: PacketPollOutcome {
                made_progress,
                iterations,
                budget_exhausted,
                lock_contended: false,
            },
            signals,
        }
    }

    fn poll_delay_us(&mut self) -> Option<u64> {
        self.iface
            .poll_delay(smol_now(), &self.sockets)
            .map(|delay| delay.total_micros())
    }

    fn socket_has_runtime_timer(socket: &tcp::Socket) -> bool {
        !matches!(socket.state(), tcp::State::Closed | tcp::State::Listen)
    }

    fn has_runtime_timer_interest(&self) -> bool {
        self.streams.values().any(|stream| {
            Self::socket_has_runtime_timer(self.sockets.get::<tcp::Socket>(stream.handle))
        }) || self.listeners.values().any(|listener| {
            listener
                .listen_handles
                .iter()
                .chain(listener.accepted.iter())
                .any(|handle| {
                    Self::socket_has_runtime_timer(self.sockets.get::<tcp::Socket>(*handle))
                })
        })
    }

    fn runtime_poll_delay_us(&mut self) -> Option<u64> {
        if self.has_runtime_timer_interest() {
            self.poll_delay_us()
        } else {
            None
        }
    }

    fn has_due_runtime_timer(&mut self) -> bool {
        if packet_shard_tx_full(self.shard_id) {
            return false;
        }
        self.runtime_poll_delay_us() == Some(0)
    }

    fn refresh_timer_deadline(&mut self) {
        let deadline = if packet_shard_tx_full(self.shard_id) {
            0
        } else {
            self.runtime_poll_delay_us()
                .map(|delay_us| {
                    let now_tsc = crate::metrics::read_tsc_serialized();
                    let delay_cycles = delay_us
                        .saturating_mul(crate::sched::current_tsc_khz().max(1))
                        .saturating_div(1_000);
                    now_tsc.saturating_add(delay_cycles)
                })
                .unwrap_or(0)
        };
        if self.shard_id < PACKET_MAX_SHARDS {
            PACKET_SHARD_TIMER_DEADLINES[self.shard_id].store(deadline, Ordering::Release);
        }
    }

    fn stream_ready(&self, handle: SocketHandle) -> PacketStreamReady {
        let socket = self.sockets.get::<tcp::Socket>(handle);
        let active = socket.is_active();
        PacketStreamReady {
            rx: socket.can_recv() || !active,
            tx: socket.can_send() && active,
            connect: socket.state() == tcp::State::Established || !active,
            closed: !active,
        }
    }

    fn signal_readiness(&mut self, signals: &mut PacketDeferredSignals) {
        let stream_ids: Vec<_> = self.streams.keys().copied().collect();
        for stream_id in stream_ids {
            let Some((handle, previous, waiters)) = self
                .streams
                .get(&stream_id)
                .map(|stream| (stream.handle, stream.ready, Arc::clone(&stream.waiters)))
            else {
                continue;
            };
            let ready = self.stream_ready(handle);
            if let Some(stream) = self.streams.get_mut(&stream_id) {
                stream.ready = ready;
            }
            if ready.closed && !previous.closed {
                signals.stream_all(waiters);
                continue;
            }
            if ready.rx && !previous.rx {
                signals.stream_rx(Arc::clone(&waiters));
            }
            if ready.tx && !previous.tx {
                signals.stream_tx(Arc::clone(&waiters));
            }
            if ready.connect && !previous.connect {
                signals.stream_connect(waiters);
            }
        }
    }

    fn drain_listener_accepts(&mut self, signals: &mut PacketDeferredSignals) {
        let listener_ids: Vec<_> = self.listeners.keys().copied().collect();
        for listener_id in listener_ids {
            loop {
                let established = {
                    let Some(listener) = self.listeners.get(&listener_id) else {
                        break;
                    };
                    listener.listen_handles.iter().position(|handle| {
                        self.sockets.get::<tcp::Socket>(*handle).state() == tcp::State::Established
                    })
                };
                let Some(pos) = established else {
                    break;
                };

                let Some(listener) = self.listeners.get_mut(&listener_id) else {
                    break;
                };
                let should_signal = listener.accepted.is_empty();
                let handle = listener.listen_handles.remove(pos);
                listener.accepted.push_back(handle);
                listener.accept_ready = true;
                if should_signal {
                    signals.listener_accept(Arc::clone(&listener.waiters));
                }
            }
        }
    }

    fn add_tcp_socket(&mut self) -> SocketHandle {
        let rx_buffer = tcp::SocketBuffer::new(vec![0u8; PACKET_TCP_BUFFER_BYTES]);
        let tx_buffer = tcp::SocketBuffer::new(vec![0u8; PACKET_TCP_BUFFER_BYTES]);
        let mut socket = tcp::Socket::new(rx_buffer, tx_buffer);
        // HyperFlux Packet is a low-latency shared-memory/DPDK path. smoltcp's
        // default 10ms delayed ACK and Nagle settings are reasonable for tiny
        // embedded links, but they badly distort Linux-host TCP pacing in the
        // AF_PACKET path.
        socket.set_ack_delay(None);
        socket.set_nagle_enabled(false);
        self.sockets.add(socket)
    }

    fn alloc_stream_id(&mut self, handle: SocketHandle) -> u32 {
        let id = self.next_stream_id;
        self.next_stream_id = self.next_stream_id.wrapping_add(1).max(1);
        self.streams.insert(
            id,
            PacketStreamState {
                handle,
                waiters: Arc::new(PacketStreamWaiters::new()),
                ready: PacketStreamReady::default(),
            },
        );
        id
    }

    fn alloc_ephemeral_port(&mut self) -> u16 {
        let port = self.next_ephemeral_port;
        let next = self.next_ephemeral_port as usize + self.shard_count;
        self.next_ephemeral_port = if next > 65535 {
            49152u16.saturating_add(self.shard_id as u16)
        } else {
            next as u16
        };
        port
    }

    fn connect(&mut self, addr: SocketAddrV4, local_port: u16) -> Result<u32, NetError> {
        let handle = self.add_tcp_socket();
        let remote = IpEndpoint::new(
            IpAddress::Ipv4(ipv4_from_u32(addr.ip().into_u32())),
            addr.port(),
        );
        {
            let socket = self.sockets.get_mut::<tcp::Socket>(handle);
            socket
                .connect(self.iface.context(), remote, local_port)
                .map_err(|_| NetError::NetworkUnreachable)?;
        }
        Ok(self.alloc_stream_id(handle))
    }

    fn alloc_ephemeral_port_for_reply_lane(
        &mut self,
        local_ip: u32,
        remote_ip: u32,
        remote_port: u16,
        desired_shard: usize,
    ) -> u16 {
        let max_attempts = (u16::MAX as usize).saturating_sub(49152) + 1;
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

    fn add_listen_socket(&mut self, port: u16) -> Result<SocketHandle, NetError> {
        let handle = self.add_tcp_socket();
        self.sockets
            .get_mut::<tcp::Socket>(handle)
            .listen(port)
            .map_err(|_| NetError::AddrInUse)?;
        Ok(handle)
    }

    fn listen(
        &mut self,
        port: u16,
        backlog: usize,
        waiters: Arc<PacketListenerWaiters>,
    ) -> Result<u32, NetError> {
        let backlog = backlog.max(1).min(PACKET_LISTEN_BACKLOG_CAP);
        let listener_id = self.next_listener_id;
        self.next_listener_id = self.next_listener_id.wrapping_add(1).max(1);
        let mut handles = Vec::with_capacity(backlog);
        for _ in 0..backlog {
            handles.push(self.add_listen_socket(port)?);
        }
        self.listeners.insert(
            listener_id,
            PacketListener {
                port,
                backlog,
                listen_handles: handles,
                accepted: VecDeque::new(),
                waiters,
                accept_ready: false,
            },
        );
        Ok(listener_id)
    }

    fn refill_listener(&mut self, listener_id: u32) {
        let (port, target) = match self.listeners.get(&listener_id) {
            Some(listener) => (
                listener.port,
                listener
                    .backlog
                    .saturating_sub(listener.listen_handles.len() + listener.accepted.len()),
            ),
            None => return,
        };
        for _ in 0..target {
            let Ok(new_handle) = self.add_listen_socket(port) else {
                break;
            };
            if let Some(listener) = self.listeners.get_mut(&listener_id) {
                listener.listen_handles.push(new_handle);
            }
        }
    }

    fn try_accept(
        &mut self,
        listener_id: u32,
    ) -> Result<(Option<u32>, PacketDeferredSignals), NetError> {
        let mut signals = PacketDeferredSignals::default();
        signals.extend(self.poll_report().signals);
        let handle = {
            let Some(listener) = self.listeners.get_mut(&listener_id) else {
                return Err(NetError::BadConnId);
            };
            let Some(handle) = listener.accepted.pop_front() else {
                return Ok((None, signals));
            };
            listener.accept_ready = !listener.accepted.is_empty();
            handle
        };
        self.refill_listener(listener_id);
        let stream_id = self.alloc_stream_id(handle);
        self.refresh_timer_deadline();
        Ok((Some(stream_id), signals))
    }

    fn stream_handle(&self, stream_id: u32) -> Result<SocketHandle, NetError> {
        self.streams
            .get(&stream_id)
            .map(|stream| stream.handle)
            .ok_or(NetError::BadConnId)
    }

    fn stream_waiters(&self, stream_id: u32) -> Result<Arc<PacketStreamWaiters>, NetError> {
        self.streams
            .get(&stream_id)
            .map(|stream| Arc::clone(&stream.waiters))
            .ok_or(NetError::BadConnId)
    }

    fn close_stream(&mut self, stream_id: u32) -> Option<Arc<PacketStreamWaiters>> {
        if let Some(stream) = self.streams.remove(&stream_id) {
            self.sockets.get_mut::<tcp::Socket>(stream.handle).close();
            self.refresh_timer_deadline();
            return Some(stream.waiters);
        }
        None
    }

    fn close_listener(&mut self, listener_id: u32) -> Option<Arc<PacketListenerWaiters>> {
        if let Some(listener) = self.listeners.remove(&listener_id) {
            for handle in listener.listen_handles {
                self.sockets.get_mut::<tcp::Socket>(handle).close();
            }
            for handle in listener.accepted {
                self.sockets.get_mut::<tcp::Socket>(handle).close();
            }
            self.refresh_timer_deadline();
            return Some(listener.waiters);
        }
        None
    }
}

struct PacketListenerGroup {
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
    shards: Vec<Mutex<PacketShard>>,
    listeners: Mutex<PacketListenerTable>,
    next_connect_shard: AtomicUsize,
    next_unhashable_shard: AtomicUsize,
    flow_shards: Mutex<BTreeMap<PacketFlowKey, usize>>,
}

impl PacketRuntime {
    fn new(config: PacketNetConfig) -> Self {
        let shard_count = config.shard_count.max(1).min(PACKET_MAX_SHARDS);
        let mut shards = Vec::with_capacity(shard_count);
        for shard_id in 0..shard_count {
            shards.push(Mutex::new(PacketShard::new(
                config,
                shard_id,
                shard_count,
                true,
            )));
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
        let Some(shard_lock) = self.shards.get(shard_id) else {
            return PacketPollOutcome::default();
        };
        let report = {
            let mut shard = shard_lock.lock();
            shard.poll_report()
        };
        let outcome = report.outcome;
        report.signals.fire();
        publish_packet_timer_deadline_from_shards(self.shard_count);
        outcome
    }

    fn try_poll_shard(&self, shard_id: usize) -> Option<PacketPollOutcome> {
        let shard_lock = self.shards.get(shard_id)?;
        let report = {
            let Some(mut shard) = shard_lock.try_lock() else {
                profile_inc!(softirq_owner_contention);
                profile_inc!(softirq_shard_lock_contention);
                return None;
            };
            shard.poll_report()
        };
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

    fn assigned_due_timer(&self, vcpu_id: usize, active_lane_mask: u64) -> bool {
        for shard_id in 0..self.shard_count {
            if packet_vcpu_owns_logical_lane(self.shard_count, active_lane_mask, vcpu_id, shard_id)
                && packet_shard_timer_due(shard_id)
            {
                return true;
            }
        }
        false
    }

    fn has_pending_ingress(&self, shard_id: usize) -> bool {
        PACKET_SHARD_INGRESS_QUEUED
            .get(shard_id)
            .is_some_and(|pending| pending.load(Ordering::Acquire) != 0)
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
        for _ in 0..PACKET_RX_DISPATCH_BUDGET {
            let Some(token) = reserve_packet_rx_token(0) else {
                break;
            };
            let frame = token.as_slice().to_vec();
            match self.dispatch_frame(frame) {
                PacketDispatchResult::Dispatched => {
                    dispatched = true;
                    frames = frames.saturating_add(1);
                }
                PacketDispatchResult::Dropped => {}
                PacketDispatchResult::Contended => {
                    // Keep the RX descriptor live so a later softirq pass can
                    // retry without dropping the packet. This mirrors the
                    // nonblocking Caladan softirq shape: do not park the
                    // scheduler/softirq path behind an application-held shard.
                    core::mem::forget(token);
                    break;
                }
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
        if let Some(cache_update) =
            arp_request_cache_update(&frame, self.config.ipv4, self.config.mac)
        {
            let mut result = self.push_frame_to_shard(0, frame);
            for shard_id in 1..self.shard_count {
                let shard_result = self.push_frame_to_shard(shard_id, cache_update.clone());
                if shard_result == PacketDispatchResult::Contended {
                    result = PacketDispatchResult::Contended;
                }
            }
            profile_inc!(
                rx_dispatch_arp_fanout,
                self.shard_count.saturating_sub(1) as u64
            );
            return result;
        }

        let mut targets = [usize::MAX; PACKET_MAX_SHARDS];
        let target_count = self.route_frame(&frame, &mut targets);
        if target_count == 0 {
            return PacketDispatchResult::Dropped;
        }

        let mut frame = Some(frame);
        let mut result = PacketDispatchResult::Dispatched;
        for idx in 0..target_count {
            let shard_id = targets[idx];
            let data = if idx + 1 == target_count {
                frame.take().unwrap_or_default()
            } else {
                frame.as_ref().cloned().unwrap_or_default()
            };
            let shard_result = self.push_frame_to_shard(shard_id, data);
            if shard_result == PacketDispatchResult::Contended {
                result = PacketDispatchResult::Contended;
            } else if shard_result == PacketDispatchResult::Dropped
                && result == PacketDispatchResult::Dispatched
            {
                result = PacketDispatchResult::Dropped;
            }
        }
        result
    }

    fn push_frame_to_shard(&self, shard_id: usize, frame: Vec<u8>) -> PacketDispatchResult {
        let Some(shard_lock) = self.shards.get(shard_id) else {
            increment_device_status(|status| {
                status.rx_drops = status.rx_drops.saturating_add(1);
                status.last_error = NetError::BadConnId as u32;
            });
            profile_inc!(rx_dispatch_drops);
            return PacketDispatchResult::Dropped;
        };
        let Some(mut shard) = shard_lock.try_lock() else {
            profile_inc!(softirq_owner_contention);
            profile_inc!(softirq_shard_lock_contention);
            return PacketDispatchResult::Contended;
        };
        let pushed = shard.device.push_ingress(frame);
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
        if let Some(route) = classify_arp_route(frame, self.config.ipv4, self.shard_count) {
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
            let shard_id =
                self.next_unhashable_shard.fetch_add(1, Ordering::Relaxed) % self.shard_count;
            shard_id
        };
        targets[0] = shard_id;
        1
    }

    fn connect(&self, addr: SocketAddrV4) -> Result<u32, NetError> {
        let shard_id = self.next_connect_shard.fetch_add(1, Ordering::Relaxed) % self.shard_count;
        let (local_id, key, signals) = {
            let mut shard = self.shards[shard_id].lock();
            let local_port = shard.alloc_ephemeral_port_for_reply_lane(
                self.config.ipv4,
                addr.ip().into_u32(),
                addr.port(),
                shard_id,
            );
            let local_id = shard.connect(addr, local_port)?;
            let key = Self::stream_flow_key_from_shard(&shard, local_id);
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
        let handle = shard.streams.get(&local_id)?.handle;
        let socket = shard.sockets.get::<tcp::Socket>(handle);
        let local = socket.local_endpoint()?;
        let remote = socket.remote_endpoint()?;
        let IpAddress::Ipv4(remote_ip) = remote.addr;
        Some(PacketFlowKey {
            local_port: local.port,
            remote_ip: ipv4_to_u32(remote_ip),
            remote_port: remote.port,
        })
    }

    fn listen(&self, port: u16, backlog: usize) -> Result<u32, NetError> {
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
            let result =
                self.shards[shard_id]
                    .lock()
                    .listen(port, per_shard_backlog, Arc::clone(&waiters));
            match result {
                Ok(local_id) => local_ids.push((shard_id, local_id)),
                Err(err) => {
                    for (rollback_shard, rollback_id) in local_ids {
                        let _ = self.shards[rollback_shard]
                            .lock()
                            .close_listener(rollback_id);
                    }
                    return Err(err);
                }
            }
        }
        self.listeners.lock().listeners.insert(
            listener_id,
            PacketListenerGroup {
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
                let mut shard = self.shards[shard_id].lock();
                let (accepted, signals) = shard.try_accept(local_id)?;
                let key = accepted.and_then(|local_stream_id| {
                    Self::stream_flow_key_from_shard(&shard, local_stream_id)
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

    fn stream_waiters(&self, stream_id: u32) -> Result<Arc<PacketStreamWaiters>, NetError> {
        let (shard_id, local_id) = self.decode_handle(stream_id)?;
        self.shards[shard_id].lock().stream_waiters(local_id)
    }

    fn listener_waiters(&self, listener_id: u32) -> Result<Arc<PacketListenerWaiters>, NetError> {
        self.listeners
            .lock()
            .listeners
            .get(&listener_id)
            .map(|group| Arc::clone(&group.waiters))
            .ok_or(NetError::BadConnId)
    }

    fn stream_ready_state(&self, stream_id: u32) -> Result<PacketStreamReady, NetError> {
        let (shard_id, local_id) = self.decode_handle(stream_id)?;
        let (ready, signals) = {
            let mut shard = self.shards[shard_id].lock();
            let signals = shard.poll_report().signals;
            let handle = shard.stream_handle(local_id)?;
            (shard.stream_ready(handle), signals)
        };
        signals.fire();
        publish_packet_timer_deadline_from_shards(self.shard_count);
        Ok(ready)
    }

    fn try_send(&self, stream_id: u32, data: &[u8]) -> Result<Option<usize>, NetError> {
        let (shard_id, local_id) = self.decode_handle(stream_id)?;
        let (result, signals, schedule_worker) = {
            let mut shard = self.shards[shard_id].lock();
            let handle = shard.stream_handle(local_id)?;
            let waiters = shard.stream_waiters(local_id)?;
            let mut signals = PacketDeferredSignals::default();
            let mut schedule_worker = false;
            let mut written = {
                let socket = shard.sockets.get_mut::<tcp::Socket>(handle);
                if socket.can_send() {
                    Some(
                        socket
                            .send_slice(data)
                            .map_err(|_| NetError::ConnectionRefused)?,
                    )
                } else {
                    None
                }
            };
            // In worker mode, miss-side polling belongs to the Packet softirq
            // worker. Let the application park so the worker can run at the
            // runqueue head instead of racing it on the same shard lock.
            if written.is_none() {
                if packet_softirq_workers_enabled() {
                    schedule_worker = true;
                } else {
                    signals.extend(shard.poll_report().signals);
                    let socket = shard.sockets.get_mut::<tcp::Socket>(handle);
                    if socket.can_send() {
                        written = Some(
                            socket
                                .send_slice(data)
                                .map_err(|_| NetError::ConnectionRefused)?,
                        );
                    }
                }
            }
            if let Some(written) = written {
                if written > 0 {
                    profile_inc!(try_send_bytes, written as u64);
                }
                signals.extend(shard.poll_report().signals);
                if shard.sockets.get::<tcp::Socket>(handle).can_send() {
                    signals.stream_tx(waiters);
                }
                ((written > 0).then_some(written), signals, schedule_worker)
            } else {
                profile_inc!(try_send_would_block);
                (None, signals, schedule_worker)
            }
        };
        signals.fire();
        if schedule_worker {
            packet_softirq_schedule_target_lane_after_app_miss(shard_id);
        }
        publish_packet_timer_deadline_from_shards(self.shard_count);
        Ok(result)
    }

    fn try_recv(&self, stream_id: u32, buf: &mut [u8]) -> Result<Option<usize>, NetError> {
        let (shard_id, local_id) = self.decode_handle(stream_id)?;
        let (result, signals, schedule_worker) = {
            let mut shard = self.shards[shard_id].lock();
            let handle = shard.stream_handle(local_id)?;
            let waiters = shard.stream_waiters(local_id)?;
            let mut signals = PacketDeferredSignals::default();
            let mut schedule_worker = false;
            let mut recv_result = {
                let socket = shard.sockets.get_mut::<tcp::Socket>(handle);
                if socket.can_recv() {
                    Some(
                        socket
                            .recv_slice(buf)
                            .map_err(|_| NetError::ConnectionRefused)?,
                    )
                } else if !socket.is_active() {
                    Some(0)
                } else {
                    None
                }
            };
            // In worker mode, miss-side polling belongs to the Packet softirq
            // worker. Let the application park so the worker can run at the
            // runqueue head instead of racing it on the same shard lock.
            if recv_result.is_none() {
                if packet_softirq_workers_enabled() {
                    schedule_worker = true;
                } else {
                    signals.extend(shard.poll_report().signals);
                    let socket = shard.sockets.get_mut::<tcp::Socket>(handle);
                    recv_result = if socket.can_recv() {
                        Some(
                            socket
                                .recv_slice(buf)
                                .map_err(|_| NetError::ConnectionRefused)?,
                        )
                    } else if !socket.is_active() {
                        Some(0)
                    } else {
                        None
                    };
                }
            }
            if let Some(read) = recv_result {
                if read > 0 {
                    profile_inc!(try_recv_bytes, read as u64);
                }
                if read > 0 {
                    signals.extend(shard.poll_report().signals);
                    if shard.sockets.get::<tcp::Socket>(handle).can_recv() {
                        signals.stream_rx(waiters);
                    }
                }
                (Some(read), signals, schedule_worker)
            } else {
                profile_inc!(try_recv_would_block);
                (None, signals, schedule_worker)
            }
        };
        signals.fire();
        if schedule_worker {
            packet_softirq_schedule_target_lane_after_app_miss(shard_id);
        }
        publish_packet_timer_deadline_from_shards(self.shard_count);
        Ok(result)
    }

    fn close_stream(&self, stream_id: u32) {
        if let Ok((shard_id, local_id)) = self.decode_handle(stream_id) {
            let (key, waiters, signals) = {
                let mut shard = self.shards[shard_id].lock();
                let key = Self::stream_flow_key_from_shard(&shard, local_id);
                let waiters = shard.close_stream(local_id);
                let signals = shard.poll_report().signals;
                (key, waiters, signals)
            };
            if let Some(key) = key {
                self.flow_shards.lock().remove(&key);
            }
            if let Some(waiters) = waiters {
                waiters.signal_all();
            }
            signals.fire();
            publish_packet_timer_deadline_from_shards(self.shard_count);
        }
    }

    fn close_listener(&self, listener_id: u32) {
        let group = self.listeners.lock().listeners.remove(&listener_id);
        if let Some(group) = group {
            for (shard_id, local_id) in group.local_ids {
                let _ = self.shards[shard_id].lock().close_listener(local_id);
            }
            group.waiters.signal_all();
            publish_packet_timer_deadline_from_shards(self.shard_count);
        }
    }
}

enum PacketArpRoute {
    Owner,
    Fanout,
}

fn ipv4_to_u32(addr: Ipv4Address) -> u32 {
    u32::from_be_bytes(addr.octets())
}

fn classify_arp_route(frame: &[u8], local_ip: u32, shard_count: usize) -> Option<PacketArpRoute> {
    if shard_count <= 1 {
        return None;
    }
    let eth = EthernetFrame::new_checked(frame).ok()?;
    if eth.ethertype() != EthernetProtocol::Arp {
        return None;
    }
    let packet = ArpPacket::new_checked(eth.payload()).ok()?;
    let repr = ArpRepr::parse(&packet).ok()?;
    let ArpRepr::EthernetIpv4 {
        operation,
        target_protocol_addr,
        ..
    } = repr
    else {
        return None;
    };
    match operation {
        ArpOperation::Request if ipv4_to_u32(target_protocol_addr) == local_ip => {
            Some(PacketArpRoute::Owner)
        }
        ArpOperation::Reply => Some(PacketArpRoute::Fanout),
        _ => None,
    }
}

fn arp_request_cache_update(frame: &[u8], local_ip: u32, local_mac: [u8; 6]) -> Option<Vec<u8>> {
    if frame.len() < 42 {
        return None;
    }
    let eth = EthernetFrame::new_checked(frame).ok()?;
    if eth.ethertype() != EthernetProtocol::Arp {
        return None;
    }
    let packet = ArpPacket::new_checked(eth.payload()).ok()?;
    let repr = ArpRepr::parse(&packet).ok()?;
    let ArpRepr::EthernetIpv4 {
        operation,
        target_protocol_addr,
        ..
    } = repr
    else {
        return None;
    };
    if operation != ArpOperation::Request || ipv4_to_u32(target_protocol_addr) != local_ip {
        return None;
    }

    let mut reply = frame.to_vec();
    reply[0..6].copy_from_slice(&local_mac);
    reply[20..22].copy_from_slice(&2u16.to_be_bytes());
    reply[32..38].copy_from_slice(&local_mac);
    reply[38..42].copy_from_slice(&local_ip.to_be_bytes());
    Some(reply)
}

fn tcp_flow_key(frame: &[u8], local_ip: u32) -> Option<PacketFlowKey> {
    let eth = EthernetFrame::new_checked(frame).ok()?;
    if eth.ethertype() != EthernetProtocol::Ipv4 {
        return None;
    }
    let ipv4 = Ipv4Packet::new_checked(eth.payload()).ok()?;
    if ipv4.next_header() != IpProtocol::Tcp {
        return None;
    }
    let src_ip = ipv4_to_u32(ipv4.src_addr());
    let dst_ip = ipv4_to_u32(ipv4.dst_addr());
    let tcp = TcpPacket::new_checked(ipv4.payload()).ok()?;
    if dst_ip == local_ip {
        return Some(PacketFlowKey {
            local_port: tcp.dst_port(),
            remote_ip: src_ip,
            remote_port: tcp.src_port(),
        });
    }
    if src_ip == local_ip {
        return Some(PacketFlowKey {
            local_port: tcp.src_port(),
            remote_ip: dst_ip,
            remote_port: tcp.dst_port(),
        });
    }
    None
}

fn hash_flow_key(key: PacketFlowKey) -> u64 {
    let mut hash = 0xcbf2_9ce4_8422_2325u64;
    for byte in key
        .local_port
        .to_be_bytes()
        .into_iter()
        .chain(key.remote_ip.to_be_bytes())
        .chain(key.remote_port.to_be_bytes())
    {
        hash ^= byte as u64;
        hash = hash.wrapping_mul(0x0000_0100_0000_01b3);
    }
    hash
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
    let Some(deadline) = PACKET_SHARD_TIMER_DEADLINES.get(shard_id) else {
        return false;
    };
    let deadline = deadline.load(Ordering::Acquire);
    deadline != 0 && deadline <= crate::metrics::read_tsc_serialized()
}

fn packet_shard_tx_full(shard_id: usize) -> bool {
    PACKET_SHARD_TX_FULL
        .get(shard_id)
        .is_some_and(|full| full.load(Ordering::Acquire) != 0)
}

fn packet_any_shard_tx_full() -> bool {
    PACKET_SHARD_TX_FULL
        .iter()
        .any(|full| full.load(Ordering::Acquire) != 0)
}

fn packet_tx_space_needed_for_lane(vcpu_id: usize) -> bool {
    if !packet_mode_active() {
        return false;
    }
    let active_lane_mask = crate::thread::read_runtime_capacity_snapshot().active_mask;
    let Ok(runtime) = packet_runtime() else {
        return false;
    };
    if runtime.shard_count == 1 {
        return packet_shard_tx_full(0);
    }
    for shard_id in 0..runtime.shard_count {
        if packet_vcpu_owns_logical_lane(runtime.shard_count, active_lane_mask, vcpu_id, shard_id)
            && packet_shard_tx_full(shard_id)
        {
            return true;
        }
    }
    false
}

fn publish_packet_timer_deadline_from_shards(shard_count: usize) {
    let mut min_deadline = u64::MAX;
    for shard_id in 0..shard_count.min(PACKET_MAX_SHARDS) {
        if packet_shard_tx_full(shard_id) {
            continue;
        }
        let deadline = PACKET_SHARD_TIMER_DEADLINES[shard_id].load(Ordering::Acquire);
        if deadline != 0 {
            min_deadline = min_deadline.min(deadline);
        }
    }

    if min_deadline == u64::MAX {
        crate::runtime_deadline::clear_packet_tcp_deadline();
        profile_inc!(timer_deadline_clears);
        return;
    }

    crate::runtime_deadline::publish_packet_tcp_deadline(min_deadline);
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
fn host_socket_mode_active() -> bool {
    active_net_mode() == NetMode::HostSocket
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

fn update_packet_wake_interest(bits: u32, arm: bool) {
    if !packet_mode_active() {
        return;
    }

    let _guard = PACKET_WAKE_INTEREST_LOCK.lock();
    unsafe {
        let mut interest = ptr::read_volatile(wake_interest_ptr());
        if interest.abi_version != NET_ABI_VERSION {
            interest = NetWakeInterest::new();
        }

        if bits & NET_WAKE_INTEREST_RX != 0 {
            interest.rx_waiters = if arm {
                interest.rx_waiters.saturating_add(1)
            } else {
                interest.rx_waiters.saturating_sub(1)
            };
        }
        if bits & NET_WAKE_INTEREST_TX != 0 {
            interest.tx_waiters = if arm {
                interest.tx_waiters.saturating_add(1)
            } else {
                interest.tx_waiters.saturating_sub(1)
            };
        }
        if arm {
            interest.arm_count = interest.arm_count.saturating_add(1);
        } else {
            interest.clear_count = interest.clear_count.saturating_add(1);
        }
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
fn command_ring_header() -> *mut NetQueueHeader {
    let offset = unsafe { ptr::read_volatile(&(*region_header()).command_ring_offset) as u64 };
    (net_base() + offset) as *mut NetQueueHeader
}

#[inline]
fn completion_ring_header() -> *mut NetQueueHeader {
    let offset = unsafe { ptr::read_volatile(&(*region_header()).completion_ring_offset) as u64 };
    (net_base() + offset) as *mut NetQueueHeader
}

#[inline]
fn tx_ring_header() -> *mut NetQueueHeader {
    let offset = unsafe { ptr::read_volatile(&(*region_header()).tx_queue_offset) as u64 };
    (net_base() + offset) as *mut NetQueueHeader
}

#[inline]
fn rx_ring_header() -> *mut NetQueueHeader {
    let offset = unsafe { ptr::read_volatile(&(*region_header()).rx_queue_offset) as u64 };
    (net_base() + offset) as *mut NetQueueHeader
}

#[inline]
fn conn_table_entry(conn_id: u32) -> *mut NetConnEntry {
    let offset = unsafe { ptr::read_volatile(&(*region_header()).conn_table_offset) as u64 };
    let base = net_base() + offset;
    (base + (conn_id as u64) * core::mem::size_of::<NetConnEntry>() as u64) as *mut NetConnEntry
}

#[inline]
fn packet_buf_ptr(buf_idx: u32) -> *mut u8 {
    let header = unsafe { ptr::read_volatile(region_header()) };
    let base = net_base() + header.packet_arena_offset as u64;
    (base + (buf_idx as u64) * header.packet_buf_size as u64) as *mut u8
}

#[inline]
fn ring_slots_base<T>(header: *mut NetQueueHeader) -> usize {
    header as usize + core::mem::size_of::<NetQueueHeader>()
}

#[inline]
fn command_slot(index: u32) -> *mut NetCommand {
    let header = command_ring_header();
    (ring_slots_base::<NetCommand>(header) + index as usize * core::mem::size_of::<NetCommand>())
        as *mut NetCommand
}

#[inline]
fn completion_slot(index: u32) -> *mut NetCompletion {
    let header = completion_ring_header();
    (ring_slots_base::<NetCompletion>(header)
        + index as usize * core::mem::size_of::<NetCompletion>()) as *mut NetCompletion
}

#[inline]
fn tx_desc_slot(index: u32) -> *mut NetDesc {
    let header = tx_ring_header();
    (ring_slots_base::<NetDesc>(header) + index as usize * core::mem::size_of::<NetDesc>())
        as *mut NetDesc
}

#[inline]
fn rx_desc_slot(index: u32) -> *mut NetDesc {
    let header = rx_ring_header();
    (ring_slots_base::<NetDesc>(header) + index as usize * core::mem::size_of::<NetDesc>())
        as *mut NetDesc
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
    if meta.abi_version != NET_ABI_VERSION
        || meta.lane_id as usize != lane
        || meta.ring_len == 0
        || meta.ring_len > hyperflux_common::NET_PACKET_LANE_DESC_RING_LEN
        || !meta.ring_len.is_power_of_two()
        || meta.tx_packet_slots != meta.ring_len
        || meta.rx_packet_slots != meta.ring_len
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

#[inline]
fn port_out_u16(port: u16, value: u16) {
    unsafe {
        asm!(
            "out dx, ax",
            in("dx") port,
            in("ax") value,
            options(nostack, preserves_flags)
        );
    }
}

fn smol_now() -> SmolInstant {
    let khz = crate::sched::current_tsc_khz().max(1);
    let millis = crate::metrics::read_tsc_serialized().saturating_div(khz);
    SmolInstant::from_millis(millis as i64)
}

fn ipv4_from_u32(value: u32) -> Ipv4Address {
    Ipv4Address::new(
        ((value >> 24) & 0xff) as u8,
        ((value >> 16) & 0xff) as u8,
        ((value >> 8) & 0xff) as u8,
        (value & 0xff) as u8,
    )
}

fn reserve_packet_rx_token(lane_id: usize) -> Option<SharedMemRxToken> {
    let meta = packet_lane_meta(lane_id)?;
    let ring = packet_lane_rx_ring_header(meta);
    let head = unsafe { ptr::read_volatile(&(*ring).head) };
    let tail = unsafe { ptr::read_volatile(&(*ring).tail) };
    let size = unsafe { ptr::read_volatile(&(*ring).size) };
    if size == 0 || !size.is_power_of_two() || head >= size || tail >= size {
        return None;
    }
    if head == tail {
        profile_inc!(rx_token_empty);
        return None;
    }
    let occupancy = head.wrapping_sub(tail) & (size - 1);
    profile_max!(rx_ring_high_water_guest, occupancy as u64);

    atomic::fence(Ordering::Acquire);
    let desc = unsafe { ptr::read_volatile(packet_lane_rx_packet_desc_slot(meta, tail)) };
    let len = (desc.len as usize).min(NET_PACKET_BUF_SIZE);
    if !packet_lane_buf_idx_valid(meta, desc.buf_idx, false)
        || desc.len as usize > NET_PACKET_BUF_SIZE
    {
        let next_tail = (tail + 1) & (size - 1);
        unsafe {
            ptr::write_volatile(&mut (*ring).tail, next_tail);
        }
        increment_device_status(|status| {
            status.rx_drops = status.rx_drops.saturating_add(1);
            status.last_error = NetError::InvalidArg as u32;
        });
        profile_inc!(rx_token_invalid_desc);
        return None;
    }
    profile_inc!(rx_frames_consumed);
    Some(SharedMemRxToken {
        ring,
        tail,
        size,
        data: packet_buf_ptr(desc.buf_idx),
        len,
        released: false,
    })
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
            PACKET_SHARD_TX_FULL[lane_id].store(1, Ordering::Release);
            PACKET_SHARD_TIMER_DEADLINES[lane_id].store(0, Ordering::Release);
        }
        profile_inc!(tx_token_ring_full);
        profile_max!(tx_ring_high_water_guest, size as u64 - 1);
        return None;
    }
    if lane_id < PACKET_MAX_SHARDS {
        PACKET_SHARD_TX_FULL[lane_id].store(0, Ordering::Release);
    }
    let occupancy = head.wrapping_sub(tail) & (size - 1);
    profile_max!(tx_ring_high_water_guest, occupancy as u64);
    let buf_idx = meta.tx_packet_base_idx + head;
    Some(SharedMemTxToken {
        ring,
        desc_slot: packet_lane_tx_packet_desc_slot(meta, head),
        slot: head,
        size,
        queue_id: lane_id.min(u16::MAX as usize) as u16,
        buf_idx,
        data: packet_buf_ptr(buf_idx),
    })
}

fn publish_packet_tx_slot(
    ring: *mut NetQueueHeader,
    desc_slot: *mut NetPacketDesc,
    slot: u32,
    size: u32,
    queue_id: u16,
    buf_idx: u32,
    len: usize,
) {
    unsafe {
        ptr::write_volatile(
            desc_slot,
            NetPacketDesc {
                buf_idx,
                len: len as u16,
                queue_id,
                ..NetPacketDesc::empty()
            },
        );
        atomic::fence(Ordering::Release);
        ptr::write_volatile(&mut (*ring).head, (slot + 1) & (size - 1));
    }
    increment_device_status(|status| {
        status.tx_doorbells_suppressed = status.tx_doorbells_suppressed.saturating_add(1);
    });
    profile_inc!(tx_frames_published);
}

fn conn_index(conn_id: u32) -> Result<usize, NetError> {
    if conn_id == 0 || conn_id > NET_MAX_CONNS {
        return Err(NetError::BadConnId);
    }
    Ok(conn_id as usize)
}

fn push_command(cmd: NetCommand) -> Result<bool, NetError> {
    let ring = command_ring_header();
    let head = unsafe { ptr::read_volatile(&(*ring).head) };
    let tail = unsafe { ptr::read_volatile(&(*ring).tail) };
    let size = unsafe { ptr::read_volatile(&(*ring).size) };
    let next_head = (head + 1) & (size - 1);
    if next_head == tail {
        return Ok(false);
    }

    let slot = command_slot(head);
    unsafe {
        ptr::write_volatile(slot, cmd);
    }
    atomic::fence(Ordering::Release);
    unsafe {
        ptr::write_volatile(&mut (*ring).head, next_head);
    }
    port_out_u16(NET_CTRL_PORT, 0);
    Ok(true)
}

fn drain_completions() {
    let ring = completion_ring_header();
    let mut state_guard = NET_STATE.lock();
    let state = ensure_net_state(&mut state_guard);

    loop {
        let head = unsafe { ptr::read_volatile(&(*ring).head) };
        let tail = unsafe { ptr::read_volatile(&(*ring).tail) };
        if head == tail {
            break;
        }

        atomic::fence(Ordering::Acquire);
        let slot = completion_slot(tail);
        let completion = unsafe { ptr::read_volatile(slot) };
        state.completed.insert(completion.seq, completion);

        let size = unsafe { ptr::read_volatile(&(*ring).size) };
        let next_tail = (tail + 1) & (size - 1);
        unsafe {
            ptr::write_volatile(&mut (*ring).tail, next_tail);
        }
    }
}

fn wait_for_completion(seq: u32) -> NetCompletion {
    loop {
        drain_completions();
        {
            let mut state_guard = NET_STATE.lock();
            let state = ensure_net_state(&mut state_guard);
            if let Some(completion) = state.completed.remove(&seq) {
                return completion;
            }
        }
        crate::thread::yield_now();
    }
}

fn pump_rx() {
    let _guard = RX_LOCK.lock();
    let ring = rx_ring_header();

    loop {
        let head = unsafe { ptr::read_volatile(&(*ring).head) };
        let tail = unsafe { ptr::read_volatile(&(*ring).tail) };
        if head == tail {
            break;
        }

        atomic::fence(Ordering::Acquire);
        let slot = rx_desc_slot(tail);
        let desc = unsafe { ptr::read_volatile(slot) };
        let len = desc.len as usize;
        let copy_len = core::cmp::min(len, NET_PACKET_BUF_SIZE);

        if let Ok(index) = conn_index(desc.conn_id) {
            let mut data = Vec::with_capacity(copy_len);
            if copy_len > 0 {
                unsafe {
                    data.set_len(copy_len);
                    core::ptr::copy_nonoverlapping(
                        packet_buf_ptr(desc.buf_idx),
                        data.as_mut_ptr(),
                        copy_len,
                    );
                }
            }

            let mut state_guard = NET_STATE.lock();
            let state = ensure_net_state(&mut state_guard);
            state.rx_queues[index].push_back(QueuedPacket {
                data,
                flags: desc.flags,
                offset: 0,
            });
        }

        let size = unsafe { ptr::read_volatile(&(*ring).size) };
        let next_tail = (tail + 1) & (size - 1);
        unsafe {
            ptr::write_volatile(&mut (*ring).tail, next_tail);
        }
    }
}

fn recv_from_packet_queue(queue: &mut VecDeque<QueuedPacket>, buf: &mut [u8]) -> Option<usize> {
    loop {
        let packet = queue.front_mut()?;

        if packet.offset >= packet.data.len() {
            let flags = packet.flags;
            queue.pop_front();
            if (flags & hyperflux_common::PKT_FLAG_FIN) != 0 {
                return Some(0);
            }
            continue;
        }

        let available = packet.data.len() - packet.offset;
        let copy_len = core::cmp::min(available, buf.len());
        let start = packet.offset;
        let end = start + copy_len;
        buf[..copy_len].copy_from_slice(&packet.data[start..end]);
        packet.offset = end;

        if packet.offset >= packet.data.len()
            && (packet.flags & hyperflux_common::PKT_FLAG_FIN) == 0
        {
            queue.pop_front();
        }
        return Some(copy_len);
    }
}

fn clear_rx_queue(conn_id: u32) {
    let Ok(index) = conn_index(conn_id) else {
        return;
    };
    let mut state_guard = NET_STATE.lock();
    if let Some(state) = state_guard.as_mut() {
        state.rx_queues[index].clear();
    }
}

fn issue_command_blocking(
    setup: impl FnOnce(u32) -> NetCommand,
) -> Result<NetCompletion, NetError> {
    let _guard = CMD_LOCK.lock();
    let seq = {
        let mut state_guard = NET_STATE.lock();
        let state = ensure_net_state(&mut state_guard);
        state.alloc_seq()
    };

    let cmd = setup(seq);
    loop {
        if push_command(cmd)? {
            break;
        }
        drain_completions();
        crate::thread::yield_now();
    }

    Ok(wait_for_completion(seq))
}

fn issue_accept_nonblocking(listener_id: u32) -> Result<Option<TcpStream>, NetError> {
    let _guard = CMD_LOCK.lock();
    drain_completions();

    {
        let mut state_guard = NET_STATE.lock();
        let state = ensure_net_state(&mut state_guard);
        if let Some(seq) = state.pending_accept.get(&listener_id).copied() {
            if let Some(completion) = state.completed.remove(&seq) {
                state.pending_accept.remove(&listener_id);
                return parse_accept_completion(completion);
            }
            return Ok(None);
        }
    }

    let seq = {
        let mut state_guard = NET_STATE.lock();
        let state = ensure_net_state(&mut state_guard);
        state.alloc_seq()
    };

    let mut cmd = NetCommand::new(NetCmdKind::Accept, seq);
    cmd.conn_id = listener_id;
    if !push_command(cmd)? {
        return Ok(None);
    }

    drain_completions();
    let mut state_guard = NET_STATE.lock();
    let state = ensure_net_state(&mut state_guard);
    if let Some(completion) = state.completed.remove(&seq) {
        parse_accept_completion(completion)
    } else {
        state.pending_accept.insert(listener_id, seq);
        Ok(None)
    }
}

fn parse_completion(completion: NetCompletion) -> Result<u32, NetError> {
    match completion.status() {
        NetCompletionStatus::Complete => Ok(completion.conn_id),
        NetCompletionStatus::Error | NetCompletionStatus::Pending => Err(completion.error()),
    }
}

fn parse_accept_completion(completion: NetCompletion) -> Result<Option<TcpStream>, NetError> {
    match completion.status() {
        NetCompletionStatus::Complete => Ok(Some(TcpStream::host_socket(completion.conn_id))),
        NetCompletionStatus::Error | NetCompletionStatus::Pending => Err(completion.error()),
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

fn packet_stream_waiters(stream_id: u32) -> Result<Arc<PacketStreamWaiters>, NetError> {
    with_packet_runtime(|runtime| runtime.stream_waiters(stream_id))
}

fn packet_listener_waiters(listener_id: u32) -> Result<Arc<PacketListenerWaiters>, NetError> {
    with_packet_runtime(|runtime| runtime.listener_waiters(listener_id))
}

fn packet_connect(addr: SocketAddrV4) -> Result<TcpStream, NetError> {
    let (stream_id, waiters) = with_packet_runtime(|runtime| {
        let stream_id = runtime.connect(addr)?;
        let waiters = runtime.stream_waiters(stream_id)?;
        Ok((stream_id, waiters))
    })?;

    loop {
        let result = with_packet_runtime(|runtime| {
            let ready = runtime.stream_ready_state(stream_id)?;
            if ready.connect && !ready.closed {
                Ok(Some(()))
            } else if ready.closed {
                Err(NetError::ConnectionRefused)
            } else {
                Ok(None)
            }
        })?;
        if result.is_some() {
            return Ok(TcpStream::packet(stream_id));
        }

        let _interest = PacketWakeInterestGuard::arm(NET_WAKE_INTEREST_RX | NET_WAKE_INTEREST_TX);
        let observed = waiters.connect_ready.snapshot();
        let result = with_packet_runtime(|runtime| {
            let ready = runtime.stream_ready_state(stream_id)?;
            if ready.connect && !ready.closed {
                Ok(Some(()))
            } else if ready.closed {
                Err(NetError::ConnectionRefused)
            } else {
                Ok(None)
            }
        })?;
        if result.is_some() {
            return Ok(TcpStream::packet(stream_id));
        }
        waiters.connect_ready.wait_for_change(observed);
    }
}

fn packet_stream_send(stream_id: u32, data: &[u8]) -> Result<usize, NetError> {
    if data.is_empty() {
        return Ok(0);
    }
    let waiters = packet_stream_waiters(stream_id)?;
    let mut sent = 0;
    let mut remaining = data;
    while !remaining.is_empty() {
        // Let smoltcp's TCP segmenter batch the byte stream into MSS-sized
        // frames. The shared packet-buffer size only constrains emitted
        // Ethernet frames, not the amount of application data accepted here.
        loop {
            match packet_stream_try_send(stream_id, remaining)? {
                Some(written) => {
                    sent += written;
                    remaining = &remaining[written..];
                    break;
                }
                None => {
                    let _interest =
                        PacketWakeInterestGuard::arm(NET_WAKE_INTEREST_RX | NET_WAKE_INTEREST_TX);
                    let observed = waiters.tx_ready.snapshot();
                    match packet_stream_try_send(stream_id, remaining)? {
                        Some(written) => {
                            sent += written;
                            remaining = &remaining[written..];
                            break;
                        }
                        None => {
                            profile_inc!(send_waits);
                            waiters.tx_ready.wait_for_change(observed);
                        }
                    }
                }
            }
        }
    }
    Ok(sent)
}

fn packet_stream_try_send(stream_id: u32, data: &[u8]) -> Result<Option<usize>, NetError> {
    if data.is_empty() {
        return Ok(Some(0));
    }
    profile_inc!(try_send_calls);
    with_packet_runtime(|runtime| runtime.try_send(stream_id, data))
}

fn packet_stream_recv(stream_id: u32, buf: &mut [u8]) -> Result<usize, NetError> {
    if buf.is_empty() {
        return Ok(0);
    }
    let waiters = packet_stream_waiters(stream_id)?;
    loop {
        match packet_stream_try_recv(stream_id, buf)? {
            Some(read) => return Ok(read),
            None => {
                let _interest = PacketWakeInterestGuard::arm(NET_WAKE_INTEREST_RX);
                let observed = waiters.rx_ready.snapshot();
                match packet_stream_try_recv(stream_id, buf)? {
                    Some(read) => return Ok(read),
                    None => {
                        profile_inc!(recv_waits);
                        waiters.rx_ready.wait_for_change(observed);
                    }
                }
            }
        }
    }
}

fn packet_stream_try_recv(stream_id: u32, buf: &mut [u8]) -> Result<Option<usize>, NetError> {
    if buf.is_empty() {
        return Ok(Some(0));
    }
    profile_inc!(try_recv_calls);
    with_packet_runtime(|runtime| runtime.try_recv(stream_id, buf))
}

fn packet_stream_close(stream_id: u32) {
    let _ = with_packet_runtime(|runtime| {
        runtime.close_stream(stream_id);
        Ok(())
    });
}

fn packet_listener_bind(port: u16, backlog: u32) -> Result<TcpListener, NetError> {
    let listener_id = with_packet_runtime(|runtime| runtime.listen(port, backlog as usize))?;
    Ok(TcpListener {
        inner: TcpListenerInner::Packet { listener_id },
    })
}

fn packet_listener_try_accept(listener_id: u32) -> Result<Option<TcpStream>, NetError> {
    with_packet_runtime(|runtime| {
        runtime
            .try_accept(listener_id)
            .map(|stream_id| stream_id.map(TcpStream::packet))
    })
}

fn packet_listener_accept(listener_id: u32) -> Result<TcpStream, NetError> {
    let waiters = packet_listener_waiters(listener_id)?;
    loop {
        match packet_listener_try_accept(listener_id)? {
            Some(stream) => return Ok(stream),
            None => {
                let _interest = PacketWakeInterestGuard::arm(NET_WAKE_INTEREST_RX);
                let observed = waiters.accept_ready.snapshot();
                match packet_listener_try_accept(listener_id)? {
                    Some(stream) => return Ok(stream),
                    None => waiters.accept_ready.wait_for_change(observed),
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

#[derive(Clone, Copy)]
enum TcpStreamInner {
    HostSocket { conn_id: u32 },
    Packet { stream_id: u32 },
}

pub struct TcpStream {
    inner: TcpStreamInner,
}

impl TcpStream {
    fn host_socket(conn_id: u32) -> Self {
        Self {
            inner: TcpStreamInner::HostSocket { conn_id },
        }
    }

    fn packet(stream_id: u32) -> Self {
        Self {
            inner: TcpStreamInner::Packet { stream_id },
        }
    }

    pub fn connect(addr: impl Into<SocketAddrV4>) -> Result<Self, NetError> {
        let addr = addr.into();
        if packet_mode_active() {
            return packet_connect(addr);
        }
        if !host_socket_mode_active() {
            return Err(NetError::NetworkUnreachable);
        }
        let completion = issue_command_blocking(|seq| {
            let mut cmd = NetCommand::new(NetCmdKind::Connect, seq);
            cmd.remote_ip = addr.ip().into_u32();
            cmd.remote_port = addr.port();
            cmd
        })?;
        let conn_id = parse_completion(completion)?;
        Ok(Self::host_socket(conn_id))
    }

    pub fn connect_raw(ip: u32, port: u16) -> Result<Self, NetError> {
        Self::connect((ip, port))
    }

    pub fn send(&self, data: &[u8]) -> Result<usize, NetError> {
        if let TcpStreamInner::Packet { stream_id } = self.inner {
            return packet_stream_send(stream_id, data);
        }
        if data.is_empty() {
            return Ok(0);
        }

        let mut sent = 0;
        let mut remaining = data;
        while !remaining.is_empty() {
            let chunk_len = core::cmp::min(remaining.len(), NET_PACKET_BUF_SIZE);
            loop {
                match self.try_send(&remaining[..chunk_len])? {
                    Some(written) => {
                        sent += written;
                        remaining = &remaining[written..];
                        break;
                    }
                    None => {
                        crate::thread::yield_now();
                    }
                }
            }
        }
        Ok(sent)
    }

    pub fn try_send(&self, data: &[u8]) -> Result<Option<usize>, NetError> {
        if let TcpStreamInner::Packet { stream_id } = self.inner {
            return packet_stream_try_send(stream_id, data);
        }
        if data.is_empty() {
            return Ok(Some(0));
        }
        let TcpStreamInner::HostSocket { conn_id } = self.inner else {
            return Err(NetError::BadConnId);
        };

        let _guard = TX_LOCK.lock();
        let ring = tx_ring_header();
        let head = unsafe { ptr::read_volatile(&(*ring).head) };
        let tail = unsafe { ptr::read_volatile(&(*ring).tail) };
        let size = unsafe { ptr::read_volatile(&(*ring).size) };
        let next_head = (head + 1) & (size - 1);
        if next_head == tail {
            return Ok(None);
        }

        let chunk_len = core::cmp::min(data.len(), NET_PACKET_BUF_SIZE);
        let buf_idx = head;
        unsafe {
            core::ptr::copy_nonoverlapping(data.as_ptr(), packet_buf_ptr(buf_idx), chunk_len);
        }

        let slot = tx_desc_slot(head);
        let desc = NetDesc {
            seq: 0,
            conn_id,
            buf_idx,
            len: chunk_len as u16,
            flags: 0,
            _reserved: [0u8; 16],
        };
        unsafe {
            ptr::write_volatile(slot, desc);
        }

        let was_empty = head == tail;
        atomic::fence(Ordering::Release);
        unsafe {
            ptr::write_volatile(&mut (*ring).head, next_head);
        }
        if was_empty {
            port_out_u16(NET_DOORBELL_PORT, 0);
        }

        Ok(Some(chunk_len))
    }

    pub fn recv(&self, buf: &mut [u8]) -> Result<usize, NetError> {
        if let TcpStreamInner::Packet { stream_id } = self.inner {
            return packet_stream_recv(stream_id, buf);
        }
        if buf.is_empty() {
            return Ok(0);
        }

        loop {
            match self.try_recv(buf)? {
                Some(read) => return Ok(read),
                None => {
                    crate::thread::yield_now();
                }
            }
        }
    }

    pub fn try_recv(&self, buf: &mut [u8]) -> Result<Option<usize>, NetError> {
        if let TcpStreamInner::Packet { stream_id } = self.inner {
            return packet_stream_try_recv(stream_id, buf);
        }
        if buf.is_empty() {
            return Ok(Some(0));
        }

        pump_rx();
        let TcpStreamInner::HostSocket { conn_id } = self.inner else {
            return Err(NetError::BadConnId);
        };
        let index = conn_index(conn_id)?;
        let mut state_guard = NET_STATE.lock();
        let state = ensure_net_state(&mut state_guard);
        Ok(recv_from_packet_queue(&mut state.rx_queues[index], buf))
    }

    pub fn close(self) {
        drop(self);
    }

    pub fn conn_id(&self) -> u32 {
        match self.inner {
            TcpStreamInner::HostSocket { conn_id } => conn_id,
            TcpStreamInner::Packet { stream_id } => stream_id,
        }
    }
}

impl Drop for TcpStream {
    fn drop(&mut self) {
        if let TcpStreamInner::Packet { stream_id } = self.inner {
            packet_stream_close(stream_id);
            return;
        }
        let TcpStreamInner::HostSocket { conn_id } = self.inner else {
            return;
        };
        clear_rx_queue(conn_id);
        let _ = (|| -> Result<(), NetError> {
            let _guard = TX_LOCK.lock();
            let ring = tx_ring_header();
            loop {
                let head = unsafe { ptr::read_volatile(&(*ring).head) };
                let tail = unsafe { ptr::read_volatile(&(*ring).tail) };
                let size = unsafe { ptr::read_volatile(&(*ring).size) };
                let next_head = (head + 1) & (size - 1);
                if next_head != tail {
                    let desc = NetDesc {
                        seq: 0,
                        conn_id,
                        buf_idx: head,
                        len: 0,
                        flags: hyperflux_common::PKT_FLAG_FIN,
                        _reserved: [0u8; 16],
                    };
                    unsafe {
                        ptr::write_volatile(tx_desc_slot(head), desc);
                    }
                    atomic::fence(Ordering::Release);
                    unsafe {
                        ptr::write_volatile(&mut (*ring).head, next_head);
                    }
                    port_out_u16(NET_DOORBELL_PORT, 0);
                    break;
                }
                crate::thread::yield_now();
            }
            let _ = issue_command_blocking(|seq| {
                let mut cmd = NetCommand::new(NetCmdKind::Close, seq);
                cmd.conn_id = conn_id;
                cmd
            })?;
            Ok(())
        })();
    }
}

#[derive(Clone, Copy)]
enum TcpListenerInner {
    HostSocket { conn_id: u32 },
    Packet { listener_id: u32 },
}

pub struct TcpListener {
    inner: TcpListenerInner,
}

impl TcpListener {
    pub fn bind(port: u16, backlog: u32) -> Result<Self, NetError> {
        if packet_mode_active() {
            return packet_listener_bind(port, backlog);
        }
        if !host_socket_mode_active() {
            return Err(NetError::NetworkUnreachable);
        }
        let bind_completion = issue_command_blocking(|seq| {
            let mut cmd = NetCommand::new(NetCmdKind::Bind, seq);
            cmd.local_port = port;
            cmd
        })?;
        let bind_id = parse_completion(bind_completion)?;

        let listen_completion = issue_command_blocking(|seq| {
            let mut cmd = NetCommand::new(NetCmdKind::Listen, seq);
            cmd.conn_id = bind_id;
            cmd.backlog = backlog.min(255) as u8;
            cmd
        })?;
        let conn_id = parse_completion(listen_completion)?;
        Ok(Self {
            inner: TcpListenerInner::HostSocket { conn_id },
        })
    }

    pub fn accept(&self) -> Result<TcpStream, NetError> {
        if let TcpListenerInner::Packet { listener_id } = self.inner {
            return packet_listener_accept(listener_id);
        }
        loop {
            match self.try_accept()? {
                Some(stream) => return Ok(stream),
                None => {
                    crate::thread::yield_now();
                }
            }
        }
    }

    pub fn try_accept(&self) -> Result<Option<TcpStream>, NetError> {
        match self.inner {
            TcpListenerInner::HostSocket { conn_id } => issue_accept_nonblocking(conn_id),
            TcpListenerInner::Packet { listener_id } => packet_listener_try_accept(listener_id),
        }
    }

    pub fn close(self) {
        drop(self);
    }
}

impl Drop for TcpListener {
    fn drop(&mut self) {
        if let TcpListenerInner::Packet { listener_id } = self.inner {
            packet_listener_close(listener_id);
            return;
        }
        let TcpListenerInner::HostSocket { conn_id } = self.inner else {
            return;
        };
        let _ = issue_command_blocking(|seq| {
            let mut cmd = NetCommand::new(NetCmdKind::Close, seq);
            cmd.conn_id = conn_id;
            cmd
        });
    }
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
            shard_count,
        }
    })
}

fn packet_profile_from_boot_env() -> bool {
    crate::fluxos::runtime::internal_env_var("HYPERFLUX_NET_PROFILE")
        .map(|value| matches!(value, "1" | "true" | "TRUE" | "yes" | "YES" | "on" | "ON"))
        .unwrap_or(false)
}

fn packet_softirq_workers_from_boot_env() -> bool {
    crate::fluxos::runtime::internal_env_var("HYPERFLUX_PACKET_SOFTIRQ_WORKERS")
        .map(|value| !matches!(value, "0" | "false" | "FALSE" | "no" | "NO" | "off" | "OFF"))
        .unwrap_or(true)
}

fn packet_app_miss_kicks_from_boot_env() -> bool {
    crate::fluxos::runtime::internal_env_var("HYPERFLUX_PACKET_APP_MISS_KICKS")
        .map(|value| !matches!(value, "0" | "false" | "FALSE" | "no" | "NO" | "off" | "OFF"))
        .unwrap_or(true)
}

fn packet_active_poll_us_from_boot_env() -> u64 {
    crate::fluxos::runtime::internal_env_var("HYPERFLUX_PACKET_ACTIVE_POLL_US")
        .and_then(|value| value.parse::<u64>().ok())
        .map(|value| value.min(100))
        .unwrap_or(PACKET_ACTIVE_POLL_US)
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
        .map(|value| value.min(1_000))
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

fn packet_assigned_logical_lane_mask(vcpu_id: usize) -> u64 {
    if !packet_mode_active() {
        return 0;
    }
    let active_lane_mask = crate::thread::read_runtime_capacity_snapshot().active_mask;
    packet_runtime()
        .ok()
        .map(|runtime| runtime.assigned_lane_mask(vcpu_id, active_lane_mask))
        .unwrap_or(0)
}

fn packet_lane_rx_pending(lane_id: usize) -> bool {
    packet_lane_meta(lane_id).is_some_and(|meta| {
        let ring = packet_lane_rx_ring_header(meta);
        let head = unsafe { ptr::read_volatile(&(*ring).head) };
        let tail = unsafe { ptr::read_volatile(&(*ring).tail) };
        head != tail
    })
}

fn packet_rx_pending_for_lane(vcpu_id: usize) -> bool {
    if !packet_mode_active() {
        return false;
    }
    let active_lane_mask = crate::thread::read_runtime_capacity_snapshot().active_mask;
    let Ok(runtime) = packet_runtime() else {
        return false;
    };
    if runtime.shard_count == 1 {
        return packet_lane_rx_pending(0) || runtime.has_pending_ingress(0);
    }
    for shard_id in 0..runtime.shard_count {
        if packet_vcpu_owns_logical_lane(runtime.shard_count, active_lane_mask, vcpu_id, shard_id)
            && (runtime.has_pending_ingress(shard_id) || packet_lane_rx_pending(shard_id))
        {
            return true;
        }
    }
    false
}

fn packet_due_timer_for_lane(vcpu_id: usize) -> bool {
    if !packet_mode_active() {
        return false;
    }
    let active_lane_mask = crate::thread::read_runtime_capacity_snapshot().active_mask;
    with_packet_runtime(|runtime| Ok(runtime.assigned_due_timer(vcpu_id, active_lane_mask)))
        .unwrap_or(false)
}

fn packet_lane_active(vcpu_id: usize) -> bool {
    vcpu_id < RUNTIME_PROGRESS_LANE_COUNT
        && (PACKET_SOFTIRQ_ACTIVE_LANES.load(Ordering::Acquire)
            & packet_assigned_logical_lane_mask(vcpu_id))
            != 0
}

fn packet_lane_progress_available(vcpu_id: usize) -> bool {
    vcpu_id < RUNTIME_PROGRESS_LANE_COUNT
        && crate::runtime_progress::lane_snapshot(vcpu_id).is_some()
}

fn packet_assigned_shard_id(vcpu_id: usize) -> usize {
    packet_assigned_logical_lane_mask(vcpu_id)
        .trailing_zeros()
        .min((PACKET_MAX_SHARDS - 1) as u32) as usize
}

fn observe_global_packet_progress() -> u64 {
    let Some(snapshot) = crate::runtime_progress::snapshot() else {
        return 0;
    };

    let mut observed_mask = 0u64;
    if snapshot.packet_rx_seq != PACKET_PROGRESS_RX_SEQ_SEEN.load(Ordering::Acquire) {
        PACKET_PROGRESS_RX_SEQ_SEEN.store(snapshot.packet_rx_seq, Ordering::Release);
        observed_mask |= RUNTIME_PROGRESS_SOURCE_PACKET_RX;
    }
    if snapshot.packet_tx_space_seq != PACKET_PROGRESS_TX_SPACE_SEQ_SEEN.load(Ordering::Acquire) {
        PACKET_PROGRESS_TX_SPACE_SEQ_SEEN.store(snapshot.packet_tx_space_seq, Ordering::Release);
        if packet_any_shard_tx_full() {
            observed_mask |= RUNTIME_PROGRESS_SOURCE_PACKET_TX_SPACE;
        }
    }
    if snapshot.packet_timer_seq != PACKET_PROGRESS_TIMER_SEQ_SEEN.load(Ordering::Acquire) {
        PACKET_PROGRESS_TIMER_SEQ_SEEN.store(snapshot.packet_timer_seq, Ordering::Release);
        observed_mask |= RUNTIME_PROGRESS_SOURCE_PACKET_TIMER;
    }

    if observed_mask != 0 {
        record_packet_recent_progress(0, observed_mask);
        profile_inc!(softirq_progress_calls);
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

    observed_mask
}

fn observe_packet_progress(vcpu_id: usize) -> u64 {
    if vcpu_id < RUNTIME_PROGRESS_LANE_COUNT
        && let Some(snapshot) = crate::runtime_progress::lane_snapshot(vcpu_id)
    {
        let mut observed_mask = 0u64;
        if snapshot.packet_rx_seq
            != PACKET_PROGRESS_LANE_RX_SEQ_SEEN[vcpu_id].load(Ordering::Acquire)
        {
            PACKET_PROGRESS_LANE_RX_SEQ_SEEN[vcpu_id]
                .store(snapshot.packet_rx_seq, Ordering::Release);
            observed_mask |= RUNTIME_PROGRESS_SOURCE_PACKET_RX;
        }
        if snapshot.packet_tx_space_seq
            != PACKET_PROGRESS_LANE_TX_SPACE_SEQ_SEEN[vcpu_id].load(Ordering::Acquire)
        {
            PACKET_PROGRESS_LANE_TX_SPACE_SEQ_SEEN[vcpu_id]
                .store(snapshot.packet_tx_space_seq, Ordering::Release);
            if packet_tx_space_needed_for_lane(vcpu_id) {
                observed_mask |= RUNTIME_PROGRESS_SOURCE_PACKET_TX_SPACE;
            }
        }
        if snapshot.packet_timer_seq
            != PACKET_PROGRESS_LANE_TIMER_SEQ_SEEN[vcpu_id].load(Ordering::Acquire)
        {
            PACKET_PROGRESS_LANE_TIMER_SEQ_SEEN[vcpu_id]
                .store(snapshot.packet_timer_seq, Ordering::Release);
            observed_mask |= RUNTIME_PROGRESS_SOURCE_PACKET_TIMER;
        }

        if observed_mask != 0 {
            record_packet_recent_progress(vcpu_id, observed_mask);
            let lane_mask = packet_assigned_logical_lane_mask(vcpu_id);
            if lane_mask != 0 {
                PACKET_SOFTIRQ_ACTIVE_LANES.fetch_or(lane_mask, Ordering::AcqRel);
            }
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

    observe_global_packet_progress()
}

fn record_packet_recent_progress(vcpu_id: usize, observed_mask: u64) {
    if observed_mask & (RUNTIME_PROGRESS_SOURCE_PACKET_RX | RUNTIME_PROGRESS_SOURCE_PACKET_TIMER)
        == 0
    {
        return;
    }
    let shard_id = packet_assigned_shard_id(vcpu_id);
    PACKET_SHARD_RECENT_PROGRESS_TSC[shard_id]
        .store(crate::metrics::read_tsc_serialized(), Ordering::Release);
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum PacketSoftirqReason {
    BeforeDequeue,
    ExternalIoBlocked,
    BeforeYield,
    Idle,
    Worker,
}

fn global_packet_progress_source_mask_changed() -> u64 {
    let Some(snapshot) = crate::runtime_progress::snapshot() else {
        return 0;
    };

    let mut mask = 0u64;
    if snapshot.packet_rx_seq != PACKET_PROGRESS_RX_SEQ_SEEN.load(Ordering::Acquire) {
        mask |= RUNTIME_PROGRESS_SOURCE_PACKET_RX;
    }
    if snapshot.packet_tx_space_seq != PACKET_PROGRESS_TX_SPACE_SEQ_SEEN.load(Ordering::Acquire) {
        if packet_any_shard_tx_full() {
            mask |= RUNTIME_PROGRESS_SOURCE_PACKET_TX_SPACE;
        } else {
            PACKET_PROGRESS_TX_SPACE_SEQ_SEEN
                .store(snapshot.packet_tx_space_seq, Ordering::Release);
        }
    }
    if snapshot.packet_timer_seq != PACKET_PROGRESS_TIMER_SEQ_SEEN.load(Ordering::Acquire) {
        mask |= RUNTIME_PROGRESS_SOURCE_PACKET_TIMER;
    }
    mask
}

fn lane_packet_progress_source_mask_changed(vcpu_id: usize) -> u64 {
    let Some(snapshot) = crate::runtime_progress::lane_snapshot(vcpu_id) else {
        return global_packet_progress_source_mask_changed();
    };

    let mut mask = 0u64;
    if snapshot.packet_rx_seq != PACKET_PROGRESS_LANE_RX_SEQ_SEEN[vcpu_id].load(Ordering::Acquire) {
        mask |= RUNTIME_PROGRESS_SOURCE_PACKET_RX;
    }
    if snapshot.packet_tx_space_seq
        != PACKET_PROGRESS_LANE_TX_SPACE_SEQ_SEEN[vcpu_id].load(Ordering::Acquire)
    {
        if packet_tx_space_needed_for_lane(vcpu_id) {
            mask |= RUNTIME_PROGRESS_SOURCE_PACKET_TX_SPACE;
        } else {
            PACKET_PROGRESS_LANE_TX_SPACE_SEQ_SEEN[vcpu_id]
                .store(snapshot.packet_tx_space_seq, Ordering::Release);
        }
    }
    if snapshot.packet_timer_seq
        != PACKET_PROGRESS_LANE_TIMER_SEQ_SEEN[vcpu_id].load(Ordering::Acquire)
    {
        mask |= RUNTIME_PROGRESS_SOURCE_PACKET_TIMER;
    }
    mask
}

fn packet_softirq_source_mask_for_lane(vcpu_id: usize) -> u64 {
    if !packet_mode_active() {
        return 0;
    }

    let mut mask = 0u64;
    if packet_rx_pending_for_lane(vcpu_id) {
        mask |= RUNTIME_PROGRESS_SOURCE_PACKET_RX;
    }
    if packet_due_timer_for_lane(vcpu_id) {
        mask |= RUNTIME_PROGRESS_SOURCE_PACKET_TIMER;
    }
    mask | lane_packet_progress_source_mask_changed(vcpu_id)
}

fn packet_softirq_due_for_lane(vcpu_id: usize) -> bool {
    let source_due = packet_softirq_source_mask_for_lane(vcpu_id) != 0;
    if packet_softirq_workers_enabled() {
        if vcpu_id < PACKET_MAX_SHARDS && PACKET_SOFTIRQ_BUSY[vcpu_id].load(Ordering::Acquire) != 0
        {
            return false;
        }
        source_due
    } else {
        packet_lane_active(vcpu_id) || source_due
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
        && PACKET_SOFTIRQ_PENDING_SOURCE_MASK[vcpu_id]
            .fetch_and(!PACKET_SOFTIRQ_SOURCE_EXTERNAL_WAKE, Ordering::AcqRel)
            & PACKET_SOFTIRQ_SOURCE_EXTERNAL_WAKE
            != 0
}

fn packet_softirq_publish_recomputed_sources(vcpu_id: usize, source_mask: u64) -> u64 {
    if vcpu_id >= PACKET_MAX_SHARDS {
        return 0;
    }
    let mut observed = PACKET_SOFTIRQ_PENDING_SOURCE_MASK[vcpu_id].load(Ordering::Acquire);
    loop {
        let next = (observed & PACKET_SOFTIRQ_SOURCE_EXTERNAL_WAKE) | source_mask;
        match PACKET_SOFTIRQ_PENDING_SOURCE_MASK[vcpu_id].compare_exchange_weak(
            observed,
            next,
            Ordering::AcqRel,
            Ordering::Acquire,
        ) {
            Ok(_) => return next,
            Err(current) => observed = current,
        }
    }
}

pub(crate) fn packet_softirq_ensure_lane_worker(vcpu_id: usize) {
    if !packet_softirq_workers_enabled() || !packet_mode_active() || vcpu_id >= PACKET_MAX_SHARDS {
        return;
    }
    if !packet_softirq_worker_lane_is_valid(vcpu_id) {
        return;
    }
    if PACKET_SOFTIRQ_WORKER_STATE[vcpu_id].load(Ordering::Acquire) != PACKET_SOFTIRQ_WORKER_ABSENT
    {
        return;
    }
    if PACKET_SOFTIRQ_WORKER_STATE[vcpu_id]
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
        PACKET_SOFTIRQ_WORKER_STATE[vcpu_id].store(PACKET_SOFTIRQ_WORKER_ABSENT, Ordering::Release);
    }
}

pub(crate) fn packet_softirq_schedule_if_pending(
    reason: PacketSoftirqReason,
    vcpu_id: usize,
    tsc_khz: u64,
) -> bool {
    if !packet_mode_active() || vcpu_id >= PACKET_MAX_SHARDS {
        return false;
    }
    if !packet_softirq_workers_enabled() {
        return run_packet_softirq(reason, vcpu_id, tsc_khz);
    }

    packet_softirq_ensure_lane_worker(vcpu_id);

    let source_mask = packet_softirq_source_mask_for_lane(vcpu_id);
    if source_mask == 0 {
        return false;
    }
    PACKET_SOFTIRQ_PENDING_SOURCE_MASK[vcpu_id].fetch_or(source_mask, Ordering::AcqRel);
    profile_packet_softirq_schedule_sources(source_mask);

    let thread = PACKET_SOFTIRQ_THREAD_PTRS[vcpu_id].load(Ordering::Acquire);
    if thread.is_null()
        || PACKET_SOFTIRQ_WORKER_STATE[vcpu_id].load(Ordering::Acquire)
            != PACKET_SOFTIRQ_WORKER_REGISTERED
    {
        return run_packet_softirq(reason, vcpu_id, tsc_khz);
    }

    if PACKET_SOFTIRQ_BUSY[vcpu_id]
        .compare_exchange(0, 1, Ordering::AcqRel, Ordering::Acquire)
        .is_err()
    {
        profile_inc!(softirq_schedule_coalesced);
        return false;
    }

    PACKET_SOFTIRQ_LAST_READY_TSC[vcpu_id]
        .store(crate::metrics::read_tsc_serialized(), Ordering::Release);
    if crate::sched::unpark_thread_front(thread) {
        profile_inc!(softirq_ready_head_enqueues);
    }
    true
}

fn packet_softirq_schedule_target_lane_after_app_miss(vcpu_id: usize) -> bool {
    if !packet_app_miss_kicks_enabled() {
        return false;
    }
    packet_softirq_kick_lane_worker(vcpu_id)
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
    let previous = PACKET_SOFTIRQ_PENDING_SOURCE_MASK[vcpu_id]
        .fetch_or(PACKET_SOFTIRQ_SOURCE_EXTERNAL_WAKE, Ordering::AcqRel);
    if previous & PACKET_SOFTIRQ_SOURCE_EXTERNAL_WAKE == 0 {
        profile_packet_softirq_schedule_sources(PACKET_SOFTIRQ_SOURCE_EXTERNAL_WAKE);
    }

    let thread = PACKET_SOFTIRQ_THREAD_PTRS[vcpu_id].load(Ordering::Acquire);
    if thread.is_null()
        || PACKET_SOFTIRQ_WORKER_STATE[vcpu_id].load(Ordering::Acquire)
            != PACKET_SOFTIRQ_WORKER_REGISTERED
    {
        return false;
    }

    if PACKET_SOFTIRQ_BUSY[vcpu_id]
        .compare_exchange(0, 1, Ordering::AcqRel, Ordering::Acquire)
        .is_err()
    {
        profile_inc!(softirq_schedule_coalesced);
        return true;
    }

    PACKET_SOFTIRQ_LAST_READY_TSC[vcpu_id]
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
    PACKET_SOFTIRQ_THREAD_PTRS[vcpu_id].store(thread, Ordering::Release);
    PACKET_SOFTIRQ_WORKER_STATE[vcpu_id].store(PACKET_SOFTIRQ_WORKER_REGISTERED, Ordering::Release);
    profile_inc!(softirq_workers_created);

    loop {
        PACKET_SOFTIRQ_PARKED[vcpu_id].store(1, Ordering::Release);
        profile_inc!(softirq_worker_parks);
        let _ = crate::sched::park_current_external_io(None);
        PACKET_SOFTIRQ_PARKED[vcpu_id].store(0, Ordering::Release);

        loop {
            PACKET_SOFTIRQ_LAST_RUN_TSC[vcpu_id]
                .store(crate::metrics::read_tsc_serialized(), Ordering::Release);
            let made_progress = run_packet_softirq(
                PacketSoftirqReason::Worker,
                vcpu_id,
                crate::sched::current_tsc_khz(),
            );
            if made_progress {
                PACKET_SOFTIRQ_LAST_PROGRESS_TSC[vcpu_id]
                    .store(crate::metrics::read_tsc_serialized(), Ordering::Release);
                profile_inc!(softirq_worker_progress_runs);
            } else {
                profile_inc!(softirq_worker_no_progress_runs);
            }

            // Match Caladan's softirq-thread discipline: a softirq uThread
            // keeps ownership while real work remains, then parks. This closes
            // the coalesced-wake race where work can arrive while BUSY=1 and
            // would be lost if the worker clears BUSY and parks without a final
            // rescan. The synthetic app-miss external wake is deliberately
            // one-shot, so it cannot self-sustain no-progress worker churn.
            let source_mask = packet_softirq_source_mask_for_lane(vcpu_id);
            let merged_source_mask =
                packet_softirq_publish_recomputed_sources(vcpu_id, source_mask);
            if made_progress && source_mask != 0 {
                continue;
            }
            PACKET_SOFTIRQ_BUSY[vcpu_id].store(0, Ordering::Release);
            let rescan_mask = packet_softirq_source_mask_for_lane(vcpu_id)
                | PACKET_SOFTIRQ_PENDING_SOURCE_MASK[vcpu_id].load(Ordering::Acquire);
            if rescan_mask != 0
                && (source_mask != 0
                    || merged_source_mask & PACKET_SOFTIRQ_SOURCE_EXTERNAL_WAKE != 0)
                && PACKET_SOFTIRQ_BUSY[vcpu_id]
                    .compare_exchange(0, 1, Ordering::AcqRel, Ordering::Acquire)
                    .is_ok()
            {
                packet_softirq_publish_recomputed_sources(vcpu_id, rescan_mask);
                continue;
            }
            break;
        }
    }
}

pub(crate) fn run_packet_softirq(
    reason: PacketSoftirqReason,
    vcpu_id: usize,
    tsc_khz: u64,
) -> bool {
    if !packet_mode_active() {
        return false;
    }
    let external_kick = packet_softirq_take_external_wake(vcpu_id);
    if packet_lane_progress_available(vcpu_id)
        && !packet_lane_active(vcpu_id)
        && !packet_rx_pending_for_lane(vcpu_id)
        && !packet_due_timer_for_lane(vcpu_id)
        && !external_kick
        && packet_softirq_source_mask_for_lane(vcpu_id) == 0
    {
        profile_inc!(softirq_not_targeted_skips);
        return false;
    }
    let shard_owner_id = packet_assigned_shard_id(vcpu_id);
    let owner = &PACKET_SHARD_SOFTIRQ_OWNERS[shard_owner_id.min(PACKET_MAX_SHARDS - 1)];
    if owner
        .compare_exchange(0, 1, Ordering::AcqRel, Ordering::Acquire)
        .is_err()
    {
        profile_inc!(softirq_owner_contention);
        profile_inc!(softirq_lane_owner_contention);
        if matches!(reason, PacketSoftirqReason::Worker) {
            profile_inc!(softirq_worker_owner_contention);
        }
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

    let budget_cycles = PACKET_ACTIVE_POLL_US_CONFIG
        .load(Ordering::Relaxed)
        .saturating_mul(tsc_khz)
        .saturating_div(1_000)
        .max(1);
    let start = crate::metrics::read_tsc_serialized();
    let mut made_progress = false;
    let mut poll_calls = 0u64;
    let mut smoltcp_iterations = 0u64;
    let mut budget_exhausted = false;
    let mut lock_contended = false;
    let mut force_poll = observe_packet_progress(vcpu_id) != 0
        || external_kick
        || packet_lane_active(vcpu_id)
        || packet_rx_pending_for_lane(vcpu_id)
        || packet_due_timer_for_lane(vcpu_id);

    loop {
        if !force_poll && !packet_softirq_due_before_yield(vcpu_id) {
            break;
        }
        force_poll = false;
        if poll_calls >= PACKET_SOFTIRQ_POLL_CALL_BUDGET {
            budget_exhausted = true;
            break;
        }

        poll_calls = poll_calls.saturating_add(1);
        if let Some(outcome) = packet_poll_outcome_for_lane(vcpu_id) {
            made_progress |= outcome.made_progress;
            smoltcp_iterations = smoltcp_iterations.saturating_add(outcome.iterations);
            budget_exhausted |= outcome.budget_exhausted;
            lock_contended |= outcome.lock_contended;
        }
        observe_packet_progress(vcpu_id);

        if crate::metrics::read_tsc_serialized().saturating_sub(start) >= budget_cycles {
            if packet_softirq_due_before_yield(vcpu_id) {
                budget_exhausted = true;
            }
            break;
        }
    }

    profile_inc!(softirq_poll_iterations, smoltcp_iterations);
    if budget_exhausted {
        profile_inc!(softirq_budget_exhausted);
        if matches!(reason, PacketSoftirqReason::Worker) {
            profile_inc!(softirq_worker_budget_exhausted);
        }
    }

    owner.store(0, Ordering::Release);
    let still_due = if packet_lane_progress_available(vcpu_id) {
        packet_due_timer_for_lane(vcpu_id)
    } else {
        has_due_timer()
    };
    if vcpu_id < 64
        && !lock_contended
        && packet_softirq_source_mask_for_lane(vcpu_id) == 0
        && !packet_rx_pending_for_lane(vcpu_id)
        && !still_due
    {
        let clear_mask = packet_assigned_logical_lane_mask(vcpu_id);
        if clear_mask != 0 {
            PACKET_SOFTIRQ_ACTIVE_LANES.fetch_and(!clear_mask, Ordering::AcqRel);
        }
    }
    made_progress
}

pub(crate) fn packet_active_poll_before_yield(vcpu_id: usize, tsc_khz: u64) -> bool {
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
            let progressed = run_packet_softirq(PacketSoftirqReason::BeforeYield, vcpu_id, tsc_khz);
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
    let shard_id = packet_assigned_shard_id(vcpu_id);
    let last_progress = PACKET_SHARD_RECENT_PROGRESS_TSC[shard_id].load(Ordering::Acquire);
    if last_progress == 0 {
        return false;
    }
    let hold_cycles = hold_us.saturating_mul(tsc_khz).saturating_div(1_000);
    crate::metrics::read_tsc_serialized().saturating_sub(last_progress) <= hold_cycles
}

pub(crate) fn has_due_timer() -> bool {
    if !packet_mode_active() {
        return false;
    }
    crate::runtime_deadline::has_due_deadline()
}

/// Initialize the guest networking region.
pub fn init_net(base: u64, size: u64) {
    NET_BASE.store(base, Ordering::Release);
    NET_SIZE.store(size, Ordering::Release);
    let packet_config = packet_config_from_boot_env();
    PACKET_PROFILE_ENABLED.store(packet_profile_from_boot_env() as u8, Ordering::Release);
    PACKET_SOFTIRQ_WORKERS_ENABLED.store(
        packet_softirq_workers_from_boot_env() as u8,
        Ordering::Release,
    );
    PACKET_APP_MISS_KICKS_ENABLED.store(
        packet_app_miss_kicks_from_boot_env() as u8,
        Ordering::Release,
    );
    PACKET_ACTIVE_POLL_US_CONFIG.store(packet_active_poll_us_from_boot_env(), Ordering::Release);
    PACKET_IDLE_POLL_US_CONFIG.store(packet_idle_poll_us_from_boot_env(), Ordering::Release);
    PACKET_RESIDENT_HOLD_US_CONFIG
        .store(packet_resident_hold_us_from_boot_env(), Ordering::Release);
    let mode = match packet_config.is_some() {
        true => NetMode::Packet,
        false => NetMode::Disabled,
    };
    NET_MODE.store(mode as u8, Ordering::Release);

    unsafe {
        let header = region_header();
        let packet_lane_count = packet_config
            .map(|config| config.shard_count)
            .unwrap_or(1)
            .clamp(1, NET_PACKET_MAX_LANES as usize);
        ptr::write_volatile(
            header,
            NetRegionHeader::new_with_mode_and_packet_lanes(mode, packet_lane_count as u16),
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
        ptr::write_volatile(device_profile_ptr(), NetDeviceProfile::new());

        ptr::write_volatile(
            command_ring_header(),
            NetQueueHeader::new(NET_CTRL_RING_LEN),
        );
        ptr::write_volatile(
            completion_ring_header(),
            NetQueueHeader::new(NET_CTRL_RING_LEN),
        );
        ptr::write_volatile(tx_ring_header(), NetQueueHeader::new(NET_DESC_RING_LEN));
        ptr::write_volatile(rx_ring_header(), NetQueueHeader::new(NET_DESC_RING_LEN));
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
        }

        for conn_id in 0..NET_MAX_CONNS {
            ptr::write_volatile(conn_table_entry(conn_id), NetConnEntry::empty());
        }
    }

    let mut state_guard = NET_STATE.lock();
    *state_guard = None;
    let mut packet_guard = PACKET_RUNTIME.lock();
    *packet_guard = packet_config.map(PacketRuntime::new);
    let packet_ptr = packet_guard
        .as_mut()
        .map(|runtime| runtime as *mut PacketRuntime)
        .unwrap_or(ptr::null_mut());
    PACKET_RUNTIME_PTR.store(packet_ptr, Ordering::Release);
    PACKET_SOFTIRQ_ACTIVE_LANES.store(0, Ordering::Release);
    PACKET_RX_DISPATCH_OWNER.store(0, Ordering::Release);
    for owner in PACKET_SHARD_SOFTIRQ_OWNERS.iter() {
        owner.store(0, Ordering::Release);
    }
    for deadline in PACKET_SHARD_TIMER_DEADLINES.iter() {
        deadline.store(0, Ordering::Release);
    }
    for pending in PACKET_SHARD_INGRESS_QUEUED.iter() {
        pending.store(0, Ordering::Release);
    }
    for full in PACKET_SHARD_TX_FULL.iter() {
        full.store(0, Ordering::Release);
    }
    PACKET_PROGRESS_RX_SEQ_SEEN.store(0, Ordering::Release);
    PACKET_PROGRESS_TX_SPACE_SEQ_SEEN.store(0, Ordering::Release);
    PACKET_PROGRESS_TIMER_SEQ_SEEN.store(0, Ordering::Release);
    for lane in 0..RUNTIME_PROGRESS_LANE_COUNT {
        PACKET_PROGRESS_LANE_RX_SEQ_SEEN[lane].store(0, Ordering::Release);
        PACKET_PROGRESS_LANE_TX_SPACE_SEQ_SEEN[lane].store(0, Ordering::Release);
        PACKET_PROGRESS_LANE_TIMER_SEQ_SEEN[lane].store(0, Ordering::Release);
    }
    if !packet_mode_active() {
        crate::runtime_deadline::clear_packet_tcp_deadline();
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use alloc::collections::VecDeque;
    use alloc::vec;

    #[test]
    fn recv_preserves_unread_packet_bytes() {
        let mut queue = VecDeque::new();
        queue.push_back(QueuedPacket {
            data: vec![1, 2, 3, 4, 5],
            flags: 0,
            offset: 0,
        });

        let mut first = [0u8; 2];
        assert_eq!(recv_from_packet_queue(&mut queue, &mut first), Some(2));
        assert_eq!(first, [1, 2]);
        assert_eq!(queue.len(), 1);

        let mut second = [0u8; 4];
        assert_eq!(recv_from_packet_queue(&mut queue, &mut second), Some(3));
        assert_eq!(&second[..3], &[3, 4, 5]);
        assert!(queue.is_empty());
    }

    #[test]
    fn recv_reports_fin_after_buffered_data_is_consumed() {
        let mut queue = VecDeque::new();
        queue.push_back(QueuedPacket {
            data: vec![9, 8, 7],
            flags: hyperflux_common::PKT_FLAG_FIN,
            offset: 0,
        });

        let mut buf = [0u8; 8];
        assert_eq!(recv_from_packet_queue(&mut queue, &mut buf), Some(3));
        assert_eq!(&buf[..3], &[9, 8, 7]);
        assert_eq!(recv_from_packet_queue(&mut queue, &mut buf), Some(0));
        assert!(queue.is_empty());
    }

    #[test]
    fn clearing_rx_queue_drops_stale_connection_bytes() {
        let mut queue = VecDeque::new();
        queue.push_back(QueuedPacket {
            data: vec![42],
            flags: 0,
            offset: 0,
        });

        queue.clear();

        let mut buf = [0u8; 1];
        assert_eq!(recv_from_packet_queue(&mut queue, &mut buf), None);
    }
}
