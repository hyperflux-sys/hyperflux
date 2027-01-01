extern crate alloc;

use alloc::boxed::Box;
use alloc::collections::{BTreeMap, BTreeSet, VecDeque};
use alloc::sync::Arc;
use alloc::vec;
use alloc::vec::Vec;
use core::mem::MaybeUninit;
use core::ops::Bound;
use core::sync::atomic::{AtomicUsize, Ordering};
#[cfg(test)]
use hyperflux_common::NET_PACKET_BUF_SIZE;
use hyperflux_common::cache::CachePadded;
use hyperflux_common::{
    NET_PACKET_FLAG_RX_IP_CSUM_UNNECESSARY, NET_PACKET_FLAG_RX_TCP_CSUM_UNNECESSARY,
    NET_PACKET_LANE_RING_LEN, NET_PACKET_MAX_BUF_SIZE, NET_PACKET_MAX_LANES,
    NET_PACKET_RX_DECOUPLED_BUFFER_RELEASE, NetError,
};

use super::{POLL_ERROR, POLL_READ_CLOSED, POLL_WRITE_CLOSED};
use crate::sync::SpinLock;

pub(crate) type MacAddr = [u8; 6];

const ETH_HEADER_LEN: usize = 14;
const IPV4_HEADER_LEN: usize = 20;
const TCP_HEADER_LEN: usize = 20;
const ARP_FRAME_LEN: usize = 42;
const ETH_TYPE_IPV4: u16 = 0x0800;
const ETH_TYPE_ARP: u16 = 0x0806;
const ARP_HTYPE_ETHERNET: u16 = 1;
const ARP_PTYPE_IPV4: u16 = 0x0800;
const ARP_OP_REQUEST: u16 = 1;
const ARP_OP_REPLY: u16 = 2;
const IP_PROTO_TCP: u8 = 6;
const TCP_FIN: u16 = 0x01;
const TCP_SYN: u16 = 0x02;
const TCP_RST: u16 = 0x04;
const TCP_PSH: u16 = 0x08;
const TCP_ACK: u16 = 0x10;
const TCP_MSS_OPTION_LEN: usize = 4;
const TCP_WSCALE_OPTION_LEN: usize = 4;
const TCP_MIN_MSS: usize = 88;
const TCP_RECV_WINDOW: usize = 0x1ffff;
const TCP_MAX_RX_QUEUED: usize = 256 * 1024;
const TCP_MAX_TX_INFLIGHT: usize = TCP_RECV_WINDOW;
const TCP_TX_EXCLUSIVE_PREPARE_BATCH: usize = 32;
const TCP_ACK_DELAY_US: u64 = 10_000;
/// The first interval. Every further one is twice as long, up to `TCP_RETRY_MAX_US`.
const TCP_ZERO_WINDOW_PROBE_US: u64 = 300_000;
/// The first interval, like `TCP_ZERO_WINDOW_PROBE_US`.
const TCP_RETRANSMIT_US: u64 = 200_000;
const TCP_RETRY_MAX_US: u64 = 120_000_000;
/// How long to send the same data again to a peer that does not answer, as on Linux
/// with its default of 15 retries.
const TCP_RETRY_TIMEOUT_US: u64 = 924_600_000;
/// The same for a connection that the program has closed, as on Linux.
const TCP_CLOSED_RETRY_TIMEOUT_US: u64 = 102_200_000;
/// How long a closed connection waits for the peer to close it too, as on Linux.
const TCP_FIN_WAIT_US: u64 = 60_000_000;
/// How long to try to connect to a machine that does not answer, as on Linux.
const TCP_CONNECT_TIMEOUT_US: u64 = 127_000_000;
const TCP_TIME_WAIT_US: u64 = 2_000_000;
const TCP_CLOSED_REAP_US: u64 = 250_000;
/// How long a client has to finish its handshake, about as long as on Linux.
const TCP_HANDSHAKE_TIMEOUT_US: u64 = 60_000_000;
const TCP_FAST_RETRANSMIT_THRESH: u8 = 3;

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
struct RxChecksumState {
    ip_unnecessary: bool,
    tcp_unnecessary: bool,
}

impl RxChecksumState {
    fn from_packet_flags(flags: u16) -> Self {
        Self {
            ip_unnecessary: flags & NET_PACKET_FLAG_RX_IP_CSUM_UNNECESSARY != 0,
            tcp_unnecessary: flags & NET_PACKET_FLAG_RX_TCP_CSUM_UNNECESSARY != 0,
        }
    }
}
const TCP_OOO_MAX_CHUNKS: usize = 2048;
const TCP_RX_INLINE_CAP: usize = 256;
const TCP_TX_INLINE_CAP: usize = 256;
const TCP_MBUF_FREE_CAP: usize = 512;
const TCP_RX_PACKETBUF_PAYLOAD_ENABLED: bool = NET_PACKET_RX_DECOUPLED_BUFFER_RELEASE;
const TCP_RX_PACKETBUF_RETAINED_LANE_LIMIT: usize = (NET_PACKET_LANE_RING_LEN as usize) / 2;
/// How long to wait for an answer before asking for a hardware address again.
const ARP_RETRY_US: u64 = 200_000;
/// How long to ask for the hardware address of a machine, as on Linux.
const ARP_TIMEOUT_US: u64 = 3_000_000;

// Every received segment updates its lane's counter, so each lane gets its own cache lines.
static TCP_RX_PACKETBUF_RETAINED_BY_LANE: [CachePadded<AtomicUsize>;
    NET_PACKET_MAX_LANES as usize] =
    [const { CachePadded::new(AtomicUsize::new(0)) }; NET_PACKET_MAX_LANES as usize];

#[derive(Clone, Copy)]
pub(crate) struct StackConfig {
    pub(crate) mac: MacAddr,
    pub(crate) ipv4: u32,
    pub(crate) netmask: u32,
    pub(crate) gateway: u32,
    pub(crate) mtu: u16,
    pub(crate) packet_buf_size: usize,
    pub(crate) shard_id: usize,
}

#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd)]
pub(crate) struct FlowKey {
    pub(crate) local_port: u16,
    pub(crate) remote_ip: u32,
    pub(crate) remote_port: u16,
}

#[derive(Clone, Copy, Debug, Default)]
pub(crate) struct ReadyState {
    pub(crate) rx: bool,
    pub(crate) tx: bool,
    pub(crate) connect: bool,
    pub(crate) closed: bool,
    /// Receiving finds the end after what has arrived.
    pub(crate) end: bool,
}

#[derive(Clone, Copy, Debug, Default)]
pub(crate) struct TcpProgress {
    pub(crate) conn_id: Option<u32>,
    pub(crate) listener_id: Option<u32>,
    pub(crate) rx_ready: bool,
    pub(crate) tx_ready: bool,
    pub(crate) connect_ready: bool,
    pub(crate) closed: bool,
    pub(crate) accept_ready: bool,
}

impl TcpProgress {
    fn conn_transition(conn_id: u32, before: ReadyState, after: ReadyState) -> Self {
        Self {
            conn_id: Some(conn_id),
            // The end is news also for a program that has not received everything yet.
            rx_ready: after.rx && !before.rx || after.end && !before.end,
            tx_ready: after.tx && !before.tx,
            connect_ready: after.connect && !before.connect,
            closed: after.closed && !before.closed,
            ..Self::default()
        }
    }

    fn listener_accept(listener_id: u32) -> Self {
        Self {
            listener_id: Some(listener_id),
            accept_ready: true,
            ..Self::default()
        }
    }

    fn merge(&mut self, other: Self) {
        if self.conn_id.is_none() {
            self.conn_id = other.conn_id;
        }
        if self.listener_id.is_none() {
            self.listener_id = other.listener_id;
        }
        self.rx_ready |= other.rx_ready;
        self.tx_ready |= other.tx_ready;
        self.connect_ready |= other.connect_ready;
        self.closed |= other.closed;
        self.accept_ready |= other.accept_ready;
    }

    pub(crate) fn has_readiness(&self) -> bool {
        self.rx_ready || self.tx_ready || self.connect_ready || self.closed || self.accept_ready
    }
}

#[derive(Clone, Copy, Debug)]
pub(crate) struct PacketRxBuffer {
    pub(crate) lane_id: usize,
    pub(crate) buf_idx: u32,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum ArpRoute {
    Owner,
    Fanout,
}

#[derive(Clone, Copy, Debug)]
struct EthernetHeader {
    src: MacAddr,
    ethertype: u16,
}

#[derive(Clone, Copy, Debug)]
struct ArpPacket {
    operation: u16,
    sender_mac: MacAddr,
    sender_ip: u32,
    target_ip: u32,
}

#[derive(Clone, Copy, Debug)]
struct Ipv4Header {
    src: u32,
    dst: u32,
    header_len: usize,
    total_len: usize,
    proto: u8,
}

#[derive(Clone, Copy, Debug)]
struct TcpHeader {
    src_port: u16,
    dst_port: u16,
    seq: u32,
    ack: u32,
    flags: u16,
    window: u16,
    options: TcpOptions,
}

#[derive(Clone, Copy, Debug)]
struct TcpPacketView {
    eth: EthernetHeader,
    ip: Ipv4Header,
    tcp: TcpHeader,
    payload_offset: usize,
    payload_len: usize,
}

#[derive(Clone, Copy, Debug, Default)]
struct TcpOptions {
    mss: Option<usize>,
    wscale: Option<u8>,
}

#[derive(Clone, Debug)]
struct TcpFrameSpec {
    dst_mac: MacAddr,
    remote_ip: u32,
    local_port: u16,
    remote_port: u16,
    seq: u32,
    ack: u32,
    flags: u16,
    window: u16,
    syn_options: Option<TcpOptions>,
    payload: PendingPayload,
}

#[derive(Clone, Debug)]
enum PendingPayload {
    Empty,
}

struct ResetPacket {
    remote_mac: MacAddr,
    remote_ip: u32,
    remote_port: u16,
    local_port: u16,
    seq: u32,
    ack: u32,
    flags: u16,
}

#[derive(Debug)]
struct Listener {
    backlog_total: usize,
    backlog_available: usize,
    accepted: VecDeque<u32>,
    closed: bool,
}

impl Listener {
    fn return_backlog_slot(&mut self) {
        self.backlog_available = (self.backlog_available + 1).min(self.backlog_total);
    }
}

#[derive(Clone)]
pub(crate) struct TcpConnHandle {
    inner: Arc<SpinLock<TcpConn>>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum TcpState {
    SynSent,
    SynReceived,
    Established,
    CloseWait,
    FinWait1,
    FinWait2,
    Closing,
    LastAck,
    TimeWait,
    Closed,
}

#[derive(Debug)]
struct RxChunk {
    data: RxPayload,
    offset: usize,
}

#[derive(Debug)]
struct Mbuf {
    bytes: Box<[u8]>,
}

impl Mbuf {
    fn new(capacity: usize) -> Self {
        Self {
            bytes: vec![0; capacity].into_boxed_slice(),
        }
    }
}

#[derive(Clone, Debug)]
struct MbufPayload {
    mbuf: Arc<Mbuf>,
    offset: usize,
    len: usize,
}

impl MbufPayload {
    fn as_slice(&self) -> &[u8] {
        &self.mbuf.bytes[self.offset..self.offset + self.len]
    }

    fn trim_front(&mut self, count: usize) {
        let take = count.min(self.len);
        self.offset += take;
        self.len -= take;
    }
}

#[derive(Debug)]
struct PacketBufPayload {
    lane_id: usize,
    buf_idx: u32,
    offset: usize,
    len: usize,
}

impl PacketBufPayload {
    fn try_retain(lane_id: usize) -> bool {
        let Some(retained) = TCP_RX_PACKETBUF_RETAINED_BY_LANE.get(lane_id) else {
            return false;
        };
        let mut current = retained.load(Ordering::Acquire);
        loop {
            if current >= TCP_RX_PACKETBUF_RETAINED_LANE_LIMIT {
                return false;
            }
            match retained.compare_exchange_weak(
                current,
                current + 1,
                Ordering::AcqRel,
                Ordering::Acquire,
            ) {
                Ok(_) => return true,
                Err(next) => current = next,
            }
        }
    }

    fn as_slice(&self) -> &[u8] {
        unsafe {
            core::slice::from_raw_parts(
                super::packet_buf_ptr(self.buf_idx).add(self.offset),
                self.len,
            )
        }
    }

    fn trim_front(&mut self, count: usize) {
        let take = count.min(self.len);
        self.offset += take;
        self.len -= take;
    }

    fn release(self) {
        let _ = super::release_packet_rx_buffer_for_lane(self.lane_id, self.buf_idx);
        if let Some(retained) = TCP_RX_PACKETBUF_RETAINED_BY_LANE.get(self.lane_id) {
            retained.fetch_sub(1, Ordering::AcqRel);
        }
    }
}

#[derive(Clone, Copy, Debug)]
pub(crate) struct PacketTxPayloadSlot {
    pub(crate) lane_id: usize,
    pub(crate) slot: u32,
    pub(crate) buf_idx: u32,
    pub(crate) payload_offset: usize,
    pub(crate) len: usize,
}

#[derive(Debug)]
pub(crate) struct PacketTxPreparedRetainedFrame {
    pub(crate) slot: PacketTxPayloadSlot,
    pub(crate) tx_len: usize,
    pub(crate) flow_hash_hint: Option<u64>,
    pub(crate) dst_ipv4_hint: Option<u32>,
    committed: bool,
}

impl PacketTxPreparedRetainedFrame {
    pub(crate) fn new(
        slot: PacketTxPayloadSlot,
        tx_len: usize,
        flow_hash_hint: Option<u64>,
        dst_ipv4_hint: Option<u32>,
    ) -> Self {
        Self {
            slot,
            tx_len,
            flow_hash_hint,
            dst_ipv4_hint,
            committed: false,
        }
    }

    pub(crate) fn payload_slot(&self) -> PacketTxPayloadSlot {
        self.slot
    }

    pub(crate) fn into_payload_slot(mut self) -> PacketTxPayloadSlot {
        self.committed = true;
        self.slot
    }
}

impl Drop for PacketTxPreparedRetainedFrame {
    fn drop(&mut self) {
        if !self.committed {
            let _ = super::release_packet_tx_retained_slot(self.slot.lane_id, self.slot.slot);
        }
    }
}

#[derive(Debug)]
struct PacketTxSlotPayload {
    slot: PacketTxPayloadSlot,
}

impl PacketTxSlotPayload {
    fn as_slice(&self) -> &[u8] {
        unsafe {
            core::slice::from_raw_parts(
                super::packet_buf_ptr(self.slot.buf_idx).add(self.slot.payload_offset),
                self.slot.len,
            )
        }
    }

    fn release(self) {
        let _ = super::release_packet_tx_retained_slot(self.slot.lane_id, self.slot.slot);
    }
}

#[derive(Debug)]
enum RxPayload {
    Inline {
        offset: usize,
        len: usize,
        bytes: [u8; TCP_RX_INLINE_CAP],
    },
    Mbuf(MbufPayload),
    PacketBuf(PacketBufPayload),
}

impl RxPayload {
    fn from_slice(data: &[u8]) -> Self {
        debug_assert!(data.len() <= TCP_RX_INLINE_CAP);
        let len = data.len().min(TCP_RX_INLINE_CAP);
        let mut bytes = [0u8; TCP_RX_INLINE_CAP];
        bytes[..len].copy_from_slice(&data[..len]);
        Self::Inline {
            offset: 0,
            len,
            bytes,
        }
    }

    fn as_slice(&self) -> &[u8] {
        match self {
            Self::Inline { offset, len, bytes } => &bytes[*offset..*offset + *len],
            Self::Mbuf(payload) => payload.as_slice(),
            Self::PacketBuf(payload) => payload.as_slice(),
        }
    }

    fn len(&self) -> usize {
        self.as_slice().len()
    }

    fn trim_front(&mut self, count: usize) {
        match self {
            Self::Inline { offset, len, .. } => {
                let take = count.min(*len);
                *offset += take;
                *len -= take;
            }
            Self::Mbuf(payload) => payload.trim_front(count),
            Self::PacketBuf(payload) => payload.trim_front(count),
        }
    }
}

#[derive(Debug)]
enum TxPayload {
    Inline {
        len: usize,
        bytes: [u8; TCP_TX_INLINE_CAP],
    },
    Mbuf(MbufPayload),
    PacketSlot(PacketTxSlotPayload),
}

impl TxPayload {
    fn from_slice(data: &[u8]) -> Self {
        debug_assert!(data.len() <= TCP_TX_INLINE_CAP);
        let len = data.len().min(TCP_TX_INLINE_CAP);
        let mut bytes = [0u8; TCP_TX_INLINE_CAP];
        bytes[..len].copy_from_slice(&data[..len]);
        Self::Inline { len, bytes }
    }

    fn as_slice(&self) -> &[u8] {
        match self {
            Self::Inline { len, bytes } => &bytes[..*len],
            Self::Mbuf(payload) => payload.as_slice(),
            Self::PacketSlot(payload) => payload.as_slice(),
        }
    }

    fn len(&self) -> usize {
        self.as_slice().len()
    }
}

#[derive(Debug)]
struct OutOfOrderSegment {
    seq: u32,
    data: RxPayload,
    fin: bool,
}

#[derive(Default)]
struct RxIngest {
    accepted_text: bool,
    immediate_ack: bool,
    fin_consumed: bool,
    retained_rx_buf: bool,
}

#[derive(Debug)]
struct TxSegment {
    seq: u32,
    len: usize,
    flags: u16,
    payload: Option<TxPayload>,
    last_sent_us: u64,
}

#[derive(Debug)]
struct RetransmitSegment {
    seq: u32,
    flags: u16,
    payload: Option<TxPayload>,
}

struct TxExclusiveSegment {
    spec: TcpFrameSpec,
    payload_len: usize,
}

struct PreparedTxExclusiveSegment {
    segment: TxExclusiveSegment,
    frame: PacketTxPreparedRetainedFrame,
}

struct PreparedTxExclusiveBatch {
    frames: [MaybeUninit<PreparedTxExclusiveSegment>; TCP_TX_EXCLUSIVE_PREPARE_BATCH],
    len: usize,
}

impl PreparedTxExclusiveBatch {
    fn new() -> Self {
        Self {
            frames: [const { MaybeUninit::uninit() }; TCP_TX_EXCLUSIVE_PREPARE_BATCH],
            len: 0,
        }
    }

    fn clear(&mut self) {
        for idx in 0..self.len {
            unsafe {
                self.frames[idx].assume_init_drop();
            }
        }
        self.len = 0;
    }

    fn is_empty(&self) -> bool {
        self.len == 0
    }

    fn is_full(&self) -> bool {
        self.len == TCP_TX_EXCLUSIVE_PREPARE_BATCH
    }

    fn push(&mut self, frame: PreparedTxExclusiveSegment) -> bool {
        if self.is_full() {
            return false;
        }
        self.frames[self.len].write(frame);
        self.len += 1;
        true
    }

    fn drain_until(&mut self, mut f: impl FnMut(PreparedTxExclusiveSegment) -> bool) -> bool {
        let mut idx = 0;
        while idx < self.len {
            let frame = unsafe { self.frames[idx].assume_init_read() };
            idx += 1;
            if !f(frame) {
                for rest in idx..self.len {
                    unsafe {
                        self.frames[rest].assume_init_drop();
                    }
                }
                self.len = 0;
                return false;
            }
        }
        self.len = 0;
        true
    }
}

impl Drop for PreparedTxExclusiveBatch {
    fn drop(&mut self) {
        self.clear();
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum TxFrameEmit {
    Published,
    Full,
    Busy,
    Invalid,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum SendOutcome {
    Sent(usize),
    /// `ReadyState::tx` is false. The sender can wait for the connection.
    ConnectionNotReady,
    /// The connection could send, but its lane was full or in use. The sender
    /// has to wait for the lane.
    LaneRefused,
}

impl SendOutcome {
    pub(crate) fn sent(self) -> Option<usize> {
        match self {
            Self::Sent(bytes) => Some(bytes),
            Self::ConnectionNotReady | Self::LaneRefused => None,
        }
    }
}

pub(crate) trait TxFramePublisher {
    fn supports_prepared_retained_frame(&self) -> bool {
        false
    }

    fn publish_frame(&mut self, fill: &mut dyn FnMut(&mut [u8]) -> Option<usize>) -> TxFrameEmit;

    fn publish_host_released_frame(
        &mut self,
        fill: &mut dyn FnMut(&mut [u8]) -> Option<usize>,
    ) -> TxFrameEmit {
        self.publish_frame(fill)
    }

    fn publish_retained_frame(
        &mut self,
        _fill: &mut dyn FnMut(&mut [u8]) -> Option<(usize, usize, usize)>,
    ) -> Result<PacketTxPayloadSlot, TxFrameEmit> {
        Err(TxFrameEmit::Busy)
    }

    fn prepare_retained_frame(
        &mut self,
        _fill: &mut dyn FnMut(&mut [u8]) -> Option<(usize, usize, usize)>,
    ) -> Result<PacketTxPreparedRetainedFrame, TxFrameEmit> {
        Err(TxFrameEmit::Busy)
    }

    fn begin_prepared_retained_commit_batch(&mut self) -> bool {
        false
    }

    fn finish_prepared_retained_commit_batch(&mut self) {}

    fn commit_prepared_retained_frame(
        &mut self,
        _frame: PacketTxPreparedRetainedFrame,
        _before_publish: &mut dyn FnMut(PacketTxPayloadSlot) -> bool,
    ) -> Result<PacketTxPayloadSlot, TxFrameEmit> {
        Err(TxFrameEmit::Busy)
    }
}

#[derive(Debug)]
enum PendingFrame {
    Tcp(TcpFrameSpec),
    TcpOwned {
        spec: TcpFrameSpec,
        payload: TxPayload,
    },
    ArpReply {
        dst_mac: MacAddr,
        dst_ip: u32,
    },
    ArpRequest {
        target_ip: u32,
    },
}

impl PendingFrame {
    fn can_use_host_released_tx(&self) -> bool {
        !matches!(self, PendingFrame::TcpOwned { .. })
    }
}

#[derive(Debug)]
struct TcpConn {
    id: u32,
    listener_id: Option<u32>,
    local_port: u16,
    remote_ip: u32,
    remote_port: u16,
    remote_mac: Option<MacAddr>,
    state: TcpState,
    iss: u32,
    irs: u32,
    snd_una: u32,
    snd_nxt: u32,
    snd_wl1: u32,
    snd_wl2: u32,
    rcv_nxt: u32,
    tx_last_ack: u32,
    tx_last_win: usize,
    remote_window: usize,
    snd_wscale: u8,
    rcv_wscale: u8,
    wscale_enabled: bool,
    mss: usize,
    rxq: VecDeque<RxChunk>,
    rx_ooo: VecDeque<OutOfOrderSegment>,
    rx_ooo_bytes: usize,
    rx_bytes: usize,
    unacked: VecDeque<TxSegment>,
    /// Nothing more comes after what was received. This is a normal end, also if the
    /// connection fails later.
    rx_closed: bool,
    /// Why the connection ended, if it did not end normally.
    error: Option<NetError>,
    /// The program has the connection open. It may still read what has arrived,
    /// even after the connection is removed.
    held: bool,
    /// When to remove the connection, if `ends_at_deadline`.
    close_ready_us: u64,
    /// When the stack last asked for `remote_mac`, for this or another connection.
    last_arp_us: u64,
    delayed_ack_deadline_us: u64,
    delayed_ack_count: u8,
    zero_wnd_probe_deadline_us: u64,
    /// Zero-window probes since the peer last took data.
    probes: u8,
    /// How often the oldest data was sent again since the peer last took data.
    retries: u8,
    /// Since when the peer owes an answer to something that was sent again, or 0.
    /// The connection fails when that takes too long.
    unanswered_since_us: u64,
    dup_ack_count: u8,
    tx_exclusive: bool,
    tx_deferred_fast_retransmit: bool,
    tx_deferred_fast_retransmit_ack: u32,
    tx_close_pending: bool,
    /// The deadline that `TimerQueue` holds for this connection, or 0. Only
    /// `update_conn_timer_deadline` changes it.
    next_timer_deadline_us: u64,
}

impl TcpConn {
    fn flow_key(&self) -> FlowKey {
        FlowKey {
            local_port: self.local_port,
            remote_ip: self.remote_ip,
            remote_port: self.remote_port,
        }
    }

    fn is_active(&self) -> bool {
        !matches!(self.state, TcpState::TimeWait | TcpState::Closed)
    }

    /// A connection that is closed for sending never takes data again. Senders need
    /// an error here, because `None` tells them to wait.
    fn check_open_for_sending(&self) -> Result<(), NetError> {
        match self.error {
            Some(error) => Err(error),
            None if self.closed_for_sending() || !self.is_active() => Err(NetError::BrokenPipe),
            None => Ok(()),
        }
    }

    /// The program has said that it sends nothing more.
    fn closed_for_sending(&self) -> bool {
        self.tx_close_pending
            || matches!(
                self.state,
                TcpState::FinWait1 | TcpState::FinWait2 | TcpState::Closing | TcpState::LastAck
            )
    }

    /// When to send the oldest data again, or 0.
    fn retransmit_deadline_us(&self) -> u64 {
        match self.unacked.front() {
            Some(segment) if !self.tx_exclusive => segment
                .last_sent_us
                .saturating_add(retry_interval_us(TCP_RETRANSMIT_US, self.retries)),
            _ => 0,
        }
    }

    /// When to stop waiting for an answer, and the error for the program.
    fn answer_deadline(&self) -> Option<(u64, NetError)> {
        let (timeout, error) = if self.remote_mac.is_none() {
            (ARP_TIMEOUT_US, NetError::HostUnreachable)
        } else if self.state == TcpState::SynSent {
            (TCP_CONNECT_TIMEOUT_US, NetError::TimedOut)
        } else if self.closed_by_program() {
            (TCP_CLOSED_RETRY_TIMEOUT_US, NetError::TimedOut)
        } else {
            (TCP_RETRY_TIMEOUT_US, NetError::TimedOut)
        };
        (self.unanswered_since_us != 0)
            .then(|| (self.unanswered_since_us.saturating_add(timeout), error))
    }

    fn expect_answer(&mut self, now_us: u64) {
        if self.unanswered_since_us == 0 {
            self.unanswered_since_us = now_us.max(1);
        }
    }

    fn ends_at_deadline(&self) -> bool {
        matches!(
            self.state,
            TcpState::SynReceived | TcpState::FinWait2 | TcpState::TimeWait | TcpState::Closed
        )
    }

    /// The program is done with the connection, but the peer has not received everything
    /// that was sent, or not the end of it.
    fn has_undelivered_data(&self) -> bool {
        self.tx_close_pending
            || matches!(
                self.state,
                TcpState::FinWait1 | TcpState::Closing | TcpState::LastAck
            )
    }

    /// Nobody can read any more, and everything that was sent still has to arrive.
    /// A connection that waits to be accepted is not held either, but has not sent
    /// its FIN.
    fn closed_by_program(&self) -> bool {
        !self.held
            && matches!(
                self.state,
                TcpState::FinWait1 | TcpState::FinWait2 | TcpState::Closing | TcpState::LastAck
            )
    }

    fn connect_ready(&self) -> bool {
        matches!(
            self.state,
            TcpState::Established
                | TcpState::CloseWait
                | TcpState::FinWait1
                | TcpState::FinWait2
                | TcpState::Closing
                | TcpState::LastAck
                | TcpState::TimeWait
                | TcpState::Closed
        )
    }

    fn can_send(&self) -> bool {
        matches!(self.state, TcpState::Established | TcpState::CloseWait)
            && self.remote_mac.is_some()
            && self.tx_inflight_bytes() < TCP_MAX_TX_INFLIGHT
            && self.remote_window > self.tx_inflight_bytes()
    }

    fn tx_inflight_bytes(&self) -> usize {
        self.snd_nxt.wrapping_sub(self.snd_una) as usize
    }

    fn rx_available(&self) -> bool {
        self.rx_bytes != 0
    }

    fn receive_room(&self) -> usize {
        TCP_RECV_WINDOW.saturating_sub(self.rx_bytes)
    }

    fn advertised_window(&self) -> u16 {
        (self.receive_room() >> self.rcv_wscale).min(u16::MAX as usize) as u16
    }

    /// Call this before `snd_una` moves to `ack`. Returns whether the window is news.
    ///
    /// The window counts from `ack`. An ACK for new data therefore always brings a
    /// window that must be used, also when it comes with data that the peer sends
    /// again and that has a lower `seq` than what arrived before.
    fn update_remote_window(&mut self, seq: u32, ack: u32, window: u16) -> bool {
        let scaled = (window as usize) << self.snd_wscale;
        let newer = seq_after(ack, self.snd_una)
            || seq_after(seq, self.snd_wl1)
            || (seq == self.snd_wl1 && scaled >= self.remote_window);
        if !newer {
            return false;
        }
        let changed = self.remote_window != scaled || self.snd_wl2 != ack;
        self.remote_window = scaled;
        self.snd_wl1 = seq;
        self.snd_wl2 = ack;
        changed
    }
}

// Locks are taken in the order connection, then `timers` or `arp`.
pub(crate) struct FluxTcpStack {
    config: StackConfig,
    maps: SpinLock<FluxTcpMaps>,
    arp: SpinLock<ArpTable>,
    timers: SpinLock<TimerQueue>,
    tx: SpinLock<TxQueue>,
    mbufs: SpinLock<MbufPool>,
}

// Keep transport lookup state separate from each TCP connection and listener
// queue. This lock protects only indexes and ID allocation. TCP work runs after
// cloning the per-connection/listener handle.
struct FluxTcpMaps {
    listeners: BTreeMap<u32, Arc<SpinLock<Listener>>>,
    listeners_by_port: BTreeMap<u16, u32>,
    conns: BTreeMap<u32, Arc<SpinLock<TcpConn>>>,
    flows: BTreeMap<FlowKey, u32>,
    next_listener_id: u32,
    next_conn_id: u32,
    next_iss: u32,
}

/// The hardware addresses of other machines.
#[derive(Default)]
struct ArpTable {
    known: BTreeMap<u32, MacAddr>,
    /// When the stack last asked for an address that it does not know. All connections
    /// that wait for the address share this, so one request serves all of them.
    asked: BTreeMap<u32, u64>,
    /// When to remove old entries from `asked` again.
    clean_up_us: u64,
}

impl ArpTable {
    fn learn(&mut self, ip: u32, mac: MacAddr) {
        if self.known.insert(ip, mac).is_none() {
            self.asked.remove(&ip);
        }
    }

    /// Returns whether to send a request now, and when the last one was sent.
    fn ask(&mut self, ip: u32, now_us: u64) -> (bool, u64) {
        let is_recent = |asked_us: u64| now_us.saturating_sub(asked_us) < ARP_RETRY_US;
        if let Some(&asked_us) = self.asked.get(&ip)
            && is_recent(asked_us)
        {
            return (false, asked_us);
        }
        // An old entry means the same as none. Nobody may be waiting for it any more.
        if now_us >= self.clean_up_us {
            self.asked.retain(|_, &mut asked_us| is_recent(asked_us));
            self.clean_up_us = now_us.saturating_add(ARP_RETRY_US);
        }
        self.asked.insert(ip, now_us);
        (true, now_us)
    }
}

/// The next deadline of every connection that has one, earliest first. An entry
/// is `(next_timer_deadline_us, conn_id)` and changes together with that field,
/// under the lock of the connection. A canceled deadline leaves at once, so it
/// never wakes an idle VM.
#[derive(Default)]
struct TimerQueue {
    deadlines: BTreeSet<(u64, u32)>,
    /// Kept between polls for its memory.
    due: Vec<u32>,
}

struct TxQueue {
    pending_tx: VecDeque<PendingFrame>,
    tx_full: bool,
}

struct MbufPool {
    free_mbufs: Vec<Arc<Mbuf>>,
}

impl FluxTcpStack {
    pub(crate) fn new(config: StackConfig) -> Self {
        Self {
            config,
            maps: SpinLock::new(FluxTcpMaps::new(config)),
            arp: SpinLock::new(ArpTable::default()),
            timers: SpinLock::new(TimerQueue::default()),
            tx: SpinLock::new(TxQueue::new()),
            mbufs: SpinLock::new(MbufPool::new()),
        }
    }

    pub(crate) fn listen(&self, port: u16, backlog: usize) -> Result<u32, NetError> {
        self.listen_inner(port, backlog)
    }

    /// Also resets the connections that nobody has accepted.
    pub(crate) fn close_listener(&self, listener_id: u32, now_us: u64) -> Result<(), NetError> {
        self.close_listener_inner(listener_id, now_us)
    }

    pub(crate) fn listener_has_accepted(&self, listener_id: u32) -> bool {
        self.listener_has_accepted_inner(listener_id)
    }

    pub(crate) fn try_accept(
        &self,
        listener_id: u32,
    ) -> Result<Option<(u32, TcpConnHandle)>, NetError> {
        self.try_accept_inner(listener_id)
    }

    pub(crate) fn connect(
        &self,
        remote_ip: u32,
        remote_port: u16,
        local_port: u16,
        now_us: u64,
    ) -> Result<u32, NetError> {
        self.connect_inner(remote_ip, remote_port, local_port, now_us)
    }

    #[allow(dead_code)]
    pub(crate) fn ready_state(&self, conn_id: u32) -> Result<ReadyState, NetError> {
        self.ready_state_inner(conn_id)
    }

    pub(crate) fn flow_key(&self, conn_id: u32) -> Option<FlowKey> {
        self.flow_key_inner(conn_id)
    }

    pub(crate) fn flow_key_for_handle(&self, handle: &TcpConnHandle) -> FlowKey {
        handle.inner.lock().flow_key()
    }

    pub(crate) fn conn_handle(&self, conn_id: u32) -> Option<TcpConnHandle> {
        self.conn_ref(conn_id).map(|inner| TcpConnHandle { inner })
    }

    /// Why the connection ended, if it did not end normally.
    pub(crate) fn error_for_handle(&self, handle: &TcpConnHandle) -> Option<NetError> {
        handle.inner.lock().error
    }

    #[cfg(test)]
    pub(super) fn send_next_for_test(&self, handle: &TcpConnHandle) -> u32 {
        handle.inner.lock().snd_nxt
    }

    pub(crate) fn ready_state_of(handle: &TcpConnHandle) -> ReadyState {
        Self::ready_state_for_conn(&handle.inner.lock())
    }

    /// Which directions of the connection have ended, as `POLL_*`.
    pub(crate) fn end_of(handle: &TcpConnHandle) -> u8 {
        let conn = handle.inner.lock();
        let ready = Self::ready_state_for_conn(&conn);
        let mut flags = 0;
        if ready.end {
            flags |= POLL_READ_CLOSED;
        }
        if ready.closed {
            flags |= POLL_WRITE_CLOSED;
        }
        if conn.error.is_some() {
            flags |= POLL_ERROR;
        }
        flags
    }

    pub(crate) fn ready_state_for_handle(
        &self,
        handle: &TcpConnHandle,
    ) -> Result<ReadyState, NetError> {
        Ok(Self::ready_state_for_conn(&handle.inner.lock()))
    }

    pub(crate) fn with_ready_state_for_handle<R>(
        &self,
        handle: &TcpConnHandle,
        f: impl FnOnce(ReadyState) -> R,
    ) -> R {
        let conn = handle.inner.lock();
        f(Self::ready_state_for_conn(&conn))
    }

    #[allow(dead_code)]
    pub(crate) fn try_send(
        &self,
        conn_id: u32,
        data: &[u8],
        now_us: u64,
    ) -> Result<Option<usize>, NetError> {
        self.try_send_inner(conn_id, data, now_us)
    }

    pub(crate) fn try_send_handle_with_publisher(
        &self,
        handle: &TcpConnHandle,
        data: &[u8],
        now_us: u64,
        publisher: &mut dyn TxFramePublisher,
    ) -> Result<SendOutcome, NetError> {
        self.try_send_conn_with_publisher(&handle.inner, data, now_us, Some(publisher))
    }

    #[allow(dead_code)]
    pub(crate) fn try_recv(
        &self,
        conn_id: u32,
        buf: &mut [u8],
        now_us: u64,
    ) -> Result<Option<usize>, NetError> {
        self.try_recv_inner(conn_id, buf, now_us)
    }

    pub(crate) fn try_recv_handle(
        &self,
        handle: &TcpConnHandle,
        buf: &mut [u8],
        now_us: u64,
    ) -> Result<Option<usize>, NetError> {
        self.try_recv_conn(&handle.inner, buf, now_us)
    }

    #[allow(dead_code)]
    pub(crate) fn close(&self, conn_id: u32, now_us: u64) -> Option<FlowKey> {
        self.close_inner(conn_id, now_us)
    }

    /// Tells the peer that nothing more is sent. Receiving goes on.
    pub(crate) fn close_sending(&self, handle: &TcpConnHandle, now_us: u64) {
        let mut conn = handle.inner.lock();
        if conn.tx_exclusive {
            conn.tx_close_pending = true;
        } else {
            self.send_fin_locked(&mut conn, now_us);
        }
        self.update_conn_timer_deadline(&mut conn);
    }

    /// Receiving no longer waits: after what has arrived, it finds the end.
    pub(crate) fn close_receiving(&self, handle: &TcpConnHandle) {
        handle.inner.lock().rx_closed = true;
    }

    /// Like `try_recv_handle`, but the data stays for the next call.
    pub(crate) fn try_peek_handle(
        &self,
        handle: &TcpConnHandle,
        buf: &mut [u8],
    ) -> Result<Option<usize>, NetError> {
        let conn = handle.inner.lock();
        if buf.is_empty() || conn.rx_bytes == 0 {
            return Self::received_nothing(&conn, buf);
        }
        let mut copied = 0;
        for chunk in &conn.rxq {
            let data = &chunk.data.as_slice()[chunk.offset..];
            let take = data.len().min(buf.len() - copied);
            buf[copied..copied + take].copy_from_slice(&data[..take]);
            copied += take;
            if copied == buf.len() {
                break;
            }
        }
        Ok(Some(copied))
    }

    pub(crate) fn close_handle(&self, handle: &TcpConnHandle, now_us: u64) -> Option<FlowKey> {
        self.close_conn(&handle.inner, now_us)
    }

    #[allow(dead_code)]
    pub(crate) fn process_frame(&self, frame: &[u8], now_us: u64) -> bool {
        self.process_frame_inner(frame, now_us)
    }

    #[allow(dead_code)]
    pub(crate) fn process_frame_progress(&self, frame: &[u8], now_us: u64) -> (bool, TcpProgress) {
        self.process_frame_inner_progress(frame, now_us)
    }

    pub(crate) fn process_frame_progress_with_rx_flags(
        &self,
        frame: &[u8],
        rx_flags: u16,
        now_us: u64,
    ) -> (bool, TcpProgress) {
        self.process_frame_inner_progress_with_checksum(
            frame,
            RxChecksumState::from_packet_flags(rx_flags),
            now_us,
        )
    }

    pub(crate) fn process_frame_progress_with_rx_flags_and_packet_buf(
        &self,
        frame: &[u8],
        rx_flags: u16,
        packet_buf: Option<PacketRxBuffer>,
        now_us: u64,
    ) -> (bool, TcpProgress, bool) {
        self.process_frame_inner_progress_with_checksum_and_packet_buf(
            frame,
            RxChecksumState::from_packet_flags(rx_flags),
            packet_buf,
            now_us,
        )
    }

    #[cfg(test)]
    pub(crate) fn poll_timers(&self, now_us: u64) -> bool {
        self.poll_timers_progress(now_us, |_| {})
    }

    /// Calls `signal` for every connection that ends because its peer does not
    /// answer. Timers make no connection ready in any other way.
    pub(crate) fn poll_timers_progress(
        &self,
        now_us: u64,
        signal: impl FnMut(TcpProgress),
    ) -> bool {
        self.poll_timers_inner(now_us, signal)
    }

    pub(crate) fn flush_tx(&self, publisher: &mut dyn TxFramePublisher) -> bool {
        self.flush_tx_inner(publisher)
    }

    pub(crate) fn pending_tx(&self) -> bool {
        self.tx.lock().pending_tx()
    }

    #[cfg(test)]
    pub(crate) fn next_timer_delay_us(&self, now_us: u64) -> Option<u64> {
        self.next_timer_delay_us_inner(now_us)
    }

    pub(crate) fn next_timer_deadline_us(&self) -> Option<u64> {
        self.next_timer_deadline_us_inner()
    }

    pub(crate) fn classify_arp_route(
        frame: &[u8],
        local_ip: u32,
        shard_count: usize,
    ) -> Option<ArpRoute> {
        FluxTcpStack::classify_arp_route_inner(frame, local_ip, shard_count)
    }

    #[cfg(test)]
    pub(super) fn pop_pending_tx_frame_for_test(&self) -> Option<Vec<u8>> {
        self.pop_pending_tx_frame_for_test_inner()
    }

    #[cfg(test)]
    fn clear_pending_tx_for_test(&self) {
        self.clear_pending_tx_for_test_inner()
    }
}

impl FluxTcpMaps {
    fn new(config: StackConfig) -> Self {
        Self {
            next_iss: 0x8000_0000u32
                ^ config.ipv4
                ^ ((config.shard_id as u32).wrapping_mul(0x9e37_79b9)),
            listeners: BTreeMap::new(),
            listeners_by_port: BTreeMap::new(),
            conns: BTreeMap::new(),
            flows: BTreeMap::new(),
            next_listener_id: 1,
            next_conn_id: 1,
        }
    }

    fn alloc_listener_id(&mut self) -> u32 {
        let id = self.next_listener_id;
        self.next_listener_id = self.next_listener_id.wrapping_add(1).max(1);
        id
    }

    fn alloc_conn_id(&mut self) -> u32 {
        let id = self.next_conn_id;
        self.next_conn_id = self.next_conn_id.wrapping_add(1).max(1);
        id
    }

    fn alloc_iss(&mut self) -> u32 {
        let iss = self.next_iss;
        self.next_iss = self.next_iss.wrapping_add(0x0001_0001);
        iss
    }
}

impl TxQueue {
    fn new() -> Self {
        Self {
            pending_tx: VecDeque::new(),
            tx_full: false,
        }
    }

    fn pending_tx(&self) -> bool {
        !self.pending_tx.is_empty()
    }
}

impl MbufPool {
    fn new() -> Self {
        Self {
            free_mbufs: Vec::new(),
        }
    }
}

impl FluxTcpStack {
    fn listen_inner(&self, port: u16, backlog: usize) -> Result<u32, NetError> {
        let mut maps = self.maps.lock();
        if port == 0 || maps.listeners_by_port.contains_key(&port) {
            return Err(NetError::AddrInUse);
        }
        let id = maps.alloc_listener_id();
        let backlog = backlog.max(1);
        maps.listeners.insert(
            id,
            Arc::new(SpinLock::new(Listener {
                backlog_total: backlog,
                backlog_available: backlog,
                accepted: VecDeque::new(),
                closed: false,
            })),
        );
        maps.listeners_by_port.insert(port, id);
        Ok(id)
    }

    fn close_listener_inner(&self, listener_id: u32, now_us: u64) -> Result<(), NetError> {
        let listener = {
            let mut maps = self.maps.lock();
            let Some(listener) = maps.listeners.remove(&listener_id) else {
                return Err(NetError::BadConnId);
            };
            maps.listeners_by_port.retain(|_, id| *id != listener_id);
            listener
        };
        let accepted = {
            let mut listener = listener.lock();
            listener.closed = true;
            core::mem::take(&mut listener.accepted)
        };
        let conns = {
            let maps = self.maps.lock();
            accepted
                .iter()
                .filter_map(|conn_id| maps.conns.get(conn_id).cloned())
                .collect::<Vec<_>>()
        };
        for conn in conns {
            let mut conn = conn.lock();
            if conn.is_active() {
                self.abort(&mut conn, now_us);
                self.update_conn_timer_deadline(&mut conn);
            }
        }
        Ok(())
    }

    fn listener_has_accepted_inner(&self, listener_id: u32) -> bool {
        self.listener_ref(listener_id)
            .is_some_and(|listener| !listener.lock().accepted.is_empty())
    }

    fn try_accept_inner(&self, listener_id: u32) -> Result<Option<(u32, TcpConnHandle)>, NetError> {
        let Some(listener) = self.listener_ref(listener_id) else {
            return Err(NetError::BadConnId);
        };
        loop {
            let conn_id = {
                let mut listener = listener.lock();
                let Some(conn_id) = listener.accepted.pop_front() else {
                    return Ok(None);
                };
                listener.return_backlog_slot();
                conn_id
            };
            // A client can reset its connection while it waits here, and the
            // timer then removes it. That is no reason for `accept` to fail.
            if let Some(conn) = self.conn_handle(conn_id) {
                conn.inner.lock().held = true;
                return Ok(Some((conn_id, conn)));
            }
        }
    }

    /// Call it when a connection ends before its handshake is finished. After
    /// that, `try_accept` returns the slot.
    fn return_backlog_slot(&self, conn: &TcpConn) {
        if let Some(listener) = conn.listener_id.and_then(|id| self.listener_ref(id)) {
            listener.lock().return_backlog_slot();
        }
    }

    fn connect_inner(
        &self,
        remote_ip: u32,
        remote_port: u16,
        local_port: u16,
        now_us: u64,
    ) -> Result<u32, NetError> {
        if remote_port == 0 || local_port == 0 {
            return Err(NetError::InvalidArg);
        }
        let key = FlowKey {
            local_port,
            remote_ip,
            remote_port,
        };
        let (conn_id, iss) = {
            let mut maps = self.maps.lock();
            if maps.flows.contains_key(&key) {
                return Err(NetError::AddrInUse);
            }
            (maps.alloc_conn_id(), maps.alloc_iss())
        };
        let conn = TcpConn {
            id: conn_id,
            listener_id: None,
            local_port,
            remote_ip,
            remote_port,
            remote_mac: None,
            state: TcpState::SynSent,
            iss,
            irs: 0,
            snd_una: iss,
            snd_nxt: iss,
            snd_wl1: 0,
            snd_wl2: iss,
            rcv_nxt: 0,
            tx_last_ack: 0,
            tx_last_win: 0,
            remote_window: u16::MAX as usize,
            snd_wscale: 0,
            rcv_wscale: tcp_scale_window(TCP_RECV_WINDOW),
            wscale_enabled: true,
            mss: self.default_mss(),
            rxq: VecDeque::new(),
            rx_ooo: VecDeque::new(),
            rx_ooo_bytes: 0,
            rx_bytes: 0,
            unacked: VecDeque::new(),
            rx_closed: false,
            error: None,
            held: true,
            close_ready_us: 0,
            last_arp_us: 0,
            delayed_ack_deadline_us: 0,
            delayed_ack_count: 0,
            zero_wnd_probe_deadline_us: 0,
            probes: 0,
            retries: 0,
            unanswered_since_us: 0,
            dup_ack_count: 0,
            tx_exclusive: false,
            tx_deferred_fast_retransmit: false,
            tx_deferred_fast_retransmit_ack: 0,
            tx_close_pending: false,
            next_timer_deadline_us: 0,
        };
        let conn_ref = Arc::new(SpinLock::new(conn));
        let mut maps = self.maps.lock();
        if maps.flows.contains_key(&key) {
            return Err(NetError::AddrInUse);
        }
        maps.flows.insert(key, conn_id);
        maps.conns.insert(conn_id, Arc::clone(&conn_ref));
        drop(maps);
        let mut conn = conn_ref.lock();
        // Look up the address only now. An answer that comes later finds the connection,
        // also if it answers a request for another one.
        if conn.remote_mac.is_none() {
            conn.expect_answer(now_us);
            self.resolve_remote_mac(&mut conn, now_us);
        }
        self.update_conn_timer_deadline(&mut conn);
        Ok(conn_id)
    }

    fn ready_state_inner(&self, conn_id: u32) -> Result<ReadyState, NetError> {
        let Some(conn) = self.conn_ref(conn_id) else {
            return Err(NetError::BadConnId);
        };
        let conn = conn.lock();
        Ok(Self::ready_state_for_conn(&conn))
    }

    fn flow_key_inner(&self, conn_id: u32) -> Option<FlowKey> {
        self.conn_ref(conn_id).map(|conn| conn.lock().flow_key())
    }

    fn ready_state_for_conn(conn: &TcpConn) -> ReadyState {
        let active = conn.is_active();
        ReadyState {
            rx: conn.rx_available() || conn.rx_closed || !active,
            // Sending does not have to wait if it fails.
            tx: conn.can_send() && !conn.tx_exclusive || conn.closed_for_sending(),
            connect: conn.connect_ready(),
            closed: !active,
            end: conn.rx_closed || !active,
        }
    }

    fn try_send_inner(
        &self,
        conn_id: u32,
        data: &[u8],
        now_us: u64,
    ) -> Result<Option<usize>, NetError> {
        let Some(conn) = self.conn_ref(conn_id) else {
            return Err(NetError::BadConnId);
        };
        self.try_send_conn(&conn, data, now_us)
    }

    fn try_send_conn(
        &self,
        conn: &Arc<SpinLock<TcpConn>>,
        data: &[u8],
        now_us: u64,
    ) -> Result<Option<usize>, NetError> {
        self.try_send_conn_with_publisher(conn, data, now_us, None)
            .map(SendOutcome::sent)
    }

    fn try_send_conn_with_publisher(
        &self,
        conn: &Arc<SpinLock<TcpConn>>,
        data: &[u8],
        now_us: u64,
        mut publisher: Option<&mut dyn TxFramePublisher>,
    ) -> Result<SendOutcome, NetError> {
        if data.is_empty() {
            return Ok(SendOutcome::Sent(0));
        }
        if let Some(publisher) = publisher.as_deref_mut()
            && publisher.supports_prepared_retained_frame()
        {
            return self.try_send_conn_exclusive_retained(conn, data, now_us, publisher);
        }
        let mut conn = conn.lock();
        conn.check_open_for_sending()?;
        if conn.tx_exclusive {
            self.update_conn_timer_deadline(&mut conn);
            return Ok(SendOutcome::ConnectionNotReady);
        }
        if !conn.can_send() {
            if conn.remote_mac.is_some()
                && matches!(conn.state, TcpState::Established | TcpState::CloseWait)
                && conn.remote_window <= conn.tx_inflight_bytes()
                && conn.zero_wnd_probe_deadline_us == 0
            {
                conn.zero_wnd_probe_deadline_us = now_us.saturating_add(TCP_ZERO_WINDOW_PROBE_US);
            }
            self.update_conn_timer_deadline(&mut conn);
            return Ok(SendOutcome::ConnectionNotReady);
        }
        let inflight = conn.tx_inflight_bytes();
        let window_room = conn.remote_window.saturating_sub(inflight);
        let stack_room = TCP_MAX_TX_INFLIGHT.saturating_sub(inflight);
        let write_budget = data.len().min(window_room).min(stack_room);
        crate::net::profile_packet_tcp_tx_limits(
            inflight,
            conn.remote_window,
            write_budget,
            window_room == 0,
            stack_room == 0,
            write_budget == 0,
        );
        if write_budget == 0 {
            if conn.zero_wnd_probe_deadline_us == 0 {
                conn.zero_wnd_probe_deadline_us = now_us.saturating_add(TCP_ZERO_WINDOW_PROBE_US);
            }
            self.update_conn_timer_deadline(&mut conn);
            return Ok(SendOutcome::ConnectionNotReady);
        }

        let mut written = 0usize;
        let mut retained_frames = 0usize;
        let mut queued_frames = 0usize;
        while written < write_budget {
            let seg_len = (write_budget - written)
                .min(conn.mss)
                .min(self.max_tcp_payload());
            if seg_len == 0 {
                break;
            }
            if let Some(publisher) = publisher.as_deref_mut() {
                match self.try_send_data_segment_retained(
                    &mut conn,
                    &data[written..written + seg_len],
                    now_us,
                    publisher,
                ) {
                    TxFrameEmit::Published => {
                        written += seg_len;
                        retained_frames = retained_frames.saturating_add(1);
                        continue;
                    }
                    TxFrameEmit::Full | TxFrameEmit::Busy => {
                        break;
                    }
                    TxFrameEmit::Invalid => {}
                }
            }
            let payload = self.copy_tx_payload(&data[written..written + seg_len]);
            self.send_data_segment(&mut conn, payload, now_us);
            queued_frames = queued_frames.saturating_add(1);
            written += seg_len;
        }
        crate::net::profile_packet_try_send_publish_shape(retained_frames, queued_frames);
        self.update_conn_timer_deadline(&mut conn);
        Ok(match written {
            0 => SendOutcome::LaneRefused,
            _ => SendOutcome::Sent(written),
        })
    }

    fn try_send_conn_exclusive_retained(
        &self,
        conn_ref: &Arc<SpinLock<TcpConn>>,
        data: &[u8],
        now_us: u64,
        publisher: &mut dyn TxFramePublisher,
    ) -> Result<SendOutcome, NetError> {
        let write_budget = {
            let mut conn = conn_ref.lock();
            conn.check_open_for_sending()?;
            if conn.tx_exclusive {
                self.update_conn_timer_deadline(&mut conn);
                return Ok(SendOutcome::ConnectionNotReady);
            }
            if !conn.can_send() {
                if conn.remote_mac.is_some()
                    && matches!(conn.state, TcpState::Established | TcpState::CloseWait)
                    && conn.remote_window <= conn.tx_inflight_bytes()
                    && conn.zero_wnd_probe_deadline_us == 0
                {
                    conn.zero_wnd_probe_deadline_us =
                        now_us.saturating_add(TCP_ZERO_WINDOW_PROBE_US);
                }
                self.update_conn_timer_deadline(&mut conn);
                return Ok(SendOutcome::ConnectionNotReady);
            }
            let inflight = conn.tx_inflight_bytes();
            let window_room = conn.remote_window.saturating_sub(inflight);
            let stack_room = TCP_MAX_TX_INFLIGHT.saturating_sub(inflight);
            let write_budget = data.len().min(window_room).min(stack_room);
            crate::net::profile_packet_tcp_tx_limits(
                inflight,
                conn.remote_window,
                write_budget,
                window_room == 0,
                stack_room == 0,
                write_budget == 0,
            );
            if write_budget == 0 {
                if conn.zero_wnd_probe_deadline_us == 0 {
                    conn.zero_wnd_probe_deadline_us =
                        now_us.saturating_add(TCP_ZERO_WINDOW_PROBE_US);
                }
                self.update_conn_timer_deadline(&mut conn);
                return Ok(SendOutcome::ConnectionNotReady);
            }
            conn.tx_exclusive = true;
            write_budget
        };

        let mut written = 0usize;
        let mut retained_frames = 0usize;
        let mut prepared_batch = PreparedTxExclusiveBatch::new();
        let mut stop = false;
        while written < write_budget && !stop {
            prepared_batch.clear();
            let mut prepared_bytes = 0usize;
            while written + prepared_bytes < write_budget && !prepared_batch.is_full() {
                let Some(segment) = self.snapshot_tx_exclusive_segment(
                    conn_ref,
                    write_budget - written - prepared_bytes,
                    prepared_bytes,
                ) else {
                    stop = true;
                    break;
                };
                let start = written + prepared_bytes;
                let end = start + segment.payload_len;
                let payload = &data[start..end];
                let mut fill = |out: &mut [u8]| {
                    write_tcp_frame_from_app_data(self.config, &segment.spec, payload, out)
                };
                let frame = match publisher.prepare_retained_frame(&mut fill) {
                    Ok(frame) => frame,
                    Err(TxFrameEmit::Full | TxFrameEmit::Busy | TxFrameEmit::Invalid) => {
                        stop = true;
                        break;
                    }
                    Err(TxFrameEmit::Published) => unreachable!(),
                };
                prepared_bytes += segment.payload_len;
                let pushed = prepared_batch.push(PreparedTxExclusiveSegment { segment, frame });
                debug_assert!(pushed);
            }

            if prepared_batch.is_empty() {
                break;
            }

            if !publisher.begin_prepared_retained_commit_batch() {
                break;
            }
            let completed = prepared_batch.drain_until(|prepared| {
                let segment = prepared.segment;
                let mut committed = false;
                let mut before_publish = |slot: PacketTxPayloadSlot| {
                    let mut conn = conn_ref.lock();
                    if !conn.tx_exclusive
                        || conn.snd_nxt != segment.spec.seq
                        || !matches!(conn.state, TcpState::Established | TcpState::CloseWait)
                    {
                        return false;
                    }
                    conn.snd_nxt = conn.snd_nxt.wrapping_add(segment.payload_len as u32);
                    crate::net::profile_packet_tcp_ack_data_frame();
                    note_ack_advertised(&mut conn);
                    conn.unacked.push_back(TxSegment {
                        seq: segment.spec.seq,
                        len: segment.payload_len,
                        flags: segment.spec.flags,
                        payload: Some(TxPayload::PacketSlot(PacketTxSlotPayload { slot })),
                        last_sent_us: now_us,
                    });
                    committed = true;
                    true
                };
                match publisher.commit_prepared_retained_frame(prepared.frame, &mut before_publish)
                {
                    Ok(_) if committed => {
                        written += segment.payload_len;
                        retained_frames = retained_frames.saturating_add(1);
                        true
                    }
                    Ok(_) | Err(TxFrameEmit::Full | TxFrameEmit::Busy | TxFrameEmit::Invalid) => {
                        stop = true;
                        false
                    }
                    Err(TxFrameEmit::Published) => unreachable!(),
                }
            });
            publisher.finish_prepared_retained_commit_batch();
            if !completed {
                break;
            }
        }
        crate::net::profile_packet_try_send_publish_shape(retained_frames, 0);
        let mut conn = conn_ref.lock();
        self.finish_tx_exclusive_locked(&mut conn, now_us);
        self.update_conn_timer_deadline(&mut conn);
        Ok(match written {
            0 if Self::ready_state_for_conn(&conn).tx => SendOutcome::LaneRefused,
            0 => SendOutcome::ConnectionNotReady,
            _ => SendOutcome::Sent(written),
        })
    }

    fn snapshot_tx_exclusive_segment(
        &self,
        conn_ref: &Arc<SpinLock<TcpConn>>,
        remaining_budget: usize,
        prepared_bytes: usize,
    ) -> Option<TxExclusiveSegment> {
        let conn = conn_ref.lock();
        if !conn.tx_exclusive || !conn.can_send() {
            return None;
        }
        let inflight = conn.tx_inflight_bytes().saturating_add(prepared_bytes);
        let window_room = conn.remote_window.saturating_sub(inflight);
        let stack_room = TCP_MAX_TX_INFLIGHT.saturating_sub(inflight);
        let budget = remaining_budget.min(window_room).min(stack_room);
        if budget == 0 {
            return None;
        }
        let payload_len = budget.min(conn.mss).min(self.max_tcp_payload());
        if payload_len == 0 {
            return None;
        }
        let dst_mac = conn.remote_mac?;
        let flags = TCP_ACK | TCP_PSH;
        Some(TxExclusiveSegment {
            spec: TcpFrameSpec {
                dst_mac,
                remote_ip: conn.remote_ip,
                local_port: conn.local_port,
                remote_port: conn.remote_port,
                seq: conn.snd_nxt.wrapping_add(prepared_bytes as u32),
                ack: conn.rcv_nxt,
                flags,
                window: conn.advertised_window(),
                syn_options: None,
                payload: PendingPayload::Empty,
            },
            payload_len,
        })
    }

    fn try_recv_inner(
        &self,
        conn_id: u32,
        buf: &mut [u8],
        now_us: u64,
    ) -> Result<Option<usize>, NetError> {
        let Some(conn) = self.conn_ref(conn_id) else {
            return Err(NetError::BadConnId);
        };
        self.try_recv_conn(&conn, buf, now_us)
    }

    fn try_recv_conn(
        &self,
        conn: &Arc<SpinLock<TcpConn>>,
        buf: &mut [u8],
        now_us: u64,
    ) -> Result<Option<usize>, NetError> {
        let mut conn = conn.lock();
        if buf.is_empty() || conn.rx_bytes == 0 {
            return Self::received_nothing(&conn, buf);
        }

        let mut copied = 0usize;
        while copied < buf.len() {
            let (take, pop_front) = {
                let Some(front) = conn.rxq.front_mut() else {
                    break;
                };
                let chunk = front.data.as_slice();
                let chunk_len = chunk.len();
                let available = chunk_len.saturating_sub(front.offset);
                if available == 0 {
                    (0, true)
                } else {
                    let take = (buf.len() - copied).min(available);
                    buf[copied..copied + take]
                        .copy_from_slice(&chunk[front.offset..front.offset + take]);
                    crate::net::profile_packet_tcp_app_rx_copy(take);
                    front.offset += take;
                    (take, front.offset == chunk_len)
                }
            };
            if take == 0 && !pop_front {
                break;
            }
            copied += take;
            conn.rx_bytes = conn.rx_bytes.saturating_sub(take);
            if pop_front && let Some(chunk) = conn.rxq.pop_front() {
                self.recycle_rx_payload(chunk.data);
            }
        }
        if copied != 0 {
            if should_send_window_update_ack(&conn) {
                self.send_ack_control(
                    &mut conn,
                    now_us,
                    crate::net::TcpAckProfileReason::WindowUpdate,
                );
            }
            self.update_conn_timer_deadline(&mut conn);
        }
        Ok(Some(copied))
    }

    /// What receiving returns if there is no data for `buf`.
    fn received_nothing(conn: &TcpConn, buf: &[u8]) -> Result<Option<usize>, NetError> {
        match conn.error {
            _ if buf.is_empty() || conn.rx_closed => Ok(Some(0)),
            Some(error) => Err(error),
            None if !conn.is_active() => Ok(Some(0)),
            None => Ok(None),
        }
    }

    fn close_inner(&self, conn_id: u32, now_us: u64) -> Option<FlowKey> {
        let conn = self.conn_ref(conn_id)?;
        self.close_conn(&conn, now_us)
    }

    /// Closes every listener and every connection that the program has open.
    pub(crate) fn close_all(&self, now_us: u64) {
        loop {
            let listener = self.maps.lock().listeners.keys().next().copied();
            let Some(listener_id) = listener else {
                break;
            };
            let _ = self.close_listener_inner(listener_id, now_us);
        }
        self.any_conn(|conn| {
            if conn.lock().held {
                self.close_conn(conn, now_us);
            }
            false
        });
    }

    /// Whether the peers have received everything that was sent on closed connections, and
    /// no frame waits for room in the TX ring.
    pub(crate) fn everything_is_delivered(&self) -> bool {
        !self.any_conn(|conn| conn.lock().has_undelivered_data()) && !self.pending_tx()
    }

    /// Whether `check` is true for a connection. It may lock the connection: the maps are
    /// not locked meanwhile.
    fn any_conn(&self, mut check: impl FnMut(&Arc<SpinLock<TcpConn>>) -> bool) -> bool {
        let next = |after: Option<u32>| {
            let from = after.map_or(Bound::Unbounded, Bound::Excluded);
            let maps = self.maps.lock();
            let (id, conn) = maps.conns.range((from, Bound::Unbounded)).next()?;
            Some((*id, Arc::clone(conn)))
        };
        let mut last = None;
        while let Some((id, conn)) = next(last) {
            if check(&conn) {
                return true;
            }
            last = Some(id);
        }
        false
    }

    fn close_conn(&self, conn: &Arc<SpinLock<TcpConn>>, now_us: u64) -> Option<FlowKey> {
        let mut conn = conn.lock();
        let key = conn.flow_key();
        conn.held = false;
        if conn.tx_exclusive {
            conn.tx_close_pending = true;
        } else {
            self.apply_close_locked(&mut conn, now_us);
        }
        self.update_conn_timer_deadline(&mut conn);
        Some(key)
    }

    fn conn_ref(&self, conn_id: u32) -> Option<Arc<SpinLock<TcpConn>>> {
        self.maps.lock().conns.get(&conn_id).cloned()
    }

    fn listener_ref(&self, listener_id: u32) -> Option<Arc<SpinLock<Listener>>> {
        self.maps.lock().listeners.get(&listener_id).cloned()
    }

    fn conn_id_for_flow(&self, key: &FlowKey) -> Option<u32> {
        self.maps.lock().flows.get(key).copied()
    }

    /// Call it before unlocking a connection whose timers may have changed.
    fn update_conn_timer_deadline(&self, conn: &mut TcpConn) {
        let old_deadline = conn.next_timer_deadline_us;
        let new_deadline = conn_next_timer_deadline_us(conn);
        if old_deadline == new_deadline {
            return;
        }
        conn.next_timer_deadline_us = new_deadline;

        let mut timers = self.timers.lock();
        if old_deadline != 0 {
            timers.deadlines.remove(&(old_deadline, conn.id));
        }
        if new_deadline != 0 {
            timers.deadlines.insert((new_deadline, conn.id));
        }
    }

    fn next_timer_deadline_us_inner(&self) -> Option<u64> {
        let timers = self.timers.lock();
        timers.deadlines.first().map(|&(deadline, _)| deadline)
    }

    #[allow(dead_code)]
    fn process_frame_inner(&self, frame: &[u8], now_us: u64) -> bool {
        self.process_frame_inner_progress(frame, now_us).0
    }

    fn process_frame_inner_progress(&self, frame: &[u8], now_us: u64) -> (bool, TcpProgress) {
        self.process_frame_inner_progress_with_checksum(frame, RxChecksumState::default(), now_us)
    }

    fn process_frame_inner_progress_with_checksum(
        &self,
        frame: &[u8],
        checksum: RxChecksumState,
        now_us: u64,
    ) -> (bool, TcpProgress) {
        let (made_progress, tcp_progress, _) = self
            .process_frame_inner_progress_with_checksum_and_packet_buf(
                frame, checksum, None, now_us,
            );
        (made_progress, tcp_progress)
    }

    fn process_frame_inner_progress_with_checksum_and_packet_buf(
        &self,
        frame: &[u8],
        checksum: RxChecksumState,
        packet_buf: Option<PacketRxBuffer>,
        now_us: u64,
    ) -> (bool, TcpProgress, bool) {
        let Some(eth) = parse_ethernet(frame) else {
            return (false, TcpProgress::default(), false);
        };
        match eth.ethertype {
            ETH_TYPE_ARP => (
                self.process_arp(frame, now_us),
                TcpProgress::default(),
                false,
            ),
            ETH_TYPE_IPV4 => self.process_ipv4_tcp(frame, checksum, packet_buf, now_us),
            _ => (false, TcpProgress::default(), false),
        }
    }

    fn poll_timers_inner(&self, now_us: u64, mut signal: impl FnMut(TcpProgress)) -> bool {
        // Take the due connections first. One whose deadline is still due after
        // its turn waits for the next poll and cannot keep this loop running.
        let mut due = {
            let mut timers = self.timers.lock();
            if timers
                .deadlines
                .first()
                .is_none_or(|&(deadline, _)| deadline > now_us)
            {
                return false;
            }
            let mut due = core::mem::take(&mut timers.due);
            due.extend(
                timers
                    .deadlines
                    .iter()
                    .take_while(|&&(deadline, _)| deadline <= now_us)
                    .map(|&(_, conn_id)| conn_id),
            );
            due
        };

        let mut made_progress = false;
        for &conn_id in &due {
            // Another vCPU can have removed the connection since.
            let Some(conn_ref) = self.conn_ref(conn_id) else {
                continue;
            };
            let mut conn = conn_ref.lock();
            if let Some((deadline, error)) = conn.answer_deadline()
                && now_us >= deadline
                && conn.is_active()
            {
                let before = Self::ready_state_for_conn(&conn);
                self.fail(&mut conn, error, now_us);
                let after = Self::ready_state_for_conn(&conn);
                self.update_conn_timer_deadline(&mut conn);
                drop(conn);
                signal(TcpProgress::conn_transition(conn_id, before, after));
                made_progress = true;
                continue;
            }
            if conn.remote_mac.is_none() && conn.is_active() {
                made_progress |= self.resolve_remote_mac(&mut conn, now_us);
                self.update_conn_timer_deadline(&mut conn);
                continue;
            }

            if conn.delayed_ack_deadline_us != 0 && now_us >= conn.delayed_ack_deadline_us {
                conn.delayed_ack_deadline_us = 0;
                conn.delayed_ack_count = 0;
                self.send_ack_control(
                    &mut conn,
                    now_us,
                    crate::net::TcpAckProfileReason::DelayedTimer,
                );
                made_progress = true;
            }

            if conn.zero_wnd_probe_deadline_us != 0 && now_us >= conn.zero_wnd_probe_deadline_us {
                self.queue_tcp_frame(
                    &conn,
                    conn.snd_una.wrapping_sub(1),
                    conn.rcv_nxt,
                    TCP_ACK,
                    &[],
                );
                crate::net::profile_packet_tcp_ack_control(
                    crate::net::TcpAckProfileReason::ZeroWindowProbe,
                );
                note_ack_advertised(&mut conn);
                conn.expect_answer(now_us);
                conn.probes = conn.probes.saturating_add(1);
                conn.zero_wnd_probe_deadline_us =
                    now_us.saturating_add(retry_interval_us(TCP_ZERO_WINDOW_PROBE_US, conn.probes));
                made_progress = true;
            }

            let retransmit_deadline = conn.retransmit_deadline_us();
            if retransmit_deadline != 0 && now_us >= retransmit_deadline {
                conn.expect_answer(now_us);
                conn.retries = conn.retries.saturating_add(1);
                // After the first time, one segment is enough to find out whether the
                // peer is back. When it answers, the others are sent again at once.
                let count = if conn.retries == 1 { usize::MAX } else { 1 };
                let mut retransmit = Vec::new();
                let snd_una = conn.snd_una;
                let local_port = conn.local_port;
                let remote_port = conn.remote_port;
                let ack = conn.rcv_nxt;
                let state = conn.state;
                for segment in conn.unacked.iter_mut().take(count) {
                    if now_us.saturating_sub(segment.last_sent_us) >= TCP_RETRANSMIT_US {
                        segment.last_sent_us = now_us;
                        if let Some(item) = self.retransmit_payload(segment, snd_una) {
                            let flags = retransmit_segment_flags(state, ack, item.flags);
                            crate::net::profile_tcp_retransmit_timer(
                                local_port,
                                remote_port,
                                item.seq,
                                ack,
                                flags,
                                item.payload.as_ref().map_or(0, |payload| payload.len()),
                            );
                            retransmit.push((item, flags));
                        }
                    }
                }
                for (item, flags) in retransmit {
                    if let Some(payload) = item.payload {
                        self.queue_tcp_frame_owned_payload(
                            &conn,
                            item.seq,
                            conn.rcv_nxt,
                            flags,
                            payload,
                        );
                    } else {
                        self.queue_tcp_frame(&conn, item.seq, conn.rcv_nxt, flags, &[]);
                    }
                    note_ack_advertised(&mut conn);
                    made_progress = true;
                }
            }

            if conn.ends_at_deadline() && conn.close_ready_us != 0 && now_us >= conn.close_ready_us
            {
                if conn.state == TcpState::SynReceived {
                    self.return_backlog_slot(&conn);
                }
                let key = conn.flow_key();
                self.recycle_conn_payloads(&mut conn);
                // The application can still hold the connection and use it, so
                // leave no timer that a later update would queue again.
                conn.close_ready_us = 0;
                conn.delayed_ack_deadline_us = 0;
                conn.zero_wnd_probe_deadline_us = 0;
                self.update_conn_timer_deadline(&mut conn);
                drop(conn);
                let mut maps = self.maps.lock();
                maps.flows.remove(&key);
                maps.conns.remove(&conn_id);
                made_progress = true;
                continue;
            }

            self.update_conn_timer_deadline(&mut conn);
        }
        due.clear();
        self.timers.lock().due = due;
        made_progress
    }

    fn flush_tx_inner(&self, publisher: &mut dyn TxFramePublisher) -> bool {
        let mut made_progress = false;
        let mut published_frames = 0usize;
        loop {
            let mut tx = self.tx.lock();
            let Some(frame) = tx.pending_tx.pop_front() else {
                tx.tx_full = false;
                crate::net::profile_packet_flush_tx_shape(published_frames);
                return made_progress;
            };

            let host_released = frame.can_use_host_released_tx();
            if host_released
                && publisher.supports_prepared_retained_frame()
                && publisher.begin_prepared_retained_commit_batch()
            {
                let mut next_frame = Some(frame);
                let mut stop = false;
                let mut batch_frames = 0usize;
                while !stop && batch_frames < TCP_TX_EXCLUSIVE_PREPARE_BATCH {
                    let Some(frame) =
                        next_frame
                            .take()
                            .or_else(|| match tx.pending_tx.pop_front() {
                                Some(frame) if frame.can_use_host_released_tx() => Some(frame),
                                Some(frame) => {
                                    tx.pending_tx.push_front(frame);
                                    None
                                }
                                None => None,
                            })
                    else {
                        break;
                    };
                    let mut fill = |buf: &mut [u8]| self.write_pending_frame(&frame, buf);
                    match publisher.publish_host_released_frame(&mut fill) {
                        TxFrameEmit::Published => {
                            self.recycle_pending_frame(frame);
                            published_frames = published_frames.saturating_add(1);
                            batch_frames = batch_frames.saturating_add(1);
                            made_progress = true;
                        }
                        TxFrameEmit::Invalid => {
                            self.recycle_pending_frame(frame);
                            batch_frames = batch_frames.saturating_add(1);
                        }
                        TxFrameEmit::Full => {
                            tx.pending_tx.push_front(frame);
                            tx.tx_full = true;
                            stop = true;
                        }
                        TxFrameEmit::Busy => {
                            tx.pending_tx.push_front(frame);
                            stop = true;
                        }
                    }
                }
                drop(tx);
                publisher.finish_prepared_retained_commit_batch();
                if stop {
                    crate::net::profile_packet_flush_tx_shape(published_frames);
                    return made_progress;
                }
                continue;
            }

            let mut fill = |buf: &mut [u8]| self.write_pending_frame(&frame, buf);
            let emit = if host_released {
                publisher.publish_host_released_frame(&mut fill)
            } else {
                publisher.publish_frame(&mut fill)
            };
            let result = match emit {
                TxFrameEmit::Published => TxFrameEmit::Published,
                TxFrameEmit::Invalid => TxFrameEmit::Invalid,
                TxFrameEmit::Full => {
                    tx.pending_tx.push_front(frame);
                    tx.tx_full = true;
                    crate::net::profile_packet_flush_tx_shape(published_frames);
                    return made_progress;
                }
                TxFrameEmit::Busy => {
                    tx.pending_tx.push_front(frame);
                    crate::net::profile_packet_flush_tx_shape(published_frames);
                    return made_progress;
                }
            };
            drop(tx);

            match result {
                TxFrameEmit::Published => {
                    self.recycle_pending_frame(frame);
                    published_frames = published_frames.saturating_add(1);
                    made_progress = true;
                }
                TxFrameEmit::Invalid => {
                    self.recycle_pending_frame(frame);
                }
                TxFrameEmit::Full | TxFrameEmit::Busy => unreachable!(),
            }
        }
    }

    #[cfg(test)]
    fn next_timer_delay_us_inner(&self, now_us: u64) -> Option<u64> {
        self.next_timer_deadline_us_inner()
            .map(|deadline| deadline.saturating_sub(now_us))
    }

    fn classify_arp_route_inner(
        frame: &[u8],
        local_ip: u32,
        shard_count: usize,
    ) -> Option<ArpRoute> {
        if shard_count <= 1 {
            return None;
        }
        let eth = parse_ethernet(frame)?;
        if eth.ethertype != ETH_TYPE_ARP {
            return None;
        }
        let arp = parse_arp(frame)?;
        match arp.operation {
            ARP_OP_REQUEST if arp.target_ip == local_ip => Some(ArpRoute::Owner),
            ARP_OP_REPLY => Some(ArpRoute::Fanout),
            _ => None,
        }
    }

    fn process_arp(&self, frame: &[u8], now_us: u64) -> bool {
        let Some(arp) = parse_arp(frame) else {
            return false;
        };
        self.learn_arp(arp.sender_ip, arp.sender_mac);
        match arp.operation {
            ARP_OP_REQUEST if arp.target_ip == self.config.ipv4 => {
                self.queue_arp_reply(arp.sender_mac, arp.sender_ip);
                true
            }
            ARP_OP_REPLY => {
                let conns = {
                    let maps = self.maps.lock();
                    maps.conns.values().cloned().collect::<Vec<_>>()
                };
                for conn in conns {
                    let mut conn = conn.lock();
                    if conn.remote_mac.is_none()
                        && self.next_hop_ip(conn.remote_ip) == arp.sender_ip
                    {
                        self.set_remote_mac(&mut conn, arp.sender_mac, now_us);
                        self.update_conn_timer_deadline(&mut conn);
                    }
                }
                true
            }
            _ => false,
        }
    }

    fn process_ipv4_tcp(
        &self,
        frame: &[u8],
        checksum: RxChecksumState,
        packet_buf: Option<PacketRxBuffer>,
        now_us: u64,
    ) -> (bool, TcpProgress, bool) {
        let Some(view) = parse_tcp_packet_with_checksum(frame, checksum) else {
            return (false, TcpProgress::default(), false);
        };
        if view.ip.dst != self.config.ipv4 {
            return (false, TcpProgress::default(), false);
        }
        self.learn_arp(view.ip.src, view.eth.src);
        let key = FlowKey {
            local_port: view.tcp.dst_port,
            remote_ip: view.ip.src,
            remote_port: view.tcp.src_port,
        };
        if let Some(conn_id) = self.conn_id_for_flow(&key) {
            return self.process_conn_packet(conn_id, frame, view, packet_buf, now_us);
        }
        if view.tcp.flags & TCP_SYN != 0 && view.tcp.flags & TCP_ACK == 0 {
            return (
                self.process_listener_syn(view, key, now_us),
                TcpProgress::default(),
                false,
            );
        }
        if view.tcp.flags & TCP_RST == 0 {
            self.queue_reset_for_view(&view);
        }
        (true, TcpProgress::default(), false)
    }

    fn process_listener_syn(&self, view: TcpPacketView, key: FlowKey, now_us: u64) -> bool {
        let Some(listener_id) = self
            .maps
            .lock()
            .listeners_by_port
            .get(&view.tcp.dst_port)
            .copied()
        else {
            self.queue_reset_for_view(&view);
            return true;
        };
        if view.payload_len != 0 {
            return true;
        }
        let Some(listener_ref) = self.listener_ref(listener_id) else {
            return false;
        };
        {
            let mut listener = listener_ref.lock();
            if listener.closed || listener.backlog_available == 0 {
                return true;
            }
            listener.backlog_available -= 1;
        }
        let mss = normalize_mss(
            view.tcp.options.mss.unwrap_or_else(|| self.default_mss()),
            self.default_mss(),
        );
        let wscale_enabled = view.tcp.options.wscale.is_some();
        let snd_wscale = view.tcp.options.wscale.unwrap_or(0).min(14);
        let rcv_wscale = if wscale_enabled {
            tcp_scale_window(TCP_RECV_WINDOW)
        } else {
            0
        };
        let conn_ref = {
            let mut maps = self.maps.lock();
            if maps.flows.contains_key(&key) {
                listener_ref.lock().return_backlog_slot();
                return true;
            }
            let conn_id = maps.alloc_conn_id();
            let iss = maps.alloc_iss();
            let conn = TcpConn {
                id: conn_id,
                listener_id: Some(listener_id),
                local_port: view.tcp.dst_port,
                remote_ip: view.ip.src,
                remote_port: view.tcp.src_port,
                remote_mac: Some(view.eth.src),
                state: TcpState::SynReceived,
                iss,
                irs: view.tcp.seq,
                snd_una: iss,
                snd_nxt: iss,
                snd_wl1: view.tcp.seq,
                snd_wl2: iss,
                rcv_nxt: view.tcp.seq.wrapping_add(1),
                tx_last_ack: 0,
                tx_last_win: 0,
                remote_window: (view.tcp.window as usize) << snd_wscale,
                snd_wscale,
                rcv_wscale,
                wscale_enabled,
                mss,
                rxq: VecDeque::new(),
                rx_ooo: VecDeque::new(),
                rx_ooo_bytes: 0,
                rx_bytes: 0,
                unacked: VecDeque::new(),
                rx_closed: false,
                error: None,
                held: false,
                close_ready_us: now_us.saturating_add(TCP_HANDSHAKE_TIMEOUT_US),
                last_arp_us: 0,
                delayed_ack_deadline_us: 0,
                delayed_ack_count: 0,
                zero_wnd_probe_deadline_us: 0,
                probes: 0,
                retries: 0,
                unanswered_since_us: 0,
                dup_ack_count: 0,
                tx_exclusive: false,
                tx_deferred_fast_retransmit: false,
                tx_deferred_fast_retransmit_ack: 0,
                tx_close_pending: false,
                next_timer_deadline_us: 0,
            };
            let conn_ref = Arc::new(SpinLock::new(conn));
            // Attach the passive-open 5-tuple before publishing the SYN-ACK so
            // duplicate RX delivery cannot allocate a second half-open
            // connection for the same SYN.
            maps.flows.insert(key, conn_id);
            maps.conns.insert(conn_id, Arc::clone(&conn_ref));
            conn_ref
        };

        let mut conn = conn_ref.lock();
        self.send_control(&mut conn, TCP_SYN | TCP_ACK, Some(mss), now_us);
        self.update_conn_timer_deadline(&mut conn);
        true
    }

    fn process_conn_packet(
        &self,
        conn_id: u32,
        frame: &[u8],
        view: TcpPacketView,
        packet_buf: Option<PacketRxBuffer>,
        now_us: u64,
    ) -> (bool, TcpProgress, bool) {
        let Some(conn_ref) = self.conn_ref(conn_id) else {
            return (false, TcpProgress::default(), false);
        };
        let mut conn = conn_ref.lock();
        let before = Self::ready_state_for_conn(&conn);
        let mut progress = TcpProgress::default();
        conn.remote_mac = Some(view.eth.src);
        macro_rules! finish {
            ($value:expr, $retained:expr) => {{
                progress.merge(TcpProgress::conn_transition(
                    conn_id,
                    before,
                    Self::ready_state_for_conn(&conn),
                ));
                self.update_conn_timer_deadline(&mut conn);
                return ($value, progress, $retained);
            }};
            ($value:expr) => {
                finish!($value, false)
            };
        }

        if conn.state == TcpState::SynSent {
            if view.tcp.flags & TCP_ACK != 0
                && (seq_lte(view.tcp.ack, conn.iss) || seq_after(view.tcp.ack, conn.snd_nxt))
            {
                self.queue_reset_for_view(&view);
                finish!(true);
            }
            if view.tcp.flags & TCP_RST != 0 {
                if view.tcp.flags & TCP_ACK != 0
                    && seq_lte(conn.snd_una, view.tcp.ack)
                    && seq_lte(view.tcp.ack, conn.snd_nxt)
                {
                    self.fail(&mut conn, NetError::ConnectionRefused, now_us);
                }
                finish!(true);
            }
            if view.tcp.flags & TCP_SYN != 0 {
                conn.irs = view.tcp.seq;
                conn.rcv_nxt = view.tcp.seq.wrapping_add(1);
                conn.snd_wscale = view.tcp.options.wscale.unwrap_or(0).min(14);
                if view.tcp.options.wscale.is_none() {
                    conn.rcv_wscale = 0;
                    conn.wscale_enabled = false;
                }
                conn.remote_window = (view.tcp.window as usize) << conn.snd_wscale;
                conn.snd_wl1 = view.tcp.seq;
                conn.snd_wl2 = view.tcp.ack;
                let default_mss = self.default_mss();
                conn.mss = normalize_mss(view.tcp.options.mss.unwrap_or(conn.mss), default_mss);
                if view.tcp.flags & TCP_ACK != 0 {
                    self.apply_ack(
                        &mut conn,
                        view.tcp.seq,
                        view.tcp.ack,
                        view.tcp.window,
                        view.payload_len,
                        now_us,
                    );
                }
                if seq_after(conn.snd_una, conn.iss) {
                    conn.state = TcpState::Established;
                    self.send_ack_control(
                        &mut conn,
                        now_us,
                        crate::net::TcpAckProfileReason::Other,
                    );
                }
            }
            finish!(true);
        }
        let seg_len = tcp_segment_len(view.tcp.flags, view.payload_len);
        if !is_acceptable(&conn, view.tcp.seq, seg_len, view.tcp.flags) {
            if view.tcp.flags & TCP_RST == 0 {
                self.send_ack_control(
                    &mut conn,
                    now_us,
                    crate::net::TcpAckProfileReason::Immediate,
                );
            }
            finish!(true);
        }

        if view.tcp.flags & (TCP_RST | TCP_SYN) != 0 && conn.state == TcpState::SynReceived {
            self.return_backlog_slot(&conn);
        }

        if view.tcp.flags & TCP_RST != 0 {
            // In `TimeWait`, both sides have everything. The peer has forgotten the
            // connection, and answers a late packet with a reset.
            if conn.state != TcpState::TimeWait {
                self.fail(&mut conn, NetError::ConnectionReset, now_us);
            }
            finish!(true);
        }

        if view.tcp.flags & TCP_SYN != 0 {
            self.queue_reset_for_view(&view);
            self.fail(&mut conn, NetError::ConnectionReset, now_us);
            finish!(true);
        }

        if view.tcp.flags & TCP_ACK == 0 {
            finish!(true);
        }

        if seq_after(view.tcp.ack, conn.snd_nxt) {
            self.send_ack_control(
                &mut conn,
                now_us,
                crate::net::TcpAckProfileReason::Immediate,
            );
            finish!(true);
        }

        if matches!(conn.state, TcpState::SynReceived) {
            if !(seq_lte(conn.snd_una, view.tcp.ack) && seq_lte(view.tcp.ack, conn.snd_nxt)) {
                self.queue_reset_raw(ResetPacket {
                    remote_mac: view.eth.src,
                    remote_ip: view.ip.src,
                    remote_port: view.tcp.src_port,
                    local_port: view.tcp.dst_port,
                    seq: view.tcp.ack,
                    ack: 0,
                    flags: TCP_RST,
                });
                finish!(true);
            }
            conn.state = TcpState::Established;
            conn.close_ready_us = 0;
            let mut accepted = false;
            if let Some(listener_id) = conn.listener_id
                && let Some(listener) = self.listener_ref(listener_id)
            {
                let mut listener = listener.lock();
                if !listener.closed {
                    listener.accepted.push_back(conn_id);
                    progress.merge(TcpProgress::listener_accept(listener_id));
                    accepted = true;
                }
            }
            if !accepted {
                self.abort(&mut conn, now_us);
                finish!(true);
            }
        }

        self.apply_ack(
            &mut conn,
            view.tcp.seq,
            view.tcp.ack,
            view.tcp.window,
            view.payload_len,
            now_us,
        );

        if !conn.tx_exclusive {
            self.advance_fin_state_if_unacked_empty(&mut conn, now_us);
        }

        let new_data = view.payload_len != 0
            && seq_after(
                view.tcp.seq.wrapping_add(view.payload_len as u32),
                conn.rcv_nxt,
            );
        if new_data && conn.closed_by_program() {
            // Tell the peer that nobody will read this.
            self.abort(&mut conn, now_us);
            finish!(true);
        }

        if matches!(
            conn.state,
            TcpState::Established | TcpState::FinWait1 | TcpState::FinWait2
        ) {
            let retained = self.process_payload_and_fin(&mut conn, frame, view, packet_buf, now_us);
            finish!(true, retained);
        }
        finish!(true);
    }

    fn process_payload_and_fin(
        &self,
        conn: &mut TcpConn,
        frame: &[u8],
        view: TcpPacketView,
        packet_buf: Option<PacketRxBuffer>,
        now_us: u64,
    ) -> bool {
        let payload = &frame[view.payload_offset..view.payload_offset + view.payload_len];
        let fin = view.tcp.flags & TCP_FIN != 0;
        if payload.is_empty() && !fin {
            return false;
        }

        let ingest = self.ingest_rx_segment(
            conn,
            view.tcp.seq,
            payload,
            fin,
            packet_buf,
            view.payload_offset,
        );

        if ingest.fin_consumed {
            conn.rx_closed = true;
            conn.state = match conn.state {
                TcpState::Established => TcpState::CloseWait,
                TcpState::FinWait1 => TcpState::Closing,
                TcpState::FinWait2 => TcpState::TimeWait,
                other => other,
            };
            if conn.state == TcpState::TimeWait {
                conn.close_ready_us = now_us.saturating_add(TCP_TIME_WAIT_US);
            }
        }

        if ingest.immediate_ack || ingest.fin_consumed {
            conn.delayed_ack_deadline_us = 0;
            conn.delayed_ack_count = 0;
            self.send_ack_control(conn, now_us, crate::net::TcpAckProfileReason::Immediate);
        } else if ingest.accepted_text {
            conn.delayed_ack_count = conn.delayed_ack_count.saturating_add(1);
            if conn.delayed_ack_count >= 2 {
                conn.delayed_ack_deadline_us = 0;
                conn.delayed_ack_count = 0;
                self.send_ack_control(
                    conn,
                    now_us,
                    crate::net::TcpAckProfileReason::DelayedThreshold,
                );
            } else if conn.delayed_ack_deadline_us == 0 {
                conn.delayed_ack_deadline_us = now_us.saturating_add(TCP_ACK_DELAY_US);
            }
        }
        ingest.retained_rx_buf
    }

    fn send_data_segment(&self, conn: &mut TcpConn, payload: TxPayload, now_us: u64) {
        let seq = conn.snd_nxt;
        let payload_len = payload.len();
        conn.snd_nxt = conn.snd_nxt.wrapping_add(payload_len as u32);
        self.queue_tcp_frame_owned_payload(
            conn,
            seq,
            conn.rcv_nxt,
            TCP_ACK | TCP_PSH,
            self.clone_tx_payload_for_pending(&payload),
        );
        note_ack_advertised(conn);
        conn.unacked.push_back(TxSegment {
            seq,
            len: payload_len,
            flags: TCP_ACK | TCP_PSH,
            payload: Some(payload),
            last_sent_us: now_us,
        });
    }

    fn try_send_data_segment_retained(
        &self,
        conn: &mut TcpConn,
        payload: &[u8],
        now_us: u64,
        publisher: &mut dyn TxFramePublisher,
    ) -> TxFrameEmit {
        let Some(dst_mac) = conn.remote_mac else {
            return TxFrameEmit::Invalid;
        };
        if payload.is_empty() {
            return TxFrameEmit::Invalid;
        }

        let seq = conn.snd_nxt;
        let flags = TCP_ACK | TCP_PSH;
        let spec = TcpFrameSpec {
            dst_mac,
            remote_ip: conn.remote_ip,
            local_port: conn.local_port,
            remote_port: conn.remote_port,
            seq,
            ack: conn.rcv_nxt,
            flags,
            window: conn.advertised_window(),
            syn_options: None,
            payload: PendingPayload::Empty,
        };
        let mut fill =
            |out: &mut [u8]| write_tcp_frame_from_app_data(self.config, &spec, payload, out);
        let slot = match publisher.publish_retained_frame(&mut fill) {
            Ok(slot) => slot,
            Err(result) => return result,
        };

        conn.snd_nxt = conn.snd_nxt.wrapping_add(payload.len() as u32);
        note_ack_advertised(conn);
        conn.unacked.push_back(TxSegment {
            seq,
            len: payload.len(),
            flags,
            payload: Some(TxPayload::PacketSlot(PacketTxSlotPayload { slot })),
            last_sent_us: now_us,
        });
        crate::net::profile_packet_tcp_ack_data_frame();
        TxFrameEmit::Published
    }

    fn send_ack_control(
        &self,
        conn: &mut TcpConn,
        now_us: u64,
        reason: crate::net::TcpAckProfileReason,
    ) {
        crate::net::profile_packet_tcp_ack_control(reason);
        self.send_control_raw(conn, TCP_ACK, None, now_us);
    }

    fn send_control(&self, conn: &mut TcpConn, flags: u16, _mss: Option<usize>, now_us: u64) {
        if flags & TCP_ACK != 0 {
            let reason = if flags == TCP_ACK {
                crate::net::TcpAckProfileReason::Other
            } else {
                crate::net::TcpAckProfileReason::Control
            };
            crate::net::profile_packet_tcp_ack_control(reason);
        }
        self.send_control_raw(conn, flags, _mss, now_us);
    }

    fn send_control_raw(&self, conn: &mut TcpConn, flags: u16, _mss: Option<usize>, now_us: u64) {
        let seq = conn.snd_nxt;
        self.queue_tcp_frame(conn, seq, conn.rcv_nxt, flags, &[]);
        if flags & TCP_ACK != 0 {
            note_ack_advertised(conn);
        }
        if flags & (TCP_SYN | TCP_FIN) != 0 {
            conn.snd_nxt = conn.snd_nxt.wrapping_add(1);
            conn.unacked.push_back(TxSegment {
                seq,
                len: 0,
                flags,
                payload: None,
                last_sent_us: now_us,
            });
        }
    }

    fn queue_tcp_frame(&self, conn: &TcpConn, seq: u32, ack: u32, flags: u16, payload: &[u8]) {
        let Some(dst_mac) = conn.remote_mac else {
            return;
        };
        if payload.is_empty() {
            self.queue_tcp_frame_spec(TcpFrameSpec {
                dst_mac,
                remote_ip: conn.remote_ip,
                local_port: conn.local_port,
                remote_port: conn.remote_port,
                seq,
                ack,
                flags,
                window: conn.advertised_window(),
                syn_options: (flags & TCP_SYN != 0).then_some(TcpOptions {
                    mss: Some(self.default_mss()),
                    wscale: conn.wscale_enabled.then_some(conn.rcv_wscale),
                }),
                payload: PendingPayload::Empty,
            });
        } else {
            self.queue_tcp_frame_payload(conn, seq, ack, flags, payload);
        }
    }

    fn queue_tcp_frame_payload(
        &self,
        conn: &TcpConn,
        seq: u32,
        ack: u32,
        flags: u16,
        payload: &[u8],
    ) {
        if conn.remote_mac.is_none() {
            return;
        }
        let payload = self.copy_tx_payload(payload);
        self.queue_tcp_frame_owned_payload(conn, seq, ack, flags, payload);
    }

    fn queue_tcp_frame_owned_payload(
        &self,
        conn: &TcpConn,
        seq: u32,
        ack: u32,
        flags: u16,
        payload: TxPayload,
    ) {
        let Some(dst_mac) = conn.remote_mac else {
            self.recycle_tx_payload(Some(payload));
            return;
        };
        if flags & TCP_ACK != 0 && payload.len() != 0 {
            crate::net::profile_packet_tcp_ack_data_frame();
        }
        let spec = TcpFrameSpec {
            dst_mac,
            remote_ip: conn.remote_ip,
            local_port: conn.local_port,
            remote_port: conn.remote_port,
            seq,
            ack,
            flags,
            window: conn.advertised_window(),
            syn_options: (flags & TCP_SYN != 0).then_some(TcpOptions {
                mss: Some(self.default_mss()),
                wscale: conn.wscale_enabled.then_some(conn.rcv_wscale),
            }),
            payload: PendingPayload::Empty,
        };
        self.push_pending_tx(PendingFrame::TcpOwned { spec, payload });
    }

    fn queue_tcp_frame_spec(&self, spec: TcpFrameSpec) {
        self.push_pending_tx(PendingFrame::Tcp(spec));
    }

    fn push_pending_tx(&self, frame: PendingFrame) {
        let mut tx = self.tx.lock();
        tx.pending_tx.push_back(frame);
        crate::net::profile_packet_tcp_pending_tx_high_water(tx.pending_tx.len());
    }

    fn write_pending_frame(&self, frame: &PendingFrame, out: &mut [u8]) -> Option<usize> {
        match frame {
            PendingFrame::Tcp(spec) => {
                let payload = pending_payload_slice(&spec.payload);
                write_tcp_frame(self.config, spec, payload, out)
            }
            PendingFrame::TcpOwned { spec, payload } => {
                write_tcp_frame(self.config, spec, payload.as_slice(), out)
            }
            PendingFrame::ArpReply { dst_mac, dst_ip } => {
                write_arp_frame(self.config, Some(*dst_mac), *dst_ip, ARP_OP_REPLY, out)
            }
            PendingFrame::ArpRequest { target_ip } => {
                write_arp_frame(self.config, None, *target_ip, ARP_OP_REQUEST, out)
            }
        }
    }

    fn recycle_pending_frame(&self, frame: PendingFrame) {
        if let PendingFrame::TcpOwned { payload, .. } = frame {
            self.recycle_tx_payload(Some(payload));
        }
    }

    fn queue_reset_for_view(&self, view: &TcpPacketView) {
        let seg_len = tcp_segment_len(view.tcp.flags, view.payload_len);
        if view.tcp.flags & TCP_ACK != 0 {
            self.queue_reset_raw(ResetPacket {
                remote_mac: view.eth.src,
                remote_ip: view.ip.src,
                remote_port: view.tcp.src_port,
                local_port: view.tcp.dst_port,
                seq: view.tcp.ack,
                ack: 0,
                flags: TCP_RST,
            });
        } else {
            self.queue_reset_raw(ResetPacket {
                remote_mac: view.eth.src,
                remote_ip: view.ip.src,
                remote_port: view.tcp.src_port,
                local_port: view.tcp.dst_port,
                seq: 0,
                ack: view.tcp.seq.wrapping_add(seg_len as u32),
                flags: TCP_RST | TCP_ACK,
            });
        }
    }

    fn queue_reset_raw(&self, reset: ResetPacket) {
        self.queue_tcp_frame_spec(TcpFrameSpec {
            dst_mac: reset.remote_mac,
            remote_ip: reset.remote_ip,
            local_port: reset.local_port,
            remote_port: reset.remote_port,
            seq: reset.seq,
            ack: reset.ack,
            flags: reset.flags,
            window: 0,
            syn_options: None,
            payload: PendingPayload::Empty,
        });
    }

    fn queue_arp_reply(&self, dst_mac: MacAddr, dst_ip: u32) {
        self.push_pending_tx(PendingFrame::ArpReply { dst_mac, dst_ip });
    }

    /// Takes the hardware address for a connection from the table, or asks for it unless
    /// that was done recently. Returns whether there is something to send.
    fn resolve_remote_mac(&self, conn: &mut TcpConn, now_us: u64) -> bool {
        let target_ip = self.next_hop_ip(conn.remote_ip);
        let mut arp = self.arp.lock();
        if let Some(&mac) = arp.known.get(&target_ip) {
            drop(arp);
            self.set_remote_mac(conn, mac, now_us);
            return true;
        }
        let (send, asked_us) = arp.ask(target_ip, now_us);
        drop(arp);
        conn.last_arp_us = asked_us;
        if send {
            self.push_pending_tx(PendingFrame::ArpRequest { target_ip });
        }
        send
    }

    /// Also sends the SYN that waited for the address.
    fn set_remote_mac(&self, conn: &mut TcpConn, mac: MacAddr, now_us: u64) {
        conn.remote_mac = Some(mac);
        conn.unanswered_since_us = 0;
        if conn.state == TcpState::SynSent && conn.snd_nxt == conn.iss {
            self.send_control(conn, TCP_SYN, None, now_us);
        }
    }

    fn cleanup_acked_tx_locked(&self, conn: &mut TcpConn) {
        while let Some(segment) = conn.unacked.front() {
            let end = segment
                .seq
                .wrapping_add(segment.len as u32)
                .wrapping_add(((segment.flags & (TCP_SYN | TCP_FIN)) != 0) as u32);
            if seq_after(end, conn.snd_una) {
                break;
            }
            if let Some(segment) = conn.unacked.pop_front() {
                self.recycle_tx_payload(segment.payload);
            }
        }
        if conn.remote_window > conn.tx_inflight_bytes() {
            conn.zero_wnd_probe_deadline_us = 0;
        }
    }

    fn advance_fin_state_if_unacked_empty(&self, conn: &mut TcpConn, now_us: u64) {
        if matches!(conn.state, TcpState::FinWait1) && conn.unacked.is_empty() {
            conn.state = TcpState::FinWait2;
            if !conn.held {
                conn.close_ready_us = now_us.saturating_add(TCP_FIN_WAIT_US);
            }
        } else if matches!(conn.state, TcpState::Closing) && conn.unacked.is_empty() {
            conn.state = TcpState::TimeWait;
            conn.close_ready_us = now_us.saturating_add(TCP_TIME_WAIT_US);
        } else if matches!(conn.state, TcpState::LastAck) && conn.unacked.is_empty() {
            conn.state = TcpState::Closed;
            conn.close_ready_us = now_us.saturating_add(TCP_CLOSED_REAP_US);
        }
    }

    fn start_fast_retransmit_locked(
        &self,
        conn: &mut TcpConn,
        now_us: u64,
    ) -> Option<RetransmitSegment> {
        conn.unacked.front_mut().and_then(|segment| {
            segment.last_sent_us = now_us;
            self.retransmit_payload(segment, conn.snd_una)
        })
    }

    fn queue_retransmit_locked(&self, conn: &mut TcpConn, item: RetransmitSegment) {
        let flags = retransmit_segment_flags(conn.state, conn.rcv_nxt, item.flags);
        if let Some(payload) = item.payload {
            self.queue_tcp_frame_owned_payload(conn, item.seq, conn.rcv_nxt, flags, payload);
        } else {
            self.queue_tcp_frame(conn, item.seq, conn.rcv_nxt, flags, &[]);
        }
        note_ack_advertised(conn);
    }

    /// Ends the connection at once. Nothing more is sent, but the program can still
    /// read what arrived before.
    fn fail(&self, conn: &mut TcpConn, error: NetError, now_us: u64) {
        conn.state = TcpState::Closed;
        conn.error = Some(error);
        conn.delayed_ack_deadline_us = 0;
        conn.zero_wnd_probe_deadline_us = 0;
        conn.close_ready_us = now_us.saturating_add(TCP_CLOSED_REAP_US);
        self.recycle_unacked(conn);
    }

    /// Like `fail`, but tells the peer.
    fn abort(&self, conn: &mut TcpConn, now_us: u64) {
        self.queue_tcp_frame(conn, conn.snd_nxt, conn.rcv_nxt, TCP_RST | TCP_ACK, &[]);
        self.fail(conn, NetError::ConnectionReset, now_us);
    }

    /// The program is done with the connection. What it sent still arrives.
    fn apply_close_locked(&self, conn: &mut TcpConn, now_us: u64) {
        let unread = conn.rx_bytes != 0;
        self.recycle_unread(conn);
        match conn.state {
            TcpState::SynSent => self.fail(conn, NetError::ConnectionReset, now_us),
            // The peer sent something that nobody has read. As on Linux, it learns that
            // from a reset.
            _ if unread && conn.is_active() => self.abort(conn, now_us),
            // The program closed the connection for sending before.
            TcpState::FinWait2 => {
                conn.close_ready_us = now_us.saturating_add(TCP_FIN_WAIT_US);
            }
            _ => self.send_fin_locked(conn, now_us),
        }
    }

    /// Sends the end of the data, unless it was sent before.
    fn send_fin_locked(&self, conn: &mut TcpConn, now_us: u64) {
        let next = match conn.state {
            TcpState::SynReceived | TcpState::Established => TcpState::FinWait1,
            TcpState::CloseWait => TcpState::LastAck,
            _ => return,
        };
        self.send_control(conn, TCP_FIN | TCP_ACK, None, now_us);
        conn.state = next;
    }

    fn finish_tx_exclusive_locked(&self, conn: &mut TcpConn, now_us: u64) {
        conn.tx_exclusive = false;
        self.cleanup_acked_tx_locked(conn);
        if conn.tx_close_pending {
            conn.tx_close_pending = false;
            if conn.held {
                self.send_fin_locked(conn, now_us);
            } else {
                self.apply_close_locked(conn, now_us);
            }
        }
        if conn.tx_deferred_fast_retransmit {
            let ack_still_current = conn.tx_deferred_fast_retransmit_ack == conn.snd_una;
            conn.tx_deferred_fast_retransmit = false;
            conn.tx_deferred_fast_retransmit_ack = 0;
            if ack_still_current && let Some(item) = self.start_fast_retransmit_locked(conn, now_us)
            {
                self.queue_retransmit_locked(conn, item);
            }
        }
        self.advance_fin_state_if_unacked_empty(conn, now_us);
    }

    fn apply_ack(
        &self,
        conn: &mut TcpConn,
        seq: u32,
        ack: u32,
        window: u16,
        payload_len: usize,
        now_us: u64,
    ) {
        if seq_after(ack, conn.snd_nxt) || seq_after(conn.snd_una, ack) {
            return;
        }
        let ack_same = ack == conn.snd_una;
        let window_updated = conn.update_remote_window(seq, ack, window);
        if !ack_same {
            conn.probes = 0;
            conn.retries = 0;
            conn.unanswered_since_us = 0;
            conn.snd_una = ack;
            conn.dup_ack_count = 0;
            if !conn.tx_exclusive {
                self.cleanup_acked_tx_locked(conn);
            }
            return;
        }
        if conn.remote_window <= conn.tx_inflight_bytes() {
            // The peer is there. It has no room now, for as long as it likes.
            conn.unanswered_since_us = 0;
        } else {
            conn.zero_wnd_probe_deadline_us = 0;
            conn.probes = 0;
            if conn.unacked.is_empty() {
                conn.unanswered_since_us = 0;
            }
        }

        if !conn.unacked.is_empty() && payload_len == 0 && !window_updated {
            conn.dup_ack_count = conn.dup_ack_count.saturating_add(1);
            if conn.dup_ack_count >= TCP_FAST_RETRANSMIT_THRESH {
                conn.dup_ack_count = 0;
                if conn.tx_exclusive {
                    conn.tx_deferred_fast_retransmit = true;
                    conn.tx_deferred_fast_retransmit_ack = ack;
                } else if let Some(item) = self.start_fast_retransmit_locked(conn, now_us) {
                    self.queue_retransmit_locked(conn, item);
                }
            }
        } else {
            conn.dup_ack_count = 0;
        }
    }

    fn learn_arp(&self, ip: u32, mac: MacAddr) {
        if ip != 0 && mac != [0; 6] {
            self.arp.lock().learn(ip, mac);
        }
    }

    fn next_hop_ip(&self, remote_ip: u32) -> u32 {
        if self.config.gateway != 0
            && (remote_ip & self.config.netmask) != (self.config.ipv4 & self.config.netmask)
        {
            self.config.gateway
        } else {
            remote_ip
        }
    }

    fn default_mss(&self) -> usize {
        (self.config.mtu as usize)
            .saturating_sub(IPV4_HEADER_LEN + TCP_HEADER_LEN)
            .clamp(TCP_MIN_MSS, self.max_tcp_payload())
    }

    fn max_tcp_payload(&self) -> usize {
        self.config
            .packet_buf_size
            .saturating_sub(ETH_HEADER_LEN + IPV4_HEADER_LEN + TCP_HEADER_LEN)
    }

    fn alloc_mbuf(&self) -> Arc<Mbuf> {
        let mut mbufs = self.mbufs.lock();
        match mbufs.free_mbufs.pop() {
            Some(mbuf) => {
                crate::net::profile_packet_tcp_mbuf_pool_hit();
                mbuf
            }
            None => {
                crate::net::profile_packet_tcp_mbuf_pool_miss();
                Arc::new(Mbuf::new(self.config.packet_buf_size))
            }
        }
    }

    fn recycle_mbuf(&self, mbuf: Arc<Mbuf>) {
        let mut mbufs = self.mbufs.lock();
        if mbufs.free_mbufs.len() < TCP_MBUF_FREE_CAP {
            mbufs.free_mbufs.push(mbuf);
            crate::net::profile_packet_tcp_mbuf_pool_recycle(mbufs.free_mbufs.len());
        } else {
            crate::net::profile_packet_tcp_mbuf_pool_drop();
        }
    }

    fn copy_mbuf_payload(&self, data: &[u8]) -> MbufPayload {
        debug_assert!(data.len() <= NET_PACKET_MAX_BUF_SIZE);
        debug_assert!(data.len() <= self.config.packet_buf_size);
        let mut mbuf = self.alloc_mbuf();
        let unique = Arc::get_mut(&mut mbuf).expect("pooled mbuf must be uniquely owned");
        unique.bytes[..data.len()].copy_from_slice(data);
        MbufPayload {
            mbuf,
            offset: 0,
            len: data.len(),
        }
    }

    fn recycle_mbuf_payload(&self, payload: MbufPayload) {
        if Arc::strong_count(&payload.mbuf) == 1 {
            self.recycle_mbuf(payload.mbuf);
        }
    }

    fn copy_rx_payload(&self, data: &[u8]) -> RxPayload {
        crate::net::profile_packet_tcp_rx_payload_copy(data.len());
        if data.len() <= TCP_RX_INLINE_CAP {
            RxPayload::from_slice(data)
        } else {
            RxPayload::Mbuf(self.copy_mbuf_payload(data))
        }
    }

    fn packet_rx_payload(
        &self,
        packet_buf: PacketRxBuffer,
        payload: &[u8],
        payload_offset: usize,
        skip: usize,
        len: usize,
    ) -> RxPayload {
        if !PacketBufPayload::try_retain(packet_buf.lane_id) {
            let copied = self.copy_rx_payload(&payload[skip..skip + len]);
            let _ =
                super::release_packet_rx_buffer_for_lane(packet_buf.lane_id, packet_buf.buf_idx);
            return copied;
        }
        RxPayload::PacketBuf(PacketBufPayload {
            lane_id: packet_buf.lane_id,
            buf_idx: packet_buf.buf_idx,
            offset: payload_offset + skip,
            len,
        })
    }

    fn recycle_rx_payload(&self, payload: RxPayload) {
        match payload {
            RxPayload::Mbuf(payload) => self.recycle_mbuf_payload(payload),
            RxPayload::PacketBuf(payload) => payload.release(),
            RxPayload::Inline { .. } => {}
        }
    }

    fn copy_tx_payload(&self, data: &[u8]) -> TxPayload {
        crate::net::profile_packet_tcp_tx_payload_copy(data.len());
        if data.len() <= TCP_TX_INLINE_CAP {
            TxPayload::from_slice(data)
        } else {
            TxPayload::Mbuf(self.copy_mbuf_payload(data))
        }
    }

    fn clone_tx_payload_for_pending(&self, payload: &TxPayload) -> TxPayload {
        match payload {
            TxPayload::Inline { len, bytes } => {
                let mut clone = [0u8; TCP_TX_INLINE_CAP];
                clone[..*len].copy_from_slice(&bytes[..*len]);
                TxPayload::Inline {
                    len: *len,
                    bytes: clone,
                }
            }
            TxPayload::Mbuf(payload) => TxPayload::Mbuf(payload.clone()),
            TxPayload::PacketSlot(payload) => self.copy_tx_payload(payload.as_slice()),
        }
    }

    fn recycle_tx_payload(&self, payload: Option<TxPayload>) {
        match payload {
            Some(TxPayload::Mbuf(payload)) => self.recycle_mbuf_payload(payload),
            Some(TxPayload::PacketSlot(payload)) => payload.release(),
            Some(TxPayload::Inline { .. }) | None => {}
        }
    }

    fn recycle_conn_payloads(&self, conn: &mut TcpConn) {
        if !conn.held {
            self.recycle_unread(conn);
        }
        while let Some(segment) = conn.rx_ooo.pop_front() {
            self.recycle_rx_payload(segment.data);
        }
        self.recycle_unacked(conn);
    }

    /// Drops what has arrived and nobody can read any more.
    fn recycle_unread(&self, conn: &mut TcpConn) {
        while let Some(chunk) = conn.rxq.pop_front() {
            self.recycle_rx_payload(chunk.data);
        }
        conn.rx_bytes = 0;
    }

    fn recycle_unacked(&self, conn: &mut TcpConn) {
        while let Some(segment) = conn.unacked.pop_front() {
            self.recycle_tx_payload(segment.payload);
        }
    }

    fn retransmit_payload(&self, segment: &TxSegment, snd_una: u32) -> Option<RetransmitSegment> {
        let end = segment
            .seq
            .wrapping_add(segment.len as u32)
            .wrapping_add(((segment.flags & (TCP_SYN | TCP_FIN)) != 0) as u32);
        if seq_lte(end, snd_una) {
            return None;
        }
        if segment.len != 0 && seq_after(snd_una, segment.seq) {
            let skip = snd_una.wrapping_sub(segment.seq) as usize;
            let payload = segment.payload.as_ref()?.as_slice();
            if skip >= payload.len() {
                return None;
            }
            return Some(RetransmitSegment {
                seq: snd_una,
                flags: segment.flags,
                payload: Some(self.copy_tx_payload(&payload[skip..])),
            });
        }
        Some(RetransmitSegment {
            seq: segment.seq,
            flags: segment.flags,
            payload: segment
                .payload
                .as_ref()
                .map(|payload| self.copy_tx_payload(payload.as_slice())),
        })
    }

    #[cfg(test)]
    fn pop_pending_tx_frame_for_test_inner(&self) -> Option<Vec<u8>> {
        let mut frame = vec![0u8; self.config.packet_buf_size];
        let pending = self.tx.lock().pending_tx.pop_front()?;
        let len = self.write_pending_frame(&pending, &mut frame)?;
        self.recycle_pending_frame(pending);
        frame.truncate(len);
        Some(frame)
    }

    #[cfg(test)]
    fn clear_pending_tx_for_test_inner(&self) {
        let mut tx = self.tx.lock();
        while let Some(frame) = tx.pending_tx.pop_front() {
            self.recycle_pending_frame(frame);
        }
    }
}

pub(crate) fn tcp_flow_key(frame: &[u8], local_ip: u32) -> Option<FlowKey> {
    let view = parse_tcp_packet(frame)?;
    if view.ip.dst == local_ip {
        return Some(FlowKey {
            local_port: view.tcp.dst_port,
            remote_ip: view.ip.src,
            remote_port: view.tcp.src_port,
        });
    }
    if view.ip.src == local_ip {
        return Some(FlowKey {
            local_port: view.tcp.src_port,
            remote_ip: view.ip.dst,
            remote_port: view.tcp.dst_port,
        });
    }
    None
}

pub(crate) fn tcp_frame_flow_hash(frame: &[u8]) -> Option<u64> {
    let view = parse_tcp_packet(frame)?;
    Some(hyperflux_common::net::packet_tcp_flow_hash(
        view.ip.src.to_be_bytes(),
        view.ip.dst.to_be_bytes(),
        view.tcp.src_port,
        view.tcp.dst_port,
    ))
}

pub(crate) fn packet_ipv4_dst_hint(frame: &[u8]) -> Option<u32> {
    let eth = parse_ethernet(frame)?;
    if eth.ethertype != ETH_TYPE_IPV4 || frame.len() < ETH_HEADER_LEN + IPV4_HEADER_LEN {
        return None;
    }
    let ip = ETH_HEADER_LEN;
    if frame[ip] >> 4 != 4 {
        return None;
    }
    let header_len = ((frame[ip] & 0x0f) as usize) * 4;
    if header_len < IPV4_HEADER_LEN || frame.len() < ip + header_len {
        return None;
    }
    let total_len = read_u16(&frame[ip + 2..ip + 4]) as usize;
    if total_len < header_len || frame.len() < ip + total_len {
        return None;
    }
    let frag = read_u16(&frame[ip + 6..ip + 8]);
    if frag & 0x3fff != 0 {
        return None;
    }
    Some(read_u32(&frame[ip + 16..ip + 20]))
}

fn min_nonzero_deadline(current: u64, candidate: u64) -> u64 {
    match (current, candidate) {
        (0, 0) => 0,
        (0, candidate) => candidate,
        (current, 0) => current,
        (current, candidate) => current.min(candidate),
    }
}

/// How long to wait after something was sent again `retries` times.
fn retry_interval_us(first: u64, retries: u8) -> u64 {
    (first << retries.min(16)).min(TCP_RETRY_MAX_US)
}

fn conn_next_timer_deadline_us(conn: &TcpConn) -> u64 {
    let give_up = conn.answer_deadline().map_or(0, |(deadline, _)| deadline);
    // Nothing can be sent before the address is known, so `poll_timers` only
    // asks for it again. Another deadline here would stay due.
    if conn.remote_mac.is_none() && conn.is_active() {
        return min_nonzero_deadline(give_up, conn.last_arp_us.saturating_add(ARP_RETRY_US));
    }
    let mut next = conn.delayed_ack_deadline_us;
    if conn.is_active() {
        next = min_nonzero_deadline(next, give_up);
    }
    next = min_nonzero_deadline(next, conn.zero_wnd_probe_deadline_us);
    next = min_nonzero_deadline(next, conn.retransmit_deadline_us());
    if conn.ends_at_deadline() && conn.close_ready_us != 0 {
        next = min_nonzero_deadline(next, conn.close_ready_us);
    }
    next
}

fn tcp_scale_window(mut max_window: usize) -> u8 {
    let mut scale = 0u8;
    while max_window > u16::MAX as usize && scale < 14 {
        max_window >>= 1;
        scale += 1;
    }
    scale
}

fn normalize_mss(peer_mss: usize, local_mss: usize) -> usize {
    peer_mss.clamp(TCP_MIN_MSS, local_mss)
}

fn note_ack_advertised(conn: &mut TcpConn) {
    conn.tx_last_ack = conn.rcv_nxt;
    conn.tx_last_win = conn.receive_room();
    conn.delayed_ack_deadline_us = 0;
    conn.delayed_ack_count = 0;
}

fn should_send_window_update_ack(conn: &TcpConn) -> bool {
    let current_edge = conn
        .rcv_nxt
        .wrapping_add(conn.receive_room().min(u32::MAX as usize) as u32);
    let previous_edge = conn
        .tx_last_ack
        .wrapping_add(conn.tx_last_win.min(u32::MAX as usize) as u32);
    let threshold_edge = previous_edge.wrapping_add((TCP_RECV_WINDOW / 4) as u32);
    seq_gte(current_edge, threshold_edge)
}

fn tcp_options_len(options: Option<TcpOptions>) -> usize {
    options.map_or(0, |opts| {
        opts.mss.map_or(0, |_| TCP_MSS_OPTION_LEN)
            + opts.wscale.map_or(0, |_| TCP_WSCALE_OPTION_LEN)
    })
}

fn write_tcp_frame(
    config: StackConfig,
    spec: &TcpFrameSpec,
    payload: &[u8],
    out: &mut [u8],
) -> Option<usize> {
    let options = tcp_options_len(spec.syn_options);
    let tcp_len = TCP_HEADER_LEN + options + payload.len();
    let ip_len = IPV4_HEADER_LEN + tcp_len;
    let frame_len = ETH_HEADER_LEN + ip_len;
    if out.len() < frame_len {
        return None;
    }
    let frame = &mut out[..frame_len];
    frame[0..6].copy_from_slice(&spec.dst_mac);
    frame[6..12].copy_from_slice(&config.mac);
    write_u16(&mut frame[12..14], ETH_TYPE_IPV4);

    let ip = ETH_HEADER_LEN;
    frame[ip] = 0x45;
    frame[ip + 1] = 0;
    write_u16(&mut frame[ip + 2..ip + 4], ip_len as u16);
    write_u16(&mut frame[ip + 4..ip + 6], 0);
    write_u16(&mut frame[ip + 6..ip + 8], 0x4000);
    frame[ip + 8] = 64;
    frame[ip + 9] = IP_PROTO_TCP;
    write_u16(&mut frame[ip + 10..ip + 12], 0);
    frame[ip + 12..ip + 16].copy_from_slice(&config.ipv4.to_be_bytes());
    frame[ip + 16..ip + 20].copy_from_slice(&spec.remote_ip.to_be_bytes());
    let ip_sum = checksum(&frame[ip..ip + IPV4_HEADER_LEN]);
    write_u16(&mut frame[ip + 10..ip + 12], ip_sum);

    let tcp = ip + IPV4_HEADER_LEN;
    write_u16(&mut frame[tcp..tcp + 2], spec.local_port);
    write_u16(&mut frame[tcp + 2..tcp + 4], spec.remote_port);
    write_u32(&mut frame[tcp + 4..tcp + 8], spec.seq);
    write_u32(&mut frame[tcp + 8..tcp + 12], spec.ack);
    frame[tcp + 12] = (((TCP_HEADER_LEN + options) / 4) as u8) << 4;
    frame[tcp + 13] = (spec.flags & 0xff) as u8;
    write_u16(&mut frame[tcp + 14..tcp + 16], spec.window);
    write_u16(&mut frame[tcp + 16..tcp + 18], 0);
    write_u16(&mut frame[tcp + 18..tcp + 20], 0);
    if let Some(opts) = spec.syn_options {
        let mut opt = tcp + TCP_HEADER_LEN;
        if let Some(wscale) = opts.wscale {
            frame[opt] = 1;
            frame[opt + 1] = 3;
            frame[opt + 2] = 3;
            frame[opt + 3] = wscale.min(14);
            opt += TCP_WSCALE_OPTION_LEN;
        }
        if let Some(mss) = opts.mss {
            frame[opt] = 2;
            frame[opt + 1] = 4;
            write_u16(
                &mut frame[opt + 2..opt + 4],
                mss.min(u16::MAX as usize) as u16,
            );
        }
    }
    frame[tcp + TCP_HEADER_LEN + options..frame_len].copy_from_slice(payload);
    crate::net::profile_packet_tcp_tx_frame_render_copy(payload.len());
    let tcp_sum = tcp_checksum(config.ipv4, spec.remote_ip, &frame[tcp..tcp + tcp_len]);
    write_u16(&mut frame[tcp + 16..tcp + 18], tcp_sum);
    Some(frame_len)
}

fn write_tcp_frame_from_app_data(
    config: StackConfig,
    spec: &TcpFrameSpec,
    payload: &[u8],
    out: &mut [u8],
) -> Option<(usize, usize, usize)> {
    let options = tcp_options_len(spec.syn_options);
    let tcp_len = TCP_HEADER_LEN + options + payload.len();
    let ip_len = IPV4_HEADER_LEN + tcp_len;
    let frame_len = ETH_HEADER_LEN + ip_len;
    if out.len() < frame_len {
        return None;
    }
    let frame = &mut out[..frame_len];
    frame[0..6].copy_from_slice(&spec.dst_mac);
    frame[6..12].copy_from_slice(&config.mac);
    write_u16(&mut frame[12..14], ETH_TYPE_IPV4);

    let ip = ETH_HEADER_LEN;
    frame[ip] = 0x45;
    frame[ip + 1] = 0;
    write_u16(&mut frame[ip + 2..ip + 4], ip_len as u16);
    write_u16(&mut frame[ip + 4..ip + 6], 0);
    write_u16(&mut frame[ip + 6..ip + 8], 0x4000);
    frame[ip + 8] = 64;
    frame[ip + 9] = IP_PROTO_TCP;
    write_u16(&mut frame[ip + 10..ip + 12], 0);
    frame[ip + 12..ip + 16].copy_from_slice(&config.ipv4.to_be_bytes());
    frame[ip + 16..ip + 20].copy_from_slice(&spec.remote_ip.to_be_bytes());
    let ip_sum = checksum(&frame[ip..ip + IPV4_HEADER_LEN]);
    write_u16(&mut frame[ip + 10..ip + 12], ip_sum);

    let tcp = ip + IPV4_HEADER_LEN;
    write_u16(&mut frame[tcp..tcp + 2], spec.local_port);
    write_u16(&mut frame[tcp + 2..tcp + 4], spec.remote_port);
    write_u32(&mut frame[tcp + 4..tcp + 8], spec.seq);
    write_u32(&mut frame[tcp + 8..tcp + 12], spec.ack);
    frame[tcp + 12] = (((TCP_HEADER_LEN + options) / 4) as u8) << 4;
    frame[tcp + 13] = (spec.flags & 0xff) as u8;
    write_u16(&mut frame[tcp + 14..tcp + 16], spec.window);
    write_u16(&mut frame[tcp + 16..tcp + 18], 0);
    write_u16(&mut frame[tcp + 18..tcp + 20], 0);
    if let Some(opts) = spec.syn_options {
        let mut opt = tcp + TCP_HEADER_LEN;
        if let Some(wscale) = opts.wscale {
            frame[opt] = 1;
            frame[opt + 1] = 3;
            frame[opt + 2] = 3;
            frame[opt + 3] = wscale.min(14);
            opt += TCP_WSCALE_OPTION_LEN;
        }
        if let Some(mss) = opts.mss {
            frame[opt] = 2;
            frame[opt + 1] = 4;
            write_u16(
                &mut frame[opt + 2..opt + 4],
                mss.min(u16::MAX as usize) as u16,
            );
        }
    }
    let payload_offset = tcp + TCP_HEADER_LEN + options;
    frame[payload_offset..frame_len].copy_from_slice(payload);
    crate::net::profile_packet_tcp_tx_payload_copy(payload.len());
    let tcp_sum = tcp_checksum(config.ipv4, spec.remote_ip, &frame[tcp..tcp + tcp_len]);
    write_u16(&mut frame[tcp + 16..tcp + 18], tcp_sum);
    Some((frame_len, payload_offset, payload.len()))
}

fn write_arp_frame(
    config: StackConfig,
    dst_mac: Option<MacAddr>,
    target_ip: u32,
    operation: u16,
    out: &mut [u8],
) -> Option<usize> {
    if out.len() < ARP_FRAME_LEN {
        return None;
    }
    let frame = &mut out[..ARP_FRAME_LEN];
    let dst = dst_mac.unwrap_or([0xff; 6]);
    frame[0..6].copy_from_slice(&dst);
    frame[6..12].copy_from_slice(&config.mac);
    write_u16(&mut frame[12..14], ETH_TYPE_ARP);
    write_u16(&mut frame[14..16], ARP_HTYPE_ETHERNET);
    write_u16(&mut frame[16..18], ARP_PTYPE_IPV4);
    frame[18] = 6;
    frame[19] = 4;
    write_u16(&mut frame[20..22], operation);
    frame[22..28].copy_from_slice(&config.mac);
    frame[28..32].copy_from_slice(&config.ipv4.to_be_bytes());
    if let Some(dst_mac) = dst_mac {
        frame[32..38].copy_from_slice(&dst_mac);
    } else {
        frame[32..38].copy_from_slice(&[0; 6]);
    }
    frame[38..42].copy_from_slice(&target_ip.to_be_bytes());
    Some(ARP_FRAME_LEN)
}

fn tcp_segment_len(flags: u16, payload_len: usize) -> usize {
    payload_len + usize::from(flags & TCP_SYN != 0) + usize::from(flags & TCP_FIN != 0)
}

fn retransmit_segment_flags(state: TcpState, rcv_nxt: u32, flags: u16) -> u16 {
    if flags & TCP_ACK != 0 {
        return flags;
    }
    if matches!(state, TcpState::SynSent) && rcv_nxt == 0 {
        flags
    } else {
        flags | TCP_ACK
    }
}

fn pending_payload_slice(payload: &PendingPayload) -> &[u8] {
    match payload {
        PendingPayload::Empty => &[],
    }
}

fn is_acceptable(conn: &TcpConn, seq: u32, len: usize, flags: u16) -> bool {
    let window = conn.receive_room() as u32;
    if len == 0 && window == 0 {
        if flags & (TCP_ACK | TCP_RST) != 0 {
            return true;
        }
        return seq == conn.rcv_nxt;
    }
    if len == 0 {
        return seq_in_window(seq, conn.rcv_nxt, window);
    }
    if window == 0 {
        return false;
    }
    let last = seq.wrapping_add(len as u32).wrapping_sub(1);
    seq_in_window(seq, conn.rcv_nxt, window) || seq_in_window(last, conn.rcv_nxt, window)
}

fn seq_in_window(seq: u32, start: u32, window: u32) -> bool {
    window != 0 && seq_lte(start, seq) && seq_before(seq, start.wrapping_add(window))
}

impl FluxTcpStack {
    fn ingest_rx_segment(
        &self,
        conn: &mut TcpConn,
        seq: u32,
        payload: &[u8],
        fin: bool,
        packet_buf: Option<PacketRxBuffer>,
        payload_offset: usize,
    ) -> RxIngest {
        let mut result = RxIngest::default();
        if payload.is_empty() && !fin {
            return result;
        }

        if seq_after(seq, conn.rcv_nxt) {
            result.immediate_ack = true;
            self.insert_ooo(conn, seq, payload, fin);
            return result;
        }

        if !payload.is_empty() {
            let payload_end = seq.wrapping_add(payload.len() as u32);
            if seq_lte(payload_end, conn.rcv_nxt) {
                result.immediate_ack = true;
            } else {
                let skip = if seq_before(seq, conn.rcv_nxt) {
                    conn.rcv_nxt.wrapping_sub(seq) as usize
                } else {
                    0
                };
                let accepted =
                    if TCP_RX_PACKETBUF_PAYLOAD_ENABLED && let Some(packet_buf) = packet_buf {
                        self.append_rx_packet_buf_data(
                            conn,
                            packet_buf,
                            payload,
                            payload_offset,
                            skip,
                            payload.len().saturating_sub(skip),
                        )
                    } else {
                        self.append_rx_data(conn, &payload[skip..])
                    };
                result.retained_rx_buf |=
                    TCP_RX_PACKETBUF_PAYLOAD_ENABLED && packet_buf.is_some() && accepted != 0;
                result.accepted_text |= accepted != 0;
                if accepted < payload.len().saturating_sub(skip) {
                    result.immediate_ack = true;
                    return result;
                }
            }
        }

        let fin_seq = seq.wrapping_add(payload.len() as u32);
        if fin {
            if fin_seq == conn.rcv_nxt {
                conn.rcv_nxt = conn.rcv_nxt.wrapping_add(1);
                result.fin_consumed = true;
            } else if seq_after(fin_seq, conn.rcv_nxt) {
                result.immediate_ack = true;
                self.insert_ooo(conn, fin_seq, &[], true);
                return result;
            } else {
                result.immediate_ack = true;
            }
        }

        self.drain_ooo(conn, &mut result);
        result
    }

    fn append_rx_data(&self, conn: &mut TcpConn, data: &[u8]) -> usize {
        let room = conn
            .receive_room()
            .min(TCP_MAX_RX_QUEUED.saturating_sub(conn.rx_bytes));
        let take = data.len().min(room);
        if take == 0 {
            return 0;
        }
        conn.rxq.push_back(RxChunk {
            data: self.copy_rx_payload(&data[..take]),
            offset: 0,
        });
        crate::net::profile_packet_tcp_rxq_high_water(conn.rxq.len());
        conn.rx_bytes += take;
        conn.rcv_nxt = conn.rcv_nxt.wrapping_add(take as u32);
        take
    }

    fn append_rx_packet_buf_data(
        &self,
        conn: &mut TcpConn,
        packet_buf: PacketRxBuffer,
        payload: &[u8],
        payload_offset: usize,
        skip: usize,
        len: usize,
    ) -> usize {
        let room = conn
            .receive_room()
            .min(TCP_MAX_RX_QUEUED.saturating_sub(conn.rx_bytes));
        let take = len.min(room);
        if take == 0 {
            return 0;
        }
        conn.rxq.push_back(RxChunk {
            data: self.packet_rx_payload(packet_buf, payload, payload_offset, skip, take),
            offset: 0,
        });
        crate::net::profile_packet_tcp_rxq_high_water(conn.rxq.len());
        conn.rx_bytes += take;
        conn.rcv_nxt = conn.rcv_nxt.wrapping_add(take as u32);
        take
    }

    fn insert_ooo(&self, conn: &mut TcpConn, seq: u32, payload: &[u8], fin: bool) -> bool {
        if conn.rx_ooo.len() >= TCP_OOO_MAX_CHUNKS
            || conn.rx_ooo_bytes.saturating_add(payload.len()) > TCP_MAX_RX_QUEUED
        {
            return false;
        }
        let end = seq
            .wrapping_add(payload.len() as u32)
            .wrapping_add(usize::from(fin) as u32);
        for existing in conn.rx_ooo.iter() {
            let existing_end = existing
                .seq
                .wrapping_add(existing.data.len() as u32)
                .wrapping_add(usize::from(existing.fin) as u32);
            if seq_lte(existing.seq, seq) && seq_lte(end, existing_end) {
                return false;
            }
        }
        let insert_at = conn
            .rx_ooo
            .iter()
            .position(|existing| seq_before(seq, existing.seq))
            .unwrap_or(conn.rx_ooo.len());
        conn.rx_ooo.insert(
            insert_at,
            OutOfOrderSegment {
                seq,
                data: self.copy_rx_payload(payload),
                fin,
            },
        );
        conn.rx_ooo_bytes += payload.len();
        crate::net::profile_packet_tcp_rx_ooo_high_water(conn.rx_ooo.len());
        true
    }

    fn drain_ooo(&self, conn: &mut TcpConn, result: &mut RxIngest) {
        while let Some(mut segment) = conn.rx_ooo.pop_front() {
            conn.rx_ooo_bytes = conn.rx_ooo_bytes.saturating_sub(segment.data.len());
            let data_len = segment.data.len();
            let data_end = segment.seq.wrapping_add(data_len as u32);
            if seq_lte(data_end, conn.rcv_nxt) {
                if segment.fin && data_end == conn.rcv_nxt {
                    conn.rcv_nxt = conn.rcv_nxt.wrapping_add(1);
                    result.fin_consumed = true;
                }
                self.recycle_rx_payload(segment.data);
                continue;
            }
            if seq_after(segment.seq, conn.rcv_nxt) {
                conn.rx_ooo_bytes += segment.data.len();
                conn.rx_ooo.push_front(segment);
                break;
            }

            let skip = conn.rcv_nxt.wrapping_sub(segment.seq) as usize;
            if skip != 0 {
                segment.data.trim_front(skip);
                segment.seq = conn.rcv_nxt;
            }
            let accepted = self.append_rx_data(conn, segment.data.as_slice());
            result.accepted_text |= accepted != 0;
            if accepted < segment.data.len() {
                segment.data.trim_front(accepted);
                segment.seq = conn.rcv_nxt;
                conn.rx_ooo_bytes += segment.data.len();
                conn.rx_ooo.push_front(segment);
                break;
            }
            if segment.fin && data_end == conn.rcv_nxt {
                conn.rcv_nxt = conn.rcv_nxt.wrapping_add(1);
                result.fin_consumed = true;
            }
            self.recycle_rx_payload(segment.data);
        }
    }
}

fn parse_ethernet(frame: &[u8]) -> Option<EthernetHeader> {
    if frame.len() < ETH_HEADER_LEN {
        return None;
    }
    let mut src = [0u8; 6];
    src.copy_from_slice(&frame[6..12]);
    Some(EthernetHeader {
        src,
        ethertype: read_u16(&frame[12..14]),
    })
}

fn parse_arp(frame: &[u8]) -> Option<ArpPacket> {
    if frame.len() < ARP_FRAME_LEN {
        return None;
    }
    let eth = parse_ethernet(frame)?;
    if eth.ethertype != ETH_TYPE_ARP
        || read_u16(&frame[14..16]) != ARP_HTYPE_ETHERNET
        || read_u16(&frame[16..18]) != ARP_PTYPE_IPV4
        || frame[18] != 6
        || frame[19] != 4
    {
        return None;
    }
    let mut sender_mac = [0u8; 6];
    sender_mac.copy_from_slice(&frame[22..28]);
    Some(ArpPacket {
        operation: read_u16(&frame[20..22]),
        sender_mac,
        sender_ip: read_u32(&frame[28..32]),
        target_ip: read_u32(&frame[38..42]),
    })
}

fn parse_ipv4_with_checksum(frame: &[u8], checksum_state: RxChecksumState) -> Option<Ipv4Header> {
    if frame.len() < ETH_HEADER_LEN + IPV4_HEADER_LEN {
        return None;
    }
    let ip = ETH_HEADER_LEN;
    if frame[ip] >> 4 != 4 {
        return None;
    }
    let header_len = ((frame[ip] & 0x0f) as usize) * 4;
    if header_len != IPV4_HEADER_LEN || frame.len() < ip + header_len {
        return None;
    }
    let total_len = read_u16(&frame[ip + 2..ip + 4]) as usize;
    if total_len < header_len || frame.len() < ip + total_len {
        return None;
    }
    let frag = read_u16(&frame[ip + 6..ip + 8]);
    if frag & 0x3fff != 0 {
        return None;
    }
    if checksum_state.ip_unnecessary {
        crate::net::profile_packet_tcp_rx_ip_checksum_unnecessary();
    } else if checksum(&frame[ip..ip + header_len]) != 0 {
        return None;
    }
    Some(Ipv4Header {
        src: read_u32(&frame[ip + 12..ip + 16]),
        dst: read_u32(&frame[ip + 16..ip + 20]),
        header_len,
        total_len,
        proto: frame[ip + 9],
    })
}

fn parse_tcp_packet(frame: &[u8]) -> Option<TcpPacketView> {
    parse_tcp_packet_with_checksum(frame, RxChecksumState::default())
}

fn parse_tcp_packet_with_checksum(
    frame: &[u8],
    checksum_state: RxChecksumState,
) -> Option<TcpPacketView> {
    let eth = parse_ethernet(frame)?;
    if eth.ethertype != ETH_TYPE_IPV4 {
        return None;
    }
    let ip = parse_ipv4_with_checksum(frame, checksum_state)?;
    if ip.proto != IP_PROTO_TCP {
        return None;
    }
    let tcp_start = ETH_HEADER_LEN + ip.header_len;
    let ip_payload_len = ip.total_len.saturating_sub(ip.header_len);
    if ip_payload_len < TCP_HEADER_LEN || frame.len() < tcp_start + ip_payload_len {
        return None;
    }
    let data_offset = ((frame[tcp_start + 12] >> 4) as usize) * 4;
    if data_offset < TCP_HEADER_LEN || data_offset > ip_payload_len {
        return None;
    }
    let options = &frame[tcp_start + TCP_HEADER_LEN..tcp_start + data_offset];
    let tcp_segment = &frame[tcp_start..tcp_start + ip_payload_len];
    if checksum_state.tcp_unnecessary {
        crate::net::profile_packet_tcp_rx_tcp_checksum_unnecessary();
    } else if read_u16(&tcp_segment[16..18]) != 0 && tcp_checksum(ip.src, ip.dst, tcp_segment) != 0
    {
        return None;
    }
    let tcp = TcpHeader {
        src_port: read_u16(&frame[tcp_start..tcp_start + 2]),
        dst_port: read_u16(&frame[tcp_start + 2..tcp_start + 4]),
        seq: read_u32(&frame[tcp_start + 4..tcp_start + 8]),
        ack: read_u32(&frame[tcp_start + 8..tcp_start + 12]),
        flags: frame[tcp_start + 13] as u16,
        window: read_u16(&frame[tcp_start + 14..tcp_start + 16]),
        options: parse_tcp_options(options),
    };
    Some(TcpPacketView {
        eth,
        ip,
        tcp,
        payload_offset: tcp_start + data_offset,
        payload_len: ip_payload_len - data_offset,
    })
}

fn parse_tcp_options(options: &[u8]) -> TcpOptions {
    let mut parsed = TcpOptions::default();
    let mut idx = 0usize;
    while idx < options.len() {
        match options[idx] {
            0 => break,
            1 => idx += 1,
            2 if idx + 4 <= options.len() && options[idx + 1] == 4 => {
                parsed.mss = Some(read_u16(&options[idx + 2..idx + 4]) as usize);
                idx += 4;
            }
            3 if idx + 3 <= options.len() && options[idx + 1] == 3 => {
                parsed.wscale = Some(options[idx + 2].min(14));
                idx += 3;
            }
            _ => {
                if idx + 1 >= options.len() {
                    break;
                }
                let len = options[idx + 1] as usize;
                if len < 2 {
                    break;
                }
                idx += len;
            }
        }
    }
    parsed
}

fn seq_after(a: u32, b: u32) -> bool {
    (a.wrapping_sub(b) as i32) > 0
}

fn seq_before(a: u32, b: u32) -> bool {
    seq_after(b, a)
}

fn seq_lte(a: u32, b: u32) -> bool {
    !seq_after(a, b)
}

fn seq_gte(a: u32, b: u32) -> bool {
    !seq_before(a, b)
}

fn tcp_checksum(src_ip: u32, dst_ip: u32, tcp_segment: &[u8]) -> u16 {
    let mut sum = 0u32;
    add_word(&mut sum, (src_ip >> 16) as u16);
    add_word(&mut sum, src_ip as u16);
    add_word(&mut sum, (dst_ip >> 16) as u16);
    add_word(&mut sum, dst_ip as u16);
    add_word(&mut sum, IP_PROTO_TCP as u16);
    add_word(&mut sum, tcp_segment.len() as u16);
    checksum_with_sum(tcp_segment, sum)
}

fn checksum(data: &[u8]) -> u16 {
    checksum_with_sum(data, 0)
}

fn checksum_with_sum(data: &[u8], mut sum: u32) -> u16 {
    let (words, rest) = data.as_chunks::<2>();
    for word in words {
        add_word(&mut sum, read_u16(word));
    }
    if let Some(&last) = rest.first() {
        add_word(&mut sum, (last as u16) << 8);
    }
    while sum >> 16 != 0 {
        sum = (sum & 0xffff) + (sum >> 16);
    }
    !(sum as u16)
}

fn add_word(sum: &mut u32, word: u16) {
    *sum = sum.saturating_add(word as u32);
}

fn read_u16(data: &[u8]) -> u16 {
    u16::from_be_bytes([data[0], data[1]])
}

fn read_u32(data: &[u8]) -> u32 {
    u32::from_be_bytes([data[0], data[1], data[2], data[3]])
}

fn write_u16(data: &mut [u8], value: u16) {
    data.copy_from_slice(&value.to_be_bytes());
}

fn write_u32(data: &mut [u8], value: u32) {
    data.copy_from_slice(&value.to_be_bytes());
}

pub(crate) fn hash_flow_key(key: FlowKey) -> u64 {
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

#[cfg(test)]
mod tests {
    use super::*;

    const LOCAL_MAC: MacAddr = [0x02, 0, 0, 0, 0, 2];
    const REMOTE_MAC: MacAddr = [0x02, 0, 0, 0, 0, 1];
    const LOCAL_IP: u32 = 0x0a4d_0002;
    const REMOTE_IP: u32 = 0x0a4d_0001;
    const SERVER_PORT: u16 = 8080;
    const CLIENT_PORT: u16 = 49152;
    const CLIENT_ISN: u32 = 1000;

    #[derive(Default)]
    struct TestPublisher {
        busy_once: bool,
        frames: Vec<Vec<u8>>,
    }

    impl TestPublisher {
        fn busy_once() -> Self {
            Self {
                busy_once: true,
                frames: Vec::new(),
            }
        }
    }

    impl TxFramePublisher for TestPublisher {
        fn publish_frame(
            &mut self,
            fill: &mut dyn FnMut(&mut [u8]) -> Option<usize>,
        ) -> TxFrameEmit {
            if self.busy_once {
                self.busy_once = false;
                return TxFrameEmit::Busy;
            }

            let mut frame = vec![0u8; NET_PACKET_BUF_SIZE];
            let Some(len) = fill(&mut frame) else {
                return TxFrameEmit::Invalid;
            };
            frame.truncate(len);
            self.frames.push(frame);
            TxFrameEmit::Published
        }
    }

    #[derive(Default)]
    struct PreparedTestPublisher {
        next_slot: u32,
        prepared: Vec<(u32, Vec<u8>)>,
        frames: Vec<Vec<u8>>,
        commit_batches: usize,
        finished_batches: usize,
        current_batch_commits: usize,
        max_batch_commits: usize,
        batch_active: bool,
        host_released_frames: Vec<Vec<u8>>,
    }

    impl TxFramePublisher for PreparedTestPublisher {
        fn supports_prepared_retained_frame(&self) -> bool {
            true
        }

        fn publish_frame(
            &mut self,
            _fill: &mut dyn FnMut(&mut [u8]) -> Option<usize>,
        ) -> TxFrameEmit {
            TxFrameEmit::Invalid
        }

        fn publish_host_released_frame(
            &mut self,
            fill: &mut dyn FnMut(&mut [u8]) -> Option<usize>,
        ) -> TxFrameEmit {
            if !self.batch_active {
                return TxFrameEmit::Busy;
            }
            let mut frame = vec![0u8; NET_PACKET_BUF_SIZE];
            let Some(len) = fill(&mut frame) else {
                return TxFrameEmit::Invalid;
            };
            frame.truncate(len);
            self.host_released_frames.push(frame);
            self.current_batch_commits = self.current_batch_commits.saturating_add(1);
            TxFrameEmit::Published
        }

        fn prepare_retained_frame(
            &mut self,
            fill: &mut dyn FnMut(&mut [u8]) -> Option<(usize, usize, usize)>,
        ) -> Result<PacketTxPreparedRetainedFrame, TxFrameEmit> {
            let slot = self.next_slot;
            self.next_slot = self.next_slot.saturating_add(1);
            let mut frame = vec![0u8; NET_PACKET_BUF_SIZE];
            let Some((tx_len, payload_offset, payload_len)) = fill(&mut frame) else {
                return Err(TxFrameEmit::Invalid);
            };
            if tx_len == 0
                || tx_len > frame.len()
                || payload_offset > tx_len
                || payload_len > tx_len.saturating_sub(payload_offset)
            {
                return Err(TxFrameEmit::Invalid);
            }
            frame.truncate(tx_len);
            self.prepared.push((slot, frame));
            Ok(PacketTxPreparedRetainedFrame::new(
                PacketTxPayloadSlot {
                    lane_id: 0,
                    slot,
                    buf_idx: slot,
                    payload_offset,
                    len: payload_len,
                },
                tx_len,
                None,
                None,
            ))
        }

        fn begin_prepared_retained_commit_batch(&mut self) -> bool {
            self.commit_batches = self.commit_batches.saturating_add(1);
            self.current_batch_commits = 0;
            self.batch_active = true;
            true
        }

        fn finish_prepared_retained_commit_batch(&mut self) {
            self.finished_batches = self.finished_batches.saturating_add(1);
            self.max_batch_commits = self.max_batch_commits.max(self.current_batch_commits);
            self.current_batch_commits = 0;
            self.batch_active = false;
        }

        fn commit_prepared_retained_frame(
            &mut self,
            frame: PacketTxPreparedRetainedFrame,
            before_publish: &mut dyn FnMut(PacketTxPayloadSlot) -> bool,
        ) -> Result<PacketTxPayloadSlot, TxFrameEmit> {
            let payload_slot = frame.payload_slot();
            let Some(index) = self
                .prepared
                .iter()
                .position(|(slot, _)| *slot == payload_slot.slot)
            else {
                return Err(TxFrameEmit::Invalid);
            };
            if !before_publish(payload_slot) {
                return Err(TxFrameEmit::Busy);
            }
            let (_, data) = self.prepared.remove(index);
            self.frames.push(data);
            self.current_batch_commits = self.current_batch_commits.saturating_add(1);
            Ok(frame.into_payload_slot())
        }
    }

    fn config() -> StackConfig {
        StackConfig {
            mac: LOCAL_MAC,
            ipv4: LOCAL_IP,
            netmask: 0xffff_ff00,
            gateway: 0,
            mtu: 1500,
            packet_buf_size: NET_PACKET_BUF_SIZE,
            shard_id: 0,
        }
    }

    fn jumbo_config() -> StackConfig {
        StackConfig {
            mtu: 9000,
            packet_buf_size: hyperflux_common::packet_buf_size_for_mtu(9000) as usize,
            ..config()
        }
    }

    #[test]
    fn test_default_mss_tracks_jumbo_mtu() {
        let stack = FluxTcpStack::new(jumbo_config());
        assert_eq!(stack.default_mss(), 8960);
        assert!(stack.max_tcp_payload() >= stack.default_mss());
    }

    #[test]
    fn normal_mtu_mbuf_uses_packet_slot_size() {
        let stack = FluxTcpStack::new(config());
        let payload = [0x5a; TCP_RX_INLINE_CAP + 1];
        let copied = stack.copy_rx_payload(&payload);

        match copied {
            RxPayload::Mbuf(payload) => {
                assert_eq!(payload.mbuf.bytes.len(), NET_PACKET_BUF_SIZE);
                stack.recycle_mbuf_payload(payload);
            }
            RxPayload::Inline { .. } => panic!("payload should use mbuf storage"),
            RxPayload::PacketBuf(_) => panic!("copied payload must not retain a packet buffer"),
        }
    }

    #[test]
    fn jumbo_mtu_mbuf_uses_jumbo_packet_slot_size() {
        let config = jumbo_config();
        let stack = FluxTcpStack::new(config);
        let payload = vec![0x5a; NET_PACKET_BUF_SIZE + 512];
        let copied = stack.copy_rx_payload(&payload);

        match copied {
            RxPayload::Mbuf(payload) => {
                assert_eq!(payload.mbuf.bytes.len(), config.packet_buf_size);
                stack.recycle_mbuf_payload(payload);
            }
            RxPayload::Inline { .. } => panic!("payload should use mbuf storage"),
            RxPayload::PacketBuf(_) => panic!("copied payload must not retain a packet buffer"),
        }
    }

    fn tcp_test_frame(seq: u32, ack: u32, flags: u16, payload: &[u8], mss: Option<u16>) -> Vec<u8> {
        tcp_test_frame_with_options(seq, ack, flags, payload, mss, None, u16::MAX)
    }

    fn tcp_test_frame_with_options(
        seq: u32,
        ack: u32,
        flags: u16,
        payload: &[u8],
        mss: Option<u16>,
        wscale: Option<u8>,
        window: u16,
    ) -> Vec<u8> {
        let options_len =
            mss.map_or(0, |_| TCP_MSS_OPTION_LEN) + wscale.map_or(0, |_| TCP_WSCALE_OPTION_LEN);
        let tcp_len = TCP_HEADER_LEN + options_len + payload.len();
        let ip_len = IPV4_HEADER_LEN + tcp_len;
        let mut frame = vec![0u8; ETH_HEADER_LEN + ip_len];
        frame[0..6].copy_from_slice(&LOCAL_MAC);
        frame[6..12].copy_from_slice(&REMOTE_MAC);
        write_u16(&mut frame[12..14], ETH_TYPE_IPV4);

        let ip = ETH_HEADER_LEN;
        frame[ip] = 0x45;
        write_u16(&mut frame[ip + 2..ip + 4], ip_len as u16);
        write_u16(&mut frame[ip + 6..ip + 8], 0x4000);
        frame[ip + 8] = 64;
        frame[ip + 9] = IP_PROTO_TCP;
        frame[ip + 12..ip + 16].copy_from_slice(&REMOTE_IP.to_be_bytes());
        frame[ip + 16..ip + 20].copy_from_slice(&LOCAL_IP.to_be_bytes());
        let ip_sum = checksum(&frame[ip..ip + IPV4_HEADER_LEN]);
        write_u16(&mut frame[ip + 10..ip + 12], ip_sum);

        let tcp = ip + IPV4_HEADER_LEN;
        write_u16(&mut frame[tcp..tcp + 2], CLIENT_PORT);
        write_u16(&mut frame[tcp + 2..tcp + 4], SERVER_PORT);
        write_u32(&mut frame[tcp + 4..tcp + 8], seq);
        write_u32(&mut frame[tcp + 8..tcp + 12], ack);
        frame[tcp + 12] = (((TCP_HEADER_LEN + options_len) / 4) as u8) << 4;
        frame[tcp + 13] = flags as u8;
        write_u16(&mut frame[tcp + 14..tcp + 16], window);
        let mut opt = tcp + 20;
        if let Some(wscale) = wscale {
            frame[opt] = 1;
            frame[opt + 1] = 3;
            frame[opt + 2] = 3;
            frame[opt + 3] = wscale;
            opt += TCP_WSCALE_OPTION_LEN;
        }
        if let Some(mss) = mss {
            frame[opt] = 2;
            frame[opt + 1] = 4;
            write_u16(&mut frame[opt + 2..opt + 4], mss);
        }
        frame[tcp + TCP_HEADER_LEN + options_len..].copy_from_slice(payload);
        let tcp_sum = tcp_checksum(REMOTE_IP, LOCAL_IP, &frame[tcp..tcp + tcp_len]);
        write_u16(&mut frame[tcp + 16..tcp + 18], tcp_sum);
        frame
    }

    #[test]
    fn rx_checksum_unnecessary_flags_skip_ipv4_and_tcp_checksum_validation() {
        let mut frame = tcp_test_frame(1, 1, TCP_ACK, b"payload", None);
        let tcp_start = ETH_HEADER_LEN + IPV4_HEADER_LEN;
        frame[ETH_HEADER_LEN + 10] ^= 0xff;
        frame[tcp_start + 16] ^= 0xff;

        assert!(parse_tcp_packet(&frame).is_none());
        assert!(
            parse_tcp_packet_with_checksum(
                &frame,
                RxChecksumState {
                    ip_unnecessary: true,
                    tcp_unnecessary: true,
                },
            )
            .is_some()
        );
    }

    fn arp_reply() -> Vec<u8> {
        let mut frame = vec![0u8; ARP_FRAME_LEN];
        frame[0..6].copy_from_slice(&LOCAL_MAC);
        frame[6..12].copy_from_slice(&REMOTE_MAC);
        write_u16(&mut frame[12..14], ETH_TYPE_ARP);
        write_u16(&mut frame[14..16], ARP_HTYPE_ETHERNET);
        write_u16(&mut frame[16..18], ARP_PTYPE_IPV4);
        frame[18] = 6;
        frame[19] = 4;
        write_u16(&mut frame[20..22], ARP_OP_REPLY);
        frame[22..28].copy_from_slice(&REMOTE_MAC);
        frame[28..32].copy_from_slice(&REMOTE_IP.to_be_bytes());
        frame[32..38].copy_from_slice(&LOCAL_MAC);
        frame[38..42].copy_from_slice(&LOCAL_IP.to_be_bytes());
        frame
    }

    fn conn_count(stack: &FluxTcpStack) -> usize {
        stack.maps.lock().conns.len()
    }

    fn listener_backlog_available(stack: &FluxTcpStack, listener: u32) -> usize {
        stack
            .maps
            .lock()
            .listeners
            .get(&listener)
            .unwrap()
            .lock()
            .backlog_available
    }

    fn conn_rx_bytes(stack: &FluxTcpStack, conn: u32) -> usize {
        stack.maps.lock().conns.get(&conn).unwrap().lock().rx_bytes
    }

    fn conn_rx_ooo_len(stack: &FluxTcpStack, conn: u32) -> usize {
        stack
            .maps
            .lock()
            .conns
            .get(&conn)
            .unwrap()
            .lock()
            .rx_ooo
            .len()
    }

    fn conn_remote_window(stack: &FluxTcpStack, conn: u32) -> usize {
        stack
            .maps
            .lock()
            .conns
            .get(&conn)
            .unwrap()
            .lock()
            .remote_window
    }

    fn conn_state(stack: &FluxTcpStack, conn: u32) -> TcpState {
        stack.maps.lock().conns.get(&conn).unwrap().lock().state
    }

    fn conn_tx_inflight_bytes(stack: &FluxTcpStack, conn: u32) -> usize {
        stack
            .maps
            .lock()
            .conns
            .get(&conn)
            .unwrap()
            .lock()
            .tx_inflight_bytes()
    }

    fn conn_unacked_len(stack: &FluxTcpStack, conn: u32) -> usize {
        stack
            .maps
            .lock()
            .conns
            .get(&conn)
            .unwrap()
            .lock()
            .unacked
            .len()
    }

    fn set_conn_tx_exclusive(stack: &FluxTcpStack, conn: u32, exclusive: bool) {
        let maps = stack.maps.lock();
        let mut conn = maps.conns.get(&conn).unwrap().lock();
        conn.tx_exclusive = exclusive;
    }

    fn conn_deferred_fast_retransmit(stack: &FluxTcpStack, conn: u32) -> bool {
        stack
            .maps
            .lock()
            .conns
            .get(&conn)
            .unwrap()
            .lock()
            .tx_deferred_fast_retransmit
    }

    fn finish_conn_tx_exclusive(stack: &FluxTcpStack, conn: u32, now_us: u64) {
        let maps = stack.maps.lock();
        let mut conn = maps.conns.get(&conn).unwrap().lock();
        stack.finish_tx_exclusive_locked(&mut conn, now_us);
        stack.update_conn_timer_deadline(&mut conn);
    }

    fn first_conn_wscale_snapshot(stack: &FluxTcpStack) -> (u8, usize, u8) {
        let maps = stack.maps.lock();
        let conn = maps
            .conns
            .values()
            .next()
            .expect("pending connection")
            .lock();
        (conn.snd_wscale, conn.remote_window, conn.rcv_wscale)
    }

    fn establish_passive(stack: &mut FluxTcpStack, backlog: usize) -> (u32, u32, u32) {
        let listener = stack.listen(SERVER_PORT, backlog).unwrap();
        let syn = tcp_test_frame(CLIENT_ISN, 0, TCP_SYN, &[], Some(1460));
        assert!(stack.process_frame(&syn, 10));
        assert_eq!(conn_count(stack), 1);
        assert_eq!(listener_backlog_available(stack, listener), backlog - 1);
        let syn_ack = stack
            .pop_pending_tx_frame_for_test()
            .expect("SYN/ACK emitted");
        let syn_ack_view = parse_tcp_packet(&syn_ack).expect("parse SYN/ACK");
        assert_eq!(
            syn_ack_view.tcp.flags & (TCP_SYN | TCP_ACK),
            TCP_SYN | TCP_ACK
        );
        let server_isn = syn_ack_view.tcp.seq;

        let ack = tcp_test_frame(CLIENT_ISN + 1, server_isn + 1, TCP_ACK, &[], None);
        assert!(stack.process_frame(&ack, 20));
        assert!(stack.listener_has_accepted(listener));
        let (conn, _) = stack
            .try_accept(listener)
            .unwrap()
            .expect("accepted stream");
        assert_eq!(listener_backlog_available(stack, listener), backlog);
        (listener, conn, server_isn + 1)
    }

    #[test]
    fn listen_does_not_preallocate_connections() {
        let stack = FluxTcpStack::new(config());
        let listener = stack.listen(8080, 4096).unwrap();
        assert_eq!(listener, 1);
        assert_eq!(conn_count(&stack), 0);
        assert_eq!(listener_backlog_available(&stack, listener), 4096);
    }

    #[test]
    fn passive_handshake_consumes_and_returns_backlog_credit() {
        let mut stack = FluxTcpStack::new(config());
        let (_listener, conn, _server_next) = establish_passive(&mut stack, 1);
        assert!(stack.ready_state(conn).unwrap().connect);
        assert!(stack.ready_state(conn).unwrap().tx);
    }

    #[test]
    fn duplicate_passive_syn_reuses_existing_half_open_flow() {
        let stack = FluxTcpStack::new(config());
        let listener = stack.listen(SERVER_PORT, 2).unwrap();
        let syn = tcp_test_frame(CLIENT_ISN, 0, TCP_SYN, &[], Some(1460));
        assert!(stack.process_frame(&syn, 10));
        assert_eq!(conn_count(&stack), 1);
        assert_eq!(listener_backlog_available(&stack, listener), 1);

        let syn_ack = stack
            .pop_pending_tx_frame_for_test()
            .expect("SYN/ACK emitted");
        let syn_ack_view = parse_tcp_packet(&syn_ack).expect("parse SYN/ACK");
        assert_eq!(
            syn_ack_view.tcp.flags & (TCP_SYN | TCP_ACK),
            TCP_SYN | TCP_ACK
        );
        let server_isn = syn_ack_view.tcp.seq;

        assert!(stack.process_frame(&syn, 11));
        assert_eq!(
            conn_count(&stack),
            1,
            "duplicate SYN must not allocate another half-open connection"
        );
        assert_eq!(
            listener_backlog_available(&stack, listener),
            1,
            "duplicate SYN must return the speculative backlog credit"
        );
        while let Some(frame) = stack.pop_pending_tx_frame_for_test() {
            let view = parse_tcp_packet(&frame).expect("parse duplicate-SYN response");
            if view.tcp.flags & (TCP_SYN | TCP_ACK) == (TCP_SYN | TCP_ACK) {
                assert_eq!(
                    view.tcp.seq, server_isn,
                    "duplicate SYN retransmit must reuse the attached ISS"
                );
            }
        }

        let ack = tcp_test_frame(CLIENT_ISN + 1, server_isn + 1, TCP_ACK, &[], None);
        assert!(stack.process_frame(&ack, 20));
        assert!(stack.listener_has_accepted(listener));
        let (conn, _) = stack
            .try_accept(listener)
            .unwrap()
            .expect("accepted stream");
        assert_eq!(listener_backlog_available(&stack, listener), 2);
        assert!(stack.ready_state(conn).unwrap().connect);
    }

    #[test]
    fn accept_skips_a_connection_that_was_reset_while_it_waited() {
        let stack = FluxTcpStack::new(config());
        let listener = stack.listen(SERVER_PORT, 1).unwrap();
        let connect = |now_us| {
            let syn = tcp_test_frame(CLIENT_ISN, 0, TCP_SYN, &[], Some(1460));
            assert!(stack.process_frame(&syn, now_us));
            let syn_ack = stack
                .pop_pending_tx_frame_for_test()
                .expect("SYN/ACK emitted");
            let server_isn = parse_tcp_packet(&syn_ack).unwrap().tcp.seq;
            let ack = tcp_test_frame(CLIENT_ISN + 1, server_isn + 1, TCP_ACK, &[], None);
            assert!(stack.process_frame(&ack, now_us));
            server_isn + 1
        };

        let server_next = connect(10);
        let rst = tcp_test_frame(CLIENT_ISN + 1, server_next, TCP_RST, &[], None);
        assert!(stack.process_frame(&rst, 20));
        assert!(stack.poll_timers(20 + TCP_CLOSED_REAP_US));
        assert_eq!(conn_count(&stack), 0);

        assert!(stack.try_accept(listener).unwrap().is_none());
        assert_eq!(listener_backlog_available(&stack, listener), 1);
        connect(1_000_000);
        assert!(stack.try_accept(listener).unwrap().is_some());
    }

    #[test]
    fn a_handshake_that_the_client_resets_returns_its_backlog_slot() {
        let stack = FluxTcpStack::new(config());
        let listener = stack.listen(SERVER_PORT, 1).unwrap();
        let syn = tcp_test_frame(CLIENT_ISN, 0, TCP_SYN, &[], Some(1460));
        assert!(stack.process_frame(&syn, 10));
        assert_eq!(listener_backlog_available(&stack, listener), 0);

        let rst = tcp_test_frame(CLIENT_ISN + 1, 0, TCP_RST, &[], None);
        assert!(stack.process_frame(&rst, 20));
        assert_eq!(listener_backlog_available(&stack, listener), 1);
        // Removing the connection later does not return the slot again.
        assert!(stack.process_frame(&rst, 21));
        assert!(stack.poll_timers(21 + TCP_CLOSED_REAP_US));
        assert_eq!(conn_count(&stack), 0);
        assert_eq!(listener_backlog_available(&stack, listener), 1);
    }

    #[test]
    fn a_handshake_that_the_client_never_finishes_times_out() {
        let stack = FluxTcpStack::new(config());
        let listener = stack.listen(SERVER_PORT, 1).unwrap();
        let syn = tcp_test_frame(CLIENT_ISN, 0, TCP_SYN, &[], Some(1460));
        assert!(stack.process_frame(&syn, 10));

        stack.poll_timers(10 + TCP_HANDSHAKE_TIMEOUT_US - 1);
        assert_eq!(conn_count(&stack), 1);
        assert_eq!(listener_backlog_available(&stack, listener), 0);
        stack.poll_timers(10 + TCP_HANDSHAKE_TIMEOUT_US);
        assert_eq!(conn_count(&stack), 0);
        assert_eq!(listener_backlog_available(&stack, listener), 1);
    }

    #[test]
    fn an_accepted_connection_outlives_the_handshake_timeout() {
        let mut stack = FluxTcpStack::new(config());
        let (_listener, conn, _server_next) = establish_passive(&mut stack, 1);
        stack.poll_timers(20 + 2 * TCP_HANDSHAKE_TIMEOUT_US);
        assert!(stack.ready_state(conn).unwrap().tx);
    }

    #[test]
    fn passive_connection_delivers_in_order_payload_without_fixed_socket_buffer() {
        let mut stack = FluxTcpStack::new(config());
        let (_listener, conn, server_next) = establish_passive(&mut stack, 1);
        let payload = b"GET / HTTP/1.1\r\n\r\n";
        let data = tcp_test_frame(
            CLIENT_ISN + 1,
            server_next,
            TCP_ACK | TCP_PSH,
            payload,
            None,
        );
        assert!(stack.process_frame(&data, 30));
        assert_eq!(conn_rx_bytes(&stack, conn), payload.len());

        let mut out = [0u8; 64];
        let read = stack.try_recv(conn, &mut out, 40).unwrap().unwrap();
        assert_eq!(&out[..read], payload);
        assert_eq!(conn_rx_bytes(&stack, conn), 0);
    }

    #[test]
    fn tcp_window_matches_caladan_default() {
        assert_eq!(TCP_RECV_WINDOW, 0x1ffff);
        assert_eq!(TCP_MAX_TX_INFLIGHT, TCP_RECV_WINDOW);
        assert_eq!(tcp_scale_window(TCP_RECV_WINDOW), 1);
    }

    #[test]
    fn synack_negotiates_window_scale_when_peer_offers_it() {
        let stack = FluxTcpStack::new(config());
        let listener = stack.listen(SERVER_PORT, 1).unwrap();
        let syn =
            tcp_test_frame_with_options(CLIENT_ISN, 0, TCP_SYN, &[], Some(1460), Some(7), 1024);
        assert!(stack.process_frame(&syn, 10));

        let syn_ack = stack
            .pop_pending_tx_frame_for_test()
            .expect("SYN/ACK emitted");
        let syn_ack_view = parse_tcp_packet(&syn_ack).expect("parse SYN/ACK");
        assert_eq!(syn_ack_view.tcp.options.mss, Some(1460));
        assert_eq!(
            syn_ack_view.tcp.options.wscale,
            Some(tcp_scale_window(TCP_RECV_WINDOW))
        );

        let (snd_wscale, remote_window, rcv_wscale) = first_conn_wscale_snapshot(&stack);
        assert_eq!(snd_wscale, 7);
        assert_eq!(remote_window, 1024usize << 7);
        assert_eq!(rcv_wscale, tcp_scale_window(TCP_RECV_WINDOW));
        assert_eq!(listener_backlog_available(&stack, listener), 0);
    }

    #[test]
    fn out_of_order_payload_drains_when_gap_arrives() {
        let mut stack = FluxTcpStack::new(config());
        let (_listener, conn, server_next) = establish_passive(&mut stack, 1);
        let second = tcp_test_frame(
            CLIENT_ISN + 6,
            server_next,
            TCP_ACK | TCP_PSH,
            b"world",
            None,
        );
        assert!(stack.process_frame(&second, 30));
        assert_eq!(conn_rx_bytes(&stack, conn), 0);
        assert_eq!(conn_rx_ooo_len(&stack, conn), 1);

        let first = tcp_test_frame(
            CLIENT_ISN + 1,
            server_next,
            TCP_ACK | TCP_PSH,
            b"hello",
            None,
        );
        assert!(stack.process_frame(&first, 40));
        assert_eq!(conn_rx_ooo_len(&stack, conn), 0);

        let mut out = [0u8; 16];
        let read = stack.try_recv(conn, &mut out, 50).unwrap().unwrap();
        assert_eq!(&out[..read], b"helloworld");
    }

    #[test]
    fn first_in_order_payload_uses_delayed_ack_timer() {
        let mut stack = FluxTcpStack::new(config());
        let (_listener, _conn, server_next) = establish_passive(&mut stack, 1);
        stack.clear_pending_tx_for_test();

        let data = tcp_test_frame(
            CLIENT_ISN + 1,
            server_next,
            TCP_ACK | TCP_PSH,
            b"ping",
            None,
        );
        assert!(stack.process_frame(&data, 30));
        assert!(!stack.pending_tx());
        assert_eq!(stack.next_timer_delay_us(30), Some(TCP_ACK_DELAY_US));
        assert_eq!(stack.next_timer_deadline_us(), Some(30 + TCP_ACK_DELAY_US));

        assert!(stack.poll_timers(30 + TCP_ACK_DELAY_US));
        let ack = stack
            .pop_pending_tx_frame_for_test()
            .expect("delayed ACK emitted");
        let ack_view = parse_tcp_packet(&ack).expect("parse ACK");
        assert_eq!(ack_view.tcp.flags & TCP_ACK, TCP_ACK);
        assert_eq!(ack_view.tcp.ack, CLIENT_ISN + 5);
    }

    #[test]
    fn read_does_not_ack_small_request_when_response_can_piggyback() {
        let mut stack = FluxTcpStack::new(config());
        let (_listener, conn, server_next) = establish_passive(&mut stack, 1);
        stack.clear_pending_tx_for_test();

        let request = b"GET / HTTP/1.1\r\n\r\n";
        let data = tcp_test_frame(
            CLIENT_ISN + 1,
            server_next,
            TCP_ACK | TCP_PSH,
            request,
            None,
        );
        assert!(stack.process_frame(&data, 30));
        assert!(!stack.pending_tx());
        assert_eq!(stack.next_timer_delay_us(30), Some(TCP_ACK_DELAY_US));

        let mut out = [0u8; 64];
        let read = stack.try_recv(conn, &mut out, 40).unwrap().unwrap();
        assert_eq!(&out[..read], request);
        assert!(!stack.pending_tx());
        assert_eq!(stack.next_timer_delay_us(40), Some(TCP_ACK_DELAY_US - 10));
        assert_eq!(stack.next_timer_deadline_us(), Some(30 + TCP_ACK_DELAY_US));

        let response = b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\n\r\nOK";
        assert_eq!(
            stack.try_send(conn, response, 45).unwrap().unwrap(),
            response.len()
        );
        let reply = stack
            .pop_pending_tx_frame_for_test()
            .expect("response emitted");
        let reply_view = parse_tcp_packet(&reply).expect("parse response");
        assert_eq!(reply_view.tcp.flags & TCP_ACK, TCP_ACK);
        assert_eq!(reply_view.tcp.ack, CLIENT_ISN + 1 + request.len() as u32);
        assert_eq!(reply_view.payload_len, response.len());
        assert_eq!(stack.next_timer_delay_us(45), Some(TCP_RETRANSMIT_US));
    }

    #[test]
    fn duplicate_acks_trigger_fast_retransmit() {
        let mut stack = FluxTcpStack::new(config());
        let (_listener, conn, server_next) = establish_passive(&mut stack, 1);
        let payload = [0x7bu8; 128];
        assert_eq!(
            stack.try_send(conn, &payload, 50).unwrap().unwrap(),
            payload.len()
        );
        stack.clear_pending_tx_for_test();

        let dup_ack = tcp_test_frame(CLIENT_ISN + 1, server_next, TCP_ACK, &[], None);
        assert!(stack.process_frame(&dup_ack, 60));
        assert!(stack.process_frame(&dup_ack, 61));
        assert!(stack.process_frame(&dup_ack, 62));

        let retransmit = stack
            .pop_pending_tx_frame_for_test()
            .expect("fast retransmit");
        let view = parse_tcp_packet(&retransmit).expect("parse retransmit");
        assert_eq!(view.tcp.seq, server_next);
        assert_eq!(view.payload_len, payload.len());
    }

    #[test]
    fn fast_retransmit_after_partial_ack_uses_remaining_payload() {
        let mut stack = FluxTcpStack::new(config());
        let (_listener, conn, server_next) = establish_passive(&mut stack, 1);
        let payload = [0x4cu8; 512];
        assert_eq!(
            stack.try_send(conn, &payload, 50).unwrap().unwrap(),
            payload.len()
        );
        stack.clear_pending_tx_for_test();

        let half = payload.len() / 2;
        let partial_ack = tcp_test_frame(
            CLIENT_ISN + 1,
            server_next + half as u32,
            TCP_ACK,
            &[],
            None,
        );
        assert!(stack.process_frame(&partial_ack, 60));
        stack.clear_pending_tx_for_test();

        for now in 61..64 {
            assert!(stack.process_frame(&partial_ack, now));
        }

        let retransmit = stack
            .pop_pending_tx_frame_for_test()
            .expect("partial fast retransmit");
        let view = parse_tcp_packet(&retransmit).expect("parse retransmit");
        assert_eq!(view.tcp.seq, server_next + half as u32);
        assert_eq!(view.payload_len, half);
        assert_eq!(
            &retransmit[view.payload_offset..view.payload_offset + view.payload_len],
            &payload[half..]
        );
    }

    #[test]
    fn zero_window_ack_arms_probe_timer() {
        let mut stack = FluxTcpStack::new(config());
        let (_listener, conn, server_next) = establish_passive(&mut stack, 1);
        let zero =
            tcp_test_frame_with_options(CLIENT_ISN + 2, server_next, TCP_ACK, &[], None, None, 0);
        assert!(stack.process_frame(&zero, 60));
        assert_eq!(conn_remote_window(&stack, conn), 0);

        assert!(stack.try_send(conn, b"x", 70).unwrap().is_none());
        assert_eq!(
            stack.next_timer_delay_us(70),
            Some(TCP_ZERO_WINDOW_PROBE_US)
        );
        assert!(stack.poll_timers(70 + TCP_ZERO_WINDOW_PROBE_US));
        let probe = stack
            .pop_pending_tx_frame_for_test()
            .expect("zero-window probe");
        let view = parse_tcp_packet(&probe).expect("parse probe");
        assert_eq!(view.tcp.seq, server_next.wrapping_sub(1));
        assert_eq!(view.payload_len, 0);
    }

    /// Runs the timers until none is left, or until `end_us`. Returns when each frame
    /// was sent.
    fn run_timers(stack: &FluxTcpStack, end_us: u64) -> Vec<u64> {
        let mut sent = Vec::new();
        while let Some(now_us) = stack.next_timer_deadline_us()
            && now_us <= end_us
        {
            assert!(stack.poll_timers(now_us), "a timer at {now_us} did nothing");
            while stack.pop_pending_tx_frame_for_test().is_some() {
                sent.push(now_us);
            }
        }
        sent
    }

    const SECOND: u64 = 1_000_000;
    const DAY: u64 = 86_400 * SECOND;

    #[test]
    fn a_peer_that_vanished_costs_few_retries_and_then_an_error() {
        let mut stack = FluxTcpStack::new(config());
        let (_listener, conn, _) = establish_passive(&mut stack, 1);
        let handle = stack.conn_handle(conn).unwrap();
        assert_eq!(stack.try_send(conn, &[1; 4000], 50), Ok(Some(4000)));
        stack.clear_pending_tx_for_test();

        let sent = run_timers(&stack, DAY);
        // Everything once, then only the oldest segment.
        assert_eq!(sent[..3], [50 + TCP_RETRANSMIT_US; 3]);
        assert_eq!(sent.len(), 3 + 15, "{sent:?}");
        let intervals: Vec<u64> = sent[2..].windows(2).map(|two| two[1] - two[0]).collect();
        assert_eq!(intervals[..3], [400_000, 800_000, 1_600_000]);
        assert_eq!(*intervals.last().unwrap(), TCP_RETRY_MAX_US);

        assert_eq!(conn_count(&stack), 0);
        assert_eq!(stack.next_timer_deadline_us(), None);
        let timed_out = Err(NetError::TimedOut);
        assert_eq!(stack.try_recv_handle(&handle, &mut [0], DAY), timed_out);
        let mut publisher = PreparedTestPublisher::default();
        let sending = stack
            .try_send_handle_with_publisher(&handle, b"x", DAY, &mut publisher)
            .map(SendOutcome::sent);
        assert_eq!(sending, timed_out);
    }

    #[test]
    fn a_peer_that_comes_back_gets_everything_at_once() {
        let mut stack = FluxTcpStack::new(config());
        let (_listener, conn, server_next) = establish_passive(&mut stack, 1);
        assert_eq!(stack.try_send(conn, &[1; 4000], 50), Ok(Some(4000)));
        run_timers(&stack, 100 * SECOND);

        let ack = tcp_test_frame(CLIENT_ISN + 1, server_next + 1460, TCP_ACK, &[], None);
        assert!(stack.process_frame(&ack, 100 * SECOND));
        assert!(stack.poll_timers(100 * SECOND));
        let mut sizes = Vec::new();
        while let Some(frame) = stack.pop_pending_tx_frame_for_test() {
            sizes.push(parse_tcp_packet(&frame).unwrap().payload_len);
        }
        assert_eq!(sizes, [1460, 1080]);

        let ack = tcp_test_frame(CLIENT_ISN + 1, server_next + 4000, TCP_ACK, &[], None);
        assert!(stack.process_frame(&ack, 101 * SECOND));
        assert_eq!(run_timers(&stack, DAY), []);
        assert!(stack.ready_state(conn).unwrap().tx);
    }

    #[test]
    fn a_peer_without_room_keeps_the_connection_while_it_answers() {
        let mut stack = FluxTcpStack::new(config());
        let (_listener, conn, server_next) = establish_passive(&mut stack, 1);
        let full =
            tcp_test_frame_with_options(CLIENT_ISN + 2, server_next, TCP_ACK, &[], None, None, 0);
        assert!(stack.process_frame(&full, 60));
        assert_eq!(stack.try_send(conn, b"x", 70), Ok(None));
        let mut probes = 0;
        while let Some(now_us) = stack.next_timer_deadline_us()
            && now_us < DAY
        {
            assert!(stack.poll_timers(now_us));
            while stack.pop_pending_tx_frame_for_test().is_some() {
                probes += 1;
                assert!(stack.process_frame(&full, now_us + 1));
            }
        }
        assert!((700..750).contains(&probes), "{probes} probes in a day");
        assert!(!stack.ready_state(conn).unwrap().closed);

        // It does not answer any more.
        run_timers(&stack, 2 * DAY);
        assert_eq!(conn_count(&stack), 0);
    }

    #[test]
    fn a_window_that_opens_ends_the_probes() {
        let mut stack = FluxTcpStack::new(config());
        let (_listener, conn, server_next) = establish_passive(&mut stack, 1);
        let update = |window| {
            let seq = CLIENT_ISN + 2;
            tcp_test_frame_with_options(seq, server_next, TCP_ACK, &[], None, None, window)
        };
        assert!(stack.process_frame(&update(0), 60));
        assert_eq!(stack.try_send(conn, b"x", 70), Ok(None));
        assert!(stack.process_frame(&update(1000), 80));
        assert_eq!(run_timers(&stack, DAY), []);
        assert!(stack.ready_state(conn).unwrap().tx);
    }

    #[test]
    fn connecting_to_a_machine_that_does_not_answer_fails() {
        // Nobody has the address.
        let stack = FluxTcpStack::new(config());
        let conn = stack.connect(REMOTE_IP, 80, CLIENT_PORT, 10).unwrap();
        let handle = stack.conn_handle(conn).unwrap();
        stack.poll_timers(10 + ARP_TIMEOUT_US - 1);
        assert_eq!(stack.error_for_handle(&handle), None);
        stack.poll_timers(10 + ARP_TIMEOUT_US);
        let error = stack.error_for_handle(&handle);
        assert_eq!(error, Some(NetError::HostUnreachable));
        run_timers(&stack, DAY);
        assert_eq!(conn_count(&stack), 0);

        // The machine is there, but drops the packets.
        let stack = FluxTcpStack::new(config());
        assert!(stack.process_frame(&arp_reply(), 5));
        let conn = stack.connect(REMOTE_IP, 80, CLIENT_PORT, 10).unwrap();
        let handle = stack.conn_handle(conn).unwrap();
        let sent = run_timers(&stack, DAY);
        assert_eq!(sent.len(), 1 + 9, "{sent:?}");
        assert!(sent[9] < TCP_CONNECT_TIMEOUT_US);
        assert_eq!(stack.error_for_handle(&handle), Some(NetError::TimedOut));
        assert_eq!(conn_count(&stack), 0);
    }

    #[test]
    fn sending_fails_after_the_client_resets() {
        let mut stack = FluxTcpStack::new(config());
        let (_listener, conn, server_next) = establish_passive(&mut stack, 1);
        let handle = stack.conn_handle(conn).expect("connection handle");
        let mut publisher = PreparedTestPublisher::default();

        // The client's window is full, so the sender has to wait.
        let full =
            tcp_test_frame_with_options(CLIENT_ISN + 2, server_next, TCP_ACK, &[], None, None, 0);
        assert!(stack.process_frame(&full, 50));
        assert_eq!(stack.try_send(conn, b"x", 60), Ok(None));
        assert_eq!(
            stack
                .try_send_handle_with_publisher(&handle, b"x", 60, &mut publisher)
                .map(SendOutcome::sent),
            Ok(None)
        );
        assert!(!stack.ready_state(conn).unwrap().closed);

        let rst = tcp_test_frame(CLIENT_ISN + 1, 0, TCP_RST, &[], None);
        assert!(stack.process_frame(&rst, 70));
        assert!(stack.ready_state(conn).unwrap().closed);
        let reset = Err(NetError::ConnectionReset);
        assert_eq!(stack.try_send(conn, b"x", 80), reset);
        assert_eq!(
            stack
                .try_send_handle_with_publisher(&handle, b"x", 80, &mut publisher)
                .map(SendOutcome::sent),
            reset
        );

        // Another thread may be in the middle of a send.
        set_conn_tx_exclusive(&stack, conn, true);
        assert_eq!(stack.try_send(conn, b"x", 90), reset);
        assert_eq!(
            stack
                .try_send_handle_with_publisher(&handle, b"x", 90, &mut publisher)
                .map(SendOutcome::sent),
            reset
        );
        assert!(publisher.frames.is_empty());
    }

    #[test]
    fn a_reset_is_an_error_after_the_data_before_it() {
        let mut stack = FluxTcpStack::new(config());
        let (_listener, conn, server_next) = establish_passive(&mut stack, 1);
        let handle = stack.conn_handle(conn).expect("connection handle");
        let data = tcp_test_frame(CLIENT_ISN + 1, server_next, TCP_ACK, b"half", None);
        assert!(stack.process_frame(&data, 30));
        let rst = tcp_test_frame(CLIENT_ISN + 5, 0, TCP_RST, &[], None);
        assert!(stack.process_frame(&rst, 40));

        // A slow reader gets the data even after the connection is removed.
        assert!(stack.poll_timers(40 + TCP_CLOSED_REAP_US));
        assert_eq!(conn_count(&stack), 0);
        let mut out = [0u8; 8];
        let mut recv = || stack.try_recv_handle(&handle, &mut out, 1_000_000);
        assert_eq!(recv(), Ok(Some(4)));
        assert_eq!(recv(), Err(NetError::ConnectionReset));
        assert_eq!(recv(), Err(NetError::ConnectionReset));
    }

    #[test]
    fn a_reset_after_the_end_is_no_error_for_receiving() {
        let mut stack = FluxTcpStack::new(config());
        let (_listener, conn, server_next) = establish_passive(&mut stack, 1);
        let flags = TCP_ACK | TCP_FIN;
        let all = tcp_test_frame(CLIENT_ISN + 1, server_next, flags, b"all", None);
        assert!(stack.process_frame(&all, 30));
        let rst = tcp_test_frame(CLIENT_ISN + 5, 0, TCP_RST, &[], None);
        assert!(stack.process_frame(&rst, 40));

        let mut out = [0u8; 8];
        assert_eq!(stack.try_recv(conn, &mut out, 50), Ok(Some(3)));
        assert_eq!(stack.try_recv(conn, &mut out, 50), Ok(Some(0)));
        assert_eq!(
            stack.try_send(conn, b"x", 50),
            Err(NetError::ConnectionReset)
        );
    }

    /// The peer answers like this when it has everything and our last ACK is lost.
    #[test]
    fn a_reset_after_both_ends_is_no_error() {
        let mut stack = FluxTcpStack::new(config());
        let (_listener, conn, server_next) = establish_passive(&mut stack, 1);
        let handle = stack.conn_handle(conn).expect("connection handle");
        stack.close_sending(&handle, 30);
        let flags = TCP_ACK | TCP_FIN;
        let all = tcp_test_frame(CLIENT_ISN + 1, server_next + 1, flags, b"all", None);
        assert!(stack.process_frame(&all, 40));
        assert_eq!(conn_state(&stack, conn), TcpState::TimeWait);
        let rst = tcp_test_frame(CLIENT_ISN + 5, 0, TCP_RST, &[], None);
        assert!(stack.process_frame(&rst, 50));

        let mut out = [0u8; 8];
        assert_eq!(stack.try_recv(conn, &mut out, 60), Ok(Some(3)));
        assert_eq!(stack.try_recv(conn, &mut out, 60), Ok(Some(0)));
        assert_eq!(stack.error_for_handle(&handle), None);
    }

    #[test]
    fn closing_frees_unread_data_and_so_does_an_unaccepted_connection() {
        let mut stack = FluxTcpStack::new(config());
        let (_listener, conn, server_next) = establish_passive(&mut stack, 1);
        let data = tcp_test_frame(CLIENT_ISN + 1, server_next, TCP_ACK, &[7; 1000], None);
        assert!(stack.process_frame(&data, 30));
        assert_eq!(stack.mbufs.lock().free_mbufs.len(), 0);
        stack.close(conn, 40);
        assert_eq!(stack.mbufs.lock().free_mbufs.len(), 1);

        let stack = FluxTcpStack::new(config());
        stack.listen(SERVER_PORT, 1).unwrap();
        let syn = tcp_test_frame(CLIENT_ISN, 0, TCP_SYN, &[], Some(1460));
        assert!(stack.process_frame(&syn, 10));
        let syn_ack = stack.pop_pending_tx_frame_for_test().unwrap();
        let server_next = parse_tcp_packet(&syn_ack).unwrap().tcp.seq + 1;
        let data = tcp_test_frame(CLIENT_ISN + 1, server_next, TCP_ACK, &[7; 1000], None);
        assert!(stack.process_frame(&data, 20));
        let rst = tcp_test_frame(CLIENT_ISN + 1001, 0, TCP_RST, &[], None);
        assert!(stack.process_frame(&rst, 30));
        assert!(stack.poll_timers(30 + TCP_CLOSED_REAP_US));
        assert_eq!(stack.mbufs.lock().free_mbufs.len(), 1);
    }

    /// The flags of all frames that wait to be sent.
    fn sent_flags(stack: &FluxTcpStack) -> Vec<u16> {
        core::iter::from_fn(|| stack.pop_pending_tx_frame_for_test())
            .map(|frame| parse_tcp_packet(&frame).unwrap().tcp.flags)
            .collect()
    }

    #[test]
    fn a_closed_connection_does_not_wait_forever_for_the_peer_to_close() {
        let mut stack = FluxTcpStack::new(config());
        let (_listener, conn, server_next) = establish_passive(&mut stack, 1);
        stack.close(conn, 50);
        assert_eq!(sent_flags(&stack), [TCP_FIN | TCP_ACK]);
        let ack = tcp_test_frame(CLIENT_ISN + 1, server_next + 1, TCP_ACK, &[], None);
        assert!(stack.process_frame(&ack, 60));
        assert_eq!(conn_state(&stack, conn), TcpState::FinWait2);
        assert!(!stack.poll_timers(60 + TCP_FIN_WAIT_US - 1));
        assert!(stack.poll_timers(60 + TCP_FIN_WAIT_US));
        assert_eq!(conn_count(&stack), 0);
        assert_eq!(stack.next_timer_deadline_us(), None);

        // A peer that is still there learns it when it sends something.
        let late = tcp_test_frame(CLIENT_ISN + 1, server_next + 1, TCP_ACK, b"x", None);
        assert!(stack.process_frame(&late, 2 * TCP_FIN_WAIT_US));
        assert_eq!(sent_flags(&stack), [TCP_RST]);
    }

    #[test]
    fn receiving_goes_on_after_closing_for_sending() {
        let mut stack = FluxTcpStack::new(config());
        let (_listener, conn, server_next) = establish_passive(&mut stack, 1);
        let handle = stack.conn_handle(conn).expect("connection handle");
        let mut publisher = TestPublisher::default();
        stack.close_sending(&handle, 50);
        stack.close_sending(&handle, 50);
        assert_eq!(sent_flags(&stack), [TCP_FIN | TCP_ACK], "one FIN");
        assert!(stack.ready_state(conn).unwrap().tx, "no reason to wait");
        let closed = Err(NetError::BrokenPipe);
        assert_eq!(stack.try_send(conn, b"x", 60), closed);
        assert_eq!(
            stack
                .try_send_handle_with_publisher(&handle, b"x", 60, &mut publisher)
                .map(SendOutcome::sent),
            closed
        );

        // The peer may take as long as it likes for its answer.
        let ack = tcp_test_frame(CLIENT_ISN + 1, server_next + 1, TCP_ACK, &[], None);
        assert!(stack.process_frame(&ack, 70));
        assert_eq!(conn_state(&stack, conn), TcpState::FinWait2);
        assert_eq!(stack.next_timer_deadline_us(), None);
        let flags = TCP_FIN | TCP_ACK;
        let answer = tcp_test_frame(CLIENT_ISN + 1, server_next + 1, flags, b"late", None);
        assert!(stack.process_frame(&answer, DAY));
        assert_eq!(conn_state(&stack, conn), TcpState::TimeWait);

        assert!(stack.poll_timers(DAY + TCP_TIME_WAIT_US));
        assert_eq!(conn_count(&stack), 0);
        let mut out = [0; 8];
        let mut recv = || stack.try_recv_handle(&handle, &mut out, DAY + 10 * SECOND);
        assert_eq!(recv(), Ok(Some(4)));
        assert_eq!(recv(), Ok(Some(0)));
        let again = stack
            .try_send_handle_with_publisher(&handle, b"x", 2 * DAY, &mut publisher)
            .map(SendOutcome::sent);
        assert_eq!(again, closed);
    }

    #[test]
    fn closing_for_sending_before_closing_changes_nothing_else() {
        let ack_fin = |stack: &FluxTcpStack, server_next: u32, data: &[u8]| {
            let ack = tcp_test_frame(CLIENT_ISN + 1, server_next + 1, TCP_ACK, data, None);
            assert!(stack.process_frame(&ack, 60));
        };

        let mut stack = FluxTcpStack::new(config());
        let (_listener, conn, server_next) = establish_passive(&mut stack, 1);
        stack.close_sending(&stack.conn_handle(conn).unwrap(), 50);
        ack_fin(&stack, server_next, &[]);
        stack.close(conn, 70);
        assert_eq!(sent_flags(&stack), [TCP_FIN | TCP_ACK]);
        assert!(stack.poll_timers(70 + TCP_FIN_WAIT_US));
        assert_eq!(conn_count(&stack), 0, "it does not wait forever");

        let mut stack = FluxTcpStack::new(config());
        let (_listener, conn, server_next) = establish_passive(&mut stack, 1);
        stack.close_sending(&stack.conn_handle(conn).unwrap(), 50);
        ack_fin(&stack, server_next, b"unread");
        stack.clear_pending_tx_for_test();
        stack.close(conn, 70);
        assert_eq!(sent_flags(&stack), [TCP_RST | TCP_ACK]);
    }

    #[test]
    fn closing_for_sending_waits_for_a_send_in_another_thread() {
        let mut stack = FluxTcpStack::new(config());
        let (_listener, conn, server_next) = establish_passive(&mut stack, 1);
        let handle = stack.conn_handle(conn).expect("connection handle");
        set_conn_tx_exclusive(&stack, conn, true);
        stack.close_sending(&handle, 50);
        assert_eq!(sent_flags(&stack), []);
        assert_eq!(stack.try_send(conn, b"x", 60), Err(NetError::BrokenPipe));

        stack.finish_tx_exclusive_locked(&mut handle.inner.lock(), 70);
        assert_eq!(sent_flags(&stack), [TCP_FIN | TCP_ACK]);
        let data = tcp_test_frame(CLIENT_ISN + 1, server_next + 1, TCP_ACK, b"data", None);
        assert!(stack.process_frame(&data, 80));
        assert_eq!(stack.try_recv(conn, &mut [0; 8], 90), Ok(Some(4)));
    }

    #[test]
    fn peeking_leaves_the_data() {
        let mut stack = FluxTcpStack::new(config());
        let (_listener, conn, server_next) = establish_passive(&mut stack, 1);
        let handle = stack.conn_handle(conn).expect("connection handle");
        let mut out = [0; 8];
        assert_eq!(stack.try_peek_handle(&handle, &mut out), Ok(None));
        for (seq, data) in [(1, b"abc"), (4, b"def")] {
            let frame = tcp_test_frame(CLIENT_ISN + seq, server_next, TCP_ACK, data, None);
            assert!(stack.process_frame(&frame, 30));
        }

        assert_eq!(stack.try_recv(conn, &mut [0; 1], 40), Ok(Some(1)));
        for _ in 0..2 {
            assert_eq!(stack.try_peek_handle(&handle, &mut out), Ok(Some(5)));
            assert_eq!(&out[..5], b"bcdef");
        }
        assert_eq!(stack.try_peek_handle(&handle, &mut out[..3]), Ok(Some(3)));
        assert_eq!(stack.try_recv(conn, &mut out, 40), Ok(Some(5)));
        stack.close_receiving(&handle);
        assert_eq!(stack.try_peek_handle(&handle, &mut out), Ok(Some(0)));
    }

    #[test]
    fn a_closed_connection_gives_up_earlier_on_a_peer_that_vanished() {
        let mut stack = FluxTcpStack::new(config());
        let (_listener, conn, _) = establish_passive(&mut stack, 1);
        stack.close(conn, 50);
        run_timers(&stack, TCP_CLOSED_RETRY_TIMEOUT_US + SECOND);
        assert_eq!(conn_count(&stack), 0);
    }

    #[test]
    fn data_that_nobody_reads_is_answered_with_a_reset() {
        // It arrives before the program closes the connection.
        let mut stack = FluxTcpStack::new(config());
        let (_listener, conn, server_next) = establish_passive(&mut stack, 1);
        let data = tcp_test_frame(CLIENT_ISN + 1, server_next, TCP_ACK, b"unread", None);
        assert!(stack.process_frame(&data, 30));
        stack.close(conn, 40);
        assert_eq!(sent_flags(&stack), [TCP_RST | TCP_ACK]);
        run_timers(&stack, DAY);
        assert_eq!(conn_count(&stack), 0);

        // It arrives afterwards.
        let mut stack = FluxTcpStack::new(config());
        let (_listener, conn, server_next) = establish_passive(&mut stack, 1);
        stack.close(conn, 40);
        assert_eq!(sent_flags(&stack), [TCP_FIN | TCP_ACK]);
        let data = tcp_test_frame(CLIENT_ISN + 1, server_next, TCP_ACK, b"late", None);
        assert!(stack.process_frame(&data, 50));
        assert_eq!(sent_flags(&stack), [TCP_RST | TCP_ACK]);
        run_timers(&stack, DAY);
        assert_eq!(conn_count(&stack), 0);

        // An old packet that arrives again is no new data.
        let mut stack = FluxTcpStack::new(config());
        let (_listener, conn, server_next) = establish_passive(&mut stack, 1);
        let data = tcp_test_frame(CLIENT_ISN + 1, server_next, TCP_ACK, b"read", None);
        assert!(stack.process_frame(&data, 30));
        assert_eq!(stack.try_recv(conn, &mut [0; 8], 40), Ok(Some(4)));
        stack.close(conn, 50);
        assert!(stack.process_frame(&data, 60));
        assert_eq!(conn_state(&stack, conn), TcpState::FinWait1);
    }

    #[test]
    fn closing_during_connect_sends_nothing() {
        let stack = FluxTcpStack::new(config());
        assert!(stack.process_frame(&arp_reply(), 5));
        let conn = stack.connect(REMOTE_IP, 80, CLIENT_PORT, 10).unwrap();
        assert_eq!(sent_flags(&stack), [TCP_SYN]);
        stack.close(conn, 20);
        assert_eq!(run_timers(&stack, DAY), []);
        assert_eq!(conn_count(&stack), 0);
    }

    #[test]
    fn closing_a_listener_resets_what_nobody_accepted() {
        let stack = FluxTcpStack::new(config());
        let listener = stack.listen(SERVER_PORT, 1).unwrap();
        let syn = tcp_test_frame(CLIENT_ISN, 0, TCP_SYN, &[], Some(1460));
        let handshake = |now_us| {
            assert!(stack.process_frame(&syn, now_us));
            let syn_ack = stack.pop_pending_tx_frame_for_test().unwrap();
            let server_next = parse_tcp_packet(&syn_ack).unwrap().tcp.seq + 1;
            tcp_test_frame(CLIENT_ISN + 1, server_next, TCP_ACK, &[], None)
        };
        let ack = handshake(10);
        assert!(stack.process_frame(&ack, 20));
        stack.close_listener(listener, 30).unwrap();
        assert_eq!(sent_flags(&stack), [TCP_RST | TCP_ACK]);
        run_timers(&stack, DAY);
        assert_eq!(conn_count(&stack), 0);

        // The handshake ends after the listener is closed.
        let listener = stack.listen(SERVER_PORT, 1).unwrap();
        let ack = handshake(DAY);
        stack.close_listener(listener, DAY).unwrap();
        assert!(stack.process_frame(&ack, DAY));
        assert_eq!(sent_flags(&stack), [TCP_RST | TCP_ACK]);
        run_timers(&stack, 2 * DAY);
        assert_eq!(conn_count(&stack), 0);
    }

    #[test]
    fn closing_everything_waits_until_the_peer_has_it() {
        let mut stack = FluxTcpStack::new(config());
        let (_listener, conn, server_next) = establish_passive(&mut stack, 1);
        assert!(stack.everything_is_delivered());
        assert_eq!(stack.try_send(conn, b"the end", 30), Ok(Some(7)));
        stack.close_all(40);
        assert_eq!(conn_state(&stack, conn), TcpState::FinWait1);
        assert!(!stack.everything_is_delivered(), "frames wait to be sent");
        stack.clear_pending_tx_for_test();
        assert!(
            !stack.everything_is_delivered(),
            "the peer has not answered"
        );

        let ack_data = tcp_test_frame(CLIENT_ISN + 1, server_next + 7, TCP_ACK, &[], None);
        assert!(stack.process_frame(&ack_data, 50));
        assert!(!stack.everything_is_delivered(), "the end is not confirmed");
        let ack_end = tcp_test_frame(CLIENT_ISN + 1, server_next + 8, TCP_ACK, &[], None);
        assert!(stack.process_frame(&ack_end, 60));
        assert_eq!(conn_state(&stack, conn), TcpState::FinWait2);
        assert!(stack.everything_is_delivered());

        // Nobody can connect any more.
        let syn = from_client_port(
            tcp_test_frame(CLIENT_ISN, 0, TCP_SYN, &[], Some(1460)),
            CLIENT_PORT + 1,
        );
        stack.process_frame(&syn, 70);
        assert_eq!(conn_count(&stack), 1);
    }

    #[test]
    fn closing_everything_resets_what_nobody_accepted() {
        let stack = FluxTcpStack::new(config());
        stack.listen(SERVER_PORT, 1).unwrap();
        let syn = tcp_test_frame(CLIENT_ISN, 0, TCP_SYN, &[], Some(1460));
        assert!(stack.process_frame(&syn, 10));
        let syn_ack = stack.pop_pending_tx_frame_for_test().unwrap();
        let server_next = parse_tcp_packet(&syn_ack).unwrap().tcp.seq + 1;
        let ack = tcp_test_frame(CLIENT_ISN + 1, server_next, TCP_ACK, &[], None);
        assert!(stack.process_frame(&ack, 20));
        stack.close_all(30);
        assert_eq!(sent_flags(&stack), [TCP_RST | TCP_ACK]);
        assert!(stack.everything_is_delivered());
    }

    #[test]
    fn a_refused_connection_says_so() {
        let stack = FluxTcpStack::new(config());
        assert!(stack.process_frame(&arp_reply(), 5));
        let conn = stack
            .connect(REMOTE_IP, CLIENT_PORT, SERVER_PORT, 10)
            .unwrap();
        let handle = stack.conn_handle(conn).unwrap();
        let syn = stack.pop_pending_tx_frame_for_test().expect("SYN emitted");
        let iss = parse_tcp_packet(&syn).unwrap().tcp.seq;
        assert_eq!(stack.error_for_handle(&handle), None);
        let rst = tcp_test_frame(0, iss + 1, TCP_RST | TCP_ACK, &[], None);
        assert!(stack.process_frame(&rst, 20));
        assert!(stack.ready_state(conn).unwrap().closed);
        assert_eq!(
            stack.error_for_handle(&handle),
            Some(NetError::ConnectionRefused)
        );
    }

    #[test]
    fn simultaneous_fin_enters_closing_then_time_wait() {
        let mut stack = FluxTcpStack::new(config());
        let (_listener, conn, server_next) = establish_passive(&mut stack, 1);
        assert_eq!(stack.close(conn, 50).unwrap().local_port, SERVER_PORT);
        assert_eq!(conn_state(&stack, conn), TcpState::FinWait1);
        stack.clear_pending_tx_for_test();

        let fin = tcp_test_frame(CLIENT_ISN + 1, server_next, TCP_ACK | TCP_FIN, &[], None);
        assert!(stack.process_frame(&fin, 60));
        assert_eq!(conn_state(&stack, conn), TcpState::Closing);

        let ack = tcp_test_frame(CLIENT_ISN + 2, server_next + 1, TCP_ACK, &[], None);
        assert!(stack.process_frame(&ack, 70));
        assert_eq!(conn_state(&stack, conn), TcpState::TimeWait);
        assert_eq!(stack.next_timer_delay_us(70), Some(TCP_TIME_WAIT_US));
        assert!(stack.poll_timers(70 + TCP_TIME_WAIT_US));
        assert_eq!(conn_count(&stack), 0);
        assert_eq!(stack.next_timer_delay_us(70 + TCP_TIME_WAIT_US), None);
    }

    fn from_client_port(mut frame: Vec<u8>, port: u16) -> Vec<u8> {
        let tcp = ETH_HEADER_LEN + IPV4_HEADER_LEN;
        write_u16(&mut frame[tcp..tcp + 2], port);
        write_u16(&mut frame[tcp + 16..tcp + 18], 0);
        let sum = tcp_checksum(REMOTE_IP, LOCAL_IP, &frame[tcp..]);
        write_u16(&mut frame[tcp + 16..tcp + 18], sum);
        frame
    }

    fn assert_timer_queue_matches_a_full_scan(stack: &FluxTcpStack) {
        let maps = stack.maps.lock();
        let expected = maps
            .conns
            .iter()
            .map(|(&id, conn)| (conn_next_timer_deadline_us(&conn.lock()), id))
            .filter(|&(deadline, _)| deadline != 0)
            .collect::<BTreeSet<_>>();
        assert_eq!(stack.timers.lock().deadlines, expected);
    }

    #[test]
    fn canceling_the_earliest_timer_uncovers_the_next_one() {
        let stack = FluxTcpStack::new(config());
        stack.listen(SERVER_PORT, 2).unwrap();
        let connect = |port| {
            let syn = tcp_test_frame(CLIENT_ISN, 0, TCP_SYN, &[], Some(1460));
            assert!(stack.process_frame(&from_client_port(syn, port), 10));
            let syn_ack = stack.pop_pending_tx_frame_for_test().expect("SYN/ACK");
            let next = parse_tcp_packet(&syn_ack).unwrap().tcp.seq + 1;
            let ack = tcp_test_frame(CLIENT_ISN + 1, next, TCP_ACK, &[], None);
            assert!(stack.process_frame(&from_client_port(ack, port), 20));
            next
        };
        let first = connect(CLIENT_PORT);
        let second = connect(CLIENT_PORT + 1);
        assert_eq!(stack.next_timer_deadline_us(), None);

        let request = |port, next, seq, now_us| {
            let data = tcp_test_frame(seq, next, TCP_ACK | TCP_PSH, b"x", None);
            assert!(stack.process_frame(&from_client_port(data, port), now_us));
        };
        request(CLIENT_PORT, first, CLIENT_ISN + 1, 100);
        request(CLIENT_PORT + 1, second, CLIENT_ISN + 1, 200);
        assert_eq!(stack.next_timer_deadline_us(), Some(100 + TCP_ACK_DELAY_US));

        // The second segment is acknowledged at once, which cancels the timer.
        request(CLIENT_PORT, first, CLIENT_ISN + 2, 300);
        assert_eq!(stack.next_timer_deadline_us(), Some(200 + TCP_ACK_DELAY_US));
        stack.clear_pending_tx_for_test();
        assert!(!stack.poll_timers(200 + TCP_ACK_DELAY_US - 1));
        assert!(stack.poll_timers(200 + TCP_ACK_DELAY_US));
        assert!(stack.pop_pending_tx_frame_for_test().is_some());
        assert_eq!(stack.next_timer_deadline_us(), None);
    }

    #[test]
    fn a_removed_connection_leaves_no_timer_while_a_handle_remains() {
        let mut stack = FluxTcpStack::new(config());
        let (_listener, conn, _server_next) = establish_passive(&mut stack, 1);
        let handle = stack.conn_handle(conn).expect("connection handle");
        let rst = tcp_test_frame(CLIENT_ISN + 1, 0, TCP_RST, &[], None);
        assert!(stack.process_frame(&rst, 50));
        assert!(stack.poll_timers(50 + TCP_CLOSED_REAP_US));
        assert_eq!(conn_count(&stack), 0);
        assert_eq!(stack.next_timer_deadline_us(), None);

        stack.close_handle(&handle, 60 + TCP_CLOSED_REAP_US);
        assert_eq!(stack.next_timer_deadline_us(), None);
    }

    #[test]
    fn closing_an_unresolved_connect_leaves_no_overdue_timer() {
        let stack = FluxTcpStack::new(config());
        let conn = stack
            .connect(REMOTE_IP, SERVER_PORT, CLIENT_PORT, 10)
            .unwrap();
        stack.close(conn, 20);
        let mut now_us = 20;
        for _ in 0..5 {
            now_us += TCP_RETRANSMIT_US;
            stack.poll_timers(now_us);
            let next = stack.next_timer_deadline_us();
            assert!(next.is_none_or(|next| next > now_us));
        }
        assert_eq!(stack.next_timer_deadline_us(), None);
        assert_eq!(conn_count(&stack), 0);
    }

    #[test]
    fn the_timer_queue_matches_a_full_scan_after_any_sequence() {
        for seed in 1..=20u64 {
            let mut state = seed;
            let mut random = |bound: u64| {
                state = state
                    .wrapping_mul(6_364_136_223_846_793_005)
                    .wrapping_add(1_442_695_040_888_963_407);
                (state >> 33) % bound
            };
            let stack = FluxTcpStack::new(config());
            let listener = stack.listen(SERVER_PORT, 32).unwrap();
            let mut handles: Vec<TcpConnHandle> = Vec::new();
            let mut now_us = 10;
            let mut removed = 0;
            for _ in 0..3_000 {
                let port = CLIENT_PORT + random(16) as u16;
                let conn_id = stack.conn_id_for_flow(&FlowKey {
                    local_port: SERVER_PORT,
                    remote_ip: REMOTE_IP,
                    remote_port: port,
                });
                // What the client would send next on this connection.
                let (seq, ack) = conn_id.map_or((CLIENT_ISN, 0), |id| {
                    let conn = stack.conn_ref(id).unwrap();
                    let conn = conn.lock();
                    (conn.rcv_nxt, conn.snd_nxt)
                });
                let receive = |flags, payload: &[u8], window| {
                    let frame =
                        tcp_test_frame_with_options(seq, ack, flags, payload, None, None, window);
                    stack.process_frame(&from_client_port(frame, port), now_us);
                };
                let handle = (!handles.is_empty())
                    .then(|| handles[random(handles.len() as u64) as usize].clone());
                match random(12) {
                    0 | 1 if conn_id.is_none() => receive(TCP_SYN, &[], u16::MAX),
                    0..=2 => receive(TCP_ACK, &[], u16::MAX),
                    3 | 4 => receive(TCP_ACK | TCP_PSH, b"request", u16::MAX),
                    5 => receive(TCP_ACK, &[], 0),
                    6 if random(4) == 0 => receive(TCP_ACK | TCP_FIN, &[], u16::MAX),
                    6 if random(4) == 0 => receive(TCP_RST, &[], 0),
                    7 => {
                        if let Some((_, handle)) = stack.try_accept(listener).unwrap() {
                            handles.push(handle);
                        }
                    }
                    8 => {
                        if let Some(handle) = handle {
                            let mut publisher = TestPublisher::default();
                            let _ = stack.try_send_handle_with_publisher(
                                &handle,
                                b"response",
                                now_us,
                                &mut publisher,
                            );
                        }
                    }
                    9 => {
                        if let Some(handle) = handle {
                            let _ = stack.try_recv_handle(&handle, &mut [0; 16], now_us);
                        }
                    }
                    10 if random(4) == 0 => {
                        if let Some(handle) = handle {
                            stack.close_handle(&handle, now_us);
                        }
                    }
                    _ => {
                        now_us += random(100_000);
                        let before = conn_count(&stack);
                        stack.poll_timers(now_us);
                        removed += before - conn_count(&stack);
                        assert!(
                            stack
                                .next_timer_deadline_us()
                                .is_none_or(|due| due > now_us)
                        );
                    }
                }
                stack.clear_pending_tx_for_test();
                assert_timer_queue_matches_a_full_scan(&stack);
            }
            assert!(removed > 0, "seed {seed} removed no connection");
        }
    }

    #[test]
    fn active_connect_resolves_arp_before_emitting_syn() {
        let stack = FluxTcpStack::new(config());
        let conn = stack
            .connect(REMOTE_IP, SERVER_PORT, CLIENT_PORT, 10)
            .unwrap();
        let arp = stack
            .pop_pending_tx_frame_for_test()
            .expect("ARP request emitted");
        assert_eq!(read_u16(&arp[12..14]), ETH_TYPE_ARP);
        assert!(!stack.ready_state(conn).unwrap().connect);

        assert!(stack.process_frame(&arp_reply(), 20));
        let syn = stack
            .pop_pending_tx_frame_for_test()
            .expect("SYN emitted after ARP");
        let syn_view = parse_tcp_packet(&syn).expect("parse SYN");
        assert_eq!(syn_view.tcp.flags & (TCP_SYN | TCP_ACK), TCP_SYN);
    }

    /// Takes all frames that wait to be sent, and returns what the ARP requests ask for.
    fn take_arp_targets(stack: &FluxTcpStack) -> Vec<u32> {
        let mut targets = Vec::new();
        while let Some(frame) = stack.pop_pending_tx_frame_for_test() {
            let arp = parse_arp(&frame).expect("only ARP requests are sent");
            assert_eq!(arp.operation, ARP_OP_REQUEST);
            targets.push(arp.target_ip);
        }
        targets
    }

    #[test]
    fn connections_to_one_machine_share_the_arp_requests() {
        const OTHER_IP: u32 = REMOTE_IP + 7;
        let stack = FluxTcpStack::new(config());
        let connect = |ip, index: u16, now_us| {
            stack
                .connect(ip, SERVER_PORT, CLIENT_PORT + index, now_us)
                .unwrap()
        };
        // They start at different times, but before the first request is repeated.
        for index in 0..100 {
            connect(REMOTE_IP, index, 10 + 1000 * index as u64);
        }
        connect(OTHER_IP, 0, 10);
        assert_eq!(take_arp_targets(&stack), [REMOTE_IP, OTHER_IP]);

        // Each address is asked for again on time, and only once.
        for round in 1..=3 {
            let due = 10 + round * ARP_RETRY_US;
            assert_eq!(stack.next_timer_deadline_us(), Some(due));
            assert!(stack.poll_timers(due));
            let mut targets = take_arp_targets(&stack);
            targets.sort();
            assert_eq!(targets, [REMOTE_IP, OTHER_IP], "round {round}");
        }

        // One answer is enough for all connections to this machine.
        assert!(stack.process_frame(&arp_reply(), 700_000));
        let mut syns = BTreeSet::new();
        while let Some(frame) = stack.pop_pending_tx_frame_for_test() {
            let syn = parse_tcp_packet(&frame).expect("only SYNs are sent");
            assert_eq!(syn.tcp.flags & (TCP_SYN | TCP_ACK), TCP_SYN);
            assert_eq!(syn.ip.dst, REMOTE_IP);
            assert!(syns.insert(syn.tcp.src_port), "a second SYN");
        }
        assert_eq!(syns.len(), 100);
    }

    #[test]
    fn connections_that_share_arp_requests_give_up_on_their_own() {
        let stack = FluxTcpStack::new(config());
        let starts = [10, 150_010, 1_000_010];
        let handles = starts.map(|start| {
            while let Some(now_us) = stack.next_timer_deadline_us()
                && now_us <= start
            {
                assert!(stack.poll_timers(now_us));
            }
            let port = CLIENT_PORT + (start / 10_000) as u16;
            let conn = stack.connect(REMOTE_IP, SERVER_PORT, port, start).unwrap();
            stack.conn_handle(conn).unwrap()
        });
        for (start, handle) in starts.into_iter().zip(handles) {
            let end = start + ARP_TIMEOUT_US;
            run_timers(&stack, end - 1);
            assert_eq!(stack.error_for_handle(&handle), None);
            run_timers(&stack, end);
            let error = stack.error_for_handle(&handle);
            assert_eq!(error, Some(NetError::HostUnreachable));
        }
        run_timers(&stack, DAY);
        assert_eq!(conn_count(&stack), 0);
    }

    #[test]
    fn a_waiting_connection_uses_an_address_learned_from_another_packet() {
        let stack = FluxTcpStack::new(config());
        stack
            .connect(REMOTE_IP, SERVER_PORT, CLIENT_PORT, 10)
            .unwrap();
        assert_eq!(take_arp_targets(&stack), [REMOTE_IP]);
        // The machine asks for our address, which also tells us its own.
        let mut request = arp_reply();
        write_u16(&mut request[20..22], ARP_OP_REQUEST);
        assert!(stack.process_frame(&request, 20));
        stack.clear_pending_tx_for_test();

        assert!(stack.poll_timers(10 + ARP_RETRY_US));
        let frame = stack.pop_pending_tx_frame_for_test().expect("SYN sent");
        let syn = parse_tcp_packet(&frame).expect("parse SYN");
        assert_eq!(syn.tcp.flags & (TCP_SYN | TCP_ACK), TCP_SYN);
        assert!(stack.pop_pending_tx_frame_for_test().is_none());
    }

    #[test]
    fn old_arp_requests_are_forgotten() {
        let stack = FluxTcpStack::new(config());
        let connect = |ip, now_us| stack.connect(ip, SERVER_PORT, CLIENT_PORT, now_us).unwrap();
        connect(REMOTE_IP, 10);
        assert_eq!(stack.arp.lock().asked.len(), 1);
        assert!(stack.process_frame(&arp_reply(), 20));
        assert!(stack.arp.lock().asked.is_empty());

        // Each connection goes to another address that nobody has.
        for index in 1..=100 {
            connect(REMOTE_IP + index, 20 + index as u64 * ARP_RETRY_US / 10);
        }
        assert!(stack.arp.lock().asked.len() <= 20);
    }

    #[test]
    fn connecting_outside_the_subnet_goes_through_the_gateway() {
        const OUTSIDE_IP: u32 = 0xc000_0201; // 192.0.2.1
        let stack = FluxTcpStack::new(StackConfig {
            // The machine that answers `arp_reply`.
            gateway: REMOTE_IP,
            ..config()
        });
        let expect_syn = || {
            let frame = stack.pop_pending_tx_frame_for_test().expect("SYN sent");
            let syn = parse_tcp_packet(&frame).expect("parse SYN");
            assert_eq!(syn.tcp.flags & (TCP_SYN | TCP_ACK), TCP_SYN);
            assert_eq!(syn.ip.dst, OUTSIDE_IP);
            assert_eq!(frame[..6], REMOTE_MAC);
        };

        stack
            .connect(OUTSIDE_IP, SERVER_PORT, CLIENT_PORT, 10)
            .unwrap();
        let request = stack
            .pop_pending_tx_frame_for_test()
            .expect("ARP request sent");
        assert_eq!(parse_arp(&request).unwrap().target_ip, REMOTE_IP);
        assert!(stack.process_frame(&arp_reply(), 20));
        expect_syn();

        // The gateway is known now, so the next connection does not ask again.
        stack
            .connect(OUTSIDE_IP, SERVER_PORT, CLIENT_PORT + 1, 30)
            .unwrap();
        expect_syn();
    }

    #[test]
    fn active_connect_retransmits_plain_syn_before_synack() {
        let stack = FluxTcpStack::new(config());
        let conn = stack
            .connect(REMOTE_IP, CLIENT_PORT, SERVER_PORT, 10)
            .unwrap();
        let _arp = stack
            .pop_pending_tx_frame_for_test()
            .expect("ARP request emitted");
        assert!(stack.process_frame(&arp_reply(), 20));
        let syn = stack
            .pop_pending_tx_frame_for_test()
            .expect("SYN emitted after ARP");
        let syn_view = parse_tcp_packet(&syn).expect("parse SYN");
        assert_eq!(syn_view.tcp.flags & (TCP_SYN | TCP_ACK), TCP_SYN);
        assert_eq!(syn_view.tcp.ack, 0);
        assert_eq!(syn_view.tcp.dst_port, CLIENT_PORT);

        assert!(stack.poll_timers(20 + TCP_RETRANSMIT_US));
        let retransmit = stack
            .pop_pending_tx_frame_for_test()
            .expect("SYN retransmit emitted");
        let retransmit_view = parse_tcp_packet(&retransmit).expect("parse SYN retransmit");
        assert_eq!(retransmit_view.tcp.flags & (TCP_SYN | TCP_ACK), TCP_SYN);
        assert_eq!(retransmit_view.tcp.seq, syn_view.tcp.seq);
        assert_eq!(retransmit_view.tcp.ack, 0);

        let syn_ack = tcp_test_frame(
            CLIENT_ISN,
            syn_view.tcp.seq.wrapping_add(1),
            TCP_SYN | TCP_ACK,
            &[],
            Some(1460),
        );
        assert!(stack.process_frame(&syn_ack, 20 + TCP_RETRANSMIT_US + 1));
        assert_eq!(conn_state(&stack, conn), TcpState::Established);
    }

    #[test]
    fn send_uses_bounded_packet_segments_and_releases_on_ack() {
        let mut stack = FluxTcpStack::new(config());
        let (_listener, conn, server_next) = establish_passive(&mut stack, 1);
        let payload = [0x5au8; 4096];
        let written = stack.try_send(conn, &payload, 50).unwrap().unwrap();
        assert_eq!(written, payload.len());
        assert!(stack.pending_tx());
        assert_eq!(conn_tx_inflight_bytes(&stack, conn), payload.len());

        let ack = tcp_test_frame(
            CLIENT_ISN + 1,
            server_next + payload.len() as u32,
            TCP_ACK,
            &[],
            None,
        );
        assert!(stack.process_frame(&ack, 60));
        assert_eq!(conn_tx_inflight_bytes(&stack, conn), 0);
        let first = stack
            .pop_pending_tx_frame_for_test()
            .expect("pending data frame survives ACK");
        let view = parse_tcp_packet(&first).expect("parse pending data");
        assert!(view.payload_len > 0);
        assert_eq!(
            &first[view.payload_offset..view.payload_offset + view.payload_len],
            &payload[..view.payload_len]
        );
    }

    #[test]
    fn data_that_is_sent_again_brings_a_smaller_window() {
        let mut stack = FluxTcpStack::new(config());
        let (_listener, conn, server_next) = establish_passive(&mut stack, 1);
        assert_eq!(stack.try_send(conn, &[1; 2000], 50), Ok(Some(2000)));
        let from_peer = |seq, ack, window| {
            tcp_test_frame_with_options(seq, ack, TCP_ACK, &[2; 100], None, None, window)
        };

        // The first of two segments is lost, and comes after the second.
        let second = from_peer(CLIENT_ISN + 101, server_next, 4000);
        assert!(stack.process_frame(&second, 60));
        let first = from_peer(CLIENT_ISN + 1, server_next + 2000, 500);
        assert!(stack.process_frame(&first, 70));

        assert_eq!(conn_remote_window(&stack, conn), 500);
        assert_eq!(stack.try_send(conn, &[1; 2000], 80), Ok(Some(500)));
    }

    #[test]
    fn send_budget_tracks_window_without_extra_batch_cap() {
        let mut stack = FluxTcpStack::new(config());
        let (_listener, conn, _server_next) = establish_passive(&mut stack, 1);
        {
            let maps = stack.maps.lock();
            let mut conn_state = maps.conns.get(&conn).unwrap().lock();
            conn_state.remote_window = TCP_MAX_TX_INFLIGHT;
        }

        let payload = vec![0x42; 96 * 1024];
        let written = stack.try_send(conn, &payload, 50).unwrap().unwrap();
        assert_eq!(written, payload.len());
        assert_eq!(conn_tx_inflight_bytes(&stack, conn), payload.len());

        let mut frame_count = 0usize;
        let mut payload_bytes = 0usize;
        while let Some(frame) = stack.pop_pending_tx_frame_for_test() {
            let view = parse_tcp_packet(&frame).expect("parse pending TX frame");
            frame_count += 1;
            payload_bytes += view.payload_len;
        }
        assert_eq!(payload_bytes, payload.len());
        assert!(frame_count > 32);
    }

    #[test]
    fn retained_send_budget_crosses_exclusive_prepare_batch_boundary() {
        let mut stack = FluxTcpStack::new(config());
        let (_listener, conn, _server_next) = establish_passive(&mut stack, 1);
        {
            let maps = stack.maps.lock();
            let mut conn_state = maps.conns.get(&conn).unwrap().lock();
            conn_state.remote_window = TCP_MAX_TX_INFLIGHT;
        }

        let payload = vec![0x42; 96 * 1024];
        let handle = stack.conn_handle(conn).expect("connection handle");
        let mut publisher = PreparedTestPublisher::default();
        let written = stack
            .try_send_handle_with_publisher(&handle, &payload, 50, &mut publisher)
            .unwrap()
            .sent()
            .unwrap();
        assert_eq!(written, payload.len());
        assert_eq!(conn_tx_inflight_bytes(&stack, conn), payload.len());
        assert!(
            publisher.frames.len() > TCP_TX_EXCLUSIVE_PREPARE_BATCH,
            "retained exclusive send must not stop after one prepare batch"
        );
        assert!(
            publisher.commit_batches > 1,
            "large retained sends should loop over multiple commit batches"
        );
        assert_eq!(
            publisher.max_batch_commits, TCP_TX_EXCLUSIVE_PREPARE_BATCH,
            "retained exclusive sends should fill the bounded guest prepared commit window"
        );

        let mut payload_bytes = 0usize;
        for frame in &publisher.frames {
            let view = parse_tcp_packet(frame).expect("parse retained TX frame");
            payload_bytes += view.payload_len;
        }
        assert_eq!(payload_bytes, payload.len());
    }

    #[test]
    fn flush_tx_batches_host_released_control_frames() {
        let mut stack = FluxTcpStack::new(config());
        let (_listener, conn, _server_next) = establish_passive(&mut stack, 1);
        stack.clear_pending_tx_for_test();

        {
            let maps = stack.maps.lock();
            let conn_state = maps.conns.get(&conn).unwrap().lock();
            stack.queue_tcp_frame(
                &conn_state,
                conn_state.snd_nxt,
                conn_state.rcv_nxt,
                TCP_ACK,
                &[],
            );
            stack.queue_tcp_frame(
                &conn_state,
                conn_state.snd_nxt,
                conn_state.rcv_nxt,
                TCP_ACK,
                &[],
            );
        }

        let mut publisher = PreparedTestPublisher::default();
        assert!(stack.flush_tx(&mut publisher));
        assert_eq!(publisher.host_released_frames.len(), 2);
        assert_eq!(publisher.commit_batches, 1);
        assert_eq!(publisher.finished_batches, 1);
        assert!(publisher.frames.is_empty());

        for frame in &publisher.host_released_frames {
            let view = parse_tcp_packet(frame).expect("parse batched control frame");
            assert_eq!(view.payload_len, 0);
            assert_eq!(view.tcp.flags & TCP_ACK, TCP_ACK);
        }
    }

    #[test]
    fn tx_exclusive_ack_defers_unacked_reclaim_until_finish() {
        let mut stack = FluxTcpStack::new(config());
        let (_listener, conn, server_next) = establish_passive(&mut stack, 1);
        let payload = [0x5au8; 512];
        assert_eq!(
            stack.try_send(conn, &payload, 50).unwrap().unwrap(),
            payload.len()
        );
        assert_eq!(conn_unacked_len(&stack, conn), 1);

        set_conn_tx_exclusive(&stack, conn, true);
        let ack = tcp_test_frame(
            CLIENT_ISN + 1,
            server_next + payload.len() as u32,
            TCP_ACK,
            &[],
            None,
        );
        assert!(stack.process_frame(&ack, 60));

        assert_eq!(conn_tx_inflight_bytes(&stack, conn), 0);
        assert_eq!(
            conn_unacked_len(&stack, conn),
            1,
            "ACK processing must not mutate the TX queue while tx_exclusive is set"
        );

        finish_conn_tx_exclusive(&stack, conn, 61);
        assert_eq!(conn_unacked_len(&stack, conn), 0);
    }

    #[test]
    fn tx_exclusive_fast_retransmit_defers_until_finish() {
        let mut stack = FluxTcpStack::new(config());
        let (_listener, conn, server_next) = establish_passive(&mut stack, 1);
        let payload = [0x6bu8; 256];
        assert_eq!(
            stack.try_send(conn, &payload, 50).unwrap().unwrap(),
            payload.len()
        );
        stack.clear_pending_tx_for_test();
        set_conn_tx_exclusive(&stack, conn, true);

        let dup_ack = tcp_test_frame(CLIENT_ISN + 1, server_next, TCP_ACK, &[], None);
        assert!(stack.process_frame(&dup_ack, 60));
        assert!(stack.process_frame(&dup_ack, 61));
        assert!(stack.process_frame(&dup_ack, 62));

        assert!(conn_deferred_fast_retransmit(&stack, conn));
        assert!(
            stack.pop_pending_tx_frame_for_test().is_none(),
            "fast retransmit must not publish while tx_exclusive is set"
        );

        finish_conn_tx_exclusive(&stack, conn, 63);
        let retransmit = stack
            .pop_pending_tx_frame_for_test()
            .expect("deferred fast retransmit emitted at finish");
        let view = parse_tcp_packet(&retransmit).expect("parse retransmit");
        assert_eq!(view.tcp.seq, server_next);
        assert_eq!(view.payload_len, payload.len());
        assert_eq!(
            &retransmit[view.payload_offset..view.payload_offset + view.payload_len],
            &payload[..]
        );
    }

    #[test]
    fn tx_exclusive_timer_retransmit_is_skipped_until_finish() {
        let mut stack = FluxTcpStack::new(config());
        let (_listener, conn, server_next) = establish_passive(&mut stack, 1);
        let payload = [0x7cu8; 128];
        assert_eq!(
            stack.try_send(conn, &payload, 50).unwrap().unwrap(),
            payload.len()
        );
        stack.clear_pending_tx_for_test();
        set_conn_tx_exclusive(&stack, conn, true);

        assert!(!stack.poll_timers(50 + TCP_RETRANSMIT_US));
        assert!(
            stack.pop_pending_tx_frame_for_test().is_none(),
            "timer retransmit must not publish while tx_exclusive is set"
        );

        finish_conn_tx_exclusive(&stack, conn, 50 + TCP_RETRANSMIT_US + 1);
        assert!(stack.poll_timers(50 + TCP_RETRANSMIT_US + 2));
        let retransmit = stack
            .pop_pending_tx_frame_for_test()
            .expect("timer retransmit emitted after finish");
        let view = parse_tcp_packet(&retransmit).expect("parse retransmit");
        assert_eq!(view.tcp.seq, server_next);
        assert_eq!(view.payload_len, payload.len());
    }

    #[test]
    fn flush_tx_busy_preserves_pending_order() {
        let mut stack = FluxTcpStack::new(config());
        let (_listener, conn, _server_next) = establish_passive(&mut stack, 1);
        stack.clear_pending_tx_for_test();

        let first_payload = b"first";
        let second_payload = b"second";
        assert_eq!(
            stack.try_send(conn, first_payload, 50).unwrap().unwrap(),
            first_payload.len()
        );
        assert_eq!(
            stack.try_send(conn, second_payload, 51).unwrap().unwrap(),
            second_payload.len()
        );

        let mut busy = TestPublisher::busy_once();
        assert!(!stack.flush_tx(&mut busy));
        assert!(busy.frames.is_empty());
        assert!(stack.pending_tx());

        let mut publisher = TestPublisher::default();
        assert!(stack.flush_tx(&mut publisher));
        assert_eq!(publisher.frames.len(), 2);

        let first = parse_tcp_packet(&publisher.frames[0]).expect("parse first pending frame");
        assert_eq!(
            &publisher.frames[0][first.payload_offset..first.payload_offset + first.payload_len],
            first_payload
        );
        let second = parse_tcp_packet(&publisher.frames[1]).expect("parse second pending frame");
        assert_eq!(
            &publisher.frames[1][second.payload_offset..second.payload_offset + second.payload_len],
            second_payload
        );
    }

    #[test]
    fn arp_request_is_classified_to_owner() {
        let mut frame = vec![0u8; ARP_FRAME_LEN];
        frame[0..6].copy_from_slice(&[0xff; 6]);
        frame[6..12].copy_from_slice(&[1, 2, 3, 4, 5, 6]);
        write_u16(&mut frame[12..14], ETH_TYPE_ARP);
        write_u16(&mut frame[14..16], ARP_HTYPE_ETHERNET);
        write_u16(&mut frame[16..18], ARP_PTYPE_IPV4);
        frame[18] = 6;
        frame[19] = 4;
        write_u16(&mut frame[20..22], ARP_OP_REQUEST);
        frame[22..28].copy_from_slice(&[1, 2, 3, 4, 5, 6]);
        frame[28..32].copy_from_slice(&0x0a4d_0001u32.to_be_bytes());
        frame[38..42].copy_from_slice(&0x0a4d_0002u32.to_be_bytes());
        assert_eq!(
            FluxTcpStack::classify_arp_route(&frame, 0x0a4d_0002, 4),
            Some(ArpRoute::Owner)
        );
    }
}
