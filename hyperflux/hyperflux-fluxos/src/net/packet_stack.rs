extern crate alloc;

use alloc::boxed::Box;
use alloc::collections::{BTreeMap, VecDeque};
#[cfg(test)]
use alloc::vec;
use alloc::vec::Vec;
use hyperflux_common::{NET_PACKET_BUF_SIZE, NetError};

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
const TCP_DEFAULT_MSS: usize = 1460;
const TCP_RECV_WINDOW: usize = 128 * 1024;
const TCP_MAX_RX_QUEUED: usize = 256 * 1024;
const TCP_MAX_TX_INFLIGHT: usize = 128 * 1024;
const TCP_SEND_BATCH: usize = 32 * 1024;
const TCP_ACK_DELAY_US: u64 = 10_000;
const TCP_ZERO_WINDOW_PROBE_US: u64 = 300_000;
const TCP_RETRANSMIT_US: u64 = 200_000;
const TCP_TIME_WAIT_US: u64 = 2_000_000;
const TCP_CLOSED_REAP_US: u64 = 250_000;
const TCP_FAST_RETRANSMIT_THRESH: u8 = 3;
const TCP_OOO_MAX_CHUNKS: usize = 2048;
const TCP_RX_INLINE_CAP: usize = 256;
const TCP_MBUF_FREE_CAP: usize = 512;
const ARP_RETRY_US: u64 = 200_000;

#[derive(Clone, Copy)]
pub(crate) struct StackConfig {
    pub(crate) mac: MacAddr,
    pub(crate) ipv4: u32,
    pub(crate) netmask: u32,
    pub(crate) gateway: u32,
    pub(crate) mtu: u16,
    pub(crate) shard_id: usize,
}

#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd)]
pub(crate) struct FlowKey {
    pub(crate) local_port: u16,
    pub(crate) remote_ip: u32,
    pub(crate) remote_port: u16,
}

#[derive(Clone, Copy, Default)]
pub(crate) struct ReadyState {
    pub(crate) rx: bool,
    pub(crate) tx: bool,
    pub(crate) connect: bool,
    pub(crate) closed: bool,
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

#[derive(Clone, Copy, Debug)]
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

#[derive(Clone, Copy, Debug)]
enum PendingPayload {
    Empty,
    Unacked {
        conn_id: u32,
        seq: u32,
        offset: usize,
        len: usize,
    },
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
    port: u16,
    backlog_total: usize,
    backlog_available: usize,
    accepted: VecDeque<u32>,
    closed: bool,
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
    bytes: Box<[u8; NET_PACKET_BUF_SIZE]>,
}

impl Mbuf {
    fn new() -> Self {
        Self {
            bytes: Box::new([0u8; NET_PACKET_BUF_SIZE]),
        }
    }
}

#[derive(Debug)]
struct MbufPayload {
    mbuf: Mbuf,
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
enum RxPayload {
    Inline {
        offset: usize,
        len: usize,
        bytes: [u8; TCP_RX_INLINE_CAP],
    },
    Mbuf(MbufPayload),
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
        }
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
}

#[derive(Debug)]
struct TxSegment {
    seq: u32,
    len: usize,
    flags: u16,
    payload: Option<MbufPayload>,
    last_sent_us: u64,
}

#[derive(Clone, Copy, Debug)]
struct RetransmitSegment {
    segment_seq: u32,
    seq: u32,
    flags: u16,
    offset: usize,
    len: usize,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum TxFrameEmit {
    Published,
    Full,
    Invalid,
}

#[derive(Debug)]
enum PendingFrame {
    Tcp(TcpFrameSpec),
    TcpOwned {
        spec: TcpFrameSpec,
        payload: MbufPayload,
    },
    ArpReply {
        dst_mac: MacAddr,
        dst_ip: u32,
    },
    ArpRequest {
        target_ip: u32,
    },
}

#[derive(Debug)]
struct TcpConn {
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
    rx_closed: bool,
    close_ready_us: u64,
    last_arp_us: u64,
    delayed_ack_deadline_us: u64,
    delayed_ack_count: u8,
    zero_wnd_probe_deadline_us: u64,
    dup_ack_count: u8,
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

    fn update_remote_window(&mut self, seq: u32, ack: u32, window: u16) -> bool {
        let scaled = (window as usize) << self.snd_wscale;
        let newer_seq = seq_after(seq, self.snd_wl1);
        if newer_seq || (seq == self.snd_wl1 && !seq_after(self.snd_wl2, ack)) {
            let changed = self.remote_window != scaled || self.snd_wl2 != ack;
            if newer_seq || ack != self.snd_una || self.remote_window <= scaled {
                self.remote_window = scaled;
                self.snd_wl1 = seq;
                self.snd_wl2 = ack;
            }
            return changed;
        }
        false
    }
}

pub(crate) struct FluxTcpStack {
    config: StackConfig,
    listeners: BTreeMap<u32, Listener>,
    listeners_by_port: BTreeMap<u16, u32>,
    conns: BTreeMap<u32, TcpConn>,
    flows: BTreeMap<FlowKey, u32>,
    arp: BTreeMap<u32, MacAddr>,
    pending_tx: VecDeque<PendingFrame>,
    timer_scan_ids: Vec<u32>,
    free_mbufs: Vec<Mbuf>,
    next_listener_id: u32,
    next_conn_id: u32,
    next_iss: u32,
    tx_full: bool,
}

impl FluxTcpStack {
    pub(crate) fn new(config: StackConfig) -> Self {
        Self {
            next_iss: 0x8000_0000u32
                ^ config.ipv4
                ^ ((config.shard_id as u32).wrapping_mul(0x9e37_79b9)),
            config,
            listeners: BTreeMap::new(),
            listeners_by_port: BTreeMap::new(),
            conns: BTreeMap::new(),
            flows: BTreeMap::new(),
            arp: BTreeMap::new(),
            pending_tx: VecDeque::new(),
            timer_scan_ids: Vec::new(),
            free_mbufs: Vec::new(),
            next_listener_id: 1,
            next_conn_id: 1,
            tx_full: false,
        }
    }

    pub(crate) fn listen(&mut self, port: u16, backlog: usize) -> Result<u32, NetError> {
        if port == 0 || self.listeners_by_port.contains_key(&port) {
            return Err(NetError::AddrInUse);
        }
        let id = self.alloc_listener_id();
        let backlog = backlog.max(1);
        self.listeners.insert(
            id,
            Listener {
                port,
                backlog_total: backlog,
                backlog_available: backlog,
                accepted: VecDeque::new(),
                closed: false,
            },
        );
        self.listeners_by_port.insert(port, id);
        Ok(id)
    }

    pub(crate) fn close_listener(&mut self, listener_id: u32) -> Result<(), NetError> {
        let Some(listener) = self.listeners.remove(&listener_id) else {
            return Err(NetError::BadConnId);
        };
        self.listeners_by_port.remove(&listener.port);
        for conn_id in listener.accepted {
            if let Some(conn) = self.conns.get_mut(&conn_id) {
                conn.listener_id = None;
            }
        }
        Ok(())
    }

    pub(crate) fn listener_has_accepted(&self, listener_id: u32) -> bool {
        self.listeners
            .get(&listener_id)
            .is_some_and(|listener| !listener.accepted.is_empty())
    }

    pub(crate) fn try_accept(&mut self, listener_id: u32) -> Result<Option<u32>, NetError> {
        let Some(listener) = self.listeners.get_mut(&listener_id) else {
            return Err(NetError::BadConnId);
        };
        let Some(conn_id) = listener.accepted.pop_front() else {
            return Ok(None);
        };
        listener.backlog_available = listener
            .backlog_available
            .saturating_add(1)
            .min(listener.backlog_total);
        Ok(Some(conn_id))
    }

    pub(crate) fn connect(
        &mut self,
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
        if self.flows.contains_key(&key) {
            return Err(NetError::AddrInUse);
        }
        let conn_id = self.alloc_conn_id();
        let iss = self.alloc_iss();
        let mut conn = TcpConn {
            listener_id: None,
            local_port,
            remote_ip,
            remote_port,
            remote_mac: self.arp.get(&remote_ip).copied(),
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
            close_ready_us: 0,
            last_arp_us: 0,
            delayed_ack_deadline_us: 0,
            delayed_ack_count: 0,
            zero_wnd_probe_deadline_us: 0,
            dup_ack_count: 0,
        };
        if conn.remote_mac.is_some() {
            self.send_control(&mut conn, TCP_SYN, None, now_us);
        } else {
            self.send_arp_request(remote_ip);
            conn.last_arp_us = now_us;
        }
        self.flows.insert(key, conn_id);
        self.conns.insert(conn_id, conn);
        Ok(conn_id)
    }

    pub(crate) fn ready_state(&self, conn_id: u32) -> Result<ReadyState, NetError> {
        let Some(conn) = self.conns.get(&conn_id) else {
            return Err(NetError::BadConnId);
        };
        let active = conn.is_active();
        Ok(ReadyState {
            rx: conn.rx_available() || conn.rx_closed || !active,
            tx: conn.can_send(),
            connect: conn.connect_ready(),
            closed: !active,
        })
    }

    pub(crate) fn flow_key(&self, conn_id: u32) -> Option<FlowKey> {
        self.conns.get(&conn_id).map(TcpConn::flow_key)
    }

    pub(crate) fn try_send(
        &mut self,
        conn_id: u32,
        data: &[u8],
        now_us: u64,
    ) -> Result<Option<usize>, NetError> {
        if data.is_empty() {
            return Ok(Some(0));
        }
        let Some(mut conn) = self.conns.remove(&conn_id) else {
            return Err(NetError::BadConnId);
        };
        if !conn.can_send() {
            if conn.remote_mac.is_some()
                && matches!(conn.state, TcpState::Established | TcpState::CloseWait)
                && conn.remote_window <= conn.tx_inflight_bytes()
                && conn.zero_wnd_probe_deadline_us == 0
            {
                conn.zero_wnd_probe_deadline_us = now_us.saturating_add(TCP_ZERO_WINDOW_PROBE_US);
            }
            self.conns.insert(conn_id, conn);
            return Ok(None);
        }
        let inflight = conn.tx_inflight_bytes();
        let window_room = conn.remote_window.saturating_sub(inflight);
        let stack_room = TCP_MAX_TX_INFLIGHT.saturating_sub(inflight);
        let write_budget = data
            .len()
            .min(window_room)
            .min(stack_room)
            .min(TCP_SEND_BATCH);
        if write_budget == 0 {
            if conn.zero_wnd_probe_deadline_us == 0 {
                conn.zero_wnd_probe_deadline_us = now_us.saturating_add(TCP_ZERO_WINDOW_PROBE_US);
            }
            self.conns.insert(conn_id, conn);
            return Ok(None);
        }

        let mut written = 0usize;
        while written < write_budget {
            let seg_len = (write_budget - written)
                .min(conn.mss)
                .min(self.max_tcp_payload());
            if seg_len == 0 {
                break;
            }
            let payload = self.copy_mbuf_payload(&data[written..written + seg_len]);
            self.send_data_segment(conn_id, &mut conn, payload, now_us);
            written += seg_len;
        }
        self.conns.insert(conn_id, conn);
        Ok((written != 0).then_some(written))
    }

    pub(crate) fn try_recv(
        &mut self,
        conn_id: u32,
        buf: &mut [u8],
        now_us: u64,
    ) -> Result<Option<usize>, NetError> {
        let Some(mut conn) = self.conns.remove(&conn_id) else {
            return Err(NetError::BadConnId);
        };
        if buf.is_empty() {
            self.conns.insert(conn_id, conn);
            return Ok(Some(0));
        }
        if conn.rx_bytes == 0 {
            let result = if conn.rx_closed || !conn.is_active() {
                Ok(Some(0))
            } else {
                Ok(None)
            };
            self.conns.insert(conn_id, conn);
            return result;
        }

        let mut copied = 0usize;
        while copied < buf.len() {
            let Some(front) = conn.rxq.front_mut() else {
                break;
            };
            let chunk = front.data.as_slice();
            let chunk_len = chunk.len();
            let available = chunk_len.saturating_sub(front.offset);
            if available == 0 {
                conn.rxq.pop_front();
                continue;
            }
            let take = (buf.len() - copied).min(available);
            buf[copied..copied + take].copy_from_slice(&chunk[front.offset..front.offset + take]);
            front.offset += take;
            copied += take;
            conn.rx_bytes = conn.rx_bytes.saturating_sub(take);
            if front.offset == chunk_len
                && let Some(chunk) = conn.rxq.pop_front()
            {
                self.recycle_rx_payload(chunk.data);
            }
        }
        if copied != 0 {
            if should_send_window_update_ack(&conn) {
                self.send_control(&mut conn, TCP_ACK, None, now_us);
            }
        }
        self.conns.insert(conn_id, conn);
        Ok(Some(copied))
    }

    pub(crate) fn close(&mut self, conn_id: u32, now_us: u64) -> Option<FlowKey> {
        let mut conn = self.conns.remove(&conn_id)?;
        let key = conn.flow_key();
        match conn.state {
            TcpState::SynSent | TcpState::SynReceived | TcpState::Established => {
                self.send_control(&mut conn, TCP_FIN | TCP_ACK, None, now_us);
                conn.state = TcpState::FinWait1;
            }
            TcpState::CloseWait => {
                self.send_control(&mut conn, TCP_FIN | TCP_ACK, None, now_us);
                conn.state = TcpState::LastAck;
            }
            TcpState::FinWait1
            | TcpState::FinWait2
            | TcpState::Closing
            | TcpState::LastAck
            | TcpState::TimeWait => {}
            TcpState::Closed => {}
        }
        self.conns.insert(conn_id, conn);
        Some(key)
    }

    pub(crate) fn process_frame(&mut self, frame: &[u8], now_us: u64) -> bool {
        let Some(eth) = parse_ethernet(frame) else {
            return false;
        };
        match eth.ethertype {
            ETH_TYPE_ARP => self.process_arp(frame, now_us),
            ETH_TYPE_IPV4 => self.process_ipv4_tcp(frame, now_us),
            _ => false,
        }
    }

    pub(crate) fn poll_timers(&mut self, now_us: u64) -> bool {
        let mut made_progress = false;
        self.timer_scan_ids.clear();
        self.timer_scan_ids.extend(self.conns.keys().copied());
        for idx in 0..self.timer_scan_ids.len() {
            let conn_id = self.timer_scan_ids[idx];
            let Some(mut conn) = self.conns.remove(&conn_id) else {
                continue;
            };
            if conn.remote_mac.is_none() {
                if now_us.saturating_sub(conn.last_arp_us) >= ARP_RETRY_US {
                    let remote_ip = conn.remote_ip;
                    self.send_arp_request(remote_ip);
                    conn.last_arp_us = now_us;
                    made_progress = true;
                }
                self.conns.insert(conn_id, conn);
                continue;
            }

            if conn.delayed_ack_deadline_us != 0 && now_us >= conn.delayed_ack_deadline_us {
                conn.delayed_ack_deadline_us = 0;
                conn.delayed_ack_count = 0;
                self.send_control(&mut conn, TCP_ACK, None, now_us);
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
                note_ack_advertised(&mut conn);
                conn.zero_wnd_probe_deadline_us = now_us.saturating_add(TCP_ZERO_WINDOW_PROBE_US);
                made_progress = true;
            }

            let mut retransmit = Vec::new();
            for segment in conn.unacked.iter_mut() {
                if now_us.saturating_sub(segment.last_sent_us) >= TCP_RETRANSMIT_US {
                    segment.last_sent_us = now_us;
                    if let Some(item) = retransmit_payload(segment, conn.snd_una) {
                        retransmit.push(item);
                    }
                }
            }
            for item in retransmit {
                if item.len == 0 {
                    self.queue_tcp_frame(&conn, item.seq, conn.rcv_nxt, item.flags | TCP_ACK, &[]);
                } else {
                    self.queue_tcp_frame_unacked(
                        conn_id,
                        &conn,
                        item.seq,
                        conn.rcv_nxt,
                        item.flags | TCP_ACK,
                        item.segment_seq,
                        item.offset,
                        item.len,
                    );
                }
                note_ack_advertised(&mut conn);
                made_progress = true;
            }

            if matches!(conn.state, TcpState::TimeWait | TcpState::Closed)
                && conn.close_ready_us != 0
                && now_us >= conn.close_ready_us
            {
                self.flows.remove(&conn.flow_key());
                self.recycle_conn_payloads(conn);
                made_progress = true;
            } else {
                self.conns.insert(conn_id, conn);
            }
        }
        made_progress
    }

    pub(crate) fn flush_tx(
        &mut self,
        mut emit: impl FnMut(&mut dyn FnMut(&mut [u8]) -> Option<usize>) -> TxFrameEmit,
    ) -> bool {
        let mut made_progress = false;
        while self.pending_tx.front().is_some() {
            let mut fill = |buf: &mut [u8]| self.write_front_pending_frame(buf);
            match emit(&mut fill) {
                TxFrameEmit::Published => {
                    if let Some(frame) = self.pending_tx.pop_front() {
                        self.recycle_pending_frame(frame);
                    }
                    made_progress = true;
                }
                TxFrameEmit::Invalid => {
                    if let Some(frame) = self.pending_tx.pop_front() {
                        self.recycle_pending_frame(frame);
                    }
                }
                TxFrameEmit::Full => {
                    self.tx_full = true;
                    return made_progress;
                }
            }
        }
        self.tx_full = false;
        made_progress
    }

    pub(crate) fn pending_tx(&self) -> bool {
        !self.pending_tx.is_empty()
    }

    pub(crate) fn next_timer_delay_us(&self, now_us: u64) -> Option<u64> {
        let mut next: Option<u64> = None;
        for conn in self.conns.values() {
            if conn.remote_mac.is_none() {
                next = min_deadline(next, conn.last_arp_us.saturating_add(ARP_RETRY_US));
            }
            if conn.delayed_ack_deadline_us != 0 {
                next = min_deadline(next, conn.delayed_ack_deadline_us);
            }
            if conn.zero_wnd_probe_deadline_us != 0 {
                next = min_deadline(next, conn.zero_wnd_probe_deadline_us);
            }
            for segment in conn.unacked.iter() {
                next = min_deadline(next, segment.last_sent_us.saturating_add(TCP_RETRANSMIT_US));
            }
            if matches!(conn.state, TcpState::TimeWait | TcpState::Closed)
                && conn.close_ready_us != 0
            {
                next = min_deadline(next, conn.close_ready_us);
            }
        }
        next.map(|deadline| deadline.saturating_sub(now_us))
    }

    pub(crate) fn classify_arp_route(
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

    fn process_arp(&mut self, frame: &[u8], _now_us: u64) -> bool {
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
                let ids: Vec<u32> = self
                    .conns
                    .iter()
                    .filter_map(|(id, conn)| {
                        (conn.remote_ip == arp.sender_ip && conn.remote_mac.is_none())
                            .then_some(*id)
                    })
                    .collect();
                for conn_id in ids {
                    if let Some(mut conn) = self.conns.remove(&conn_id) {
                        conn.remote_mac = Some(arp.sender_mac);
                        if conn.state == TcpState::SynSent && conn.snd_nxt == conn.iss {
                            self.send_control(&mut conn, TCP_SYN, None, _now_us);
                        }
                        self.conns.insert(conn_id, conn);
                    }
                }
                true
            }
            _ => false,
        }
    }

    fn process_ipv4_tcp(&mut self, frame: &[u8], now_us: u64) -> bool {
        let Some(view) = parse_tcp_packet(frame) else {
            return false;
        };
        if view.ip.dst != self.config.ipv4 {
            return false;
        }
        self.learn_arp(view.ip.src, view.eth.src);
        let key = FlowKey {
            local_port: view.tcp.dst_port,
            remote_ip: view.ip.src,
            remote_port: view.tcp.src_port,
        };
        if let Some(conn_id) = self.flows.get(&key).copied() {
            return self.process_conn_packet(conn_id, frame, view, now_us);
        }
        if view.tcp.flags & TCP_SYN != 0 && view.tcp.flags & TCP_ACK == 0 {
            return self.process_listener_syn(frame, view, key, now_us);
        }
        if view.tcp.flags & TCP_RST == 0 {
            self.queue_reset_for_view(&view);
        }
        true
    }

    fn process_listener_syn(
        &mut self,
        _frame: &[u8],
        view: TcpPacketView,
        key: FlowKey,
        now_us: u64,
    ) -> bool {
        let Some(listener_id) = self.listeners_by_port.get(&view.tcp.dst_port).copied() else {
            self.queue_reset_for_view(&view);
            return true;
        };
        if view.payload_len != 0 {
            return true;
        }
        let Some(listener) = self.listeners.get_mut(&listener_id) else {
            return false;
        };
        if listener.closed || listener.backlog_available == 0 {
            return true;
        }
        listener.backlog_available -= 1;
        let conn_id = self.alloc_conn_id();
        let iss = self.alloc_iss();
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
        let mut conn = TcpConn {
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
            close_ready_us: 0,
            last_arp_us: 0,
            delayed_ack_deadline_us: 0,
            delayed_ack_count: 0,
            zero_wnd_probe_deadline_us: 0,
            dup_ack_count: 0,
        };
        self.send_control(&mut conn, TCP_SYN | TCP_ACK, Some(mss), now_us);
        self.flows.insert(key, conn_id);
        self.conns.insert(conn_id, conn);
        true
    }

    fn process_conn_packet(
        &mut self,
        conn_id: u32,
        frame: &[u8],
        view: TcpPacketView,
        now_us: u64,
    ) -> bool {
        let Some(mut conn) = self.conns.remove(&conn_id) else {
            return false;
        };
        conn.remote_mac = Some(view.eth.src);

        if conn.state == TcpState::SynSent {
            if view.tcp.flags & TCP_ACK != 0
                && (seq_lte(view.tcp.ack, conn.iss) || seq_after(view.tcp.ack, conn.snd_nxt))
            {
                self.queue_reset_for_view(&view);
                self.conns.insert(conn_id, conn);
                return true;
            }
            if view.tcp.flags & TCP_RST != 0 {
                if view.tcp.flags & TCP_ACK != 0
                    && seq_lte(conn.snd_una, view.tcp.ack)
                    && seq_lte(view.tcp.ack, conn.snd_nxt)
                {
                    conn.state = TcpState::Closed;
                    conn.rx_closed = true;
                    conn.close_ready_us = now_us.saturating_add(TCP_CLOSED_REAP_US);
                }
                self.conns.insert(conn_id, conn);
                return true;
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
                        conn_id,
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
                    self.send_control(&mut conn, TCP_ACK, None, now_us);
                }
            }
            self.conns.insert(conn_id, conn);
            return true;
        }

        let seg_len = tcp_segment_len(view.tcp.flags, view.payload_len);
        if !is_acceptable(&conn, view.tcp.seq, seg_len, view.tcp.flags) {
            if view.tcp.flags & TCP_RST == 0 {
                self.send_control(&mut conn, TCP_ACK, None, now_us);
            }
            self.conns.insert(conn_id, conn);
            return true;
        }

        if view.tcp.flags & TCP_RST != 0 {
            conn.state = TcpState::Closed;
            conn.rx_closed = true;
            conn.close_ready_us = now_us.saturating_add(TCP_CLOSED_REAP_US);
            self.conns.insert(conn_id, conn);
            return true;
        }

        if view.tcp.flags & TCP_SYN != 0 {
            self.queue_reset_for_view(&view);
            conn.state = TcpState::Closed;
            conn.rx_closed = true;
            conn.close_ready_us = now_us.saturating_add(TCP_CLOSED_REAP_US);
            self.conns.insert(conn_id, conn);
            return true;
        }

        if view.tcp.flags & TCP_ACK == 0 {
            self.conns.insert(conn_id, conn);
            return true;
        }

        if seq_after(view.tcp.ack, conn.snd_nxt) {
            self.send_control(&mut conn, TCP_ACK, None, now_us);
            self.conns.insert(conn_id, conn);
            return true;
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
                self.conns.insert(conn_id, conn);
                return true;
            }
            conn.state = TcpState::Established;
            if let Some(listener_id) = conn.listener_id
                && let Some(listener) = self.listeners.get_mut(&listener_id)
                && !listener.accepted.contains(&conn_id)
            {
                listener.accepted.push_back(conn_id);
            }
        }

        self.apply_ack(
            conn_id,
            &mut conn,
            view.tcp.seq,
            view.tcp.ack,
            view.tcp.window,
            view.payload_len,
            now_us,
        );

        if matches!(conn.state, TcpState::FinWait1) && conn.unacked.is_empty() {
            conn.state = TcpState::FinWait2;
        } else if matches!(conn.state, TcpState::Closing) && conn.unacked.is_empty() {
            conn.state = TcpState::TimeWait;
            conn.close_ready_us = now_us.saturating_add(TCP_TIME_WAIT_US);
        } else if matches!(conn.state, TcpState::LastAck) && conn.unacked.is_empty() {
            conn.state = TcpState::Closed;
            conn.close_ready_us = now_us.saturating_add(TCP_CLOSED_REAP_US);
        }

        if matches!(
            conn.state,
            TcpState::Established | TcpState::FinWait1 | TcpState::FinWait2
        ) {
            self.process_payload_and_fin(&mut conn, frame, view, now_us);
        }
        self.conns.insert(conn_id, conn);
        true
    }

    fn process_payload_and_fin(
        &mut self,
        conn: &mut TcpConn,
        frame: &[u8],
        view: TcpPacketView,
        now_us: u64,
    ) {
        let payload = &frame[view.payload_offset..view.payload_offset + view.payload_len];
        let fin = view.tcp.flags & TCP_FIN != 0;
        if payload.is_empty() && !fin {
            return;
        }

        let ingest = self.ingest_rx_segment(conn, view.tcp.seq, payload, fin);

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
            self.send_control(conn, TCP_ACK, None, now_us);
        } else if ingest.accepted_text {
            conn.delayed_ack_count = conn.delayed_ack_count.saturating_add(1);
            if conn.delayed_ack_count >= 2 {
                conn.delayed_ack_deadline_us = 0;
                conn.delayed_ack_count = 0;
                self.send_control(conn, TCP_ACK, None, now_us);
            } else if conn.delayed_ack_deadline_us == 0 {
                conn.delayed_ack_deadline_us = now_us.saturating_add(TCP_ACK_DELAY_US);
            }
        }
    }

    fn send_data_segment(
        &mut self,
        conn_id: u32,
        conn: &mut TcpConn,
        payload: MbufPayload,
        now_us: u64,
    ) {
        let seq = conn.snd_nxt;
        let payload_len = payload.len;
        conn.snd_nxt = conn.snd_nxt.wrapping_add(payload_len as u32);
        self.queue_tcp_frame_unacked(
            conn_id,
            conn,
            seq,
            conn.rcv_nxt,
            TCP_ACK | TCP_PSH,
            seq,
            0,
            payload_len,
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

    fn send_control(&mut self, conn: &mut TcpConn, flags: u16, _mss: Option<usize>, now_us: u64) {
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

    fn queue_tcp_frame(&mut self, conn: &TcpConn, seq: u32, ack: u32, flags: u16, payload: &[u8]) {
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
            let payload = self.copy_mbuf_payload(payload);
            self.pending_tx.push_back(PendingFrame::TcpOwned {
                spec: TcpFrameSpec {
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
                },
                payload,
            });
        }
    }

    fn queue_tcp_frame_unacked(
        &mut self,
        conn_id: u32,
        conn: &TcpConn,
        seq: u32,
        ack: u32,
        flags: u16,
        payload_seq: u32,
        offset: usize,
        len: usize,
    ) {
        let Some(dst_mac) = conn.remote_mac else {
            return;
        };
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
            payload: PendingPayload::Unacked {
                conn_id,
                seq: payload_seq,
                offset,
                len,
            },
        });
    }

    fn queue_tcp_frame_spec(&mut self, spec: TcpFrameSpec) {
        self.pending_tx.push_back(PendingFrame::Tcp(spec));
    }

    fn write_front_pending_frame(&self, out: &mut [u8]) -> Option<usize> {
        let frame = self.pending_tx.front()?;
        self.write_pending_frame(frame, out)
    }

    fn write_pending_frame(&self, frame: &PendingFrame, out: &mut [u8]) -> Option<usize> {
        match frame {
            PendingFrame::Tcp(spec) => {
                let payload = self.pending_payload_slice(spec.payload)?;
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

    fn recycle_pending_frame(&mut self, frame: PendingFrame) {
        if let PendingFrame::TcpOwned { payload, .. } = frame {
            self.recycle_tx_payload(Some(payload));
        }
    }

    fn pending_payload_slice(&self, payload: PendingPayload) -> Option<&[u8]> {
        match payload {
            PendingPayload::Empty => Some(&[]),
            PendingPayload::Unacked {
                conn_id,
                seq,
                offset,
                len,
            } => {
                let conn = self.conns.get(&conn_id)?;
                let segment = conn.unacked.iter().find(|segment| segment.seq == seq)?;
                let payload = segment.payload.as_ref()?.as_slice();
                let end = offset.checked_add(len)?;
                (end <= payload.len()).then_some(&payload[offset..end])
            }
        }
    }

    fn queue_reset_for_view(&mut self, view: &TcpPacketView) {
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

    fn queue_reset_raw(&mut self, reset: ResetPacket) {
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

    fn queue_arp_reply(&mut self, dst_mac: MacAddr, dst_ip: u32) {
        self.pending_tx
            .push_back(PendingFrame::ArpReply { dst_mac, dst_ip });
    }

    fn send_arp_request(&mut self, remote_ip: u32) {
        let target_ip = self.next_hop_ip(remote_ip);
        self.pending_tx
            .push_back(PendingFrame::ArpRequest { target_ip });
    }

    fn apply_ack(
        &mut self,
        conn_id: u32,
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
            conn.snd_una = ack;
            conn.dup_ack_count = 0;
            while let Some(segment) = conn.unacked.front() {
                let end = segment
                    .seq
                    .wrapping_add(segment.len as u32)
                    .wrapping_add(((segment.flags & (TCP_SYN | TCP_FIN)) != 0) as u32);
                if seq_after(end, ack) {
                    break;
                }
                if let Some(segment) = conn.unacked.pop_front() {
                    self.recycle_tx_payload(segment.payload);
                }
            }
            if conn.remote_window > conn.tx_inflight_bytes() {
                conn.zero_wnd_probe_deadline_us = 0;
            }
            return;
        }

        if !conn.unacked.is_empty() && payload_len == 0 && !window_updated {
            conn.dup_ack_count = conn.dup_ack_count.saturating_add(1);
            if conn.dup_ack_count >= TCP_FAST_RETRANSMIT_THRESH {
                conn.dup_ack_count = 0;
                let retransmit = conn.unacked.front_mut().and_then(|segment| {
                    segment.last_sent_us = now_us;
                    retransmit_payload(segment, conn.snd_una)
                });
                if let Some(item) = retransmit {
                    if item.len == 0 {
                        self.queue_tcp_frame(
                            conn,
                            item.seq,
                            conn.rcv_nxt,
                            item.flags | TCP_ACK,
                            &[],
                        );
                    } else {
                        self.queue_tcp_frame_unacked(
                            conn_id,
                            conn,
                            item.seq,
                            conn.rcv_nxt,
                            item.flags | TCP_ACK,
                            item.segment_seq,
                            item.offset,
                            item.len,
                        );
                    }
                    note_ack_advertised(conn);
                }
            }
        } else {
            conn.dup_ack_count = 0;
        }
    }

    fn learn_arp(&mut self, ip: u32, mac: MacAddr) {
        if ip != 0 && mac != [0; 6] {
            self.arp.insert(ip, mac);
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
            .clamp(536, TCP_DEFAULT_MSS)
    }

    fn max_tcp_payload(&self) -> usize {
        NET_PACKET_BUF_SIZE.saturating_sub(ETH_HEADER_LEN + IPV4_HEADER_LEN + TCP_HEADER_LEN)
    }

    fn alloc_mbuf(&mut self) -> Mbuf {
        self.free_mbufs.pop().unwrap_or_else(Mbuf::new)
    }

    fn recycle_mbuf(&mut self, mbuf: Mbuf) {
        if self.free_mbufs.len() < TCP_MBUF_FREE_CAP {
            self.free_mbufs.push(mbuf);
        }
    }

    fn copy_mbuf_payload(&mut self, data: &[u8]) -> MbufPayload {
        debug_assert!(data.len() <= NET_PACKET_BUF_SIZE);
        let mut mbuf = self.alloc_mbuf();
        mbuf.bytes[..data.len()].copy_from_slice(data);
        MbufPayload {
            mbuf,
            offset: 0,
            len: data.len(),
        }
    }

    fn copy_rx_payload(&mut self, data: &[u8]) -> RxPayload {
        if data.len() <= TCP_RX_INLINE_CAP {
            RxPayload::from_slice(data)
        } else {
            RxPayload::Mbuf(self.copy_mbuf_payload(data))
        }
    }

    fn recycle_rx_payload(&mut self, payload: RxPayload) {
        if let RxPayload::Mbuf(payload) = payload {
            self.recycle_mbuf(payload.mbuf);
        }
    }

    fn recycle_tx_payload(&mut self, payload: Option<MbufPayload>) {
        if let Some(payload) = payload {
            self.recycle_mbuf(payload.mbuf);
        }
    }

    fn recycle_conn_payloads(&mut self, mut conn: TcpConn) {
        while let Some(chunk) = conn.rxq.pop_front() {
            self.recycle_rx_payload(chunk.data);
        }
        while let Some(segment) = conn.rx_ooo.pop_front() {
            self.recycle_rx_payload(segment.data);
        }
        while let Some(segment) = conn.unacked.pop_front() {
            self.recycle_tx_payload(segment.payload);
        }
    }

    #[cfg(test)]
    fn pop_pending_tx_frame_for_test(&mut self) -> Option<Vec<u8>> {
        let mut frame = vec![0u8; NET_PACKET_BUF_SIZE];
        let len = self.write_front_pending_frame(&mut frame)?;
        let pending = self.pending_tx.pop_front()?;
        self.recycle_pending_frame(pending);
        frame.truncate(len);
        Some(frame)
    }

    #[cfg(test)]
    fn clear_pending_tx_for_test(&mut self) {
        while let Some(frame) = self.pending_tx.pop_front() {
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

fn min_deadline(current: Option<u64>, candidate: u64) -> Option<u64> {
    Some(match current {
        Some(current) => current.min(candidate),
        None => candidate,
    })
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
    if frame_len > NET_PACKET_BUF_SIZE || out.len() < frame_len {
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
    let tcp_sum = tcp_checksum(config.ipv4, spec.remote_ip, &frame[tcp..tcp + tcp_len]);
    write_u16(&mut frame[tcp + 16..tcp + 18], tcp_sum);
    Some(frame_len)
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

fn retransmit_payload(segment: &TxSegment, snd_una: u32) -> Option<RetransmitSegment> {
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
            segment_seq: segment.seq,
            seq: snd_una,
            flags: segment.flags,
            offset: skip,
            len: payload.len() - skip,
        });
    }
    Some(RetransmitSegment {
        segment_seq: segment.seq,
        seq: segment.seq,
        flags: segment.flags,
        offset: 0,
        len: segment.payload.as_ref().map_or(0, |payload| payload.len),
    })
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
        &mut self,
        conn: &mut TcpConn,
        seq: u32,
        payload: &[u8],
        fin: bool,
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
                let accepted = self.append_rx_data(conn, &payload[skip..]);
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

    fn append_rx_data(&mut self, conn: &mut TcpConn, data: &[u8]) -> usize {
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
        conn.rx_bytes += take;
        conn.rcv_nxt = conn.rcv_nxt.wrapping_add(take as u32);
        take
    }

    fn insert_ooo(&mut self, conn: &mut TcpConn, seq: u32, payload: &[u8], fin: bool) -> bool {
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
        true
    }

    fn drain_ooo(&mut self, conn: &mut TcpConn, result: &mut RxIngest) {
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

fn parse_ipv4(frame: &[u8]) -> Option<Ipv4Header> {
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
    if checksum(&frame[ip..ip + header_len]) != 0 {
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
    let eth = parse_ethernet(frame)?;
    if eth.ethertype != ETH_TYPE_IPV4 {
        return None;
    }
    let ip = parse_ipv4(frame)?;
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
    if read_u16(&tcp_segment[16..18]) != 0 && tcp_checksum(ip.src, ip.dst, tcp_segment) != 0 {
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
    let mut chunks = data.chunks_exact(2);
    for chunk in &mut chunks {
        add_word(&mut sum, read_u16(chunk));
    }
    if let Some(&last) = chunks.remainder().first() {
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

    fn config() -> StackConfig {
        StackConfig {
            mac: LOCAL_MAC,
            ipv4: LOCAL_IP,
            netmask: 0xffff_ff00,
            gateway: 0,
            mtu: 1500,
            shard_id: 0,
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

    fn establish_passive(stack: &mut FluxTcpStack, backlog: usize) -> (u32, u32, u32) {
        let listener = stack.listen(SERVER_PORT, backlog).unwrap();
        let syn = tcp_test_frame(CLIENT_ISN, 0, TCP_SYN, &[], Some(1460));
        assert!(stack.process_frame(&syn, 10));
        assert_eq!(stack.conns.len(), 1);
        assert_eq!(
            stack.listeners.get(&listener).unwrap().backlog_available,
            backlog - 1
        );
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
        let conn = stack
            .try_accept(listener)
            .unwrap()
            .expect("accepted stream");
        assert_eq!(
            stack.listeners.get(&listener).unwrap().backlog_available,
            backlog
        );
        (listener, conn, server_isn + 1)
    }

    #[test]
    fn listen_does_not_preallocate_connections() {
        let mut stack = FluxTcpStack::new(config());
        let listener = stack.listen(8080, 4096).unwrap();
        assert_eq!(listener, 1);
        assert_eq!(stack.conns.len(), 0);
        assert_eq!(
            stack.listeners.get(&listener).unwrap().backlog_available,
            4096
        );
    }

    #[test]
    fn passive_handshake_consumes_and_returns_backlog_credit() {
        let mut stack = FluxTcpStack::new(config());
        let (_listener, conn, _server_next) = establish_passive(&mut stack, 1);
        assert!(stack.ready_state(conn).unwrap().connect);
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
        assert_eq!(stack.conns.get(&conn).unwrap().rx_bytes, payload.len());

        let mut out = [0u8; 64];
        let read = stack.try_recv(conn, &mut out, 40).unwrap().unwrap();
        assert_eq!(&out[..read], payload);
        assert_eq!(stack.conns.get(&conn).unwrap().rx_bytes, 0);
    }

    #[test]
    fn synack_negotiates_window_scale_when_peer_offers_it() {
        let mut stack = FluxTcpStack::new(config());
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

        let conn = stack.conns.values().next().expect("pending connection");
        assert_eq!(conn.snd_wscale, 7);
        assert_eq!(conn.remote_window, 1024usize << 7);
        assert_eq!(conn.rcv_wscale, tcp_scale_window(TCP_RECV_WINDOW));
        assert_eq!(stack.listeners.get(&listener).unwrap().backlog_available, 0);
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
        assert_eq!(stack.conns.get(&conn).unwrap().rx_bytes, 0);
        assert_eq!(stack.conns.get(&conn).unwrap().rx_ooo.len(), 1);

        let first = tcp_test_frame(
            CLIENT_ISN + 1,
            server_next,
            TCP_ACK | TCP_PSH,
            b"hello",
            None,
        );
        assert!(stack.process_frame(&first, 40));
        assert_eq!(stack.conns.get(&conn).unwrap().rx_ooo.len(), 0);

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
        assert_eq!(stack.conns.get(&conn).unwrap().remote_window, 0);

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

    #[test]
    fn simultaneous_fin_enters_closing_then_time_wait() {
        let mut stack = FluxTcpStack::new(config());
        let (_listener, conn, server_next) = establish_passive(&mut stack, 1);
        assert_eq!(stack.close(conn, 50).unwrap().local_port, SERVER_PORT);
        assert_eq!(stack.conns.get(&conn).unwrap().state, TcpState::FinWait1);
        stack.clear_pending_tx_for_test();

        let fin = tcp_test_frame(CLIENT_ISN + 1, server_next, TCP_ACK | TCP_FIN, &[], None);
        assert!(stack.process_frame(&fin, 60));
        assert_eq!(stack.conns.get(&conn).unwrap().state, TcpState::Closing);

        let ack = tcp_test_frame(CLIENT_ISN + 2, server_next + 1, TCP_ACK, &[], None);
        assert!(stack.process_frame(&ack, 70));
        assert_eq!(stack.conns.get(&conn).unwrap().state, TcpState::TimeWait);
    }

    #[test]
    fn active_connect_resolves_arp_before_emitting_syn() {
        let mut stack = FluxTcpStack::new(config());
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
        assert_eq!(syn_view.tcp.flags & TCP_SYN, TCP_SYN);
    }

    #[test]
    fn send_uses_bounded_packet_segments_and_releases_on_ack() {
        let mut stack = FluxTcpStack::new(config());
        let (_listener, conn, server_next) = establish_passive(&mut stack, 1);
        let payload = [0x5au8; 4096];
        let written = stack.try_send(conn, &payload, 50).unwrap().unwrap();
        assert_eq!(written, payload.len());
        assert!(stack.pending_tx());
        assert_eq!(
            stack.conns.get(&conn).unwrap().tx_inflight_bytes(),
            payload.len()
        );

        let ack = tcp_test_frame(
            CLIENT_ISN + 1,
            server_next + payload.len() as u32,
            TCP_ACK,
            &[],
            None,
        );
        assert!(stack.process_frame(&ack, 60));
        assert_eq!(stack.conns.get(&conn).unwrap().tx_inflight_bytes(), 0);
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
