//! FluxOS guest-side networking.
//!
//! The stable TCP API remains unchanged, but the transport now uses:
//!
//! - a command ring for cold-path operations
//! - a completion ring for host replies
//! - one TX descriptor ring backed by fixed packet buffers
//! - one RX descriptor ring backed by fixed packet buffers
//!
//! The guest keeps yield-based polling waits in v1. Inbound RX descriptors are
//! demultiplexed into guest-local per-connection queues so multi-connection
//! receive semantics do not depend on the shared RX tail belonging to the
//! current stream.

extern crate alloc;

use alloc::collections::{BTreeMap, VecDeque};
use alloc::vec::Vec;
use core::arch::asm;
use core::ptr;
use core::sync::atomic::{self, AtomicU64, Ordering};

use hyperflux_common::{
    NET_ABI_VERSION, NET_CTRL_PORT, NET_CTRL_RING_LEN, NET_DESC_RING_LEN, NET_DOORBELL_PORT,
    NET_MAX_CONNS, NET_PACKET_BUF_SIZE, NET_QUEUE_FLAG_NEEDS_NOTIFY, NET_REGION_HEADER_OFFSET,
    NET_RX_PACKET_BASE_IDX, NetCmdKind, NetCommand, NetCompletion, NetCompletionStatus,
    NetConnEntry, NetDesc, NetError, NetQueueHeader, NetRegionHeader, layout::net_region_base,
};

use crate::sync::Mutex;

/// Dynamic net region base address, set once during `init_net(memory_size)`.
static NET_BASE: AtomicU64 = AtomicU64::new(0);

/// Serialize command submission and completion waits.
static CMD_LOCK: Mutex<()> = Mutex::new(());

/// Serialize TX descriptor publication.
static TX_LOCK: Mutex<()> = Mutex::new(());

/// Serialize RX descriptor consumption. Multiple movable reader uThreads can
/// call `try_recv` on different vCPUs after work stealing; the shared RX ring
/// tail is single-consumer state and must be advanced by one pump at a time.
static RX_LOCK: Mutex<()> = Mutex::new(());

/// Guest-local networking state.
static NET_STATE: Mutex<Option<NetState>> = Mutex::new(None);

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

#[inline]
fn net_base() -> u64 {
    NET_BASE.load(Ordering::Acquire)
}

#[inline]
fn region_header() -> *mut NetRegionHeader {
    (net_base() + NET_REGION_HEADER_OFFSET) as *mut NetRegionHeader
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
    let state = state_guard
        .as_mut()
        .expect("network state must be initialized before use");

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
            let state = state_guard
                .as_mut()
                .expect("network state must be initialized before use");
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
            let state = state_guard
                .as_mut()
                .expect("network state must be initialized before use");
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
        let state = state_guard
            .as_mut()
            .expect("network state must be initialized before use");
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
        let state = state_guard
            .as_mut()
            .expect("network state must be initialized before use");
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
        let state = state_guard
            .as_mut()
            .expect("network state must be initialized before use");
        state.alloc_seq()
    };

    let mut cmd = NetCommand::new(NetCmdKind::Accept, seq);
    cmd.conn_id = listener_id;
    if !push_command(cmd)? {
        return Ok(None);
    }

    drain_completions();
    let mut state_guard = NET_STATE.lock();
    let state = state_guard
        .as_mut()
        .expect("network state must be initialized before use");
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
        NetCompletionStatus::Complete => Ok(Some(TcpStream {
            conn_id: completion.conn_id,
        })),
        NetCompletionStatus::Error | NetCompletionStatus::Pending => Err(completion.error()),
    }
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
    conn_id: u32,
}

impl TcpStream {
    pub fn connect(addr: impl Into<SocketAddrV4>) -> Result<Self, NetError> {
        let addr = addr.into();
        let completion = issue_command_blocking(|seq| {
            let mut cmd = NetCommand::new(NetCmdKind::Connect, seq);
            cmd.remote_ip = addr.ip().into_u32();
            cmd.remote_port = addr.port();
            cmd
        })?;
        let conn_id = parse_completion(completion)?;
        Ok(Self { conn_id })
    }

    pub fn connect_raw(ip: u32, port: u16) -> Result<Self, NetError> {
        Self::connect((ip, port))
    }

    pub fn send(&self, data: &[u8]) -> Result<usize, NetError> {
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
        if data.is_empty() {
            return Ok(Some(0));
        }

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
            conn_id: self.conn_id,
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
        if buf.is_empty() {
            return Ok(Some(0));
        }

        pump_rx();
        let index = conn_index(self.conn_id)?;
        let mut state_guard = NET_STATE.lock();
        let state = state_guard
            .as_mut()
            .expect("network state must be initialized before use");
        Ok(recv_from_packet_queue(&mut state.rx_queues[index], buf))
    }

    pub fn close(self) {
        drop(self);
    }

    pub fn conn_id(&self) -> u32 {
        self.conn_id
    }
}

impl Drop for TcpStream {
    fn drop(&mut self) {
        clear_rx_queue(self.conn_id);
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
                        conn_id: self.conn_id,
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
                cmd.conn_id = self.conn_id;
                cmd
            })?;
            Ok(())
        })();
    }
}

pub struct TcpListener {
    conn_id: u32,
}

impl TcpListener {
    pub fn bind(port: u16, backlog: u32) -> Result<Self, NetError> {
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
        Ok(Self { conn_id })
    }

    pub fn accept(&self) -> Result<TcpStream, NetError> {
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
        issue_accept_nonblocking(self.conn_id)
    }

    pub fn close(self) {
        drop(self);
    }
}

impl Drop for TcpListener {
    fn drop(&mut self) {
        let _ = issue_command_blocking(|seq| {
            let mut cmd = NetCommand::new(NetCmdKind::Close, seq);
            cmd.conn_id = self.conn_id;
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

/// Initialize the guest networking region.
pub fn init_net(memory_size: u64) {
    let base = net_region_base(memory_size);
    NET_BASE.store(base, Ordering::Release);

    unsafe {
        let header = region_header();
        ptr::write_volatile(header, NetRegionHeader::new());
        assert_eq!(
            ptr::read_volatile(&(*header).abi_version),
            NET_ABI_VERSION,
            "host/guest net ABI mismatch"
        );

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

        for conn_id in 0..NET_MAX_CONNS {
            ptr::write_volatile(conn_table_entry(conn_id), NetConnEntry::empty());
        }
    }

    let mut state_guard = NET_STATE.lock();
    *state_guard = Some(NetState::new());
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
