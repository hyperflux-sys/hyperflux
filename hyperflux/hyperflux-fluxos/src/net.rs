//! FluxOS guest-side networking.
//!
//! Provides `TcpStream` and `TcpListener` for guest applications, backed by
//! shared-memory ring buffers for zero-copy data transfer with the VMM.
//!
//! # Data Path (hot path — no VMExit unless ring was empty)
//!
//! - `send()`: Writes a `NetPacketDesc` to the TX ring inline. If the ring was
//!   empty before this write, a doorbell I/O port write triggers a VMExit to wake
//!   the VMM's net backend.
//!
//! - `recv()`: Reads a `NetPacketDesc` from the RX ring. If the ring is empty,
//!   cooperatively yields via `yield_now()` until data arrives.
//!
//! # Control Path (cold path — VMExit per operation is acceptable)
//!
//! Connection setup/teardown (connect, bind, listen, accept, close) uses the
//! `NetControlBlock` in shared memory + a control I/O port write.

use core::arch::asm;
use core::ptr;
use core::sync::atomic::{self, Ordering};
use core::sync::atomic::AtomicU64;
use core::time::Duration;

use hyperflux_common::{
    NET_CTRL_PORT, NET_DOORBELL_PORT, NET_MTU, NET_RX_RING_OFFSET, NET_TX_RING_OFFSET,
    NetControlBlock, NetCtrlCmd, NetCtrlStatus, NetError, NetPacketDesc, NetRingHeader,
    layout::net_region_base,
};

use crate::sync::Mutex;

/// Spinlock protecting the shared `NetControlBlock`.
///
/// Only one guest thread/vCPU may issue a control command at a time.
/// This is the control path (cold), so the lock is acceptable.
static CTRL_LOCK: Mutex<()> = Mutex::new(());

/// Dynamic net region base address, set once during `init_net(memory_size)`.
static NET_BASE: AtomicU64 = AtomicU64::new(0);

/// Load the dynamic net region base (set by `init_net`).
#[inline]
fn net_base() -> u64 {
    NET_BASE.load(core::sync::atomic::Ordering::Acquire)
}

// ── Internal helpers ─────────────────────────────────────────────────────

/// Get a volatile pointer to the TX ring header.
#[inline]
fn tx_ring_header() -> *mut NetRingHeader {
    (net_base() + NET_TX_RING_OFFSET) as *mut NetRingHeader
}

/// Get a volatile pointer to the RX ring header.
#[inline]
fn rx_ring_header() -> *mut NetRingHeader {
    (net_base() + NET_RX_RING_OFFSET) as *mut NetRingHeader
}

/// Get a volatile pointer to the control block.
#[inline]
fn ctrl_block() -> *mut NetControlBlock {
    net_base() as *mut NetControlBlock
}

/// Get a pointer to a TX ring slot by index.
#[inline]
fn tx_slot(index: u32) -> *mut NetPacketDesc {
    let base =
        (net_base() + NET_TX_RING_OFFSET) as usize + core::mem::size_of::<NetRingHeader>();
    let offset = (index as usize) * core::mem::size_of::<NetPacketDesc>();
    (base + offset) as *mut NetPacketDesc
}

/// Get a pointer to an RX ring slot by index.
#[inline]
fn rx_slot(index: u32) -> *mut NetPacketDesc {
    let base =
        (net_base() + NET_RX_RING_OFFSET) as usize + core::mem::size_of::<NetRingHeader>();
    let offset = (index as usize) * core::mem::size_of::<NetPacketDesc>();
    (base + offset) as *mut NetPacketDesc
}

/// Write a value to an I/O port (triggers VMExit).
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

/// Issue a control command to the VMM and wait for the response.
///
/// 1. Write command fields to the `NetControlBlock` in shared memory.
/// 2. Write to `NET_CTRL_PORT` to trigger a VMExit.
/// 3. Block cooperatively until the VMM sets `status != Pending`.
fn issue_ctrl_command(setup: impl FnOnce(&mut NetControlBlock)) -> Result<u32, NetError> {
    // Acquire the control block lock — prevents concurrent control commands
    // from interleaving writes to the shared NetControlBlock.
    let _guard = CTRL_LOCK.lock();

    let block = ctrl_block();
    let result = unsafe {
        // Reset control block
        let mut cb = NetControlBlock::new();
        setup(&mut cb);
        cb.status = NetCtrlStatus::Pending as u8;

        // Write the entire control block via volatile
        ptr::write_volatile(block, cb);

        // Signal the VMM
        port_out_u16(NET_CTRL_PORT, cb.cmd as u16);

        // Wait for VMM response
        loop {
            let status = ptr::read_volatile(&(*block).status);
            match NetCtrlStatus::from(status) {
                NetCtrlStatus::Complete => {
                    let result_id = ptr::read_volatile(&(*block).result_conn_id);
                    break Ok(result_id);
                }
                NetCtrlStatus::Error => {
                    let err_code = ptr::read_volatile(&(*block).error_code);
                    break Err(NetError::from(err_code));
                }
                NetCtrlStatus::Pending => {
                    let _ = crate::thread::park_timeout(Duration::from_micros(50));
                }
            }
        }
    };

    result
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

// ── TcpStream ────────────────────────────────────────────────────────────

/// A TCP connection handle for guest applications.
///
/// Data is transferred via the shared-memory ring buffers. `send()` writes
/// inline packet data to the TX ring (zero-copy from guest perspective),
/// and `recv()` reads from the RX ring.
pub struct TcpStream {
    conn_id: u32,
}

impl TcpStream {
    /// Connect to a remote TCP endpoint.
    ///
    /// This is a control-path operation (causes a VMExit). The VMM creates
    /// a host-side TCP connection and returns a `conn_id`.
    ///
    /// # Arguments
    /// - `ip`: IPv4 address as a `u32` in host byte order (e.g., `0x7F000001` = 127.0.0.1)
    /// - `port`: TCP port number
    pub fn connect(addr: impl Into<SocketAddrV4>) -> Result<Self, NetError> {
        let addr = addr.into();
        let conn_id = issue_ctrl_command(|cb| {
            cb.cmd = NetCtrlCmd::Connect as u8;
            cb.remote_ip = addr.ip().into_u32();
            cb.remote_port = addr.port();
            cb.proto = 0; // TCP
        })?;
        Ok(Self { conn_id })
    }

    pub fn connect_raw(ip: u32, port: u16) -> Result<Self, NetError> {
        Self::connect((ip, port))
    }

    /// Send data over the connection.
    ///
    /// Writes data into the TX ring buffer. If the data is larger than MTU,
    /// it is split into multiple ring slots. Returns the number of bytes sent.
    ///
    /// The VMM reads this data directly from guest physical memory (zero-copy).
    pub fn send(&self, data: &[u8]) -> Result<usize, NetError> {
        if data.is_empty() {
            return Ok(0);
        }

        let mut sent = 0;
        let mut remaining = data;

        while !remaining.is_empty() {
            let chunk_len = core::cmp::min(remaining.len(), NET_MTU);

            loop {
                match self.try_send(&remaining[..chunk_len])? {
                    Some(written) => {
                        sent += written;
                        remaining = &remaining[written..];
                        break;
                    }
                    None => {
                        let _ = crate::thread::park_timeout(Duration::from_micros(50));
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

        let ring = tx_ring_header();
        let head = unsafe { ptr::read_volatile(&(*ring).head) };
        let tail = unsafe { ptr::read_volatile(&(*ring).tail) };
        let size = unsafe { ptr::read_volatile(&(*ring).size) };

        let next_head = (head + 1) & (size - 1);
        if next_head == tail {
            return Ok(None);
        }

        let chunk_len = core::cmp::min(data.len(), NET_MTU);
        let slot = tx_slot(head);
        unsafe {
            ptr::write_volatile(&mut (*slot).conn_id, self.conn_id);
            ptr::write_volatile(&mut (*slot).len, chunk_len as u16);
            ptr::write_volatile(&mut (*slot).flags, 0);

            let data_ptr = &mut (*slot).data as *mut [u8; NET_MTU] as *mut u8;
            core::ptr::copy_nonoverlapping(data.as_ptr(), data_ptr, chunk_len);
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

    /// Receive data from the connection.
    ///
    /// Reads data from the RX ring buffer. Blocks (via cooperative yield)
    /// until data is available. Returns the number of bytes read.
    ///
    /// The VMM writes incoming data directly into guest physical memory (zero-copy).
    pub fn recv(&self, buf: &mut [u8]) -> Result<usize, NetError> {
        if buf.is_empty() {
            return Ok(0);
        }

        loop {
            match self.try_recv(buf)? {
                Some(read) => return Ok(read),
                None => {
                    let _ = crate::thread::park_timeout(Duration::from_micros(50));
                }
            }
        }
    }

    pub fn try_recv(&self, buf: &mut [u8]) -> Result<Option<usize>, NetError> {
        if buf.is_empty() {
            return Ok(Some(0));
        }

        let ring = rx_ring_header();
        let head = unsafe { ptr::read_volatile(&(*ring).head) };
        let tail = unsafe { ptr::read_volatile(&(*ring).tail) };

        if head == tail {
            return Ok(None);
        }

        atomic::fence(Ordering::Acquire);
        let slot = rx_slot(tail);
        let pkt_conn_id = unsafe { ptr::read_volatile(&(*slot).conn_id) };
        let pkt_len = unsafe { ptr::read_volatile(&(*slot).len) } as usize;
        let pkt_flags = unsafe { ptr::read_volatile(&(*slot).flags) };

        debug_assert_eq!(
            pkt_conn_id, self.conn_id,
            "recv(): RX ring contains packet for conn_id {} but this stream is conn_id {}. \
             Multi-connection RX demux is not yet implemented.",
            pkt_conn_id, self.conn_id
        );

        let copy_len = core::cmp::min(pkt_len, buf.len());
        unsafe {
            let data_ptr = &(*slot).data as *const [u8; NET_MTU] as *const u8;
            core::ptr::copy_nonoverlapping(data_ptr, buf.as_mut_ptr(), copy_len);
        }

        let size = unsafe { ptr::read_volatile(&(*ring).size) };
        let next_tail = (tail + 1) & (size - 1);
        unsafe {
            ptr::write_volatile(&mut (*ring).tail, next_tail);
        }

        if pkt_flags & hyperflux_common::PKT_FLAG_FIN != 0 {
            return Ok(Some(copy_len));
        }

        Ok(Some(copy_len))
    }

    /// Close the connection.
    ///
    /// Sends a FIN packet via the TX ring and issues a Close control command.
    /// The actual work is done by `Drop`; this is a convenience method that
    /// makes the intent explicit.
    pub fn close(self) {
        // `self` is consumed — Drop will fire automatically and handle cleanup.
        drop(self);
    }

    /// Returns the connection ID assigned by the VMM.
    pub fn conn_id(&self) -> u32 {
        self.conn_id
    }
}

impl Drop for TcpStream {
    fn drop(&mut self) {
        // Send FIN via TX ring
        let ring = tx_ring_header();
        loop {
            let head = unsafe { ptr::read_volatile(&(*ring).head) };
            let tail = unsafe { ptr::read_volatile(&(*ring).tail) };
            let size = unsafe { ptr::read_volatile(&(*ring).size) };
            let next_head = (head + 1) & (size - 1);

            if next_head != tail {
                let slot = tx_slot(head);
                unsafe {
                    ptr::write_volatile(&mut (*slot).conn_id, self.conn_id);
                    ptr::write_volatile(&mut (*slot).len, 0);
                    ptr::write_volatile(&mut (*slot).flags, hyperflux_common::PKT_FLAG_FIN);
                }
                atomic::fence(Ordering::Release);
                let was_empty = head == tail;
                unsafe {
                    ptr::write_volatile(&mut (*ring).head, next_head);
                }
                if was_empty {
                    port_out_u16(NET_DOORBELL_PORT, 0);
                }
                break;
            }
            let _ = crate::thread::park_timeout(Duration::from_micros(50));
        }

        // Issue Close control command
        let _ = issue_ctrl_command(|cb| {
            cb.cmd = NetCtrlCmd::Close as u8;
            cb.conn_id = self.conn_id;
        });
    }
}

// ── TcpListener ──────────────────────────────────────────────────────────

/// A TCP listener handle for accepting incoming connections.
pub struct TcpListener {
    conn_id: u32,
}

impl TcpListener {
    /// Bind and listen on a local TCP port.
    ///
    /// # Arguments
    /// - `port`: Local TCP port to listen on
    /// - `backlog`: Maximum number of pending connections
    pub fn bind(port: u16, backlog: u32) -> Result<Self, NetError> {
        // First bind
        let bind_id = issue_ctrl_command(|cb| {
            cb.cmd = NetCtrlCmd::Bind as u8;
            cb.local_port = port;
            cb.proto = 0; // TCP
        })?;

        // Then listen
        let conn_id = issue_ctrl_command(|cb| {
            cb.cmd = NetCtrlCmd::Listen as u8;
            cb.conn_id = bind_id;
            cb.backlog = backlog.min(255) as u8;
        })?;

        Ok(Self { conn_id })
    }

    /// Accept an incoming connection.
    ///
    /// Blocks (via cooperative yield) until a connection is available.
    pub fn accept(&self) -> Result<TcpStream, NetError> {
        loop {
            match self.try_accept()? {
                Some(stream) => return Ok(stream),
                None => {
                    let _ = crate::thread::park_timeout(Duration::from_micros(50));
                }
            }
        }
    }

    pub fn try_accept(&self) -> Result<Option<TcpStream>, NetError> {
        let block = ctrl_block();
        let _guard = CTRL_LOCK.lock();
        let result = unsafe {
            let existing_cmd = NetCtrlCmd::from(ptr::read_volatile(&(*block).cmd));
            let existing_conn_id = ptr::read_volatile(&(*block).conn_id);
            let existing_status = NetCtrlStatus::from(ptr::read_volatile(&(*block).status));

            if existing_cmd == NetCtrlCmd::Accept && existing_conn_id == self.conn_id {
                match existing_status {
                    NetCtrlStatus::Complete => {
                        let accepted_conn_id = ptr::read_volatile(&(*block).result_conn_id);
                        ptr::write_volatile(block, NetControlBlock::new());
                        return Ok(Some(TcpStream {
                            conn_id: accepted_conn_id,
                        }));
                    }
                    NetCtrlStatus::Error => {
                        let err_code = ptr::read_volatile(&(*block).error_code);
                        ptr::write_volatile(block, NetControlBlock::new());
                        return Err(NetError::from(err_code));
                    }
                    NetCtrlStatus::Pending => {}
                }
            }

            let mut cb = NetControlBlock::new();
            cb.cmd = NetCtrlCmd::Accept as u8;
            cb.conn_id = self.conn_id;
            cb.status = NetCtrlStatus::Pending as u8;
            ptr::write_volatile(block, cb);
            port_out_u16(NET_CTRL_PORT, cb.cmd as u16);

            match NetCtrlStatus::from(ptr::read_volatile(&(*block).status)) {
                NetCtrlStatus::Complete => {
                    let conn_id = ptr::read_volatile(&(*block).result_conn_id);
                    Ok(Some(TcpStream { conn_id }))
                }
                NetCtrlStatus::Error => {
                    let err_code = ptr::read_volatile(&(*block).error_code);
                    Err(NetError::from(err_code))
                }
                NetCtrlStatus::Pending => Ok(None),
            }
        };
        result
    }

    /// Close the listener.
    pub fn close(self) {
        // Drop impl handles the actual close
        drop(self);
    }
}

impl Drop for TcpListener {
    fn drop(&mut self) {
        let _ = issue_ctrl_command(|cb| {
            cb.cmd = NetCtrlCmd::Close as u8;
            cb.conn_id = self.conn_id;
        });
    }
}

// ── Convenience functions ────────────────────────────────────────────────

/// Connect to a remote TCP endpoint (convenience wrapper).
pub fn tcp_connect(addr: impl Into<SocketAddrV4>) -> Result<TcpStream, NetError> {
    TcpStream::connect(addr)
}

/// Listen on a local TCP port (convenience wrapper).
pub fn tcp_listen(port: u16, backlog: u32) -> Result<TcpListener, NetError> {
    TcpListener::bind(port, backlog)
}

/// Initialize the network subsystem ring buffers.
///
/// Called once during FluxOS boot (from vCPU 0 only). Computes the net region
/// base from the actual VM memory size and sets up the TX and RX ring headers
/// in shared memory.
pub fn init_net(memory_size: u64) {
    let base = net_region_base(memory_size);
    NET_BASE.store(base, core::sync::atomic::Ordering::Release);

    unsafe {
        let tx = tx_ring_header();
        ptr::write_volatile(tx, NetRingHeader::new(hyperflux_common::NET_RING_SLOTS));

        let rx = rx_ring_header();
        ptr::write_volatile(rx, NetRingHeader::new(hyperflux_common::NET_RING_SLOTS));

        let cb = ctrl_block();
        ptr::write_volatile(cb, NetControlBlock::new());
    }
}
