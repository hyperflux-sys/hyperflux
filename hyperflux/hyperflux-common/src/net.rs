//! Networking protocol definitions for FluxOS-VMM communication.
//!
//! This module defines the shared data structures used by both the guest (FluxOS)
//! and the host (VMM) for zero-copy network I/O over shared memory ring buffers.
//!
//! # Architecture
//!
//! ```text
//!  ┌─────────────────────────────────────────────────────────┐
//!  │                   FluxOS (Guest)                        │
//!  │                                                         │
//!  │  Guest App ──→ net::send() ──→ TX Ring (shared memory)  │
//!  │  Guest App ←── net::recv() ←── RX Ring (shared memory)  │
//!  │                             ↓                           │
//!  │        port_out(NET_DOORBELL) when ring was empty        │
//!  └────────────────────────────┬────────────────────────────┘
//!                               │ VMExit (rare, batched)
//!  ┌────────────────────────────┴────────────────────────────┐
//!  │                    Fluxion VMM (Host)                    │
//!  │                                                         │
//!  │  NetBackend reads TX ring at host_addr+offset (0 copy)  │
//!  │  NetBackend writes RX ring at host_addr+offset (0 copy) │
//!  └─────────────────────────────────────────────────────────┘
//! ```
//!
//! # Zero-Copy
//!
//! Guest physical memory is mapped at the host's `host_addr` via KVM
//! `SET_USER_MEMORY_REGION`. The ring buffers reside within this shared
//! mapping, so all data written by the guest is directly readable by the
//! VMM without any copy—and vice versa.
//!
//! # Memory Layout (inline at end of heap pool)
//!
//! ```text
//! 0x1FF0000  ┌──────────────────────┐  NET_REGION_BASE
//!            │  NetControlBlock      │  64 bytes, cache-line aligned
//! 0x1FF0040  ├──────────────────────┤
//!            │  TX NetRingHeader     │  64 bytes
//! 0x1FF0080  ├──────────────────────┤
//!            │  TX Ring Slots        │  NET_RING_SLOTS × sizeof(NetPacketDesc)
//!            │  (16 × 1516 = 24256) │
//! 0x1FF5F00  ├──────────────────────┤  (approx, aligned)
//!            │  RX NetRingHeader     │  64 bytes
//!            ├──────────────────────┤
//!            │  RX Ring Slots        │  NET_RING_SLOTS × sizeof(NetPacketDesc)
//! 0x1FFBE00  └──────────────────────┘  (approx)
//! ```

// ── Memory region constants ──────────────────────────────────────────────

/// Base GPA for the network I/O region in the **default 32 MB** VM layout.
/// For VMs with more memory, use [`net_region_base(memory_size)`] instead.
///
/// Carved from the end of the 32MB heap pool.
/// Heap pool shrinks from `0x400000–0x2000000` to `0x400000–0x1FF0000`.
pub const NET_REGION_BASE: u64 = 0x1FF0000;

/// Compute the net region base address for a given VM memory size.
/// The net region always occupies the last [`NET_REGION_SIZE`] bytes of guest memory.
#[inline]
pub const fn net_region_base(memory_size: u64) -> u64 {
    memory_size - NET_REGION_SIZE
}

/// Total size of the network region in bytes (64KB).
pub const NET_REGION_SIZE: u64 = 0x10000;

/// Offset of the `NetControlBlock` from `NET_REGION_BASE`.
pub const NET_CONTROL_BLOCK_OFFSET: u64 = 0x0;

/// Offset of the TX ring header from `NET_REGION_BASE`.
pub const NET_TX_RING_OFFSET: u64 = 0x40;

/// Offset of the RX ring header from `NET_REGION_BASE`.
/// Placed at the midpoint of the region to give each ring ~32KB.
pub const NET_RX_RING_OFFSET: u64 = 0x8000;

/// Number of slots per ring (must be a power of 2).
pub const NET_RING_SLOTS: u32 = 16;

/// Maximum inline packet data size (Ethernet MTU).
pub const NET_MTU: usize = 1500;

// ── I/O ports ────────────────────────────────────────────────────────────

/// I/O port for doorbell notifications (guest → host).
///
/// Guest writes to this port to wake the VMM when the TX ring transitions
/// from empty to non-empty. This is the only VMExit in the data path.
///
/// Must not collide with the control-plane or shutdown ports.
pub const NET_DOORBELL_PORT: u16 = 0x521;

/// I/O port for control commands (guest → host).
///
/// Guest writes a control command index to this port, which causes a VMExit.
/// The VMM reads the full command from the `NetControlBlock` in shared memory.
pub const NET_CTRL_PORT: u16 = 0x530;

const _: () = assert!(NET_DOORBELL_PORT != crate::control::CONTROL_PORT);
const _: () = assert!(NET_DOORBELL_PORT != crate::control::SHUTDOWN_PORT);
const _: () = assert!(NET_CTRL_PORT != crate::control::CONTROL_PORT);
const _: () = assert!(NET_CTRL_PORT != crate::control::SHUTDOWN_PORT);
const _: () = assert!(NET_DOORBELL_PORT != NET_CTRL_PORT);

// ── Ring buffer structures ───────────────────────────────────────────────

/// Ring buffer header, shared between guest and host.
///
/// Uses explicit `u32` fields instead of `AtomicU32` because this struct lives
/// in guest physical memory and is accessed via volatile reads/writes on both
/// sides. Atomicity is guaranteed by the x86 architecture for naturally-aligned
/// 32-bit loads/stores, and ordering is provided by the VMExit/VMEnter barrier.
///
/// # Producer/Consumer protocol
///
/// - **TX ring**: Guest produces (advances `head`), VMM consumes (advances `tail`).
/// - **RX ring**: VMM produces (advances `head`), Guest consumes (advances `tail`).
///
/// Ring is empty when `head == tail`.
/// Ring is full when `(head + 1) % size == tail`.
#[repr(C, align(64))]
#[derive(Debug, Clone, Copy)]
pub struct NetRingHeader {
    /// Producer index — points to the next slot to write.
    pub head: u32,
    /// Consumer index — points to the next slot to read.
    pub tail: u32,
    /// Number of slots in the ring (must be a power of 2).
    pub size: u32,
    /// Ring flags (see `RING_FLAG_*` constants).
    pub flags: u32,
    /// Reserved for future use (pads to 64-byte cache line).
    pub _reserved: [u8; 48],
}

/// Flag: set by producer when doorbell is needed (ring was empty).
pub const RING_FLAG_NEEDS_NOTIFY: u32 = 1 << 0;

impl NetRingHeader {
    /// Create a new ring header with the given number of slots.
    pub const fn new(size: u32) -> Self {
        Self {
            head: 0,
            tail: 0,
            size,
            flags: 0,
            _reserved: [0u8; 48],
        }
    }

    /// Returns `true` if the ring is empty (head == tail).
    #[inline]
    pub const fn is_empty(&self) -> bool {
        self.head == self.tail
    }

    /// Returns `true` if the ring is full.
    #[inline]
    pub const fn is_full(&self) -> bool {
        self.next_index(self.head) == self.tail
    }

    /// Returns the number of occupied slots.
    #[inline]
    pub const fn len(&self) -> u32 {
        if self.head >= self.tail {
            self.head - self.tail
        } else {
            self.size - self.tail + self.head
        }
    }

    /// Returns the number of free slots available for writing.
    #[inline]
    pub const fn available(&self) -> u32 {
        self.size - 1 - self.len()
    }

    /// Compute the next index with wraparound (uses mask for power-of-2 sizes).
    #[inline]
    pub const fn next_index(&self, index: u32) -> u32 {
        (index + 1) & (self.size - 1)
    }

    /// Returns `true` if the NEEDS_NOTIFY flag is set.
    #[inline]
    pub const fn needs_notify(&self) -> bool {
        (self.flags & RING_FLAG_NEEDS_NOTIFY) != 0
    }
}

// ── Packet descriptor ────────────────────────────────────────────────────

/// Packet descriptor stored in a ring slot.
///
/// Contains a connection identifier, metadata flags, and inline packet data.
/// The data is stored inline (up to MTU) to enable zero-copy: the VMM reads
/// this struct directly from guest physical memory at `host_addr + offset`.
#[repr(C)]
#[derive(Clone, Copy)]
pub struct NetPacketDesc {
    /// Connection ID assigned by the VMM on connect/accept.
    pub conn_id: u32,
    /// Length of valid data in `data` (0..=NET_MTU).
    pub len: u16,
    /// Packet flags (see `PKT_FLAG_*` constants).
    pub flags: u16,
    /// Inline packet payload (MTU-sized).
    pub data: [u8; NET_MTU],
}

/// Flag: this packet signals a FIN (connection close by sender).
pub const PKT_FLAG_FIN: u16 = 1 << 0;
/// Flag: this packet signals a RST (connection reset).
pub const PKT_FLAG_RST: u16 = 1 << 1;
/// Flag: VMM → guest acknowledgement of a successful connect.
pub const PKT_FLAG_CONNECT_OK: u16 = 1 << 2;
/// Flag: VMM → guest acknowledgement of a failed connect.
pub const PKT_FLAG_CONNECT_ERR: u16 = 1 << 3;
/// Flag: VMM → guest notification of a new accepted connection.
pub const PKT_FLAG_ACCEPT_OK: u16 = 1 << 4;

impl NetPacketDesc {
    /// Create an empty packet descriptor.
    pub const fn empty() -> Self {
        Self {
            conn_id: 0,
            len: 0,
            flags: 0,
            data: [0u8; NET_MTU],
        }
    }
}

impl core::fmt::Debug for NetPacketDesc {
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        f.debug_struct("NetPacketDesc")
            .field("conn_id", &self.conn_id)
            .field("len", &self.len)
            .field("flags", &format_args!("{:#06x}", self.flags))
            .field(
                "data",
                &format_args!(
                    "[{}; first {:?}]",
                    self.len,
                    &self.data[..core::cmp::min(self.len as usize, 16)]
                ),
            )
            .finish()
    }
}

// ── Control block ────────────────────────────────────────────────────────

/// Network control block in shared memory.
///
/// Used for control-path commands (connect, bind, listen, accept, close).
/// The guest writes a command to this block, then writes to `NET_CTRL_PORT`
/// to trigger a VMExit. The VMM reads the command, executes it, and writes
/// the response back to this block.
///
/// This is a cold path — VMExits are acceptable for connection setup/teardown.
#[repr(C, align(64))]
#[derive(Debug, Clone, Copy)]
pub struct NetControlBlock {
    /// Command tag (see `NetCtrlCmd`).
    pub cmd: u8,
    /// Command status: 0 = pending, 1 = complete, 2 = error.
    pub status: u8,
    /// Padding for alignment.
    pub _pad: [u8; 2],

    /// Connection ID (used by commands that operate on existing connections).
    pub conn_id: u32,

    /// Remote IPv4 address (for Connect).
    pub remote_ip: u32,
    /// Remote port (for Connect).
    pub remote_port: u16,
    /// Local port (for Bind/Listen).
    pub local_port: u16,
    /// Protocol: 0 = TCP, 1 = UDP (future).
    pub proto: u8,
    /// Backlog for Listen.
    pub backlog: u8,
    /// Shutdown mode: 0 = read, 1 = write, 2 = both.
    pub shutdown_how: u8,
    /// Padding.
    pub _pad2: u8,

    /// Result connection ID (returned by Connect/Accept).
    pub result_conn_id: u32,
    /// Error code (0 = success).
    pub error_code: u32,

    /// Reserved for future use.
    pub _reserved: [u8; 24],
}

/// Control command types.
#[repr(u8)]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum NetCtrlCmd {
    /// No command.
    None = 0,
    /// Connect to a remote address (TCP). Writes result to `result_conn_id`.
    Connect = 1,
    /// Bind a local port.
    Bind = 2,
    /// Listen on a bound port.
    Listen = 3,
    /// Accept a connection from a listener.
    Accept = 4,
    /// Close a connection.
    Close = 5,
    /// Shutdown a connection (half-close).
    Shutdown = 6,
}

impl From<u8> for NetCtrlCmd {
    fn from(value: u8) -> Self {
        match value {
            1 => NetCtrlCmd::Connect,
            2 => NetCtrlCmd::Bind,
            3 => NetCtrlCmd::Listen,
            4 => NetCtrlCmd::Accept,
            5 => NetCtrlCmd::Close,
            6 => NetCtrlCmd::Shutdown,
            _ => NetCtrlCmd::None,
        }
    }
}

/// Control command status values.
#[repr(u8)]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum NetCtrlStatus {
    /// Command pending (guest has written, VMM hasn't processed).
    Pending = 0,
    /// Command completed successfully.
    Complete = 1,
    /// Command failed (see `error_code`).
    Error = 2,
}

impl From<u8> for NetCtrlStatus {
    fn from(value: u8) -> Self {
        match value {
            1 => NetCtrlStatus::Complete,
            2 => NetCtrlStatus::Error,
            _ => NetCtrlStatus::Pending,
        }
    }
}

/// Error codes for control commands.
#[repr(u32)]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum NetError {
    /// No error.
    Success = 0,
    /// Connection refused.
    ConnectionRefused = 1,
    /// Address already in use.
    AddrInUse = 2,
    /// Connection ID not found.
    BadConnId = 3,
    /// Operation timed out.
    TimedOut = 4,
    /// Network unreachable.
    NetworkUnreachable = 5,
    /// Too many open connections.
    TooManyConns = 6,
    /// Invalid argument.
    InvalidArg = 7,
    /// Internal error.
    Internal = 255,
}

impl From<u32> for NetError {
    fn from(value: u32) -> Self {
        match value {
            0 => NetError::Success,
            1 => NetError::ConnectionRefused,
            2 => NetError::AddrInUse,
            3 => NetError::BadConnId,
            4 => NetError::TimedOut,
            5 => NetError::NetworkUnreachable,
            6 => NetError::TooManyConns,
            7 => NetError::InvalidArg,
            _ => NetError::Internal,
        }
    }
}

impl core::fmt::Display for NetError {
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        match self {
            NetError::Success => write!(f, "success"),
            NetError::ConnectionRefused => write!(f, "connection refused"),
            NetError::AddrInUse => write!(f, "address already in use"),
            NetError::BadConnId => write!(f, "bad connection ID"),
            NetError::TimedOut => write!(f, "operation timed out"),
            NetError::NetworkUnreachable => write!(f, "network unreachable"),
            NetError::TooManyConns => write!(f, "too many open connections"),
            NetError::InvalidArg => write!(f, "invalid argument"),
            NetError::Internal => write!(f, "internal error"),
        }
    }
}

impl NetControlBlock {
    /// Create an empty control block.
    pub const fn new() -> Self {
        Self {
            cmd: NetCtrlCmd::None as u8,
            status: NetCtrlStatus::Pending as u8,
            _pad: [0u8; 2],
            conn_id: 0,
            remote_ip: 0,
            remote_port: 0,
            local_port: 0,
            proto: 0,
            backlog: 0,
            shutdown_how: 0,
            _pad2: 0,
            result_conn_id: 0,
            error_code: 0,
            _reserved: [0u8; 24],
        }
    }

    /// Get the command as an enum.
    pub fn cmd(&self) -> NetCtrlCmd {
        NetCtrlCmd::from(self.cmd)
    }

    /// Get the status as an enum.
    pub fn status(&self) -> NetCtrlStatus {
        NetCtrlStatus::from(self.status)
    }

    /// Get the error code as an enum.
    pub fn error(&self) -> NetError {
        NetError::from(self.error_code)
    }
}

impl Default for NetControlBlock {
    fn default() -> Self {
        Self::new()
    }
}

// ── Helper functions ─────────────────────────────────────────────────────

/// Compute the GPA of the TX ring's first slot.
#[inline]
pub const fn tx_ring_slots_base() -> u64 {
    NET_REGION_BASE + NET_TX_RING_OFFSET + core::mem::size_of::<NetRingHeader>() as u64
}

/// Compute the GPA of the RX ring's first slot.
#[inline]
pub const fn rx_ring_slots_base() -> u64 {
    NET_REGION_BASE + NET_RX_RING_OFFSET + core::mem::size_of::<NetRingHeader>() as u64
}

/// Compute the GPA of a specific TX ring slot.
#[inline]
pub const fn tx_slot_addr(index: u32) -> u64 {
    tx_ring_slots_base() + (index as u64) * core::mem::size_of::<NetPacketDesc>() as u64
}

/// Compute the GPA of a specific RX ring slot.
#[inline]
pub const fn rx_slot_addr(index: u32) -> u64 {
    rx_ring_slots_base() + (index as u64) * core::mem::size_of::<NetPacketDesc>() as u64
}

// ── Compile-time validation ──────────────────────────────────────────────

// Ensure ring header is cache-line sized.
const _: () = assert!(core::mem::size_of::<NetRingHeader>() == 64);
const _: () = assert!(core::mem::align_of::<NetRingHeader>() == 64);

// Ensure control block is cache-line sized.
const _: () = assert!(core::mem::size_of::<NetControlBlock>() == 64);
const _: () = assert!(core::mem::align_of::<NetControlBlock>() == 64);

// Ensure packet descriptor size is as expected.
const _: () = assert!(core::mem::size_of::<NetPacketDesc>() == 1508);

// Ensure ring slots fit within the 32KB half-region.
// TX: header (64) + 16 × 1508 = 64 + 24128 = 24192 bytes < 32768 ✓
const _: () = assert!(
    core::mem::size_of::<NetRingHeader>() as u64
        + (NET_RING_SLOTS as u64) * core::mem::size_of::<NetPacketDesc>() as u64
        <= (NET_RX_RING_OFFSET - NET_TX_RING_OFFSET)
);

// Ensure RX ring fits within the remaining region.
const _: () = assert!(
    NET_RX_RING_OFFSET
        + core::mem::size_of::<NetRingHeader>() as u64
        + (NET_RING_SLOTS as u64) * core::mem::size_of::<NetPacketDesc>() as u64
        <= NET_REGION_SIZE
);

// Ensure NET_RING_SLOTS is a power of 2 (required for mask-based wraparound).
const _: () = assert!(NET_RING_SLOTS > 0 && (NET_RING_SLOTS & (NET_RING_SLOTS - 1)) == 0);

// Ensure net region starts within the default 32MB VM memory.
const _: () = assert!(NET_REGION_BASE + NET_REGION_SIZE <= 0x2000000);

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_ring_header_empty() {
        let ring = NetRingHeader::new(16);
        assert!(ring.is_empty());
        assert!(!ring.is_full());
        assert_eq!(ring.len(), 0);
        assert_eq!(ring.available(), 15); // size - 1
    }

    #[test]
    fn test_ring_header_full() {
        let mut ring = NetRingHeader::new(16);
        // Advance head to size - 1 (fill 15 slots, leaving tail at 0)
        ring.head = 15;
        assert!(ring.is_full());
        assert!(!ring.is_empty());
        assert_eq!(ring.len(), 15);
        assert_eq!(ring.available(), 0);
    }

    #[test]
    fn test_ring_header_wraparound() {
        let mut ring = NetRingHeader::new(16);
        ring.head = 3;
        ring.tail = 14;
        // slots used: 14,15,0,1,2 — wait, head=3, tail=14
        // len = size - tail + head = 16 - 14 + 3 = 5
        assert_eq!(ring.len(), 5);
        assert_eq!(ring.available(), 10); // 15 - 5
        assert!(!ring.is_empty());
        assert!(!ring.is_full());
    }

    #[test]
    fn test_ring_next_index_wraps() {
        let ring = NetRingHeader::new(16);
        assert_eq!(ring.next_index(0), 1);
        assert_eq!(ring.next_index(14), 15);
        assert_eq!(ring.next_index(15), 0); // wrap
    }

    #[test]
    fn test_control_block_cmd_conversion() {
        assert_eq!(NetCtrlCmd::from(0), NetCtrlCmd::None);
        assert_eq!(NetCtrlCmd::from(1), NetCtrlCmd::Connect);
        assert_eq!(NetCtrlCmd::from(2), NetCtrlCmd::Bind);
        assert_eq!(NetCtrlCmd::from(3), NetCtrlCmd::Listen);
        assert_eq!(NetCtrlCmd::from(4), NetCtrlCmd::Accept);
        assert_eq!(NetCtrlCmd::from(5), NetCtrlCmd::Close);
        assert_eq!(NetCtrlCmd::from(6), NetCtrlCmd::Shutdown);
        assert_eq!(NetCtrlCmd::from(255), NetCtrlCmd::None);
    }

    #[test]
    fn test_control_block_status_conversion() {
        assert_eq!(NetCtrlStatus::from(0), NetCtrlStatus::Pending);
        assert_eq!(NetCtrlStatus::from(1), NetCtrlStatus::Complete);
        assert_eq!(NetCtrlStatus::from(2), NetCtrlStatus::Error);
        assert_eq!(NetCtrlStatus::from(99), NetCtrlStatus::Pending);
    }

    #[test]
    fn test_error_conversion() {
        assert_eq!(NetError::from(0), NetError::Success);
        assert_eq!(NetError::from(1), NetError::ConnectionRefused);
        assert_eq!(NetError::from(7), NetError::InvalidArg);
        assert_eq!(NetError::from(999), NetError::Internal);
    }

    #[test]
    fn test_slot_address_computation() {
        let tx_base = tx_ring_slots_base();
        assert_eq!(tx_base, NET_REGION_BASE + NET_TX_RING_OFFSET + 64);

        let slot_size = core::mem::size_of::<NetPacketDesc>() as u64;
        assert_eq!(tx_slot_addr(0), tx_base);
        assert_eq!(tx_slot_addr(1), tx_base + slot_size);
        assert_eq!(tx_slot_addr(15), tx_base + 15 * slot_size);
    }

    #[test]
    fn test_packet_desc_empty() {
        let pkt = NetPacketDesc::empty();
        assert_eq!(pkt.conn_id, 0);
        assert_eq!(pkt.len, 0);
        assert_eq!(pkt.flags, 0);
    }

    #[test]
    fn test_net_region_layout_does_not_overlap_heap() {
        assert!(NET_REGION_BASE >= crate::STACK_TOP);
        assert!(NET_REGION_BASE + NET_REGION_SIZE <= 0x2000000);
    }

    #[test]
    fn test_net_region_base_scales_with_memory() {
        // 32 MB default → same as NET_REGION_BASE constant
        assert_eq!(net_region_base(0x2000000), NET_REGION_BASE);
        // 256 MB
        assert_eq!(net_region_base(0x10000000), 0x10000000 - NET_REGION_SIZE);
        // 1 GB
        assert_eq!(net_region_base(0x4000_0000), 0x4000_0000 - NET_REGION_SIZE);
    }

    #[test]
    fn test_net_ports_do_not_conflict_with_control_ports() {
        assert_ne!(NET_DOORBELL_PORT, crate::control::CONTROL_PORT);
        assert_ne!(NET_DOORBELL_PORT, crate::control::SHUTDOWN_PORT);
        assert_ne!(NET_CTRL_PORT, crate::control::CONTROL_PORT);
        assert_ne!(NET_CTRL_PORT, crate::control::SHUTDOWN_PORT);
        assert_ne!(NET_DOORBELL_PORT, NET_CTRL_PORT);
    }

    #[test]
    fn test_needs_notify_flag() {
        let mut ring = NetRingHeader::new(16);
        assert!(!ring.needs_notify());
        ring.flags |= RING_FLAG_NEEDS_NOTIFY;
        assert!(ring.needs_notify());
    }
}
