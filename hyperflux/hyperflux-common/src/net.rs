//! Shared networking ABI for FluxOS <-> host communication.
//!
//! The first mature layout keeps a para-virtual shared-memory transport, but
//! replaces the old single control block plus inline packet descriptors with a
//! queue-group ABI:
//!
//! - one command ring (guest -> host)
//! - one completion ring (host -> guest)
//! - one TX descriptor ring (guest -> host)
//! - one RX descriptor ring (host -> guest)
//! - one host-owned connection table
//! - one shared packet arena with fixed-size buffer slots
//!
//! v1 intentionally instantiates only one queue shard per VM. The ABI shape is
//! already queue-group friendly so the host can add more shards later without
//! another transport redesign.

// ── Memory region constants ──────────────────────────────────────────────

/// Base GPA for the network I/O region in the default 32 MiB VM layout.
pub const NET_REGION_BASE: u64 = 0x01E0_0000;

/// Total size of the network region in bytes (2 MiB).
pub const NET_REGION_SIZE: u64 = 0x20_0000;

/// Shared ABI version for the network layout.
pub const NET_ABI_VERSION: u32 = 1;

/// Number of queue shards provisioned by the ABI.
pub const NET_QUEUE_SHARDS: u32 = 1;

/// Ring length for TX/RX descriptor queues.
pub const NET_DESC_RING_LEN: u32 = 256;

/// Ring length for command/completion queues.
pub const NET_CTRL_RING_LEN: u32 = 64;

/// Size of each fixed packet buffer in the shared arena.
pub const NET_PACKET_BUF_SIZE: usize = 2048;

/// Maximum host-visible connection or listener IDs.
pub const NET_MAX_CONNS: u32 = 256;

/// Number of TX packet buffers reserved in the shared arena.
pub const NET_TX_PACKET_SLOTS: u32 = NET_DESC_RING_LEN;

/// Number of RX packet buffers reserved in the shared arena.
pub const NET_RX_PACKET_SLOTS: u32 = NET_DESC_RING_LEN;

/// Total number of packet buffers in the shared arena.
pub const NET_PACKET_SLOT_COUNT: u32 = NET_TX_PACKET_SLOTS + NET_RX_PACKET_SLOTS;

const fn align_up(value: u64, align: u64) -> u64 {
    debug_assert!(align.is_power_of_two());
    (value + align - 1) & !(align - 1)
}

// ── I/O ports ────────────────────────────────────────────────────────────

/// Guest -> host doorbell for TX descriptors.
pub const NET_DOORBELL_PORT: u16 = 0x521;

/// Guest -> host doorbell for command-ring work.
pub const NET_CTRL_PORT: u16 = 0x530;

const _: () = assert!(NET_DOORBELL_PORT != crate::control::CONTROL_PORT);
const _: () = assert!(NET_DOORBELL_PORT != crate::control::SHUTDOWN_PORT);
const _: () = assert!(NET_CTRL_PORT != crate::control::CONTROL_PORT);
const _: () = assert!(NET_CTRL_PORT != crate::control::SHUTDOWN_PORT);
const _: () = assert!(NET_DOORBELL_PORT != NET_CTRL_PORT);

// ── Generic queue header ─────────────────────────────────────────────────

/// Shared ring header used by command, completion, TX, and RX queues.
#[repr(C, align(64))]
#[derive(Debug, Clone, Copy)]
pub struct NetQueueHeader {
    /// Producer index.
    pub head: u32,
    /// Consumer index.
    pub tail: u32,
    /// Ring size (must be a power of two).
    pub size: u32,
    /// Flags (see `NET_QUEUE_FLAG_*`).
    pub flags: u32,
    pub _reserved: [u8; 48],
}

/// Ring flag: producer would like a doorbell notification.
pub const NET_QUEUE_FLAG_NEEDS_NOTIFY: u32 = 1 << 0;

impl NetQueueHeader {
    pub const fn new(size: u32) -> Self {
        Self {
            head: 0,
            tail: 0,
            size,
            flags: 0,
            _reserved: [0u8; 48],
        }
    }

    #[inline]
    pub const fn is_empty(&self) -> bool {
        self.head == self.tail
    }

    #[inline]
    pub const fn next_index(&self, index: u32) -> u32 {
        (index + 1) & (self.size - 1)
    }

    #[inline]
    pub const fn is_full(&self) -> bool {
        self.next_index(self.head) == self.tail
    }
}

// ── Region header ────────────────────────────────────────────────────────

/// Shared header at the beginning of the network region.
#[repr(C, align(64))]
#[derive(Debug, Clone, Copy)]
pub struct NetRegionHeader {
    pub abi_version: u32,
    pub queue_shards: u16,
    pub flags: u16,
    pub command_ring_offset: u32,
    pub completion_ring_offset: u32,
    pub tx_queue_offset: u32,
    pub rx_queue_offset: u32,
    pub conn_table_offset: u32,
    pub packet_arena_offset: u32,
    pub packet_buf_size: u32,
    pub packet_slot_count: u32,
    pub tx_packet_slots: u32,
    pub rx_packet_slots: u32,
    pub _reserved: [u8; 12],
}

impl NetRegionHeader {
    pub const fn new() -> Self {
        Self {
            abi_version: NET_ABI_VERSION,
            queue_shards: NET_QUEUE_SHARDS as u16,
            flags: 0,
            command_ring_offset: NET_COMMAND_RING_OFFSET as u32,
            completion_ring_offset: NET_COMPLETION_RING_OFFSET as u32,
            tx_queue_offset: NET_TX_QUEUE_OFFSET as u32,
            rx_queue_offset: NET_RX_QUEUE_OFFSET as u32,
            conn_table_offset: NET_CONN_TABLE_OFFSET as u32,
            packet_arena_offset: NET_PACKET_ARENA_OFFSET as u32,
            packet_buf_size: NET_PACKET_BUF_SIZE as u32,
            packet_slot_count: NET_PACKET_SLOT_COUNT,
            tx_packet_slots: NET_TX_PACKET_SLOTS,
            rx_packet_slots: NET_RX_PACKET_SLOTS,
            _reserved: [0u8; 12],
        }
    }
}

impl Default for NetRegionHeader {
    fn default() -> Self {
        Self::new()
    }
}

// ── Control path ─────────────────────────────────────────────────────────

#[repr(u8)]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum NetCmdKind {
    None = 0,
    Connect = 1,
    Bind = 2,
    Listen = 3,
    Accept = 4,
    Close = 5,
    Shutdown = 6,
}

impl From<u8> for NetCmdKind {
    fn from(value: u8) -> Self {
        match value {
            1 => Self::Connect,
            2 => Self::Bind,
            3 => Self::Listen,
            4 => Self::Accept,
            5 => Self::Close,
            6 => Self::Shutdown,
            _ => Self::None,
        }
    }
}

#[repr(C, align(32))]
#[derive(Debug, Clone, Copy)]
pub struct NetCommand {
    pub seq: u32,
    pub kind: u8,
    pub proto: u8,
    pub backlog: u8,
    pub shutdown_how: u8,
    pub conn_id: u32,
    pub remote_ip: u32,
    pub remote_port: u16,
    pub local_port: u16,
    pub _reserved: [u8; 12],
}

impl NetCommand {
    pub const fn new(kind: NetCmdKind, seq: u32) -> Self {
        Self {
            seq,
            kind: kind as u8,
            proto: 0,
            backlog: 0,
            shutdown_how: 0,
            conn_id: 0,
            remote_ip: 0,
            remote_port: 0,
            local_port: 0,
            _reserved: [0u8; 12],
        }
    }

    pub fn kind(&self) -> NetCmdKind {
        NetCmdKind::from(self.kind)
    }
}

#[repr(u8)]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum NetCompletionStatus {
    Pending = 0,
    Complete = 1,
    Error = 2,
}

impl From<u8> for NetCompletionStatus {
    fn from(value: u8) -> Self {
        match value {
            1 => Self::Complete,
            2 => Self::Error,
            _ => Self::Pending,
        }
    }
}

#[repr(C, align(32))]
#[derive(Debug, Clone, Copy)]
pub struct NetCompletion {
    pub seq: u32,
    pub kind: u8,
    pub status: u8,
    pub _pad0: [u8; 2],
    pub conn_id: u32,
    pub error_code: u32,
    pub _reserved: [u8; 16],
}

impl NetCompletion {
    pub const fn empty() -> Self {
        Self {
            seq: 0,
            kind: NetCmdKind::None as u8,
            status: NetCompletionStatus::Pending as u8,
            _pad0: [0u8; 2],
            conn_id: 0,
            error_code: NetError::Success as u32,
            _reserved: [0u8; 16],
        }
    }

    pub fn kind(&self) -> NetCmdKind {
        NetCmdKind::from(self.kind)
    }

    pub fn status(&self) -> NetCompletionStatus {
        NetCompletionStatus::from(self.status)
    }

    pub fn error(&self) -> NetError {
        NetError::from(self.error_code)
    }
}

impl Default for NetCompletion {
    fn default() -> Self {
        Self::empty()
    }
}

// ── Data path ────────────────────────────────────────────────────────────

#[repr(C, align(32))]
#[derive(Debug, Clone, Copy)]
pub struct NetDesc {
    pub seq: u32,
    pub conn_id: u32,
    pub buf_idx: u32,
    pub len: u16,
    pub flags: u16,
    pub _reserved: [u8; 16],
}

impl NetDesc {
    pub const fn empty() -> Self {
        Self {
            seq: 0,
            conn_id: 0,
            buf_idx: 0,
            len: 0,
            flags: 0,
            _reserved: [0u8; 16],
        }
    }
}

impl Default for NetDesc {
    fn default() -> Self {
        Self::empty()
    }
}

/// Packet flag: connection closed cleanly.
pub const PKT_FLAG_FIN: u16 = 1 << 0;
/// Packet flag: connection reset / abrupt close.
pub const PKT_FLAG_RST: u16 = 1 << 1;

// ── Connection table ─────────────────────────────────────────────────────

#[repr(u8)]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum NetConnState {
    Free = 0,
    Bound = 1,
    Listening = 2,
    Connected = 3,
    Closed = 4,
}

impl From<u8> for NetConnState {
    fn from(value: u8) -> Self {
        match value {
            1 => Self::Bound,
            2 => Self::Listening,
            3 => Self::Connected,
            4 => Self::Closed,
            _ => Self::Free,
        }
    }
}

#[repr(C, align(32))]
#[derive(Debug, Clone, Copy)]
pub struct NetConnEntry {
    pub conn_id: u32,
    pub state: u8,
    pub proto: u8,
    pub queue_shard: u8,
    pub flags: u8,
    pub peer_ip: u32,
    pub peer_port: u16,
    pub local_port: u16,
    pub _reserved: [u8; 16],
}

impl NetConnEntry {
    pub const fn empty() -> Self {
        Self {
            conn_id: 0,
            state: NetConnState::Free as u8,
            proto: 0,
            queue_shard: 0,
            flags: 0,
            peer_ip: 0,
            peer_port: 0,
            local_port: 0,
            _reserved: [0u8; 16],
        }
    }

    pub fn state(&self) -> NetConnState {
        NetConnState::from(self.state)
    }
}

impl Default for NetConnEntry {
    fn default() -> Self {
        Self::empty()
    }
}

// ── Errors ───────────────────────────────────────────────────────────────

#[repr(u32)]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum NetError {
    Success = 0,
    ConnectionRefused = 1,
    AddrInUse = 2,
    BadConnId = 3,
    TimedOut = 4,
    NetworkUnreachable = 5,
    TooManyConns = 6,
    InvalidArg = 7,
    Internal = 255,
}

impl From<u32> for NetError {
    fn from(value: u32) -> Self {
        match value {
            0 => Self::Success,
            1 => Self::ConnectionRefused,
            2 => Self::AddrInUse,
            3 => Self::BadConnId,
            4 => Self::TimedOut,
            5 => Self::NetworkUnreachable,
            6 => Self::TooManyConns,
            7 => Self::InvalidArg,
            _ => Self::Internal,
        }
    }
}

impl core::fmt::Display for NetError {
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        match self {
            Self::Success => write!(f, "success"),
            Self::ConnectionRefused => write!(f, "connection refused"),
            Self::AddrInUse => write!(f, "address already in use"),
            Self::BadConnId => write!(f, "bad connection ID"),
            Self::TimedOut => write!(f, "operation timed out"),
            Self::NetworkUnreachable => write!(f, "network unreachable"),
            Self::TooManyConns => write!(f, "too many open connections"),
            Self::InvalidArg => write!(f, "invalid argument"),
            Self::Internal => write!(f, "internal error"),
        }
    }
}

// ── Offsets and address helpers ──────────────────────────────────────────

pub const NET_REGION_HEADER_OFFSET: u64 = 0;
pub const NET_COMMAND_RING_OFFSET: u64 = align_up(
    NET_REGION_HEADER_OFFSET + core::mem::size_of::<NetRegionHeader>() as u64,
    64,
);
pub const NET_COMMAND_SLOTS_OFFSET: u64 = NET_COMMAND_RING_OFFSET + 64;
pub const NET_COMPLETION_RING_OFFSET: u64 = align_up(
    NET_COMMAND_SLOTS_OFFSET
        + (NET_CTRL_RING_LEN as u64) * core::mem::size_of::<NetCommand>() as u64,
    64,
);
pub const NET_COMPLETION_SLOTS_OFFSET: u64 = NET_COMPLETION_RING_OFFSET + 64;
pub const NET_TX_QUEUE_OFFSET: u64 = align_up(
    NET_COMPLETION_SLOTS_OFFSET
        + (NET_CTRL_RING_LEN as u64) * core::mem::size_of::<NetCompletion>() as u64,
    64,
);
pub const NET_TX_DESC_SLOTS_OFFSET: u64 = NET_TX_QUEUE_OFFSET + 64;
pub const NET_RX_QUEUE_OFFSET: u64 = align_up(
    NET_TX_DESC_SLOTS_OFFSET + (NET_DESC_RING_LEN as u64) * core::mem::size_of::<NetDesc>() as u64,
    64,
);
pub const NET_RX_DESC_SLOTS_OFFSET: u64 = NET_RX_QUEUE_OFFSET + 64;
pub const NET_CONN_TABLE_OFFSET: u64 = align_up(
    NET_RX_DESC_SLOTS_OFFSET + (NET_DESC_RING_LEN as u64) * core::mem::size_of::<NetDesc>() as u64,
    64,
);
pub const NET_PACKET_ARENA_OFFSET: u64 = align_up(
    NET_CONN_TABLE_OFFSET + (NET_MAX_CONNS as u64) * core::mem::size_of::<NetConnEntry>() as u64,
    64,
);
pub const NET_PACKET_ARENA_SIZE: u64 = NET_REGION_SIZE - NET_PACKET_ARENA_OFFSET;

pub const NET_RX_PACKET_BASE_IDX: u32 = NET_TX_PACKET_SLOTS;

#[inline]
pub const fn command_ring_slots_base() -> u64 {
    NET_REGION_BASE + NET_COMMAND_SLOTS_OFFSET
}

#[inline]
pub const fn completion_ring_slots_base() -> u64 {
    NET_REGION_BASE + NET_COMPLETION_SLOTS_OFFSET
}

#[inline]
pub const fn tx_desc_slots_base() -> u64 {
    NET_REGION_BASE + NET_TX_DESC_SLOTS_OFFSET
}

#[inline]
pub const fn rx_desc_slots_base() -> u64 {
    NET_REGION_BASE + NET_RX_DESC_SLOTS_OFFSET
}

#[inline]
pub const fn conn_table_base() -> u64 {
    NET_REGION_BASE + NET_CONN_TABLE_OFFSET
}

#[inline]
pub const fn packet_arena_base() -> u64 {
    NET_REGION_BASE + NET_PACKET_ARENA_OFFSET
}

#[inline]
pub const fn command_slot_addr(index: u32) -> u64 {
    command_ring_slots_base() + (index as u64) * core::mem::size_of::<NetCommand>() as u64
}

#[inline]
pub const fn completion_slot_addr(index: u32) -> u64 {
    completion_ring_slots_base() + (index as u64) * core::mem::size_of::<NetCompletion>() as u64
}

#[inline]
pub const fn tx_desc_addr(index: u32) -> u64 {
    tx_desc_slots_base() + (index as u64) * core::mem::size_of::<NetDesc>() as u64
}

#[inline]
pub const fn rx_desc_addr(index: u32) -> u64 {
    rx_desc_slots_base() + (index as u64) * core::mem::size_of::<NetDesc>() as u64
}

#[inline]
pub const fn conn_entry_addr(index: u32) -> u64 {
    conn_table_base() + (index as u64) * core::mem::size_of::<NetConnEntry>() as u64
}

#[inline]
pub const fn packet_buf_addr(buf_idx: u32) -> u64 {
    packet_arena_base() + (buf_idx as u64) * NET_PACKET_BUF_SIZE as u64
}

// ── Compile-time validation ──────────────────────────────────────────────

const _: () = assert!(core::mem::size_of::<NetRegionHeader>() == 64);
const _: () = assert!(core::mem::size_of::<NetQueueHeader>() == 64);
const _: () = assert!(core::mem::align_of::<NetQueueHeader>() == 64);
const _: () = assert!(core::mem::size_of::<NetCommand>() == 32);
const _: () = assert!(core::mem::size_of::<NetCompletion>() == 32);
const _: () = assert!(core::mem::size_of::<NetDesc>() == 32);
const _: () = assert!(core::mem::size_of::<NetConnEntry>() == 32);
const _: () = assert!(NET_DESC_RING_LEN > 0 && (NET_DESC_RING_LEN & (NET_DESC_RING_LEN - 1)) == 0);
const _: () = assert!(NET_CTRL_RING_LEN > 0 && (NET_CTRL_RING_LEN & (NET_CTRL_RING_LEN - 1)) == 0);
const _: () = assert!(NET_PACKET_ARENA_OFFSET < NET_REGION_SIZE);
const _: () = assert!(
    NET_PACKET_ARENA_OFFSET + (NET_PACKET_SLOT_COUNT as u64) * NET_PACKET_BUF_SIZE as u64
        <= NET_REGION_SIZE
);
const _: () =
    assert!(NET_PACKET_ARENA_SIZE >= (NET_PACKET_SLOT_COUNT as u64) * NET_PACKET_BUF_SIZE as u64);
const _: () = assert!(NET_TX_PACKET_SLOTS >= NET_DESC_RING_LEN);
const _: () = assert!(NET_RX_PACKET_SLOTS >= NET_DESC_RING_LEN);
const _: () = assert!(NET_REGION_BASE + NET_REGION_SIZE <= 0x2000000);

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_queue_header_wraparound() {
        let ring = NetQueueHeader::new(8);
        assert_eq!(ring.next_index(0), 1);
        assert_eq!(ring.next_index(7), 0);
    }

    #[test]
    fn test_region_header_defaults() {
        let header = NetRegionHeader::new();
        assert_eq!(header.abi_version, NET_ABI_VERSION);
        assert_eq!(header.queue_shards as u32, NET_QUEUE_SHARDS);
        assert_eq!(header.packet_buf_size as usize, NET_PACKET_BUF_SIZE);
        assert_eq!(header.packet_slot_count, NET_PACKET_SLOT_COUNT);
    }

    #[test]
    fn test_offsets_are_monotonic() {
        assert!(NET_COMMAND_RING_OFFSET < NET_COMPLETION_RING_OFFSET);
        assert!(NET_COMPLETION_RING_OFFSET < NET_TX_QUEUE_OFFSET);
        assert!(NET_TX_QUEUE_OFFSET < NET_RX_QUEUE_OFFSET);
        assert!(NET_RX_QUEUE_OFFSET < NET_CONN_TABLE_OFFSET);
        assert!(NET_CONN_TABLE_OFFSET < NET_PACKET_ARENA_OFFSET);
    }

    #[test]
    fn test_packet_buffer_addresses_are_aligned() {
        assert_eq!(packet_buf_addr(0) % 64, 0);
        assert_eq!(
            packet_buf_addr(1) - packet_buf_addr(0),
            NET_PACKET_BUF_SIZE as u64
        );
    }

    #[test]
    fn test_packet_slots_fit_region() {
        let end = packet_buf_addr(NET_PACKET_SLOT_COUNT - 1) + NET_PACKET_BUF_SIZE as u64;
        assert!(end <= NET_REGION_BASE + NET_REGION_SIZE);
    }

    #[test]
    fn test_net_region_base_scales_with_vm_size() {
        assert_eq!(crate::layout::net_region_base(0x2000000), NET_REGION_BASE);
        assert_eq!(
            crate::layout::net_region_base(0x10000000),
            0x10000000 - NET_REGION_SIZE
        );
    }

    #[test]
    fn test_command_and_completion_status_enums() {
        assert_eq!(
            NetCmdKind::from(NetCmdKind::Accept as u8),
            NetCmdKind::Accept
        );
        assert_eq!(
            NetCompletionStatus::from(NetCompletionStatus::Complete as u8),
            NetCompletionStatus::Complete
        );
    }

    #[test]
    fn test_connection_state_decode() {
        assert_eq!(
            NetConnState::from(NetConnState::Listening as u8),
            NetConnState::Listening
        );
        assert_eq!(NetConnState::from(0xFF), NetConnState::Free);
    }

    #[test]
    fn test_command_completion_and_desc_defaults() {
        let cmd = NetCommand::new(NetCmdKind::Connect, 7);
        assert_eq!(cmd.seq, 7);
        assert_eq!(cmd.kind(), NetCmdKind::Connect);

        let completion = NetCompletion::empty();
        assert_eq!(completion.status(), NetCompletionStatus::Pending);
        assert_eq!(completion.error(), NetError::Success);

        let desc = NetDesc::empty();
        assert_eq!(desc.buf_idx, 0);
        assert_eq!(desc.len, 0);
    }
}
