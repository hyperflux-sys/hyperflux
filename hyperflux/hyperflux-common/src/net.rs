//! Shared networking ABI for FluxOS <-> host communication.
//!
//! The layout keeps a para-virtual shared-memory transport with a queue-group
//! ABI:
//!
//! - one command ring (guest -> host)
//! - one completion ring (host -> guest)
//! - one legacy TX descriptor ring (guest -> host)
//! - one legacy RX descriptor ring (host -> guest)
//! - one host-owned connection table
//! - one packet-device config block
//! - one packet-device status block
//! - one guest-owned wake-interest block
//! - one guest-owned Packet TX active-lane hint block
//! - per-lane Packet TX/RX descriptor rings
//! - per-lane Packet RX buffer release bitmaps
//! - per-lane Packet retained-TX buffer release bitmaps
//! - one shared packet arena with fixed-size buffer slots
//!
//! `Packet` is the primary network path: FluxOS owns TCP/IP state and the host
//! moves complete Ethernet frames. New code should either configure `Packet`
//! explicitly or leave networking disabled.

// ── Memory region constants ──────────────────────────────────────────────

/// Base GPA for the maximum-size network I/O region in the default 64 MiB VM
/// layout.
pub const NET_REGION_BASE: u64 = 0x01E0_0000;

/// Maximum normal-MTU size of the network region in bytes (34 MiB, 64 Packet lanes).
///
/// Runtime VM layouts usually reserve less than this: Packet buffer space is
/// sized from the configured lane count and packet buffer size, then rounded
/// up to 2 MiB. Jumbo Packet VMs can reserve more than this when the VM memory
/// size allows it; this constant remains the conservative legacy fallback.
pub const NET_REGION_MAX_SIZE: u64 = 0x0220_0000;

/// Minimum dynamic net tail reservation. This keeps the tail hugepage-aligned
/// and leaves enough room for legacy descriptor rings plus Packet metadata.
pub const NET_REGION_MIN_SIZE: u64 = 0x0020_0000;

/// Compatibility alias for callers that still need the architectural maximum.
pub const NET_REGION_SIZE: u64 = NET_REGION_MAX_SIZE;

/// Shared ABI version for the current network layout.
pub const NET_ABI_VERSION: u32 = 27;

/// Number of queue shards provisioned by the ABI.
pub const NET_QUEUE_SHARDS: u32 = 1;

/// Ring length for TX/RX descriptor queues.
pub const NET_DESC_RING_LEN: u32 = 256;

/// Maximum host-visible Packet lanes provisioned by the ABI.
pub const NET_PACKET_MAX_LANES: u32 = crate::control::RUNTIME_PROGRESS_LANE_COUNT as u32;

/// Ring length for each Packet lane TX/RX descriptor queue.
pub const NET_PACKET_LANE_RING_LEN: u32 = 128;

/// Extra per-lane TX packet buffers available for Caladan-style retained TCP
/// payload ownership when the VM lane count leaves enough arena headroom.
pub const NET_PACKET_LANE_TX_RETAINED_SLOTS: u32 = NET_PACKET_LANE_RING_LEN;

/// Highest lane count that gets an extra retained-TX pool while preserving the
/// existing maximum 64-lane network tail size. At 32 lanes the dynamic layout
/// uses 32 * (2 TX rings + 1 RX ring) buffers, which is still below the legacy
/// 64-lane max of 64 * (1 TX ring + 1 RX ring) buffers.
pub const NET_PACKET_TX_RETAINED_MAX_LANES: u32 = NET_PACKET_MAX_LANES / 2;

/// Number of 64-bit words needed to track all slots in one Packet lane ring.
pub const NET_PACKET_LANE_RING_BITMAP_WORDS: usize =
    (NET_PACKET_LANE_RING_LEN as usize).div_ceil(64);

/// Number of 64-bit words needed to track all possible TX slots in one lane,
/// including the retained-TX pool.
pub const NET_PACKET_LANE_TX_SLOT_BITMAP_WORDS: usize =
    ((NET_PACKET_LANE_RING_LEN + NET_PACKET_LANE_TX_RETAINED_SLOTS) as usize).div_ceil(64);

/// Whether Packet RX descriptor consumption is decoupled from RX buffer
/// release through per-lane release bitmaps. This lets FluxOS retain target-VM
/// Packet RX buffers as TCP receive storage, then return buffers to the host
/// pool with a compact bit publication once the app receive path consumes them.
pub const NET_PACKET_RX_DECOUPLED_BUFFER_RELEASE: bool = true;

/// Number of 64-bit words needed to publish release bits for one Packet RX lane.
pub const NET_PACKET_RX_RELEASE_BITMAP_WORDS: usize = NET_PACKET_LANE_RING_BITMAP_WORDS;

/// Number of 64-bit words needed to publish release bits for one Packet TX lane.
pub const NET_PACKET_TX_RELEASE_BITMAP_WORDS: usize = NET_PACKET_LANE_TX_SLOT_BITMAP_WORDS;

/// Descriptor capacity reserved for each Packet lane queue.
pub const NET_PACKET_LANE_DESC_RING_LEN: u32 = NET_PACKET_LANE_RING_LEN;
pub const NET_PACKET_LANE_RELEASE_RING_COUNT: u64 = if NET_PACKET_RX_DECOUPLED_BUFFER_RELEASE {
    1
} else {
    0
};
pub const NET_PACKET_LANE_QUEUE_COUNT: u64 = 2 + NET_PACKET_LANE_RELEASE_RING_COUNT;

/// Ring length for command/completion queues.
pub const NET_CTRL_RING_LEN: u32 = 64;

/// Ethernet header length for Packet frames, excluding FCS.
pub const NET_ETH_HEADER_LEN: u16 = 14;

/// Size of each normal-MTU packet buffer in the shared arena.
pub const NET_PACKET_BUF_SIZE: usize = 2048;

/// Maximum supported Packet IP MTU.
pub const NET_PACKET_MAX_MTU: u16 = 9216;

/// Maximum supported Packet Ethernet frame length, excluding FCS.
pub const NET_PACKET_MAX_FRAME_LEN: usize =
    NET_PACKET_MAX_MTU as usize + NET_ETH_HEADER_LEN as usize;

/// Packet shared-buffer alignment. This keeps jumbo slots cache-line aligned
/// without changing descriptor layout.
pub const NET_PACKET_BUF_ALIGN: u64 = 64;

/// Maximum packet-buffer slot size after alignment.
pub const NET_PACKET_MAX_BUF_SIZE: usize =
    align_up(NET_PACKET_MAX_FRAME_LEN as u64, NET_PACKET_BUF_ALIGN) as usize;

/// Maximum host-visible connection or listener IDs.
pub const NET_MAX_CONNS: u32 = 256;

/// Default IPv4 MTU exposed by the packet-device ABI.
pub const NET_DEFAULT_MTU: u16 = 1500;

/// Ethernet frame length for the default MTU, excluding FCS.
pub const NET_DEFAULT_ETH_FRAME_LEN: u16 = NET_DEFAULT_MTU + NET_ETH_HEADER_LEN;

/// Maximum number of TX packet buffers reserved in the shared arena.
pub const NET_TX_PACKET_SLOTS: u32 = NET_PACKET_MAX_LANES * NET_PACKET_LANE_RING_LEN;

/// Number of RX packet buffers reserved in the shared arena.
pub const NET_RX_PACKET_SLOTS: u32 = NET_PACKET_MAX_LANES * NET_PACKET_LANE_RING_LEN;

/// Maximum total number of packet buffers in the shared arena.
pub const NET_PACKET_SLOT_COUNT: u32 = NET_TX_PACKET_SLOTS + NET_RX_PACKET_SLOTS;

/// Wake-interest bit for packet RX readiness.
pub const NET_WAKE_INTEREST_RX: u32 = 1 << 0;

/// Wake-interest bit for packet TX-space readiness.
pub const NET_WAKE_INTEREST_TX: u32 = 1 << 1;

pub const fn align_up(value: u64, align: u64) -> u64 {
    debug_assert!(align.is_power_of_two());
    (value + align - 1) & !(align - 1)
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct NetRegionLayout {
    pub base: u64,
    pub size: u64,
    pub packet_lane_count: u16,
    pub packet_buf_size: u32,
    pub packet_slot_count: u32,
    pub tx_packet_slots: u32,
    pub rx_packet_slots: u32,
}

impl NetRegionLayout {
    pub const fn new(memory_size: u64, packet_lane_count: u16) -> Self {
        Self::new_with_packet_buf_size(memory_size, packet_lane_count, NET_PACKET_BUF_SIZE as u32)
    }

    pub const fn new_with_packet_buf_size(
        memory_size: u64,
        packet_lane_count: u16,
        packet_buf_size: u32,
    ) -> Self {
        let packet_lane_count = packet_lane_count_for_layout(packet_lane_count) as u16;
        let packet_buf_size = normalize_packet_buf_size(packet_buf_size);
        let size = net_region_size_for_lanes_and_buf_size(packet_lane_count, packet_buf_size);
        let base = memory_size.saturating_sub(size);
        Self {
            base,
            size,
            packet_lane_count,
            packet_buf_size,
            packet_slot_count: packet_slot_count_for_lanes(packet_lane_count),
            tx_packet_slots: packet_tx_slots_for_lanes(packet_lane_count),
            rx_packet_slots: packet_rx_slots_for_lanes(packet_lane_count),
        }
    }
}

#[inline]
pub const fn normalize_packet_buf_size(packet_buf_size: u32) -> u32 {
    let min = NET_PACKET_BUF_SIZE as u32;
    let max = NET_PACKET_MAX_BUF_SIZE as u32;
    let clamped = if packet_buf_size < min {
        min
    } else if packet_buf_size > max {
        max
    } else {
        packet_buf_size
    };
    align_up(clamped as u64, NET_PACKET_BUF_ALIGN) as u32
}

#[inline]
pub const fn packet_buf_size_for_mtu(mtu: u16) -> u32 {
    let mtu = if mtu > NET_PACKET_MAX_MTU {
        NET_PACKET_MAX_MTU
    } else {
        mtu
    };
    normalize_packet_buf_size(mtu as u32 + NET_ETH_HEADER_LEN as u32)
}

#[inline]
pub const fn net_region_size_for_lanes(packet_lane_count: u16) -> u64 {
    net_region_size_for_lanes_and_buf_size(packet_lane_count, NET_PACKET_BUF_SIZE as u32)
}

#[inline]
pub const fn net_region_size_for_lanes_and_buf_size(
    packet_lane_count: u16,
    packet_buf_size: u32,
) -> u64 {
    let packet_buf_size = normalize_packet_buf_size(packet_buf_size);
    let packet_bytes =
        packet_slot_count_for_lanes(packet_lane_count) as u64 * packet_buf_size as u64;
    let size = align_up(NET_PACKET_ARENA_OFFSET + packet_bytes, NET_REGION_MIN_SIZE);
    if size < NET_REGION_MIN_SIZE {
        NET_REGION_MIN_SIZE
    } else {
        size
    }
}

#[inline]
pub const fn net_region_layout(memory_size: u64, packet_lane_count: u16) -> NetRegionLayout {
    NetRegionLayout::new(memory_size, packet_lane_count)
}

#[inline]
pub const fn net_region_layout_with_packet_buf_size(
    memory_size: u64,
    packet_lane_count: u16,
    packet_buf_size: u32,
) -> NetRegionLayout {
    NetRegionLayout::new_with_packet_buf_size(memory_size, packet_lane_count, packet_buf_size)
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

#[repr(u8)]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum NetMode {
    Disabled = 0,
    HostSocket = 1,
    Packet = 2,
}

impl From<u8> for NetMode {
    fn from(value: u8) -> Self {
        match value {
            1 => Self::HostSocket,
            2 => Self::Packet,
            _ => Self::Disabled,
        }
    }
}

/// Region flag: `NetDeviceConfig` contains a valid static IPv4 identity.
pub const NET_REGION_FLAG_HAS_DEVICE_CONFIG: u16 = 1 << 0;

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
    pub mode: u8,
    pub _pad0: [u8; 3],
    pub device_config_offset: u32,
    pub device_status_offset: u32,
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
    pub wake_interest_offset: u32,
    pub tx_activity_offset: u32,
    /// Number of Packet lanes provisioned for this VM.
    pub packet_lane_count: u16,
    /// Descriptor ring length for each Packet lane.
    pub packet_lane_ring_len: u16,
    /// Offset of the `NetPacketLane` table from the net-region base.
    pub packet_lane_table_offset: u32,
    /// Size of each `NetPacketLane` table entry.
    pub packet_lane_entry_size: u32,
    pub _reserved1: [u8; 48],
}

impl NetRegionHeader {
    pub const fn new_with_mode_lanes_and_packet_buf_size(
        mode: NetMode,
        packet_lane_count: u16,
        packet_buf_size: u32,
    ) -> Self {
        let packet_buf_size = normalize_packet_buf_size(packet_buf_size);
        let packet_lane_count = if packet_lane_count == 0 {
            1
        } else if packet_lane_count as u32 > NET_PACKET_MAX_LANES {
            NET_PACKET_MAX_LANES as u16
        } else {
            packet_lane_count
        };
        let tx_packet_slots = packet_tx_slots_for_lanes(packet_lane_count);
        let rx_packet_slots = packet_rx_slots_for_lanes(packet_lane_count);
        Self {
            abi_version: NET_ABI_VERSION,
            queue_shards: NET_QUEUE_SHARDS as u16,
            flags: match mode {
                NetMode::Packet => NET_REGION_FLAG_HAS_DEVICE_CONFIG,
                _ => 0,
            },
            mode: mode as u8,
            _pad0: [0u8; 3],
            device_config_offset: NET_DEVICE_CONFIG_OFFSET as u32,
            device_status_offset: NET_DEVICE_STATUS_OFFSET as u32,
            command_ring_offset: NET_COMMAND_RING_OFFSET as u32,
            completion_ring_offset: NET_COMPLETION_RING_OFFSET as u32,
            tx_queue_offset: NET_TX_QUEUE_OFFSET as u32,
            rx_queue_offset: NET_RX_QUEUE_OFFSET as u32,
            conn_table_offset: NET_CONN_TABLE_OFFSET as u32,
            packet_arena_offset: NET_PACKET_ARENA_OFFSET as u32,
            packet_buf_size,
            packet_slot_count: tx_packet_slots + rx_packet_slots,
            tx_packet_slots,
            rx_packet_slots,
            wake_interest_offset: NET_WAKE_INTEREST_OFFSET as u32,
            tx_activity_offset: NET_TX_ACTIVITY_OFFSET as u32,
            packet_lane_count,
            packet_lane_ring_len: packet_lane_ring_len_for_count(packet_lane_count) as u16,
            packet_lane_table_offset: NET_PACKET_LANE_TABLE_OFFSET as u32,
            packet_lane_entry_size: core::mem::size_of::<NetPacketLane>() as u32,
            _reserved1: [0u8; 48],
        }
    }

    pub const fn new_with_mode_and_packet_lanes(mode: NetMode, packet_lane_count: u16) -> Self {
        Self::new_with_mode_lanes_and_packet_buf_size(
            mode,
            packet_lane_count,
            NET_PACKET_BUF_SIZE as u32,
        )
    }

    pub const fn new_with_mode(mode: NetMode) -> Self {
        Self::new_with_mode_and_packet_lanes(mode, 1)
    }

    pub const fn new() -> Self {
        Self::new_with_mode(NetMode::Disabled)
    }

    pub fn mode(&self) -> NetMode {
        NetMode::from(self.mode)
    }
}

impl Default for NetRegionHeader {
    fn default() -> Self {
        Self::new()
    }
}

/// Packet per-lane queue metadata. The host writes this at VM creation and
/// FluxOS validates it before enabling Packet mode.
#[repr(C, align(64))]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct NetPacketLane {
    pub abi_version: u32,
    pub lane_id: u16,
    pub flags: u16,
    pub tx_queue_offset: u32,
    pub tx_desc_offset: u32,
    pub rx_queue_offset: u32,
    pub rx_desc_offset: u32,
    pub rx_release_queue_offset: u32,
    pub rx_release_desc_offset: u32,
    pub tx_packet_base_idx: u32,
    pub rx_packet_base_idx: u32,
    pub tx_packet_slots: u32,
    pub rx_packet_slots: u32,
    pub ring_len: u32,
    /// Number of RX buffer release bits covered by the release bitmap.
    pub rx_release_ring_len: u32,
    /// Host-published release bitmap for retained TX slots that use host
    /// completion ownership.
    pub tx_release_bitmap_offset: u32,
    /// Number of TX-slot release bits covered by the TX release bitmap.
    pub tx_release_ring_len: u32,
}

impl NetPacketLane {
    pub const fn new(lane_id: u16) -> Self {
        Self::new_with_lane_count(lane_id, NET_PACKET_MAX_LANES as u16)
    }

    pub const fn new_with_lane_count(lane_id: u16, lane_count: u16) -> Self {
        let lane = lane_id as u32;
        let ring_len = packet_lane_ring_len_for_count(lane_count);
        let rx_release_ring_len = if NET_PACKET_RX_DECOUPLED_BUFFER_RELEASE {
            ring_len
        } else {
            0
        };
        let tx_packet_slots = packet_lane_tx_slots_for_count(lane_count);
        let tx_release_ring_len = if packet_lane_tx_retained_slots_for_count(lane_count) != 0 {
            tx_packet_slots
        } else {
            0
        };
        Self {
            abi_version: NET_ABI_VERSION,
            lane_id,
            flags: 0,
            tx_queue_offset: packet_lane_tx_queue_offset(lane) as u32,
            tx_desc_offset: packet_lane_tx_desc_slots_offset(lane) as u32,
            rx_queue_offset: packet_lane_rx_queue_offset(lane) as u32,
            rx_desc_offset: packet_lane_rx_desc_slots_offset(lane) as u32,
            rx_release_queue_offset: if NET_PACKET_RX_DECOUPLED_BUFFER_RELEASE {
                packet_lane_rx_release_queue_offset(lane) as u32
            } else {
                0
            },
            rx_release_desc_offset: if NET_PACKET_RX_DECOUPLED_BUFFER_RELEASE {
                packet_lane_rx_release_desc_slots_offset(lane) as u32
            } else {
                0
            },
            tx_packet_base_idx: packet_lane_tx_packet_base_idx_for_count(lane, lane_count),
            rx_packet_base_idx: packet_lane_rx_packet_base_idx_for_count(lane, lane_count),
            tx_packet_slots,
            rx_packet_slots: ring_len,
            ring_len,
            rx_release_ring_len,
            tx_release_bitmap_offset: if tx_release_ring_len != 0 {
                packet_lane_tx_release_bitmap_offset(lane) as u32
            } else {
                0
            },
            tx_release_ring_len,
        }
    }
}

#[repr(u8)]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum NetDeviceState {
    Down = 0,
    Ready = 1,
    LinkUp = 2,
    Error = 3,
}

impl From<u8> for NetDeviceState {
    fn from(value: u8) -> Self {
        match value {
            1 => Self::Ready,
            2 => Self::LinkUp,
            3 => Self::Error,
            _ => Self::Down,
        }
    }
}

/// Static packet-device configuration written before the guest starts.
#[repr(C, align(64))]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct NetDeviceConfig {
    pub mode: u8,
    pub mac: [u8; 6],
    pub _pad0: u8,
    /// IPv4 address in network byte order.
    pub ipv4: u32,
    /// IPv4 netmask in network byte order.
    pub netmask: u32,
    /// IPv4 default gateway in network byte order. Zero means no default route.
    pub gateway: u32,
    /// IP MTU, excluding the Ethernet header.
    pub mtu: u16,
    pub flags: u16,
    pub _reserved: [u8; 36],
}

impl NetDeviceConfig {
    pub const fn disabled() -> Self {
        Self {
            mode: NetMode::Disabled as u8,
            mac: [0u8; 6],
            _pad0: 0,
            ipv4: 0,
            netmask: 0,
            gateway: 0,
            mtu: NET_DEFAULT_MTU,
            flags: 0,
            _reserved: [0u8; 36],
        }
    }

    pub const fn host_socket() -> Self {
        Self {
            mode: NetMode::HostSocket as u8,
            mac: [0u8; 6],
            _pad0: 0,
            ipv4: 0,
            netmask: 0,
            gateway: 0,
            mtu: NET_DEFAULT_MTU,
            flags: 0,
            _reserved: [0u8; 36],
        }
    }

    pub const fn packet(mac: [u8; 6], ipv4: u32, netmask: u32, gateway: u32, mtu: u16) -> Self {
        Self {
            mode: NetMode::Packet as u8,
            mac,
            _pad0: 0,
            ipv4,
            netmask,
            gateway,
            mtu,
            flags: 0,
            _reserved: [0u8; 36],
        }
    }

    pub fn mode(&self) -> NetMode {
        NetMode::from(self.mode)
    }
}

impl Default for NetDeviceConfig {
    fn default() -> Self {
        Self::disabled()
    }
}

/// Guest-owned packet-device status and counters.
#[repr(C, align(64))]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct NetDeviceStatus {
    pub abi_version: u32,
    pub state: u8,
    pub link_up: u8,
    pub mtu: u16,
    pub tx_packets: u64,
    pub rx_packets: u64,
    pub tx_bytes: u64,
    pub rx_bytes: u64,
    pub tx_drops: u64,
    pub rx_drops: u64,
    pub tx_invalid_desc: u64,
    pub rx_truncated: u64,
    pub tx_ring_high_water: u32,
    pub rx_ring_high_water: u32,
    pub last_error: u32,
    /// Packet-mode TX frames published without an I/O-port doorbell.
    pub tx_doorbells_suppressed: u64,
    /// Packet-mode TX doorbells observed by the host. Should stay zero on the
    /// polled Packet path; the legacy host-socket path used this port.
    pub tx_doorbells: u64,
    /// Packet-mode RX buffers reclaimed from the guest release ring.
    pub rx_buffer_releases: u64,
    /// Invalid or duplicate Packet RX buffer release descriptors.
    pub rx_buffer_release_invalid: u64,
    /// RX delivery attempts that stopped because no target RX buffer was free.
    pub rx_buffer_free_empty: u64,
}

impl NetDeviceStatus {
    pub const fn new(state: NetDeviceState, mtu: u16) -> Self {
        Self {
            abi_version: NET_ABI_VERSION,
            state: state as u8,
            link_up: matches!(state, NetDeviceState::LinkUp) as u8,
            mtu,
            tx_packets: 0,
            rx_packets: 0,
            tx_bytes: 0,
            rx_bytes: 0,
            tx_drops: 0,
            rx_drops: 0,
            tx_invalid_desc: 0,
            rx_truncated: 0,
            tx_ring_high_water: 0,
            rx_ring_high_water: 0,
            last_error: NetError::Success as u32,
            tx_doorbells_suppressed: 0,
            tx_doorbells: 0,
            rx_buffer_releases: 0,
            rx_buffer_release_invalid: 0,
            rx_buffer_free_empty: 0,
        }
    }

    pub fn state(&self) -> NetDeviceState {
        NetDeviceState::from(self.state)
    }
}

impl Default for NetDeviceStatus {
    fn default() -> Self {
        Self::new(NetDeviceState::Down, NET_DEFAULT_MTU)
    }
}

/// Guest-published packet wake interest.
///
/// FluxOS increments the waiter counters only while a user thread is parked on
/// packet I/O readiness. Fluxion reads this block before invoking the VM-level
/// network wake path, avoiding wake traffic for packets an already-active guest
/// can process without host intervention.
#[repr(C, align(64))]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct NetWakeInterest {
    pub abi_version: u32,
    pub generation: u32,
    pub rx_waiters: u32,
    pub tx_waiters: u32,
    pub arm_count: u64,
    pub clear_count: u64,
    pub _reserved: [u8; 32],
}

impl NetWakeInterest {
    pub const fn new() -> Self {
        Self {
            abi_version: NET_ABI_VERSION,
            generation: 0,
            rx_waiters: 0,
            tx_waiters: 0,
            arm_count: 0,
            clear_count: 0,
            _reserved: [0u8; 32],
        }
    }

    pub const fn has_rx_interest(&self) -> bool {
        self.rx_waiters > 0
    }

    pub const fn has_tx_interest(&self) -> bool {
        self.tx_waiters > 0
    }
}

impl Default for NetWakeInterest {
    fn default() -> Self {
        Self::new()
    }
}

/// Guest-published Packet TX active-lane hints.
///
/// FluxOS sets a lane bit after publishing TX descriptors. Fluxion uses the
/// mask to poll only lanes that have recently produced TX work, then clears a
/// bit only after validating that the lane is empty. This is advisory: every
/// descriptor is still validated by the host before routing.
#[repr(C, align(64))]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct NetPacketTxActivity {
    pub abi_version: u32,
    pub _pad0: u32,
    pub lane_mask: u64,
    pub set_count: u64,
    pub clear_count: u64,
    pub _reserved: [u8; 32],
}

impl NetPacketTxActivity {
    pub const fn new() -> Self {
        Self {
            abi_version: NET_ABI_VERSION,
            _pad0: 0,
            lane_mask: 0,
            set_count: 0,
            clear_count: 0,
            _reserved: [0u8; 32],
        }
    }
}

impl Default for NetPacketTxActivity {
    fn default() -> Self {
        Self::new()
    }
}

/// Guest-owned Packet progress profile counters.
///
/// These counters are intentionally separate from `NetDeviceStatus`: status is
/// always-on device health, while this block is benchmark/profiling-oriented.
/// FluxOS only increments these when packet profiling is enabled by boot env.
#[repr(C, align(64))]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct NetDeviceProfile {
    pub abi_version: u32,
    pub _pad0: u32,
    pub poll_calls: u64,
    pub poll_iterations: u64,
    pub poll_progress_calls: u64,
    pub poll_budget_exhausted: u64,
    pub timer_immediate_deadlines: u64,
    pub timer_future_deadlines: u64,
    pub timer_deadline_clears: u64,
    pub active_poll_calls: u64,
    pub active_poll_iterations: u64,
    pub active_poll_progress_calls: u64,
    pub active_poll_budget_exhausted: u64,
    pub active_poll_interest_cleared: u64,
    pub rx_token_empty: u64,
    pub rx_token_invalid_desc: u64,
    pub rx_frames_consumed: u64,
    pub rx_slot_copied_frames: u64,
    pub rx_slot_copied_bytes: u64,
    pub tcp_rx_payload_copied_chunks: u64,
    pub tcp_rx_payload_copied_bytes: u64,
    pub tcp_app_rx_copied_chunks: u64,
    pub tcp_app_rx_copied_bytes: u64,
    pub tcp_tx_payload_copied_chunks: u64,
    pub tcp_tx_payload_copied_bytes: u64,
    pub tcp_tx_frame_render_copied_chunks: u64,
    pub tcp_tx_frame_render_copied_bytes: u64,
    pub tcp_rx_ip_checksum_unnecessary: u64,
    pub tcp_rx_tcp_checksum_unnecessary: u64,
    pub tcp_mbuf_pool_hits: u64,
    pub tcp_mbuf_pool_misses: u64,
    pub tcp_mbuf_pool_recycles: u64,
    pub tcp_mbuf_pool_drops: u64,
    pub tcp_mbuf_pool_free_high_water: u64,
    pub tcp_rxq_high_water: u64,
    pub tcp_rx_ooo_high_water: u64,
    pub tcp_pending_tx_high_water: u64,
    pub tcp_tx_inflight_high_water: u64,
    pub tcp_tx_remote_window_high_water: u64,
    pub tcp_tx_write_budget_high_water: u64,
    pub tcp_tx_window_limited: u64,
    pub tcp_tx_stack_limited: u64,
    pub tcp_tx_zero_write_budget: u64,
    pub tcp_ack_data_frames: u64,
    pub tcp_ack_pure_immediate: u64,
    pub tcp_ack_pure_delayed_threshold: u64,
    pub tcp_ack_pure_delayed_timer: u64,
    pub tcp_ack_pure_window_update: u64,
    pub tcp_ack_pure_zero_window_probe: u64,
    pub tcp_ack_control_frames: u64,
    pub tcp_ack_pure_other: u64,
    pub tx_token_ring_full: u64,
    pub tx_token_invalid_ring: u64,
    pub tx_frames_published: u64,
    pub tx_publish_permit_acquires: u64,
    pub tx_publish_permit_busy: u64,
    pub tx_publish_permit_frames: u64,
    pub tx_publish_permit_max_frames: u64,
    pub tx_active_mark_calls: u64,
    pub tx_active_mark_already_set: u64,
    pub tx_active_mark_sets: u64,
    pub tx_retained_alloc_attempts: u64,
    pub tx_retained_alloc_successes: u64,
    pub tx_retained_alloc_misses: u64,
    pub tx_retained_release_scans: u64,
    pub try_send_retained_frames: u64,
    pub try_send_retained_max_frames: u64,
    pub try_send_queued_frames: u64,
    pub try_send_queued_max_frames: u64,
    pub flush_tx_calls: u64,
    pub flush_tx_frames: u64,
    pub flush_tx_max_frames: u64,
    pub tcp_retransmit_timer_segments: u64,
    pub tcp_retransmit_timer_bytes: u64,
    pub tx_ring_high_water_guest: u64,
    pub rx_ring_high_water_guest: u64,
    pub try_send_calls: u64,
    pub try_send_bytes: u64,
    pub try_send_would_block: u64,
    pub send_waits: u64,
    pub try_recv_calls: u64,
    pub try_recv_bytes: u64,
    pub try_recv_would_block: u64,
    pub recv_waits: u64,
    pub softirq_needed_checks: u64,
    pub softirq_runs: u64,
    pub softirq_poll_iterations: u64,
    pub softirq_progress_calls: u64,
    pub softirq_budget_exhausted: u64,
    pub softirq_owner_contention: u64,
    pub softirq_lane_owner_contention: u64,
    pub softirq_shard_lock_contention: u64,
    pub softirq_progress_rx: u64,
    pub softirq_progress_tx_space: u64,
    pub softirq_progress_timer: u64,
    pub readiness_wake_signals: u64,
    pub softirq_lane_progress_observations: u64,
    pub softirq_not_targeted_skips: u64,
    pub softirq_before_dequeue_runs: u64,
    pub softirq_external_io_blocked_runs: u64,
    pub softirq_before_yield_runs: u64,
    pub softirq_idle_runs: u64,
    pub softirq_workers_created: u64,
    pub softirq_ready_head_enqueues: u64,
    pub softirq_worker_parks: u64,
    pub softirq_worker_runs: u64,
    pub softirq_worker_progress_runs: u64,
    pub softirq_worker_no_progress_runs: u64,
    pub softirq_worker_budget_exhausted: u64,
    pub softirq_worker_owner_contention: u64,
    pub softirq_schedule_coalesced: u64,
    pub softirq_schedule_rx: u64,
    pub softirq_schedule_tx_space: u64,
    pub softirq_schedule_timer: u64,
    pub softirq_schedule_external_wake: u64,
    pub runtime_yield_checkpoint_requests: u64,
    pub runtime_yield_checkpoint_wrong_owner: u64,
    pub runtime_yield_checkpoint_no_source: u64,
    pub runtime_yield_checkpoint_no_progress: u64,
    pub runtime_yield_checkpoint_completed: u64,
    pub runtime_yield_checkpoint_post_progress_no_request: u64,
    pub runtime_yield_checkpoint_owner_missing: u64,
    pub readiness_wake_one_signals: u64,
    pub readiness_wake_all_signals: u64,
    pub rx_dispatch_calls: u64,
    pub rx_dispatch_frames: u64,
    pub rx_dispatch_drops: u64,
    pub rx_dispatch_contention: u64,
    pub rx_dispatch_arp_fanout: u64,
    pub _reserved: [u8; 0],
}

impl NetDeviceProfile {
    pub const fn new() -> Self {
        Self {
            abi_version: NET_ABI_VERSION,
            _pad0: 0,
            poll_calls: 0,
            poll_iterations: 0,
            poll_progress_calls: 0,
            poll_budget_exhausted: 0,
            timer_immediate_deadlines: 0,
            timer_future_deadlines: 0,
            timer_deadline_clears: 0,
            active_poll_calls: 0,
            active_poll_iterations: 0,
            active_poll_progress_calls: 0,
            active_poll_budget_exhausted: 0,
            active_poll_interest_cleared: 0,
            rx_token_empty: 0,
            rx_token_invalid_desc: 0,
            rx_frames_consumed: 0,
            rx_slot_copied_frames: 0,
            rx_slot_copied_bytes: 0,
            tcp_rx_payload_copied_chunks: 0,
            tcp_rx_payload_copied_bytes: 0,
            tcp_app_rx_copied_chunks: 0,
            tcp_app_rx_copied_bytes: 0,
            tcp_tx_payload_copied_chunks: 0,
            tcp_tx_payload_copied_bytes: 0,
            tcp_tx_frame_render_copied_chunks: 0,
            tcp_tx_frame_render_copied_bytes: 0,
            tcp_rx_ip_checksum_unnecessary: 0,
            tcp_rx_tcp_checksum_unnecessary: 0,
            tcp_mbuf_pool_hits: 0,
            tcp_mbuf_pool_misses: 0,
            tcp_mbuf_pool_recycles: 0,
            tcp_mbuf_pool_drops: 0,
            tcp_mbuf_pool_free_high_water: 0,
            tcp_rxq_high_water: 0,
            tcp_rx_ooo_high_water: 0,
            tcp_pending_tx_high_water: 0,
            tcp_tx_inflight_high_water: 0,
            tcp_tx_remote_window_high_water: 0,
            tcp_tx_write_budget_high_water: 0,
            tcp_tx_window_limited: 0,
            tcp_tx_stack_limited: 0,
            tcp_tx_zero_write_budget: 0,
            tcp_ack_data_frames: 0,
            tcp_ack_pure_immediate: 0,
            tcp_ack_pure_delayed_threshold: 0,
            tcp_ack_pure_delayed_timer: 0,
            tcp_ack_pure_window_update: 0,
            tcp_ack_pure_zero_window_probe: 0,
            tcp_ack_control_frames: 0,
            tcp_ack_pure_other: 0,
            tx_token_ring_full: 0,
            tx_token_invalid_ring: 0,
            tx_frames_published: 0,
            tx_publish_permit_acquires: 0,
            tx_publish_permit_busy: 0,
            tx_publish_permit_frames: 0,
            tx_publish_permit_max_frames: 0,
            tx_active_mark_calls: 0,
            tx_active_mark_already_set: 0,
            tx_active_mark_sets: 0,
            tx_retained_alloc_attempts: 0,
            tx_retained_alloc_successes: 0,
            tx_retained_alloc_misses: 0,
            tx_retained_release_scans: 0,
            try_send_retained_frames: 0,
            try_send_retained_max_frames: 0,
            try_send_queued_frames: 0,
            try_send_queued_max_frames: 0,
            flush_tx_calls: 0,
            flush_tx_frames: 0,
            flush_tx_max_frames: 0,
            tcp_retransmit_timer_segments: 0,
            tcp_retransmit_timer_bytes: 0,
            tx_ring_high_water_guest: 0,
            rx_ring_high_water_guest: 0,
            try_send_calls: 0,
            try_send_bytes: 0,
            try_send_would_block: 0,
            send_waits: 0,
            try_recv_calls: 0,
            try_recv_bytes: 0,
            try_recv_would_block: 0,
            recv_waits: 0,
            softirq_needed_checks: 0,
            softirq_runs: 0,
            softirq_poll_iterations: 0,
            softirq_progress_calls: 0,
            softirq_budget_exhausted: 0,
            softirq_owner_contention: 0,
            softirq_lane_owner_contention: 0,
            softirq_shard_lock_contention: 0,
            softirq_progress_rx: 0,
            softirq_progress_tx_space: 0,
            softirq_progress_timer: 0,
            readiness_wake_signals: 0,
            softirq_lane_progress_observations: 0,
            softirq_not_targeted_skips: 0,
            softirq_before_dequeue_runs: 0,
            softirq_external_io_blocked_runs: 0,
            softirq_before_yield_runs: 0,
            softirq_idle_runs: 0,
            softirq_workers_created: 0,
            softirq_ready_head_enqueues: 0,
            softirq_worker_parks: 0,
            softirq_worker_runs: 0,
            softirq_worker_progress_runs: 0,
            softirq_worker_no_progress_runs: 0,
            softirq_worker_budget_exhausted: 0,
            softirq_worker_owner_contention: 0,
            softirq_schedule_coalesced: 0,
            softirq_schedule_rx: 0,
            softirq_schedule_tx_space: 0,
            softirq_schedule_timer: 0,
            softirq_schedule_external_wake: 0,
            runtime_yield_checkpoint_requests: 0,
            runtime_yield_checkpoint_wrong_owner: 0,
            runtime_yield_checkpoint_no_source: 0,
            runtime_yield_checkpoint_no_progress: 0,
            runtime_yield_checkpoint_completed: 0,
            runtime_yield_checkpoint_post_progress_no_request: 0,
            runtime_yield_checkpoint_owner_missing: 0,
            readiness_wake_one_signals: 0,
            readiness_wake_all_signals: 0,
            rx_dispatch_calls: 0,
            rx_dispatch_frames: 0,
            rx_dispatch_drops: 0,
            rx_dispatch_contention: 0,
            rx_dispatch_arp_fanout: 0,
            _reserved: [0u8; 0],
        }
    }
}

impl Default for NetDeviceProfile {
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

/// Packet-mode descriptor. The ring slot size intentionally matches
/// `NetDesc`, allowing the same queue offsets to serve both modes.
#[repr(C, align(32))]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct NetPacketDesc {
    pub buf_idx: u32,
    pub len: u16,
    pub flags: u16,
    pub checksum_start: u16,
    pub checksum_offset: u16,
    pub l2_len: u16,
    pub l3_len: u16,
    pub queue_id: u16,
    pub hint_flags: u16,
    pub flow_hash_le: [u8; 8],
    pub flow_lane_hint: u16,
    pub _reserved: [u8; 2],
}

impl NetPacketDesc {
    pub const fn empty() -> Self {
        Self {
            buf_idx: 0,
            len: 0,
            flags: 0,
            checksum_start: 0,
            checksum_offset: 0,
            l2_len: 0,
            l3_len: 0,
            queue_id: 0,
            hint_flags: 0,
            flow_hash_le: [0u8; 8],
            flow_lane_hint: 0,
            _reserved: [0u8; 2],
        }
    }

    pub fn flow_hash_hint(self) -> Option<u64> {
        (self.hint_flags & NET_PACKET_HINT_FLOW_HASH_VALID != 0)
            .then_some(u64::from_le_bytes(self.flow_hash_le))
    }

    pub fn dst_ipv4_hint(self) -> Option<u32> {
        if self.hint_flags & NET_PACKET_HINT_DST_IPV4_VALID == 0 {
            return None;
        }
        let lane_bytes = self.flow_lane_hint.to_le_bytes();
        Some(u32::from_le_bytes([
            lane_bytes[0],
            lane_bytes[1],
            self._reserved[0],
            self._reserved[1],
        ]))
    }

    pub const fn tx_host_release_hint(self) -> bool {
        self.hint_flags & NET_PACKET_HINT_TX_HOST_RELEASE != 0
    }

    pub fn with_flow_hash_hint(mut self, flow_hash: u64) -> Self {
        self.hint_flags |= NET_PACKET_HINT_FLOW_HASH_VALID;
        self.flow_hash_le = flow_hash.to_le_bytes();
        self
    }

    pub const fn with_tx_host_release_hint(mut self) -> Self {
        self.hint_flags |= NET_PACKET_HINT_TX_HOST_RELEASE;
        self
    }

    pub fn with_dst_ipv4_hint(mut self, dst_ip: u32) -> Self {
        let bytes = dst_ip.to_le_bytes();
        self.hint_flags |= NET_PACKET_HINT_DST_IPV4_VALID;
        self.flow_lane_hint = u16::from_le_bytes([bytes[0], bytes[1]]);
        self._reserved = [bytes[2], bytes[3]];
        self
    }
}

impl Default for NetPacketDesc {
    fn default() -> Self {
        Self::empty()
    }
}

/// Packet descriptor flag: checksum fields are valid.
pub const NET_PACKET_FLAG_CHECKSUM_PARTIAL: u16 = 1 << 0;
/// Packet descriptor flag: frame was dropped/truncated by the producer.
pub const NET_PACKET_FLAG_TRUNCATED: u16 = 1 << 1;
/// Packet descriptor flag: IPv4 header checksum verification is unnecessary.
pub const NET_PACKET_FLAG_RX_IP_CSUM_UNNECESSARY: u16 = 1 << 2;
/// Packet descriptor flag: TCP checksum verification is unnecessary.
pub const NET_PACKET_FLAG_RX_TCP_CSUM_UNNECESSARY: u16 = 1 << 3;

/// Packet descriptor hint flag: `flow_hash` contains a canonical TCP flow hash.
pub const NET_PACKET_HINT_FLOW_HASH_VALID: u16 = 1 << 0;
/// Packet descriptor hint flag: `flow_lane_hint` contains a preferred logical RX lane.
pub const NET_PACKET_HINT_FLOW_LANE_VALID: u16 = 1 << 1;
/// Packet descriptor hint flag: retained TX buffer is released by the host.
pub const NET_PACKET_HINT_TX_HOST_RELEASE: u16 = 1 << 2;
/// Packet descriptor hint flag: `flow_lane_hint` plus `_reserved` carry an
/// advisory IPv4 destination address. Fluxion must validate the hinted target.
pub const NET_PACKET_HINT_DST_IPV4_VALID: u16 = 1 << 3;

pub const fn packet_tcp_flow_hash(
    src_ip: [u8; 4],
    dst_ip: [u8; 4],
    src_port: u16,
    dst_port: u16,
) -> u64 {
    let src_port_bytes = src_port.to_be_bytes();
    let dst_port_bytes = dst_port.to_be_bytes();
    let src = [
        src_ip[0],
        src_ip[1],
        src_ip[2],
        src_ip[3],
        src_port_bytes[0],
        src_port_bytes[1],
    ];
    let dst = [
        dst_ip[0],
        dst_ip[1],
        dst_ip[2],
        dst_ip[3],
        dst_port_bytes[0],
        dst_port_bytes[1],
    ];
    let (first, second) = if endpoint_le(src, dst) {
        (src, dst)
    } else {
        (dst, src)
    };
    let mut hash = 0xcbf2_9ce4_8422_2325u64;
    let mut i = 0;
    while i < first.len() {
        hash ^= first[i] as u64;
        hash = hash.wrapping_mul(0x0000_0100_0000_01b3);
        i += 1;
    }
    i = 0;
    while i < second.len() {
        hash ^= second[i] as u64;
        hash = hash.wrapping_mul(0x0000_0100_0000_01b3);
        i += 1;
    }
    hash ^= 6;
    hash.wrapping_mul(0x0000_0100_0000_01b3)
}

const fn endpoint_le(left: [u8; 6], right: [u8; 6]) -> bool {
    let mut i = 0;
    while i < left.len() {
        if left[i] < right[i] {
            return true;
        }
        if left[i] > right[i] {
            return false;
        }
        i += 1;
    }
    true
}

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
pub const NET_DEVICE_CONFIG_OFFSET: u64 = align_up(
    NET_REGION_HEADER_OFFSET + core::mem::size_of::<NetRegionHeader>() as u64,
    64,
);
pub const NET_DEVICE_STATUS_OFFSET: u64 = align_up(
    NET_DEVICE_CONFIG_OFFSET + core::mem::size_of::<NetDeviceConfig>() as u64,
    64,
);
pub const NET_WAKE_INTEREST_OFFSET: u64 = align_up(
    NET_DEVICE_STATUS_OFFSET + core::mem::size_of::<NetDeviceStatus>() as u64,
    64,
);
pub const NET_TX_ACTIVITY_OFFSET: u64 = align_up(
    NET_WAKE_INTEREST_OFFSET + core::mem::size_of::<NetWakeInterest>() as u64,
    64,
);
pub const NET_DEVICE_PROFILE_OFFSET: u64 = align_up(
    NET_TX_ACTIVITY_OFFSET + core::mem::size_of::<NetPacketTxActivity>() as u64,
    64,
);
pub const NET_COMMAND_RING_OFFSET: u64 = align_up(
    NET_DEVICE_PROFILE_OFFSET + core::mem::size_of::<NetDeviceProfile>() as u64,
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
pub const NET_PACKET_LANE_TABLE_OFFSET: u64 = align_up(
    NET_CONN_TABLE_OFFSET + (NET_MAX_CONNS as u64) * core::mem::size_of::<NetConnEntry>() as u64,
    64,
);
pub const NET_PACKET_LANE_QUEUE_STRIDE: u64 = align_up(
    (core::mem::size_of::<NetQueueHeader>() as u64
        + (NET_PACKET_LANE_DESC_RING_LEN as u64) * core::mem::size_of::<NetPacketDesc>() as u64)
        * NET_PACKET_LANE_QUEUE_COUNT,
    64,
);
pub const NET_PACKET_LANE_QUEUES_OFFSET: u64 = align_up(
    NET_PACKET_LANE_TABLE_OFFSET
        + (NET_PACKET_MAX_LANES as u64) * core::mem::size_of::<NetPacketLane>() as u64,
    64,
);
pub const NET_PACKET_ARENA_OFFSET: u64 = align_up(
    NET_PACKET_LANE_QUEUES_OFFSET + (NET_PACKET_MAX_LANES as u64) * NET_PACKET_LANE_QUEUE_STRIDE,
    64,
);
pub const NET_PACKET_ARENA_SIZE: u64 = NET_REGION_SIZE - NET_PACKET_ARENA_OFFSET;

pub const NET_RX_PACKET_BASE_IDX: u32 = NET_TX_PACKET_SLOTS;

#[inline]
pub const fn device_config_base() -> u64 {
    NET_REGION_BASE + NET_DEVICE_CONFIG_OFFSET
}

#[inline]
pub const fn device_status_base() -> u64 {
    NET_REGION_BASE + NET_DEVICE_STATUS_OFFSET
}

#[inline]
pub const fn wake_interest_base() -> u64 {
    NET_REGION_BASE + NET_WAKE_INTEREST_OFFSET
}

#[inline]
pub const fn tx_activity_base() -> u64 {
    NET_REGION_BASE + NET_TX_ACTIVITY_OFFSET
}

#[inline]
pub const fn device_profile_base() -> u64 {
    NET_REGION_BASE + NET_DEVICE_PROFILE_OFFSET
}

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
pub const fn packet_lane_table_base() -> u64 {
    NET_REGION_BASE + NET_PACKET_LANE_TABLE_OFFSET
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
pub const fn packet_lane_entry_addr(lane_id: u32) -> u64 {
    packet_lane_table_base() + (lane_id as u64) * core::mem::size_of::<NetPacketLane>() as u64
}

#[inline]
pub const fn packet_lane_tx_queue_offset(lane_id: u32) -> u64 {
    NET_PACKET_LANE_QUEUES_OFFSET + (lane_id as u64) * NET_PACKET_LANE_QUEUE_STRIDE
}

#[inline]
pub const fn packet_lane_tx_desc_slots_offset(lane_id: u32) -> u64 {
    packet_lane_tx_queue_offset(lane_id) + core::mem::size_of::<NetQueueHeader>() as u64
}

#[inline]
pub const fn packet_lane_rx_queue_offset(lane_id: u32) -> u64 {
    packet_lane_tx_desc_slots_offset(lane_id)
        + (NET_PACKET_LANE_DESC_RING_LEN as u64) * core::mem::size_of::<NetPacketDesc>() as u64
}

#[inline]
pub const fn packet_lane_rx_desc_slots_offset(lane_id: u32) -> u64 {
    packet_lane_rx_queue_offset(lane_id) + core::mem::size_of::<NetQueueHeader>() as u64
}

#[inline]
pub const fn packet_lane_rx_release_queue_offset(lane_id: u32) -> u64 {
    packet_lane_rx_desc_slots_offset(lane_id)
        + (NET_PACKET_LANE_DESC_RING_LEN as u64) * core::mem::size_of::<NetPacketDesc>() as u64
}

#[inline]
pub const fn packet_lane_rx_release_desc_slots_offset(lane_id: u32) -> u64 {
    packet_lane_rx_release_queue_offset(lane_id) + core::mem::size_of::<NetQueueHeader>() as u64
}

#[inline]
pub const fn packet_lane_tx_release_bitmap_offset(lane_id: u32) -> u64 {
    packet_lane_rx_release_desc_slots_offset(lane_id)
}

#[repr(C, align(64))]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct NetPacketRxReleaseBitmap {
    pub words: [u64; NET_PACKET_RX_RELEASE_BITMAP_WORDS],
    pub _reserved: [u8; 64 - NET_PACKET_RX_RELEASE_BITMAP_WORDS * core::mem::size_of::<u64>()],
}

impl NetPacketRxReleaseBitmap {
    pub const fn new() -> Self {
        Self {
            words: [0; NET_PACKET_RX_RELEASE_BITMAP_WORDS],
            _reserved: [0; 64 - NET_PACKET_RX_RELEASE_BITMAP_WORDS * core::mem::size_of::<u64>()],
        }
    }
}

impl Default for NetPacketRxReleaseBitmap {
    fn default() -> Self {
        Self::new()
    }
}

#[repr(C, align(64))]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct NetPacketTxReleaseBitmap {
    pub words: [u64; NET_PACKET_TX_RELEASE_BITMAP_WORDS],
    pub _reserved: [u8; 64 - NET_PACKET_TX_RELEASE_BITMAP_WORDS * core::mem::size_of::<u64>()],
}

impl NetPacketTxReleaseBitmap {
    pub const fn new() -> Self {
        Self {
            words: [0; NET_PACKET_TX_RELEASE_BITMAP_WORDS],
            _reserved: [0; 64 - NET_PACKET_TX_RELEASE_BITMAP_WORDS * core::mem::size_of::<u64>()],
        }
    }
}

impl Default for NetPacketTxReleaseBitmap {
    fn default() -> Self {
        Self::new()
    }
}

#[inline]
pub const fn packet_lane_tx_queue_addr(lane_id: u32) -> u64 {
    NET_REGION_BASE + packet_lane_tx_queue_offset(lane_id)
}

#[inline]
pub const fn packet_lane_rx_queue_addr(lane_id: u32) -> u64 {
    NET_REGION_BASE + packet_lane_rx_queue_offset(lane_id)
}

#[inline]
pub const fn packet_lane_tx_packet_base_idx(lane_id: u32) -> u32 {
    packet_lane_tx_packet_base_idx_for_count(lane_id, NET_PACKET_MAX_LANES as u16)
}

#[inline]
pub const fn packet_lane_rx_packet_base_idx(lane_id: u32) -> u32 {
    packet_lane_rx_packet_base_idx_for_count(lane_id, NET_PACKET_MAX_LANES as u16)
}

#[inline]
pub const fn packet_lane_count_for_layout(lane_count: u16) -> u32 {
    if lane_count == 0 {
        1
    } else if lane_count as u32 > NET_PACKET_MAX_LANES {
        NET_PACKET_MAX_LANES
    } else {
        lane_count as u32
    }
}

#[inline]
pub const fn packet_tx_slots_for_lanes(lane_count: u16) -> u32 {
    let lane_slots =
        packet_lane_count_for_layout(lane_count) * packet_lane_tx_slots_for_count(lane_count);
    if lane_slots < NET_DESC_RING_LEN {
        NET_DESC_RING_LEN
    } else {
        lane_slots
    }
}

#[inline]
pub const fn packet_rx_slots_for_lanes(lane_count: u16) -> u32 {
    let lane_slots = packet_lane_count_for_layout(lane_count) * NET_PACKET_LANE_RING_LEN;
    if lane_slots < NET_DESC_RING_LEN {
        NET_DESC_RING_LEN
    } else {
        lane_slots
    }
}

#[inline]
pub const fn packet_slot_count_for_lanes(lane_count: u16) -> u32 {
    packet_tx_slots_for_lanes(lane_count) + packet_rx_slots_for_lanes(lane_count)
}

#[inline]
pub const fn packet_rx_packet_base_idx_for_count(lane_count: u16) -> u32 {
    packet_tx_slots_for_lanes(lane_count)
}

#[inline]
pub const fn packet_lane_ring_len_for_count(lane_count: u16) -> u32 {
    let _ = packet_lane_count_for_layout(lane_count);
    NET_PACKET_LANE_RING_LEN
}

#[inline]
pub const fn packet_lane_tx_retained_slots_for_count(lane_count: u16) -> u32 {
    let lane_count = packet_lane_count_for_layout(lane_count);
    if lane_count <= NET_PACKET_TX_RETAINED_MAX_LANES {
        NET_PACKET_LANE_TX_RETAINED_SLOTS
    } else {
        0
    }
}

#[inline]
pub const fn packet_lane_tx_slots_for_count(lane_count: u16) -> u32 {
    NET_PACKET_LANE_RING_LEN + packet_lane_tx_retained_slots_for_count(lane_count)
}

#[inline]
pub const fn packet_lane_tx_packet_base_idx_for_count(lane_id: u32, lane_count: u16) -> u32 {
    let _ = packet_lane_count_for_layout(lane_count);
    lane_id * packet_lane_tx_slots_for_count(lane_count)
}

#[inline]
pub const fn packet_lane_rx_packet_base_idx_for_count(lane_id: u32, lane_count: u16) -> u32 {
    packet_rx_packet_base_idx_for_count(lane_count) + lane_id * NET_PACKET_LANE_RING_LEN
}

#[inline]
pub const fn packet_buf_addr(buf_idx: u32) -> u64 {
    packet_arena_base() + (buf_idx as u64) * NET_PACKET_BUF_SIZE as u64
}

// ── Compile-time validation ──────────────────────────────────────────────

const _: () = assert!(core::mem::size_of::<NetRegionHeader>() == 128);
const _: () = assert!(core::mem::size_of::<NetDeviceConfig>() == 64);
const _: () = assert!(core::mem::size_of::<NetDeviceStatus>() == 128);
const _: () = assert!(core::mem::size_of::<NetWakeInterest>() == 64);
const _: () = assert!(core::mem::size_of::<NetPacketTxActivity>() == 64);
const _: () = assert!(core::mem::size_of::<NetDeviceProfile>() == 1024);
const _: () = assert!(core::mem::size_of::<NetPacketLane>() == 64);
const _: () = assert!(core::mem::size_of::<NetQueueHeader>() == 64);
const _: () = assert!(core::mem::size_of::<NetPacketRxReleaseBitmap>() == 64);
const _: () = assert!(core::mem::size_of::<NetPacketTxReleaseBitmap>() == 64);
const _: () = assert!(core::mem::align_of::<NetQueueHeader>() == 64);
const _: () = assert!(core::mem::size_of::<NetCommand>() == 32);
const _: () = assert!(core::mem::size_of::<NetCompletion>() == 32);
const _: () = assert!(core::mem::size_of::<NetDesc>() == 32);
const _: () = assert!(core::mem::size_of::<NetPacketDesc>() == 32);
const _: () = assert!(core::mem::size_of::<NetConnEntry>() == 32);
const _: () = assert!(NET_DESC_RING_LEN > 0 && (NET_DESC_RING_LEN & (NET_DESC_RING_LEN - 1)) == 0);
const _: () = assert!(NET_CTRL_RING_LEN > 0 && (NET_CTRL_RING_LEN & (NET_CTRL_RING_LEN - 1)) == 0);
const _: () = assert!(NET_PACKET_LANE_DESC_RING_LEN >= NET_PACKET_LANE_RING_LEN);
const _: () = assert!(NET_PACKET_ARENA_OFFSET < NET_REGION_MAX_SIZE);
const _: () = assert!(
    NET_PACKET_LANE_TABLE_OFFSET
        + (NET_PACKET_MAX_LANES as u64) * core::mem::size_of::<NetPacketLane>() as u64
        <= NET_PACKET_LANE_QUEUES_OFFSET
);
const _: () = assert!(
    NET_PACKET_LANE_QUEUES_OFFSET + (NET_PACKET_MAX_LANES as u64) * NET_PACKET_LANE_QUEUE_STRIDE
        <= NET_PACKET_ARENA_OFFSET
);
const _: () = assert!(
    NET_PACKET_ARENA_OFFSET + (NET_PACKET_SLOT_COUNT as u64) * NET_PACKET_BUF_SIZE as u64
        <= NET_REGION_MAX_SIZE
);
const _: () =
    assert!(NET_PACKET_ARENA_SIZE >= (NET_PACKET_SLOT_COUNT as u64) * NET_PACKET_BUF_SIZE as u64);
const _: () = assert!(NET_TX_PACKET_SLOTS >= NET_PACKET_LANE_RING_LEN);
const _: () = assert!(NET_RX_PACKET_SLOTS >= NET_PACKET_LANE_RING_LEN);
const _: () =
    assert!(NET_REGION_BASE + NET_REGION_MAX_SIZE <= crate::layout::DEFAULT_VM_MEMORY_SIZE);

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
        assert_eq!(header.mode(), NetMode::Disabled);
        assert_eq!(header.queue_shards as u32, NET_QUEUE_SHARDS);
        assert_eq!(header.packet_buf_size as usize, NET_PACKET_BUF_SIZE);
        assert_eq!(header.packet_slot_count, packet_slot_count_for_lanes(1));
        assert_eq!(header.packet_lane_count, 1);
        assert_eq!(header.tx_packet_slots, packet_tx_slots_for_lanes(1));
        assert_eq!(header.rx_packet_slots, packet_rx_slots_for_lanes(1));
        assert_eq!(header.tx_activity_offset as u64, NET_TX_ACTIVITY_OFFSET);
        assert_eq!(header.packet_lane_ring_len as u32, NET_PACKET_LANE_RING_LEN);
        assert_eq!(
            header.packet_lane_table_offset as u64,
            NET_PACKET_LANE_TABLE_OFFSET
        );
    }

    #[test]
    fn test_packet_region_header_marks_device_config() {
        let header = NetRegionHeader::new_with_mode(NetMode::Packet);
        assert_eq!(header.mode(), NetMode::Packet);
        assert_ne!(header.flags & NET_REGION_FLAG_HAS_DEVICE_CONFIG, 0);
        assert_eq!(header.device_config_offset as u64, NET_DEVICE_CONFIG_OFFSET);
        assert_eq!(header.device_status_offset as u64, NET_DEVICE_STATUS_OFFSET);
        assert_eq!(header.wake_interest_offset as u64, NET_WAKE_INTEREST_OFFSET);
        assert_eq!(header.tx_activity_offset as u64, NET_TX_ACTIVITY_OFFSET);
    }

    #[test]
    fn test_packet_region_header_clamps_lane_count() {
        let zero = NetRegionHeader::new_with_mode_and_packet_lanes(NetMode::Packet, 0);
        let two = NetRegionHeader::new_with_mode_and_packet_lanes(NetMode::Packet, 2);
        let high = NetRegionHeader::new_with_mode_and_packet_lanes(NetMode::Packet, 99);
        assert_eq!(zero.packet_lane_count, 1);
        assert_eq!(zero.packet_lane_ring_len as u32, NET_PACKET_LANE_RING_LEN);
        assert_eq!(two.packet_lane_count, 2);
        assert_eq!(two.packet_lane_ring_len as u32, NET_PACKET_LANE_RING_LEN);
        assert_eq!(high.packet_lane_count as u32, NET_PACKET_MAX_LANES);
        assert_eq!(high.packet_lane_ring_len as u32, NET_PACKET_LANE_RING_LEN);
    }

    #[test]
    fn test_packet_region_header_uses_dynamic_packet_buf_size() {
        let jumbo_buf_size = packet_buf_size_for_mtu(9000);
        assert!(jumbo_buf_size as usize > NET_PACKET_BUF_SIZE);
        assert_eq!(jumbo_buf_size % NET_PACKET_BUF_ALIGN as u32, 0);

        let header = NetRegionHeader::new_with_mode_lanes_and_packet_buf_size(
            NetMode::Packet,
            2,
            jumbo_buf_size,
        );
        assert_eq!(header.packet_lane_count, 2);
        assert_eq!(header.packet_buf_size, jumbo_buf_size);
        assert_eq!(header.packet_slot_count, packet_slot_count_for_lanes(2));
    }

    #[test]
    fn test_device_status_defaults_to_empty_counters() {
        let status = NetDeviceStatus::new(NetDeviceState::LinkUp, NET_DEFAULT_MTU);
        assert_eq!(status.abi_version, NET_ABI_VERSION);
        assert_eq!(status.state(), NetDeviceState::LinkUp);
        assert_eq!(status.link_up, 1);
        assert_eq!(status.tx_packets, 0);
        assert_eq!(status.rx_packets, 0);
        assert_eq!(status.tx_bytes, 0);
        assert_eq!(status.rx_bytes, 0);
        assert_eq!(status.tx_invalid_desc, 0);
        assert_eq!(status.rx_truncated, 0);
        assert_eq!(status.tx_ring_high_water, 0);
        assert_eq!(status.rx_ring_high_water, 0);
        assert_eq!(status.rx_buffer_releases, 0);
        assert_eq!(status.rx_buffer_release_invalid, 0);
        assert_eq!(status.rx_buffer_free_empty, 0);
    }

    #[test]
    fn test_wake_interest_defaults_to_no_waiters() {
        let interest = NetWakeInterest::new();
        assert_eq!(interest.abi_version, NET_ABI_VERSION);
        assert_eq!(interest.generation, 0);
        assert_eq!(interest.rx_waiters, 0);
        assert_eq!(interest.tx_waiters, 0);
        assert!(!interest.has_rx_interest());
        assert!(!interest.has_tx_interest());
    }

    #[test]
    fn test_tx_activity_defaults_to_empty_mask() {
        let activity = NetPacketTxActivity::new();
        assert_eq!(activity.abi_version, NET_ABI_VERSION);
        assert_eq!(activity.lane_mask, 0);
        assert_eq!(activity.set_count, 0);
        assert_eq!(activity.clear_count, 0);
    }

    #[test]
    fn test_device_profile_defaults_to_empty_counters() {
        let profile = NetDeviceProfile::new();
        assert_eq!(profile.abi_version, NET_ABI_VERSION);
        assert_eq!(profile.poll_calls, 0);
        assert_eq!(profile.poll_iterations, 0);
        assert_eq!(profile.active_poll_calls, 0);
        assert_eq!(profile.tx_frames_published, 0);
        assert_eq!(profile.tx_publish_permit_acquires, 0);
        assert_eq!(profile.tx_publish_permit_busy, 0);
        assert_eq!(profile.tx_publish_permit_frames, 0);
        assert_eq!(profile.tx_publish_permit_max_frames, 0);
        assert_eq!(profile.tx_active_mark_calls, 0);
        assert_eq!(profile.tx_active_mark_already_set, 0);
        assert_eq!(profile.tx_active_mark_sets, 0);
        assert_eq!(profile.tx_retained_alloc_attempts, 0);
        assert_eq!(profile.tx_retained_alloc_successes, 0);
        assert_eq!(profile.tx_retained_alloc_misses, 0);
        assert_eq!(profile.tx_retained_release_scans, 0);
        assert_eq!(profile.try_send_retained_frames, 0);
        assert_eq!(profile.try_send_retained_max_frames, 0);
        assert_eq!(profile.try_send_queued_frames, 0);
        assert_eq!(profile.try_send_queued_max_frames, 0);
        assert_eq!(profile.flush_tx_calls, 0);
        assert_eq!(profile.flush_tx_frames, 0);
        assert_eq!(profile.flush_tx_max_frames, 0);
        assert_eq!(profile.rx_slot_copied_frames, 0);
        assert_eq!(profile.rx_slot_copied_bytes, 0);
        assert_eq!(profile.tcp_rx_payload_copied_chunks, 0);
        assert_eq!(profile.tcp_rx_payload_copied_bytes, 0);
        assert_eq!(profile.tcp_app_rx_copied_chunks, 0);
        assert_eq!(profile.tcp_app_rx_copied_bytes, 0);
        assert_eq!(profile.tcp_tx_payload_copied_chunks, 0);
        assert_eq!(profile.tcp_tx_payload_copied_bytes, 0);
        assert_eq!(profile.tcp_tx_frame_render_copied_chunks, 0);
        assert_eq!(profile.tcp_tx_frame_render_copied_bytes, 0);
        assert_eq!(profile.tcp_rx_ip_checksum_unnecessary, 0);
        assert_eq!(profile.tcp_rx_tcp_checksum_unnecessary, 0);
        assert_eq!(profile.tcp_mbuf_pool_hits, 0);
        assert_eq!(profile.tcp_mbuf_pool_misses, 0);
        assert_eq!(profile.tcp_mbuf_pool_recycles, 0);
        assert_eq!(profile.tcp_mbuf_pool_drops, 0);
        assert_eq!(profile.tcp_mbuf_pool_free_high_water, 0);
        assert_eq!(profile.tcp_rxq_high_water, 0);
        assert_eq!(profile.tcp_rx_ooo_high_water, 0);
        assert_eq!(profile.tcp_pending_tx_high_water, 0);
        assert_eq!(profile.tcp_tx_inflight_high_water, 0);
        assert_eq!(profile.tcp_tx_remote_window_high_water, 0);
        assert_eq!(profile.tcp_tx_write_budget_high_water, 0);
        assert_eq!(profile.tcp_tx_window_limited, 0);
        assert_eq!(profile.tcp_tx_stack_limited, 0);
        assert_eq!(profile.tcp_tx_zero_write_budget, 0);
        assert_eq!(profile.tcp_ack_data_frames, 0);
        assert_eq!(profile.tcp_ack_pure_immediate, 0);
        assert_eq!(profile.tcp_ack_pure_delayed_threshold, 0);
        assert_eq!(profile.tcp_ack_pure_delayed_timer, 0);
        assert_eq!(profile.tcp_ack_pure_window_update, 0);
        assert_eq!(profile.tcp_ack_pure_zero_window_probe, 0);
        assert_eq!(profile.tcp_ack_control_frames, 0);
        assert_eq!(profile.tcp_ack_pure_other, 0);
        assert_eq!(profile.try_send_calls, 0);
        assert_eq!(profile.try_recv_calls, 0);
        assert_eq!(profile.send_waits, 0);
        assert_eq!(profile.recv_waits, 0);
        assert_eq!(profile.softirq_runs, 0);
        assert_eq!(profile.softirq_progress_rx, 0);
        assert_eq!(profile.readiness_wake_signals, 0);
        assert_eq!(profile.rx_dispatch_calls, 0);
        assert_eq!(profile.rx_dispatch_drops, 0);
    }

    #[test]
    #[allow(clippy::assertions_on_constants)]
    fn test_offsets_are_monotonic() {
        assert!(NET_REGION_HEADER_OFFSET < NET_DEVICE_CONFIG_OFFSET);
        assert!(NET_DEVICE_CONFIG_OFFSET < NET_DEVICE_STATUS_OFFSET);
        assert!(NET_DEVICE_STATUS_OFFSET < NET_WAKE_INTEREST_OFFSET);
        assert!(NET_WAKE_INTEREST_OFFSET < NET_DEVICE_PROFILE_OFFSET);
        assert!(NET_DEVICE_PROFILE_OFFSET < NET_COMMAND_RING_OFFSET);
        assert!(NET_COMMAND_RING_OFFSET < NET_COMPLETION_RING_OFFSET);
        assert!(NET_COMPLETION_RING_OFFSET < NET_TX_QUEUE_OFFSET);
        assert!(NET_TX_QUEUE_OFFSET < NET_RX_QUEUE_OFFSET);
        assert!(NET_RX_QUEUE_OFFSET < NET_CONN_TABLE_OFFSET);
        assert!(NET_CONN_TABLE_OFFSET < NET_PACKET_LANE_TABLE_OFFSET);
        assert!(NET_PACKET_LANE_TABLE_OFFSET < NET_PACKET_LANE_QUEUES_OFFSET);
        assert!(NET_PACKET_LANE_QUEUES_OFFSET < NET_PACKET_ARENA_OFFSET);
        assert!(NET_CONN_TABLE_OFFSET < NET_PACKET_ARENA_OFFSET);
    }

    #[test]
    fn test_packet_lane_layout_is_non_overlapping() {
        for lane in 0..NET_PACKET_MAX_LANES {
            let desc = NetPacketLane::new(lane as u16);
            assert_eq!(desc.abi_version, NET_ABI_VERSION);
            assert_eq!(desc.lane_id as u32, lane);
            assert_eq!(
                desc.tx_queue_offset as u64,
                packet_lane_tx_queue_offset(lane)
            );
            assert_eq!(
                desc.rx_queue_offset as u64,
                packet_lane_rx_queue_offset(lane)
            );
            if NET_PACKET_RX_DECOUPLED_BUFFER_RELEASE {
                assert_eq!(
                    desc.rx_release_queue_offset as u64,
                    packet_lane_rx_release_queue_offset(lane)
                );
                assert_eq!(
                    desc.rx_release_desc_offset as u64,
                    packet_lane_rx_release_desc_slots_offset(lane)
                );
            } else {
                assert_eq!(desc.rx_release_queue_offset, 0);
                assert_eq!(desc.rx_release_desc_offset, 0);
            }
            assert_eq!(
                desc.tx_packet_base_idx,
                packet_lane_tx_packet_base_idx(lane)
            );
            assert_eq!(
                desc.rx_packet_base_idx,
                packet_lane_rx_packet_base_idx(lane)
            );
            assert_eq!(desc.ring_len, NET_PACKET_LANE_RING_LEN);
            assert_eq!(
                desc.rx_release_ring_len,
                if NET_PACKET_RX_DECOUPLED_BUFFER_RELEASE {
                    NET_PACKET_LANE_RING_LEN
                } else {
                    0
                }
            );
            if desc.tx_release_ring_len != 0 {
                assert_eq!(
                    desc.tx_release_bitmap_offset as u64,
                    packet_lane_tx_release_bitmap_offset(lane)
                );
                assert_eq!(desc.tx_release_ring_len, desc.tx_packet_slots);
                assert!(desc.tx_release_ring_len > desc.ring_len);
            } else {
                assert_eq!(desc.tx_release_bitmap_offset, 0);
            }

            let tx_start = desc.tx_queue_offset as u64;
            let tx_end = desc.rx_queue_offset as u64;
            let rx_start = desc.rx_queue_offset as u64;
            let next_lane_start = if lane + 1 == NET_PACKET_MAX_LANES {
                NET_PACKET_ARENA_OFFSET
            } else {
                packet_lane_tx_queue_offset(lane + 1)
            };
            let rx_end = if NET_PACKET_RX_DECOUPLED_BUFFER_RELEASE {
                desc.rx_release_queue_offset as u64
            } else {
                next_lane_start
            };
            assert!(tx_start < tx_end);
            assert!(rx_start < rx_end);
            if NET_PACKET_RX_DECOUPLED_BUFFER_RELEASE {
                let release_start = desc.rx_release_queue_offset as u64;
                assert!(release_start < next_lane_start);
                if desc.tx_release_ring_len != 0 {
                    let tx_release_start = desc.tx_release_bitmap_offset as u64;
                    assert!(release_start < tx_release_start);
                    assert!(
                        tx_release_start + core::mem::size_of::<NetPacketTxReleaseBitmap>() as u64
                            <= next_lane_start
                    );
                }
            }
            assert!(next_lane_start <= NET_PACKET_ARENA_OFFSET);
        }
    }

    #[test]
    fn test_packet_lane_layout_is_fixed_per_runtime_lane() {
        let one = NetPacketLane::new_with_lane_count(0, 1);
        assert_eq!(one.tx_packet_base_idx, 0);
        assert_eq!(
            one.rx_packet_base_idx,
            packet_rx_packet_base_idx_for_count(1)
        );
        assert_eq!(one.tx_packet_slots, packet_lane_tx_slots_for_count(1));
        assert_eq!(one.rx_packet_slots, NET_PACKET_LANE_RING_LEN);
        assert_eq!(one.ring_len, NET_PACKET_LANE_RING_LEN);

        let two0 = NetPacketLane::new_with_lane_count(0, 2);
        let two1 = NetPacketLane::new_with_lane_count(1, 2);
        assert_eq!(two0.tx_packet_slots, packet_lane_tx_slots_for_count(2));
        assert_eq!(two1.tx_packet_base_idx, packet_lane_tx_slots_for_count(2));
        assert_eq!(
            two1.rx_packet_base_idx,
            packet_rx_packet_base_idx_for_count(2) + NET_PACKET_LANE_RING_LEN
        );
    }

    #[test]
    fn test_dynamic_net_region_size_tracks_packet_lanes() {
        let four_lane_normal_size = 0x0040_0000;
        let six_lane_normal_size = 0x0060_0000;

        assert_eq!(net_region_size_for_lanes(1), NET_REGION_MIN_SIZE);
        assert_eq!(net_region_size_for_lanes(4), four_lane_normal_size);
        assert_eq!(net_region_size_for_lanes(6), six_lane_normal_size);
        assert_eq!(net_region_size_for_lanes(64), NET_REGION_MAX_SIZE);

        let layout = net_region_layout(crate::layout::DEFAULT_VM_MEMORY_SIZE, 6);
        assert_eq!(layout.size, six_lane_normal_size);
        assert_eq!(
            layout.base,
            crate::layout::DEFAULT_VM_MEMORY_SIZE - six_lane_normal_size
        );
        assert_eq!(layout.packet_lane_count, 6);
        assert_eq!(layout.packet_buf_size as usize, NET_PACKET_BUF_SIZE);
        assert_eq!(
            layout.tx_packet_slots,
            6 * packet_lane_tx_slots_for_count(6)
        );
        assert_eq!(layout.rx_packet_slots, 6 * NET_PACKET_LANE_RING_LEN);
    }

    #[test]
    fn test_dynamic_net_region_size_tracks_packet_buf_size() {
        let jumbo_buf_size = packet_buf_size_for_mtu(9000);
        let normal = net_region_size_for_lanes_and_buf_size(4, NET_PACKET_BUF_SIZE as u32);
        let jumbo = net_region_size_for_lanes_and_buf_size(4, jumbo_buf_size);

        assert_eq!(normal, net_region_size_for_lanes(4));
        assert!(jumbo > normal);

        let layout = net_region_layout_with_packet_buf_size(
            crate::layout::DEFAULT_VM_MEMORY_SIZE,
            4,
            jumbo_buf_size,
        );
        assert_eq!(layout.packet_buf_size, jumbo_buf_size);
        assert_eq!(layout.size, jumbo);
        assert_eq!(layout.base, crate::layout::DEFAULT_VM_MEMORY_SIZE - jumbo);
    }

    #[test]
    fn test_packet_desc_reuses_stream_desc_slot_size() {
        assert_eq!(
            core::mem::size_of::<NetPacketDesc>(),
            core::mem::size_of::<NetDesc>()
        );
        let desc = NetPacketDesc {
            buf_idx: 7,
            len: 128,
            flags: NET_PACKET_FLAG_CHECKSUM_PARTIAL,
            ..NetPacketDesc::empty()
        }
        .with_flow_hash_hint(0x1234);
        assert_eq!(desc.buf_idx, 7);
        assert_eq!(desc.len, 128);
        assert_ne!(desc.flags & NET_PACKET_FLAG_CHECKSUM_PARTIAL, 0);
        assert_eq!(NET_PACKET_FLAG_RX_IP_CSUM_UNNECESSARY, 1 << 2);
        assert_eq!(NET_PACKET_FLAG_RX_TCP_CSUM_UNNECESSARY, 1 << 3);
        assert_eq!(desc.flow_hash_hint(), Some(0x1234));
        assert_eq!(desc.dst_ipv4_hint(), None);
        let desc = desc.with_dst_ipv4_hint(0x0a00_0002);
        assert_eq!(desc.flow_hash_hint(), Some(0x1234));
        assert_eq!(desc.dst_ipv4_hint(), Some(0x0a00_0002));
        assert!(!desc.tx_host_release_hint());
        assert!(desc.with_tx_host_release_hint().tx_host_release_hint());
    }

    #[test]
    fn test_packet_tcp_flow_hash_is_direction_independent() {
        let forward = packet_tcp_flow_hash([10, 0, 0, 1], [10, 0, 0, 2], 1234, 80);
        let reverse = packet_tcp_flow_hash([10, 0, 0, 2], [10, 0, 0, 1], 80, 1234);
        let other = packet_tcp_flow_hash([10, 0, 0, 1], [10, 0, 0, 3], 1234, 80);

        assert_eq!(forward, reverse);
        assert_ne!(forward, other);
    }

    #[test]
    fn test_device_config_defaults_to_disabled() {
        let config = NetDeviceConfig::default();
        assert_eq!(config.mode(), NetMode::Disabled);
        assert_eq!(config.mtu, NET_DEFAULT_MTU);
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
        assert_eq!(
            crate::layout::net_region_base(crate::layout::DEFAULT_VM_MEMORY_SIZE),
            NET_REGION_BASE
        );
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
