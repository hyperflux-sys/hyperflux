//! Host side of a VM's shared-memory network region.

use std::collections::VecDeque;
use std::mem::MaybeUninit;
use std::ptr;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};

use hyperflux_common::{
    NET_ABI_VERSION, NET_DEVICE_CONFIG_OFFSET, NET_DEVICE_PROFILE_OFFSET, NET_DEVICE_STATUS_OFFSET,
    NET_PACKET_LANE_TABLE_OFFSET, NET_PACKET_MAX_LANES, NET_PACKET_RX_DECOUPLED_BUFFER_RELEASE,
    NET_PACKET_RX_RELEASE_BITMAP_WORDS, NET_PACKET_TX_RELEASE_BITMAP_WORDS,
    NET_REGION_HEADER_OFFSET, NET_TX_ACTIVITY_OFFSET, NET_WAKE_INTEREST_OFFSET, NetDeviceConfig,
    NetDeviceProfile, NetDeviceState, NetDeviceStatus, NetError as GuestNetError, NetMode,
    NetPacketDesc, NetPacketLane, NetPacketRxReleaseBitmap, NetPacketTxActivity,
    NetPacketTxReleaseBitmap, NetQueueHeader, NetRegionHeader, NetRegionLayout, NetWakeInterest,
    net_region_layout_with_packet_buf_size, packet_default_lane_count,
};
#[cfg(feature = "guest-pte-diag")]
use hyperflux_common::{PAGE_PRESENT, PAGE_PS, PML4_ADDR, PTE_ADDR_MASK};

use crate::vm::{VmNetConfig, VmNetMode};

/// Match Caladan's iokernel TX burst size for source-side borrowed handoff.
const PACKET_TX_BORROWED_INLINE_BATCH: usize = 64;

fn packet_tx_active_hint_lane_slice(active_lanes: u32) -> usize {
    if active_lanes <= 1 {
        usize::MAX
    } else {
        (PACKET_TX_BORROWED_INLINE_BATCH / active_lanes as usize).max(1)
    }
}

pub type NetBackendHandle = Arc<Mutex<NetBackend>>;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PacketTxActivitySnapshot {
    pub valid: bool,
    pub abi_version: u32,
    pub lane_mask: u64,
    pub set_count: u64,
    pub clear_count: u64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PacketLaneQueueSnapshot {
    pub lane_id: usize,
    pub valid: bool,
    pub active: bool,
    pub tx_head: u32,
    pub tx_tail: u32,
    pub tx_size: u32,
    pub tx_occupancy: u32,
    pub rx_head: u32,
    pub rx_tail: u32,
    pub rx_size: u32,
    pub rx_occupancy: u32,
    pub rx_free_slots: u32,
    pub rx_in_use_slots: u32,
}

#[cfg(feature = "guest-pte-diag")]
#[derive(Debug, Clone, Copy)]
pub struct GuestPteSnapshot {
    pub vaddr: u64,
    pub pml4e: Option<u64>,
    pub pdpte: Option<u64>,
    pub pde: Option<u64>,
    pub pte: Option<u64>,
    pub present: bool,
    pub huge_page: bool,
    pub failed_level: Option<&'static str>,
}

#[derive(Debug, Clone)]
pub struct GuestPacketFrame {
    pub data: Vec<u8>,
    pub flags: u16,
    pub queue_id: u16,
}

#[derive(Debug, Clone, Copy)]
pub struct GuestPacketRef<'a> {
    pub data: &'a [u8],
    pub flags: u16,
    pub queue_id: u16,
    pub flow_hash_hint: Option<u64>,
    pub dst_ipv4_hint: Option<u32>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PacketTxHostRelease {
    pub lane: u16,
    pub word: u16,
    pub mask: u64,
}

#[derive(Debug, Clone, Copy)]
pub struct GuestPacketLease {
    data_ptr: *const u8,
    len: usize,
    pub flags: u16,
    pub queue_id: u16,
    pub flow_hash_hint: Option<u64>,
    pub dst_ipv4_hint: Option<u32>,
    pub host_release: Option<PacketTxHostRelease>,
}

impl GuestPacketLease {
    fn new(frame: GuestPacketRef<'_>, host_release: Option<PacketTxHostRelease>) -> Self {
        Self {
            data_ptr: frame.data.as_ptr(),
            len: frame.data.len(),
            flags: frame.flags,
            queue_id: frame.queue_id,
            flow_hash_hint: frame.flow_hash_hint,
            dst_ipv4_hint: frame.dst_ipv4_hint,
            host_release,
        }
    }

    /// Reconstruct a borrowed frame from a retained Packet TX lease.
    ///
    /// This is the host-side analogue of Caladan holding an mbuf over
    /// runtime-owned packet memory until loopback/NIC completion.
    ///
    /// # Safety
    ///
    /// The source retained slot must not have been released back to FluxOS, and
    /// must not be released while the returned frame is in use.
    pub unsafe fn as_ref<'a>(&self) -> GuestPacketRef<'a> {
        GuestPacketRef {
            data: unsafe { std::slice::from_raw_parts(self.data_ptr, self.len) },
            flags: self.flags,
            queue_id: self.queue_id,
            flow_hash_hint: self.flow_hash_hint,
            dst_ipv4_hint: self.dst_ipv4_hint,
        }
    }

    #[allow(clippy::len_without_is_empty)] // a leased frame is never empty
    pub fn len(&self) -> usize {
        self.len
    }
}

#[derive(Debug, Clone, Copy)]
pub struct PacketRxFrameRef<'a> {
    pub data: &'a [u8],
    pub flags: u16,
}

impl<'a> From<&'a [u8]> for PacketRxFrameRef<'a> {
    fn from(data: &'a [u8]) -> Self {
        Self { data, flags: 0 }
    }
}

struct InlineGuestPacketRefBatch<'a> {
    frames: [MaybeUninit<GuestPacketRef<'a>>; PACKET_TX_BORROWED_INLINE_BATCH],
    len: usize,
}

impl<'a> InlineGuestPacketRefBatch<'a> {
    fn new() -> Self {
        Self {
            // `MaybeUninit<T>` may be left uninitialized. `push()` initializes
            // exactly the first `len` entries and `GuestPacketRef` is `Copy`,
            // so `clear()` does not need to drop old entries.
            frames: unsafe {
                MaybeUninit::<
                    [MaybeUninit<GuestPacketRef<'a>>; PACKET_TX_BORROWED_INLINE_BATCH],
                >::uninit()
                .assume_init()
            },
            len: 0,
        }
    }

    fn push(&mut self, frame: GuestPacketRef<'a>) -> bool {
        if self.len >= self.frames.len() {
            return false;
        }
        self.frames[self.len].write(frame);
        self.len += 1;
        true
    }

    fn as_slice(&self) -> &[GuestPacketRef<'a>] {
        unsafe { std::slice::from_raw_parts(self.frames.as_ptr().cast(), self.len) }
    }

    fn len(&self) -> usize {
        self.len
    }

    fn is_empty(&self) -> bool {
        self.len == 0
    }

    fn clear(&mut self) {
        self.len = 0;
    }
}

pub struct PacketTxLeaseBatch {
    frames: [MaybeUninit<GuestPacketLease>; PACKET_TX_BORROWED_INLINE_BATCH],
    len: usize,
}

impl PacketTxLeaseBatch {
    pub fn new() -> Self {
        Self {
            frames: [const { MaybeUninit::uninit() }; PACKET_TX_BORROWED_INLINE_BATCH],
            len: 0,
        }
    }

    fn push(&mut self, frame: GuestPacketLease) -> bool {
        if self.len >= self.frames.len() {
            return false;
        }
        self.frames[self.len].write(frame);
        self.len += 1;
        true
    }

    pub fn as_slice(&self) -> &[GuestPacketLease] {
        unsafe { std::slice::from_raw_parts(self.frames.as_ptr().cast(), self.len) }
    }

    pub fn len(&self) -> usize {
        self.len
    }

    pub fn is_empty(&self) -> bool {
        self.len == 0
    }

    pub fn clear(&mut self) {
        self.len = 0;
    }
}

impl Default for PacketTxLeaseBatch {
    fn default() -> Self {
        Self::new()
    }
}

impl GuestPacketFrame {
    pub fn from_ref(frame: GuestPacketRef<'_>) -> Self {
        Self {
            data: frame.data.to_vec(),
            flags: frame.flags,
            queue_id: frame.queue_id,
        }
    }
}

#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub struct PacketTxDrainStats {
    pub frames: usize,
    pub bytes: u64,
    pub invalid_desc: u64,
    pub drops: u64,
    pub ring_high_water: u32,
    pub lanes_scanned: u64,
    pub empty_lanes: u64,
    pub nonempty_lanes: u64,
    pub callback_calls: u64,
    pub callback_full_flushes: u64,
    pub callback_frames: u64,
    pub callback_max_frames: u64,
    pub tail_commit_calls: u64,
    pub tail_commit_lanes: u64,
    pub active_hint_mask_lanes: u64,
    pub retained_tail_early_commit_calls: u64,
    pub retained_tail_early_commit_lanes: u64,
    pub retained_tail_early_commit_frames: u64,
    pub lane_occupancy_1: u64,
    pub lane_occupancy_2_3: u64,
    pub lane_occupancy_4_7: u64,
    pub lane_occupancy_8_15: u64,
    pub lane_occupancy_16_plus: u64,
    pub retained_tx_buf_frames: u64,
    pub ring_tx_buf_frames: u64,
    pub host_released_retained_tx_frames: u64,
    pub retained_lease_blocked_ring_frames: u64,
    pub active_hint_cleared_lanes: u64,
    pub active_hint_reactivated_lanes: u64,
}

impl PacketTxDrainStats {
    fn record_lane_initial_occupancy(&mut self, occupancy: u32) {
        match occupancy {
            0 => {}
            1 => self.lane_occupancy_1 = self.lane_occupancy_1.saturating_add(1),
            2..=3 => self.lane_occupancy_2_3 = self.lane_occupancy_2_3.saturating_add(1),
            4..=7 => self.lane_occupancy_4_7 = self.lane_occupancy_4_7.saturating_add(1),
            8..=15 => self.lane_occupancy_8_15 = self.lane_occupancy_8_15.saturating_add(1),
            _ => {
                self.lane_occupancy_16_plus = self.lane_occupancy_16_plus.saturating_add(1);
            }
        }
    }

    fn record_retained_tail_early_commit(&mut self, lanes: usize, frames: u64) {
        if lanes == 0 {
            return;
        }
        self.tail_commit_calls = self.tail_commit_calls.saturating_add(1);
        self.tail_commit_lanes = self.tail_commit_lanes.saturating_add(lanes as u64);
        self.retained_tail_early_commit_calls =
            self.retained_tail_early_commit_calls.saturating_add(1);
        self.retained_tail_early_commit_lanes = self
            .retained_tail_early_commit_lanes
            .saturating_add(lanes as u64);
        self.retained_tail_early_commit_frames = self
            .retained_tail_early_commit_frames
            .saturating_add(frames);
    }
}

#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub struct PacketRxBatchStats {
    pub delivered_frames: usize,
    pub delivered_bytes: u64,
    pub dropped_frames: u64,
    pub dropped_bytes: u64,
    pub consumed_frames: usize,
    pub stopped_by_full: bool,
    pub initial_occupancy: u32,
    pub final_occupancy: u32,
    pub rx_release_scans: u64,
    pub rx_release_scan_skips: u64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum PacketRxFullPolicy {
    DropOneAndStop,
    StopBeforeFull,
}

#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
struct PacketTxActivityClearOutcome {
    cleared: bool,
    reactivated: bool,
}

#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub struct PacketQueuePressureSnapshot {
    pub lane_count: usize,
    pub rx_occupancy: u32,
    pub tx_occupancy: u32,
    pub rx_busy_lanes: u32,
    pub tx_busy_lanes: u32,
    pub rx_full_lanes: u32,
    pub tx_full_lanes: u32,
    pub rx_busy_lane_mask: u64,
    pub tx_busy_lane_mask: u64,
    pub rx_progress_lane_mask: u64,
    pub tx_progress_lane_mask: u64,
    pub rx_full_lane_mask: u64,
    pub tx_full_lane_mask: u64,
    pub rx_oldest_busy_since_tsc: Option<u64>,
    pub tx_oldest_busy_since_tsc: Option<u64>,
}

/// Host view of one VM's network region, with the host-owned Packet ring state.
pub struct NetBackend {
    mode: VmNetMode,
    device_config: VmNetConfig,
    guest_mem_base: *mut u8,
    guest_mem_size: u64,
    net_layout: NetRegionLayout,
    packet_lanes: Box<[NetPacketLane]>,
    enabled: bool,
    packet_rx_busy_since_tsc: [u64; NET_PACKET_MAX_LANES as usize],
    packet_tx_busy_since_tsc: [u64; NET_PACKET_MAX_LANES as usize],
    packet_rx_last_tail: [u32; NET_PACKET_MAX_LANES as usize],
    packet_tx_last_tail: [u32; NET_PACKET_MAX_LANES as usize],
    /// When a snapshot last saw that the guest had taken packets from the lane.
    packet_rx_taken_tsc: [u64; NET_PACKET_MAX_LANES as usize],
    packet_rx_free_slots: Vec<VecDeque<u32>>,
    packet_rx_in_use_words: Vec<[u64; NET_PACKET_RX_RELEASE_BITMAP_WORDS]>,
    packet_rx_deferred_head: [u32; NET_PACKET_MAX_LANES as usize],
    packet_rx_deferred_active_mask: u64,
}

unsafe impl Send for NetBackend {}

impl NetBackend {
    pub fn new(guest_mem_base: *mut u8, guest_mem_size: u64) -> Self {
        Self::new_with_config(guest_mem_base, guest_mem_size, VmNetConfig::default())
    }

    pub fn new_with_config(
        guest_mem_base: *mut u8,
        guest_mem_size: u64,
        device_config: VmNetConfig,
    ) -> Self {
        Self::new_with_config_and_vcpus(guest_mem_base, guest_mem_size, device_config, 1)
    }

    pub fn new_with_config_and_vcpus(
        guest_mem_base: *mut u8,
        guest_mem_size: u64,
        device_config: VmNetConfig,
        configured_vcpus: usize,
    ) -> Self {
        let packet_lane_count = if device_config.mode == VmNetMode::Packet {
            packet_default_lane_count(configured_vcpus.max(1))
        } else {
            1
        };
        let net_layout = net_region_layout_with_packet_buf_size(
            guest_mem_size,
            packet_lane_count as u16,
            device_config.packet_buf_size(),
        );
        let enabled = net_layout.size <= guest_mem_size
            && net_layout.base.saturating_add(net_layout.size) <= guest_mem_size;
        let lane_count = net_layout.packet_lane_count.max(1);
        let packet_lanes: Box<[NetPacketLane]> = (0..lane_count)
            .map(|lane| NetPacketLane::new_with_lane_count(lane, lane_count))
            .collect();
        let (packet_rx_free_slots, packet_rx_in_use_words) =
            Self::packet_rx_slot_state(device_config.mode, &packet_lanes);
        let backend = Self {
            mode: device_config.mode,
            device_config,
            guest_mem_base,
            guest_mem_size,
            net_layout,
            packet_lanes,
            enabled,
            packet_rx_busy_since_tsc: [0; NET_PACKET_MAX_LANES as usize],
            packet_tx_busy_since_tsc: [0; NET_PACKET_MAX_LANES as usize],
            packet_rx_last_tail: [0; NET_PACKET_MAX_LANES as usize],
            packet_tx_last_tail: [0; NET_PACKET_MAX_LANES as usize],
            packet_rx_taken_tsc: [0; NET_PACKET_MAX_LANES as usize],
            packet_rx_free_slots,
            packet_rx_in_use_words,
            packet_rx_deferred_head: [0; NET_PACKET_MAX_LANES as usize],
            packet_rx_deferred_active_mask: 0,
        };
        backend.init_shared_region();
        backend
    }

    fn packet_rx_slot_state(
        mode: VmNetMode,
        packet_lanes: &[NetPacketLane],
    ) -> (
        Vec<VecDeque<u32>>,
        Vec<[u64; NET_PACKET_RX_RELEASE_BITMAP_WORDS]>,
    ) {
        let mut free_lanes = Vec::with_capacity(packet_lanes.len());
        let mut in_use_lanes = Vec::with_capacity(packet_lanes.len());
        for meta in packet_lanes {
            let mut free = VecDeque::new();
            if mode == VmNetMode::Packet {
                let end = meta.rx_packet_base_idx.saturating_add(meta.rx_packet_slots);
                for buf_idx in meta.rx_packet_base_idx..end {
                    free.push_back(buf_idx);
                }
            }
            free_lanes.push(free);
            in_use_lanes.push([0; NET_PACKET_RX_RELEASE_BITMAP_WORDS]);
        }
        (free_lanes, in_use_lanes)
    }

    #[cfg(feature = "guest-pte-diag")]
    fn read_guest_u64(&self, gpa: u64) -> Option<u64> {
        if gpa.checked_add(8)? > self.guest_mem_size {
            return None;
        }
        let ptr = unsafe { self.guest_mem_base.add(gpa as usize) as *const u64 };
        Some(unsafe { ptr::read_volatile(ptr) })
    }

    #[cfg(feature = "guest-pte-diag")]
    pub fn guest_pte_snapshot(&self, vaddr: u64) -> GuestPteSnapshot {
        self.guest_pte_snapshot_from_root(PML4_ADDR, vaddr)
    }

    #[cfg(feature = "guest-pte-diag")]
    pub fn guest_pte_snapshot_from_root(&self, pml4_addr: u64, vaddr: u64) -> GuestPteSnapshot {
        let pml4_idx = (vaddr >> 39) & 0x1ff;
        let pdpt_idx = (vaddr >> 30) & 0x1ff;
        let pd_idx = (vaddr >> 21) & 0x1ff;
        let pt_idx = (vaddr >> 12) & 0x1ff;

        let Some(pml4e) = self.read_guest_u64(pml4_addr + pml4_idx * 8) else {
            return GuestPteSnapshot {
                vaddr,
                pml4e: None,
                pdpte: None,
                pde: None,
                pte: None,
                present: false,
                huge_page: false,
                failed_level: Some("pml4"),
            };
        };
        if (pml4e & PAGE_PRESENT) == 0 {
            return GuestPteSnapshot {
                vaddr,
                pml4e: Some(pml4e),
                pdpte: None,
                pde: None,
                pte: None,
                present: false,
                huge_page: false,
                failed_level: Some("pml4"),
            };
        }

        let Some(pdpte) = self.read_guest_u64((pml4e & PTE_ADDR_MASK) + pdpt_idx * 8) else {
            return GuestPteSnapshot {
                vaddr,
                pml4e: Some(pml4e),
                pdpte: None,
                pde: None,
                pte: None,
                present: false,
                huge_page: false,
                failed_level: Some("pdpt"),
            };
        };
        if (pdpte & PAGE_PRESENT) == 0 {
            return GuestPteSnapshot {
                vaddr,
                pml4e: Some(pml4e),
                pdpte: Some(pdpte),
                pde: None,
                pte: None,
                present: false,
                huge_page: false,
                failed_level: Some("pdpt"),
            };
        }

        let Some(pde) = self.read_guest_u64((pdpte & PTE_ADDR_MASK) + pd_idx * 8) else {
            return GuestPteSnapshot {
                vaddr,
                pml4e: Some(pml4e),
                pdpte: Some(pdpte),
                pde: None,
                pte: None,
                present: false,
                huge_page: false,
                failed_level: Some("pd"),
            };
        };
        if (pde & PAGE_PRESENT) == 0 {
            return GuestPteSnapshot {
                vaddr,
                pml4e: Some(pml4e),
                pdpte: Some(pdpte),
                pde: Some(pde),
                pte: None,
                present: false,
                huge_page: false,
                failed_level: Some("pd"),
            };
        }
        if (pde & PAGE_PS) != 0 {
            return GuestPteSnapshot {
                vaddr,
                pml4e: Some(pml4e),
                pdpte: Some(pdpte),
                pde: Some(pde),
                pte: None,
                present: true,
                huge_page: true,
                failed_level: None,
            };
        }

        let Some(pte) = self.read_guest_u64((pde & PTE_ADDR_MASK) + pt_idx * 8) else {
            return GuestPteSnapshot {
                vaddr,
                pml4e: Some(pml4e),
                pdpte: Some(pdpte),
                pde: Some(pde),
                pte: None,
                present: false,
                huge_page: false,
                failed_level: Some("pt"),
            };
        };
        GuestPteSnapshot {
            vaddr,
            pml4e: Some(pml4e),
            pdpte: Some(pdpte),
            pde: Some(pde),
            pte: Some(pte),
            present: (pte & PAGE_PRESENT) != 0,
            huge_page: false,
            failed_level: ((pte & PAGE_PRESENT) == 0).then_some("pte"),
        }
    }

    pub fn net_mode(&self) -> VmNetMode {
        self.mode
    }

    pub fn packet_lane_count(&self) -> usize {
        self.net_layout.packet_lane_count.max(1) as usize
    }

    pub fn packet_buf_size(&self) -> usize {
        self.net_layout.packet_buf_size as usize
    }

    pub fn net_region_layout(&self) -> NetRegionLayout {
        self.net_layout
    }

    pub fn device_config(&self) -> &VmNetConfig {
        &self.device_config
    }

    pub fn device_status_snapshot(&self) -> Option<NetDeviceStatus> {
        if !self.enabled {
            return None;
        }
        Some(unsafe { ptr::read_volatile(self.device_status_ptr()) })
    }

    pub fn wake_interest_snapshot(&self) -> Option<NetWakeInterest> {
        if !self.enabled || self.mode != VmNetMode::Packet {
            return None;
        }

        // The caller has just freed ring space or a slot. The guest registers
        // its interest and then looks at them again, so one of the two sees the
        // other only if neither CPU reorders the store and the load.
        std::sync::atomic::fence(std::sync::atomic::Ordering::SeqCst);
        for _ in 0..3 {
            let generation_before =
                unsafe { ptr::read_volatile(&(*self.wake_interest_ptr()).generation) };
            std::sync::atomic::fence(std::sync::atomic::Ordering::Acquire);
            let snapshot = unsafe { ptr::read_volatile(self.wake_interest_ptr()) };
            std::sync::atomic::fence(std::sync::atomic::Ordering::Acquire);
            let generation_after =
                unsafe { ptr::read_volatile(&(*self.wake_interest_ptr()).generation) };
            if generation_before == generation_after && snapshot.abi_version == NET_ABI_VERSION {
                return Some(snapshot);
            }
        }

        None
    }

    fn packet_tx_activity_mask_snapshot(&self) -> Option<u64> {
        if !self.enabled || self.mode != VmNetMode::Packet {
            return None;
        }
        let activity = self.tx_activity_ptr();
        let abi_version = unsafe { ptr::read_volatile(&(*activity).abi_version) };
        if abi_version != NET_ABI_VERSION {
            return None;
        }
        let mask = unsafe {
            let mask_ptr = core::ptr::addr_of!((*activity).lane_mask) as *const AtomicU64;
            (*mask_ptr).load(Ordering::Acquire)
        };
        Some(mask & Self::packet_lane_mask(self.packet_lane_count()))
    }

    pub fn packet_tx_activity_addr(&self) -> Option<usize> {
        if !self.enabled || self.mode != VmNetMode::Packet {
            return None;
        }
        Some(self.tx_activity_ptr() as usize)
    }

    pub fn packet_tx_activity_snapshot(&self) -> Option<PacketTxActivitySnapshot> {
        if !self.enabled || self.mode != VmNetMode::Packet {
            return None;
        }
        let activity = self.tx_activity_ptr();
        let abi_version = unsafe { ptr::read_volatile(&(*activity).abi_version) };
        let lane_mask = unsafe {
            let mask_ptr = core::ptr::addr_of!((*activity).lane_mask) as *const AtomicU64;
            (*mask_ptr).load(Ordering::Acquire)
        };
        let set_count = unsafe {
            let set_count_ptr = core::ptr::addr_of!((*activity).set_count) as *const AtomicU64;
            (*set_count_ptr).load(Ordering::Acquire)
        };
        let clear_count = unsafe {
            let clear_count_ptr = core::ptr::addr_of!((*activity).clear_count) as *const AtomicU64;
            (*clear_count_ptr).load(Ordering::Acquire)
        };
        let valid = abi_version == NET_ABI_VERSION;
        Some(PacketTxActivitySnapshot {
            valid,
            abi_version,
            lane_mask: if valid {
                lane_mask & Self::packet_lane_mask(self.packet_lane_count())
            } else {
                lane_mask
            },
            set_count,
            clear_count,
        })
    }

    pub fn packet_lane_queue_snapshots(&self) -> Option<Vec<PacketLaneQueueSnapshot>> {
        if !self.enabled || self.mode != VmNetMode::Packet {
            return None;
        }
        let active_mask = self
            .packet_tx_activity_snapshot()
            .filter(|snapshot| snapshot.valid)
            .map(|snapshot| snapshot.lane_mask)
            .unwrap_or(0);
        let mut lanes = Vec::with_capacity(self.packet_lane_count());
        for lane_id in 0..self.packet_lane_count() {
            let Some(meta) = self.packet_lane_meta(lane_id) else {
                lanes.push(PacketLaneQueueSnapshot {
                    lane_id,
                    valid: false,
                    active: (active_mask & (1u64 << lane_id.min(63))) != 0,
                    tx_head: 0,
                    tx_tail: 0,
                    tx_size: 0,
                    tx_occupancy: 0,
                    rx_head: 0,
                    rx_tail: 0,
                    rx_size: 0,
                    rx_occupancy: 0,
                    rx_free_slots: 0,
                    rx_in_use_slots: 0,
                });
                continue;
            };
            let tx_ring = self.packet_lane_tx_ring(meta);
            let rx_ring = self.packet_lane_rx_ring(meta);
            let tx_head = unsafe { ptr::read_volatile(&(*tx_ring).head) };
            let tx_tail = unsafe { ptr::read_volatile(&(*tx_ring).tail) };
            let tx_size = meta.ring_len;
            let rx_head = unsafe { ptr::read_volatile(&(*rx_ring).head) };
            let rx_tail = unsafe { ptr::read_volatile(&(*rx_ring).tail) };
            let rx_size = meta.ring_len;
            let tx_valid = tx_head < tx_size && tx_tail < tx_size;
            let rx_valid = rx_head < rx_size && rx_tail < rx_size;
            let rx_free_slots = self
                .packet_rx_free_slots
                .get(lane_id)
                .map(|slots| slots.len().min(u32::MAX as usize) as u32)
                .unwrap_or(0);
            let rx_in_use_slots = self
                .packet_rx_in_use_words
                .get(lane_id)
                .map(|words| words.iter().map(|word| word.count_ones()).sum::<u32>())
                .unwrap_or(0);
            lanes.push(PacketLaneQueueSnapshot {
                lane_id,
                valid: tx_valid && rx_valid,
                active: lane_id < 64 && (active_mask & (1u64 << lane_id)) != 0,
                tx_head,
                tx_tail,
                tx_size,
                tx_occupancy: if tx_valid {
                    Self::ring_occupancy(tx_head, tx_tail, tx_size)
                } else {
                    0
                },
                rx_head,
                rx_tail,
                rx_size,
                rx_occupancy: if rx_valid {
                    Self::ring_occupancy(rx_head, rx_tail, rx_size)
                } else {
                    0
                },
                rx_free_slots,
                rx_in_use_slots,
            });
        }
        Some(lanes)
    }

    pub fn device_profile_snapshot(&self) -> Option<NetDeviceProfile> {
        if !self.enabled || self.mode != VmNetMode::Packet {
            return None;
        }
        let snapshot = unsafe { ptr::read_volatile(self.device_profile_ptr()) };
        (snapshot.abi_version == NET_ABI_VERSION).then_some(snapshot)
    }

    fn init_shared_region(&self) {
        if !self.enabled {
            return;
        }

        let mode: NetMode = self.mode.into();
        let packet_lane_count = self.packet_lane_count();
        unsafe {
            ptr::write_volatile(
                self.region_header(),
                NetRegionHeader::new_with_mode_lanes_and_packet_buf_size(
                    mode,
                    packet_lane_count as u16,
                    self.net_layout.packet_buf_size,
                ),
            );
            ptr::write_volatile(self.device_config_ptr(), self.shared_device_config());
            ptr::write_volatile(
                self.device_status_ptr(),
                NetDeviceStatus::new(
                    match self.mode {
                        VmNetMode::Disabled => NetDeviceState::Down,
                        VmNetMode::Packet => NetDeviceState::LinkUp,
                    },
                    self.device_config.effective_mtu(),
                ),
            );
            ptr::write_volatile(self.wake_interest_ptr(), NetWakeInterest::new());
            ptr::write_volatile(self.tx_activity_ptr(), NetPacketTxActivity::new());
            ptr::write_volatile(self.device_profile_ptr(), NetDeviceProfile::new());
            for (lane, &meta) in self.packet_lanes.iter().enumerate() {
                ptr::write_volatile(self.packet_lane_ptr(lane), meta);
                ptr::write_volatile(
                    self.packet_lane_tx_ring(meta),
                    NetQueueHeader::new(meta.ring_len),
                );
                ptr::write_volatile(
                    self.packet_lane_rx_ring(meta),
                    NetQueueHeader::new(meta.ring_len),
                );
                if NET_PACKET_RX_DECOUPLED_BUFFER_RELEASE {
                    ptr::write_volatile(
                        self.packet_lane_rx_release_bitmap(meta),
                        NetPacketRxReleaseBitmap::new(),
                    );
                }
                if meta.tx_release_ring_len != 0 {
                    ptr::write_volatile(
                        self.packet_lane_tx_release_bitmap(meta),
                        NetPacketTxReleaseBitmap::new(),
                    );
                }
            }
        }
    }

    fn shared_device_config(&self) -> NetDeviceConfig {
        match self.mode {
            VmNetMode::Disabled => NetDeviceConfig::disabled(),
            VmNetMode::Packet => NetDeviceConfig::packet(
                self.device_config.mac,
                self.device_config.ipv4,
                self.device_config.netmask,
                self.device_config.gateway,
                self.device_config.effective_mtu(),
            ),
        }
    }

    #[inline]
    fn guest_ptr<T>(&self, gpa: u64) -> *mut T {
        assert!(
            gpa + core::mem::size_of::<T>() as u64 <= self.guest_mem_size,
            "GPA {:#x} out of bounds (mem_size={:#x})",
            gpa,
            self.guest_mem_size
        );
        unsafe { self.guest_mem_base.add(gpa as usize) as *mut T }
    }

    #[inline]
    fn region_header(&self) -> *mut NetRegionHeader {
        self.guest_ptr(self.net_layout.base + NET_REGION_HEADER_OFFSET)
    }

    #[inline]
    fn device_config_ptr(&self) -> *mut NetDeviceConfig {
        self.guest_ptr(self.net_layout.base + NET_DEVICE_CONFIG_OFFSET)
    }

    #[inline]
    fn device_status_ptr(&self) -> *mut NetDeviceStatus {
        self.guest_ptr(self.net_layout.base + NET_DEVICE_STATUS_OFFSET)
    }

    #[inline]
    fn wake_interest_ptr(&self) -> *mut NetWakeInterest {
        self.guest_ptr(self.net_layout.base + NET_WAKE_INTEREST_OFFSET)
    }

    #[inline]
    fn tx_activity_ptr(&self) -> *mut NetPacketTxActivity {
        self.guest_ptr(self.net_layout.base + NET_TX_ACTIVITY_OFFSET)
    }

    #[inline]
    fn device_profile_ptr(&self) -> *mut NetDeviceProfile {
        self.guest_ptr(self.net_layout.base + NET_DEVICE_PROFILE_OFFSET)
    }

    #[inline]
    fn packet_lane_ptr(&self, lane: usize) -> *mut NetPacketLane {
        self.guest_ptr(
            self.net_layout.base
                + NET_PACKET_LANE_TABLE_OFFSET
                + (lane as u64) * core::mem::size_of::<NetPacketLane>() as u64,
        )
    }

    /// The layout of a lane: where its rings and packet buffers sit in the
    /// shared region, and how long they are. The host computes it once, at
    /// construction. The copy in the shared region is for the guest; the host
    /// never reads it back, so a guest write there cannot redirect the host.
    #[inline]
    fn packet_lane_meta(&self, lane: usize) -> Option<NetPacketLane> {
        self.packet_lanes.get(lane).copied()
    }

    #[inline]
    fn packet_lane_tx_ring(&self, meta: NetPacketLane) -> *mut NetQueueHeader {
        self.guest_ptr(self.net_layout.base + meta.tx_queue_offset as u64)
    }

    #[inline]
    fn packet_lane_rx_ring(&self, meta: NetPacketLane) -> *mut NetQueueHeader {
        self.guest_ptr(self.net_layout.base + meta.rx_queue_offset as u64)
    }

    #[inline]
    fn packet_lane_rx_release_bitmap(&self, meta: NetPacketLane) -> *mut NetPacketRxReleaseBitmap {
        self.guest_ptr(self.net_layout.base + meta.rx_release_queue_offset as u64)
    }

    #[inline]
    fn packet_lane_tx_release_bitmap(&self, meta: NetPacketLane) -> *mut NetPacketTxReleaseBitmap {
        self.guest_ptr(self.net_layout.base + meta.tx_release_bitmap_offset as u64)
    }

    #[inline]
    fn packet_lane_tx_packet_desc_slot(
        &self,
        meta: NetPacketLane,
        index: u32,
    ) -> *mut NetPacketDesc {
        self.guest_ptr(
            self.net_layout.base
                + meta.tx_desc_offset as u64
                + (index as u64) * core::mem::size_of::<NetPacketDesc>() as u64,
        )
    }

    #[inline]
    fn packet_lane_rx_packet_desc_slot(
        &self,
        meta: NetPacketLane,
        index: u32,
    ) -> *mut NetPacketDesc {
        self.guest_ptr(
            self.net_layout.base
                + meta.rx_desc_offset as u64
                + (index as u64) * core::mem::size_of::<NetPacketDesc>() as u64,
        )
    }

    #[inline]
    fn packet_lane_rx_slot_offset(meta: NetPacketLane, buf_idx: u32) -> Option<usize> {
        if !Self::packet_lane_buf_idx_is_valid(meta, buf_idx, false) {
            return None;
        }
        Some(buf_idx.saturating_sub(meta.rx_packet_base_idx) as usize)
    }

    #[inline]
    fn packet_lane_rx_release_word_and_mask(slot_offset: usize) -> Option<(usize, u64)> {
        let word = slot_offset / 64;
        if word >= NET_PACKET_RX_RELEASE_BITMAP_WORDS {
            return None;
        }
        Some((word, 1u64 << (slot_offset % 64)))
    }

    #[inline]
    fn packet_buf(&self, buf_idx: u32) -> *mut u8 {
        let header = unsafe { ptr::read_volatile(self.region_header()) };
        let base = self.net_layout.base + header.packet_arena_offset as u64;
        self.guest_ptr::<u8>(base + buf_idx as u64 * header.packet_buf_size as u64)
    }

    fn increment_status_counter(&self, update: impl FnOnce(&mut NetDeviceStatus)) {
        if !self.enabled {
            return;
        }
        unsafe {
            let mut status = ptr::read_volatile(self.device_status_ptr());
            update(&mut status);
            ptr::write_volatile(self.device_status_ptr(), status);
        }
    }

    #[inline]
    fn ring_occupancy(head: u32, tail: u32, size: u32) -> u32 {
        if size == 0 || !size.is_power_of_two() {
            return 0;
        }
        head.wrapping_sub(tail) & (size - 1)
    }

    #[inline]
    fn packet_lane_mask(lane_count: usize) -> u64 {
        if lane_count >= 64 {
            u64::MAX
        } else if lane_count == 0 {
            0
        } else {
            (1u64 << lane_count) - 1
        }
    }

    #[inline]
    fn packet_lane_buf_idx_is_valid(meta: NetPacketLane, buf_idx: u32, tx: bool) -> bool {
        let (base, slots) = if tx {
            (meta.tx_packet_base_idx, meta.tx_packet_slots)
        } else {
            (meta.rx_packet_base_idx, meta.rx_packet_slots)
        };
        buf_idx >= base && buf_idx < base.saturating_add(slots)
    }

    #[inline]
    fn packet_lane_tx_buf_idx_is_retained(meta: NetPacketLane, buf_idx: u32) -> bool {
        buf_idx >= meta.tx_packet_base_idx.saturating_add(meta.ring_len)
            && buf_idx < meta.tx_packet_base_idx.saturating_add(meta.tx_packet_slots)
    }

    #[inline]
    fn packet_lane_tx_release_word_and_mask(
        meta: NetPacketLane,
        buf_idx: u32,
    ) -> Option<(usize, u64)> {
        if meta.tx_release_ring_len == 0 || !Self::packet_lane_buf_idx_is_valid(meta, buf_idx, true)
        {
            return None;
        }
        let slot = buf_idx.saturating_sub(meta.tx_packet_base_idx) as usize;
        if slot < meta.ring_len as usize || slot >= meta.tx_release_ring_len as usize {
            return None;
        }
        let word = slot / 64;
        if word >= NET_PACKET_TX_RELEASE_BITMAP_WORDS {
            return None;
        }
        Some((word, 1u64 << (slot % 64)))
    }

    fn queue_packet_tx_host_release(
        release_words: &mut [[u64; NET_PACKET_TX_RELEASE_BITMAP_WORDS];
                 NET_PACKET_MAX_LANES as usize],
        release_lane_mask: &mut u64,
        lane: usize,
        word: usize,
        mask: u64,
    ) {
        if lane >= release_words.len() || word >= NET_PACKET_TX_RELEASE_BITMAP_WORDS {
            return;
        }
        release_words[lane][word] |= mask;
        *release_lane_mask |= 1u64 << lane;
    }

    fn publish_packet_tx_host_releases(
        &self,
        release_words: &mut [[u64; NET_PACKET_TX_RELEASE_BITMAP_WORDS];
                 NET_PACKET_MAX_LANES as usize],
        release_lane_mask: &mut u64,
    ) -> u64 {
        let lane_count = self.packet_lane_count();
        let lane_mask = Self::packet_lane_mask(lane_count);
        let publish_mask = *release_lane_mask & lane_mask;
        if publish_mask == 0 {
            return 0;
        }

        let mut mask = publish_mask;
        let mut frames = 0u64;
        while mask != 0 {
            let lane = mask.trailing_zeros() as usize;
            mask &= mask - 1;
            let Some(meta) = self.packet_lane_meta(lane) else {
                release_words[lane] = [0; NET_PACKET_TX_RELEASE_BITMAP_WORDS];
                continue;
            };
            if meta.tx_release_ring_len == 0 {
                release_words[lane] = [0; NET_PACKET_TX_RELEASE_BITMAP_WORDS];
                continue;
            }
            let bitmap = self.packet_lane_tx_release_bitmap(meta);
            for (word_idx, pending) in release_words[lane].iter_mut().enumerate() {
                let word = core::mem::take(pending);
                if word == 0 {
                    continue;
                }
                frames = frames.saturating_add(word.count_ones() as u64);
                unsafe {
                    let word_ptr =
                        core::ptr::addr_of!((*bitmap).words[word_idx]) as *const AtomicU64;
                    (*word_ptr).fetch_or(word, Ordering::Release);
                }
            }
        }
        *release_lane_mask &= !publish_mask;
        frames
    }

    pub fn publish_packet_tx_host_release_tokens(
        &self,
        releases: impl IntoIterator<Item = PacketTxHostRelease>,
    ) -> u64 {
        let mut release_words =
            [[0u64; NET_PACKET_TX_RELEASE_BITMAP_WORDS]; NET_PACKET_MAX_LANES as usize];
        let mut release_lane_mask = 0u64;
        for release in releases {
            Self::queue_packet_tx_host_release(
                &mut release_words,
                &mut release_lane_mask,
                release.lane as usize,
                release.word as usize,
                release.mask,
            );
        }
        self.publish_packet_tx_host_releases(&mut release_words, &mut release_lane_mask)
    }

    fn drain_packet_rx_releases_for_lane(&mut self, lane: usize, meta: NetPacketLane) -> bool {
        if !NET_PACKET_RX_DECOUPLED_BUFFER_RELEASE {
            return true;
        }
        if lane >= self.packet_rx_free_slots.len() || lane >= self.packet_rx_in_use_words.len() {
            return false;
        }

        let bitmap = self.packet_lane_rx_release_bitmap(meta);
        let mut reclaimed = 0u64;
        let mut invalid = 0u64;
        for word_idx in 0..NET_PACKET_RX_RELEASE_BITMAP_WORDS {
            let word = unsafe {
                let word_ptr = core::ptr::addr_of!((*bitmap).words[word_idx]) as *const AtomicU64;
                (*word_ptr).swap(0, Ordering::Acquire)
            };
            let mut bits = word;
            while bits != 0 {
                let bit = bits.trailing_zeros() as usize;
                bits &= bits - 1;

                let slot_offset = word_idx * 64 + bit;
                if slot_offset >= meta.rx_packet_slots as usize {
                    invalid = invalid.saturating_add(1);
                    continue;
                }

                let mask = 1u64 << bit;
                let in_use_word = &mut self.packet_rx_in_use_words[lane][word_idx];
                if *in_use_word & mask == 0 {
                    invalid = invalid.saturating_add(1);
                    continue;
                }

                *in_use_word &= !mask;
                self.packet_rx_free_slots[lane]
                    .push_back(meta.rx_packet_base_idx + slot_offset as u32);
                reclaimed = reclaimed.saturating_add(1);
            }
        }

        if reclaimed > 0 || invalid > 0 {
            self.increment_status_counter(|status| {
                status.rx_buffer_releases = status.rx_buffer_releases.saturating_add(reclaimed);
                status.rx_buffer_release_invalid =
                    status.rx_buffer_release_invalid.saturating_add(invalid);
                if invalid > 0 {
                    status.last_error = GuestNetError::InvalidArg as u32;
                }
            });
        }
        true
    }

    fn clear_packet_tx_activity_lane_if_empty(
        &mut self,
        lane: usize,
        meta: NetPacketLane,
    ) -> PacketTxActivityClearOutcome {
        if lane >= 64 {
            return PacketTxActivityClearOutcome::default();
        }
        let bit = 1u64 << lane;

        let ring = self.packet_lane_tx_ring(meta);
        let head = unsafe { ptr::read_volatile(&(*ring).head) };
        let tail = unsafe { ptr::read_volatile(&(*ring).tail) };
        let size = meta.ring_len;
        if head >= size || tail >= size || head != tail {
            return PacketTxActivityClearOutcome::default();
        }

        let activity = self.tx_activity_ptr();
        let abi_version = unsafe { ptr::read_volatile(&(*activity).abi_version) };
        if abi_version != NET_ABI_VERSION {
            return PacketTxActivityClearOutcome::default();
        }

        let cleared = unsafe {
            let mask_ptr = core::ptr::addr_of!((*activity).lane_mask) as *const AtomicU64;
            ((*mask_ptr).fetch_and(!bit, Ordering::AcqRel) & bit) != 0
        };

        std::sync::atomic::fence(Ordering::Acquire);
        let head_after = unsafe { ptr::read_volatile(&(*ring).head) };
        let tail_after = unsafe { ptr::read_volatile(&(*ring).tail) };
        if head_after != tail_after {
            unsafe {
                let mask_ptr = core::ptr::addr_of!((*activity).lane_mask) as *const AtomicU64;
                (*mask_ptr).fetch_or(bit, Ordering::Release);
            }
            return PacketTxActivityClearOutcome {
                cleared,
                reactivated: cleared,
            };
        } else if cleared {
            unsafe {
                let clear_count_ptr =
                    core::ptr::addr_of!((*activity).clear_count) as *const AtomicU64;
                (*clear_count_ptr).fetch_add(1, Ordering::Relaxed);
            }
        }
        PacketTxActivityClearOutcome {
            cleared,
            reactivated: false,
        }
    }

    pub fn drain_packet_tx_lane_borrowed(
        &mut self,
        lane: usize,
        budget: usize,
        mut on_frames: impl FnMut(&[GuestPacketRef<'_>]),
    ) -> PacketTxDrainStats {
        if !self.enabled || self.mode != VmNetMode::Packet || budget == 0 {
            return PacketTxDrainStats::default();
        }

        let Some(meta) = self.packet_lane_meta(lane) else {
            let stats = PacketTxDrainStats {
                invalid_desc: 1,
                drops: 1,
                lanes_scanned: 1,
                nonempty_lanes: 1,
                ..Default::default()
            };
            self.increment_status_counter(|status| {
                status.tx_drops = status.tx_drops.saturating_add(1);
                status.tx_invalid_desc = status.tx_invalid_desc.saturating_add(1);
                status.last_error = GuestNetError::InvalidArg as u32;
            });
            return stats;
        };

        let ring = self.packet_lane_tx_ring(meta);
        let size = meta.ring_len;
        let mut stats = PacketTxDrainStats {
            lanes_scanned: 1,
            ..PacketTxDrainStats::default()
        };
        let mut frames = InlineGuestPacketRefBatch::new();
        let mut release_words =
            [[0u64; NET_PACKET_TX_RELEASE_BITMAP_WORDS]; NET_PACKET_MAX_LANES as usize];
        let mut release_lane_mask = 0u64;
        let mut processed = 0usize;
        let mut new_tail = unsafe { ptr::read_volatile(&(*ring).tail) };
        let mut saw_nonempty = false;
        while processed < budget {
            let head = unsafe { ptr::read_volatile(&(*ring).head) };
            let tail = new_tail;
            if head >= size || tail >= size {
                stats.invalid_desc = stats.invalid_desc.saturating_add(1);
                stats.drops = stats.drops.saturating_add(1);
                break;
            }
            let occupancy = Self::ring_occupancy(head, tail, size);
            stats.ring_high_water = stats.ring_high_water.max(occupancy);
            if head == tail {
                break;
            }
            saw_nonempty = true;

            std::sync::atomic::fence(std::sync::atomic::Ordering::Acquire);
            let desc =
                unsafe { ptr::read_volatile(self.packet_lane_tx_packet_desc_slot(meta, tail)) };
            let len = desc.len as usize;
            if !Self::packet_lane_buf_idx_is_valid(meta, desc.buf_idx, true)
                || len > self.packet_buf_size()
            {
                stats.invalid_desc = stats.invalid_desc.saturating_add(1);
                stats.drops = stats.drops.saturating_add(1);
                processed += 1;
                new_tail = (tail + 1) & (size - 1);
                continue;
            }
            let retained_tx = Self::packet_lane_tx_buf_idx_is_retained(meta, desc.buf_idx);
            let host_release = if desc.tx_host_release_hint() {
                if !retained_tx {
                    stats.invalid_desc = stats.invalid_desc.saturating_add(1);
                    stats.drops = stats.drops.saturating_add(1);
                    processed += 1;
                    new_tail = (tail + 1) & (size - 1);
                    continue;
                }
                let Some((word, mask)) =
                    Self::packet_lane_tx_release_word_and_mask(meta, desc.buf_idx)
                else {
                    stats.invalid_desc = stats.invalid_desc.saturating_add(1);
                    stats.drops = stats.drops.saturating_add(1);
                    processed += 1;
                    new_tail = (tail + 1) & (size - 1);
                    continue;
                };
                Some((word, mask))
            } else {
                None
            };
            if retained_tx {
                stats.retained_tx_buf_frames = stats.retained_tx_buf_frames.saturating_add(1);
            } else {
                stats.ring_tx_buf_frames = stats.ring_tx_buf_frames.saturating_add(1);
            }

            let data = unsafe { std::slice::from_raw_parts(self.packet_buf(desc.buf_idx), len) };
            let frame = GuestPacketRef {
                data,
                flags: desc.flags,
                queue_id: desc.queue_id,
                flow_hash_hint: desc.flow_hash_hint(),
                dst_ipv4_hint: desc.dst_ipv4_hint(),
            };
            if !frames.push(frame) {
                let batch_len = frames.len() as u64;
                stats.callback_calls = stats.callback_calls.saturating_add(1);
                stats.callback_full_flushes = stats.callback_full_flushes.saturating_add(1);
                stats.callback_frames = stats.callback_frames.saturating_add(batch_len);
                stats.callback_max_frames = stats.callback_max_frames.max(batch_len);
                on_frames(frames.as_slice());
                frames.clear();
                stats.host_released_retained_tx_frames = stats
                    .host_released_retained_tx_frames
                    .saturating_add(self.publish_packet_tx_host_releases(
                        &mut release_words,
                        &mut release_lane_mask,
                    ));
                let pushed = frames.push(frame);
                debug_assert!(pushed);
            }
            if let Some((word, mask)) = host_release {
                Self::queue_packet_tx_host_release(
                    &mut release_words,
                    &mut release_lane_mask,
                    lane,
                    word,
                    mask,
                );
            }
            stats.frames += 1;
            stats.bytes = stats.bytes.saturating_add(len as u64);
            processed += 1;
            new_tail = (tail + 1) & (size - 1);
        }
        if saw_nonempty || stats.invalid_desc > 0 {
            stats.nonempty_lanes = 1;
        } else {
            stats.empty_lanes = 1;
        }

        if !frames.is_empty() {
            let batch_len = frames.len() as u64;
            stats.callback_calls = stats.callback_calls.saturating_add(1);
            stats.callback_frames = stats.callback_frames.saturating_add(batch_len);
            stats.callback_max_frames = stats.callback_max_frames.max(batch_len);
            on_frames(frames.as_slice());
            stats.host_released_retained_tx_frames =
                stats.host_released_retained_tx_frames.saturating_add(
                    self.publish_packet_tx_host_releases(
                        &mut release_words,
                        &mut release_lane_mask,
                    ),
                );
        }

        if processed > 0 {
            unsafe {
                ptr::write_volatile(&mut (*ring).tail, new_tail);
            }
            stats.tail_commit_calls = stats.tail_commit_calls.saturating_add(1);
            stats.tail_commit_lanes = stats.tail_commit_lanes.saturating_add(1);
        }
        if stats.invalid_desc == 0 && !saw_nonempty {
            let outcome = self.clear_packet_tx_activity_lane_if_empty(lane, meta);
            if outcome.cleared {
                stats.active_hint_cleared_lanes = stats.active_hint_cleared_lanes.saturating_add(1);
            }
            if outcome.reactivated {
                stats.active_hint_reactivated_lanes =
                    stats.active_hint_reactivated_lanes.saturating_add(1);
            }
        }

        if stats.frames > 0 || stats.invalid_desc > 0 || stats.ring_high_water > 0 {
            let count = stats.frames as u64;
            self.increment_status_counter(|status| {
                status.tx_packets = status.tx_packets.saturating_add(count);
                status.tx_bytes = status.tx_bytes.saturating_add(stats.bytes);
                status.tx_drops = status.tx_drops.saturating_add(stats.drops);
                status.tx_invalid_desc = status.tx_invalid_desc.saturating_add(stats.invalid_desc);
                status.tx_ring_high_water = status.tx_ring_high_water.max(stats.ring_high_water);
                if stats.invalid_desc > 0 {
                    status.last_error = GuestNetError::InvalidArg as u32;
                }
            });
        }
        stats
    }

    pub fn drain_packet_tx_borrowed_active_hints(
        &mut self,
        budget: usize,
        mut on_frames: impl FnMut(&[GuestPacketRef<'_>]),
    ) -> PacketTxDrainStats {
        let Some(active_mask) = self.packet_tx_activity_mask_snapshot() else {
            return self.drain_packet_tx_borrowed(budget, on_frames);
        };
        if !self.enabled || self.mode != VmNetMode::Packet || budget == 0 || active_mask == 0 {
            return PacketTxDrainStats::default();
        }

        let lane_count = self.packet_lane_count();
        let lane_mask = Self::packet_lane_mask(lane_count);
        let mut active_mask = active_mask & lane_mask;
        if active_mask == 0 {
            return PacketTxDrainStats::default();
        }
        let mut aggregate = PacketTxDrainStats::default();
        let active_hint_lanes = active_mask.count_ones();
        let lane_slice_budget = packet_tx_active_hint_lane_slice(active_hint_lanes);
        aggregate.active_hint_mask_lanes = active_hint_lanes as u64;
        let mut remaining = budget;
        let mut frames = InlineGuestPacketRefBatch::new();
        let mut release_words =
            [[0u64; NET_PACKET_TX_RELEASE_BITMAP_WORDS]; NET_PACKET_MAX_LANES as usize];
        let mut release_lane_mask = 0u64;
        let mut pending_tails = [0u32; NET_PACKET_MAX_LANES as usize];
        let mut pending_tail_mask = 0u64;
        let mut retained_tails = [0u32; NET_PACKET_MAX_LANES as usize];
        let mut retained_tail_frames = [0u64; NET_PACKET_MAX_LANES as usize];
        let mut retained_tail_mask = 0u64;

        while active_mask != 0 && remaining > 0 {
            let lane = active_mask.trailing_zeros() as usize;
            active_mask &= active_mask - 1;
            if lane >= lane_count {
                continue;
            }

            let Some(meta) = self.packet_lane_meta(lane) else {
                aggregate.invalid_desc = aggregate.invalid_desc.saturating_add(1);
                aggregate.drops = aggregate.drops.saturating_add(1);
                aggregate.lanes_scanned = aggregate.lanes_scanned.saturating_add(1);
                aggregate.nonempty_lanes = aggregate.nonempty_lanes.saturating_add(1);
                remaining = remaining.saturating_sub(1);
                continue;
            };
            let ring = self.packet_lane_tx_ring(meta);
            let size = meta.ring_len;
            aggregate.lanes_scanned = aggregate.lanes_scanned.saturating_add(1);

            let lane_bit = 1u64 << lane;
            let mut lane_has_pending_tail = (pending_tail_mask & lane_bit) != 0;
            let mut new_tail = if lane_has_pending_tail {
                pending_tails[lane]
            } else {
                unsafe { ptr::read_volatile(&(*ring).tail) }
            };
            let mut saw_nonempty = false;
            let mut lane_initial_occupancy = 0;
            let mut lane_invalid = 0u64;
            let mut lane_drops = 0u64;
            let mut lane_frames = 0usize;
            while remaining > 0 && lane_frames < lane_slice_budget {
                let head = unsafe { ptr::read_volatile(&(*ring).head) };
                let tail = new_tail;
                if head >= size || tail >= size {
                    if retained_tail_mask & lane_bit != 0 {
                        let (committed, committed_frames) = self.commit_packet_tx_retained_tails(
                            lane_count,
                            &retained_tails,
                            &mut retained_tail_frames,
                            &mut retained_tail_mask,
                        );
                        aggregate.record_retained_tail_early_commit(committed, committed_frames);
                    }
                    lane_invalid = lane_invalid.saturating_add(1);
                    lane_drops = lane_drops.saturating_add(1);
                    pending_tails[lane] = tail;
                    pending_tail_mask |= lane_bit;
                    remaining = remaining.saturating_sub(1);
                    break;
                }
                let occupancy = Self::ring_occupancy(head, tail, size);
                aggregate.ring_high_water = aggregate.ring_high_water.max(occupancy);
                if head == tail {
                    break;
                }
                if !saw_nonempty {
                    lane_initial_occupancy = occupancy;
                }
                saw_nonempty = true;

                std::sync::atomic::fence(std::sync::atomic::Ordering::Acquire);
                let desc =
                    unsafe { ptr::read_volatile(self.packet_lane_tx_packet_desc_slot(meta, tail)) };
                let len = desc.len as usize;
                let next_tail = (tail + 1) & (size - 1);
                if !Self::packet_lane_buf_idx_is_valid(meta, desc.buf_idx, true)
                    || len > self.packet_buf_size()
                {
                    if retained_tail_mask & lane_bit != 0 {
                        let (committed, committed_frames) = self.commit_packet_tx_retained_tails(
                            lane_count,
                            &retained_tails,
                            &mut retained_tail_frames,
                            &mut retained_tail_mask,
                        );
                        aggregate.record_retained_tail_early_commit(committed, committed_frames);
                    }
                    lane_invalid = lane_invalid.saturating_add(1);
                    lane_drops = lane_drops.saturating_add(1);
                    remaining = remaining.saturating_sub(1);
                    lane_frames = lane_frames.saturating_add(1);
                    new_tail = next_tail;
                    pending_tails[lane] = new_tail;
                    pending_tail_mask |= lane_bit;
                    lane_has_pending_tail = true;
                    continue;
                }
                let retained_tx = Self::packet_lane_tx_buf_idx_is_retained(meta, desc.buf_idx);
                let host_release = if desc.tx_host_release_hint() {
                    if !retained_tx {
                        if retained_tail_mask & lane_bit != 0 {
                            let (committed, committed_frames) = self
                                .commit_packet_tx_retained_tails(
                                    lane_count,
                                    &retained_tails,
                                    &mut retained_tail_frames,
                                    &mut retained_tail_mask,
                                );
                            aggregate
                                .record_retained_tail_early_commit(committed, committed_frames);
                        }
                        lane_invalid = lane_invalid.saturating_add(1);
                        lane_drops = lane_drops.saturating_add(1);
                        remaining = remaining.saturating_sub(1);
                        lane_frames = lane_frames.saturating_add(1);
                        new_tail = next_tail;
                        pending_tails[lane] = new_tail;
                        pending_tail_mask |= lane_bit;
                        lane_has_pending_tail = true;
                        continue;
                    }
                    let Some((word, mask)) =
                        Self::packet_lane_tx_release_word_and_mask(meta, desc.buf_idx)
                    else {
                        if retained_tail_mask & lane_bit != 0 {
                            let (committed, committed_frames) = self
                                .commit_packet_tx_retained_tails(
                                    lane_count,
                                    &retained_tails,
                                    &mut retained_tail_frames,
                                    &mut retained_tail_mask,
                                );
                            aggregate
                                .record_retained_tail_early_commit(committed, committed_frames);
                        }
                        lane_invalid = lane_invalid.saturating_add(1);
                        lane_drops = lane_drops.saturating_add(1);
                        remaining = remaining.saturating_sub(1);
                        lane_frames = lane_frames.saturating_add(1);
                        new_tail = next_tail;
                        pending_tails[lane] = new_tail;
                        pending_tail_mask |= lane_bit;
                        lane_has_pending_tail = true;
                        continue;
                    };
                    Some((word, mask))
                } else {
                    None
                };
                if retained_tx {
                    aggregate.retained_tx_buf_frames =
                        aggregate.retained_tx_buf_frames.saturating_add(1);
                } else {
                    aggregate.ring_tx_buf_frames = aggregate.ring_tx_buf_frames.saturating_add(1);
                }

                let data =
                    unsafe { std::slice::from_raw_parts(self.packet_buf(desc.buf_idx), len) };
                let frame = GuestPacketRef {
                    data,
                    flags: desc.flags,
                    queue_id: desc.queue_id,
                    flow_hash_hint: desc.flow_hash_hint(),
                    dst_ipv4_hint: desc.dst_ipv4_hint(),
                };
                if !frames.push(frame) {
                    let (committed, committed_frames) = self.commit_packet_tx_retained_tails(
                        lane_count,
                        &retained_tails,
                        &mut retained_tail_frames,
                        &mut retained_tail_mask,
                    );
                    aggregate.record_retained_tail_early_commit(committed, committed_frames);

                    let batch_len = frames.len() as u64;
                    aggregate.callback_calls = aggregate.callback_calls.saturating_add(1);
                    aggregate.callback_full_flushes =
                        aggregate.callback_full_flushes.saturating_add(1);
                    aggregate.callback_frames = aggregate.callback_frames.saturating_add(batch_len);
                    aggregate.callback_max_frames = aggregate.callback_max_frames.max(batch_len);
                    on_frames(frames.as_slice());
                    frames.clear();
                    aggregate.host_released_retained_tx_frames = aggregate
                        .host_released_retained_tx_frames
                        .saturating_add(self.publish_packet_tx_host_releases(
                            &mut release_words,
                            &mut release_lane_mask,
                        ));
                    let committed = self.commit_packet_tx_pending_tails(
                        lane_count,
                        &pending_tails,
                        &mut pending_tail_mask,
                    );
                    if committed > 0 {
                        aggregate.tail_commit_calls = aggregate.tail_commit_calls.saturating_add(1);
                        aggregate.tail_commit_lanes =
                            aggregate.tail_commit_lanes.saturating_add(committed as u64);
                    }
                    lane_has_pending_tail = (pending_tail_mask & lane_bit) != 0;
                    let pushed = frames.push(frame);
                    debug_assert!(pushed);
                }
                if let Some((word, mask)) = host_release {
                    Self::queue_packet_tx_host_release(
                        &mut release_words,
                        &mut release_lane_mask,
                        lane,
                        word,
                        mask,
                    );
                }
                aggregate.frames += 1;
                aggregate.bytes = aggregate.bytes.saturating_add(len as u64);
                remaining = remaining.saturating_sub(1);
                lane_frames = lane_frames.saturating_add(1);
                new_tail = next_tail;
                if retained_tx && !lane_has_pending_tail {
                    retained_tails[lane] = new_tail;
                    retained_tail_frames[lane] = retained_tail_frames[lane].saturating_add(1);
                    retained_tail_mask |= lane_bit;
                } else {
                    if retained_tail_mask & lane_bit != 0 {
                        let (committed, committed_frames) = self.commit_packet_tx_retained_tails(
                            lane_count,
                            &retained_tails,
                            &mut retained_tail_frames,
                            &mut retained_tail_mask,
                        );
                        aggregate.record_retained_tail_early_commit(committed, committed_frames);
                    }
                    pending_tails[lane] = new_tail;
                    pending_tail_mask |= lane_bit;
                    lane_has_pending_tail = true;
                }
            }

            aggregate.invalid_desc = aggregate.invalid_desc.saturating_add(lane_invalid);
            aggregate.drops = aggregate.drops.saturating_add(lane_drops);
            if saw_nonempty || lane_invalid > 0 {
                aggregate.nonempty_lanes = aggregate.nonempty_lanes.saturating_add(1);
                aggregate.record_lane_initial_occupancy(lane_initial_occupancy);
            } else {
                aggregate.empty_lanes = aggregate.empty_lanes.saturating_add(1);
            }
            if lane_invalid == 0 && !saw_nonempty {
                let outcome = self.clear_packet_tx_activity_lane_if_empty(lane, meta);
                if outcome.cleared {
                    aggregate.active_hint_cleared_lanes =
                        aggregate.active_hint_cleared_lanes.saturating_add(1);
                }
                if outcome.reactivated {
                    aggregate.active_hint_reactivated_lanes =
                        aggregate.active_hint_reactivated_lanes.saturating_add(1);
                }
            }
        }

        let (committed, committed_frames) = self.commit_packet_tx_retained_tails(
            lane_count,
            &retained_tails,
            &mut retained_tail_frames,
            &mut retained_tail_mask,
        );
        aggregate.record_retained_tail_early_commit(committed, committed_frames);

        if !frames.is_empty() {
            let batch_len = frames.len() as u64;
            aggregate.callback_calls = aggregate.callback_calls.saturating_add(1);
            aggregate.callback_frames = aggregate.callback_frames.saturating_add(batch_len);
            aggregate.callback_max_frames = aggregate.callback_max_frames.max(batch_len);
            on_frames(frames.as_slice());
            frames.clear();
            aggregate.host_released_retained_tx_frames =
                aggregate.host_released_retained_tx_frames.saturating_add(
                    self.publish_packet_tx_host_releases(
                        &mut release_words,
                        &mut release_lane_mask,
                    ),
                );
        }
        let committed =
            self.commit_packet_tx_pending_tails(lane_count, &pending_tails, &mut pending_tail_mask);
        if committed > 0 {
            aggregate.tail_commit_calls = aggregate.tail_commit_calls.saturating_add(1);
            aggregate.tail_commit_lanes =
                aggregate.tail_commit_lanes.saturating_add(committed as u64);
        }

        if aggregate.frames > 0 || aggregate.invalid_desc > 0 || aggregate.ring_high_water > 0 {
            let count = aggregate.frames as u64;
            self.increment_status_counter(|status| {
                status.tx_packets = status.tx_packets.saturating_add(count);
                status.tx_bytes = status.tx_bytes.saturating_add(aggregate.bytes);
                status.tx_drops = status.tx_drops.saturating_add(aggregate.drops);
                status.tx_invalid_desc = status
                    .tx_invalid_desc
                    .saturating_add(aggregate.invalid_desc);
                status.tx_ring_high_water =
                    status.tx_ring_high_water.max(aggregate.ring_high_water);
                if aggregate.invalid_desc > 0 {
                    status.last_error = GuestNetError::InvalidArg as u32;
                }
            });
        }
        aggregate
    }

    pub fn drain_packet_tx_retained_leased_active_hints(
        &mut self,
        budget: usize,
        mut on_frames: impl FnMut(&[GuestPacketLease]),
    ) -> PacketTxDrainStats {
        let mut frames = PacketTxLeaseBatch::new();
        let mut stats = self.drain_packet_tx_retained_leased_active_hints_into(budget, &mut frames);
        if !frames.is_empty() {
            let batch_len = frames.len() as u64;
            stats.callback_calls = stats.callback_calls.saturating_add(1);
            stats.callback_frames = stats.callback_frames.saturating_add(batch_len);
            stats.callback_max_frames = stats.callback_max_frames.max(batch_len);
            on_frames(frames.as_slice());
        }
        stats
    }

    pub fn drain_packet_tx_retained_leased_active_hints_into(
        &mut self,
        budget: usize,
        out_frames: &mut PacketTxLeaseBatch,
    ) -> PacketTxDrainStats {
        self.drain_packet_tx_retained_leased_active_hints_into_with_policy(budget, out_frames)
    }

    fn drain_packet_tx_retained_leased_active_hints_into_with_policy(
        &mut self,
        budget: usize,
        out_frames: &mut PacketTxLeaseBatch,
    ) -> PacketTxDrainStats {
        let Some(active_mask) = self.packet_tx_activity_mask_snapshot() else {
            return PacketTxDrainStats::default();
        };
        if !self.enabled || self.mode != VmNetMode::Packet || budget == 0 || active_mask == 0 {
            return PacketTxDrainStats::default();
        }

        let lane_count = self.packet_lane_count();
        let lane_mask = Self::packet_lane_mask(lane_count);
        let mut active_mask = active_mask & lane_mask;
        if active_mask == 0 {
            return PacketTxDrainStats::default();
        }

        let mut aggregate = PacketTxDrainStats::default();
        let active_hint_lanes = active_mask.count_ones();
        let lane_slice_budget = packet_tx_active_hint_lane_slice(active_hint_lanes);
        aggregate.active_hint_mask_lanes = active_hint_lanes as u64;
        let mut remaining = budget;
        let mut pending_tails = [0u32; NET_PACKET_MAX_LANES as usize];
        let mut pending_tail_mask = 0u64;
        let mut retained_tails = [0u32; NET_PACKET_MAX_LANES as usize];
        let mut retained_tail_frames = [0u64; NET_PACKET_MAX_LANES as usize];
        let mut retained_tail_mask = 0u64;

        'lanes: while active_mask != 0
            && remaining > 0
            && out_frames.len() < PACKET_TX_BORROWED_INLINE_BATCH
        {
            let lane = active_mask.trailing_zeros() as usize;
            active_mask &= active_mask - 1;
            if lane >= lane_count {
                continue;
            }

            let Some(meta) = self.packet_lane_meta(lane) else {
                aggregate.invalid_desc = aggregate.invalid_desc.saturating_add(1);
                aggregate.drops = aggregate.drops.saturating_add(1);
                aggregate.lanes_scanned = aggregate.lanes_scanned.saturating_add(1);
                aggregate.nonempty_lanes = aggregate.nonempty_lanes.saturating_add(1);
                remaining = remaining.saturating_sub(1);
                continue;
            };
            let ring = self.packet_lane_tx_ring(meta);
            let size = meta.ring_len;
            aggregate.lanes_scanned = aggregate.lanes_scanned.saturating_add(1);

            let lane_bit = 1u64 << lane;
            let mut lane_has_pending_tail = (pending_tail_mask & lane_bit) != 0;
            let mut new_tail = if lane_has_pending_tail {
                pending_tails[lane]
            } else {
                unsafe { ptr::read_volatile(&(*ring).tail) }
            };
            let mut saw_nonempty = false;
            let mut lane_initial_occupancy = 0;
            let mut lane_invalid = 0u64;
            let mut lane_drops = 0u64;

            let mut lane_frames = 0usize;
            while remaining > 0
                && lane_frames < lane_slice_budget
                && out_frames.len() < PACKET_TX_BORROWED_INLINE_BATCH
            {
                let head = unsafe { ptr::read_volatile(&(*ring).head) };
                let tail = new_tail;
                if head >= size || tail >= size {
                    if retained_tail_mask & lane_bit != 0 {
                        let (committed, committed_frames) = self.commit_packet_tx_retained_tails(
                            lane_count,
                            &retained_tails,
                            &mut retained_tail_frames,
                            &mut retained_tail_mask,
                        );
                        aggregate.record_retained_tail_early_commit(committed, committed_frames);
                    }
                    lane_invalid = lane_invalid.saturating_add(1);
                    lane_drops = lane_drops.saturating_add(1);
                    pending_tails[lane] = tail;
                    pending_tail_mask |= lane_bit;
                    remaining = remaining.saturating_sub(1);
                    break;
                }
                let occupancy = Self::ring_occupancy(head, tail, size);
                aggregate.ring_high_water = aggregate.ring_high_water.max(occupancy);
                if head == tail {
                    break;
                }
                if !saw_nonempty {
                    lane_initial_occupancy = occupancy;
                }
                saw_nonempty = true;

                std::sync::atomic::fence(std::sync::atomic::Ordering::Acquire);
                let desc =
                    unsafe { ptr::read_volatile(self.packet_lane_tx_packet_desc_slot(meta, tail)) };
                let len = desc.len as usize;
                let next_tail = (tail + 1) & (size - 1);
                if !Self::packet_lane_buf_idx_is_valid(meta, desc.buf_idx, true)
                    || len > self.packet_buf_size()
                {
                    if retained_tail_mask & lane_bit != 0 {
                        let (committed, committed_frames) = self.commit_packet_tx_retained_tails(
                            lane_count,
                            &retained_tails,
                            &mut retained_tail_frames,
                            &mut retained_tail_mask,
                        );
                        aggregate.record_retained_tail_early_commit(committed, committed_frames);
                    }
                    lane_invalid = lane_invalid.saturating_add(1);
                    lane_drops = lane_drops.saturating_add(1);
                    remaining = remaining.saturating_sub(1);
                    lane_frames = lane_frames.saturating_add(1);
                    new_tail = next_tail;
                    pending_tails[lane] = new_tail;
                    pending_tail_mask |= lane_bit;
                    lane_has_pending_tail = true;
                    continue;
                }

                let retained_tx = Self::packet_lane_tx_buf_idx_is_retained(meta, desc.buf_idx);
                if !retained_tx {
                    if retained_tail_mask & lane_bit != 0 {
                        let (committed, committed_frames) = self.commit_packet_tx_retained_tails(
                            lane_count,
                            &retained_tails,
                            &mut retained_tail_frames,
                            &mut retained_tail_mask,
                        );
                        aggregate.record_retained_tail_early_commit(committed, committed_frames);
                    }
                    aggregate.retained_lease_blocked_ring_frames = aggregate
                        .retained_lease_blocked_ring_frames
                        .saturating_add(1);
                    break 'lanes;
                }

                let host_release = if desc.tx_host_release_hint() {
                    let Some((word, mask)) =
                        Self::packet_lane_tx_release_word_and_mask(meta, desc.buf_idx)
                    else {
                        if retained_tail_mask & lane_bit != 0 {
                            let (committed, committed_frames) = self
                                .commit_packet_tx_retained_tails(
                                    lane_count,
                                    &retained_tails,
                                    &mut retained_tail_frames,
                                    &mut retained_tail_mask,
                                );
                            aggregate
                                .record_retained_tail_early_commit(committed, committed_frames);
                        }
                        lane_invalid = lane_invalid.saturating_add(1);
                        lane_drops = lane_drops.saturating_add(1);
                        remaining = remaining.saturating_sub(1);
                        lane_frames = lane_frames.saturating_add(1);
                        new_tail = next_tail;
                        pending_tails[lane] = new_tail;
                        pending_tail_mask |= lane_bit;
                        lane_has_pending_tail = true;
                        continue;
                    };
                    aggregate.host_released_retained_tx_frames =
                        aggregate.host_released_retained_tx_frames.saturating_add(1);
                    Some(PacketTxHostRelease {
                        lane: lane as u16,
                        word: word as u16,
                        mask,
                    })
                } else {
                    None
                };

                aggregate.retained_tx_buf_frames =
                    aggregate.retained_tx_buf_frames.saturating_add(1);

                let data =
                    unsafe { std::slice::from_raw_parts(self.packet_buf(desc.buf_idx), len) };
                let frame = GuestPacketRef {
                    data,
                    flags: desc.flags,
                    queue_id: desc.queue_id,
                    flow_hash_hint: desc.flow_hash_hint(),
                    dst_ipv4_hint: desc.dst_ipv4_hint(),
                };
                let lease = GuestPacketLease::new(frame, host_release);
                if !out_frames.push(lease) {
                    break 'lanes;
                }

                aggregate.frames += 1;
                aggregate.bytes = aggregate.bytes.saturating_add(len as u64);
                remaining = remaining.saturating_sub(1);
                lane_frames = lane_frames.saturating_add(1);
                new_tail = next_tail;
                if !lane_has_pending_tail {
                    retained_tails[lane] = new_tail;
                    retained_tail_frames[lane] = retained_tail_frames[lane].saturating_add(1);
                    retained_tail_mask |= lane_bit;
                } else {
                    if retained_tail_mask & lane_bit != 0 {
                        let (committed, committed_frames) = self.commit_packet_tx_retained_tails(
                            lane_count,
                            &retained_tails,
                            &mut retained_tail_frames,
                            &mut retained_tail_mask,
                        );
                        aggregate.record_retained_tail_early_commit(committed, committed_frames);
                    }
                    pending_tails[lane] = new_tail;
                    pending_tail_mask |= lane_bit;
                    lane_has_pending_tail = true;
                }
            }

            aggregate.invalid_desc = aggregate.invalid_desc.saturating_add(lane_invalid);
            aggregate.drops = aggregate.drops.saturating_add(lane_drops);
            if saw_nonempty || lane_invalid > 0 {
                aggregate.nonempty_lanes = aggregate.nonempty_lanes.saturating_add(1);
                aggregate.record_lane_initial_occupancy(lane_initial_occupancy);
            } else {
                aggregate.empty_lanes = aggregate.empty_lanes.saturating_add(1);
            }
            if lane_invalid == 0 && !saw_nonempty {
                let outcome = self.clear_packet_tx_activity_lane_if_empty(lane, meta);
                if outcome.cleared {
                    aggregate.active_hint_cleared_lanes =
                        aggregate.active_hint_cleared_lanes.saturating_add(1);
                }
                if outcome.reactivated {
                    aggregate.active_hint_reactivated_lanes =
                        aggregate.active_hint_reactivated_lanes.saturating_add(1);
                }
            }
        }

        let (committed, committed_frames) = self.commit_packet_tx_retained_tails(
            lane_count,
            &retained_tails,
            &mut retained_tail_frames,
            &mut retained_tail_mask,
        );
        aggregate.record_retained_tail_early_commit(committed, committed_frames);

        let committed =
            self.commit_packet_tx_pending_tails(lane_count, &pending_tails, &mut pending_tail_mask);
        if committed > 0 {
            aggregate.tail_commit_calls = aggregate.tail_commit_calls.saturating_add(1);
            aggregate.tail_commit_lanes =
                aggregate.tail_commit_lanes.saturating_add(committed as u64);
        }

        if aggregate.frames > 0 || aggregate.invalid_desc > 0 || aggregate.ring_high_water > 0 {
            let count = aggregate.frames as u64;
            self.increment_status_counter(|status| {
                status.tx_packets = status.tx_packets.saturating_add(count);
                status.tx_bytes = status.tx_bytes.saturating_add(aggregate.bytes);
                status.tx_drops = status.tx_drops.saturating_add(aggregate.drops);
                status.tx_invalid_desc = status
                    .tx_invalid_desc
                    .saturating_add(aggregate.invalid_desc);
                status.tx_ring_high_water =
                    status.tx_ring_high_water.max(aggregate.ring_high_water);
                if aggregate.invalid_desc > 0 {
                    status.last_error = GuestNetError::InvalidArg as u32;
                }
            });
        }

        aggregate
    }

    pub fn drain_packet_tx_retained_leased_active_hint_lane(
        &mut self,
        lane: usize,
        budget: usize,
        mut on_frames: impl FnMut(&[GuestPacketLease]),
    ) -> PacketTxDrainStats {
        let mut frames = PacketTxLeaseBatch::new();
        let mut stats =
            self.drain_packet_tx_retained_leased_active_hint_lane_into(lane, budget, &mut frames);
        if !frames.is_empty() {
            let batch_len = frames.len() as u64;
            stats.callback_calls = stats.callback_calls.saturating_add(1);
            stats.callback_frames = stats.callback_frames.saturating_add(batch_len);
            stats.callback_max_frames = stats.callback_max_frames.max(batch_len);
            on_frames(frames.as_slice());
        }
        stats
    }

    pub fn drain_packet_tx_retained_leased_active_hint_lane_into(
        &mut self,
        lane: usize,
        budget: usize,
        out_frames: &mut PacketTxLeaseBatch,
    ) -> PacketTxDrainStats {
        let Some(active_mask) = self.packet_tx_activity_mask_snapshot() else {
            return PacketTxDrainStats::default();
        };
        if !self.enabled || self.mode != VmNetMode::Packet || budget == 0 || active_mask == 0 {
            return PacketTxDrainStats::default();
        }

        let lane_count = self.packet_lane_count();
        if lane >= lane_count || lane >= 64 {
            return PacketTxDrainStats::default();
        }
        let lane_bit = 1u64 << lane;
        if active_mask & Self::packet_lane_mask(lane_count) & lane_bit == 0 {
            return PacketTxDrainStats::default();
        }

        let Some(meta) = self.packet_lane_meta(lane) else {
            let stats = PacketTxDrainStats {
                invalid_desc: 1,
                drops: 1,
                lanes_scanned: 1,
                nonempty_lanes: 1,
                active_hint_mask_lanes: 1,
                ..Default::default()
            };
            self.increment_status_counter(|status| {
                status.tx_drops = status.tx_drops.saturating_add(1);
                status.tx_invalid_desc = status.tx_invalid_desc.saturating_add(1);
                status.last_error = GuestNetError::InvalidArg as u32;
            });
            return stats;
        };

        let ring = self.packet_lane_tx_ring(meta);
        let size = meta.ring_len;
        let mut aggregate = PacketTxDrainStats {
            lanes_scanned: 1,
            active_hint_mask_lanes: 1,
            ..PacketTxDrainStats::default()
        };
        let mut remaining = budget;
        let mut pending_tails = [0u32; NET_PACKET_MAX_LANES as usize];
        let mut pending_tail_mask = 0u64;
        let mut retained_tails = [0u32; NET_PACKET_MAX_LANES as usize];
        let mut retained_tail_frames = [0u64; NET_PACKET_MAX_LANES as usize];
        let mut retained_tail_mask = 0u64;

        let mut lane_has_pending_tail = false;
        let mut new_tail = unsafe { ptr::read_volatile(&(*ring).tail) };
        let mut saw_nonempty = false;
        let mut lane_initial_occupancy = 0;
        let mut lane_invalid = 0u64;
        let mut lane_drops = 0u64;

        while remaining > 0 && out_frames.len() < PACKET_TX_BORROWED_INLINE_BATCH {
            let head = unsafe { ptr::read_volatile(&(*ring).head) };
            let tail = new_tail;
            if head >= size || tail >= size {
                if retained_tail_mask & lane_bit != 0 {
                    let (committed, committed_frames) = self.commit_packet_tx_retained_tails(
                        lane_count,
                        &retained_tails,
                        &mut retained_tail_frames,
                        &mut retained_tail_mask,
                    );
                    aggregate.record_retained_tail_early_commit(committed, committed_frames);
                }
                lane_invalid = lane_invalid.saturating_add(1);
                lane_drops = lane_drops.saturating_add(1);
                pending_tails[lane] = tail;
                pending_tail_mask |= lane_bit;
                break;
            }
            let occupancy = Self::ring_occupancy(head, tail, size);
            aggregate.ring_high_water = aggregate.ring_high_water.max(occupancy);
            if head == tail {
                break;
            }
            if !saw_nonempty {
                lane_initial_occupancy = occupancy;
            }
            saw_nonempty = true;

            std::sync::atomic::fence(std::sync::atomic::Ordering::Acquire);
            let desc =
                unsafe { ptr::read_volatile(self.packet_lane_tx_packet_desc_slot(meta, tail)) };
            let len = desc.len as usize;
            let next_tail = (tail + 1) & (size - 1);
            if !Self::packet_lane_buf_idx_is_valid(meta, desc.buf_idx, true)
                || len > self.packet_buf_size()
            {
                if retained_tail_mask & lane_bit != 0 {
                    let (committed, committed_frames) = self.commit_packet_tx_retained_tails(
                        lane_count,
                        &retained_tails,
                        &mut retained_tail_frames,
                        &mut retained_tail_mask,
                    );
                    aggregate.record_retained_tail_early_commit(committed, committed_frames);
                }
                lane_invalid = lane_invalid.saturating_add(1);
                lane_drops = lane_drops.saturating_add(1);
                remaining = remaining.saturating_sub(1);
                new_tail = next_tail;
                pending_tails[lane] = new_tail;
                pending_tail_mask |= lane_bit;
                lane_has_pending_tail = true;
                continue;
            }

            let retained_tx = Self::packet_lane_tx_buf_idx_is_retained(meta, desc.buf_idx);
            if !retained_tx {
                if retained_tail_mask & lane_bit != 0 {
                    let (committed, committed_frames) = self.commit_packet_tx_retained_tails(
                        lane_count,
                        &retained_tails,
                        &mut retained_tail_frames,
                        &mut retained_tail_mask,
                    );
                    aggregate.record_retained_tail_early_commit(committed, committed_frames);
                }
                aggregate.retained_lease_blocked_ring_frames = aggregate
                    .retained_lease_blocked_ring_frames
                    .saturating_add(1);
                break;
            }

            let host_release = if desc.tx_host_release_hint() {
                let Some((word, mask)) =
                    Self::packet_lane_tx_release_word_and_mask(meta, desc.buf_idx)
                else {
                    if retained_tail_mask & lane_bit != 0 {
                        let (committed, committed_frames) = self.commit_packet_tx_retained_tails(
                            lane_count,
                            &retained_tails,
                            &mut retained_tail_frames,
                            &mut retained_tail_mask,
                        );
                        aggregate.record_retained_tail_early_commit(committed, committed_frames);
                    }
                    lane_invalid = lane_invalid.saturating_add(1);
                    lane_drops = lane_drops.saturating_add(1);
                    remaining = remaining.saturating_sub(1);
                    new_tail = next_tail;
                    pending_tails[lane] = new_tail;
                    pending_tail_mask |= lane_bit;
                    lane_has_pending_tail = true;
                    continue;
                };
                aggregate.host_released_retained_tx_frames =
                    aggregate.host_released_retained_tx_frames.saturating_add(1);
                Some(PacketTxHostRelease {
                    lane: lane as u16,
                    word: word as u16,
                    mask,
                })
            } else {
                None
            };

            aggregate.retained_tx_buf_frames = aggregate.retained_tx_buf_frames.saturating_add(1);

            let data = unsafe { std::slice::from_raw_parts(self.packet_buf(desc.buf_idx), len) };
            let frame = GuestPacketRef {
                data,
                flags: desc.flags,
                queue_id: desc.queue_id,
                flow_hash_hint: desc.flow_hash_hint(),
                dst_ipv4_hint: desc.dst_ipv4_hint(),
            };
            let lease = GuestPacketLease::new(frame, host_release);
            if !out_frames.push(lease) {
                break;
            }

            aggregate.frames += 1;
            aggregate.bytes = aggregate.bytes.saturating_add(len as u64);
            remaining = remaining.saturating_sub(1);
            new_tail = next_tail;
            if !lane_has_pending_tail {
                retained_tails[lane] = new_tail;
                retained_tail_frames[lane] = retained_tail_frames[lane].saturating_add(1);
                retained_tail_mask |= lane_bit;
            } else {
                if retained_tail_mask & lane_bit != 0 {
                    let (committed, committed_frames) = self.commit_packet_tx_retained_tails(
                        lane_count,
                        &retained_tails,
                        &mut retained_tail_frames,
                        &mut retained_tail_mask,
                    );
                    aggregate.record_retained_tail_early_commit(committed, committed_frames);
                }
                pending_tails[lane] = new_tail;
                pending_tail_mask |= lane_bit;
                lane_has_pending_tail = true;
            }
        }

        aggregate.invalid_desc = aggregate.invalid_desc.saturating_add(lane_invalid);
        aggregate.drops = aggregate.drops.saturating_add(lane_drops);
        if saw_nonempty || lane_invalid > 0 {
            aggregate.nonempty_lanes = aggregate.nonempty_lanes.saturating_add(1);
            aggregate.record_lane_initial_occupancy(lane_initial_occupancy);
        } else {
            aggregate.empty_lanes = aggregate.empty_lanes.saturating_add(1);
        }
        if lane_invalid == 0 && !saw_nonempty {
            let outcome = self.clear_packet_tx_activity_lane_if_empty(lane, meta);
            if outcome.cleared {
                aggregate.active_hint_cleared_lanes =
                    aggregate.active_hint_cleared_lanes.saturating_add(1);
            }
            if outcome.reactivated {
                aggregate.active_hint_reactivated_lanes =
                    aggregate.active_hint_reactivated_lanes.saturating_add(1);
            }
        }

        let (committed, committed_frames) = self.commit_packet_tx_retained_tails(
            lane_count,
            &retained_tails,
            &mut retained_tail_frames,
            &mut retained_tail_mask,
        );
        aggregate.record_retained_tail_early_commit(committed, committed_frames);

        let committed =
            self.commit_packet_tx_pending_tails(lane_count, &pending_tails, &mut pending_tail_mask);
        if committed > 0 {
            aggregate.tail_commit_calls = aggregate.tail_commit_calls.saturating_add(1);
            aggregate.tail_commit_lanes =
                aggregate.tail_commit_lanes.saturating_add(committed as u64);
        }
        if lane_invalid == 0 && saw_nonempty {
            let outcome = self.clear_packet_tx_activity_lane_if_empty(lane, meta);
            if outcome.cleared {
                aggregate.active_hint_cleared_lanes =
                    aggregate.active_hint_cleared_lanes.saturating_add(1);
            }
            if outcome.reactivated {
                aggregate.active_hint_reactivated_lanes =
                    aggregate.active_hint_reactivated_lanes.saturating_add(1);
            }
        }

        if aggregate.frames > 0 || aggregate.invalid_desc > 0 || aggregate.ring_high_water > 0 {
            let count = aggregate.frames as u64;
            self.increment_status_counter(|status| {
                status.tx_packets = status.tx_packets.saturating_add(count);
                status.tx_bytes = status.tx_bytes.saturating_add(aggregate.bytes);
                status.tx_drops = status.tx_drops.saturating_add(aggregate.drops);
                status.tx_invalid_desc = status
                    .tx_invalid_desc
                    .saturating_add(aggregate.invalid_desc);
                status.tx_ring_high_water =
                    status.tx_ring_high_water.max(aggregate.ring_high_water);
                if aggregate.invalid_desc > 0 {
                    status.last_error = GuestNetError::InvalidArg as u32;
                }
            });
        }

        aggregate
    }

    fn commit_packet_tx_pending_tails(
        &mut self,
        lane_count: usize,
        pending_tails: &[u32; NET_PACKET_MAX_LANES as usize],
        pending_tail_mask: &mut u64,
    ) -> usize {
        let lane_mask = if lane_count >= 64 {
            *pending_tail_mask
        } else {
            *pending_tail_mask & ((1u64 << lane_count) - 1)
        };
        if lane_mask == 0 {
            return 0;
        }
        let mut mask = lane_mask;
        let mut committed = 0usize;
        while mask != 0 {
            let lane = mask.trailing_zeros() as usize;
            mask &= mask - 1;
            if let Some(pending_meta) = self.packet_lane_meta(lane) {
                let pending_ring = self.packet_lane_tx_ring(pending_meta);
                unsafe {
                    ptr::write_volatile(&mut (*pending_ring).tail, pending_tails[lane]);
                }
                committed += 1;
            }
        }
        *pending_tail_mask &= !lane_mask;
        committed
    }

    fn commit_packet_tx_retained_tails(
        &mut self,
        lane_count: usize,
        retained_tails: &[u32; NET_PACKET_MAX_LANES as usize],
        retained_tail_frames: &mut [u64; NET_PACKET_MAX_LANES as usize],
        retained_tail_mask: &mut u64,
    ) -> (usize, u64) {
        // Retained TX payload slots outlive descriptor-ring ownership, so this
        // only releases the source descriptor slots. Ring-backed frames keep
        // the older tail-after-callback lifetime.
        let lane_mask = if lane_count >= 64 {
            *retained_tail_mask
        } else {
            *retained_tail_mask & ((1u64 << lane_count) - 1)
        };
        if lane_mask == 0 {
            return (0, 0);
        }
        let mut mask = lane_mask;
        let mut committed = 0usize;
        let mut frames = 0u64;
        while mask != 0 {
            let lane = mask.trailing_zeros() as usize;
            mask &= mask - 1;
            if let Some(pending_meta) = self.packet_lane_meta(lane) {
                let pending_ring = self.packet_lane_tx_ring(pending_meta);
                unsafe {
                    ptr::write_volatile(&mut (*pending_ring).tail, retained_tails[lane]);
                }
                committed += 1;
                frames = frames.saturating_add(retained_tail_frames[lane]);
            }
            retained_tail_frames[lane] = 0;
        }
        *retained_tail_mask &= !lane_mask;
        (committed, frames)
    }

    pub fn drain_packet_tx_borrowed(
        &mut self,
        budget: usize,
        mut on_frames: impl FnMut(&[GuestPacketRef<'_>]),
    ) -> PacketTxDrainStats {
        if !self.enabled || self.mode != VmNetMode::Packet || budget == 0 {
            return PacketTxDrainStats::default();
        }

        let mut aggregate = PacketTxDrainStats::default();
        let mut remaining = budget;
        for lane in 0..self.packet_lane_count() {
            if remaining == 0 {
                break;
            }
            let stats = self.drain_packet_tx_lane_borrowed(lane, remaining, |frames| {
                on_frames(frames);
            });
            remaining = remaining.saturating_sub(stats.frames + stats.invalid_desc as usize);
            aggregate.frames += stats.frames;
            aggregate.bytes = aggregate.bytes.saturating_add(stats.bytes);
            aggregate.invalid_desc = aggregate.invalid_desc.saturating_add(stats.invalid_desc);
            aggregate.drops = aggregate.drops.saturating_add(stats.drops);
            aggregate.ring_high_water = aggregate.ring_high_water.max(stats.ring_high_water);
            aggregate.lanes_scanned = aggregate.lanes_scanned.saturating_add(stats.lanes_scanned);
            aggregate.empty_lanes = aggregate.empty_lanes.saturating_add(stats.empty_lanes);
            aggregate.nonempty_lanes = aggregate
                .nonempty_lanes
                .saturating_add(stats.nonempty_lanes);
            aggregate.callback_calls = aggregate
                .callback_calls
                .saturating_add(stats.callback_calls);
            aggregate.callback_full_flushes = aggregate
                .callback_full_flushes
                .saturating_add(stats.callback_full_flushes);
            aggregate.callback_frames = aggregate
                .callback_frames
                .saturating_add(stats.callback_frames);
            aggregate.callback_max_frames =
                aggregate.callback_max_frames.max(stats.callback_max_frames);
            aggregate.tail_commit_calls = aggregate
                .tail_commit_calls
                .saturating_add(stats.tail_commit_calls);
            aggregate.tail_commit_lanes = aggregate
                .tail_commit_lanes
                .saturating_add(stats.tail_commit_lanes);
            aggregate.retained_tx_buf_frames = aggregate
                .retained_tx_buf_frames
                .saturating_add(stats.retained_tx_buf_frames);
            aggregate.ring_tx_buf_frames = aggregate
                .ring_tx_buf_frames
                .saturating_add(stats.ring_tx_buf_frames);
            aggregate.host_released_retained_tx_frames = aggregate
                .host_released_retained_tx_frames
                .saturating_add(stats.host_released_retained_tx_frames);
        }
        aggregate
    }

    pub fn packet_tx_occupancy_snapshot(&self) -> Option<u32> {
        self.packet_tx_coalesce_snapshot(0, |_| true)
            .map(|(occupancy, _)| occupancy)
    }

    pub fn packet_queue_pressure_snapshot(
        &mut self,
        now_tsc: u64,
    ) -> Option<PacketQueuePressureSnapshot> {
        if !self.enabled || self.mode != VmNetMode::Packet {
            return None;
        }

        let lane_count = self.packet_lane_count().min(NET_PACKET_MAX_LANES as usize);
        let mut snapshot = PacketQueuePressureSnapshot {
            lane_count,
            ..PacketQueuePressureSnapshot::default()
        };

        for lane in 0..lane_count {
            let meta = self.packet_lane_meta(lane)?;

            let rx_ring = self.packet_lane_rx_ring(meta);
            let rx_head = unsafe { ptr::read_volatile(&(*rx_ring).head) };
            let rx_tail = unsafe { ptr::read_volatile(&(*rx_ring).tail) };
            let rx_size = meta.ring_len;
            if rx_head >= rx_size || rx_tail >= rx_size {
                return None;
            }
            let rx_occupancy = Self::ring_occupancy(rx_head, rx_tail, rx_size);
            snapshot.rx_occupancy = snapshot.rx_occupancy.saturating_add(rx_occupancy);
            let rx_tail_progressed = rx_tail != self.packet_rx_last_tail[lane];
            self.packet_rx_last_tail[lane] = rx_tail;
            if rx_tail_progressed {
                self.packet_rx_taken_tsc[lane] = now_tsc;
            }
            if rx_occupancy == 0 {
                self.packet_rx_busy_since_tsc[lane] = 0;
            } else {
                if self.packet_rx_busy_since_tsc[lane] == 0 || rx_tail_progressed {
                    self.packet_rx_busy_since_tsc[lane] = now_tsc;
                }
                snapshot.rx_busy_lanes = snapshot.rx_busy_lanes.saturating_add(1);
                if lane < 64 {
                    snapshot.rx_busy_lane_mask |= 1u64 << lane;
                    if rx_tail_progressed {
                        snapshot.rx_progress_lane_mask |= 1u64 << lane;
                    }
                }
                if rx_occupancy >= rx_size.saturating_sub(1) {
                    snapshot.rx_full_lanes = snapshot.rx_full_lanes.saturating_add(1);
                    if lane < 64 {
                        snapshot.rx_full_lane_mask |= 1u64 << lane;
                    }
                }
                let since = self.packet_rx_busy_since_tsc[lane];
                snapshot.rx_oldest_busy_since_tsc = Some(
                    snapshot
                        .rx_oldest_busy_since_tsc
                        .map_or(since, |oldest| oldest.min(since)),
                );
            }

            let tx_ring = self.packet_lane_tx_ring(meta);
            let tx_head = unsafe { ptr::read_volatile(&(*tx_ring).head) };
            let tx_tail = unsafe { ptr::read_volatile(&(*tx_ring).tail) };
            let tx_size = meta.ring_len;
            if tx_head >= tx_size || tx_tail >= tx_size {
                return None;
            }
            let tx_occupancy = Self::ring_occupancy(tx_head, tx_tail, tx_size);
            snapshot.tx_occupancy = snapshot.tx_occupancy.saturating_add(tx_occupancy);
            let last_tx_tail = self.packet_tx_last_tail[lane];
            self.packet_tx_last_tail[lane] = tx_tail;
            if tx_occupancy == 0 {
                self.packet_tx_busy_since_tsc[lane] = 0;
            } else {
                let tx_tail_progressed = tx_tail != last_tx_tail;
                if self.packet_tx_busy_since_tsc[lane] == 0 || tx_tail_progressed {
                    self.packet_tx_busy_since_tsc[lane] = now_tsc;
                }
                snapshot.tx_busy_lanes = snapshot.tx_busy_lanes.saturating_add(1);
                if lane < 64 {
                    snapshot.tx_busy_lane_mask |= 1u64 << lane;
                    if tx_tail_progressed {
                        snapshot.tx_progress_lane_mask |= 1u64 << lane;
                    }
                }
                if tx_occupancy >= tx_size.saturating_sub(1) {
                    snapshot.tx_full_lanes = snapshot.tx_full_lanes.saturating_add(1);
                    if lane < 64 {
                        snapshot.tx_full_lane_mask |= 1u64 << lane;
                    }
                }
                let since = self.packet_tx_busy_since_tsc[lane];
                snapshot.tx_oldest_busy_since_tsc = Some(
                    snapshot
                        .tx_oldest_busy_since_tsc
                        .map_or(since, |oldest| oldest.min(since)),
                );
            }
        }

        for lane in lane_count..NET_PACKET_MAX_LANES as usize {
            self.packet_rx_busy_since_tsc[lane] = 0;
            self.packet_tx_busy_since_tsc[lane] = 0;
            self.packet_rx_last_tail[lane] = 0;
            self.packet_tx_last_tail[lane] = 0;
            self.packet_rx_taken_tsc[lane] = 0;
        }

        Some(snapshot)
    }

    /// Those of `lanes` from which the guest has taken no packets since `since_tsc`, going
    /// by the calls of [`Self::packet_queue_pressure_snapshot`].
    pub fn packet_rx_lanes_untouched_since(&self, mut lanes: u64, since_tsc: u64) -> u64 {
        let mut untouched = 0;
        while lanes != 0 {
            let lane = lanes.trailing_zeros() as usize;
            lanes &= lanes - 1;
            if self.packet_rx_taken_tsc[lane] <= since_tsc {
                untouched |= 1 << lane;
            }
        }
        untouched
    }

    /// The lanes with room for more frames that the guest has not noticed yet, going by
    /// what it says about them in `interest`.
    ///
    /// Once it looks, it uses the room or takes back what it said. A lane whose senders wait
    /// only for acknowledgements does not count, because looking would not help them.
    pub fn packet_tx_lanes_with_unseen_space(&self, interest: &NetWakeInterest) -> u64 {
        let mut waiting = interest.tx_full_lanes | interest.tx_refused_lanes;
        let mut unseen = 0;
        while waiting != 0 {
            let lane = waiting.trailing_zeros() as usize;
            let bit = 1u64 << lane;
            waiting &= waiting - 1;
            let Some(meta) = self.packet_lane_meta(lane) else {
                break;
            };
            let ring = self.packet_lane_tx_ring(meta);
            let head = unsafe { ptr::read_volatile(&(*ring).head) };
            let tail = unsafe { ptr::read_volatile(&(*ring).tail) };
            let size = meta.ring_len;
            if head >= size || tail >= size || Self::ring_occupancy(head, tail, size) >= size - 1 {
                continue;
            }
            if interest.tx_full_lanes & bit != 0 || self.packet_lane_has_released_tx_slots(meta) {
                unseen |= bit;
            }
        }
        unseen
    }

    /// Whether the host has released payload slots that the guest has not taken back.
    fn packet_lane_has_released_tx_slots(&self, meta: NetPacketLane) -> bool {
        if meta.tx_release_ring_len == 0 {
            return false;
        }
        let bitmap = self.packet_lane_tx_release_bitmap(meta);
        (0..NET_PACKET_TX_RELEASE_BITMAP_WORDS)
            .any(|word| unsafe { ptr::read_volatile(&(*bitmap).words[word]) } != 0)
    }

    pub fn packet_tx_coalesce_snapshot<F>(
        &self,
        inspect_limit: usize,
        mut frame_is_deferrable: F,
    ) -> Option<(u32, bool)>
    where
        F: FnMut(&[u8]) -> bool,
    {
        if !self.enabled || self.mode != VmNetMode::Packet {
            return None;
        }

        let mut total_occupancy = 0u32;
        let mut remaining_inspect = inspect_limit;
        let mut all_deferrable = true;

        for lane in 0..self.packet_lane_count() {
            let meta = self.packet_lane_meta(lane)?;
            let ring = self.packet_lane_tx_ring(meta);
            let head = unsafe { ptr::read_volatile(&(*ring).head) };
            let tail = unsafe { ptr::read_volatile(&(*ring).tail) };
            let size = meta.ring_len;
            if head >= size || tail >= size {
                return None;
            }

            let occupancy = Self::ring_occupancy(head, tail, size);
            total_occupancy = total_occupancy.saturating_add(occupancy);
            if occupancy == 0 || remaining_inspect == 0 {
                continue;
            }

            let mut idx = tail;
            let inspect_count = remaining_inspect.min(occupancy as usize) as u32;
            remaining_inspect = remaining_inspect.saturating_sub(inspect_count as usize);
            for _ in 0..inspect_count {
                let desc =
                    unsafe { ptr::read_volatile(self.packet_lane_tx_packet_desc_slot(meta, idx)) };
                let len = desc.len as usize;
                if !Self::packet_lane_buf_idx_is_valid(meta, desc.buf_idx, true)
                    || len == 0
                    || len > self.packet_buf_size()
                {
                    all_deferrable = false;
                    break;
                }
                let data =
                    unsafe { std::slice::from_raw_parts(self.packet_buf(desc.buf_idx), len) };
                if !frame_is_deferrable(data) {
                    all_deferrable = false;
                    break;
                }
                idx = (idx + 1) & (size - 1);
            }
        }

        Some((total_occupancy, all_deferrable))
    }

    pub fn drain_packet_tx(&mut self, budget: usize) -> Vec<GuestPacketFrame> {
        let mut frames = Vec::new();
        self.drain_packet_tx_borrowed(budget, |borrowed| {
            frames.extend(borrowed.iter().copied().map(GuestPacketFrame::from_ref));
        });
        frames
    }

    pub fn push_packet_rx_batch<'a>(
        &mut self,
        frames: impl IntoIterator<Item = &'a [u8]>,
    ) -> PacketRxBatchStats {
        self.push_packet_rx_batch_to_lane(0, frames)
    }

    fn account_packet_rx_batch_drops<'a>(
        stats: &mut PacketRxBatchStats,
        frames: impl Iterator<Item = PacketRxFrameRef<'a>>,
    ) {
        for frame in frames {
            stats.dropped_frames = stats.dropped_frames.saturating_add(1);
            stats.dropped_bytes = stats.dropped_bytes.saturating_add(frame.data.len() as u64);
            stats.consumed_frames = stats.consumed_frames.saturating_add(1);
        }
    }

    pub fn push_packet_rx_batch_to_lane<'a>(
        &mut self,
        lane: usize,
        frames: impl IntoIterator<Item = &'a [u8]>,
    ) -> PacketRxBatchStats {
        self.push_packet_rx_frame_batch_to_lane(lane, frames.into_iter().map(Into::into))
    }

    pub fn push_packet_rx_frame_batch_to_lane<'a>(
        &mut self,
        lane: usize,
        frames: impl IntoIterator<Item = PacketRxFrameRef<'a>>,
    ) -> PacketRxBatchStats {
        self.push_packet_rx_batch_to_lane_with_policy(
            lane,
            frames,
            PacketRxFullPolicy::DropOneAndStop,
        )
    }

    /// Pushes as many frames as fit into the Packet RX lane without accounting
    /// ring-full suffix frames as drops. The caller can retry frames after
    /// `consumed_frames` when `stopped_by_full` is set.
    pub fn try_push_packet_rx_batch_to_lane<'a>(
        &mut self,
        lane: usize,
        frames: impl IntoIterator<Item = &'a [u8]>,
    ) -> PacketRxBatchStats {
        self.try_push_packet_rx_frame_batch_to_lane(lane, frames.into_iter().map(Into::into))
    }

    pub fn try_push_packet_rx_frame_batch_to_lane<'a>(
        &mut self,
        lane: usize,
        frames: impl IntoIterator<Item = PacketRxFrameRef<'a>>,
    ) -> PacketRxBatchStats {
        self.push_packet_rx_batch_to_lane_with_policy(
            lane,
            frames,
            PacketRxFullPolicy::StopBeforeFull,
        )
    }

    pub fn stage_packet_rx_frame_batch_to_lane<'a>(
        &mut self,
        lane: usize,
        frames: impl IntoIterator<Item = PacketRxFrameRef<'a>>,
    ) -> PacketRxBatchStats {
        self.push_packet_rx_batch_to_lane_with_policy_and_publish(
            lane,
            frames,
            PacketRxFullPolicy::StopBeforeFull,
            false,
        )
    }

    pub fn publish_staged_packet_rx_lane(&mut self, lane: usize) -> bool {
        if lane >= NET_PACKET_MAX_LANES as usize {
            return false;
        }
        let lane_bit = 1u64 << lane;
        if self.packet_rx_deferred_active_mask & lane_bit == 0 {
            return false;
        }
        let Some(meta) = self.packet_lane_meta(lane) else {
            self.packet_rx_deferred_active_mask &= !lane_bit;
            return false;
        };
        let ring = self.packet_lane_rx_ring(meta);
        let head = self.packet_rx_deferred_head[lane];
        debug_assert!(head < meta.ring_len);
        unsafe {
            std::sync::atomic::fence(std::sync::atomic::Ordering::Release);
            ptr::write_volatile(&mut (*ring).head, head);
        }
        self.packet_rx_deferred_active_mask &= !lane_bit;
        true
    }

    fn push_packet_rx_batch_to_lane_with_policy<'a>(
        &mut self,
        lane: usize,
        frames: impl IntoIterator<Item = PacketRxFrameRef<'a>>,
        full_policy: PacketRxFullPolicy,
    ) -> PacketRxBatchStats {
        self.push_packet_rx_batch_to_lane_with_policy_and_publish(lane, frames, full_policy, true)
    }

    fn push_packet_rx_batch_to_lane_with_policy_and_publish<'a>(
        &mut self,
        lane: usize,
        frames: impl IntoIterator<Item = PacketRxFrameRef<'a>>,
        full_policy: PacketRxFullPolicy,
        publish_head: bool,
    ) -> PacketRxBatchStats {
        let mut stats = PacketRxBatchStats::default();
        if !self.enabled || self.mode != VmNetMode::Packet {
            return stats;
        }

        let frames = frames.into_iter();
        let frame_count_upper = frames.size_hint().1;
        let Some(meta) = self.packet_lane_meta(lane) else {
            Self::account_packet_rx_batch_drops(&mut stats, frames);
            self.increment_status_counter(|status| {
                status.rx_drops = status.rx_drops.saturating_add(stats.dropped_frames);
                status.last_error = GuestNetError::InvalidArg as u32;
            });
            return stats;
        };
        if NET_PACKET_RX_DECOUPLED_BUFFER_RELEASE {
            match frame_count_upper {
                Some(0) => {}
                Some(needed) => {
                    let free_slots = self
                        .packet_rx_free_slots
                        .get(lane)
                        .map(VecDeque::len)
                        .unwrap_or(0);
                    if free_slots < needed {
                        stats.rx_release_scans = stats.rx_release_scans.saturating_add(1);
                        self.drain_packet_rx_releases_for_lane(lane, meta);
                    } else {
                        stats.rx_release_scan_skips = stats.rx_release_scan_skips.saturating_add(1);
                    }
                }
                None => {
                    stats.rx_release_scans = stats.rx_release_scans.saturating_add(1);
                    self.drain_packet_rx_releases_for_lane(lane, meta);
                }
            }
        }

        let ring = self.packet_lane_rx_ring(meta);
        let deferred_bit = 1u64 << lane;
        let deferred_active = (self.packet_rx_deferred_active_mask & deferred_bit) != 0;
        let mut rx_ring_high_water = 0u32;
        let mut rx_truncated = 0u64;
        let mut rx_buffer_free_empty = 0u64;
        let mut head = if deferred_active {
            self.packet_rx_deferred_head[lane]
        } else {
            unsafe { ptr::read_volatile(&(*ring).head) }
        };
        let mut tail = unsafe { ptr::read_volatile(&(*ring).tail) };
        let size = meta.ring_len;
        if head >= size || tail >= size {
            self.packet_rx_deferred_active_mask &= !deferred_bit;
            Self::account_packet_rx_batch_drops(&mut stats, frames);
            self.increment_status_counter(|status| {
                status.rx_drops = status.rx_drops.saturating_add(stats.dropped_frames);
                status.last_error = GuestNetError::InvalidArg as u32;
            });
            return stats;
        }
        stats.initial_occupancy = Self::ring_occupancy(head, tail, size);

        for frame in frames {
            if frame.data.len() > self.packet_buf_size() {
                stats.dropped_frames = stats.dropped_frames.saturating_add(1);
                stats.dropped_bytes = stats.dropped_bytes.saturating_add(frame.data.len() as u64);
                stats.consumed_frames = stats.consumed_frames.saturating_add(1);
                rx_truncated = rx_truncated.saturating_add(1);
                continue;
            }

            let mut next_head = (head + 1) & (size - 1);
            if next_head == tail {
                let refreshed_tail = unsafe { ptr::read_volatile(&(*ring).tail) };
                if refreshed_tail < size {
                    tail = refreshed_tail;
                    next_head = (head + 1) & (size - 1);
                }
            }
            if next_head == tail {
                rx_ring_high_water = rx_ring_high_water.max(size.saturating_sub(1));
                stats.stopped_by_full = true;
                if full_policy == PacketRxFullPolicy::DropOneAndStop {
                    stats.dropped_frames = stats.dropped_frames.saturating_add(1);
                    stats.dropped_bytes =
                        stats.dropped_bytes.saturating_add(frame.data.len() as u64);
                    stats.consumed_frames = stats.consumed_frames.saturating_add(1);
                }
                break;
            }

            let len = frame.data.len();
            let buf_idx = if NET_PACKET_RX_DECOUPLED_BUFFER_RELEASE {
                let Some(buf_idx) = self
                    .packet_rx_free_slots
                    .get_mut(lane)
                    .and_then(VecDeque::pop_front)
                else {
                    rx_buffer_free_empty = rx_buffer_free_empty.saturating_add(1);
                    stats.stopped_by_full = true;
                    if full_policy == PacketRxFullPolicy::DropOneAndStop {
                        stats.dropped_frames = stats.dropped_frames.saturating_add(1);
                        stats.dropped_bytes =
                            stats.dropped_bytes.saturating_add(frame.data.len() as u64);
                        stats.consumed_frames = stats.consumed_frames.saturating_add(1);
                    }
                    break;
                };
                if let Some(slot_offset) = Self::packet_lane_rx_slot_offset(meta, buf_idx)
                    && let Some((word, mask)) =
                        Self::packet_lane_rx_release_word_and_mask(slot_offset)
                {
                    self.packet_rx_in_use_words[lane][word] |= mask;
                }
                buf_idx
            } else {
                meta.rx_packet_base_idx.saturating_add(head)
            };
            unsafe {
                core::ptr::copy_nonoverlapping(frame.data.as_ptr(), self.packet_buf(buf_idx), len);
                ptr::write_volatile(
                    self.packet_lane_rx_packet_desc_slot(meta, head),
                    NetPacketDesc {
                        buf_idx,
                        len: len as u16,
                        flags: frame.flags,
                        queue_id: lane as u16,
                        ..NetPacketDesc::empty()
                    },
                );
            }

            stats.delivered_frames += 1;
            stats.delivered_bytes = stats.delivered_bytes.saturating_add(len as u64);
            stats.consumed_frames = stats.consumed_frames.saturating_add(1);
            rx_ring_high_water =
                rx_ring_high_water.max(Self::ring_occupancy(next_head, tail, size));
            head = next_head;
        }
        stats.final_occupancy = Self::ring_occupancy(head, tail, size);

        if stats.delivered_frames > 0 {
            if publish_head {
                unsafe {
                    std::sync::atomic::fence(std::sync::atomic::Ordering::Release);
                    ptr::write_volatile(&mut (*ring).head, head);
                }
                self.packet_rx_deferred_active_mask &= !deferred_bit;
            } else {
                self.packet_rx_deferred_head[lane] = head;
                self.packet_rx_deferred_active_mask |= deferred_bit;
            }
        }

        if stats.delivered_frames > 0
            || stats.dropped_frames > 0
            || rx_ring_high_water > 0
            || rx_buffer_free_empty > 0
        {
            self.increment_status_counter(|status| {
                status.rx_packets = status
                    .rx_packets
                    .saturating_add(stats.delivered_frames as u64);
                status.rx_bytes = status.rx_bytes.saturating_add(stats.delivered_bytes);
                status.rx_drops = status.rx_drops.saturating_add(stats.dropped_frames);
                status.rx_truncated = status.rx_truncated.saturating_add(rx_truncated);
                status.rx_ring_high_water = status.rx_ring_high_water.max(rx_ring_high_water);
                status.rx_buffer_free_empty = status
                    .rx_buffer_free_empty
                    .saturating_add(rx_buffer_free_empty);
                if rx_truncated > 0 {
                    status.last_error = GuestNetError::InvalidArg as u32;
                }
            });
        }
        stats
    }

    pub fn packet_rx_lane_available_slots(&mut self, lane: usize) -> Option<usize> {
        if !self.enabled || self.mode != VmNetMode::Packet {
            return Some(0);
        }
        let meta = self.packet_lane_meta(lane)?;
        if NET_PACKET_RX_DECOUPLED_BUFFER_RELEASE {
            self.drain_packet_rx_releases_for_lane(lane, meta);
        }
        let ring = self.packet_lane_rx_ring(meta);
        let head = unsafe { ptr::read_volatile(&(*ring).head) };
        let tail = unsafe { ptr::read_volatile(&(*ring).tail) };
        let size = meta.ring_len;
        if head >= size || tail >= size {
            return None;
        }
        let occupancy = Self::ring_occupancy(head, tail, size);
        let ring_slots = size.saturating_sub(1).saturating_sub(occupancy) as usize;
        if NET_PACKET_RX_DECOUPLED_BUFFER_RELEASE {
            let free_slots = self.packet_rx_free_slots.get(lane)?.len();
            Some(ring_slots.min(free_slots))
        } else {
            Some(ring_slots)
        }
    }

    pub fn packet_rx_lane_has_space(&mut self, lane: usize) -> Option<bool> {
        self.packet_rx_lane_available_slots(lane)
            .map(|slots| slots > 0)
    }

    pub fn push_packet_rx(&mut self, frame: &[u8]) -> bool {
        self.push_packet_rx_batch(core::iter::once(frame))
            .delivered_frames
            == 1
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use hyperflux_common::{
        NET_PACKET_BUF_SIZE, NET_PACKET_LANE_RING_LEN, NET_REGION_BASE, NET_REGION_MIN_SIZE,
        NET_TX_PACKET_SLOTS, NetQueueHeader,
    };
    use std::sync::atomic::Ordering;

    struct AlignedMem {
        ptr: *mut u8,
        layout: std::alloc::Layout,
    }

    impl AlignedMem {
        fn new() -> Self {
            let mem_size = (NET_REGION_BASE + NET_REGION_MIN_SIZE) as usize;
            let layout = std::alloc::Layout::from_size_align(mem_size, 64).unwrap();
            let ptr = unsafe {
                let p = std::alloc::alloc_zeroed(layout);
                assert!(!p.is_null());
                p
            };
            Self { ptr, layout }
        }

        fn as_mut_ptr(&mut self) -> *mut u8 {
            self.ptr
        }

        fn len(&self) -> usize {
            self.layout.size()
        }
    }

    impl Drop for AlignedMem {
        fn drop(&mut self) {
            unsafe { std::alloc::dealloc(self.ptr, self.layout) };
        }
    }

    fn init_region(ptr: *mut u8) {
        unsafe {
            let base = ptr.add(NET_REGION_BASE as usize);
            ptr::write(base as *mut NetRegionHeader, NetRegionHeader::new());
            ptr::write(
                base.add(NET_WAKE_INTEREST_OFFSET as usize) as *mut NetWakeInterest,
                NetWakeInterest::new(),
            );
        }
    }

    fn packet_net_config() -> VmNetConfig {
        VmNetConfig::packet(0x0a00_0002, 0xffff_ff00, 0, [2, 0, 0, 0, 0, 2])
    }

    fn jumbo_packet_net_config() -> VmNetConfig {
        let mut config = packet_net_config();
        config.mtu = 9000;
        config.jumbo_frame = crate::vm::VmNetJumboFrame::Enabled;
        config
    }

    fn packet_lane(backend: &NetBackend, lane: usize) -> NetPacketLane {
        backend
            .packet_lane_meta(lane)
            .expect("packet lane metadata")
    }

    fn packet_lane_tx_ring(backend: &NetBackend, lane: usize) -> *mut NetQueueHeader {
        let meta = packet_lane(backend, lane);
        backend.packet_lane_tx_ring(meta)
    }

    fn packet_lane_rx_ring(backend: &NetBackend, lane: usize) -> *mut NetQueueHeader {
        let meta = packet_lane(backend, lane);
        backend.packet_lane_rx_ring(meta)
    }

    fn packet_lane_rx_release_bitmap(
        backend: &NetBackend,
        lane: usize,
    ) -> *mut NetPacketRxReleaseBitmap {
        let meta = packet_lane(backend, lane);
        backend.packet_lane_rx_release_bitmap(meta)
    }

    fn packet_lane_tx_release_bitmap(
        backend: &NetBackend,
        lane: usize,
    ) -> *mut NetPacketTxReleaseBitmap {
        let meta = packet_lane(backend, lane);
        backend.packet_lane_tx_release_bitmap(meta)
    }

    #[test]
    fn test_backend_creation() {
        let mut mem = AlignedMem::new();
        init_region(mem.as_mut_ptr());
        let backend = NetBackend::new(mem.as_mut_ptr(), mem.len() as u64);
        assert_eq!(backend.net_mode(), VmNetMode::Disabled);
    }

    #[test]
    fn guest_writes_to_the_lane_table_do_not_move_host_rings() {
        let mut mem = AlignedMem::new();
        let backend =
            NetBackend::new_with_config(mem.as_mut_ptr(), mem.len() as u64, packet_net_config());
        let lane = packet_lane(&backend, 0);
        assert_eq!(
            unsafe { ptr::read_volatile(backend.packet_lane_ptr(0)) },
            lane,
            "the guest sees the host's layout"
        );

        let mut moved = lane;
        moved.tx_queue_offset = moved.rx_queue_offset;
        moved.rx_packet_base_idx = 0;
        unsafe { ptr::write_volatile(backend.packet_lane_ptr(0), moved) };

        assert_eq!(packet_lane(&backend, 0), lane);
        assert!(backend.packet_lane_meta(1).is_none());
    }

    #[test]
    fn guest_writes_to_a_ring_size_do_not_change_where_the_host_wraps() {
        let mut mem = AlignedMem::new();
        let mut backend =
            NetBackend::new_with_config(mem.as_mut_ptr(), mem.len() as u64, packet_net_config());
        let tx_ring = packet_lane_tx_ring(&backend, 0);
        let rx_ring = packet_lane_rx_ring(&backend, 0);
        let last = NET_PACKET_LANE_RING_LEN - 1;
        unsafe {
            for ring in [tx_ring, rx_ring] {
                ptr::write_volatile(&mut (*ring).size, NET_PACKET_LANE_RING_LEN * 2);
                ptr::write_volatile(&mut (*ring).tail, last);
            }
            ptr::write_volatile(&mut (*rx_ring).head, last);
        }

        assert!(backend.push_packet_rx(&[1, 2, 3, 4]));
        assert_eq!(
            unsafe { ptr::read_volatile(&(*rx_ring).head) },
            0,
            "the RX head wraps at the lane's own ring length"
        );
        assert_eq!(backend.packet_tx_occupancy_snapshot(), Some(1));

        unsafe { ptr::write_volatile(&mut (*tx_ring).head, NET_PACKET_LANE_RING_LEN) };
        assert_eq!(
            backend.packet_tx_occupancy_snapshot(),
            None,
            "an index past the lane's ring is rejected"
        );
    }

    #[test]
    fn test_packet_backend_initializes_device_config() {
        let mut mem = AlignedMem::new();
        let backend =
            NetBackend::new_with_config(mem.as_mut_ptr(), mem.len() as u64, packet_net_config());

        let header = unsafe { ptr::read_volatile(backend.region_header()) };
        let config = unsafe { ptr::read_volatile(backend.device_config_ptr()) };
        let status = unsafe { ptr::read_volatile(backend.device_status_ptr()) };

        assert_eq!(backend.net_mode(), VmNetMode::Packet);
        assert_eq!(header.mode(), NetMode::Packet);
        assert_eq!(header.packet_lane_count, 1);
        assert_eq!(header.packet_lane_ring_len as u32, NET_PACKET_LANE_RING_LEN);
        assert_eq!(config.mode(), NetMode::Packet);
        assert_eq!(config.ipv4, 0x0a00_0002);
        assert_eq!(config.mac, [2, 0, 0, 0, 0, 2]);
        assert_eq!(status.state(), NetDeviceState::LinkUp);
        assert_eq!(status.link_up, 1);
        assert_eq!(
            backend.wake_interest_snapshot(),
            Some(NetWakeInterest::new())
        );
        assert_eq!(
            backend.device_profile_snapshot(),
            Some(NetDeviceProfile::new())
        );
        let lane0 = packet_lane(&backend, 0);
        assert_eq!(lane0.lane_id, 0);
        assert_eq!(lane0.ring_len, NET_PACKET_LANE_RING_LEN);
        assert_eq!(lane0.tx_release_ring_len, lane0.tx_packet_slots);
        assert_ne!(lane0.tx_release_bitmap_offset, 0);
        assert_eq!(
            unsafe { (*packet_lane_tx_ring(&backend, 0)).size },
            NET_PACKET_LANE_RING_LEN
        );
        assert_eq!(
            unsafe { (*packet_lane_rx_ring(&backend, 0)).size },
            NET_PACKET_LANE_RING_LEN
        );
        let tx_release_bitmap =
            unsafe { ptr::read_volatile(packet_lane_tx_release_bitmap(&backend, 0)) };
        assert!(tx_release_bitmap.words.iter().all(|word| *word == 0));
    }

    #[test]
    fn test_packet_backend_initializes_vcpu_derived_lanes() {
        let mut mem = AlignedMem::new();
        let backend = NetBackend::new_with_config_and_vcpus(
            mem.as_mut_ptr(),
            mem.len() as u64,
            packet_net_config(),
            4,
        );

        let header = unsafe { ptr::read_volatile(backend.region_header()) };
        assert_eq!(backend.packet_lane_count(), 4);
        assert_eq!(header.packet_lane_count, 4);
        for lane in 0..4 {
            let meta = packet_lane(&backend, lane);
            assert_eq!(meta.lane_id as usize, lane);
            assert_eq!(
                meta.tx_packet_base_idx,
                hyperflux_common::packet_lane_tx_packet_base_idx_for_count(lane as u32, 4)
            );
            assert_eq!(
                meta.tx_packet_slots,
                hyperflux_common::packet_lane_tx_slots_for_count(4)
            );
            assert_eq!(
                meta.rx_packet_base_idx,
                hyperflux_common::packet_rx_packet_base_idx_for_count(4)
                    + lane as u32 * NET_PACKET_LANE_RING_LEN
            );
            assert_eq!(
                unsafe { (*packet_lane_tx_ring(&backend, lane)).size },
                NET_PACKET_LANE_RING_LEN
            );
            assert_eq!(
                unsafe { (*packet_lane_rx_ring(&backend, lane)).size },
                NET_PACKET_LANE_RING_LEN
            );
        }
    }

    #[test]
    fn test_packet_backend_reads_guest_wake_interest() {
        let mut mem = AlignedMem::new();
        let backend =
            NetBackend::new_with_config(mem.as_mut_ptr(), mem.len() as u64, packet_net_config());

        unsafe {
            ptr::write_volatile(
                backend.wake_interest_ptr(),
                NetWakeInterest {
                    generation: 2,
                    rx_waiters: 1,
                    tx_waiters: 3,
                    arm_count: 4,
                    ..NetWakeInterest::new()
                },
            );
        }

        let snapshot = backend
            .wake_interest_snapshot()
            .expect("wake interest snapshot");
        assert!(snapshot.has_rx_interest());
        assert!(snapshot.has_tx_interest());
        assert_eq!(snapshot.rx_waiters, 1);
        assert_eq!(snapshot.tx_waiters, 3);
        assert_eq!(snapshot.arm_count, 4);
    }

    #[test]
    fn test_packet_backend_drains_guest_tx_frames() {
        let mut mem = AlignedMem::new();
        let mut backend =
            NetBackend::new_with_config(mem.as_mut_ptr(), mem.len() as u64, packet_net_config());
        let payload = [0xaa, 0xbb, 0xcc, 0xdd, 0xee, 0xff, 1, 2, 3, 4];
        let lane = packet_lane(&backend, 0);
        let tx_ring = packet_lane_tx_ring(&backend, 0);

        unsafe {
            ptr::copy_nonoverlapping(
                payload.as_ptr(),
                backend.packet_buf(lane.tx_packet_base_idx),
                payload.len(),
            );
            ptr::write_volatile(
                backend.packet_lane_tx_packet_desc_slot(lane, 0),
                NetPacketDesc {
                    buf_idx: lane.tx_packet_base_idx,
                    len: payload.len() as u16,
                    flags: 0x40,
                    queue_id: 3,
                    ..NetPacketDesc::empty()
                },
            );
            ptr::write_volatile(&mut (*tx_ring).head, 1);
        }

        let frames = backend.drain_packet_tx(8);
        let status = unsafe { ptr::read_volatile(backend.device_status_ptr()) };

        assert_eq!(frames.len(), 1);
        assert_eq!(frames[0].data, payload);
        assert_eq!(frames[0].flags, 0x40);
        assert_eq!(frames[0].queue_id, 3);
        assert_eq!(unsafe { (*tx_ring).tail }, 1);
        assert_eq!(status.tx_packets, 1);
        assert_eq!(status.tx_bytes, payload.len() as u64);
        assert_eq!(status.tx_ring_high_water, 1);
    }

    #[test]
    fn test_packet_backend_borrowed_tx_drain_advances_tail_after_callback() {
        let mut mem = AlignedMem::new();
        let mut backend =
            NetBackend::new_with_config(mem.as_mut_ptr(), mem.len() as u64, packet_net_config());
        let payload = [0x10, 0x20, 0x30, 0x40];
        let lane = packet_lane(&backend, 0);
        let tx_ring = packet_lane_tx_ring(&backend, 0);

        unsafe {
            ptr::copy_nonoverlapping(
                payload.as_ptr(),
                backend.packet_buf(lane.tx_packet_base_idx),
                payload.len(),
            );
            ptr::write_volatile(
                backend.packet_lane_tx_packet_desc_slot(lane, 0),
                NetPacketDesc {
                    buf_idx: lane.tx_packet_base_idx,
                    len: payload.len() as u16,
                    ..NetPacketDesc::empty()
                }
                .with_flow_hash_hint(0xfeed_beef)
                .with_dst_ipv4_hint(0x0a00_0002),
            );
            ptr::write_volatile(&mut (*tx_ring).head, 1);
        }

        let stats = backend.drain_packet_tx_borrowed(8, |frames| {
            assert_eq!(unsafe { (*tx_ring).tail }, 0);
            assert_eq!(frames.len(), 1);
            assert_eq!(frames[0].data, payload);
            assert_eq!(frames[0].flow_hash_hint, Some(0xfeed_beef));
            assert_eq!(frames[0].dst_ipv4_hint, Some(0x0a00_0002));
        });

        assert_eq!(stats.frames, 1);
        assert_eq!(stats.lanes_scanned, 1);
        assert_eq!(stats.nonempty_lanes, 1);
        assert_eq!(stats.empty_lanes, 0);
        assert_eq!(unsafe { (*tx_ring).tail }, 1);
    }

    #[test]
    fn test_packet_backend_active_hint_default_clears_on_first_empty_validation() {
        let mut mem = AlignedMem::new();
        let mut backend =
            NetBackend::new_with_config(mem.as_mut_ptr(), mem.len() as u64, packet_net_config());
        let payload = [0x10, 0x20, 0x30, 0x40];
        let lane = packet_lane(&backend, 0);
        let tx_ring = packet_lane_tx_ring(&backend, 0);
        let activity = backend.tx_activity_ptr();
        unsafe {
            let mask_ptr = core::ptr::addr_of!((*activity).lane_mask) as *const AtomicU64;
            (*mask_ptr).store(1, Ordering::Release);
            ptr::copy_nonoverlapping(
                payload.as_ptr(),
                backend.packet_buf(lane.tx_packet_base_idx),
                payload.len(),
            );
            ptr::write_volatile(
                backend.packet_lane_tx_packet_desc_slot(lane, 0),
                NetPacketDesc {
                    buf_idx: lane.tx_packet_base_idx,
                    len: payload.len() as u16,
                    ..NetPacketDesc::empty()
                },
            );
            ptr::write_volatile(&mut (*tx_ring).head, 1);
        }

        let stats = backend.drain_packet_tx_borrowed_active_hints(8, |_| {});
        assert_eq!(stats.frames, 1);
        unsafe {
            let mask_ptr = core::ptr::addr_of!((*activity).lane_mask) as *const AtomicU64;
            assert_eq!((*mask_ptr).load(Ordering::Acquire) & 1, 1);
            assert_eq!(ptr::read_volatile(&(*activity).clear_count), 0);
        }

        let empty = backend.drain_packet_tx_borrowed_active_hints(8, |_| {});
        assert_eq!(empty.frames, 0);
        assert_eq!(empty.empty_lanes, 1);
        assert_eq!(empty.active_hint_cleared_lanes, 1);
        unsafe {
            let mask_ptr = core::ptr::addr_of!((*activity).lane_mask) as *const AtomicU64;
            assert_eq!(
                (*mask_ptr).load(Ordering::Acquire) & 1,
                0,
                "default active hints clear after the first empty validation"
            );
            assert_eq!(ptr::read_volatile(&(*activity).clear_count), 1);
        }
    }

    #[test]
    fn test_packet_backend_active_hint_gathers_lanes_before_advancing_tails() {
        let mut mem = AlignedMem::new();
        let mut backend = NetBackend::new_with_config_and_vcpus(
            mem.as_mut_ptr(),
            mem.len() as u64,
            packet_net_config(),
            2,
        );
        let lane0 = packet_lane(&backend, 0);
        let lane1 = packet_lane(&backend, 1);
        let tx_ring0 = packet_lane_tx_ring(&backend, 0);
        let tx_ring1 = packet_lane_tx_ring(&backend, 1);
        let activity = backend.tx_activity_ptr();
        let payload0 = [0xa0u8];
        let payload1 = [0xb0u8];

        unsafe {
            let mask_ptr = core::ptr::addr_of!((*activity).lane_mask) as *const AtomicU64;
            (*mask_ptr).store(0b11, Ordering::Release);
            ptr::copy_nonoverlapping(
                payload0.as_ptr(),
                backend.packet_buf(lane0.tx_packet_base_idx),
                payload0.len(),
            );
            ptr::write_volatile(
                backend.packet_lane_tx_packet_desc_slot(lane0, 0),
                NetPacketDesc {
                    buf_idx: lane0.tx_packet_base_idx,
                    len: payload0.len() as u16,
                    queue_id: 0,
                    ..NetPacketDesc::empty()
                },
            );
            ptr::write_volatile(&mut (*tx_ring0).head, 1);

            ptr::copy_nonoverlapping(
                payload1.as_ptr(),
                backend.packet_buf(lane1.tx_packet_base_idx),
                payload1.len(),
            );
            ptr::write_volatile(
                backend.packet_lane_tx_packet_desc_slot(lane1, 0),
                NetPacketDesc {
                    buf_idx: lane1.tx_packet_base_idx,
                    len: payload1.len() as u16,
                    queue_id: 1,
                    ..NetPacketDesc::empty()
                },
            );
            ptr::write_volatile(&mut (*tx_ring1).head, 1);
        }

        let mut batch_lens = Vec::new();
        let mut queues = Vec::new();
        let stats = backend.drain_packet_tx_borrowed_active_hints(8, |frames| {
            assert_eq!(unsafe { (*tx_ring0).tail }, 0);
            assert_eq!(unsafe { (*tx_ring1).tail }, 0);
            batch_lens.push(frames.len());
            for frame in frames {
                queues.push(frame.queue_id);
            }
        });

        assert_eq!(stats.frames, 2);
        assert_eq!(stats.lanes_scanned, 2);
        assert_eq!(stats.nonempty_lanes, 2);
        assert_eq!(stats.empty_lanes, 0);
        assert_eq!(stats.active_hint_mask_lanes, 2);
        assert_eq!(stats.lane_occupancy_1, 2);
        assert_eq!(stats.lane_occupancy_2_3, 0);
        assert_eq!(stats.ring_tx_buf_frames, 2);
        assert_eq!(stats.retained_tx_buf_frames, 0);
        assert_eq!(batch_lens, vec![2]);
        assert_eq!(queues, vec![0, 1]);
        assert_eq!(unsafe { (*tx_ring0).tail }, 1);
        assert_eq!(unsafe { (*tx_ring1).tail }, 1);
    }

    #[test]
    fn test_packet_backend_tx_drain_classifies_retained_tx_buffers() {
        let mut mem = AlignedMem::new();
        let mut backend =
            NetBackend::new_with_config(mem.as_mut_ptr(), mem.len() as u64, packet_net_config());
        let lane = packet_lane(&backend, 0);
        let tx_ring = packet_lane_tx_ring(&backend, 0);
        let activity = backend.tx_activity_ptr();
        let payload = [0xc0u8, 0xff];
        let retained_buf_idx = lane.tx_packet_base_idx + lane.ring_len;

        unsafe {
            let mask_ptr = core::ptr::addr_of!((*activity).lane_mask) as *const AtomicU64;
            (*mask_ptr).store(1, Ordering::Release);
            ptr::copy_nonoverlapping(
                payload.as_ptr(),
                backend.packet_buf(retained_buf_idx),
                payload.len(),
            );
            ptr::write_volatile(
                backend.packet_lane_tx_packet_desc_slot(lane, 0),
                NetPacketDesc {
                    buf_idx: retained_buf_idx,
                    len: payload.len() as u16,
                    queue_id: 3,
                    ..NetPacketDesc::empty()
                },
            );
            ptr::write_volatile(&mut (*tx_ring).head, 1);
        }

        let mut seen = Vec::new();
        let stats = backend.drain_packet_tx_borrowed_active_hints(8, |frames| {
            for frame in frames {
                assert_eq!(frame.queue_id, 3);
                seen.extend_from_slice(frame.data);
            }
        });

        assert_eq!(seen, payload);
        assert_eq!(stats.frames, 1);
        assert_eq!(stats.ring_tx_buf_frames, 0);
        assert_eq!(stats.retained_tx_buf_frames, 1);
        assert_eq!(unsafe { (*tx_ring).tail }, 1);
    }

    #[test]
    fn test_packet_backend_active_hint_retained_tail_commits_before_callback() {
        let mut mem = AlignedMem::new();
        let mut backend =
            NetBackend::new_with_config(mem.as_mut_ptr(), mem.len() as u64, packet_net_config());
        let lane = packet_lane(&backend, 0);
        let tx_ring = packet_lane_tx_ring(&backend, 0);
        let activity = backend.tx_activity_ptr();
        let payload = [0xd0u8, 0xd1, 0xd2];
        let retained_buf_idx = lane.tx_packet_base_idx + lane.ring_len;

        unsafe {
            let mask_ptr = core::ptr::addr_of!((*activity).lane_mask) as *const AtomicU64;
            (*mask_ptr).store(1, Ordering::Release);
            ptr::copy_nonoverlapping(
                payload.as_ptr(),
                backend.packet_buf(retained_buf_idx),
                payload.len(),
            );
            ptr::write_volatile(
                backend.packet_lane_tx_packet_desc_slot(lane, 0),
                NetPacketDesc {
                    buf_idx: retained_buf_idx,
                    len: payload.len() as u16,
                    queue_id: 0,
                    ..NetPacketDesc::empty()
                },
            );
            ptr::write_volatile(&mut (*tx_ring).head, 1);
        }

        let mut callback_tails = Vec::new();
        let stats = backend.drain_packet_tx_borrowed_active_hints(8, |frames| {
            callback_tails.push(unsafe { (*tx_ring).tail });
            assert_eq!(frames.len(), 1);
            assert_eq!(frames[0].data, payload);
        });

        assert_eq!(callback_tails, vec![1]);
        assert_eq!(stats.frames, 1);
        assert_eq!(stats.retained_tx_buf_frames, 1);
        assert_eq!(stats.ring_tx_buf_frames, 0);
        assert_eq!(stats.retained_tail_early_commit_calls, 1);
        assert_eq!(stats.retained_tail_early_commit_lanes, 1);
        assert_eq!(stats.retained_tail_early_commit_frames, 1);
        assert_eq!(unsafe { (*tx_ring).tail }, 1);
    }

    #[test]
    fn test_packet_backend_host_releases_retained_tx_after_callback() {
        let mut mem = AlignedMem::new();
        let mut backend =
            NetBackend::new_with_config(mem.as_mut_ptr(), mem.len() as u64, packet_net_config());
        let lane = packet_lane(&backend, 0);
        let tx_ring = packet_lane_tx_ring(&backend, 0);
        let activity = backend.tx_activity_ptr();
        let release_bitmap = packet_lane_tx_release_bitmap(&backend, 0);
        let payload = [0xd8u8, 0xd9, 0xda];
        let retained_buf_idx = lane.tx_packet_base_idx + lane.ring_len;
        let (release_word, release_mask) =
            NetBackend::packet_lane_tx_release_word_and_mask(lane, retained_buf_idx)
                .expect("release word");

        unsafe {
            let mask_ptr = core::ptr::addr_of!((*activity).lane_mask) as *const AtomicU64;
            (*mask_ptr).store(1, Ordering::Release);
            ptr::copy_nonoverlapping(
                payload.as_ptr(),
                backend.packet_buf(retained_buf_idx),
                payload.len(),
            );
            ptr::write_volatile(
                backend.packet_lane_tx_packet_desc_slot(lane, 0),
                NetPacketDesc {
                    buf_idx: retained_buf_idx,
                    len: payload.len() as u16,
                    queue_id: 0,
                    ..NetPacketDesc::empty()
                }
                .with_tx_host_release_hint()
                .with_dst_ipv4_hint(0x0a00_0003),
            );
            ptr::write_volatile(&mut (*tx_ring).head, 1);
        }

        let mut callback_tails = Vec::new();
        let stats = backend.drain_packet_tx_borrowed_active_hints(8, |frames| {
            callback_tails.push(unsafe { (*tx_ring).tail });
            assert_eq!(frames.len(), 1);
            assert_eq!(frames[0].data, payload);
            assert_eq!(
                unsafe { (*release_bitmap).words[release_word] & release_mask },
                0
            );
        });

        assert_eq!(callback_tails, vec![1]);
        assert_eq!(stats.frames, 1);
        assert_eq!(stats.retained_tx_buf_frames, 1);
        assert_eq!(stats.ring_tx_buf_frames, 0);
        assert_eq!(stats.host_released_retained_tx_frames, 1);
        assert_eq!(stats.retained_tail_early_commit_frames, 1);
        assert_ne!(
            unsafe { (*release_bitmap).words[release_word] & release_mask },
            0
        );
    }

    #[test]
    fn test_packet_backend_retained_lease_delays_host_release_until_token_publish() {
        let mut mem = AlignedMem::new();
        let mut backend =
            NetBackend::new_with_config(mem.as_mut_ptr(), mem.len() as u64, packet_net_config());
        let lane = packet_lane(&backend, 0);
        let tx_ring = packet_lane_tx_ring(&backend, 0);
        let activity = backend.tx_activity_ptr();
        let release_bitmap = packet_lane_tx_release_bitmap(&backend, 0);
        let payload = [0xdau8, 0xdb, 0xdc];
        let retained_buf_idx = lane.tx_packet_base_idx + lane.ring_len;
        let (release_word, release_mask) =
            NetBackend::packet_lane_tx_release_word_and_mask(lane, retained_buf_idx)
                .expect("release word");

        unsafe {
            let mask_ptr = core::ptr::addr_of!((*activity).lane_mask) as *const AtomicU64;
            (*mask_ptr).store(1, Ordering::Release);
            ptr::copy_nonoverlapping(
                payload.as_ptr(),
                backend.packet_buf(retained_buf_idx),
                payload.len(),
            );
            ptr::write_volatile(
                backend.packet_lane_tx_packet_desc_slot(lane, 0),
                NetPacketDesc {
                    buf_idx: retained_buf_idx,
                    len: payload.len() as u16,
                    queue_id: 0,
                    ..NetPacketDesc::empty()
                }
                .with_tx_host_release_hint()
                .with_dst_ipv4_hint(0x0a00_0003),
            );
            ptr::write_volatile(&mut (*tx_ring).head, 1);
        }

        let mut callback_tails = Vec::new();
        let mut release_token = None;
        let stats = backend.drain_packet_tx_retained_leased_active_hints(8, |frames| {
            callback_tails.push(unsafe { (*tx_ring).tail });
            assert_eq!(frames.len(), 1);
            let frame = unsafe { frames[0].as_ref() };
            assert_eq!(frame.data, payload);
            assert_eq!(frame.dst_ipv4_hint, Some(0x0a00_0003));
            release_token = frames[0].host_release;
            assert_eq!(
                unsafe { (*release_bitmap).words[release_word] & release_mask },
                0
            );
        });

        assert_eq!(callback_tails, vec![1]);
        assert_eq!(stats.frames, 1);
        assert_eq!(stats.retained_tx_buf_frames, 1);
        assert_eq!(stats.ring_tx_buf_frames, 0);
        assert_eq!(stats.host_released_retained_tx_frames, 1);
        assert_eq!(stats.retained_tail_early_commit_frames, 1);
        assert_eq!(unsafe { (*tx_ring).tail }, 1);
        assert_eq!(
            unsafe { (*release_bitmap).words[release_word] & release_mask },
            0
        );
        let published = backend.publish_packet_tx_host_release_tokens([release_token.unwrap()]);
        assert_eq!(published, 1);
        assert_ne!(
            unsafe { (*release_bitmap).words[release_word] & release_mask },
            0
        );
    }

    #[test]
    fn test_packet_backend_retained_lease_stops_before_ring_backed_frame() {
        let mut mem = AlignedMem::new();
        let mut backend =
            NetBackend::new_with_config(mem.as_mut_ptr(), mem.len() as u64, packet_net_config());
        let lane = packet_lane(&backend, 0);
        let tx_ring = packet_lane_tx_ring(&backend, 0);
        let activity = backend.tx_activity_ptr();
        let retained_payload = [0xe2u8];
        let ring_payload = [0xe3u8];
        let retained_buf_idx = lane.tx_packet_base_idx + lane.ring_len;
        let ring_buf_idx = lane.tx_packet_base_idx + 1;

        unsafe {
            let mask_ptr = core::ptr::addr_of!((*activity).lane_mask) as *const AtomicU64;
            (*mask_ptr).store(1, Ordering::Release);
            ptr::copy_nonoverlapping(
                retained_payload.as_ptr(),
                backend.packet_buf(retained_buf_idx),
                retained_payload.len(),
            );
            ptr::write_volatile(
                backend.packet_lane_tx_packet_desc_slot(lane, 0),
                NetPacketDesc {
                    buf_idx: retained_buf_idx,
                    len: retained_payload.len() as u16,
                    queue_id: 0,
                    ..NetPacketDesc::empty()
                },
            );
            ptr::copy_nonoverlapping(
                ring_payload.as_ptr(),
                backend.packet_buf(ring_buf_idx),
                ring_payload.len(),
            );
            ptr::write_volatile(
                backend.packet_lane_tx_packet_desc_slot(lane, 1),
                NetPacketDesc {
                    buf_idx: ring_buf_idx,
                    len: ring_payload.len() as u16,
                    queue_id: 0,
                    ..NetPacketDesc::empty()
                },
            );
            ptr::write_volatile(&mut (*tx_ring).head, 2);
        }

        let mut callback_tails = Vec::new();
        let mut payloads = Vec::new();
        let stats = backend.drain_packet_tx_retained_leased_active_hints(8, |frames| {
            callback_tails.push(unsafe { (*tx_ring).tail });
            for frame in frames {
                payloads.push(unsafe { frame.as_ref() }.data[0]);
            }
        });

        assert_eq!(callback_tails, vec![1]);
        assert_eq!(payloads, vec![retained_payload[0]]);
        assert_eq!(stats.frames, 1);
        assert_eq!(stats.retained_tx_buf_frames, 1);
        assert_eq!(stats.ring_tx_buf_frames, 0);
        assert_eq!(stats.retained_lease_blocked_ring_frames, 1);
        assert_eq!(stats.retained_tail_early_commit_frames, 1);
        assert_eq!(unsafe { (*tx_ring).tail }, 1);

        let mut ring_payloads = Vec::new();
        let fallback = backend.drain_packet_tx_borrowed_active_hints(8, |frames| {
            for frame in frames {
                ring_payloads.push(frame.data[0]);
            }
        });
        assert_eq!(ring_payloads, vec![ring_payload[0]]);
        assert_eq!(fallback.frames, 1);
        assert_eq!(fallback.ring_tx_buf_frames, 1);
        assert_eq!(unsafe { (*tx_ring).tail }, 2);
    }

    #[test]
    fn test_packet_backend_retained_active_hint_fair_slices_busy_lanes() {
        let mut mem = AlignedMem::new();
        let mut backend = NetBackend::new_with_config_and_vcpus(
            mem.as_mut_ptr(),
            mem.len() as u64,
            packet_net_config(),
            2,
        );
        let lane0 = packet_lane(&backend, 0);
        let lane1 = packet_lane(&backend, 1);
        let tx_ring0 = packet_lane_tx_ring(&backend, 0);
        let tx_ring1 = packet_lane_tx_ring(&backend, 1);
        let activity = backend.tx_activity_ptr();
        let per_lane = PACKET_TX_BORROWED_INLINE_BATCH;
        let expected_per_lane = PACKET_TX_BORROWED_INLINE_BATCH / 2;

        unsafe {
            let mask_ptr = core::ptr::addr_of!((*activity).lane_mask) as *const AtomicU64;
            (*mask_ptr).store(0b11, Ordering::Release);
            for idx in 0..per_lane {
                let payload = [idx as u8];
                let retained_idx = lane0.tx_packet_base_idx + lane0.ring_len + idx as u32;
                ptr::copy_nonoverlapping(payload.as_ptr(), backend.packet_buf(retained_idx), 1);
                ptr::write_volatile(
                    backend.packet_lane_tx_packet_desc_slot(lane0, idx as u32),
                    NetPacketDesc {
                        buf_idx: retained_idx,
                        len: 1,
                        queue_id: 0,
                        ..NetPacketDesc::empty()
                    },
                );

                let payload = [0x80 | idx as u8];
                let retained_idx = lane1.tx_packet_base_idx + lane1.ring_len + idx as u32;
                ptr::copy_nonoverlapping(payload.as_ptr(), backend.packet_buf(retained_idx), 1);
                ptr::write_volatile(
                    backend.packet_lane_tx_packet_desc_slot(lane1, idx as u32),
                    NetPacketDesc {
                        buf_idx: retained_idx,
                        len: 1,
                        queue_id: 1,
                        ..NetPacketDesc::empty()
                    },
                );
            }
            ptr::write_volatile(&mut (*tx_ring0).head, per_lane as u32);
            ptr::write_volatile(&mut (*tx_ring1).head, per_lane as u32);
        }

        let mut batch_lens = Vec::new();
        let mut queue_counts = [0usize; 2];
        let stats = backend.drain_packet_tx_retained_leased_active_hints(per_lane * 2, |frames| {
            assert_eq!(unsafe { (*tx_ring0).tail }, expected_per_lane as u32);
            assert_eq!(unsafe { (*tx_ring1).tail }, expected_per_lane as u32);
            batch_lens.push(frames.len());
            for frame in frames {
                queue_counts[frame.queue_id as usize] += 1;
            }
        });

        assert_eq!(batch_lens, vec![PACKET_TX_BORROWED_INLINE_BATCH]);
        assert_eq!(queue_counts, [expected_per_lane, expected_per_lane]);
        assert_eq!(stats.frames, PACKET_TX_BORROWED_INLINE_BATCH);
        assert_eq!(stats.callback_calls, 1);
        assert_eq!(
            stats.callback_max_frames,
            PACKET_TX_BORROWED_INLINE_BATCH as u64
        );
        assert_eq!(stats.callback_full_flushes, 0);
        assert_eq!(stats.active_hint_mask_lanes, 2);
        assert_eq!(stats.lanes_scanned, 2);
        assert_eq!(stats.nonempty_lanes, 2);
        assert_eq!(
            stats.retained_tail_early_commit_frames,
            PACKET_TX_BORROWED_INLINE_BATCH as u64
        );
        assert_eq!(unsafe { (*tx_ring0).tail }, expected_per_lane as u32);
        assert_eq!(unsafe { (*tx_ring1).tail }, expected_per_lane as u32);
    }

    #[test]
    fn test_packet_backend_retained_active_hint_lane_drains_only_requested_lane() {
        let mut mem = AlignedMem::new();
        let mut backend = NetBackend::new_with_config_and_vcpus(
            mem.as_mut_ptr(),
            mem.len() as u64,
            packet_net_config(),
            2,
        );
        let lane0 = packet_lane(&backend, 0);
        let lane1 = packet_lane(&backend, 1);
        let tx_ring0 = packet_lane_tx_ring(&backend, 0);
        let tx_ring1 = packet_lane_tx_ring(&backend, 1);
        let activity = backend.tx_activity_ptr();

        unsafe {
            let mask_ptr = core::ptr::addr_of!((*activity).lane_mask) as *const AtomicU64;
            (*mask_ptr).store(0b11, Ordering::Release);
            for idx in 0..4 {
                let payload = [idx as u8];
                let retained_idx = lane0.tx_packet_base_idx + lane0.ring_len + idx as u32;
                ptr::copy_nonoverlapping(payload.as_ptr(), backend.packet_buf(retained_idx), 1);
                ptr::write_volatile(
                    backend.packet_lane_tx_packet_desc_slot(lane0, idx as u32),
                    NetPacketDesc {
                        buf_idx: retained_idx,
                        len: 1,
                        queue_id: 0,
                        ..NetPacketDesc::empty()
                    },
                );

                let payload = [0x80 | idx as u8];
                let retained_idx = lane1.tx_packet_base_idx + lane1.ring_len + idx as u32;
                ptr::copy_nonoverlapping(payload.as_ptr(), backend.packet_buf(retained_idx), 1);
                ptr::write_volatile(
                    backend.packet_lane_tx_packet_desc_slot(lane1, idx as u32),
                    NetPacketDesc {
                        buf_idx: retained_idx,
                        len: 1,
                        queue_id: 1,
                        ..NetPacketDesc::empty()
                    },
                );
            }
            ptr::write_volatile(&mut (*tx_ring0).head, 4);
            ptr::write_volatile(&mut (*tx_ring1).head, 4);
        }

        let mut leases = PacketTxLeaseBatch::new();
        let stats =
            backend.drain_packet_tx_retained_leased_active_hint_lane_into(1, 3, &mut leases);
        let payloads = leases
            .as_slice()
            .iter()
            .map(|frame| unsafe { frame.as_ref() }.data[0])
            .collect::<Vec<_>>();

        assert_eq!(payloads, vec![0x80, 0x81, 0x82]);
        assert_eq!(stats.frames, 3);
        assert_eq!(stats.callback_calls, 0);
        assert_eq!(stats.callback_frames, 0);
        assert_eq!(stats.active_hint_mask_lanes, 1);
        assert_eq!(stats.lanes_scanned, 1);
        assert_eq!(stats.nonempty_lanes, 1);
        assert_eq!(stats.retained_tail_early_commit_frames, 3);
        assert_eq!(unsafe { (*tx_ring0).tail }, 0);
        assert_eq!(unsafe { (*tx_ring1).tail }, 3);
    }

    #[test]
    fn test_packet_backend_retained_active_hint_lane_clears_after_empty_drain() {
        let mut mem = AlignedMem::new();
        let mut backend =
            NetBackend::new_with_config(mem.as_mut_ptr(), mem.len() as u64, packet_net_config());
        let lane = packet_lane(&backend, 0);
        let tx_ring = packet_lane_tx_ring(&backend, 0);
        let activity = backend.tx_activity_ptr();

        unsafe {
            let mask_ptr = core::ptr::addr_of!((*activity).lane_mask) as *const AtomicU64;
            (*mask_ptr).store(1, Ordering::Release);
            for idx in 0..2 {
                let payload = [0xd0 | idx as u8];
                let retained_idx = lane.tx_packet_base_idx + lane.ring_len + idx as u32;
                ptr::copy_nonoverlapping(payload.as_ptr(), backend.packet_buf(retained_idx), 1);
                ptr::write_volatile(
                    backend.packet_lane_tx_packet_desc_slot(lane, idx as u32),
                    NetPacketDesc {
                        buf_idx: retained_idx,
                        len: 1,
                        queue_id: 0,
                        ..NetPacketDesc::empty()
                    },
                );
            }
            ptr::write_volatile(&mut (*tx_ring).head, 2);
        }

        let mut leases = PacketTxLeaseBatch::new();
        let stats =
            backend.drain_packet_tx_retained_leased_active_hint_lane_into(0, 2, &mut leases);

        assert_eq!(stats.frames, 2);
        assert_eq!(stats.active_hint_cleared_lanes, 1);
        assert_eq!(unsafe { (*tx_ring).tail }, 2);
        unsafe {
            let mask_ptr = core::ptr::addr_of!((*activity).lane_mask) as *const AtomicU64;
            assert_eq!((*mask_ptr).load(Ordering::Acquire) & 1, 0);
            assert_eq!(ptr::read_volatile(&(*activity).clear_count), 1);
        }
    }

    #[test]
    fn test_packet_backend_active_hint_retained_prefix_does_not_release_ring_frame() {
        let mut mem = AlignedMem::new();
        let mut backend =
            NetBackend::new_with_config(mem.as_mut_ptr(), mem.len() as u64, packet_net_config());
        let lane = packet_lane(&backend, 0);
        let tx_ring = packet_lane_tx_ring(&backend, 0);
        let activity = backend.tx_activity_ptr();
        let retained_payload = [0xe0u8];
        let ring_payload = [0xe1u8];
        let retained_buf_idx = lane.tx_packet_base_idx + lane.ring_len;
        let ring_buf_idx = lane.tx_packet_base_idx + 1;

        unsafe {
            let mask_ptr = core::ptr::addr_of!((*activity).lane_mask) as *const AtomicU64;
            (*mask_ptr).store(1, Ordering::Release);
            ptr::copy_nonoverlapping(
                retained_payload.as_ptr(),
                backend.packet_buf(retained_buf_idx),
                retained_payload.len(),
            );
            ptr::write_volatile(
                backend.packet_lane_tx_packet_desc_slot(lane, 0),
                NetPacketDesc {
                    buf_idx: retained_buf_idx,
                    len: retained_payload.len() as u16,
                    queue_id: 0,
                    ..NetPacketDesc::empty()
                },
            );
            ptr::copy_nonoverlapping(
                ring_payload.as_ptr(),
                backend.packet_buf(ring_buf_idx),
                ring_payload.len(),
            );
            ptr::write_volatile(
                backend.packet_lane_tx_packet_desc_slot(lane, 1),
                NetPacketDesc {
                    buf_idx: ring_buf_idx,
                    len: ring_payload.len() as u16,
                    queue_id: 0,
                    ..NetPacketDesc::empty()
                },
            );
            ptr::write_volatile(&mut (*tx_ring).head, 2);
        }

        let mut callback_tails = Vec::new();
        let mut payloads = Vec::new();
        let stats = backend.drain_packet_tx_borrowed_active_hints(8, |frames| {
            callback_tails.push(unsafe { (*tx_ring).tail });
            for frame in frames {
                payloads.push(frame.data[0]);
            }
        });

        assert_eq!(callback_tails, vec![1]);
        assert_eq!(payloads, vec![retained_payload[0], ring_payload[0]]);
        assert_eq!(stats.frames, 2);
        assert_eq!(stats.retained_tx_buf_frames, 1);
        assert_eq!(stats.ring_tx_buf_frames, 1);
        assert_eq!(stats.retained_tail_early_commit_frames, 1);
        assert_eq!(unsafe { (*tx_ring).tail }, 2);
    }

    #[test]
    fn test_packet_backend_active_hint_batches_without_advancing_tail() {
        let mut mem = AlignedMem::new();
        let mut backend =
            NetBackend::new_with_config(mem.as_mut_ptr(), mem.len() as u64, packet_net_config());
        let lane = packet_lane(&backend, 0);
        let tx_ring = packet_lane_tx_ring(&backend, 0);
        let activity = backend.tx_activity_ptr();
        let total = PACKET_TX_BORROWED_INLINE_BATCH + 3;

        unsafe {
            let mask_ptr = core::ptr::addr_of!((*activity).lane_mask) as *const AtomicU64;
            (*mask_ptr).store(1, Ordering::Release);
            for idx in 0..total {
                let payload = [idx as u8];
                let buf_idx = lane.tx_packet_base_idx + idx as u32;
                ptr::copy_nonoverlapping(payload.as_ptr(), backend.packet_buf(buf_idx), 1);
                ptr::write_volatile(
                    backend.packet_lane_tx_packet_desc_slot(lane, idx as u32),
                    NetPacketDesc {
                        buf_idx,
                        len: 1,
                        queue_id: 7,
                        ..NetPacketDesc::empty()
                    },
                );
            }
            ptr::write_volatile(&mut (*tx_ring).head, total as u32);
        }

        let mut callback_tails = Vec::new();
        let mut batch_lens = Vec::new();
        let mut payloads = Vec::new();
        let stats = backend.drain_packet_tx_borrowed_active_hints(total, |frames| {
            callback_tails.push(unsafe { (*tx_ring).tail });
            batch_lens.push(frames.len());
            for frame in frames {
                assert_eq!(frame.queue_id, 7);
                payloads.push(frame.data[0]);
            }
        });

        assert_eq!(
            batch_lens,
            vec![
                PACKET_TX_BORROWED_INLINE_BATCH,
                total - PACKET_TX_BORROWED_INLINE_BATCH
            ]
        );
        assert_eq!(
            callback_tails,
            vec![0, PACKET_TX_BORROWED_INLINE_BATCH as u32]
        );
        assert_eq!(payloads.len(), total);
        for (idx, payload) in payloads.iter().copied().enumerate() {
            assert_eq!(payload, idx as u8);
        }
        assert_eq!(stats.frames, total);
        assert_eq!(stats.bytes, total as u64);
        assert_eq!(stats.lanes_scanned, 1);
        assert_eq!(stats.nonempty_lanes, 1);
        assert_eq!(stats.empty_lanes, 0);
        assert_eq!(stats.active_hint_mask_lanes, 1);
        assert_eq!(stats.lane_occupancy_16_plus, 1);
        assert_eq!(stats.lane_occupancy_1, 0);
        assert_eq!(stats.ring_tx_buf_frames, total as u64);
        assert_eq!(stats.retained_tx_buf_frames, 0);
        assert_eq!(unsafe { (*tx_ring).tail }, total as u32);
    }

    #[test]
    fn test_packet_backend_borrowed_tx_drain_batches_without_advancing_tail() {
        let mut mem = AlignedMem::new();
        let mut backend =
            NetBackend::new_with_config(mem.as_mut_ptr(), mem.len() as u64, packet_net_config());
        let lane = packet_lane(&backend, 0);
        let tx_ring = packet_lane_tx_ring(&backend, 0);
        let total = PACKET_TX_BORROWED_INLINE_BATCH + 3;

        unsafe {
            for idx in 0..total {
                let payload = idx as u8;
                let buf_idx = lane.tx_packet_base_idx + idx as u32;
                ptr::copy_nonoverlapping(&payload, backend.packet_buf(buf_idx), 1);
                ptr::write_volatile(
                    backend.packet_lane_tx_packet_desc_slot(lane, idx as u32),
                    NetPacketDesc {
                        buf_idx,
                        len: 1,
                        flags: 0x40,
                        queue_id: 7,
                        ..NetPacketDesc::empty()
                    },
                );
            }
            ptr::write_volatile(&mut (*tx_ring).head, total as u32);
        }

        let mut batch_lens = Vec::new();
        let mut payloads = Vec::new();
        let stats = backend.drain_packet_tx_borrowed(total, |frames| {
            assert_eq!(unsafe { (*tx_ring).tail }, 0);
            batch_lens.push(frames.len());
            for frame in frames {
                assert_eq!(frame.flags, 0x40);
                assert_eq!(frame.queue_id, 7);
                payloads.push(frame.data[0]);
            }
        });

        assert_eq!(
            batch_lens,
            vec![
                PACKET_TX_BORROWED_INLINE_BATCH,
                total - PACKET_TX_BORROWED_INLINE_BATCH
            ]
        );
        assert_eq!(payloads.len(), total);
        for (idx, payload) in payloads.iter().copied().enumerate() {
            assert_eq!(payload, idx as u8);
        }
        assert_eq!(stats.frames, total);
        assert_eq!(stats.bytes, total as u64);
        assert_eq!(stats.lanes_scanned, 1);
        assert_eq!(stats.nonempty_lanes, 1);
        assert_eq!(stats.empty_lanes, 0);
        assert_eq!(stats.ring_tx_buf_frames, total as u64);
        assert_eq!(stats.retained_tx_buf_frames, 0);
        assert_eq!(unsafe { (*tx_ring).tail }, total as u32);
    }

    #[test]
    fn test_packet_backend_reports_tx_occupancy_snapshot() {
        let mut mem = AlignedMem::new();
        let backend =
            NetBackend::new_with_config(mem.as_mut_ptr(), mem.len() as u64, packet_net_config());
        let tx_ring = packet_lane_tx_ring(&backend, 0);

        assert_eq!(backend.packet_tx_occupancy_snapshot(), Some(0));

        unsafe {
            ptr::write_volatile(&mut (*tx_ring).head, 3);
        }
        assert_eq!(backend.packet_tx_occupancy_snapshot(), Some(3));

        unsafe {
            ptr::write_volatile(&mut (*tx_ring).tail, 1);
        }
        assert_eq!(backend.packet_tx_occupancy_snapshot(), Some(2));

        unsafe {
            ptr::write_volatile(&mut (*tx_ring).head, 1);
            ptr::write_volatile(&mut (*tx_ring).tail, 3);
        }
        assert_eq!(
            backend.packet_tx_occupancy_snapshot(),
            Some(NET_PACKET_LANE_RING_LEN - 2)
        );

        unsafe {
            ptr::write_volatile(&mut (*tx_ring).head, NET_PACKET_LANE_RING_LEN);
        }
        assert_eq!(backend.packet_tx_occupancy_snapshot(), None);
    }

    #[test]
    fn test_packet_queue_pressure_refreshes_rx_busy_since_on_guest_progress() {
        let mut mem = AlignedMem::new();
        let mut backend =
            NetBackend::new_with_config(mem.as_mut_ptr(), mem.len() as u64, packet_net_config());
        let payload = [
            0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 2, 0, 0, 0, 0, 2, 0x08, 0x06,
        ];
        let rx_ring = packet_lane_rx_ring(&backend, 0);

        let empty = backend.packet_queue_pressure_snapshot(10).unwrap();
        assert_eq!(empty.rx_occupancy, 0);
        assert_eq!(empty.rx_oldest_busy_since_tsc, None);

        assert!(backend.push_packet_rx(&payload));
        let busy = backend.packet_queue_pressure_snapshot(100).unwrap();
        assert_eq!(busy.rx_occupancy, 1);
        assert_eq!(busy.rx_busy_lanes, 1);
        assert_eq!(busy.rx_busy_lane_mask, 1);
        assert_eq!(busy.rx_progress_lane_mask, 0);
        assert_eq!(busy.rx_oldest_busy_since_tsc, Some(100));

        let still_busy = backend.packet_queue_pressure_snapshot(150).unwrap();
        assert_eq!(still_busy.rx_progress_lane_mask, 0);
        assert_eq!(still_busy.rx_oldest_busy_since_tsc, Some(100));

        assert!(backend.push_packet_rx(&payload));
        unsafe {
            ptr::write_volatile(&mut (*rx_ring).tail, 1);
        }
        let progressing = backend.packet_queue_pressure_snapshot(200).unwrap();
        assert_eq!(progressing.rx_occupancy, 1);
        assert_eq!(progressing.rx_progress_lane_mask, 1);
        assert_eq!(progressing.rx_oldest_busy_since_tsc, Some(200));

        let still_progressing = backend.packet_queue_pressure_snapshot(250).unwrap();
        assert_eq!(still_progressing.rx_progress_lane_mask, 0);
        assert_eq!(still_progressing.rx_oldest_busy_since_tsc, Some(200));

        unsafe {
            ptr::write_volatile(&mut (*rx_ring).tail, 2);
        }
        let drained = backend.packet_queue_pressure_snapshot(275).unwrap();
        assert_eq!(drained.rx_occupancy, 0);
        assert_eq!(drained.rx_oldest_busy_since_tsc, None);

        assert!(backend.push_packet_rx(&payload));
        let busy_again = backend.packet_queue_pressure_snapshot(300).unwrap();
        assert_eq!(busy_again.rx_oldest_busy_since_tsc, Some(300));

        // The guest took the last packet between the snapshots at 250 and 275.
        assert_eq!(backend.packet_rx_lanes_untouched_since(1, 274), 0);
        assert_eq!(backend.packet_rx_lanes_untouched_since(1, 275), 1);
        assert_eq!(backend.packet_rx_lanes_untouched_since(0, 275), 0);
    }

    #[test]
    fn only_space_that_helps_waiting_senders_is_unseen() {
        let mut mem = AlignedMem::new();
        let backend =
            NetBackend::new_with_config(mem.as_mut_ptr(), mem.len() as u64, packet_net_config());
        let ring = packet_lane_tx_ring(&backend, 0);
        let released = packet_lane_tx_release_bitmap(&backend, 0);
        let last = packet_lane(&backend, 0).ring_len - 1;
        let full = NetWakeInterest {
            tx_full_lanes: 1,
            ..NetWakeInterest::new()
        };
        let refused = NetWakeInterest {
            tx_refused_lanes: 1,
            ..NetWakeInterest::new()
        };
        // For each: frames in the ring, a released slot, and whether the space counts for a
        // full ring and for refused senders.
        for (frames, slot, for_full, for_refused) in [
            (last, 0, 0, 0),
            (last, 1, 0, 0),
            (last - 1, 0, 1, 0),
            (0, 0, 1, 0),
            (0, 1, 1, 1),
        ] {
            unsafe {
                ptr::write_volatile(&mut (*ring).head, frames);
                ptr::write_volatile(&mut (*released).words[1], slot);
            }
            let unseen =
                |interest: &NetWakeInterest| backend.packet_tx_lanes_with_unseen_space(interest);
            assert_eq!(unseen(&NetWakeInterest::new()), 0);
            assert_eq!(unseen(&full), for_full, "{frames} frames, slot {slot}");
            assert_eq!(
                unseen(&refused),
                for_refused,
                "{frames} frames, slot {slot}"
            );
        }

        // The guest writes the masks, so they can name lanes that do not exist.
        let all = NetWakeInterest {
            tx_full_lanes: u64::MAX,
            tx_refused_lanes: u64::MAX,
            ..NetWakeInterest::new()
        };
        let lanes = (1u64 << backend.packet_lane_count()) - 1;
        assert_eq!(backend.packet_tx_lanes_with_unseen_space(&all), lanes);
    }

    #[test]
    fn test_packet_queue_pressure_reports_tx_backpressure() {
        let mut mem = AlignedMem::new();
        let mut backend =
            NetBackend::new_with_config(mem.as_mut_ptr(), mem.len() as u64, packet_net_config());
        let tx_ring = packet_lane_tx_ring(&backend, 0);

        unsafe {
            ptr::write_volatile(&mut (*tx_ring).head, NET_PACKET_LANE_RING_LEN - 1);
        }
        let full = backend.packet_queue_pressure_snapshot(500).unwrap();
        assert_eq!(full.tx_occupancy, NET_PACKET_LANE_RING_LEN - 1);
        assert_eq!(full.tx_busy_lanes, 1);
        assert_eq!(full.tx_full_lanes, 1);
        assert_eq!(full.tx_busy_lane_mask, 1);
        assert_eq!(full.tx_progress_lane_mask, 0);
        assert_eq!(full.tx_full_lane_mask, 1);
        assert_eq!(full.tx_oldest_busy_since_tsc, Some(500));

        unsafe {
            ptr::write_volatile(&mut (*tx_ring).tail, 1);
        }
        let progressing = backend.packet_queue_pressure_snapshot(550).unwrap();
        assert_eq!(progressing.tx_occupancy, NET_PACKET_LANE_RING_LEN - 2);
        assert_eq!(progressing.tx_progress_lane_mask, 1);
        assert_eq!(progressing.tx_oldest_busy_since_tsc, Some(550));

        let still_progressing = backend.packet_queue_pressure_snapshot(575).unwrap();
        assert_eq!(still_progressing.tx_progress_lane_mask, 0);
        assert_eq!(still_progressing.tx_oldest_busy_since_tsc, Some(550));

        unsafe {
            ptr::write_volatile(&mut (*tx_ring).tail, NET_PACKET_LANE_RING_LEN - 1);
        }
        let drained = backend.packet_queue_pressure_snapshot(600).unwrap();
        assert_eq!(drained.tx_occupancy, 0);
        assert_eq!(drained.tx_oldest_busy_since_tsc, None);
    }

    #[test]
    fn test_packet_backend_coalesce_snapshot_inspects_pending_tx_frame() {
        let mut mem = AlignedMem::new();
        let backend =
            NetBackend::new_with_config(mem.as_mut_ptr(), mem.len() as u64, packet_net_config());
        let payload = [0xde, 0xad, 0xbe, 0xef];
        let lane = packet_lane(&backend, 0);
        let tx_ring = packet_lane_tx_ring(&backend, 0);

        unsafe {
            ptr::copy_nonoverlapping(
                payload.as_ptr(),
                backend.packet_buf(lane.tx_packet_base_idx),
                payload.len(),
            );
            ptr::write_volatile(
                backend.packet_lane_tx_packet_desc_slot(lane, 0),
                NetPacketDesc {
                    buf_idx: lane.tx_packet_base_idx,
                    len: payload.len() as u16,
                    ..NetPacketDesc::empty()
                },
            );
            ptr::write_volatile(&mut (*tx_ring).head, 1);
        }

        assert_eq!(
            backend.packet_tx_coalesce_snapshot(1, |frame| frame == payload),
            Some((1, true))
        );
        assert_eq!(
            backend.packet_tx_coalesce_snapshot(1, |_| false),
            Some((1, false))
        );

        unsafe {
            ptr::write_volatile(
                backend.packet_lane_tx_packet_desc_slot(lane, 0),
                NetPacketDesc {
                    buf_idx: NET_TX_PACKET_SLOTS,
                    len: payload.len() as u16,
                    ..NetPacketDesc::empty()
                },
            );
        }
        assert_eq!(
            backend.packet_tx_coalesce_snapshot(1, |_| true),
            Some((1, false))
        );
    }

    #[test]
    fn test_packet_backend_drops_invalid_guest_tx_descriptor() {
        let mut mem = AlignedMem::new();
        let mut backend =
            NetBackend::new_with_config(mem.as_mut_ptr(), mem.len() as u64, packet_net_config());
        let lane = packet_lane(&backend, 0);
        let tx_ring = packet_lane_tx_ring(&backend, 0);

        unsafe {
            ptr::write_volatile(
                backend.packet_lane_tx_packet_desc_slot(lane, 0),
                NetPacketDesc {
                    buf_idx: NET_TX_PACKET_SLOTS,
                    len: 64,
                    ..NetPacketDesc::empty()
                },
            );
            ptr::write_volatile(&mut (*tx_ring).head, 1);
        }

        let frames = backend.drain_packet_tx(8);
        let status = unsafe { ptr::read_volatile(backend.device_status_ptr()) };

        assert!(frames.is_empty());
        assert_eq!(unsafe { (*tx_ring).tail }, 1);
        assert_eq!(status.tx_packets, 0);
        assert_eq!(status.tx_drops, 1);
        assert_eq!(status.tx_invalid_desc, 1);
        assert_eq!(status.last_error, GuestNetError::InvalidArg as u32);
    }

    #[test]
    fn test_packet_backend_pushes_host_rx_frames() {
        let mut mem = AlignedMem::new();
        let mut backend =
            NetBackend::new_with_config(mem.as_mut_ptr(), mem.len() as u64, packet_net_config());
        let payload = [
            0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 2, 0, 0, 0, 0, 2, 0x08, 0x06,
        ];

        assert!(backend.push_packet_rx(&payload));

        let lane = packet_lane(&backend, 0);
        let rx_ring = packet_lane_rx_ring(&backend, 0);
        let desc = unsafe { ptr::read_volatile(backend.packet_lane_rx_packet_desc_slot(lane, 0)) };
        let data = unsafe {
            std::slice::from_raw_parts(backend.packet_buf(desc.buf_idx), desc.len as usize)
        };
        let status = unsafe { ptr::read_volatile(backend.device_status_ptr()) };

        assert_eq!(unsafe { (*rx_ring).head }, 1);
        assert_eq!(desc.buf_idx, lane.rx_packet_base_idx);
        assert_eq!(data, payload);
        assert_eq!(status.rx_packets, 1);
        assert_eq!(status.rx_bytes, payload.len() as u64);
        assert_eq!(status.rx_ring_high_water, 1);
    }

    #[test]
    fn test_packet_backend_pushes_rx_batch() {
        let mut mem = AlignedMem::new();
        let mut backend =
            NetBackend::new_with_config(mem.as_mut_ptr(), mem.len() as u64, packet_net_config());
        let first = [1u8, 2, 3, 4];
        let second = [5u8, 6, 7, 8, 9];
        let rx_ring = packet_lane_rx_ring(&backend, 0);

        let stats = backend.push_packet_rx_batch([first.as_slice(), second.as_slice()]);
        let status = unsafe { ptr::read_volatile(backend.device_status_ptr()) };

        assert_eq!(stats.delivered_frames, 2);
        assert_eq!(stats.delivered_bytes, (first.len() + second.len()) as u64);
        assert_eq!(stats.initial_occupancy, 0);
        assert_eq!(stats.final_occupancy, 2);
        assert_eq!(unsafe { (*rx_ring).head }, 2);
        assert_eq!(status.rx_packets, 2);
        assert_eq!(status.rx_bytes, (first.len() + second.len()) as u64);
        assert_eq!(status.rx_ring_high_water, 2);
    }

    #[test]
    fn test_packet_backend_preserves_rx_frame_flags() {
        let mut mem = AlignedMem::new();
        let mut backend =
            NetBackend::new_with_config(mem.as_mut_ptr(), mem.len() as u64, packet_net_config());
        let payload = [1u8, 2, 3, 4];
        let flags = hyperflux_common::NET_PACKET_FLAG_RX_IP_CSUM_UNNECESSARY
            | hyperflux_common::NET_PACKET_FLAG_RX_TCP_CSUM_UNNECESSARY;

        let stats = backend.push_packet_rx_frame_batch_to_lane(
            0,
            [PacketRxFrameRef {
                data: payload.as_slice(),
                flags,
            }],
        );
        let lane = packet_lane(&backend, 0);
        let desc = unsafe { ptr::read_volatile(backend.packet_lane_rx_packet_desc_slot(lane, 0)) };

        assert_eq!(stats.delivered_frames, 1);
        assert_eq!(desc.flags, flags);
    }

    #[test]
    fn test_packet_backend_invalid_rx_lane_drops_whole_batch() {
        let mut mem = AlignedMem::new();
        let mut backend =
            NetBackend::new_with_config(mem.as_mut_ptr(), mem.len() as u64, packet_net_config());
        let first = [1u8, 2, 3, 4];
        let second = [5u8, 6, 7, 8, 9];

        let stats = backend.push_packet_rx_batch_to_lane(1, [first.as_slice(), second.as_slice()]);
        let status = unsafe { ptr::read_volatile(backend.device_status_ptr()) };

        assert_eq!(stats.delivered_frames, 0);
        assert_eq!(stats.dropped_frames, 2);
        assert_eq!(stats.dropped_bytes, (first.len() + second.len()) as u64);
        assert_eq!(status.rx_packets, 0);
        assert_eq!(status.rx_drops, 2);
        assert_eq!(status.last_error, GuestNetError::InvalidArg as u32);
    }

    #[test]
    fn test_packet_backend_invalid_rx_ring_drops_whole_batch() {
        let mut mem = AlignedMem::new();
        let mut backend =
            NetBackend::new_with_config(mem.as_mut_ptr(), mem.len() as u64, packet_net_config());
        let rx_ring = packet_lane_rx_ring(&backend, 0);
        let first = [1u8, 2, 3, 4];
        let second = [5u8, 6, 7, 8, 9];

        unsafe {
            ptr::write_volatile(&mut (*rx_ring).tail, NET_PACKET_LANE_RING_LEN);
        }

        let stats = backend.push_packet_rx_batch([first.as_slice(), second.as_slice()]);
        let status = unsafe { ptr::read_volatile(backend.device_status_ptr()) };

        assert_eq!(stats.delivered_frames, 0);
        assert_eq!(stats.dropped_frames, 2);
        assert_eq!(stats.dropped_bytes, (first.len() + second.len()) as u64);
        assert_eq!(unsafe { (*rx_ring).head }, 0);
        assert_eq!(status.rx_packets, 0);
        assert_eq!(status.rx_drops, 2);
        assert_eq!(status.last_error, GuestNetError::InvalidArg as u32);
    }

    #[test]
    fn test_packet_backend_accepts_jumbo_packet_slots() {
        let mut mem = AlignedMem::new();
        let mut backend = NetBackend::new_with_config(
            mem.as_mut_ptr(),
            mem.len() as u64,
            jumbo_packet_net_config(),
        );
        let header = unsafe { ptr::read_volatile(backend.region_header()) };
        let expected_buf_size = hyperflux_common::packet_buf_size_for_mtu(9000);
        assert_eq!(backend.packet_buf_size(), expected_buf_size as usize);
        assert_eq!(header.packet_buf_size, expected_buf_size);
        assert!(header.packet_buf_size as usize > NET_PACKET_BUF_SIZE);

        let payload = vec![0x5au8; NET_PACKET_BUF_SIZE + 512];
        assert!(backend.push_packet_rx(&payload));
        let lane = packet_lane(&backend, 0);
        let rx_desc =
            unsafe { ptr::read_volatile(backend.packet_lane_rx_packet_desc_slot(lane, 0)) };
        assert_eq!(rx_desc.len as usize, payload.len());
        let rx_data = unsafe {
            std::slice::from_raw_parts(backend.packet_buf(rx_desc.buf_idx), rx_desc.len as usize)
        };
        assert_eq!(rx_data, payload.as_slice());

        let tx_ring = packet_lane_tx_ring(&backend, 0);
        let tx_payload = vec![0xa5u8; NET_PACKET_BUF_SIZE + 256];
        unsafe {
            ptr::copy_nonoverlapping(
                tx_payload.as_ptr(),
                backend.packet_buf(lane.tx_packet_base_idx),
                tx_payload.len(),
            );
            ptr::write_volatile(
                backend.packet_lane_tx_packet_desc_slot(lane, 0),
                NetPacketDesc {
                    buf_idx: lane.tx_packet_base_idx,
                    len: tx_payload.len() as u16,
                    ..NetPacketDesc::empty()
                },
            );
            ptr::write_volatile(&mut (*tx_ring).head, 1);
        }

        let frames = backend.drain_packet_tx(8);
        assert_eq!(frames.len(), 1);
        assert_eq!(frames[0].data, tx_payload);
    }

    #[test]
    fn test_packet_backend_drops_rx_when_ring_full() {
        let mut mem = AlignedMem::new();
        let mut backend =
            NetBackend::new_with_config(mem.as_mut_ptr(), mem.len() as u64, packet_net_config());
        let rx_ring = packet_lane_rx_ring(&backend, 0);

        unsafe {
            ptr::write_volatile(&mut (*rx_ring).head, 0);
            ptr::write_volatile(&mut (*rx_ring).tail, 1);
        }

        assert!(!backend.push_packet_rx(&[1, 2, 3, 4]));
        let status = unsafe { ptr::read_volatile(backend.device_status_ptr()) };
        assert_eq!(status.rx_drops, 1);
        assert_eq!(status.rx_ring_high_water, NET_PACKET_LANE_RING_LEN - 1);
    }

    #[test]
    fn test_packet_backend_try_push_rx_stops_before_full_without_drop() {
        let mut mem = AlignedMem::new();
        let mut backend =
            NetBackend::new_with_config(mem.as_mut_ptr(), mem.len() as u64, packet_net_config());
        let rx_ring = packet_lane_rx_ring(&backend, 0);

        unsafe {
            ptr::write_volatile(&mut (*rx_ring).head, 0);
            ptr::write_volatile(&mut (*rx_ring).tail, 1);
        }

        let frame = [1u8, 2, 3, 4];
        let stats = backend.try_push_packet_rx_batch_to_lane(0, [frame.as_slice()]);
        let status = unsafe { ptr::read_volatile(backend.device_status_ptr()) };

        assert_eq!(stats.delivered_frames, 0);
        assert_eq!(stats.dropped_frames, 0);
        assert_eq!(stats.consumed_frames, 0);
        assert!(stats.stopped_by_full);
        assert_eq!(status.rx_drops, 0);
        assert_eq!(status.rx_ring_high_water, NET_PACKET_LANE_RING_LEN - 1);
    }

    #[test]
    fn test_packet_backend_try_push_rx_reports_retry_suffix() {
        let mut mem = AlignedMem::new();
        let mut backend =
            NetBackend::new_with_config(mem.as_mut_ptr(), mem.len() as u64, packet_net_config());
        let rx_ring = packet_lane_rx_ring(&backend, 0);
        let first = [1u8, 2, 3, 4];
        let second = [5u8, 6, 7, 8];

        unsafe {
            ptr::write_volatile(&mut (*rx_ring).head, NET_PACKET_LANE_RING_LEN - 2);
            ptr::write_volatile(&mut (*rx_ring).tail, 0);
        }

        let stats =
            backend.try_push_packet_rx_batch_to_lane(0, [first.as_slice(), second.as_slice()]);
        let status = unsafe { ptr::read_volatile(backend.device_status_ptr()) };

        assert_eq!(stats.delivered_frames, 1);
        assert_eq!(stats.delivered_bytes, first.len() as u64);
        assert_eq!(stats.dropped_frames, 0);
        assert_eq!(stats.consumed_frames, 1);
        assert!(stats.stopped_by_full);
        assert_eq!(unsafe { (*rx_ring).head }, NET_PACKET_LANE_RING_LEN - 1);
        assert_eq!(status.rx_packets, 1);
        assert_eq!(status.rx_bytes, first.len() as u64);
        assert_eq!(status.rx_drops, 0);
        assert_eq!(status.rx_ring_high_water, NET_PACKET_LANE_RING_LEN - 1);
    }

    #[test]
    fn test_packet_backend_staged_rx_defers_head_until_publish() {
        let mut mem = AlignedMem::new();
        let mut backend =
            NetBackend::new_with_config(mem.as_mut_ptr(), mem.len() as u64, packet_net_config());
        let lane = packet_lane(&backend, 0);
        let rx_ring = packet_lane_rx_ring(&backend, 0);
        let frame = [1u8, 2, 3, 4];

        let stats = backend.stage_packet_rx_frame_batch_to_lane(0, [frame.as_slice().into()]);
        assert_eq!(stats.delivered_frames, 1);
        assert_eq!(unsafe { (*rx_ring).head }, 0);

        let desc = unsafe { ptr::read_volatile(backend.packet_lane_rx_packet_desc_slot(lane, 0)) };
        assert_eq!(desc.len as usize, frame.len());
        let copied =
            unsafe { core::slice::from_raw_parts(backend.packet_buf(desc.buf_idx), frame.len()) };
        assert_eq!(copied, frame);

        assert!(backend.publish_staged_packet_rx_lane(0));
        assert_eq!(unsafe { (*rx_ring).head }, 1);
        assert!(!backend.publish_staged_packet_rx_lane(0));
    }

    #[test]
    fn test_packet_backend_staged_rx_appends_before_publish() {
        let mut mem = AlignedMem::new();
        let mut backend =
            NetBackend::new_with_config(mem.as_mut_ptr(), mem.len() as u64, packet_net_config());
        let rx_ring = packet_lane_rx_ring(&backend, 0);
        let first = [1u8, 2, 3, 4];
        let second = [5u8, 6, 7, 8];

        let first_stats = backend.stage_packet_rx_frame_batch_to_lane(0, [first.as_slice().into()]);
        let second_stats =
            backend.stage_packet_rx_frame_batch_to_lane(0, [second.as_slice().into()]);

        assert_eq!(first_stats.delivered_frames, 1);
        assert_eq!(second_stats.delivered_frames, 1);
        assert_eq!(unsafe { (*rx_ring).head }, 0);

        assert!(backend.publish_staged_packet_rx_lane(0));
        assert_eq!(unsafe { (*rx_ring).head }, 2);
    }

    #[test]
    fn test_packet_backend_immediate_rx_publish_includes_staged_head() {
        let mut mem = AlignedMem::new();
        let mut backend =
            NetBackend::new_with_config(mem.as_mut_ptr(), mem.len() as u64, packet_net_config());
        let rx_ring = packet_lane_rx_ring(&backend, 0);
        let staged = [1u8, 2, 3, 4];
        let immediate = [5u8, 6, 7, 8];

        let staged_stats =
            backend.stage_packet_rx_frame_batch_to_lane(0, [staged.as_slice().into()]);
        let immediate_stats = backend.push_packet_rx_batch_to_lane(0, [immediate.as_slice()]);

        assert_eq!(staged_stats.delivered_frames, 1);
        assert_eq!(immediate_stats.delivered_frames, 1);
        assert_eq!(unsafe { (*rx_ring).head }, 2);
        assert!(!backend.publish_staged_packet_rx_lane(0));
    }

    #[test]
    fn test_packet_backend_rx_buffer_lifetime_matches_release_mode() {
        let mut mem = AlignedMem::new();
        let mut backend =
            NetBackend::new_with_config(mem.as_mut_ptr(), mem.len() as u64, packet_net_config());
        let lane = packet_lane(&backend, 0);
        let rx_ring = packet_lane_rx_ring(&backend, 0);
        let first = [1u8, 2, 3, 4];
        let second = [5u8, 6, 7, 8];

        assert_eq!(
            backend
                .try_push_packet_rx_batch_to_lane(0, [first.as_slice()])
                .delivered_frames,
            1
        );
        let first_desc =
            unsafe { ptr::read_volatile(backend.packet_lane_rx_packet_desc_slot(lane, 0)) };
        assert_eq!(first_desc.buf_idx, lane.rx_packet_base_idx);

        unsafe {
            ptr::write_volatile(&mut (*rx_ring).tail, 1);
        }

        assert_eq!(
            backend
                .try_push_packet_rx_batch_to_lane(0, [second.as_slice()])
                .delivered_frames,
            1
        );
        let second_desc =
            unsafe { ptr::read_volatile(backend.packet_lane_rx_packet_desc_slot(lane, 1)) };
        assert_ne!(
            second_desc.buf_idx, first_desc.buf_idx,
            "descriptor consumption alone must not make an RX buffer reusable"
        );

        if NET_PACKET_RX_DECOUPLED_BUFFER_RELEASE {
            let release_bitmap = packet_lane_rx_release_bitmap(&backend, 0);
            unsafe {
                let slot_offset = first_desc.buf_idx - lane.rx_packet_base_idx;
                let word_ptr = core::ptr::addr_of!((*release_bitmap).words[0]) as *const AtomicU64;
                (*word_ptr).fetch_or(1u64 << slot_offset, Ordering::Release);
            }

            assert!(backend.packet_rx_lane_available_slots(0).unwrap() > 0);
            let status = unsafe { ptr::read_volatile(backend.device_status_ptr()) };
            assert_eq!(status.rx_buffer_releases, 1);
            assert_eq!(status.rx_buffer_release_invalid, 0);

            unsafe {
                let slot_offset = first_desc.buf_idx - lane.rx_packet_base_idx;
                let word_ptr = core::ptr::addr_of!((*release_bitmap).words[0]) as *const AtomicU64;
                (*word_ptr).fetch_or(1u64 << slot_offset, Ordering::Release);
            }

            assert!(backend.packet_rx_lane_available_slots(0).unwrap() > 0);
            let status = unsafe { ptr::read_volatile(backend.device_status_ptr()) };
            assert_eq!(status.rx_buffer_releases, 1);
            assert_eq!(status.rx_buffer_release_invalid, 1);
        } else {
            let status = unsafe { ptr::read_volatile(backend.device_status_ptr()) };
            assert_eq!(status.rx_buffer_releases, 0);
            assert_eq!(status.rx_buffer_release_invalid, 0);
        }
    }

    #[test]
    fn test_packet_backend_skips_rx_release_scan_when_free_pool_has_capacity() {
        let mut mem = AlignedMem::new();
        let mut backend =
            NetBackend::new_with_config(mem.as_mut_ptr(), mem.len() as u64, packet_net_config());
        let lane = packet_lane(&backend, 0);
        let rx_ring = packet_lane_rx_ring(&backend, 0);
        let first = [1u8, 2, 3, 4];
        let second = [5u8, 6, 7, 8];

        let first_stats = backend.try_push_packet_rx_batch_to_lane(0, [first.as_slice()]);
        assert_eq!(first_stats.delivered_frames, 1);
        let first_desc =
            unsafe { ptr::read_volatile(backend.packet_lane_rx_packet_desc_slot(lane, 0)) };

        unsafe {
            ptr::write_volatile(&mut (*rx_ring).tail, 1);
        }

        if NET_PACKET_RX_DECOUPLED_BUFFER_RELEASE {
            let release_bitmap = packet_lane_rx_release_bitmap(&backend, 0);
            unsafe {
                let slot_offset = first_desc.buf_idx - lane.rx_packet_base_idx;
                let word_ptr = core::ptr::addr_of!((*release_bitmap).words[0]) as *const AtomicU64;
                (*word_ptr).fetch_or(1u64 << slot_offset, Ordering::Release);
            }

            let second_stats = backend.try_push_packet_rx_batch_to_lane(0, [second.as_slice()]);
            assert_eq!(second_stats.delivered_frames, 1);
            assert_eq!(second_stats.rx_release_scans, 0);
            assert_eq!(second_stats.rx_release_scan_skips, 1);

            let status = unsafe { ptr::read_volatile(backend.device_status_ptr()) };
            assert_eq!(
                status.rx_buffer_releases, 0,
                "the release bitmap should stay pending while the free pool can satisfy delivery"
            );

            assert!(backend.packet_rx_lane_available_slots(0).unwrap() > 0);
            let status = unsafe { ptr::read_volatile(backend.device_status_ptr()) };
            assert_eq!(status.rx_buffer_releases, 1);
        }
    }

    #[test]
    fn test_packet_backend_drops_oversized_host_rx_frame() {
        let mut mem = AlignedMem::new();
        let mut backend =
            NetBackend::new_with_config(mem.as_mut_ptr(), mem.len() as u64, packet_net_config());
        let payload = vec![0u8; NET_PACKET_BUF_SIZE + 1];

        assert!(!backend.push_packet_rx(&payload));
        let status = unsafe { ptr::read_volatile(backend.device_status_ptr()) };
        assert_eq!(unsafe { (*packet_lane_rx_ring(&backend, 0)).head }, 0);
        assert_eq!(status.rx_drops, 1);
        assert_eq!(status.rx_truncated, 1);
        assert_eq!(status.last_error, GuestNetError::InvalidArg as u32);
    }
}
