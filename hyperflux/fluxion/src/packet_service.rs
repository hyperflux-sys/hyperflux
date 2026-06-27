use std::collections::{HashMap, HashSet, VecDeque};
use std::mem::MaybeUninit;
use std::ptr;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use hyperflux_common::{
    NET_ABI_VERSION, NET_PACKET_FLAG_RX_IP_CSUM_UNNECESSARY,
    NET_PACKET_FLAG_RX_TCP_CSUM_UNNECESSARY, NET_PACKET_LANE_RING_LEN, NetPacketTxActivity,
    NetWakeInterest, RUNTIME_PROGRESS_SOURCE_PACKET_RX, RUNTIME_PROGRESS_SOURCE_PACKET_TX_SPACE,
    packet_logical_lane_for_hash, packet_progress_owner_for_logical_lane, packet_tcp_flow_hash,
};
use hyperflux_vmm::control::ControlPlane;
use hyperflux_vmm::host_tsc::host_tsc_now;
use hyperflux_vmm::net_backend::{
    GuestPacketFrame, GuestPacketLease, GuestPacketRef, NetBackend, NetBackendHandle,
    NetWakeCallback, PacketRxBatchStats, PacketRxFrameRef, PacketTxDrainStats, PacketTxHostRelease,
    PacketTxLeaseBatch,
};
use hyperflux_vmm::{VmNetConfig, VmNetMode};

pub type VmId = usize;

const MAX_EXTERNAL_TX_QUEUE: usize = 4096;
const MAX_EXTERNAL_TX_ACK_SCAN: usize = 64;
const MAX_EXTERNAL_TX_FRAME_POOL: usize = 1024;
const MAX_LOCAL_RX_RETRY_QUEUE: usize = 8192;
const MAX_LOCAL_RX_RETRY_FRAME_POOL: usize = 1024;
const LOCAL_RX_RETRY_RING_FALLBACK_LIMIT: usize = (NET_PACKET_LANE_RING_LEN as usize) * 4;
const MAX_TX_DRAIN_ROUNDS_PER_VM: usize = 8;
pub const DEFAULT_LOCAL_RX_CHECKSUM_UNNECESSARY: bool = true;
pub const DEFAULT_PACKET_TX_ACTIVE_HINTS: bool = true;
pub const DEFAULT_PACKET_RX_FLOW_STATE: bool = true;
pub const DEFAULT_PACKET_LOCAL_IP_TARGETS: bool = false;
pub const DEFAULT_PACKET_FRAME_MIX_COUNTERS: bool = false;
const PACKET_FLOW_BUCKETS: usize = 64;
const MAX_RX_FLOW_STATE_ENTRIES: usize = 4096;
const PACKET_LANE_INLINE_CAP: usize = 64;
// Caladan sweeps its compact runtime pollset until a TX burst is full or all
// queues are empty. HyperFlux keeps the same discipline at the Fluxion-owned
// host work-unit boundary: a nonempty retained batch may trigger a small
// bounded source rescan, but Fluxion does not wait indefinitely for 64 frames.
const MAX_RETAINED_SWEEP_REFILL_ROUNDS: usize = 4;
const MAX_RETAINED_SWEEP_GATHER_SPINS: usize = 32;
// Caladan's host-side TX/RX bursts are 64 packets. Keep the slice-only RX
// lane batch at that size so same-host local switch can preserve a full
// borrowed source burst without a second split inside Fluxion.
const PACKET_RX_SLICE_BATCH_INLINE_CAP: usize = 64;
// View batches carry extra per-frame metadata and some call sites allocate
// them eagerly per lane/target. Keep their cap smaller until a specific
// metadata-carrying path proves it needs 64-packet host bursts.
const PACKET_FRAME_VIEW_BATCH_INLINE_CAP: usize = 32;
// Target batches are a routing fast path, not the scalability boundary. Keep
// this small so each poll pass does not zero large per-target batch arrays; if
// a burst fans out to more targets, it falls back to immediate per-target
// delivery for the overflow.
const PACKET_TARGET_INLINE_CAP: usize = 16;
// The retained-sweep direct path holds per-target lane batches. Each target can
// carry up to 64 lane batches, so keep this cap tight and let higher fanout
// fall back to the existing target-view path.
const PACKET_DIRECT_TARGET_INLINE_CAP: usize = 4;
const PACKET_RETAINED_DIRECT_LANE_INLINE_CAP: usize = 8;
const PACKET_VM_INLINE_CAP: usize = 256;
const PACKET_LANE_STATS: usize = PACKET_LANE_INLINE_CAP;
const WAKE_REASON_RX: u32 = 1 << 0;
const WAKE_REASON_TX_SPACE: u32 = 1 << 1;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PacketLaneCounters([u64; PACKET_LANE_STATS]);

impl PacketLaneCounters {
    pub fn as_slice(&self) -> &[u64] {
        &self.0
    }
}

impl Default for PacketLaneCounters {
    fn default() -> Self {
        Self([0; PACKET_LANE_STATS])
    }
}

impl std::ops::Deref for PacketLaneCounters {
    type Target = [u64];

    fn deref(&self) -> &Self::Target {
        self.as_slice()
    }
}

impl std::ops::DerefMut for PacketLaneCounters {
    fn deref_mut(&mut self) -> &mut Self::Target {
        &mut self.0
    }
}

impl serde::Serialize for PacketLaneCounters {
    fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: serde::Serializer,
    {
        serde::Serialize::serialize(self.as_slice(), serializer)
    }
}

#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub struct PacketServiceStats {
    pub poll_calls: u64,
    pub vm_poll_order_rebuilds: u64,
    pub vm_poll_order_entries: u64,
    pub vm_poll_order_max_entries: u64,
    pub vm_tx_source_visits: u64,
    pub vm_tx_zero_frame_source_visits: u64,
    pub vm_tx_zero_active_mask_source_visits: u64,
    pub vm_tx_fast_empty_source_skips: u64,
    pub vm_tx_nonempty_source_passes: u64,
    pub vm_tx_single_nonempty_source_passes: u64,
    pub vm_tx_multi_nonempty_source_passes: u64,
    pub vm_tx_nonempty_sources_per_pass: u64,
    pub vm_tx_max_nonempty_sources_per_pass: u64,
    pub vm_tx_drain_lane_scans: u64,
    pub vm_tx_drain_empty_lane_scans: u64,
    pub vm_tx_drain_nonempty_lane_scans: u64,
    pub vm_tx_drain_nonempty_calls: u64,
    pub vm_tx_budget_exhausted: u64,
    pub vm_tx_max_burst: u64,
    pub vm_tx_drain_burst_1: u64,
    pub vm_tx_drain_burst_2_3: u64,
    pub vm_tx_drain_burst_4_7: u64,
    pub vm_tx_drain_burst_8_15: u64,
    pub vm_tx_drain_burst_16_plus: u64,
    pub vm_tx_active_mask_1: u64,
    pub vm_tx_active_mask_2_3: u64,
    pub vm_tx_active_mask_4_7: u64,
    pub vm_tx_active_mask_8_plus: u64,
    pub vm_tx_active_hint_cleared_lanes: u64,
    pub vm_tx_active_hint_reactivated_lanes: u64,
    pub vm_tx_lane_occupancy_1: u64,
    pub vm_tx_lane_occupancy_2_3: u64,
    pub vm_tx_lane_occupancy_4_7: u64,
    pub vm_tx_lane_occupancy_8_15: u64,
    pub vm_tx_lane_occupancy_16_plus: u64,
    pub vm_tx_retained_buf_frames: u64,
    pub vm_tx_ring_buf_frames: u64,
    pub vm_tx_host_released_retained_frames: u64,
    pub vm_tx_retained_tail_early_commit_calls: u64,
    pub vm_tx_retained_tail_early_commit_lanes: u64,
    pub vm_tx_retained_tail_early_commit_frames: u64,
    pub vm_tx_retained_lease_blocked_ring_frames: u64,
    pub vm_tx_staged_handoff_calls: u64,
    pub vm_tx_staged_handoff_frames: u64,
    pub vm_tx_staged_retained_ref_frames: u64,
    pub vm_tx_staged_leased_ring_frames: u64,
    pub vm_tx_staged_owned_ring_frames: u64,
    pub vm_tx_staged_owned_inline_frames: u64,
    pub vm_tx_staged_owned_heap_frames: u64,
    pub vm_tx_global_staged_passes: u64,
    pub vm_tx_global_staged_full_passes: u64,
    pub vm_tx_global_staged_frames: u64,
    pub vm_tx_global_staged_sources: u64,
    pub vm_tx_global_staged_max_frames: u64,
    pub vm_tx_retained_sweep_rounds: u64,
    pub vm_tx_retained_sweep_multi_round_passes: u64,
    pub vm_tx_retained_sweep_max_rounds: u64,
    pub timing_source_drain_calls: u64,
    pub timing_source_drain_cycles: u64,
    pub timing_route_calls: u64,
    pub timing_route_cycles: u64,
    pub timing_route_target_lookup_calls: u64,
    pub timing_route_target_lookup_cycles: u64,
    pub timing_route_rx_lane_select_calls: u64,
    pub timing_route_rx_lane_select_cycles: u64,
    pub timing_route_direct_queue_calls: u64,
    pub timing_route_direct_queue_cycles: u64,
    pub timing_route_direct_flush_calls: u64,
    pub timing_route_direct_flush_cycles: u64,
    pub timing_rx_flush_calls: u64,
    pub timing_rx_flush_cycles: u64,
    pub timing_release_calls: u64,
    pub timing_release_cycles: u64,
    pub vm_tx_callback_calls: u64,
    pub vm_tx_callback_full_flushes: u64,
    pub vm_tx_callback_frames: u64,
    pub vm_tx_callback_max_frames: u64,
    pub vm_tx_callback_tcp_data_frames: u64,
    pub vm_tx_callback_tcp_control_frames: u64,
    pub vm_tx_callback_non_tcp_frames: u64,
    pub vm_tx_callback_tcp_data_batches: u64,
    pub vm_tx_callback_tcp_data_max_frames: u64,
    pub vm_tx_tail_commit_calls: u64,
    pub vm_tx_tail_commit_lanes: u64,
    pub vm_tx_frames: u64,
    pub vm_rx_frames: u64,
    pub vm_tx_bytes: u64,
    pub vm_rx_bytes: u64,
    pub local_switch_frames: u64,
    pub local_switch_bytes: u64,
    pub local_ip_target_candidates: u64,
    pub local_ip_target_hits: u64,
    pub local_ip_target_misses: u64,
    pub local_ip_target_mac_mismatches: u64,
    pub external_rx_frames: u64,
    pub external_rx_bytes: u64,
    pub external_rx_delivered_frames: u64,
    pub external_rx_broadcast_frames: u64,
    pub external_rx_ignored_frames: u64,
    pub external_rx_ignored_bytes: u64,
    pub external_rx_dropped_frames: u64,
    pub external_tx_frames: u64,
    pub external_tx_bytes: u64,
    pub external_tx_queue_high_water: usize,
    pub external_tx_drain_calls: u64,
    pub external_tx_drain_nonempty_calls: u64,
    pub external_tx_budget_exhausted: u64,
    pub external_tx_max_burst: u64,
    pub external_tx_redundant_ack_drops: u64,
    pub external_tx_purged_frames: u64,
    pub external_tx_purged_bytes: u64,
    pub dropped_frames: u64,
    pub dropped_bytes: u64,
    pub wake_callbacks: u64,
    pub rx_wake_callbacks: u64,
    pub tx_space_wake_callbacks: u64,
    pub wake_callbacks_coalesced: u64,
    pub rx_wake_suppressed: u64,
    pub tx_space_wake_suppressed: u64,
    pub rx_wake_fast_suppressed: u64,
    pub rx_wake_active_suppressed: u64,
    pub tx_space_wake_active_suppressed: u64,
    pub rx_wake_pending_suppressed: u64,
    pub tx_space_wake_pending_suppressed: u64,
    pub active_rx_kick_requests: u64,
    pub active_rx_kick_coalesced: u64,
    pub halted_rx_kick_requests: u64,
    pub halted_rx_kick_coalesced: u64,
    pub rx_wake_zero_core: u64,
    pub tx_space_wake_zero_core: u64,
    pub wake_interest_invalid_snapshots: u64,
    pub progress_requests: u64,
    pub progress_rx_requests: u64,
    pub progress_tx_space_requests: u64,
    pub progress_requests_coalesced: u64,
    pub inline_progress_publications: u64,
    pub inline_progress_lane_publications: u64,
    pub inline_progress_global_fallback_publications: u64,
    pub inline_progress_packet_rx_publications: u64,
    pub inline_progress_packet_tx_space_publications: u64,
    pub inline_progress_invalid_snapshots: u64,
    pub rx_progress_nonempty_suppressed: u64,
    pub flow_hashable_frames: u64,
    pub flow_unhashable_frames: u64,
    pub flow_table_recomputes: u64,
    pub flow_hint_valid_frames: u64,
    pub flow_hint_bad_frames: u64,
    pub flow_hint_missing_frames: u64,
    pub flow_hint_cached_frames: u64,
    pub flow_state_hits: u64,
    pub flow_state_new_syn: u64,
    pub flow_state_hash_fallback: u64,
    pub flow_state_fixed_table_frames: u64,
    pub flow_state_high_water: usize,
    pub flow_state_evictions: u64,
    pub lane_progress_requests: u64,
    pub lane_progress_rx_requests: u64,
    pub lane_progress_tx_space_requests: u64,
    pub fallback_progress_requests: u64,
    pub zero_core_preferred_wakes: u64,
    pub borrowed_local_frames: u64,
    pub borrowed_local_bytes: u64,
    pub local_target_batch_flushes: u64,
    pub local_target_batch_full_flushes: u64,
    pub local_target_batch_target_overflows: u64,
    pub local_target_batch_frames: u64,
    pub local_target_batch_max_frames: u64,
    pub local_target_batch_1: u64,
    pub local_target_batch_2_3: u64,
    pub local_target_batch_4_7: u64,
    pub local_target_batch_8_15: u64,
    pub local_target_batch_16_plus: u64,
    pub local_target_batch_tcp_data_frames: u64,
    pub local_target_batch_tcp_control_frames: u64,
    pub local_target_batch_non_tcp_frames: u64,
    pub local_target_batch_tcp_data_batches: u64,
    pub local_target_batch_tcp_data_max_frames: u64,
    pub local_target_direct_lane_batch_flushes: u64,
    pub local_target_direct_lane_batch_frames: u64,
    pub local_target_direct_lane_batch_fallbacks: u64,
    pub local_target_direct_lane_batch_end_flushes: u64,
    pub local_target_direct_lane_batch_end_frames: u64,
    pub local_target_direct_lane_batch_target_switch_flushes: u64,
    pub local_target_direct_lane_batch_target_switch_frames: u64,
    pub local_target_direct_lane_batch_fallback_flushes: u64,
    pub local_target_direct_lane_batch_fallback_frames: u64,
    pub local_target_direct_lane_batch_broadcast_flushes: u64,
    pub local_target_direct_lane_batch_broadcast_frames: u64,
    pub local_target_direct_lane_batch_lane_full_flushes: u64,
    pub local_target_direct_lane_batch_lane_full_frames: u64,
    pub rx_batch_calls: u64,
    pub rx_batch_frames: u64,
    pub rx_batch_max: u64,
    pub rx_batch_1: u64,
    pub rx_batch_2_3: u64,
    pub rx_batch_4_7: u64,
    pub rx_batch_8_15: u64,
    pub rx_batch_16_plus: u64,
    pub rx_backend_lock_acquires: u64,
    pub rx_backend_lock_zero_delivery: u64,
    pub rx_backend_lock_lane_flushes: u64,
    pub rx_staged_lane_flushes: u64,
    pub rx_staged_head_publishes: u64,
    pub rx_staged_head_publish_failures: u64,
    pub rx_staged_published_frames: u64,
    pub rx_lane_batch_full_flushes: u64,
    pub rx_release_scans: u64,
    pub rx_release_scan_skips: u64,
    pub rx_lane_delivered_frames: PacketLaneCounters,
    pub external_rx_lane_delivered_frames: PacketLaneCounters,
    pub local_rx_lane_delivered_frames: PacketLaneCounters,
    pub flow_lane_assignments: PacketLaneCounters,
    pub vm_rx_copied_frames: u64,
    pub vm_rx_copied_bytes: u64,
    pub local_rx_copied_frames: u64,
    pub local_rx_copied_bytes: u64,
    pub external_rx_copied_frames: u64,
    pub external_rx_copied_bytes: u64,
    pub external_tx_borrowed_direct_frames: u64,
    pub external_tx_borrowed_direct_bytes: u64,
    pub external_tx_borrowed_direct_bursts: u64,
    pub external_tx_borrowed_direct_partial_bursts: u64,
    pub external_copied_frames: u64,
    pub external_copied_bytes: u64,
    pub external_tx_pool_hits: u64,
    pub external_tx_pool_misses: u64,
    pub external_tx_pool_grows: u64,
    pub external_tx_pool_returns: u64,
    pub external_tx_pool_drops: u64,
    pub external_tx_pool_high_water: usize,
    pub local_rx_retry_enqueued_frames: u64,
    pub local_rx_retry_copied_frames: u64,
    pub local_rx_retry_copied_bytes: u64,
    pub local_rx_retry_delivered_frames: u64,
    pub local_rx_retry_dropped_frames: u64,
    pub local_rx_retry_purged_frames: u64,
    pub local_rx_retry_high_water: usize,
    pub local_rx_retry_pool_hits: u64,
    pub local_rx_retry_pool_misses: u64,
    pub local_rx_retry_pool_grows: u64,
    pub local_rx_retry_pool_returns: u64,
    pub local_rx_retry_pool_drops: u64,
    pub local_rx_retry_pool_high_water: usize,
    pub last_external_rx_dst_mac: Option<[u8; 6]>,
    pub last_external_rx_ethertype: Option<u16>,
    pub last_ignored_dst_mac: Option<[u8; 6]>,
    pub last_ignored_ethertype: Option<u16>,
    pub last_dropped_dst_mac: Option<[u8; 6]>,
    pub last_dropped_ethertype: Option<u16>,
}

#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
struct PacketFrameMix {
    tcp_data_frames: u64,
    tcp_control_frames: u64,
    non_tcp_frames: u64,
}

impl PacketFrameMix {
    fn from_frame(frame: &[u8]) -> Self {
        match tcp_ipv4_frame_meta(frame) {
            Some(meta) if meta.has_payload() => Self {
                tcp_data_frames: 1,
                ..Default::default()
            },
            Some(_) => Self {
                tcp_control_frames: 1,
                ..Default::default()
            },
            None => Self {
                non_tcp_frames: 1,
                ..Default::default()
            },
        }
    }

    fn record_frame(&mut self, frame: &[u8]) {
        let frame_mix = Self::from_frame(frame);
        self.tcp_data_frames = self
            .tcp_data_frames
            .saturating_add(frame_mix.tcp_data_frames);
        self.tcp_control_frames = self
            .tcp_control_frames
            .saturating_add(frame_mix.tcp_control_frames);
        self.non_tcp_frames = self.non_tcp_frames.saturating_add(frame_mix.non_tcp_frames);
    }

    fn from_packet_refs(frames: &[GuestPacketRef<'_>]) -> Self {
        let mut mix = Self::default();
        for frame in frames {
            mix.record_frame(frame.data);
        }
        mix
    }

    fn from_frame_views(frames: &[PacketFrameView<'_>]) -> Self {
        let mut mix = Self::default();
        for frame in frames {
            mix.record_frame(frame.data);
        }
        mix
    }

    fn from_unflagged_frame_views(frames: &[PacketUnflaggedFrameView<'_>]) -> Self {
        let mut mix = Self::default();
        for frame in frames {
            mix.record_frame(frame.data);
        }
        mix
    }
}

impl PacketServiceStats {
    fn record_vm_poll_order_rebuild(&mut self, entries: usize) {
        self.vm_poll_order_rebuilds = self.vm_poll_order_rebuilds.saturating_add(1);
        self.vm_poll_order_entries = self.vm_poll_order_entries.saturating_add(entries as u64);
        self.vm_poll_order_max_entries = self.vm_poll_order_max_entries.max(entries as u64);
    }

    fn record_vm_tx_source_visit(
        &mut self,
        frames: usize,
        active_hints: bool,
        active_hint_mask_lanes: u64,
    ) {
        self.vm_tx_source_visits = self.vm_tx_source_visits.saturating_add(1);
        if frames > 0 {
            return;
        }
        self.vm_tx_zero_frame_source_visits = self.vm_tx_zero_frame_source_visits.saturating_add(1);
        if active_hints && active_hint_mask_lanes == 0 {
            self.vm_tx_zero_active_mask_source_visits =
                self.vm_tx_zero_active_mask_source_visits.saturating_add(1);
        }
    }

    fn record_vm_tx_fast_empty_source_skip(&mut self) {
        self.vm_tx_fast_empty_source_skips = self.vm_tx_fast_empty_source_skips.saturating_add(1);
    }

    fn record_vm_tx_retained_sweep(&mut self, rounds: usize) {
        if rounds == 0 {
            return;
        }
        self.vm_tx_retained_sweep_rounds = self
            .vm_tx_retained_sweep_rounds
            .saturating_add(rounds as u64);
        self.vm_tx_retained_sweep_max_rounds =
            self.vm_tx_retained_sweep_max_rounds.max(rounds as u64);
        if rounds > 1 {
            self.vm_tx_retained_sweep_multi_round_passes = self
                .vm_tx_retained_sweep_multi_round_passes
                .saturating_add(1);
        }
    }

    fn record_vm_tx_source_pass(&mut self, nonempty_sources: usize) {
        if nonempty_sources == 0 {
            return;
        }
        self.vm_tx_nonempty_source_passes = self.vm_tx_nonempty_source_passes.saturating_add(1);
        self.vm_tx_nonempty_sources_per_pass = self
            .vm_tx_nonempty_sources_per_pass
            .saturating_add(nonempty_sources as u64);
        self.vm_tx_max_nonempty_sources_per_pass = self
            .vm_tx_max_nonempty_sources_per_pass
            .max(nonempty_sources as u64);
        if nonempty_sources == 1 {
            self.vm_tx_single_nonempty_source_passes =
                self.vm_tx_single_nonempty_source_passes.saturating_add(1);
        } else {
            self.vm_tx_multi_nonempty_source_passes =
                self.vm_tx_multi_nonempty_source_passes.saturating_add(1);
        }
    }

    fn record_vm_tx_drain_burst(&mut self, frames: usize) {
        match frames {
            0 => {}
            1 => self.vm_tx_drain_burst_1 = self.vm_tx_drain_burst_1.saturating_add(1),
            2..=3 => {
                self.vm_tx_drain_burst_2_3 = self.vm_tx_drain_burst_2_3.saturating_add(1);
            }
            4..=7 => {
                self.vm_tx_drain_burst_4_7 = self.vm_tx_drain_burst_4_7.saturating_add(1);
            }
            8..=15 => {
                self.vm_tx_drain_burst_8_15 = self.vm_tx_drain_burst_8_15.saturating_add(1);
            }
            _ => {
                self.vm_tx_drain_burst_16_plus = self.vm_tx_drain_burst_16_plus.saturating_add(1);
            }
        }
    }

    fn record_local_target_batch_burst(&mut self, frames: usize) {
        match frames {
            0 => {}
            1 => self.local_target_batch_1 = self.local_target_batch_1.saturating_add(1),
            2..=3 => {
                self.local_target_batch_2_3 = self.local_target_batch_2_3.saturating_add(1);
            }
            4..=7 => {
                self.local_target_batch_4_7 = self.local_target_batch_4_7.saturating_add(1);
            }
            8..=15 => {
                self.local_target_batch_8_15 = self.local_target_batch_8_15.saturating_add(1);
            }
            _ => {
                self.local_target_batch_16_plus = self.local_target_batch_16_plus.saturating_add(1);
            }
        }
    }

    fn record_rx_batch_burst(&mut self, frames: usize) {
        match frames {
            0 => {}
            1 => self.rx_batch_1 = self.rx_batch_1.saturating_add(1),
            2..=3 => self.rx_batch_2_3 = self.rx_batch_2_3.saturating_add(1),
            4..=7 => self.rx_batch_4_7 = self.rx_batch_4_7.saturating_add(1),
            8..=15 => self.rx_batch_8_15 = self.rx_batch_8_15.saturating_add(1),
            _ => self.rx_batch_16_plus = self.rx_batch_16_plus.saturating_add(1),
        }
    }

    fn record_vm_tx_active_mask_width(&mut self, lanes: u64) {
        match lanes {
            0 => {}
            1 => self.vm_tx_active_mask_1 = self.vm_tx_active_mask_1.saturating_add(1),
            2..=3 => {
                self.vm_tx_active_mask_2_3 = self.vm_tx_active_mask_2_3.saturating_add(1);
            }
            4..=7 => {
                self.vm_tx_active_mask_4_7 = self.vm_tx_active_mask_4_7.saturating_add(1);
            }
            _ => {
                self.vm_tx_active_mask_8_plus = self.vm_tx_active_mask_8_plus.saturating_add(1);
            }
        }
    }

    fn record_rx_backend_lock_acquire(&mut self) {
        self.rx_backend_lock_acquires = self.rx_backend_lock_acquires.saturating_add(1);
    }

    fn record_rx_backend_lock_delivery(&mut self, delivered_frames: usize) {
        if delivered_frames == 0 {
            self.rx_backend_lock_zero_delivery =
                self.rx_backend_lock_zero_delivery.saturating_add(1);
        }
    }

    fn record_rx_backend_lane_flush(&mut self) {
        self.rx_backend_lock_lane_flushes = self.rx_backend_lock_lane_flushes.saturating_add(1);
    }

    fn record_vm_tx_handoff_shape(&mut self, stats: &PacketTxDrainStats) {
        self.record_vm_tx_active_mask_width(stats.active_hint_mask_lanes);
        self.vm_tx_lane_occupancy_1 = self
            .vm_tx_lane_occupancy_1
            .saturating_add(stats.lane_occupancy_1);
        self.vm_tx_lane_occupancy_2_3 = self
            .vm_tx_lane_occupancy_2_3
            .saturating_add(stats.lane_occupancy_2_3);
        self.vm_tx_lane_occupancy_4_7 = self
            .vm_tx_lane_occupancy_4_7
            .saturating_add(stats.lane_occupancy_4_7);
        self.vm_tx_lane_occupancy_8_15 = self
            .vm_tx_lane_occupancy_8_15
            .saturating_add(stats.lane_occupancy_8_15);
        self.vm_tx_lane_occupancy_16_plus = self
            .vm_tx_lane_occupancy_16_plus
            .saturating_add(stats.lane_occupancy_16_plus);
        self.vm_tx_retained_buf_frames = self
            .vm_tx_retained_buf_frames
            .saturating_add(stats.retained_tx_buf_frames);
        self.vm_tx_ring_buf_frames = self
            .vm_tx_ring_buf_frames
            .saturating_add(stats.ring_tx_buf_frames);
        self.vm_tx_host_released_retained_frames = self
            .vm_tx_host_released_retained_frames
            .saturating_add(stats.host_released_retained_tx_frames);
        self.vm_tx_retained_tail_early_commit_calls = self
            .vm_tx_retained_tail_early_commit_calls
            .saturating_add(stats.retained_tail_early_commit_calls);
        self.vm_tx_retained_tail_early_commit_lanes = self
            .vm_tx_retained_tail_early_commit_lanes
            .saturating_add(stats.retained_tail_early_commit_lanes);
        self.vm_tx_retained_tail_early_commit_frames = self
            .vm_tx_retained_tail_early_commit_frames
            .saturating_add(stats.retained_tail_early_commit_frames);
        self.vm_tx_retained_lease_blocked_ring_frames = self
            .vm_tx_retained_lease_blocked_ring_frames
            .saturating_add(stats.retained_lease_blocked_ring_frames);
        self.vm_tx_active_hint_cleared_lanes = self
            .vm_tx_active_hint_cleared_lanes
            .saturating_add(stats.active_hint_cleared_lanes);
        self.vm_tx_active_hint_reactivated_lanes = self
            .vm_tx_active_hint_reactivated_lanes
            .saturating_add(stats.active_hint_reactivated_lanes);
        if stats.staged_handoff_frames > 0 {
            self.vm_tx_staged_handoff_calls = self.vm_tx_staged_handoff_calls.saturating_add(1);
        }
        self.vm_tx_staged_handoff_frames = self
            .vm_tx_staged_handoff_frames
            .saturating_add(stats.staged_handoff_frames);
        self.vm_tx_staged_retained_ref_frames = self
            .vm_tx_staged_retained_ref_frames
            .saturating_add(stats.staged_retained_ref_frames);
        self.vm_tx_staged_leased_ring_frames = self
            .vm_tx_staged_leased_ring_frames
            .saturating_add(stats.staged_leased_ring_frames);
        self.vm_tx_staged_owned_ring_frames = self
            .vm_tx_staged_owned_ring_frames
            .saturating_add(stats.staged_owned_ring_frames);
        self.vm_tx_staged_owned_inline_frames = self
            .vm_tx_staged_owned_inline_frames
            .saturating_add(stats.staged_owned_inline_frames);
        self.vm_tx_staged_owned_heap_frames = self
            .vm_tx_staged_owned_heap_frames
            .saturating_add(stats.staged_owned_heap_frames);
        self.vm_tx_callback_calls = self
            .vm_tx_callback_calls
            .saturating_add(stats.callback_calls);
        self.vm_tx_callback_full_flushes = self
            .vm_tx_callback_full_flushes
            .saturating_add(stats.callback_full_flushes);
        self.vm_tx_callback_frames = self
            .vm_tx_callback_frames
            .saturating_add(stats.callback_frames);
        self.vm_tx_callback_max_frames = self
            .vm_tx_callback_max_frames
            .max(stats.callback_max_frames);
        self.vm_tx_tail_commit_calls = self
            .vm_tx_tail_commit_calls
            .saturating_add(stats.tail_commit_calls);
        self.vm_tx_tail_commit_lanes = self
            .vm_tx_tail_commit_lanes
            .saturating_add(stats.tail_commit_lanes);
    }

    fn record_vm_tx_callback_mix(&mut self, frames: &[GuestPacketRef<'_>]) {
        if frames.is_empty() {
            return;
        }
        let mix = PacketFrameMix::from_packet_refs(frames);
        self.record_vm_tx_callback_mix_summary(mix);
    }

    fn record_vm_tx_callback_mix_summary(&mut self, mix: PacketFrameMix) {
        self.vm_tx_callback_tcp_data_frames = self
            .vm_tx_callback_tcp_data_frames
            .saturating_add(mix.tcp_data_frames);
        self.vm_tx_callback_tcp_control_frames = self
            .vm_tx_callback_tcp_control_frames
            .saturating_add(mix.tcp_control_frames);
        self.vm_tx_callback_non_tcp_frames = self
            .vm_tx_callback_non_tcp_frames
            .saturating_add(mix.non_tcp_frames);
        if mix.tcp_data_frames > 0 {
            self.vm_tx_callback_tcp_data_batches =
                self.vm_tx_callback_tcp_data_batches.saturating_add(1);
        }
        self.vm_tx_callback_tcp_data_max_frames = self
            .vm_tx_callback_tcp_data_max_frames
            .max(mix.tcp_data_frames);
    }

    fn record_local_target_batch_flush(
        &mut self,
        frames: usize,
        full_flush: bool,
        mix: Option<PacketFrameMix>,
    ) {
        if frames == 0 {
            return;
        }
        self.local_target_batch_flushes = self.local_target_batch_flushes.saturating_add(1);
        if full_flush {
            self.local_target_batch_full_flushes =
                self.local_target_batch_full_flushes.saturating_add(1);
        }
        self.local_target_batch_frames =
            self.local_target_batch_frames.saturating_add(frames as u64);
        self.local_target_batch_max_frames = self.local_target_batch_max_frames.max(frames as u64);
        self.record_local_target_batch_burst(frames);
        if let Some(mix) = mix {
            self.local_target_batch_tcp_data_frames = self
                .local_target_batch_tcp_data_frames
                .saturating_add(mix.tcp_data_frames);
            self.local_target_batch_tcp_control_frames = self
                .local_target_batch_tcp_control_frames
                .saturating_add(mix.tcp_control_frames);
            self.local_target_batch_non_tcp_frames = self
                .local_target_batch_non_tcp_frames
                .saturating_add(mix.non_tcp_frames);
            if mix.tcp_data_frames > 0 {
                self.local_target_batch_tcp_data_batches =
                    self.local_target_batch_tcp_data_batches.saturating_add(1);
            }
            self.local_target_batch_tcp_data_max_frames = self
                .local_target_batch_tcp_data_max_frames
                .max(mix.tcp_data_frames);
        }
    }

    fn record_local_target_direct_lane_batch(
        &mut self,
        frames: usize,
        reason: DirectLaneFlushReason,
    ) {
        if frames == 0 {
            return;
        }
        self.local_target_direct_lane_batch_flushes = self
            .local_target_direct_lane_batch_flushes
            .saturating_add(1);
        self.local_target_direct_lane_batch_frames = self
            .local_target_direct_lane_batch_frames
            .saturating_add(frames as u64);
        match reason {
            DirectLaneFlushReason::End => {
                self.local_target_direct_lane_batch_end_flushes = self
                    .local_target_direct_lane_batch_end_flushes
                    .saturating_add(1);
                self.local_target_direct_lane_batch_end_frames = self
                    .local_target_direct_lane_batch_end_frames
                    .saturating_add(frames as u64);
            }
            DirectLaneFlushReason::Fallback => {
                self.local_target_direct_lane_batch_fallback_flushes = self
                    .local_target_direct_lane_batch_fallback_flushes
                    .saturating_add(1);
                self.local_target_direct_lane_batch_fallback_frames = self
                    .local_target_direct_lane_batch_fallback_frames
                    .saturating_add(frames as u64);
            }
            DirectLaneFlushReason::Broadcast => {
                self.local_target_direct_lane_batch_broadcast_flushes = self
                    .local_target_direct_lane_batch_broadcast_flushes
                    .saturating_add(1);
                self.local_target_direct_lane_batch_broadcast_frames = self
                    .local_target_direct_lane_batch_broadcast_frames
                    .saturating_add(frames as u64);
            }
        }
    }

    fn record_local_target_direct_lane_full_flush(&mut self, frames: usize) {
        if frames == 0 {
            return;
        }
        self.local_target_direct_lane_batch_lane_full_flushes = self
            .local_target_direct_lane_batch_lane_full_flushes
            .saturating_add(1);
        self.local_target_direct_lane_batch_lane_full_frames = self
            .local_target_direct_lane_batch_lane_full_frames
            .saturating_add(frames as u64);
    }
}

struct PacketVm {
    config: VmNetConfig,
    backend: NetBackendHandle,
    control: Option<Arc<ControlPlane>>,
    tx_activity_addr: Option<usize>,
    lane_count: usize,
    active_lane_mask: u64,
    pending_lane_mask: u64,
    halted_lane_mask: u64,
    next_tx_active_lane: usize,
    flow_table: [u8; PACKET_FLOW_BUCKETS],
    rx_flow_hint_cache: [PacketFlowHintCacheEntry; PACKET_FLOW_BUCKETS],
    rx_flow_lanes: HashMap<u64, u8>,
    rx_flow_order: VecDeque<u64>,
    next_rx_flow_lane: usize,
}

#[derive(Debug, Clone, Copy, Default)]
struct PacketFlowHintCacheEntry {
    flow_hash: u64,
    lane: u8,
    valid: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PacketProgressRequest {
    pub vm_id: VmId,
    pub source_mask: u64,
    pub inline_published_mask: u64,
    pub lane: Option<usize>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PacketWakeRequest {
    pub vm_id: VmId,
    pub lane: Option<usize>,
    pub preferred_vcpu: Option<usize>,
}

struct PendingLocalRx {
    target_vm: VmId,
    lane: usize,
    frame: GuestPacketFrame,
    count_borrowed_local: bool,
    release: Option<RetainedLocalRelease>,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
struct PendingProgress {
    source_mask: u64,
    inline_published_mask: u64,
}

#[derive(Clone, Copy, Default)]
struct RxDeliveryOutcome {
    lane: usize,
    result: PacketRxBatchStats,
    has_rx_interest: bool,
    wake_snapshot_valid: Option<bool>,
    fast_wake_suppression: Option<FastWakeSuppression>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum LocalRxAttempt {
    Delivered,
    Full,
    Dropped,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum DirectLaneFlushReason {
    End,
    Fallback,
    Broadcast,
}

#[derive(Clone, Copy)]
struct RxLaneSet {
    lanes: [usize; PACKET_LANE_INLINE_CAP],
    len: usize,
}

impl RxLaneSet {
    fn new() -> Self {
        Self {
            lanes: [0; PACKET_LANE_INLINE_CAP],
            len: 0,
        }
    }

    fn one(lane: usize) -> Self {
        let mut set = Self::new();
        set.push(lane);
        set
    }

    fn push(&mut self, lane: usize) {
        if self.len < self.lanes.len() {
            self.lanes[self.len] = lane;
            self.len += 1;
        }
    }

    fn iter(&self) -> impl Iterator<Item = usize> + '_ {
        self.lanes[..self.len].iter().copied()
    }
}

#[derive(Clone, Copy)]
struct PacketFrameView<'a> {
    data: &'a [u8],
    rx_flags: u16,
    flow_hash_hint: Option<u64>,
}

#[derive(Clone, Copy)]
struct PacketUnflaggedFrameView<'a> {
    data: &'a [u8],
    flow_hash_hint: Option<u64>,
}

const LOCAL_RX_CHECKSUM_UNNECESSARY_FLAGS: u16 =
    NET_PACKET_FLAG_RX_IP_CSUM_UNNECESSARY | NET_PACKET_FLAG_RX_TCP_CSUM_UNNECESSARY;

#[derive(Clone, Copy)]
struct InlineFrameBatch<'a> {
    frames: [&'a [u8]; PACKET_RX_SLICE_BATCH_INLINE_CAP],
    len: usize,
}

impl<'a> InlineFrameBatch<'a> {
    fn new() -> Self {
        Self {
            frames: [&[]; PACKET_RX_SLICE_BATCH_INLINE_CAP],
            len: 0,
        }
    }

    fn push(&mut self, frame: &'a [u8]) -> bool {
        if self.len >= self.frames.len() {
            return false;
        }
        self.frames[self.len] = frame;
        self.len += 1;
        true
    }

    fn as_slice(&self) -> &[&'a [u8]] {
        &self.frames[..self.len]
    }

    fn clear(&mut self) {
        self.len = 0;
    }
}

#[derive(Clone, Copy)]
struct InlineFrameViewBatch<'a> {
    frames: [PacketFrameView<'a>; PACKET_FRAME_VIEW_BATCH_INLINE_CAP],
    len: usize,
}

impl<'a> InlineFrameViewBatch<'a> {
    fn new() -> Self {
        Self {
            frames: [PacketFrameView {
                data: &[],
                rx_flags: 0,
                flow_hash_hint: None,
            }; PACKET_FRAME_VIEW_BATCH_INLINE_CAP],
            len: 0,
        }
    }

    fn push(&mut self, frame: PacketFrameView<'a>) -> bool {
        if self.len >= self.frames.len() {
            return false;
        }
        self.frames[self.len] = frame;
        self.len += 1;
        true
    }

    fn as_slice(&self) -> &[PacketFrameView<'a>] {
        &self.frames[..self.len]
    }

    fn is_empty(&self) -> bool {
        self.len == 0
    }

    fn clear(&mut self) {
        self.len = 0;
    }
}

#[derive(Clone, Copy)]
struct InlineUnflaggedFrameViewBatch<'a> {
    frames: [PacketUnflaggedFrameView<'a>; PACKET_FRAME_VIEW_BATCH_INLINE_CAP],
    len: usize,
}

impl<'a> InlineUnflaggedFrameViewBatch<'a> {
    fn new() -> Self {
        Self {
            frames: [PacketUnflaggedFrameView {
                data: &[],
                flow_hash_hint: None,
            }; PACKET_FRAME_VIEW_BATCH_INLINE_CAP],
            len: 0,
        }
    }

    fn push(&mut self, frame: PacketUnflaggedFrameView<'a>) -> bool {
        if self.len >= self.frames.len() {
            return false;
        }
        self.frames[self.len] = frame;
        self.len += 1;
        true
    }

    fn as_slice(&self) -> &[PacketUnflaggedFrameView<'a>] {
        &self.frames[..self.len]
    }

    fn clear(&mut self) {
        self.len = 0;
    }
}

#[derive(Clone, Copy)]
struct InlinePacketRefBatch<'a> {
    frames: [GuestPacketRef<'a>; PACKET_FRAME_VIEW_BATCH_INLINE_CAP],
    len: usize,
}

impl<'a> InlinePacketRefBatch<'a> {
    fn new() -> Self {
        Self {
            frames: [GuestPacketRef {
                data: &[],
                flags: 0,
                queue_id: 0,
                flow_hash_hint: None,
                dst_ipv4_hint: None,
            }; PACKET_FRAME_VIEW_BATCH_INLINE_CAP],
            len: 0,
        }
    }

    fn push(&mut self, frame: GuestPacketRef<'a>) -> bool {
        if self.len >= self.frames.len() {
            return false;
        }
        self.frames[self.len] = frame;
        self.len += 1;
        true
    }

    fn as_slice(&self) -> &[GuestPacketRef<'a>] {
        &self.frames[..self.len]
    }

    fn clear(&mut self) {
        self.len = 0;
    }
}

struct InlineLaneFrameBatches<'a> {
    batches: [InlineFrameViewBatch<'a>; PACKET_LANE_INLINE_CAP],
    lane_count: usize,
}

impl<'a> InlineLaneFrameBatches<'a> {
    fn new(lane_count: usize) -> Self {
        Self {
            batches: [InlineFrameViewBatch::new(); PACKET_LANE_INLINE_CAP],
            lane_count: lane_count.min(PACKET_LANE_INLINE_CAP),
        }
    }

    fn push(&mut self, lane: usize, frame: PacketFrameView<'a>) -> bool {
        lane < self.lane_count && self.batches[lane].push(frame)
    }

    fn batch(&self, lane: usize) -> &[PacketFrameView<'a>] {
        self.batches[lane].as_slice()
    }

    fn clear_lane(&mut self, lane: usize) {
        self.batches[lane].clear();
    }
}

struct InlineLaneSliceBatches<'a> {
    batches: [MaybeUninit<InlineFrameBatch<'a>>; PACKET_LANE_INLINE_CAP],
    initialized_mask: u64,
    active_lanes: [usize; PACKET_LANE_INLINE_CAP],
    active_len: usize,
    lane_count: usize,
}

impl<'a> InlineLaneSliceBatches<'a> {
    fn new(lane_count: usize) -> Self {
        Self {
            batches: [const { MaybeUninit::uninit() }; PACKET_LANE_INLINE_CAP],
            initialized_mask: 0,
            active_lanes: [0; PACKET_LANE_INLINE_CAP],
            active_len: 0,
            lane_count: lane_count.min(PACKET_LANE_INLINE_CAP),
        }
    }

    fn push(&mut self, lane: usize, frame: &'a [u8]) -> bool {
        self.batch_mut(lane).is_some_and(|batch| batch.push(frame))
    }

    fn batch(&self, lane: usize) -> &[&'a [u8]] {
        if lane >= self.lane_count || !self.lane_initialized(lane) {
            return &[];
        }
        unsafe { self.batches[lane].assume_init_ref().as_slice() }
    }

    fn clear_lane(&mut self, lane: usize) {
        if lane < self.lane_count && self.lane_initialized(lane) {
            unsafe {
                self.batches[lane].assume_init_mut().clear();
            }
        }
    }

    fn active_lanes(&self) -> impl Iterator<Item = usize> + '_ {
        self.active_lanes[..self.active_len].iter().copied()
    }

    fn lane_count(&self) -> usize {
        self.lane_count
    }

    fn lane_initialized(&self, lane: usize) -> bool {
        (self.initialized_mask & (1u64 << lane)) != 0
    }

    fn batch_mut(&mut self, lane: usize) -> Option<&mut InlineFrameBatch<'a>> {
        if lane >= self.lane_count {
            return None;
        }
        if !self.lane_initialized(lane) {
            self.batches[lane].write(InlineFrameBatch::new());
            self.initialized_mask |= 1u64 << lane;
            self.active_lanes[self.active_len] = lane;
            self.active_len += 1;
        }
        Some(unsafe { self.batches[lane].assume_init_mut() })
    }
}

impl<'a> Drop for InlineLaneSliceBatches<'a> {
    fn drop(&mut self) {
        for idx in 0..self.active_len {
            let lane = self.active_lanes[idx];
            unsafe {
                self.batches[lane].assume_init_drop();
            }
        }
    }
}

#[derive(Clone, Copy)]
struct InlineLaneSet {
    lanes: [Option<usize>; PACKET_LANE_INLINE_CAP],
    len: usize,
}

impl InlineLaneSet {
    fn new() -> Self {
        Self {
            lanes: [None; PACKET_LANE_INLINE_CAP],
            len: 0,
        }
    }

    fn push_unique(&mut self, lane: Option<usize>) {
        if self.lanes[..self.len].contains(&lane) || self.len >= self.lanes.len() {
            return;
        }
        self.lanes[self.len] = lane;
        self.len += 1;
    }

    fn iter(&self) -> impl Iterator<Item = Option<usize>> + '_ {
        self.lanes[..self.len].iter().copied()
    }
}

#[derive(Clone, Copy)]
struct InlineVmSet {
    vms: [VmId; PACKET_VM_INLINE_CAP],
    len: usize,
    overflowed: bool,
}

impl InlineVmSet {
    fn new() -> Self {
        Self {
            vms: [0; PACKET_VM_INLINE_CAP],
            len: 0,
            overflowed: false,
        }
    }

    fn push_unique(&mut self, vm_id: VmId) {
        if self.vms[..self.len].contains(&vm_id) {
            return;
        }
        if self.len >= self.vms.len() {
            self.overflowed = true;
            return;
        }
        self.vms[self.len] = vm_id;
        self.len += 1;
    }

    fn iter(&self) -> impl Iterator<Item = VmId> + '_ {
        self.vms[..self.len].iter().copied()
    }
}

#[derive(Debug, Clone, Copy)]
struct RetainedLocalLease {
    source_vm: VmId,
    lease: GuestPacketLease,
}

#[derive(Debug, Clone, Copy)]
struct RetainedLocalRelease {
    source_vm: VmId,
    release: PacketTxHostRelease,
}

#[derive(Clone, Copy)]
struct RetainedLocalFrameView<'a> {
    data: &'a [u8],
    flow_hash_hint: Option<u64>,
    release: Option<RetainedLocalRelease>,
}

#[derive(Clone, Copy)]
struct InlineRetainedLocalFrameBatch<'a> {
    frames: [RetainedLocalFrameView<'a>; PACKET_RX_SLICE_BATCH_INLINE_CAP],
    len: usize,
}

impl<'a> InlineRetainedLocalFrameBatch<'a> {
    fn new() -> Self {
        Self {
            frames: [RetainedLocalFrameView {
                data: &[],
                flow_hash_hint: None,
                release: None,
            }; PACKET_RX_SLICE_BATCH_INLINE_CAP],
            len: 0,
        }
    }

    fn push(&mut self, frame: RetainedLocalFrameView<'a>) -> bool {
        if self.len >= self.frames.len() {
            return false;
        }
        self.frames[self.len] = frame;
        self.len += 1;
        true
    }

    fn as_slice(&self) -> &[RetainedLocalFrameView<'a>] {
        &self.frames[..self.len]
    }
}

struct InlineRetainedLaneBatchEntry<'a> {
    lane: usize,
    batch: InlineRetainedLocalFrameBatch<'a>,
}

struct InlineLaneRetainedLocalBatches<'a> {
    entries:
        [MaybeUninit<InlineRetainedLaneBatchEntry<'a>>; PACKET_RETAINED_DIRECT_LANE_INLINE_CAP],
    len: usize,
    lane_count: usize,
}

impl<'a> InlineLaneRetainedLocalBatches<'a> {
    fn new(lane_count: usize) -> Self {
        Self {
            entries: [const { MaybeUninit::uninit() }; PACKET_RETAINED_DIRECT_LANE_INLINE_CAP],
            len: 0,
            lane_count: lane_count.min(PACKET_LANE_INLINE_CAP),
        }
    }

    fn push(&mut self, lane: usize, frame: RetainedLocalFrameView<'a>) -> bool {
        self.batch_mut(lane).is_some_and(|batch| batch.push(frame))
    }

    fn batch(&self, lane: usize) -> &[RetainedLocalFrameView<'a>] {
        self.find_index(lane)
            .map(|index| self.batch_at(index))
            .unwrap_or(&[])
    }

    fn clear(&mut self) {
        for index in 0..self.len {
            unsafe {
                self.entries[index].assume_init_drop();
            }
        }
        self.len = 0;
    }

    fn lane_count(&self) -> usize {
        self.lane_count
    }

    fn len(&self) -> usize {
        self.len
    }

    fn lane_at(&self, index: usize) -> usize {
        unsafe { self.entries[index].assume_init_ref().lane }
    }

    fn batch_at(&self, index: usize) -> &[RetainedLocalFrameView<'a>] {
        unsafe { self.entries[index].assume_init_ref().batch.as_slice() }
    }

    fn find_index(&self, lane: usize) -> Option<usize> {
        (0..self.len).find(|index| self.lane_at(*index) == lane)
    }

    fn batch_mut(&mut self, lane: usize) -> Option<&mut InlineRetainedLocalFrameBatch<'a>> {
        if lane >= self.lane_count {
            return None;
        }
        if let Some(index) = self.find_index(lane) {
            return Some(unsafe { &mut self.entries[index].assume_init_mut().batch });
        }
        if self.len >= self.entries.len() {
            return None;
        }
        let index = self.len;
        self.entries[index].write(InlineRetainedLaneBatchEntry {
            lane,
            batch: InlineRetainedLocalFrameBatch::new(),
        });
        self.len += 1;
        Some(unsafe { &mut self.entries[index].assume_init_mut().batch })
    }
}

impl<'a> Drop for InlineLaneRetainedLocalBatches<'a> {
    fn drop(&mut self) {
        self.clear();
    }
}

#[derive(Clone)]
struct ActiveTxSourceSnapshot {
    vm_id: VmId,
    backend: NetBackendHandle,
    lane_count: usize,
    active_mask: u64,
    start_lane: usize,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum TargetBatchPush {
    Queued,
    BatchFull(usize),
    TargetsFull,
}

struct InlineTargetBatches<'a> {
    targets: [VmId; PACKET_TARGET_INLINE_CAP],
    batches: [InlineFrameBatch<'a>; PACKET_TARGET_INLINE_CAP],
    len: usize,
}

impl<'a> InlineTargetBatches<'a> {
    fn new() -> Self {
        Self {
            targets: [0; PACKET_TARGET_INLINE_CAP],
            batches: [InlineFrameBatch::new(); PACKET_TARGET_INLINE_CAP],
            len: 0,
        }
    }

    fn push(&mut self, target: VmId, frame: &'a [u8]) -> TargetBatchPush {
        if let Some(index) = self.targets[..self.len]
            .iter()
            .position(|existing| *existing == target)
        {
            return if self.batches[index].push(frame) {
                TargetBatchPush::Queued
            } else {
                TargetBatchPush::BatchFull(index)
            };
        }

        if self.len >= self.targets.len() {
            return TargetBatchPush::TargetsFull;
        }

        let index = self.len;
        self.targets[index] = target;
        self.batches[index].push(frame);
        self.len += 1;
        TargetBatchPush::Queued
    }

    fn len(&self) -> usize {
        self.len
    }

    fn target(&self, index: usize) -> VmId {
        self.targets[index]
    }

    fn batch(&self, index: usize) -> &[&'a [u8]] {
        self.batches[index].as_slice()
    }

    fn clear_batch(&mut self, index: usize) {
        self.batches[index].clear();
    }
}

struct InlineTargetViewBatches<'a> {
    targets: [VmId; PACKET_TARGET_INLINE_CAP],
    batches: [InlineFrameViewBatch<'a>; PACKET_TARGET_INLINE_CAP],
    len: usize,
}

impl<'a> InlineTargetViewBatches<'a> {
    fn new() -> Self {
        Self {
            targets: [0; PACKET_TARGET_INLINE_CAP],
            batches: [InlineFrameViewBatch::new(); PACKET_TARGET_INLINE_CAP],
            len: 0,
        }
    }

    fn push(&mut self, target: VmId, frame: PacketFrameView<'a>) -> TargetBatchPush {
        if let Some(index) = self.targets[..self.len]
            .iter()
            .position(|existing| *existing == target)
        {
            return if self.batches[index].push(frame) {
                TargetBatchPush::Queued
            } else {
                TargetBatchPush::BatchFull(index)
            };
        }

        if self.len >= self.targets.len() {
            return TargetBatchPush::TargetsFull;
        }

        let index = self.len;
        self.targets[index] = target;
        self.batches[index].push(frame);
        self.len += 1;
        TargetBatchPush::Queued
    }

    fn len(&self) -> usize {
        self.len
    }

    fn target(&self, index: usize) -> VmId {
        self.targets[index]
    }

    fn batch(&self, index: usize) -> &[PacketFrameView<'a>] {
        self.batches[index].as_slice()
    }

    fn clear_batch(&mut self, index: usize) {
        self.batches[index].clear();
    }
}

struct InlineTargetUnflaggedViewBatches<'a> {
    targets: [VmId; PACKET_TARGET_INLINE_CAP],
    batches: [InlineUnflaggedFrameViewBatch<'a>; PACKET_TARGET_INLINE_CAP],
    len: usize,
}

impl<'a> InlineTargetUnflaggedViewBatches<'a> {
    fn new() -> Self {
        Self {
            targets: [0; PACKET_TARGET_INLINE_CAP],
            batches: [InlineUnflaggedFrameViewBatch::new(); PACKET_TARGET_INLINE_CAP],
            len: 0,
        }
    }

    fn push(&mut self, target: VmId, frame: PacketUnflaggedFrameView<'a>) -> TargetBatchPush {
        if let Some(index) = self.targets[..self.len]
            .iter()
            .position(|existing| *existing == target)
        {
            return if self.batches[index].push(frame) {
                TargetBatchPush::Queued
            } else {
                TargetBatchPush::BatchFull(index)
            };
        }

        if self.len >= self.targets.len() {
            return TargetBatchPush::TargetsFull;
        }

        let index = self.len;
        self.targets[index] = target;
        self.batches[index].push(frame);
        self.len += 1;
        TargetBatchPush::Queued
    }

    fn len(&self) -> usize {
        self.len
    }

    fn target(&self, index: usize) -> VmId {
        self.targets[index]
    }

    fn batch(&self, index: usize) -> &[PacketUnflaggedFrameView<'a>] {
        self.batches[index].as_slice()
    }

    fn clear_batch(&mut self, index: usize) {
        self.batches[index].clear();
    }
}

struct InlineDirectRetainedTargetLaneBatches<'a> {
    targets: [VmId; PACKET_DIRECT_TARGET_INLINE_CAP],
    backends: [Option<NetBackendHandle>; PACKET_DIRECT_TARGET_INLINE_CAP],
    batches: [MaybeUninit<InlineLaneRetainedLocalBatches<'a>>; PACKET_DIRECT_TARGET_INLINE_CAP],
    frame_counts: [usize; PACKET_DIRECT_TARGET_INLINE_CAP],
    mixes: [PacketFrameMix; PACKET_DIRECT_TARGET_INLINE_CAP],
    len: usize,
}

impl<'a> InlineDirectRetainedTargetLaneBatches<'a> {
    fn new() -> Self {
        Self {
            targets: [0; PACKET_DIRECT_TARGET_INLINE_CAP],
            backends: std::array::from_fn(|_| None),
            batches: [const { MaybeUninit::uninit() }; PACKET_DIRECT_TARGET_INLINE_CAP],
            frame_counts: [0; PACKET_DIRECT_TARGET_INLINE_CAP],
            mixes: [PacketFrameMix::default(); PACKET_DIRECT_TARGET_INLINE_CAP],
            len: 0,
        }
    }

    fn get_or_insert(
        &mut self,
        target: VmId,
        backend: NetBackendHandle,
        lane_count: usize,
    ) -> Option<usize> {
        if let Some(index) = self.targets[..self.len]
            .iter()
            .position(|existing| *existing == target)
        {
            return Some(index);
        }
        if self.len >= self.targets.len() {
            return None;
        }
        let index = self.len;
        self.targets[index] = target;
        self.backends[index] = Some(backend);
        self.batches[index].write(InlineLaneRetainedLocalBatches::new(lane_count));
        self.frame_counts[index] = 0;
        self.mixes[index] = PacketFrameMix::default();
        self.len += 1;
        Some(index)
    }

    fn len(&self) -> usize {
        self.len
    }

    fn target(&self, index: usize) -> VmId {
        self.targets[index]
    }

    fn backend(&self, index: usize) -> Option<&NetBackendHandle> {
        self.backends[index].as_ref()
    }

    fn batch(&self, index: usize) -> &InlineLaneRetainedLocalBatches<'a> {
        unsafe { self.batches[index].assume_init_ref() }
    }

    fn batch_mut(&mut self, index: usize) -> &mut InlineLaneRetainedLocalBatches<'a> {
        unsafe { self.batches[index].assume_init_mut() }
    }

    fn frame_count(&self, index: usize) -> usize {
        self.frame_counts[index]
    }

    fn mix(&self, index: usize) -> PacketFrameMix {
        self.mixes[index]
    }

    fn record_frame(&mut self, index: usize, frame: &[u8], frame_mix_counters: bool) {
        self.frame_counts[index] = self.frame_counts[index].saturating_add(1);
        if frame_mix_counters {
            self.mixes[index].record_frame(frame);
        }
    }

    fn clear(&mut self) {
        for index in 0..self.len {
            unsafe {
                self.batches[index].assume_init_drop();
            }
            self.backends[index] = None;
            self.frame_counts[index] = 0;
            self.mixes[index] = PacketFrameMix::default();
        }
        self.len = 0;
    }
}

impl<'a> Drop for InlineDirectRetainedTargetLaneBatches<'a> {
    fn drop(&mut self) {
        self.clear();
    }
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
struct PendingWake {
    reasons: u32,
    preferred_vcpu: Option<usize>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum WakeSuppression {
    Active,
    HaltedActive,
    Pending,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct FastWakeSuppression {
    wake_lane: Option<usize>,
    suppression: WakeSuppression,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
struct TcpFlowKey {
    src_ip: [u8; 4],
    dst_ip: [u8; 4],
    src_port: u16,
    dst_port: u16,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct TcpFrameMeta {
    flow: TcpFlowKey,
    flow_hash: u64,
    flags: u8,
    ack_number: u32,
    window_size: u16,
    payload_len: usize,
}

impl TcpFrameMeta {
    const TCP_FIN: u8 = 0x01;
    const TCP_SYN: u8 = 0x02;
    const TCP_RST: u8 = 0x04;
    const TCP_ACK: u8 = 0x10;

    fn has_ack(self) -> bool {
        self.flags & Self::TCP_ACK != 0
    }

    fn is_initial_syn(self) -> bool {
        self.flags & Self::TCP_SYN != 0 && !self.has_ack()
    }

    fn is_pure_ack(self) -> bool {
        self.payload_len == 0
            && self.has_ack()
            && self.flags & (Self::TCP_FIN | Self::TCP_SYN | Self::TCP_RST) == 0
    }

    fn has_payload(self) -> bool {
        self.payload_len > 0
    }

    fn covers_pure_ack(self, ack: TcpFrameMeta) -> bool {
        self.flow == ack.flow
            && self.has_ack()
            && ack.is_pure_ack()
            && self.ack_number == ack.ack_number
            && self.window_size == ack.window_size
    }

    fn supersedes_pure_ack(self, ack: TcpFrameMeta) -> bool {
        self.flow == ack.flow
            && self.has_ack()
            && ack.is_pure_ack()
            && self.ack_number == ack.ack_number
    }
}

pub struct PacketService {
    vms: HashMap<VmId, PacketVm>,
    ip_to_vm: HashMap<u32, VmId>,
    mac_to_vm: HashMap<[u8; 6], VmId>,
    external_tx: VecDeque<GuestPacketFrame>,
    external_tx_frame_pool: Vec<Vec<u8>>,
    local_rx_retry: VecDeque<PendingLocalRx>,
    local_rx_retry_frame_pool: Vec<Vec<u8>>,
    pending_wakes: HashMap<(VmId, Option<usize>), PendingWake>,
    pending_progress: HashMap<(VmId, Option<usize>), PendingProgress>,
    pending_active_rx_kicks: HashSet<(VmId, usize)>,
    pending_halted_rx_kicks: HashSet<(VmId, usize)>,
    active_rx_kicks_enabled: bool,
    halted_rx_kicks_enabled: bool,
    local_rx_checksum_unnecessary: bool,
    packet_tx_active_hints: bool,
    packet_rx_flow_state: bool,
    packet_local_ip_targets: bool,
    packet_frame_mix_counters: bool,
    retained_route_batch_active: bool,
    packet_service_timing: bool,
    vm_poll_order: Vec<VmId>,
    tx_vm_poll_cursor: usize,
    tx_lane_poll_cursor: usize,
    active_tx_sources: Vec<ActiveTxSourceSnapshot>,
    retained_lease_frames: Vec<GuestPacketLease>,
    retained_lease_releases: Vec<PacketTxHostRelease>,
    retained_local_frames: Vec<RetainedLocalLease>,
    retained_local_releases: Vec<RetainedLocalRelease>,
    stats: PacketServiceStats,
}

impl Default for PacketService {
    fn default() -> Self {
        Self {
            vms: HashMap::new(),
            ip_to_vm: HashMap::new(),
            mac_to_vm: HashMap::new(),
            external_tx: VecDeque::new(),
            external_tx_frame_pool: Vec::new(),
            local_rx_retry: VecDeque::new(),
            local_rx_retry_frame_pool: Vec::new(),
            pending_wakes: HashMap::new(),
            pending_progress: HashMap::new(),
            pending_active_rx_kicks: HashSet::new(),
            pending_halted_rx_kicks: HashSet::new(),
            active_rx_kicks_enabled: false,
            halted_rx_kicks_enabled: false,
            local_rx_checksum_unnecessary: DEFAULT_LOCAL_RX_CHECKSUM_UNNECESSARY,
            packet_tx_active_hints: DEFAULT_PACKET_TX_ACTIVE_HINTS,
            packet_rx_flow_state: DEFAULT_PACKET_RX_FLOW_STATE,
            packet_local_ip_targets: DEFAULT_PACKET_LOCAL_IP_TARGETS,
            packet_frame_mix_counters: DEFAULT_PACKET_FRAME_MIX_COUNTERS,
            retained_route_batch_active: false,
            packet_service_timing: false,
            vm_poll_order: Vec::new(),
            tx_vm_poll_cursor: 0,
            tx_lane_poll_cursor: 0,
            active_tx_sources: Vec::new(),
            retained_lease_frames: Vec::new(),
            retained_lease_releases: Vec::new(),
            retained_local_frames: Vec::new(),
            retained_local_releases: Vec::new(),
            stats: PacketServiceStats::default(),
        }
    }
}

impl PacketService {
    pub fn register_vm(
        &mut self,
        vm_id: VmId,
        config: VmNetConfig,
        backend: NetBackendHandle,
        _wake_callback: Option<NetWakeCallback>,
    ) -> Result<(), String> {
        self.register_vm_with_control(vm_id, config, backend, None)
    }

    pub fn register_vm_with_control(
        &mut self,
        vm_id: VmId,
        config: VmNetConfig,
        backend: NetBackendHandle,
        control: Option<Arc<ControlPlane>>,
    ) -> Result<(), String> {
        if config.mode != VmNetMode::Packet {
            return Ok(());
        }
        config.validate().map_err(|e| e.to_string())?;
        if let Some(owner) = self.ip_to_vm.get(&config.ipv4) {
            return Err(format!("IPv4 address already registered by VM {owner}"));
        }
        if let Some(owner) = self.mac_to_vm.get(&config.mac) {
            return Err(format!("MAC address already registered by VM {owner}"));
        }

        let tx_activity_addr = {
            let backend_guard = backend.lock().unwrap();
            backend_guard.packet_tx_activity_addr()
        };
        self.ip_to_vm.insert(config.ipv4, vm_id);
        self.mac_to_vm.insert(config.mac, vm_id);
        self.vms.insert(
            vm_id,
            PacketVm {
                config,
                backend,
                control,
                tx_activity_addr,
                lane_count: 1,
                active_lane_mask: 0,
                pending_lane_mask: 0,
                halted_lane_mask: 0,
                next_tx_active_lane: 0,
                flow_table: [0; PACKET_FLOW_BUCKETS],
                rx_flow_hint_cache: [PacketFlowHintCacheEntry::default(); PACKET_FLOW_BUCKETS],
                rx_flow_lanes: HashMap::new(),
                rx_flow_order: VecDeque::new(),
                next_rx_flow_lane: 0,
            },
        );
        self.vm_poll_order.push(vm_id);
        self.stats
            .record_vm_poll_order_rebuild(self.vm_poll_order.len());
        Ok(())
    }

    pub fn set_rx_kick_policy(&mut self, active_rx_kicks: bool, halted_rx_kicks: bool) {
        self.active_rx_kicks_enabled = active_rx_kicks;
        self.halted_rx_kicks_enabled = halted_rx_kicks;
        if !active_rx_kicks {
            self.pending_active_rx_kicks.clear();
        }
        if !halted_rx_kicks {
            self.pending_halted_rx_kicks.clear();
        }
    }

    pub fn set_local_rx_checksum_unnecessary(&mut self, enabled: bool) {
        self.local_rx_checksum_unnecessary = enabled;
    }

    pub fn set_packet_tx_active_hints(&mut self, enabled: bool) {
        self.packet_tx_active_hints = enabled;
    }

    pub fn set_packet_rx_flow_state(&mut self, enabled: bool) {
        self.packet_rx_flow_state = enabled;
        if !enabled {
            for vm in self.vms.values_mut() {
                Self::clear_rx_flow_state(vm);
            }
        }
    }

    pub fn set_packet_local_ip_targets(&mut self, enabled: bool) {
        self.packet_local_ip_targets = enabled;
    }

    pub fn set_packet_frame_mix_counters(&mut self, enabled: bool) {
        self.packet_frame_mix_counters = enabled;
    }

    pub fn set_packet_service_timing(&mut self, enabled: bool) {
        self.packet_service_timing = enabled;
    }

    pub fn packet_service_timing_enabled(&self) -> bool {
        self.packet_service_timing
    }

    fn timing_start(&self) -> Option<u64> {
        self.packet_service_timing.then(host_tsc_now)
    }

    fn record_timing(start: Option<u64>, calls: &mut u64, cycles: &mut u64) {
        if let Some(start) = start {
            *calls = calls.saturating_add(1);
            *cycles = cycles.saturating_add(host_tsc_now().wrapping_sub(start));
        }
    }

    fn record_source_drain_timing(&mut self, start: Option<u64>) {
        Self::record_timing(
            start,
            &mut self.stats.timing_source_drain_calls,
            &mut self.stats.timing_source_drain_cycles,
        );
    }

    fn record_route_timing(&mut self, start: Option<u64>) {
        Self::record_timing(
            start,
            &mut self.stats.timing_route_calls,
            &mut self.stats.timing_route_cycles,
        );
    }

    fn record_route_target_lookup_timing(&mut self, start: Option<u64>) {
        Self::record_timing(
            start,
            &mut self.stats.timing_route_target_lookup_calls,
            &mut self.stats.timing_route_target_lookup_cycles,
        );
    }

    fn record_route_rx_lane_select_timing(&mut self, start: Option<u64>) {
        Self::record_timing(
            start,
            &mut self.stats.timing_route_rx_lane_select_calls,
            &mut self.stats.timing_route_rx_lane_select_cycles,
        );
    }

    fn record_route_direct_queue_timing(&mut self, start: Option<u64>) {
        Self::record_timing(
            start,
            &mut self.stats.timing_route_direct_queue_calls,
            &mut self.stats.timing_route_direct_queue_cycles,
        );
    }

    fn record_route_direct_flush_timing(&mut self, start: Option<u64>) {
        Self::record_timing(
            start,
            &mut self.stats.timing_route_direct_flush_calls,
            &mut self.stats.timing_route_direct_flush_cycles,
        );
    }

    fn record_rx_flush_timing(&mut self, start: Option<u64>) {
        Self::record_timing(
            start,
            &mut self.stats.timing_rx_flush_calls,
            &mut self.stats.timing_rx_flush_cycles,
        );
    }

    fn record_release_timing(&mut self, start: Option<u64>) {
        Self::record_timing(
            start,
            &mut self.stats.timing_release_calls,
            &mut self.stats.timing_release_cycles,
        );
    }

    fn local_rx_flags(&self) -> u16 {
        if self.local_rx_checksum_unnecessary {
            LOCAL_RX_CHECKSUM_UNNECESSARY_FLAGS
        } else {
            0
        }
    }

    fn lane_mask_for_count(lane_count: usize) -> u64 {
        let lane_count = lane_count.clamp(1, 64);
        if lane_count == 64 {
            u64::MAX
        } else {
            (1u64 << lane_count) - 1
        }
    }

    fn take_next_active_lane(
        active_mask: &mut u64,
        lane_count: usize,
        start_lane: usize,
    ) -> Option<usize> {
        let lane_count = lane_count.clamp(1, 64);
        let lane_mask = Self::lane_mask_for_count(lane_count);
        let active = *active_mask & lane_mask;
        if active == 0 {
            *active_mask = 0;
            return None;
        }
        let start_lane = start_lane % lane_count;
        let lower_mask = if start_lane == 0 {
            0
        } else {
            (1u64 << start_lane) - 1
        };
        let upper = active & !lower_mask;
        let lane = if upper != 0 {
            upper.trailing_zeros() as usize
        } else {
            active.trailing_zeros() as usize
        };
        *active_mask &= !(1u64 << lane);
        Some(lane)
    }

    fn tx_lane_poll_slot_count(&self) -> usize {
        self.vm_poll_order
            .iter()
            .filter_map(|vm_id| self.vms.get(vm_id))
            .map(|vm| vm.lane_count.max(1))
            .sum()
    }

    fn packet_tx_activity_mask_fast(
        tx_activity_addr: Option<usize>,
        lane_count: usize,
    ) -> Option<u64> {
        let tx_activity_addr = tx_activity_addr?;
        if tx_activity_addr == 0 {
            return None;
        }
        let activity = tx_activity_addr as *const NetPacketTxActivity;
        let abi_version = unsafe { ptr::read_volatile(ptr::addr_of!((*activity).abi_version)) };
        if abi_version != NET_ABI_VERSION {
            return None;
        }
        let mask = unsafe {
            let mask_ptr = ptr::addr_of!((*activity).lane_mask) as *const AtomicU64;
            (*mask_ptr).load(Ordering::Acquire)
        };
        Some(mask & Self::lane_mask_for_count(lane_count))
    }

    fn collect_active_tx_source_snapshots(
        &mut self,
        start: usize,
        snapshots: &mut Vec<ActiveTxSourceSnapshot>,
    ) {
        snapshots.clear();
        let vm_count = self.vm_poll_order.len();
        if vm_count == 0 {
            return;
        }

        for offset in 0..vm_count {
            let idx = (start + offset) % vm_count;
            let Some(vm_id) = self.vm_poll_order.get(idx).copied() else {
                continue;
            };
            let Some(vm) = self.vms.get_mut(&vm_id) else {
                continue;
            };
            let lane_count = vm.lane_count.max(1).min(64);
            let Some(mut active_mask) =
                Self::packet_tx_activity_mask_fast(vm.tx_activity_addr, lane_count)
            else {
                continue;
            };
            active_mask &= Self::lane_mask_for_count(lane_count);
            if active_mask == 0 {
                continue;
            }

            snapshots.push(ActiveTxSourceSnapshot {
                vm_id,
                backend: vm.backend.clone(),
                lane_count,
                active_mask,
                start_lane: vm.next_tx_active_lane.min(lane_count.saturating_sub(1)),
            });
        }
    }

    pub fn unregister_vm(&mut self, vm_id: VmId) {
        self.flush_pending_retained_local_batch();
        if let Some(vm) = self.vms.remove(&vm_id) {
            self.ip_to_vm.remove(&vm.config.ipv4);
            self.mac_to_vm.remove(&vm.config.mac);
            self.vm_poll_order.retain(|entry| *entry != vm_id);
            if self.tx_vm_poll_cursor >= self.vm_poll_order.len() {
                self.tx_vm_poll_cursor = 0;
            }
            if self.tx_lane_poll_cursor >= self.tx_lane_poll_slot_count() {
                self.tx_lane_poll_cursor = 0;
            }
            self.stats
                .record_vm_poll_order_rebuild(self.vm_poll_order.len());
            let source_mac = vm.config.mac;
            let mut purged_frames = 0u64;
            let mut purged_bytes = 0u64;
            let queued = std::mem::take(&mut self.external_tx);
            for frame in queued {
                if ethernet_src(&frame.data) == Some(source_mac) {
                    purged_frames = purged_frames.saturating_add(1);
                    purged_bytes = purged_bytes.saturating_add(frame.data.len() as u64);
                    self.recycle_external_tx_frame(frame);
                } else {
                    self.external_tx.push_back(frame);
                }
            }
            self.stats.external_tx_purged_frames = self
                .stats
                .external_tx_purged_frames
                .saturating_add(purged_frames);
            self.stats.external_tx_purged_bytes = self
                .stats
                .external_tx_purged_bytes
                .saturating_add(purged_bytes);
        }
        self.pending_wakes
            .retain(|(pending_vm_id, _), _| *pending_vm_id != vm_id);
        self.pending_progress
            .retain(|(pending_vm_id, _), _| *pending_vm_id != vm_id);
        self.pending_active_rx_kicks
            .retain(|(pending_vm_id, _)| *pending_vm_id != vm_id);
        self.pending_halted_rx_kicks
            .retain(|(pending_vm_id, _)| *pending_vm_id != vm_id);
        let retry_before = self.local_rx_retry.len();
        let pending_retry = std::mem::take(&mut self.local_rx_retry);
        for pending in pending_retry {
            if pending.target_vm == vm_id {
                if let Some(release) = pending.release {
                    self.publish_retained_local_release_token(release);
                }
                self.recycle_local_rx_retry_frame(pending.frame);
            } else {
                self.local_rx_retry.push_back(pending);
            }
        }
        let purged_retry = retry_before.saturating_sub(self.local_rx_retry.len());
        self.stats.local_rx_retry_purged_frames = self
            .stats
            .local_rx_retry_purged_frames
            .saturating_add(purged_retry as u64);
    }

    pub fn set_vm_active_for_wake(&mut self, vm_id: VmId, active: bool) {
        self.set_vm_active_lanes(vm_id, 1, u64::from(active));
    }

    pub fn set_vm_active_lanes(&mut self, vm_id: VmId, lane_count: usize, active_lane_mask: u64) {
        self.set_vm_lane_activity(vm_id, lane_count, active_lane_mask, 0, 0);
    }

    pub fn set_vm_lane_activity(
        &mut self,
        vm_id: VmId,
        lane_count: usize,
        active_lane_mask: u64,
        pending_lane_mask: u64,
        halted_lane_mask: u64,
    ) {
        let lane_count = lane_count.clamp(1, 64);
        let lane_mask = if lane_count == 64 {
            u64::MAX
        } else {
            (1u64 << lane_count) - 1
        };
        let active_lane_mask = active_lane_mask & lane_mask;
        let pending_lane_mask = pending_lane_mask & lane_mask;
        let halted_lane_mask = halted_lane_mask & active_lane_mask;
        let Some(vm) = self.vms.get_mut(&vm_id) else {
            return;
        };
        let lane_count_changed = vm.lane_count != lane_count;
        vm.lane_count = lane_count;
        vm.next_tx_active_lane %= lane_count;
        vm.active_lane_mask = active_lane_mask;
        vm.pending_lane_mask = pending_lane_mask;
        vm.halted_lane_mask = halted_lane_mask;
        if lane_count_changed {
            Self::recompute_flow_table(vm);
            Self::clear_rx_flow_state(vm);
            self.stats.flow_table_recomputes = self.stats.flow_table_recomputes.saturating_add(1);
            if self.tx_lane_poll_cursor >= self.tx_lane_poll_slot_count() {
                self.tx_lane_poll_cursor = 0;
            }
        }
    }

    fn record_tx_drain_result(&mut self, drain_stats: &PacketTxDrainStats) {
        self.stats.vm_tx_drain_lane_scans = self
            .stats
            .vm_tx_drain_lane_scans
            .saturating_add(drain_stats.lanes_scanned);
        self.stats.vm_tx_drain_empty_lane_scans = self
            .stats
            .vm_tx_drain_empty_lane_scans
            .saturating_add(drain_stats.empty_lanes);
        self.stats.vm_tx_drain_nonempty_lane_scans = self
            .stats
            .vm_tx_drain_nonempty_lane_scans
            .saturating_add(drain_stats.nonempty_lanes);
        if drain_stats.frames == 0 {
            return;
        }
        self.stats.vm_tx_drain_nonempty_calls =
            self.stats.vm_tx_drain_nonempty_calls.saturating_add(1);
        self.stats.vm_tx_max_burst = self.stats.vm_tx_max_burst.max(drain_stats.frames as u64);
        self.stats.record_vm_tx_drain_burst(drain_stats.frames);
    }

    fn apply_tx_space_after_drain(
        &mut self,
        vm_id: VmId,
        tx_progress_lanes: InlineLaneSet,
        wake_interest: Option<Option<NetWakeInterest>>,
    ) {
        let wake_snapshot_valid = wake_interest.as_ref().map(|snapshot| snapshot.is_some());
        let has_tx_interest = wake_interest
            .flatten()
            .is_some_and(|interest| interest.has_tx_interest());
        match wake_snapshot_valid {
            Some(false) => {
                self.stats.wake_interest_invalid_snapshots =
                    self.stats.wake_interest_invalid_snapshots.saturating_add(1);
            }
            Some(true) if !has_tx_interest => {
                self.stats.tx_space_wake_suppressed =
                    self.stats.tx_space_wake_suppressed.saturating_add(1);
            }
            _ => {}
        }
        let tx_space_progress_needed = has_tx_interest || wake_snapshot_valid == Some(false);
        for tx_progress_lane in tx_progress_lanes.iter() {
            if tx_space_progress_needed {
                self.request_progress(
                    vm_id,
                    RUNTIME_PROGRESS_SOURCE_PACKET_TX_SPACE,
                    tx_progress_lane,
                );
            }
            if has_tx_interest {
                self.request_wake(vm_id, WAKE_REASON_TX_SPACE, tx_progress_lane);
            }
        }
    }

    pub fn poll_once(&mut self, budget_per_vm: usize) {
        if self.packet_tx_active_hints {
            self.poll_once_retained_leased_local(budget_per_vm);
            return;
        }
        self.poll_once_with_external_tx(budget_per_vm, |_| 0);
    }

    fn poll_once_retained_leased_local(&mut self, budget_per_vm: usize) {
        self.stats.poll_calls = self.stats.poll_calls.saturating_add(1);
        let retry_budget = budget_per_vm.saturating_mul(self.vms.len().max(1));
        self.flush_local_rx_retry(retry_budget);
        let mut release_tokens = std::mem::take(&mut self.retained_lease_releases);
        let mut local_frames = std::mem::take(&mut self.retained_local_frames);
        let mut local_releases = std::mem::take(&mut self.retained_local_releases);
        self.retained_lease_frames.clear();
        let mut lease_batch = PacketTxLeaseBatch::new();
        release_tokens.clear();
        local_releases.clear();

        let vm_count = self.vm_poll_order.len();
        if vm_count > 0 && budget_per_vm > 0 {
            if self.tx_vm_poll_cursor >= vm_count {
                self.tx_vm_poll_cursor = 0;
            }
            let start = self.tx_vm_poll_cursor;
            let mut active_sources = std::mem::take(&mut self.active_tx_sources);
            let mut nonempty_sources_this_pass = InlineVmSet::new();
            let mut retained_sweep_rounds = 0usize;
            let mut retained_sweep_gather_spins = 0usize;
            loop {
                self.collect_active_tx_source_snapshots(start, &mut active_sources);
                let mut round_frames = 0usize;
                let mut round_burst_frames = 0usize;
                for source in active_sources.iter() {
                    let vm_id = source.vm_id;
                    let backend_handle = source.backend.clone();
                    let mut active_mask = source.active_mask;
                    let mut start_lane = source.start_lane;
                    while active_mask != 0 && round_burst_frames < PACKET_LANE_INLINE_CAP {
                        let Some(lane) = Self::take_next_active_lane(
                            &mut active_mask,
                            source.lane_count,
                            start_lane,
                        ) else {
                            break;
                        };
                        start_lane = (lane + 1) % source.lane_count;
                        if let Some(vm) = self.vms.get_mut(&vm_id) {
                            vm.next_tx_active_lane = start_lane;
                        }
                        if lane >= source.lane_count || lane >= 64 {
                            continue;
                        }

                        let lane_budget = PACKET_LANE_INLINE_CAP - round_burst_frames;
                        if lane_budget == 0 {
                            break;
                        }

                        let mut remaining_budget = lane_budget;
                        let mut source_visit_frames = 0usize;
                        let mut source_visit_active_hint_mask_lanes = 1u64;
                        let mut tx_progress_lanes = InlineLaneSet::new();
                        lease_batch.clear();
                        let drain_timing = self.timing_start();
                        let (drain_stats, wake_interest) = {
                            let mut backend = backend_handle.lock().unwrap();
                            let drain_stats = backend
                                .drain_packet_tx_retained_leased_active_hint_lane_into(
                                    lane,
                                    lane_budget,
                                    &mut lease_batch,
                                );
                            let wake_interest =
                                (drain_stats.frames > 0).then(|| backend.wake_interest_snapshot());
                            (drain_stats, wake_interest)
                        };
                        for frame in lease_batch.as_slice() {
                            tx_progress_lanes.push_unique(Some(frame.queue_id as usize));
                        }
                        self.record_source_drain_timing(drain_timing);

                        source_visit_frames =
                            source_visit_frames.saturating_add(drain_stats.frames);
                        round_frames = round_frames.saturating_add(drain_stats.frames);
                        round_burst_frames = round_burst_frames.saturating_add(drain_stats.frames);
                        let blocked_ring_probe = drain_stats.frames == 0
                            && drain_stats.retained_lease_blocked_ring_frames > 0;
                        if blocked_ring_probe {
                            self.stats.vm_tx_retained_lease_blocked_ring_frames = self
                                .stats
                                .vm_tx_retained_lease_blocked_ring_frames
                                .saturating_add(drain_stats.retained_lease_blocked_ring_frames);
                        } else {
                            source_visit_active_hint_mask_lanes =
                                source_visit_active_hint_mask_lanes
                                    .max(drain_stats.active_hint_mask_lanes);
                            self.stats.record_vm_tx_handoff_shape(&drain_stats);
                        }
                        if drain_stats.frames == 0 {
                            if drain_stats.retained_lease_blocked_ring_frames == 0 {
                                self.record_tx_drain_result(&drain_stats);
                            }
                        } else {
                            self.record_tx_drain_result(&drain_stats);
                            remaining_budget = remaining_budget.saturating_sub(drain_stats.frames);
                            if remaining_budget == 0 {
                                self.stats.vm_tx_budget_exhausted =
                                    self.stats.vm_tx_budget_exhausted.saturating_add(1);
                            }
                            self.apply_tx_space_after_drain(
                                vm_id,
                                tx_progress_lanes,
                                wake_interest,
                            );

                            if !lease_batch.is_empty() {
                                self.append_retained_local_leases(
                                    vm_id,
                                    lease_batch.as_slice(),
                                    &mut local_frames,
                                    &mut local_releases,
                                    &mut release_tokens,
                                );
                            }
                        }

                        if drain_stats.retained_lease_blocked_ring_frames > 0
                            && remaining_budget > 0
                            && round_burst_frames < PACKET_LANE_INLINE_CAP
                            // Ring-backed TX cannot carry a retained release token through
                            // retry, so fallback must stay bounded. A single 64-packet
                            // host work unit is too small for the VM path because RX slots
                            // can be retained by the guest TCP receive queue until app
                            // reads release them. Bound the copied fallback backlog by a
                            // few Packet RX rings: enough to avoid head-of-line blocking
                            // the opposite direction, but still far below the hard retry
                            // queue cap.
                            && self.local_rx_retry.len() < LOCAL_RX_RETRY_RING_FALLBACK_LIMIT
                        {
                            self.flush_retained_local_batch(
                                &mut local_frames,
                                &mut local_releases,
                                &mut release_tokens,
                            );
                            let fallback_budget =
                                remaining_budget.min(PACKET_LANE_INLINE_CAP - round_burst_frames);
                            let mut tx_progress_lanes = InlineLaneSet::new();
                            let drain_timing = self.timing_start();
                            let (fallback_stats, wake_interest) = {
                                let mut backend = backend_handle.lock().unwrap();
                                let fallback_stats = backend.drain_packet_tx_lane_borrowed(
                                    lane,
                                    fallback_budget,
                                    |frames| {
                                        self.push_tx_space_lanes_for_refs(
                                            vm_id,
                                            frames,
                                            &mut tx_progress_lanes,
                                        );
                                        self.route_borrowed_batch(vm_id, frames, &mut |_| 0);
                                    },
                                );
                                let wake_interest = (fallback_stats.frames > 0)
                                    .then(|| backend.wake_interest_snapshot());
                                (fallback_stats, wake_interest)
                            };
                            self.record_source_drain_timing(drain_timing);
                            source_visit_frames =
                                source_visit_frames.saturating_add(fallback_stats.frames);
                            round_frames = round_frames.saturating_add(fallback_stats.frames);
                            round_burst_frames =
                                round_burst_frames.saturating_add(fallback_stats.frames);
                            self.stats.record_vm_tx_handoff_shape(&fallback_stats);
                            self.record_tx_drain_result(&fallback_stats);
                            self.apply_tx_space_after_drain(
                                vm_id,
                                tx_progress_lanes,
                                wake_interest,
                            );
                        }

                        self.stats.record_vm_tx_source_visit(
                            source_visit_frames,
                            self.packet_tx_active_hints,
                            source_visit_active_hint_mask_lanes,
                        );
                        if source_visit_frames > 0 {
                            nonempty_sources_this_pass.push_unique(vm_id);
                        }
                    }
                }
                retained_sweep_rounds = retained_sweep_rounds.saturating_add(1);
                if local_frames.len() >= PACKET_LANE_INLINE_CAP
                    || retained_sweep_rounds >= MAX_RETAINED_SWEEP_REFILL_ROUNDS
                {
                    break;
                }
                if local_frames.is_empty() {
                    break;
                } else if round_frames == 0 {
                    if retained_sweep_gather_spins < MAX_RETAINED_SWEEP_GATHER_SPINS {
                        retained_sweep_gather_spins = retained_sweep_gather_spins.saturating_add(1);
                        std::hint::spin_loop();
                        continue;
                    }
                    break;
                }
                retained_sweep_gather_spins = 0;
            }
            active_sources.clear();
            self.active_tx_sources = active_sources;
            self.tx_vm_poll_cursor = (start + 1) % vm_count;
            self.stats
                .record_vm_tx_retained_sweep(retained_sweep_rounds);
            self.stats
                .record_vm_tx_source_pass(nonempty_sources_this_pass.iter().count());
        }

        if !local_frames.is_empty() {
            self.flush_retained_local_batch(
                &mut local_frames,
                &mut local_releases,
                &mut release_tokens,
            );
        }
        release_tokens.clear();
        self.flush_local_rx_retry(retry_budget);

        debug_assert!(release_tokens.is_empty());
        debug_assert!(local_frames.is_empty());
        debug_assert!(local_releases.is_empty());
        self.retained_lease_releases = release_tokens;
        self.retained_local_frames = local_frames;
        self.retained_local_releases = local_releases;
    }

    pub fn poll_once_with_external_tx(
        &mut self,
        budget_per_vm: usize,
        mut transmit_external: impl FnMut(&[GuestPacketRef<'_>]) -> usize,
    ) {
        self.stats.poll_calls = self.stats.poll_calls.saturating_add(1);
        let retry_budget = budget_per_vm.saturating_mul(self.vms.len().max(1));
        self.flush_local_rx_retry(retry_budget);
        let vm_count = self.vm_poll_order.len();
        if vm_count > 0 {
            if self.tx_vm_poll_cursor >= vm_count {
                self.tx_vm_poll_cursor = 0;
            }
            let start = self.tx_vm_poll_cursor;
            let mut nonempty_sources_this_pass = 0usize;
            for offset in 0..vm_count {
                let idx = (start + offset) % vm_count;
                let vm_id = self.vm_poll_order[idx];
                let Some((backend_handle, lane_count, tx_activity_addr)) =
                    self.vms.get(&vm_id).map(|vm| {
                        (
                            vm.backend.clone(),
                            vm.lane_count.max(1),
                            vm.tx_activity_addr,
                        )
                    })
                else {
                    continue;
                };
                if self.packet_tx_active_hints
                    && Self::packet_tx_activity_mask_fast(tx_activity_addr, lane_count) == Some(0)
                {
                    self.stats.record_vm_tx_fast_empty_source_skip();
                    continue;
                }
                let mut remaining_budget = budget_per_vm.saturating_mul(lane_count);
                let mut rounds = 0usize;
                let mut source_visit_frames = 0usize;
                let mut source_visit_active_hint_mask_lanes = 0u64;
                while remaining_budget > 0 && rounds < MAX_TX_DRAIN_ROUNDS_PER_VM {
                    let mut tx_progress_lanes = InlineLaneSet::new();
                    let drain_timing = self.timing_start();
                    let (drain_stats, wake_interest) = {
                        let mut backend = backend_handle.lock().unwrap();
                        let drain_stats = if self.packet_tx_active_hints {
                            backend.drain_packet_tx_borrowed_active_hints(
                                remaining_budget,
                                |frames| {
                                    self.push_tx_space_lanes_for_refs(
                                        vm_id,
                                        frames,
                                        &mut tx_progress_lanes,
                                    );
                                    self.route_borrowed_batch(
                                        vm_id,
                                        frames,
                                        &mut transmit_external,
                                    );
                                },
                            )
                        } else {
                            backend.drain_packet_tx_borrowed(remaining_budget, |frames| {
                                self.push_tx_space_lanes_for_refs(
                                    vm_id,
                                    frames,
                                    &mut tx_progress_lanes,
                                );
                                self.route_borrowed_batch(vm_id, frames, &mut transmit_external);
                            })
                        };
                        let wake_interest =
                            (drain_stats.frames > 0).then(|| backend.wake_interest_snapshot());
                        (drain_stats, wake_interest)
                    };
                    self.record_source_drain_timing(drain_timing);
                    source_visit_frames = source_visit_frames.saturating_add(drain_stats.frames);
                    source_visit_active_hint_mask_lanes = source_visit_active_hint_mask_lanes
                        .saturating_add(drain_stats.active_hint_mask_lanes);
                    self.stats.record_vm_tx_handoff_shape(&drain_stats);
                    if drain_stats.frames == 0 {
                        self.record_tx_drain_result(&drain_stats);
                        break;
                    }
                    rounds += 1;
                    remaining_budget = remaining_budget.saturating_sub(drain_stats.frames);

                    self.record_tx_drain_result(&drain_stats);
                    if remaining_budget == 0 {
                        self.stats.vm_tx_budget_exhausted =
                            self.stats.vm_tx_budget_exhausted.saturating_add(1);
                    }
                    self.apply_tx_space_after_drain(vm_id, tx_progress_lanes, wake_interest);
                    if self.packet_tx_active_hints {
                        break;
                    }
                }
                self.stats.record_vm_tx_source_visit(
                    source_visit_frames,
                    self.packet_tx_active_hints,
                    source_visit_active_hint_mask_lanes,
                );
                if source_visit_frames > 0 {
                    nonempty_sources_this_pass = nonempty_sources_this_pass.saturating_add(1);
                }
            }
            self.tx_vm_poll_cursor = (start + 1) % vm_count;
            self.stats
                .record_vm_tx_source_pass(nonempty_sources_this_pass);
        }
        self.flush_local_rx_retry(retry_budget);
    }

    pub fn enqueue_external_rx(&mut self, frame: &[u8]) {
        self.enqueue_external_rx_batch(std::iter::once(frame));
    }

    pub fn enqueue_external_rx_batch<'a>(&mut self, frames: impl IntoIterator<Item = &'a [u8]>) {
        let mut frames = frames.into_iter();
        if frames.size_hint().1 == Some(1) {
            if let Some(frame) = frames.next() {
                self.enqueue_external_rx_one(frame);
            }
            return;
        }

        let mut by_target = InlineTargetBatches::new();
        for frame in frames {
            let dst_mac = ethernet_dst(frame);
            let ethertype = ethernet_ethertype(frame);
            self.stats.external_rx_frames = self.stats.external_rx_frames.saturating_add(1);
            self.stats.external_rx_bytes = self
                .stats
                .external_rx_bytes
                .saturating_add(frame.len() as u64);
            self.stats.last_external_rx_dst_mac = dst_mac;
            self.stats.last_external_rx_ethertype = ethertype;
            let target = dst_mac.and_then(|mac| self.mac_to_vm.get(&mac).copied());
            if let Some(vm_id) = target {
                self.stats.external_rx_delivered_frames =
                    self.stats.external_rx_delivered_frames.saturating_add(1);
                self.queue_external_rx_target_batch(&mut by_target, vm_id, frame);
            } else if is_broadcast(dst_mac) {
                self.stats.external_rx_broadcast_frames =
                    self.stats.external_rx_broadcast_frames.saturating_add(1);
                let mut targets = InlineVmSet::new();
                for vm_id in self.vms.keys().copied() {
                    targets.push_unique(vm_id);
                }
                for vm_id in targets.iter() {
                    self.queue_external_rx_target_batch(&mut by_target, vm_id, frame);
                }
            } else {
                self.stats.external_rx_ignored_frames =
                    self.stats.external_rx_ignored_frames.saturating_add(1);
                self.stats.external_rx_ignored_bytes = self
                    .stats
                    .external_rx_ignored_bytes
                    .saturating_add(frame.len() as u64);
                self.stats.last_ignored_dst_mac = dst_mac;
                self.stats.last_ignored_ethertype = ethertype;
            }
        }

        for index in 0..by_target.len() {
            self.deliver_external_batch_to_vm(by_target.target(index), by_target.batch(index));
        }
    }

    fn queue_external_rx_target_batch<'a>(
        &mut self,
        by_target: &mut InlineTargetBatches<'a>,
        vm_id: VmId,
        frame: &'a [u8],
    ) {
        match by_target.push(vm_id, frame) {
            TargetBatchPush::Queued => {}
            TargetBatchPush::BatchFull(index) => {
                let target = by_target.target(index);
                self.deliver_external_batch_to_vm(target, by_target.batch(index));
                by_target.clear_batch(index);
                let _ = by_target.push(vm_id, frame);
            }
            TargetBatchPush::TargetsFull => {
                self.deliver_external_one_to_vm(vm_id, frame);
            }
        }
    }

    fn enqueue_external_rx_one(&mut self, frame: &[u8]) {
        let dst_mac = ethernet_dst(frame);
        let ethertype = ethernet_ethertype(frame);
        self.stats.external_rx_frames = self.stats.external_rx_frames.saturating_add(1);
        self.stats.external_rx_bytes = self
            .stats
            .external_rx_bytes
            .saturating_add(frame.len() as u64);
        self.stats.last_external_rx_dst_mac = dst_mac;
        self.stats.last_external_rx_ethertype = ethertype;

        if let Some(vm_id) = dst_mac.and_then(|mac| self.mac_to_vm.get(&mac).copied()) {
            self.stats.external_rx_delivered_frames =
                self.stats.external_rx_delivered_frames.saturating_add(1);
            self.deliver_external_one_to_vm(vm_id, frame);
            return;
        }

        if is_broadcast(dst_mac) {
            self.stats.external_rx_broadcast_frames =
                self.stats.external_rx_broadcast_frames.saturating_add(1);
            let mut targets = InlineVmSet::new();
            for vm_id in self.vms.keys().copied() {
                targets.push_unique(vm_id);
            }
            for vm_id in targets.iter() {
                self.deliver_external_one_to_vm(vm_id, frame);
            }
            return;
        }

        self.stats.external_rx_ignored_frames =
            self.stats.external_rx_ignored_frames.saturating_add(1);
        self.stats.external_rx_ignored_bytes = self
            .stats
            .external_rx_ignored_bytes
            .saturating_add(frame.len() as u64);
        self.stats.last_ignored_dst_mac = dst_mac;
        self.stats.last_ignored_ethertype = ethertype;
    }

    pub fn pop_external_tx(&mut self) -> Option<GuestPacketFrame> {
        self.external_tx.pop_front()
    }

    pub fn drain_external_tx(&mut self, budget: usize) -> Vec<GuestPacketFrame> {
        let mut frames = Vec::new();
        self.drain_external_tx_into(budget, &mut frames);
        frames
    }

    pub fn drain_external_tx_into(&mut self, budget: usize, frames: &mut Vec<GuestPacketFrame>) {
        self.stats.external_tx_drain_calls = self.stats.external_tx_drain_calls.saturating_add(1);
        frames.clear();
        while frames.len() < budget {
            let Some(frame) = self.external_tx.pop_front() else {
                break;
            };
            frames.push(frame);
        }
        if !frames.is_empty() {
            self.stats.external_tx_drain_nonempty_calls = self
                .stats
                .external_tx_drain_nonempty_calls
                .saturating_add(1);
            self.stats.external_tx_max_burst =
                self.stats.external_tx_max_burst.max(frames.len() as u64);
            if frames.len() == budget {
                self.stats.external_tx_budget_exhausted =
                    self.stats.external_tx_budget_exhausted.saturating_add(1);
            }
        }
    }

    pub fn requeue_external_tx_front(&mut self, frames: Vec<GuestPacketFrame>) {
        for frame in frames.into_iter().rev() {
            self.external_tx.push_front(frame);
        }
    }

    pub fn requeue_external_tx_suffix_front(
        &mut self,
        frames: &mut Vec<GuestPacketFrame>,
        start: usize,
    ) {
        for frame in frames.drain(start.min(frames.len())..).rev() {
            self.external_tx.push_front(frame);
        }
    }

    pub fn recycle_external_tx_drain(&mut self, frames: &mut Vec<GuestPacketFrame>) {
        for frame in frames.drain(..) {
            self.recycle_external_tx_frame(frame);
        }
    }

    pub fn stats(&self) -> PacketServiceStats {
        self.stats
    }

    pub fn packet_tx_active_hints_enabled(&self) -> bool {
        self.packet_tx_active_hints
    }

    pub fn packet_rx_flow_state_enabled(&self) -> bool {
        self.packet_rx_flow_state
    }

    pub fn packet_local_ip_targets_enabled(&self) -> bool {
        self.packet_local_ip_targets
    }

    pub fn packet_frame_mix_counters_enabled(&self) -> bool {
        self.packet_frame_mix_counters
    }

    pub fn take_wake_requests(&mut self) -> Vec<PacketWakeRequest> {
        self.pending_wakes
            .drain()
            .map(|((vm_id, lane), wake)| PacketWakeRequest {
                vm_id,
                lane,
                preferred_vcpu: wake.preferred_vcpu,
            })
            .collect()
    }

    pub fn take_progress_requests(&mut self) -> Vec<PacketProgressRequest> {
        self.pending_progress
            .drain()
            .map(|((vm_id, lane), progress)| PacketProgressRequest {
                vm_id,
                source_mask: progress.source_mask,
                inline_published_mask: progress.inline_published_mask,
                lane,
            })
            .collect()
    }

    pub fn flush_inline_progress_publications(&mut self) {
        let pending: Vec<_> = self
            .pending_progress
            .iter()
            .filter_map(|(&(vm_id, lane), progress)| {
                let source_mask = progress.source_mask & !progress.inline_published_mask;
                (source_mask != 0).then_some((vm_id, lane, source_mask))
            })
            .collect();

        for (vm_id, lane, source_mask) in pending {
            if self.publish_progress_inline(vm_id, source_mask, lane) {
                if let Some(progress) = self.pending_progress.get_mut(&(vm_id, lane)) {
                    progress.inline_published_mask |= source_mask;
                }
            }
        }
    }

    pub fn take_active_rx_kick_requests(&mut self) -> Vec<(VmId, usize)> {
        self.pending_active_rx_kicks.drain().collect()
    }

    pub fn take_halted_rx_kick_requests(&mut self) -> Vec<(VmId, usize)> {
        self.pending_halted_rx_kicks.drain().collect()
    }

    fn request_progress(&mut self, vm_id: VmId, source_mask: u64, logical_lane: Option<usize>) {
        if source_mask == 0 {
            return;
        }
        let lane = logical_lane.and_then(|logical_lane| {
            self.vms
                .get(&vm_id)
                .map(|vm| Self::progress_owner_for_logical_lane(vm, logical_lane))
        });
        let key = (vm_id, lane);
        let previous = self
            .pending_progress
            .get(&key)
            .map_or(0, |progress| progress.source_mask);
        let new_sources = source_mask & !previous;
        let entry = self.pending_progress.entry(key).or_default();
        entry.source_mask |= source_mask;

        if previous == 0 {
            self.stats.progress_requests = self.stats.progress_requests.saturating_add(1);
        } else {
            self.stats.progress_requests_coalesced =
                self.stats.progress_requests_coalesced.saturating_add(1);
        }
        if new_sources & RUNTIME_PROGRESS_SOURCE_PACKET_RX != 0 {
            self.stats.progress_rx_requests = self.stats.progress_rx_requests.saturating_add(1);
        }
        if new_sources & RUNTIME_PROGRESS_SOURCE_PACKET_TX_SPACE != 0 {
            self.stats.progress_tx_space_requests =
                self.stats.progress_tx_space_requests.saturating_add(1);
        }
        if lane.is_some() {
            self.stats.lane_progress_requests = self.stats.lane_progress_requests.saturating_add(1);
            if new_sources & RUNTIME_PROGRESS_SOURCE_PACKET_RX != 0 {
                self.stats.lane_progress_rx_requests =
                    self.stats.lane_progress_rx_requests.saturating_add(1);
            }
            if new_sources & RUNTIME_PROGRESS_SOURCE_PACKET_TX_SPACE != 0 {
                self.stats.lane_progress_tx_space_requests =
                    self.stats.lane_progress_tx_space_requests.saturating_add(1);
            }
        } else {
            self.stats.fallback_progress_requests =
                self.stats.fallback_progress_requests.saturating_add(1);
        }
    }

    fn publish_progress_inline(
        &mut self,
        vm_id: VmId,
        source_mask: u64,
        lane: Option<usize>,
    ) -> bool {
        let Some(control) = self.vms.get(&vm_id).and_then(|vm| vm.control.clone()) else {
            return false;
        };

        let lane_published = control.publish_runtime_progress_to_lane(source_mask, lane);
        self.stats.inline_progress_publications =
            self.stats.inline_progress_publications.saturating_add(1);
        if lane_published {
            self.stats.inline_progress_lane_publications = self
                .stats
                .inline_progress_lane_publications
                .saturating_add(1);
        } else {
            self.stats.inline_progress_global_fallback_publications = self
                .stats
                .inline_progress_global_fallback_publications
                .saturating_add(1);
        }
        if source_mask & RUNTIME_PROGRESS_SOURCE_PACKET_RX != 0 {
            self.stats.inline_progress_packet_rx_publications = self
                .stats
                .inline_progress_packet_rx_publications
                .saturating_add(1);
        }
        if source_mask & RUNTIME_PROGRESS_SOURCE_PACKET_TX_SPACE != 0 {
            self.stats.inline_progress_packet_tx_space_publications = self
                .stats
                .inline_progress_packet_tx_space_publications
                .saturating_add(1);
        }
        true
    }

    fn lane_bit(lane: usize) -> Option<u64> {
        (lane < 64).then_some(1u64 << lane)
    }

    fn progress_owner_for_logical_lane(vm: &PacketVm, logical_lane: usize) -> usize {
        packet_progress_owner_for_logical_lane(
            vm.lane_count,
            vm.active_lane_mask | vm.pending_lane_mask,
            logical_lane,
        )
    }

    fn wake_suppression(
        &self,
        vm_id: VmId,
        logical_lane: Option<usize>,
    ) -> Option<WakeSuppression> {
        let vm = self.vms.get(&vm_id)?;
        match logical_lane.and_then(Self::lane_bit) {
            Some(lane_bit) => {
                if vm.halted_lane_mask & lane_bit != 0 {
                    Some(WakeSuppression::HaltedActive)
                } else if vm.active_lane_mask & lane_bit != 0 {
                    Some(WakeSuppression::Active)
                } else if vm.pending_lane_mask & lane_bit != 0 {
                    Some(WakeSuppression::Pending)
                } else {
                    None
                }
            }
            None => {
                if vm.halted_lane_mask != 0 {
                    Some(WakeSuppression::HaltedActive)
                } else if vm.active_lane_mask != 0 {
                    Some(WakeSuppression::Active)
                } else if vm.pending_lane_mask != 0 {
                    Some(WakeSuppression::Pending)
                } else {
                    None
                }
            }
        }
    }

    fn rx_fast_wake_suppression(
        &self,
        vm_id: VmId,
        logical_lane: Option<usize>,
    ) -> Option<FastWakeSuppression> {
        let preferred_vcpu = logical_lane.and_then(|logical_lane| {
            self.vms
                .get(&vm_id)
                .map(|vm| Self::progress_owner_for_logical_lane(vm, logical_lane))
        });
        let wake_lane = preferred_vcpu.or(logical_lane);
        self.wake_suppression(vm_id, wake_lane)
            .map(|suppression| FastWakeSuppression {
                wake_lane,
                suppression,
            })
    }

    fn record_wake_suppression(&mut self, reason: u32, suppression: WakeSuppression) {
        if reason & WAKE_REASON_RX != 0 {
            match suppression {
                WakeSuppression::Active | WakeSuppression::HaltedActive => {
                    self.stats.rx_wake_active_suppressed =
                        self.stats.rx_wake_active_suppressed.saturating_add(1);
                }
                WakeSuppression::Pending => {
                    self.stats.rx_wake_pending_suppressed =
                        self.stats.rx_wake_pending_suppressed.saturating_add(1);
                }
            }
        }
        if reason & WAKE_REASON_TX_SPACE != 0 {
            match suppression {
                WakeSuppression::Active | WakeSuppression::HaltedActive => {
                    self.stats.tx_space_wake_active_suppressed =
                        self.stats.tx_space_wake_active_suppressed.saturating_add(1);
                }
                WakeSuppression::Pending => {
                    self.stats.tx_space_wake_pending_suppressed = self
                        .stats
                        .tx_space_wake_pending_suppressed
                        .saturating_add(1);
                }
            }
        }
    }

    fn apply_wake_suppression(
        &mut self,
        vm_id: VmId,
        reason: u32,
        wake_lane: Option<usize>,
        suppression: WakeSuppression,
    ) {
        self.record_wake_suppression(reason, suppression);
        if reason & WAKE_REASON_RX != 0
            && let Some(lane) = wake_lane
        {
            match suppression {
                WakeSuppression::HaltedActive => {
                    if self.halted_rx_kicks_enabled {
                        if self.pending_halted_rx_kicks.insert((vm_id, lane)) {
                            self.stats.halted_rx_kick_requests =
                                self.stats.halted_rx_kick_requests.saturating_add(1);
                        } else {
                            self.stats.halted_rx_kick_coalesced =
                                self.stats.halted_rx_kick_coalesced.saturating_add(1);
                        }
                    }
                }
                WakeSuppression::Active => {
                    if self.active_rx_kicks_enabled {
                        if self.pending_active_rx_kicks.insert((vm_id, lane)) {
                            self.stats.active_rx_kick_requests =
                                self.stats.active_rx_kick_requests.saturating_add(1);
                        } else {
                            self.stats.active_rx_kick_coalesced =
                                self.stats.active_rx_kick_coalesced.saturating_add(1);
                        }
                    }
                }
                WakeSuppression::Pending => {}
            }
        }
    }

    fn request_wake(&mut self, vm_id: VmId, reason: u32, logical_lane: Option<usize>) {
        let preferred_vcpu = logical_lane.and_then(|logical_lane| {
            self.vms
                .get(&vm_id)
                .map(|vm| Self::progress_owner_for_logical_lane(vm, logical_lane))
        });
        let wake_lane = preferred_vcpu.or(logical_lane);
        if let Some(suppression) = self.wake_suppression(vm_id, wake_lane) {
            self.apply_wake_suppression(vm_id, reason, wake_lane, suppression);
            return;
        }

        let entry = self.pending_wakes.entry((vm_id, wake_lane)).or_default();
        let previous = entry.reasons;
        let new_reasons = reason & !previous;
        entry.reasons |= reason;
        if entry.preferred_vcpu.is_none() && preferred_vcpu.is_some() {
            entry.preferred_vcpu = preferred_vcpu;
            self.stats.zero_core_preferred_wakes =
                self.stats.zero_core_preferred_wakes.saturating_add(1);
        }

        if previous == 0 {
            self.stats.wake_callbacks = self.stats.wake_callbacks.saturating_add(1);
        } else {
            self.stats.wake_callbacks_coalesced =
                self.stats.wake_callbacks_coalesced.saturating_add(1);
        }
        if new_reasons & WAKE_REASON_RX != 0 {
            self.stats.rx_wake_callbacks = self.stats.rx_wake_callbacks.saturating_add(1);
            self.stats.rx_wake_zero_core = self.stats.rx_wake_zero_core.saturating_add(1);
        }
        if new_reasons & WAKE_REASON_TX_SPACE != 0 {
            self.stats.tx_space_wake_callbacks =
                self.stats.tx_space_wake_callbacks.saturating_add(1);
            self.stats.tx_space_wake_zero_core =
                self.stats.tx_space_wake_zero_core.saturating_add(1);
        }
    }

    #[cfg(test)]
    fn route_from_vm(&mut self, source_vm: VmId, frame: GuestPacketFrame) {
        let dst_mac = ethernet_dst(&frame.data);
        if let Some(target_vm) = self.local_unicast_target(source_vm, &frame.data, dst_mac, None) {
            self.deliver_local_one_to_vm(target_vm, &frame.data);
            self.stats.local_switch_frames = self.stats.local_switch_frames.saturating_add(1);
            self.stats.local_switch_bytes = self
                .stats
                .local_switch_bytes
                .saturating_add(frame.data.len() as u64);
            return;
        }

        if is_broadcast(dst_mac) {
            self.broadcast_to_vms(Some(source_vm), &frame.data);
            self.enqueue_external_tx(frame);
            return;
        }

        self.enqueue_external_tx(frame);
    }

    fn route_borrowed_batch(
        &mut self,
        source_vm: VmId,
        frames: &[GuestPacketRef<'_>],
        transmit_external: &mut impl FnMut(&[GuestPacketRef<'_>]) -> usize,
    ) {
        if frames.is_empty() {
            return;
        }
        let route_timing = self.timing_start();
        let tx_bytes = frames.iter().fold(0u64, |acc, frame| {
            acc.saturating_add(frame.data.len() as u64)
        });
        self.stats.vm_tx_frames = self.stats.vm_tx_frames.saturating_add(frames.len() as u64);
        self.stats.vm_tx_bytes = self.stats.vm_tx_bytes.saturating_add(tx_bytes);
        if self.packet_frame_mix_counters {
            self.stats.record_vm_tx_callback_mix(frames);
        }

        let local_rx_flags = 0;
        if local_rx_flags == 0 {
            self.route_borrowed_batch_unflagged(source_vm, frames, transmit_external);
            self.record_route_timing(route_timing);
            return;
        }

        let mut local_batches = InlineTargetViewBatches::new();
        let mut external_frames = InlinePacketRefBatch::new();
        for frame in frames {
            let dst_mac = ethernet_dst(frame.data);
            let external_view = PacketFrameView {
                data: frame.data,
                rx_flags: 0,
                flow_hash_hint: frame.flow_hash_hint,
            };
            if let Some(target_vm) =
                self.local_unicast_target(source_vm, frame.data, dst_mac, frame.dst_ipv4_hint)
            {
                let view = PacketFrameView {
                    rx_flags: local_rx_flags,
                    ..external_view
                };
                self.queue_borrowed_local_target_batch(&mut local_batches, target_vm, view);
                self.stats.local_switch_frames = self.stats.local_switch_frames.saturating_add(1);
                self.stats.local_switch_bytes = self
                    .stats
                    .local_switch_bytes
                    .saturating_add(frame.data.len() as u64);
                continue;
            }

            if is_broadcast(dst_mac) {
                let mut local_targets = InlineVmSet::new();
                for target in self.vms.keys().copied() {
                    if target != source_vm {
                        local_targets.push_unique(target);
                    }
                }
                for target_vm in local_targets.iter() {
                    let view = PacketFrameView {
                        rx_flags: local_rx_flags,
                        ..external_view
                    };
                    self.queue_borrowed_local_target_batch(&mut local_batches, target_vm, view);
                }
                self.push_external_tx_borrowed(*frame, &mut external_frames, transmit_external);
                continue;
            }

            self.push_external_tx_borrowed(*frame, &mut external_frames, transmit_external);
        }
        for index in 0..local_batches.len() {
            let batch = local_batches.batch(index);
            let mix = self
                .packet_frame_mix_counters
                .then(|| PacketFrameMix::from_frame_views(batch));
            self.stats
                .record_local_target_batch_flush(batch.len(), false, mix);
            self.deliver_frame_views_to_vm_lanes(
                local_batches.target(index),
                batch.iter().copied(),
                true,
            );
        }
        self.flush_external_tx_borrowed(external_frames.as_slice(), transmit_external);
        self.record_route_timing(route_timing);
    }

    fn route_borrowed_batch_unflagged(
        &mut self,
        source_vm: VmId,
        frames: &[GuestPacketRef<'_>],
        transmit_external: &mut impl FnMut(&[GuestPacketRef<'_>]) -> usize,
    ) {
        let mut local_batches = InlineTargetUnflaggedViewBatches::new();
        let mut external_frames = InlinePacketRefBatch::new();
        let mut direct_target = None;
        let mut direct_target_mac = None;
        let mut direct_backend = None;
        let mut direct_lane_batches = None;
        let mut direct_frame_count = 0usize;
        let mut direct_mix = PacketFrameMix::default();
        let mut direct_disabled = false;
        for frame in frames {
            let dst_mac = ethernet_dst(frame.data);
            let local_view = PacketUnflaggedFrameView {
                data: frame.data,
                flow_hash_hint: frame.flow_hash_hint,
            };
            let cached_target =
                (!self.packet_local_ip_targets && !direct_disabled && direct_target_mac == dst_mac)
                    .then_some(direct_target)
                    .flatten();
            if let Some(target_vm) = cached_target.or_else(|| {
                self.local_unicast_target(source_vm, frame.data, dst_mac, frame.dst_ipv4_hint)
            }) {
                self.stats.local_switch_frames = self.stats.local_switch_frames.saturating_add(1);
                self.stats.local_switch_bytes = self
                    .stats
                    .local_switch_bytes
                    .saturating_add(frame.data.len() as u64);
                if !direct_disabled {
                    match direct_target {
                        Some(current_target) if current_target == target_vm => {
                            if let (Some(backend_handle), Some(lane_batches)) =
                                (direct_backend.as_ref(), direct_lane_batches.as_mut())
                            {
                                self.queue_direct_unflagged_target_lane_batch(
                                    target_vm,
                                    local_view,
                                    lane_batches,
                                    backend_handle,
                                    0,
                                );
                                direct_frame_count = direct_frame_count.saturating_add(1);
                                if self.packet_frame_mix_counters {
                                    direct_mix.record_frame(frame.data);
                                }
                                continue;
                            }
                        }
                        None => {
                            if let Some((backend_handle, lane_count)) = self
                                .vms
                                .get(&target_vm)
                                .map(|vm| (vm.backend.clone(), vm.lane_count.max(1)))
                            {
                                let mut lane_batches = InlineLaneSliceBatches::new(lane_count);
                                self.queue_direct_unflagged_target_lane_batch(
                                    target_vm,
                                    local_view,
                                    &mut lane_batches,
                                    &backend_handle,
                                    0,
                                );
                                direct_target = Some(target_vm);
                                direct_target_mac = dst_mac;
                                direct_backend = Some(backend_handle);
                                direct_lane_batches = Some(lane_batches);
                                direct_frame_count = 1;
                                if self.packet_frame_mix_counters {
                                    direct_mix.record_frame(frame.data);
                                }
                                continue;
                            }
                        }
                        _ => {}
                    }
                    self.stats.local_target_direct_lane_batch_fallbacks = self
                        .stats
                        .local_target_direct_lane_batch_fallbacks
                        .saturating_add(1);
                    self.flush_direct_unflagged_target_lane_batch(
                        &mut direct_target,
                        &mut direct_target_mac,
                        &mut direct_backend,
                        &mut direct_lane_batches,
                        &mut direct_frame_count,
                        &mut direct_mix,
                        0,
                        DirectLaneFlushReason::Fallback,
                    );
                    direct_disabled = true;
                }
                self.queue_borrowed_local_target_unflagged_batch(
                    &mut local_batches,
                    target_vm,
                    local_view,
                    0,
                );
                continue;
            }

            if is_broadcast(dst_mac) {
                if direct_target.is_some() {
                    self.stats.local_target_direct_lane_batch_fallbacks = self
                        .stats
                        .local_target_direct_lane_batch_fallbacks
                        .saturating_add(1);
                    self.flush_direct_unflagged_target_lane_batch(
                        &mut direct_target,
                        &mut direct_target_mac,
                        &mut direct_backend,
                        &mut direct_lane_batches,
                        &mut direct_frame_count,
                        &mut direct_mix,
                        0,
                        DirectLaneFlushReason::Broadcast,
                    );
                    direct_disabled = true;
                }
                let mut local_targets = InlineVmSet::new();
                for target in self.vms.keys().copied() {
                    if target != source_vm {
                        local_targets.push_unique(target);
                    }
                }
                for target_vm in local_targets.iter() {
                    self.queue_borrowed_local_target_unflagged_batch(
                        &mut local_batches,
                        target_vm,
                        local_view,
                        0,
                    );
                }
                self.push_external_tx_borrowed(*frame, &mut external_frames, transmit_external);
                continue;
            }

            self.push_external_tx_borrowed(*frame, &mut external_frames, transmit_external);
        }
        self.flush_direct_unflagged_target_lane_batch(
            &mut direct_target,
            &mut direct_target_mac,
            &mut direct_backend,
            &mut direct_lane_batches,
            &mut direct_frame_count,
            &mut direct_mix,
            0,
            DirectLaneFlushReason::End,
        );
        for index in 0..local_batches.len() {
            let batch = local_batches.batch(index);
            let mix = self
                .packet_frame_mix_counters
                .then(|| PacketFrameMix::from_unflagged_frame_views(batch));
            self.stats
                .record_local_target_batch_flush(batch.len(), false, mix);
            self.deliver_unflagged_frame_views_to_vm_lanes(
                local_batches.target(index),
                batch.iter().copied(),
                true,
                0,
            );
        }
        self.flush_external_tx_borrowed(external_frames.as_slice(), transmit_external);
    }

    fn append_retained_local_leases(
        &mut self,
        source_vm: VmId,
        leases: &[GuestPacketLease],
        local_frames: &mut Vec<RetainedLocalLease>,
        local_releases: &mut Vec<RetainedLocalRelease>,
        release_scratch: &mut Vec<PacketTxHostRelease>,
    ) {
        for lease in leases.iter().copied() {
            local_frames.push(RetainedLocalLease { source_vm, lease });
            if local_frames.len() >= PACKET_LANE_INLINE_CAP {
                self.flush_retained_local_batch(local_frames, local_releases, release_scratch);
            }
        }
    }

    fn flush_retained_local_batch(
        &mut self,
        frames: &mut Vec<RetainedLocalLease>,
        releases: &mut Vec<RetainedLocalRelease>,
        release_scratch: &mut Vec<PacketTxHostRelease>,
    ) {
        if frames.is_empty() {
            return;
        }

        let mut sources = InlineVmSet::new();
        for frame in frames.iter() {
            sources.push_unique(frame.source_vm);
        }
        self.stats.vm_tx_global_staged_passes =
            self.stats.vm_tx_global_staged_passes.saturating_add(1);
        if frames.len() >= PACKET_LANE_INLINE_CAP {
            self.stats.vm_tx_global_staged_full_passes =
                self.stats.vm_tx_global_staged_full_passes.saturating_add(1);
        }
        self.stats.vm_tx_global_staged_frames = self
            .stats
            .vm_tx_global_staged_frames
            .saturating_add(frames.len() as u64);
        self.stats.vm_tx_global_staged_sources = self
            .stats
            .vm_tx_global_staged_sources
            .saturating_add(sources.iter().count() as u64);
        self.stats.vm_tx_global_staged_max_frames = self
            .stats
            .vm_tx_global_staged_max_frames
            .max(frames.len() as u64);

        let route_timing = self.timing_start();
        let old_retained_route_batch_active = self.retained_route_batch_active;
        self.retained_route_batch_active = true;
        self.route_retained_leased_local_sweep_batch(frames.as_slice(), releases);
        self.retained_route_batch_active = old_retained_route_batch_active;
        self.record_route_timing(route_timing);

        if !releases.is_empty() {
            let release_timing = self.timing_start();
            self.publish_retained_local_release_tokens(releases.as_slice(), release_scratch);
            self.record_release_timing(release_timing);
            releases.clear();
        }
        frames.clear();
    }

    fn flush_pending_retained_local_batch(&mut self) {
        let mut frames = std::mem::take(&mut self.retained_local_frames);
        if frames.is_empty() {
            self.retained_local_frames = frames;
            return;
        }

        let mut releases = std::mem::take(&mut self.retained_local_releases);
        let mut release_scratch = std::mem::take(&mut self.retained_lease_releases);
        releases.clear();
        release_scratch.clear();
        self.flush_retained_local_batch(&mut frames, &mut releases, &mut release_scratch);
        self.retained_local_frames = frames;
        self.retained_local_releases = releases;
        self.retained_lease_releases = release_scratch;
    }

    fn publish_retained_local_release_tokens(
        &mut self,
        releases: &[RetainedLocalRelease],
        scratch: &mut Vec<PacketTxHostRelease>,
    ) {
        let mut sources = InlineVmSet::new();
        for release in releases {
            sources.push_unique(release.source_vm);
        }
        if sources.overflowed {
            let mut index = 0;
            while index < releases.len() {
                let source_vm = releases[index].source_vm;
                scratch.clear();
                while index < releases.len() && releases[index].source_vm == source_vm {
                    scratch.push(releases[index].release);
                    index += 1;
                }
                if scratch.is_empty() {
                    continue;
                }
                if let Some(backend_handle) = self.vms.get(&source_vm).map(|vm| vm.backend.clone())
                {
                    let published = backend_handle
                        .lock()
                        .unwrap()
                        .publish_packet_tx_host_release_tokens(scratch.iter().copied());
                    let _ = (source_vm, published);
                }
            }
            scratch.clear();
            return;
        }
        for source_vm in sources.iter() {
            scratch.clear();
            for release in releases
                .iter()
                .filter(|release| release.source_vm == source_vm)
            {
                scratch.push(release.release);
            }
            if scratch.is_empty() {
                continue;
            }
            if let Some(backend_handle) = self.vms.get(&source_vm).map(|vm| vm.backend.clone()) {
                let published = backend_handle
                    .lock()
                    .unwrap()
                    .publish_packet_tx_host_release_tokens(scratch.iter().copied());
                let _ = (source_vm, published);
            }
        }
        scratch.clear();
    }

    fn publish_retained_local_release_token(&mut self, release: RetainedLocalRelease) {
        if let Some(backend_handle) = self
            .vms
            .get(&release.source_vm)
            .map(|vm| vm.backend.clone())
        {
            let published = backend_handle
                .lock()
                .unwrap()
                .publish_packet_tx_host_release_tokens(core::iter::once(release.release));
            let _ = (release.source_vm, published);
        }
    }

    fn route_retained_leased_local_sweep_batch(
        &mut self,
        frames: &[RetainedLocalLease],
        release_tokens: &mut Vec<RetainedLocalRelease>,
    ) {
        if frames.is_empty() {
            return;
        }

        let mut tx_bytes = 0u64;
        let mut callback_mix = PacketFrameMix::default();
        for retained in frames {
            tx_bytes = tx_bytes.saturating_add(retained.lease.len() as u64);
            if self.packet_frame_mix_counters {
                let frame = unsafe { retained.lease.as_ref() };
                callback_mix.record_frame(frame.data);
            }
        }
        self.stats.vm_tx_frames = self.stats.vm_tx_frames.saturating_add(frames.len() as u64);
        self.stats.vm_tx_bytes = self.stats.vm_tx_bytes.saturating_add(tx_bytes);
        if self.packet_frame_mix_counters {
            self.stats.record_vm_tx_callback_mix_summary(callback_mix);
        }

        let local_rx_flags = self.local_rx_flags();
        let mut direct_batches = InlineDirectRetainedTargetLaneBatches::new();
        let mut cached_dst_mac: Option<[u8; 6]> = None;
        let mut cached_target: Option<VmId> = None;
        let mut cached_backend: Option<NetBackendHandle> = None;
        let mut cached_lane_count = 0usize;

        for retained in frames {
            let source_vm = retained.source_vm;
            // Safety: the source retained Packet slot is not released back to
            // FluxOS until target RX consumes it, retry storage owns a copy, or
            // the frame is copied into the external queue.
            let frame = unsafe { retained.lease.as_ref() };
            let dst_mac = ethernet_dst(frame.data);
            let release = retained
                .lease
                .host_release
                .map(|release| RetainedLocalRelease { source_vm, release });
            let local_view = RetainedLocalFrameView {
                data: frame.data,
                flow_hash_hint: frame.flow_hash_hint,
                release,
            };
            let borrowed_view = PacketUnflaggedFrameView {
                data: frame.data,
                flow_hash_hint: frame.flow_hash_hint,
            };
            let cached_route = (!self.packet_local_ip_targets && cached_dst_mac == dst_mac)
                .then_some(())
                .and_then(|_| {
                    let target = cached_target?;
                    (target != source_vm).then_some((
                        target,
                        cached_backend.as_ref()?.clone(),
                        cached_lane_count,
                    ))
                });
            let local_route = cached_route.or_else(|| {
                let target_vm =
                    self.local_unicast_target(source_vm, frame.data, dst_mac, frame.dst_ipv4_hint)?;
                let (backend_handle, lane_count) = self
                    .vms
                    .get(&target_vm)
                    .map(|vm| (vm.backend.clone(), vm.lane_count.max(1)))?;
                if !self.packet_local_ip_targets {
                    cached_dst_mac = dst_mac;
                    cached_target = Some(target_vm);
                    cached_backend = Some(backend_handle.clone());
                    cached_lane_count = lane_count;
                }
                Some((target_vm, backend_handle, lane_count))
            });
            if let Some((target_vm, backend_handle, lane_count)) = local_route {
                self.stats.local_switch_frames = self.stats.local_switch_frames.saturating_add(1);
                self.stats.local_switch_bytes = self
                    .stats
                    .local_switch_bytes
                    .saturating_add(frame.data.len() as u64);
                if self.queue_direct_retained_target_batches(
                    &mut direct_batches,
                    target_vm,
                    local_view,
                    backend_handle.clone(),
                    lane_count,
                    local_rx_flags,
                    release_tokens,
                ) {
                    continue;
                }
                self.stats.local_target_direct_lane_batch_fallbacks = self
                    .stats
                    .local_target_direct_lane_batch_fallbacks
                    .saturating_add(1);
                self.flush_direct_retained_target_batches(
                    &mut direct_batches,
                    local_rx_flags,
                    DirectLaneFlushReason::Fallback,
                    release_tokens,
                );
                if self.queue_direct_retained_target_batches(
                    &mut direct_batches,
                    target_vm,
                    local_view,
                    backend_handle.clone(),
                    lane_count,
                    local_rx_flags,
                    release_tokens,
                ) {
                    continue;
                }
                let mix = self
                    .packet_frame_mix_counters
                    .then(|| PacketFrameMix::from_frame(frame.data));
                self.stats.record_local_target_batch_flush(1, false, mix);
                self.deliver_unflagged_frame_views_to_vm_lanes(
                    target_vm,
                    core::iter::once(borrowed_view),
                    true,
                    local_rx_flags,
                );
                if let Some(release) = release {
                    release_tokens.push(release);
                }
                continue;
            }

            if is_broadcast(dst_mac) {
                if direct_batches.len() != 0 {
                    self.stats.local_target_direct_lane_batch_fallbacks = self
                        .stats
                        .local_target_direct_lane_batch_fallbacks
                        .saturating_add(1);
                    self.flush_direct_retained_target_batches(
                        &mut direct_batches,
                        local_rx_flags,
                        DirectLaneFlushReason::Broadcast,
                        release_tokens,
                    );
                }
                let mut local_targets = InlineVmSet::new();
                for target in self.vms.keys().copied() {
                    if target != source_vm {
                        local_targets.push_unique(target);
                    }
                }
                for target_vm in local_targets.iter() {
                    self.deliver_unflagged_frame_views_to_vm_lanes(
                        target_vm,
                        core::iter::once(borrowed_view),
                        true,
                        local_rx_flags,
                    );
                }
                self.enqueue_external_tx_borrowed(frame);
                if let Some(release) = release {
                    release_tokens.push(release);
                }
                continue;
            }

            self.enqueue_external_tx_borrowed(frame);
            if let Some(release) = release {
                release_tokens.push(release);
            }
        }
        self.flush_direct_retained_target_batches(
            &mut direct_batches,
            local_rx_flags,
            DirectLaneFlushReason::End,
            release_tokens,
        );
    }

    fn queue_direct_retained_target_batches<'a>(
        &mut self,
        by_target: &mut InlineDirectRetainedTargetLaneBatches<'a>,
        target_vm: VmId,
        frame: RetainedLocalFrameView<'a>,
        backend_handle: NetBackendHandle,
        lane_count: usize,
        rx_flags: u16,
        release_tokens: &mut Vec<RetainedLocalRelease>,
    ) -> bool {
        let Some(index) = by_target.get_or_insert(target_vm, backend_handle.clone(), lane_count)
        else {
            return false;
        };
        self.queue_direct_retained_target_lane_batch(
            target_vm,
            frame,
            by_target.batch_mut(index),
            &backend_handle,
            rx_flags,
            release_tokens,
        );
        by_target.record_frame(index, frame.data, self.packet_frame_mix_counters);
        true
    }

    fn flush_direct_retained_target_batches<'a>(
        &mut self,
        by_target: &mut InlineDirectRetainedTargetLaneBatches<'a>,
        rx_flags: u16,
        reason: DirectLaneFlushReason,
        release_tokens: &mut Vec<RetainedLocalRelease>,
    ) {
        for index in 0..by_target.len() {
            let Some(backend_handle) = by_target.backend(index) else {
                continue;
            };
            let frame_count = by_target.frame_count(index);
            if frame_count == 0 {
                continue;
            }
            let recorded_mix = self
                .packet_frame_mix_counters
                .then_some(by_target.mix(index));
            self.stats
                .record_local_target_batch_flush(frame_count, false, recorded_mix);
            self.stats
                .record_local_target_direct_lane_batch(frame_count, reason);
            let timing = self.timing_start();
            self.flush_retained_local_lane_batches_with_backpressure(
                by_target.target(index),
                by_target.batch(index),
                true,
                backend_handle,
                rx_flags,
                release_tokens,
            );
            self.record_route_direct_flush_timing(timing);
        }
        by_target.clear();
    }

    fn queue_direct_retained_target_lane_batch<'a>(
        &mut self,
        target_vm: VmId,
        frame: RetainedLocalFrameView<'a>,
        lane_batches: &mut InlineLaneRetainedLocalBatches<'a>,
        backend_handle: &NetBackendHandle,
        rx_flags: u16,
        release_tokens: &mut Vec<RetainedLocalRelease>,
    ) {
        if let Some(lane) = self.cached_rx_lane_index_for_flow_hint(
            target_vm,
            frame.data,
            frame.flow_hash_hint,
            lane_batches.lane_count(),
        ) {
            self.queue_direct_retained_target_lane(
                target_vm,
                lane,
                frame,
                lane_batches,
                backend_handle,
                rx_flags,
                release_tokens,
            );
            return;
        }

        let timing = self.timing_start();
        for lane in self
            .rx_lanes_for_frame(target_vm, frame.data, frame.flow_hash_hint)
            .iter()
        {
            self.queue_direct_retained_target_lane(
                target_vm,
                lane,
                frame,
                lane_batches,
                backend_handle,
                rx_flags,
                release_tokens,
            );
        }
        self.record_route_direct_queue_timing(timing);
    }

    fn queue_direct_retained_target_lane<'a>(
        &mut self,
        target_vm: VmId,
        lane: usize,
        frame: RetainedLocalFrameView<'a>,
        lane_batches: &mut InlineLaneRetainedLocalBatches<'a>,
        backend_handle: &NetBackendHandle,
        rx_flags: u16,
        release_tokens: &mut Vec<RetainedLocalRelease>,
    ) {
        if lane >= lane_batches.lane_count() {
            return;
        }
        if !lane_batches.push(lane, frame) {
            self.stats.rx_lane_batch_full_flushes =
                self.stats.rx_lane_batch_full_flushes.saturating_add(1);
            self.stats
                .record_local_target_direct_lane_full_flush(lane_batches.batch(lane).len());
            self.flush_retained_local_lane_batches_with_backpressure(
                target_vm,
                lane_batches,
                true,
                backend_handle,
                rx_flags,
                release_tokens,
            );
            lane_batches.clear();
            let _ = lane_batches.push(lane, frame);
        }
    }

    fn queue_direct_unflagged_target_lane_batch<'a>(
        &mut self,
        target_vm: VmId,
        frame: PacketUnflaggedFrameView<'a>,
        lane_batches: &mut InlineLaneSliceBatches<'a>,
        backend_handle: &NetBackendHandle,
        rx_flags: u16,
    ) {
        if let Some(lane) = self.cached_rx_lane_index_for_flow_hint(
            target_vm,
            frame.data,
            frame.flow_hash_hint,
            lane_batches.lane_count(),
        ) {
            self.queue_direct_unflagged_target_lane(
                target_vm,
                lane,
                frame.data,
                lane_batches,
                backend_handle,
                rx_flags,
            );
            return;
        }

        let timing = self.timing_start();
        for lane in self
            .rx_lanes_for_frame(target_vm, frame.data, frame.flow_hash_hint)
            .iter()
        {
            self.queue_direct_unflagged_target_lane(
                target_vm,
                lane,
                frame.data,
                lane_batches,
                backend_handle,
                rx_flags,
            );
        }
        self.record_route_direct_queue_timing(timing);
    }

    fn queue_direct_unflagged_target_lane<'a>(
        &mut self,
        target_vm: VmId,
        lane: usize,
        frame: &'a [u8],
        lane_batches: &mut InlineLaneSliceBatches<'a>,
        backend_handle: &NetBackendHandle,
        rx_flags: u16,
    ) {
        if lane >= lane_batches.lane_count() {
            return;
        }
        if !lane_batches.push(lane, frame) {
            self.stats.rx_lane_batch_full_flushes =
                self.stats.rx_lane_batch_full_flushes.saturating_add(1);
            self.stats
                .record_local_target_direct_lane_full_flush(lane_batches.batch(lane).len());
            self.flush_lane_slice_batch_with_backpressure(
                target_vm,
                lane,
                lane_batches.batch(lane),
                true,
                backend_handle,
                rx_flags,
            );
            lane_batches.clear_lane(lane);
            let _ = lane_batches.push(lane, frame);
        }
    }

    fn flush_direct_unflagged_target_lane_batch<'a>(
        &mut self,
        target_vm: &mut Option<VmId>,
        target_mac: &mut Option<[u8; 6]>,
        backend_handle: &mut Option<NetBackendHandle>,
        lane_batches: &mut Option<InlineLaneSliceBatches<'a>>,
        frame_count: &mut usize,
        mix: &mut PacketFrameMix,
        rx_flags: u16,
        reason: DirectLaneFlushReason,
    ) {
        let Some(target) = target_vm.take() else {
            *target_mac = None;
            return;
        };
        let timing = self.timing_start();
        let Some(backend_handle) = backend_handle.take() else {
            *target_mac = None;
            *frame_count = 0;
            *mix = PacketFrameMix::default();
            return;
        };
        let Some(lane_batches) = lane_batches.take() else {
            *target_mac = None;
            *frame_count = 0;
            *mix = PacketFrameMix::default();
            return;
        };
        let recorded_mix = self.packet_frame_mix_counters.then_some(*mix);
        self.stats
            .record_local_target_batch_flush(*frame_count, false, recorded_mix);
        self.stats
            .record_local_target_direct_lane_batch(*frame_count, reason);
        self.flush_lane_slice_batches_with_backpressure(
            target,
            &lane_batches,
            true,
            &backend_handle,
            rx_flags,
        );
        *target_mac = None;
        *frame_count = 0;
        *mix = PacketFrameMix::default();
        self.record_route_direct_flush_timing(timing);
    }

    fn local_unicast_target(
        &mut self,
        source_vm: VmId,
        frame: &[u8],
        dst_mac: Option<[u8; 6]>,
        dst_ipv4_hint: Option<u32>,
    ) -> Option<VmId> {
        let timing = self.timing_start();
        let target = self.local_unicast_target_inner(source_vm, frame, dst_mac, dst_ipv4_hint);
        self.record_route_target_lookup_timing(timing);
        target
    }

    fn local_unicast_target_inner(
        &mut self,
        source_vm: VmId,
        frame: &[u8],
        dst_mac: Option<[u8; 6]>,
        dst_ipv4_hint: Option<u32>,
    ) -> Option<VmId> {
        let hinted_dst_ip = dst_ipv4_hint.or_else(|| {
            (self.packet_local_ip_targets && !is_broadcast(dst_mac) && !is_multicast(dst_mac))
                .then(|| ipv4_dst_addr(frame))
                .flatten()
        });
        if let Some(dst_ip) = hinted_dst_ip
            && !is_broadcast(dst_mac)
            && !is_multicast(dst_mac)
        {
            self.stats.local_ip_target_candidates =
                self.stats.local_ip_target_candidates.saturating_add(1);
            if let Some(target_vm) = self.ip_to_vm.get(&dst_ip).copied()
                && target_vm != source_vm
            {
                let target_mac = self.vms.get(&target_vm).map(|vm| vm.config.mac);
                if target_mac == dst_mac {
                    self.stats.local_ip_target_hits =
                        self.stats.local_ip_target_hits.saturating_add(1);
                    return Some(target_vm);
                }
                self.stats.local_ip_target_mac_mismatches =
                    self.stats.local_ip_target_mac_mismatches.saturating_add(1);
            } else {
                self.stats.local_ip_target_misses =
                    self.stats.local_ip_target_misses.saturating_add(1);
            }
        }
        let target_vm = self.mac_to_vm.get(&dst_mac?)?;
        (*target_vm != source_vm).then_some(*target_vm)
    }

    fn queue_borrowed_local_target_batch<'a>(
        &mut self,
        by_target: &mut InlineTargetViewBatches<'a>,
        target_vm: VmId,
        frame: PacketFrameView<'a>,
    ) {
        match by_target.push(target_vm, frame) {
            TargetBatchPush::Queued => {}
            TargetBatchPush::BatchFull(index) => {
                let target = by_target.target(index);
                let batch = by_target.batch(index);
                let mix = self
                    .packet_frame_mix_counters
                    .then(|| PacketFrameMix::from_frame_views(batch));
                self.stats
                    .record_local_target_batch_flush(batch.len(), true, mix);
                self.deliver_frame_views_to_vm_lanes(target, batch.iter().copied(), true);
                by_target.clear_batch(index);
                let _ = by_target.push(target_vm, frame);
            }
            TargetBatchPush::TargetsFull => {
                self.stats.local_target_batch_target_overflows = self
                    .stats
                    .local_target_batch_target_overflows
                    .saturating_add(1);
                let mix = self
                    .packet_frame_mix_counters
                    .then(|| PacketFrameMix::from_frame(frame.data));
                self.stats.record_local_target_batch_flush(1, false, mix);
                self.deliver_frame_views_to_vm_lanes(target_vm, std::iter::once(frame), true);
            }
        }
    }

    fn queue_borrowed_local_target_unflagged_batch<'a>(
        &mut self,
        by_target: &mut InlineTargetUnflaggedViewBatches<'a>,
        target_vm: VmId,
        frame: PacketUnflaggedFrameView<'a>,
        rx_flags: u16,
    ) {
        match by_target.push(target_vm, frame) {
            TargetBatchPush::Queued => {}
            TargetBatchPush::BatchFull(index) => {
                let target = by_target.target(index);
                let batch = by_target.batch(index);
                let mix = self
                    .packet_frame_mix_counters
                    .then(|| PacketFrameMix::from_unflagged_frame_views(batch));
                self.stats
                    .record_local_target_batch_flush(batch.len(), true, mix);
                self.deliver_unflagged_frame_views_to_vm_lanes(
                    target,
                    batch.iter().copied(),
                    true,
                    rx_flags,
                );
                by_target.clear_batch(index);
                let _ = by_target.push(target_vm, frame);
            }
            TargetBatchPush::TargetsFull => {
                self.stats.local_target_batch_target_overflows = self
                    .stats
                    .local_target_batch_target_overflows
                    .saturating_add(1);
                let mix = self
                    .packet_frame_mix_counters
                    .then(|| PacketFrameMix::from_frame(frame.data));
                self.stats.record_local_target_batch_flush(1, false, mix);
                self.deliver_unflagged_frame_views_to_vm_lanes(
                    target_vm,
                    std::iter::once(frame),
                    true,
                    rx_flags,
                );
            }
        }
    }

    fn push_external_tx_borrowed<'a>(
        &mut self,
        frame: GuestPacketRef<'a>,
        batch: &mut InlinePacketRefBatch<'a>,
        transmit_external: &mut impl FnMut(&[GuestPacketRef<'_>]) -> usize,
    ) {
        if !batch.push(frame) {
            self.flush_external_tx_borrowed(batch.as_slice(), transmit_external);
            batch.clear();
            let _ = batch.push(frame);
        }
    }

    fn flush_external_tx_borrowed(
        &mut self,
        frames: &[GuestPacketRef<'_>],
        transmit_external: &mut impl FnMut(&[GuestPacketRef<'_>]) -> usize,
    ) {
        if frames.is_empty() {
            return;
        }

        let consumed = transmit_external(frames).min(frames.len());
        if consumed > 0 {
            let consumed_bytes = frames.iter().take(consumed).fold(0u64, |acc, frame| {
                acc.saturating_add(frame.data.len() as u64)
            });
            self.stats.external_tx_borrowed_direct_frames = self
                .stats
                .external_tx_borrowed_direct_frames
                .saturating_add(consumed as u64);
            self.stats.external_tx_borrowed_direct_bytes = self
                .stats
                .external_tx_borrowed_direct_bytes
                .saturating_add(consumed_bytes);
            self.stats.external_tx_borrowed_direct_bursts = self
                .stats
                .external_tx_borrowed_direct_bursts
                .saturating_add(1);
            if consumed < frames.len() {
                self.stats.external_tx_borrowed_direct_partial_bursts = self
                    .stats
                    .external_tx_borrowed_direct_partial_bursts
                    .saturating_add(1);
            }
        }

        for frame in frames.iter().skip(consumed) {
            self.enqueue_external_tx_borrowed(*frame);
        }
    }

    fn enqueue_external_tx_borrowed(&mut self, frame: GuestPacketRef<'_>) {
        self.stats.external_copied_frames = self.stats.external_copied_frames.saturating_add(1);
        self.stats.external_copied_bytes = self
            .stats
            .external_copied_bytes
            .saturating_add(frame.data.len() as u64);
        let owned = self.copy_external_tx_frame(frame);
        self.enqueue_external_tx(owned);
    }

    fn copy_external_tx_frame(&mut self, frame: GuestPacketRef<'_>) -> GuestPacketFrame {
        let mut data = self.take_external_tx_frame(frame.data.len());
        data.extend_from_slice(frame.data);
        GuestPacketFrame {
            data,
            flags: frame.flags,
            queue_id: frame.queue_id,
        }
    }

    fn take_external_tx_frame(&mut self, len: usize) -> Vec<u8> {
        if let Some(mut data) = self.external_tx_frame_pool.pop() {
            self.stats.external_tx_pool_hits = self.stats.external_tx_pool_hits.saturating_add(1);
            data.clear();
            if data.capacity() < len {
                self.stats.external_tx_pool_grows =
                    self.stats.external_tx_pool_grows.saturating_add(1);
                data.reserve(len - data.capacity());
            }
            data
        } else {
            self.stats.external_tx_pool_misses =
                self.stats.external_tx_pool_misses.saturating_add(1);
            Vec::with_capacity(len)
        }
    }

    pub fn recycle_external_tx_frames<I>(&mut self, frames: I)
    where
        I: IntoIterator<Item = GuestPacketFrame>,
    {
        for frame in frames {
            self.recycle_external_tx_frame(frame);
        }
    }

    fn recycle_external_tx_frame(&mut self, mut frame: GuestPacketFrame) {
        frame.data.clear();
        if self.external_tx_frame_pool.len() >= MAX_EXTERNAL_TX_FRAME_POOL {
            self.stats.external_tx_pool_drops = self.stats.external_tx_pool_drops.saturating_add(1);
            return;
        }
        self.external_tx_frame_pool.push(frame.data);
        self.stats.external_tx_pool_returns = self.stats.external_tx_pool_returns.saturating_add(1);
        self.stats.external_tx_pool_high_water = self
            .stats
            .external_tx_pool_high_water
            .max(self.external_tx_frame_pool.len());
    }

    fn enqueue_external_tx(&mut self, frame: GuestPacketFrame) {
        if self.external_tx.len() >= MAX_EXTERNAL_TX_QUEUE {
            self.stats.dropped_frames = self.stats.dropped_frames.saturating_add(1);
            self.stats.dropped_bytes = self
                .stats
                .dropped_bytes
                .saturating_add(frame.data.len() as u64);
            self.recycle_external_tx_frame(frame);
            return;
        }
        if self.drop_or_replace_redundant_ack(&frame) {
            self.recycle_external_tx_frame(frame);
            return;
        }
        let len = frame.data.len() as u64;
        self.external_tx.push_back(frame);
        self.stats.external_tx_frames = self.stats.external_tx_frames.saturating_add(1);
        self.stats.external_tx_bytes = self.stats.external_tx_bytes.saturating_add(len);
        self.stats.external_tx_queue_high_water = self
            .stats
            .external_tx_queue_high_water
            .max(self.external_tx.len());
    }

    fn drop_or_replace_redundant_ack(&mut self, frame: &GuestPacketFrame) -> bool {
        let Some(meta) = tcp_ipv4_frame_meta(&frame.data) else {
            return false;
        };
        let scan_start = self
            .external_tx
            .len()
            .saturating_sub(MAX_EXTERNAL_TX_ACK_SCAN);
        // Keep enqueue work bounded when the DPDK-facing retry queue is backpressured.
        // Older redundant ACKs can still drain normally.
        if meta.is_pure_ack()
            && (scan_start..self.external_tx.len()).any(|idx| {
                self.external_tx
                    .get(idx)
                    .and_then(|queued| tcp_ipv4_frame_meta(&queued.data))
                    .is_some_and(|queued_meta| queued_meta.covers_pure_ack(meta))
            })
        {
            self.stats.external_tx_redundant_ack_drops =
                self.stats.external_tx_redundant_ack_drops.saturating_add(1);
            return true;
        }
        if !meta.has_payload() {
            return false;
        }
        let mut idx = self.external_tx.len();
        while idx > scan_start {
            idx -= 1;
            let Some(candidate_meta) = self
                .external_tx
                .get(idx)
                .and_then(|queued| tcp_ipv4_frame_meta(&queued.data))
            else {
                continue;
            };
            if meta.supersedes_pure_ack(candidate_meta) {
                let Some(removed) = self.external_tx.remove(idx) else {
                    continue;
                };
                self.stats.external_tx_redundant_ack_drops =
                    self.stats.external_tx_redundant_ack_drops.saturating_add(1);
                self.stats.external_tx_frames = self.stats.external_tx_frames.saturating_sub(1);
                self.stats.external_tx_bytes = self
                    .stats
                    .external_tx_bytes
                    .saturating_sub(removed.data.len() as u64);
                self.recycle_external_tx_frame(removed);
            }
        }
        false
    }

    #[cfg(test)]
    fn deliver_to_vm(&mut self, vm_id: VmId, frame: &[u8]) {
        self.deliver_external_batch_to_vm(vm_id, &[frame]);
    }

    #[cfg(test)]
    fn deliver_local_one_to_vm(&mut self, vm_id: VmId, frame: &[u8]) {
        let rx_flags = self.local_rx_flags();
        self.deliver_frame_views_to_vm_lanes(
            vm_id,
            core::iter::once(PacketFrameView {
                data: frame,
                rx_flags,
                flow_hash_hint: None,
            }),
            true,
        );
    }

    fn deliver_external_batch_to_vm(&mut self, vm_id: VmId, frames: &[&[u8]]) {
        self.deliver_frame_slices_to_vm_lanes(vm_id, frames.iter().copied(), false);
    }

    fn deliver_external_one_to_vm(&mut self, vm_id: VmId, frame: &[u8]) {
        self.deliver_one_frame_slice_to_vm_lanes(vm_id, frame, false);
    }

    fn deliver_frame_slices_to_vm_lanes<'a>(
        &mut self,
        vm_id: VmId,
        frames: impl IntoIterator<Item = &'a [u8]>,
        count_borrowed_local: bool,
    ) {
        let Some((backend_handle, lane_count)) = self
            .vms
            .get(&vm_id)
            .map(|vm| (vm.backend.clone(), vm.lane_count.max(1)))
        else {
            let mut dropped_frames = 0u64;
            let mut dropped_bytes = 0u64;
            for frame in frames {
                dropped_frames = dropped_frames.saturating_add(1);
                dropped_bytes = dropped_bytes.saturating_add(frame.len() as u64);
            }
            self.stats.dropped_frames = self.stats.dropped_frames.saturating_add(dropped_frames);
            self.stats.dropped_bytes = self.stats.dropped_bytes.saturating_add(dropped_bytes);
            return;
        };

        let mut lane_batches = InlineLaneSliceBatches::new(lane_count);
        for frame in frames {
            for lane in self.rx_lanes_for_frame(vm_id, frame, None).iter() {
                if lane >= lane_batches.lane_count() {
                    continue;
                }
                if !lane_batches.push(lane, frame) {
                    self.stats.rx_lane_batch_full_flushes =
                        self.stats.rx_lane_batch_full_flushes.saturating_add(1);
                    self.flush_lane_slice_batch_with_backpressure(
                        vm_id,
                        lane,
                        lane_batches.batch(lane),
                        count_borrowed_local,
                        &backend_handle,
                        0,
                    );
                    lane_batches.clear_lane(lane);
                    let _ = lane_batches.push(lane, frame);
                }
            }
        }

        self.flush_lane_slice_batches_with_backpressure(
            vm_id,
            &lane_batches,
            count_borrowed_local,
            &backend_handle,
            0,
        );
    }

    fn deliver_unflagged_frame_views_to_vm_lanes<'a>(
        &mut self,
        vm_id: VmId,
        frames: impl IntoIterator<Item = PacketUnflaggedFrameView<'a>>,
        count_borrowed_local: bool,
        rx_flags: u16,
    ) {
        let Some((backend_handle, lane_count)) = self
            .vms
            .get(&vm_id)
            .map(|vm| (vm.backend.clone(), vm.lane_count.max(1)))
        else {
            let mut dropped_frames = 0u64;
            let mut dropped_bytes = 0u64;
            for frame in frames {
                dropped_frames = dropped_frames.saturating_add(1);
                dropped_bytes = dropped_bytes.saturating_add(frame.data.len() as u64);
            }
            self.stats.dropped_frames = self.stats.dropped_frames.saturating_add(dropped_frames);
            self.stats.dropped_bytes = self.stats.dropped_bytes.saturating_add(dropped_bytes);
            return;
        };

        let mut lane_batches = InlineLaneSliceBatches::new(lane_count);
        for frame in frames {
            for lane in self
                .rx_lanes_for_frame(vm_id, frame.data, frame.flow_hash_hint)
                .iter()
            {
                if lane >= lane_batches.lane_count() {
                    continue;
                }
                if !lane_batches.push(lane, frame.data) {
                    self.stats.rx_lane_batch_full_flushes =
                        self.stats.rx_lane_batch_full_flushes.saturating_add(1);
                    self.flush_lane_slice_batch_with_backpressure(
                        vm_id,
                        lane,
                        lane_batches.batch(lane),
                        count_borrowed_local,
                        &backend_handle,
                        rx_flags,
                    );
                    lane_batches.clear_lane(lane);
                    let _ = lane_batches.push(lane, frame.data);
                }
            }
        }

        self.flush_lane_slice_batches_with_backpressure(
            vm_id,
            &lane_batches,
            count_borrowed_local,
            &backend_handle,
            rx_flags,
        );
    }

    fn deliver_frame_views_to_vm_lanes<'a>(
        &mut self,
        vm_id: VmId,
        frames: impl IntoIterator<Item = PacketFrameView<'a>>,
        count_borrowed_local: bool,
    ) {
        let Some((backend_handle, lane_count)) = self
            .vms
            .get(&vm_id)
            .map(|vm| (vm.backend.clone(), vm.lane_count.max(1)))
        else {
            let mut dropped_frames = 0u64;
            let mut dropped_bytes = 0u64;
            for frame in frames {
                dropped_frames = dropped_frames.saturating_add(1);
                dropped_bytes = dropped_bytes.saturating_add(frame.data.len() as u64);
            }
            self.stats.dropped_frames = self.stats.dropped_frames.saturating_add(dropped_frames);
            self.stats.dropped_bytes = self.stats.dropped_bytes.saturating_add(dropped_bytes);
            return;
        };

        let mut slice_lane_batches = InlineLaneSliceBatches::new(lane_count);
        let mut flagged_lane_batches = InlineLaneFrameBatches::new(lane_count);
        for frame in frames {
            for lane in self
                .rx_lanes_for_frame(vm_id, frame.data, frame.flow_hash_hint)
                .iter()
            {
                if lane >= slice_lane_batches.lane_count() {
                    continue;
                }
                if frame.rx_flags == 0 {
                    if !flagged_lane_batches.batches[lane].is_empty() {
                        self.flush_lane_frame_batch_with_backpressure(
                            vm_id,
                            lane,
                            flagged_lane_batches.batch(lane),
                            count_borrowed_local,
                            &backend_handle,
                        );
                        flagged_lane_batches.clear_lane(lane);
                    }
                    if !slice_lane_batches.push(lane, frame.data) {
                        self.stats.rx_lane_batch_full_flushes =
                            self.stats.rx_lane_batch_full_flushes.saturating_add(1);
                        self.flush_lane_slice_batch_with_backpressure(
                            vm_id,
                            lane,
                            slice_lane_batches.batch(lane),
                            count_borrowed_local,
                            &backend_handle,
                            0,
                        );
                        slice_lane_batches.clear_lane(lane);
                        let _ = slice_lane_batches.push(lane, frame.data);
                    }
                } else {
                    if !slice_lane_batches.batch(lane).is_empty() {
                        self.flush_lane_slice_batch_with_backpressure(
                            vm_id,
                            lane,
                            slice_lane_batches.batch(lane),
                            count_borrowed_local,
                            &backend_handle,
                            0,
                        );
                        slice_lane_batches.clear_lane(lane);
                    }
                    if !flagged_lane_batches.push(lane, frame) {
                        self.stats.rx_lane_batch_full_flushes =
                            self.stats.rx_lane_batch_full_flushes.saturating_add(1);
                        self.flush_lane_frame_batch_with_backpressure(
                            vm_id,
                            lane,
                            flagged_lane_batches.batch(lane),
                            count_borrowed_local,
                            &backend_handle,
                        );
                        flagged_lane_batches.clear_lane(lane);
                        let _ = flagged_lane_batches.push(lane, frame);
                    }
                }
            }
        }

        self.flush_lane_slice_batches_with_backpressure(
            vm_id,
            &slice_lane_batches,
            count_borrowed_local,
            &backend_handle,
            0,
        );
        self.flush_lane_frame_batches_with_backpressure(
            vm_id,
            &flagged_lane_batches,
            count_borrowed_local,
            &backend_handle,
        );
    }

    fn flush_lane_frame_batch_with_backpressure(
        &mut self,
        vm_id: VmId,
        lane: usize,
        batch: &[PacketFrameView<'_>],
        count_borrowed_local: bool,
        backend_handle: &NetBackendHandle,
    ) {
        if batch.is_empty() {
            return;
        }
        self.deliver_rx_batch_with_backend(
            vm_id,
            lane,
            batch,
            count_borrowed_local,
            backend_handle,
        );
    }

    fn flush_lane_frame_batches_with_backpressure(
        &mut self,
        vm_id: VmId,
        lane_batches: &InlineLaneFrameBatches<'_>,
        count_borrowed_local: bool,
        backend_handle: &NetBackendHandle,
    ) {
        let mut has_work = false;
        for lane in 0..lane_batches.lane_count {
            if !lane_batches.batch(lane).is_empty() {
                has_work = true;
                break;
            }
        }
        if !has_work {
            return;
        }

        let timing = self.timing_start();
        self.stats.record_rx_backend_lock_acquire();
        let mut outcomes = [RxDeliveryOutcome::default(); PACKET_LANE_INLINE_CAP];
        let mut outcome_len = 0usize;
        {
            let mut backend = backend_handle.lock().unwrap();
            for lane in 0..lane_batches.lane_count {
                let batch = lane_batches.batch(lane);
                if batch.is_empty() {
                    continue;
                }
                let fast_wake_suppression = self.rx_fast_wake_suppression(vm_id, Some(lane));
                outcomes[outcome_len] = self.stage_rx_frame_batch_with_locked_backend(
                    lane,
                    batch,
                    &mut backend,
                    fast_wake_suppression,
                );
                outcome_len += 1;
            }
            self.publish_staged_rx_outcomes_with_locked_backend(
                &mut backend,
                &mut outcomes[..outcome_len],
            );
        }

        let mut delivered_frames = 0usize;
        for outcome in outcomes.iter().take(outcome_len).copied() {
            delivered_frames = delivered_frames.saturating_add(outcome.result.delivered_frames);
            self.finish_rx_frame_delivery_outcome(
                vm_id,
                outcome,
                lane_batches.batch(outcome.lane),
                count_borrowed_local,
            );
        }
        self.stats.record_rx_backend_lock_delivery(delivered_frames);
        self.record_rx_flush_timing(timing);
    }

    fn flush_lane_slice_batch_with_backpressure(
        &mut self,
        vm_id: VmId,
        lane: usize,
        batch: &[&[u8]],
        count_borrowed_local: bool,
        backend_handle: &NetBackendHandle,
        rx_flags: u16,
    ) {
        if batch.is_empty() {
            return;
        }
        self.deliver_rx_slice_batch_with_backend(
            vm_id,
            lane,
            batch,
            count_borrowed_local,
            backend_handle,
            rx_flags,
        );
    }

    fn flush_retained_local_lane_batches_with_backpressure(
        &mut self,
        vm_id: VmId,
        lane_batches: &InlineLaneRetainedLocalBatches<'_>,
        count_borrowed_local: bool,
        backend_handle: &NetBackendHandle,
        rx_flags: u16,
        release_tokens: &mut Vec<RetainedLocalRelease>,
    ) {
        let mut has_work = false;
        for index in 0..lane_batches.len() {
            if !lane_batches.batch_at(index).is_empty() {
                has_work = true;
                break;
            }
        }
        if !has_work {
            return;
        }

        let timing = self.timing_start();
        self.stats.record_rx_backend_lock_acquire();
        let mut outcomes = [RxDeliveryOutcome::default(); PACKET_LANE_INLINE_CAP];
        let mut outcome_len = 0usize;
        {
            let mut backend = backend_handle.lock().unwrap();
            for index in 0..lane_batches.len() {
                let lane = lane_batches.lane_at(index);
                let batch = lane_batches.batch_at(index);
                if batch.is_empty() {
                    continue;
                }
                let fast_wake_suppression = self.rx_fast_wake_suppression(vm_id, Some(lane));
                outcomes[outcome_len] = self.stage_rx_retained_local_batch_with_locked_backend(
                    lane,
                    batch,
                    &mut backend,
                    fast_wake_suppression,
                    rx_flags,
                );
                outcome_len += 1;
            }
            self.publish_staged_rx_outcomes_with_locked_backend(
                &mut backend,
                &mut outcomes[..outcome_len],
            );
        }

        let mut delivered_frames = 0usize;
        for outcome in outcomes.iter().take(outcome_len).copied() {
            delivered_frames = delivered_frames.saturating_add(outcome.result.delivered_frames);
        }
        let finish_as_retained_work_unit = count_borrowed_local
            && Self::retained_rx_outcomes_can_finish_as_work_unit(&outcomes[..outcome_len]);
        self.stats.record_rx_backend_lock_delivery(delivered_frames);
        self.record_rx_flush_timing(timing);
        if finish_as_retained_work_unit {
            self.finish_retained_rx_work_unit_outcomes(
                vm_id,
                &outcomes[..outcome_len],
                count_borrowed_local,
            );
            for index in 0..lane_batches.len() {
                for frame in lane_batches.batch_at(index) {
                    if let Some(release) = frame.release {
                        release_tokens.push(release);
                    }
                }
            }
            return;
        }
        for outcome in outcomes.iter().take(outcome_len).copied() {
            self.finish_retained_local_rx_delivery_outcome(
                vm_id,
                outcome,
                lane_batches.batch(outcome.lane),
                count_borrowed_local,
                rx_flags,
                release_tokens,
            );
        }
    }

    fn stage_rx_retained_local_batch_with_locked_backend(
        &mut self,
        lane: usize,
        batch: &[RetainedLocalFrameView<'_>],
        backend: &mut NetBackend,
        fast_wake_suppression: Option<FastWakeSuppression>,
        rx_flags: u16,
    ) -> RxDeliveryOutcome {
        self.stats.record_rx_backend_lane_flush();
        self.stats.rx_staged_lane_flushes = self.stats.rx_staged_lane_flushes.saturating_add(1);
        let result = backend.stage_packet_rx_frame_batch_to_lane(
            lane,
            batch.iter().map(|frame| PacketRxFrameRef {
                data: frame.data,
                flags: rx_flags,
            }),
        );
        RxDeliveryOutcome {
            lane,
            result,
            has_rx_interest: false,
            wake_snapshot_valid: None,
            fast_wake_suppression,
        }
    }

    fn flush_lane_slice_batches_with_backpressure(
        &mut self,
        vm_id: VmId,
        lane_batches: &InlineLaneSliceBatches<'_>,
        count_borrowed_local: bool,
        backend_handle: &NetBackendHandle,
        rx_flags: u16,
    ) {
        let mut has_work = false;
        for lane in lane_batches.active_lanes() {
            if !lane_batches.batch(lane).is_empty() {
                has_work = true;
                break;
            }
        }
        if !has_work {
            return;
        }

        let timing = self.timing_start();
        self.stats.record_rx_backend_lock_acquire();
        let mut outcomes = [RxDeliveryOutcome::default(); PACKET_LANE_INLINE_CAP];
        let mut outcome_len = 0usize;
        {
            let mut backend = backend_handle.lock().unwrap();
            for lane in lane_batches.active_lanes() {
                let batch = lane_batches.batch(lane);
                if batch.is_empty() {
                    continue;
                }
                let fast_wake_suppression = self.rx_fast_wake_suppression(vm_id, Some(lane));
                outcomes[outcome_len] = self.stage_rx_slice_batch_with_locked_backend(
                    lane,
                    batch,
                    &mut backend,
                    fast_wake_suppression,
                    rx_flags,
                );
                outcome_len += 1;
            }
            self.publish_staged_rx_outcomes_with_locked_backend(
                &mut backend,
                &mut outcomes[..outcome_len],
            );
        }

        let mut delivered_frames = 0usize;
        for outcome in outcomes.iter().take(outcome_len).copied() {
            delivered_frames = delivered_frames.saturating_add(outcome.result.delivered_frames);
        }
        let finish_as_retained_work_unit = self.retained_route_batch_active
            && count_borrowed_local
            && Self::retained_rx_outcomes_can_finish_as_work_unit(&outcomes[..outcome_len]);
        self.stats.record_rx_backend_lock_delivery(delivered_frames);
        self.record_rx_flush_timing(timing);
        if finish_as_retained_work_unit {
            self.finish_retained_rx_work_unit_outcomes(
                vm_id,
                &outcomes[..outcome_len],
                count_borrowed_local,
            );
            return;
        }
        for outcome in outcomes.iter().take(outcome_len).copied() {
            self.finish_rx_slice_delivery_outcome(
                vm_id,
                outcome,
                lane_batches.batch(outcome.lane),
                count_borrowed_local,
                rx_flags,
            );
        }
    }

    fn deliver_one_frame_slice_to_vm_lanes(
        &mut self,
        vm_id: VmId,
        frame: &[u8],
        count_borrowed_local: bool,
    ) {
        let Some((backend_handle, lane_count)) = self
            .vms
            .get(&vm_id)
            .map(|vm| (vm.backend.clone(), vm.lane_count.max(1)))
        else {
            self.stats.dropped_frames = self.stats.dropped_frames.saturating_add(1);
            self.stats.dropped_bytes = self.stats.dropped_bytes.saturating_add(frame.len() as u64);
            return;
        };

        let lanes = self.rx_lanes_for_frame(vm_id, frame, None);
        for lane in lanes.iter() {
            if lane >= lane_count {
                continue;
            }
            self.deliver_rx_slice_batch_with_backend(
                vm_id,
                lane,
                &[frame],
                count_borrowed_local,
                &backend_handle,
                0,
            );
        }
    }

    fn deliver_rx_slice_batch_with_backend(
        &mut self,
        vm_id: VmId,
        lane: usize,
        batch: &[&[u8]],
        count_borrowed_local: bool,
        backend_handle: &NetBackendHandle,
        rx_flags: u16,
    ) {
        let timing = self.timing_start();
        self.stats.record_rx_backend_lock_acquire();
        let fast_wake_suppression = self.rx_fast_wake_suppression(vm_id, Some(lane));
        let outcome = {
            let mut backend = backend_handle.lock().unwrap();
            self.push_rx_slice_batch_with_locked_backend(
                lane,
                batch,
                &mut backend,
                fast_wake_suppression,
                rx_flags,
            )
        };
        self.stats
            .record_rx_backend_lock_delivery(outcome.result.delivered_frames);
        self.finish_rx_slice_delivery_outcome(
            vm_id,
            outcome,
            batch,
            count_borrowed_local,
            rx_flags,
        );
        self.record_rx_flush_timing(timing);
    }

    fn push_rx_slice_batch_with_locked_backend(
        &mut self,
        lane: usize,
        batch: &[&[u8]],
        backend: &mut NetBackend,
        fast_wake_suppression: Option<FastWakeSuppression>,
        rx_flags: u16,
    ) -> RxDeliveryOutcome {
        self.stats.record_rx_backend_lane_flush();
        let result = backend.try_push_packet_rx_frame_batch_to_lane(
            lane,
            batch.iter().copied().map(|data| PacketRxFrameRef {
                data,
                flags: rx_flags,
            }),
        );
        let (has_rx_interest, wake_snapshot_valid) =
            if result.delivered_frames > 0 && fast_wake_suppression.is_none() {
                let wake_interest = backend.wake_interest_snapshot();
                (
                    wake_interest.is_some_and(|interest| interest.has_rx_interest()),
                    Some(wake_interest.is_some()),
                )
            } else {
                (false, None)
            };
        RxDeliveryOutcome {
            lane,
            result,
            has_rx_interest,
            wake_snapshot_valid,
            fast_wake_suppression,
        }
    }

    fn stage_rx_slice_batch_with_locked_backend(
        &mut self,
        lane: usize,
        batch: &[&[u8]],
        backend: &mut NetBackend,
        fast_wake_suppression: Option<FastWakeSuppression>,
        rx_flags: u16,
    ) -> RxDeliveryOutcome {
        self.stats.record_rx_backend_lane_flush();
        self.stats.rx_staged_lane_flushes = self.stats.rx_staged_lane_flushes.saturating_add(1);
        let result = backend.stage_packet_rx_frame_batch_to_lane(
            lane,
            batch.iter().copied().map(|data| PacketRxFrameRef {
                data,
                flags: rx_flags,
            }),
        );
        RxDeliveryOutcome {
            lane,
            result,
            has_rx_interest: false,
            wake_snapshot_valid: None,
            fast_wake_suppression,
        }
    }

    fn finish_rx_slice_delivery_outcome(
        &mut self,
        vm_id: VmId,
        outcome: RxDeliveryOutcome,
        batch: &[&[u8]],
        count_borrowed_local: bool,
        rx_flags: u16,
    ) {
        let lane = outcome.lane;
        let result = outcome.result;
        if lane < PACKET_LANE_STATS && result.delivered_frames > 0 {
            self.stats.rx_lane_delivered_frames[lane] = self.stats.rx_lane_delivered_frames[lane]
                .saturating_add(result.delivered_frames as u64);
            if count_borrowed_local {
                self.stats.local_rx_lane_delivered_frames[lane] =
                    self.stats.local_rx_lane_delivered_frames[lane]
                        .saturating_add(result.delivered_frames as u64);
            } else {
                self.stats.external_rx_lane_delivered_frames[lane] =
                    self.stats.external_rx_lane_delivered_frames[lane]
                        .saturating_add(result.delivered_frames as u64);
            }
        }
        self.finish_rx_delivery(
            vm_id,
            result,
            outcome.has_rx_interest,
            outcome.wake_snapshot_valid,
            outcome.fast_wake_suppression,
            count_borrowed_local,
            Some(lane),
        );
        if result.stopped_by_full {
            let retry_start = result.consumed_frames.min(batch.len());
            if retry_start < batch.len() {
                for frame in &batch[retry_start..] {
                    self.enqueue_local_rx_retry(
                        vm_id,
                        lane,
                        PacketFrameView {
                            data: *frame,
                            rx_flags,
                            flow_hash_hint: None,
                        },
                        count_borrowed_local,
                    );
                }
                self.request_progress(vm_id, RUNTIME_PROGRESS_SOURCE_PACKET_RX, Some(lane));
                self.request_wake(vm_id, WAKE_REASON_RX, Some(lane));
            }
        }
    }

    fn finish_retained_local_rx_delivery_outcome(
        &mut self,
        vm_id: VmId,
        outcome: RxDeliveryOutcome,
        batch: &[RetainedLocalFrameView<'_>],
        count_borrowed_local: bool,
        rx_flags: u16,
        release_tokens: &mut Vec<RetainedLocalRelease>,
    ) {
        let lane = outcome.lane;
        let result = outcome.result;
        if lane < PACKET_LANE_STATS && result.delivered_frames > 0 {
            self.stats.rx_lane_delivered_frames[lane] = self.stats.rx_lane_delivered_frames[lane]
                .saturating_add(result.delivered_frames as u64);
            if count_borrowed_local {
                self.stats.local_rx_lane_delivered_frames[lane] =
                    self.stats.local_rx_lane_delivered_frames[lane]
                        .saturating_add(result.delivered_frames as u64);
            } else {
                self.stats.external_rx_lane_delivered_frames[lane] =
                    self.stats.external_rx_lane_delivered_frames[lane]
                        .saturating_add(result.delivered_frames as u64);
            }
        }
        self.finish_rx_delivery(
            vm_id,
            result,
            outcome.has_rx_interest,
            outcome.wake_snapshot_valid,
            outcome.fast_wake_suppression,
            count_borrowed_local,
            Some(lane),
        );

        let consumed = result.consumed_frames.min(batch.len());
        for frame in &batch[..consumed] {
            if let Some(release) = frame.release {
                release_tokens.push(release);
            }
        }
        if consumed >= batch.len() {
            return;
        }

        if result.stopped_by_full {
            for frame in &batch[consumed..] {
                self.enqueue_local_rx_retry_with_release(
                    vm_id,
                    lane,
                    PacketFrameView {
                        data: frame.data,
                        rx_flags,
                        flow_hash_hint: None,
                    },
                    count_borrowed_local,
                    frame.release,
                );
            }
            self.request_progress(vm_id, RUNTIME_PROGRESS_SOURCE_PACKET_RX, Some(lane));
            self.request_wake(vm_id, WAKE_REASON_RX, Some(lane));
            return;
        }

        for frame in &batch[consumed..] {
            self.stats.dropped_frames = self.stats.dropped_frames.saturating_add(1);
            self.stats.dropped_bytes = self
                .stats
                .dropped_bytes
                .saturating_add(frame.data.len() as u64);
            if let Some(release) = frame.release {
                release_tokens.push(release);
            }
        }
    }

    fn deliver_rx_batch_with_backend(
        &mut self,
        vm_id: VmId,
        lane: usize,
        batch: &[PacketFrameView<'_>],
        count_borrowed_local: bool,
        backend_handle: &NetBackendHandle,
    ) {
        let timing = self.timing_start();
        self.stats.record_rx_backend_lock_acquire();
        let fast_wake_suppression = self.rx_fast_wake_suppression(vm_id, Some(lane));
        let outcome = {
            let mut backend = backend_handle.lock().unwrap();
            self.push_rx_frame_batch_with_locked_backend(
                lane,
                batch,
                &mut backend,
                fast_wake_suppression,
            )
        };
        self.stats
            .record_rx_backend_lock_delivery(outcome.result.delivered_frames);
        self.finish_rx_frame_delivery_outcome(vm_id, outcome, batch, count_borrowed_local);
        self.record_rx_flush_timing(timing);
    }

    fn push_rx_frame_batch_with_locked_backend(
        &mut self,
        lane: usize,
        batch: &[PacketFrameView<'_>],
        backend: &mut NetBackend,
        fast_wake_suppression: Option<FastWakeSuppression>,
    ) -> RxDeliveryOutcome {
        self.stats.record_rx_backend_lane_flush();
        let result = backend.try_push_packet_rx_frame_batch_to_lane(
            lane,
            batch.iter().copied().map(|frame| PacketRxFrameRef {
                data: frame.data,
                flags: frame.rx_flags,
            }),
        );
        let (has_rx_interest, wake_snapshot_valid) =
            if result.delivered_frames > 0 && fast_wake_suppression.is_none() {
                let wake_interest = backend.wake_interest_snapshot();
                (
                    wake_interest.is_some_and(|interest| interest.has_rx_interest()),
                    Some(wake_interest.is_some()),
                )
            } else {
                (false, None)
            };
        RxDeliveryOutcome {
            lane,
            result,
            has_rx_interest,
            wake_snapshot_valid,
            fast_wake_suppression,
        }
    }

    fn stage_rx_frame_batch_with_locked_backend(
        &mut self,
        lane: usize,
        batch: &[PacketFrameView<'_>],
        backend: &mut NetBackend,
        fast_wake_suppression: Option<FastWakeSuppression>,
    ) -> RxDeliveryOutcome {
        self.stats.record_rx_backend_lane_flush();
        self.stats.rx_staged_lane_flushes = self.stats.rx_staged_lane_flushes.saturating_add(1);
        let result = backend.stage_packet_rx_frame_batch_to_lane(
            lane,
            batch.iter().copied().map(|frame| PacketRxFrameRef {
                data: frame.data,
                flags: frame.rx_flags,
            }),
        );
        RxDeliveryOutcome {
            lane,
            result,
            has_rx_interest: false,
            wake_snapshot_valid: None,
            fast_wake_suppression,
        }
    }

    fn publish_staged_rx_outcomes_with_locked_backend(
        &mut self,
        backend: &mut NetBackend,
        outcomes: &mut [RxDeliveryOutcome],
    ) {
        for outcome in outcomes {
            if outcome.result.delivered_frames == 0 {
                continue;
            }
            if backend.publish_staged_packet_rx_lane(outcome.lane) {
                self.stats.rx_staged_head_publishes =
                    self.stats.rx_staged_head_publishes.saturating_add(1);
                self.stats.rx_staged_published_frames = self
                    .stats
                    .rx_staged_published_frames
                    .saturating_add(outcome.result.delivered_frames as u64);
            } else {
                debug_assert!(
                    false,
                    "staged Packet RX delivery could not publish target lane head"
                );
                self.stats.rx_staged_head_publish_failures =
                    self.stats.rx_staged_head_publish_failures.saturating_add(1);
            }
            if outcome.fast_wake_suppression.is_none() {
                let wake_interest = backend.wake_interest_snapshot();
                outcome.has_rx_interest =
                    wake_interest.is_some_and(|interest| interest.has_rx_interest());
                outcome.wake_snapshot_valid = Some(wake_interest.is_some());
            }
        }
    }

    fn merge_staged_rx_result(current: &mut PacketRxBatchStats, next: PacketRxBatchStats) {
        if current.delivered_frames == 0 {
            current.initial_occupancy = next.initial_occupancy;
        }
        current.delivered_frames = current
            .delivered_frames
            .saturating_add(next.delivered_frames);
        current.delivered_bytes = current.delivered_bytes.saturating_add(next.delivered_bytes);
        current.dropped_frames = current.dropped_frames.saturating_add(next.dropped_frames);
        current.dropped_bytes = current.dropped_bytes.saturating_add(next.dropped_bytes);
        current.consumed_frames = current.consumed_frames.saturating_add(next.consumed_frames);
        current.stopped_by_full |= next.stopped_by_full;
        current.final_occupancy = next.final_occupancy;
        current.rx_release_scans = current
            .rx_release_scans
            .saturating_add(next.rx_release_scans);
        current.rx_release_scan_skips = current
            .rx_release_scan_skips
            .saturating_add(next.rx_release_scan_skips);
    }

    fn retained_rx_outcomes_can_finish_as_work_unit(outcomes: &[RxDeliveryOutcome]) -> bool {
        outcomes.len() > 1
            && outcomes.iter().all(|outcome| {
                outcome.result.delivered_frames > 0
                    && !outcome.result.stopped_by_full
                    && outcome.result.dropped_frames == 0
            })
    }

    fn record_rx_lane_delivery(
        &mut self,
        lane: usize,
        delivered_frames: usize,
        count_borrowed_local: bool,
    ) {
        if lane >= PACKET_LANE_STATS || delivered_frames == 0 {
            return;
        }
        self.stats.rx_lane_delivered_frames[lane] =
            self.stats.rx_lane_delivered_frames[lane].saturating_add(delivered_frames as u64);
        if count_borrowed_local {
            self.stats.local_rx_lane_delivered_frames[lane] =
                self.stats.local_rx_lane_delivered_frames[lane]
                    .saturating_add(delivered_frames as u64);
        } else {
            self.stats.external_rx_lane_delivered_frames[lane] =
                self.stats.external_rx_lane_delivered_frames[lane]
                    .saturating_add(delivered_frames as u64);
        }
    }

    fn finish_retained_rx_work_unit_outcomes(
        &mut self,
        vm_id: VmId,
        outcomes: &[RxDeliveryOutcome],
        count_borrowed_local: bool,
    ) {
        let mut aggregate = PacketRxBatchStats::default();
        for outcome in outcomes.iter().copied() {
            self.record_rx_lane_delivery(
                outcome.lane,
                outcome.result.delivered_frames,
                count_borrowed_local,
            );
            Self::merge_staged_rx_result(&mut aggregate, outcome.result);
        }
        self.record_rx_delivery_counters(aggregate, count_borrowed_local);
        for outcome in outcomes.iter().copied() {
            self.apply_rx_delivery_signal(
                vm_id,
                outcome.result,
                outcome.has_rx_interest,
                outcome.wake_snapshot_valid,
                outcome.fast_wake_suppression,
                Some(outcome.lane),
            );
        }
    }

    fn finish_rx_frame_delivery_outcome(
        &mut self,
        vm_id: VmId,
        outcome: RxDeliveryOutcome,
        batch: &[PacketFrameView<'_>],
        count_borrowed_local: bool,
    ) {
        let lane = outcome.lane;
        let result = outcome.result;
        if lane < PACKET_LANE_STATS && result.delivered_frames > 0 {
            self.stats.rx_lane_delivered_frames[lane] = self.stats.rx_lane_delivered_frames[lane]
                .saturating_add(result.delivered_frames as u64);
            if count_borrowed_local {
                self.stats.local_rx_lane_delivered_frames[lane] =
                    self.stats.local_rx_lane_delivered_frames[lane]
                        .saturating_add(result.delivered_frames as u64);
            } else {
                self.stats.external_rx_lane_delivered_frames[lane] =
                    self.stats.external_rx_lane_delivered_frames[lane]
                        .saturating_add(result.delivered_frames as u64);
            }
        }
        self.finish_rx_delivery(
            vm_id,
            result,
            outcome.has_rx_interest,
            outcome.wake_snapshot_valid,
            outcome.fast_wake_suppression,
            count_borrowed_local,
            Some(lane),
        );
        if result.stopped_by_full {
            let retry_start = result.consumed_frames.min(batch.len());
            if retry_start < batch.len() {
                for frame in &batch[retry_start..] {
                    self.enqueue_local_rx_retry(vm_id, lane, *frame, count_borrowed_local);
                }
                self.request_progress(vm_id, RUNTIME_PROGRESS_SOURCE_PACKET_RX, Some(lane));
                self.request_wake(vm_id, WAKE_REASON_RX, Some(lane));
            }
        }
    }

    fn attempt_local_rx_delivery(
        &mut self,
        vm_id: VmId,
        lane: usize,
        frame: PacketFrameView<'_>,
        count_borrowed_local: bool,
    ) -> LocalRxAttempt {
        let Some(backend_handle) = self.vms.get(&vm_id).map(|vm| vm.backend.clone()) else {
            self.stats.dropped_frames = self.stats.dropped_frames.saturating_add(1);
            self.stats.dropped_bytes = self
                .stats
                .dropped_bytes
                .saturating_add(frame.data.len() as u64);
            return LocalRxAttempt::Dropped;
        };

        self.stats.record_rx_backend_lock_acquire();
        let (result, has_rx_interest, wake_snapshot_valid, was_full) = {
            let mut backend = backend_handle.lock().unwrap();
            let wake_interest = backend.wake_interest_snapshot();
            let wake_snapshot_valid = Some(wake_interest.is_some());
            let has_rx_interest = wake_interest.is_some_and(|interest| interest.has_rx_interest());
            match backend.packet_rx_lane_has_space(lane) {
                Some(true) => {
                    let rx_frame = PacketRxFrameRef {
                        data: frame.data,
                        flags: frame.rx_flags,
                    };
                    let result = backend
                        .push_packet_rx_frame_batch_to_lane(lane, core::iter::once(rx_frame));
                    (result, has_rx_interest, wake_snapshot_valid, false)
                }
                Some(false) => (
                    PacketRxBatchStats::default(),
                    has_rx_interest,
                    wake_snapshot_valid,
                    true,
                ),
                None => {
                    let rx_frame = PacketRxFrameRef {
                        data: frame.data,
                        flags: frame.rx_flags,
                    };
                    let result = backend
                        .push_packet_rx_frame_batch_to_lane(lane, core::iter::once(rx_frame));
                    (result, has_rx_interest, wake_snapshot_valid, false)
                }
            }
        };

        self.stats
            .record_rx_backend_lock_delivery(result.delivered_frames);
        if was_full {
            self.request_progress(vm_id, RUNTIME_PROGRESS_SOURCE_PACKET_RX, Some(lane));
            self.request_wake(vm_id, WAKE_REASON_RX, Some(lane));
            return LocalRxAttempt::Full;
        }

        let delivered = result.delivered_frames > 0;
        let dropped = result.dropped_frames > 0;
        self.finish_rx_delivery(
            vm_id,
            result,
            has_rx_interest,
            wake_snapshot_valid,
            None,
            count_borrowed_local,
            Some(lane),
        );
        if delivered {
            LocalRxAttempt::Delivered
        } else if dropped {
            LocalRxAttempt::Dropped
        } else {
            LocalRxAttempt::Full
        }
    }

    fn enqueue_local_rx_retry(
        &mut self,
        vm_id: VmId,
        lane: usize,
        frame: PacketFrameView<'_>,
        count_borrowed_local: bool,
    ) {
        self.enqueue_local_rx_retry_with_release(vm_id, lane, frame, count_borrowed_local, None);
    }

    fn enqueue_local_rx_retry_with_release(
        &mut self,
        vm_id: VmId,
        lane: usize,
        frame: PacketFrameView<'_>,
        count_borrowed_local: bool,
        release: Option<RetainedLocalRelease>,
    ) {
        if self.local_rx_retry.len() >= MAX_LOCAL_RX_RETRY_QUEUE {
            self.stats.dropped_frames = self.stats.dropped_frames.saturating_add(1);
            self.stats.dropped_bytes = self
                .stats
                .dropped_bytes
                .saturating_add(frame.data.len() as u64);
            self.stats.local_rx_retry_dropped_frames =
                self.stats.local_rx_retry_dropped_frames.saturating_add(1);
            if let Some(release) = release {
                self.publish_retained_local_release_token(release);
            }
            return;
        }
        let mut data = self.take_local_rx_retry_frame(frame.data.len());
        data.extend_from_slice(frame.data);
        self.local_rx_retry.push_back(PendingLocalRx {
            target_vm: vm_id,
            lane,
            frame: GuestPacketFrame {
                data,
                flags: frame.rx_flags,
                queue_id: lane as u16,
            },
            count_borrowed_local,
            release,
        });
        self.stats.local_rx_retry_enqueued_frames =
            self.stats.local_rx_retry_enqueued_frames.saturating_add(1);
        self.stats.local_rx_retry_copied_frames =
            self.stats.local_rx_retry_copied_frames.saturating_add(1);
        self.stats.local_rx_retry_copied_bytes = self
            .stats
            .local_rx_retry_copied_bytes
            .saturating_add(frame.data.len() as u64);
        self.stats.local_rx_retry_high_water = self
            .stats
            .local_rx_retry_high_water
            .max(self.local_rx_retry.len());
    }

    fn take_local_rx_retry_frame(&mut self, len: usize) -> Vec<u8> {
        if let Some(mut data) = self.local_rx_retry_frame_pool.pop() {
            self.stats.local_rx_retry_pool_hits =
                self.stats.local_rx_retry_pool_hits.saturating_add(1);
            data.clear();
            if data.capacity() < len {
                self.stats.local_rx_retry_pool_grows =
                    self.stats.local_rx_retry_pool_grows.saturating_add(1);
                data.reserve(len - data.capacity());
            }
            data
        } else {
            self.stats.local_rx_retry_pool_misses =
                self.stats.local_rx_retry_pool_misses.saturating_add(1);
            Vec::with_capacity(len)
        }
    }

    fn recycle_local_rx_retry_frame(&mut self, mut frame: GuestPacketFrame) {
        frame.data.clear();
        if self.local_rx_retry_frame_pool.len() >= MAX_LOCAL_RX_RETRY_FRAME_POOL {
            self.stats.local_rx_retry_pool_drops =
                self.stats.local_rx_retry_pool_drops.saturating_add(1);
            return;
        }
        self.local_rx_retry_frame_pool.push(frame.data);
        self.stats.local_rx_retry_pool_returns =
            self.stats.local_rx_retry_pool_returns.saturating_add(1);
        self.stats.local_rx_retry_pool_high_water = self
            .stats
            .local_rx_retry_pool_high_water
            .max(self.local_rx_retry_frame_pool.len());
    }

    fn flush_local_rx_retry(&mut self, budget: usize) {
        if budget == 0 || self.local_rx_retry.is_empty() {
            return;
        }
        let attempts = budget.min(self.local_rx_retry.len());
        for _ in 0..attempts {
            let Some(pending) = self.local_rx_retry.pop_front() else {
                break;
            };
            let PendingLocalRx {
                target_vm,
                lane,
                frame,
                count_borrowed_local,
                release,
            } = pending;
            match self.attempt_local_rx_delivery(
                target_vm,
                lane,
                PacketFrameView {
                    data: frame.data.as_slice(),
                    rx_flags: frame.flags,
                    flow_hash_hint: None,
                },
                count_borrowed_local,
            ) {
                LocalRxAttempt::Delivered => {
                    self.stats.local_rx_retry_delivered_frames =
                        self.stats.local_rx_retry_delivered_frames.saturating_add(1);
                    if let Some(release) = release {
                        self.publish_retained_local_release_token(release);
                    }
                    self.recycle_local_rx_retry_frame(frame);
                }
                LocalRxAttempt::Dropped => {
                    self.stats.local_rx_retry_dropped_frames =
                        self.stats.local_rx_retry_dropped_frames.saturating_add(1);
                    if let Some(release) = release {
                        self.publish_retained_local_release_token(release);
                    }
                    self.recycle_local_rx_retry_frame(frame);
                }
                LocalRxAttempt::Full => {
                    self.local_rx_retry.push_back(PendingLocalRx {
                        target_vm,
                        lane,
                        frame,
                        count_borrowed_local,
                        release,
                    });
                }
            }
        }
    }

    fn record_rx_delivery_counters(
        &mut self,
        result: PacketRxBatchStats,
        count_borrowed_local: bool,
    ) {
        self.stats.rx_release_scans = self
            .stats
            .rx_release_scans
            .saturating_add(result.rx_release_scans);
        self.stats.rx_release_scan_skips = self
            .stats
            .rx_release_scan_skips
            .saturating_add(result.rx_release_scan_skips);
        if result.delivered_frames > 0 {
            self.stats.rx_batch_calls = self.stats.rx_batch_calls.saturating_add(1);
            self.stats.rx_batch_frames = self
                .stats
                .rx_batch_frames
                .saturating_add(result.delivered_frames as u64);
            self.stats.rx_batch_max = self.stats.rx_batch_max.max(result.delivered_frames as u64);
            self.stats.vm_rx_frames = self
                .stats
                .vm_rx_frames
                .saturating_add(result.delivered_frames as u64);
            self.stats.vm_rx_bytes = self
                .stats
                .vm_rx_bytes
                .saturating_add(result.delivered_bytes);
            self.stats.record_rx_batch_burst(result.delivered_frames);
            self.stats.vm_rx_copied_frames = self
                .stats
                .vm_rx_copied_frames
                .saturating_add(result.delivered_frames as u64);
            self.stats.vm_rx_copied_bytes = self
                .stats
                .vm_rx_copied_bytes
                .saturating_add(result.delivered_bytes);
            if count_borrowed_local {
                self.stats.borrowed_local_frames = self
                    .stats
                    .borrowed_local_frames
                    .saturating_add(result.delivered_frames as u64);
                self.stats.borrowed_local_bytes = self
                    .stats
                    .borrowed_local_bytes
                    .saturating_add(result.delivered_bytes);
                self.stats.local_rx_copied_frames = self
                    .stats
                    .local_rx_copied_frames
                    .saturating_add(result.delivered_frames as u64);
                self.stats.local_rx_copied_bytes = self
                    .stats
                    .local_rx_copied_bytes
                    .saturating_add(result.delivered_bytes);
            } else {
                self.stats.external_rx_copied_frames = self
                    .stats
                    .external_rx_copied_frames
                    .saturating_add(result.delivered_frames as u64);
                self.stats.external_rx_copied_bytes = self
                    .stats
                    .external_rx_copied_bytes
                    .saturating_add(result.delivered_bytes);
            }
        }
        if result.dropped_frames > 0 {
            self.stats.dropped_frames = self
                .stats
                .dropped_frames
                .saturating_add(result.dropped_frames);
            self.stats.dropped_bytes = self
                .stats
                .dropped_bytes
                .saturating_add(result.dropped_bytes);
        }
    }

    fn apply_rx_delivery_signal(
        &mut self,
        vm_id: VmId,
        result: PacketRxBatchStats,
        has_rx_interest: bool,
        wake_snapshot_valid: Option<bool>,
        fast_wake_suppression: Option<FastWakeSuppression>,
        progress_lane: Option<usize>,
    ) {
        if result.delivered_frames == 0 {
            return;
        }
        if result.initial_occupancy == 0 {
            self.request_progress(vm_id, RUNTIME_PROGRESS_SOURCE_PACKET_RX, progress_lane);
        } else {
            self.stats.rx_progress_nonempty_suppressed =
                self.stats.rx_progress_nonempty_suppressed.saturating_add(1);
        }
        if !has_rx_interest && wake_snapshot_valid == Some(false) {
            self.stats.wake_interest_invalid_snapshots =
                self.stats.wake_interest_invalid_snapshots.saturating_add(1);
        }
        if let Some(suppression) = fast_wake_suppression {
            self.stats.rx_wake_fast_suppressed =
                self.stats.rx_wake_fast_suppressed.saturating_add(1);
            self.apply_wake_suppression(
                vm_id,
                WAKE_REASON_RX,
                suppression.wake_lane,
                suppression.suppression,
            );
        } else {
            self.request_wake(vm_id, WAKE_REASON_RX, progress_lane);
        }
    }

    fn finish_rx_delivery(
        &mut self,
        vm_id: VmId,
        result: PacketRxBatchStats,
        has_rx_interest: bool,
        wake_snapshot_valid: Option<bool>,
        fast_wake_suppression: Option<FastWakeSuppression>,
        count_borrowed_local: bool,
        progress_lane: Option<usize>,
    ) {
        self.record_rx_delivery_counters(result, count_borrowed_local);
        self.apply_rx_delivery_signal(
            vm_id,
            result,
            has_rx_interest,
            wake_snapshot_valid,
            fast_wake_suppression,
            progress_lane,
        );
    }

    #[cfg(test)]
    fn broadcast_to_vms(&mut self, source_vm: Option<VmId>, frame: &[u8]) {
        let targets: Vec<_> = self
            .vms
            .keys()
            .copied()
            .filter(|vm_id| Some(*vm_id) != source_vm)
            .collect();
        for vm_id in targets {
            self.deliver_to_vm(vm_id, frame);
        }
    }

    fn recompute_flow_table(vm: &mut PacketVm) {
        for bucket in 0..PACKET_FLOW_BUCKETS {
            vm.flow_table[bucket] =
                packet_logical_lane_for_hash(bucket as u64, vm.lane_count) as u8;
        }
    }

    fn clear_rx_flow_state(vm: &mut PacketVm) {
        vm.rx_flow_hint_cache = [PacketFlowHintCacheEntry::default(); PACKET_FLOW_BUCKETS];
        vm.rx_flow_lanes.clear();
        vm.rx_flow_order.clear();
        vm.next_rx_flow_lane = 0;
    }

    fn flow_hint_cache_bucket(flow_hash: u64) -> usize {
        (flow_hash as usize) % PACKET_FLOW_BUCKETS
    }

    fn cache_rx_flow_lane(vm: &mut PacketVm, flow_hash: u64, lane: u8) {
        vm.rx_flow_hint_cache[Self::flow_hint_cache_bucket(flow_hash)] = PacketFlowHintCacheEntry {
            flow_hash,
            lane,
            valid: true,
        };
    }

    fn clear_cached_rx_flow_lane(vm: &mut PacketVm, flow_hash: u64) {
        let bucket = Self::flow_hint_cache_bucket(flow_hash);
        if vm.rx_flow_hint_cache[bucket].valid
            && vm.rx_flow_hint_cache[bucket].flow_hash == flow_hash
        {
            vm.rx_flow_hint_cache[bucket] = PacketFlowHintCacheEntry::default();
        }
    }

    fn rx_lanes_for_frame(
        &mut self,
        vm_id: VmId,
        frame: &[u8],
        flow_hash_hint: Option<u64>,
    ) -> RxLaneSet {
        let timing = self.timing_start();
        let lanes = self.rx_lanes_for_frame_inner(vm_id, frame, flow_hash_hint);
        self.record_route_rx_lane_select_timing(timing);
        lanes
    }

    fn rx_lanes_for_frame_inner(
        &mut self,
        vm_id: VmId,
        frame: &[u8],
        flow_hash_hint: Option<u64>,
    ) -> RxLaneSet {
        let Some(lane_count) = self.vms.get(&vm_id).map(|vm| vm.lane_count.max(1)) else {
            return RxLaneSet::new();
        };
        if ethernet_ethertype(frame) == Some(0x0806) {
            self.stats.flow_unhashable_frames = self.stats.flow_unhashable_frames.saturating_add(1);
            if flow_hash_hint.is_some() {
                self.stats.flow_hint_bad_frames = self.stats.flow_hint_bad_frames.saturating_add(1);
            }
            if arp_operation(frame) == Some(2) {
                let mut lanes = RxLaneSet::new();
                for lane in 0..lane_count {
                    lanes.push(lane);
                }
                return lanes;
            }
            return RxLaneSet::one(0);
        }
        if let Some(lanes) =
            self.cached_rx_lane_for_flow_hint(vm_id, frame, flow_hash_hint, lane_count)
        {
            return lanes;
        }
        if let Some(meta) = tcp_ipv4_frame_meta(frame) {
            self.stats.flow_hashable_frames = self.stats.flow_hashable_frames.saturating_add(1);
            let (flow_hash, valid_hint) = self.validated_flow_hash(meta, flow_hash_hint);
            return RxLaneSet::one(
                self.rx_lane_for_tcp_flow(vm_id, meta, flow_hash, valid_hint, lane_count),
            );
        }
        if !frame.is_empty() {
            self.stats.flow_unhashable_frames = self.stats.flow_unhashable_frames.saturating_add(1);
            if flow_hash_hint.is_some() {
                self.stats.flow_hint_bad_frames = self.stats.flow_hint_bad_frames.saturating_add(1);
            }
        }
        RxLaneSet::one(0)
    }

    fn cached_rx_lane_for_flow_hint(
        &mut self,
        vm_id: VmId,
        frame: &[u8],
        hint: Option<u64>,
        lane_count: usize,
    ) -> Option<RxLaneSet> {
        let lane = self.cached_rx_lane_index_for_flow_hint(vm_id, frame, hint, lane_count)?;
        Some(RxLaneSet::one(lane))
    }

    fn cached_rx_lane_index_for_flow_hint(
        &mut self,
        vm_id: VmId,
        frame: &[u8],
        hint: Option<u64>,
        lane_count: usize,
    ) -> Option<usize> {
        if !self.packet_rx_flow_state {
            return None;
        }
        let hint = hint?;
        if !is_tcp_ipv4_cached_hint_candidate(frame) {
            return None;
        }
        let lane = {
            let vm = self.vms.get_mut(&vm_id)?;
            let bucket = Self::flow_hint_cache_bucket(hint);
            let cached = vm.rx_flow_hint_cache[bucket];
            if cached.valid && cached.flow_hash == hint {
                cached.lane
            } else {
                let lane = vm.rx_flow_lanes.get(&hint).copied()?;
                Self::cache_rx_flow_lane(vm, hint, lane);
                lane
            }
        } as usize;
        self.stats.flow_hashable_frames = self.stats.flow_hashable_frames.saturating_add(1);
        self.stats.flow_hint_valid_frames = self.stats.flow_hint_valid_frames.saturating_add(1);
        self.stats.flow_hint_cached_frames = self.stats.flow_hint_cached_frames.saturating_add(1);
        self.stats.flow_state_hits = self.stats.flow_state_hits.saturating_add(1);
        Some(lane.min(lane_count.saturating_sub(1)))
    }

    fn validated_flow_hash(&mut self, meta: TcpFrameMeta, hint: Option<u64>) -> (u64, bool) {
        match hint {
            Some(hint) if hint == meta.flow_hash => {
                self.stats.flow_hint_valid_frames =
                    self.stats.flow_hint_valid_frames.saturating_add(1);
                (hint, true)
            }
            Some(_) => {
                self.stats.flow_hint_bad_frames = self.stats.flow_hint_bad_frames.saturating_add(1);
                (meta.flow_hash, false)
            }
            None => {
                self.stats.flow_hint_missing_frames =
                    self.stats.flow_hint_missing_frames.saturating_add(1);
                (meta.flow_hash, false)
            }
        }
    }

    fn rx_lane_for_tcp_flow(
        &mut self,
        vm_id: VmId,
        meta: TcpFrameMeta,
        flow_hash: u64,
        valid_hint: bool,
        lane_count: usize,
    ) -> usize {
        let bucket = (flow_hash as usize) % PACKET_FLOW_BUCKETS;
        let Some(vm) = self.vms.get_mut(&vm_id) else {
            return packet_logical_lane_for_hash(bucket as u64, lane_count)
                .min(lane_count.saturating_sub(1));
        };
        let fallback_lane = vm.flow_table[bucket] as usize;
        if !self.packet_rx_flow_state {
            self.stats.flow_state_fixed_table_frames =
                self.stats.flow_state_fixed_table_frames.saturating_add(1);
            return fallback_lane.min(lane_count.saturating_sub(1));
        }
        let cached = vm.rx_flow_hint_cache[bucket];
        if cached.valid && cached.flow_hash == flow_hash {
            self.stats.flow_state_hits = self.stats.flow_state_hits.saturating_add(1);
            return (cached.lane as usize).min(lane_count.saturating_sub(1));
        }
        if let Some(lane) = vm.rx_flow_lanes.get(&flow_hash).copied() {
            Self::cache_rx_flow_lane(vm, flow_hash, lane);
            self.stats.flow_state_hits = self.stats.flow_state_hits.saturating_add(1);
            return (lane as usize).min(lane_count.saturating_sub(1));
        }

        let lane = if meta.is_initial_syn() {
            let lane = vm.next_rx_flow_lane % lane_count;
            vm.next_rx_flow_lane = (lane + 1) % lane_count;
            self.stats.flow_state_new_syn = self.stats.flow_state_new_syn.saturating_add(1);
            lane
        } else {
            self.stats.flow_state_hash_fallback =
                self.stats.flow_state_hash_fallback.saturating_add(1);
            if valid_hint {
                let lane = fallback_lane.min(lane_count.saturating_sub(1));
                if vm.rx_flow_lanes.len() < MAX_RX_FLOW_STATE_ENTRIES {
                    vm.rx_flow_lanes.insert(flow_hash, lane as u8);
                    Self::cache_rx_flow_lane(vm, flow_hash, lane as u8);
                    vm.rx_flow_order.push_back(flow_hash);
                    self.stats.flow_state_high_water =
                        self.stats.flow_state_high_water.max(vm.rx_flow_lanes.len());
                }
            }
            return fallback_lane.min(lane_count.saturating_sub(1));
        };
        while vm.rx_flow_lanes.len() >= MAX_RX_FLOW_STATE_ENTRIES {
            let Some(evicted_flow) = vm.rx_flow_order.pop_front() else {
                vm.rx_flow_lanes.clear();
                break;
            };
            if vm.rx_flow_lanes.remove(&evicted_flow).is_some() {
                Self::clear_cached_rx_flow_lane(vm, evicted_flow);
                self.stats.flow_state_evictions = self.stats.flow_state_evictions.saturating_add(1);
                break;
            }
        }
        if vm.rx_flow_lanes.len() < MAX_RX_FLOW_STATE_ENTRIES {
            vm.rx_flow_lanes.insert(flow_hash, lane as u8);
            Self::cache_rx_flow_lane(vm, flow_hash, lane as u8);
            vm.rx_flow_order.push_back(flow_hash);
        }
        self.stats.flow_state_high_water =
            self.stats.flow_state_high_water.max(vm.rx_flow_lanes.len());
        if lane < PACKET_LANE_STATS {
            self.stats.flow_lane_assignments[lane] =
                self.stats.flow_lane_assignments[lane].saturating_add(1);
        }
        lane
    }

    fn push_tx_space_lanes_for_refs(
        &mut self,
        vm_id: VmId,
        frames: &[GuestPacketRef<'_>],
        lanes: &mut InlineLaneSet,
    ) {
        let Some(vm) = self.vms.get(&vm_id) else {
            return;
        };
        for frame in frames {
            let lane = frame.queue_id as usize;
            if lane < vm.lane_count {
                lanes.push_unique(Some(lane));
            }
        }
        if lanes.len == 0 {
            lanes.push_unique(self.default_control_lane(vm_id));
        }
    }

    fn default_control_lane(&self, vm_id: VmId) -> Option<usize> {
        self.vms.get(&vm_id).map(|_| 0)
    }
}

fn ethernet_dst(frame: &[u8]) -> Option<[u8; 6]> {
    let dst = frame.get(0..6)?;
    Some([dst[0], dst[1], dst[2], dst[3], dst[4], dst[5]])
}

fn ethernet_src(frame: &[u8]) -> Option<[u8; 6]> {
    let src = frame.get(6..12)?;
    Some([src[0], src[1], src[2], src[3], src[4], src[5]])
}

fn ethernet_ethertype(frame: &[u8]) -> Option<u16> {
    let bytes = frame.get(12..14)?;
    Some(u16::from_be_bytes([bytes[0], bytes[1]]))
}

fn ipv4_dst_addr(frame: &[u8]) -> Option<u32> {
    if ethernet_ethertype(frame)? != 0x0800 {
        return None;
    }
    let ipv4 = frame.get(14..)?;
    let version_ihl = *ipv4.first()?;
    if version_ihl >> 4 != 4 {
        return None;
    }
    let ihl = ((version_ihl & 0x0f) as usize).checked_mul(4)?;
    if ihl < 20 {
        return None;
    }
    let total_len = u16::from_be_bytes([*ipv4.get(2)?, *ipv4.get(3)?]) as usize;
    if total_len < ihl || frame.len() < 14 + total_len {
        return None;
    }
    Some(u32::from_be_bytes(ipv4.get(16..20)?.try_into().ok()?))
}

fn arp_operation(frame: &[u8]) -> Option<u16> {
    if ethernet_ethertype(frame)? != 0x0806 {
        return None;
    }
    let bytes = frame.get(20..22)?;
    Some(u16::from_be_bytes([bytes[0], bytes[1]]))
}

#[cfg(test)]
fn tcp_ipv4_flow_hash(frame: &[u8]) -> Option<u64> {
    let meta = tcp_ipv4_frame_meta(frame)?;
    Some(meta.flow_hash)
}

fn is_tcp_ipv4_cached_hint_candidate(frame: &[u8]) -> bool {
    if ethernet_ethertype(frame) != Some(0x0800) {
        return false;
    }
    let Some(ipv4) = frame.get(14..) else {
        return false;
    };
    let Some(version_ihl) = ipv4.first().copied() else {
        return false;
    };
    if version_ihl >> 4 != 4 {
        return false;
    }
    let Some(ihl) = ((version_ihl & 0x0f) as usize).checked_mul(4) else {
        return false;
    };
    if ihl < 20 {
        return false;
    }
    if frame.len() < 14 + ihl {
        return false;
    }
    if ipv4.get(9).copied() != Some(6) {
        return false;
    }
    let Some(frag_hi) = ipv4.get(6).copied() else {
        return false;
    };
    let Some(frag_lo) = ipv4.get(7).copied() else {
        return false;
    };
    let frag = u16::from_be_bytes([frag_hi, frag_lo]);
    if frag & 0x3fff != 0 {
        return false;
    }
    // New flows are validated by recomputing the TCP 4-tuple hash before they
    // populate `rx_flow_lanes`. For frames on an already learned flow, the
    // cached hint is only lane-affinity within the already selected target VM,
    // so a cheap IPv4/TCP/non-fragment sanity check is enough to keep ARP and
    // non-TCP control traffic from borrowing a cached lane.
    true
}

fn tcp_ipv4_frame_meta(frame: &[u8]) -> Option<TcpFrameMeta> {
    if ethernet_ethertype(frame)? != 0x0800 {
        return None;
    }
    let ipv4 = frame.get(14..)?;
    let version_ihl = *ipv4.first()?;
    if version_ihl >> 4 != 4 {
        return None;
    }
    let ihl = ((version_ihl & 0x0f) as usize).checked_mul(4)?;
    if ihl < 20 {
        return None;
    }
    let total_len = u16::from_be_bytes([*ipv4.get(2)?, *ipv4.get(3)?]) as usize;
    if total_len < ihl || frame.len() < 14 + total_len {
        return None;
    }
    if *ipv4.get(9)? != 6 {
        return None;
    }
    let frag = u16::from_be_bytes([*ipv4.get(6)?, *ipv4.get(7)?]);
    if frag & 0x3fff != 0 {
        return None;
    }
    let tcp = frame.get(14 + ihl..14 + total_len)?;
    if tcp.len() < 20 {
        return None;
    }
    let tcp_header_len = ((*tcp.get(12)? >> 4) as usize).checked_mul(4)?;
    if tcp_header_len < 20 || tcp_header_len > tcp.len() {
        return None;
    }
    let src_ip: [u8; 4] = ipv4.get(12..16)?.try_into().ok()?;
    let dst_ip: [u8; 4] = ipv4.get(16..20)?.try_into().ok()?;
    let src_port = u16::from_be_bytes([*tcp.first()?, *tcp.get(1)?]);
    let dst_port = u16::from_be_bytes([*tcp.get(2)?, *tcp.get(3)?]);
    let ack_number = u32::from_be_bytes([*tcp.get(8)?, *tcp.get(9)?, *tcp.get(10)?, *tcp.get(11)?]);
    let window_size = u16::from_be_bytes([*tcp.get(14)?, *tcp.get(15)?]);
    Some(TcpFrameMeta {
        flow: TcpFlowKey {
            src_ip,
            dst_ip,
            src_port,
            dst_port,
        },
        flow_hash: packet_tcp_flow_hash(src_ip, dst_ip, src_port, dst_port),
        flags: *tcp.get(13)?,
        ack_number,
        window_size,
        payload_len: tcp.len().saturating_sub(tcp_header_len),
    })
}

fn is_broadcast(dst_mac: Option<[u8; 6]>) -> bool {
    dst_mac == Some([0xff; 6])
}

fn is_multicast(dst_mac: Option<[u8; 6]>) -> bool {
    dst_mac.is_some_and(|mac| mac[0] & 1 == 1)
}

#[cfg(test)]
mod tests {
    use super::*;
    use hyperflux_vmm::VmNetConfig;
    use std::sync::{Arc, Mutex};

    #[test]
    fn inline_lane_slice_batches_only_tracks_touched_lanes() {
        let first = [1u8, 2, 3];
        let second = [4u8, 5, 6, 7];
        let third = [8u8];
        let mut batches = InlineLaneSliceBatches::new(4);

        assert_eq!(batches.lane_count(), 4);
        assert!(batches.batch(0).is_empty());
        assert_eq!(
            batches.active_lanes().collect::<Vec<_>>(),
            Vec::<usize>::new()
        );
        assert!(!batches.push(5, &first));

        assert!(batches.push(2, &first));
        assert!(batches.push(2, &second));
        assert!(batches.push(0, &third));

        assert_eq!(batches.active_lanes().collect::<Vec<_>>(), vec![2, 0]);
        assert_eq!(batches.batch(2), &[&first[..], &second[..]]);
        assert_eq!(batches.batch(0), &[&third[..]]);
        assert!(batches.batch(1).is_empty());

        batches.clear_lane(2);
        assert!(batches.batch(2).is_empty());
        assert_eq!(batches.active_lanes().collect::<Vec<_>>(), vec![2, 0]);
        assert!(batches.push(2, &third));
        assert_eq!(batches.batch(2), &[&third[..]]);
    }

    struct AlignedMem {
        ptr: *mut u8,
        layout: std::alloc::Layout,
    }

    impl AlignedMem {
        fn new_for_lanes(lanes: usize) -> Self {
            let layout = std::alloc::Layout::from_size_align(
                hyperflux_common::net::net_region_size_for_lanes(lanes as u16) as usize,
                64,
            )
            .unwrap();
            let ptr = unsafe {
                let ptr = std::alloc::alloc_zeroed(layout);
                assert!(!ptr.is_null());
                ptr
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
            unsafe {
                std::alloc::dealloc(self.ptr, self.layout);
            }
        }
    }

    struct AlignedControlMem {
        ptr: *mut u8,
        layout: std::alloc::Layout,
    }

    impl AlignedControlMem {
        fn new() -> Self {
            let layout = std::alloc::Layout::from_size_align(0x100000, 64).unwrap();
            let ptr = unsafe {
                let ptr = std::alloc::alloc_zeroed(layout);
                assert!(!ptr.is_null());
                ptr
            };
            Self { ptr, layout }
        }

        fn as_mut_ptr(&mut self) -> *mut u8 {
            self.ptr
        }
    }

    impl Drop for AlignedControlMem {
        fn drop(&mut self) {
            unsafe {
                std::alloc::dealloc(self.ptr, self.layout);
            }
        }
    }

    fn control_plane(vcpus: usize) -> (AlignedControlMem, Arc<ControlPlane>) {
        let mut mem = AlignedControlMem::new();
        let control = Arc::new(ControlPlane::new(vcpus, mem.as_mut_ptr()));
        (mem, control)
    }

    fn packet_config(ip: u32, mac: [u8; 6]) -> VmNetConfig {
        VmNetConfig::packet(ip, 0xffff_ff00, 0, mac)
    }

    fn packet_backend(config: VmNetConfig) -> (AlignedMem, NetBackendHandle) {
        packet_backend_with_vcpus(config, 4)
    }

    fn packet_backend_with_vcpus(
        config: VmNetConfig,
        configured_vcpus: usize,
    ) -> (AlignedMem, NetBackendHandle) {
        let lanes = hyperflux_common::packet_default_lane_count(configured_vcpus.max(1));
        let mut mem = AlignedMem::new_for_lanes(lanes);
        let backend = Arc::new(Mutex::new(
            hyperflux_vmm::net_backend::NetBackend::new_with_config_and_vcpus(
                mem.as_mut_ptr(),
                mem.len() as u64,
                config,
                configured_vcpus,
            ),
        ));
        (mem, backend)
    }

    fn set_wake_interest(mem: &mut AlignedMem, rx_waiters: u32, tx_waiters: u32) {
        unsafe {
            std::ptr::write_volatile(
                mem.as_mut_ptr()
                    .add(hyperflux_common::NET_WAKE_INTEREST_OFFSET as usize)
                    .cast::<hyperflux_common::NetWakeInterest>(),
                hyperflux_common::NetWakeInterest {
                    generation: 2,
                    rx_waiters,
                    tx_waiters,
                    arm_count: (rx_waiters + tx_waiters) as u64,
                    ..hyperflux_common::NetWakeInterest::new()
                },
            );
        }
    }

    fn sorted_wake_request_details(service: &mut PacketService) -> Vec<PacketWakeRequest> {
        let mut requests = service.take_wake_requests();
        requests
            .sort_unstable_by_key(|request| (request.vm_id, request.lane.unwrap_or(usize::MAX)));
        requests
    }

    fn sorted_wake_requests(service: &mut PacketService) -> Vec<VmId> {
        sorted_wake_request_details(service)
            .into_iter()
            .map(|request| request.vm_id)
            .collect()
    }

    fn sorted_progress_request_details(service: &mut PacketService) -> Vec<PacketProgressRequest> {
        let mut requests = service.take_progress_requests();
        requests
            .sort_unstable_by_key(|request| (request.vm_id, request.lane.unwrap_or(usize::MAX)));
        requests
    }

    fn sorted_progress_requests(service: &mut PacketService) -> Vec<(VmId, u64)> {
        sorted_progress_request_details(service)
            .into_iter()
            .map(|request| (request.vm_id, request.source_mask))
            .collect()
    }

    fn sorted_active_rx_kicks(service: &mut PacketService) -> Vec<(VmId, usize)> {
        let mut requests = service.take_active_rx_kick_requests();
        requests.sort_unstable();
        requests
    }

    fn sorted_halted_rx_kicks(service: &mut PacketService) -> Vec<(VmId, usize)> {
        let mut requests = service.take_halted_rx_kick_requests();
        requests.sort_unstable();
        requests
    }

    fn ethernet_frame(dst: [u8; 6], src: [u8; 6], ethertype: u16, payload_len: usize) -> Vec<u8> {
        let mut frame = Vec::with_capacity(14 + payload_len);
        frame.extend_from_slice(&dst);
        frame.extend_from_slice(&src);
        frame.extend_from_slice(&ethertype.to_be_bytes());
        for idx in 0..payload_len {
            frame.push((idx as u8).wrapping_mul(17));
        }
        frame
    }

    fn tcp_ipv4_frame(
        dst: [u8; 6],
        src: [u8; 6],
        src_ip: [u8; 4],
        dst_ip: [u8; 4],
        src_port: u16,
        dst_port: u16,
    ) -> Vec<u8> {
        tcp_ipv4_frame_with_payload(dst, src, src_ip, dst_ip, src_port, dst_port, 0, &[])
    }

    #[allow(clippy::too_many_arguments)]
    fn tcp_ipv4_frame_with_payload(
        dst: [u8; 6],
        src: [u8; 6],
        src_ip: [u8; 4],
        dst_ip: [u8; 4],
        src_port: u16,
        dst_port: u16,
        flags: u8,
        payload: &[u8],
    ) -> Vec<u8> {
        let total_len = 20 + 20 + payload.len();
        let mut frame = Vec::with_capacity(14 + total_len);
        frame.extend_from_slice(&dst);
        frame.extend_from_slice(&src);
        frame.extend_from_slice(&0x0800u16.to_be_bytes());
        frame.push(0x45);
        frame.push(0);
        frame.extend_from_slice(&(total_len as u16).to_be_bytes());
        frame.extend_from_slice(&0u16.to_be_bytes());
        frame.extend_from_slice(&0u16.to_be_bytes());
        frame.push(64);
        frame.push(6);
        frame.extend_from_slice(&0u16.to_be_bytes());
        frame.extend_from_slice(&src_ip);
        frame.extend_from_slice(&dst_ip);
        frame.extend_from_slice(&src_port.to_be_bytes());
        frame.extend_from_slice(&dst_port.to_be_bytes());
        frame.extend_from_slice(&0u32.to_be_bytes());
        frame.extend_from_slice(&0u32.to_be_bytes());
        frame.push(5 << 4);
        frame.push(flags);
        frame.extend_from_slice(&4096u16.to_be_bytes());
        frame.extend_from_slice(&0u16.to_be_bytes());
        frame.extend_from_slice(&0u16.to_be_bytes());
        frame.extend_from_slice(payload);
        frame
    }

    #[test]
    fn packet_frame_mix_classifies_data_control_and_non_tcp() {
        let data = tcp_ipv4_frame_with_payload(
            [0x02, 0, 0, 0, 0, 2],
            [0x02, 0, 0, 0, 0, 1],
            [10, 77, 0, 1],
            [10, 77, 0, 2],
            1000,
            2000,
            TcpFrameMeta::TCP_ACK,
            &[1, 2, 3, 4],
        );
        let ack = tcp_ipv4_frame_with_payload(
            [0x02, 0, 0, 0, 0, 1],
            [0x02, 0, 0, 0, 0, 2],
            [10, 77, 0, 2],
            [10, 77, 0, 1],
            2000,
            1000,
            TcpFrameMeta::TCP_ACK,
            &[],
        );
        let arp = ethernet_frame([0xff; 6], [0x02, 0, 0, 0, 0, 1], 0x0806, 28);
        let frames = [
            GuestPacketRef {
                data: &data,
                flags: 0,
                queue_id: 0,
                flow_hash_hint: None,
                dst_ipv4_hint: None,
            },
            GuestPacketRef {
                data: &ack,
                flags: 0,
                queue_id: 0,
                flow_hash_hint: None,
                dst_ipv4_hint: None,
            },
            GuestPacketRef {
                data: &arp,
                flags: 0,
                queue_id: 0,
                flow_hash_hint: None,
                dst_ipv4_hint: None,
            },
        ];

        let mix = PacketFrameMix::from_packet_refs(&frames);
        assert_eq!(mix.tcp_data_frames, 1);
        assert_eq!(mix.tcp_control_frames, 1);
        assert_eq!(mix.non_tcp_frames, 1);
    }

    fn write_guest_tx_frames(mem: &mut AlignedMem, frames: &[Vec<u8>]) {
        write_guest_tx_frames_to_lane(mem, 0, frames);
    }

    fn write_guest_tx_frames_to_lane(mem: &mut AlignedMem, lane_idx: usize, frames: &[Vec<u8>]) {
        let hints = vec![None; frames.len()];
        write_guest_tx_frames_to_lane_with_hints(mem, lane_idx, frames, &hints);
    }

    fn write_guest_retained_tx_frames_to_lane(
        mem: &mut AlignedMem,
        lane_idx: usize,
        frames: &[Vec<u8>],
    ) {
        write_guest_retained_tx_frames_to_lane_with_host_release(mem, lane_idx, frames, false);
    }

    fn write_guest_host_released_retained_tx_frames_to_lane(
        mem: &mut AlignedMem,
        lane_idx: usize,
        frames: &[Vec<u8>],
    ) {
        write_guest_retained_tx_frames_to_lane_with_host_release(mem, lane_idx, frames, true);
    }

    fn write_guest_retained_tx_frames_to_lane_with_host_release(
        mem: &mut AlignedMem,
        lane_idx: usize,
        frames: &[Vec<u8>],
        host_release: bool,
    ) {
        unsafe {
            let base = mem.as_mut_ptr();
            let lane_ptr = base
                .add(hyperflux_common::NET_PACKET_LANE_TABLE_OFFSET as usize)
                .cast::<hyperflux_common::NetPacketLane>()
                .add(lane_idx);
            let lane = std::ptr::read_volatile(lane_ptr);
            assert_eq!(lane.lane_id as usize, lane_idx);
            let retained_start = lane.ring_len;
            assert!(retained_start + frames.len() as u32 <= lane.tx_packet_slots);
            let desc = base
                .add(lane.tx_desc_offset as usize)
                .cast::<hyperflux_common::NetPacketDesc>();
            for (idx, frame) in frames.iter().enumerate() {
                assert!(frame.len() <= hyperflux_common::NET_PACKET_BUF_SIZE);
                let buf_idx = lane.tx_packet_base_idx + retained_start + idx as u32;
                let mut packet_desc = hyperflux_common::NetPacketDesc {
                    buf_idx,
                    len: frame.len() as u16,
                    queue_id: lane.lane_id,
                    ..hyperflux_common::NetPacketDesc::empty()
                };
                if host_release {
                    packet_desc = packet_desc.with_tx_host_release_hint();
                }
                std::ptr::copy_nonoverlapping(
                    frame.as_ptr(),
                    base.add(
                        hyperflux_common::NET_PACKET_ARENA_OFFSET as usize
                            + buf_idx as usize * hyperflux_common::NET_PACKET_BUF_SIZE,
                    ),
                    frame.len(),
                );
                std::ptr::write(desc.add(idx), packet_desc);
            }
            let ring = base
                .add(lane.tx_queue_offset as usize)
                .cast::<hyperflux_common::NetQueueHeader>();
            (*ring).head = frames.len() as u32;
            let activity = base
                .add(hyperflux_common::NET_TX_ACTIVITY_OFFSET as usize)
                .cast::<hyperflux_common::NetPacketTxActivity>();
            let lane_bit = 1u64 << lane_idx;
            (*activity).lane_mask |= lane_bit;
            (*activity).set_count = (*activity).set_count.saturating_add(1);
        }
    }

    fn write_guest_tx_frames_to_lane_with_hints(
        mem: &mut AlignedMem,
        lane_idx: usize,
        frames: &[Vec<u8>],
        flow_hash_hints: &[Option<u64>],
    ) {
        let dst_ipv4_hints = vec![None; frames.len()];
        write_guest_tx_frames_to_lane_with_route_hints(
            mem,
            lane_idx,
            frames,
            flow_hash_hints,
            &dst_ipv4_hints,
        );
    }

    fn write_guest_tx_frames_to_lane_with_route_hints(
        mem: &mut AlignedMem,
        lane_idx: usize,
        frames: &[Vec<u8>],
        flow_hash_hints: &[Option<u64>],
        dst_ipv4_hints: &[Option<u32>],
    ) {
        assert_eq!(frames.len(), flow_hash_hints.len());
        assert_eq!(frames.len(), dst_ipv4_hints.len());
        unsafe {
            let base = mem.as_mut_ptr();
            let lane_ptr = base
                .add(hyperflux_common::NET_PACKET_LANE_TABLE_OFFSET as usize)
                .cast::<hyperflux_common::NetPacketLane>()
                .add(lane_idx);
            let lane = std::ptr::read_volatile(lane_ptr);
            assert_eq!(lane.lane_id as usize, lane_idx);
            let desc = base
                .add(lane.tx_desc_offset as usize)
                .cast::<hyperflux_common::NetPacketDesc>();
            for (idx, ((frame, flow_hash_hint), dst_ipv4_hint)) in frames
                .iter()
                .zip(flow_hash_hints.iter().copied())
                .zip(dst_ipv4_hints.iter().copied())
                .enumerate()
            {
                assert!(frame.len() <= hyperflux_common::NET_PACKET_BUF_SIZE);
                let buf_idx = lane.tx_packet_base_idx + idx as u32;
                let mut packet_desc = hyperflux_common::NetPacketDesc {
                    buf_idx,
                    len: frame.len() as u16,
                    queue_id: lane.lane_id,
                    ..hyperflux_common::NetPacketDesc::empty()
                };
                if let Some(flow_hash) = flow_hash_hint {
                    packet_desc = packet_desc.with_flow_hash_hint(flow_hash);
                }
                if let Some(dst_ip) = dst_ipv4_hint {
                    packet_desc = packet_desc.with_dst_ipv4_hint(dst_ip);
                }
                std::ptr::copy_nonoverlapping(
                    frame.as_ptr(),
                    base.add(
                        hyperflux_common::NET_PACKET_ARENA_OFFSET as usize
                            + buf_idx as usize * hyperflux_common::NET_PACKET_BUF_SIZE,
                    ),
                    frame.len(),
                );
                std::ptr::write(desc.add(idx), packet_desc);
            }
            let ring = base
                .add(lane.tx_queue_offset as usize)
                .cast::<hyperflux_common::NetQueueHeader>();
            (*ring).head = frames.len() as u32;
            let activity = base
                .add(hyperflux_common::NET_TX_ACTIVITY_OFFSET as usize)
                .cast::<hyperflux_common::NetPacketTxActivity>();
            let lane_bit = 1u64 << lane_idx;
            (*activity).lane_mask |= lane_bit;
            (*activity).set_count = (*activity).set_count.saturating_add(1);
        }
    }

    fn tx_ring_tail(mem: &mut AlignedMem) -> u32 {
        tx_ring_tail_for_lane(mem, 0)
    }

    fn tx_ring_tail_for_lane(mem: &mut AlignedMem, lane_idx: usize) -> u32 {
        unsafe {
            let base = mem.as_mut_ptr();
            let lane = std::ptr::read_volatile(
                base.add(hyperflux_common::NET_PACKET_LANE_TABLE_OFFSET as usize)
                    .cast::<hyperflux_common::NetPacketLane>()
                    .add(lane_idx),
            );
            assert_eq!(lane.lane_id as usize, lane_idx);
            let ring = base
                .add(lane.tx_queue_offset as usize)
                .cast::<hyperflux_common::NetQueueHeader>();
            std::ptr::read_volatile(&(*ring).tail)
        }
    }

    fn tx_retained_release_word_for_lane(
        mem: &mut AlignedMem,
        lane_idx: usize,
        word: usize,
    ) -> u64 {
        unsafe {
            let base = mem.as_mut_ptr();
            let lane = std::ptr::read_volatile(
                base.add(hyperflux_common::NET_PACKET_LANE_TABLE_OFFSET as usize)
                    .cast::<hyperflux_common::NetPacketLane>()
                    .add(lane_idx),
            );
            assert_eq!(lane.lane_id as usize, lane_idx);
            assert!(word < hyperflux_common::NET_PACKET_TX_RELEASE_BITMAP_WORDS);
            let bitmap = base
                .add(lane.tx_release_bitmap_offset as usize)
                .cast::<hyperflux_common::NetPacketTxReleaseBitmap>();
            std::ptr::read_volatile(&(*bitmap).words[word])
        }
    }

    fn rx_ring_head_for_lane(mem: &mut AlignedMem, lane_idx: usize) -> u32 {
        unsafe {
            let base = mem.as_mut_ptr();
            let lane = std::ptr::read_volatile(
                base.add(hyperflux_common::NET_PACKET_LANE_TABLE_OFFSET as usize)
                    .cast::<hyperflux_common::NetPacketLane>()
                    .add(lane_idx),
            );
            assert_eq!(lane.lane_id as usize, lane_idx);
            let ring = base
                .add(lane.rx_queue_offset as usize)
                .cast::<hyperflux_common::NetQueueHeader>();
            std::ptr::read_volatile(&(*ring).head)
        }
    }

    fn clear_guest_tx_ring(mem: &mut AlignedMem, lane_idx: usize) {
        unsafe {
            let base = mem.as_mut_ptr();
            let lane = std::ptr::read_volatile(
                base.add(hyperflux_common::NET_PACKET_LANE_TABLE_OFFSET as usize)
                    .cast::<hyperflux_common::NetPacketLane>()
                    .add(lane_idx),
            );
            let ring = base
                .add(lane.tx_queue_offset as usize)
                .cast::<hyperflux_common::NetQueueHeader>();
            std::ptr::write_volatile(&mut (*ring).head, 0);
            std::ptr::write_volatile(&mut (*ring).tail, 0);
            let activity = base
                .add(hyperflux_common::NET_TX_ACTIVITY_OFFSET as usize)
                .cast::<hyperflux_common::NetPacketTxActivity>();
            (*activity).lane_mask &= !(1u64 << lane_idx);
        }
    }

    fn rx_desc_flags(mem: &mut AlignedMem, lane_idx: usize, desc_idx: usize) -> u16 {
        unsafe {
            let base = mem.as_mut_ptr();
            let lane = std::ptr::read_volatile(
                base.add(hyperflux_common::NET_PACKET_LANE_TABLE_OFFSET as usize)
                    .cast::<hyperflux_common::NetPacketLane>()
                    .add(lane_idx),
            );
            let desc = base
                .add(lane.rx_desc_offset as usize)
                .cast::<hyperflux_common::NetPacketDesc>()
                .add(desc_idx);
            std::ptr::read_volatile(desc).flags
        }
    }

    fn advance_rx_tail(mem: &mut AlignedMem, count: u32) {
        advance_rx_tail_for_lane(mem, 0, count);
    }

    fn advance_rx_tail_for_lane(mem: &mut AlignedMem, lane_idx: usize, count: u32) {
        unsafe {
            let base = mem.as_mut_ptr();
            let lane = std::ptr::read_volatile(
                base.add(hyperflux_common::NET_PACKET_LANE_TABLE_OFFSET as usize)
                    .cast::<hyperflux_common::NetPacketLane>()
                    .add(lane_idx),
            );
            let ring = base
                .add(lane.rx_queue_offset as usize)
                .cast::<hyperflux_common::NetQueueHeader>();
            let tail = std::ptr::read_volatile(&(*ring).tail);
            let size = std::ptr::read_volatile(&(*ring).size);
            std::ptr::write_volatile(&mut (*ring).tail, (tail + count) & (size - 1));
        }
    }

    #[test]
    fn rejects_duplicate_identity() {
        let mut service = PacketService::default();
        let (_mem_a, backend_a) = packet_backend(packet_config(0x0a00_0002, [2, 0, 0, 0, 0, 2]));
        let (_mem_b, backend_b) = packet_backend(packet_config(0x0a00_0002, [2, 0, 0, 0, 0, 3]));

        service
            .register_vm(
                1,
                packet_config(0x0a00_0002, [2, 0, 0, 0, 0, 2]),
                backend_a,
                None,
            )
            .expect("register first VM");
        assert!(
            service
                .register_vm(
                    2,
                    packet_config(0x0a00_0002, [2, 0, 0, 0, 0, 3]),
                    backend_b,
                    None,
                )
                .is_err()
        );
    }

    #[test]
    fn routes_same_host_unicast_and_tracks_stats() {
        let mut service = PacketService::default();
        let mac_a = [2, 0, 0, 0, 0, 2];
        let mac_b = [2, 0, 0, 0, 0, 3];
        let (_mem_a, backend_a) = packet_backend(packet_config(0x0a00_0002, mac_a));
        let (mut mem_b, backend_b) = packet_backend(packet_config(0x0a00_0003, mac_b));
        set_wake_interest(&mut mem_b, 1, 0);

        service
            .register_vm(1, packet_config(0x0a00_0002, mac_a), backend_a, None)
            .expect("register source VM");
        service
            .register_vm(2, packet_config(0x0a00_0003, mac_b), backend_b, None)
            .expect("register target VM");

        let frame = ethernet_frame(mac_b, mac_a, 0x0800, 64);
        service.route_from_vm(
            1,
            GuestPacketFrame {
                data: frame.clone(),
                flags: 0,
                queue_id: 0,
            },
        );
        let stats = service.stats();

        assert_eq!(stats.local_switch_frames, 1);
        assert_eq!(stats.local_switch_bytes, frame.len() as u64);
        assert_eq!(stats.vm_rx_frames, 1);
        assert_eq!(stats.vm_rx_bytes, frame.len() as u64);
        assert_eq!(stats.external_tx_frames, 0);
        assert_eq!(stats.dropped_frames, 0);
        assert_eq!(
            rx_desc_flags(&mut mem_b, 0, 0),
            LOCAL_RX_CHECKSUM_UNNECESSARY_FLAGS
        );
        assert_eq!(stats.wake_callbacks, 1);
        assert_eq!(stats.rx_wake_callbacks, 1);
        assert_eq!(stats.rx_wake_zero_core, 1);
        assert_eq!(stats.wake_callbacks_coalesced, 0);
        assert_eq!(stats.rx_wake_fast_suppressed, 0);
        assert_eq!(sorted_wake_requests(&mut service), vec![2]);
        assert_eq!(
            sorted_progress_requests(&mut service),
            vec![(2, RUNTIME_PROGRESS_SOURCE_PACKET_RX)]
        );
    }

    #[test]
    fn rx_progress_is_edge_triggered_for_nonempty_lane() {
        let mut service = PacketService::default();
        let mac_a = [2, 0, 0, 0, 0, 2];
        let mac_b = [2, 0, 0, 0, 0, 3];
        let (_mem_a, backend_a) = packet_backend(packet_config(0x0a00_0002, mac_a));
        let (_mem_b, backend_b) = packet_backend(packet_config(0x0a00_0003, mac_b));

        service
            .register_vm(1, packet_config(0x0a00_0002, mac_a), backend_a, None)
            .expect("register source VM");
        service
            .register_vm(2, packet_config(0x0a00_0003, mac_b), backend_b, None)
            .expect("register target VM");
        service.set_vm_active_for_wake(2, true);

        let frame = ethernet_frame(mac_b, mac_a, 0x0800, 64);
        service.route_from_vm(
            1,
            GuestPacketFrame {
                data: frame.clone(),
                flags: 0,
                queue_id: 0,
            },
        );
        assert_eq!(
            sorted_progress_requests(&mut service),
            vec![(2, RUNTIME_PROGRESS_SOURCE_PACKET_RX)]
        );
        assert_eq!(service.stats().progress_rx_requests, 1);
        assert_eq!(service.stats().rx_progress_nonempty_suppressed, 0);

        service.route_from_vm(
            1,
            GuestPacketFrame {
                data: frame,
                flags: 0,
                queue_id: 0,
            },
        );
        assert!(sorted_progress_requests(&mut service).is_empty());
        assert_eq!(service.stats().progress_rx_requests, 1);
        assert_eq!(service.stats().rx_progress_nonempty_suppressed, 1);
    }

    #[test]
    fn local_rx_checksum_unnecessary_policy_marks_target_descriptor_when_enabled() {
        let mut service = PacketService::default();
        service.set_local_rx_checksum_unnecessary(true);
        let mac_a = [2, 0, 0, 0, 0, 2];
        let mac_b = [2, 0, 0, 0, 0, 3];
        let (_mem_a, backend_a) = packet_backend(packet_config(0x0a00_0002, mac_a));
        let (mut mem_b, backend_b) = packet_backend(packet_config(0x0a00_0003, mac_b));

        service
            .register_vm(1, packet_config(0x0a00_0002, mac_a), backend_a, None)
            .expect("register source VM");
        service
            .register_vm(2, packet_config(0x0a00_0003, mac_b), backend_b, None)
            .expect("register target VM");

        service.route_from_vm(
            1,
            GuestPacketFrame {
                data: ethernet_frame(mac_b, mac_a, 0x0800, 64),
                flags: 0,
                queue_id: 0,
            },
        );

        assert_eq!(
            rx_desc_flags(&mut mem_b, 0, 0),
            LOCAL_RX_CHECKSUM_UNNECESSARY_FLAGS
        );
    }

    #[test]
    fn same_host_unicast_wakes_inactive_target_without_rx_interest() {
        let mut service = PacketService::default();
        let mac_a = [2, 0, 0, 0, 0, 2];
        let mac_b = [2, 0, 0, 0, 0, 3];
        let (_mem_a, backend_a) = packet_backend(packet_config(0x0a00_0002, mac_a));
        let (_mem_b, backend_b) = packet_backend(packet_config(0x0a00_0003, mac_b));

        service
            .register_vm(1, packet_config(0x0a00_0002, mac_a), backend_a, None)
            .expect("register source VM");
        service
            .register_vm(2, packet_config(0x0a00_0003, mac_b), backend_b, None)
            .expect("register target VM");

        service.route_from_vm(
            1,
            GuestPacketFrame {
                data: ethernet_frame(mac_b, mac_a, 0x0800, 64),
                flags: 0,
                queue_id: 0,
            },
        );
        let stats = service.stats();

        assert_eq!(stats.vm_rx_frames, 1);
        assert_eq!(stats.wake_callbacks, 1);
        assert_eq!(stats.rx_wake_callbacks, 1);
        assert_eq!(stats.rx_wake_zero_core, 1);
        assert_eq!(stats.rx_wake_suppressed, 0);
        assert_eq!(sorted_wake_requests(&mut service), vec![2]);
        assert_eq!(
            sorted_progress_requests(&mut service),
            vec![(2, RUNTIME_PROGRESS_SOURCE_PACKET_RX)]
        );
    }

    #[test]
    fn same_host_unicast_suppresses_host_wake_for_active_target() {
        let mut service = PacketService::default();
        let mac_a = [2, 0, 0, 0, 0, 2];
        let mac_b = [2, 0, 0, 0, 0, 3];
        let (_mem_a, backend_a) = packet_backend(packet_config(0x0a00_0002, mac_a));
        let (mut mem_b, backend_b) = packet_backend(packet_config(0x0a00_0003, mac_b));
        set_wake_interest(&mut mem_b, 1, 0);

        service
            .register_vm(1, packet_config(0x0a00_0002, mac_a), backend_a, None)
            .expect("register source VM");
        service
            .register_vm(2, packet_config(0x0a00_0003, mac_b), backend_b, None)
            .expect("register target VM");
        service.set_rx_kick_policy(true, false);
        service.set_vm_active_for_wake(2, true);

        service.route_from_vm(
            1,
            GuestPacketFrame {
                data: ethernet_frame(mac_b, mac_a, 0x0800, 64),
                flags: 0,
                queue_id: 0,
            },
        );
        let stats = service.stats();

        assert_eq!(stats.vm_rx_frames, 1);
        assert_eq!(stats.wake_callbacks, 0);
        assert_eq!(stats.rx_wake_callbacks, 0);
        assert_eq!(stats.rx_wake_active_suppressed, 1);
        assert_eq!(stats.rx_wake_fast_suppressed, 1);
        assert_eq!(stats.active_rx_kick_requests, 1);
        assert_eq!(stats.rx_wake_zero_core, 0);
        assert!(sorted_wake_requests(&mut service).is_empty());
        assert_eq!(sorted_active_rx_kicks(&mut service), vec![(2, 0)]);
        assert_eq!(
            sorted_progress_requests(&mut service),
            vec![(2, RUNTIME_PROGRESS_SOURCE_PACKET_RX)]
        );
    }

    #[test]
    fn wake_suppression_is_lane_aware() {
        let mut service = PacketService::default();
        let mac = [2, 0, 0, 0, 0, 3];
        let (_mem, backend) = packet_backend(packet_config(0x0a00_0003, mac));

        service
            .register_vm(2, packet_config(0x0a00_0003, mac), backend, None)
            .expect("register VM");
        service.set_rx_kick_policy(true, false);
        service.set_vm_active_lanes(2, 4, 0b0010);

        service.request_wake(2, WAKE_REASON_RX, Some(1));
        service.request_wake(2, WAKE_REASON_RX, Some(2));

        let stats = service.stats();
        assert_eq!(stats.rx_wake_active_suppressed, 2);
        assert_eq!(stats.active_rx_kick_requests, 1);
        assert_eq!(stats.active_rx_kick_coalesced, 1);
        assert_eq!(stats.rx_wake_callbacks, 0);
        assert!(sorted_wake_request_details(&mut service).is_empty());
        assert_eq!(sorted_active_rx_kicks(&mut service), vec![(2, 1)]);
    }

    #[test]
    fn wake_suppression_remaps_inactive_logical_lanes_to_active_owners() {
        let mut service = PacketService::default();
        let mac = [2, 0, 0, 0, 0, 3];
        let (_mem, backend) = packet_backend(packet_config(0x0a00_0003, mac));

        service
            .register_vm(2, packet_config(0x0a00_0003, mac), backend, None)
            .expect("register VM");
        service.set_rx_kick_policy(true, false);
        service.set_vm_active_lanes(2, 4, 0b0101);

        service.request_wake(2, WAKE_REASON_RX, Some(1));
        service.request_wake(2, WAKE_REASON_RX, Some(3));

        let stats = service.stats();
        assert_eq!(stats.rx_wake_active_suppressed, 2);
        assert_eq!(stats.active_rx_kick_requests, 2);
        assert_eq!(stats.rx_wake_callbacks, 0);
        assert!(sorted_wake_request_details(&mut service).is_empty());
        assert_eq!(sorted_active_rx_kicks(&mut service), vec![(2, 0), (2, 2)]);
    }

    #[test]
    fn halted_active_lane_requests_halted_rx_kick() {
        let mut service = PacketService::default();
        let mac = [2, 0, 0, 0, 0, 3];
        let (_mem, backend) = packet_backend(packet_config(0x0a00_0003, mac));

        service
            .register_vm(2, packet_config(0x0a00_0003, mac), backend, None)
            .expect("register VM");
        service.set_rx_kick_policy(false, true);
        service.set_vm_lane_activity(2, 4, 0b0010, 0, 0b0010);

        service.request_wake(2, WAKE_REASON_RX, Some(1));
        service.request_wake(2, WAKE_REASON_RX, Some(1));

        let stats = service.stats();
        assert_eq!(stats.rx_wake_active_suppressed, 2);
        assert_eq!(stats.active_rx_kick_requests, 0);
        assert_eq!(stats.halted_rx_kick_requests, 1);
        assert_eq!(stats.halted_rx_kick_coalesced, 1);
        assert!(sorted_wake_request_details(&mut service).is_empty());
        assert!(sorted_active_rx_kicks(&mut service).is_empty());
        assert_eq!(sorted_halted_rx_kicks(&mut service), vec![(2, 1)]);
    }

    #[test]
    fn wake_suppression_tracks_pending_activation_per_lane() {
        let mut service = PacketService::default();
        let mac = [2, 0, 0, 0, 0, 3];
        let (_mem, backend) = packet_backend(packet_config(0x0a00_0003, mac));

        service
            .register_vm(2, packet_config(0x0a00_0003, mac), backend, None)
            .expect("register VM");
        service.set_vm_lane_activity(2, 4, 0, 0b0100, 0);

        service.request_wake(2, WAKE_REASON_RX, Some(2));
        service.request_wake(2, WAKE_REASON_TX_SPACE, Some(3));

        let stats = service.stats();
        assert_eq!(stats.rx_wake_pending_suppressed, 1);
        assert_eq!(stats.tx_space_wake_pending_suppressed, 1);
        assert_eq!(stats.tx_space_wake_callbacks, 0);
        assert!(sorted_wake_request_details(&mut service).is_empty());
    }

    #[test]
    fn repeated_wakes_coalesce_per_vm_lane() {
        let mut service = PacketService::default();
        let mac = [2, 0, 0, 0, 0, 3];
        let (_mem, backend) = packet_backend(packet_config(0x0a00_0003, mac));

        service
            .register_vm(2, packet_config(0x0a00_0003, mac), backend, None)
            .expect("register VM");
        service.set_vm_active_lanes(2, 4, 0);

        service.request_wake(2, WAKE_REASON_RX, Some(0));
        service.request_wake(2, WAKE_REASON_RX, Some(0));
        service.request_wake(2, WAKE_REASON_RX, Some(1));

        let stats = service.stats();
        assert_eq!(stats.wake_callbacks, 2);
        assert_eq!(stats.wake_callbacks_coalesced, 1);
        let wakes = sorted_wake_request_details(&mut service);
        assert_eq!(wakes.len(), 2);
        assert_eq!(wakes[0].lane, Some(0));
        assert_eq!(wakes[1].lane, Some(1));
    }

    #[test]
    fn tcp_flow_progress_steers_to_stable_active_lane() {
        let mut service = PacketService::default();
        let mac = [2, 0, 0, 0, 0, 3];
        let (mut mem, backend) = packet_backend(packet_config(0x0a00_0003, mac));

        service
            .register_vm(2, packet_config(0x0a00_0003, mac), backend, None)
            .expect("register VM");
        service.set_vm_active_lanes(2, 4, 0b1010);

        let frame = tcp_ipv4_frame(
            mac,
            [2, 0, 0, 0, 0, 2],
            [10, 0, 0, 2],
            [10, 0, 0, 3],
            1234,
            32501,
        );
        assert_eq!(tcp_ipv4_flow_hash(&frame), tcp_ipv4_flow_hash(&frame));

        service.deliver_to_vm(2, &frame);
        let first = sorted_progress_request_details(&mut service);
        assert_eq!(first.len(), 1);
        let lane = first[0].lane.expect("TCP flow should select a lane");
        assert!(lane == 1 || lane == 3);
        advance_rx_tail_for_lane(&mut mem, lane, 1);

        service.deliver_to_vm(2, &frame);
        let second = sorted_progress_request_details(&mut service);
        assert_eq!(second.len(), 1);
        assert_eq!(second[0].lane, Some(lane));

        let stats = service.stats();
        assert_eq!(stats.flow_hashable_frames, 2);
        assert_eq!(stats.flow_hint_missing_frames, 2);
        assert_eq!(stats.lane_progress_rx_requests, 2);
        assert_eq!(stats.rx_wake_active_suppressed, 2);
    }

    #[test]
    fn progress_flush_with_control_publishes_inline_to_lane_once() {
        let mut service = PacketService::default();
        let mac = [2, 0, 0, 0, 0, 3];
        let (_packet_mem, backend) = packet_backend_with_vcpus(packet_config(0x0a00_0003, mac), 4);
        let (_control_mem, control) = control_plane(4);

        service
            .register_vm_with_control(
                2,
                packet_config(0x0a00_0003, mac),
                backend,
                Some(control.clone()),
            )
            .expect("register VM");
        service.set_vm_active_lanes(2, 4, 0b1111);

        service.request_progress(2, RUNTIME_PROGRESS_SOURCE_PACKET_RX, Some(2));
        service.request_progress(2, RUNTIME_PROGRESS_SOURCE_PACKET_RX, Some(2));
        assert_eq!(
            control
                .read_runtime_progress_lane_snapshot(2)
                .expect("runtime progress lane before flush")
                .publish_count,
            0
        );

        service.flush_inline_progress_publications();

        let lane = control
            .read_runtime_progress_lane_snapshot(2)
            .expect("runtime progress lane");
        assert_eq!(lane.packet_rx_seq, 1);
        assert_eq!(lane.packet_tx_space_seq, 0);
        assert_eq!(lane.publish_count, 1);
        assert_eq!(control.read_runtime_progress_snapshot().publish_count, 0);

        let progress = sorted_progress_request_details(&mut service);
        assert_eq!(progress.len(), 1);
        assert_eq!(progress[0].vm_id, 2);
        assert_eq!(progress[0].lane, Some(2));
        assert_eq!(progress[0].source_mask, RUNTIME_PROGRESS_SOURCE_PACKET_RX);
        assert_eq!(
            progress[0].inline_published_mask,
            RUNTIME_PROGRESS_SOURCE_PACKET_RX
        );

        let stats = service.stats();
        assert_eq!(stats.inline_progress_publications, 1);
        assert_eq!(stats.inline_progress_lane_publications, 1);
        assert_eq!(stats.inline_progress_global_fallback_publications, 0);
        assert_eq!(stats.inline_progress_packet_rx_publications, 1);
        assert_eq!(stats.progress_requests, 1);
        assert_eq!(stats.progress_requests_coalesced, 1);
    }

    #[test]
    fn progress_without_control_remains_deferred() {
        let mut service = PacketService::default();
        let mac = [2, 0, 0, 0, 0, 3];
        let (_packet_mem, backend) = packet_backend_with_vcpus(packet_config(0x0a00_0003, mac), 4);

        service
            .register_vm(2, packet_config(0x0a00_0003, mac), backend, None)
            .expect("register VM");
        service.set_vm_active_lanes(2, 4, 0b1111);

        service.request_progress(
            2,
            RUNTIME_PROGRESS_SOURCE_PACKET_RX | RUNTIME_PROGRESS_SOURCE_PACKET_TX_SPACE,
            Some(3),
        );
        service.flush_inline_progress_publications();

        let progress = sorted_progress_request_details(&mut service);
        assert_eq!(progress.len(), 1);
        assert_eq!(progress[0].vm_id, 2);
        assert_eq!(progress[0].lane, Some(3));
        assert_eq!(
            progress[0].source_mask,
            RUNTIME_PROGRESS_SOURCE_PACKET_RX | RUNTIME_PROGRESS_SOURCE_PACKET_TX_SPACE
        );
        assert_eq!(progress[0].inline_published_mask, 0);

        let stats = service.stats();
        assert_eq!(stats.inline_progress_publications, 0);
        assert_eq!(stats.progress_requests, 1);
        assert_eq!(stats.lane_progress_requests, 1);
    }

    #[test]
    fn final_multi_lane_rx_flushes_share_backend_lock() {
        let mut service = PacketService::default();
        let mac = [2, 0, 0, 0, 0, 3];
        let (_mem, backend) = packet_backend_with_vcpus(packet_config(0x0a00_0003, mac), 2);

        service
            .register_vm(2, packet_config(0x0a00_0003, mac), backend, None)
            .expect("register VM");
        service.set_vm_active_lanes(2, 2, 0b11);

        let mut arp_reply = ethernet_frame(mac, [2, 0, 0, 0, 0, 2], 0x0806, 28);
        arp_reply[20..22].copy_from_slice(&2u16.to_be_bytes());

        service.deliver_frame_views_to_vm_lanes(
            2,
            core::iter::once(PacketFrameView {
                data: &arp_reply,
                rx_flags: LOCAL_RX_CHECKSUM_UNNECESSARY_FLAGS,
                flow_hash_hint: None,
            }),
            true,
        );

        let stats = service.stats();
        assert_eq!(stats.rx_batch_calls, 2);
        assert_eq!(stats.rx_backend_lock_lane_flushes, 2);
        assert_eq!(stats.rx_backend_lock_acquires, 1);
    }

    #[test]
    fn valid_guest_flow_hash_hint_is_validated_and_counted() {
        let mut service = PacketService::default();
        let mac_a = [2, 0, 0, 0, 0, 2];
        let mac_b = [2, 0, 0, 0, 0, 3];
        let (mut mem_a, backend_a) = packet_backend(packet_config(0x0a00_0002, mac_a));
        let (_mem_b, backend_b) = packet_backend(packet_config(0x0a00_0003, mac_b));

        service
            .register_vm(1, packet_config(0x0a00_0002, mac_a), backend_a, None)
            .expect("register source VM");
        service
            .register_vm(2, packet_config(0x0a00_0003, mac_b), backend_b, None)
            .expect("register target VM");
        service.set_vm_active_lanes(2, 4, 0b1111);

        let frame = tcp_ipv4_frame_with_payload(
            mac_b,
            mac_a,
            [10, 0, 0, 2],
            [10, 0, 0, 3],
            47000,
            32501,
            TcpFrameMeta::TCP_SYN,
            &[],
        );
        let hint = tcp_ipv4_flow_hash(&frame).expect("TCP frame hash");
        write_guest_tx_frames_to_lane_with_hints(
            &mut mem_a,
            0,
            std::slice::from_ref(&frame),
            &[Some(hint)],
        );

        service.poll_once(8);
        let stats = service.stats();

        assert_eq!(stats.local_switch_frames, 1);
        assert_eq!(stats.borrowed_local_frames, 1);
        assert_eq!(stats.flow_hashable_frames, 1);
        assert_eq!(stats.flow_hint_valid_frames, 1);
        assert_eq!(stats.flow_hint_bad_frames, 0);
        assert_eq!(stats.flow_hint_missing_frames, 0);
        assert_eq!(stats.flow_state_new_syn, 1);
        assert_eq!(stats.external_copied_frames, 0);
    }

    #[test]
    fn bad_guest_flow_hash_hint_is_ignored_and_counted() {
        let mut service = PacketService::default();
        let mac_a = [2, 0, 0, 0, 0, 2];
        let mac_b = [2, 0, 0, 0, 0, 3];
        let (mut mem_a, backend_a) = packet_backend(packet_config(0x0a00_0002, mac_a));
        let (_mem_b, backend_b) = packet_backend(packet_config(0x0a00_0003, mac_b));

        service
            .register_vm(1, packet_config(0x0a00_0002, mac_a), backend_a, None)
            .expect("register source VM");
        service
            .register_vm(2, packet_config(0x0a00_0003, mac_b), backend_b, None)
            .expect("register target VM");
        service.set_vm_active_lanes(2, 4, 0b1111);

        let frame = tcp_ipv4_frame_with_payload(
            mac_b,
            mac_a,
            [10, 0, 0, 2],
            [10, 0, 0, 3],
            47001,
            32501,
            TcpFrameMeta::TCP_SYN,
            &[],
        );
        let bad_hint = tcp_ipv4_flow_hash(&frame)
            .expect("TCP frame hash")
            .wrapping_add(1);
        write_guest_tx_frames_to_lane_with_hints(
            &mut mem_a,
            0,
            std::slice::from_ref(&frame),
            &[Some(bad_hint)],
        );

        service.poll_once(8);
        let stats = service.stats();

        assert_eq!(stats.local_switch_frames, 1);
        assert_eq!(stats.borrowed_local_frames, 1);
        assert_eq!(stats.flow_hashable_frames, 1);
        assert_eq!(stats.flow_hint_valid_frames, 0);
        assert_eq!(stats.flow_hint_bad_frames, 1);
        assert_eq!(stats.flow_hint_missing_frames, 0);
        assert_eq!(stats.flow_state_new_syn, 1);
        assert_eq!(stats.external_copied_frames, 0);
    }

    #[test]
    fn local_ip_target_path_routes_only_registered_ip_and_matching_mac() {
        let mut service = PacketService::default();
        service.set_packet_local_ip_targets(true);
        let mac_a = [2, 0, 0, 0, 0, 2];
        let mac_b = [2, 0, 0, 0, 0, 3];
        let (mut mem_a, backend_a) = packet_backend(packet_config(0x0a00_0002, mac_a));
        let (_mem_b, backend_b) = packet_backend(packet_config(0x0a00_0003, mac_b));

        service
            .register_vm(1, packet_config(0x0a00_0002, mac_a), backend_a, None)
            .expect("register source VM");
        service
            .register_vm(2, packet_config(0x0a00_0003, mac_b), backend_b, None)
            .expect("register target VM");

        let frame = tcp_ipv4_frame_with_payload(
            mac_b,
            mac_a,
            [10, 0, 0, 2],
            [10, 0, 0, 3],
            47002,
            32501,
            TcpFrameMeta::TCP_SYN,
            &[],
        );
        write_guest_tx_frames(&mut mem_a, std::slice::from_ref(&frame));

        service.poll_once(8);
        let stats = service.stats();

        assert_eq!(stats.local_switch_frames, 1);
        assert_eq!(stats.borrowed_local_frames, 1);
        assert_eq!(stats.external_tx_frames, 0);
        assert_eq!(stats.local_ip_target_candidates, 1);
        assert_eq!(stats.local_ip_target_hits, 1);
        assert_eq!(stats.local_ip_target_misses, 0);
        assert_eq!(stats.local_ip_target_mac_mismatches, 0);
    }

    #[test]
    fn descriptor_dst_ip_hint_routes_without_frame_parse_diagnostic() {
        let mut service = PacketService::default();
        let mac_a = [2, 0, 0, 0, 0, 2];
        let mac_b = [2, 0, 0, 0, 0, 3];
        let (mut mem_a, backend_a) = packet_backend(packet_config(0x0a00_0002, mac_a));
        let (_mem_b, backend_b) = packet_backend(packet_config(0x0a00_0003, mac_b));

        service
            .register_vm(1, packet_config(0x0a00_0002, mac_a), backend_a, None)
            .expect("register source VM");
        service
            .register_vm(2, packet_config(0x0a00_0003, mac_b), backend_b, None)
            .expect("register target VM");

        let frame = ethernet_frame(mac_b, mac_a, 0x86dd, 64);
        write_guest_tx_frames_to_lane_with_route_hints(
            &mut mem_a,
            0,
            std::slice::from_ref(&frame),
            &[None],
            &[Some(0x0a00_0003)],
        );

        service.poll_once(8);
        let stats = service.stats();

        assert!(!service.packet_local_ip_targets_enabled());
        assert_eq!(stats.local_switch_frames, 1);
        assert_eq!(stats.borrowed_local_frames, 1);
        assert_eq!(stats.external_tx_frames, 0);
        assert_eq!(stats.local_ip_target_candidates, 1);
        assert_eq!(stats.local_ip_target_hits, 1);
        assert_eq!(stats.local_ip_target_misses, 0);
        assert_eq!(stats.local_ip_target_mac_mismatches, 0);
    }

    #[test]
    fn descriptor_dst_ip_hint_cannot_override_destination_mac() {
        let mut service = PacketService::default();
        let mac_a = [2, 0, 0, 0, 0, 2];
        let mac_b = [2, 0, 0, 0, 0, 3];
        let wrong_mac = [2, 0, 0, 0, 0, 4];
        let (mut mem_a, backend_a) = packet_backend(packet_config(0x0a00_0002, mac_a));
        let (_mem_b, backend_b) = packet_backend(packet_config(0x0a00_0003, mac_b));

        service
            .register_vm(1, packet_config(0x0a00_0002, mac_a), backend_a, None)
            .expect("register source VM");
        service
            .register_vm(2, packet_config(0x0a00_0003, mac_b), backend_b, None)
            .expect("register target VM");

        let frame = ethernet_frame(wrong_mac, mac_a, 0x86dd, 64);
        write_guest_tx_frames_to_lane_with_route_hints(
            &mut mem_a,
            0,
            std::slice::from_ref(&frame),
            &[None],
            &[Some(0x0a00_0003)],
        );

        service.poll_once(8);
        let stats = service.stats();

        assert_eq!(stats.local_switch_frames, 0);
        assert_eq!(stats.borrowed_local_frames, 0);
        assert_eq!(stats.external_tx_frames, 1);
        assert_eq!(stats.local_ip_target_candidates, 1);
        assert_eq!(stats.local_ip_target_hits, 0);
        assert_eq!(stats.local_ip_target_misses, 0);
        assert_eq!(stats.local_ip_target_mac_mismatches, 1);
    }

    #[test]
    fn local_ip_target_path_rejects_mismatched_destination_mac() {
        let mut service = PacketService::default();
        service.set_packet_local_ip_targets(true);
        let mac_a = [2, 0, 0, 0, 0, 2];
        let mac_b = [2, 0, 0, 0, 0, 3];
        let wrong_mac = [2, 0, 0, 0, 0, 4];
        let (mut mem_a, backend_a) = packet_backend(packet_config(0x0a00_0002, mac_a));
        let (_mem_b, backend_b) = packet_backend(packet_config(0x0a00_0003, mac_b));

        service
            .register_vm(1, packet_config(0x0a00_0002, mac_a), backend_a, None)
            .expect("register source VM");
        service
            .register_vm(2, packet_config(0x0a00_0003, mac_b), backend_b, None)
            .expect("register target VM");

        let frame = tcp_ipv4_frame_with_payload(
            wrong_mac,
            mac_a,
            [10, 0, 0, 2],
            [10, 0, 0, 3],
            47003,
            32501,
            TcpFrameMeta::TCP_SYN,
            &[],
        );
        write_guest_tx_frames(&mut mem_a, std::slice::from_ref(&frame));

        service.poll_once(8);
        let stats = service.stats();

        assert_eq!(stats.local_switch_frames, 0);
        assert_eq!(stats.borrowed_local_frames, 0);
        assert_eq!(stats.external_tx_frames, 1);
        assert_eq!(stats.local_ip_target_candidates, 1);
        assert_eq!(stats.local_ip_target_hits, 0);
        assert_eq!(stats.local_ip_target_misses, 0);
        assert_eq!(stats.local_ip_target_mac_mismatches, 1);
    }

    #[test]
    fn tcp_syn_flows_are_assigned_round_robin_across_lanes() {
        let mut service = PacketService::default();
        let mac = [2, 0, 0, 0, 0, 3];
        let (_mem, backend) = packet_backend(packet_config(0x0a00_0003, mac));

        service
            .register_vm(2, packet_config(0x0a00_0003, mac), backend, None)
            .expect("register VM");
        service.set_vm_active_lanes(2, 4, 0b1111);

        for port in 47000..47008 {
            let frame = tcp_ipv4_frame_with_payload(
                mac,
                [2, 0, 0, 0, 0, 2],
                [10, 77, 0, 1],
                [10, 77, 0, 40],
                port,
                11211,
                TcpFrameMeta::TCP_SYN,
                &[],
            );
            service.deliver_to_vm(2, &frame);
        }

        let stats = service.stats();
        assert_eq!(stats.flow_hashable_frames, 8);
        assert_eq!(stats.flow_state_new_syn, 8);
        assert_eq!(stats.flow_state_hits, 0);
        assert_eq!(stats.flow_state_high_water, 8);
        assert_eq!(&stats.flow_lane_assignments[..4], &[2, 2, 2, 2]);
        assert_eq!(&stats.rx_lane_delivered_frames[..4], &[2, 2, 2, 2]);
    }

    #[test]
    fn tcp_lane_stats_cover_high_packet_lanes() {
        let mut service = PacketService::default();
        let mac = [2, 0, 0, 0, 0, 3];
        let (_mem, backend) = packet_backend_with_vcpus(packet_config(0x0a00_0003, mac), 64);

        service
            .register_vm(2, packet_config(0x0a00_0003, mac), backend, None)
            .expect("register VM");
        service.set_vm_active_lanes(2, 64, u64::MAX);

        for idx in 0..64 {
            let frame = tcp_ipv4_frame_with_payload(
                mac,
                [2, 0, 0, 0, 0, 2],
                [10, 77, 0, 1],
                [10, 77, 0, 40],
                48000 + idx as u16,
                11211,
                TcpFrameMeta::TCP_SYN,
                &[],
            );
            service.deliver_to_vm(2, &frame);
        }

        let stats = service.stats();
        assert_eq!(stats.flow_hashable_frames, 64);
        assert_eq!(stats.flow_state_new_syn, 64);
        assert_eq!(stats.flow_state_high_water, 64);
        assert!(stats.flow_lane_assignments.iter().all(|count| *count == 1));
        assert!(
            stats
                .rx_lane_delivered_frames
                .iter()
                .all(|count| *count == 1)
        );
    }

    #[test]
    fn tcp_flow_state_is_bounded_and_evicts_old_entries() {
        let mut service = PacketService::default();
        let mac = [2, 0, 0, 0, 0, 3];
        let (_mem, backend) = packet_backend(packet_config(0x0a00_0003, mac));

        service
            .register_vm(2, packet_config(0x0a00_0003, mac), backend, None)
            .expect("register VM");
        service.set_vm_active_lanes(2, 4, 0b1111);

        for idx in 0..=MAX_RX_FLOW_STATE_ENTRIES {
            let frame = tcp_ipv4_frame_with_payload(
                mac,
                [2, 0, 0, 0, 0, 2],
                [10, 77, 0, 1],
                [10, 77, 0, 40],
                10000 + idx as u16,
                11211,
                TcpFrameMeta::TCP_SYN,
                &[],
            );
            service.deliver_to_vm(2, &frame);
        }

        let vm = service.vms.get(&2).expect("registered VM");
        assert_eq!(vm.rx_flow_lanes.len(), MAX_RX_FLOW_STATE_ENTRIES);
        assert_eq!(vm.rx_flow_order.len(), MAX_RX_FLOW_STATE_ENTRIES);

        let stats = service.stats();
        assert_eq!(
            stats.flow_state_new_syn,
            (MAX_RX_FLOW_STATE_ENTRIES + 1) as u64
        );
        assert_eq!(stats.flow_state_high_water, MAX_RX_FLOW_STATE_ENTRIES);
        assert_eq!(stats.flow_state_evictions, 1);
        assert_eq!(stats.dropped_frames, 0);
    }

    #[test]
    fn tcp_unknown_non_syn_uses_hash_fallback_without_allocating_flow_state() {
        let mut service = PacketService::default();
        let mac = [2, 0, 0, 0, 0, 3];
        let (_mem, backend) = packet_backend(packet_config(0x0a00_0003, mac));

        service
            .register_vm(2, packet_config(0x0a00_0003, mac), backend, None)
            .expect("register VM");
        service.set_vm_active_lanes(2, 4, 0b1111);

        let payload = tcp_ipv4_frame_with_payload(
            mac,
            [2, 0, 0, 0, 0, 2],
            [10, 77, 0, 1],
            [10, 77, 0, 40],
            47000,
            11211,
            TcpFrameMeta::TCP_ACK,
            b"get",
        );

        service.deliver_to_vm(2, &payload);
        service.deliver_to_vm(2, &payload);

        let vm = service.vms.get(&2).expect("registered VM");
        assert!(vm.rx_flow_lanes.is_empty());
        assert!(vm.rx_flow_order.is_empty());

        let stats = service.stats();
        assert_eq!(stats.flow_hashable_frames, 2);
        assert_eq!(stats.flow_state_new_syn, 0);
        assert_eq!(stats.flow_state_hits, 0);
        assert_eq!(stats.flow_state_hash_fallback, 2);
        assert_eq!(stats.flow_state_high_water, 0);
        assert_eq!(stats.flow_state_evictions, 0);
        assert_eq!(&stats.flow_lane_assignments[..4], &[0, 0, 0, 0]);
        assert_eq!(
            stats.rx_lane_delivered_frames.iter().sum::<u64>(),
            2,
            "fallback still delivers frames"
        );
    }

    #[test]
    fn validated_non_syn_flow_hint_installs_fallback_lane_state() {
        let mut service = PacketService::default();
        let mac = [2, 0, 0, 0, 0, 3];
        let (_mem, backend) = packet_backend(packet_config(0x0a00_0003, mac));

        service
            .register_vm(2, packet_config(0x0a00_0003, mac), backend, None)
            .expect("register VM");
        service.set_vm_active_lanes(2, 4, 0b1111);

        let payload = tcp_ipv4_frame_with_payload(
            mac,
            [2, 0, 0, 0, 0, 2],
            [10, 77, 0, 1],
            [10, 77, 0, 40],
            47000,
            11211,
            TcpFrameMeta::TCP_ACK,
            b"get",
        );
        let meta = tcp_ipv4_frame_meta(&payload).expect("tcp meta");
        let expected_lane =
            packet_logical_lane_for_hash((meta.flow_hash as usize % PACKET_FLOW_BUCKETS) as u64, 4);

        for _ in 0..2 {
            service.deliver_frame_views_to_vm_lanes(
                2,
                core::iter::once(PacketFrameView {
                    data: &payload,
                    rx_flags: 0,
                    flow_hash_hint: Some(meta.flow_hash),
                }),
                true,
            );
        }

        let vm = service.vms.get(&2).expect("registered VM");
        assert_eq!(
            vm.rx_flow_lanes.get(&meta.flow_hash).copied(),
            Some(expected_lane as u8)
        );
        assert_eq!(vm.rx_flow_order.len(), 1);

        let stats = service.stats();
        assert_eq!(stats.flow_hashable_frames, 2);
        assert_eq!(stats.flow_hint_valid_frames, 2);
        assert_eq!(stats.flow_hint_cached_frames, 1);
        assert_eq!(stats.flow_state_new_syn, 0);
        assert_eq!(stats.flow_state_hits, 1);
        assert_eq!(stats.flow_state_hash_fallback, 1);
        assert_eq!(stats.flow_state_high_water, 1);
        assert_eq!(stats.flow_state_evictions, 0);
        assert_eq!(stats.rx_lane_delivered_frames[expected_lane], 2);
    }

    #[test]
    fn fixed_flow_table_mode_skips_per_flow_state() {
        let mut service = PacketService::default();
        service.set_packet_rx_flow_state(false);
        let mac = [2, 0, 0, 0, 0, 3];
        let (_mem, backend) = packet_backend(packet_config(0x0a00_0003, mac));

        service
            .register_vm(2, packet_config(0x0a00_0003, mac), backend, None)
            .expect("register VM");
        service.set_vm_active_lanes(2, 4, 0b1111);

        let syn = tcp_ipv4_frame_with_payload(
            mac,
            [2, 0, 0, 0, 0, 2],
            [10, 77, 0, 1],
            [10, 77, 0, 40],
            47000,
            11211,
            TcpFrameMeta::TCP_SYN,
            &[],
        );
        let meta = tcp_ipv4_frame_meta(&syn).expect("tcp meta");
        let expected_lane =
            packet_logical_lane_for_hash((meta.flow_hash as usize % PACKET_FLOW_BUCKETS) as u64, 4);
        service.deliver_to_vm(2, &syn);

        let vm = service.vms.get(&2).expect("registered VM");
        assert!(vm.rx_flow_lanes.is_empty());
        assert!(vm.rx_flow_order.is_empty());

        let stats = service.stats();
        assert_eq!(stats.flow_hashable_frames, 1);
        assert_eq!(stats.flow_state_fixed_table_frames, 1);
        assert_eq!(stats.flow_state_new_syn, 0);
        assert_eq!(stats.flow_state_hits, 0);
        assert_eq!(stats.flow_state_hash_fallback, 0);
        assert_eq!(stats.flow_state_high_water, 0);
        assert_eq!(stats.rx_lane_delivered_frames[expected_lane], 1);
    }

    #[test]
    fn tcp_flow_state_keeps_existing_flow_on_assigned_lane() {
        let mut service = PacketService::default();
        let mac = [2, 0, 0, 0, 0, 3];
        let (_mem, backend) = packet_backend(packet_config(0x0a00_0003, mac));

        service
            .register_vm(2, packet_config(0x0a00_0003, mac), backend, None)
            .expect("register VM");
        service.set_vm_active_lanes(2, 4, 0b1111);

        let syn = tcp_ipv4_frame_with_payload(
            mac,
            [2, 0, 0, 0, 0, 2],
            [10, 77, 0, 1],
            [10, 77, 0, 40],
            47000,
            11211,
            TcpFrameMeta::TCP_SYN,
            &[],
        );
        let payload = tcp_ipv4_frame_with_payload(
            mac,
            [2, 0, 0, 0, 0, 2],
            [10, 77, 0, 1],
            [10, 77, 0, 40],
            47000,
            11211,
            TcpFrameMeta::TCP_ACK,
            b"get",
        );

        service.deliver_to_vm(2, &syn);
        service.deliver_to_vm(2, &payload);

        let stats = service.stats();
        assert_eq!(stats.flow_state_new_syn, 1);
        assert_eq!(stats.flow_state_hits, 1);
        assert_eq!(stats.flow_state_hash_fallback, 0);
        assert_eq!(&stats.rx_lane_delivered_frames[..4], &[2, 0, 0, 0]);
    }

    #[test]
    fn cached_guest_flow_hash_hint_reuses_learned_tcp_lane() {
        let mut service = PacketService::default();
        let mac = [2, 0, 0, 0, 0, 3];
        let (_mem, backend) = packet_backend(packet_config(0x0a00_0003, mac));

        service
            .register_vm(2, packet_config(0x0a00_0003, mac), backend, None)
            .expect("register VM");
        service.set_vm_active_lanes(2, 4, 0b1111);

        let syn = tcp_ipv4_frame_with_payload(
            mac,
            [2, 0, 0, 0, 0, 2],
            [10, 77, 0, 1],
            [10, 77, 0, 40],
            47000,
            11211,
            TcpFrameMeta::TCP_SYN,
            &[],
        );
        let payload = tcp_ipv4_frame_with_payload(
            mac,
            [2, 0, 0, 0, 0, 2],
            [10, 77, 0, 1],
            [10, 77, 0, 40],
            47000,
            11211,
            TcpFrameMeta::TCP_ACK,
            b"get",
        );
        let hint = tcp_ipv4_flow_hash(&payload).expect("TCP frame hash");

        service.deliver_to_vm(2, &syn);
        let lanes = service.rx_lanes_for_frame(2, &payload, Some(hint));
        assert_eq!(lanes.iter().collect::<Vec<_>>(), vec![0]);

        let stats = service.stats();
        assert_eq!(stats.flow_hashable_frames, 2);
        assert_eq!(stats.flow_hint_valid_frames, 1);
        assert_eq!(stats.flow_hint_cached_frames, 1);
        assert_eq!(stats.flow_hint_bad_frames, 0);
        assert_eq!(stats.flow_state_new_syn, 1);
        assert_eq!(stats.flow_state_hits, 1);
        assert_eq!(stats.flow_state_hash_fallback, 0);
    }

    #[test]
    fn cached_guest_flow_hash_hint_does_not_apply_to_arp() {
        let mut service = PacketService::default();
        let mac = [2, 0, 0, 0, 0, 3];
        let (_mem, backend) = packet_backend(packet_config(0x0a00_0003, mac));

        service
            .register_vm(2, packet_config(0x0a00_0003, mac), backend, None)
            .expect("register VM");
        service.set_vm_active_lanes(2, 4, 0b1111);

        let syn = tcp_ipv4_frame_with_payload(
            mac,
            [2, 0, 0, 0, 0, 2],
            [10, 77, 0, 1],
            [10, 77, 0, 40],
            47000,
            11211,
            TcpFrameMeta::TCP_SYN,
            &[],
        );
        let hint = tcp_ipv4_flow_hash(&syn).expect("TCP frame hash");
        service.deliver_to_vm(2, &syn);

        let arp = ethernet_frame(mac, [2, 0, 0, 0, 0, 2], 0x0806, 32);
        let lanes = service.rx_lanes_for_frame(2, &arp, Some(hint));
        assert_eq!(lanes.iter().collect::<Vec<_>>(), vec![0]);

        let stats = service.stats();
        assert_eq!(stats.flow_hint_cached_frames, 0);
        assert_eq!(stats.flow_hint_bad_frames, 1);
        assert_eq!(stats.flow_unhashable_frames, 1);
        assert_eq!(stats.flow_state_hits, 0);
    }

    #[test]
    fn active_lane_changes_do_not_recompute_stable_flow_table() {
        let mut service = PacketService::default();
        let mac = [2, 0, 0, 0, 0, 3];
        let (_mem, backend) = packet_backend(packet_config(0x0a00_0003, mac));

        service
            .register_vm(2, packet_config(0x0a00_0003, mac), backend, None)
            .expect("register VM");

        service.set_vm_active_lanes(2, 4, 0b0001);
        assert_eq!(service.stats().flow_table_recomputes, 1);

        service.set_vm_active_lanes(2, 4, 0b1010);
        service.set_vm_active_lanes(2, 4, 0);
        assert_eq!(service.stats().flow_table_recomputes, 1);

        service.set_vm_active_lanes(2, 8, 0b0000_0011);
        assert_eq!(service.stats().flow_table_recomputes, 2);
    }

    #[test]
    fn zero_core_packet_wake_keeps_preferred_lane_hint() {
        let mut service = PacketService::default();
        let mac = [2, 0, 0, 0, 0, 3];
        let (mut mem, backend) = packet_backend(packet_config(0x0a00_0003, mac));
        set_wake_interest(&mut mem, 1, 0);

        service
            .register_vm(2, packet_config(0x0a00_0003, mac), backend, None)
            .expect("register VM");
        service.set_vm_active_lanes(2, 4, 0);

        let frame = tcp_ipv4_frame(
            mac,
            [2, 0, 0, 0, 0, 2],
            [10, 0, 0, 2],
            [10, 0, 0, 3],
            2234,
            32501,
        );
        service.deliver_to_vm(2, &frame);

        let progress = sorted_progress_request_details(&mut service);
        assert_eq!(progress.len(), 1);
        let preferred = progress[0]
            .lane
            .expect("zero-core TCP flow still has a lane hint");
        assert!(preferred < 4);

        let wakes = sorted_wake_request_details(&mut service);
        assert_eq!(wakes.len(), 1);
        assert_eq!(wakes[0].vm_id, 2);
        assert_eq!(wakes[0].preferred_vcpu, Some(preferred));
        assert_eq!(service.stats().zero_core_preferred_wakes, 1);
    }

    #[test]
    fn draining_near_full_guest_tx_queues_tx_space_wake_request() {
        let mut service = PacketService::default();
        let mac = [2, 0, 0, 0, 0, 2];
        let (mut mem, backend) = packet_backend(packet_config(0x0a00_0002, mac));
        set_wake_interest(&mut mem, 0, 1);

        service
            .register_vm(1, packet_config(0x0a00_0002, mac), backend, None)
            .expect("register VM");

        let frame = ethernet_frame([9, 9, 9, 9, 9, 9], mac, 0x0800, 46);
        let near_full_frames =
            hyperflux_common::NET_PACKET_LANE_RING_LEN.saturating_sub(1) as usize;
        let frames = vec![frame; near_full_frames];
        write_guest_tx_frames(&mut mem, &frames);

        service.poll_once(near_full_frames);
        let stats = service.stats();

        assert_eq!(stats.vm_tx_frames, PACKET_LANE_INLINE_CAP as u64);
        assert_eq!(stats.vm_tx_drain_burst_1, 0);
        assert_eq!(stats.vm_tx_drain_burst_2_3, 0);
        assert_eq!(stats.vm_tx_drain_burst_16_plus, 1);
        assert_eq!(stats.tx_space_wake_callbacks, 1);
        assert_eq!(stats.tx_space_wake_zero_core, 1);
        assert_eq!(stats.wake_callbacks, 1);
        assert_eq!(stats.wake_callbacks_coalesced, 0);
        assert_eq!(sorted_wake_requests(&mut service), vec![1]);
        assert_eq!(
            sorted_progress_requests(&mut service),
            vec![(1, RUNTIME_PROGRESS_SOURCE_PACKET_TX_SPACE)]
        );
        assert_eq!(tx_ring_tail(&mut mem), PACKET_LANE_INLINE_CAP as u32);
    }

    #[test]
    fn low_occupancy_guest_tx_with_waiter_requests_tx_space_progress() {
        let mut service = PacketService::default();
        let mac = [2, 0, 0, 0, 0, 2];
        let (mut mem, backend) = packet_backend(packet_config(0x0a00_0002, mac));
        set_wake_interest(&mut mem, 0, 1);

        service
            .register_vm(1, packet_config(0x0a00_0002, mac), backend, None)
            .expect("register VM");

        let frame = ethernet_frame([9, 9, 9, 9, 9, 9], mac, 0x0800, 46);
        write_guest_tx_frames(&mut mem, &[frame]);

        service.poll_once(8);

        assert_eq!(service.stats().vm_tx_frames, 1);
        assert_eq!(service.stats().progress_tx_space_requests, 1);
        assert_eq!(service.stats().tx_space_wake_callbacks, 1);
        assert_eq!(service.stats().tx_space_wake_suppressed, 0);
        assert_eq!(
            sorted_progress_requests(&mut service),
            vec![(1, RUNTIME_PROGRESS_SOURCE_PACKET_TX_SPACE)]
        );
        assert_eq!(sorted_wake_requests(&mut service), vec![1]);
    }

    #[test]
    fn low_occupancy_guest_tx_without_waiter_suppresses_tx_space_wake() {
        let mut service = PacketService::default();
        let mac = [2, 0, 0, 0, 0, 2];
        let (mut mem, backend) = packet_backend(packet_config(0x0a00_0002, mac));

        service
            .register_vm(1, packet_config(0x0a00_0002, mac), backend, None)
            .expect("register VM");

        let frame = ethernet_frame([9, 9, 9, 9, 9, 9], mac, 0x0800, 46);
        write_guest_tx_frames(&mut mem, &[frame]);
        service.poll_once(8);

        let stats = service.stats();
        assert_eq!(stats.vm_tx_frames, 1);
        assert_eq!(stats.progress_tx_space_requests, 0);
        assert_eq!(stats.tx_space_wake_callbacks, 0);
        assert_eq!(stats.tx_space_wake_suppressed, 1);
        assert!(sorted_progress_requests(&mut service).is_empty());
        assert!(sorted_wake_requests(&mut service).is_empty());
    }

    #[test]
    fn tx_poll_scans_only_active_lanes_with_active_hints() {
        let mut service = PacketService::default();
        service.set_packet_tx_active_hints(true);
        let mac_a = [2, 0, 0, 0, 0, 2];
        let mac_b = [2, 0, 0, 0, 0, 3];
        let (mut mem_a, backend_a) = packet_backend(packet_config(0x0a00_0002, mac_a));
        let (_mem_b, backend_b) = packet_backend(packet_config(0x0a00_0003, mac_b));

        service
            .register_vm(1, packet_config(0x0a00_0002, mac_a), backend_a, None)
            .expect("register VM A");
        service
            .register_vm(2, packet_config(0x0a00_0003, mac_b), backend_b, None)
            .expect("register VM B");

        let frame = ethernet_frame([9, 9, 9, 9, 9, 9], mac_a, 0x0800, 46);
        write_guest_tx_frames(&mut mem_a, &[frame]);
        service.poll_once_with_external_tx(8, |frames| frames.len());

        let stats = service.stats();
        assert_eq!(stats.poll_calls, 1);
        assert_eq!(stats.vm_poll_order_rebuilds, 2);
        assert_eq!(stats.vm_poll_order_entries, 3);
        assert_eq!(stats.vm_poll_order_max_entries, 2);
        assert_eq!(stats.vm_tx_source_visits, 1);
        assert_eq!(stats.vm_tx_zero_frame_source_visits, 0);
        assert_eq!(stats.vm_tx_zero_active_mask_source_visits, 0);
        assert_eq!(stats.vm_tx_fast_empty_source_skips, 1);
        assert_eq!(stats.vm_tx_frames, 1);
        assert_eq!(stats.vm_tx_drain_lane_scans, 1);
    }

    #[test]
    fn draining_multiple_guest_tx_lanes_publishes_tx_space_for_each_lane() {
        let mut service = PacketService::default();
        service.set_packet_tx_active_hints(true);
        let mac = [2, 0, 0, 0, 0, 2];
        let (mut mem, backend) = packet_backend(packet_config(0x0a00_0002, mac));
        set_wake_interest(&mut mem, 0, 1);

        service
            .register_vm(1, packet_config(0x0a00_0002, mac), backend, None)
            .expect("register VM");
        service.set_vm_active_lanes(1, 4, 0b1111);

        let frame = ethernet_frame([9, 9, 9, 9, 9, 9], mac, 0x0800, 46);
        let near_full_frames =
            hyperflux_common::NET_PACKET_LANE_RING_LEN.saturating_sub(1) as usize;
        let frames = vec![frame; near_full_frames];
        write_guest_tx_frames_to_lane(&mut mem, 0, &frames);
        write_guest_tx_frames_to_lane(&mut mem, 2, &frames);

        service.poll_once(near_full_frames);
        assert_eq!(
            tx_ring_tail_for_lane(&mut mem, 0),
            PACKET_LANE_INLINE_CAP as u32
        );
        assert_eq!(tx_ring_tail_for_lane(&mut mem, 2), 0);
        service.poll_once(near_full_frames);

        let progress = sorted_progress_request_details(&mut service);
        assert_eq!(progress.len(), 2);
        assert_eq!(progress[0].vm_id, 1);
        assert_eq!(
            progress[0].source_mask,
            RUNTIME_PROGRESS_SOURCE_PACKET_TX_SPACE
        );
        assert_eq!(progress[0].lane, Some(0));
        assert_eq!(progress[1].vm_id, 1);
        assert_eq!(
            progress[1].source_mask,
            RUNTIME_PROGRESS_SOURCE_PACKET_TX_SPACE
        );
        assert_eq!(progress[1].lane, Some(2));
        let stats = service.stats();
        assert_eq!(stats.lane_progress_tx_space_requests, 2);
        assert_eq!(stats.vm_tx_drain_lane_scans, 2);
        assert_eq!(stats.vm_tx_drain_nonempty_lane_scans, 2);
        assert_eq!(stats.vm_tx_drain_empty_lane_scans, 0);
        assert_eq!(stats.vm_tx_active_mask_1, 0);
        assert_eq!(stats.vm_tx_active_mask_2_3, 0);
        assert_eq!(stats.vm_tx_lane_occupancy_16_plus, 0);
        assert_eq!(stats.vm_tx_lane_occupancy_1, 0);
        assert_eq!(
            stats.vm_tx_ring_buf_frames,
            (PACKET_LANE_INLINE_CAP * 2) as u64
        );
        assert_eq!(stats.vm_tx_retained_buf_frames, 0);
        assert_eq!(
            tx_ring_tail_for_lane(&mut mem, 2),
            PACKET_LANE_INLINE_CAP as u32
        );
    }

    #[test]
    fn polling_guest_tx_uses_borrowed_local_batch() {
        let mut service = PacketService::default();
        let mac_a = [2, 0, 0, 0, 0, 2];
        let mac_b = [2, 0, 0, 0, 0, 3];
        let (mut mem_a, backend_a) = packet_backend(packet_config(0x0a00_0002, mac_a));
        let (mut mem_b, backend_b) = packet_backend(packet_config(0x0a00_0003, mac_b));
        set_wake_interest(&mut mem_b, 1, 0);

        service
            .register_vm(1, packet_config(0x0a00_0002, mac_a), backend_a, None)
            .expect("register source VM");
        service
            .register_vm(2, packet_config(0x0a00_0003, mac_b), backend_b, None)
            .expect("register target VM");

        let first = ethernet_frame(mac_b, mac_a, 0x0800, 46);
        let second = ethernet_frame(mac_b, mac_a, 0x0800, 64);
        write_guest_tx_frames(&mut mem_a, &[first.clone(), second.clone()]);

        service.poll_once(8);
        let stats = service.stats();

        assert_eq!(stats.vm_tx_frames, 2);
        assert_eq!(stats.vm_tx_drain_burst_1, 0);
        assert_eq!(stats.vm_tx_drain_burst_2_3, 1);
        assert_eq!(stats.vm_tx_drain_burst_4_7, 0);
        assert_eq!(stats.local_switch_frames, 2);
        assert_eq!(stats.borrowed_local_frames, 2);
        assert_eq!(stats.local_target_batch_flushes, 1);
        assert_eq!(stats.local_target_direct_lane_batch_flushes, 1);
        assert_eq!(stats.local_target_direct_lane_batch_frames, 2);
        assert_eq!(stats.local_target_direct_lane_batch_fallbacks, 0);
        assert_eq!(stats.local_rx_copied_frames, 2);
        assert_eq!(
            stats.local_rx_copied_bytes,
            (first.len() + second.len()) as u64
        );
        assert_eq!(stats.vm_rx_copied_frames, 2);
        assert_eq!(stats.rx_batch_calls, 1);
        assert_eq!(stats.rx_batch_max, 2);
        assert_eq!(stats.rx_staged_lane_flushes, 1);
        assert_eq!(stats.rx_staged_head_publishes, 1);
        assert_eq!(stats.rx_staged_head_publish_failures, 0);
        assert_eq!(stats.rx_staged_published_frames, 2);
        assert_eq!(stats.external_copied_frames, 0);
        assert_eq!(stats.wake_callbacks, 1);
        assert_eq!(sorted_wake_requests(&mut service), vec![2]);
    }

    #[test]
    fn retained_rx_work_unit_accounts_multiple_lanes_once() {
        let mut service = PacketService::default();
        let mac = [2, 0, 0, 0, 0, 3];
        let (mut mem, backend) = packet_backend_with_vcpus(packet_config(0x0a00_0003, mac), 2);

        service
            .register_vm(2, packet_config(0x0a00_0003, mac), backend.clone(), None)
            .expect("register target VM");
        service.set_vm_active_lanes(2, 2, 0b11);

        let first = ethernet_frame(mac, [2, 0, 0, 0, 0, 2], 0x0800, 46);
        let second = ethernet_frame(mac, [2, 0, 0, 0, 0, 4], 0x0800, 64);
        let mut lane_batches = InlineLaneSliceBatches::new(2);
        assert!(lane_batches.push(0, &first));
        assert!(lane_batches.push(1, &second));

        service.retained_route_batch_active = true;
        service.flush_lane_slice_batches_with_backpressure(
            2,
            &lane_batches,
            true,
            &backend,
            LOCAL_RX_CHECKSUM_UNNECESSARY_FLAGS,
        );
        service.retained_route_batch_active = false;

        let stats = service.stats();
        assert_eq!(rx_ring_head_for_lane(&mut mem, 0), 1);
        assert_eq!(rx_ring_head_for_lane(&mut mem, 1), 1);
        assert_eq!(stats.rx_staged_lane_flushes, 2);
        assert_eq!(stats.rx_staged_head_publishes, 2);
        assert_eq!(stats.rx_batch_calls, 1);
        assert_eq!(stats.rx_batch_frames, 2);
        assert_eq!(stats.rx_batch_max, 2);
        assert_eq!(stats.rx_lane_delivered_frames[0], 1);
        assert_eq!(stats.rx_lane_delivered_frames[1], 1);
        assert_eq!(stats.local_rx_copied_frames, 2);
    }

    #[test]
    fn normal_tx_poll_rotates_vm_start_order() {
        let mut service = PacketService::default();
        let dst = [2, 0, 0, 0, 0, 9];
        let mac_a = [2, 0, 0, 0, 0, 2];
        let mac_b = [2, 0, 0, 0, 0, 3];
        let mac_c = [2, 0, 0, 0, 0, 4];
        let (mut mem_a, backend_a) = packet_backend(packet_config(0x0a00_0002, mac_a));
        let (mut mem_b, backend_b) = packet_backend(packet_config(0x0a00_0003, mac_b));
        let (mut mem_c, backend_c) = packet_backend(packet_config(0x0a00_0004, mac_c));

        service
            .register_vm(1, packet_config(0x0a00_0002, mac_a), backend_a, None)
            .expect("register VM A");
        service
            .register_vm(2, packet_config(0x0a00_0003, mac_b), backend_b, None)
            .expect("register VM B");
        service
            .register_vm(3, packet_config(0x0a00_0004, mac_c), backend_c, None)
            .expect("register VM C");

        let write_round =
            |mem_a: &mut AlignedMem, mem_b: &mut AlignedMem, mem_c: &mut AlignedMem| {
                write_guest_tx_frames(mem_a, &[ethernet_frame(dst, mac_a, 0x0800, 46)]);
                write_guest_tx_frames(mem_b, &[ethernet_frame(dst, mac_b, 0x0800, 46)]);
                write_guest_tx_frames(mem_c, &[ethernet_frame(dst, mac_c, 0x0800, 46)]);
            };
        let drain_sources = |service: &mut PacketService| {
            let mut sources = Vec::new();
            service.poll_once_with_external_tx(8, |frames| {
                for frame in frames {
                    sources.push(ethernet_src(frame.data).expect("ethernet source"));
                }
                frames.len()
            });
            sources
        };

        write_round(&mut mem_a, &mut mem_b, &mut mem_c);
        let first = drain_sources(&mut service);
        assert_eq!(first.len(), 3);
        assert_eq!(service.tx_vm_poll_cursor, 1);

        clear_guest_tx_ring(&mut mem_a, 0);
        clear_guest_tx_ring(&mut mem_b, 0);
        clear_guest_tx_ring(&mut mem_c, 0);
        write_round(&mut mem_a, &mut mem_b, &mut mem_c);

        let second = drain_sources(&mut service);
        assert_eq!(second, vec![first[1], first[2], first[0]]);
        assert_eq!(service.tx_vm_poll_cursor, 2);
        assert_eq!(tx_ring_tail(&mut mem_a), 1);
        assert_eq!(tx_ring_tail(&mut mem_b), 1);
        assert_eq!(tx_ring_tail(&mut mem_c), 1);
    }

    #[test]
    fn borrowed_local_batch_groups_mixed_targets() {
        let mut service = PacketService::default();
        let mac_a = [2, 0, 0, 0, 0, 2];
        let mac_b = [2, 0, 0, 0, 0, 3];
        let mac_c = [2, 0, 0, 0, 0, 4];
        let (mut mem_a, backend_a) = packet_backend(packet_config(0x0a00_0002, mac_a));
        let (mut mem_b, backend_b) = packet_backend(packet_config(0x0a00_0003, mac_b));
        let (mut mem_c, backend_c) = packet_backend(packet_config(0x0a00_0004, mac_c));
        set_wake_interest(&mut mem_b, 1, 0);
        set_wake_interest(&mut mem_c, 1, 0);

        service
            .register_vm(1, packet_config(0x0a00_0002, mac_a), backend_a, None)
            .expect("register source VM");
        service
            .register_vm(2, packet_config(0x0a00_0003, mac_b), backend_b, None)
            .expect("register first target VM");
        service
            .register_vm(3, packet_config(0x0a00_0004, mac_c), backend_c, None)
            .expect("register second target VM");

        let first = ethernet_frame(mac_b, mac_a, 0x0800, 46);
        let second = ethernet_frame(mac_c, mac_a, 0x0800, 64);
        write_guest_tx_frames(&mut mem_a, &[first.clone(), second.clone()]);

        service.poll_once(8);
        let stats = service.stats();

        assert_eq!(stats.vm_tx_frames, 2);
        assert_eq!(stats.local_switch_frames, 2);
        assert_eq!(stats.borrowed_local_frames, 2);
        assert_eq!(stats.local_target_batch_flushes, 2);
        assert_eq!(stats.local_target_direct_lane_batch_flushes, 1);
        assert_eq!(stats.local_target_direct_lane_batch_frames, 1);
        assert_eq!(stats.local_target_direct_lane_batch_fallbacks, 1);
        assert_eq!(stats.local_rx_copied_frames, 2);
        assert_eq!(
            stats.local_rx_copied_bytes,
            (first.len() + second.len()) as u64
        );
        assert_eq!(stats.vm_rx_copied_frames, 2);
        assert_eq!(stats.rx_batch_calls, 2);
        assert_eq!(stats.rx_batch_max, 1);
        assert_eq!(stats.external_copied_frames, 0);
        assert_eq!(stats.external_tx_frames, 0);
        assert_eq!(sorted_wake_requests(&mut service), vec![2, 3]);
    }

    #[test]
    fn retained_sweep_preserves_source_drain_and_lane_burst_limit() {
        let mut service = PacketService::default();
        let mac_a = [2, 0, 0, 0, 0, 2];
        let mac_b = [2, 0, 0, 0, 0, 3];
        let (mut mem_a, backend_a) = packet_backend(packet_config(0x0a00_0002, mac_a));
        let (_mem_b, backend_b) = packet_backend(packet_config(0x0a00_0003, mac_b));

        service
            .register_vm(1, packet_config(0x0a00_0002, mac_a), backend_a, None)
            .expect("register source VM");
        service
            .register_vm(2, packet_config(0x0a00_0003, mac_b), backend_b, None)
            .expect("register target VM");
        service.set_vm_active_lanes(2, 1, 1);

        let frames = (0..(PACKET_LANE_INLINE_CAP + 1))
            .map(|idx| ethernet_frame(mac_b, mac_a, 0x0800, 46 + (idx % 8)))
            .collect::<Vec<_>>();
        write_guest_retained_tx_frames_to_lane(&mut mem_a, 0, &frames);

        service.poll_once(PACKET_LANE_INLINE_CAP * 2);
        let stats = service.stats();

        assert_eq!(stats.vm_tx_frames, PACKET_LANE_INLINE_CAP as u64);
        assert_eq!(stats.vm_tx_global_staged_passes, 1);
        assert_eq!(stats.vm_tx_global_staged_full_passes, 1);
        assert_eq!(
            stats.vm_tx_global_staged_frames,
            PACKET_LANE_INLINE_CAP as u64
        );
        assert_eq!(stats.vm_tx_callback_calls, 0);
        assert_eq!(stats.vm_tx_callback_frames, 0);
        assert_eq!(
            stats.vm_tx_global_staged_max_frames,
            PACKET_LANE_INLINE_CAP as u64
        );
        assert_eq!(stats.local_switch_frames, PACKET_LANE_INLINE_CAP as u64);
        assert_eq!(
            stats.local_target_direct_lane_batch_frames,
            PACKET_LANE_INLINE_CAP as u64
        );
        assert_eq!(stats.local_target_direct_lane_batch_flushes, 1);
        assert_eq!(stats.local_target_direct_lane_batch_lane_full_flushes, 0);
        assert_eq!(stats.rx_batch_calls, 1);
        assert_eq!(stats.rx_batch_max, PACKET_LANE_INLINE_CAP as u64);
        assert_eq!(tx_ring_tail(&mut mem_a), PACKET_LANE_INLINE_CAP as u32);
    }

    #[test]
    fn retained_sweep_uses_global_burst_budget_despite_small_poll_budget() {
        let mut service = PacketService::default();
        let mac_a = [2, 0, 0, 0, 0, 2];
        let mac_b = [2, 0, 0, 0, 0, 3];
        let (mut mem_a, backend_a) = packet_backend(packet_config(0x0a00_0002, mac_a));
        let (_mem_b, backend_b) = packet_backend(packet_config(0x0a00_0003, mac_b));

        service
            .register_vm(1, packet_config(0x0a00_0002, mac_a), backend_a, None)
            .expect("register source VM");
        service
            .register_vm(2, packet_config(0x0a00_0003, mac_b), backend_b, None)
            .expect("register target VM");
        service.set_vm_active_lanes(2, 1, 1);

        let frames = (0..PACKET_LANE_INLINE_CAP)
            .map(|idx| ethernet_frame(mac_b, mac_a, 0x0800, 46 + (idx % 8)))
            .collect::<Vec<_>>();
        write_guest_retained_tx_frames_to_lane(&mut mem_a, 0, &frames);

        service.poll_once(8);
        let stats = service.stats();

        assert_eq!(stats.vm_tx_frames, PACKET_LANE_INLINE_CAP as u64);
        assert_eq!(stats.vm_tx_global_staged_passes, 1);
        assert_eq!(stats.vm_tx_global_staged_full_passes, 1);
        assert_eq!(
            stats.vm_tx_global_staged_max_frames,
            PACKET_LANE_INLINE_CAP as u64
        );
        assert_eq!(stats.vm_tx_retained_sweep_max_rounds, 1);
        assert_eq!(stats.vm_tx_retained_sweep_multi_round_passes, 0);
        assert_eq!(stats.rx_batch_calls, 1);
        assert_eq!(stats.rx_batch_max, PACKET_LANE_INLINE_CAP as u64);
        assert_eq!(tx_ring_tail(&mut mem_a), PACKET_LANE_INLINE_CAP as u32);
    }

    #[test]
    fn retained_sweep_does_not_slice_full_burst_across_active_lanes() {
        let mut service = PacketService::default();
        let mac_a = [2, 0, 0, 0, 0, 2];
        let mac_b = [2, 0, 0, 0, 0, 3];
        let (mut mem_a, backend_a) = packet_backend(packet_config(0x0a00_0002, mac_a));
        let (_mem_b, backend_b) = packet_backend(packet_config(0x0a00_0003, mac_b));

        service
            .register_vm(1, packet_config(0x0a00_0002, mac_a), backend_a, None)
            .expect("register source VM");
        service
            .register_vm(2, packet_config(0x0a00_0003, mac_b), backend_b, None)
            .expect("register target VM");
        service.set_vm_active_lanes(1, 2, 0b11);
        service.set_vm_active_lanes(2, 1, 1);

        let first_lane_frames = (0..(PACKET_LANE_INLINE_CAP + 1))
            .map(|idx| ethernet_frame(mac_b, mac_a, 0x0800, 46 + (idx % 8)))
            .collect::<Vec<_>>();
        let second_lane_frame = ethernet_frame(mac_b, mac_a, 0x0800, 64);
        write_guest_retained_tx_frames_to_lane(&mut mem_a, 0, &first_lane_frames);
        write_guest_retained_tx_frames_to_lane(&mut mem_a, 1, &[second_lane_frame]);

        service.poll_once(PACKET_LANE_INLINE_CAP);
        let stats = service.stats();

        assert_eq!(stats.vm_tx_frames, PACKET_LANE_INLINE_CAP as u64);
        assert_eq!(stats.vm_tx_global_staged_passes, 1);
        assert_eq!(stats.vm_tx_global_staged_full_passes, 1);
        assert_eq!(
            stats.vm_tx_global_staged_max_frames,
            PACKET_LANE_INLINE_CAP as u64
        );
        assert_eq!(stats.vm_tx_drain_lane_scans, 1);
        assert_eq!(stats.vm_tx_drain_nonempty_lane_scans, 1);
        assert_eq!(stats.vm_tx_max_burst, PACKET_LANE_INLINE_CAP as u64);
        assert_eq!(
            tx_ring_tail_for_lane(&mut mem_a, 0),
            PACKET_LANE_INLINE_CAP as u32
        );
        assert_eq!(tx_ring_tail_for_lane(&mut mem_a, 1), 0);
    }

    #[test]
    fn retained_sweep_fills_global_burst_across_lane_sources() {
        let mut service = PacketService::default();
        let mac_a = [2, 0, 0, 0, 0, 2];
        let mac_b = [2, 0, 0, 0, 0, 3];
        let mac_c = [2, 0, 0, 0, 0, 4];
        let (mut mem_a, backend_a) = packet_backend(packet_config(0x0a00_0002, mac_a));
        let (_mem_b, backend_b) = packet_backend(packet_config(0x0a00_0003, mac_b));
        let (mut mem_c, backend_c) = packet_backend(packet_config(0x0a00_0004, mac_c));

        service
            .register_vm(1, packet_config(0x0a00_0002, mac_a), backend_a, None)
            .expect("register first source VM");
        service
            .register_vm(2, packet_config(0x0a00_0003, mac_b), backend_b, None)
            .expect("register target VM");
        service
            .register_vm(3, packet_config(0x0a00_0004, mac_c), backend_c, None)
            .expect("register second source VM");
        service.set_vm_active_lanes(2, 1, 1);

        let first_source_frames = (0..40)
            .map(|idx| ethernet_frame(mac_b, mac_a, 0x0800, 46 + (idx % 8)))
            .collect::<Vec<_>>();
        let second_source_frames = (0..40)
            .map(|idx| ethernet_frame(mac_b, mac_c, 0x0800, 46 + (idx % 8)))
            .collect::<Vec<_>>();
        write_guest_retained_tx_frames_to_lane(&mut mem_a, 0, &first_source_frames);
        write_guest_retained_tx_frames_to_lane(&mut mem_c, 0, &second_source_frames);

        service.poll_once(PACKET_LANE_INLINE_CAP);
        let stats = service.stats();

        assert_eq!(stats.vm_tx_frames, PACKET_LANE_INLINE_CAP as u64);
        assert_eq!(stats.vm_tx_global_staged_passes, 1);
        assert_eq!(stats.vm_tx_global_staged_full_passes, 1);
        assert_eq!(
            stats.vm_tx_global_staged_frames,
            PACKET_LANE_INLINE_CAP as u64
        );
        assert_eq!(stats.vm_tx_callback_calls, 0);
        assert_eq!(stats.vm_tx_callback_frames, 0);
        assert_eq!(stats.vm_tx_global_staged_sources, 2);
        assert_eq!(stats.local_target_direct_lane_batch_flushes, 1);
        assert_eq!(
            stats.local_target_direct_lane_batch_frames,
            PACKET_LANE_INLINE_CAP as u64
        );
        assert_eq!(stats.rx_batch_calls, 1);
        assert_eq!(stats.rx_batch_max, PACKET_LANE_INLINE_CAP as u64);
        assert_eq!(tx_ring_tail(&mut mem_a), 40);
        assert_eq!(tx_ring_tail(&mut mem_c), 24);
    }

    #[test]
    fn retained_sweep_preserves_local_rx_checksum_flags() {
        let mut service = PacketService::default();
        service.set_local_rx_checksum_unnecessary(true);
        let mac_a = [2, 0, 0, 0, 0, 2];
        let mac_b = [2, 0, 0, 0, 0, 3];
        let (mut mem_a, backend_a) = packet_backend(packet_config(0x0a00_0002, mac_a));
        let (mut mem_b, backend_b) = packet_backend(packet_config(0x0a00_0003, mac_b));

        service
            .register_vm(1, packet_config(0x0a00_0002, mac_a), backend_a, None)
            .expect("register source VM");
        service
            .register_vm(2, packet_config(0x0a00_0003, mac_b), backend_b, None)
            .expect("register target VM");
        service.set_vm_active_lanes(2, 1, 1);

        let frame = ethernet_frame(mac_b, mac_a, 0x0800, 64);
        write_guest_retained_tx_frames_to_lane(&mut mem_a, 0, std::slice::from_ref(&frame));

        service.poll_once(8);
        let stats = service.stats();

        assert_eq!(stats.vm_tx_frames, 1);
        assert_eq!(stats.vm_tx_retained_buf_frames, 1);
        assert_eq!(stats.vm_tx_global_staged_passes, 1);
        assert_eq!(stats.local_target_direct_lane_batch_flushes, 1);
        assert_eq!(
            rx_desc_flags(&mut mem_b, 0, 0),
            LOCAL_RX_CHECKSUM_UNNECESSARY_FLAGS
        );
    }

    #[test]
    fn external_tx_borrowed_direct_path_avoids_owned_copy() {
        let mut service = PacketService::default();
        let mac_a = [2, 0, 0, 0, 0, 2];
        let (mut mem_a, backend_a) = packet_backend(packet_config(0x0a00_0002, mac_a));

        service
            .register_vm(1, packet_config(0x0a00_0002, mac_a), backend_a, None)
            .expect("register source VM");

        let first = ethernet_frame([9, 9, 9, 9, 9, 9], mac_a, 0x0800, 46);
        let second = ethernet_frame([8, 8, 8, 8, 8, 8], mac_a, 0x0800, 64);
        write_guest_tx_frames(&mut mem_a, &[first.clone(), second.clone()]);

        let mut calls = 0u64;
        let mut borrowed_bytes = 0u64;
        service.poll_once_with_external_tx(8, |frames| {
            calls = calls.saturating_add(1);
            borrowed_bytes = borrowed_bytes.saturating_add(
                frames
                    .iter()
                    .map(|frame| frame.data.len() as u64)
                    .sum::<u64>(),
            );
            frames.len()
        });

        let stats = service.stats();
        assert_eq!(calls, 1);
        assert_eq!(borrowed_bytes, (first.len() + second.len()) as u64);
        assert_eq!(stats.vm_tx_frames, 2);
        assert_eq!(stats.external_tx_borrowed_direct_frames, 2);
        assert_eq!(
            stats.external_tx_borrowed_direct_bytes,
            (first.len() + second.len()) as u64
        );
        assert_eq!(stats.external_tx_borrowed_direct_bursts, 1);
        assert_eq!(stats.external_tx_borrowed_direct_partial_bursts, 0);
        assert_eq!(stats.external_copied_frames, 0);
        assert_eq!(stats.external_tx_frames, 0);
        assert!(service.external_tx.is_empty());
        assert_eq!(tx_ring_tail(&mut mem_a), 2);
    }

    #[test]
    fn external_tx_borrowed_direct_path_copies_only_unsent_suffix() {
        let mut service = PacketService::default();
        let mac_a = [2, 0, 0, 0, 0, 2];
        let (mut mem_a, backend_a) = packet_backend(packet_config(0x0a00_0002, mac_a));

        service
            .register_vm(1, packet_config(0x0a00_0002, mac_a), backend_a, None)
            .expect("register source VM");

        let first = ethernet_frame([9, 9, 9, 9, 9, 9], mac_a, 0x0800, 46);
        let second = ethernet_frame([8, 8, 8, 8, 8, 8], mac_a, 0x0800, 64);
        write_guest_tx_frames(&mut mem_a, &[first.clone(), second.clone()]);

        service.poll_once_with_external_tx(8, |frames| {
            assert_eq!(frames.len(), 2);
            1
        });

        let stats = service.stats();
        assert_eq!(stats.vm_tx_frames, 2);
        assert_eq!(stats.external_tx_borrowed_direct_frames, 1);
        assert_eq!(stats.external_tx_borrowed_direct_bytes, first.len() as u64);
        assert_eq!(stats.external_tx_borrowed_direct_bursts, 1);
        assert_eq!(stats.external_tx_borrowed_direct_partial_bursts, 1);
        assert_eq!(stats.external_copied_frames, 1);
        assert_eq!(stats.external_copied_bytes, second.len() as u64);
        assert_eq!(stats.external_tx_frames, 1);
        assert_eq!(service.external_tx.len(), 1);
        assert_eq!(service.external_tx.front().unwrap().data, second);
        assert_eq!(tx_ring_tail(&mut mem_a), 2);
    }

    #[test]
    fn external_tx_pool_reuses_recycled_owned_copy() {
        let mut service = PacketService::default();
        let first = [0xab; 64];
        let second = [0xcd; 128];

        service.enqueue_external_tx_borrowed(GuestPacketRef {
            data: &first,
            flags: 0,
            queue_id: 0,
            flow_hash_hint: None,
            dst_ipv4_hint: None,
        });
        let mut drained = Vec::new();
        service.drain_external_tx_into(8, &mut drained);
        assert_eq!(drained.len(), 1);
        service.recycle_external_tx_drain(&mut drained);

        service.enqueue_external_tx_borrowed(GuestPacketRef {
            data: &second,
            flags: 0,
            queue_id: 0,
            flow_hash_hint: None,
            dst_ipv4_hint: None,
        });

        let stats = service.stats();
        assert_eq!(stats.external_tx_pool_misses, 1);
        assert_eq!(stats.external_tx_pool_returns, 1);
        assert_eq!(stats.external_tx_pool_hits, 1);
        assert_eq!(stats.external_tx_pool_grows, 1);
        assert_eq!(service.external_tx_frame_pool.len(), 0);
        assert_eq!(service.external_tx.len(), 1);
        assert_eq!(service.external_tx.front().unwrap().data, second);
    }

    #[test]
    fn external_tx_partial_requeue_recycles_only_consumed_prefix() {
        let mut service = PacketService::default();
        let first = [0xab; 64];
        let second = [0xcd; 64];
        service.enqueue_external_tx_borrowed(GuestPacketRef {
            data: &first,
            flags: 0,
            queue_id: 0,
            flow_hash_hint: None,
            dst_ipv4_hint: None,
        });
        service.enqueue_external_tx_borrowed(GuestPacketRef {
            data: &second,
            flags: 0,
            queue_id: 0,
            flow_hash_hint: None,
            dst_ipv4_hint: None,
        });

        let mut drained = Vec::new();
        service.drain_external_tx_into(8, &mut drained);
        service.requeue_external_tx_suffix_front(&mut drained, 1);
        service.recycle_external_tx_drain(&mut drained);

        assert_eq!(service.external_tx.len(), 1);
        assert_eq!(service.external_tx.front().unwrap().data, second);
        assert_eq!(service.external_tx_frame_pool.len(), 1);
        assert_eq!(service.stats().external_tx_pool_returns, 1);
    }

    #[test]
    fn local_rx_ring_full_retries_without_counting_drop() {
        let mut service = PacketService::default();
        let mac_a = [2, 0, 0, 0, 0, 2];
        let mac_b = [2, 0, 0, 0, 0, 3];
        let (mut mem_a, backend_a) = packet_backend(packet_config(0x0a00_0002, mac_a));
        let (mut mem_b, backend_b) = packet_backend(packet_config(0x0a00_0003, mac_b));
        set_wake_interest(&mut mem_b, 1, 0);

        service
            .register_vm(1, packet_config(0x0a00_0002, mac_a), backend_a, None)
            .expect("register source VM");
        service
            .register_vm(
                2,
                packet_config(0x0a00_0003, mac_b),
                backend_b.clone(),
                None,
            )
            .expect("register target VM");

        let fill_frames: Vec<_> = (0..hyperflux_common::NET_PACKET_LANE_RING_LEN - 1)
            .map(|_| ethernet_frame(mac_b, mac_a, 0x0800, 46))
            .collect();
        {
            let mut backend = backend_b.lock().unwrap();
            let result =
                backend.push_packet_rx_batch_to_lane(0, fill_frames.iter().map(Vec::as_slice));
            assert_eq!(
                result.delivered_frames,
                (hyperflux_common::NET_PACKET_LANE_RING_LEN - 1) as usize
            );
        }

        let frame = ethernet_frame(mac_b, mac_a, 0x0800, 64);
        write_guest_tx_frames(&mut mem_a, std::slice::from_ref(&frame));
        service.poll_once(8);
        let stats = service.stats();
        assert_eq!(stats.dropped_frames, 0);
        assert_eq!(stats.local_rx_retry_enqueued_frames, 1);
        assert_eq!(stats.local_rx_retry_copied_frames, 1);
        assert_eq!(stats.local_rx_retry_copied_bytes, frame.len() as u64);
        assert_eq!(stats.local_rx_retry_high_water, 1);
        assert_eq!(stats.local_rx_retry_pool_misses, 1);
        assert_eq!(stats.local_rx_retry_pool_hits, 0);
        assert_eq!(stats.wake_callbacks, 1);

        advance_rx_tail(&mut mem_b, 1);
        service.poll_once(8);
        let stats = service.stats();
        assert_eq!(stats.dropped_frames, 0);
        assert_eq!(stats.local_rx_retry_delivered_frames, 1);
        assert_eq!(stats.local_rx_retry_pool_returns, 1);
        assert_eq!(stats.local_rx_retry_pool_high_water, 1);
        assert!(service.local_rx_retry.is_empty());
    }

    #[test]
    fn retained_local_rx_retry_delays_source_release_until_retry_delivery() {
        let mut service = PacketService::default();
        let mac_a = [2, 0, 0, 0, 0, 2];
        let mac_b = [2, 0, 0, 0, 0, 3];
        let (mut mem_a, backend_a) = packet_backend(packet_config(0x0a00_0002, mac_a));
        let (mut mem_b, backend_b) = packet_backend(packet_config(0x0a00_0003, mac_b));

        service
            .register_vm(1, packet_config(0x0a00_0002, mac_a), backend_a, None)
            .expect("register source VM");
        service
            .register_vm(
                2,
                packet_config(0x0a00_0003, mac_b),
                backend_b.clone(),
                None,
            )
            .expect("register target VM");
        service.set_vm_active_lanes(2, 1, 1);

        let fill_frames: Vec<_> = (0..hyperflux_common::NET_PACKET_LANE_RING_LEN - 1)
            .map(|_| ethernet_frame(mac_b, mac_a, 0x0800, 46))
            .collect();
        {
            let mut backend = backend_b.lock().unwrap();
            let result =
                backend.push_packet_rx_batch_to_lane(0, fill_frames.iter().map(Vec::as_slice));
            assert_eq!(
                result.delivered_frames,
                (hyperflux_common::NET_PACKET_LANE_RING_LEN - 1) as usize
            );
        }

        let frame = ethernet_frame(mac_b, mac_a, 0x0800, 64);
        write_guest_host_released_retained_tx_frames_to_lane(
            &mut mem_a,
            0,
            std::slice::from_ref(&frame),
        );
        let retained_slot = hyperflux_common::NET_PACKET_LANE_RING_LEN as usize;
        let release_word = retained_slot / 64;
        let release_mask = 1u64 << (retained_slot % 64);

        service.poll_once(8);
        let stats = service.stats();
        assert_eq!(stats.vm_tx_retained_buf_frames, 1);
        assert_eq!(stats.vm_tx_host_released_retained_frames, 1);
        assert_eq!(stats.local_rx_retry_enqueued_frames, 1);
        assert_eq!(stats.local_rx_retry_delivered_frames, 0);
        assert_eq!(
            tx_retained_release_word_for_lane(&mut mem_a, 0, release_word) & release_mask,
            0,
            "target RX backpressure must hold the source retained slot"
        );

        advance_rx_tail_for_lane(&mut mem_b, 0, 1);
        service.poll_once(8);
        let stats = service.stats();
        assert_eq!(stats.local_rx_retry_delivered_frames, 1);
        assert!(service.local_rx_retry.is_empty());
        assert_ne!(
            tx_retained_release_word_for_lane(&mut mem_a, 0, release_word) & release_mask,
            0,
            "source retained slot releases only after retry delivery"
        );
    }

    #[test]
    fn local_rx_retry_reuses_returned_frame_buffer() {
        let mut service = PacketService::default();
        let dst = [2, 0, 0, 0, 0, 3];
        let src = [2, 0, 0, 0, 0, 2];
        let first = ethernet_frame(dst, src, 0x0800, 64);
        let second = ethernet_frame(dst, src, 0x0800, 96);

        service.enqueue_local_rx_retry(
            2,
            0,
            PacketFrameView {
                data: &first,
                rx_flags: LOCAL_RX_CHECKSUM_UNNECESSARY_FLAGS,
                flow_hash_hint: None,
            },
            true,
        );
        let pending = service.local_rx_retry.pop_front().expect("queued retry");
        service.recycle_local_rx_retry_frame(pending.frame);
        service.enqueue_local_rx_retry(
            2,
            0,
            PacketFrameView {
                data: &second,
                rx_flags: LOCAL_RX_CHECKSUM_UNNECESSARY_FLAGS,
                flow_hash_hint: None,
            },
            true,
        );

        let stats = service.stats();
        assert_eq!(stats.local_rx_retry_pool_misses, 1);
        assert_eq!(stats.local_rx_retry_pool_returns, 1);
        assert_eq!(stats.local_rx_retry_pool_hits, 1);
        assert_eq!(stats.local_rx_retry_pool_grows, 1);
        assert_eq!(service.local_rx_retry_frame_pool.len(), 0);
        assert_eq!(service.local_rx_retry.len(), 1);
        assert_eq!(service.local_rx_retry.front().unwrap().frame.data, second);
        assert_eq!(
            service.local_rx_retry.front().unwrap().frame.flags,
            LOCAL_RX_CHECKSUM_UNNECESSARY_FLAGS
        );
    }

    #[test]
    fn local_rx_retry_does_not_starve_guest_tx_drain() {
        let mut service = PacketService::default();
        let mac_a = [2, 0, 0, 0, 0, 2];
        let mac_b = [2, 0, 0, 0, 0, 3];
        let (mut mem_a, backend_a) = packet_backend(packet_config(0x0a00_0002, mac_a));
        let (mut mem_b, backend_b) = packet_backend(packet_config(0x0a00_0003, mac_b));

        service
            .register_vm(1, packet_config(0x0a00_0002, mac_a), backend_a, None)
            .expect("register source VM");
        service
            .register_vm(
                2,
                packet_config(0x0a00_0003, mac_b),
                backend_b.clone(),
                None,
            )
            .expect("register target VM");

        let fill_frames: Vec<_> = (0..hyperflux_common::NET_PACKET_LANE_RING_LEN - 1)
            .map(|_| ethernet_frame(mac_b, mac_a, 0x0800, 46))
            .collect();
        {
            let mut backend = backend_b.lock().unwrap();
            let result =
                backend.push_packet_rx_batch_to_lane(0, fill_frames.iter().map(Vec::as_slice));
            assert_eq!(
                result.delivered_frames,
                (hyperflux_common::NET_PACKET_LANE_RING_LEN - 1) as usize
            );
        }

        let retry_frame = ethernet_frame(mac_b, mac_a, 0x0800, 64);
        write_guest_tx_frames(&mut mem_a, std::slice::from_ref(&retry_frame));
        service.poll_once(8);
        assert_eq!(service.stats().local_rx_retry_enqueued_frames, 1);
        assert_eq!(service.stats().local_rx_retry_copied_frames, 1);
        assert_eq!(
            service.stats().local_rx_retry_copied_bytes,
            retry_frame.len() as u64
        );
        assert_eq!(service.local_rx_retry.len(), 1);

        let external_frame = ethernet_frame([9, 9, 9, 9, 9, 9], mac_b, 0x0800, 64);
        write_guest_tx_frames(&mut mem_b, std::slice::from_ref(&external_frame));
        service.poll_once(8);
        let stats = service.stats();

        assert_eq!(tx_ring_tail(&mut mem_b), 1);
        assert_eq!(stats.external_tx_frames, 1);
        assert_eq!(stats.vm_tx_frames, 2);
        assert_eq!(service.local_rx_retry.len(), 1);
    }

    #[test]
    fn local_rx_retry_burst_backlog_backpressures_ring_backed_guest_tx_fallback() {
        let mut service = PacketService::default();
        let mac_a = [2, 0, 0, 0, 0, 2];
        let mac_b = [2, 0, 0, 0, 0, 3];
        let (_mem_a, backend_a) = packet_backend(packet_config(0x0a00_0002, mac_a));
        let (mut mem_b, backend_b) = packet_backend(packet_config(0x0a00_0003, mac_b));

        service
            .register_vm(1, packet_config(0x0a00_0002, mac_a), backend_a, None)
            .expect("register source VM");
        service
            .register_vm(
                2,
                packet_config(0x0a00_0003, mac_b),
                backend_b.clone(),
                None,
            )
            .expect("register target VM");

        let fill_frames: Vec<_> = (0..hyperflux_common::NET_PACKET_LANE_RING_LEN - 1)
            .map(|_| ethernet_frame(mac_b, mac_a, 0x0800, 46))
            .collect();
        {
            let mut backend = backend_b.lock().unwrap();
            let result =
                backend.push_packet_rx_batch_to_lane(0, fill_frames.iter().map(Vec::as_slice));
            assert_eq!(
                result.delivered_frames,
                (hyperflux_common::NET_PACKET_LANE_RING_LEN - 1) as usize
            );
        }

        let retry_frame = ethernet_frame(mac_b, mac_a, 0x0800, 64);
        for _ in 0..LOCAL_RX_RETRY_RING_FALLBACK_LIMIT {
            service.enqueue_local_rx_retry(
                2,
                0,
                PacketFrameView {
                    data: &retry_frame,
                    rx_flags: LOCAL_RX_CHECKSUM_UNNECESSARY_FLAGS,
                    flow_hash_hint: None,
                },
                true,
            );
        }

        let external_frame = ethernet_frame([9, 9, 9, 9, 9, 9], mac_b, 0x0800, 64);
        write_guest_tx_frames(&mut mem_b, std::slice::from_ref(&external_frame));
        service.poll_once(8);
        let stats = service.stats();

        assert_eq!(tx_ring_tail(&mut mem_b), 0);
        assert_eq!(stats.external_tx_frames, 0);
        assert_eq!(stats.vm_tx_frames, 0);
        assert_eq!(stats.vm_tx_retained_lease_blocked_ring_frames, 1);
        assert_eq!(
            service.local_rx_retry.len(),
            LOCAL_RX_RETRY_RING_FALLBACK_LIMIT
        );
    }

    #[test]
    fn external_rx_unicast_batches_by_target() {
        let mut service = PacketService::default();
        let mac_a = [2, 0, 0, 0, 0, 2];
        let mac_b = [2, 0, 0, 0, 0, 3];
        let (_mem_a, backend_a) = packet_backend(packet_config(0x0a00_0002, mac_a));
        let (mut mem_b, backend_b) = packet_backend(packet_config(0x0a00_0003, mac_b));
        set_wake_interest(&mut mem_b, 1, 0);

        service
            .register_vm(1, packet_config(0x0a00_0002, mac_a), backend_a, None)
            .expect("register first VM");
        service
            .register_vm(2, packet_config(0x0a00_0003, mac_b), backend_b, None)
            .expect("register target VM");

        let first = ethernet_frame(mac_b, mac_a, 0x0800, 46);
        let second = ethernet_frame(mac_b, mac_a, 0x0800, 64);
        service.enqueue_external_rx_batch([first.as_slice(), second.as_slice()]);
        let stats = service.stats();

        assert_eq!(stats.external_rx_frames, 2);
        assert_eq!(stats.external_rx_delivered_frames, 2);
        assert_eq!(stats.vm_rx_frames, 2);
        assert_eq!(stats.vm_rx_bytes, (first.len() + second.len()) as u64);
        assert_eq!(stats.external_rx_copied_frames, 2);
        assert_eq!(
            stats.external_rx_copied_bytes,
            (first.len() + second.len()) as u64
        );
        assert_eq!(stats.vm_rx_copied_frames, 2);
        assert_eq!(stats.rx_batch_calls, 1);
        assert_eq!(stats.rx_batch_max, 2);
        assert_eq!(stats.wake_callbacks, 1);
        assert_eq!(stats.rx_wake_callbacks, 1);
        assert_eq!(sorted_wake_requests(&mut service), vec![2]);
    }

    #[test]
    fn external_rx_ring_full_retries_without_counting_drop() {
        let mut service = PacketService::default();
        let mac_b = [2, 0, 0, 0, 0, 3];
        let (mut mem_b, backend_b) = packet_backend(packet_config(0x0a00_0003, mac_b));
        set_wake_interest(&mut mem_b, 1, 0);

        service
            .register_vm(
                2,
                packet_config(0x0a00_0003, mac_b),
                backend_b.clone(),
                None,
            )
            .expect("register target VM");

        let fill_frames: Vec<_> = (0..hyperflux_common::NET_PACKET_LANE_RING_LEN - 1)
            .map(|_| ethernet_frame(mac_b, [2, 0, 0, 0, 0, 4], 0x0800, 46))
            .collect();
        {
            let mut backend = backend_b.lock().unwrap();
            let result =
                backend.push_packet_rx_batch_to_lane(0, fill_frames.iter().map(Vec::as_slice));
            assert_eq!(
                result.delivered_frames,
                (hyperflux_common::NET_PACKET_LANE_RING_LEN - 1) as usize
            );
        }

        let frame = ethernet_frame(mac_b, [2, 0, 0, 0, 0, 4], 0x0800, 64);
        service.enqueue_external_rx(&frame);
        let stats = service.stats();
        assert_eq!(stats.external_rx_frames, 1);
        assert_eq!(stats.external_rx_delivered_frames, 1);
        assert_eq!(stats.dropped_frames, 0);
        assert_eq!(stats.local_rx_retry_enqueued_frames, 1);
        assert_eq!(stats.local_rx_retry_high_water, 1);
        assert_eq!(stats.borrowed_local_frames, 0);
        assert_eq!(stats.wake_callbacks, 1);

        advance_rx_tail(&mut mem_b, 1);
        service.poll_once(8);
        let stats = service.stats();
        assert_eq!(stats.dropped_frames, 0);
        assert_eq!(stats.local_rx_retry_delivered_frames, 1);
        assert_eq!(stats.borrowed_local_frames, 0);
        assert!(service.local_rx_retry.is_empty());
    }

    #[test]
    fn external_rx_partial_full_batch_retries_only_unconsumed_suffix() {
        let mut service = PacketService::default();
        let mac_b = [2, 0, 0, 0, 0, 3];
        let (mut mem_b, backend_b) = packet_backend(packet_config(0x0a00_0003, mac_b));

        service
            .register_vm(
                2,
                packet_config(0x0a00_0003, mac_b),
                backend_b.clone(),
                None,
            )
            .expect("register target VM");

        unsafe {
            let base = mem_b.as_mut_ptr();
            let lane = std::ptr::read_volatile(
                base.add(hyperflux_common::NET_PACKET_LANE_TABLE_OFFSET as usize)
                    .cast::<hyperflux_common::NetPacketLane>(),
            );
            let ring = base
                .add(lane.rx_queue_offset as usize)
                .cast::<hyperflux_common::NetQueueHeader>();
            std::ptr::write_volatile(
                &mut (*ring).head,
                hyperflux_common::NET_PACKET_LANE_RING_LEN - 2,
            );
            std::ptr::write_volatile(&mut (*ring).tail, 0);
        }

        let first = ethernet_frame(mac_b, [2, 0, 0, 0, 0, 4], 0x0800, 64);
        let second = ethernet_frame(mac_b, [2, 0, 0, 0, 0, 4], 0x0800, 96);
        service.enqueue_external_rx_batch([first.as_slice(), second.as_slice()]);
        let stats = service.stats();

        assert_eq!(stats.external_rx_frames, 2);
        assert_eq!(stats.external_rx_delivered_frames, 2);
        assert_eq!(stats.vm_rx_frames, 1);
        assert_eq!(stats.vm_rx_bytes, first.len() as u64);
        assert_eq!(stats.external_rx_copied_frames, 1);
        assert_eq!(stats.external_rx_copied_bytes, first.len() as u64);
        assert_eq!(stats.local_rx_retry_enqueued_frames, 1);
        assert_eq!(stats.local_rx_retry_copied_frames, 1);
        assert_eq!(stats.local_rx_retry_copied_bytes, second.len() as u64);
        assert_eq!(stats.dropped_frames, 0);
        assert_eq!(service.local_rx_retry.len(), 1);
        assert_eq!(
            service
                .local_rx_retry
                .front()
                .unwrap()
                .frame
                .data
                .as_slice(),
            second.as_slice()
        );
    }

    #[test]
    fn unregister_vm_purges_queued_packet_work() {
        let mut service = PacketService::default();
        let mac_a = [2, 0, 0, 0, 0, 2];
        let mac_b = [2, 0, 0, 0, 0, 3];
        let (_mem_a, backend_a) = packet_backend(packet_config(0x0a00_0002, mac_a));
        let (_mem_b, backend_b) = packet_backend(packet_config(0x0a00_0003, mac_b));

        service
            .register_vm(1, packet_config(0x0a00_0002, mac_a), backend_a, None)
            .expect("register source VM");
        service
            .register_vm(2, packet_config(0x0a00_0003, mac_b), backend_b, None)
            .expect("register target VM");

        let local_frame = ethernet_frame(mac_b, mac_a, 0x0800, 64);
        service.enqueue_local_rx_retry(
            2,
            0,
            PacketFrameView {
                data: &local_frame,
                rx_flags: LOCAL_RX_CHECKSUM_UNNECESSARY_FLAGS,
                flow_hash_hint: None,
            },
            true,
        );
        let external_frame = ethernet_frame([9, 9, 9, 9, 9, 9], mac_a, 0x0800, 64);
        service.enqueue_external_tx(GuestPacketFrame {
            data: external_frame.clone(),
            flags: 0,
            queue_id: 0,
        });

        service.unregister_vm(2);
        assert_eq!(service.vm_poll_order, vec![1]);
        assert!(service.local_rx_retry.is_empty());
        assert_eq!(service.stats().local_rx_retry_purged_frames, 1);
        assert_eq!(service.stats().local_rx_retry_pool_returns, 1);

        service.unregister_vm(1);
        let stats = service.stats();
        assert!(service.vm_poll_order.is_empty());
        assert_eq!(stats.vm_poll_order_rebuilds, 4);
        assert_eq!(stats.vm_poll_order_entries, 4);
        assert_eq!(stats.vm_poll_order_max_entries, 2);
        assert_eq!(service.external_tx.len(), 0);
        assert_eq!(stats.external_tx_purged_frames, 1);
        assert_eq!(stats.external_tx_purged_bytes, external_frame.len() as u64);
    }

    #[test]
    fn external_tx_drops_queued_ack_when_data_carries_same_flow_ack() {
        let mut service = PacketService::default();
        let mac = [2, 0, 0, 0, 0, 2];
        let external_mac = [0x0a, 0, 0, 0, 0, 1];
        let ack = tcp_ipv4_frame_with_payload(
            external_mac,
            mac,
            [10, 0, 0, 2],
            [10, 0, 0, 1],
            11211,
            20000,
            0x10,
            &[],
        );
        let data = tcp_ipv4_frame_with_payload(
            external_mac,
            mac,
            [10, 0, 0, 2],
            [10, 0, 0, 1],
            11211,
            20000,
            0x18,
            &[1, 2, 3, 4],
        );

        service.enqueue_external_tx(GuestPacketFrame {
            data: ack,
            flags: 0,
            queue_id: 0,
        });
        service.enqueue_external_tx(GuestPacketFrame {
            data: data.clone(),
            flags: 0,
            queue_id: 0,
        });

        let stats = service.stats();
        assert_eq!(stats.external_tx_redundant_ack_drops, 1);
        assert_eq!(stats.external_tx_frames, 1);
        assert_eq!(service.external_tx.len(), 1);
        assert_eq!(service.external_tx.front().unwrap().data, data);
    }

    #[test]
    fn external_tx_ack_compaction_scans_only_recent_tail() {
        let mut service = PacketService::default();
        let mac = [2, 0, 0, 0, 0, 2];
        let external_mac = [0x0a, 0, 0, 0, 0, 1];
        let ack = tcp_ipv4_frame_with_payload(
            external_mac,
            mac,
            [10, 0, 0, 2],
            [10, 0, 0, 1],
            11211,
            20000,
            0x10,
            &[],
        );
        let data = tcp_ipv4_frame_with_payload(
            external_mac,
            mac,
            [10, 0, 0, 2],
            [10, 0, 0, 1],
            11211,
            20000,
            0x18,
            &[1, 2, 3, 4],
        );

        service.enqueue_external_tx(GuestPacketFrame {
            data: ack.clone(),
            flags: 0,
            queue_id: 0,
        });
        for idx in 0..MAX_EXTERNAL_TX_ACK_SCAN {
            service.enqueue_external_tx(GuestPacketFrame {
                data: ethernet_frame([9, 9, 9, 9, 9, 9], [2, 0, 0, 0, 0, 2], 0x86dd, 56 + idx),
                flags: 0,
                queue_id: 0,
            });
        }
        service.enqueue_external_tx(GuestPacketFrame {
            data,
            flags: 0,
            queue_id: 0,
        });

        let stats = service.stats();
        assert_eq!(stats.external_tx_redundant_ack_drops, 0);
        assert_eq!(
            stats.external_tx_frames,
            (MAX_EXTERNAL_TX_ACK_SCAN + 2) as u64
        );
        assert_eq!(service.external_tx.len(), MAX_EXTERNAL_TX_ACK_SCAN + 2);
        assert_eq!(service.external_tx.front().unwrap().data, ack);
    }

    #[test]
    fn external_tx_drops_trailing_ack_covered_by_queued_data() {
        let mut service = PacketService::default();
        let mac = [2, 0, 0, 0, 0, 2];
        let external_mac = [0x0a, 0, 0, 0, 0, 1];
        let data = tcp_ipv4_frame_with_payload(
            external_mac,
            mac,
            [10, 0, 0, 2],
            [10, 0, 0, 1],
            11211,
            20000,
            0x18,
            &[1, 2, 3, 4],
        );
        let ack = tcp_ipv4_frame_with_payload(
            external_mac,
            mac,
            [10, 0, 0, 2],
            [10, 0, 0, 1],
            11211,
            20000,
            0x10,
            &[],
        );

        service.enqueue_external_tx(GuestPacketFrame {
            data: data.clone(),
            flags: 0,
            queue_id: 0,
        });
        service.enqueue_external_tx(GuestPacketFrame {
            data: ack,
            flags: 0,
            queue_id: 0,
        });

        let stats = service.stats();
        assert_eq!(stats.external_tx_redundant_ack_drops, 1);
        assert_eq!(stats.external_tx_frames, 1);
        assert_eq!(service.external_tx.len(), 1);
        assert_eq!(service.external_tx.front().unwrap().data, data);
    }

    #[test]
    fn repeated_rx_wakes_coalesce_until_dataplane_takes_request() {
        let mut service = PacketService::default();
        let mac_a = [2, 0, 0, 0, 0, 2];
        let mac_b = [2, 0, 0, 0, 0, 3];
        let (_mem_a, backend_a) = packet_backend(packet_config(0x0a00_0002, mac_a));
        let (mut mem_b, backend_b) = packet_backend(packet_config(0x0a00_0003, mac_b));
        set_wake_interest(&mut mem_b, 1, 0);

        service
            .register_vm(1, packet_config(0x0a00_0002, mac_a), backend_a, None)
            .expect("register source VM");
        service
            .register_vm(2, packet_config(0x0a00_0003, mac_b), backend_b, None)
            .expect("register target VM");

        for _ in 0..2 {
            service.route_from_vm(
                1,
                GuestPacketFrame {
                    data: ethernet_frame(mac_b, mac_a, 0x0800, 64),
                    flags: 0,
                    queue_id: 0,
                },
            );
        }
        let stats = service.stats();

        assert_eq!(stats.vm_rx_frames, 2);
        assert_eq!(stats.wake_callbacks, 1);
        assert_eq!(stats.rx_wake_callbacks, 1);
        assert_eq!(stats.rx_wake_zero_core, 1);
        assert_eq!(stats.wake_callbacks_coalesced, 1);
        assert_eq!(sorted_wake_requests(&mut service), vec![2]);
    }

    #[test]
    fn external_tx_queue_tracks_high_water_and_drops() {
        let mut service = PacketService::default();
        let frame = GuestPacketFrame {
            data: ethernet_frame([9, 9, 9, 9, 9, 9], [2, 0, 0, 0, 0, 2], 0x0800, 46),
            flags: 0,
            queue_id: 0,
        };
        let frame_len = frame.data.len() as u64;

        for _ in 0..MAX_EXTERNAL_TX_QUEUE {
            service.enqueue_external_tx(frame.clone());
        }
        service.enqueue_external_tx(frame.clone());
        let stats = service.stats();

        assert_eq!(stats.external_tx_frames, MAX_EXTERNAL_TX_QUEUE as u64);
        assert_eq!(
            stats.external_tx_bytes,
            frame_len * MAX_EXTERNAL_TX_QUEUE as u64
        );
        assert_eq!(stats.external_tx_queue_high_water, MAX_EXTERNAL_TX_QUEUE);
        assert_eq!(stats.dropped_frames, 1);
        assert_eq!(stats.dropped_bytes, frame_len);
    }

    #[test]
    fn unmatched_external_multicast_is_ignored_not_dropped() {
        let mut service = PacketService::default();
        let frame = ethernet_frame(
            [0x33, 0x33, 0x00, 0x00, 0x00, 0x02],
            [2, 0, 0, 0, 0, 1],
            0x86dd,
            56,
        );

        service.enqueue_external_rx(&frame);
        let stats = service.stats();

        assert_eq!(stats.external_rx_frames, 1);
        assert_eq!(stats.external_rx_ignored_frames, 1);
        assert_eq!(stats.external_rx_ignored_bytes, frame.len() as u64);
        assert_eq!(stats.dropped_frames, 0);
        assert_eq!(stats.external_rx_dropped_frames, 0);
        assert_eq!(
            stats.last_ignored_dst_mac,
            Some([0x33, 0x33, 0x00, 0x00, 0x00, 0x02])
        );
        assert_eq!(stats.last_ignored_ethertype, Some(0x86dd));
    }

    #[test]
    fn unmatched_external_unicast_is_ignored_not_dropped() {
        let mut service = PacketService::default();
        let frame = ethernet_frame(
            [0x02, 0x00, 0x00, 0x00, 0x77, 0x22],
            [2, 0, 0, 0, 0, 1],
            0x0806,
            28,
        );

        service.enqueue_external_rx(&frame);
        let stats = service.stats();

        assert_eq!(stats.external_rx_frames, 1);
        assert_eq!(stats.external_rx_ignored_frames, 1);
        assert_eq!(stats.external_rx_ignored_bytes, frame.len() as u64);
        assert_eq!(stats.dropped_frames, 0);
        assert_eq!(stats.external_rx_dropped_frames, 0);
        assert_eq!(
            stats.last_ignored_dst_mac,
            Some([0x02, 0x00, 0x00, 0x00, 0x77, 0x22])
        );
        assert_eq!(stats.last_ignored_ethertype, Some(0x0806));
    }
}
