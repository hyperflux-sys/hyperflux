use std::collections::{HashMap, HashSet, VecDeque};

use hyperflux_common::{
    NET_PACKET_LANE_RING_LEN, RUNTIME_PROGRESS_SOURCE_PACKET_RX,
    RUNTIME_PROGRESS_SOURCE_PACKET_TX_SPACE, packet_logical_lane_for_hash,
    packet_progress_owner_for_logical_lane,
};
use hyperflux_vmm::net_backend::{
    GuestPacketFrame, GuestPacketRef, NetBackendHandle, NetWakeCallback, PacketRxBatchStats,
};
use hyperflux_vmm::{VmNetConfig, VmNetMode};

pub type VmId = usize;

const MAX_EXTERNAL_TX_QUEUE: usize = 4096;
const MAX_LOCAL_RX_RETRY_QUEUE: usize = 8192;
const MAX_TX_DRAIN_ROUNDS_PER_VM: usize = 8;
// Caladan loops same-host TX back into RX in the same tx_burst. Keep artificial
// local-switch deferral disabled by default; env knobs can re-enable it for A/B.
pub const DEFAULT_LOCAL_TX_COALESCE_TARGET_FRAMES: usize = 1;
pub const DEFAULT_LOCAL_TX_COALESCE_MAX_POLLS: u8 = 0;
const PACKET_FLOW_BUCKETS: usize = 64;
const PACKET_LANE_INLINE_CAP: usize = 64;
const PACKET_FRAME_BATCH_INLINE_CAP: usize = 32;
const PACKET_TARGET_INLINE_CAP: usize = 64;
const PACKET_VM_INLINE_CAP: usize = 256;
const PACKET_LANE_STATS: usize = 16;
const WAKE_REASON_RX: u32 = 1 << 0;
const WAKE_REASON_TX_SPACE: u32 = 1 << 1;

#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub struct PacketServiceStats {
    pub poll_calls: u64,
    pub vm_tx_drain_nonempty_calls: u64,
    pub vm_tx_budget_exhausted: u64,
    pub vm_tx_max_burst: u64,
    pub vm_tx_frames: u64,
    pub vm_rx_frames: u64,
    pub vm_tx_bytes: u64,
    pub vm_rx_bytes: u64,
    pub local_switch_frames: u64,
    pub local_switch_bytes: u64,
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
    pub flow_hashable_frames: u64,
    pub flow_unhashable_frames: u64,
    pub flow_table_recomputes: u64,
    pub flow_state_hits: u64,
    pub flow_state_new_syn: u64,
    pub flow_state_hash_fallback: u64,
    pub flow_state_high_water: usize,
    pub lane_progress_requests: u64,
    pub lane_progress_rx_requests: u64,
    pub lane_progress_tx_space_requests: u64,
    pub fallback_progress_requests: u64,
    pub zero_core_preferred_wakes: u64,
    pub borrowed_local_frames: u64,
    pub borrowed_local_bytes: u64,
    pub rx_batch_calls: u64,
    pub rx_batch_frames: u64,
    pub rx_batch_max: u64,
    pub rx_lane_delivered_frames: [u64; PACKET_LANE_STATS],
    pub external_rx_lane_delivered_frames: [u64; PACKET_LANE_STATS],
    pub local_rx_lane_delivered_frames: [u64; PACKET_LANE_STATS],
    pub flow_lane_assignments: [u64; PACKET_LANE_STATS],
    pub external_copied_frames: u64,
    pub external_copied_bytes: u64,
    pub local_rx_retry_enqueued_frames: u64,
    pub local_rx_retry_delivered_frames: u64,
    pub local_rx_retry_dropped_frames: u64,
    pub local_rx_retry_purged_frames: u64,
    pub local_rx_retry_high_water: usize,
    pub vm_tx_coalesce_deferrals: u64,
    pub vm_tx_coalesce_deadline_flushes: u64,
    pub vm_tx_coalesce_occupancy_flushes: u64,
    pub vm_tx_coalesce_max_polls: u64,
    pub last_external_rx_dst_mac: Option<[u8; 6]>,
    pub last_external_rx_ethertype: Option<u16>,
    pub last_ignored_dst_mac: Option<[u8; 6]>,
    pub last_ignored_ethertype: Option<u16>,
    pub last_dropped_dst_mac: Option<[u8; 6]>,
    pub last_dropped_ethertype: Option<u16>,
}

struct PacketVm {
    config: VmNetConfig,
    backend: NetBackendHandle,
    tx_coalesce_polls: u8,
    lane_count: usize,
    active_lane_mask: u64,
    pending_lane_mask: u64,
    halted_lane_mask: u64,
    flow_table: [u8; PACKET_FLOW_BUCKETS],
    rx_flow_lanes: HashMap<TcpFlowKey, u8>,
    next_rx_flow_lane: usize,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PacketProgressRequest {
    pub vm_id: VmId,
    pub source_mask: u64,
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
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum LocalRxAttempt {
    Delivered,
    Full,
    Dropped,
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
struct InlineFrameBatch<'a> {
    frames: [&'a [u8]; PACKET_FRAME_BATCH_INLINE_CAP],
    len: usize,
}

impl<'a> InlineFrameBatch<'a> {
    fn new() -> Self {
        Self {
            frames: [&[]; PACKET_FRAME_BATCH_INLINE_CAP],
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

    fn is_empty(&self) -> bool {
        self.len == 0
    }

    fn clear(&mut self) {
        self.len = 0;
    }
}

struct InlineLaneFrameBatches<'a> {
    batches: [InlineFrameBatch<'a>; PACKET_LANE_INLINE_CAP],
    lane_count: usize,
}

impl<'a> InlineLaneFrameBatches<'a> {
    fn new(lane_count: usize) -> Self {
        Self {
            batches: [InlineFrameBatch::new(); PACKET_LANE_INLINE_CAP],
            lane_count: lane_count.min(PACKET_LANE_INLINE_CAP),
        }
    }

    fn push(&mut self, lane: usize, frame: &'a [u8]) -> bool {
        lane < self.lane_count && self.batches[lane].push(frame)
    }

    fn batch(&self, lane: usize) -> &[&'a [u8]] {
        self.batches[lane].as_slice()
    }

    fn clear_lane(&mut self, lane: usize) {
        self.batches[lane].clear();
    }

    fn lane_count(&self) -> usize {
        self.lane_count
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

    fn contains(&self, vm_id: VmId) -> bool {
        self.overflowed || self.vms[..self.len].contains(&vm_id)
    }

    fn iter(&self) -> impl Iterator<Item = VmId> + '_ {
        self.vms[..self.len].iter().copied()
    }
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
    local_rx_retry: VecDeque<PendingLocalRx>,
    pending_wakes: HashMap<(VmId, Option<usize>), PendingWake>,
    pending_progress: HashMap<(VmId, Option<usize>), u64>,
    pending_active_rx_kicks: HashSet<(VmId, usize)>,
    pending_halted_rx_kicks: HashSet<(VmId, usize)>,
    active_rx_kicks_enabled: bool,
    halted_rx_kicks_enabled: bool,
    local_tx_coalesce_target_frames: usize,
    local_tx_coalesce_max_polls: u8,
    vm_poll_order: Vec<VmId>,
    stats: PacketServiceStats,
}

impl Default for PacketService {
    fn default() -> Self {
        Self {
            vms: HashMap::new(),
            ip_to_vm: HashMap::new(),
            mac_to_vm: HashMap::new(),
            external_tx: VecDeque::new(),
            local_rx_retry: VecDeque::new(),
            pending_wakes: HashMap::new(),
            pending_progress: HashMap::new(),
            pending_active_rx_kicks: HashSet::new(),
            pending_halted_rx_kicks: HashSet::new(),
            active_rx_kicks_enabled: false,
            halted_rx_kicks_enabled: false,
            local_tx_coalesce_target_frames: DEFAULT_LOCAL_TX_COALESCE_TARGET_FRAMES,
            local_tx_coalesce_max_polls: DEFAULT_LOCAL_TX_COALESCE_MAX_POLLS,
            vm_poll_order: Vec::new(),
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

        self.ip_to_vm.insert(config.ipv4, vm_id);
        self.mac_to_vm.insert(config.mac, vm_id);
        self.vms.insert(
            vm_id,
            PacketVm {
                config,
                backend,
                tx_coalesce_polls: 0,
                lane_count: 1,
                active_lane_mask: 0,
                pending_lane_mask: 0,
                halted_lane_mask: 0,
                flow_table: [0; PACKET_FLOW_BUCKETS],
                rx_flow_lanes: HashMap::new(),
                next_rx_flow_lane: 0,
            },
        );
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

    pub fn set_local_tx_coalesce_policy(&mut self, target_frames: usize, max_polls: u8) {
        self.local_tx_coalesce_target_frames = target_frames;
        self.local_tx_coalesce_max_polls = max_polls;
        if target_frames <= 1 || max_polls == 0 {
            for vm in self.vms.values_mut() {
                vm.tx_coalesce_polls = 0;
            }
        }
    }

    pub fn unregister_vm(&mut self, vm_id: VmId) {
        if let Some(vm) = self.vms.remove(&vm_id) {
            self.ip_to_vm.remove(&vm.config.ipv4);
            self.mac_to_vm.remove(&vm.config.mac);
            let source_mac = vm.config.mac;
            let mut purged_frames = 0u64;
            let mut purged_bytes = 0u64;
            self.external_tx.retain(|frame| {
                let purge = ethernet_src(&frame.data) == Some(source_mac);
                if purge {
                    purged_frames = purged_frames.saturating_add(1);
                    purged_bytes = purged_bytes.saturating_add(frame.data.len() as u64);
                }
                !purge
            });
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
        self.local_rx_retry
            .retain(|pending| pending.target_vm != vm_id);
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
        vm.active_lane_mask = active_lane_mask;
        vm.pending_lane_mask = pending_lane_mask;
        vm.halted_lane_mask = halted_lane_mask;
        if lane_count_changed {
            Self::recompute_flow_table(vm);
            vm.rx_flow_lanes.clear();
            vm.next_rx_flow_lane = 0;
            self.stats.flow_table_recomputes = self.stats.flow_table_recomputes.saturating_add(1);
        }
    }

    pub fn poll_once(&mut self, budget_per_vm: usize) {
        self.stats.poll_calls = self.stats.poll_calls.saturating_add(1);
        let retry_budget = budget_per_vm.saturating_mul(self.vms.len().max(1));
        self.flush_local_rx_retry(retry_budget);
        self.vm_poll_order.clear();
        self.vm_poll_order.extend(self.vms.keys().copied());
        for idx in 0..self.vm_poll_order.len() {
            let vm_id = self.vm_poll_order[idx];
            let Some(backend_handle) = self.vms.get(&vm_id).map(|vm| vm.backend.clone()) else {
                continue;
            };
            if self.should_defer_vm_tx(vm_id) {
                continue;
            }
            let lane_count = self
                .vms
                .get(&vm_id)
                .map(|vm| vm.lane_count.max(1))
                .unwrap_or(1);
            let mut remaining_budget = budget_per_vm.saturating_mul(lane_count);
            let mut rounds = 0usize;
            while remaining_budget > 0 && rounds < MAX_TX_DRAIN_ROUNDS_PER_VM {
                let mut tx_progress_lanes = InlineLaneSet::new();
                let (drain_stats, has_tx_interest, wake_snapshot_valid) = {
                    let mut backend = backend_handle.lock().unwrap();
                    let drain_stats =
                        backend.drain_packet_tx_borrowed(remaining_budget, |frames| {
                            tx_progress_lanes
                                .push_unique(self.select_tx_space_lane_for_refs(vm_id, frames));
                            self.route_borrowed_batch(vm_id, frames);
                        });
                    let wake_interest =
                        (drain_stats.frames > 0).then(|| backend.wake_interest_snapshot());
                    let wake_snapshot_valid =
                        wake_interest.as_ref().map(|snapshot| snapshot.is_some());
                    let has_tx_interest = wake_interest
                        .flatten()
                        .is_some_and(|interest| interest.has_tx_interest());
                    (drain_stats, has_tx_interest, wake_snapshot_valid)
                };
                if drain_stats.frames == 0 {
                    break;
                }
                rounds += 1;
                remaining_budget = remaining_budget.saturating_sub(drain_stats.frames);

                self.stats.vm_tx_drain_nonempty_calls =
                    self.stats.vm_tx_drain_nonempty_calls.saturating_add(1);
                self.stats.vm_tx_max_burst =
                    self.stats.vm_tx_max_burst.max(drain_stats.frames as u64);
                if remaining_budget == 0 {
                    self.stats.vm_tx_budget_exhausted =
                        self.stats.vm_tx_budget_exhausted.saturating_add(1);
                }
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
                let tx_space_progress_needed = has_tx_interest
                    || wake_snapshot_valid != Some(true)
                    || drain_stats.ring_high_water >= NET_PACKET_LANE_RING_LEN.saturating_sub(1);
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
        }
        self.flush_local_rx_retry(retry_budget);
    }

    fn should_defer_vm_tx(&mut self, vm_id: VmId) -> bool {
        let target_frames = self.local_tx_coalesce_target_frames;
        let max_polls = self.local_tx_coalesce_max_polls;
        if target_frames <= 1 || max_polls == 0 {
            if let Some(vm) = self.vms.get_mut(&vm_id) {
                vm.tx_coalesce_polls = 0;
            }
            return false;
        }

        if !self.vm_has_active_or_pending_lanes(vm_id) {
            if let Some(vm) = self.vms.get_mut(&vm_id) {
                vm.tx_coalesce_polls = 0;
            }
            return false;
        }

        let Some(backend_handle) = self.vms.get(&vm_id).map(|vm| vm.backend.clone()) else {
            return false;
        };
        let mut active_or_pending_vms = InlineVmSet::new();
        for (target_vm_id, vm) in &self.vms {
            if (vm.active_lane_mask | vm.pending_lane_mask) != 0 {
                active_or_pending_vms.push_unique(*target_vm_id);
            }
        }
        let mac_to_vm = &self.mac_to_vm;
        let snapshot = {
            let backend = backend_handle.lock().unwrap();
            backend.packet_tx_coalesce_snapshot(target_frames, |frame| {
                Self::frame_deferrable_for_active_local(
                    vm_id,
                    frame,
                    mac_to_vm,
                    &active_or_pending_vms,
                )
            })
        };
        let Some(vm) = self.vms.get_mut(&vm_id) else {
            return false;
        };

        let Some((occupancy, deferrable)) = snapshot else {
            vm.tx_coalesce_polls = 0;
            return false;
        };
        if occupancy == 0 {
            vm.tx_coalesce_polls = 0;
            return false;
        }
        if !deferrable {
            vm.tx_coalesce_polls = 0;
            return false;
        }
        if occupancy as usize >= target_frames {
            if vm.tx_coalesce_polls > 0 {
                self.stats.vm_tx_coalesce_occupancy_flushes = self
                    .stats
                    .vm_tx_coalesce_occupancy_flushes
                    .saturating_add(1);
            }
            vm.tx_coalesce_polls = 0;
            return false;
        }
        if vm.tx_coalesce_polls < max_polls {
            vm.tx_coalesce_polls = vm.tx_coalesce_polls.saturating_add(1);
            self.stats.vm_tx_coalesce_deferrals =
                self.stats.vm_tx_coalesce_deferrals.saturating_add(1);
            self.stats.vm_tx_coalesce_max_polls = self
                .stats
                .vm_tx_coalesce_max_polls
                .max(vm.tx_coalesce_polls as u64);
            return true;
        }

        vm.tx_coalesce_polls = 0;
        self.stats.vm_tx_coalesce_deadline_flushes =
            self.stats.vm_tx_coalesce_deadline_flushes.saturating_add(1);
        false
    }

    fn frame_deferrable_for_active_local(
        source_vm: VmId,
        frame: &[u8],
        mac_to_vm: &HashMap<[u8; 6], VmId>,
        active_or_pending_vms: &InlineVmSet,
    ) -> bool {
        let dst_mac = ethernet_dst(frame);
        if is_broadcast(dst_mac) || is_multicast(dst_mac) {
            return false;
        }
        let Some(target_vm) = dst_mac.and_then(|mac| mac_to_vm.get(&mac).copied()) else {
            return false;
        };
        target_vm != source_vm && active_or_pending_vms.contains(target_vm)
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

    pub fn stats(&self) -> PacketServiceStats {
        self.stats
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
            .map(|((vm_id, lane), source_mask)| PacketProgressRequest {
                vm_id,
                source_mask,
                lane,
            })
            .collect()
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
        let entry = self.pending_progress.entry((vm_id, lane)).or_insert(0);
        let previous = *entry;
        let new_sources = source_mask & !previous;
        *entry |= source_mask;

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

    fn lane_bit(lane: usize) -> Option<u64> {
        (lane < 64).then_some(1u64 << lane)
    }

    fn vm_has_active_or_pending_lanes(&self, vm_id: VmId) -> bool {
        self.vms
            .get(&vm_id)
            .is_some_and(|vm| (vm.active_lane_mask | vm.pending_lane_mask) != 0)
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

    fn request_wake(&mut self, vm_id: VmId, reason: u32, logical_lane: Option<usize>) {
        let preferred_vcpu = logical_lane.and_then(|logical_lane| {
            self.vms
                .get(&vm_id)
                .map(|vm| Self::progress_owner_for_logical_lane(vm, logical_lane))
        });
        let wake_lane = preferred_vcpu.or(logical_lane);
        if let Some(suppression) = self.wake_suppression(vm_id, wake_lane) {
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
        if let Some(mac) = dst_mac
            && let Some(target_vm) = self.mac_to_vm.get(&mac).copied()
            && target_vm != source_vm
        {
            self.deliver_to_vm(target_vm, &frame.data);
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

    fn route_borrowed_batch(&mut self, source_vm: VmId, frames: &[GuestPacketRef<'_>]) {
        if frames.is_empty() {
            return;
        }
        let tx_bytes = frames.iter().fold(0u64, |acc, frame| {
            acc.saturating_add(frame.data.len() as u64)
        });
        self.stats.vm_tx_frames = self.stats.vm_tx_frames.saturating_add(frames.len() as u64);
        self.stats.vm_tx_bytes = self.stats.vm_tx_bytes.saturating_add(tx_bytes);

        let mut local_targets = InlineVmSet::new();
        for frame in frames {
            let dst_mac = ethernet_dst(frame.data);
            if let Some(target_vm) = self.local_unicast_target(source_vm, dst_mac) {
                local_targets.push_unique(target_vm);
                self.stats.local_switch_frames = self.stats.local_switch_frames.saturating_add(1);
                self.stats.local_switch_bytes = self
                    .stats
                    .local_switch_bytes
                    .saturating_add(frame.data.len() as u64);
                continue;
            }

            if is_broadcast(dst_mac) {
                for target in self.vms.keys().copied() {
                    if target != source_vm {
                        local_targets.push_unique(target);
                    }
                }
                self.enqueue_external_tx_borrowed(*frame);
                continue;
            }

            self.enqueue_external_tx_borrowed(*frame);
        }

        for target_vm in local_targets.iter() {
            self.deliver_borrowed_batch_to_vm(source_vm, target_vm, frames);
        }
    }

    fn local_unicast_target(&self, source_vm: VmId, dst_mac: Option<[u8; 6]>) -> Option<VmId> {
        let target_vm = self.mac_to_vm.get(&dst_mac?)?;
        (*target_vm != source_vm).then_some(*target_vm)
    }

    fn frame_targets_vm(
        &self,
        source_vm: VmId,
        target_vm: VmId,
        frame: GuestPacketRef<'_>,
    ) -> bool {
        let dst_mac = ethernet_dst(frame.data);
        self.local_unicast_target(source_vm, dst_mac) == Some(target_vm)
            || (is_broadcast(dst_mac) && target_vm != source_vm)
    }

    fn deliver_borrowed_batch_to_vm(
        &mut self,
        source_vm: VmId,
        target_vm: VmId,
        frames: &[GuestPacketRef<'_>],
    ) {
        let mut selected = InlineFrameBatch::new();
        for frame in frames.iter().copied() {
            if !self.frame_targets_vm(source_vm, target_vm, frame) {
                continue;
            }
            if !selected.push(frame.data) {
                self.deliver_frame_slices_to_vm_lanes(
                    target_vm,
                    selected.as_slice().iter().copied(),
                    true,
                );
                selected.clear();
                let _ = selected.push(frame.data);
            }
        }
        if !selected.is_empty() {
            self.deliver_frame_slices_to_vm_lanes(
                target_vm,
                selected.as_slice().iter().copied(),
                true,
            );
        }
    }

    fn enqueue_external_tx_borrowed(&mut self, frame: GuestPacketRef<'_>) {
        self.stats.external_copied_frames = self.stats.external_copied_frames.saturating_add(1);
        self.stats.external_copied_bytes = self
            .stats
            .external_copied_bytes
            .saturating_add(frame.data.len() as u64);
        self.enqueue_external_tx(GuestPacketFrame::from_ref(frame));
    }

    fn enqueue_external_tx(&mut self, frame: GuestPacketFrame) {
        if self.external_tx.len() >= MAX_EXTERNAL_TX_QUEUE {
            self.stats.dropped_frames = self.stats.dropped_frames.saturating_add(1);
            self.stats.dropped_bytes = self
                .stats
                .dropped_bytes
                .saturating_add(frame.data.len() as u64);
            return;
        }
        if self.drop_or_replace_redundant_ack(&frame) {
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
        if meta.is_pure_ack()
            && self.external_tx.iter().any(|queued| {
                tcp_ipv4_frame_meta(&queued.data)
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
        while idx > 0 {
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
            }
        }
        false
    }

    #[cfg(test)]
    fn deliver_to_vm(&mut self, vm_id: VmId, frame: &[u8]) {
        self.deliver_external_batch_to_vm(vm_id, &[frame]);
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

        let mut lane_batches = InlineLaneFrameBatches::new(lane_count);
        for frame in frames {
            for lane in self.rx_lanes_for_frame(vm_id, frame).iter() {
                if lane >= lane_batches.lane_count() {
                    continue;
                }
                if !lane_batches.push(lane, frame) {
                    self.flush_lane_frame_batch_with_backpressure(
                        vm_id,
                        lane,
                        lane_batches.batch(lane),
                        count_borrowed_local,
                        &backend_handle,
                    );
                    lane_batches.clear_lane(lane);
                    let _ = lane_batches.push(lane, frame);
                }
            }
        }

        for lane in 0..lane_batches.lane_count() {
            if lane_batches.batches[lane].is_empty() {
                continue;
            }
            self.flush_lane_frame_batch_with_backpressure(
                vm_id,
                lane,
                lane_batches.batch(lane),
                count_borrowed_local,
                &backend_handle,
            );
        }
    }

    fn flush_lane_frame_batch_with_backpressure(
        &mut self,
        vm_id: VmId,
        lane: usize,
        batch: &[&[u8]],
        count_borrowed_local: bool,
        backend_handle: &NetBackendHandle,
    ) {
        if batch.is_empty() {
            return;
        }
        let available = {
            let backend = backend_handle.lock().unwrap();
            backend.packet_rx_lane_available_slots(lane)
        };
        match available {
            Some(slots) if slots >= batch.len() => {
                self.deliver_rx_batch_with_backend(
                    vm_id,
                    lane,
                    batch,
                    count_borrowed_local,
                    backend_handle,
                );
            }
            Some(slots) => {
                if slots > 0 {
                    self.deliver_rx_batch_with_backend(
                        vm_id,
                        lane,
                        &batch[..slots],
                        count_borrowed_local,
                        backend_handle,
                    );
                }
                for frame in &batch[slots..] {
                    self.enqueue_local_rx_retry(vm_id, lane, frame, count_borrowed_local);
                }
                self.request_progress(vm_id, RUNTIME_PROGRESS_SOURCE_PACKET_RX, Some(lane));
                self.request_wake(vm_id, WAKE_REASON_RX, Some(lane));
            }
            None => {
                self.deliver_rx_batch_with_backend(
                    vm_id,
                    lane,
                    batch,
                    count_borrowed_local,
                    backend_handle,
                );
            }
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

        let lanes = self.rx_lanes_for_frame(vm_id, frame);
        for lane in lanes.iter() {
            if lane >= lane_count {
                continue;
            }
            let available = {
                let backend = backend_handle.lock().unwrap();
                backend.packet_rx_lane_available_slots(lane)
            };
            match available {
                Some(0) => {
                    self.enqueue_local_rx_retry(vm_id, lane, frame, count_borrowed_local);
                    self.request_progress(vm_id, RUNTIME_PROGRESS_SOURCE_PACKET_RX, Some(lane));
                    self.request_wake(vm_id, WAKE_REASON_RX, Some(lane));
                }
                Some(_) | None => {
                    self.deliver_rx_batch(vm_id, lane, &[frame], count_borrowed_local);
                }
            }
        }
    }

    fn deliver_rx_batch(
        &mut self,
        vm_id: VmId,
        lane: usize,
        batch: &[&[u8]],
        count_borrowed_local: bool,
    ) {
        let Some(backend_handle) = self.vms.get(&vm_id).map(|vm| vm.backend.clone()) else {
            let dropped_bytes = batch
                .iter()
                .fold(0u64, |acc, frame| acc.saturating_add(frame.len() as u64));
            self.stats.dropped_frames =
                self.stats.dropped_frames.saturating_add(batch.len() as u64);
            self.stats.dropped_bytes = self.stats.dropped_bytes.saturating_add(dropped_bytes);
            return;
        };
        self.deliver_rx_batch_with_backend(
            vm_id,
            lane,
            batch,
            count_borrowed_local,
            &backend_handle,
        );
    }

    fn deliver_rx_batch_with_backend(
        &mut self,
        vm_id: VmId,
        lane: usize,
        batch: &[&[u8]],
        count_borrowed_local: bool,
        backend_handle: &NetBackendHandle,
    ) {
        let (result, has_rx_interest, wake_snapshot_valid) = {
            let mut backend = backend_handle.lock().unwrap();
            let result = backend.push_packet_rx_batch_to_lane(lane, batch.iter().copied());
            let wake_interest =
                (result.delivered_frames > 0).then(|| backend.wake_interest_snapshot());
            let wake_snapshot_valid = wake_interest.as_ref().map(|snapshot| snapshot.is_some());
            let has_rx_interest = wake_interest
                .flatten()
                .is_some_and(|interest| interest.has_rx_interest());
            (result, has_rx_interest, wake_snapshot_valid)
        };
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
            has_rx_interest,
            wake_snapshot_valid,
            count_borrowed_local,
            Some(lane),
        );
    }

    fn attempt_local_rx_delivery(
        &mut self,
        vm_id: VmId,
        lane: usize,
        frame: &[u8],
        count_borrowed_local: bool,
    ) -> LocalRxAttempt {
        let Some(backend_handle) = self.vms.get(&vm_id).map(|vm| vm.backend.clone()) else {
            self.stats.dropped_frames = self.stats.dropped_frames.saturating_add(1);
            self.stats.dropped_bytes = self.stats.dropped_bytes.saturating_add(frame.len() as u64);
            return LocalRxAttempt::Dropped;
        };

        let (result, has_rx_interest, wake_snapshot_valid, was_full) = {
            let mut backend = backend_handle.lock().unwrap();
            let wake_interest = backend.wake_interest_snapshot();
            let wake_snapshot_valid = Some(wake_interest.is_some());
            let has_rx_interest = wake_interest.is_some_and(|interest| interest.has_rx_interest());
            match backend.packet_rx_lane_has_space(lane) {
                Some(true) => {
                    let result =
                        backend.push_packet_rx_batch_to_lane(lane, core::iter::once(frame));
                    (result, has_rx_interest, wake_snapshot_valid, false)
                }
                Some(false) => (
                    PacketRxBatchStats::default(),
                    has_rx_interest,
                    wake_snapshot_valid,
                    true,
                ),
                None => {
                    let result =
                        backend.push_packet_rx_batch_to_lane(lane, core::iter::once(frame));
                    (result, has_rx_interest, wake_snapshot_valid, false)
                }
            }
        };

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
        frame: &[u8],
        count_borrowed_local: bool,
    ) {
        if self.local_rx_retry.len() >= MAX_LOCAL_RX_RETRY_QUEUE {
            self.stats.dropped_frames = self.stats.dropped_frames.saturating_add(1);
            self.stats.dropped_bytes = self.stats.dropped_bytes.saturating_add(frame.len() as u64);
            self.stats.local_rx_retry_dropped_frames =
                self.stats.local_rx_retry_dropped_frames.saturating_add(1);
            return;
        }
        self.local_rx_retry.push_back(PendingLocalRx {
            target_vm: vm_id,
            lane,
            frame: GuestPacketFrame {
                data: frame.to_vec(),
                flags: 0,
                queue_id: lane as u16,
            },
            count_borrowed_local,
        });
        self.stats.local_rx_retry_enqueued_frames =
            self.stats.local_rx_retry_enqueued_frames.saturating_add(1);
        self.stats.local_rx_retry_high_water = self
            .stats
            .local_rx_retry_high_water
            .max(self.local_rx_retry.len());
    }

    fn flush_local_rx_retry(&mut self, budget: usize) {
        if budget == 0 || self.local_rx_retry.is_empty() {
            return;
        }
        for _ in 0..budget {
            let Some(pending) = self.local_rx_retry.pop_front() else {
                break;
            };
            match self.attempt_local_rx_delivery(
                pending.target_vm,
                pending.lane,
                pending.frame.data.as_slice(),
                pending.count_borrowed_local,
            ) {
                LocalRxAttempt::Delivered => {
                    self.stats.local_rx_retry_delivered_frames =
                        self.stats.local_rx_retry_delivered_frames.saturating_add(1);
                }
                LocalRxAttempt::Dropped => {
                    self.stats.local_rx_retry_dropped_frames =
                        self.stats.local_rx_retry_dropped_frames.saturating_add(1);
                }
                LocalRxAttempt::Full => {
                    self.local_rx_retry.push_front(pending);
                    break;
                }
            }
        }
    }

    fn finish_rx_delivery(
        &mut self,
        vm_id: VmId,
        result: PacketRxBatchStats,
        has_rx_interest: bool,
        wake_snapshot_valid: Option<bool>,
        count_borrowed_local: bool,
        progress_lane: Option<usize>,
    ) {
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
            if count_borrowed_local {
                self.stats.borrowed_local_frames = self
                    .stats
                    .borrowed_local_frames
                    .saturating_add(result.delivered_frames as u64);
                self.stats.borrowed_local_bytes = self
                    .stats
                    .borrowed_local_bytes
                    .saturating_add(result.delivered_bytes);
            }
            self.request_progress(vm_id, RUNTIME_PROGRESS_SOURCE_PACKET_RX, progress_lane);
            if !has_rx_interest && wake_snapshot_valid == Some(false) {
                self.stats.wake_interest_invalid_snapshots =
                    self.stats.wake_interest_invalid_snapshots.saturating_add(1);
            }
            self.request_wake(vm_id, WAKE_REASON_RX, progress_lane);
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

    fn rx_lanes_for_frame(&mut self, vm_id: VmId, frame: &[u8]) -> RxLaneSet {
        let Some((lane_count, flow_table)) = self
            .vms
            .get(&vm_id)
            .map(|vm| (vm.lane_count.max(1), vm.flow_table))
        else {
            return RxLaneSet::new();
        };
        if ethernet_ethertype(frame) == Some(0x0806) {
            self.stats.flow_unhashable_frames = self.stats.flow_unhashable_frames.saturating_add(1);
            if arp_operation(frame) == Some(2) {
                let mut lanes = RxLaneSet::new();
                for lane in 0..lane_count {
                    lanes.push(lane);
                }
                return lanes;
            }
            return RxLaneSet::one(0);
        }
        if let Some(meta) = tcp_ipv4_frame_meta(frame) {
            self.stats.flow_hashable_frames = self.stats.flow_hashable_frames.saturating_add(1);
            return RxLaneSet::one(self.rx_lane_for_tcp_flow(vm_id, meta, lane_count, flow_table));
        }
        if !frame.is_empty() {
            self.stats.flow_unhashable_frames = self.stats.flow_unhashable_frames.saturating_add(1);
        }
        RxLaneSet::one(0)
    }

    fn rx_lane_for_tcp_flow(
        &mut self,
        vm_id: VmId,
        meta: TcpFrameMeta,
        lane_count: usize,
        flow_table: [u8; PACKET_FLOW_BUCKETS],
    ) -> usize {
        let fallback_lane =
            flow_table[(tcp_flow_hash(meta.flow) as usize) % PACKET_FLOW_BUCKETS] as usize;
        let Some(vm) = self.vms.get_mut(&vm_id) else {
            return fallback_lane.min(lane_count.saturating_sub(1));
        };
        if let Some(lane) = vm.rx_flow_lanes.get(&meta.flow).copied() {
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
            fallback_lane.min(lane_count.saturating_sub(1))
        };
        vm.rx_flow_lanes.insert(meta.flow, lane as u8);
        self.stats.flow_state_high_water =
            self.stats.flow_state_high_water.max(vm.rx_flow_lanes.len());
        if lane < PACKET_LANE_STATS {
            self.stats.flow_lane_assignments[lane] =
                self.stats.flow_lane_assignments[lane].saturating_add(1);
        }
        lane
    }

    fn select_tx_space_lane_for_refs(
        &mut self,
        vm_id: VmId,
        frames: &[GuestPacketRef<'_>],
    ) -> Option<usize> {
        let vm = self.vms.get(&vm_id)?;
        frames
            .first()
            .map(|frame| frame.queue_id as usize)
            .filter(|lane| *lane < vm.lane_count)
            .or_else(|| self.default_control_lane(vm_id))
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
    Some(tcp_flow_hash(meta.flow))
}

fn tcp_flow_hash(flow: TcpFlowKey) -> u64 {
    let mut hash = 0xcbf2_9ce4_8422_2325u64;
    for byte in flow
        .src_ip
        .into_iter()
        .chain(flow.dst_ip)
        .chain(flow.src_port.to_be_bytes())
        .chain(flow.dst_port.to_be_bytes())
        .chain([6])
    {
        hash ^= byte as u64;
        hash = hash.wrapping_mul(0x0000_0100_0000_01b3);
    }
    hash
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

    const TEST_LOCAL_TX_COALESCE_TARGET_FRAMES: usize = 8;
    const TEST_LOCAL_TX_COALESCE_MAX_POLLS: u8 = 4;

    struct AlignedMem {
        ptr: *mut u8,
        layout: std::alloc::Layout,
    }

    impl AlignedMem {
        fn new() -> Self {
            let layout = std::alloc::Layout::from_size_align(
                hyperflux_common::net::net_region_size_for_lanes(4) as usize,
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

    fn packet_config(ip: u32, mac: [u8; 6]) -> VmNetConfig {
        VmNetConfig::packet(ip, 0xffff_ff00, 0, mac)
    }

    fn packet_backend(config: VmNetConfig) -> (AlignedMem, NetBackendHandle) {
        let mut mem = AlignedMem::new();
        let backend = Arc::new(Mutex::new(
            hyperflux_vmm::net_backend::NetBackend::new_with_config_and_vcpus(
                mem.as_mut_ptr(),
                mem.len() as u64,
                config,
                4,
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

    fn write_guest_tx_frames(mem: &mut AlignedMem, frames: &[Vec<u8>]) {
        write_guest_tx_frames_to_lane(mem, 0, frames);
    }

    fn write_guest_tx_frames_to_lane(mem: &mut AlignedMem, lane_idx: usize, frames: &[Vec<u8>]) {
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
            for (idx, frame) in frames.iter().enumerate() {
                assert!(frame.len() <= hyperflux_common::NET_PACKET_BUF_SIZE);
                let buf_idx = lane.tx_packet_base_idx + idx as u32;
                std::ptr::copy_nonoverlapping(
                    frame.as_ptr(),
                    base.add(
                        hyperflux_common::NET_PACKET_ARENA_OFFSET as usize
                            + buf_idx as usize * hyperflux_common::NET_PACKET_BUF_SIZE,
                    ),
                    frame.len(),
                );
                std::ptr::write(
                    desc.add(idx),
                    hyperflux_common::NetPacketDesc {
                        buf_idx,
                        len: frame.len() as u16,
                        queue_id: lane.lane_id,
                        ..hyperflux_common::NetPacketDesc::empty()
                    },
                );
            }
            let ring = base
                .add(lane.tx_queue_offset as usize)
                .cast::<hyperflux_common::NetQueueHeader>();
            (*ring).head = frames.len() as u32;
        }
    }

    fn tx_ring_tail(mem: &mut AlignedMem) -> u32 {
        unsafe {
            let base = mem.as_mut_ptr();
            let lane = std::ptr::read_volatile(
                base.add(hyperflux_common::NET_PACKET_LANE_TABLE_OFFSET as usize)
                    .cast::<hyperflux_common::NetPacketLane>(),
            );
            let ring = base
                .add(lane.tx_queue_offset as usize)
                .cast::<hyperflux_common::NetQueueHeader>();
            std::ptr::read_volatile(&(*ring).tail)
        }
    }

    fn advance_rx_tail(mem: &mut AlignedMem, count: u32) {
        unsafe {
            let base = mem.as_mut_ptr();
            let lane = std::ptr::read_volatile(
                base.add(hyperflux_common::NET_PACKET_LANE_TABLE_OFFSET as usize)
                    .cast::<hyperflux_common::NetPacketLane>(),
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
        assert_eq!(stats.wake_callbacks, 1);
        assert_eq!(stats.rx_wake_callbacks, 1);
        assert_eq!(stats.rx_wake_zero_core, 1);
        assert_eq!(stats.wake_callbacks_coalesced, 0);
        assert_eq!(sorted_wake_requests(&mut service), vec![2]);
        assert_eq!(
            sorted_progress_requests(&mut service),
            vec![(2, RUNTIME_PROGRESS_SOURCE_PACKET_RX)]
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
        let (_mem, backend) = packet_backend(packet_config(0x0a00_0003, mac));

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

        service.deliver_to_vm(2, &frame);
        let second = sorted_progress_request_details(&mut service);
        assert_eq!(second.len(), 1);
        assert_eq!(second[0].lane, Some(lane));

        let stats = service.stats();
        assert_eq!(stats.flow_hashable_frames, 2);
        assert_eq!(stats.lane_progress_rx_requests, 2);
        assert_eq!(stats.rx_wake_active_suppressed, 2);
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
    fn draining_guest_tx_queues_tx_space_wake_request() {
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
        let stats = service.stats();

        assert_eq!(stats.vm_tx_frames, 1);
        assert_eq!(stats.tx_space_wake_callbacks, 1);
        assert_eq!(stats.tx_space_wake_zero_core, 1);
        assert_eq!(stats.wake_callbacks, 1);
        assert_eq!(stats.wake_callbacks_coalesced, 0);
        assert_eq!(sorted_wake_requests(&mut service), vec![1]);
        assert_eq!(
            sorted_progress_requests(&mut service),
            vec![(1, RUNTIME_PROGRESS_SOURCE_PACKET_TX_SPACE)]
        );
    }

    #[test]
    fn draining_guest_tx_without_waiter_suppresses_tx_space_progress() {
        let mut service = PacketService::default();
        let mac = [2, 0, 0, 0, 0, 2];
        let (mut mem, backend) = packet_backend(packet_config(0x0a00_0002, mac));

        service
            .register_vm(1, packet_config(0x0a00_0002, mac), backend, None)
            .expect("register VM");

        let frame = ethernet_frame([9, 9, 9, 9, 9, 9], mac, 0x0800, 46);
        write_guest_tx_frames(&mut mem, &[frame]);

        service.poll_once(8);

        assert_eq!(service.stats().vm_tx_frames, 1);
        assert_eq!(service.stats().progress_tx_space_requests, 0);
        assert_eq!(service.stats().tx_space_wake_callbacks, 0);
        assert_eq!(service.stats().tx_space_wake_suppressed, 1);
        assert!(sorted_progress_requests(&mut service).is_empty());
        assert!(sorted_wake_requests(&mut service).is_empty());
    }

    #[test]
    fn draining_multiple_guest_tx_lanes_publishes_tx_space_for_each_lane() {
        let mut service = PacketService::default();
        let mac = [2, 0, 0, 0, 0, 2];
        let (mut mem, backend) = packet_backend(packet_config(0x0a00_0002, mac));
        set_wake_interest(&mut mem, 0, 1);

        service
            .register_vm(1, packet_config(0x0a00_0002, mac), backend, None)
            .expect("register VM");
        service.set_vm_active_lanes(1, 4, 0b1111);

        let frame = ethernet_frame([9, 9, 9, 9, 9, 9], mac, 0x0800, 46);
        write_guest_tx_frames_to_lane(&mut mem, 0, std::slice::from_ref(&frame));
        write_guest_tx_frames_to_lane(&mut mem, 2, std::slice::from_ref(&frame));

        service.poll_once(8);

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
        assert_eq!(service.stats().lane_progress_tx_space_requests, 2);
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
        assert_eq!(stats.local_switch_frames, 2);
        assert_eq!(stats.borrowed_local_frames, 2);
        assert_eq!(stats.rx_batch_calls, 1);
        assert_eq!(stats.rx_batch_max, 2);
        assert_eq!(stats.external_copied_frames, 0);
        assert_eq!(stats.wake_callbacks, 1);
        assert_eq!(sorted_wake_requests(&mut service), vec![2]);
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
        write_guest_tx_frames(&mut mem_a, &[frame]);
        service.poll_once(8);
        let stats = service.stats();
        assert_eq!(stats.dropped_frames, 0);
        assert_eq!(stats.local_rx_retry_enqueued_frames, 1);
        assert_eq!(stats.local_rx_retry_high_water, 1);
        assert_eq!(stats.wake_callbacks, 1);

        advance_rx_tail(&mut mem_b, 1);
        service.poll_once(8);
        let stats = service.stats();
        assert_eq!(stats.dropped_frames, 0);
        assert_eq!(stats.local_rx_retry_delivered_frames, 1);
        assert!(service.local_rx_retry.is_empty());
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
        service.enqueue_local_rx_retry(2, 0, &local_frame, true);
        let external_frame = ethernet_frame([9, 9, 9, 9, 9, 9], mac_a, 0x0800, 64);
        service.enqueue_external_tx(GuestPacketFrame {
            data: external_frame.clone(),
            flags: 0,
            queue_id: 0,
        });

        service.unregister_vm(2);
        assert!(service.local_rx_retry.is_empty());
        assert_eq!(service.stats().local_rx_retry_purged_frames, 1);

        service.unregister_vm(1);
        let stats = service.stats();
        assert_eq!(service.external_tx.len(), 0);
        assert_eq!(stats.external_tx_purged_frames, 1);
        assert_eq!(stats.external_tx_purged_bytes, external_frame.len() as u64);
    }

    #[test]
    fn active_local_tx_coalesces_until_deadline() {
        let mut service = PacketService::default();
        service.set_local_tx_coalesce_policy(
            TEST_LOCAL_TX_COALESCE_TARGET_FRAMES,
            TEST_LOCAL_TX_COALESCE_MAX_POLLS,
        );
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
        service.set_vm_active_for_wake(1, true);
        service.set_vm_active_for_wake(2, true);

        let frame = ethernet_frame(mac_b, mac_a, 0x0800, 64);
        write_guest_tx_frames(&mut mem_a, std::slice::from_ref(&frame));

        for _ in 0..TEST_LOCAL_TX_COALESCE_MAX_POLLS {
            service.poll_once(8);
            assert_eq!(service.stats().vm_tx_frames, 0);
            assert_eq!(tx_ring_tail(&mut mem_a), 0);
        }

        service.poll_once(8);
        let stats = service.stats();

        assert_eq!(stats.vm_tx_frames, 1);
        assert_eq!(stats.local_switch_frames, 1);
        assert_eq!(stats.borrowed_local_frames, 1);
        assert_eq!(
            stats.vm_tx_coalesce_deferrals,
            TEST_LOCAL_TX_COALESCE_MAX_POLLS as u64
        );
        assert_eq!(stats.vm_tx_coalesce_deadline_flushes, 1);
        assert_eq!(stats.vm_tx_coalesce_occupancy_flushes, 0);
        assert_eq!(
            stats.vm_tx_coalesce_max_polls,
            TEST_LOCAL_TX_COALESCE_MAX_POLLS as u64
        );
        assert_eq!(stats.wake_callbacks, 0);
        assert_eq!(stats.rx_wake_callbacks, 0);
        assert_eq!(stats.rx_wake_active_suppressed, 1);
        assert!(sorted_wake_requests(&mut service).is_empty());
    }

    #[test]
    fn local_tx_coalescing_can_be_disabled() {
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
        service.set_vm_active_for_wake(1, true);
        service.set_vm_active_for_wake(2, true);
        service.set_local_tx_coalesce_policy(1, DEFAULT_LOCAL_TX_COALESCE_MAX_POLLS);

        let frame = ethernet_frame(mac_b, mac_a, 0x0800, 64);
        write_guest_tx_frames(&mut mem_a, std::slice::from_ref(&frame));
        service.poll_once(8);

        let stats = service.stats();
        assert_eq!(stats.vm_tx_frames, 1);
        assert_eq!(stats.local_switch_frames, 1);
        assert_eq!(stats.borrowed_local_frames, 1);
        assert_eq!(stats.vm_tx_coalesce_deferrals, 0);
        assert_eq!(stats.vm_tx_coalesce_deadline_flushes, 0);
        assert_eq!(stats.vm_tx_coalesce_occupancy_flushes, 0);
        assert_eq!(stats.vm_tx_coalesce_max_polls, 0);
        assert_eq!(stats.rx_wake_active_suppressed, 1);
    }

    #[test]
    fn active_local_tx_coalescing_does_not_defer_inactive_targets() {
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
        service.set_vm_active_for_wake(1, true);

        let frame = ethernet_frame(mac_b, mac_a, 0x0800, 64);
        write_guest_tx_frames(&mut mem_a, &[frame]);

        service.poll_once(8);
        let stats = service.stats();

        assert_eq!(stats.vm_tx_frames, 1);
        assert_eq!(stats.vm_tx_coalesce_deferrals, 0);
        assert_eq!(stats.vm_tx_coalesce_deadline_flushes, 0);
        assert_eq!(stats.wake_callbacks, 1);
        assert_eq!(stats.rx_wake_callbacks, 1);
        assert_eq!(sorted_wake_requests(&mut service), vec![2]);
    }

    #[test]
    fn active_local_tx_coalescing_ignores_unrelated_inactive_vms() {
        let mut service = PacketService::default();
        service.set_local_tx_coalesce_policy(
            TEST_LOCAL_TX_COALESCE_TARGET_FRAMES,
            TEST_LOCAL_TX_COALESCE_MAX_POLLS,
        );
        let mac_a = [2, 0, 0, 0, 0, 2];
        let mac_b = [2, 0, 0, 0, 0, 3];
        let mac_c = [2, 0, 0, 0, 0, 4];
        let (mut mem_a, backend_a) = packet_backend(packet_config(0x0a00_0002, mac_a));
        let (mut mem_b, backend_b) = packet_backend(packet_config(0x0a00_0003, mac_b));
        let (_mem_c, backend_c) = packet_backend(packet_config(0x0a00_0004, mac_c));
        set_wake_interest(&mut mem_b, 1, 0);

        service
            .register_vm(1, packet_config(0x0a00_0002, mac_a), backend_a, None)
            .expect("register source VM");
        service
            .register_vm(2, packet_config(0x0a00_0003, mac_b), backend_b, None)
            .expect("register target VM");
        service
            .register_vm(3, packet_config(0x0a00_0004, mac_c), backend_c, None)
            .expect("register unrelated VM");
        service.set_vm_active_for_wake(1, true);
        service.set_vm_active_for_wake(2, true);

        let frame = ethernet_frame(mac_b, mac_a, 0x0800, 64);
        write_guest_tx_frames(&mut mem_a, &[frame]);

        service.poll_once(8);
        let stats = service.stats();

        assert_eq!(stats.vm_tx_frames, 0);
        assert_eq!(stats.vm_tx_coalesce_deferrals, 1);
        assert_eq!(tx_ring_tail(&mut mem_a), 0);
        assert!(sorted_wake_requests(&mut service).is_empty());
    }

    #[test]
    fn active_local_tx_coalescing_does_not_defer_broadcast() {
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
        service.set_vm_active_for_wake(1, true);
        service.set_vm_active_for_wake(2, true);

        let frame = ethernet_frame([0xff; 6], mac_a, 0x0806, 64);
        write_guest_tx_frames(&mut mem_a, &[frame]);

        service.poll_once(8);
        let stats = service.stats();

        assert_eq!(stats.vm_tx_frames, 1);
        assert_eq!(stats.vm_tx_coalesce_deferrals, 0);
        assert_eq!(stats.external_tx_frames, 1);
        assert_eq!(stats.rx_wake_active_suppressed, 1);
    }

    #[test]
    fn active_external_tx_does_not_defer() {
        let mut service = PacketService::default();
        let mac = [2, 0, 0, 0, 0, 2];
        let external_mac = [0x0a, 0, 0, 0, 0, 1];
        let (mut mem, backend) = packet_backend(packet_config(0x0a00_0002, mac));

        service
            .register_vm(1, packet_config(0x0a00_0002, mac), backend, None)
            .expect("register VM");
        service.set_vm_active_for_wake(1, true);

        let frame = ethernet_frame(external_mac, mac, 0x0800, 1400);
        write_guest_tx_frames(&mut mem, &[frame]);

        service.poll_once(8);
        let stats = service.stats();

        assert_eq!(stats.vm_tx_coalesce_deferrals, 0);
        assert_eq!(stats.vm_tx_frames, 1);
        assert_eq!(stats.external_tx_frames, 1);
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
    fn active_local_tx_flushes_immediately_at_batch_target() {
        let mut service = PacketService::default();
        service.set_local_tx_coalesce_policy(
            TEST_LOCAL_TX_COALESCE_TARGET_FRAMES,
            TEST_LOCAL_TX_COALESCE_MAX_POLLS,
        );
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
        service.set_vm_active_for_wake(1, true);
        service.set_vm_active_for_wake(2, true);

        let first = ethernet_frame(mac_b, mac_a, 0x0800, 46);
        write_guest_tx_frames(&mut mem_a, std::slice::from_ref(&first));
        service.poll_once(8);
        assert_eq!(service.stats().vm_tx_frames, 0);

        let frames: Vec<_> = (0..TEST_LOCAL_TX_COALESCE_TARGET_FRAMES)
            .map(|idx| ethernet_frame(mac_b, mac_a, 0x0800, 46 + idx as usize))
            .collect();
        write_guest_tx_frames(&mut mem_a, &frames);

        service.poll_once(8);
        let stats = service.stats();

        assert_eq!(
            stats.vm_tx_frames,
            TEST_LOCAL_TX_COALESCE_TARGET_FRAMES as u64
        );
        assert_eq!(
            stats.local_switch_frames,
            TEST_LOCAL_TX_COALESCE_TARGET_FRAMES as u64
        );
        assert_eq!(
            stats.borrowed_local_frames,
            TEST_LOCAL_TX_COALESCE_TARGET_FRAMES as u64
        );
        assert_eq!(stats.rx_batch_calls, 1);
        assert_eq!(
            stats.rx_batch_max,
            TEST_LOCAL_TX_COALESCE_TARGET_FRAMES as u64
        );
        assert_eq!(stats.vm_tx_coalesce_deferrals, 1);
        assert_eq!(stats.vm_tx_coalesce_deadline_flushes, 0);
        assert_eq!(stats.vm_tx_coalesce_occupancy_flushes, 1);
        assert_eq!(stats.wake_callbacks, 0);
        assert_eq!(stats.rx_wake_callbacks, 0);
        assert_eq!(stats.rx_wake_active_suppressed, 1);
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
