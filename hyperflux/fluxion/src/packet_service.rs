use std::collections::{HashMap, HashSet, VecDeque};

use hyperflux_common::{
    RUNTIME_PROGRESS_SOURCE_PACKET_RX, RUNTIME_PROGRESS_SOURCE_PACKET_TX_SPACE,
};
use hyperflux_vmm::net_backend::{
    GuestPacketFrame, GuestPacketRef, NetBackendHandle, NetWakeCallback, PacketRxBatchStats,
};
use hyperflux_vmm::{VmNetConfig, VmNetMode};

pub type VmId = usize;

const MAX_EXTERNAL_TX_QUEUE: usize = 4096;
const MAX_TX_DRAIN_ROUNDS_PER_VM: usize = 8;
const LOCAL_TX_COALESCE_TARGET_FRAMES: u32 = 8;
const LOCAL_TX_COALESCE_MAX_POLLS: u8 = 4;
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
    pub rx_wake_zero_core: u64,
    pub tx_space_wake_zero_core: u64,
    pub wake_interest_invalid_snapshots: u64,
    pub progress_requests: u64,
    pub progress_rx_requests: u64,
    pub progress_tx_space_requests: u64,
    pub progress_requests_coalesced: u64,
    pub borrowed_local_frames: u64,
    pub borrowed_local_bytes: u64,
    pub rx_batch_calls: u64,
    pub rx_batch_frames: u64,
    pub rx_batch_max: u64,
    pub external_copied_frames: u64,
    pub external_copied_bytes: u64,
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
}

#[derive(Default)]
pub struct PacketService {
    vms: HashMap<VmId, PacketVm>,
    ip_to_vm: HashMap<u32, VmId>,
    mac_to_vm: HashMap<[u8; 6], VmId>,
    external_tx: VecDeque<GuestPacketFrame>,
    pending_wakes: HashMap<VmId, u32>,
    pending_progress: HashMap<VmId, u64>,
    active_wake_suppression: HashSet<VmId>,
    stats: PacketServiceStats,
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
            },
        );
        Ok(())
    }

    pub fn unregister_vm(&mut self, vm_id: VmId) {
        if let Some(vm) = self.vms.remove(&vm_id) {
            self.ip_to_vm.remove(&vm.config.ipv4);
            self.mac_to_vm.remove(&vm.config.mac);
        }
        self.pending_wakes.remove(&vm_id);
        self.pending_progress.remove(&vm_id);
        self.active_wake_suppression.remove(&vm_id);
    }

    pub fn set_vm_active_for_wake(&mut self, vm_id: VmId, active: bool) {
        if active {
            self.active_wake_suppression.insert(vm_id);
            self.pending_wakes.remove(&vm_id);
        } else {
            self.active_wake_suppression.remove(&vm_id);
        }
    }

    pub fn poll_once(&mut self, budget_per_vm: usize) {
        self.stats.poll_calls = self.stats.poll_calls.saturating_add(1);
        let vm_ids: Vec<_> = self.vms.keys().copied().collect();
        for vm_id in vm_ids {
            let Some(backend_handle) = self.vms.get(&vm_id).map(|vm| vm.backend.clone()) else {
                continue;
            };
            if self.should_defer_vm_tx(vm_id) {
                continue;
            }
            let mut remaining_budget = budget_per_vm;
            let mut rounds = 0usize;
            while remaining_budget > 0 && rounds < MAX_TX_DRAIN_ROUNDS_PER_VM {
                let (drain_stats, has_tx_interest, wake_snapshot_valid) = {
                    let mut backend = backend_handle.lock().unwrap();
                    let drain_stats =
                        backend.drain_packet_tx_borrowed(remaining_budget, |frames| {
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
                self.request_progress(vm_id, RUNTIME_PROGRESS_SOURCE_PACKET_TX_SPACE);
                if has_tx_interest {
                    self.request_wake(vm_id, WAKE_REASON_TX_SPACE);
                }
            }
        }
    }

    fn should_defer_vm_tx(&mut self, vm_id: VmId) -> bool {
        if !self.active_wake_suppression.contains(&vm_id) {
            if let Some(vm) = self.vms.get_mut(&vm_id) {
                vm.tx_coalesce_polls = 0;
            }
            return false;
        }

        let Some(backend_handle) = self.vms.get(&vm_id).map(|vm| vm.backend.clone()) else {
            return false;
        };
        let active_wake_suppression = &self.active_wake_suppression;
        let mac_to_vm = &self.mac_to_vm;
        let snapshot = {
            let backend = backend_handle.lock().unwrap();
            backend.packet_tx_coalesce_snapshot(LOCAL_TX_COALESCE_TARGET_FRAMES as usize, |frame| {
                Self::frame_deferrable_for_active_local(
                    vm_id,
                    frame,
                    mac_to_vm,
                    active_wake_suppression,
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
        if occupancy >= LOCAL_TX_COALESCE_TARGET_FRAMES {
            if vm.tx_coalesce_polls > 0 {
                self.stats.vm_tx_coalesce_occupancy_flushes = self
                    .stats
                    .vm_tx_coalesce_occupancy_flushes
                    .saturating_add(1);
            }
            vm.tx_coalesce_polls = 0;
            return false;
        }
        if vm.tx_coalesce_polls < LOCAL_TX_COALESCE_MAX_POLLS {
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
        active_wake_suppression: &HashSet<VmId>,
    ) -> bool {
        let dst_mac = ethernet_dst(frame);
        if is_broadcast(dst_mac) || is_multicast(dst_mac) {
            return false;
        }
        let Some(target_vm) = dst_mac.and_then(|mac| mac_to_vm.get(&mac).copied()) else {
            return false;
        };
        target_vm != source_vm && active_wake_suppression.contains(&target_vm)
    }

    pub fn enqueue_external_rx(&mut self, frame: &[u8]) {
        self.enqueue_external_rx_batch(std::iter::once(frame));
    }

    pub fn enqueue_external_rx_batch<'a>(&mut self, frames: impl IntoIterator<Item = &'a [u8]>) {
        let mut by_target: HashMap<VmId, Vec<&'a [u8]>> = HashMap::new();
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
                by_target.entry(vm_id).or_default().push(frame);
            } else if is_broadcast(dst_mac) {
                self.stats.external_rx_broadcast_frames =
                    self.stats.external_rx_broadcast_frames.saturating_add(1);
                let targets: Vec<_> = self.vms.keys().copied().collect();
                for vm_id in targets {
                    by_target.entry(vm_id).or_default().push(frame);
                }
            } else if is_multicast(dst_mac) {
                self.stats.external_rx_ignored_frames =
                    self.stats.external_rx_ignored_frames.saturating_add(1);
                self.stats.external_rx_ignored_bytes = self
                    .stats
                    .external_rx_ignored_bytes
                    .saturating_add(frame.len() as u64);
                self.stats.last_ignored_dst_mac = dst_mac;
                self.stats.last_ignored_ethertype = ethertype;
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

        for (vm_id, frames) in by_target {
            self.deliver_external_batch_to_vm(vm_id, &frames);
        }
    }

    pub fn pop_external_tx(&mut self) -> Option<GuestPacketFrame> {
        self.external_tx.pop_front()
    }

    pub fn drain_external_tx(&mut self, budget: usize) -> Vec<GuestPacketFrame> {
        self.stats.external_tx_drain_calls = self.stats.external_tx_drain_calls.saturating_add(1);
        let mut frames = Vec::new();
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
        frames
    }

    pub fn requeue_external_tx_front(&mut self, frames: Vec<GuestPacketFrame>) {
        for frame in frames.into_iter().rev() {
            self.external_tx.push_front(frame);
        }
    }

    pub fn stats(&self) -> PacketServiceStats {
        self.stats
    }

    pub fn take_wake_requests(&mut self) -> Vec<VmId> {
        self.pending_wakes.drain().map(|(vm_id, _)| vm_id).collect()
    }

    pub fn take_progress_requests(&mut self) -> Vec<(VmId, u64)> {
        self.pending_progress.drain().collect()
    }

    fn request_progress(&mut self, vm_id: VmId, source_mask: u64) {
        if source_mask == 0 {
            return;
        }
        let entry = self.pending_progress.entry(vm_id).or_insert(0);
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
    }

    fn request_wake(&mut self, vm_id: VmId, reason: u32) {
        if self.active_wake_suppression.contains(&vm_id) {
            if reason & WAKE_REASON_RX != 0 {
                self.stats.rx_wake_active_suppressed =
                    self.stats.rx_wake_active_suppressed.saturating_add(1);
            }
            if reason & WAKE_REASON_TX_SPACE != 0 {
                self.stats.tx_space_wake_active_suppressed =
                    self.stats.tx_space_wake_active_suppressed.saturating_add(1);
            }
            return;
        }

        let entry = self.pending_wakes.entry(vm_id).or_insert(0);
        let previous = *entry;
        let new_reasons = reason & !previous;
        *entry |= reason;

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

        let mut local_targets = Vec::new();
        for frame in frames {
            let dst_mac = ethernet_dst(frame.data);
            if let Some(target_vm) = self.local_unicast_target(source_vm, dst_mac) {
                push_unique(&mut local_targets, target_vm);
                self.stats.local_switch_frames = self.stats.local_switch_frames.saturating_add(1);
                self.stats.local_switch_bytes = self
                    .stats
                    .local_switch_bytes
                    .saturating_add(frame.data.len() as u64);
                continue;
            }

            if is_broadcast(dst_mac) {
                let targets: Vec<_> = self
                    .vms
                    .keys()
                    .copied()
                    .filter(|vm_id| *vm_id != source_vm)
                    .collect();
                for target in targets {
                    push_unique(&mut local_targets, target);
                }
                self.enqueue_external_tx_borrowed(*frame);
                continue;
            }

            self.enqueue_external_tx_borrowed(*frame);
        }

        for target_vm in local_targets {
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
        let selected: Vec<_> = frames
            .iter()
            .copied()
            .filter(|frame| self.frame_targets_vm(source_vm, target_vm, *frame))
            .collect();
        if selected.is_empty() {
            return;
        }

        let Some(vm) = self.vms.get(&target_vm) else {
            let dropped_bytes = selected.iter().fold(0u64, |acc, frame| {
                acc.saturating_add(frame.data.len() as u64)
            });
            self.stats.dropped_frames = self
                .stats
                .dropped_frames
                .saturating_add(selected.len() as u64);
            self.stats.dropped_bytes = self.stats.dropped_bytes.saturating_add(dropped_bytes);
            return;
        };
        let (result, has_rx_interest, wake_snapshot_valid) = {
            let mut backend = vm.backend.lock().unwrap();
            let result = backend.push_packet_rx_batch(selected.iter().map(|frame| frame.data));
            let wake_interest =
                (result.delivered_frames > 0).then(|| backend.wake_interest_snapshot());
            let wake_snapshot_valid = wake_interest.as_ref().map(|snapshot| snapshot.is_some());
            let has_rx_interest = wake_interest
                .flatten()
                .is_some_and(|interest| interest.has_rx_interest());
            (result, has_rx_interest, wake_snapshot_valid)
        };
        self.finish_rx_delivery(
            target_vm,
            result,
            has_rx_interest,
            wake_snapshot_valid,
            true,
        );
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
        let len = frame.data.len() as u64;
        self.external_tx.push_back(frame);
        self.stats.external_tx_frames = self.stats.external_tx_frames.saturating_add(1);
        self.stats.external_tx_bytes = self.stats.external_tx_bytes.saturating_add(len);
        self.stats.external_tx_queue_high_water = self
            .stats
            .external_tx_queue_high_water
            .max(self.external_tx.len());
    }

    #[cfg(test)]
    fn deliver_to_vm(&mut self, vm_id: VmId, frame: &[u8]) {
        self.deliver_external_batch_to_vm(vm_id, &[frame]);
    }

    fn deliver_external_batch_to_vm(&mut self, vm_id: VmId, frames: &[&[u8]]) {
        let Some(vm) = self.vms.get(&vm_id) else {
            let dropped_bytes = frames
                .iter()
                .fold(0u64, |acc, frame| acc.saturating_add(frame.len() as u64));
            self.stats.dropped_frames = self
                .stats
                .dropped_frames
                .saturating_add(frames.len() as u64);
            self.stats.dropped_bytes = self.stats.dropped_bytes.saturating_add(dropped_bytes);
            return;
        };
        let (result, has_rx_interest, wake_snapshot_valid) = {
            let mut backend = vm.backend.lock().unwrap();
            let result = backend.push_packet_rx_batch(frames.iter().copied());
            let wake_interest =
                (result.delivered_frames > 0).then(|| backend.wake_interest_snapshot());
            let wake_snapshot_valid = wake_interest.as_ref().map(|snapshot| snapshot.is_some());
            let has_rx_interest = wake_interest
                .flatten()
                .is_some_and(|interest| interest.has_rx_interest());
            (result, has_rx_interest, wake_snapshot_valid)
        };
        self.finish_rx_delivery(vm_id, result, has_rx_interest, wake_snapshot_valid, false);
    }

    fn finish_rx_delivery(
        &mut self,
        vm_id: VmId,
        result: PacketRxBatchStats,
        has_rx_interest: bool,
        wake_snapshot_valid: Option<bool>,
        count_borrowed_local: bool,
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
            self.request_progress(vm_id, RUNTIME_PROGRESS_SOURCE_PACKET_RX);
            if has_rx_interest {
                self.request_wake(vm_id, WAKE_REASON_RX);
            } else if wake_snapshot_valid == Some(true) {
                self.stats.rx_wake_suppressed = self.stats.rx_wake_suppressed.saturating_add(1);
            } else if wake_snapshot_valid == Some(false) {
                self.stats.wake_interest_invalid_snapshots =
                    self.stats.wake_interest_invalid_snapshots.saturating_add(1);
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
}

fn ethernet_dst(frame: &[u8]) -> Option<[u8; 6]> {
    let dst = frame.get(0..6)?;
    Some([dst[0], dst[1], dst[2], dst[3], dst[4], dst[5]])
}

fn push_unique(targets: &mut Vec<VmId>, vm_id: VmId) {
    if !targets.contains(&vm_id) {
        targets.push(vm_id);
    }
}

fn ethernet_ethertype(frame: &[u8]) -> Option<u16> {
    let bytes = frame.get(12..14)?;
    Some(u16::from_be_bytes([bytes[0], bytes[1]]))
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

    struct AlignedMem {
        ptr: *mut u8,
        layout: std::alloc::Layout,
    }

    impl AlignedMem {
        fn new() -> Self {
            let layout = std::alloc::Layout::from_size_align(
                hyperflux_common::net::NET_REGION_SIZE as usize,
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
            hyperflux_vmm::net_backend::NetBackend::new_with_config(
                mem.as_mut_ptr(),
                mem.len() as u64,
                config,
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

    fn sorted_wake_requests(service: &mut PacketService) -> Vec<VmId> {
        let mut requests = service.take_wake_requests();
        requests.sort_unstable();
        requests
    }

    fn sorted_progress_requests(service: &mut PacketService) -> Vec<(VmId, u64)> {
        let mut requests = service.take_progress_requests();
        requests.sort_unstable_by_key(|(vm_id, _)| *vm_id);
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

    fn write_guest_tx_frames(mem: &mut AlignedMem, frames: &[Vec<u8>]) {
        unsafe {
            let base = mem.as_mut_ptr();
            let desc = base
                .add(hyperflux_common::NET_TX_DESC_SLOTS_OFFSET as usize)
                .cast::<hyperflux_common::NetPacketDesc>();
            for (idx, frame) in frames.iter().enumerate() {
                assert!(frame.len() <= hyperflux_common::NET_PACKET_BUF_SIZE);
                std::ptr::copy_nonoverlapping(
                    frame.as_ptr(),
                    base.add(
                        hyperflux_common::NET_PACKET_ARENA_OFFSET as usize
                            + idx * hyperflux_common::NET_PACKET_BUF_SIZE,
                    ),
                    frame.len(),
                );
                std::ptr::write(
                    desc.add(idx),
                    hyperflux_common::NetPacketDesc {
                        buf_idx: idx as u32,
                        len: frame.len() as u16,
                        ..hyperflux_common::NetPacketDesc::empty()
                    },
                );
            }
            let ring = base
                .add(hyperflux_common::NET_TX_QUEUE_OFFSET as usize)
                .cast::<hyperflux_common::NetQueueHeader>();
            (*ring).head = frames.len() as u32;
        }
    }

    fn tx_ring_tail(mem: &mut AlignedMem) -> u32 {
        unsafe {
            let ring = mem
                .as_mut_ptr()
                .add(hyperflux_common::NET_TX_QUEUE_OFFSET as usize)
                .cast::<hyperflux_common::NetQueueHeader>();
            std::ptr::read_volatile(&(*ring).tail)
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
    fn same_host_unicast_suppresses_wake_without_rx_interest() {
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
        assert_eq!(stats.wake_callbacks, 0);
        assert_eq!(stats.rx_wake_suppressed, 1);
        assert!(sorted_wake_requests(&mut service).is_empty());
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
        assert_eq!(stats.rx_wake_zero_core, 0);
        assert!(sorted_wake_requests(&mut service).is_empty());
        assert_eq!(
            sorted_progress_requests(&mut service),
            vec![(2, RUNTIME_PROGRESS_SOURCE_PACKET_RX)]
        );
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
        unsafe {
            let base = mem.as_mut_ptr();
            std::ptr::copy_nonoverlapping(
                frame.as_ptr(),
                base.add(hyperflux_common::NET_PACKET_ARENA_OFFSET as usize),
                frame.len(),
            );
            let desc = base
                .add(hyperflux_common::NET_TX_DESC_SLOTS_OFFSET as usize)
                .cast::<hyperflux_common::NetPacketDesc>();
            std::ptr::write(
                desc,
                hyperflux_common::NetPacketDesc {
                    buf_idx: 0,
                    len: frame.len() as u16,
                    ..hyperflux_common::NetPacketDesc::empty()
                },
            );
            let ring = base
                .add(hyperflux_common::NET_TX_QUEUE_OFFSET as usize)
                .cast::<hyperflux_common::NetQueueHeader>();
            (*ring).head = 1;
        }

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
        unsafe {
            let base = mem_a.as_mut_ptr();
            std::ptr::copy_nonoverlapping(
                first.as_ptr(),
                base.add(hyperflux_common::NET_PACKET_ARENA_OFFSET as usize),
                first.len(),
            );
            std::ptr::copy_nonoverlapping(
                second.as_ptr(),
                base.add(
                    hyperflux_common::NET_PACKET_ARENA_OFFSET as usize
                        + hyperflux_common::NET_PACKET_BUF_SIZE,
                ),
                second.len(),
            );
            let desc = base
                .add(hyperflux_common::NET_TX_DESC_SLOTS_OFFSET as usize)
                .cast::<hyperflux_common::NetPacketDesc>();
            std::ptr::write(
                desc,
                hyperflux_common::NetPacketDesc {
                    buf_idx: 0,
                    len: first.len() as u16,
                    ..hyperflux_common::NetPacketDesc::empty()
                },
            );
            std::ptr::write(
                desc.add(1),
                hyperflux_common::NetPacketDesc {
                    buf_idx: 1,
                    len: second.len() as u16,
                    ..hyperflux_common::NetPacketDesc::empty()
                },
            );
            let ring = base
                .add(hyperflux_common::NET_TX_QUEUE_OFFSET as usize)
                .cast::<hyperflux_common::NetQueueHeader>();
            (*ring).head = 2;
        }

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
    fn active_local_tx_coalesces_until_deadline() {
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

        let frame = ethernet_frame(mac_b, mac_a, 0x0800, 64);
        write_guest_tx_frames(&mut mem_a, &[frame.clone()]);

        for _ in 0..LOCAL_TX_COALESCE_MAX_POLLS {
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
            LOCAL_TX_COALESCE_MAX_POLLS as u64
        );
        assert_eq!(stats.vm_tx_coalesce_deadline_flushes, 1);
        assert_eq!(stats.vm_tx_coalesce_occupancy_flushes, 0);
        assert_eq!(
            stats.vm_tx_coalesce_max_polls,
            LOCAL_TX_COALESCE_MAX_POLLS as u64
        );
        assert_eq!(stats.wake_callbacks, 0);
        assert_eq!(stats.rx_wake_active_suppressed, 1);
        assert!(sorted_wake_requests(&mut service).is_empty());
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
    fn active_local_tx_flushes_immediately_at_batch_target() {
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

        let first = ethernet_frame(mac_b, mac_a, 0x0800, 46);
        write_guest_tx_frames(&mut mem_a, std::slice::from_ref(&first));
        service.poll_once(8);
        assert_eq!(service.stats().vm_tx_frames, 0);

        let frames: Vec<_> = (0..LOCAL_TX_COALESCE_TARGET_FRAMES)
            .map(|idx| ethernet_frame(mac_b, mac_a, 0x0800, 46 + idx as usize))
            .collect();
        write_guest_tx_frames(&mut mem_a, &frames);

        service.poll_once(8);
        let stats = service.stats();

        assert_eq!(stats.vm_tx_frames, LOCAL_TX_COALESCE_TARGET_FRAMES as u64);
        assert_eq!(
            stats.local_switch_frames,
            LOCAL_TX_COALESCE_TARGET_FRAMES as u64
        );
        assert_eq!(
            stats.borrowed_local_frames,
            LOCAL_TX_COALESCE_TARGET_FRAMES as u64
        );
        assert_eq!(stats.rx_batch_calls, 1);
        assert_eq!(stats.rx_batch_max, LOCAL_TX_COALESCE_TARGET_FRAMES as u64);
        assert_eq!(stats.vm_tx_coalesce_deferrals, 1);
        assert_eq!(stats.vm_tx_coalesce_deadline_flushes, 0);
        assert_eq!(stats.vm_tx_coalesce_occupancy_flushes, 1);
        assert_eq!(stats.wake_callbacks, 0);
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
