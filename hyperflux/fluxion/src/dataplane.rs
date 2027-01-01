//! Runs on a dedicated core, busy-polling VM metrics from shared memory
//! and actuating core reallocation decisions via kFlux or sched_setaffinity.

mod policy_timing;
use policy_timing::PolicyTiming;
mod runtime_transfers;
use runtime_transfers::RuntimeTransfers;

use fixedbitset::FixedBitSet;
use hyperflux_common::metrics::tsc_to_ns;
use hyperflux_common::net::{NET_DEFAULT_MTU, NetDeviceProfile};
use hyperflux_common::telemetry::{
    ALLOCATION_SNAPSHOT_SCHEMA_VERSION, AllocationSnapshot, HARVEST_RECOVERY_PENDING, HarvestEvent,
    HarvestMechanism, HarvestSink, PolicySnapshot, TELEMETRY_SCHEMA_VERSION,
};
use hyperflux_common::{
    ControlCommand, ControlStatus, MAX_SUPPORTED_VCPUS, RUNTIME_PROGRESS_SOURCE_PACKET_RX,
    RUNTIME_PROGRESS_SOURCE_PACKET_TIMER, RUNTIME_PROGRESS_SOURCE_PACKET_TX_SPACE,
    packet_default_lane_count, packet_progress_owner_for_logical_lane,
};
use hyperflux_vmm::control::{BackendGrantCompletion, LifecycleOp, TransitionError, VcpuState};
use hyperflux_vmm::host_tsc::{calibrated_host_tsc_khz, host_tsc_now, host_tsc_now_fence};
use hyperflux_vmm::kflux::{
    KFLUX_STATUS_BUSY, KFLUX_STATUS_CANCELLED, KFLUX_STATUS_OK, KFLUX_STATUS_PENDING_WAITER,
    KfluxCommand, KfluxCoreOwner, KfluxCoreSnapshot, KfluxGrantState,
};
use hyperflux_vmm::metrics::{StartupMode, WarmPoolHitTier, vcpu_queue_delay_ns};
#[cfg(feature = "dpdk-net")]
use hyperflux_vmm::net_backend::GuestPacketFrame;
use hyperflux_vmm::net_backend::PacketQueuePressureSnapshot;
#[cfg(test)]
use hyperflux_vmm::orchestrator::VcpuMetrics;
use hyperflux_vmm::orchestrator::{
    Orchestrator, OrchestratorConfig, PolicyCounters, RUNTIME_CONGESTION_SOURCE_EXTERNAL_WAKE,
    RUNTIME_CONGESTION_SOURCE_PACKET_RX, RUNTIME_CONGESTION_SOURCE_PACKET_TIMER,
    RUNTIME_CONGESTION_SOURCE_PACKET_TX_BACKPRESSURE, RUNTIME_CONGESTION_SOURCE_PACKET_TX_WAITER,
    RuntimeCongestionSignal, VmMetrics, VmPriorityClass, VmSchedulingConfig,
};
use hyperflux_vmm::{Error as VmmError, HostTscKHz, HostTscSource, KfluxHandle};
use std::collections::{BTreeMap, HashMap, HashSet};
use std::fmt::Write as _;
use std::sync::Arc;
use std::sync::mpsc;
use tracing::{debug, error, info, warn};
use uuid::Uuid;

use crate::FastHashMap;
use crate::control::{ApiCommand, ApiResponse, InternalCommand, VmSelector};
#[cfg(feature = "dpdk-net")]
use crate::dpdk::{DPDK_BURST, DpdkBackend};
use crate::managed_vm::{
    ManagedVm, PacketSameCoreResumeEvent, RESERVED_CORES_CAPACITY, VmFaultInfo, VmId, VmInfo,
    VmStatus,
};
use crate::monitor::{MonitorConfig, MonitorWriter};
use crate::packet_service::{DEFAULT_PACKET_FRAME_MIX_COUNTERS, PacketService};
use crate::stopped_vm::{BenchData, NetworkCounters, StoppedVm};
use crate::topology::{parse_cpu_list_for_pool, set_thread_affinity_to_cores};
use crate::vcpu_spawner::VcpuThreadSpawner;
use crate::warm_pool::{WarmPool, WarmPoolConfig};

#[cfg(feature = "dpdk-net")]
const DEFAULT_PACKET_EXTERNAL_TX_DRAIN_BURSTS_PER_PASS: usize = 1;

// Benchmark liveness guard, separate from production ParkAck actuation timeouts.
// Successful long tails remain in the sample population.
const TRANSFER_PROGRESS_TIMEOUT: std::time::Duration = std::time::Duration::from_millis(100);

fn format_ipv4(addr: u32) -> String {
    format!(
        "{}.{}.{}.{}",
        (addr >> 24) & 0xff,
        (addr >> 16) & 0xff,
        (addr >> 8) & 0xff,
        addr & 0xff
    )
}

fn format_mac(mac: [u8; 6]) -> String {
    format!(
        "{:02x}:{:02x}:{:02x}:{:02x}:{:02x}:{:02x}",
        mac[0], mac[1], mac[2], mac[3], mac[4], mac[5]
    )
}

#[cfg(feature = "dpdk-net")]
fn validate_packet_mtu_for_dpdk(
    net: &hyperflux_vmm::VmNetConfig,
    max_mtu: u16,
) -> Result<(), String> {
    let effective_mtu = net.effective_mtu();
    if effective_mtu > max_mtu {
        return Err(format!(
            "packet effective MTU {} exceeds active DPDK backend limit {}; \
             configure Fluxion with a larger --dpdk-mtu or disable jumbo for this VM",
            effective_mtu, max_mtu
        ));
    }
    Ok(())
}

fn env_u64(name: &str, default: u64) -> u64 {
    std::env::var(name)
        .ok()
        .and_then(|value| value.parse::<u64>().ok())
        .unwrap_or(default)
}

#[cfg(feature = "dpdk-net")]
fn env_usize(name: &str, default: usize) -> usize {
    std::env::var(name)
        .ok()
        .and_then(|value| value.parse::<usize>().ok())
        .unwrap_or(default)
}

fn parse_env_bool_enabled(value: &str) -> bool {
    value != "0" && !value.eq_ignore_ascii_case("false")
}

fn env_bool(name: &str, default: bool) -> bool {
    std::env::var(name)
        .map(|value| parse_env_bool_enabled(&value))
        .unwrap_or(default)
}

/// What `info` says about the network of a VM, whether it runs or has stopped.
fn packet_vm_json(
    vm_id: VmId,
    net: &hyperflux_vmm::VmNetConfig,
    counters: &NetworkCounters,
) -> serde_json::Value {
    let NetworkCounters {
        packet_buf_size,
        status,
        profile,
    } = counters;
    serde_json::json!({
        "vm_id": vm_id,
        "ipv4": format_ipv4(net.ipv4),
        "mac": format_mac(net.mac),
        "mtu": status.mtu,
        "requested_mtu": net.mtu,
        "effective_mtu": net.effective_mtu(),
        "jumbo_frame": format!("{:?}", net.jumbo_frame).to_ascii_lowercase(),
        "jumbo_enabled": status.mtu > NET_DEFAULT_MTU,
        "packet_buf_size": packet_buf_size,
        "state": format!("{:?}", status.state()),
        "link_up": status.link_up,
        "tx_packets": status.tx_packets,
        "rx_packets": status.rx_packets,
        "tx_bytes": status.tx_bytes,
        "rx_bytes": status.rx_bytes,
        "tx_drops": status.tx_drops,
        "rx_drops": status.rx_drops,
        "tx_invalid_desc": status.tx_invalid_desc,
        "rx_truncated": status.rx_truncated,
        "tx_ring_high_water": status.tx_ring_high_water,
        "rx_ring_high_water": status.rx_ring_high_water,
        "last_error": status.last_error,
        "tx_doorbells_suppressed": status.tx_doorbells_suppressed,
        "rx_buffer_releases": status.rx_buffer_releases,
        "rx_buffer_release_invalid": status.rx_buffer_release_invalid,
        "rx_buffer_free_empty": status.rx_buffer_free_empty,
        "profile": profile.map(packet_profile_json),
    })
}

fn packet_profile_json(profile: NetDeviceProfile) -> serde_json::Value {
    let mut map = serde_json::Map::new();
    macro_rules! field {
        ($name:ident) => {
            map.insert(
                stringify!($name).to_string(),
                serde_json::Value::from(profile.$name),
            );
        };
    }

    field!(poll_calls);
    field!(poll_iterations);
    field!(poll_progress_calls);
    field!(poll_budget_exhausted);
    field!(timer_immediate_deadlines);
    field!(timer_future_deadlines);
    field!(timer_deadline_clears);
    field!(active_poll_calls);
    field!(active_poll_iterations);
    field!(active_poll_progress_calls);
    field!(active_poll_budget_exhausted);
    field!(active_poll_interest_cleared);
    field!(rx_token_empty);
    field!(rx_token_invalid_desc);
    field!(rx_frames_consumed);
    field!(rx_slot_copied_frames);
    field!(rx_slot_copied_bytes);
    field!(tcp_rx_payload_copied_chunks);
    field!(tcp_rx_payload_copied_bytes);
    field!(tcp_app_rx_copied_chunks);
    field!(tcp_app_rx_copied_bytes);
    field!(tcp_tx_payload_copied_chunks);
    field!(tcp_tx_payload_copied_bytes);
    field!(tcp_tx_frame_render_copied_chunks);
    field!(tcp_tx_frame_render_copied_bytes);
    field!(tcp_rx_ip_checksum_unnecessary);
    field!(tcp_rx_tcp_checksum_unnecessary);
    field!(tcp_mbuf_pool_hits);
    field!(tcp_mbuf_pool_misses);
    field!(tcp_mbuf_pool_recycles);
    field!(tcp_mbuf_pool_drops);
    field!(tcp_mbuf_pool_free_high_water);
    field!(tcp_rxq_high_water);
    field!(tcp_rx_ooo_high_water);
    field!(tcp_pending_tx_high_water);
    field!(tcp_tx_inflight_high_water);
    field!(tcp_tx_remote_window_high_water);
    field!(tcp_tx_write_budget_high_water);
    field!(tcp_tx_window_limited);
    field!(tcp_tx_stack_limited);
    field!(tcp_tx_zero_write_budget);
    field!(tcp_ack_data_frames);
    field!(tcp_ack_pure_immediate);
    field!(tcp_ack_pure_delayed_threshold);
    field!(tcp_ack_pure_delayed_timer);
    field!(tcp_ack_pure_window_update);
    field!(tcp_ack_pure_zero_window_probe);
    field!(tcp_ack_control_frames);
    field!(tcp_ack_pure_other);
    field!(tx_token_ring_full);
    field!(tx_token_invalid_ring);
    field!(tx_frames_published);
    field!(tx_publish_permit_acquires);
    field!(tx_publish_permit_busy);
    field!(tx_publish_permit_frames);
    field!(tx_publish_permit_max_frames);
    field!(tx_active_mark_calls);
    field!(tx_active_mark_already_set);
    field!(tx_active_mark_sets);
    field!(tx_retained_alloc_attempts);
    field!(tx_retained_alloc_successes);
    field!(tx_retained_alloc_misses);
    field!(tx_retained_release_scans);
    field!(try_send_retained_frames);
    field!(try_send_retained_max_frames);
    field!(try_send_queued_frames);
    field!(try_send_queued_max_frames);
    field!(flush_tx_calls);
    field!(flush_tx_frames);
    field!(flush_tx_max_frames);
    field!(tcp_retransmit_timer_segments);
    field!(tcp_retransmit_timer_bytes);
    field!(tx_ring_high_water_guest);
    field!(rx_ring_high_water_guest);
    field!(try_send_calls);
    field!(try_send_bytes);
    field!(try_send_would_block);
    field!(send_waits);
    field!(try_recv_calls);
    field!(try_recv_bytes);
    field!(try_recv_would_block);
    field!(recv_waits);
    field!(softirq_needed_checks);
    field!(softirq_runs);
    field!(softirq_poll_iterations);
    field!(softirq_progress_calls);
    field!(softirq_budget_exhausted);
    field!(softirq_owner_contention);
    field!(softirq_lane_owner_contention);
    field!(softirq_shard_lock_contention);
    field!(softirq_progress_rx);
    field!(softirq_progress_tx_space);
    field!(softirq_progress_timer);
    field!(readiness_wake_signals);
    field!(softirq_lane_progress_observations);
    field!(softirq_not_targeted_skips);
    field!(softirq_before_dequeue_runs);
    field!(softirq_external_io_blocked_runs);
    field!(softirq_before_yield_runs);
    field!(softirq_idle_runs);
    field!(softirq_workers_created);
    field!(softirq_ready_head_enqueues);
    field!(softirq_worker_parks);
    field!(softirq_worker_runs);
    field!(softirq_worker_progress_runs);
    field!(softirq_worker_no_progress_runs);
    field!(softirq_worker_budget_exhausted);
    field!(softirq_worker_owner_contention);
    field!(softirq_schedule_coalesced);
    field!(softirq_schedule_rx);
    field!(softirq_schedule_tx_space);
    field!(softirq_schedule_timer);
    field!(softirq_schedule_external_wake);
    field!(runtime_yield_checkpoint_requests);
    field!(runtime_yield_checkpoint_wrong_owner);
    field!(runtime_yield_checkpoint_no_source);
    field!(runtime_yield_checkpoint_no_progress);
    field!(runtime_yield_checkpoint_completed);
    field!(runtime_yield_checkpoint_post_progress_no_request);
    field!(runtime_yield_checkpoint_owner_missing);
    field!(readiness_wake_one_signals);
    field!(readiness_wake_all_signals);
    field!(rx_dispatch_calls);
    field!(rx_dispatch_frames);
    field!(rx_dispatch_drops);
    field!(rx_dispatch_contention);
    field!(rx_dispatch_arp_fanout);
    serde_json::Value::Object(map)
}

fn runtime_congestion_stats_json(stats: RuntimeCongestionStats) -> serde_json::Value {
    let mut map = serde_json::Map::new();
    macro_rules! field {
        ($name:ident) => {
            map.insert(
                stringify!($name).to_string(),
                serde_json::Value::from(stats.$name),
            );
        };
    }

    field!(observations);
    field!(packet_rx_observations);
    field!(packet_tx_backpressure_observations);
    field!(packet_tx_waiter_observations);
    field!(packet_timer_due_observations);
    field!(external_wake_observations);
    field!(packet_inactive_lane_observations);
    field!(packet_inactive_rx_observations);
    field!(packet_inactive_timer_observations);
    field!(packet_rx_max_delay_ns);
    field!(packet_tx_max_delay_ns);
    field!(packet_timer_max_delay_ns);
    field!(fast_rewake_eligible);
    field!(fast_rewake_taken);
    field!(fast_rewake_missed_no_recent_yield);
    field!(fast_rewake_missed_core_busy);
    field!(fast_rewake_missed_not_packet);
    field!(active_suppressed_wake_stale_clears);
    field!(wake_transition_rejected_total);
    field!(wake_transition_rejected_active);
    field!(wake_transition_rejected_activating);
    field!(wake_transition_rejected_other);
    field!(packet_pool_wake_grants);
    field!(packet_lane_lease_extensions);
    field!(packet_lane_lease_expirations);
    field!(packet_lane_lease_active);
    field!(packet_core_lease_extensions);
    field!(packet_core_lease_expirations);
    field!(packet_core_lease_active);
    field!(packet_core_lease_excluded_free_cores);
    field!(fast_rewake_taken_from_core_lease);
    field!(packet_parked_executor_busy_observations);
    field!(packet_parked_executor_busy_wake_attempts);
    field!(packet_parked_executor_busy_wake_taken);
    field!(packet_parked_executor_busy_wake_missed_core_busy);
    field!(packet_parked_executor_busy_lane_active_suppressed);
    field!(time_slice_interrupts);
    field!(time_slice_interrupt_completions);
    field!(time_slice_interrupt_completion_sum_ns);
    field!(time_slice_interrupt_completion_max_ns);

    serde_json::Value::Object(map)
}

fn fast_pass_timing_json(stats: FastPassTimingStats, host_tsc_khz: u64) -> serde_json::Value {
    let avg_ns = |cycles: u64, samples: u64| -> u64 {
        cycles
            .checked_div(samples)
            .map_or(0, |mean| tsc_to_ns(mean, host_tsc_khz))
    };
    serde_json::json!({
        "enabled": stats.enabled,
        "samples": stats.samples,
        "slow_pass_samples": stats.slow_pass_samples,
        "avg_total_ns": avg_ns(stats.total_cycles, stats.samples),
        "avg_control_commands_ns": avg_ns(stats.control_command_cycles, stats.samples),
        "avg_packet_wake_activity_ns": avg_ns(stats.packet_wake_activity_cycles, stats.samples),
        "avg_packet_service_ns": avg_ns(stats.packet_service_cycles, stats.samples),
        "avg_packet_backend_ns": avg_ns(stats.packet_backend_cycles, stats.samples),
        "avg_progress_publications_ns": avg_ns(stats.progress_publication_cycles, stats.samples),
        "avg_progress_requests_ns": avg_ns(stats.progress_request_cycles, stats.samples),
        "avg_packet_wake_requests_ns": avg_ns(stats.packet_wake_request_cycles, stats.samples),
        "avg_same_core_resume_ns": avg_ns(stats.same_core_resume_cycles, stats.samples),
        "avg_fast_rewake_ns": avg_ns(stats.fast_rewake_cycles, stats.samples),
        "avg_network_wakes_ns": avg_ns(stats.network_wake_cycles, stats.samples),
        "avg_kflux_grants_ns": avg_ns(stats.kflux_grant_cycles, stats.samples),
        "avg_boot_admission_ns": avg_ns(stats.boot_admission_cycles, stats.samples),
        "avg_slow_gate_ns": avg_ns(stats.slow_gate_cycles, stats.samples),
        "avg_slow_pass_ns": avg_ns(stats.slow_pass_cycles, stats.slow_pass_samples),
        "total_cycles": stats.total_cycles,
        "control_command_cycles": stats.control_command_cycles,
        "packet_wake_activity_cycles": stats.packet_wake_activity_cycles,
        "packet_service_cycles": stats.packet_service_cycles,
        "packet_backend_cycles": stats.packet_backend_cycles,
        "progress_publication_cycles": stats.progress_publication_cycles,
        "progress_request_cycles": stats.progress_request_cycles,
        "packet_wake_request_cycles": stats.packet_wake_request_cycles,
        "same_core_resume_cycles": stats.same_core_resume_cycles,
        "fast_rewake_cycles": stats.fast_rewake_cycles,
        "network_wake_cycles": stats.network_wake_cycles,
        "kflux_grant_cycles": stats.kflux_grant_cycles,
        "boot_admission_cycles": stats.boot_admission_cycles,
        "slow_gate_cycles": stats.slow_gate_cycles,
        "slow_pass_cycles": stats.slow_pass_cycles,
    })
}

fn policy_snapshot_from_counters(counters: PolicyCounters) -> PolicySnapshot {
    PolicySnapshot {
        plan_calls: counters.plan_calls,
        lc_congested_ticks: counters.lc_congested_ticks,
        lc_congested_vm_observations: counters.lc_congested_vm_observations,
        lc_pool_grants: counters.lc_pool_grants,
        non_lc_pool_grants: counters.non_lc_pool_grants,
        non_lc_pool_suppressed_while_lc_congested: counters
            .non_lc_pool_suppressed_while_lc_congested,
        pool_to_non_lc_while_lc_congested: counters.pool_to_non_lc_while_lc_congested,
        lc_harvest_grants: counters.lc_harvest_grants,
        multi_harvest_grants: counters.multi_harvest_grants,
        pair_cooldown_blocks: counters.pair_cooldown_blocks,
        lc_pair_cooldown_blocks: counters.lc_pair_cooldown_blocks,
        min_hold_blocks: counters.min_hold_blocks,
        no_donor_surplus_blocks: counters.no_donor_surplus_blocks,
        donor_floor_blocks: counters.donor_floor_blocks,
        donor_burst_floor_blocks: counters.donor_burst_floor_blocks,
    }
}

/// Mechanism stamped onto every emitted [`HarvestEvent`]. By design, the
/// *actuator* — not the policy layer — owns this
/// value, and the choice is fixed at compile time by the
/// `harvest-mechanism-donation` Cargo feature on `hyperflux-vmm`:
///
/// - feature off (default): every harvest is driven by forced
///   preemption, so we stamp [`HarvestMechanism::Preemption`].
/// - feature on: the donation mechanism is compiled in, so we stamp
///   [`HarvestMechanism::Donation`] for offline analysis to bucket the records
///   correctly in preemption vs donation comparisons.
#[cfg(feature = "harvest-mechanism-donation")]
const HARVEST_MECHANISM: HarvestMechanism = HarvestMechanism::Donation;
#[cfg(not(feature = "harvest-mechanism-donation"))]
const HARVEST_MECHANISM: HarvestMechanism = HarvestMechanism::Preemption;

const ALLOCATION_SNAPSHOT_INTERVAL: std::time::Duration = std::time::Duration::from_millis(100);
const KFLUX_ASYNC_GRANT_DEADLINE: std::time::Duration = std::time::Duration::from_millis(10);
const KFLUX_ASYNC_GRANT_KICK_AFTER: std::time::Duration = std::time::Duration::from_millis(2);
const KFLUX_CANCEL_GRANT_DEADLINE: std::time::Duration = std::time::Duration::from_millis(10);
const KFLUX_CANCEL_GRANT_KICK_AFTER: std::time::Duration = std::time::Duration::from_millis(2);
const KFLUX_GRANT_TIMEOUT_CORE_BACKOFF: std::time::Duration = std::time::Duration::from_millis(50);
// How long a guest gets to park by itself. It normally takes tens of
// microseconds; a guest that keeps interrupts off can take longer.
const PARK_DEADLINE: std::time::Duration = std::time::Duration::from_millis(10);
// How long a control command waits for a vCPU to leave its core.
const HANDOFF_COMMAND_TIMEOUT: std::time::Duration = std::time::Duration::from_millis(50);
const STOP_INTERRUPT_INTERVAL: std::time::Duration = std::time::Duration::from_millis(1);
#[cfg(not(any(test, feature = "testing")))]
const REALLOCATION_LATENCY_WARN_THRESHOLD: std::time::Duration =
    std::time::Duration::from_millis(1);

#[cfg(any(test, feature = "testing"))]
type PoolAffinityHook = Arc<dyn Fn(i32, &[usize]) -> bool + Send + Sync>;
#[cfg(any(test, feature = "testing"))]
type CoreAffinityHook = Arc<dyn Fn(i32, usize) -> bool + Send + Sync>;
#[cfg(any(test, feature = "testing"))]
type KfluxGrantStateHook = Arc<dyn Fn(KfluxCommand) -> KfluxGrantState + Send + Sync>;
#[cfg(any(test, feature = "testing"))]
type KfluxCancelHook = Arc<dyn Fn(i32, usize) -> Option<KfluxCommand> + Send + Sync>;
#[cfg(any(test, feature = "testing"))]
type KfluxSnapshotHook = Arc<dyn Fn(usize) -> Option<KfluxCoreSnapshot> + Send + Sync>;
#[cfg(any(test, feature = "testing"))]
type KfluxInterruptHook = Arc<dyn Fn(&[usize]) -> bool + Send + Sync>;
#[cfg(any(test, feature = "testing"))]
type KfluxOwnerInterruptHook =
    Arc<dyn Fn(usize, i32, Option<KfluxCoreOwner>) -> Result<(), i32> + Send + Sync>;

#[cfg(any(test, feature = "testing"))]
#[derive(Default)]
#[doc(hidden)]
pub struct DataplaneTestHooks {
    pub park_wait_result: Option<bool>,
    pub park_wait_timeout: Option<std::time::Duration>,
    pub pool_affinity: Option<PoolAffinityHook>,
    pub core_affinity: Option<CoreAffinityHook>,
    pub force_kflux: bool,
    pub kflux_activate: Option<CoreAffinityHook>,
    pub kflux_grant_state: Option<KfluxGrantStateHook>,
    pub kflux_cancel: Option<KfluxCancelHook>,
    pub kflux_snapshot: Option<KfluxSnapshotHook>,
    pub kflux_interrupt: Option<KfluxInterruptHook>,
    pub kflux_owner_interrupt: Option<KfluxOwnerInterruptHook>,
}

#[derive(Debug, Clone, Copy)]
#[doc(hidden)]
pub enum PendingGrantStage {
    /// Affinity backend: the recipient can be pinned once the donor has left.
    AwaitingDonor,
    Activating {
        command: KfluxCommand,
        submitted_at: std::time::Instant,
        deadline: std::time::Instant,
        kicked: bool,
    },
    Cancelling {
        activate_command: KfluxCommand,
        cancel_command: KfluxCommand,
        activate_accepted_at_cancel: bool,
        submitted_at: std::time::Instant,
        deadline: std::time::Instant,
        kicked: bool,
    },
}

impl PendingGrantStage {
    fn command_generation(self) -> u32 {
        match self {
            Self::AwaitingDonor => 0,
            Self::Activating { command, .. } => command.generation,
            Self::Cancelling {
                activate_command, ..
            } => activate_command.generation,
        }
    }
}

#[derive(Debug, Clone, Copy)]
#[doc(hidden)]
pub struct PendingGrant {
    pub vm_id: VmId,
    pub vcpu_id: usize,
    pub core_id: usize,
    pub previous_state: VcpuState,
    pub stage: PendingGrantStage,
    /// Set when the core comes from a running donor instead of the free pool.
    pub handoff: Option<PendingHandoff>,
    /// When the core was chosen. Unlike the stage's times, retries keep it.
    pub requested_at: std::time::Instant,
}

impl PendingGrant {
    /// Whether the VM gives or gets the core.
    fn involves(&self, vm_id: VmId) -> bool {
        self.vm_id == vm_id || self.handoff.is_some_and(|h| h.donor.vm_id == vm_id)
    }
}

/// The donor side of a pending transfer.
#[derive(Debug, Clone, Copy)]
#[doc(hidden)]
pub struct PendingHandoff {
    donor: CoreRelease,
    harvest_ctx: HarvestContext,
    donor_left: bool,
    failure_reported: bool,
}

/// A request that a vCPU leave its core. The host repeats it until the vCPU has
/// left; it is never undone.
#[derive(Debug, Clone, Copy)]
struct CoreRelease {
    vm_id: VmId,
    vcpu_id: usize,
    core_id: usize,
    /// Names this stay on the core, so a late interrupt cannot hit the next
    /// owner. `None` checks only the thread.
    owner: Option<KfluxCoreOwner>,
    started: std::time::Instant,
    last_interrupt: Option<std::time::Instant>,
    /// Stop the vCPU now instead of giving its guest time to park.
    stop_now: bool,
    /// The host has asked the vCPU's thread to stop, because the guest did not park.
    stop_requested: bool,
    /// The core left while the vCPU's thread slept on the host.
    detached: bool,
}

impl CoreRelease {
    fn new(vm_id: VmId, vcpu_id: usize, core_id: usize, owner: Option<KfluxCoreOwner>) -> Self {
        Self {
            vm_id,
            vcpu_id,
            core_id,
            owner,
            started: std::time::Instant::now(),
            last_interrupt: None,
            stop_now: false,
            stop_requested: false,
            detached: false,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum CoreOwnerInterrupt {
    Delivered,
    StaleOwner,
    Failed,
}

impl CoreOwnerInterrupt {
    fn is_delivered(self) -> bool {
        matches!(self, Self::Delivered)
    }
}

/// Configuration for the dataplane.
pub struct DataplaneConfig {
    /// Orchestrator configuration.
    pub orchestrator_config: OrchestratorConfig,
    /// Host-side vCPU actuation backend.
    pub actuation_backend: ActuationBackend,
    /// Cores available for VM vCPUs.
    pub vm_cores: Vec<usize>,
    /// Optional DPDK packet backend for Packet external I/O.
    #[cfg(feature = "dpdk-net")]
    pub dpdk_backend: Option<DpdkBackend>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ActuationBackend {
    Auto,
    Affinity,
    Kflux,
}

/// The dataplane: metrics polling + orchestration + actuation.
pub struct Dataplane {
    /// Unique identity for this daemon process, used to scope runtime IDs.
    pub daemon_uuid: Uuid,
    /// The orchestrator engine (policy, metrics, decisions).
    pub orchestrator: Orchestrator,
    /// Counters that control threads read without asking this thread.
    pub monitor: MonitorWriter,
    /// kFlux handle (None if kernel module not loaded).
    pub kflux: Option<Arc<KfluxHandle>>,
    /// Managed VMs, indexed by VM ID.
    pub vms: Vec<ManagedVm>,
    /// VMs that have stopped by themselves and are not destroyed yet.
    pub stopped_vms: Vec<StoppedVm>,
    /// Next VM ID to assign.
    pub next_vm_id: VmId,
    /// Cores available for VM vCPUs.
    pub vm_cores: Vec<usize>,
    /// Reused slow-pass core-set scratch. Caladan keeps scheduler core state in
    /// bitmaps; keep the same discipline here so network-heavy runs do not
    /// allocate/hash core sets every policy tick.
    #[doc(hidden)]
    pub assigned_core_scratch: FixedBitSet,
    #[doc(hidden)]
    #[doc(hidden)]
    pub pending_grant_core_scratch: FixedBitSet,
    #[doc(hidden)]
    pub free_core_scratch: FixedBitSet,
    /// Dedicated parent thread for cold vCPU birth.
    pub vcpu_spawner: VcpuThreadSpawner,
    /// TSC frequency calibrated once at startup (kHz).
    pub host_tsc_khz: HostTscKHz,
    /// Accepted kFlux grants whose target vCPU has not completed activation yet.
    pub pending_grants: Vec<PendingGrant>,
    /// kFlux cores that recently failed to consume an async activation grant.
    ///
    /// The free-core pool is rebuilt from VM state every tick. Without a short
    /// host-side backoff, a non-consuming low-numbered core can be selected
    /// again immediately after rollback and can dominate pool admissions.
    pub kflux_core_backoff_until: FastHashMap<usize, std::time::Instant>,
    /// Async kFlux grants that timed out before the target waiter consumed them.
    pub kflux_async_grant_timeouts: u64,
    /// kFlux cancel generations that did not terminalize within the recovery window.
    pub kflux_cancel_timeouts: u64,
    /// Activations that completed after Fluxion had already moved the transaction to cancel.
    pub kflux_late_activate_after_cancel: u64,
    /// Backend transaction faults that required VM/core quarantine.
    pub kflux_backend_faults: u64,
    /// kFlux cores removed from allocation after an unrecovered backend fault.
    pub kflux_quarantined_cores: HashSet<usize>,
    /// Accepted kFlux grants retried because the target waiter had not parked yet.
    pub kflux_waiter_not_ready_deferrals: u64,
    /// Current kFlux commands retried because the target core had not consumed
    /// the published generation yet.
    pub kflux_unaccepted_command_deferrals: u64,
    /// Candidate core skips caused by [`Self::kflux_core_backoff_until`].
    pub kflux_core_backoff_blocks: u64,
    /// Channel to receive commands from the control thread.
    pub cmd_rx: mpsc::Receiver<InternalCommand>,
    /// Maximum vCPUs any single VM can request, derived from
    /// min(managed cores, FluxOS supported vCPU cap).
    pub max_vcpus_per_vm: usize,
    /// Dataplane core ID (for info reporting).
    pub dp_core: usize,
    /// Control core ID (for info reporting).
    pub ctrl_core: usize,
    /// Sender installed in vCPU threads for same-core resume events.
    pub packet_same_core_resume_tx: mpsc::Sender<PacketSameCoreResumeEvent>,
    /// Receiver drained by the dataplane before allocator policy runs.
    pub packet_same_core_resume_rx: mpsc::Receiver<PacketSameCoreResumeEvent>,
    /// VMs with pending network-driven wake requests, keyed by optional Packet lane.
    pub pending_network_wakes: FastHashMap<PacketWakeKey, Option<usize>>,
    /// Runtime congestion observations derived from app, Packet, and timer queues.
    pub runtime_congestion_stats: RuntimeCongestionStats,
    /// Last active core seen for each vCPU, used to make Packet fast-rewake same-core.
    pub last_active_core_by_vcpu: FastHashMap<(VmId, usize), usize>,
    /// Last yield counter observed for each vCPU.
    pub last_yield_count_by_vcpu: FastHashMap<(VmId, usize), u64>,
    /// Recently yielded vCPU/core candidates for Packet fast rewake.
    pub recent_yields: FastHashMap<PacketLaneKey, RecentYield>,
    /// Packet executor residency toggle. Default-on; disabled by
    /// `FLUXION_PACKET_RESIDENCY=0` for A/B evaluation.
    pub packet_residency_enabled: bool,
    /// Hysteresis window for Packet executor residency and same-core rewake.
    pub packet_residency_hold: std::time::Duration,
    /// Packet lane leases extended by real queue progress, timer deadlines, or
    /// external wakes. Waiters alone do not extend these leases.
    pub packet_lane_leases: FastHashMap<PacketLaneKey, std::time::Instant>,
    /// LC Packet lanes whose just-yielded core is kept for the VM's next
    /// arrival instead of being exposed to pool allocation. A lease holds its
    /// core only while the VM has no vCPU running: a running vCPU takes the
    /// arrivals, so the yielded core has nothing to wait for.
    pub packet_core_leases: FastHashMap<PacketLaneKey, PacketCoreLease>,
    /// The last interrupt at the end of a time slice, per vCPU, until the guest has
    /// switched threads: the guest scheduler generation and when it was sent.
    pub time_slice_interrupts_pending: HashMap<PacketLaneKey, (u64, u64)>,
    /// Due guest Packet timer deadlines observed by the dataplane.
    pub runtime_timer_due_observations: u64,
    /// Zero-core VM wake requests enqueued from due Packet timer deadlines.
    pub runtime_timer_wake_enqueues: u64,
    /// Runtime-deadline snapshots ignored because the guest ABI was invalid.
    pub runtime_timer_invalid_snapshots: u64,
    /// Host-to-guest runtime progress publications.
    pub runtime_progress_publications: u64,
    /// Runtime progress publications for Packet RX.
    pub runtime_progress_packet_rx_publications: u64,
    /// Runtime progress publications for Packet TX-space.
    pub runtime_progress_packet_tx_space_publications: u64,
    /// Runtime progress publications for Packet TCP timers.
    pub runtime_progress_packet_timer_publications: u64,
    /// Runtime-progress snapshots/publishes skipped because the ABI was invalid.
    pub runtime_progress_invalid_snapshots: u64,
    /// Runtime progress publications that carried a lane hint.
    pub runtime_progress_lane_publications: u64,
    /// Runtime progress publications that used the global fallback only.
    pub runtime_progress_global_fallback_publications: u64,
    /// Lane-scoped Packet RX progress publications.
    pub runtime_progress_packet_rx_lane_publications: u64,
    /// Lane-scoped Packet TX-space progress publications.
    pub runtime_progress_packet_tx_space_lane_publications: u64,
    /// Lane-scoped Packet timer progress publications.
    pub runtime_progress_packet_timer_lane_publications: u64,
    /// Last due packet-timer-deadline generation published for each VM.
    ///
    /// Packet timer deadlines are guest-owned publications. Treat each generation as
    /// a single host-visible event; repeated dataplane scans of the same due
    /// generation must not manufacture an unbounded Packet timer wake stream
    /// while a zero-core VM is still waiting to run and republish the deadline.
    pub runtime_timer_last_due_generation: HashMap<VmId, u64>,
    /// Due packet-timer-deadline scans suppressed because the same VM generation was
    /// already published.
    pub runtime_timer_duplicate_due_suppressed: u64,
    /// Packet-mode local switch and external-backend queue.
    pub packet_service: PacketService,
    /// Optional DPDK packet backend for Packet external I/O.
    #[cfg(feature = "dpdk-net")]
    pub dpdk_backend: Option<DpdkBackend>,
    /// Reused DPDK TX drain buffer to avoid allocating a Vec on every Packet
    /// external transmit burst.
    #[cfg(feature = "dpdk-net")]
    pub packet_external_tx_scratch: Vec<GuestPacketFrame>,
    /// Number of DPDK TX bursts Fluxion may drain per fast pass.
    #[cfg(feature = "dpdk-net")]
    pub packet_external_tx_drain_bursts_per_pass: usize,
    /// Set by the control-plane Shutdown command so production daemons can
    /// unwind owned resources instead of being killed by orchestration scripts.
    pub shutdown_requested: bool,
    /// When true, explicit control-plane commands keep running but the normal
    /// slow-pass reallocation policy does not emit automatic core moves.
    pub policy_paused: bool,
    /// Diagnostic-only TPC-H allocation profile logging. Enabled by
    /// `HF_TPCH_ALLOC_PROFILE=1`; off by default.
    pub tpch_alloc_profile_enabled: bool,
    /// Slow-pass interval for diagnostic TPC-H allocation profile lines.
    pub tpch_alloc_profile_every: u64,
    /// High-volume wake/grant trace for diagnostic TPC-H runs. Enabled only by
    /// `HF_TPCH_WAKE_PROFILE=1` because it perturbs allocator timing heavily.
    pub tpch_wake_profile_enabled: bool,
    #[cfg(any(test, feature = "testing"))]
    pub test_hooks: DataplaneTestHooks,
    /// Test-only stop flag. Set to `true` to break out of `run()`.
    #[cfg(any(test, feature = "testing"))]
    pub stop_flag: Arc<std::sync::atomic::AtomicBool>,
    /// Warm VM pool for reusing KVM structures across VM lifecycles.
    pub warm_pool: WarmPool,
    /// Unified-log sink for `HarvestEvent` records.
    ///
    /// `None` means emission is disabled (the default — existing constructors
    /// and tests stay unchanged). Set via [`Dataplane::set_harvest_sink`].
    /// Arc-wrapped so the sink can be shared across threads.
    pub harvest_sink: Option<Arc<dyn HarvestSink>>,
    #[doc(hidden)]
    pub runtime_transfers: Option<RuntimeTransfers>,
    /// Monotonic per-host harvest counter; increments once per `actuate()`
    /// call that proceeds past the donor+recipient lookup stage.
    pub next_harvest_id: u64,
    /// Last periodic allocation-residency snapshot emission. Kept out of the
    /// hot policy state so snapshots observe scheduling rather than drive it.
    pub last_allocation_snapshot_emit: Option<std::time::Instant>,
    /// Number of TSC cycles between slow-pass firings.
    /// Derived once at construction from `OrchestratorConfig::poll_interval_us`
    /// and the calibrated `host_tsc_khz`. A value of `0` disables the gate
    /// (every `run_loop` iteration runs the slow pass), for A/B
    /// comparisons.
    pub slow_pass_cycles: u64,
    /// Number of times the slow pass has run. Wraps on overflow.
    pub slow_pass_executions: u64,
    /// Number of `run_loop` iterations executed. Wraps on overflow. Always
    /// `>= slow_pass_executions`; the ratio is the gate's amortization factor.
    pub fast_pass_executions: u64,
    /// Default-off diagnostic timing buckets for Fluxion fast-pass sections.
    /// Enabled by `FLUXION_FAST_PASS_TIMING=1`.
    pub fast_pass_timing: FastPassTimingStats,
    /// Bounded policy-call samples, enabled by FLUXION_POLICY_TIMING=1.
    pub policy_timing: PolicyTiming,
    /// Forwarding passes run between the stages of a policy pass.
    pub policy_stage_packet_passes: u64,
    /// vCPUs the host took out of the guest because they did not park in time.
    pub forced_vcpu_stops: u64,
    /// Cores the host took from a vCPU whose thread slept on the host, for example
    /// until a disk answered.
    pub host_wait_core_releases: u64,
    /// Slow-pass policy ticks that skipped the elastic allocator because every
    /// schedulable VM was already at fixed full capacity.
    pub fixed_capacity_policy_skips: u64,
    /// Slow-pass policy ticks that entered the elastic allocator.
    pub policy_plan_executions: u64,
    /// Total reallocation decisions returned by the elastic allocator.
    pub policy_plan_decisions: u64,
    /// TSC sample at the last rate-limited slow-pass log emission.
    /// `0` means no log has fired yet.
    pub last_slow_pass_log_tsc: u64,
}

/// Per-harvest context captured when `actuate()` begins and consumed by the
/// emit helpers at each success / failure return. Kept on the stack so no
/// heap allocation is required on the harvest hot path.
///
/// Public (with `#[doc(hidden)]`) so it can appear inside
/// [`PendingGrant`], which is itself `pub` for testing access.
#[doc(hidden)]
#[derive(Debug, Clone, Copy)]
pub struct HarvestContext {
    pub harvest_id: u64,
    pub harvest_start_tsc: u64,
    pub donor_vm_id: u32,
    pub recipient_vm_id: u32,
}

impl HarvestContext {
    /// The core stays with its VM, so there is no harvest to report.
    fn is_turn(&self) -> bool {
        self.donor_vm_id == self.recipient_vm_id
    }
}

fn probe_id_to_name(probe_id: u16) -> &'static str {
    match probe_id {
        0x0001 => "BOOT_ENTRY",
        0x0002 => "BOOT_BSS",
        0x0003 => "BOOT_PGALLOC",
        0x0004 => "BOOT_SCHED_INIT",
        0x0005 => "BOOT_COMPLETE",
        0x0100 => "PARK_REQUEST",
        0x0101 => "PARK_ACK",
        0x0102 => "WAKE_START",
        0x0103 => "WAKE_COMPLETE",
        0x8000..=0x8FFF => "APP_BASE",
        _ => "UNKNOWN",
    }
}

fn vm_status_label(status: VmStatus) -> &'static str {
    match status {
        VmStatus::Created => "created",
        VmStatus::BootPending => "boot_pending",
        VmStatus::Running => "running",
        VmStatus::Faulted => "faulted",
        VmStatus::Stopped => "stopped",
    }
}

fn vcpu_state_profile_label(state: VcpuState) -> &'static str {
    match state {
        VcpuState::Dormant => "dormant",
        VcpuState::Active(_) => "active",
        VcpuState::Activating(_) => "activating",
        VcpuState::Parking(_) => "parking",
        VcpuState::Parked => "parked",
        VcpuState::Yielded => "yielded",
        VcpuState::Stopped => "stopped",
        VcpuState::Detached => "detached",
    }
}

#[derive(Debug, Clone, Copy)]
enum StartupAdmissionCheckpoint {
    FirstSlowPass,
    AfterPacketTimerDeadlineWakes,
    AfterCleanup,
    MetricsCollected,
    AfterRebuildPool,
    AfterFastRewake,
    BeforePlan,
    AfterPlan,
}

const PACKET_FAST_REWAKE_WINDOW_US: u64 = 50;
const DEFAULT_PACKET_RESIDENCY_HOLD_US: u64 = 5_000;
/// The shortest time slice a VM can have. The host does not look more often than this.
const MIN_TIME_SLICE_US: u64 = 10;
/// How long the host waits for the guest to switch threads before it interrupts again.
const TIME_SLICE_INTERRUPT_RETRY_NS: u64 = 1_000_000;

type PacketLaneKey = (VmId, usize);
type PacketWakeKey = (VmId, Option<usize>);

#[derive(Debug, Default, Clone, Copy)]
pub struct FastPassTimingStats {
    pub enabled: bool,
    pub samples: u64,
    pub slow_pass_samples: u64,
    pub total_cycles: u64,
    pub control_command_cycles: u64,
    pub packet_wake_activity_cycles: u64,
    pub packet_service_cycles: u64,
    pub packet_backend_cycles: u64,
    pub progress_publication_cycles: u64,
    pub progress_request_cycles: u64,
    pub packet_wake_request_cycles: u64,
    pub same_core_resume_cycles: u64,
    pub fast_rewake_cycles: u64,
    pub network_wake_cycles: u64,
    pub kflux_grant_cycles: u64,
    pub boot_admission_cycles: u64,
    pub slow_gate_cycles: u64,
    pub slow_pass_cycles: u64,
}

#[derive(Debug, Default, Clone, Copy)]
pub struct RuntimeCongestionStats {
    pub observations: u64,
    pub packet_rx_observations: u64,
    pub packet_tx_backpressure_observations: u64,
    pub packet_tx_waiter_observations: u64,
    pub packet_timer_due_observations: u64,
    pub external_wake_observations: u64,
    pub packet_inactive_lane_observations: u64,
    pub packet_inactive_rx_observations: u64,
    pub packet_inactive_timer_observations: u64,
    pub packet_rx_max_delay_ns: u64,
    pub packet_tx_max_delay_ns: u64,
    pub packet_timer_max_delay_ns: u64,
    pub fast_rewake_eligible: u64,
    pub fast_rewake_taken: u64,
    pub fast_rewake_missed_no_recent_yield: u64,
    pub fast_rewake_missed_core_busy: u64,
    pub fast_rewake_missed_not_packet: u64,
    pub active_suppressed_wake_stale_clears: u64,
    pub wake_transition_rejected_total: u64,
    pub wake_transition_rejected_active: u64,
    pub wake_transition_rejected_activating: u64,
    pub wake_transition_rejected_other: u64,
    pub packet_pool_wake_grants: u64,
    pub packet_lane_lease_extensions: u64,
    pub packet_lane_lease_expirations: u64,
    pub packet_lane_lease_active: u64,
    pub packet_core_lease_extensions: u64,
    pub packet_core_lease_expirations: u64,
    pub packet_core_lease_active: u64,
    pub packet_core_lease_excluded_free_cores: u64,
    pub fast_rewake_taken_from_core_lease: u64,
    pub packet_parked_executor_busy_observations: u64,
    pub packet_parked_executor_busy_wake_attempts: u64,
    pub packet_parked_executor_busy_wake_taken: u64,
    pub packet_parked_executor_busy_wake_missed_core_busy: u64,
    pub packet_parked_executor_busy_lane_active_suppressed: u64,
    /// Interrupts sent because a thread had used up its time slice while others waited.
    pub time_slice_interrupts: u64,
    /// How many of them led to a thread switch, and how long that took.
    pub time_slice_interrupt_completions: u64,
    pub time_slice_interrupt_completion_sum_ns: u64,
    pub time_slice_interrupt_completion_max_ns: u64,
}

#[derive(Debug, Clone, Copy)]
pub struct RecentYield {
    pub vcpu_id: usize,
    pub core_id: usize,
    pub observed_at: std::time::Instant,
}

#[derive(Debug, Clone, Copy)]
pub struct PacketCoreLease {
    pub vcpu_id: usize,
    pub core_id: usize,
    pub expires_at: std::time::Instant,
}

impl Dataplane {
    fn open_kflux<F>(
        actuation_backend: ActuationBackend,
        open: F,
    ) -> hyperflux_vmm::Result<Option<Arc<KfluxHandle>>>
    where
        F: FnOnce() -> hyperflux_vmm::Result<KfluxHandle>,
    {
        match actuation_backend {
            ActuationBackend::Affinity => {
                info!("kFlux disabled by actuation backend — using sched_setaffinity");
                Ok(None)
            }
            ActuationBackend::Auto | ActuationBackend::Kflux => match open() {
                Ok(handle) => {
                    info!("kFlux kernel module loaded — using kernel-accelerated actuation");
                    Ok(Some(Arc::new(handle)))
                }
                Err(error) if actuation_backend == ActuationBackend::Kflux => {
                    Err(hyperflux_vmm::Error::InvalidConfig(format!(
                        "kFlux actuation required but unavailable: {error}"
                    )))
                }
                Err(error) => {
                    info!(
                        error = %error,
                        "kFlux not available — falling back to sched_setaffinity"
                    );
                    Ok(None)
                }
            },
        }
    }

    /// Create a new dataplane.
    pub fn new(
        config: DataplaneConfig,
        cmd_rx: mpsc::Receiver<InternalCommand>,
        dp_core: usize,
        ctrl_core: usize,
    ) -> hyperflux_vmm::Result<Self> {
        let kflux = Self::open_kflux(config.actuation_backend, KfluxHandle::open)?;

        let host_tsc_khz = calibrated_host_tsc_khz()?;
        tracing::info!(
            host_tsc_khz = host_tsc_khz.get(),
            "TSC frequency calibrated (one-time)"
        );
        let vcpu_spawner = VcpuThreadSpawner::new("fluxion-vcpu-spawner", &config.vm_cores)
            .map_err(|error| {
                hyperflux_vmm::Error::InvalidConfig(format!(
                    "failed to start vCPU spawner helper: {error}"
                ))
            })?;

        // Slow-pass gate. Convert `poll_interval_us` to TSC cycles once at
        // startup so the loop's hot path is a single `wrapping_sub` against a
        // precomputed bound.
        // `poll_interval_us == 0` disables the gate (every iter runs the
        // slow pass).
        let poll_interval_us = config.orchestrator_config.poll_interval_us;
        let cycles_per_us = host_tsc_khz.get() / 1_000;
        let slow_pass_cycles = poll_interval_us.saturating_mul(cycles_per_us);

        let warm_pool = {
            let pool_config = if std::env::var_os("HF_DISABLE_WARM_POOL").is_some() {
                WarmPoolConfig::disabled_with_cores(config.vm_cores.len())
            } else {
                WarmPoolConfig::default_with_cores(config.vm_cores.len())
            };
            WarmPool::new_with_kflux(pool_config, host_tsc_khz, kflux.clone(), Some(ctrl_core))
        };

        let max_vcpus_per_vm = config.vm_cores.len().min(MAX_SUPPORTED_VCPUS);
        let core_bit_capacity = Self::core_bit_capacity_for_pool(&config.vm_cores);
        let packet_residency_enabled = std::env::var("FLUXION_PACKET_RESIDENCY")
            .map(|value| value != "0" && !value.eq_ignore_ascii_case("false"))
            .unwrap_or(true);
        let packet_residency_hold = std::time::Duration::from_micros(
            std::env::var("FLUXION_PACKET_RESIDENCY_HOLD_US")
                .ok()
                .and_then(|value| value.parse::<u64>().ok())
                .unwrap_or(DEFAULT_PACKET_RESIDENCY_HOLD_US),
        );
        let tpch_alloc_profile_enabled = env_bool("HF_TPCH_ALLOC_PROFILE", false);
        let tpch_alloc_profile_every = env_u64("HF_TPCH_ALLOC_PROFILE_EVERY", 100).max(1);
        let tpch_wake_profile_enabled = env_bool("HF_TPCH_WAKE_PROFILE", false);
        let packet_frame_mix_counters = env_bool(
            "FLUXION_PACKET_FRAME_MIX_COUNTERS",
            DEFAULT_PACKET_FRAME_MIX_COUNTERS,
        );
        let packet_service_timing = env_bool("FLUXION_PACKET_SERVICE_TIMING", false);
        let fast_pass_timing_enabled = env_bool("FLUXION_FAST_PASS_TIMING", false);
        #[cfg(feature = "dpdk-net")]
        let packet_external_tx_drain_bursts_per_pass = env_usize(
            "FLUXION_PACKET_EXTERNAL_TX_DRAIN_BURSTS_PER_PASS",
            DEFAULT_PACKET_EXTERNAL_TX_DRAIN_BURSTS_PER_PASS,
        )
        .clamp(1, 16);
        let mut packet_service = PacketService::default();
        packet_service.set_packet_frame_mix_counters(packet_frame_mix_counters);
        packet_service.set_packet_service_timing(packet_service_timing);
        let (packet_same_core_resume_tx, packet_same_core_resume_rx) = mpsc::channel();
        let daemon_uuid = Uuid::new_v4();
        Ok(Self {
            daemon_uuid,
            monitor: MonitorWriter::new(MonitorConfig {
                daemon_uuid,
                kflux: kflux.is_some(),
                control_core: ctrl_core,
                dataplane_core: dp_core,
                vm_cores: config.vm_cores.clone(),
                host_tsc_khz,
            }),
            orchestrator: Orchestrator::new(config.orchestrator_config),
            kflux,
            vms: Vec::new(),
            stopped_vms: Vec::new(),
            next_vm_id: 0,
            vm_cores: config.vm_cores,
            assigned_core_scratch: FixedBitSet::with_capacity(core_bit_capacity),
            pending_grant_core_scratch: FixedBitSet::with_capacity(core_bit_capacity),
            free_core_scratch: FixedBitSet::with_capacity(core_bit_capacity),
            vcpu_spawner,
            max_vcpus_per_vm,
            host_tsc_khz,
            pending_grants: Vec::new(),
            kflux_core_backoff_until: FastHashMap::default(),
            kflux_async_grant_timeouts: 0,
            kflux_cancel_timeouts: 0,
            kflux_late_activate_after_cancel: 0,
            kflux_backend_faults: 0,
            kflux_quarantined_cores: HashSet::new(),
            kflux_waiter_not_ready_deferrals: 0,
            kflux_unaccepted_command_deferrals: 0,
            kflux_core_backoff_blocks: 0,
            cmd_rx,
            dp_core,
            ctrl_core,
            packet_same_core_resume_tx,
            packet_same_core_resume_rx,
            pending_network_wakes: FastHashMap::default(),
            runtime_congestion_stats: RuntimeCongestionStats::default(),
            last_active_core_by_vcpu: FastHashMap::default(),
            last_yield_count_by_vcpu: FastHashMap::default(),
            recent_yields: FastHashMap::default(),
            packet_residency_enabled,
            packet_residency_hold,
            packet_lane_leases: FastHashMap::default(),
            packet_core_leases: FastHashMap::default(),
            time_slice_interrupts_pending: HashMap::new(),
            runtime_timer_due_observations: 0,
            runtime_timer_wake_enqueues: 0,
            runtime_timer_invalid_snapshots: 0,
            runtime_progress_publications: 0,
            runtime_progress_packet_rx_publications: 0,
            runtime_progress_packet_tx_space_publications: 0,
            runtime_progress_packet_timer_publications: 0,
            runtime_progress_invalid_snapshots: 0,
            runtime_progress_lane_publications: 0,
            runtime_progress_global_fallback_publications: 0,
            runtime_progress_packet_rx_lane_publications: 0,
            runtime_progress_packet_tx_space_lane_publications: 0,
            runtime_progress_packet_timer_lane_publications: 0,
            runtime_timer_last_due_generation: HashMap::new(),
            runtime_timer_duplicate_due_suppressed: 0,
            packet_service,
            #[cfg(feature = "dpdk-net")]
            dpdk_backend: config.dpdk_backend,
            #[cfg(feature = "dpdk-net")]
            packet_external_tx_scratch: Vec::with_capacity(DPDK_BURST),
            #[cfg(feature = "dpdk-net")]
            packet_external_tx_drain_bursts_per_pass,
            shutdown_requested: false,
            policy_paused: false,
            tpch_alloc_profile_enabled,
            tpch_alloc_profile_every,
            tpch_wake_profile_enabled,
            #[cfg(any(test, feature = "testing"))]
            test_hooks: DataplaneTestHooks::default(),
            #[cfg(any(test, feature = "testing"))]
            stop_flag: Arc::new(std::sync::atomic::AtomicBool::new(false)),
            warm_pool,
            harvest_sink: None,
            runtime_transfers: None,
            next_harvest_id: 0,
            last_allocation_snapshot_emit: None,
            slow_pass_cycles,
            slow_pass_executions: 0,
            fast_pass_executions: 0,
            policy_timing: PolicyTiming::new(
                env_bool("FLUXION_POLICY_TIMING", false),
                poll_interval_us,
            ),
            fast_pass_timing: FastPassTimingStats {
                enabled: fast_pass_timing_enabled,
                ..FastPassTimingStats::default()
            },
            policy_stage_packet_passes: 0,
            forced_vcpu_stops: 0,
            host_wait_core_releases: 0,
            fixed_capacity_policy_skips: 0,
            policy_plan_executions: 0,
            policy_plan_decisions: 0,
            last_slow_pass_log_tsc: 0,
        })
    }

    /// Attach a unified-log sink for `HarvestEvent` records.
    ///
    /// Must be called once before `run()`. Runtime-transfer collection is
    /// enabled only when the sink opts in at attachment time. The sink is
    /// shared with the optional telemetry writer and recovery emissions.
    pub fn set_harvest_sink(&mut self, sink: Arc<dyn HarvestSink>) {
        if sink.runtime_transfer_enabled() {
            self.runtime_transfers = Some(RuntimeTransfers::new(
                sink.clone(),
                self.ctrl_core,
                self.daemon_uuid,
            ));
        }
        self.harvest_sink = Some(sink);
    }

    /// Allocate the next harvest-id and capture `harvest_start_tsc`.
    /// Called once per `actuate()` invocation after both VM indices resolve.
    fn begin_harvest(
        &mut self,
        decision: &hyperflux_vmm::orchestrator::ReallocationDecision,
    ) -> HarvestContext {
        let harvest_id = self.next_harvest_id;
        self.next_harvest_id = self.next_harvest_id.wrapping_add(1);
        let ctx = HarvestContext {
            harvest_id,
            harvest_start_tsc: host_tsc_now_fence(),
            donor_vm_id: decision.donor_vm as u32,
            recipient_vm_id: decision.recipient_vm as u32,
        };
        if !ctx.is_turn() {
            self.begin_runtime_transfer(&ctx, decision);
        }
        ctx
    }

    /// Emit a successful harvest. `cores_transferred` is the number of cores
    /// handed to the recipient (today always 1 per actuate call, but the
    /// schema keeps a byte for future batching).
    fn emit_harvest_success(&self, ctx: &HarvestContext, cores_transferred: u8) {
        let Some(sink) = self.harvest_sink.as_ref().filter(|_| !ctx.is_turn()) else {
            return;
        };
        let now = host_tsc_now_fence();
        let mut event = HarvestEvent::new();
        event.harvest_id = ctx.harvest_id;
        event.harvest_start_tsc = ctx.harvest_start_tsc;
        event.harvest_end_tsc = now;
        event.donor_vm_id = ctx.donor_vm_id;
        event.recipient_vm_id = ctx.recipient_vm_id;
        event.cores_transferred = cores_transferred;
        event.mechanism = HARVEST_MECHANISM as u8;
        event.schema_version = TELEMETRY_SCHEMA_VERSION;
        // recovery_point_tsc stays at HARVEST_RECOVERY_PENDING sentinel;
        // offline analysis fills it from sampled donor_throughput_post.
        if let Err(err) = sink.emit(now, &event) {
            warn!(
                harvest_id = ctx.harvest_id,
                error = %err,
                "failed to emit success harvest event"
            );
        }
    }

    /// Emit an aborted / failed harvest. The sentinel
    /// [`HARVEST_RECOVERY_PENDING`] in `recovery_point_tsc` marks the event
    /// as "not yet recovered"; `cores_transferred = 0` flags a failed
    /// reallocation, and `reason` is written as `failure_reason`.
    fn emit_harvest_failure(&mut self, ctx: &HarvestContext, reason: &'static str) {
        self.finish_runtime_transfer(ctx.harvest_id, reason);
        let Some(sink) = self.harvest_sink.as_ref().filter(|_| !ctx.is_turn()) else {
            return;
        };
        let now = host_tsc_now_fence();
        let mut event = HarvestEvent::new();
        event.harvest_id = ctx.harvest_id;
        event.harvest_start_tsc = ctx.harvest_start_tsc;
        event.harvest_end_tsc = now;
        event.recovery_point_tsc = HARVEST_RECOVERY_PENDING;
        event.donor_vm_id = ctx.donor_vm_id;
        event.recipient_vm_id = ctx.recipient_vm_id;
        event.cores_transferred = 0;
        event.mechanism = HARVEST_MECHANISM as u8;
        event.schema_version = TELEMETRY_SCHEMA_VERSION;
        if let Err(err) = sink.emit_failure(now, &event, reason) {
            warn!(
                harvest_id = ctx.harvest_id,
                reason,
                error = %err,
                "failed to emit failure harvest event"
            );
        } else {
            debug!(
                harvest_id = ctx.harvest_id,
                reason, "emitted failure harvest event"
            );
        }
    }

    /// Emit coarse allocation-residency samples for each schedulable VM at a
    /// bounded cadence. Harvest events tell us that a transfer occurred;
    /// these snapshots tell us whether each VM actually resided on the cores
    /// the allocator intended over the duration of the workload.
    fn emit_allocation_snapshots_if_due(&mut self, metrics: &[VmMetrics]) {
        let Some(sink) = self.harvest_sink.as_ref() else {
            return;
        };
        if metrics.is_empty() {
            return;
        }

        let now = std::time::Instant::now();
        if let Some(last) = self.last_allocation_snapshot_emit
            && now.duration_since(last) < ALLOCATION_SNAPSHOT_INTERVAL
        {
            return;
        }
        self.last_allocation_snapshot_emit = Some(now);

        let rdtsc_at_emit = host_tsc_now_fence();
        for metric in metrics {
            let status = self
                .vms
                .iter()
                .find(|vm| vm.id == metric.vm_id)
                .map(|vm| vm_status_label(vm.status))
                .unwrap_or("unknown");
            let mut active_core_ids = Vec::with_capacity(metric.active_core_count);
            let mut dormant = 0usize;
            let mut yielded = 0usize;
            let mut parked = 0usize;
            let mut parking = 0usize;
            let mut activating = 0usize;

            for vcpu in &metric.vcpus {
                match vcpu.state {
                    VcpuState::Active(core_id) => active_core_ids.push(core_id),
                    VcpuState::Activating(core_id) => {
                        active_core_ids.push(core_id);
                        activating += 1;
                    }
                    VcpuState::Parking(_) => parking += 1,
                    VcpuState::Parked | VcpuState::Stopped | VcpuState::Detached => parked += 1,
                    VcpuState::Yielded => yielded += 1,
                    VcpuState::Dormant => dormant += 1,
                }
            }

            let priority = metric.priority.to_string();
            let snapshot = AllocationSnapshot {
                vm_id: metric.vm_id,
                priority: priority.as_str(),
                status,
                startup_pending: metric.startup_pending,
                guaranteed_cores: metric.guaranteed_cores,
                num_vcpus: metric.num_vcpus,
                active_core_count: metric.active_core_count,
                active_core_ids: &active_core_ids,
                dormant_vcpu_count: dormant,
                yielded_vcpu_count: yielded,
                parked_vcpu_count: parked,
                parking_vcpu_count: parking + activating,
                total_runqueue_depth: metric.total_runqueue_depth,
                avg_queue_delay_ns: metric.avg_queue_delay_ns,
                max_queue_delay_ns: metric.max_queue_delay_ns,
                max_inactive_queue_delay_ns: metric.max_inactive_queue_delay_ns,
            };
            if let Err(err) = sink.emit_allocation_snapshot(rdtsc_at_emit, &snapshot) {
                warn!(
                    vm_id = metric.vm_id,
                    error = %err,
                    schema_version = ALLOCATION_SNAPSHOT_SCHEMA_VERSION,
                    "failed to emit allocation snapshot"
                );
            }
        }
        let policy = policy_snapshot_from_counters(self.orchestrator.policy_counters());
        if let Err(err) = sink.emit_policy_snapshot(rdtsc_at_emit, &policy) {
            warn!(
                record_kind = "policy_snapshot",
                error = %err,
                "failed to emit policy snapshot"
            );
        }
    }

    fn emit_tpch_alloc_profile_if_due(&self, metrics: &[VmMetrics]) {
        if !self.tpch_alloc_profile_enabled || metrics.is_empty() {
            return;
        }

        let tick = self.slow_pass_executions;
        if tick > 20 && !tick.is_multiple_of(self.tpch_alloc_profile_every) {
            return;
        }

        let config = self.orchestrator.config();
        for metric in metrics {
            let mut vcpu_summary = String::new();
            for vcpu in &metric.vcpus {
                let _ = write!(
                    &mut vcpu_summary,
                    "{}:{}:c{}:rq{}:q{}:oq{}:iq{}:y{};",
                    vcpu.vcpu_id,
                    vcpu_state_profile_label(vcpu.state),
                    vcpu.core_id.unwrap_or(usize::MAX),
                    vcpu.runqueue_depth,
                    vcpu.queue_delay_ns,
                    vcpu.queue_delay_ns_oldest,
                    vcpu.inactive_queue_delay_ns,
                    vcpu.yield_count
                );
            }

            let needs_cores = metric.needs_cores(
                config.queue_delay_grant_threshold_ns,
                config.queue_delay_signal,
            );
            let grant_pressure_ns = metric.grant_pressure_ns(config.queue_delay_signal);
            info!(
                target: "tpch_profile",
                kind = "HF_TPCH_ALLOC_PROFILE",
                tick,
                vm_id = metric.vm_id,
                priority = %metric.priority,
                startup_pending = metric.startup_pending,
                warming = metric.is_warming_up,
                guaranteed = metric.guaranteed_cores,
                active = metric.active_core_count,
                num_vcpus = metric.num_vcpus,
                rq = metric.total_runqueue_depth,
                avgq = metric.avg_queue_delay_ns,
                maxq = metric.max_queue_delay_ns,
                inactiveq = metric.max_inactive_queue_delay_ns,
                threshold_ns = config.queue_delay_grant_threshold_ns,
                queue_delay_signal = ?config.queue_delay_signal,
                grant_pressure_ns,
                needs_cores,
                runtime_source_mask = metric.runtime_congestion.source_mask,
                runtime_grant_ns = metric.runtime_congestion.max_grant_delay_ns,
                pending_grants = self.pending_grants.len(),
                yields = metric.total_yield_count,
                vcpus = %vcpu_summary,
                "HF_TPCH_ALLOC_PROFILE"
            );
        }
    }

    /// The main polling loop. Runs on the dataplane core until a Shutdown
    /// command is received.
    ///
    /// 1. Process control commands (non-blocking)
    /// 2. Read metrics from all VMs (volatile reads from shm)
    /// 3. Run orchestrator policy
    /// 4. Actuate decisions
    #[cfg(not(any(test, feature = "testing")))]
    pub fn run(&mut self) -> bool {
        self.run_loop()
    }

    /// Test version of `run()`, with the same teardown result.
    /// Exits when `stop_flag` is set.
    #[cfg(any(test, feature = "testing"))]
    pub fn run(&mut self) -> bool {
        self.run_loop()
    }

    fn record_startup_admission_checkpoint(&mut self, checkpoint: StartupAdmissionCheckpoint) {
        let mut tsc = 0;
        for vm in &mut self.vms {
            if vm.status != VmStatus::BootPending || !vm.startup_admission_profile_enabled() {
                continue;
            }
            if tsc == 0 {
                tsc = host_tsc_now_fence();
            }
            let trace = vm.startup_admission_trace_mut();
            match checkpoint {
                StartupAdmissionCheckpoint::FirstSlowPass => {
                    if trace.first_slow_pass_tsc == 0 {
                        trace.first_slow_pass_tsc = tsc;
                    }
                }
                StartupAdmissionCheckpoint::AfterPacketTimerDeadlineWakes => {
                    if trace.after_packet_timer_deadline_wakes_tsc == 0 {
                        trace.after_packet_timer_deadline_wakes_tsc = tsc;
                    }
                }
                StartupAdmissionCheckpoint::AfterCleanup => {
                    if trace.after_cleanup_tsc == 0 {
                        trace.after_cleanup_tsc = tsc;
                    }
                }
                StartupAdmissionCheckpoint::MetricsCollected => {
                    if trace.metrics_collected_tsc == 0 {
                        trace.metrics_collected_tsc = tsc;
                    }
                }
                StartupAdmissionCheckpoint::AfterRebuildPool => {
                    if trace.after_rebuild_pool_tsc == 0 {
                        trace.after_rebuild_pool_tsc = tsc;
                    }
                }
                StartupAdmissionCheckpoint::AfterFastRewake => {
                    if trace.after_fast_rewake_tsc == 0 {
                        trace.after_fast_rewake_tsc = tsc;
                    }
                }
                StartupAdmissionCheckpoint::BeforePlan => {
                    if trace.before_plan_tsc == 0 {
                        trace.before_plan_tsc = tsc;
                    }
                }
                StartupAdmissionCheckpoint::AfterPlan => {
                    if trace.after_plan_tsc == 0 {
                        trace.after_plan_tsc = tsc;
                    }
                }
            }
        }
    }

    fn run_loop(&mut self) -> bool {
        info!(
            dp_core = self.dp_core,
            ctrl_core = self.ctrl_core,
            kflux = self.kflux.is_some(),
            num_vm_cores = self.vm_cores.len(),
            poll_interval_us = self.orchestrator.config().poll_interval_us,
            slow_pass_cycles = self.slow_pass_cycles,
            gate_disabled = self.slow_pass_cycles == 0,
            "Dataplane loop started"
        );

        // Two-pass loop. The fast pass handles latency-critical wake delivery
        // and control-fd drainage every iteration. The slow pass batches metric
        // collection and policy decisions at the configured TSC cadence.
        //
        // The first iteration unconditionally fires the slow pass via the
        // `first_iter` short-circuit; this is independent of host uptime and
        // TSC magnitude. Subsequent iterations gate on
        // `cur_tsc.wrapping_sub(last_slow_pass_tsc) >= self.slow_pass_cycles`.
        // TSC wraparound is handled by `wrapping_sub`; the difference fits in
        // u64 over any realistic uptime.
        let mut last_slow_pass_tsc: u64 = 0;
        let mut first_iter = true;
        let gate_disabled = self.slow_pass_cycles == 0;

        loop {
            let timing_enabled = self.fast_pass_timing.enabled;
            let fast_pass_start = if timing_enabled { host_tsc_now() } else { 0 };
            let mut timing_cursor = fast_pass_start;
            macro_rules! mark_fast_pass_section {
                ($field:ident) => {
                    if timing_enabled {
                        let now = host_tsc_now();
                        self.fast_pass_timing.$field = self
                            .fast_pass_timing
                            .$field
                            .wrapping_add(now.wrapping_sub(timing_cursor));
                        timing_cursor = now;
                    }
                };
            }

            // ===== FAST PASS (every iter) =====
            // 1. Process control commands (non-blocking drain)
            self.process_control_commands();
            mark_fast_pass_section!(control_command_cycles);
            if self.shutdown_requested {
                if timing_enabled {
                    let now = host_tsc_now();
                    self.fast_pass_timing.total_cycles = self
                        .fast_pass_timing
                        .total_cycles
                        .wrapping_add(now.wrapping_sub(fast_pass_start));
                    self.fast_pass_timing.samples = self.fast_pass_timing.samples.wrapping_add(1);
                }
                break;
            }

            // 1b. Record packet wake requests. Admission is scheduler-owned:
            // these requests become normal VmMetrics pressure below instead of
            // grabbing a free core ahead of the allocator.
            self.update_packet_wake_activity();
            mark_fast_pass_section!(packet_wake_activity_cycles);
            #[cfg(feature = "dpdk-net")]
            {
                let dpdk_backend = &mut self.dpdk_backend;
                self.packet_service
                    .poll_once_with_external_tx(64, |frames| {
                        dpdk_backend
                            .as_mut()
                            .map_or(0, |dpdk| dpdk.tx_burst_refs(frames))
                    });
            }
            #[cfg(not(feature = "dpdk-net"))]
            self.packet_service.poll_once(64);
            mark_fast_pass_section!(packet_service_cycles);
            self.poll_packet_backend();
            mark_fast_pass_section!(packet_backend_cycles);
            self.packet_service.flush_inline_progress_publications();
            mark_fast_pass_section!(progress_publication_cycles);
            self.process_packet_service_progress_requests();
            mark_fast_pass_section!(progress_request_cycles);
            self.process_packet_service_wake_requests();
            mark_fast_pass_section!(packet_wake_request_cycles);
            self.process_packet_same_core_resume_events();
            mark_fast_pass_section!(same_core_resume_cycles);
            self.try_fast_rewake_pending_packet_io();
            mark_fast_pass_section!(fast_rewake_cycles);
            self.process_network_wake_events();
            mark_fast_pass_section!(network_wake_cycles);

            // Complete or roll back asynchronous kFlux grants. Deadline grain
            // is `KFLUX_ASYNC_GRANT_DEADLINE = 10 ms`, so fast-pass placement
            // is comfortable.
            self.poll_pending_grants();
            self.poll_runtime_transfers();
            mark_fast_pass_section!(kflux_grant_cycles);

            // Cold-start admission can bypass the slow policy pass only when it
            // is uncontended: one BootPending VM, no Running VMs, and a truly
            // free core. The kFlux path is safe here because cold boot does not
            // publish BootPending until the initial waiter is ready.
            self.try_admit_uncontended_boot_pending_vm();
            mark_fast_pass_section!(boot_admission_cycles);

            self.fast_pass_executions = self.fast_pass_executions.wrapping_add(1);

            // ===== SLOW PASS GATE =====
            let cur_tsc = host_tsc_now();
            let due = gate_disabled
                || first_iter
                || cur_tsc.wrapping_sub(last_slow_pass_tsc) >= self.slow_pass_cycles;
            if timing_enabled {
                let now = host_tsc_now();
                self.fast_pass_timing.slow_gate_cycles = self
                    .fast_pass_timing
                    .slow_gate_cycles
                    .wrapping_add(now.wrapping_sub(timing_cursor));
                self.fast_pass_timing.total_cycles = self
                    .fast_pass_timing
                    .total_cycles
                    .wrapping_add(now.wrapping_sub(fast_pass_start));
                self.fast_pass_timing.samples = self.fast_pass_timing.samples.wrapping_add(1);
            }
            if due {
                let slow_pass_start = if timing_enabled { host_tsc_now() } else { 0 };
                first_iter = false;
                last_slow_pass_tsc = cur_tsc;
                self.slow_pass_executions = self.slow_pass_executions.wrapping_add(1);
                self.record_startup_admission_checkpoint(StartupAdmissionCheckpoint::FirstSlowPass);

                // Packet timer deadline wakes use generation-tracked dedup in
                // `process_packet_timer_deadline_wakes`; guests are packet-I/O bound
                // with no sub-10µs deadline requirement, so slow-pass placement
                // is safe.
                self.process_packet_timer_deadline_wakes();
                self.record_startup_admission_checkpoint(
                    StartupAdmissionCheckpoint::AfterPacketTimerDeadlineWakes,
                );

                // Housekeeping that does not need every-iter cadence.
                self.cleanup_stopped_vms();
                self.record_startup_admission_checkpoint(StartupAdmissionCheckpoint::AfterCleanup);

                // Collect guest-published queue-delay and runtime metrics.
                let metrics = self.collect_metrics();
                self.record_startup_admission_checkpoint(
                    StartupAdmissionCheckpoint::MetricsCollected,
                );
                self.emit_allocation_snapshots_if_due(&metrics);
                self.emit_tpch_alloc_profile_if_due(&metrics);
                self.forward_packets_between_policy_stages();

                if !metrics.is_empty() && !self.policy_paused {
                    // The metrics-free Packet path above handles sparse-tenant
                    // fast rewake; this slow-pass path keeps metric-only
                    // parked-executor repair and counter coverage.
                    self.try_fast_rewake_packet_io(&metrics);
                    self.record_startup_admission_checkpoint(
                        StartupAdmissionCheckpoint::AfterFastRewake,
                    );

                    if self.can_skip_fixed_capacity_policy(&metrics) {
                        self.fixed_capacity_policy_skips =
                            self.fixed_capacity_policy_skips.wrapping_add(1);
                        self.record_startup_admission_checkpoint(
                            StartupAdmissionCheckpoint::AfterPlan,
                        );
                    } else {
                        // Rebuild the orchestrator's free-core pool from live
                        // VM state before policy. Zero-core stranded VMs
                        // compete inside plan_reallocations instead of
                        // bypassing LC congestion handling.
                        // Any core not pinned to an Active/Parking vCPU of a
                        // running VM is fair game for pool activation; this
                        // captures the post-voluntary-park transitions without
                        // needing explicit entry-site instrumentation.
                        self.rebuild_free_core_pool();
                        self.record_startup_admission_checkpoint(
                            StartupAdmissionCheckpoint::AfterRebuildPool,
                        );

                        // Priority 2: Normal reallocation policy. Thread the
                        // per-VM `reserved_cores` bitmaps through so the
                        // idle-distribution pass (`score_vm_for_core`)
                        // can bias free-pool cores back to the VMs that reserved
                        // them.
                        self.record_startup_admission_checkpoint(
                            StartupAdmissionCheckpoint::BeforePlan,
                        );
                        let reserved_by_vm: HashMap<usize, &FixedBitSet> = self
                            .vms
                            .iter()
                            .map(|vm| (vm.id, &vm.reserved_cores))
                            .collect();
                        // Placement constraints are threaded through the same
                        // policy pass as reservations.
                        let allowed_by_vm: HashMap<usize, &FixedBitSet> = self
                            .vms
                            .iter()
                            .filter_map(|vm| vm.allowed_cores.as_ref().map(|cores| (vm.id, cores)))
                            .collect();
                        let policy_timing_enabled = self.policy_timing.enabled;
                        let policy_sampled = self.policy_timing.sampled();
                        let policy_start = if policy_timing_enabled {
                            host_tsc_now_fence()
                        } else {
                            0
                        };
                        let decisions = self.orchestrator.plan_reallocations_with_constraints(
                            &metrics,
                            &reserved_by_vm,
                            &allowed_by_vm,
                        );
                        if policy_timing_enabled {
                            let end = if policy_sampled {
                                Some(host_tsc_now_fence())
                            } else {
                                None
                            };
                            self.policy_timing.record(policy_start, end);
                        }
                        self.policy_plan_executions = self.policy_plan_executions.wrapping_add(1);
                        self.policy_plan_decisions = self
                            .policy_plan_decisions
                            .wrapping_add(decisions.len() as u64);
                        self.record_startup_admission_checkpoint(
                            StartupAdmissionCheckpoint::AfterPlan,
                        );

                        for decision in &decisions {
                            self.forward_packets_between_policy_stages();
                            self.actuate(decision);
                        }
                    }
                }

                self.maybe_log_slow_pass_rate(cur_tsc);
                if timing_enabled {
                    let now = host_tsc_now();
                    self.fast_pass_timing.slow_pass_cycles = self
                        .fast_pass_timing
                        .slow_pass_cycles
                        .wrapping_add(now.wrapping_sub(slow_pass_start));
                    self.fast_pass_timing.slow_pass_samples =
                        self.fast_pass_timing.slow_pass_samples.wrapping_add(1);
                }
            }

            // Yield to avoid consuming 100% CPU when there are no VMs. This is
            // only an idle-CPU guard, independent of the slow-pass gate.
            if self.vms.is_empty() {
                std::thread::sleep(std::time::Duration::from_millis(1));
            }

            // Test-only: allow the loop to be stopped for clean teardown.
            // Zero overhead in production since this entire block is compiled out.
            #[cfg(any(test, feature = "testing"))]
            if self.stop_flag.load(std::sync::atomic::Ordering::Relaxed) {
                break;
            }
        }

        let shutdown_succeeded = self.shutdown_all_vms_for_teardown();
        if !shutdown_succeeded {
            // Dropping a VM joins its threads. Keep their memory and handles
            // alive when kernel command retirement cannot be established.
            error!("kFlux teardown failed; retaining VM resources until process exit");
            std::mem::forget(std::mem::take(&mut self.vms));
        }
        self.log_final_pass_summary();
        // The sink may batch harvest events, and a failed teardown exits the
        // process without dropping this dataplane.
        if let Some(sink) = self.harvest_sink.as_ref()
            && let Err(error) = sink.flush()
        {
            warn!(%error, "harvest-event sink flush failed");
        }
        shutdown_succeeded
    }

    /// Emit a rate-limited `debug!` line showing fast/slow pass execution
    /// counts and the effective slow-pass period. Called once per slow pass;
    /// rate-limited to ~1 emission per second of real time so the log stream
    /// stays usable during long eval runs. The first slow pass always logs
    /// (because `last_slow_pass_log_tsc` starts at 0), which confirms the
    /// configured cadence early in the run.
    fn maybe_log_slow_pass_rate(&mut self, cur_tsc: u64) {
        let one_second_cycles = self.host_tsc_khz.get().saturating_mul(1_000);
        if cur_tsc.wrapping_sub(self.last_slow_pass_log_tsc) < one_second_cycles {
            return;
        }
        self.last_slow_pass_log_tsc = cur_tsc;
        let fast = self.fast_pass_executions;
        let slow = self.slow_pass_executions;
        let fast_per_slow = fast.checked_div(slow).unwrap_or(0);
        debug!(
            fast_pass_executions = fast,
            slow_pass_executions = slow,
            fast_per_slow,
            slow_pass_cycles = self.slow_pass_cycles,
            gate_disabled = self.slow_pass_cycles == 0,
            "Dataplane loop pass rates"
        );
    }

    /// Final dataplane-shutdown summary. Emits total fast/slow pass counts so
    /// eval scripts can confirm the gate fired at the expected rate over the
    /// whole run.
    fn log_final_pass_summary(&self) {
        info!(
            fast_pass_executions = self.fast_pass_executions,
            slow_pass_executions = self.slow_pass_executions,
            slow_pass_cycles = self.slow_pass_cycles,
            poll_interval_us = self.orchestrator.config().poll_interval_us,
            gate_disabled = self.slow_pass_cycles == 0,
            "Dataplane loop terminated"
        );
    }

    #[cfg(feature = "dpdk-net")]
    fn poll_packet_backend(&mut self) {
        {
            let Some(dpdk) = self.dpdk_backend.as_mut() else {
                return;
            };
            let packet_service = &mut self.packet_service;
            dpdk.rx_burst_borrowed_with(|rx_frames| {
                if !rx_frames.is_empty() {
                    packet_service.enqueue_external_rx_batch(rx_frames.iter().copied());
                }
            });
        }

        // Keep this scheduler-friendly by default. Fluxion drains host-facing
        // Packet TX on the scheduler dataplane thread, so one NIC burst per
        // fast pass avoids burying core-allocation work behind NIC pressure.
        // The env knob remains available for bounded profiling.
        for _ in 0..self.packet_external_tx_drain_bursts_per_pass {
            self.packet_external_tx_scratch.clear();
            self.packet_service
                .drain_external_tx_into(DPDK_BURST, &mut self.packet_external_tx_scratch);
            if self.packet_external_tx_scratch.is_empty() {
                return;
            }
            let Some(dpdk) = self.dpdk_backend.as_mut() else {
                return;
            };
            let attempted = self.packet_external_tx_scratch.len();
            let consumed = dpdk.tx_burst(&self.packet_external_tx_scratch);
            if consumed < attempted {
                self.packet_service.requeue_external_tx_suffix_front(
                    &mut self.packet_external_tx_scratch,
                    consumed,
                );
                self.packet_service
                    .recycle_external_tx_drain(&mut self.packet_external_tx_scratch);
                break;
            }
            self.packet_service
                .recycle_external_tx_drain(&mut self.packet_external_tx_scratch);
            if attempted < DPDK_BURST {
                break;
            }
        }
        self.packet_external_tx_scratch.clear();
    }

    #[cfg(not(feature = "dpdk-net"))]
    fn poll_packet_backend(&mut self) {}

    /// Test-only accessor: run a read-only callback against a specific VM.
    /// Called on the dataplane thread via a channel-based introspection request.
    #[cfg(any(test, feature = "testing"))]
    #[doc(hidden)]
    pub fn with_vm<F, R>(&self, vm_id: VmId, f: F) -> Option<R>
    where
        F: FnOnce(&ManagedVm) -> R,
    {
        self.vms.iter().find(|vm| vm.id == vm_id).map(f)
    }

    /// Process pending control commands without blocking.
    fn process_control_commands(&mut self) {
        while let Ok(cmd) = self.cmd_rx.try_recv() {
            let response = self.handle_command(cmd.api_cmd);
            // Send response back to control thread (ignore error if receiver dropped)
            let _ = cmd.response_tx.send(response);
        }
    }

    /// Handle a single API command.
    #[doc(hidden)]
    pub fn handle_command(&mut self, cmd: ApiCommand) -> ApiResponse {
        self.warm_pool.collect_recycled();
        match cmd {
            ApiCommand::Create {
                name,
                uuid,
                labels,
                max_cores,
                memory_mb,
                priority,
                guaranteed_cores,
                spinning_vcpus,
                time_slice_us,
                allowed_cores,
                net,
            } => self.cmd_create_with_identity(
                name,
                uuid,
                labels,
                max_cores,
                memory_mb,
                priority,
                guaranteed_cores,
                spinning_vcpus,
                time_slice_us,
                allowed_cores,
                net,
            ),
            ApiCommand::Boot {
                vm,
                elf_path,
                attached_dirs,
                args,
                env,
            } => match self.resolve_vm(&vm) {
                Ok(vm_id) => self.cmd_boot(vm_id, &elf_path, attached_dirs, args, env),
                Err(response) => response,
            },
            ApiCommand::Destroy { vm } => match self.resolve_vm_or_stopped(&vm) {
                Ok(vm_id) => self.cmd_destroy(vm_id),
                Err(response) => response,
            },
            ApiCommand::List { labels } => self.cmd_list_filtered(&labels),
            ApiCommand::Metrics { vm } => match self.resolve_optional_vm(vm.as_ref()) {
                Ok(vm_id) => self.cmd_metrics(vm_id),
                Err(response) => response,
            },
            ApiCommand::Info => self.cmd_info(),
            // The control server answers this one itself.
            ApiCommand::CoreStats => self.monitor.reader().core_stats(),
            ApiCommand::Park { vm, vcpu_id } => match self.resolve_vm(&vm) {
                Ok(vm_id) => self.cmd_park(vm_id, vcpu_id),
                Err(response) => response,
            },
            ApiCommand::Deschedule { vm, vcpu_id } => match self.resolve_vm(&vm) {
                Ok(vm_id) => self.cmd_deschedule(vm_id, vcpu_id),
                Err(response) => response,
            },
            ApiCommand::Wake {
                vm,
                vcpu_id,
                core_id,
            } => match self.resolve_vm(&vm) {
                Ok(vm_id) => self.cmd_wake(vm_id, vcpu_id, core_id),
                Err(response) => response,
            },
            ApiCommand::Schedule {
                vm,
                vcpu_id,
                core_id,
            } => match self.resolve_vm(&vm) {
                Ok(vm_id) => self.cmd_schedule(vm_id, vcpu_id, core_id),
                Err(response) => response,
            },
            ApiCommand::SetCoreSet { vm, allowed_cores } => match self.resolve_vm(&vm) {
                Ok(vm_id) => self.cmd_set_core_set(vm_id, allowed_cores),
                Err(response) => response,
            },
            ApiCommand::CoreAllocCycle {
                vm,
                vcpu_id,
                core_id,
            } => match self.resolve_vm(&vm) {
                Ok(vm_id) => self.cmd_core_alloc_cycle(vm_id, vcpu_id, core_id),
                Err(response) => response,
            },
            ApiCommand::CoreTransfer {
                donor_vm,
                donor_vcpu,
                recipient_vm,
                recipient_vcpu,
                measure_guest_progress,
            } => {
                let donor_vm_id = match self.resolve_vm(&donor_vm) {
                    Ok(vm_id) => vm_id,
                    Err(response) => return response,
                };
                let recipient_vm_id = match self.resolve_vm(&recipient_vm) {
                    Ok(vm_id) => vm_id,
                    Err(response) => return response,
                };
                self.core_transfer_inner(
                    donor_vm_id,
                    donor_vcpu,
                    recipient_vm_id,
                    recipient_vcpu,
                    measure_guest_progress,
                )
            }
            ApiCommand::SetPolicyPaused { paused } => self.cmd_set_policy_paused(paused),
            ApiCommand::SerialOutput { vm } => match self.resolve_vm_or_stopped(&vm) {
                Ok(vm_id) => self.cmd_serial_output(vm_id),
                Err(response) => response,
            },
            ApiCommand::BenchMetrics { vm } => match self.resolve_vm_or_stopped(&vm) {
                Ok(vm_id) => self.cmd_bench_metrics(vm_id),
                Err(response) => response,
            },
            ApiCommand::Shutdown => self.cmd_shutdown(),
        }
    }

    /// Finds a VM for a command that also works when the VM has stopped.
    fn resolve_vm_or_stopped(&self, selector: &VmSelector) -> Result<VmId, ApiResponse> {
        let selected = |id: VmId, vm_uuid: Uuid, vm_name: &str| match selector {
            VmSelector::Id { id: wanted } => id == *wanted,
            VmSelector::Uuid { uuid } => vm_uuid == *uuid,
            VmSelector::Name { name } | VmSelector::LegacyName(name) => vm_name == name,
        };
        let vms = self.vms.iter().map(|vm| (vm.id, vm.uuid, &vm.name));
        let stopped = (self.stopped_vms.iter()).map(|vm| (vm.info.id, vm.info.uuid, &vm.info.name));
        vms.chain(stopped)
            .find(|&(id, uuid, name)| selected(id, uuid, name))
            .map(|(id, ..)| id)
            .ok_or_else(|| ApiResponse::error(format!("VM selector {selector:?} not found")))
    }

    fn resolve_vm(&self, selector: &VmSelector) -> Result<VmId, ApiResponse> {
        let vm_id = self.resolve_vm_or_stopped(selector)?;
        if self.stopped_vm(vm_id).is_some() {
            return Err(ApiResponse::error(format!("VM {vm_id} has stopped")));
        }
        Ok(vm_id)
    }

    fn stopped_vm(&self, vm_id: VmId) -> Option<&StoppedVm> {
        self.stopped_vms.iter().find(|vm| vm.info.id == vm_id)
    }

    fn resolve_optional_vm(
        &self,
        selector: Option<&VmSelector>,
    ) -> Result<Option<VmId>, ApiResponse> {
        selector
            .map(|selector| self.resolve_vm_or_stopped(selector))
            .transpose()
    }

    fn cmd_shutdown(&mut self) -> ApiResponse {
        self.shutdown_requested = true;
        ApiResponse::ok("shutdown requested")
    }

    fn cmd_set_policy_paused(&mut self, paused: bool) -> ApiResponse {
        self.policy_paused = paused;
        ApiResponse::ok_with_data(
            if paused {
                "policy paused"
            } else {
                "policy resumed"
            },
            serde_json::json!({ "policy_paused": self.policy_paused }),
        )
    }

    fn bitset_from_cores(cores: &[usize]) -> FixedBitSet {
        let capacity = cores
            .iter()
            .copied()
            .max()
            .map(|core| core + 1)
            .unwrap_or(0)
            .max(RESERVED_CORES_CAPACITY);
        let mut bits = FixedBitSet::with_capacity(capacity);
        for &core in cores {
            bits.grow_and_insert(core);
        }
        bits
    }

    fn core_bit_capacity_for_pool(cores: &[usize]) -> usize {
        cores
            .iter()
            .copied()
            .max()
            .map(|core| core + 1)
            .unwrap_or(0)
            .max(RESERVED_CORES_CAPACITY)
    }

    fn parse_allowed_cores_spec(
        &self,
        allowed_cores: Option<&str>,
    ) -> Result<Option<FixedBitSet>, String> {
        let Some(spec) = allowed_cores else {
            return Ok(None);
        };
        // Opt-in evaluation-only zero-service partition. Keep the normal strict
        // CPU-list parser unchanged, and use the existing off-set park path.
        if spec == "none"
            && std::env::var_os("HF_EXPERIMENT_EMPTY_CORE_SET").as_deref()
                == Some(std::ffi::OsStr::new("1"))
        {
            return Ok(Some(Self::bitset_from_cores(&[])));
        }
        let cores = parse_cpu_list_for_pool(spec, &self.vm_cores)
            .map_err(|error| format!("invalid allowed_cores '{spec}': {error}"))?;
        Ok(Some(Self::bitset_from_cores(&cores)))
    }

    fn candidate_cores_for_allowed(&self, allowed_cores: Option<&FixedBitSet>) -> Vec<usize> {
        Self::placement_cores_for_allowed(&self.vm_cores, allowed_cores)
    }

    fn startup_affinity_cores_for_vm(&self, vm_idx: usize) -> Vec<usize> {
        let eligible = self.candidate_cores_for_allowed(self.vms[vm_idx].allowed_cores.as_ref());
        let now = std::time::Instant::now();
        let free_cores: HashSet<usize> = eligible
            .iter()
            .copied()
            .filter(|core| {
                self.fast_rewake_core_available(vm_idx, *core, now)
                    && !self.packet_core_reserved_by_lease(*core, now)
            })
            .collect();

        Self::select_startup_affinity_cores(
            &eligible,
            &self.vms[vm_idx].reserved_cores,
            &free_cores,
        )
    }

    fn select_startup_affinity_cores(
        eligible_cores: &[usize],
        reserved_cores: &FixedBitSet,
        free_cores: &HashSet<usize>,
    ) -> Vec<usize> {
        let free_reserved: Vec<usize> = eligible_cores
            .iter()
            .copied()
            .filter(|core| {
                free_cores.contains(core)
                    && *core < reserved_cores.len()
                    && reserved_cores.contains(*core)
            })
            .collect();
        if !free_reserved.is_empty() {
            return free_reserved;
        }

        let free_eligible: Vec<usize> = eligible_cores
            .iter()
            .copied()
            .filter(|core| free_cores.contains(core))
            .collect();
        if !free_eligible.is_empty() {
            return free_eligible;
        }

        eligible_cores.to_vec()
    }

    fn placement_cores_for_allowed(
        vm_cores: &[usize],
        allowed_cores: Option<&FixedBitSet>,
    ) -> Vec<usize> {
        vm_cores
            .iter()
            .copied()
            .filter(|core| {
                allowed_cores
                    .map(|allowed| *core < allowed.len() && allowed.contains(*core))
                    .unwrap_or(true)
            })
            .collect()
    }

    fn effective_max_cores_for(
        &self,
        num_vcpus: usize,
        allowed_cores: Option<&FixedBitSet>,
    ) -> usize {
        let placement_cap = allowed_cores
            .map(|allowed| allowed.count_ones(..))
            .unwrap_or(self.vm_cores.len());
        num_vcpus.min(self.vm_cores.len()).min(placement_cap)
    }

    fn core_set_warnings(
        num_vcpus: usize,
        spinning_vcpus: usize,
        allowed_cores: Option<&FixedBitSet>,
        effective_max_cores: usize,
    ) -> Vec<String> {
        let mut warnings = Vec::new();
        if let Some(allowed) = allowed_cores {
            let allowed_count = allowed.count_ones(..);
            if allowed_count < num_vcpus {
                warnings.push(format!(
                    "allowed_cores contains {allowed_count} cores, so this VM can have at most \
                     {effective_max_cores} active vCPUs while max_cores is {num_vcpus}"
                ));
            }
        }
        if spinning_vcpus > effective_max_cores {
            warnings.push(format!(
                "spinning_vcpus ({spinning_vcpus}) exceeds effective_max_cores \
                 ({effective_max_cores}); the guest spin floor may exceed host-placeable capacity"
            ));
        }
        warnings
    }

    fn allowed_core_list(allowed_cores: Option<&FixedBitSet>) -> Option<Vec<usize>> {
        allowed_cores.map(|allowed| allowed.ones().collect())
    }

    fn validate_vm_name(name: &str) -> Result<(), String> {
        if name.is_empty() {
            return Err("VM name must not be empty".to_string());
        }
        if name.len() > 64 {
            return Err("VM name must be at most 64 bytes".to_string());
        }
        if !name.is_ascii() {
            return Err("VM name must contain only ASCII characters".to_string());
        }
        if name.bytes().all(|byte| byte.is_ascii_digit()) {
            return Err("VM name must not be purely numeric".to_string());
        }

        let mut bytes = name.bytes();
        let first = bytes.next().expect("nonempty name checked above");
        if !first.is_ascii_alphanumeric() {
            return Err("VM name must start with an ASCII letter or digit".to_string());
        }
        if !bytes.all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_' | b'.')) {
            return Err(
                "VM name may contain only ASCII letters, digits, '-', '_', and '.'".to_string(),
            );
        }

        Ok(())
    }

    fn validate_vm_labels(labels: &BTreeMap<String, String>) -> Result<(), String> {
        if labels.len() > 64 {
            return Err("a VM may have at most 64 labels".to_string());
        }
        for (key, value) in labels {
            if key.is_empty() || key.len() > 64 {
                return Err("VM label keys must contain 1-64 bytes".to_string());
            }
            if !key.is_ascii()
                || !key
                    .bytes()
                    .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_' | b'.'))
            {
                return Err(format!(
                    "VM label key '{key}' may contain only ASCII letters, digits, '-', '_', and '.'"
                ));
            }
            if value.len() > 256 || value.chars().any(char::is_control) {
                return Err(format!(
                    "VM label value for '{key}' must be at most 256 bytes and contain no control characters"
                ));
            }
        }
        Ok(())
    }

    #[doc(hidden)]
    pub fn cmd_create(
        &mut self,
        name: String,
        num_vcpus: usize,
        memory_mb: usize,
        priority: VmPriorityClass,
        guaranteed_cores: usize,
        spinning_vcpus: usize,
        allowed_cores: Option<String>,
        net: Option<hyperflux_vmm::VmNetConfig>,
    ) -> ApiResponse {
        self.cmd_create_with_identity(
            Some(name),
            None,
            BTreeMap::new(),
            num_vcpus,
            memory_mb,
            priority,
            guaranteed_cores,
            spinning_vcpus,
            None,
            allowed_cores,
            net,
        )
    }

    #[allow(clippy::too_many_arguments)]
    fn cmd_create_with_identity(
        &mut self,
        name: Option<String>,
        requested_uuid: Option<Uuid>,
        labels: BTreeMap<String, String>,
        num_vcpus: usize,
        memory_mb: usize,
        priority: VmPriorityClass,
        guaranteed_cores: usize,
        spinning_vcpus: usize,
        time_slice_us: Option<u64>,
        allowed_cores: Option<String>,
        net: Option<hyperflux_vmm::VmNetConfig>,
    ) -> ApiResponse {
        let vm_id = self.next_vm_id;
        let vm_uuid = requested_uuid.unwrap_or_else(Uuid::new_v4);
        if vm_uuid.is_nil() {
            return ApiResponse::error("VM UUID must not be nil");
        }
        let uuid_is_taken = self.vms.iter().any(|vm| vm.uuid == vm_uuid)
            || self.stopped_vms.iter().any(|vm| vm.info.uuid == vm_uuid);
        if uuid_is_taken {
            return ApiResponse::error(format!("VM UUID '{vm_uuid}' already exists"));
        }
        let name_is_taken = |name: &str| {
            self.vms.iter().any(|vm| vm.name == name)
                || self.stopped_vms.iter().any(|vm| vm.info.name == name)
        };
        let name = name.unwrap_or_else(|| {
            let base = format!("vm-{vm_id}");
            if name_is_taken(&base) {
                format!("{base}-{}", vm_uuid.simple())
            } else {
                base
            }
        });
        if let Err(message) = Self::validate_vm_name(&name) {
            return ApiResponse::error(message);
        }
        if name_is_taken(&name) {
            return ApiResponse::error(format!("VM name '{name}' already exists"));
        }
        if let Err(message) = Self::validate_vm_labels(&labels) {
            return ApiResponse::error(message);
        }

        if num_vcpus > self.max_vcpus_per_vm {
            return ApiResponse::error(format!(
                "Requested {num_vcpus} vCPUs exceeds maximum of {} \
                 (min of {} managed cores, {} FluxOS-supported vCPU limit)",
                self.max_vcpus_per_vm,
                self.vm_cores.len(),
                MAX_SUPPORTED_VCPUS,
            ));
        }

        let allowed_cores = match self.parse_allowed_cores_spec(allowed_cores.as_deref()) {
            Ok(allowed_cores) => allowed_cores,
            Err(message) => return ApiResponse::error(message),
        };
        let effective_max_cores = self.effective_max_cores_for(num_vcpus, allowed_cores.as_ref());
        if guaranteed_cores > effective_max_cores {
            return ApiResponse::error(format!(
                "guaranteed_cores ({guaranteed_cores}) exceeds effective_max_cores \
                 ({effective_max_cores}) under the requested core-set constraint"
            ));
        }
        let warnings = Self::core_set_warnings(
            num_vcpus,
            spinning_vcpus,
            allowed_cores.as_ref(),
            effective_max_cores,
        );

        let scheduling = match Self::normalize_scheduling_config(num_vcpus, guaranteed_cores) {
            Ok(scheduling) => scheduling,
            Err(message) => return ApiResponse::error(message),
        };
        if let Err(message) = Self::validate_spinning_vcpus(num_vcpus, spinning_vcpus) {
            return ApiResponse::error(message);
        }
        let time_slice = match Self::time_slice(priority, time_slice_us) {
            Ok(time_slice) => time_slice,
            Err(message) => return ApiResponse::error(message),
        };
        let net = net.unwrap_or_default();
        if let Err(message) = self.validate_net_identity(&net) {
            return ApiResponse::error(message);
        }

        let config = hyperflux_vmm::vm::VmConfig {
            num_vcpus,
            memory_size: (memory_mb as u64) * 1024 * 1024,
            host_tsc: HostTscSource::Fixed(self.host_tsc_khz),
            net,
            spinning_vcpus,
            ..hyperflux_vmm::vm::VmConfig::default()
        };
        let create_started_tsc = host_tsc_now_fence();

        // Reserve `guaranteed_cores` physical cores from the
        // orchestrator-global `ias_reserved_cores` bitmap before touching
        // any VM-construction machinery. Reservation happens up-front; an
        // allocation failure aborts attach with no side effects. On VM
        // construction failure we release these back to the pool (see the
        // error branches below).
        let reservation_candidates = self.candidate_cores_for_allowed(allowed_cores.as_ref());
        let reserved_cores = match self
            .orchestrator
            .acquire_reserved_cores(scheduling.guaranteed_cores, &reservation_candidates)
        {
            Ok(bits) => bits,
            Err(e) => {
                error!(error = %e, guaranteed_cores = scheduling.guaranteed_cores,
                       "Failed to reserve cores for new VM");
                return ApiResponse::error(format!("Failed to create VM: {e}"));
            }
        };
        let create_after_reserve_tsc = host_tsc_now_fence();
        let allowed_core_list = Self::allowed_core_list(allowed_cores.as_ref());

        if let Some(shell) = self.warm_pool.acquire(config.memory_size, config.num_vcpus) {
            let warm_watermark_bytes = shell.warm_watermark;
            let warm_pool_hit_tier = if warm_watermark_bytes >= config.memory_size {
                WarmPoolHitTier::Tier1ExactOrOver
            } else {
                WarmPoolHitTier::Tier2Partial
            };
            match ManagedVm::from_warm_shell_named(
                vm_id,
                name.clone(),
                shell,
                config.clone(),
                priority,
                scheduling,
            ) {
                Ok(mut vm) => {
                    vm.uuid = vm_uuid;
                    vm.labels = labels.clone();
                    let create_finished_tsc = host_tsc_now_fence();
                    vm.record_startup_create_timestamps(
                        create_started_tsc,
                        create_after_reserve_tsc,
                        create_finished_tsc,
                        StartupMode::Warm,
                        warm_pool_hit_tier,
                        warm_watermark_bytes,
                    );
                    // Publish the acquired reservation onto
                    // the ManagedVm. Clone so the cold fallback can reuse
                    // the same bits if this branch ever does not execute
                    // (it always does on Ok, but `reserved_cores` is still
                    // live for symmetry with the warm-error fall-through).
                    vm.reserved_cores = reserved_cores.clone();
                    vm.allowed_cores = allowed_cores.clone();
                    vm.time_slice = time_slice;
                    vm.set_packet_same_core_resume_tx(Some(
                        self.packet_same_core_resume_tx.clone(),
                    ));
                    self.monitor.vm_created(vm.monitored());
                    self.vms.push(vm);
                    self.next_vm_id += 1;
                    info!(
                        vm_id,
                        vm_uuid = %vm_uuid,
                        vm_name = %name,
                        num_vcpus,
                        memory_mb,
                        priority = ?priority,
                        guaranteed_cores = scheduling.guaranteed_cores,
                        spinning_vcpus,
                        warm = true,
                        "VM created from warm pool"
                    );
                    return ApiResponse::ok_with_data(
                        format!("VM '{name}' created (warm)"),
                        serde_json::json!({
                            "name": name,
                            "vm_id": vm_id,
                            "uuid": vm_uuid,
                            "labels": labels,
                            "max_cores": num_vcpus,
                            "num_vcpus": num_vcpus,
                            "guaranteed_cores": scheduling.guaranteed_cores,
                            "spinning_vcpus": spinning_vcpus,
                            "effective_max_cores": effective_max_cores,
                            "allowed_cores": allowed_core_list,
                            "warnings": warnings,
                            "warm": true,
                        }),
                    );
                }
                Err(e) => {
                    warn!(error = %e, "Warm shell reset failed, falling back to cold create");
                    // Fall through to cold path
                }
            }
        }

        match ManagedVm::new_named_with_priority_and_scheduling(
            vm_id,
            name.clone(),
            config,
            priority,
            scheduling,
        ) {
            Ok(mut vm) => {
                vm.uuid = vm_uuid;
                vm.labels = labels.clone();
                let create_finished_tsc = host_tsc_now_fence();
                vm.record_startup_create_timestamps(
                    create_started_tsc,
                    create_after_reserve_tsc,
                    create_finished_tsc,
                    StartupMode::Cold,
                    WarmPoolHitTier::None,
                    0,
                );
                // Publish the reservation. This is the only
                // consumer on the cold path; the warm branch above already
                // handled its own clone+assign.
                vm.reserved_cores = reserved_cores;
                vm.allowed_cores = allowed_cores;
                vm.time_slice = time_slice;
                vm.set_packet_same_core_resume_tx(Some(self.packet_same_core_resume_tx.clone()));
                self.monitor.vm_created(vm.monitored());
                self.vms.push(vm);
                self.next_vm_id += 1;
                info!(
                    vm_id,
                    vm_uuid = %vm_uuid,
                    vm_name = %name,
                    num_vcpus,
                    memory_mb,
                    priority = ?priority,
                    guaranteed_cores = scheduling.guaranteed_cores,
                    spinning_vcpus,
                    "VM created"
                );
                ApiResponse::ok_with_data(
                    format!("VM '{name}' created"),
                    serde_json::json!({
                        "name": name,
                        "vm_id": vm_id,
                        "uuid": vm_uuid,
                        "labels": labels,
                        "max_cores": num_vcpus,
                        "num_vcpus": num_vcpus,
                        "guaranteed_cores": scheduling.guaranteed_cores,
                        "spinning_vcpus": spinning_vcpus,
                        "effective_max_cores": effective_max_cores,
                        "allowed_cores": allowed_core_list,
                        "warnings": warnings,
                    }),
                )
            }
            Err(e) => {
                // Cold construction failed after the reservation was taken;
                // roll it back so the next attach can use these cores.
                self.orchestrator.release_reserved_cores(&reserved_cores);
                error!(error = %e, "Failed to create VM");
                ApiResponse::error(format!("Failed to create VM: {e}"))
            }
        }
    }

    #[doc(hidden)]
    pub fn cmd_set_core_set(&mut self, vm_id: VmId, allowed_cores: Option<String>) -> ApiResponse {
        let vm_idx = match self.vms.iter().position(|vm| vm.id == vm_id) {
            Some(idx) => idx,
            None => return ApiResponse::error(format!("VM {vm_id} not found")),
        };

        if self.vms[vm_idx].status == VmStatus::Faulted {
            return ApiResponse::error(format!("VM {vm_id} is faulted; destroy it before reuse"));
        }

        let new_allowed = match self.parse_allowed_cores_spec(allowed_cores.as_deref()) {
            Ok(allowed_cores) => allowed_cores,
            Err(message) => return ApiResponse::error(message),
        };
        let num_vcpus = self.vms[vm_idx].config.num_vcpus;
        let spinning_vcpus = self.vms[vm_idx].config.spinning_vcpus;
        let guaranteed_cores = self.vms[vm_idx].scheduling().guaranteed_cores;
        let effective_max_cores = self.effective_max_cores_for(num_vcpus, new_allowed.as_ref());
        if guaranteed_cores > effective_max_cores {
            return ApiResponse::error(format!(
                "guaranteed_cores ({guaranteed_cores}) exceeds effective_max_cores \
                 ({effective_max_cores}) under the requested core-set constraint"
            ));
        }

        let reservation_candidates = self.candidate_cores_for_allowed(new_allowed.as_ref());
        let old_reserved = self.vms[vm_idx].reserved_cores.clone();
        let new_reserved = match self.orchestrator.replace_reserved_cores(
            &old_reserved,
            guaranteed_cores,
            &reservation_candidates,
        ) {
            Ok(bits) => bits,
            Err(e) => {
                error!(
                    vm_id,
                    error = %e,
                    guaranteed_cores,
                    "Failed to replace reserved cores for VM core-set update"
                );
                return ApiResponse::error(format!("Failed to update VM {vm_id} core set: {e}"));
            }
        };

        let allowed_core_list = Self::allowed_core_list(new_allowed.as_ref());
        let mut warnings = Self::core_set_warnings(
            num_vcpus,
            spinning_vcpus,
            new_allowed.as_ref(),
            effective_max_cores,
        );

        self.vms[vm_idx].reserved_cores = new_reserved;
        self.vms[vm_idx].allowed_cores = new_allowed;
        let (parked_disallowed_vcpus, rehomed_vcpus) =
            self.converge_vm_to_allowed_core_set(vm_idx, &mut warnings);

        ApiResponse::ok_with_data(
            format!("Updated VM {vm_id} core set"),
            serde_json::json!({
                "vm_id": vm_id,
                "allowed_cores": allowed_core_list,
                "effective_max_cores": effective_max_cores,
                "parked_disallowed_vcpus": parked_disallowed_vcpus,
                "rehomed_vcpus": rehomed_vcpus,
                "warnings": warnings,
            }),
        )
    }

    fn converge_vm_to_allowed_core_set(
        &mut self,
        vm_idx: usize,
        warnings: &mut Vec<String>,
    ) -> (usize, usize) {
        let vm_id = self.vms[vm_idx].id;
        let mut active_off_set = Vec::new();
        for vcpu_id in 0..self.vms[vm_idx].control.num_vcpus() {
            match self.vms[vm_idx].control.vcpu_state(vcpu_id) {
                VcpuState::Active(core_id) if !self.vms[vm_idx].allows_core(core_id) => {
                    active_off_set.push((vcpu_id, core_id));
                }
                VcpuState::Activating(core_id) | VcpuState::Parking(core_id)
                    if !self.vms[vm_idx].allows_core(core_id) =>
                {
                    warnings.push(format!(
                        "VM {vm_id} vCPU {vcpu_id} is in a transitional state on disallowed \
                         core {core_id}; it will converge on the next scheduler boundary"
                    ));
                }
                _ => {}
            }
        }

        let mut parked = Vec::new();
        for (vcpu_id, core_id) in active_off_set {
            if self.release_core_and_wait(vm_idx, vcpu_id, core_id) {
                self.wait_until_wakeable(vm_idx, vcpu_id);
                parked.push(vcpu_id);
            } else {
                warnings.push(format!(
                    "timed out parking VM {vm_id} vCPU {vcpu_id} off disallowed core {core_id}"
                ));
            }
        }

        self.rebuild_free_core_pool();
        let parked_count = parked.len();
        let mut rehomed = 0usize;
        for vcpu_id in parked {
            if self.vms[vm_idx].control.vcpu_state(vcpu_id) == VcpuState::Detached {
                warnings.push(format!(
                    "VM {vm_id} vCPU {vcpu_id} left its disallowed core while it waits on the \
                     host; it gets an allowed core afterwards"
                ));
                continue;
            }
            let Some(core_id) = self.find_free_core_for_vm(vm_idx) else {
                warnings.push(format!(
                    "VM {vm_id} vCPU {vcpu_id} was parked because no free allowed core is \
                     currently available"
                ));
                continue;
            };
            if self.wake_vcpu(vm_idx, vcpu_id, core_id) {
                self.orchestrator.record_allocation(vm_id, vcpu_id, core_id);
                rehomed += 1;
            } else {
                warnings.push(format!(
                    "failed to rehome VM {vm_id} vCPU {vcpu_id} onto allowed core {core_id}"
                ));
            }
        }
        self.rebuild_free_core_pool();
        (parked_count, rehomed)
    }

    fn normalize_scheduling_config(
        num_vcpus: usize,
        guaranteed_cores: usize,
    ) -> Result<VmSchedulingConfig, String> {
        if num_vcpus == 0 {
            return Err("VM must have at least one vCPU".to_string());
        }

        Ok(VmSchedulingConfig { guaranteed_cores })
    }

    /// `None` means that the host never interrupts the threads of the VM for each other.
    fn time_slice(
        priority: VmPriorityClass,
        time_slice_us: Option<u64>,
    ) -> Result<Option<std::time::Duration>, String> {
        match time_slice_us {
            None => Ok(Some(priority.default_time_slice())),
            Some(0) => Ok(None),
            Some(us) if us < MIN_TIME_SLICE_US => Err(format!(
                "time_slice_us ({us}) must be 0, which turns time slices off, or at least \
                 {MIN_TIME_SLICE_US}"
            )),
            Some(us) => Ok(Some(std::time::Duration::from_micros(us))),
        }
    }

    fn validate_spinning_vcpus(num_vcpus: usize, spinning_vcpus: usize) -> Result<(), String> {
        if spinning_vcpus > num_vcpus {
            return Err(format!(
                "spinning_vcpus ({spinning_vcpus}) exceeds max_cores ({num_vcpus})"
            ));
        }
        Ok(())
    }

    fn validate_net_identity(&self, net: &hyperflux_vmm::VmNetConfig) -> Result<(), String> {
        net.validate().map_err(|e| e.to_string())?;
        if net.mode != hyperflux_vmm::VmNetMode::Packet {
            return Ok(());
        }

        #[cfg(feature = "dpdk-net")]
        if let Some(dpdk) = self.dpdk_backend.as_ref() {
            validate_packet_mtu_for_dpdk(net, dpdk.max_mtu())?;
        }

        for vm in &self.vms {
            let existing = &vm.config.net;
            if existing.mode != hyperflux_vmm::VmNetMode::Packet {
                continue;
            }
            if existing.ipv4 == net.ipv4 {
                return Err(format!(
                    "packet IPv4 address {} is already assigned to VM {}",
                    format_ipv4(net.ipv4),
                    vm.id
                ));
            }
            if existing.mac == net.mac {
                return Err(format!(
                    "packet MAC address {} is already assigned to VM {}",
                    format_mac(net.mac),
                    vm.id
                ));
            }
        }
        Ok(())
    }

    #[doc(hidden)]
    pub fn cmd_boot(
        &mut self,
        vm_id: VmId,
        elf_path: &str,
        attached_dirs: Vec<hyperflux_vmm::AttachedDirSpec>,
        args: Vec<String>,
        env: Vec<(String, String)>,
    ) -> ApiResponse {
        let vm_idx = match self.vms.iter().position(|vm| vm.id == vm_id) {
            Some(idx) => idx,
            None => return ApiResponse::error(format!("VM {vm_id} not found")),
        };

        if self.vms[vm_idx].status != VmStatus::Created {
            return ApiResponse::error(format!(
                "VM {vm_id} is already {:?}, cannot boot",
                self.vms[vm_idx].status
            ));
        }

        // Warn if the VM has more vCPUs than available cores
        if self.vms[vm_idx].config.num_vcpus > self.vm_cores.len() {
            warn!(
                vm_id,
                vcpus = self.vms[vm_idx].config.num_vcpus,
                available_cores = self.vm_cores.len(),
                "VM has more vCPUs than available VM cores — scheduling may not be optimal"
            );
        }

        let path = std::path::Path::new(elf_path);
        if !path.exists() {
            return ApiResponse::error(format!("ELF file not found: {}", path.display()));
        }

        // Thread Boot-supplied attached_dirs into the VM before any vCPU
        // thread starts. Empty boots skip the rebuild.
        if !attached_dirs.is_empty()
            && let Err(e) = self.vms[vm_idx].vm.set_attached_dirs(attached_dirs)
        {
            return ApiResponse::error(format!(
                "Failed to apply attached_dirs for VM {vm_id}: {e}"
            ));
        }
        if (!args.is_empty() || !env.is_empty())
            && let Err(e) = self.vms[vm_idx].set_boot_config(args, env)
        {
            return ApiResponse::error(format!("Failed to apply boot config for VM {vm_id}: {e}"));
        }

        let scheduling = self.vms[vm_idx].scheduling();
        info!(
            vm_id,
            guaranteed = scheduling.guaranteed_cores,
            reserved_bits = self.vms[vm_idx].reserved_cores.count_ones(..),
            "Booting VM with scheduler-owned admission"
        );
        let startup_affinity_cores = self.startup_affinity_cores_for_vm(vm_idx);

        // Boot with zero active cores. vCPU threads are armed, but first guest
        // execution is admitted later by the normal scheduler via wake_vcpu().
        let kflux = self.kflux.clone();
        let vcpu_spawner = &self.vcpu_spawner;
        if let Err(e) = self.vms[vm_idx].boot_with_startup_affinity_and_spawner(
            path,
            kflux,
            &startup_affinity_cores,
            vcpu_spawner,
        ) {
            error!(vm_id, error = %e, "Failed to boot VM");
            return ApiResponse::error(format!("Failed to boot VM {vm_id}: {e}"));
        }

        self.register_vm_network(vm_idx);

        ApiResponse::ok_with_data(
            format!("VM {vm_id} boot armed"),
            serde_json::json!({
                "vm_id": vm_id,
                "uuid": self.vms[vm_idx].uuid,
                "name": self.vms[vm_idx].name,
                "guaranteed_cores": scheduling.guaranteed_cores,
                "status": self.vms[vm_idx].status,
            }),
        )
    }

    /// Find up to `count` free cores from the managed VM core pool.
    #[doc(hidden)]
    pub fn find_n_free_cores(&mut self, count: usize) -> Vec<usize> {
        self.prune_kflux_core_backoff();
        let now = std::time::Instant::now();
        let reserved = self.pending_grant_cores();
        let assigned: HashSet<usize> = self
            .vms
            .iter()
            .filter(|vm| vm.retains_assigned_cores())
            .flat_map(|vm| {
                (0..vm.control.num_vcpus())
                    .filter_map(|i| vm.control.core_assignment(i))
                    .collect::<Vec<_>>()
            })
            .collect();

        let cores = self.vm_cores.clone();
        cores
            .into_iter()
            .filter(|c| {
                let assignable = !assigned.contains(c) && !reserved.contains(c);
                if assignable && self.core_in_kflux_backoff_at(*c, now) {
                    self.kflux_core_backoff_blocks =
                        self.kflux_core_backoff_blocks.saturating_add(1);
                    return false;
                }
                assignable
            })
            .take(count)
            .collect()
    }

    /// Return the lowest-indexed vCPU on this VM that is currently eligible
    /// to be woken — either `Dormant` or in the explicit-wake state.
    ///
    /// Used by scheduler-owned admission paths to find a quiescent vCPU to
    /// activate for pending guest work.
    fn next_inactive_vcpu(&self, vm_idx: usize) -> Option<usize> {
        // A stopped vCPU goes first: no other vCPU can finish its frozen thread.
        (0..self.vms[vm_idx].config.num_vcpus)
            .filter(|&vcpu_id| self.vcpu_wakeable_now(vm_idx, vcpu_id))
            .min_by_key(|&vcpu_id| {
                self.vms[vm_idx].control.vcpu_state(vcpu_id) != VcpuState::Stopped
            })
    }

    fn vcpu_has_wakeable_state(&self, vm_idx: usize, vcpu_id: usize) -> bool {
        let control = &self.vms[vm_idx].control;
        control.vcpu_state(vcpu_id) == VcpuState::Dormant || control.needs_explicit_wake(vcpu_id)
    }

    fn vcpu_wakeable_now(&self, vm_idx: usize, vcpu_id: usize) -> bool {
        if !self.vcpu_has_wakeable_state(vm_idx, vcpu_id) {
            return false;
        }
        if self.uses_kflux_path() {
            return self.vms[vm_idx].kflux_waiter_ready(vcpu_id);
        }
        true
    }

    fn preferred_or_next_inactive_vcpu(
        &self,
        vm_idx: usize,
        preferred_vcpu: Option<usize>,
    ) -> Option<usize> {
        if let Some(vcpu_id) = preferred_vcpu
            && vcpu_id < self.vms[vm_idx].config.num_vcpus
            && self.vcpu_wakeable_now(vm_idx, vcpu_id)
        {
            return Some(vcpu_id);
        }
        self.next_inactive_vcpu(vm_idx)
    }

    #[doc(hidden)]
    pub fn try_admit_uncontended_boot_pending_vm(&mut self) -> bool {
        if self.policy_paused || self.vms.iter().any(|vm| vm.status == VmStatus::Running) {
            return false;
        }

        let mut boot_pending_idx = None;
        for (idx, vm) in self.vms.iter().enumerate() {
            if vm.status != VmStatus::BootPending {
                continue;
            }
            if boot_pending_idx.replace(idx).is_some() {
                return false;
            }
        }
        let Some(vm_idx) = boot_pending_idx else {
            return false;
        };

        let preferred_vcpu = self.vms[vm_idx].cold_start_admission_vcpu();
        let Some(vcpu_id) = self.preferred_or_next_inactive_vcpu(vm_idx, preferred_vcpu) else {
            return false;
        };
        let Some(core_id) = self.find_free_core_for_vm(vm_idx) else {
            return false;
        };

        if !self.wake_vcpu(vm_idx, vcpu_id, core_id) {
            return false;
        }

        let vm_id = self.vms[vm_idx].id;
        self.orchestrator.record_allocation(vm_id, vcpu_id, core_id);
        self.clear_pending_network_wakes_for_vm(vm_id);
        if vcpu_id < 64 {
            self.clear_packet_lane_residency(vm_id, vcpu_id);
        }
        debug!(
            vm_id,
            vcpu_id, core_id, "uncontended cold-start fast admission complete"
        );
        true
    }

    fn preferred_packet_progress_lane(&self, vm_idx: usize) -> Option<usize> {
        (0..self.vms[vm_idx].config.num_vcpus.min(64))
            .find(|&vcpu_id| {
                matches!(
                    self.vms[vm_idx].control.vcpu_state(vcpu_id),
                    VcpuState::Active(_) | VcpuState::Activating(_) | VcpuState::Parking(_)
                )
            })
            .or_else(|| {
                self.next_inactive_vcpu(vm_idx)
                    .filter(|vcpu_id| *vcpu_id < 64)
            })
    }

    fn packet_residency_window(&self) -> std::time::Duration {
        if self.packet_residency_enabled {
            self.packet_residency_hold
        } else {
            std::time::Duration::from_micros(PACKET_FAST_REWAKE_WINDOW_US)
        }
    }

    fn vm_allows_packet_core_lease(&self, vm_id: VmId) -> bool {
        self.vms.iter().any(|vm| {
            vm.id == vm_id
                && vm.priority.is_lc()
                && vm.config.net.mode == hyperflux_vmm::VmNetMode::Packet
        })
    }

    fn extend_packet_core_lease_from_recent_yield(
        &mut self,
        vm_id: VmId,
        lane: usize,
        expires_at: std::time::Instant,
    ) {
        if !self.packet_residency_enabled || !self.vm_allows_packet_core_lease(vm_id) {
            return;
        }
        let key = (vm_id, lane);
        let Some(recent) = self.recent_yields.get(&key).copied() else {
            return;
        };
        let lease = PacketCoreLease {
            vcpu_id: recent.vcpu_id,
            core_id: recent.core_id,
            expires_at,
        };
        self.packet_core_leases.insert(key, lease);
        self.runtime_congestion_stats.packet_core_lease_extensions = self
            .runtime_congestion_stats
            .packet_core_lease_extensions
            .saturating_add(1);
        self.runtime_congestion_stats.packet_core_lease_active =
            self.packet_core_leases.len() as u64;
    }

    fn packet_lane_recall_deadline(
        &self,
        vm_id: VmId,
        lane: usize,
        now: std::time::Instant,
    ) -> Option<std::time::Instant> {
        let lane_deadline = self
            .packet_lane_leases
            .get(&(vm_id, lane))
            .copied()
            .filter(|expires_at| *expires_at > now);
        let pending_deadline = (self
            .pending_network_wakes
            .contains_key(&(vm_id, Some(lane)))
            || self.pending_network_wakes.contains_key(&(vm_id, None)))
        .then_some(now + self.packet_residency_hold);

        match (lane_deadline, pending_deadline) {
            (Some(a), Some(b)) => Some(a.max(b)),
            (Some(a), None) => Some(a),
            (None, Some(b)) => Some(b),
            (None, None) => None,
        }
    }

    fn refresh_packet_core_lease_for_yield(
        &mut self,
        vm_id: VmId,
        lane: usize,
        now: std::time::Instant,
    ) {
        let Some(expires_at) = self.packet_lane_recall_deadline(vm_id, lane, now) else {
            return;
        };
        self.extend_packet_core_lease_from_recent_yield(vm_id, lane, expires_at);
    }

    fn extend_packet_lane_lease(&mut self, vm_id: VmId, lane: Option<usize>) {
        if !self.packet_residency_enabled {
            return;
        }
        let Some(lane) = lane.filter(|lane| *lane < 64) else {
            return;
        };
        let expires_at = std::time::Instant::now() + self.packet_residency_hold;
        self.packet_lane_leases.insert((vm_id, lane), expires_at);
        self.extend_packet_core_lease_from_recent_yield(vm_id, lane, expires_at);
        self.runtime_congestion_stats.packet_lane_lease_extensions = self
            .runtime_congestion_stats
            .packet_lane_lease_extensions
            .saturating_add(1);
        self.runtime_congestion_stats.packet_lane_lease_active =
            self.packet_lane_leases.len() as u64;
    }

    fn prune_packet_lane_leases(&mut self) {
        let now = std::time::Instant::now();
        if self.packet_lane_leases.is_empty() {
            self.runtime_congestion_stats.packet_lane_lease_active = 0;
            self.prune_packet_core_leases_at(now);
            return;
        }
        let before = self.packet_lane_leases.len();
        self.packet_lane_leases
            .retain(|_, expires_at| *expires_at > now);
        let expired = before.saturating_sub(self.packet_lane_leases.len()) as u64;
        if expired > 0 {
            self.runtime_congestion_stats.packet_lane_lease_expirations = self
                .runtime_congestion_stats
                .packet_lane_lease_expirations
                .saturating_add(expired);
        }
        self.runtime_congestion_stats.packet_lane_lease_active =
            self.packet_lane_leases.len() as u64;

        self.prune_packet_core_leases_at(now);
    }

    fn prune_packet_core_leases_at(&mut self, now: std::time::Instant) {
        if self.packet_core_leases.is_empty() {
            self.runtime_congestion_stats.packet_core_lease_active = 0;
            return;
        }
        let before = self.packet_core_leases.len();
        self.packet_core_leases
            .retain(|_, lease| lease.expires_at > now);
        let expired = before.saturating_sub(self.packet_core_leases.len()) as u64;
        if expired > 0 {
            self.runtime_congestion_stats.packet_core_lease_expirations = self
                .runtime_congestion_stats
                .packet_core_lease_expirations
                .saturating_add(expired);
        }
        self.runtime_congestion_stats.packet_core_lease_active =
            self.packet_core_leases.len() as u64;
    }

    fn clear_packet_lane_residency(&mut self, vm_id: VmId, lane: usize) {
        self.packet_lane_leases.remove(&(vm_id, lane));
        self.packet_core_leases.remove(&(vm_id, lane));
        self.runtime_congestion_stats.packet_lane_lease_active =
            self.packet_lane_leases.len() as u64;
        self.runtime_congestion_stats.packet_core_lease_active =
            self.packet_core_leases.len() as u64;
    }

    fn pending_network_wake_for_vm(&self, vm_id: VmId) -> bool {
        self.pending_network_wakes
            .keys()
            .any(|(pending_vm_id, _)| *pending_vm_id == vm_id)
    }

    fn remove_pending_network_wake_key(&mut self, vm_id: VmId, lane: Option<usize>) {
        self.pending_network_wakes.remove(&(vm_id, lane));
    }

    fn clear_pending_network_wakes_for_vm(&mut self, vm_id: VmId) {
        self.pending_network_wakes
            .retain(|(pending_vm_id, _), _| *pending_vm_id != vm_id);
    }

    fn clear_packet_residency_for_vm(&mut self, vm_id: VmId) {
        self.packet_lane_leases
            .retain(|(lease_vm_id, _), _| *lease_vm_id != vm_id);
        self.packet_core_leases
            .retain(|(lease_vm_id, _), _| *lease_vm_id != vm_id);
        self.recent_yields
            .retain(|(yield_vm_id, _), _| *yield_vm_id != vm_id);
        self.runtime_congestion_stats.packet_lane_lease_active =
            self.packet_lane_leases.len() as u64;
        self.runtime_congestion_stats.packet_core_lease_active =
            self.packet_core_leases.len() as u64;
    }

    fn insert_pending_network_wake(
        &mut self,
        vm_id: VmId,
        lane: Option<usize>,
        preferred_vcpu: Option<usize>,
    ) -> bool {
        let preferred_vcpu = preferred_vcpu.or(lane);
        let key = (vm_id, lane);
        let inserted = !self.pending_network_wakes.contains_key(&key);
        let entry = self.pending_network_wakes.entry(key).or_insert(None);
        if preferred_vcpu.is_some() {
            *entry = preferred_vcpu;
        }
        if let Some(lane) = lane.filter(|lane| *lane < 64) {
            let expires_at = std::time::Instant::now() + self.packet_residency_hold;
            self.extend_packet_core_lease_from_recent_yield(vm_id, lane, expires_at);
        }
        inserted
    }

    #[doc(hidden)]
    pub fn cmd_destroy(&mut self, vm_id: VmId) -> ApiResponse {
        let stopped = (self.stopped_vms.iter()).position(|vm| vm.info.id == vm_id);
        if let Some(pos) = stopped {
            let VmInfo { uuid, name, .. } = self.stopped_vms.remove(pos).info;
            return self.vm_destroyed(vm_id, uuid, &name);
        }
        let pos = match self.vms.iter().position(|vm| vm.id == vm_id) {
            Some(pos) => pos,
            None => return ApiResponse::error(format!("VM {vm_id} not found")),
        };

        // Commands naming this VM's threads must retire before they exit.
        self.stop_handoff_donors(Some(vm_id));
        self.wait_for_handoffs(|grant| grant.involves(vm_id));
        self.poll_runtime_transfers();
        for vcpu in 0..self.vms[pos].control.num_vcpus() {
            self.close_runtime_lane(pos, vcpu, "vm_destroyed");
        }
        self.unregister_vm_network(vm_id);
        self.stop_vm(pos);
        let vm = self.vms.remove(pos);
        let vm_uuid = vm.uuid;
        let vm_name = vm.name.clone();
        self.orchestrator.release_reserved_cores(&vm.reserved_cores);

        // Freeing it takes too long for this thread.
        self.warm_pool.retire(vm);
        self.vm_destroyed(vm_id, vm_uuid, &vm_name)
    }

    fn vm_destroyed(&self, vm_id: VmId, vm_uuid: Uuid, vm_name: &str) -> ApiResponse {
        self.monitor.vm_destroyed(vm_id);
        info!(vm_id, vm_uuid = %vm_uuid, vm_name = %vm_name, "VM destroyed");
        ApiResponse::ok_with_data(
            format!("VM {vm_id} ('{vm_name}') destroyed"),
            serde_json::json!({
                "vm_id": vm_id,
                "uuid": vm_uuid,
                "name": vm_name,
            }),
        )
    }

    #[doc(hidden)]
    pub fn cmd_list(&self) -> ApiResponse {
        self.cmd_list_filtered(&BTreeMap::new())
    }

    #[doc(hidden)]
    pub fn cmd_list_filtered(&self, labels: &BTreeMap<String, String>) -> ApiResponse {
        let selected = |vm_labels: &BTreeMap<String, String>| {
            labels
                .iter()
                .all(|(key, value)| vm_labels.get(key) == Some(value))
        };
        let running = self.vms.iter().filter(|vm| selected(&vm.labels));
        let stopped = (self.stopped_vms.iter()).filter(|vm| selected(&vm.info.labels));
        let mut vms: Vec<_> = running
            .map(|vm| {
                let mut info = vm.info();
                info.effective_max_cores =
                    self.effective_max_cores_for(vm.config.num_vcpus, vm.allowed_cores.as_ref());
                info
            })
            .chain(stopped.map(|vm| vm.info.clone()))
            .collect();
        vms.sort_by_key(|vm| vm.id);
        ApiResponse::ok_with_data(
            format!("{} VM(s)", vms.len()),
            serde_json::to_value(&vms).unwrap_or_default(),
        )
    }

    #[doc(hidden)]
    pub fn cmd_metrics(&self, vm_id: Option<VmId>) -> ApiResponse {
        let target_vms: Vec<&ManagedVm> = if let Some(id) = vm_id {
            match self.vms.iter().find(|vm| vm.id == id) {
                Some(vm) if vm.status == VmStatus::Faulted => {
                    return ApiResponse::error(format!(
                        "VM {id} is faulted; metrics are unavailable"
                    ));
                }
                Some(vm) => vec![vm],
                None if self.stopped_vm(id).is_some() => Vec::new(),
                None => return ApiResponse::error(format!("VM {id} not found")),
            }
        } else {
            self.vms.iter().collect()
        };

        let mut all_metrics = Vec::new();
        let warmup_grace =
            std::time::Duration::from_millis(self.orchestrator.config().needer_warmup_grace_ms);
        for vm in target_vms {
            if vm.is_schedulable() {
                // VMs still inside the warmup grace
                // window are tagged so plan_reallocations skips elastic
                // admission beyond the guaranteed floor while startup metrics
                // settle. `unwrap_or(true)` safely treats a VM with no
                // running_since timestamp as warming up.
                let startup_pending = vm.status == VmStatus::BootPending;
                let is_warming_up = !startup_pending
                    && vm
                        .running_since
                        .map(|t| t.elapsed() < warmup_grace)
                        .unwrap_or(true);
                let mut metrics = self.orchestrator.read_vm_metrics(
                    vm.id,
                    vm.priority,
                    vm.scheduling(),
                    &vm.control,
                    vm.vm.tsc_offsets(),
                    self.host_tsc_khz.get(),
                    is_warming_up,
                    startup_pending,
                );
                metrics.external_wake_pending = self.pending_network_wake_for_vm(vm.id);
                all_metrics.push(metrics);
            }
        }

        ApiResponse::ok_with_data(
            format!("{} VM(s) with metrics", all_metrics.len()),
            serde_json::to_value(&all_metrics).unwrap_or_default(),
        )
    }

    #[doc(hidden)]
    pub fn cmd_serial_output(&self, vm_id: VmId) -> ApiResponse {
        let text = |output: &[u8]| String::from_utf8_lossy(output).into_owned();
        let (uuid, name, text) = if let Some(vm) = self.vms.iter().find(|vm| vm.id == vm_id) {
            (vm.uuid, &vm.name, text(&vm.serial_output.lock().unwrap()))
        } else if let Some(vm) = self.stopped_vm(vm_id) {
            (vm.info.uuid, &vm.info.name, text(&vm.serial_output))
        } else {
            return ApiResponse::error(format!("VM {vm_id} not found"));
        };
        ApiResponse::ok_with_data(
            format!("Serial output for VM {vm_id}"),
            serde_json::json!({
                "vm_id": vm_id,
                "uuid": uuid,
                "name": name,
                "output": text,
            }),
        )
    }

    #[doc(hidden)]
    pub fn cmd_bench_metrics(&self, vm_id: VmId) -> ApiResponse {
        let copied;
        let (uuid, name, data) = if let Some(vm) = self.vms.iter().find(|vm| vm.id == vm_id) {
            copied = BenchData::new(vm);
            (vm.uuid, &vm.name, &copied)
        } else if let Some(vm) = self.stopped_vm(vm_id) {
            (vm.info.uuid, &vm.info.name, &vm.bench_data)
        } else {
            return ApiResponse::error(format!("VM {vm_id} not found"));
        };

        let mut vcpus_json = Vec::new();

        for (vcpu_id, block) in data.blocks.iter().enumerate() {
            let collected = hyperflux_vmm::metrics::collect_metrics_from_block(
                block,
                vcpu_id as u32,
                self.host_tsc_khz.get(),
                Some(&data.startup),
            );

            if let Some(cm) = collected {
                let probes: Vec<serde_json::Value> = cm
                    .probes
                    .iter()
                    .map(|p| {
                        serde_json::json!({
                            "probe_id": p.probe_id,
                            "name": probe_id_to_name(p.probe_id),
                            "guest_tsc": p.guest_tsc,
                            "host_ns": p.host_ns,
                        })
                    })
                    .collect();
                let startup = cm.startup.as_ref().map(|startup| {
                    let admission_trace = startup.scheduler_admission_trace;
                    let scheduler_admission_trace = serde_json::json!({
                        "vcpu_after_barrier": admission_trace.vcpu_after_barrier_tsc,
                        "vcpu_waiter_ready": admission_trace.vcpu_waiter_ready_tsc,
                        "vcpu_kflux_start_enter": admission_trace.vcpu_kflux_start_enter_tsc,
                        "first_slow_pass": admission_trace.first_slow_pass_tsc,
                        "after_packet_timer_deadline_wakes": admission_trace.after_packet_timer_deadline_wakes_tsc,
                        "after_cleanup": admission_trace.after_cleanup_tsc,
                        "metrics_collected": admission_trace.metrics_collected_tsc,
                        "after_rebuild_pool": admission_trace.after_rebuild_pool_tsc,
                        "after_fast_rewake": admission_trace.after_fast_rewake_tsc,
                        "before_plan": admission_trace.before_plan_tsc,
                        "after_plan": admission_trace.after_plan_tsc,
                        "first_wake_attempt": admission_trace.first_wake_attempt_tsc,
                        "first_waiter_not_ready": admission_trace.first_waiter_not_ready_tsc,
                        "last_waiter_not_ready": admission_trace.last_waiter_not_ready_tsc,
                        "waiter_ready_observed": admission_trace.waiter_ready_observed_tsc,
                        "successful_wake_enter": admission_trace.successful_wake_enter_tsc,
                        "after_stage_wake": admission_trace.after_stage_wake_tsc,
                        "after_actuate_wake": admission_trace.after_actuate_wake_tsc,
                        "admitted": admission_trace.admitted_tsc,
                        "wake_attempts": admission_trace.wake_attempts,
                        "waiter_not_ready_deferrals": admission_trace.waiter_not_ready_deferrals,
                        "decisions_seen": admission_trace.decisions_seen,
                    });
                    let scheduler_admission_breakdown = serde_json::json!({
                        "spawn_return_to_first_slow_pass": startup.sched_spawn_return_to_first_slow_pass_ns,
                        "first_slow_pass_to_metrics": startup.sched_first_slow_pass_to_metrics_ns,
                        "metrics_to_after_plan": startup.sched_metrics_to_after_plan_ns,
                        "after_plan_to_first_wake_attempt": startup.sched_after_plan_to_first_wake_attempt_ns,
                        "first_wake_attempt_to_waiter_ready": startup.sched_first_wake_attempt_to_waiter_ready_ns,
                        "waiter_ready_to_successful_wake": startup.sched_waiter_ready_to_successful_wake_ns,
                        "successful_wake_to_admit": startup.sched_successful_wake_to_admit_ns,
                        "spawn_return_to_vcpu_waiter_ready": startup.sched_spawn_return_to_vcpu_waiter_ready_ns,
                        "spawn_return_to_kflux_start_enter": startup.sched_spawn_return_to_kflux_start_enter_ns,
                    });
                    let thread_spawn_provenance = serde_json::json!({
                        "birth_affinity_eligible": startup.cold_birth_affinity_eligible,
                        "birth_affinity_used": startup.cold_birth_affinity_used,
                        "birth_affinity_core_count": startup.cold_birth_affinity_core_count,
                        "vcpu_thread_stack_size_bytes": startup.vcpu_thread_stack_size_bytes,
                    });
                    serde_json::json!({
                        "canonical_vcpu": startup.canonical_vcpu,
                        "startup_mode": startup.startup_mode.as_str(),
                        "warm_pool_hit_tier": startup.warm_pool_hit_tier.as_str(),
                        "requested_memory_bytes": startup.requested_memory_bytes,
                        "warm_watermark_bytes": startup.warm_watermark_bytes,
                        "raw_host_tsc": {
                            "create_started": startup.create_started_tsc,
                            "create_after_reserve": startup.create_after_reserve_tsc,
                            "create_finished": startup.create_finished_tsc,
                            "create_trace": {
                                "started": startup.create_trace.started_tsc,
                                "after_validate": startup.create_trace.after_validate_tsc,
                                "after_kvm_context": startup.create_trace.after_kvm_context_tsc,
                                "after_create_vm": startup.create_trace.after_create_vm_tsc,
                                "after_memory_alloc": startup.create_trace.after_memory_alloc_tsc,
                                "after_identity_page_tables": startup.create_trace.after_identity_page_tables_tsc,
                                "after_boot_gdt": startup.create_trace.after_boot_gdt_tsc,
                                "after_boot_metadata": startup.create_trace.after_boot_metadata_tsc,
                                "after_map_memory": startup.create_trace.after_map_memory_tsc,
                                "after_cpuid": startup.create_trace.after_cpuid_tsc,
                                "after_vcpu_setup": startup.create_trace.after_vcpu_setup_tsc,
                                "after_metrics_blocks": startup.create_trace.after_metrics_blocks_tsc,
                                "after_control_plane": startup.create_trace.after_control_plane_tsc,
                                "after_net_backend": startup.create_trace.after_net_backend_tsc,
                                "after_attached_dir": startup.create_trace.after_attached_dir_tsc,
                            },
                            "boot_started": startup.boot_started_tsc,
                            "boot_after_fs_read": startup.boot_after_fs_read_tsc,
                            "boot_after_elf_load": startup.boot_after_elf_load_tsc,
                            "elf_load_trace": {
                                "started": startup.elf_load_trace.started_tsc,
                                "after_elf_copy": startup.elf_load_trace.after_elf_copy_tsc,
                                "after_finalize_layout": startup.elf_load_trace.after_finalize_layout_tsc,
                                "after_control_reinit": startup.elf_load_trace.after_control_reinit_tsc,
                            },
                            "boot_after_setup_vcpus": startup.boot_after_setup_vcpus_tsc,
                            "boot_after_control_setup": startup.boot_after_control_setup_tsc,
                            "boot_after_thread_spawn": startup.boot_after_thread_spawn_tsc,
                            "boot_after_tid_collect": startup.boot_after_tid_collect_tsc,
                            "boot_after_thread_release": startup.boot_after_thread_release_tsc,
                            "boot_after_spawn_return": startup.boot_after_spawn_return_tsc,
                            "guest_admit": startup.guest_admit_tsc,
                            "scheduler_admission_trace": scheduler_admission_trace,
                        },
                        "thread_spawn_provenance": thread_spawn_provenance,
                        "durations_ns": {
                            "create_active": startup.create_active_ns,
                            "create_breakdown": {
                                "reserve_cores": startup.create_reserve_cores_ns,
                                "vm_validate": startup.create_vm_validate_ns,
                                "kvm_context": startup.create_kvm_context_ns,
                                "kvm_create_vm": startup.create_kvm_vm_ns,
                                "memory_alloc": startup.create_memory_alloc_ns,
                                "identity_page_tables": startup.create_identity_page_tables_ns,
                                "boot_gdt": startup.create_boot_gdt_ns,
                                "boot_metadata": startup.create_boot_metadata_ns,
                                "map_memory": startup.create_map_memory_ns,
                                "cpuid": startup.create_cpuid_ns,
                                "vcpu_setup": startup.create_vcpu_setup_ns,
                                "metrics_blocks": startup.create_metrics_blocks_ns,
                                "control_plane": startup.create_control_plane_ns,
                                "net_backend": startup.create_net_backend_ns,
                                "attached_dir": startup.create_attached_dir_ns,
                                "tail": startup.create_tail_ns,
                            },
                            "boot_load_elf": startup.boot_load_elf_ns,
                            "boot_load_elf_breakdown": {
                                "read_elf": startup.boot_read_elf_ns,
                                "elf_copy": startup.boot_elf_copy_ns,
                                "elf_finalize_layout": startup.boot_elf_finalize_layout_ns,
                                "elf_control_reinit": startup.boot_elf_control_reinit_ns,
                                "tail": startup.boot_elf_tail_ns,
                            },
                            "boot_host_post_elf": startup.boot_host_post_elf_ns,
                            "boot_host_post_elf_breakdown": {
                                "setup_vcpus": startup.boot_setup_vcpus_ns,
                                "control_setup": startup.boot_control_setup_ns,
                                "thread_spawn": startup.boot_thread_spawn_ns,
                                "tid_collect": startup.boot_tid_collect_ns,
                                "thread_release": startup.boot_thread_release_ns,
                                "spawn_return": startup.boot_spawn_return_ns,
                                "scheduler_admission": startup.boot_scheduler_admission_ns,
                            },
                            "scheduler_admission_breakdown": scheduler_admission_breakdown,
                            "boot_host_prep": startup.boot_host_prep_ns,
                            "guest_boot": startup.guest_boot_ns,
                            "page_setup": {
                                "create_identity_page_tables": startup.create_identity_page_tables_ns,
                                "boot_elf_finalize_layout": startup.boot_elf_finalize_layout_ns,
                                "total": startup.page_setup_total_ns,
                            },
                            "total": startup.total_latency_ns,
                        },
                        "boot_complete_host_ns": startup.boot_complete_host_ns,
                    })
                });

                vcpus_json.push(serde_json::json!({
                    "vcpu_id": cm.vcpu_id,
                    "tsc_offset": cm.tsc_offset,
                    "host_tid": data.vcpu_tids.get(vcpu_id),
                    "probes": probes,
                    "deltas": cm.deltas,
                    "boot_latency_ns": cm.boot_latency_ns,
                    "startup": startup,
                }));
            }
        }

        ApiResponse::ok_with_data(
            format!("Bench metrics for VM {vm_id}"),
            serde_json::json!({
                "vm_id": vm_id,
                "uuid": uuid,
                "name": name,
                "vcpus": vcpus_json,
            }),
        )
    }

    #[doc(hidden)]
    pub fn cmd_info(&self) -> ApiResponse {
        let host_tsc_khz = self.host_tsc_khz.get();
        let host_tsc_freq_hz = self.host_tsc_khz.hz().unwrap_or(u64::MAX);
        let packet_stats = self.packet_service.stats();
        let packet_info_now = std::time::Instant::now();
        let packet_info_host_tsc = host_tsc_now_fence();
        let packet_vms: Vec<serde_json::Value> = self
            .vms
            .iter()
            .filter(|vm| vm.config.net.mode == hyperflux_vmm::VmNetMode::Packet)
            .filter_map(|vm| {
                let (active_lane_mask, pending_lane_mask, halted_lane_mask) =
                    Self::vm_packet_progress_lane_masks(vm);
                let active_lease_lane_mask = self
                    .packet_lane_leases
                    .iter()
                    .filter_map(|((vm_id, lane), expires_at)| {
                        (*vm_id == vm.id && *expires_at > packet_info_now && *lane < 64)
                            .then_some(*lane)
                    })
                    .fold(0u64, |mask, lane| mask | (1u64 << lane));
                let recent_yield_lane_mask = self
                    .recent_yields
                    .keys()
                    .filter_map(|(vm_id, lane)| (*vm_id == vm.id && *lane < 64).then_some(*lane))
                    .fold(0u64, |mask, lane| mask | (1u64 << lane));
                let pending_network_wakes = self
                    .pending_network_wakes
                    .iter()
                    .filter(|((vm_id, _), _)| *vm_id == vm.id)
                    .map(|((_, lane), preferred_vcpu)| {
                        serde_json::json!({
                            "lane": lane,
                            "preferred_vcpu": preferred_vcpu,
                        })
                    })
                    .collect::<Vec<_>>();
                let vcpus = (0..vm.control.num_vcpus())
                    .map(|vcpu_id| {
                        let metrics = vm.control.read_metrics_snapshot(vcpu_id);
                        let stats = vm.control.vcpu_stats(vcpu_id);
                        serde_json::json!({
                            "vcpu_id": vcpu_id,
                            "state": format!("{:?}", vm.control.vcpu_state(vcpu_id)),
                            "control_status": format!("{:?}", vm.control.check_status(vcpu_id)),
                            "core_id": vm.control.core_assignment(vcpu_id),
                            "runqueue_depth": metrics.runqueue_depth,
                            "pinned_depth": metrics.pinned_depth,
                            "queue_delay_ns": metrics.queue_delay_ns,
                            "yield_count": metrics.yield_count,
                            "steal_count": stats.steal_count.load(std::sync::atomic::Ordering::Relaxed),
                            "last_park_latency_ns": stats.last_park_latency_ns.load(std::sync::atomic::Ordering::Relaxed),
                            "last_active_core": self
                                .last_active_core_by_vcpu
                                .get(&(vm.id, vcpu_id))
                                .copied(),
                            "recent_yield": self.recent_yields.contains_key(&(vm.id, vcpu_id)),
                        })
                    })
                    .collect::<Vec<_>>();
                let packet_timer_deadline =
                    vm.control
                        .try_read_packet_timer_deadline_snapshot()
                        .map(|snapshot| {
                            let tsc_offset =
                                vm.vm.tsc_offsets().first().copied().unwrap_or_default();
                            let guest_now =
                                (packet_info_host_tsc as i64).wrapping_sub(tsc_offset) as u64;
                            let delay_guest_tsc = if snapshot.no_deadline() {
                                0
                            } else {
                                snapshot.next_deadline_guest_tsc.saturating_sub(guest_now)
                            };
                            serde_json::json!({
                                "next_deadline_guest_tsc": snapshot.next_deadline_guest_tsc,
                                "armed_count": snapshot.armed_count,
                                "fired_count": snapshot.fired_count,
                                "cleared_count": snapshot.cleared_count,
                                "generation": snapshot.generation,
                                "no_deadline": snapshot.no_deadline(),
                                "delay_guest_tsc": delay_guest_tsc,
                                "delay_ns": tsc_to_ns(delay_guest_tsc, host_tsc_khz),
                            })
                        });
                let backend = vm.net_backend();
                let backend = backend.lock().ok()?;
                let counters = NetworkCounters::read(&backend)?;
                let tx_activity = backend.packet_tx_activity_snapshot().map(|activity| {
                    serde_json::json!({
                        "valid": activity.valid,
                        "abi_version": activity.abi_version,
                        "lane_mask": activity.lane_mask,
                        "set_count": activity.set_count,
                        "clear_count": activity.clear_count,
                    })
                });
                let packet_lanes = backend.packet_lane_queue_snapshots().map(|lanes| {
                    lanes
                        .into_iter()
                        .map(|lane| {
                            serde_json::json!({
                                "lane_id": lane.lane_id,
                                "valid": lane.valid,
                                "active": lane.active,
                                "tx_head": lane.tx_head,
                                "tx_tail": lane.tx_tail,
                                "tx_size": lane.tx_size,
                                "tx_occupancy": lane.tx_occupancy,
                                "rx_head": lane.rx_head,
                                "rx_tail": lane.rx_tail,
                                "rx_size": lane.rx_size,
                                "rx_occupancy": lane.rx_occupancy,
                                "rx_free_slots": lane.rx_free_slots,
                                "rx_in_use_slots": lane.rx_in_use_slots,
                            })
                        })
                        .collect::<Vec<_>>()
                });
                let mut info = packet_vm_json(vm.id, &vm.config.net, &counters);
                // What only a running VM has.
                let live = serde_json::json!({
                    "tx_activity": tx_activity,
                    "packet_lanes": packet_lanes,
                    "packet_progress": {
                        "active_lane_mask": active_lane_mask,
                        "pending_lane_mask": pending_lane_mask,
                        "halted_lane_mask": halted_lane_mask,
                        "active_lease_lane_mask": active_lease_lane_mask,
                        "recent_yield_lane_mask": recent_yield_lane_mask,
                        "pending_network_wake": self.pending_network_wake_for_vm(vm.id),
                        "pending_network_wakes": pending_network_wakes,
                    },
                    "packet_timer_deadline": packet_timer_deadline,
                    "vcpus": vcpus,
                });
                if let (Some(info), serde_json::Value::Object(live)) = (info.as_object_mut(), live) {
                    info.extend(live);
                }
                Some(info)
            })
            .chain(self.stopped_vms.iter().filter_map(|vm| {
                let counters = vm.network_counters.as_ref()?;
                Some(packet_vm_json(vm.info.id, &vm.net, counters))
            }))
            .collect();
        #[cfg(feature = "dpdk-net")]
        let dpdk_stats = self.dpdk_backend.as_ref().map(|dpdk| {
            let stats = dpdk.stats();
            let eth_stats = dpdk.eth_stats();
            let eth = eth_stats.unwrap_or_default();
            let info = dpdk.info();
            let mut out = serde_json::Map::new();
            out.insert("backend".to_string(), serde_json::json!(info.kind.as_str()));
            out.insert(
                "pci_addr".to_string(),
                serde_json::json!(info.pci_addr.as_deref()),
            );
            out.insert("port_id".to_string(), serde_json::json!(info.port_id));
            out.insert(
                "driver_name".to_string(),
                serde_json::json!(info.driver_name.as_str()),
            );
            out.insert("mac".to_string(), serde_json::json!(format_mac(info.mac)));
            out.insert("mtu".to_string(), serde_json::json!(info.mtu));
            out.insert("max_mtu".to_string(), serde_json::json!(info.max_mtu));
            out.insert(
                "frame_capacity".to_string(),
                serde_json::json!(info.frame_capacity),
            );
            out.insert("rx_desc".to_string(), serde_json::json!(info.rx_desc));
            out.insert("tx_desc".to_string(), serde_json::json!(info.tx_desc));
            out.insert("rx_queues".to_string(), serde_json::json!(info.rx_queues));
            out.insert("tx_queues".to_string(), serde_json::json!(info.tx_queues));
            out.insert(
                "eth_stats_available".to_string(),
                serde_json::json!(eth_stats.is_some()),
            );
            out.insert(
                "eth_rx_packets".to_string(),
                serde_json::json!(eth.rx_packets),
            );
            out.insert(
                "eth_tx_packets".to_string(),
                serde_json::json!(eth.tx_packets),
            );
            out.insert("eth_rx_bytes".to_string(), serde_json::json!(eth.rx_bytes));
            out.insert("eth_tx_bytes".to_string(), serde_json::json!(eth.tx_bytes));
            out.insert(
                "eth_rx_missed".to_string(),
                serde_json::json!(eth.rx_missed),
            );
            out.insert(
                "eth_rx_errors".to_string(),
                serde_json::json!(eth.rx_errors),
            );
            out.insert(
                "eth_tx_errors".to_string(),
                serde_json::json!(eth.tx_errors),
            );
            out.insert(
                "eth_rx_nombuf".to_string(),
                serde_json::json!(eth.rx_nombuf),
            );
            out.insert("rx_frames".to_string(), serde_json::json!(stats.rx_frames));
            out.insert(
                "rx_delivered_frames".to_string(),
                serde_json::json!(stats.rx_delivered_frames),
            );
            out.insert("rx_bytes".to_string(), serde_json::json!(stats.rx_bytes));
            out.insert(
                "rx_delivered_bytes".to_string(),
                serde_json::json!(stats.rx_delivered_bytes),
            );
            out.insert(
                "rx_scratch_copied_frames".to_string(),
                serde_json::json!(stats.rx_scratch_copied_frames),
            );
            out.insert(
                "rx_scratch_copied_bytes".to_string(),
                serde_json::json!(stats.rx_scratch_copied_bytes),
            );
            out.insert(
                "rx_borrowed_frames".to_string(),
                serde_json::json!(stats.rx_borrowed_frames),
            );
            out.insert(
                "rx_borrowed_bytes".to_string(),
                serde_json::json!(stats.rx_borrowed_bytes),
            );
            out.insert(
                "rx_borrowed_bursts".to_string(),
                serde_json::json!(stats.rx_borrowed_bursts),
            );
            out.insert(
                "rx_truncated_frames".to_string(),
                serde_json::json!(stats.rx_truncated_frames),
            );
            out.insert(
                "rx_truncated_bytes".to_string(),
                serde_json::json!(stats.rx_truncated_bytes),
            );
            out.insert("rx_bursts".to_string(), serde_json::json!(stats.rx_bursts));
            out.insert(
                "rx_empty_bursts".to_string(),
                serde_json::json!(stats.rx_empty_bursts),
            );
            out.insert(
                "rx_full_bursts".to_string(),
                serde_json::json!(stats.rx_full_bursts),
            );
            out.insert(
                "rx_max_burst".to_string(),
                serde_json::json!(stats.rx_max_burst),
            );
            out.insert(
                "tx_attempted_frames".to_string(),
                serde_json::json!(stats.tx_attempted_frames),
            );
            out.insert(
                "tx_attempted_bytes".to_string(),
                serde_json::json!(stats.tx_attempted_bytes),
            );
            out.insert("tx_frames".to_string(), serde_json::json!(stats.tx_frames));
            out.insert("tx_bytes".to_string(), serde_json::json!(stats.tx_bytes));
            out.insert(
                "tx_mbuf_copy_attempted_frames".to_string(),
                serde_json::json!(stats.tx_mbuf_copy_attempted_frames),
            );
            out.insert(
                "tx_mbuf_copy_attempted_bytes".to_string(),
                serde_json::json!(stats.tx_mbuf_copy_attempted_bytes),
            );
            out.insert("tx_bursts".to_string(), serde_json::json!(stats.tx_bursts));
            out.insert(
                "tx_partial_bursts".to_string(),
                serde_json::json!(stats.tx_partial_bursts),
            );
            out.insert(
                "tx_full_bursts".to_string(),
                serde_json::json!(stats.tx_full_bursts),
            );
            out.insert(
                "tx_unsent_frames".to_string(),
                serde_json::json!(stats.tx_unsent_frames),
            );
            out.insert(
                "tx_oversized_drops".to_string(),
                serde_json::json!(stats.tx_oversized_drops),
            );
            out.insert(
                "tx_oversized_drop_bytes".to_string(),
                serde_json::json!(stats.tx_oversized_drop_bytes),
            );
            out.insert(
                "tx_max_burst".to_string(),
                serde_json::json!(stats.tx_max_burst),
            );
            serde_json::Value::Object(out)
        });
        #[cfg(not(feature = "dpdk-net"))]
        let dpdk_stats = serde_json::Value::Null;
        let mut packet_service = serde_json::json!({
            "poll_calls": packet_stats.poll_calls,
            "vm_tx_drain_nonempty_calls": packet_stats.vm_tx_drain_nonempty_calls,
            "vm_tx_budget_exhausted": packet_stats.vm_tx_budget_exhausted,
            "vm_tx_max_burst": packet_stats.vm_tx_max_burst,
            "vm_tx_frames": packet_stats.vm_tx_frames,
            "vm_rx_frames": packet_stats.vm_rx_frames,
            "vm_tx_bytes": packet_stats.vm_tx_bytes,
            "vm_rx_bytes": packet_stats.vm_rx_bytes,
            "local_switch_frames": packet_stats.local_switch_frames,
            "local_switch_bytes": packet_stats.local_switch_bytes,
            "external_rx_frames": packet_stats.external_rx_frames,
            "external_rx_bytes": packet_stats.external_rx_bytes,
            "external_rx_delivered_frames": packet_stats.external_rx_delivered_frames,
            "external_rx_broadcast_frames": packet_stats.external_rx_broadcast_frames,
            "external_rx_ignored_frames": packet_stats.external_rx_ignored_frames,
            "external_rx_ignored_bytes": packet_stats.external_rx_ignored_bytes,
            "external_rx_dropped_frames": packet_stats.external_rx_dropped_frames,
            "external_tx_frames": packet_stats.external_tx_frames,
            "external_tx_bytes": packet_stats.external_tx_bytes,
            "external_tx_queue_high_water": packet_stats.external_tx_queue_high_water,
            "external_tx_drain_calls": packet_stats.external_tx_drain_calls,
            "external_tx_drain_nonempty_calls": packet_stats.external_tx_drain_nonempty_calls,
            "external_tx_budget_exhausted": packet_stats.external_tx_budget_exhausted,
            "external_tx_max_burst": packet_stats.external_tx_max_burst,
            "external_tx_redundant_ack_drops": packet_stats.external_tx_redundant_ack_drops,
            "dropped_frames": packet_stats.dropped_frames,
            "dropped_bytes": packet_stats.dropped_bytes,
            "wake_callbacks": packet_stats.wake_callbacks,
            "rx_wake_callbacks": packet_stats.rx_wake_callbacks,
            "tx_space_wake_callbacks": packet_stats.tx_space_wake_callbacks,
            "wake_callbacks_coalesced": packet_stats.wake_callbacks_coalesced,
            "rx_wake_suppressed": packet_stats.rx_wake_suppressed,
            "tx_space_wake_suppressed": packet_stats.tx_space_wake_suppressed,
            "wake_interest_invalid_snapshots": packet_stats.wake_interest_invalid_snapshots,
            "last_external_rx_dst_mac": packet_stats.last_external_rx_dst_mac.map(format_mac),
            "last_external_rx_ethertype": packet_stats.last_external_rx_ethertype,
            "last_ignored_dst_mac": packet_stats.last_ignored_dst_mac.map(format_mac),
            "last_ignored_ethertype": packet_stats.last_ignored_ethertype,
            "last_dropped_dst_mac": packet_stats.last_dropped_dst_mac.map(format_mac),
            "last_dropped_ethertype": packet_stats.last_dropped_ethertype,
        });
        if let Some(object) = packet_service.as_object_mut() {
            object.insert(
                "packet_frame_mix_counters_enabled".to_string(),
                serde_json::json!(self.packet_service.packet_frame_mix_counters_enabled()),
            );
            object.insert(
                "packet_service_timing_enabled".to_string(),
                serde_json::json!(self.packet_service.packet_service_timing_enabled()),
            );
            object.insert(
                "vm_poll_order_rebuilds".to_string(),
                serde_json::json!(packet_stats.vm_poll_order_rebuilds),
            );
            object.insert(
                "vm_poll_order_entries".to_string(),
                serde_json::json!(packet_stats.vm_poll_order_entries),
            );
            object.insert(
                "vm_poll_order_max_entries".to_string(),
                serde_json::json!(packet_stats.vm_poll_order_max_entries),
            );
            object.insert(
                "vm_tx_source_visits".to_string(),
                serde_json::json!(packet_stats.vm_tx_source_visits),
            );
            object.insert(
                "vm_tx_zero_frame_source_visits".to_string(),
                serde_json::json!(packet_stats.vm_tx_zero_frame_source_visits),
            );
            object.insert(
                "vm_tx_zero_active_mask_source_visits".to_string(),
                serde_json::json!(packet_stats.vm_tx_zero_active_mask_source_visits),
            );
            object.insert(
                "vm_tx_fast_empty_source_skips".to_string(),
                serde_json::json!(packet_stats.vm_tx_fast_empty_source_skips),
            );
            object.insert(
                "vm_tx_nonempty_source_passes".to_string(),
                serde_json::json!(packet_stats.vm_tx_nonempty_source_passes),
            );
            object.insert(
                "vm_tx_single_nonempty_source_passes".to_string(),
                serde_json::json!(packet_stats.vm_tx_single_nonempty_source_passes),
            );
            object.insert(
                "vm_tx_multi_nonempty_source_passes".to_string(),
                serde_json::json!(packet_stats.vm_tx_multi_nonempty_source_passes),
            );
            object.insert(
                "vm_tx_nonempty_sources_per_pass".to_string(),
                serde_json::json!(packet_stats.vm_tx_nonempty_sources_per_pass),
            );
            object.insert(
                "vm_tx_max_nonempty_sources_per_pass".to_string(),
                serde_json::json!(packet_stats.vm_tx_max_nonempty_sources_per_pass),
            );
            object.insert(
                "vm_tx_drain_lane_scans".to_string(),
                serde_json::json!(packet_stats.vm_tx_drain_lane_scans),
            );
            object.insert(
                "vm_tx_drain_empty_lane_scans".to_string(),
                serde_json::json!(packet_stats.vm_tx_drain_empty_lane_scans),
            );
            object.insert(
                "vm_tx_drain_nonempty_lane_scans".to_string(),
                serde_json::json!(packet_stats.vm_tx_drain_nonempty_lane_scans),
            );
            object.insert(
                "borrowed_local_frames".to_string(),
                serde_json::json!(packet_stats.borrowed_local_frames),
            );
            object.insert(
                "vm_tx_drain_burst_1".to_string(),
                serde_json::json!(packet_stats.vm_tx_drain_burst_1),
            );
            object.insert(
                "vm_tx_drain_burst_2_3".to_string(),
                serde_json::json!(packet_stats.vm_tx_drain_burst_2_3),
            );
            object.insert(
                "vm_tx_drain_burst_4_7".to_string(),
                serde_json::json!(packet_stats.vm_tx_drain_burst_4_7),
            );
            object.insert(
                "vm_tx_drain_burst_8_15".to_string(),
                serde_json::json!(packet_stats.vm_tx_drain_burst_8_15),
            );
            object.insert(
                "vm_tx_drain_burst_16_plus".to_string(),
                serde_json::json!(packet_stats.vm_tx_drain_burst_16_plus),
            );
            object.insert(
                "vm_tx_active_mask_1".to_string(),
                serde_json::json!(packet_stats.vm_tx_active_mask_1),
            );
            object.insert(
                "vm_tx_active_mask_2_3".to_string(),
                serde_json::json!(packet_stats.vm_tx_active_mask_2_3),
            );
            object.insert(
                "vm_tx_active_mask_4_7".to_string(),
                serde_json::json!(packet_stats.vm_tx_active_mask_4_7),
            );
            object.insert(
                "vm_tx_active_mask_8_plus".to_string(),
                serde_json::json!(packet_stats.vm_tx_active_mask_8_plus),
            );
            object.insert(
                "vm_tx_active_hint_cleared_lanes".to_string(),
                serde_json::json!(packet_stats.vm_tx_active_hint_cleared_lanes),
            );
            object.insert(
                "vm_tx_active_hint_reactivated_lanes".to_string(),
                serde_json::json!(packet_stats.vm_tx_active_hint_reactivated_lanes),
            );
            object.insert(
                "vm_tx_lane_occupancy_1".to_string(),
                serde_json::json!(packet_stats.vm_tx_lane_occupancy_1),
            );
            object.insert(
                "vm_tx_lane_occupancy_2_3".to_string(),
                serde_json::json!(packet_stats.vm_tx_lane_occupancy_2_3),
            );
            object.insert(
                "vm_tx_lane_occupancy_4_7".to_string(),
                serde_json::json!(packet_stats.vm_tx_lane_occupancy_4_7),
            );
            object.insert(
                "vm_tx_lane_occupancy_8_15".to_string(),
                serde_json::json!(packet_stats.vm_tx_lane_occupancy_8_15),
            );
            object.insert(
                "vm_tx_lane_occupancy_16_plus".to_string(),
                serde_json::json!(packet_stats.vm_tx_lane_occupancy_16_plus),
            );
            object.insert(
                "vm_tx_retained_buf_frames".to_string(),
                serde_json::json!(packet_stats.vm_tx_retained_buf_frames),
            );
            object.insert(
                "vm_tx_ring_buf_frames".to_string(),
                serde_json::json!(packet_stats.vm_tx_ring_buf_frames),
            );
            object.insert(
                "vm_tx_host_released_retained_frames".to_string(),
                serde_json::json!(packet_stats.vm_tx_host_released_retained_frames),
            );
            object.insert(
                "vm_tx_retained_tail_early_commit_calls".to_string(),
                serde_json::json!(packet_stats.vm_tx_retained_tail_early_commit_calls),
            );
            object.insert(
                "vm_tx_retained_tail_early_commit_lanes".to_string(),
                serde_json::json!(packet_stats.vm_tx_retained_tail_early_commit_lanes),
            );
            object.insert(
                "vm_tx_retained_tail_early_commit_frames".to_string(),
                serde_json::json!(packet_stats.vm_tx_retained_tail_early_commit_frames),
            );
            object.insert(
                "vm_tx_retained_lease_blocked_ring_frames".to_string(),
                serde_json::json!(packet_stats.vm_tx_retained_lease_blocked_ring_frames),
            );
            object.insert(
                "vm_tx_global_staged_passes".to_string(),
                serde_json::json!(packet_stats.vm_tx_global_staged_passes),
            );
            object.insert(
                "vm_tx_global_staged_full_passes".to_string(),
                serde_json::json!(packet_stats.vm_tx_global_staged_full_passes),
            );
            object.insert(
                "vm_tx_global_staged_frames".to_string(),
                serde_json::json!(packet_stats.vm_tx_global_staged_frames),
            );
            object.insert(
                "vm_tx_global_staged_sources".to_string(),
                serde_json::json!(packet_stats.vm_tx_global_staged_sources),
            );
            object.insert(
                "vm_tx_global_staged_max_frames".to_string(),
                serde_json::json!(packet_stats.vm_tx_global_staged_max_frames),
            );
            object.insert(
                "vm_tx_retained_sweep_rounds".to_string(),
                serde_json::json!(packet_stats.vm_tx_retained_sweep_rounds),
            );
            object.insert(
                "vm_tx_retained_sweep_multi_round_passes".to_string(),
                serde_json::json!(packet_stats.vm_tx_retained_sweep_multi_round_passes),
            );
            object.insert(
                "vm_tx_retained_sweep_max_rounds".to_string(),
                serde_json::json!(packet_stats.vm_tx_retained_sweep_max_rounds),
            );
            object.insert(
                "timing_source_drain_calls".to_string(),
                serde_json::json!(packet_stats.timing_source_drain_calls),
            );
            object.insert(
                "timing_source_drain_cycles".to_string(),
                serde_json::json!(packet_stats.timing_source_drain_cycles),
            );
            object.insert(
                "timing_route_calls".to_string(),
                serde_json::json!(packet_stats.timing_route_calls),
            );
            object.insert(
                "timing_route_cycles".to_string(),
                serde_json::json!(packet_stats.timing_route_cycles),
            );
            object.insert(
                "timing_route_target_lookup_calls".to_string(),
                serde_json::json!(packet_stats.timing_route_target_lookup_calls),
            );
            object.insert(
                "timing_route_target_lookup_cycles".to_string(),
                serde_json::json!(packet_stats.timing_route_target_lookup_cycles),
            );
            object.insert(
                "timing_route_rx_lane_select_calls".to_string(),
                serde_json::json!(packet_stats.timing_route_rx_lane_select_calls),
            );
            object.insert(
                "timing_route_rx_lane_select_cycles".to_string(),
                serde_json::json!(packet_stats.timing_route_rx_lane_select_cycles),
            );
            object.insert(
                "timing_route_direct_queue_calls".to_string(),
                serde_json::json!(packet_stats.timing_route_direct_queue_calls),
            );
            object.insert(
                "timing_route_direct_queue_cycles".to_string(),
                serde_json::json!(packet_stats.timing_route_direct_queue_cycles),
            );
            object.insert(
                "timing_route_direct_flush_calls".to_string(),
                serde_json::json!(packet_stats.timing_route_direct_flush_calls),
            );
            object.insert(
                "timing_route_direct_flush_cycles".to_string(),
                serde_json::json!(packet_stats.timing_route_direct_flush_cycles),
            );
            object.insert(
                "timing_rx_flush_calls".to_string(),
                serde_json::json!(packet_stats.timing_rx_flush_calls),
            );
            object.insert(
                "timing_rx_flush_cycles".to_string(),
                serde_json::json!(packet_stats.timing_rx_flush_cycles),
            );
            object.insert(
                "timing_release_calls".to_string(),
                serde_json::json!(packet_stats.timing_release_calls),
            );
            object.insert(
                "timing_release_cycles".to_string(),
                serde_json::json!(packet_stats.timing_release_cycles),
            );
            object.insert(
                "vm_tx_callback_calls".to_string(),
                serde_json::json!(packet_stats.vm_tx_callback_calls),
            );
            object.insert(
                "local_target_direct_lane_batch_flushes".to_string(),
                serde_json::json!(packet_stats.local_target_direct_lane_batch_flushes),
            );
            object.insert(
                "local_target_direct_lane_batch_frames".to_string(),
                serde_json::json!(packet_stats.local_target_direct_lane_batch_frames),
            );
            object.insert(
                "local_target_direct_lane_batch_fallbacks".to_string(),
                serde_json::json!(packet_stats.local_target_direct_lane_batch_fallbacks),
            );
            object.insert(
                "local_target_direct_lane_batch_end_flushes".to_string(),
                serde_json::json!(packet_stats.local_target_direct_lane_batch_end_flushes),
            );
            object.insert(
                "local_target_direct_lane_batch_end_frames".to_string(),
                serde_json::json!(packet_stats.local_target_direct_lane_batch_end_frames),
            );
            object.insert(
                "local_target_direct_lane_batch_target_switch_flushes".to_string(),
                serde_json::json!(
                    packet_stats.local_target_direct_lane_batch_target_switch_flushes
                ),
            );
            object.insert(
                "local_target_direct_lane_batch_target_switch_frames".to_string(),
                serde_json::json!(packet_stats.local_target_direct_lane_batch_target_switch_frames),
            );
            object.insert(
                "local_target_direct_lane_batch_fallback_flushes".to_string(),
                serde_json::json!(packet_stats.local_target_direct_lane_batch_fallback_flushes),
            );
            object.insert(
                "local_target_direct_lane_batch_fallback_frames".to_string(),
                serde_json::json!(packet_stats.local_target_direct_lane_batch_fallback_frames),
            );
            object.insert(
                "local_target_direct_lane_batch_broadcast_flushes".to_string(),
                serde_json::json!(packet_stats.local_target_direct_lane_batch_broadcast_flushes),
            );
            object.insert(
                "local_target_direct_lane_batch_broadcast_frames".to_string(),
                serde_json::json!(packet_stats.local_target_direct_lane_batch_broadcast_frames),
            );
            object.insert(
                "local_target_direct_lane_batch_lane_full_flushes".to_string(),
                serde_json::json!(packet_stats.local_target_direct_lane_batch_lane_full_flushes),
            );
            object.insert(
                "local_target_direct_lane_batch_lane_full_frames".to_string(),
                serde_json::json!(packet_stats.local_target_direct_lane_batch_lane_full_frames),
            );
            object.insert(
                "vm_tx_callback_full_flushes".to_string(),
                serde_json::json!(packet_stats.vm_tx_callback_full_flushes),
            );
            object.insert(
                "vm_tx_callback_frames".to_string(),
                serde_json::json!(packet_stats.vm_tx_callback_frames),
            );
            object.insert(
                "vm_tx_callback_max_frames".to_string(),
                serde_json::json!(packet_stats.vm_tx_callback_max_frames),
            );
            object.insert(
                "vm_tx_callback_tcp_data_frames".to_string(),
                serde_json::json!(packet_stats.vm_tx_callback_tcp_data_frames),
            );
            object.insert(
                "vm_tx_callback_tcp_control_frames".to_string(),
                serde_json::json!(packet_stats.vm_tx_callback_tcp_control_frames),
            );
            object.insert(
                "vm_tx_callback_non_tcp_frames".to_string(),
                serde_json::json!(packet_stats.vm_tx_callback_non_tcp_frames),
            );
            object.insert(
                "vm_tx_callback_tcp_data_batches".to_string(),
                serde_json::json!(packet_stats.vm_tx_callback_tcp_data_batches),
            );
            object.insert(
                "vm_tx_callback_tcp_data_max_frames".to_string(),
                serde_json::json!(packet_stats.vm_tx_callback_tcp_data_max_frames),
            );
            object.insert(
                "vm_tx_tail_commit_calls".to_string(),
                serde_json::json!(packet_stats.vm_tx_tail_commit_calls),
            );
            object.insert(
                "vm_tx_tail_commit_lanes".to_string(),
                serde_json::json!(packet_stats.vm_tx_tail_commit_lanes),
            );
            object.insert(
                "borrowed_local_bytes".to_string(),
                serde_json::json!(packet_stats.borrowed_local_bytes),
            );
            object.insert(
                "local_target_batch_flushes".to_string(),
                serde_json::json!(packet_stats.local_target_batch_flushes),
            );
            object.insert(
                "local_target_batch_full_flushes".to_string(),
                serde_json::json!(packet_stats.local_target_batch_full_flushes),
            );
            object.insert(
                "local_target_batch_target_overflows".to_string(),
                serde_json::json!(packet_stats.local_target_batch_target_overflows),
            );
            object.insert(
                "local_target_batch_frames".to_string(),
                serde_json::json!(packet_stats.local_target_batch_frames),
            );
            object.insert(
                "local_target_batch_max_frames".to_string(),
                serde_json::json!(packet_stats.local_target_batch_max_frames),
            );
            object.insert(
                "local_target_batch_1".to_string(),
                serde_json::json!(packet_stats.local_target_batch_1),
            );
            object.insert(
                "local_target_batch_2_3".to_string(),
                serde_json::json!(packet_stats.local_target_batch_2_3),
            );
            object.insert(
                "local_target_batch_4_7".to_string(),
                serde_json::json!(packet_stats.local_target_batch_4_7),
            );
            object.insert(
                "local_target_batch_8_15".to_string(),
                serde_json::json!(packet_stats.local_target_batch_8_15),
            );
            object.insert(
                "local_target_batch_16_plus".to_string(),
                serde_json::json!(packet_stats.local_target_batch_16_plus),
            );
            object.insert(
                "local_target_batch_tcp_data_frames".to_string(),
                serde_json::json!(packet_stats.local_target_batch_tcp_data_frames),
            );
            object.insert(
                "local_target_batch_tcp_control_frames".to_string(),
                serde_json::json!(packet_stats.local_target_batch_tcp_control_frames),
            );
            object.insert(
                "local_target_batch_non_tcp_frames".to_string(),
                serde_json::json!(packet_stats.local_target_batch_non_tcp_frames),
            );
            object.insert(
                "local_target_batch_tcp_data_batches".to_string(),
                serde_json::json!(packet_stats.local_target_batch_tcp_data_batches),
            );
            object.insert(
                "local_target_batch_tcp_data_max_frames".to_string(),
                serde_json::json!(packet_stats.local_target_batch_tcp_data_max_frames),
            );
            object.insert(
                "rx_batch_calls".to_string(),
                serde_json::json!(packet_stats.rx_batch_calls),
            );
            object.insert(
                "rx_batch_frames".to_string(),
                serde_json::json!(packet_stats.rx_batch_frames),
            );
            object.insert(
                "rx_batch_max".to_string(),
                serde_json::json!(packet_stats.rx_batch_max),
            );
            object.insert(
                "rx_batch_1".to_string(),
                serde_json::json!(packet_stats.rx_batch_1),
            );
            object.insert(
                "rx_batch_2_3".to_string(),
                serde_json::json!(packet_stats.rx_batch_2_3),
            );
            object.insert(
                "rx_batch_4_7".to_string(),
                serde_json::json!(packet_stats.rx_batch_4_7),
            );
            object.insert(
                "rx_batch_8_15".to_string(),
                serde_json::json!(packet_stats.rx_batch_8_15),
            );
            object.insert(
                "rx_batch_16_plus".to_string(),
                serde_json::json!(packet_stats.rx_batch_16_plus),
            );
            object.insert(
                "rx_backend_lock_acquires".to_string(),
                serde_json::json!(packet_stats.rx_backend_lock_acquires),
            );
            object.insert(
                "rx_backend_lock_zero_delivery".to_string(),
                serde_json::json!(packet_stats.rx_backend_lock_zero_delivery),
            );
            object.insert(
                "rx_backend_lock_lane_flushes".to_string(),
                serde_json::json!(packet_stats.rx_backend_lock_lane_flushes),
            );
            object.insert(
                "rx_staged_lane_flushes".to_string(),
                serde_json::json!(packet_stats.rx_staged_lane_flushes),
            );
            object.insert(
                "rx_staged_head_publishes".to_string(),
                serde_json::json!(packet_stats.rx_staged_head_publishes),
            );
            object.insert(
                "rx_staged_head_publish_failures".to_string(),
                serde_json::json!(packet_stats.rx_staged_head_publish_failures),
            );
            object.insert(
                "rx_staged_published_frames".to_string(),
                serde_json::json!(packet_stats.rx_staged_published_frames),
            );
            object.insert(
                "rx_lane_batch_full_flushes".to_string(),
                serde_json::json!(packet_stats.rx_lane_batch_full_flushes),
            );
            object.insert(
                "rx_release_scans".to_string(),
                serde_json::json!(packet_stats.rx_release_scans),
            );
            object.insert(
                "rx_release_scan_skips".to_string(),
                serde_json::json!(packet_stats.rx_release_scan_skips),
            );
            object.insert(
                "external_tx_purged_frames".to_string(),
                serde_json::json!(packet_stats.external_tx_purged_frames),
            );
            object.insert(
                "external_tx_purged_bytes".to_string(),
                serde_json::json!(packet_stats.external_tx_purged_bytes),
            );
            object.insert(
                "local_rx_retry_purged_frames".to_string(),
                serde_json::json!(packet_stats.local_rx_retry_purged_frames),
            );
            object.insert(
                "rx_lane_delivered_frames".to_string(),
                serde_json::json!(packet_stats.rx_lane_delivered_frames),
            );
            object.insert(
                "external_rx_lane_delivered_frames".to_string(),
                serde_json::json!(packet_stats.external_rx_lane_delivered_frames),
            );
            object.insert(
                "local_rx_lane_delivered_frames".to_string(),
                serde_json::json!(packet_stats.local_rx_lane_delivered_frames),
            );
            object.insert(
                "external_copied_frames".to_string(),
                serde_json::json!(packet_stats.external_copied_frames),
            );
            object.insert(
                "external_copied_bytes".to_string(),
                serde_json::json!(packet_stats.external_copied_bytes),
            );
            object.insert(
                "external_tx_pool_hits".to_string(),
                serde_json::json!(packet_stats.external_tx_pool_hits),
            );
            object.insert(
                "external_tx_pool_misses".to_string(),
                serde_json::json!(packet_stats.external_tx_pool_misses),
            );
            object.insert(
                "external_tx_pool_grows".to_string(),
                serde_json::json!(packet_stats.external_tx_pool_grows),
            );
            object.insert(
                "external_tx_pool_returns".to_string(),
                serde_json::json!(packet_stats.external_tx_pool_returns),
            );
            object.insert(
                "external_tx_pool_drops".to_string(),
                serde_json::json!(packet_stats.external_tx_pool_drops),
            );
            object.insert(
                "external_tx_pool_high_water".to_string(),
                serde_json::json!(packet_stats.external_tx_pool_high_water),
            );
            object.insert(
                "local_rx_retry_enqueued_frames".to_string(),
                serde_json::json!(packet_stats.local_rx_retry_enqueued_frames),
            );
            object.insert(
                "local_rx_retry_copied_frames".to_string(),
                serde_json::json!(packet_stats.local_rx_retry_copied_frames),
            );
            object.insert(
                "local_rx_retry_copied_bytes".to_string(),
                serde_json::json!(packet_stats.local_rx_retry_copied_bytes),
            );
            object.insert(
                "local_rx_retry_delivered_frames".to_string(),
                serde_json::json!(packet_stats.local_rx_retry_delivered_frames),
            );
            object.insert(
                "local_rx_retry_dropped_frames".to_string(),
                serde_json::json!(packet_stats.local_rx_retry_dropped_frames),
            );
            object.insert(
                "local_rx_retry_high_water".to_string(),
                serde_json::json!(packet_stats.local_rx_retry_high_water),
            );
            object.insert(
                "local_rx_retry_pool_hits".to_string(),
                serde_json::json!(packet_stats.local_rx_retry_pool_hits),
            );
            object.insert(
                "local_rx_retry_pool_misses".to_string(),
                serde_json::json!(packet_stats.local_rx_retry_pool_misses),
            );
            object.insert(
                "local_rx_retry_pool_grows".to_string(),
                serde_json::json!(packet_stats.local_rx_retry_pool_grows),
            );
            object.insert(
                "local_rx_retry_pool_returns".to_string(),
                serde_json::json!(packet_stats.local_rx_retry_pool_returns),
            );
            object.insert(
                "local_rx_retry_pool_drops".to_string(),
                serde_json::json!(packet_stats.local_rx_retry_pool_drops),
            );
            object.insert(
                "local_rx_retry_pool_high_water".to_string(),
                serde_json::json!(packet_stats.local_rx_retry_pool_high_water),
            );
            object.insert(
                "rx_wake_active_suppressed".to_string(),
                serde_json::json!(packet_stats.rx_wake_active_suppressed),
            );
            object.insert(
                "rx_wake_fast_suppressed".to_string(),
                serde_json::json!(packet_stats.rx_wake_fast_suppressed),
            );
            object.insert(
                "tx_space_wake_active_suppressed".to_string(),
                serde_json::json!(packet_stats.tx_space_wake_active_suppressed),
            );
            object.insert(
                "rx_wake_pending_suppressed".to_string(),
                serde_json::json!(packet_stats.rx_wake_pending_suppressed),
            );
            object.insert(
                "tx_space_wake_pending_suppressed".to_string(),
                serde_json::json!(packet_stats.tx_space_wake_pending_suppressed),
            );
            object.insert(
                "rx_wake_zero_core".to_string(),
                serde_json::json!(packet_stats.rx_wake_zero_core),
            );
            object.insert(
                "tx_space_wake_zero_core".to_string(),
                serde_json::json!(packet_stats.tx_space_wake_zero_core),
            );
            object.insert(
                "progress_requests".to_string(),
                serde_json::json!(packet_stats.progress_requests),
            );
            object.insert(
                "progress_rx_requests".to_string(),
                serde_json::json!(packet_stats.progress_rx_requests),
            );
            object.insert(
                "progress_tx_space_requests".to_string(),
                serde_json::json!(packet_stats.progress_tx_space_requests),
            );
            object.insert(
                "progress_requests_coalesced".to_string(),
                serde_json::json!(packet_stats.progress_requests_coalesced),
            );
            object.insert(
                "inline_progress_publications".to_string(),
                serde_json::json!(packet_stats.inline_progress_publications),
            );
            object.insert(
                "inline_progress_lane_publications".to_string(),
                serde_json::json!(packet_stats.inline_progress_lane_publications),
            );
            object.insert(
                "inline_progress_global_fallback_publications".to_string(),
                serde_json::json!(packet_stats.inline_progress_global_fallback_publications),
            );
            object.insert(
                "inline_progress_packet_rx_publications".to_string(),
                serde_json::json!(packet_stats.inline_progress_packet_rx_publications),
            );
            object.insert(
                "inline_progress_packet_tx_space_publications".to_string(),
                serde_json::json!(packet_stats.inline_progress_packet_tx_space_publications),
            );
            object.insert(
                "inline_progress_invalid_snapshots".to_string(),
                serde_json::json!(packet_stats.inline_progress_invalid_snapshots),
            );
            object.insert(
                "rx_progress_nonempty_suppressed".to_string(),
                serde_json::json!(packet_stats.rx_progress_nonempty_suppressed),
            );
            object.insert(
                "flow_hashable_frames".to_string(),
                serde_json::json!(packet_stats.flow_hashable_frames),
            );
            object.insert(
                "flow_unhashable_frames".to_string(),
                serde_json::json!(packet_stats.flow_unhashable_frames),
            );
            object.insert(
                "flow_table_recomputes".to_string(),
                serde_json::json!(packet_stats.flow_table_recomputes),
            );
            object.insert(
                "flow_hint_valid_frames".to_string(),
                serde_json::json!(packet_stats.flow_hint_valid_frames),
            );
            object.insert(
                "flow_hint_bad_frames".to_string(),
                serde_json::json!(packet_stats.flow_hint_bad_frames),
            );
            object.insert(
                "flow_hint_missing_frames".to_string(),
                serde_json::json!(packet_stats.flow_hint_missing_frames),
            );
            object.insert(
                "flow_hint_cached_frames".to_string(),
                serde_json::json!(packet_stats.flow_hint_cached_frames),
            );
            object.insert(
                "flow_state_hits".to_string(),
                serde_json::json!(packet_stats.flow_state_hits),
            );
            object.insert(
                "flow_state_new_syn".to_string(),
                serde_json::json!(packet_stats.flow_state_new_syn),
            );
            object.insert(
                "flow_state_hash_fallback".to_string(),
                serde_json::json!(packet_stats.flow_state_hash_fallback),
            );
            object.insert(
                "flow_state_high_water".to_string(),
                serde_json::json!(packet_stats.flow_state_high_water),
            );
            object.insert(
                "flow_state_evictions".to_string(),
                serde_json::json!(packet_stats.flow_state_evictions),
            );
            object.insert(
                "flow_lane_assignments".to_string(),
                serde_json::json!(packet_stats.flow_lane_assignments),
            );
            object.insert(
                "vm_rx_copied_frames".to_string(),
                serde_json::json!(packet_stats.vm_rx_copied_frames),
            );
            object.insert(
                "vm_rx_copied_bytes".to_string(),
                serde_json::json!(packet_stats.vm_rx_copied_bytes),
            );
            object.insert(
                "local_rx_copied_frames".to_string(),
                serde_json::json!(packet_stats.local_rx_copied_frames),
            );
            object.insert(
                "local_rx_copied_bytes".to_string(),
                serde_json::json!(packet_stats.local_rx_copied_bytes),
            );
            object.insert(
                "external_rx_copied_frames".to_string(),
                serde_json::json!(packet_stats.external_rx_copied_frames),
            );
            object.insert(
                "external_rx_copied_bytes".to_string(),
                serde_json::json!(packet_stats.external_rx_copied_bytes),
            );
            object.insert(
                "external_tx_borrowed_direct_frames".to_string(),
                serde_json::json!(packet_stats.external_tx_borrowed_direct_frames),
            );
            object.insert(
                "external_tx_borrowed_direct_bytes".to_string(),
                serde_json::json!(packet_stats.external_tx_borrowed_direct_bytes),
            );
            object.insert(
                "external_tx_borrowed_direct_bursts".to_string(),
                serde_json::json!(packet_stats.external_tx_borrowed_direct_bursts),
            );
            object.insert(
                "external_tx_borrowed_direct_partial_bursts".to_string(),
                serde_json::json!(packet_stats.external_tx_borrowed_direct_partial_bursts),
            );
            object.insert(
                "lane_progress_requests".to_string(),
                serde_json::json!(packet_stats.lane_progress_requests),
            );
            object.insert(
                "lane_progress_rx_requests".to_string(),
                serde_json::json!(packet_stats.lane_progress_rx_requests),
            );
            object.insert(
                "lane_progress_tx_space_requests".to_string(),
                serde_json::json!(packet_stats.lane_progress_tx_space_requests),
            );
            object.insert(
                "fallback_progress_requests".to_string(),
                serde_json::json!(packet_stats.fallback_progress_requests),
            );
            object.insert(
                "zero_core_preferred_wakes".to_string(),
                serde_json::json!(packet_stats.zero_core_preferred_wakes),
            );
        }
        let packet_timer_deadlines = serde_json::json!({
            "due_observations": self.runtime_timer_due_observations,
            "wake_enqueues": self.runtime_timer_wake_enqueues,
            "invalid_snapshots": self.runtime_timer_invalid_snapshots,
            "duplicate_due_suppressed": self.runtime_timer_duplicate_due_suppressed,
        });
        let runtime_progress = serde_json::json!({
            "publications": self.runtime_progress_publications,
            "packet_rx_publications": self.runtime_progress_packet_rx_publications,
            "packet_tx_space_publications": self.runtime_progress_packet_tx_space_publications,
            "packet_timer_publications": self.runtime_progress_packet_timer_publications,
            "invalid_snapshots": self.runtime_progress_invalid_snapshots,
            "lane_publications": self.runtime_progress_lane_publications,
            "global_fallback_publications": self.runtime_progress_global_fallback_publications,
            "packet_rx_lane_publications": self.runtime_progress_packet_rx_lane_publications,
            "packet_tx_space_lane_publications": self.runtime_progress_packet_tx_space_lane_publications,
            "packet_timer_lane_publications": self.runtime_progress_packet_timer_lane_publications,
        });
        let fast_pass_timing = fast_pass_timing_json(self.fast_pass_timing, host_tsc_khz);
        let mut runtime_congestion = runtime_congestion_stats_json(self.runtime_congestion_stats);
        if let serde_json::Value::Object(map) = &mut runtime_congestion {
            map.insert(
                "packet_residency_enabled".to_string(),
                serde_json::Value::Bool(self.packet_residency_enabled),
            );
            map.insert(
                "packet_residency_hold_us".to_string(),
                serde_json::Value::from(self.packet_residency_hold.as_micros() as u64),
            );
        }
        let core_policy = serde_json::to_value(self.orchestrator.policy_counters())
            .unwrap_or(serde_json::Value::Null);
        let now = std::time::Instant::now();
        let active_kflux_core_backoffs = self
            .kflux_core_backoff_until
            .values()
            .filter(|deadline| **deadline > now)
            .count();
        let mut quarantined_cores: Vec<_> = self.kflux_quarantined_cores.iter().copied().collect();
        quarantined_cores.sort_unstable();
        let kflux = serde_json::json!({
            "async_grant_timeouts": self.kflux_async_grant_timeouts,
            "cancel_timeouts": self.kflux_cancel_timeouts,
            "late_activate_after_cancel": self.kflux_late_activate_after_cancel,
            "backend_faults": self.kflux_backend_faults,
            "quarantined_cores": quarantined_cores,
            "waiter_not_ready_deferrals": self.kflux_waiter_not_ready_deferrals,
            "unaccepted_command_deferrals": self.kflux_unaccepted_command_deferrals,
            "core_backoff_blocks": self.kflux_core_backoff_blocks,
            "active_core_backoffs": active_kflux_core_backoffs,
            "pending_async_grants": self.pending_grants.len(),
        });

        ApiResponse::ok_with_data(
            "Fluxion status",
            serde_json::json!({
                "daemon_uuid": self.daemon_uuid,
                "dataplane_core": self.dp_core,
                "control_core": self.ctrl_core,
                "host_tsc_khz": host_tsc_khz,
                "host_tsc_freq_hz": host_tsc_freq_hz,
                "kflux_available": self.kflux.is_some(),
                "policy_paused": self.policy_paused,
                "warm_pool_enabled": self.warm_pool.is_enabled(),
                "warm_pool_ready": self.warm_pool.len(),
                "fast_pass_executions": self.fast_pass_executions,
                "slow_pass_executions": self.slow_pass_executions,
                "slow_pass_cycles": self.slow_pass_cycles,
                "fast_pass_timing": fast_pass_timing,
                "policy_timing": self.policy_timing,
                "policy_stage_packet_passes": self.policy_stage_packet_passes,
                "forced_vcpu_stops": self.forced_vcpu_stops,
                "host_wait_core_releases": self.host_wait_core_releases,
                "fixed_capacity_policy_skips": self.fixed_capacity_policy_skips,
                "policy_plan_executions": self.policy_plan_executions,
                "policy_plan_decisions": self.policy_plan_decisions,
                "num_vm_cores": self.vm_cores.len(),
                "vm_cores": self.vm_cores,
                "num_vms": self.vms.len() + self.stopped_vms.len(),
                "stopped_vms": self.stopped_vms.len(),
                "recycling_vms": self.warm_pool.recycling(),
                "running_vms": self.vms.iter().filter(|vm| vm.status == VmStatus::Running).count(),
                "boot_pending_vms": self.vms.iter().filter(|vm| vm.status == VmStatus::BootPending).count(),
                "faulted_vms": self.vms.iter().filter(|vm| vm.status == VmStatus::Faulted).count(),
                "packet_service": packet_service,
                "core_policy": core_policy,
                "kflux": kflux,
                "packet_timer_deadlines": packet_timer_deadlines,
                "runtime_progress": runtime_progress,
                "runtime_congestion": runtime_congestion,
                "packet_vms": packet_vms,
                "dpdk": dpdk_stats,
            }),
        )
    }

    #[doc(hidden)]
    pub fn cmd_park(&mut self, vm_id: VmId, vcpu_id: usize) -> ApiResponse {
        let vm_idx = match self.vms.iter().position(|vm| vm.id == vm_id) {
            Some(vm_idx) => vm_idx,
            None => return ApiResponse::error(format!("VM {vm_id} not found")),
        };

        if self.vms[vm_idx].status == VmStatus::Faulted {
            return ApiResponse::error(format!("VM {vm_id} is faulted; destroy it before reuse"));
        }

        if !self.vms[vm_idx].is_running() {
            return ApiResponse::error(format!("VM {vm_id} is not running"));
        }

        // Bounds check
        if vcpu_id >= self.vms[vm_idx].config.num_vcpus {
            return ApiResponse::error(format!(
                "vCPU {vcpu_id} does not exist (VM has {} vCPUs)",
                self.vms[vm_idx].config.num_vcpus
            ));
        }

        let core_id = self.vms[vm_idx].control.core_assignment(vcpu_id);
        let request = if self.kflux.is_some() {
            self.vms[vm_idx].publish_forced_park(vcpu_id)
        } else {
            self.vms[vm_idx].request_forced_park(vcpu_id)
        };
        match request {
            Ok(()) => {
                // The guest also polls for the request, so a missed interrupt
                // only delays it.
                if let Some(core_id) = core_id
                    && self.kflux.is_some()
                {
                    self.deliver_kflux_forced_preempt(vm_idx, vcpu_id, core_id);
                }
                ApiResponse::ok(format!("Park requested for VM {vm_id} vCPU {vcpu_id}"))
            }
            Err(e) => ApiResponse::error(format!(
                "Cannot park VM {vm_id} vCPU {vcpu_id} from {:?}: {e:?}",
                self.vms[vm_idx].control.vcpu_state(vcpu_id)
            )),
        }
    }

    #[doc(hidden)]
    pub fn cmd_deschedule(&mut self, vm_id: VmId, vcpu_id: usize) -> ApiResponse {
        let vm_idx = match self.vms.iter().position(|vm| vm.id == vm_id) {
            Some(idx) => idx,
            None => return ApiResponse::error(format!("VM {vm_id} not found")),
        };

        if self.vms[vm_idx].status == VmStatus::Faulted {
            return ApiResponse::error(format!("VM {vm_id} is faulted; destroy it before reuse"));
        }

        if !self.vms[vm_idx].is_running() {
            return ApiResponse::error(format!("VM {vm_id} is not running"));
        }

        if vcpu_id >= self.vms[vm_idx].config.num_vcpus {
            return ApiResponse::error(format!(
                "vCPU {vcpu_id} does not exist (VM has {} vCPUs)",
                self.vms[vm_idx].config.num_vcpus
            ));
        }

        let (VcpuState::Active(core_id) | VcpuState::Parking(core_id)) =
            self.vms[vm_idx].control.vcpu_state(vcpu_id)
        else {
            return ApiResponse::error(format!(
                "Cannot deschedule VM {vm_id} vCPU {vcpu_id} from {:?}",
                self.vms[vm_idx].control.vcpu_state(vcpu_id)
            ));
        };

        let started_tsc = host_tsc_now_fence();
        if !self.release_core_and_wait(vm_idx, vcpu_id, core_id) {
            return ApiResponse::error(format!(
                "Timed out descheduling VM {vm_id} vCPU {vcpu_id}; state={:?}",
                self.vms[vm_idx].control.vcpu_state(vcpu_id)
            ));
        }

        let release_ok = if self.kflux.is_some() {
            // If the vCPU left during a wait on the host, kFlux notices on the core itself
            // that it is free. That can take a few milliseconds while another program
            // runs there.
            self.wait_for_kflux_core_released(core_id, HANDOFF_COMMAND_TIMEOUT)
        } else if self.vms[vm_idx].control.vcpu_state(vcpu_id) == VcpuState::Detached {
            // Its thread is on the control core already.
            true
        } else {
            self.unpin_vcpu_from_vm_pool(vm_idx, vcpu_id)
        };

        let finished_tsc = host_tsc_now_fence();
        let elapsed_ns = self.host_tsc_delta_ns(finished_tsc, started_tsc);
        if !release_ok {
            return ApiResponse::error(format!(
                "VM {vm_id} vCPU {vcpu_id} left the guest but did not release its host core"
            ));
        }

        ApiResponse::ok_with_data(
            format!("Descheduled VM {vm_id} vCPU {vcpu_id}"),
            serde_json::json!({
                "elapsed_ns": elapsed_ns,
                "start_tsc": started_tsc,
                "end_tsc": finished_tsc,
                "host_tsc_khz": self.host_tsc_khz.get(),
                "timing_source": "host_tsc_now_fence",
                "state": format!("{:?}", self.vms[vm_idx].control.vcpu_state(vcpu_id)),
                "kflux": self.kflux.is_some(),
            }),
        )
    }

    /// Collect metrics from all running VMs.
    fn collect_metrics(&mut self) -> Vec<VmMetrics> {
        let mut metrics = Vec::new();
        let host_now_tsc = host_tsc_now_fence();
        self.observe_time_slice_interrupts(host_now_tsc);
        // Boot-transient pressure suppression. A VM
        // within its warmup grace window after status→Running is tagged
        // `is_warming_up=true`, causing `plan_reallocations` to skip elastic
        // admission beyond the guaranteed floor while startup metrics settle.
        // Donor eligibility stays governed by the normal pressure and
        // reclaim-safety checks.
        let warmup_grace =
            std::time::Duration::from_millis(self.orchestrator.config().needer_warmup_grace_ms);
        for vm_idx in 0..self.vms.len() {
            let vm_id = self.vms[vm_idx].id;
            if self.vms[vm_idx].is_schedulable() {
                // `unwrap_or(true)` safely treats a VM without a
                // running_since timestamp as still warming up.
                let startup_pending = self.vms[vm_idx].status == VmStatus::BootPending;
                let is_warming_up = !startup_pending
                    && self.vms[vm_idx]
                        .running_since
                        .map(|t| t.elapsed() < warmup_grace)
                        .unwrap_or(true);
                let mut metric = self.orchestrator.read_vm_metrics(
                    vm_id,
                    self.vms[vm_idx].priority,
                    self.vms[vm_idx].scheduling(),
                    &self.vms[vm_idx].control,
                    self.vms[vm_idx].vm.tsc_offsets(),
                    self.host_tsc_khz.get(),
                    is_warming_up,
                    startup_pending,
                );
                let external_wake_pending = self.pending_network_wake_for_vm(vm_id);
                metric.external_wake_pending = external_wake_pending;
                let congestion =
                    self.packet_congestion_for_vm(vm_idx, host_now_tsc, external_wake_pending);
                metric.set_runtime_congestion(congestion);
                self.interrupt_for_waiting_work(vm_idx, &metric, host_now_tsc);
                self.observe_recent_yield(&metric);
                metrics.push(metric);
            }
        }
        metrics
    }

    fn can_skip_fixed_capacity_policy(&self, metrics: &[VmMetrics]) -> bool {
        self.pending_grants.is_empty() && Self::metrics_are_fixed_full_capacity(metrics)
    }

    fn metrics_are_fixed_full_capacity(metrics: &[VmMetrics]) -> bool {
        !metrics.is_empty()
            && metrics.iter().all(|metric| {
                !metric.startup_pending
                    && metric.num_vcpus > 0
                    && metric.guaranteed_cores >= metric.num_vcpus
                    && metric.active_core_count >= metric.num_vcpus
            })
    }

    #[doc(hidden)]
    pub fn cleanup_stopped_vms(&mut self) {
        let mut unregister_ids = Vec::new();
        let mut stopped_ids = Vec::new();
        let mut stopping_ids = Vec::new();
        for vm in &mut self.vms {
            let stopped = vm.status == VmStatus::Running && !vm.is_running();
            if !stopped && vm.status != VmStatus::Faulted {
                continue;
            }
            // A grant that is under way looks the VM up when it arrives.
            let in_grant = (self.pending_grants.iter()).any(|grant| grant.involves(vm.id));
            if !vm.try_reap_vcpu_threads() || (stopped && in_grant) {
                stopping_ids.push(vm.id);
                continue;
            }
            vm.close_core_usage();
            if stopped {
                stopped_ids.push(vm.id);
            } else {
                unregister_ids.push(vm.id);
                debug!(vm_id = vm.id, "Faulted VM reaped after shutdown");
            }
        }
        for vm_id in unregister_ids {
            self.unregister_vm_network(vm_id);
        }
        for vm_id in stopped_ids {
            self.keep_only_record(vm_id);
        }
        for vm_id in stopping_ids {
            self.stop_remaining_vcpus(vm_id);
        }
    }

    /// Gives back all that a VM has whose vCPU threads have ended, and remembers how it went.
    fn keep_only_record(&mut self, vm_id: VmId) {
        let Some(vm_idx) = self.vms.iter().position(|vm| vm.id == vm_id) else {
            return;
        };
        self.poll_runtime_transfers();
        for vcpu in 0..self.vms[vm_idx].control.num_vcpus() {
            self.close_runtime_lane(vm_idx, vcpu, "vm_stopped");
        }
        self.unregister_vm_network(vm_id);
        let mut vm = self.vms.remove(vm_idx);
        self.orchestrator.release_reserved_cores(&vm.reserved_cores);
        vm.mark_stopped();
        let effective_max_cores =
            self.effective_max_cores_for(vm.config.num_vcpus, vm.allowed_cores.as_ref());
        self.stopped_vms
            .push(StoppedVm::new(&vm, effective_max_cores));
        // Freeing it takes too long for this thread.
        self.warm_pool.retire(vm);
        debug!(vm_id, "VM has stopped");
    }

    /// Each vCPU keeps its core until its thread has ended or sleeps on the host.
    fn stop_remaining_vcpus(&mut self, vm_id: VmId) {
        // Commands naming this VM's threads must retire before they exit.
        self.stop_handoff_donors(Some(vm_id));
        let in_grant = (self.pending_grants.iter()).any(|grant| grant.involves(vm_id));
        if !in_grant && let Some(vm_idx) = self.vms.iter().position(|vm| vm.id == vm_id) {
            self.detach_sleeping_vcpus(vm_idx);
            self.vms[vm_idx].nudge_shutdown();
        }
    }

    fn register_vm_network(&mut self, vm_idx: usize) {
        let vm_id = self.vms[vm_idx].id;
        let backend = self.vms[vm_idx].net_backend();
        let net_config = self.vms[vm_idx].config.net.clone();
        if let Err(error) = self.packet_service.register_vm_with_control(
            vm_id,
            net_config,
            backend,
            Some(self.vms[vm_idx].control.clone()),
        ) {
            warn!(vm_id, error = %error, "failed to register VM with packet service");
        }
    }

    fn unregister_vm_network(&mut self, vm_id: VmId) {
        self.packet_service.unregister_vm(vm_id);
        self.clear_pending_network_wakes_for_vm(vm_id);
        self.runtime_timer_last_due_generation.remove(&vm_id);
        self.clear_packet_residency_for_vm(vm_id);
        self.last_active_core_by_vcpu
            .retain(|(id, _), _| *id != vm_id);
        self.last_yield_count_by_vcpu
            .retain(|(id, _), _| *id != vm_id);
        self.time_slice_interrupts_pending
            .retain(|(id, _), _| *id != vm_id);
    }

    fn vm_packet_progress_active_lane_mask(vm: &ManagedVm) -> u64 {
        Self::vm_packet_progress_lane_masks(vm).0
    }

    fn vm_packet_progress_lane_masks(vm: &ManagedVm) -> (u64, u64, u64) {
        if vm.status != VmStatus::Running {
            return (0, 0, 0);
        }

        let mut active_lane_mask = 0u64;
        let mut pending_lane_mask = 0u64;
        let mut halted_lane_mask = 0u64;
        for vcpu_id in 0..vm.control.num_vcpus().min(64) {
            if matches!(
                vm.control.vcpu_state(vcpu_id),
                VcpuState::Active(_) | VcpuState::Parking(_)
            ) {
                active_lane_mask |= 1u64 << vcpu_id;
                if vm.control.check_status(vcpu_id) == ControlStatus::ActiveHalt {
                    halted_lane_mask |= 1u64 << vcpu_id;
                }
            } else if matches!(vm.control.vcpu_state(vcpu_id), VcpuState::Activating(_)) {
                pending_lane_mask |= 1u64 << vcpu_id;
            }
        }
        (active_lane_mask, pending_lane_mask, halted_lane_mask)
    }

    fn vm_has_packet_progress_executor(vm: &ManagedVm) -> bool {
        Self::vm_packet_progress_active_lane_mask(vm) != 0
    }

    fn vm_has_packet_progress_executor_for_lane(vm: &ManagedVm, lane: Option<usize>) -> bool {
        let (active_lane_mask, pending_lane_mask, _) = Self::vm_packet_progress_lane_masks(vm);
        match lane.filter(|lane| *lane < 64) {
            Some(lane) => ((active_lane_mask | pending_lane_mask) & (1u64 << lane)) != 0,
            None => (active_lane_mask | pending_lane_mask) != 0,
        }
    }

    fn update_packet_wake_activity(&mut self) {
        for vm in &self.vms {
            if vm.config.net.mode != hyperflux_vmm::VmNetMode::Packet {
                continue;
            }
            let (active_lane_mask, pending_lane_mask, halted_lane_mask) =
                Self::vm_packet_progress_lane_masks(vm);
            self.packet_service.set_vm_lane_activity(
                vm.id,
                packet_default_lane_count(vm.control.num_vcpus()),
                active_lane_mask,
                pending_lane_mask,
                halted_lane_mask,
            );
        }
    }

    #[doc(hidden)]
    pub fn process_packet_timer_deadline_wakes(&mut self) {
        let host_now_tsc = host_tsc_now_fence();
        for vm_idx in 0..self.vms.len() {
            if self.vms[vm_idx].status != VmStatus::Running
                || self.vms[vm_idx].config.net.mode != hyperflux_vmm::VmNetMode::Packet
            {
                continue;
            }

            let Some(snapshot) = self.vms[vm_idx]
                .control
                .try_read_packet_timer_deadline_snapshot()
            else {
                self.runtime_timer_invalid_snapshots =
                    self.runtime_timer_invalid_snapshots.wrapping_add(1);
                continue;
            };
            if snapshot.no_deadline() {
                self.runtime_timer_last_due_generation
                    .remove(&self.vms[vm_idx].id);
                continue;
            }

            let tsc_offset = self.vms[vm_idx]
                .vm
                .tsc_offsets()
                .first()
                .copied()
                .unwrap_or_default();
            let guest_now = (host_now_tsc as i64).wrapping_sub(tsc_offset) as u64;
            if snapshot.next_deadline_guest_tsc > guest_now {
                continue;
            }

            let vm_id = self.vms[vm_idx].id;
            if self.runtime_timer_last_due_generation.get(&vm_id).copied()
                == Some(snapshot.generation)
            {
                self.runtime_timer_duplicate_due_suppressed =
                    self.runtime_timer_duplicate_due_suppressed.wrapping_add(1);
                continue;
            }
            self.runtime_timer_last_due_generation
                .insert(vm_id, snapshot.generation);

            self.runtime_timer_due_observations =
                self.runtime_timer_due_observations.wrapping_add(1);
            let preferred_lane = self.preferred_packet_progress_lane(vm_idx);
            self.publish_runtime_progress_for_vm_idx(
                vm_idx,
                RUNTIME_PROGRESS_SOURCE_PACKET_TIMER,
                preferred_lane,
            );
            if Self::vm_has_packet_progress_executor(&self.vms[vm_idx]) {
                continue;
            }

            self.extend_packet_lane_lease(self.vms[vm_idx].id, preferred_lane);
            if self.insert_pending_network_wake(self.vms[vm_idx].id, preferred_lane, preferred_lane)
            {
                self.runtime_timer_wake_enqueues = self.runtime_timer_wake_enqueues.wrapping_add(1);
            }
        }
    }

    fn publish_runtime_progress_for_vm_idx(
        &mut self,
        vm_idx: usize,
        source_mask: u64,
        lane: Option<usize>,
    ) {
        if source_mask == 0 {
            return;
        }
        if self.vms[vm_idx]
            .control
            .try_read_runtime_progress_snapshot()
            .is_none()
        {
            self.runtime_progress_invalid_snapshots =
                self.runtime_progress_invalid_snapshots.wrapping_add(1);
            return;
        }

        let lane_published = self.vms[vm_idx]
            .control
            .publish_runtime_progress_to_lane(source_mask, lane);
        self.runtime_progress_publications = self.runtime_progress_publications.wrapping_add(1);
        if lane_published {
            self.runtime_progress_lane_publications =
                self.runtime_progress_lane_publications.wrapping_add(1);
        } else {
            self.runtime_progress_global_fallback_publications = self
                .runtime_progress_global_fallback_publications
                .wrapping_add(1);
        }
        if source_mask & RUNTIME_PROGRESS_SOURCE_PACKET_RX != 0 {
            self.runtime_progress_packet_rx_publications =
                self.runtime_progress_packet_rx_publications.wrapping_add(1);
            if lane_published {
                self.runtime_progress_packet_rx_lane_publications = self
                    .runtime_progress_packet_rx_lane_publications
                    .wrapping_add(1);
            }
        }
        if source_mask & RUNTIME_PROGRESS_SOURCE_PACKET_TX_SPACE != 0 {
            self.runtime_progress_packet_tx_space_publications = self
                .runtime_progress_packet_tx_space_publications
                .wrapping_add(1);
            if lane_published {
                self.runtime_progress_packet_tx_space_lane_publications = self
                    .runtime_progress_packet_tx_space_lane_publications
                    .wrapping_add(1);
            }
        }
        if source_mask & RUNTIME_PROGRESS_SOURCE_PACKET_TIMER != 0 {
            self.runtime_progress_packet_timer_publications = self
                .runtime_progress_packet_timer_publications
                .wrapping_add(1);
            if lane_published {
                self.runtime_progress_packet_timer_lane_publications = self
                    .runtime_progress_packet_timer_lane_publications
                    .wrapping_add(1);
            }
        }
    }

    fn publish_runtime_progress_for_vm_id(
        &mut self,
        vm_id: VmId,
        source_mask: u64,
        lane: Option<usize>,
    ) {
        let Some(vm_idx) = self.vms.iter().position(|vm| vm.id == vm_id) else {
            return;
        };
        if self.vms[vm_idx].status != VmStatus::Running {
            return;
        }
        self.publish_runtime_progress_for_vm_idx(vm_idx, source_mask, lane);
    }

    /// Forward packets and publish their progress without deciding anything:
    /// no wake rule, no policy, no admission. Wake requests it raises wait for
    /// the next loop iteration, so a metrics snapshot a plan reads stays valid
    /// across it.
    fn forward_packets(&mut self) {
        #[cfg(feature = "dpdk-net")]
        {
            let dpdk_backend = &mut self.dpdk_backend;
            self.packet_service
                .poll_once_with_external_tx(64, |frames| {
                    dpdk_backend
                        .as_mut()
                        .map_or(0, |dpdk| dpdk.tx_burst_refs(frames))
                });
        }
        #[cfg(not(feature = "dpdk-net"))]
        self.packet_service.poll_once(64);
        self.poll_packet_backend();
        self.packet_service.flush_inline_progress_publications();
        // End this progress-publication generation before another forwarding
        // pass. A guest may consume the hint before it; retaining
        // inline_published_mask would hide a later RX/TX edge.
        self.process_packet_service_progress_requests();
    }

    /// The policy pass forwards between its stages. A frame that arrives
    /// while the pass measures, plans or actuates otherwise waits for the
    /// whole pass, and LC latency follows the time this thread does not
    /// forward.
    fn forward_packets_between_policy_stages(&mut self) {
        self.forward_packets();
        self.policy_stage_packet_passes = self.policy_stage_packet_passes.wrapping_add(1);
    }

    fn process_packet_service_progress_requests(&mut self) {
        for request in self.packet_service.take_progress_requests() {
            self.extend_packet_lane_lease(request.vm_id, request.lane);
            let deferred_source_mask = request.source_mask & !request.inline_published_mask;
            if deferred_source_mask != 0 {
                self.publish_runtime_progress_for_vm_id(
                    request.vm_id,
                    deferred_source_mask,
                    request.lane,
                );
            }
        }
    }

    fn process_packet_service_wake_requests(&mut self) {
        for request in self.packet_service.take_wake_requests() {
            self.extend_packet_lane_lease(request.vm_id, request.lane);
            self.insert_pending_network_wake(request.vm_id, request.lane, request.preferred_vcpu);
        }
    }

    fn host_tsc_delta_ns(&self, later_tsc: u64, earlier_tsc: u64) -> u64 {
        later_tsc
            .saturating_sub(earlier_tsc)
            .saturating_mul(1_000_000)
            / self.host_tsc_khz.get().max(1)
    }

    fn packet_queue_delay_ns(&self, now_tsc: u64, since_tsc: Option<u64>, occupancy: u32) -> u64 {
        if occupancy == 0 {
            0
        } else {
            since_tsc
                .map(|since| self.host_tsc_delta_ns(now_tsc, since))
                .unwrap_or(0)
        }
    }

    fn parked_packet_lane_delay_ns(&self, measured_delay_ns: u64) -> u64 {
        measured_delay_ns.max(
            self.orchestrator
                .config()
                .queue_delay_grant_threshold_ns
                .saturating_add(1),
        )
    }

    /// Interrupt the threads of a VM that have used up their time slice while other work
    /// waits that their vCPU could run instead.
    ///
    /// That is a ready thread on the same vCPU, one whose sleep there is over, network work
    /// that the vCPU handles, or a movable thread on a vCPU without a core. A vCPU takes
    /// over the last kind whenever it looks for work, so one of them is enough for that.
    ///
    /// The guest looks at the network only between threads. While one computes, the threads
    /// that wait for the network and the network stack itself, which answers new connections
    /// and sends lost packets again, need this interrupt. So do senders that wait for room in
    /// a TX ring. If nobody answers what was in it, no packet wakes them.
    ///
    /// Work that only a vCPU without a core can run needs the core itself; see
    /// `Orchestrator::plan_reallocations`.
    #[doc(hidden)]
    pub fn interrupt_for_waiting_work(
        &mut self,
        vm_idx: usize,
        metric: &VmMetrics,
        host_now_tsc: u64,
    ) {
        let Some(time_slice) = self.vms[vm_idx].time_slice else {
            return;
        };
        let slice_ns = u64::try_from(time_slice.as_nanos()).unwrap_or(u64::MAX);
        let work_without_core = metric.has_movable_work_without_core();
        let mut interrupted = false;
        let mut ran_longest = None;
        for vcpu in &metric.vcpus {
            // A thread that sleeps on the host does not use its core. The planner gives it
            // to another vCPU, and an interrupt would only disturb the call.
            if !matches!(vcpu.state, VcpuState::Active(_)) || vcpu.sleeps_on_host {
                continue;
            }
            let vm = &mut self.vms[vm_idx];
            if host_now_tsc < vm.time_slice_checks[vcpu.vcpu_id] {
                continue;
            }
            let Some(lane) = vm.control.read_runtime_yield_lane_snapshot(vcpu.vcpu_id) else {
                continue;
            };
            let tsc_offset = vm.vm.tsc_offsets().get(vcpu.vcpu_id).copied().unwrap_or(0);
            let ns_since = |guest_tsc| {
                vcpu_queue_delay_ns(guest_tsc, host_now_tsc, tsc_offset, self.host_tsc_khz.get())
            };
            let ran_ns = if lane.is_running() {
                ns_since(lane.current_run_start_tsc)
            } else {
                0
            };
            let left_ns = slice_ns.saturating_sub(ran_ns);
            if left_ns > 0 {
                // A thread that starts later has more time left, so none is due before.
                let left_cycles = left_ns.saturating_mul(self.host_tsc_khz.get()) / 1_000_000;
                vm.time_slice_checks[vcpu.vcpu_id] = host_now_tsc + left_cycles;
                continue;
            }
            let network = metric.runtime_congestion.packet_neglected_vcpu_mask;
            let work_here = vcpu.runqueue_depth > 0
                || ns_since(lane.sleep_deadline_tsc) > 0
                || (vcpu.vcpu_id < 64 && network & 1 << vcpu.vcpu_id != 0);
            if !(work_here || work_without_core) || !Self::active_preempt_ready(vm, vcpu.vcpu_id) {
                continue;
            }
            let candidate = (ran_ns, vcpu.vcpu_id, lane.scheduler_generation);
            if work_here {
                interrupted = true;
                self.interrupt_thread(vm_idx, candidate.1, candidate.2, host_now_tsc);
            } else {
                ran_longest = ran_longest.max(Some(candidate));
            }
        }
        if !interrupted && let Some((_, vcpu_id, generation)) = ran_longest {
            self.interrupt_thread(vm_idx, vcpu_id, generation, host_now_tsc);
        }
    }

    /// Interrupt the thread that the vCPU runs in scheduler generation `generation`,
    /// unless that was done already and the guest is still at it.
    fn interrupt_thread(
        &mut self,
        vm_idx: usize,
        vcpu_id: usize,
        generation: u64,
        host_now_tsc: u64,
    ) {
        let key = (self.vms[vm_idx].id, vcpu_id);
        if let Some(&(asked_generation, asked_tsc)) = self.time_slice_interrupts_pending.get(&key)
            && asked_generation == generation
            && self.host_tsc_delta_ns(host_now_tsc, asked_tsc) < TIME_SLICE_INTERRUPT_RETRY_NS
        {
            return;
        }

        let vm = &self.vms[vm_idx];
        vm.control.request_runtime_yield(vcpu_id);
        let sent = if self.kflux.is_some() {
            let delivered = vm.queue_forced_preempt(vcpu_id)
                && vm.control.core_assignment(vcpu_id).is_some_and(|core_id| {
                    self.deliver_kflux_forced_preempt(vm_idx, vcpu_id, core_id)
                });
            if !delivered {
                vm.clear_forced_preempt(vcpu_id);
            }
            delivered
        } else {
            vm.request_forced_preempt(vcpu_id)
        };
        if sent {
            self.time_slice_interrupts_pending
                .insert(key, (generation, host_now_tsc));
            self.runtime_congestion_stats.time_slice_interrupts += 1;
        }
    }

    fn observe_time_slice_interrupts(&mut self, host_now_tsc: u64) {
        if self.time_slice_interrupts_pending.is_empty() {
            return;
        }
        let mut pending = std::mem::take(&mut self.time_slice_interrupts_pending);
        pending.retain(|&(vm_id, vcpu_id), &mut (generation, sent_tsc)| {
            let lane = self
                .vms
                .iter()
                .find(|vm| vm.id == vm_id)
                .and_then(|vm| vm.control.read_runtime_yield_lane_snapshot(vcpu_id));
            let Some(lane) = lane else {
                return false;
            };
            if lane.scheduler_generation == generation {
                return true;
            }
            let took_ns = self.host_tsc_delta_ns(host_now_tsc, sent_tsc);
            let stats = &mut self.runtime_congestion_stats;
            stats.time_slice_interrupt_completions += 1;
            stats.time_slice_interrupt_completion_sum_ns += took_ns;
            stats.time_slice_interrupt_completion_max_ns =
                stats.time_slice_interrupt_completion_max_ns.max(took_ns);
            false
        });
        self.time_slice_interrupts_pending = pending;
    }

    fn visible_packet_lane_mask(lane_count: usize) -> u64 {
        if lane_count >= 64 {
            u64::MAX
        } else if lane_count == 0 {
            0
        } else {
            (1u64 << lane_count) - 1
        }
    }

    fn packet_progress_owner_mask(
        lane_count: usize,
        executor_lane_mask: u64,
        logical_lane_mask: u64,
    ) -> u64 {
        let visible_mask = Self::visible_packet_lane_mask(lane_count);
        let mut owner_mask = 0u64;
        let mut mask = logical_lane_mask & visible_mask;
        while mask != 0 {
            let logical_lane = mask.trailing_zeros() as usize;
            mask &= mask - 1;
            let owner = packet_progress_owner_for_logical_lane(
                lane_count,
                executor_lane_mask & visible_mask,
                logical_lane,
            );
            if owner < 64 {
                owner_mask |= 1u64 << owner;
            }
        }
        owner_mask
    }

    fn active_preempt_ready(vm: &ManagedVm, vcpu_id: usize) -> bool {
        matches!(vm.control.vcpu_state(vcpu_id), VcpuState::Active(_))
            && vm.control.check_status(vcpu_id) == ControlStatus::Running
            && vm.control.check_command(vcpu_id) == ControlCommand::None
    }

    fn packet_runtime_timer_delay_ns(&self, vm_idx: usize, host_now_tsc: u64) -> u64 {
        if self.vms[vm_idx].config.net.mode != hyperflux_vmm::VmNetMode::Packet {
            return 0;
        }
        let Some(snapshot) = self.vms[vm_idx]
            .control
            .try_read_packet_timer_deadline_snapshot()
        else {
            return 0;
        };
        if snapshot.no_deadline() {
            return 0;
        }
        let tsc_offset = self.vms[vm_idx]
            .vm
            .tsc_offsets()
            .first()
            .copied()
            .unwrap_or_default();
        let guest_now = (host_now_tsc as i64).wrapping_sub(tsc_offset) as u64;
        if snapshot.next_deadline_guest_tsc > guest_now {
            return 0;
        }
        self.host_tsc_delta_ns(guest_now, snapshot.next_deadline_guest_tsc)
    }

    #[allow(clippy::too_many_arguments)]
    fn congestion_from_packet_snapshot(
        &mut self,
        _vm_idx: usize,
        pressure: PacketQueuePressureSnapshot,
        rx_waiters: u32,
        tx_waiters: u32,
        timer_delay_ns: u64,
        external_wake_pending: bool,
        active_lane_mask: u64,
        pending_lane_mask: u64,
        timer_lane: Option<usize>,
        host_now_tsc: u64,
    ) -> RuntimeCongestionSignal {
        let mut signal = RuntimeCongestionSignal {
            packet_rx_occupancy: pressure.rx_occupancy,
            packet_tx_occupancy: pressure.tx_occupancy,
            packet_rx_waiters: rx_waiters,
            packet_tx_waiters: tx_waiters,
            packet_rx_delay_ns: self.packet_queue_delay_ns(
                host_now_tsc,
                pressure.rx_oldest_busy_since_tsc,
                pressure.rx_occupancy,
            ),
            packet_tx_delay_ns: self.packet_queue_delay_ns(
                host_now_tsc,
                pressure.tx_oldest_busy_since_tsc,
                pressure.tx_occupancy,
            ),
            packet_timer_delay_ns: timer_delay_ns,
            external_wake_pending,
            ..RuntimeCongestionSignal::default()
        };

        // A waiter is a guest thread blocked on packet readiness. It tells the
        // packet service to wake the VM when a frame or TX space arrives, and is
        // not work by itself: an idle server always has one, so counting it
        // would keep re-waking a VM that has nothing to do.
        if pressure.rx_occupancy > 0 {
            signal.add_executor_source(
                RUNTIME_CONGESTION_SOURCE_PACKET_RX,
                signal.packet_rx_delay_ns,
            );
        }
        if pressure.tx_occupancy > 0 {
            signal.add_donor_protection_source(
                RUNTIME_CONGESTION_SOURCE_PACKET_TX_BACKPRESSURE,
                signal.packet_tx_delay_ns,
            );
        }
        // The host drains TX on its own, so a thread waiting behind queued frames
        // needs no core; it only protects the cores its VM has.
        if tx_waiters > 0 && pressure.tx_occupancy > 0 {
            signal.add_donor_protection_source(
                RUNTIME_CONGESTION_SOURCE_PACKET_TX_WAITER,
                signal.packet_tx_delay_ns,
            );
        }
        if timer_delay_ns > 0 {
            signal.add_executor_source(RUNTIME_CONGESTION_SOURCE_PACKET_TIMER, timer_delay_ns);
        }
        if external_wake_pending {
            signal.add_executor_source(RUNTIME_CONGESTION_SOURCE_EXTERNAL_WAKE, u64::MAX - 1);
        }

        let visible_mask = Self::visible_packet_lane_mask(pressure.lane_count);
        let executor_lane_mask = (active_lane_mask | pending_lane_mask) & visible_mask;
        let rx_executor_lane_mask = Self::packet_progress_owner_mask(
            pressure.lane_count,
            executor_lane_mask,
            pressure.rx_busy_lane_mask,
        );
        let mut parked_executor_busy_lane_mask = 0u64;
        let active_rx_mask = rx_executor_lane_mask & executor_lane_mask;
        if active_rx_mask != 0 {
            self.runtime_congestion_stats
                .packet_parked_executor_busy_lane_active_suppressed = self
                .runtime_congestion_stats
                .packet_parked_executor_busy_lane_active_suppressed
                .saturating_add(1);
        }
        let inactive_rx_mask = rx_executor_lane_mask & !executor_lane_mask & visible_mask;
        if inactive_rx_mask != 0 {
            parked_executor_busy_lane_mask |= inactive_rx_mask;
            let delay = self.parked_packet_lane_delay_ns(signal.packet_rx_delay_ns);
            signal.add_executor_source(RUNTIME_CONGESTION_SOURCE_PACKET_RX, delay);
            self.runtime_congestion_stats
                .packet_inactive_lane_observations = self
                .runtime_congestion_stats
                .packet_inactive_lane_observations
                .saturating_add(1);
            self.runtime_congestion_stats
                .packet_inactive_rx_observations = self
                .runtime_congestion_stats
                .packet_inactive_rx_observations
                .saturating_add(1);
        }

        // A busy lane whose owner is running needs no vCPU of its own: the
        // owner drains it. If the owners fall behind, the queued frames age
        // and `packet_rx_delay_ns` above asks for a core like any other work.

        if let Some(lane) = timer_lane.filter(|lane| *lane < 64) {
            let lane_bit = 1u64 << lane;
            if timer_delay_ns > 0 {
                if executor_lane_mask & lane_bit == 0 {
                    parked_executor_busy_lane_mask |= lane_bit;
                    let delay = self.parked_packet_lane_delay_ns(timer_delay_ns);
                    signal.add_executor_source(RUNTIME_CONGESTION_SOURCE_PACKET_TIMER, delay);
                    self.runtime_congestion_stats
                        .packet_inactive_lane_observations = self
                        .runtime_congestion_stats
                        .packet_inactive_lane_observations
                        .saturating_add(1);
                    self.runtime_congestion_stats
                        .packet_inactive_timer_observations = self
                        .runtime_congestion_stats
                        .packet_inactive_timer_observations
                        .saturating_add(1);
                } else {
                    self.runtime_congestion_stats
                        .packet_parked_executor_busy_lane_active_suppressed = self
                        .runtime_congestion_stats
                        .packet_parked_executor_busy_lane_active_suppressed
                        .saturating_add(1);
                }
            }

            if tx_waiters > 0 && pressure.tx_occupancy > 0 && executor_lane_mask & lane_bit == 0 {
                parked_executor_busy_lane_mask |= lane_bit;
            }
            if external_wake_pending && executor_lane_mask & lane_bit == 0 {
                parked_executor_busy_lane_mask |= lane_bit;
            }
        }

        if parked_executor_busy_lane_mask != 0 {
            signal.packet_parked_executor_busy = true;
            signal.packet_parked_executor_busy_lane_mask =
                parked_executor_busy_lane_mask & visible_mask;
            self.runtime_congestion_stats
                .packet_parked_executor_busy_observations = self
                .runtime_congestion_stats
                .packet_parked_executor_busy_observations
                .saturating_add(1);
        }

        if signal.source_mask != 0 {
            self.runtime_congestion_stats.observations =
                self.runtime_congestion_stats.observations.saturating_add(1);
        }
        if signal.source_mask & RUNTIME_CONGESTION_SOURCE_PACKET_RX != 0 {
            self.runtime_congestion_stats.packet_rx_observations = self
                .runtime_congestion_stats
                .packet_rx_observations
                .saturating_add(1);
            self.runtime_congestion_stats.packet_rx_max_delay_ns = self
                .runtime_congestion_stats
                .packet_rx_max_delay_ns
                .max(signal.packet_rx_delay_ns);
        }
        if signal.source_mask & RUNTIME_CONGESTION_SOURCE_PACKET_TX_BACKPRESSURE != 0 {
            self.runtime_congestion_stats
                .packet_tx_backpressure_observations = self
                .runtime_congestion_stats
                .packet_tx_backpressure_observations
                .saturating_add(1);
            self.runtime_congestion_stats.packet_tx_max_delay_ns = self
                .runtime_congestion_stats
                .packet_tx_max_delay_ns
                .max(signal.packet_tx_delay_ns);
        }
        if signal.source_mask & RUNTIME_CONGESTION_SOURCE_PACKET_TX_WAITER != 0 {
            self.runtime_congestion_stats.packet_tx_waiter_observations = self
                .runtime_congestion_stats
                .packet_tx_waiter_observations
                .saturating_add(1);
        }
        if signal.source_mask & RUNTIME_CONGESTION_SOURCE_PACKET_TIMER != 0 {
            self.runtime_congestion_stats.packet_timer_due_observations = self
                .runtime_congestion_stats
                .packet_timer_due_observations
                .saturating_add(1);
            self.runtime_congestion_stats.packet_timer_max_delay_ns = self
                .runtime_congestion_stats
                .packet_timer_max_delay_ns
                .max(signal.packet_timer_delay_ns);
        }
        if external_wake_pending {
            self.runtime_congestion_stats.external_wake_observations = self
                .runtime_congestion_stats
                .external_wake_observations
                .saturating_add(1);
        }

        signal
    }

    fn packet_congestion_for_vm(
        &mut self,
        vm_idx: usize,
        host_now_tsc: u64,
        external_wake_pending: bool,
    ) -> RuntimeCongestionSignal {
        if self.vms[vm_idx].config.net.mode != hyperflux_vmm::VmNetMode::Packet {
            return RuntimeCongestionSignal::default();
        }

        let timer_delay_ns = self.packet_runtime_timer_delay_ns(vm_idx, host_now_tsc);
        let time_slice = self.vms[vm_idx].time_slice;
        let backend = self.vms[vm_idx].net_backend();
        let (pressure, neglected_lanes, wake_interest) = {
            let mut backend = match backend.lock() {
                Ok(backend) => backend,
                Err(_) => return RuntimeCongestionSignal::default(),
            };
            let pressure = backend.packet_queue_pressure_snapshot(host_now_tsc);
            let wake_interest = backend.wake_interest_snapshot();
            let neglected_lanes = match (&pressure, time_slice) {
                (Some(pressure), Some(time_slice)) => {
                    let slice_cycles =
                        time_slice.as_micros() as u64 * self.host_tsc_khz.get() / 1_000;
                    let unread = backend.packet_rx_lanes_untouched_since(
                        pressure.rx_busy_lane_mask,
                        host_now_tsc.saturating_sub(slice_cycles),
                    );
                    let unseen_space = wake_interest.as_ref().map_or(0, |interest| {
                        backend.packet_tx_lanes_with_unseen_space(interest)
                    });
                    unread | unseen_space
                }
                _ => 0,
            };
            (pressure, neglected_lanes, wake_interest)
        };
        let rx_waiters = wake_interest
            .as_ref()
            .map(|interest| interest.rx_waiters)
            .unwrap_or(0);
        let tx_waiters = wake_interest
            .as_ref()
            .map(|interest| interest.tx_waiters)
            .unwrap_or(0);
        let pressure = pressure.unwrap_or_default();
        let (active_lane_mask, pending_lane_mask, _) =
            Self::vm_packet_progress_lane_masks(&self.vms[vm_idx]);
        let timer_lane = self.preferred_packet_progress_lane(vm_idx);
        if pressure.rx_occupancy > 0
            || pressure.tx_occupancy > 0
            || timer_delay_ns > 0
            || external_wake_pending
        {
            self.extend_packet_lane_lease(
                self.vms[vm_idx].id,
                self.preferred_packet_progress_lane(vm_idx),
            );
        }
        let mut signal = self.congestion_from_packet_snapshot(
            vm_idx,
            pressure,
            rx_waiters,
            tx_waiters,
            timer_delay_ns,
            external_wake_pending,
            active_lane_mask,
            pending_lane_mask,
            timer_lane,
            host_now_tsc,
        );
        signal.packet_neglected_vcpu_mask = Self::packet_progress_owner_mask(
            pressure.lane_count,
            active_lane_mask | pending_lane_mask,
            neglected_lanes,
        );
        if timer_delay_ns > 0 {
            // The guest does not tell whose timer it is.
            signal.packet_neglected_vcpu_mask |= active_lane_mask;
        }
        signal
    }

    #[doc(hidden)]
    pub fn test_packet_congestion_for_vm(
        &mut self,
        vm_idx: usize,
        host_now_tsc: u64,
        external_wake_pending: bool,
    ) -> RuntimeCongestionSignal {
        self.packet_congestion_for_vm(vm_idx, host_now_tsc, external_wake_pending)
    }

    #[doc(hidden)]
    pub fn test_congestion_from_packet_snapshot(
        &mut self,
        vm_idx: usize,
        pressure: PacketQueuePressureSnapshot,
        active_lane_mask: u64,
        pending_lane_mask: u64,
        host_now_tsc: u64,
    ) -> RuntimeCongestionSignal {
        self.congestion_from_packet_snapshot(
            vm_idx,
            pressure,
            0,
            0,
            0,
            false,
            active_lane_mask,
            pending_lane_mask,
            None,
            host_now_tsc,
        )
    }

    #[doc(hidden)]
    pub fn test_congestion_from_packet_waiters(
        &mut self,
        vm_idx: usize,
        pressure: PacketQueuePressureSnapshot,
        rx_waiters: u32,
        tx_waiters: u32,
        host_now_tsc: u64,
    ) -> RuntimeCongestionSignal {
        self.congestion_from_packet_snapshot(
            vm_idx,
            pressure,
            rx_waiters,
            tx_waiters,
            0,
            false,
            0,
            0,
            None,
            host_now_tsc,
        )
    }

    fn observe_recent_yield(&mut self, metric: &VmMetrics) {
        let now = std::time::Instant::now();
        for vcpu in &metric.vcpus {
            let key = (metric.vm_id, vcpu.vcpu_id);
            if let VcpuState::Active(core)
            | VcpuState::Activating(core)
            | VcpuState::Parking(core) = vcpu.state
            {
                self.last_active_core_by_vcpu.insert(key, core);
            }

            let previous_yields = self.last_yield_count_by_vcpu.insert(key, vcpu.yield_count);
            if vcpu.state == VcpuState::Yielded
                && previous_yields.is_some_and(|previous| vcpu.yield_count > previous)
                && let Some(core_id) = self.last_active_core_by_vcpu.get(&key).copied()
            {
                self.recent_yields.insert(
                    (metric.vm_id, vcpu.vcpu_id),
                    RecentYield {
                        vcpu_id: vcpu.vcpu_id,
                        core_id,
                        observed_at: now,
                    },
                );
                if vcpu.vcpu_id < 64 {
                    self.refresh_packet_core_lease_for_yield(metric.vm_id, vcpu.vcpu_id, now);
                }
            }
        }
    }

    fn fast_rewake_core_available(
        &self,
        vm_idx: usize,
        core_id: usize,
        now: std::time::Instant,
    ) -> bool {
        if !self.vms[vm_idx].allows_core(core_id)
            || self.kflux_quarantined_cores.contains(&core_id)
            || self
                .pending_grants
                .iter()
                .any(|grant| grant.core_id == core_id)
            || self.core_in_kflux_backoff_at(core_id, now)
            || !self.kflux_core_slot_is_idle(core_id)
        {
            return false;
        }

        !self
            .vms
            .iter()
            .filter(|vm| vm.retains_assigned_cores())
            .any(|vm| {
                (0..vm.control.num_vcpus())
                    .any(|vcpu_id| vm.control.core_assignment(vcpu_id) == Some(core_id))
            })
    }

    /// Whether a vCPU of the VM is running or about to: it serves every lane
    /// of the VM, idle lanes included.
    fn vm_serves_its_packet_lanes(&self, vm_id: VmId) -> bool {
        self.vms
            .iter()
            .find(|vm| vm.id == vm_id)
            .is_some_and(|vm| Self::vm_has_packet_progress_executor_for_lane(vm, None))
    }

    fn packet_core_lease_holds(
        &self,
        key: PacketLaneKey,
        lease: &PacketCoreLease,
        core_id: usize,
        now: std::time::Instant,
    ) -> bool {
        lease.core_id == core_id
            && lease.expires_at > now
            && !self.vm_serves_its_packet_lanes(key.0)
    }

    fn packet_core_leased_to_other(
        &self,
        core_id: usize,
        owner: PacketLaneKey,
        now: std::time::Instant,
    ) -> bool {
        self.packet_core_leases.iter().any(|(key, lease)| {
            *key != owner && self.packet_core_lease_holds(*key, lease, core_id, now)
        })
    }

    fn packet_core_reserved_by_lease(&self, core_id: usize, now: std::time::Instant) -> bool {
        self.packet_core_leases
            .iter()
            .any(|(key, lease)| self.packet_core_lease_holds(*key, lease, core_id, now))
    }

    fn fast_rewake_core_available_for_lane(
        &self,
        vm_idx: usize,
        owner: PacketLaneKey,
        core_id: usize,
        now: std::time::Instant,
    ) -> bool {
        !self.packet_core_leased_to_other(core_id, owner, now)
            && self.fast_rewake_core_available(vm_idx, core_id, now)
    }

    fn take_packet_rewake_core(
        &mut self,
        vm_idx: usize,
        key: PacketLaneKey,
        recent: RecentYield,
        now: std::time::Instant,
    ) -> Option<(usize, bool)> {
        if let Some(lease) = self.packet_core_leases.get(&key).copied()
            && lease.vcpu_id == recent.vcpu_id
            && lease.core_id == recent.core_id
            && lease.expires_at > now
            && self.fast_rewake_core_available_for_lane(vm_idx, key, lease.core_id, now)
        {
            return Some((lease.core_id, true));
        }

        if !self.fast_rewake_core_available_for_lane(vm_idx, key, recent.core_id, now) {
            return None;
        }

        // Refresh the yielded-vCPU core in the local pool so this fast path is
        // not gated by the slow `rebuild_free_core_pool` pass.
        self.orchestrator.return_core_to_pool(recent.core_id);
        self.orchestrator
            .try_take_specific_core_from_pool(recent.core_id)
            .then_some((recent.core_id, false))
    }

    fn finish_packet_rewake_success(
        &mut self,
        vm_id: VmId,
        lane: usize,
        vcpu_id: usize,
        core_id: usize,
        from_core_lease: bool,
    ) {
        self.orchestrator.record_allocation(vm_id, vcpu_id, core_id);
        self.remove_pending_network_wake_key(vm_id, Some(lane));
        self.remove_pending_network_wake_key(vm_id, None);
        self.recent_yields.remove(&(vm_id, lane));
        self.clear_packet_lane_residency(vm_id, lane);
        self.runtime_congestion_stats.fast_rewake_taken = self
            .runtime_congestion_stats
            .fast_rewake_taken
            .saturating_add(1);
        if from_core_lease {
            self.runtime_congestion_stats
                .fast_rewake_taken_from_core_lease = self
                .runtime_congestion_stats
                .fast_rewake_taken_from_core_lease
                .saturating_add(1);
        }
    }

    #[doc(hidden)]
    pub fn process_packet_same_core_resume_events(&mut self) {
        let mut events = Vec::new();
        while let Ok(event) = self.packet_same_core_resume_rx.try_recv() {
            events.push(event);
        }

        for event in events {
            let Some(vm_idx) = self.vms.iter().position(|vm| vm.id == event.vm_id) else {
                continue;
            };
            if event.vcpu_id >= self.vms[vm_idx].control.num_vcpus() {
                continue;
            }
            if !matches!(
                self.vms[vm_idx].control.vcpu_state(event.vcpu_id),
                VcpuState::Active(core_id) if core_id == event.core_id
            ) {
                continue;
            }

            let key = (event.vm_id, event.vcpu_id);
            let from_core_lease = self
                .packet_core_leases
                .get(&key)
                .is_some_and(|lease| lease.core_id == event.core_id);
            self.last_active_core_by_vcpu
                .insert((event.vm_id, event.vcpu_id), event.core_id);
            self.finish_packet_rewake_success(
                event.vm_id,
                event.vcpu_id,
                event.vcpu_id,
                event.core_id,
                from_core_lease,
            );
        }
    }

    /// Whether a core this VM gives up could run another VM's vCPU. When no
    /// other VM has a vCPU waiting for a core, keeping this VM's own vCPUs
    /// running costs nobody anything.
    fn another_vm_could_use_a_core(&self, vm_id: VmId) -> bool {
        self.vms.iter().any(|vm| {
            vm.id != vm_id
                && vm.status == VmStatus::Running
                && (0..vm.control.num_vcpus())
                    .any(|vcpu_id| vm.control.core_assignment(vcpu_id).is_none())
        })
    }

    /// Whether a vCPU that yielded on `lane` should run again now.
    ///
    /// Where another VM could use the core, only for work nothing running
    /// will take: `demand` with no vCPU of the VM running. Recent traffic is
    /// no reason there, because the vCPU yielded once that traffic was
    /// handled, and whichever vCPU runs serves every lane. Where no other VM
    /// could use the core, recent traffic on the lane is reason enough.
    fn packet_rewake_is_wanted(
        &self,
        vm_id: VmId,
        lane: usize,
        demand: bool,
        now: std::time::Instant,
    ) -> bool {
        if self.another_vm_could_use_a_core(vm_id) {
            return demand && !self.vm_serves_its_packet_lanes(vm_id);
        }
        demand
            || self
                .packet_lane_leases
                .get(&(vm_id, lane))
                .is_some_and(|expires_at| *expires_at > now)
    }

    /// The vCPU to re-wake in the fast pass: the one that yielded last among
    /// those wanted for a pending wake request or, uncontended, for recent
    /// traffic.
    fn packet_fast_rewake_candidate(
        &self,
        now: std::time::Instant,
    ) -> Option<(VmId, usize, RecentYield)> {
        self.recent_yields
            .iter()
            .filter(|((vm_id, lane), _)| {
                self.packet_rewake_is_wanted(
                    *vm_id,
                    *lane,
                    self.pending_network_wake_for_vm(*vm_id),
                    now,
                )
            })
            .max_by_key(|(_, recent)| recent.observed_at)
            .map(|((vm_id, lane), recent)| (*vm_id, *lane, *recent))
    }

    #[doc(hidden)]
    pub fn try_fast_rewake_pending_packet_io(&mut self) {
        let now = std::time::Instant::now();
        let rewake_window = self.packet_residency_window();
        self.recent_yields
            .retain(|_, recent| now.duration_since(recent.observed_at) <= rewake_window);
        self.prune_packet_lane_leases();

        if self.recent_yields.is_empty() {
            return;
        }

        let Some((vm_id, lane, recent)) = self.packet_fast_rewake_candidate(now) else {
            return;
        };

        self.runtime_congestion_stats.fast_rewake_eligible = self
            .runtime_congestion_stats
            .fast_rewake_eligible
            .saturating_add(1);

        let Some(vm_idx) = self.vms.iter().position(|vm| vm.id == vm_id) else {
            self.recent_yields.remove(&(vm_id, lane));
            self.clear_packet_lane_residency(vm_id, lane);
            return;
        };

        if self.vms[vm_idx].status == VmStatus::Faulted
            || recent.vcpu_id >= self.vms[vm_idx].control.num_vcpus()
            || !self.vms[vm_idx]
                .control
                .vcpu_state(recent.vcpu_id)
                .needs_explicit_wake()
        {
            return;
        }

        let Some((core_id, from_core_lease)) =
            self.take_packet_rewake_core(vm_idx, (vm_id, lane), recent, now)
        else {
            self.runtime_congestion_stats.fast_rewake_missed_core_busy = self
                .runtime_congestion_stats
                .fast_rewake_missed_core_busy
                .saturating_add(1);
            return;
        };

        if self.wake_vcpu(vm_idx, recent.vcpu_id, core_id) {
            self.finish_packet_rewake_success(
                vm_id,
                lane,
                recent.vcpu_id,
                core_id,
                from_core_lease,
            );
        } else if !from_core_lease {
            self.orchestrator.return_core_to_pool(core_id);
        }
    }

    #[doc(hidden)]
    pub fn try_fast_rewake_packet_io(&mut self, metrics: &[VmMetrics]) {
        let now = std::time::Instant::now();
        let rewake_window = self.packet_residency_window();
        self.recent_yields
            .retain(|_, recent| now.duration_since(recent.observed_at) <= rewake_window);
        self.prune_packet_lane_leases();

        for metric in metrics {
            let packet_work = metric.runtime_congestion.source_mask
                & (RUNTIME_CONGESTION_SOURCE_PACKET_RX
                    | RUNTIME_CONGESTION_SOURCE_PACKET_TX_WAITER
                    | RUNTIME_CONGESTION_SOURCE_PACKET_TIMER
                    | RUNTIME_CONGESTION_SOURCE_EXTERNAL_WAKE)
                != 0;
            if !packet_work {
                if metric.runtime_congestion.has_executor_work {
                    self.runtime_congestion_stats.fast_rewake_missed_not_packet = self
                        .runtime_congestion_stats
                        .fast_rewake_missed_not_packet
                        .saturating_add(1);
                }
                continue;
            }

            let Some(vm_idx) = self.vms.iter().position(|vm| vm.id == metric.vm_id) else {
                continue;
            };

            let busy_lane_mask = metric
                .runtime_congestion
                .packet_parked_executor_busy_lane_mask;
            for lane in 0..self.vms[vm_idx].control.num_vcpus().min(64) {
                if busy_lane_mask & (1u64 << lane) == 0 {
                    continue;
                }

                self.runtime_congestion_stats
                    .packet_parked_executor_busy_wake_attempts = self
                    .runtime_congestion_stats
                    .packet_parked_executor_busy_wake_attempts
                    .saturating_add(1);

                if self.vms[vm_idx].status == VmStatus::Faulted
                    || !self.vms[vm_idx]
                        .control
                        .vcpu_state(lane)
                        .needs_explicit_wake()
                {
                    self.runtime_congestion_stats
                        .packet_parked_executor_busy_lane_active_suppressed = self
                        .runtime_congestion_stats
                        .packet_parked_executor_busy_lane_active_suppressed
                        .saturating_add(1);
                    continue;
                }

                let key = (metric.vm_id, lane);
                let leased_or_recent_core = self
                    .recent_yields
                    .get(&key)
                    .copied()
                    .and_then(|recent| self.take_packet_rewake_core(vm_idx, key, recent, now));
                let mut from_core_lease = leased_or_recent_core
                    .map(|(_, from_core_lease)| from_core_lease)
                    .unwrap_or(false);
                let last_core = self
                    .last_active_core_by_vcpu
                    .get(&(metric.vm_id, lane))
                    .copied();
                let core = if let Some((core, _)) = leased_or_recent_core {
                    Some(core)
                } else if let Some(core) = last_core {
                    // The pool is rebuilt once per slow pass. A wake since
                    // then may have taken this core without leaving the pool,
                    // so check the core itself before trusting its entry.
                    if self.fast_rewake_core_available(vm_idx, core, now)
                        && !self.packet_core_reserved_by_lease(core, now)
                        && self.orchestrator.try_take_specific_core_from_pool(core)
                    {
                        Some(core)
                    } else {
                        self.runtime_congestion_stats
                            .packet_parked_executor_busy_wake_missed_core_busy = self
                            .runtime_congestion_stats
                            .packet_parked_executor_busy_wake_missed_core_busy
                            .saturating_add(1);
                        from_core_lease = false;
                        self.find_free_core_for_vm(vm_idx)
                    }
                } else {
                    self.find_free_core_for_vm(vm_idx)
                };

                let Some(core) = core else {
                    self.runtime_congestion_stats
                        .packet_parked_executor_busy_wake_missed_core_busy = self
                        .runtime_congestion_stats
                        .packet_parked_executor_busy_wake_missed_core_busy
                        .saturating_add(1);
                    continue;
                };

                if self.wake_vcpu(vm_idx, lane, core) {
                    self.finish_packet_rewake_success(
                        metric.vm_id,
                        lane,
                        lane,
                        core,
                        from_core_lease,
                    );
                    self.runtime_congestion_stats
                        .packet_parked_executor_busy_wake_taken = self
                        .runtime_congestion_stats
                        .packet_parked_executor_busy_wake_taken
                        .saturating_add(1);
                } else if last_core == Some(core) && !from_core_lease {
                    self.orchestrator.return_core_to_pool(core);
                }
            }

            let candidates: Vec<(usize, RecentYield)> = self
                .recent_yields
                .iter()
                .filter_map(|((vm_id, lane), recent)| {
                    if *vm_id != metric.vm_id {
                        return None;
                    }
                    // This VM has packet work, which is the demand here.
                    self.packet_rewake_is_wanted(*vm_id, *lane, true, now)
                        .then_some((*lane, *recent))
                })
                .collect();

            if candidates.is_empty() {
                self.runtime_congestion_stats
                    .fast_rewake_missed_no_recent_yield = self
                    .runtime_congestion_stats
                    .fast_rewake_missed_no_recent_yield
                    .saturating_add(1);
                continue;
            };

            for (lane, recent) in candidates {
                self.runtime_congestion_stats.fast_rewake_eligible = self
                    .runtime_congestion_stats
                    .fast_rewake_eligible
                    .saturating_add(1);

                if self.vms[vm_idx].status == VmStatus::Faulted
                    || recent.vcpu_id >= self.vms[vm_idx].control.num_vcpus()
                    || !self.vms[vm_idx]
                        .control
                        .vcpu_state(recent.vcpu_id)
                        .needs_explicit_wake()
                {
                    continue;
                }

                let Some((core_id, from_core_lease)) =
                    self.take_packet_rewake_core(vm_idx, (metric.vm_id, lane), recent, now)
                else {
                    self.runtime_congestion_stats.fast_rewake_missed_core_busy = self
                        .runtime_congestion_stats
                        .fast_rewake_missed_core_busy
                        .saturating_add(1);
                    continue;
                };

                if self.wake_vcpu(vm_idx, recent.vcpu_id, core_id) {
                    self.finish_packet_rewake_success(
                        metric.vm_id,
                        lane,
                        recent.vcpu_id,
                        core_id,
                        from_core_lease,
                    );
                } else if !from_core_lease {
                    self.orchestrator.return_core_to_pool(core_id);
                }
            }
        }
    }

    #[doc(hidden)]
    pub fn process_network_wake_events(&mut self) {
        let pending: Vec<(VmId, Option<usize>, Option<usize>)> = self
            .pending_network_wakes
            .iter()
            .map(|((vm_id, lane), preferred_vcpu)| (*vm_id, *lane, *preferred_vcpu))
            .collect();
        for (vm_id, lane, preferred_vcpu) in pending {
            let Some(vm_idx) = self.vms.iter().position(|vm| vm.id == vm_id) else {
                self.remove_pending_network_wake_key(vm_id, lane);
                continue;
            };

            if self.vms[vm_idx].status != VmStatus::Running {
                self.remove_pending_network_wake_key(vm_id, lane);
                continue;
            }

            if preferred_vcpu.is_none() {
                continue;
            }

            // A vCPU that runs, or is about to, serves every lane of its VM.
            if Self::vm_has_packet_progress_executor_for_lane(&self.vms[vm_idx], None) {
                self.remove_pending_network_wake_key(vm_id, lane);
                continue;
            }

            let Some(inactive_vcpu) = self.preferred_or_next_inactive_vcpu(vm_idx, preferred_vcpu)
            else {
                // A detached vCPU can take the packets when its wait is over.
                let vm = &self.vms[vm_idx];
                if (0..vm.config.num_vcpus)
                    .all(|vcpu_id| vm.control.vcpu_state(vcpu_id) != VcpuState::Detached)
                {
                    self.remove_pending_network_wake_key(vm_id, lane);
                }
                continue;
            };

            let Some(core) = self.find_free_core_for_vm(vm_idx) else {
                continue;
            };

            if self.wake_vcpu(vm_idx, inactive_vcpu, core) {
                self.orchestrator
                    .record_allocation(vm_id, inactive_vcpu, core);
                self.remove_pending_network_wake_key(vm_id, lane);
                if inactive_vcpu < 64 {
                    self.clear_packet_lane_residency(vm_id, inactive_vcpu);
                }
                self.runtime_congestion_stats.packet_pool_wake_grants = self
                    .runtime_congestion_stats
                    .packet_pool_wake_grants
                    .saturating_add(1);
            }
        }
    }

    /// Retire published legacy commands while their target threads are alive.
    /// Queue removal alone is not proof: normal polling can quarantine a failed
    /// transaction or remove it after an observation error. Check the exact
    /// latest publication as well, including a cancellation published by polling.
    fn drain_legacy_grants_for_teardown(&mut self) -> bool {
        use std::time::{Duration, Instant};

        let mut commands = HashMap::new();
        let initial_faults = self.kflux_backend_faults;
        let deadline = Instant::now() + Duration::from_secs(2);
        let mut last_kick = Instant::now();
        self.stop_handoff_donors(None);
        loop {
            for pending in &self.pending_grants {
                commands.insert(
                    pending.core_id,
                    match pending.stage {
                        PendingGrantStage::AwaitingDonor => continue,
                        PendingGrantStage::Activating { command, .. } => command.generation,
                        PendingGrantStage::Cancelling { cancel_command, .. } => {
                            cancel_command.generation
                        }
                    },
                );
            }
            self.poll_pending_grants();
            for pending in &self.pending_grants {
                commands.insert(
                    pending.core_id,
                    match pending.stage {
                        PendingGrantStage::AwaitingDonor => continue,
                        PendingGrantStage::Activating { command, .. } => command.generation,
                        PendingGrantStage::Cancelling { cancel_command, .. } => {
                            cancel_command.generation
                        }
                    },
                );
            }
            if self.kflux_backend_faults != initial_faults {
                error!("legacy backend fault while draining grants for teardown");
                return false;
            }
            let mut incomplete = Vec::new();
            for (&core_id, &generation) in &commands {
                let Some(slot) = self.kflux_snapshot_for(core_id) else {
                    error!(
                        core_id,
                        generation, "missing legacy command retirement evidence"
                    );
                    return false;
                };
                if slot.generation != generation {
                    error!(
                        core_id,
                        generation,
                        ?slot,
                        "legacy teardown command identity changed"
                    );
                    return false;
                }
                if slot.last_gen == generation && slot.complete_gen == generation {
                    if slot.pending_tid != 0
                        || !matches!(slot.status, KFLUX_STATUS_OK | KFLUX_STATUS_CANCELLED)
                    {
                        error!(
                            core_id,
                            generation,
                            ?slot,
                            "legacy teardown command did not retire successfully"
                        );
                        return false;
                    }
                } else {
                    incomplete.push(core_id);
                }
            }
            if self.pending_grants.is_empty() && incomplete.is_empty() {
                return true;
            }
            if Instant::now() >= deadline {
                error!(
                    pending = self.pending_grants.len(),
                    ?incomplete,
                    "legacy grants did not retire before teardown deadline"
                );
                return false;
            }
            // Polling normally owns the kicks. If it removed an entry without
            // terminal evidence, keep its exact publication live until retired.
            if self.pending_grants.is_empty() && last_kick.elapsed() >= Duration::from_millis(1) {
                if let Err(error) = self.interrupt_kflux_cores(&incomplete) {
                    error!(%error, "failed to kick legacy teardown commands");
                    return false;
                }
                last_kick = Instant::now();
            }
            std::thread::yield_now();
        }
    }

    #[cfg(any(test, feature = "testing"))]
    #[doc(hidden)]
    pub fn test_shutdown_all_vms_for_teardown(&mut self) -> bool {
        self.shutdown_all_vms_for_teardown()
    }

    fn shutdown_all_vms_for_teardown(&mut self) -> bool {
        // Published commands must retire before their target threads exit.
        if !self.pending_grants.is_empty() && !self.drain_legacy_grants_for_teardown() {
            return false;
        }
        self.drain_runtime_transfers();
        while !self.vms.is_empty() {
            self.stop_vm(0);
            let vm = self.vms.remove(0);
            self.warm_pool.retire(vm);
        }
        true
    }

    /// Stop a VM and wait until it needs none of its cores any more.
    ///
    /// This takes only as long as its vCPU threads need to leave the guest or the work that
    /// they do on the host. It does not wait for a system call that a thread sleeps in: no
    /// other VM would get a core or a packet meanwhile. Such a thread loses its core, and
    /// [`WarmPool::retire`] waits for its end.
    fn stop_vm(&mut self, vm_idx: usize) {
        self.vms[vm_idx].request_shutdown();
        while !self.vms[vm_idx].has_left_its_cores() {
            self.detach_sleeping_vcpus(vm_idx);
            self.vms[vm_idx].nudge_shutdown();
            self.forward_packets();
        }
        self.vms[vm_idx].mark_stopped();
    }

    /// Take the cores of all vCPUs whose threads sleep on the host.
    fn detach_sleeping_vcpus(&mut self, vm_idx: usize) {
        for vcpu_id in 0..self.vms[vm_idx].control.num_vcpus() {
            let control = &self.vms[vm_idx].control;
            if control.sleeps_on_host(vcpu_id)
                && let Some(core_id) = control.core_assignment(vcpu_id)
                && self.detach_during_host_wait(vm_idx, vcpu_id, core_id)
            {
                self.vacate_after_host_wait(core_id);
            }
        }
    }

    /// Actuate a pool-activation decision.
    ///
    /// Pool activations have no donor: the core came from the orchestrator's
    /// free-core pool (an unowned core, freed by a voluntary park or simply
    /// never allocated). There is no park protocol to run and no donor harm
    /// to attribute. Free-pool admissions are counted as Packet/runtime pool
    /// grants, not `harvest_event`, so harvest telemetry only represents real
    /// donor transfers.
    ///
    /// We still record the allocation for hysteresis — the newly assigned
    /// core must be protected from immediate preemption on subsequent ticks,
    /// same invariant as `wake_stranded_vms` and the harvest path.
    #[doc(hidden)]
    fn actuate_pool_activation(
        &mut self,
        decision: &hyperflux_vmm::orchestrator::ReallocationDecision,
    ) {
        debug!(
            recipient_vm = decision.recipient_vm,
            recipient_vcpu = decision.recipient_vcpu,
            core_id = decision.core_id,
            "Actuating pool activation"
        );

        let recipient_idx = match self
            .vms
            .iter()
            .position(|vm| vm.id == decision.recipient_vm)
        {
            Some(i) => i,
            None => return,
        };

        if self.vms[recipient_idx].status == VmStatus::Faulted {
            return;
        }
        if !self.vms[recipient_idx].allows_core(decision.core_id) {
            self.orchestrator.return_core_to_pool(decision.core_id);
            return;
        }

        if self.vms[recipient_idx].status == VmStatus::BootPending
            && self.vms[recipient_idx].startup_admission_profile_enabled()
        {
            self.vms[recipient_idx].refresh_startup_admission_thread_profile();
            let trace = self.vms[recipient_idx].startup_admission_trace_mut();
            trace.decisions_seen = trace.decisions_seen.saturating_add(1);
        }

        if self.tpch_wake_profile_enabled {
            info!(
                target: "tpch_profile",
                kind = "HF_TPCH_POOL_ACTIVATION_ATTEMPT",
                tick = self.slow_pass_executions,
                recipient_vm = decision.recipient_vm,
                recipient_vcpu = decision.recipient_vcpu,
                core_id = decision.core_id,
                state = ?self.vms[recipient_idx].control.vcpu_state(decision.recipient_vcpu),
                waiter_ready = self.vms[recipient_idx].kflux_waiter_ready(decision.recipient_vcpu),
                "HF_TPCH_POOL_ACTIVATION_ATTEMPT"
            );
        }

        if self.wake_vcpu(recipient_idx, decision.recipient_vcpu, decision.core_id) {
            self.orchestrator.record_allocation(
                decision.recipient_vm,
                decision.recipient_vcpu,
                decision.core_id,
            );
            self.clear_pending_network_wakes_for_vm(decision.recipient_vm);
            if decision.recipient_vcpu < 64 {
                self.clear_packet_lane_residency(decision.recipient_vm, decision.recipient_vcpu);
            }
            self.runtime_congestion_stats.packet_pool_wake_grants = self
                .runtime_congestion_stats
                .packet_pool_wake_grants
                .saturating_add(1);
            debug!(
                recipient_vm = decision.recipient_vm,
                recipient_vcpu = decision.recipient_vcpu,
                core_id = decision.core_id,
                "Pool activation complete"
            );
            if self.tpch_wake_profile_enabled {
                info!(
                    target: "tpch_profile",
                    kind = "HF_TPCH_POOL_ACTIVATION_OK",
                    tick = self.slow_pass_executions,
                    recipient_vm = decision.recipient_vm,
                    recipient_vcpu = decision.recipient_vcpu,
                    core_id = decision.core_id,
                    state = ?self.vms[recipient_idx].control.vcpu_state(decision.recipient_vcpu),
                    "HF_TPCH_POOL_ACTIVATION_OK"
                );
            }
        } else if self.tpch_wake_profile_enabled {
            info!(
                target: "tpch_profile",
                kind = "HF_TPCH_POOL_ACTIVATION_FAIL",
                tick = self.slow_pass_executions,
                recipient_vm = decision.recipient_vm,
                recipient_vcpu = decision.recipient_vcpu,
                core_id = decision.core_id,
                state = ?self.vms[recipient_idx].control.vcpu_state(decision.recipient_vcpu),
                waiter_ready = self.vms[recipient_idx].kflux_waiter_ready(decision.recipient_vcpu),
                "HF_TPCH_POOL_ACTIVATION_FAIL"
            );
        }
        // On wake failure, no harvest event to emit — no donor was
        // parked, so no recovery bookkeeping is needed. The core remains
        // in whatever state `wake_vcpu` left it (rollback_staged_wake on
        // the internal failure path) and will naturally re-enter the pool
        // on the next `rebuild_free_core_pool` tick if still unassigned.
    }

    /// Actuate a reallocation decision.
    ///
    /// Protocol: request donor park → wait for the reclaim-safe `ParkAck`
    /// boundary → hand the reclaimed core to the recipient.
    ///
    /// The donor stays in `Parked` after reclaim rather than transitioning to
    /// `Dormant`; guest execution remains behind the explicit wake boundary
    /// until a later host-owned wake path completes.
    ///
    /// Fully lock-free — all ControlPlane methods use per-vCPU AtomicU64.
    ///
    /// On timeout, cancels the park request and skips this decision.
    ///
    /// Dispatches to [`actuate_pool_activation`] when `decision.from_pool`
    /// is true — pool activations have no donor to park, just a recipient
    /// vCPU to wake on a free core.
    #[doc(hidden)]
    pub fn actuate(&mut self, decision: &hyperflux_vmm::orchestrator::ReallocationDecision) {
        // Pool-activation fast path: no donor and no park protocol. The core
        // came from the free-core pool (voluntary park or never-allocated
        // managed core); wake the recipient's dormant vCPU on it and record
        // for hysteresis.
        if decision.from_pool {
            self.actuate_pool_activation(decision);
            return;
        }

        debug!(
            donor_vm = decision.donor_vm,
            recipient_vm = decision.recipient_vm,
            core_id = decision.core_id,
            "Actuating reallocation"
        );

        // Look up donor and recipient once to avoid redundant Vec scans on the hot path.
        let donor_idx = match self.vms.iter().position(|vm| vm.id == decision.donor_vm) {
            Some(i) => i,
            None => return,
        };
        let recipient_idx = match self
            .vms
            .iter()
            .position(|vm| vm.id == decision.recipient_vm)
        {
            Some(i) => i,
            None => return,
        };
        if !self.vms[recipient_idx].allows_core(decision.core_id) {
            warn!(
                recipient_vm = decision.recipient_vm,
                recipient_vcpu = decision.recipient_vcpu,
                core_id = decision.core_id,
                "skipping stale reallocation decision outside recipient allowed_cores"
            );
            return;
        }
        if self.vms[recipient_idx].status == VmStatus::BootPending
            && self.vms[recipient_idx].startup_admission_profile_enabled()
        {
            self.vms[recipient_idx].refresh_startup_admission_thread_profile();
            let trace = self.vms[recipient_idx].startup_admission_trace_mut();
            trace.decisions_seen = trace.decisions_seen.saturating_add(1);
        }

        if self.uses_kflux_path()
            && self.vcpu_has_wakeable_state(recipient_idx, decision.recipient_vcpu)
            && !self.vms[recipient_idx].kflux_waiter_ready(decision.recipient_vcpu)
        {
            self.kflux_waiter_not_ready_deferrals =
                self.kflux_waiter_not_ready_deferrals.saturating_add(1);
            debug!(
                recipient_vm = decision.recipient_vm,
                recipient_vcpu = decision.recipient_vcpu,
                core_id = decision.core_id,
                state = ?self.vms[recipient_idx]
                    .control
                    .vcpu_state(decision.recipient_vcpu),
                "deferring kFlux handoff until recipient host thread is in waiter"
            );
            return;
        }

        if self.core_has_pending_grant(decision.core_id) {
            return;
        }

        // Begin harvest-event context. From here, every early
        // return must emit a failure event so every harvest attempt is recorded.
        let harvest_ctx = self.begin_harvest(decision);

        self.start_handoff(donor_idx, recipient_idx, decision, harvest_ctx);
    }

    /// Start moving a core from a running donor to the recipient, and return
    /// without waiting for either. `poll_pending_grants` finishes it.
    ///
    /// Under kFlux the recipient's activation is staged first. The donor's thread
    /// finds it when it enters `kflux_park()` and hands the core over directly.
    fn start_handoff(
        &mut self,
        donor_idx: usize,
        recipient_idx: usize,
        decision: &hyperflux_vmm::orchestrator::ReallocationDecision,
        harvest_ctx: HarvestContext,
    ) {
        // Name the donor as the core's owner before any command is published
        // that can install the recipient there.
        let donor_owner = match self.kflux.as_ref() {
            Some(kflux) => {
                let donor_tid = self.vms[donor_idx]
                    .vcpu_tids
                    .get(decision.donor_vcpu)
                    .copied()
                    .unwrap_or(0);
                match kflux.capture_core_owner(decision.core_id, donor_tid) {
                    Ok(owner) => Some(owner),
                    Err(error) => {
                        warn!(
                            donor_vm = decision.donor_vm,
                            donor_vcpu = decision.donor_vcpu,
                            core_id = decision.core_id,
                            %error,
                            "failed to capture exact kFlux donor owner"
                        );
                        self.emit_harvest_failure(&harvest_ctx, "kflux_donor_owner_capture_failed");
                        return;
                    }
                }
            }
            None => None,
        };

        let Some(previous_state) =
            self.stage_wake(recipient_idx, decision.recipient_vcpu, decision.core_id)
        else {
            self.emit_harvest_failure(&harvest_ctx, "stage_wake_rejected");
            return;
        };
        let command = self.prestage_kflux_handoff_wake(
            recipient_idx,
            decision.recipient_vcpu,
            decision.core_id,
        );
        if self.uses_kflux_path() && command.is_none() {
            self.rollback_staged_wake(
                recipient_idx,
                decision.recipient_vcpu,
                decision.core_id,
                previous_state,
            );
            self.emit_harvest_failure(&harvest_ctx, "kflux_actuate_staged_wake_failed");
            return;
        }
        let mut donor = CoreRelease::new(
            decision.donor_vm,
            decision.donor_vcpu,
            decision.core_id,
            donor_owner,
        );
        self.drive_release(&mut donor);
        let handoff = PendingHandoff {
            donor,
            harvest_ctx,
            donor_left: false,
            failure_reported: false,
        };
        self.push_pending_grant(
            recipient_idx,
            decision.recipient_vcpu,
            decision.core_id,
            previous_state,
            command,
            Some(handoff),
        );
    }

    /// Get a vCPU one step closer to leaving its core, and return whether it has.
    ///
    /// Called on every fast pass. It asks the guest to park and repeats the
    /// interrupt, because FluxOS drops one that lands in a scheduler window.
    /// After the deadline it also stops the vCPU from the host side.
    fn drive_release(&mut self, release: &mut CoreRelease) -> bool {
        let &mut CoreRelease {
            vm_id,
            vcpu_id,
            core_id,
            ..
        } = release;
        let Some(vm_idx) = self
            .vms
            .iter()
            .position(|vm| vm.id == vm_id && vm.retains_assigned_cores())
        else {
            return true;
        };
        let on_core = |dataplane: &Self| {
            matches!(
                dataplane.vms[vm_idx].control.vcpu_state(vcpu_id),
                VcpuState::Active(core) | VcpuState::Parking(core) if core == core_id
            )
        };
        if !on_core(self) {
            return true;
        }

        // A `cooperative-only` build measures the system without the power to
        // preempt or stop a guest. It only does so for a VM that goes away.
        let may_interrupt = cfg!(not(feature = "cooperative-only")) || release.stop_now;
        // There is no guest to ask while the thread sleeps on the host.
        if may_interrupt
            && self.vms[vm_idx].control.sleeps_on_host(vcpu_id)
            && self.detach_during_host_wait(vm_idx, vcpu_id, core_id)
        {
            release.detached = true;
            return true;
        }

        // Also covers a vCPU that left and then resumed on the same core. The
        // request waits while the guest has not taken its last wake yet.
        let asked_now = matches!(
            self.vms[vm_idx].control.vcpu_state(vcpu_id),
            VcpuState::Active(_)
        ) && (self.vms[vm_idx].publish_forced_park(vcpu_id).is_ok()
            || self.vms[vm_idx]
                .publish_forced_park_superseding_activate(vcpu_id)
                .is_ok());
        #[cfg(any(test, feature = "testing"))]
        if self.test_hooks.park_wait_result == Some(true) {
            let _ = self.vms[vm_idx].control.confirm_park(vcpu_id);
        }
        if self.vms[vm_idx].control.poll_park_status(vcpu_id) {
            let _ = self.vms[vm_idx].control.confirm_park(vcpu_id);
        }

        let repeat_due = release
            .last_interrupt
            .is_none_or(|at| at.elapsed() >= STOP_INTERRUPT_INTERVAL);
        if may_interrupt && on_core(self) && (asked_now || repeat_due) {
            if release.stop_now || self.release_is_late(release) {
                self.vms[vm_idx].request_stop(vcpu_id);
                release.stop_requested = true;
            } else {
                self.vms[vm_idx].queue_forced_preempt(vcpu_id);
            }
            release.last_interrupt = Some(std::time::Instant::now());
            let interrupt =
                self.interrupt_vcpu_on_core_exact(vm_idx, vcpu_id, core_id, release.owner);
            // kFlux can start the recipient as soon as the donor's thread sleeps on the
            // host. If that thread wakes up before the host has taken its core, the two
            // share the core until it leaves the guest, so signal the thread itself. The
            // recipient gets no signal.
            if interrupt == CoreOwnerInterrupt::StaleOwner && on_core(self) {
                self.interrupt_vcpu(vm_idx, vcpu_id);
            }
        }

        !on_core(self)
    }

    /// Take the core of a vCPU whose thread sleeps on the host. Fails if it has just
    /// woken up.
    ///
    /// Its next steps in the kernel must not disturb the new owner of the core, so the
    /// thread moves to the control core. There it only finds out that it has no core any
    /// more, and sleeps until the VM gives it one. The rest of its work waits until then.
    fn detach_during_host_wait(&mut self, vm_idx: usize, vcpu_id: usize, core_id: usize) -> bool {
        let vm = &self.vms[vm_idx];
        if !vm.control.detach_during_host_wait(vcpu_id, core_id) {
            return false;
        }
        if let Some(&tid) = vm.vcpu_tids.get(vcpu_id) {
            self.set_tid_affinity_to_core(tid, self.ctrl_core);
        }
        self.host_wait_core_releases = self.host_wait_core_releases.saturating_add(1);
        true
    }

    /// Call once when a vCPU has left its core after a request.
    fn count_forced_stop(&mut self, release: &CoreRelease) {
        let stopped = release.stop_requested
            && self.vms.iter().any(|vm| {
                vm.id == release.vm_id
                    && vm.control.vcpu_state(release.vcpu_id) == VcpuState::Stopped
            });
        if stopped {
            self.forced_vcpu_stops = self.forced_vcpu_stops.saturating_add(1);
            warn!(
                vm_id = release.vm_id,
                vcpu_id = release.vcpu_id,
                waited_us = release.started.elapsed().as_micros() as u64,
                "guest did not park in time; stopped its vCPU"
            );
        }
    }

    fn release_is_late(&self, release: &CoreRelease) -> bool {
        let deadline = PARK_DEADLINE;
        #[cfg(any(test, feature = "testing"))]
        let deadline = self.test_hooks.park_wait_timeout.unwrap_or(deadline);
        release.started.elapsed() >= deadline
    }

    /// Take a vCPU off its core for a control command that reports the result.
    /// On `false` the request is still pending in the guest.
    fn release_core_and_wait(&mut self, vm_idx: usize, vcpu_id: usize, core_id: usize) -> bool {
        let mut release = CoreRelease::new(self.vms[vm_idx].id, vcpu_id, core_id, None);
        while !self.drive_release(&mut release) {
            if release.started.elapsed() >= HANDOFF_COMMAND_TIMEOUT {
                return false;
            }
            self.forward_packets();
        }
        self.count_forced_stop(&release);
        if release.detached {
            self.vacate_after_host_wait(core_id);
        }
        true
    }

    /// Tell kFlux that a core is free.
    ///
    /// A thread that parks on its core does so itself. A detached one goes to sleep on
    /// another core.
    fn vacate_after_host_wait(&self, core_id: usize) {
        // The command of a pending grant has the same effect.
        if !self.core_has_pending_grant(core_id)
            && let Some(kflux) = self.kflux.as_ref()
            && let Err(error) = kflux.stage_vacate(core_id)
        {
            warn!(core_id, %error, "could not tell kFlux that a core is free");
        }
    }

    /// Wait until a vCPU that has left its core can be woken. The guest says that it has
    /// parked a moment before its host thread begins to wait in kFlux.
    fn wait_until_wakeable(&mut self, vm_idx: usize, vcpu_id: usize) {
        let started = std::time::Instant::now();
        while self.vcpu_has_wakeable_state(vm_idx, vcpu_id)
            && !self.vcpu_wakeable_now(vm_idx, vcpu_id)
            && started.elapsed() < HANDOFF_COMMAND_TIMEOUT
        {
            self.forward_packets();
        }
    }

    /// Stop the donors of pending handoffs that involve a VM about to go away,
    /// or of all of them. The transfers then complete without their guests.
    fn stop_handoff_donors(&mut self, vm_id: Option<VmId>) {
        for pending in &mut self.pending_grants {
            if let Some(handoff) = pending.handoff.as_mut()
                && vm_id.is_none_or(|id| id == pending.vm_id || id == handoff.donor.vm_id)
                && !handoff.donor.stop_now
            {
                handoff.donor.stop_now = true;
                handoff.donor.last_interrupt = None;
            }
        }
    }

    /// Account for a handed-over core that has reached its recipient.
    fn finish_handoff(&mut self, pending: &PendingGrant) {
        let &PendingGrant {
            vm_id,
            vcpu_id,
            core_id,
            handoff: Some(handoff),
            ..
        } = pending
        else {
            return;
        };
        if handoff.failure_reported {
            return;
        }
        // Record allocation for hysteresis tracking.
        self.orchestrator.record_allocation(vm_id, vcpu_id, core_id);
        self.clear_pending_network_wakes_for_vm(vm_id);
        if vcpu_id < 64 {
            self.clear_packet_lane_residency(vm_id, vcpu_id);
        }
        self.maybe_warn_on_slow_reallocation(
            vm_id,
            vcpu_id,
            core_id,
            &handoff.harvest_ctx,
            handoff.donor.started.elapsed(),
        );

        if !handoff.harvest_ctx.is_turn() {
            self.monitor.transferred(handoff.donor.started.elapsed());
        }
        // Emit the completed harvest event. One core per
        // `actuate()` call today; the byte in the schema reserves room for
        // future batched transfers.
        self.runtime_transfer_host_complete(handoff.harvest_ctx.harvest_id);
        self.emit_harvest_success(&handoff.harvest_ctx, 1);
    }

    /// Report that a pending handoff gave its recipient nothing. The donor has
    /// left by now, so the core goes back to the free pool by itself.
    fn report_failed_handoff(&mut self, pending: &PendingGrant, reason: &'static str) {
        if let Some(handoff) = pending.handoff
            && !handoff.failure_reported
        {
            self.emit_harvest_failure(&handoff.harvest_ctx, reason);
        }
    }

    fn maybe_warn_on_slow_reallocation(
        &self,
        recipient_vm: VmId,
        recipient_vcpu: usize,
        core_id: usize,
        harvest_ctx: &HarvestContext,
        elapsed: std::time::Duration,
    ) {
        #[cfg(any(test, feature = "testing"))]
        let _ = (recipient_vm, recipient_vcpu, core_id, harvest_ctx, elapsed);

        #[cfg(not(any(test, feature = "testing")))]
        if elapsed > REALLOCATION_LATENCY_WARN_THRESHOLD {
            warn!(
                donor_vm = harvest_ctx.donor_vm_id,
                recipient_vm,
                recipient_vcpu,
                core_id,
                kflux = self.uses_kflux_path(),
                elapsed_us = elapsed.as_micros() as u64,
                threshold_us = REALLOCATION_LATENCY_WARN_THRESHOLD.as_micros() as u64,
                "core reallocation exceeded latency budget"
            );
        }
    }

    /// Detect 0-core VMs with stranded work and auto-wake an inactive vCPU.
    ///
    /// Test entry point for the wake protocol. The control loop itself routes
    /// zero-core work through `plan_reallocations`, so LC pressure is handled
    /// before BE/ADV recovery.
    #[doc(hidden)]
    pub fn wake_stranded_vms(&mut self, metrics: &[VmMetrics]) {
        let mut stranded_vms: Vec<&VmMetrics> = metrics
            .iter()
            .filter(|vm_metrics| vm_metrics.has_stranded_work())
            .collect();
        stranded_vms.sort_by(|a, b| {
            b.priority
                .grant_rank()
                .cmp(&a.priority.grant_rank())
                .then_with(|| {
                    b.inactive_runnable_pressure_ns()
                        .cmp(&a.inactive_runnable_pressure_ns())
                })
        });

        for vm_metrics in stranded_vms {
            // Find any inactive vCPU that can legally be reactivated. This may
            // be a Dormant, Yielded, or Parked vCPU.
            let inactive_vcpu = match vm_metrics.pick_dormant_vcpu() {
                Some(v) => v,
                None => continue,
            };

            // Directly activate without going through plan_reallocations
            if let Some(vm_idx) = self.vms.iter().position(|vm| vm.id == vm_metrics.vm_id) {
                if self.vms[vm_idx].status == VmStatus::Faulted {
                    continue;
                }
                // Find a free core from the VM core pool that satisfies this
                // VM's placement constraint.
                let core = match self.find_free_core_for_vm(vm_idx) {
                    Some(c) => c,
                    None => continue,
                };
                if self.wake_vcpu(vm_idx, inactive_vcpu, core) {
                    // Record for hysteresis so plan_reallocations doesn't immediately
                    // preempt the newly woken core on this same cycle.
                    self.orchestrator
                        .record_allocation(vm_metrics.vm_id, inactive_vcpu, core);

                    info!(
                        vm_id = vm_metrics.vm_id,
                        vcpu = inactive_vcpu,
                        core,
                        "Auto-woke stranded 0-core VM"
                    );

                    self.runtime_congestion_stats.packet_pool_wake_grants = self
                        .runtime_congestion_stats
                        .packet_pool_wake_grants
                        .saturating_add(1);
                }
            }
        }
    }

    /// Rebuild the orchestrator's free-core pool from live VM state.
    ///
    /// Walks the managed `vm_cores` pool and pushes every core that is NOT
    /// currently pinned to an Active/Parking vCPU of a running VM, minus any
    /// cores reserved for pending donor restores. Called once per tick,
    /// after Packet/runtime direct wake handling, so the pool excludes
    /// same-tick wakes. This replaces any leftover pool entries from the
    /// previous tick (they may no longer be free).
    ///
    /// Rebuilds free-core state from VM state rather than tracking it by
    /// per-event set/clear.
    #[doc(hidden)]
    pub fn rebuild_free_core_pool(&mut self) {
        self.prune_kflux_core_backoff();
        self.prune_packet_lane_leases();
        let now = std::time::Instant::now();
        self.assigned_core_scratch.clear();
        self.pending_grant_core_scratch.clear();
        self.free_core_scratch.clear();

        for vm in self.vms.iter().filter(|vm| vm.retains_assigned_cores()) {
            for vcpu_id in 0..vm.control.num_vcpus() {
                if let Some(core) = vm.control.core_assignment(vcpu_id) {
                    self.assigned_core_scratch.grow_and_insert(core);
                }
            }
        }
        for grant in &self.pending_grants {
            self.pending_grant_core_scratch
                .grow_and_insert(grant.core_id);
        }

        let mut skipped_backoff = 0u64;
        let mut skipped_packet_lease = 0u64;
        for core_idx in 0..self.vm_cores.len() {
            let core = self.vm_cores[core_idx];
            let base_assignable = !self.assigned_core_scratch.contains(core)
                && !self.pending_grant_core_scratch.contains(core)
                && !self.kflux_quarantined_cores.contains(&core)
                && self.kflux_core_slot_is_idle(core);
            if !base_assignable {
                continue;
            }
            if self.packet_core_reserved_by_lease(core, now) {
                skipped_packet_lease = skipped_packet_lease.saturating_add(1);
                continue;
            }
            if self.core_in_kflux_backoff_at(core, now) {
                skipped_backoff = skipped_backoff.saturating_add(1);
                continue;
            }
            self.free_core_scratch.grow_and_insert(core);
        }
        self.kflux_core_backoff_blocks = self
            .kflux_core_backoff_blocks
            .saturating_add(skipped_backoff);
        self.runtime_congestion_stats
            .packet_core_lease_excluded_free_cores = self
            .runtime_congestion_stats
            .packet_core_lease_excluded_free_cores
            .saturating_add(skipped_packet_lease);
        self.orchestrator
            .set_free_pool(self.free_core_scratch.ones());
    }

    fn pending_grant_cores(&self) -> HashSet<usize> {
        self.pending_grants
            .iter()
            .map(|grant| grant.core_id)
            .collect()
    }

    fn core_has_pending_grant(&self, core_id: usize) -> bool {
        self.pending_grants
            .iter()
            .any(|grant| grant.core_id == core_id)
    }

    fn kflux_core_slot_is_idle(&self, core_id: usize) -> bool {
        let Some(kflux) = self.kflux.as_ref() else {
            return true;
        };
        let snapshot = kflux.snapshot(core_id);
        snapshot.busy == 0 && snapshot.generation == snapshot.complete_gen
    }

    fn kflux_activation_pending_waiter(snapshot: KfluxCoreSnapshot, command: KfluxCommand) -> bool {
        snapshot.status == KFLUX_STATUS_PENDING_WAITER
            && snapshot.pending_tid > 0
            && snapshot.complete_gen < command.generation
            && snapshot.generation >= command.generation
    }

    fn kflux_command_unaccepted_current(
        snapshot: KfluxCoreSnapshot,
        command: KfluxCommand,
    ) -> bool {
        snapshot.generation == command.generation
            && snapshot.last_gen < command.generation
            && snapshot.complete_gen < command.generation
            && snapshot.status == KFLUX_STATUS_BUSY
    }

    fn kflux_activation_accepted(snapshot: KfluxCoreSnapshot, command: KfluxCommand) -> bool {
        snapshot.last_gen == command.generation
            || snapshot.complete_gen == command.generation
            || Self::kflux_activation_pending_waiter(snapshot, command)
    }

    /// Find an unassigned core from the VM core pool.
    ///
    /// A core is "free" if no VM currently has an Active or Parking vCPU
    /// assigned to it.
    #[doc(hidden)]
    pub fn find_free_core(&mut self) -> Option<usize> {
        self.find_free_core_for_allowed(None)
    }

    fn find_free_core_for_vm(&mut self, vm_idx: usize) -> Option<usize> {
        let allowed_cores = self.vms[vm_idx].allowed_cores.clone();
        self.find_free_core_for_allowed(allowed_cores.as_ref())
    }

    fn find_free_core_for_allowed(&mut self, allowed_cores: Option<&FixedBitSet>) -> Option<usize> {
        self.prune_kflux_core_backoff();
        self.prune_packet_lane_leases();
        let now = std::time::Instant::now();
        let pending_grant_cores = self.pending_grant_cores();
        let assigned: HashSet<usize> = self
            .vms
            .iter()
            .filter(|vm| vm.retains_assigned_cores())
            .flat_map(|vm| {
                (0..vm.control.num_vcpus())
                    .filter_map(|i| vm.control.core_assignment(i))
                    .collect::<Vec<_>>()
            })
            .collect();

        let cores = self.vm_cores.clone();
        for core in cores {
            if allowed_cores
                .map(|allowed| core >= allowed.len() || !allowed.contains(core))
                .unwrap_or(false)
            {
                continue;
            }
            if assigned.contains(&core)
                || pending_grant_cores.contains(&core)
                || self.kflux_quarantined_cores.contains(&core)
                || self.packet_core_reserved_by_lease(core, now)
                || !self.kflux_core_slot_is_idle(core)
            {
                continue;
            }
            if self.core_in_kflux_backoff_at(core, now) {
                self.kflux_core_backoff_blocks = self.kflux_core_backoff_blocks.saturating_add(1);
                continue;
            }
            return Some(core);
        }
        None
    }

    /// Handle Wake command: activate a dormant vCPU on a specific core.
    #[doc(hidden)]
    pub fn cmd_wake(&mut self, vm_id: VmId, vcpu_id: usize, core_id: usize) -> ApiResponse {
        let vm_idx = match self.vms.iter().position(|vm| vm.id == vm_id) {
            Some(idx) => idx,
            None => return ApiResponse::error(format!("VM {vm_id} not found")),
        };

        if self.vms[vm_idx].status == VmStatus::Faulted {
            return ApiResponse::error(format!("VM {vm_id} is faulted; destroy it before reuse"));
        }

        if !self.vms[vm_idx].is_schedulable() {
            return ApiResponse::error(format!("VM {vm_id} is not schedulable"));
        }

        if vcpu_id >= self.vms[vm_idx].config.num_vcpus {
            return ApiResponse::error(format!(
                "vCPU {vcpu_id} does not exist (VM has {} vCPUs)",
                self.vms[vm_idx].config.num_vcpus
            ));
        }

        if !self.vm_cores.contains(&core_id) {
            return ApiResponse::error(format!("Core {core_id} is not in the VM core pool"));
        }
        if !self.vms[vm_idx].allows_core(core_id) {
            return ApiResponse::error(format!(
                "Core {core_id} is outside VM {vm_id}'s allowed_cores constraint"
            ));
        }
        if self.pending_grant_cores().contains(&core_id) {
            return ApiResponse::error(format!("Core {core_id} has a pending grant"));
        }

        if self.wake_vcpu(vm_idx, vcpu_id, core_id) {
            ApiResponse::ok(format!("Woke VM {vm_id} vCPU {vcpu_id} on core {core_id}"))
        } else {
            let state = self.vms[vm_idx].control.vcpu_state(vcpu_id);
            ApiResponse::error(format!(
                "Cannot wake VM {vm_id} vCPU {vcpu_id} from state {state:?} on core {core_id}"
            ))
        }
    }

    #[doc(hidden)]
    pub fn cmd_schedule(&mut self, vm_id: VmId, vcpu_id: usize, core_id: usize) -> ApiResponse {
        let vm_idx = match self.vms.iter().position(|vm| vm.id == vm_id) {
            Some(idx) => idx,
            None => return ApiResponse::error(format!("VM {vm_id} not found")),
        };

        if self.vms[vm_idx].status == VmStatus::Faulted {
            return ApiResponse::error(format!("VM {vm_id} is faulted; destroy it before reuse"));
        }

        if !self.vms[vm_idx].is_schedulable() {
            return ApiResponse::error(format!("VM {vm_id} is not schedulable"));
        }

        if vcpu_id >= self.vms[vm_idx].config.num_vcpus {
            return ApiResponse::error(format!(
                "vCPU {vcpu_id} does not exist (VM has {} vCPUs)",
                self.vms[vm_idx].config.num_vcpus
            ));
        }

        if !self.vm_cores.contains(&core_id) {
            return ApiResponse::error(format!("Core {core_id} is not in the VM core pool"));
        }
        if !self.vms[vm_idx].allows_core(core_id) {
            return ApiResponse::error(format!(
                "Core {core_id} is outside VM {vm_id}'s allowed_cores constraint"
            ));
        }
        if self.pending_grant_cores().contains(&core_id) {
            return ApiResponse::error(format!("Core {core_id} has a pending grant"));
        }
        if self.core_has_pending_grant(core_id) {
            return ApiResponse::error(format!("Core {core_id} already has a pending kFlux grant"));
        }

        let started_tsc = host_tsc_now_fence();
        let observed_seq = self.vms[vm_idx].control.wake_completion_seq(vcpu_id);
        if !self.wake_vcpu(vm_idx, vcpu_id, core_id) {
            let state = self.vms[vm_idx].control.vcpu_state(vcpu_id);
            return ApiResponse::error(format!(
                "Cannot schedule VM {vm_id} vCPU {vcpu_id} from state {state:?} on core {core_id}"
            ));
        }

        let wake_timeout = if self.kflux.is_some() {
            KFLUX_ASYNC_GRANT_DEADLINE
        } else {
            hyperflux_vmm::DEFAULT_PARK_ACK_TIMEOUT
        };
        if !self.wait_for_wake_activation(vm_idx, vcpu_id, observed_seq, wake_timeout) {
            return ApiResponse::error(format!(
                "Timed out scheduling VM {vm_id} vCPU {vcpu_id} on core {core_id}; state={:?}",
                self.vms[vm_idx].control.vcpu_state(vcpu_id)
            ));
        }

        let finished_tsc = host_tsc_now_fence();
        ApiResponse::ok_with_data(
            format!("Scheduled VM {vm_id} vCPU {vcpu_id} on core {core_id}"),
            serde_json::json!({
                "elapsed_ns": self.host_tsc_delta_ns(finished_tsc, started_tsc),
                "start_tsc": started_tsc,
                "end_tsc": finished_tsc,
                "host_tsc_khz": self.host_tsc_khz.get(),
                "timing_source": "host_tsc_now_fence",
                "state": format!("{:?}", self.vms[vm_idx].control.vcpu_state(vcpu_id)),
                "core_id": core_id,
                "kflux": self.kflux.is_some(),
            }),
        )
    }

    #[doc(hidden)]
    pub fn cmd_core_alloc_cycle(
        &mut self,
        vm_id: VmId,
        vcpu_id: usize,
        core_id: usize,
    ) -> ApiResponse {
        let deschedule = self.cmd_deschedule(vm_id, vcpu_id);
        if !deschedule.success {
            return deschedule;
        }
        let schedule = self.cmd_schedule(vm_id, vcpu_id, core_id);
        if !schedule.success {
            return schedule;
        }

        let deschedule_data = deschedule.data.unwrap_or_default();
        let schedule_data = schedule.data.unwrap_or_default();
        let deschedule_ns = deschedule_data
            .get("elapsed_ns")
            .and_then(serde_json::Value::as_u64);
        let schedule_ns = schedule_data
            .get("elapsed_ns")
            .and_then(serde_json::Value::as_u64);

        ApiResponse::ok_with_data(
            format!("Cycled VM {vm_id} vCPU {vcpu_id} on core {core_id}"),
            serde_json::json!({
                "deschedule_ns": deschedule_ns,
                "schedule_ns": schedule_ns,
                "deschedule": deschedule_data,
                "schedule": schedule_data,
            }),
        )
    }

    #[doc(hidden)]
    pub fn cmd_core_transfer(
        &mut self,
        donor_vm: VmId,
        donor_vcpu: usize,
        recipient_vm: VmId,
        recipient_vcpu: usize,
    ) -> ApiResponse {
        self.core_transfer_inner(donor_vm, donor_vcpu, recipient_vm, recipient_vcpu, false)
    }

    fn core_transfer_inner(
        &mut self,
        donor_vm: VmId,
        donor_vcpu: usize,
        recipient_vm: VmId,
        recipient_vcpu: usize,
        measure_guest_progress: bool,
    ) -> ApiResponse {
        let donor_idx = match self.vms.iter().position(|vm| vm.id == donor_vm) {
            Some(idx) => idx,
            None => return ApiResponse::error(format!("Donor VM {donor_vm} not found")),
        };
        let recipient_idx = match self.vms.iter().position(|vm| vm.id == recipient_vm) {
            Some(idx) => idx,
            None => return ApiResponse::error(format!("Recipient VM {recipient_vm} not found")),
        };

        if self.vms[donor_idx].status == VmStatus::Faulted {
            return ApiResponse::error(format!("Donor VM {donor_vm} is faulted"));
        }
        if self.vms[recipient_idx].status == VmStatus::Faulted {
            return ApiResponse::error(format!("Recipient VM {recipient_vm} is faulted"));
        }
        if !self.vms[donor_idx].is_running() {
            return ApiResponse::error(format!("Donor VM {donor_vm} is not running"));
        }
        if !self.vms[recipient_idx].is_running() {
            return ApiResponse::error(format!("Recipient VM {recipient_vm} is not running"));
        }
        if donor_vcpu >= self.vms[donor_idx].config.num_vcpus {
            return ApiResponse::error(format!(
                "Donor vCPU {donor_vcpu} does not exist (VM has {} vCPUs)",
                self.vms[donor_idx].config.num_vcpus
            ));
        }
        if recipient_vcpu >= self.vms[recipient_idx].config.num_vcpus {
            return ApiResponse::error(format!(
                "Recipient vCPU {recipient_vcpu} does not exist (VM has {} vCPUs)",
                self.vms[recipient_idx].config.num_vcpus
            ));
        }

        let core_id = match self.vms[donor_idx].control.vcpu_state(donor_vcpu) {
            VcpuState::Active(core_id) => core_id,
            state => {
                return ApiResponse::error(format!(
                    "Donor VM {donor_vm} vCPU {donor_vcpu} is not active: {state:?}"
                ));
            }
        };
        if !self.vms[recipient_idx].allows_core(core_id) {
            return ApiResponse::error(format!(
                "Recipient VM {recipient_vm} cannot run on donor core {core_id}"
            ));
        }
        let recipient_state_before = self.vms[recipient_idx].control.vcpu_state(recipient_vcpu);
        if !(recipient_state_before == VcpuState::Dormant
            || recipient_state_before.needs_explicit_wake())
        {
            return ApiResponse::error(format!(
                "Recipient VM {recipient_vm} vCPU {recipient_vcpu} is not wakeable: {recipient_state_before:?}"
            ));
        }

        // Token preparation is outside the measured interval. Only a parked
        // recipient can be armed: its old progress cannot satisfy this token.
        let measurement = if measure_guest_progress {
            if !self.policy_paused
                || donor_vm == recipient_vm
                || donor_vcpu != 0
                || recipient_vcpu != 0
                || self.vms[donor_idx].control.num_vcpus() != 1
                || self.vms[recipient_idx].control.num_vcpus() != 1
                || recipient_state_before != VcpuState::Parked
                || self.vms[recipient_idx].control.check_status(0) != ControlStatus::ParkAck
            {
                return ApiResponse::error(
                    "Transfer measurement requires paused policy, distinct single-vCPU VMs, an active donor and a ParkAck-parked recipient",
                );
            }
            let donor_probe = self.vms[donor_idx].vm.transfer_probe();
            let recipient_probe = self.vms[recipient_idx].vm.transfer_probe();
            let Some(workload) = donor_probe.workload() else {
                return ApiResponse::error("Donor is not a ready transfer probe");
            };
            if recipient_probe.workload() != Some(workload) {
                return ApiResponse::error("Recipient transfer probe workload/version mismatch");
            }
            let (Some(donor_token), Some(recipient_token)) =
                (donor_probe.arm(), recipient_probe.arm())
            else {
                return ApiResponse::error("Transfer probe token exhausted");
            };
            let deadline = std::time::Instant::now() + TRANSFER_PROGRESS_TIMEOUT;
            while !donor_probe.progressed(donor_token) {
                if std::time::Instant::now() >= deadline {
                    return ApiResponse::error(
                        "Timed out waiting for fresh donor application progress",
                    );
                }
                std::hint::spin_loop();
            }
            Some((workload, donor_token, recipient_token))
        } else {
            None
        };

        let started_tsc = host_tsc_now_fence();
        let decision = hyperflux_vmm::orchestrator::ReallocationDecision::harvest(
            donor_vm,
            donor_vcpu,
            recipient_vm,
            recipient_vcpu,
            core_id,
        );
        self.actuate(&decision);
        self.wait_for_handoffs(|grant| {
            grant.vm_id == recipient_vm && grant.vcpu_id == recipient_vcpu
        });
        let finished_tsc = host_tsc_now_fence();

        let recipient_state_after = self.vms[recipient_idx].control.vcpu_state(recipient_vcpu);
        let donor_state_after = self.vms[donor_idx].control.vcpu_state(donor_vcpu);
        if recipient_state_after != VcpuState::Active(core_id) {
            return ApiResponse::error(format!(
                "Timed out transferring donor VM {donor_vm} vCPU {donor_vcpu} core {core_id} to recipient VM {recipient_vm} vCPU {recipient_vcpu}; recipient_state={recipient_state_after:?} donor_state={donor_state_after:?}"
            ));
        }

        if let Some((workload, donor_token, recipient_token)) = measurement {
            if donor_state_after != VcpuState::Parked {
                return ApiResponse::error("Transfer completed without reclaim-safe donor state");
            }
            let recipient_probe = self.vms[recipient_idx].vm.transfer_probe();
            let deadline = std::time::Instant::now() + TRANSFER_PROGRESS_TIMEOUT;
            while !recipient_probe.progressed(recipient_token) {
                if std::time::Instant::now() >= deadline {
                    // Ownership may already have moved. Do not roll it back to
                    // manufacture a measurement; the caller must stop and drain.
                    return ApiResponse::error(format!(
                        "Transfer applied but recipient application progress timed out: state={:?} status={:?} command={:?}",
                        self.vms[recipient_idx].control.vcpu_state(0),
                        self.vms[recipient_idx].control.check_status(0),
                        self.vms[recipient_idx].control.check_command(0),
                    ));
                }
                std::hint::spin_loop();
            }
            let progress_observed_tsc = host_tsc_now_fence();
            let donor_probe = self.vms[donor_idx].vm.transfer_probe();
            let fresh_park = donor_probe.parked(donor_token);
            let forced = donor_probe.forced(donor_token);
            let eligible =
                fresh_park && (workload == hyperflux_common::transfer_probe::YIELDING || forced);
            let path = if !fresh_park {
                "no-fresh-park"
            } else if forced {
                "forced-preempt"
            } else {
                "cooperative-boundary"
            };
            return ApiResponse::ok_with_data(
                "Cross-VM application progress observed",
                serde_json::json!({
                    "measurement_contract": "cross-vm-app-progress-v1",
                    "actuation_backend": if self.kflux.is_some() { "kflux" } else { "affinity" },
                    "workload": if workload == hyperflux_common::transfer_probe::YIELDING { "yielding" } else { "non-yielding" },
                    "donor_vm": donor_vm, "recipient_vm": recipient_vm,
                    "donor_vcpu": donor_vcpu, "recipient_vcpu": recipient_vcpu,
                    "core_id": core_id,
                    "donor_token": donor_token, "recipient_token": recipient_token,
                    "fresh_park_ack": fresh_park, "forced_preempt": forced,
                    "eligible": eligible, "path": path,
                    "start_tsc": started_tsc,
                    "host_activation_observed_tsc": finished_tsc,
                    "progress_observed_tsc": progress_observed_tsc,
                    "host_tsc_khz": self.host_tsc_khz.get(),
                    "elapsed_ns": self.host_tsc_delta_ns(progress_observed_tsc, started_tsc),
                    "host_activation_ns": self.host_tsc_delta_ns(finished_tsc, started_tsc),
                }),
            );
        }

        ApiResponse::ok_with_data(
            format!(
                "Transferred core {core_id} from VM {donor_vm} vCPU {donor_vcpu} to VM {recipient_vm} vCPU {recipient_vcpu}"
            ),
            serde_json::json!({
                "elapsed_ns": self.host_tsc_delta_ns(finished_tsc, started_tsc),
                "start_tsc": started_tsc,
                "end_tsc": finished_tsc,
                "host_tsc_khz": self.host_tsc_khz.get(),
                "timing_source": "host_tsc_now_fence",
                "core_id": core_id,
                "donor_state": format!("{:?}", donor_state_after),
                "recipient_state": format!("{:?}", recipient_state_after),
                "kflux": self.kflux.is_some(),
            }),
        )
    }

    /// Drive the handoffs a control command depends on to their end.
    fn wait_for_handoffs(&mut self, involved: impl Fn(&PendingGrant) -> bool) {
        let deadline = std::time::Instant::now() + HANDOFF_COMMAND_TIMEOUT;
        loop {
            self.poll_pending_grants();
            let pending = self
                .pending_grants
                .iter()
                .any(|grant| grant.handoff.is_some() && involved(grant));
            if !pending || std::time::Instant::now() >= deadline {
                return;
            }
            self.forward_packets();
        }
    }

    #[cfg(any(test, feature = "testing"))]
    #[doc(hidden)]
    pub fn test_actuate_and_wait(
        &mut self,
        decision: &hyperflux_vmm::orchestrator::ReallocationDecision,
    ) {
        self.actuate(decision);
        self.wait_for_handoffs(|_| true);
    }

    fn stage_wake(
        &mut self,
        vm_idx: usize,
        vcpu_id: usize,
        core_id: usize,
    ) -> Option<hyperflux_vmm::control::VcpuState> {
        self.prepare_runtime_wake(vm_idx, vcpu_id);
        // It may have parked by itself just after the host asked it to stop.
        self.vms[vm_idx].clear_stop(vcpu_id);
        match self.vms[vm_idx].control.wake_on_core(vcpu_id, core_id) {
            Ok(previous) => Some(previous),
            Err(e) => {
                self.runtime_congestion_stats.wake_transition_rejected_total = self
                    .runtime_congestion_stats
                    .wake_transition_rejected_total
                    .saturating_add(1);
                match e {
                    TransitionError::IllegalTransition {
                        from: VcpuState::Active(_),
                        op: LifecycleOp::WakeOnCore(_),
                    } => {
                        self.runtime_congestion_stats
                            .wake_transition_rejected_active = self
                            .runtime_congestion_stats
                            .wake_transition_rejected_active
                            .saturating_add(1);
                    }
                    TransitionError::IllegalTransition {
                        from: VcpuState::Activating(_),
                        op: LifecycleOp::WakeOnCore(_),
                    } => {
                        self.runtime_congestion_stats
                            .wake_transition_rejected_activating = self
                            .runtime_congestion_stats
                            .wake_transition_rejected_activating
                            .saturating_add(1);
                    }
                    _ => {
                        self.runtime_congestion_stats.wake_transition_rejected_other = self
                            .runtime_congestion_stats
                            .wake_transition_rejected_other
                            .saturating_add(1);
                    }
                }
                debug!(vm_id = self.vms[vm_idx].id, vcpu_id, core_id, error = ?e, "wake transition rejected");
                None
            }
        }
    }

    fn rollback_staged_wake(
        &self,
        vm_idx: usize,
        vcpu_id: usize,
        core_id: usize,
        previous: hyperflux_vmm::control::VcpuState,
    ) -> bool {
        self.vms[vm_idx]
            .control
            .rollback_wake(vcpu_id, previous, core_id)
    }

    fn wait_for_kflux_core_released(&self, core_id: usize, timeout: std::time::Duration) -> bool {
        let Some(kflux) = self.kflux.as_ref() else {
            return true;
        };

        // This is the benchmark/control-plane completion wait for deschedule.
        // It observes kFlux's mmap'd core slot instead of querying per-thread
        // parked state via ioctl, keeping the measured path shared-memory-only.
        let deadline = std::time::Instant::now() + timeout;
        let mut spins = 0u32;
        loop {
            let snapshot = kflux.snapshot(core_id);
            if snapshot.busy == 0 && snapshot.generation == snapshot.complete_gen {
                return true;
            }
            if std::time::Instant::now() >= deadline {
                return false;
            }
            if spins < 128 {
                std::hint::spin_loop();
            } else {
                std::thread::yield_now();
            }
            spins = spins.saturating_add(1);
        }
    }

    fn wait_for_wake_activation(
        &mut self,
        vm_idx: usize,
        vcpu_id: usize,
        observed_seq: u64,
        timeout: std::time::Duration,
    ) -> bool {
        let deadline = std::time::Instant::now() + timeout;
        let mut spins = 0u32;
        loop {
            if self.vms[vm_idx].control.wake_completion_seq(vcpu_id) != observed_seq
                && matches!(
                    self.vms[vm_idx].control.vcpu_state(vcpu_id),
                    VcpuState::Active(_)
                )
            {
                return true;
            }

            if self.kflux.is_some() {
                self.poll_pending_grants();
            }

            if std::time::Instant::now() >= deadline {
                return false;
            }
            if spins < 128 {
                std::hint::spin_loop();
            } else {
                std::thread::yield_now();
            }
            spins = spins.saturating_add(1);
        }
    }

    fn deliver_kflux_forced_preempt(&self, vm_idx: usize, vcpu_id: usize, core_id: usize) -> bool {
        self.deliver_kflux_forced_preempt_exact(vm_idx, vcpu_id, core_id, None)
            .is_delivered()
    }

    fn deliver_kflux_forced_preempt_exact(
        &self,
        vm_idx: usize,
        vcpu_id: usize,
        core_id: usize,
        exact_owner: Option<KfluxCoreOwner>,
    ) -> CoreOwnerInterrupt {
        #[cfg(feature = "cooperative-only")]
        {
            let _ = (vm_idx, vcpu_id, core_id, exact_owner);
            CoreOwnerInterrupt::Delivered
        }
        #[cfg(not(feature = "cooperative-only"))]
        {
            self.interrupt_vcpu_on_core_exact(vm_idx, vcpu_id, core_id, exact_owner)
        }
    }

    #[doc(hidden)]
    pub fn wake_vcpu(&mut self, vm_idx: usize, vcpu_id: usize, core_id: usize) -> bool {
        if !self.vms[vm_idx].allows_core(core_id) {
            debug!(
                vm_id = self.vms[vm_idx].id,
                vcpu_id,
                core_id,
                "wake rejected because core is outside VM allowed_cores constraint"
            );
            return false;
        }

        let startup_admission_profile = self.vms[vm_idx].status == VmStatus::BootPending
            && self.vms[vm_idx].startup_admission_profile_enabled();
        if startup_admission_profile {
            self.vms[vm_idx].refresh_startup_admission_thread_profile();
            let attempt_tsc = host_tsc_now_fence();
            let trace = self.vms[vm_idx].startup_admission_trace_mut();
            trace.wake_attempts = trace.wake_attempts.saturating_add(1);
            if trace.first_wake_attempt_tsc == 0 {
                trace.first_wake_attempt_tsc = attempt_tsc;
            }
        }

        if self.core_has_pending_grant(core_id) {
            debug!(
                vm_id = self.vms[vm_idx].id,
                vcpu_id, core_id, "wake rejected because target core already has a pending grant"
            );
            return false;
        }

        if self.uses_kflux_path() && self.vcpu_has_wakeable_state(vm_idx, vcpu_id) {
            let waiter_ready = self.vms[vm_idx].kflux_waiter_ready(vcpu_id);
            let waiter_observed_tsc = startup_admission_profile.then(host_tsc_now_fence);
            if !waiter_ready {
                self.kflux_waiter_not_ready_deferrals =
                    self.kflux_waiter_not_ready_deferrals.saturating_add(1);
                if startup_admission_profile {
                    let now = waiter_observed_tsc.unwrap_or_else(host_tsc_now_fence);
                    let trace = self.vms[vm_idx].startup_admission_trace_mut();
                    trace.waiter_not_ready_deferrals =
                        trace.waiter_not_ready_deferrals.saturating_add(1);
                    if trace.first_waiter_not_ready_tsc == 0 {
                        trace.first_waiter_not_ready_tsc = now;
                    }
                    trace.last_waiter_not_ready_tsc = now;
                }
                debug!(
                    vm_id = self.vms[vm_idx].id,
                    vcpu_id,
                    core_id,
                    state = ?self.vms[vm_idx].control.vcpu_state(vcpu_id),
                    "kFlux wake deferred until target host thread enters waiter"
                );
                return false;
            }
            if startup_admission_profile {
                self.vms[vm_idx].refresh_startup_admission_thread_profile();
                let now = waiter_observed_tsc.unwrap_or_else(host_tsc_now_fence);
                let trace = self.vms[vm_idx].startup_admission_trace_mut();
                if trace.waiter_ready_observed_tsc == 0 {
                    trace.waiter_ready_observed_tsc = now;
                }
            }
        }

        let successful_wake_enter_tsc = startup_admission_profile.then(host_tsc_now_fence);
        let requested_at = std::time::Instant::now();
        let previous = match self.stage_wake(vm_idx, vcpu_id, core_id) {
            Some(previous) => previous,
            None => return false,
        };
        if startup_admission_profile {
            let after_stage_tsc = host_tsc_now_fence();
            let trace = self.vms[vm_idx].startup_admission_trace_mut();
            if trace.successful_wake_enter_tsc == 0 {
                trace.successful_wake_enter_tsc =
                    successful_wake_enter_tsc.unwrap_or(after_stage_tsc);
            }
            if trace.after_stage_wake_tsc == 0 {
                trace.after_stage_wake_tsc = after_stage_tsc;
            }
        }

        if self.actuate_staged_wake(vm_idx, vcpu_id, core_id, previous) {
            if startup_admission_profile {
                let after_actuate_tsc = host_tsc_now_fence();
                let trace = self.vms[vm_idx].startup_admission_trace_mut();
                if trace.after_actuate_wake_tsc == 0 {
                    trace.after_actuate_wake_tsc = after_actuate_tsc;
                }
            }
            if self.kflux.is_none() {
                self.vms[vm_idx].control.complete_wake(vcpu_id);
                self.nudge_vcpu_after_wake(vm_idx, vcpu_id, core_id, previous);
                self.monitor.woke(requested_at.elapsed());
            }
            // Scheduler-owned boot admission is established when the first
            // wake is successfully staged. In the kFlux path, the guest can run
            // and voluntarily yield before the dataplane observes grant
            // completion; keeping the VM in BootPending during that window
            // causes repeated startup pool activations.
            self.vms[vm_idx].mark_scheduler_admitted();
            true
        } else {
            self.rollback_staged_wake(vm_idx, vcpu_id, core_id, previous);
            false
        }
    }

    fn actuate_staged_wake(
        &mut self,
        vm_idx: usize,
        vcpu_id: usize,
        core_id: usize,
        previous: VcpuState,
    ) -> bool {
        if self.uses_kflux_path() && !self.vms[vm_idx].kflux_waiter_ready(vcpu_id) {
            return false;
        }

        if self.kflux.is_some() {
            match self.vms[vm_idx].stage_kflux_activation(vcpu_id, core_id, "kFlux staged wake") {
                Ok(command) => {
                    self.push_pending_grant(
                        vm_idx,
                        vcpu_id,
                        core_id,
                        previous,
                        Some(command),
                        None,
                    );
                    return true;
                }
                Err(e) => {
                    warn!(vm_id = self.vms[vm_idx].id, vcpu_id, core_id, error = %e, "kFlux activate failed");
                    return false;
                }
            }
        }

        if matches!(previous, VcpuState::Dormant) && self.vms[vm_idx].has_persistent_thread(vcpu_id)
        {
            return self.vms[vm_idx].wake_dormant_persistent_vcpu(vcpu_id, core_id);
        }
        if matches!(previous, VcpuState::Dormant)
            && self.vms[vm_idx].has_pending_cold_admission_gate(vcpu_id)
        {
            if !self.pin_vcpu_to_core(vm_idx, vcpu_id, core_id) {
                return false;
            }
            return self.vms[vm_idx].admit_cold_affinity_vcpu(vcpu_id);
        }

        #[cfg(any(test, feature = "testing"))]
        if self.test_hooks.force_kflux {
            let Some(hook) = &self.test_hooks.kflux_activate else {
                return false;
            };
            let Some(&tid) = self.vms[vm_idx].vcpu_tids.get(vcpu_id) else {
                return false;
            };
            return hook(tid, core_id);
        }

        self.pin_vcpu_to_core(vm_idx, vcpu_id, core_id)
    }

    fn prestage_kflux_handoff_wake(
        &mut self,
        vm_idx: usize,
        vcpu_id: usize,
        core_id: usize,
    ) -> Option<KfluxCommand> {
        if self.uses_kflux_path() && !self.vms[vm_idx].kflux_waiter_ready(vcpu_id) {
            return None;
        }

        if self.kflux.is_some() {
            match self.vms[vm_idx].try_stage_kflux_waiter_on_core(
                vcpu_id,
                core_id,
                "kFlux staged wake",
            ) {
                Ok(command) => return command,
                Err(error) => {
                    warn!(
                        vm_id = self.vms[vm_idx].id,
                        vcpu_id,
                        core_id,
                        %error,
                        "kFlux handoff pre-stage failed"
                    );
                    return None;
                }
            }
        }

        #[cfg(any(test, feature = "testing"))]
        if self.test_hooks.force_kflux {
            let Some(hook) = &self.test_hooks.kflux_activate else {
                return None;
            };
            let &tid = self.vms[vm_idx].vcpu_tids.get(vcpu_id)?;
            return hook(tid, core_id).then_some(KfluxCommand {
                core_id,
                generation: 0,
            });
        }

        None
    }

    #[doc(hidden)]
    pub fn uses_kflux_path(&self) -> bool {
        #[cfg(any(test, feature = "testing"))]
        {
            self.kflux.is_some() || self.test_hooks.force_kflux
        }

        #[cfg(not(any(test, feature = "testing")))]
        {
            self.kflux.is_some()
        }
    }

    fn unpin_vcpu_from_vm_pool(&self, vm_idx: usize, vcpu_id: usize) -> bool {
        let Some(&tid) = self.vms[vm_idx].vcpu_tids.get(vcpu_id) else {
            return false;
        };

        self.set_tid_affinity_to_pool(tid, &self.vm_cores)
    }

    fn pin_vcpu_to_core(&self, vm_idx: usize, vcpu_id: usize, core_id: usize) -> bool {
        let Some(&tid) = self.vms[vm_idx].vcpu_tids.get(vcpu_id) else {
            return false;
        };

        self.set_tid_affinity_to_core(tid, core_id)
    }

    fn nudge_vcpu_after_wake(
        &self,
        vm_idx: usize,
        vcpu_id: usize,
        core_id: usize,
        _previous: VcpuState,
    ) {
        // Explicit wake is an admission boundary, not a reclaim boundary.
        // Forced-preempt delivery is reserved for taking a running vCPU off a
        // core; injecting it after a wake can enter FluxOS before the runtime
        // has reached a coherent scheduler frame. The backend wake itself
        // releases kFlux/affinity waiters, and this host signal only breaks a
        // thread out of KVM_RUN if it is already running there.
        //
        // That last condition is exactly what the core-addressed path checks,
        // and it matters most here: under kFlux the guest can run and
        // voluntarily re-park before this nudge lands.
        self.interrupt_vcpu_on_core(vm_idx, vcpu_id, core_id);
    }

    /// Interrupt the exact execution context occupying `core_id`.
    ///
    /// kFlux validates an immutable processed-generation and expected-TID token
    /// in its target-core IPI handler. Affinity mode retains its direct thread
    /// signal because it has no core-addressed backend.
    fn interrupt_vcpu_on_core_exact(
        &self,
        vm_idx: usize,
        vcpu_id: usize,
        core_id: usize,
        exact_owner: Option<KfluxCoreOwner>,
    ) -> CoreOwnerInterrupt {
        #[cfg(any(test, feature = "testing"))]
        if let Some(hook) = &self.test_hooks.kflux_owner_interrupt {
            let Some(&expected_tid) = self.vms[vm_idx].vcpu_tids.get(vcpu_id) else {
                return CoreOwnerInterrupt::Failed;
            };
            return match hook(core_id, expected_tid, exact_owner) {
                Ok(()) => CoreOwnerInterrupt::Delivered,
                Err(libc::ESTALE) => CoreOwnerInterrupt::StaleOwner,
                Err(_) => CoreOwnerInterrupt::Failed,
            };
        }

        if let Some(kflux) = self.kflux.as_ref() {
            let Some(&expected_tid) = self.vms[vm_idx].vcpu_tids.get(vcpu_id) else {
                warn!(
                    vm_idx,
                    vcpu_id, core_id, "exact kFlux interrupt has no donor TID"
                );
                return CoreOwnerInterrupt::Failed;
            };
            let interrupt = match exact_owner {
                Some(owner) => kflux.interrupt_core_owner(owner),
                None => kflux.interrupt_core_occupant(core_id, expected_tid),
            };
            return match interrupt {
                Ok(()) => CoreOwnerInterrupt::Delivered,
                Err(VmmError::Io(error)) if error.raw_os_error() == Some(libc::ESTALE) => {
                    debug!(
                        vm_idx,
                        vcpu_id,
                        core_id,
                        expected_tid,
                        "exact kFlux interrupt found a different core owner"
                    );
                    CoreOwnerInterrupt::StaleOwner
                }
                Err(error) => {
                    warn!(
                        vm_idx,
                        vcpu_id,
                        core_id,
                        expected_tid,
                        %error,
                        "core-addressed kFlux interrupt failed"
                    );
                    CoreOwnerInterrupt::Failed
                }
            };
        }

        self.interrupt_vcpu(vm_idx, vcpu_id);
        CoreOwnerInterrupt::Delivered
    }

    fn interrupt_vcpu_on_core(&self, vm_idx: usize, vcpu_id: usize, core_id: usize) -> bool {
        self.interrupt_vcpu_on_core_exact(vm_idx, vcpu_id, core_id, None)
            .is_delivered()
    }
    fn interrupt_vcpu(&self, vm_idx: usize, vcpu_id: usize) {
        let Some(&tid) = self.vms[vm_idx].vcpu_tids.get(vcpu_id) else {
            return;
        };

        if tid <= 0 {
            return;
        }

        unsafe {
            libc::syscall(libc::SYS_tgkill, libc::getpid(), tid, libc::SIGUSR1);
        }
    }

    fn set_tid_affinity_to_pool(&self, tid: i32, cores: &[usize]) -> bool {
        if tid <= 0 {
            return false;
        }

        #[cfg(any(test, feature = "testing"))]
        if let Some(hook) = &self.test_hooks.pool_affinity {
            return hook(tid, cores);
        }

        if let Err(error) = set_thread_affinity_to_cores(tid as libc::pid_t, cores) {
            warn!(tid, %error, "sched_setaffinity (vm pool) failed");
            return false;
        }

        true
    }

    fn set_tid_affinity_to_core(&self, tid: i32, core_id: usize) -> bool {
        if tid <= 0 {
            return false;
        }

        #[cfg(any(test, feature = "testing"))]
        if let Some(hook) = &self.test_hooks.core_affinity {
            return hook(tid, core_id);
        }

        if let Err(error) = set_thread_affinity_to_cores(tid as libc::pid_t, &[core_id]) {
            warn!(tid, core = core_id, %error, "sched_setaffinity failed");
            return false;
        }

        true
    }

    fn push_pending_grant(
        &mut self,
        vm_idx: usize,
        vcpu_id: usize,
        core_id: usize,
        previous_state: VcpuState,
        command: Option<KfluxCommand>,
        handoff: Option<PendingHandoff>,
    ) {
        let vm_id = self.vms[vm_idx].id;
        self.pending_grants
            .retain(|grant| !(grant.vm_id == vm_id && grant.vcpu_id == vcpu_id));
        let submitted_at = std::time::Instant::now();
        if self.tpch_wake_profile_enabled {
            info!(
                target: "tpch_profile",
                kind = "HF_TPCH_KFLUX_GRANT_SUBMIT",
                tick = self.slow_pass_executions,
                vm_id,
                vcpu_id,
                core_id,
                previous_state = ?previous_state,
                generation = command.map_or(0, |command| command.generation),
                "HF_TPCH_KFLUX_GRANT_SUBMIT"
            );
        }
        self.pending_grants.push(PendingGrant {
            vm_id,
            vcpu_id,
            core_id,
            previous_state,
            stage: match command {
                Some(command) => PendingGrantStage::Activating {
                    command,
                    submitted_at,
                    deadline: submitted_at + KFLUX_ASYNC_GRANT_DEADLINE,
                    kicked: false,
                },
                None => PendingGrantStage::AwaitingDonor,
            },
            handoff,
            requested_at: submitted_at,
        });
    }

    fn kflux_grant_state_for(&self, vm_idx: usize, command: KfluxCommand) -> KfluxGrantState {
        #[cfg(any(test, feature = "testing"))]
        if let Some(hook) = &self.test_hooks.kflux_grant_state {
            return hook(command);
        }
        // Without a device, the staged activation runs as soon as it is polled.
        #[cfg(any(test, feature = "testing"))]
        if self.kflux.is_none() && self.test_hooks.force_kflux {
            return KfluxGrantState::Complete;
        }

        self.vms[vm_idx].kflux_grant_state(command)
    }

    fn kflux_snapshot_for(&self, core_id: usize) -> Option<KfluxCoreSnapshot> {
        #[cfg(any(test, feature = "testing"))]
        if let Some(hook) = &self.test_hooks.kflux_snapshot {
            return hook(core_id);
        }

        self.kflux.as_ref().map(|kflux| kflux.snapshot(core_id))
    }

    fn interrupt_kflux_cores(&self, cores: &[usize]) -> Result<(), String> {
        #[cfg(any(test, feature = "testing"))]
        if let Some(hook) = &self.test_hooks.kflux_interrupt {
            return hook(cores)
                .then_some(())
                .ok_or_else(|| format!("test kFlux interrupt hook rejected cores {:?}", cores));
        }

        let Some(kflux) = self.kflux.as_ref() else {
            return Ok(());
        };
        kflux
            .interrupt_cores(cores)
            .map_err(|error| error.to_string())
    }

    fn cancel_pending_kflux_activation(
        &self,
        vm_idx: usize,
        vcpu_id: usize,
        core_id: usize,
        context: &str,
    ) -> hyperflux_vmm::Result<Option<KfluxCommand>> {
        #[cfg(any(test, feature = "testing"))]
        if let Some(hook) = &self.test_hooks.kflux_cancel {
            let Some(&tid) = self.vms[vm_idx].vcpu_tids.get(vcpu_id) else {
                return Ok(None);
            };
            if tid <= 0 {
                return Ok(None);
            }
            return Ok(hook(tid, core_id));
        }

        self.vms[vm_idx].cancel_kflux_activation(vcpu_id, core_id, context)
    }

    fn maybe_kick_kflux_command(
        &mut self,
        idx: usize,
        command: KfluxCommand,
        submitted_at: std::time::Instant,
        kick_after: std::time::Duration,
        now: std::time::Instant,
        reason: &'static str,
    ) -> bool {
        if now.duration_since(submitted_at) < kick_after {
            return false;
        }

        let Some(snapshot) = self.kflux_snapshot_for(command.core_id) else {
            return false;
        };
        if snapshot.last_gen >= command.generation || snapshot.complete_gen >= command.generation {
            return false;
        }

        if let Err(error) = self.interrupt_kflux_cores(&[command.core_id]) {
            debug!(
                core_id = command.core_id,
                generation = command.generation,
                %error,
                reason,
                "failed to kick stale kFlux core"
            );
        } else {
            debug!(
                core_id = command.core_id,
                generation = command.generation,
                slot = ?snapshot,
                reason,
                "kicked stale kFlux core"
            );
        }

        match &mut self.pending_grants[idx].stage {
            PendingGrantStage::AwaitingDonor => {}
            PendingGrantStage::Activating { kicked, .. }
            | PendingGrantStage::Cancelling { kicked, .. } => {
                *kicked = true;
            }
        }
        true
    }

    fn complete_pending_kflux_activation(
        &mut self,
        vm_idx: usize,
        pending: PendingGrant,
        late_after_cancel: bool,
    ) {
        if late_after_cancel {
            self.kflux_late_activate_after_cancel =
                self.kflux_late_activate_after_cancel.saturating_add(1);
        }

        match self.vms[vm_idx]
            .control
            .complete_backend_grant_on_core_result(pending.vcpu_id, pending.core_id)
        {
            Some(BackendGrantCompletion::Active) => {
                if self.tpch_wake_profile_enabled {
                    info!(
                        target: "tpch_profile",
                        kind = "HF_TPCH_KFLUX_GRANT_COMPLETE",
                        tick = self.slow_pass_executions,
                        vm_id = pending.vm_id,
                        vcpu_id = pending.vcpu_id,
                        core_id = pending.core_id,
                        late_after_cancel,
                        state = ?self.vms[vm_idx].control.vcpu_state(pending.vcpu_id),
                        "HF_TPCH_KFLUX_GRANT_COMPLETE"
                    );
                }
                self.orchestrator.record_allocation(
                    pending.vm_id,
                    pending.vcpu_id,
                    pending.core_id,
                );
                self.nudge_vcpu_after_wake(
                    vm_idx,
                    pending.vcpu_id,
                    pending.core_id,
                    pending.previous_state,
                );
                self.vms[vm_idx].mark_scheduler_admitted();
            }
            Some(BackendGrantCompletion::SelfQuiesced) => {
                debug!(
                    vm_id = pending.vm_id,
                    vcpu_id = pending.vcpu_id,
                    core_id = pending.core_id,
                    late_after_cancel,
                    "kFlux grant completed and vCPU self-quiesced before host poll"
                );
                self.vms[vm_idx].mark_scheduler_admitted();
            }
            None if self.vms[vm_idx]
                .control
                .needs_explicit_wake(pending.vcpu_id) =>
            {
                debug!(
                    vm_id = pending.vm_id,
                    vcpu_id = pending.vcpu_id,
                    core_id = pending.core_id,
                    late_after_cancel,
                    "kFlux grant raced with vCPU self-quiesce after reconciliation"
                );
                self.vms[vm_idx].mark_scheduler_admitted();
            }
            None => {
                warn!(
                    vm_id = pending.vm_id,
                    vcpu_id = pending.vcpu_id,
                    core_id = pending.core_id,
                    state = ?self.vms[vm_idx].control.vcpu_state(pending.vcpu_id),
                    late_after_cancel,
                    "kFlux grant completed but host state could not be reconciled"
                );
                self.report_failed_handoff(&pending, "kflux_grant_reconcile_failed");
                return;
            }
        }
        if pending.handoff.is_none() {
            self.monitor.woke(pending.requested_at.elapsed());
        }
        self.finish_handoff(&pending);
    }

    fn rollback_pending_kflux_wake(&mut self, vm_idx: usize, pending: PendingGrant) {
        self.report_failed_handoff(&pending, "kflux_grant_failed");
        self.rollback_staged_wake(
            vm_idx,
            pending.vcpu_id,
            pending.core_id,
            pending.previous_state,
        );
    }

    fn fault_kflux_backend_transaction(
        &mut self,
        vm_idx: usize,
        pending: PendingGrant,
        reason: &'static str,
    ) {
        self.report_failed_handoff(&pending, "kflux_backend_fault");
        self.kflux_backend_faults = self.kflux_backend_faults.saturating_add(1);
        self.kflux_quarantined_cores.insert(pending.core_id);

        error!(
            vm_id = pending.vm_id,
            vcpu_id = pending.vcpu_id,
            core_id = pending.core_id,
            generation = pending.stage.command_generation(),
            reason,
            "Faulting VM after kFlux backend transaction failed to terminalize"
        );

        let vm = &mut self.vms[vm_idx];
        vm.mark_faulted(VmFaultInfo {
            kind: "kflux_backend_transaction_failed",
            message: format!(
                "kFlux backend transaction for vCPU {} on core {} did not terminalize: {}",
                pending.vcpu_id, pending.core_id, reason
            ),
            vcpu_id: pending.vcpu_id,
            preferred_core: pending.core_id,
            retry_count: 0,
        });
        vm.quarantine();
    }

    fn transition_kflux_activation_to_cancel(
        &mut self,
        idx: usize,
        vm_idx: usize,
        pending: PendingGrant,
        activate_command: KfluxCommand,
        activate_accepted_at_cancel: bool,
        now: std::time::Instant,
        reason: &'static str,
    ) -> bool {
        match self.cancel_pending_kflux_activation(vm_idx, pending.vcpu_id, pending.core_id, reason)
        {
            Ok(Some(cancel_command)) => {
                self.backoff_kflux_core(pending.core_id, now);
                self.pending_grants[idx].stage = PendingGrantStage::Cancelling {
                    activate_command,
                    cancel_command,
                    activate_accepted_at_cancel,
                    submitted_at: now,
                    deadline: now + KFLUX_CANCEL_GRANT_DEADLINE,
                    kicked: false,
                };
                true
            }
            Ok(None) => {
                warn!(
                    vm_id = pending.vm_id,
                    vcpu_id = pending.vcpu_id,
                    core_id = pending.core_id,
                    reason,
                    "kFlux activation could not be cancelled because no cancel command was published"
                );
                self.fault_kflux_backend_transaction(
                    vm_idx,
                    pending,
                    "kFlux cancel command was not published",
                );
                self.pending_grants.remove(idx);
                false
            }
            Err(error) => {
                warn!(
                    vm_id = pending.vm_id,
                    vcpu_id = pending.vcpu_id,
                    core_id = pending.core_id,
                    reason,
                    %error,
                    "kFlux activation cancel publish failed"
                );
                self.fault_kflux_backend_transaction(
                    vm_idx,
                    pending,
                    "kFlux cancel command publish failed",
                );
                self.pending_grants.remove(idx);
                false
            }
        }
    }

    fn poll_pending_grants(&mut self) {
        let now = std::time::Instant::now();
        let mut idx = 0;
        while idx < self.pending_grants.len() {
            let mut pending = self.pending_grants[idx];
            // The core cannot arrive before the donor has left it, so the
            // grant's own deadline starts then.
            if let Some(handoff) = pending.handoff.as_mut() {
                let donor_left = self.drive_release(&mut handoff.donor);
                if cfg!(feature = "cooperative-only")
                    && !donor_left
                    && !handoff.failure_reported
                    && self.release_is_late(&handoff.donor)
                {
                    handoff.failure_reported = true;
                    self.emit_harvest_failure(
                        &handoff.harvest_ctx,
                        "cooperative_only_forced_preempt_disabled",
                    );
                }
                if donor_left && !handoff.donor_left {
                    self.count_forced_stop(&handoff.donor);
                    if let PendingGrantStage::Activating {
                        submitted_at,
                        deadline,
                        ..
                    } = &mut pending.stage
                    {
                        *submitted_at = now;
                        *deadline = now + KFLUX_ASYNC_GRANT_DEADLINE;
                    }
                }
                handoff.donor_left = donor_left;
                self.pending_grants[idx] = pending;
                if !donor_left {
                    idx += 1;
                    continue;
                }
            }
            let Some(vm_idx) = self.vms.iter().position(|vm| vm.id == pending.vm_id) else {
                self.report_failed_handoff(&pending, "recipient_vm_gone");
                self.pending_grants.remove(idx);
                continue;
            };

            match pending.stage {
                PendingGrantStage::AwaitingDonor => {
                    self.pending_grants.remove(idx);
                    self.complete_affinity_handoff(vm_idx, pending);
                }
                PendingGrantStage::Activating {
                    command,
                    submitted_at,
                    deadline,
                    kicked,
                } => match self.kflux_grant_state_for(vm_idx, command) {
                    KfluxGrantState::Complete => {
                        self.complete_pending_kflux_activation(vm_idx, pending, false);
                        self.pending_grants.remove(idx);
                    }
                    KfluxGrantState::Pending if now < deadline => {
                        if !kicked {
                            self.maybe_kick_kflux_command(
                                idx,
                                command,
                                submitted_at,
                                KFLUX_ASYNC_GRANT_KICK_AFTER,
                                now,
                                "pending kFlux activation",
                            );
                        }
                        idx += 1;
                    }
                    KfluxGrantState::Pending => {
                        let slot_snapshot = self.kflux_snapshot_for(pending.core_id);
                        if slot_snapshot.is_some_and(|snapshot| {
                            Self::kflux_activation_pending_waiter(snapshot, command)
                        }) {
                            self.kflux_waiter_not_ready_deferrals =
                                self.kflux_waiter_not_ready_deferrals.saturating_add(1);
                            debug!(
                                vm_id = pending.vm_id,
                                vcpu_id = pending.vcpu_id,
                                core_id = pending.core_id,
                                generation = command.generation,
                                slot = ?slot_snapshot,
                                "kFlux pending-waiter activation still waiting for target vCPU park"
                            );
                            self.pending_grants[idx].stage = PendingGrantStage::Activating {
                                command,
                                submitted_at: now,
                                deadline: now + KFLUX_ASYNC_GRANT_DEADLINE,
                                kicked: false,
                            };
                            idx += 1;
                            continue;
                        } else if slot_snapshot.is_some_and(|snapshot| {
                            Self::kflux_command_unaccepted_current(snapshot, command)
                        }) {
                            self.kflux_unaccepted_command_deferrals =
                                self.kflux_unaccepted_command_deferrals.saturating_add(1);
                            let kicked = match self.interrupt_kflux_cores(&[pending.core_id]) {
                                Ok(()) => true,
                                Err(error) => {
                                    debug!(
                                        vm_id = pending.vm_id,
                                        vcpu_id = pending.vcpu_id,
                                        core_id = pending.core_id,
                                        generation = command.generation,
                                        slot = ?slot_snapshot,
                                        %error,
                                        "failed to kick unaccepted current kFlux activation"
                                    );
                                    false
                                }
                            };
                            debug!(
                                vm_id = pending.vm_id,
                                vcpu_id = pending.vcpu_id,
                                core_id = pending.core_id,
                                generation = command.generation,
                                slot = ?slot_snapshot,
                                "kFlux activation generation is still current but unconsumed; extending instead of cancelling"
                            );
                            self.pending_grants[idx].stage = PendingGrantStage::Activating {
                                command,
                                submitted_at: now,
                                deadline: now + KFLUX_ASYNC_GRANT_DEADLINE,
                                kicked,
                            };
                            idx += 1;
                            continue;
                        } else {
                            self.kflux_async_grant_timeouts =
                                self.kflux_async_grant_timeouts.saturating_add(1);
                            warn!(
                                vm_id = pending.vm_id,
                                vcpu_id = pending.vcpu_id,
                                core_id = pending.core_id,
                                generation = command.generation,
                                slot = ?slot_snapshot,
                                backoff_ms = KFLUX_GRANT_TIMEOUT_CORE_BACKOFF.as_millis() as u64,
                                "kFlux grant timed out; moving activation to tracked cancel"
                            );
                        }

                        if self.transition_kflux_activation_to_cancel(
                            idx,
                            vm_idx,
                            pending,
                            command,
                            slot_snapshot.is_some_and(|snapshot| {
                                Self::kflux_activation_accepted(snapshot, command)
                            }),
                            now,
                            "pending kFlux grant timeout",
                        ) {
                            idx += 1;
                        }
                    }
                    KfluxGrantState::Cancelled | KfluxGrantState::Failed(_) => {
                        warn!(
                            vm_id = pending.vm_id,
                            vcpu_id = pending.vcpu_id,
                            core_id = pending.core_id,
                            generation = command.generation,
                            state = ?self.kflux_grant_state_for(vm_idx, command),
                            "kFlux grant failed; rolling back staged wake"
                        );
                        self.rollback_pending_kflux_wake(vm_idx, pending);
                        self.pending_grants.remove(idx);
                    }
                },
                PendingGrantStage::Cancelling {
                    activate_command,
                    cancel_command,
                    activate_accepted_at_cancel,
                    submitted_at,
                    deadline,
                    kicked,
                } => {
                    match self.kflux_grant_state_for(vm_idx, activate_command) {
                        KfluxGrantState::Complete => {
                            self.complete_pending_kflux_activation(vm_idx, pending, true);
                            self.pending_grants.remove(idx);
                            continue;
                        }
                        KfluxGrantState::Failed(_) => {
                            self.rollback_pending_kflux_wake(vm_idx, pending);
                            self.pending_grants.remove(idx);
                            continue;
                        }
                        KfluxGrantState::Cancelled | KfluxGrantState::Pending => {}
                    }

                    match self.kflux_grant_state_for(vm_idx, cancel_command) {
                        KfluxGrantState::Complete => {
                            self.complete_pending_kflux_activation(vm_idx, pending, true);
                            self.pending_grants.remove(idx);
                        }
                        KfluxGrantState::Cancelled | KfluxGrantState::Failed(_) => {
                            self.rollback_pending_kflux_wake(vm_idx, pending);
                            self.pending_grants.remove(idx);
                        }
                        KfluxGrantState::Pending if now < deadline => {
                            if !kicked {
                                self.maybe_kick_kflux_command(
                                    idx,
                                    cancel_command,
                                    submitted_at,
                                    KFLUX_CANCEL_GRANT_KICK_AFTER,
                                    now,
                                    "pending kFlux cancel",
                                );
                            }
                            idx += 1;
                        }
                        KfluxGrantState::Pending => {
                            let cancel_slot_snapshot = self.kflux_snapshot_for(pending.core_id);
                            if cancel_slot_snapshot.is_some_and(|snapshot| {
                                Self::kflux_command_unaccepted_current(snapshot, cancel_command)
                            }) {
                                self.kflux_unaccepted_command_deferrals =
                                    self.kflux_unaccepted_command_deferrals.saturating_add(1);
                                let kicked = match self.interrupt_kflux_cores(&[pending.core_id]) {
                                    Ok(()) => true,
                                    Err(error) => {
                                        debug!(
                                            vm_id = pending.vm_id,
                                            vcpu_id = pending.vcpu_id,
                                            core_id = pending.core_id,
                                            cancel_generation = cancel_command.generation,
                                            slot = ?cancel_slot_snapshot,
                                            %error,
                                            "failed to kick unaccepted current kFlux cancel"
                                        );
                                        false
                                    }
                                };
                                debug!(
                                    vm_id = pending.vm_id,
                                    vcpu_id = pending.vcpu_id,
                                    core_id = pending.core_id,
                                    activate_generation = activate_command.generation,
                                    cancel_generation = cancel_command.generation,
                                    slot = ?cancel_slot_snapshot,
                                    "kFlux cancel generation is still current but unconsumed; extending instead of abandoning"
                                );
                                self.pending_grants[idx].stage = PendingGrantStage::Cancelling {
                                    activate_command,
                                    cancel_command,
                                    activate_accepted_at_cancel,
                                    submitted_at: now,
                                    deadline: now + KFLUX_CANCEL_GRANT_DEADLINE,
                                    kicked,
                                };
                                idx += 1;
                                continue;
                            }
                            self.kflux_cancel_timeouts =
                                self.kflux_cancel_timeouts.saturating_add(1);
                            let activation_accepted_after_cancel = self
                                .kflux_snapshot_for(pending.core_id)
                                .is_some_and(|snapshot| {
                                    Self::kflux_activation_accepted(snapshot, activate_command)
                                });
                            if activate_accepted_at_cancel || activation_accepted_after_cancel {
                                self.fault_kflux_backend_transaction(
                                    vm_idx,
                                    pending,
                                    "kFlux cancel command timed out after activation was accepted",
                                );
                            } else {
                                warn!(
                                    vm_id = pending.vm_id,
                                    vcpu_id = pending.vcpu_id,
                                    core_id = pending.core_id,
                                    activate_generation = activate_command.generation,
                                    cancel_generation = cancel_command.generation,
                                    "kFlux cancel timed out for an unaccepted activation; abandoning staged wake"
                                );
                                self.rollback_pending_kflux_wake(vm_idx, pending);
                            }
                            self.pending_grants.remove(idx);
                        }
                    }
                }
            }
        }
    }

    /// Run the recipient on the core its donor has left. If that fails, the core
    /// goes to the free pool and the donor waits for a wake like any other vCPU.
    fn complete_affinity_handoff(&mut self, vm_idx: usize, pending: PendingGrant) {
        let Some(handoff) = pending.handoff else {
            return;
        };
        // A detached donor is on the control core and stays there.
        if !handoff.donor.detached
            && let Some(donor_idx) = self.vms.iter().position(|vm| vm.id == handoff.donor.vm_id)
            && !self.unpin_vcpu_from_vm_pool(donor_idx, handoff.donor.vcpu_id)
        {
            // Its thread sleeps, and the next wake pins it again.
            debug!(
                donor_vm = handoff.donor.vm_id,
                donor_vcpu = handoff.donor.vcpu_id,
                "could not widen the affinity of a parked donor"
            );
        }
        if !self.actuate_staged_wake(
            vm_idx,
            pending.vcpu_id,
            pending.core_id,
            pending.previous_state,
        ) {
            self.rollback_staged_wake(
                vm_idx,
                pending.vcpu_id,
                pending.core_id,
                pending.previous_state,
            );
            self.report_failed_handoff(&pending, "affinity_actuate_staged_wake_failed");
            return;
        }
        self.vms[vm_idx].control.complete_wake(pending.vcpu_id);
        self.nudge_vcpu_after_wake(
            vm_idx,
            pending.vcpu_id,
            pending.core_id,
            pending.previous_state,
        );
        self.vms[vm_idx].mark_scheduler_admitted();
        self.finish_handoff(&pending);
    }

    #[cfg(any(test, feature = "testing"))]
    #[doc(hidden)]
    pub fn test_poll_pending_grants(&mut self) {
        self.poll_pending_grants();
    }

    fn core_in_kflux_backoff_at(&self, core_id: usize, now: std::time::Instant) -> bool {
        self.kflux_core_backoff_until
            .get(&core_id)
            .is_some_and(|deadline| *deadline > now)
    }

    fn prune_kflux_core_backoff(&mut self) {
        let now = std::time::Instant::now();
        self.kflux_core_backoff_until
            .retain(|_, deadline| *deadline > now);
    }

    fn backoff_kflux_core(&mut self, core_id: usize, now: std::time::Instant) {
        self.kflux_core_backoff_until
            .insert(core_id, now + KFLUX_GRANT_TIMEOUT_CORE_BACKOFF);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use hyperflux_vmm::control::ControlPlane;
    use hyperflux_vmm::vm::{VmConfig, VmNetConfig};
    use std::alloc::{Layout, alloc_zeroed, dealloc};

    struct AlignedMemory {
        ptr: *mut u8,
        layout: Layout,
    }

    impl AlignedMemory {
        fn new(size: usize) -> Self {
            let layout = Layout::from_size_align(size, 64).expect("aligned memory layout");
            let ptr = unsafe { alloc_zeroed(layout) };
            assert!(!ptr.is_null(), "failed to allocate aligned test memory");
            Self { ptr, layout }
        }

        fn as_mut_ptr(&mut self) -> *mut u8 {
            self.ptr
        }
    }

    impl Drop for AlignedMemory {
        fn drop(&mut self) {
            unsafe {
                dealloc(self.ptr, self.layout);
            }
        }
    }

    struct PacketVmFixture {
        vm: ManagedVm,
        _memory: AlignedMemory,
    }

    #[test]
    fn required_kflux_open_failure_returns_initialization_error() {
        let result = Dataplane::open_kflux(ActuationBackend::Kflux, || {
            Err(hyperflux_vmm::Error::InvalidConfig(
                "test kFlux device unavailable".into(),
            ))
        });

        let error = match result {
            Ok(_) => panic!("required kFlux unexpectedly fell back to affinity"),
            Err(error) => error,
        };
        let message = error.to_string();
        assert!(message.contains("kFlux actuation required but unavailable"));
        assert!(message.contains("test kFlux device unavailable"));
    }

    #[test]
    fn validate_spinning_vcpus_accepts_vm_width_floor() {
        assert!(Dataplane::validate_spinning_vcpus(4, 4).is_ok());
        assert!(Dataplane::validate_spinning_vcpus(4, 0).is_ok());
    }

    #[test]
    fn validate_spinning_vcpus_rejects_values_above_max_cores() {
        let err = Dataplane::validate_spinning_vcpus(4, 5).expect_err("spin floor too high");
        assert!(err.contains("spinning_vcpus"), "{err}");
        assert!(err.contains("max_cores"), "{err}");
    }

    #[test]
    fn validate_vm_labels_accepts_grouping_metadata_and_rejects_unsafe_values() {
        let valid = BTreeMap::from([
            ("app".to_string(), "memcached".to_string()),
            ("tenant.id".to_string(), "customer-a".to_string()),
        ]);
        assert!(Dataplane::validate_vm_labels(&valid).is_ok());

        let invalid_key = BTreeMap::from([("tenant/id".to_string(), "a".to_string())]);
        assert!(Dataplane::validate_vm_labels(&invalid_key).is_err());

        let invalid_value = BTreeMap::from([("app".to_string(), "bad\nvalue".to_string())]);
        assert!(Dataplane::validate_vm_labels(&invalid_value).is_err());
    }

    fn fixed_capacity_metric(
        vm_id: usize,
        num_vcpus: usize,
        guaranteed_cores: usize,
        active_cores: usize,
    ) -> VmMetrics {
        let vcpus = (0..num_vcpus)
            .map(|vcpu_id| VcpuMetrics {
                vcpu_id,
                state: if vcpu_id < active_cores {
                    VcpuState::Active(vcpu_id)
                } else {
                    VcpuState::Parked
                },
                core_id: (vcpu_id < active_cores).then_some(vcpu_id),
                ..VcpuMetrics::default()
            })
            .collect();
        VmMetrics::from_vcpus_with_priority_and_scheduling(
            vm_id,
            VmPriorityClass::LatencyCritical,
            VmSchedulingConfig { guaranteed_cores },
            num_vcpus,
            vcpus,
        )
    }

    #[test]
    fn fixed_capacity_policy_gate_accepts_full_guaranteed_vms() {
        let metrics = vec![
            fixed_capacity_metric(0, 2, 2, 2),
            fixed_capacity_metric(1, 2, 2, 2),
        ];

        assert!(Dataplane::metrics_are_fixed_full_capacity(&metrics));
    }

    #[test]
    fn fixed_capacity_policy_gate_rejects_elastic_or_underfilled_vms() {
        let elastic = vec![fixed_capacity_metric(0, 4, 2, 2)];
        assert!(!Dataplane::metrics_are_fixed_full_capacity(&elastic));

        let underfilled = vec![fixed_capacity_metric(0, 2, 2, 1)];
        assert!(!Dataplane::metrics_are_fixed_full_capacity(&underfilled));
    }

    #[test]
    fn fixed_capacity_policy_gate_rejects_startup_pending_vms() {
        let mut metric = fixed_capacity_metric(0, 2, 2, 2);
        metric.startup_pending = true;

        assert!(!Dataplane::metrics_are_fixed_full_capacity(&[metric]));
    }

    #[cfg(feature = "dpdk-net")]
    #[test]
    fn dpdk_packet_mtu_admission_uses_effective_jumbo_policy() {
        use hyperflux_common::{NET_DEFAULT_MTU, NET_PACKET_MAX_MTU};
        use hyperflux_vmm::vm::VmNetJumboFrame;

        let mut net = VmNetConfig::packet(0x0a4d_0102, 0xffff_ff00, 0, [0x02, 0, 0, 0, 0x7d, 0x02]);
        net.mtu = NET_PACKET_MAX_MTU;
        net.jumbo_frame = VmNetJumboFrame::Disabled;
        validate_packet_mtu_for_dpdk(&net, NET_DEFAULT_MTU)
            .expect("disabled jumbo should clamp the effective DPDK MTU");

        net.jumbo_frame = VmNetJumboFrame::Auto;
        let err = validate_packet_mtu_for_dpdk(&net, NET_DEFAULT_MTU)
            .expect_err("auto jumbo should preserve the requested oversized MTU");
        assert!(err.contains("effective MTU"), "{err}");
        assert!(err.contains(&NET_PACKET_MAX_MTU.to_string()), "{err}");

        net.jumbo_frame = VmNetJumboFrame::Enabled;
        assert!(
            validate_packet_mtu_for_dpdk(&net, NET_DEFAULT_MTU).is_err(),
            "explicit jumbo enable should still be rejected by the normal-MTU DPDK path"
        );
        validate_packet_mtu_for_dpdk(&net, NET_PACKET_MAX_MTU)
            .expect("jumbo-enabled Packet VM should be admitted by a jumbo DPDK backend");

        net.mtu = NET_DEFAULT_MTU;
        validate_packet_mtu_for_dpdk(&net, NET_DEFAULT_MTU)
            .expect("normal-MTU Packet VM should be accepted");
    }

    #[test]
    fn parse_env_bool_enabled_accepts_falsey_overrides() {
        assert!(!parse_env_bool_enabled("0"));
        assert!(!parse_env_bool_enabled("false"));
        assert!(!parse_env_bool_enabled("FALSE"));
        assert!(parse_env_bool_enabled("1"));
        assert!(parse_env_bool_enabled("true"));
    }

    #[test]
    fn placement_cores_for_allowed_uses_full_vm_pool_without_constraint() {
        assert_eq!(
            Dataplane::placement_cores_for_allowed(&[4, 6, 8], None),
            vec![4, 6, 8]
        );
    }

    #[test]
    fn placement_cores_for_allowed_intersects_vm_pool_with_constraint() {
        let mut allowed = FixedBitSet::with_capacity(16);
        allowed.grow_and_insert(6);
        allowed.grow_and_insert(10);
        allowed.grow_and_insert(12);

        assert_eq!(
            Dataplane::placement_cores_for_allowed(&[4, 6, 8, 10], Some(&allowed)),
            vec![6, 10]
        );
    }

    #[test]
    fn startup_affinity_prefers_free_reserved_cores() {
        let mut reserved = FixedBitSet::with_capacity(16);
        reserved.grow_and_insert(6);
        let free = HashSet::from([4, 6]);

        assert_eq!(
            Dataplane::select_startup_affinity_cores(&[4, 6, 8], &reserved, &free),
            vec![6]
        );
    }

    #[test]
    fn startup_affinity_uses_free_eligible_when_reserved_core_is_busy() {
        let mut reserved = FixedBitSet::with_capacity(16);
        reserved.grow_and_insert(6);
        let free = HashSet::from([4, 8]);

        assert_eq!(
            Dataplane::select_startup_affinity_cores(&[4, 6, 8], &reserved, &free),
            vec![4, 8]
        );
    }

    #[test]
    fn startup_affinity_falls_back_to_full_eligible_domain_when_no_free_core_exists() {
        let mut reserved = FixedBitSet::with_capacity(16);
        reserved.grow_and_insert(6);
        let free = HashSet::new();

        assert_eq!(
            Dataplane::select_startup_affinity_cores(&[4, 6, 8], &reserved, &free),
            vec![4, 6, 8]
        );
    }

    fn packet_vm_fixture(num_vcpus: usize) -> PacketVmFixture {
        let mut memory = AlignedMemory::new(0x20_0000);
        let mut config = VmConfig {
            num_vcpus,
            memory_size: 0x400_0000,
            ..VmConfig::default()
        };
        config.net = VmNetConfig::packet(0x0a4d_0101, 0xffff_ff00, 0, [0x02, 0, 0, 0, 0x7d, 0x01]);
        let mut vm = ManagedVm::new_named(0, "packet-fixture".to_string(), config)
            .expect("create managed packet VM");
        vm.control = Arc::new(ControlPlane::new(num_vcpus, memory.as_mut_ptr()));
        vm.status = VmStatus::Running;
        PacketVmFixture {
            vm,
            _memory: memory,
        }
    }

    #[test]
    fn packet_progress_active_lane_mask_excludes_activating_vcpus() {
        let fixture = packet_vm_fixture(3);

        fixture.vm.control.activate_on_core(0, 4);
        fixture.vm.control.wake_on_core(1, 5).expect("stage wake");
        fixture.vm.control.activate_on_core(2, 6);
        fixture.vm.control.request_park(2);

        assert_eq!(
            Dataplane::vm_packet_progress_active_lane_mask(&fixture.vm),
            0b101
        );
        assert!(Dataplane::vm_has_packet_progress_executor(&fixture.vm));
    }

    #[test]
    fn packet_progress_executor_requires_guest_visible_active_capacity() {
        let fixture = packet_vm_fixture(1);

        fixture.vm.control.wake_on_core(0, 5).expect("stage wake");

        assert_eq!(
            Dataplane::vm_packet_progress_active_lane_mask(&fixture.vm),
            0
        );
        assert!(!Dataplane::vm_has_packet_progress_executor(&fixture.vm));
    }

    #[test]
    fn packet_progress_owner_mask_remaps_logical_lanes_to_executors() {
        assert_eq!(
            Dataplane::packet_progress_owner_mask(4, 0b0101, 0b0010),
            0b0001
        );
        assert_eq!(
            Dataplane::packet_progress_owner_mask(4, 0b0101, 0b1000),
            0b0100
        );
        assert_eq!(
            Dataplane::packet_progress_owner_mask(4, 0b0101, 0b1010),
            0b0101
        );
        assert_eq!(Dataplane::packet_progress_owner_mask(4, 0, 0b1000), 0b1000);
    }
}
