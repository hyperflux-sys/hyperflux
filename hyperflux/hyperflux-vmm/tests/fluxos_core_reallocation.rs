//! These tests verify the end-to-end flow of the orchestrator policy engine,
//! including metric-driven decisions, hysteresis, and constraint enforcement.

use hyperflux_vmm::HarvestMechanism;
use hyperflux_vmm::control::VcpuState;
use hyperflux_vmm::orchestrator::{
    Orchestrator, OrchestratorConfig, QueueDelaySignal, VcpuMetrics, VmMetrics, VmPriorityClass,
    VmSchedulingConfig,
};

// ─── Helper constructors ────────────────────────────────────────────

fn active(id: usize, core: usize, delay_ns: u64, depth: u32) -> VcpuMetrics {
    VcpuMetrics {
        vcpu_id: id,
        state: VcpuState::Active(core),
        core_id: Some(core),
        runqueue_depth: depth,
        queue_delay_ns: delay_ns,
        inactive_queue_delay_ns: Some(delay_ns),
        yield_count: 0,
        steal_count: 0,
        queue_delay_ns_oldest: delay_ns,
    }
}

fn dormant(id: usize) -> VcpuMetrics {
    VcpuMetrics {
        vcpu_id: id,
        state: VcpuState::Dormant,
        core_id: None,
        ..Default::default()
    }
}

fn yielded(id: usize) -> VcpuMetrics {
    VcpuMetrics {
        vcpu_id: id,
        state: VcpuState::Yielded,
        core_id: None,
        ..Default::default()
    }
}

fn vm_with_priority(vm_id: usize, priority: VmPriorityClass, vcpus: Vec<VcpuMetrics>) -> VmMetrics {
    VmMetrics::from_vcpus_with_priority(vm_id, priority, vcpus)
}

// ─── Single-VM Vertical Scaling ─────────────────────────────────────

#[test]
fn test_single_vm_needs_cores_triggers_no_action_alone() {
    // A single VM with high delay but no donor → no reallocation possible
    let orch = Orchestrator::with_defaults();
    let vm = VmMetrics::from_vcpus(0, vec![active(0, 0, 50_000, 10), dormant(1)]);
    let decisions = orch.plan_reallocations(&[vm]);
    assert!(
        decisions.is_empty(),
        "Single needy VM with no donor should produce no decisions"
    );
}

#[test]
fn test_two_vms_one_overloaded_one_idle() {
    let orch = Orchestrator::with_defaults();

    // VM0: idle (low delay, 2 cores, surplus)
    let vm0 = VmMetrics::from_vcpus(0, vec![active(0, 0, 100, 0), active(1, 1, 100, 0)]);

    // VM1: overloaded (high delay, 1 core, 1 dormant available)
    let vm1 = VmMetrics::from_vcpus(1, vec![active(0, 2, 30_000, 8), dormant(1)]);

    let decisions = orch.plan_reallocations(&[vm0, vm1]);
    assert_eq!(decisions.len(), 1);

    let d = &decisions[0];
    assert_eq!(d.donor_vm, 0);
    assert_eq!(d.recipient_vm, 1);
    assert_eq!(d.recipient_vcpu, 1); // The dormant vCPU
}

#[test]
fn test_three_vms_pressure_order() {
    // Tests that the neediest VM gets served first
    let orch = Orchestrator::with_defaults();

    let donor = VmMetrics::from_vcpus(
        0,
        vec![
            active(0, 0, 50, 0),
            active(1, 1, 50, 0),
            active(2, 2, 50, 0),
        ],
    );

    // VM1: moderately needy (20μs delay)
    let needer_moderate = VmMetrics::from_vcpus(1, vec![active(0, 3, 20_000, 5), dormant(1)]);

    // VM2: very needy (80μs delay)
    let needer_severe = VmMetrics::from_vcpus(2, vec![active(0, 4, 80_000, 15), dormant(1)]);

    let decisions = orch.plan_reallocations(&[donor, needer_moderate, needer_severe]);

    // The most severe needer (VM2) should be served first
    assert!(!decisions.is_empty());
    assert_eq!(
        decisions[0].recipient_vm, 2,
        "Most severe needer should be served first"
    );
}

#[test]
fn test_latency_critical_needer_preempts_best_effort_needer() {
    let orch = Orchestrator::with_defaults();

    let donor = vm_with_priority(
        0,
        VmPriorityClass::BestEffort,
        vec![active(0, 0, 50, 0), active(1, 1, 50, 0)],
    );

    let best_effort_needer = vm_with_priority(
        1,
        VmPriorityClass::BestEffort,
        vec![active(0, 2, 80_000, 12), dormant(1)],
    );

    let latency_critical_needer = vm_with_priority(
        2,
        VmPriorityClass::LatencyCritical,
        vec![active(0, 3, 20_000, 4), dormant(1)],
    );

    let decisions = orch.plan_reallocations(&[donor, best_effort_needer, latency_critical_needer]);
    assert!(!decisions.is_empty());
    assert_eq!(
        decisions[0].recipient_vm, 2,
        "LC VM should be served before a BE VM when both need cores"
    );
}

#[test]
fn test_best_effort_vm_cannot_preempt_latency_critical_donor() {
    let orch = Orchestrator::with_defaults();

    let latency_critical_donor = vm_with_priority(
        0,
        VmPriorityClass::LatencyCritical,
        vec![active(0, 0, 100, 0), active(1, 1, 100, 0)],
    );

    let best_effort_needer = vm_with_priority(
        1,
        VmPriorityClass::BestEffort,
        vec![active(0, 2, 50_000, 10), dormant(1)],
    );

    let decisions = orch.plan_reallocations(&[latency_critical_donor, best_effort_needer]);
    assert!(
        decisions.is_empty(),
        "BE VM must not reclaim a core from an LC donor"
    );
}

#[test]
fn test_latency_critical_vm_can_preempt_best_effort_donor() {
    let orch = Orchestrator::with_defaults();

    let best_effort_donor = vm_with_priority(
        0,
        VmPriorityClass::BestEffort,
        vec![active(0, 0, 100, 0), active(1, 1, 100, 0)],
    );

    let latency_critical_needer = vm_with_priority(
        1,
        VmPriorityClass::LatencyCritical,
        vec![active(0, 2, 50_000, 10), dormant(1)],
    );

    let decisions = orch.plan_reallocations(&[best_effort_donor, latency_critical_needer]);
    assert_eq!(decisions.len(), 1);
    assert_eq!(decisions[0].donor_vm, 0);
    assert_eq!(decisions[0].recipient_vm, 1);
}

#[test]
fn test_donor_picks_least_loaded_vcpu() {
    let orch = Orchestrator::with_defaults();

    let donor = VmMetrics::from_vcpus(
        0,
        vec![
            active(0, 0, 200, 5),  // depth 5
            active(1, 1, 200, 1),  // depth 1 → should donate this one
            active(2, 2, 200, 10), // depth 10
        ],
    );

    let needer = VmMetrics::from_vcpus(1, vec![active(0, 3, 50_000, 10), dormant(1)]);

    let decisions = orch.plan_reallocations(&[donor, needer]);
    assert_eq!(decisions.len(), 1);
    assert_eq!(
        decisions[0].donor_vcpu, 1,
        "Should donate the least-loaded vCPU"
    );
    assert_eq!(
        decisions[0].core_id, 1,
        "Core should match the donated vCPU's core"
    );
}

// ─── Constraint Enforcement ─────────────────────────────────────────

#[test]
fn test_min_cores_constraint_prevents_donation() {
    let config = OrchestratorConfig {
        min_cores_per_vm: 2,
        ..Default::default()
    };
    let orch = Orchestrator::new(config);

    // Donor has exactly min_cores (2), cannot donate
    let donor = VmMetrics::from_vcpus_with_priority_and_scheduling(
        0,
        VmPriorityClass::BestEffort,
        VmSchedulingConfig {
            guaranteed_cores: 2,
        },
        2,
        vec![active(0, 0, 100, 0), active(1, 1, 100, 0)],
    );

    let needer = VmMetrics::from_vcpus(1, vec![active(0, 2, 50_000, 10), dormant(1)]);

    let decisions = orch.plan_reallocations(&[donor, needer]);
    assert!(
        decisions.is_empty(),
        "Should not donate below min_cores_per_vm"
    );
}

#[test]
fn test_max_cores_constraint_prevents_granting() {
    let config = OrchestratorConfig {
        active_core_limit: 1,
        ..Default::default()
    };
    let orch = Orchestrator::new(config);

    let donor = VmMetrics::from_vcpus(0, vec![active(0, 0, 100, 0), active(1, 1, 100, 0)]);

    // Needer already at max (1 active), has dormant available
    let needer = VmMetrics::from_vcpus(1, vec![active(0, 2, 50_000, 10), dormant(1)]);

    let decisions = orch.plan_reallocations(&[donor, needer]);
    assert!(decisions.is_empty(), "Should not exceed active_core_limit");
}

#[test]
fn test_no_dormant_vcpu_available_blocks_grant() {
    let orch = Orchestrator::with_defaults();

    let donor = VmMetrics::from_vcpus(0, vec![active(0, 0, 100, 0), active(1, 1, 100, 0)]);

    // Needer has high delay but ALL vCPUs are active (no dormant to activate)
    let needer = VmMetrics::from_vcpus(1, vec![active(0, 2, 50_000, 10), active(1, 3, 50_000, 10)]);

    let decisions = orch.plan_reallocations(&[donor, needer]);
    assert!(decisions.is_empty(), "Cannot grant without a dormant vCPU");
}

// ─── Hysteresis / Anti-Thrashing ────────────────────────────────────

#[test]
fn test_hysteresis_blocks_recent_allocation() {
    let mut orch = Orchestrator::with_defaults();

    // Record that core 0 was just allocated
    orch.record_allocation(0, 0, 0);

    let donor = VmMetrics::from_vcpus(
        0,
        vec![
            active(0, 0, 100, 0), // Core 0: recently allocated
            active(1, 1, 100, 0), // Core 1: available
        ],
    );

    let needer = VmMetrics::from_vcpus(1, vec![active(0, 2, 50_000, 10), dormant(1)]);

    let decisions = orch.plan_reallocations(&[donor, needer]);
    // Should skip core 0 due to hysteresis
    for d in &decisions {
        assert_ne!(
            d.core_id, 0,
            "Recently allocated core should be protected by hysteresis"
        );
    }
}

#[test]
fn test_balanced_system_produces_no_decisions() {
    let orch = Orchestrator::with_defaults();

    let vm0 = VmMetrics::from_vcpus(0, vec![active(0, 0, 5_000, 2)]);

    let vm1 = VmMetrics::from_vcpus(1, vec![active(0, 1, 5_000, 2)]);

    let vm2 = VmMetrics::from_vcpus(2, vec![active(0, 2, 5_000, 2)]);

    let decisions = orch.plan_reallocations(&[vm0, vm1, vm2]);
    assert!(
        decisions.is_empty(),
        "Balanced system should produce no reallocation decisions"
    );
}

// ─── Metrics Aggregation ────────────────────────────────────────────

#[test]
fn test_vm_metrics_only_counts_active_for_delay() {
    // Dormant/yielded vCPUs should NOT be counted in avg delay
    let vcpus = vec![active(0, 0, 10_000, 3), dormant(1), yielded(2)];

    let metrics = VmMetrics::from_vcpus(0, vcpus);
    assert_eq!(metrics.active_core_count, 1);
    assert_eq!(metrics.avg_queue_delay_ns, 10_000); // Only active vCPU's delay
}

#[test]
fn test_vm_metrics_zero_active_has_zero_delay() {
    let vcpus = vec![dormant(0), dormant(1)];
    let metrics = VmMetrics::from_vcpus(0, vcpus);
    assert_eq!(metrics.active_core_count, 0);
    assert_eq!(metrics.avg_queue_delay_ns, 0);
}

#[test]
fn test_vm_metrics_needs_both_delay_and_depth() {
    // High delay but zero depth → should NOT request cores
    let vcpus = vec![active(0, 0, 50_000, 0)];
    let metrics = VmMetrics::from_vcpus(0, vcpus);
    assert!(
        !metrics.needs_cores(10_000, QueueDelaySignal::OldestReadyMax),
        "Should not request cores with empty runqueue even with high delay"
    );
}

// ─── VcpuControlBlock Metrics Layout ────────────────────────────────

#[test]
fn test_control_block_metrics_layout() {
    use hyperflux_common::{CONTROL_PLANE_ABI_VERSION, VcpuControlBlock, VcpuControlMetrics};

    let block = VcpuControlBlock::new(0);
    assert_eq!(block.runqueue_depth, 0);
    assert_eq!(block.queue_delay_ns, 0);
    assert_eq!(block.yield_count, 0);
    assert_eq!(block.steal_count, 0);
    assert_eq!(block.abi_version, CONTROL_PLANE_ABI_VERSION);
    assert_eq!(block.metrics(), VcpuControlMetrics::default());

    // Still 64 bytes, cache-line aligned
    assert_eq!(core::mem::size_of::<VcpuControlBlock>(), 64);
    assert_eq!(core::mem::align_of::<VcpuControlBlock>(), 64);
}

// ─── Orchestrator State Management ──────────────────────────────────

#[test]
fn test_record_allocation_tracks_core_history() {
    let mut orch = Orchestrator::with_defaults();

    orch.record_allocation(0, 0, 5);
    orch.record_allocation(1, 1, 7);
    assert_eq!(orch.allocation_count(), 2);

    // Re-assigning core 5 replaces the old record
    orch.record_allocation(2, 0, 5);
    assert_eq!(orch.allocation_count(), 2);
}

#[test]
fn test_orchestrator_config_is_configurable() {
    let config = OrchestratorConfig {
        poll_interval_us: 50,
        queue_delay_grant_threshold_ns: 5_000,
        queue_delay_reclaim_threshold_ns: 500,
        min_hold_time: std::time::Duration::from_micros(200),
        min_cores_per_vm: 2,
        active_core_limit: 8,
        needer_warmup_grace_ms: 2000,
        cooldown_ms: 500,
        lc_fast_reclaim_retry_cooldown_ms: 50,
        lc_fast_reclaim_burst_target_cores: 2,
        be_fast_reclaim_burst_floor_cores: 1,
        queue_delay_signal: QueueDelaySignal::OldestReadyMax,
        harvest_mechanism: HarvestMechanism::Preemption,
    };

    let orch = Orchestrator::new(config);
    assert_eq!(orch.config().poll_interval_us, 50);
    assert_eq!(orch.config().queue_delay_grant_threshold_ns, 5_000);
    assert_eq!(orch.config().min_cores_per_vm, 2);
    assert_eq!(orch.config().active_core_limit, 8);
}

// ─── Zero-Core Preemption Tests ─────────────────────────────────────

/// An idle VM (1 active core, no work) can be preempted to 0 cores
/// when another VM needs cores. Default min_cores_per_vm is now 0.
///
/// The inner sanity assertion previously used
/// `VmMetrics::can_donate` which is gated behind `harvest-mechanism-donation`;
/// the preempt-mechanism equivalent is `VmMetrics::is_eligible_donor`
/// (structural `donatable_cores > 0` check). Same truth value for this
/// VM shape (active=1, guaranteed=0, low delay), so no behavioural change.
#[test]
fn test_vm_can_be_preempted_to_zero_cores_when_idle() {
    let orch = Orchestrator::with_defaults();
    assert_eq!(orch.config().min_cores_per_vm, 0);

    // VM 0: 1 active core, completely idle (low delay, no depth)
    let idle_vm = VmMetrics::from_vcpus(0, vec![active(0, 0, 100, 0)]);
    assert!(idle_vm.is_eligible_donor()); // floor 0 → can donate last core

    // VM 1: needs cores (high delay)
    let needy_vm = VmMetrics::from_vcpus(1, vec![active(0, 1, 50_000, 10), dormant(1)]);

    let decisions = orch.plan_reallocations(&[idle_vm, needy_vm]);
    assert_eq!(decisions.len(), 1);
    assert_eq!(decisions[0].donor_vm, 0);
    assert_eq!(decisions[0].recipient_vm, 1);
    assert_eq!(decisions[0].core_id, 0); // VM 0's only core
}

/// [LEGACY DONATION MECHANISM]: A VM with pending work (non-zero runqueue)
/// should not be selected as a donor even with low measured delay, because
/// the ACK-based donation protocol means the guest won't ACK park if busy.
///
/// This preserves the earlier donation-mechanism contract as
/// documentary evidence. Under the default preempt mechanism
/// the donor's own queue delay is a sort tiebreaker only — NOT a gate — so
/// a busy VM with `donatable_cores > 0` IS structurally eligible. The new
/// contract is pinned by [`test_busy_vm_eligible_as_donor_under_preemption`]
/// below. This test is only reachable when the legacy surface is revived
/// via the `harvest-mechanism-donation` feature AND `harvest_mechanism` is
/// set to `HarvestMechanism::Donation` at runtime.
#[cfg(feature = "harvest-mechanism-donation")]
#[test]
fn test_vm_with_work_not_selected_as_donor_at_high_delay() {
    let orch = Orchestrator::new(OrchestratorConfig {
        harvest_mechanism: HarvestMechanism::Donation,
        ..Default::default()
    });

    // VM 0: 1 core, HIGH delay → not a donor
    let busy_vm = VmMetrics::from_vcpus(0, vec![active(0, 0, 5_000, 8)]);
    assert!(!busy_vm.can_donate(1_000, QueueDelaySignal::OldestReadyMax)); // delay 5000 >= 1000

    // VM 1: needs cores
    let needy_vm = VmMetrics::from_vcpus(1, vec![active(0, 1, 50_000, 10), dormant(1)]);

    let decisions = orch.plan_reallocations(&[busy_vm, needy_vm]);
    assert_eq!(
        decisions.len(),
        0,
        "Busy VM should not be selected as donor under legacy donation mechanism"
    );
}

/// [DEFAULT PREEMPT MECHANISM]: rebaselines the legacy busy-donor contract
/// above for the new preempt mechanism. A VM with pending work and
/// HIGH queue delay has `donatable_cores = active_core_count - guaranteed > 0`
/// and so IS structurally eligible as a donor. Its own delay only sorts
/// candidates (higher delay → later preference), not gates them. When the
/// busy VM is the only structural donor available, preempt picks it.
///
/// This is the counterpart of
/// [`test_vm_with_work_not_selected_as_donor_at_high_delay`] above.
#[test]
fn test_busy_vm_eligible_as_donor_under_preemption() {
    // Default config ⇒ `harvest_mechanism = Preemption` ⇒ preempt path active.
    let orch = Orchestrator::with_defaults();
    assert!(
        matches!(
            orch.config().harvest_mechanism,
            HarvestMechanism::Preemption
        ),
        "default config must run the preempt mechanism"
    );

    // VM 0: 1 active core, HIGH queue delay (5 µs), runqueue depth 8.
    // donatable_cores = active_core_count (1) − guaranteed_cores (0) = 1 > 0,
    // so VM 0 is structurally eligible despite its own congestion.
    let busy_vm = VmMetrics::from_vcpus(0, vec![active(0, 0, 5_000, 8)]);

    // VM 1: needs cores (high delay, dormant vCPU to activate).
    let needy_vm = VmMetrics::from_vcpus(1, vec![active(0, 1, 50_000, 10), dormant(1)]);

    let decisions = orch.plan_reallocations(&[busy_vm, needy_vm]);
    assert_eq!(
        decisions.len(),
        1,
        "preempt mechanism must rescue the needer using the only structural donor"
    );
    assert_eq!(decisions[0].donor_vm, 0, "busy VM is the preempt donor");
    assert_eq!(decisions[0].recipient_vm, 1);
    assert_eq!(decisions[0].core_id, 0, "donor's only core is preempted");
}

/// A VM at 0 cores (all vCPUs dormant/parked) with a dormant vCPU
/// can receive a core when another VM donates.
#[test]
fn test_zero_core_vm_can_be_reactivated() {
    let orch = Orchestrator::with_defaults();

    // VM 0: 2 cores, idle → can donate
    let donor = VmMetrics::from_vcpus(0, vec![active(0, 0, 100, 0), active(1, 1, 100, 0)]);

    // VM 1: at 0 active cores, but retains a sticky stranded-work delay signal.
    let zero_core = VmMetrics::from_vcpus(
        1,
        vec![
            VcpuMetrics {
                vcpu_id: 0,
                state: VcpuState::Parked,
                core_id: None,
                runqueue_depth: 5,
                queue_delay_ns: 0,
                inactive_queue_delay_ns: Some(60_000),
                yield_count: 10,
                steal_count: 2,
                queue_delay_ns_oldest: 0,
            },
            dormant(1),
        ],
    );

    assert_eq!(zero_core.active_core_count, 0);
    assert!(
        zero_core.needs_cores(10_000, QueueDelaySignal::OldestReadyMax),
        "0-core VM with stranded-work pressure should become a needer"
    );

    // The dormant vCPU should be findable for activation
    assert_eq!(zero_core.pick_dormant_vcpu(), Some(0));

    // Plan reallocations should now be able to rescue this VM.
    let decisions = orch.plan_reallocations(&[donor, zero_core]);
    assert_eq!(
        decisions.len(),
        1,
        "plan_reallocations should be able to rescue a pressured 0-core VM"
    );
    assert_eq!(decisions[0].recipient_vm, 1);
}

/// The default park ACK timeout must be bounded and reasonable.
#[test]
fn test_park_timeout_constant_is_bounded() {
    use hyperflux_vmm::control::DEFAULT_PARK_ACK_TIMEOUT;

    // Must be positive
    assert!(DEFAULT_PARK_ACK_TIMEOUT.as_micros() > 0);
    // Must be ≤ 1ms to stay responsive in the dataplane loop
    assert!(
        DEFAULT_PARK_ACK_TIMEOUT.as_millis() <= 1,
        "Park ACK timeout must be ≤ 1ms for dataplane responsiveness"
    );
    // Should be at least 100μs to give the guest time to ACK
    assert!(
        DEFAULT_PARK_ACK_TIMEOUT.as_micros() >= 100,
        "Park ACK timeout should be at least 100μs"
    );
}

/// 0-core VMs with stranded work should surface through an explicit
/// stranded-work signal rather than the active queue-delay average.
#[test]
fn test_zero_core_vm_stranded_signal_makes_it_a_needer() {
    // VM with 0 active cores but stranded runqueue work
    let stranded = VmMetrics::from_vcpus(
        0,
        vec![
            VcpuMetrics {
                vcpu_id: 0,
                state: VcpuState::Parked,
                core_id: None,
                runqueue_depth: 5, // Stranded work!
                queue_delay_ns: 0,
                inactive_queue_delay_ns: Some(42_000),
                yield_count: 10,
                steal_count: 2,
                queue_delay_ns_oldest: 0,
            },
            dormant(1),
        ],
    );

    assert_eq!(stranded.active_core_count, 0);
    assert_eq!(stranded.total_runqueue_depth, 5);
    assert_eq!(stranded.avg_queue_delay_ns, 0); // No active cores → 0 delay

    assert!(
        stranded.needs_cores(10_000, QueueDelaySignal::OldestReadyMax),
        "0-core VMs with stranded-work pressure should be visible to needs_cores"
    );
    assert!(
        stranded.has_stranded_work(),
        "0-core VM with queued work should be surfaced through an explicit stranded-work path"
    );
}

/// A 0-core VM with no queued work and no sticky delay hint must remain
/// non-needy.
#[test]
fn test_zero_core_vm_without_stranded_signal_stays_non_needy() {
    let vcpus = vec![dormant(0), dormant(1)];
    let metrics = VmMetrics::from_vcpus(0, vcpus);

    assert_eq!(
        metrics.active_core_count, 0,
        "0-core VM has no active cores"
    );
    assert_eq!(
        metrics.avg_queue_delay_ns, 0,
        "0-core VM avg delay is 0 (no active vCPUs to report delay)"
    );
    assert!(
        !metrics.needs_cores(10_000, QueueDelaySignal::OldestReadyMax),
        "0-core VM cannot self-signal need — explicit wake mechanism required"
    );
    assert!(
        !metrics.has_stranded_work(),
        "0-core VM without queued work should not be marked as stranded"
    );
}
