//! Integration tests for the core reallocation orchestrator and metrics pipeline.
//!
//! These tests verify the end-to-end flow of the orchestrator policy engine,
//! including metric-driven decisions, hysteresis, and constraint enforcement.

use hyperflux_vmm::control::VcpuState;
use hyperflux_vmm::orchestrator::{Orchestrator, OrchestratorConfig, VcpuMetrics, VmMetrics};

// ─── Helper constructors ────────────────────────────────────────────

fn active(id: usize, core: usize, delay_ns: u64, depth: u32) -> VcpuMetrics {
    VcpuMetrics {
        vcpu_id: id,
        state: VcpuState::Active(core),
        core_id: Some(core),
        runqueue_depth: depth,
        queue_delay_ns: delay_ns,
        yield_count: 0,
        steal_count: 0,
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
fn test_three_vms_priority_order() {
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
    let donor = VmMetrics::from_vcpus(0, vec![active(0, 0, 100, 0), active(1, 1, 100, 0)]);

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
        max_cores_per_vm: 1,
        ..Default::default()
    };
    let orch = Orchestrator::new(config);

    let donor = VmMetrics::from_vcpus(0, vec![active(0, 0, 100, 0), active(1, 1, 100, 0)]);

    // Needer already at max (1 active), has dormant available
    let needer = VmMetrics::from_vcpus(1, vec![active(0, 2, 50_000, 10), dormant(1)]);

    let decisions = orch.plan_reallocations(&[donor, needer]);
    assert!(decisions.is_empty(), "Should not exceed max_cores_per_vm");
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
        !metrics.needs_cores(10_000),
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
        max_cores_per_vm: 8,
    };

    let orch = Orchestrator::new(config);
    assert_eq!(orch.config().poll_interval_us, 50);
    assert_eq!(orch.config().queue_delay_grant_threshold_ns, 5_000);
    assert_eq!(orch.config().min_cores_per_vm, 2);
    assert_eq!(orch.config().max_cores_per_vm, 8);
}

// ─── Zero-Core Preemption Tests ─────────────────────────────────────

/// Helper: a vCPU in Parked state (was active, now safely stopped).
fn parked(id: usize) -> VcpuMetrics {
    VcpuMetrics {
        vcpu_id: id,
        state: VcpuState::Parked,
        core_id: None,
        runqueue_depth: 0,
        queue_delay_ns: 0,
        yield_count: 0,
        steal_count: 0,
    }
}

/// An idle VM (1 active core, no work) can be preempted to 0 cores
/// when another VM needs cores. Default min_cores_per_vm is now 0.
#[test]
fn test_vm_can_be_preempted_to_zero_cores_when_idle() {
    let orch = Orchestrator::with_defaults();
    assert_eq!(orch.config().min_cores_per_vm, 0);

    // VM 0: 1 active core, completely idle (low delay, no depth)
    let idle_vm = VmMetrics::from_vcpus(0, vec![active(0, 0, 100, 0)]);
    assert!(idle_vm.can_donate(1_000, 0)); // With min_cores=0, can donate its last core

    // VM 1: needs cores (high delay)
    let needy_vm = VmMetrics::from_vcpus(1, vec![active(0, 1, 50_000, 10), dormant(1)]);

    let decisions = orch.plan_reallocations(&[idle_vm, needy_vm]);
    assert_eq!(decisions.len(), 1);
    assert_eq!(decisions[0].donor_vm, 0);
    assert_eq!(decisions[0].recipient_vm, 1);
    assert_eq!(decisions[0].core_id, 0); // VM 0's only core
}

/// A VM with pending work (non-zero runqueue) should not be selected
/// as a donor even with low measured delay, because the ACK-based protocol
/// means the guest won't ACK park if busy.
#[test]
fn test_vm_with_work_not_selected_as_donor_at_high_delay() {
    let orch = Orchestrator::with_defaults();

    // VM 0: 1 core, HIGH delay → not a donor
    let busy_vm = VmMetrics::from_vcpus(0, vec![active(0, 0, 5_000, 8)]);
    assert!(!busy_vm.can_donate(1_000, 0)); // delay (5000) >= threshold (1000)

    // VM 1: needs cores
    let needy_vm = VmMetrics::from_vcpus(1, vec![active(0, 1, 50_000, 10), dormant(1)]);

    let decisions = orch.plan_reallocations(&[busy_vm, needy_vm]);
    assert_eq!(
        decisions.len(),
        0,
        "Busy VM should not be selected as donor"
    );
}

/// A VM at 0 cores (all vCPUs dormant/parked) with a dormant vCPU
/// can receive a core when another VM donates.
#[test]
fn test_zero_core_vm_can_be_reactivated() {
    let orch = Orchestrator::with_defaults();

    // VM 0: 2 cores, idle → can donate
    let donor = VmMetrics::from_vcpus(0, vec![active(0, 0, 100, 0), active(1, 1, 100, 0)]);

    // VM 1: at 0 active cores, but has dormant vCPUs and HIGH delay
    // (simulating a scenario where the VM was preempted and then work arrived)
    // NOTE: needs_cores will return false because avg_queue_delay_ns=0 for
    // 0-core VMs (no active cores to measure). This test documents that
    // the normal plan_reallocations path CANNOT wake 0-core VMs.
    // The auto-wake fast-path in the dataplane handles this.
    let zero_core = VmMetrics::from_vcpus(1, vec![parked(0), dormant(1)]);

    assert_eq!(zero_core.active_core_count, 0);
    assert!(
        !zero_core.needs_cores(10_000),
        "0-core VM should NOT be a needer in plan_reallocations"
    );

    // The dormant vCPU should be findable for activation
    assert_eq!(zero_core.pick_dormant_vcpu(), Some(1));

    // Plan reallocations won't help this VM (documented behavior)
    let decisions = orch.plan_reallocations(&[donor, zero_core]);
    assert_eq!(
        decisions.len(),
        0,
        "plan_reallocations cannot wake 0-core VMs (handled by auto-wake fast-path)"
    );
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

/// Prometheus finding: 0-core VMs are invisible to needs_cores() because
/// avg_queue_delay_ns is 0 when active_core_count is 0. This test
/// documents and validates this behavior, confirming the auto-wake
/// fast-path in the dataplane is necessary.
#[test]
fn test_zero_core_vm_not_a_needer_in_plan() {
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
                yield_count: 10,
                steal_count: 2,
            },
            dormant(1),
        ],
    );

    assert_eq!(stranded.active_core_count, 0);
    assert_eq!(stranded.total_runqueue_depth, 5);
    assert_eq!(stranded.avg_queue_delay_ns, 0); // No active cores → 0 delay

    // needs_cores requires avg_queue_delay_ns > threshold, which is always
    // false for 0-core VMs. This is by-design; the dataplane's
    // wake_stranded_vms() handles this case instead.
    assert!(
        !stranded.needs_cores(10_000),
        "0-core VMs must be invisible to needs_cores (handled by auto-wake)"
    );
}

/// Documents the 0-core metrics limitation: a VM with all vCPUs dormant
/// has avg_queue_delay_ns=0 so needs_cores() returns false.
///
/// This is the expected behavior — 0-core VMs require an explicit wake
/// trigger (hf-ctl wake, orchestrator re-activation, external event)
/// to get a core back. They cannot self-signal via metrics.
#[test]
fn test_zero_core_vm_metrics_document_limitation() {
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
        !metrics.needs_cores(10_000),
        "0-core VM cannot self-signal need — explicit wake mechanism required"
    );
}
