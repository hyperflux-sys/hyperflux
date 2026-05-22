//! Regression tests: `guaranteed_cores` is the only policy floor.
//!
//! An earlier change had introduced a second per-VM floor
//! (`min_retained_fraction`) inside `Orchestrator::plan_reallocations`. Follow-up
//! work reverts that addition. Per Caladan's `ias_can_preempt_core`
//! (`deps/caladan/iokernel/ias.c:284-286`),
//! the only policy-enforced floor
//! is the per-VM `guaranteed_cores` contract:
//!
//!   *A donor can give up a core iff doing so keeps `active_core_count` at or
//!   above `guaranteed_cores` (i.e. `active_core_count > guaranteed_cores`).*
//!
//! The donor-throughput bound `τ_during ≥ ((N − C)/N) × τ_baseline − ε`
//! is a **measured** property of HyperFlux's policy, checked offline from
//! telemetry. It is NOT a runtime guard the policy must enforce on every
//! harvest decision.
//!
//! These tests pin the post-revert behavior: a BE VM with
//! `guaranteed_cores = 0` is fully harvestable down to zero active cores, and
//! a VM at its `guaranteed_cores` floor cannot donate.
//!
//! See: Caladan
//! `deps/caladan/iokernel/ias.c:265-300`.

use hyperflux_vmm::control::VcpuState;
use hyperflux_vmm::orchestrator::{
    Orchestrator, OrchestratorConfig, RUNTIME_CONGESTION_SOURCE_PACKET_RX,
    RUNTIME_CONGESTION_SOURCE_PACKET_TIMER, RuntimeCongestionSignal, VcpuMetrics, VmMetrics,
    VmPriorityClass, VmSchedulingConfig,
};

/// Build an active vCPU with the given queue delay and runqueue depth.
fn active(vcpu_id: usize, core_id: usize, queue_delay_ns: u64, depth: u32) -> VcpuMetrics {
    VcpuMetrics {
        vcpu_id,
        state: VcpuState::Active(core_id),
        core_id: Some(core_id),
        runqueue_depth: depth,
        queue_delay_ns,
        inactive_queue_delay_ns: queue_delay_ns,
        yield_count: 0,
        steal_count: 0,
        queue_delay_ns_oldest: queue_delay_ns,
    }
}

/// Build a dormant vCPU placeholder.
fn dormant(vcpu_id: usize) -> VcpuMetrics {
    VcpuMetrics {
        vcpu_id,
        state: VcpuState::Dormant,
        core_id: None,
        runqueue_depth: 0,
        queue_delay_ns: 0,
        inactive_queue_delay_ns: 0,
        yield_count: 0,
        steal_count: 0,
        queue_delay_ns_oldest: 0,
    }
}

/// Build a BE donor with the given `guaranteed_cores` floor and an
/// `active_count` of currently-active vCPUs (the rest dormant). Each active
/// vCPU has a runqueue depth of 1 so `total_runqueue_depth > 0` — this would
/// have triggered the now-removed fraction-based guard, ensuring the test
/// would have failed under the prior code if the guard were still wired.
///
/// `queue_delay_ns = 100` (well below the 1 µs reclaim threshold) keeps
/// `can_donate` returning true on the per-vCPU side; the
/// `active_core_count > guaranteed_cores` check is the only remaining floor.
fn donor(
    vm_id: usize,
    num_vcpus: usize,
    guaranteed_cores: usize,
    active_count: usize,
) -> VmMetrics {
    assert!(active_count <= num_vcpus);
    let mut vcpus = Vec::with_capacity(num_vcpus);
    for i in 0..active_count {
        vcpus.push(active(i, i, 100, 1));
    }
    for i in active_count..num_vcpus {
        vcpus.push(dormant(i));
    }
    VmMetrics::from_vcpus_with_priority_and_scheduling(
        vm_id,
        VmPriorityClass::BestEffort,
        VmSchedulingConfig { guaranteed_cores },
        num_vcpus,
        vcpus,
    )
}

/// Latency-critical needer: above-grant queue delay, dormant vCPU available
/// to receive the harvested core. Held constant across the case matrix so the
/// only causally relevant variable is the donor's `(guaranteed_cores,
/// active_core_count)` pair.
fn lc_needer() -> VmMetrics {
    VmMetrics::from_vcpus_with_priority_and_scheduling(
        0,
        VmPriorityClass::LatencyCritical,
        VmSchedulingConfig {
            guaranteed_cores: 1,
        },
        2,
        vec![active(0, 8, 50_000, 10), dormant(1)],
    )
}

/// Zero-active LC needer driven only by Packet work. This models the
/// memcached+x264 failure case: the LC VM has inbound Packet work but no active
/// executor yet.
fn zero_core_packet_lc_needer() -> VmMetrics {
    let mut vm = VmMetrics::from_vcpus_with_priority_and_scheduling(
        0,
        VmPriorityClass::LatencyCritical,
        VmSchedulingConfig {
            guaranteed_cores: 1,
        },
        1,
        vec![dormant(0)],
    );
    let mut signal = RuntimeCongestionSignal {
        packet_rx_occupancy: 1,
        packet_rx_delay_ns: 2_000_000,
        ..RuntimeCongestionSignal::default()
    };
    signal.add_executor_source(RUNTIME_CONGESTION_SOURCE_PACKET_RX, 2_000_000);
    vm.set_runtime_congestion(signal);
    vm
}

/// `cooldown_ms = 0` removes the pair-level cooldown so the
/// `guaranteed_cores`-vs-`active_core_count` check is the only gate left.
fn cfg_no_cooldown() -> OrchestratorConfig {
    OrchestratorConfig {
        cooldown_ms: 0,
        ..Default::default()
    }
}

/// BE donor with `guaranteed_cores = 0` and `active_core_count = 1` MUST be
/// allowed to donate its only core. `1 > 0` satisfies the floor; this is the
/// design's "fully drainable BE" property that the extra floor had broken and
/// its removal restores. See
/// `deps/caladan/iokernel/ias.c:284-286`.
#[test]
fn be_with_zero_guarantee_can_donate_its_last_core() {
    let orch = Orchestrator::new(cfg_no_cooldown());
    let dec = orch.plan_reallocations(&[donor(2, 1, 0, 1), lc_needer()]);
    assert_eq!(
        dec.len(),
        1,
        "BE donor with guaranteed_cores=0, active=1 must be drainable to 0; got {dec:?}"
    );
    assert_eq!(dec[0].donor_vm, 2);
    assert_eq!(dec[0].recipient_vm, 0);
}

/// Donor at its `guaranteed_cores` floor (`active_core_count == guaranteed`)
/// cannot donate further. `can_donate` enforces strict inequality
/// `active_core_count > guaranteed_cores`, mirroring Caladan's
/// `threads_active - threads_guaranteed` check at
/// `deps/caladan/iokernel/ias.c:284-286`.
#[test]
fn donor_at_guarantee_floor_cannot_donate() {
    let orch = Orchestrator::new(cfg_no_cooldown());
    // num_vcpus=4, guaranteed=1, active=1 → already at floor.
    let dec = orch.plan_reallocations(&[donor(2, 4, 1, 1), lc_needer()]);
    assert!(
        dec.is_empty(),
        "donor at guaranteed_cores floor must not donate (would drop below guarantee); got {dec:?}"
    );
}

/// Donor above its `guaranteed_cores` floor donates one core; the post-harvest
/// state would be `active_core_count = guaranteed_cores`, which is at the
/// floor but still satisfies the contract. `guaranteed=2, active=3` → harvest
/// leaves the donor at exactly its guarantee.
#[test]
fn donor_above_floor_donates_down_to_guarantee() {
    let orch = Orchestrator::new(cfg_no_cooldown());
    let dec = orch.plan_reallocations(&[donor(2, 4, 2, 3), lc_needer()]);
    assert_eq!(
        dec.len(),
        1,
        "donor with active=3, guaranteed=2 must allow one harvest down to its floor; got {dec:?}"
    );
    assert_eq!(dec[0].donor_vm, 2);
}

/// Packet pressure on a BE donor must not become a second runtime floor. The
/// donor still sorts as high-disruption through `runtime_donor_pressure_ns`,
/// but Caladan-style priority means a congested LC may reclaim surplus BE cores
/// even when the BE has Packet RX/timer work.
#[test]
fn packet_pressured_zero_guarantee_be_remains_harvestable_for_zero_core_lc() {
    let orch = Orchestrator::new(cfg_no_cooldown());
    let mut be = donor(2, 8, 0, 8);
    let mut signal = RuntimeCongestionSignal {
        packet_rx_occupancy: 4,
        packet_rx_delay_ns: 2_000_000,
        packet_timer_delay_ns: 1_000_000,
        ..RuntimeCongestionSignal::default()
    };
    signal.add_executor_source(RUNTIME_CONGESTION_SOURCE_PACKET_RX, 2_000_000);
    signal.add_executor_source(RUNTIME_CONGESTION_SOURCE_PACKET_TIMER, 1_000_000);
    be.set_runtime_congestion(signal);

    assert!(
        be.has_packet_donor_protection_pressure(1_000),
        "test must exercise the Packet donor-pressure predicate that used to block harvest"
    );

    let dec = orch.plan_reallocations(&[be, zero_core_packet_lc_needer()]);
    assert_eq!(
        dec.len(),
        1,
        "Packet-pressured BE with guaranteed_cores=0 must remain harvestable by zero-core LC; got {dec:?}"
    );
    assert_eq!(dec[0].donor_vm, 2);
    assert_eq!(dec[0].recipient_vm, 0);
}
