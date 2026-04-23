//! Donor retained-fraction bound regression tests.
//!
//! Asserts that the per-harvest pre-commit guard added to
//! `Orchestrator::plan_reallocations` enforces the donor-throughput bound from
//! the donor-harm model in BOTH directions:
//! - At the **default `min_retained_fraction = 0.5`**, a 4-core donor harvests
//!   down to the 2-core floor (two successful harvests across snapshots) and
//!   then rejects a third candidate that would leave it at 1 core.
//! - At a **relaxed `min_retained_fraction = 0.25`**, the same 4-core donor is
//!   permitted down to a 1-core floor (`ceil(0.25 × 4) = 1`).
//!
//! A unidirectional test would let bugs through where the bound is permanently
//! stuck open (every harvest passes regardless of remaining cores) or
//! permanently stuck closed (every harvest is rejected). Both shapes must be
//! exercised.
//!
//! `plan_reallocations` is a single-tick decision: each call emits at most one
//! decision per (donor_idx) advancement. We model "sequential harvests" by
//! varying the donor's `active_core_count` across snapshots — exactly the
//! state the dataplane would observe between policy ticks after each prior
//! harvest landed.
//!

use hyperflux_vmm::control::VcpuState;
use hyperflux_vmm::orchestrator::{
    Orchestrator, OrchestratorConfig, VcpuMetrics, VmMetrics, VmPriorityClass,
    VmSchedulingConfig,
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
    }
}

/// Synthesize a 4-vCPU best-effort donor with `active_count` active vCPUs and
/// `4 - active_count` dormant placeholders. `guaranteed_cores = 0` deliberately
/// removes the per-VM floor in `can_donate`, isolating the retained-fraction pre-commit guard
/// as the only mechanism that can reject the harvest. This matches the policy tests'
/// "synthetic-VmMetrics regression" pattern.
///
/// `num_vcpus = 4` represents the donor's total elastic ceiling — the `N` in
/// the `((N − C) / N) × τ_baseline` linear throughput bound.
///
/// Each active vCPU is given `runqueue_depth = 1` so `total_runqueue_depth > 0`
/// — this defeats the orchestrator's idle-donor short-circuit (see
/// `orchestrator.rs::plan_reallocations` retained-fraction block) so the test actually
/// exercises the bound rather than the τ_baseline=0 vacuous-true path. The
/// `queue_delay_ns = 100` (well below the 1 µs reclaim threshold) keeps
/// `can_donate` returning true.
fn donor_with_active(active_count: usize) -> VmMetrics {
    assert!(active_count <= 4, "test fixture supports up to 4 active vCPUs");
    let mut vcpus = Vec::with_capacity(4);
    for i in 0..active_count {
        vcpus.push(active(i, i, 100, 1));
    }
    for i in active_count..4 {
        vcpus.push(dormant(i));
    }
    VmMetrics::from_vcpus_with_priority_and_scheduling(
        2,
        VmPriorityClass::BestEffort,
        VmSchedulingConfig {
            guaranteed_cores: 0,
            initial_cores: 4,
        },
        4,
        vcpus,
    )
}

/// Latency-critical needer with above-grant queue delay and a dormant vCPU
/// available to receive the harvested core. Held constant across the case
/// matrix so the only causally relevant variable is the donor's
/// `active_core_count` and the configured `min_retained_fraction`.
fn lc_needer() -> VmMetrics {
    VmMetrics::from_vcpus_with_priority_and_scheduling(
        0,
        VmPriorityClass::LatencyCritical,
        VmSchedulingConfig {
            guaranteed_cores: 1,
            initial_cores: 1,
        },
        2,
        vec![active(0, 8, 50_000, 10), dormant(1)],
    )
}

/// Case (i): default `min_retained_fraction = 0.5` on a 4-vCPU donor.
/// `ceil(0.5 × 4) = 2`, so the donor must be permitted to drop from 4→3 and
/// 3→2, but the 2→1 candidate must be rejected (would leave 1 < 2).
///
/// `cooldown_ms = 0` disables the pair-level cooldown so rapid successive
/// calls on the same orchestrator isolate the retained-fraction bound as the only gate.
/// These calls model different post-harvest snapshots (donor active-core count
/// varies), not the same state at high frequency.
#[test]
fn default_half_floor_rejects_third_harvest() {
    let cfg = OrchestratorConfig {
        min_retained_fraction: 0.5,
        cooldown_ms: 0,
        ..Default::default()
    };
    let orch = Orchestrator::new(cfg);

    // 4 → 3: remaining = 3 ≥ floor 2, allowed.
    let dec = orch.plan_reallocations(&[donor_with_active(4), lc_needer()]);
    assert_eq!(
        dec.len(),
        1,
        "donor at 4 active cores must allow harvest under fraction=0.5 \
         (would leave 3 ≥ ceil(0.5×4)=2); got {dec:?}"
    );

    // 3 → 2: remaining = 2 = floor 2, allowed (bound is `≥`, not `>`).
    let dec = orch.plan_reallocations(&[donor_with_active(3), lc_needer()]);
    assert_eq!(
        dec.len(),
        1,
        "donor at 3 active cores must allow harvest under fraction=0.5 \
         (would leave 2 = ceil(0.5×4)=2 floor); got {dec:?}"
    );

    // 2 → 1: remaining = 1 < floor 2, rejected.
    let dec = orch.plan_reallocations(&[donor_with_active(2), lc_needer()]);
    assert!(
        dec.is_empty(),
        "donor at 2 active cores must reject harvest under fraction=0.5 \
         (would leave 1 < ceil(0.5×4)=2 floor); got {dec:?}"
    );
}

/// Case (ii): relaxed `min_retained_fraction = 0.25` on a 4-vCPU donor.
/// `ceil(0.25 × 4) = 1`, so the donor is permitted all the way down to 1
/// active core; the 1→0 candidate must be rejected (would leave 0 < 1).
///
/// Guards against the bound being permanently stuck closed at the default.
///
/// `cooldown_ms = 0` disables the pair-level cooldown so rapid successive
/// calls isolate the retained-fraction bound — same rationale as Case (i).
#[test]
fn relaxed_quarter_floor_permits_down_to_one() {
    let cfg = OrchestratorConfig {
        min_retained_fraction: 0.25,
        cooldown_ms: 0,
        ..Default::default()
    };
    let orch = Orchestrator::new(cfg);

    // 4 → 3: trivially allowed.
    let dec = orch.plan_reallocations(&[donor_with_active(4), lc_needer()]);
    assert_eq!(
        dec.len(),
        1,
        "donor at 4 active cores must allow harvest under fraction=0.25; got {dec:?}"
    );

    // 2 → 1: remaining = 1 = floor 1, allowed.
    let dec = orch.plan_reallocations(&[donor_with_active(2), lc_needer()]);
    assert_eq!(
        dec.len(),
        1,
        "donor at 2 active cores must allow harvest under fraction=0.25 \
         (would leave 1 = ceil(0.25×4)=1 floor); got {dec:?}"
    );

    // 1 → 0: remaining = 0 < floor 1, rejected even though `can_donate`
    // (with guaranteed_cores=0) would otherwise let the donor drop to zero.
    let dec = orch.plan_reallocations(&[donor_with_active(1), lc_needer()]);
    assert!(
        dec.is_empty(),
        "donor at 1 active core must reject harvest under fraction=0.25 \
         (would leave 0 < ceil(0.25×4)=1 floor); got {dec:?}"
    );
}
