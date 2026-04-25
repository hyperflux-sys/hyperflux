//! Regression tests: free-core pool for parked cores.
//!
//! The free pool introduces a new reallocation event kind — **pool activation** — that is
//! semantically distinct from a harvest:
//!
//! * **Harvest** = take a core from an actively-executing donor VM. Emits a
//!   `HarvestEvent` record with a real `donor_vm_id`. Subject to priority
//!   gates, hysteresis, and pair-cooldown.
//! * **Pool activation** = assign an unowned core (from the orchestrator's
//!   free-core pool) to a needer. No donor, no donor-harm attribution, no
//!   `HarvestEvent` emission. Mirrors Caladan's treatment of an idle core:
//!   `ias_can_preempt_core` returns `true` immediately when `cur == NULL`
//!   (`deps/caladan/iokernel/ias.c:270-272`) and the `ias_idle_cores` bitmap
//!   tracks these cores (`ias.c:20`, `sched.c`).
//!
//! These tests pin the free-pool semantics: `plan_reallocations` drains the
//! free-core pool first (pool-first), then falls through to the existing
//! donor-hunt loop for the remaining needers. Mixing the two on a single
//! tick yields one `PoolActivation` decision + one `Harvest` decision — both
//! valid, each carrying the correct `from_pool` discriminator.
//!
//! See also:
//! - `deps/caladan/iokernel/ias.c:265-300` (`ias_can_preempt_core`, idle early return)
//! - `deps/caladan/iokernel/sched.c` (`ias_idle_cores` bitmap set/clear sites)

use hyperflux_vmm::control::VcpuState;
use hyperflux_vmm::orchestrator::{
    Orchestrator, OrchestratorConfig, POOL_ACTIVATION_SENTINEL, VcpuMetrics, VmMetrics,
    VmPriorityClass, VmSchedulingConfig,
};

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

/// LC needer above the grant threshold with a dormant vCPU available to
/// receive the assigned core.
fn lc_needer(vm_id: usize) -> VmMetrics {
    VmMetrics::from_vcpus_with_priority_and_scheduling(
        vm_id,
        VmPriorityClass::LatencyCritical,
        VmSchedulingConfig {
            guaranteed_cores: 1,
            initial_cores: 1,
        },
        2,
        vec![active(0, 10, 50_000, 10), dormant(1)],
    )
}

/// BE donor above its `guaranteed_cores` floor — drainable under the current
/// regime (`guaranteed_cores` is the only floor).
fn be_donor(
    vm_id: usize,
    num_vcpus: usize,
    guaranteed_cores: usize,
    active_count: usize,
) -> VmMetrics {
    assert!(active_count <= num_vcpus);
    let mut vcpus = Vec::with_capacity(num_vcpus);
    for i in 0..active_count {
        // core ids 20+ to avoid collision with pool-core and needer-active-core ids.
        vcpus.push(active(i, 20 + i, 100, 1));
    }
    for i in active_count..num_vcpus {
        vcpus.push(dormant(i));
    }
    VmMetrics::from_vcpus_with_priority_and_scheduling(
        vm_id,
        VmPriorityClass::BestEffort,
        VmSchedulingConfig {
            guaranteed_cores,
            initial_cores: num_vcpus,
        },
        num_vcpus,
        vcpus,
    )
}

fn cfg_no_cooldown() -> OrchestratorConfig {
    OrchestratorConfig {
        cooldown_ms: 0,
        ..Default::default()
    }
}

/// Test 1: Pool has a core; a needer is present; no active donor exists.
/// `plan_reallocations` satisfies the needer from the pool — the decision has
/// `from_pool = true` and `donor_vm` is the pool-activation sentinel.
/// The pool is empty after the call.
#[test]
fn pool_first_satisfies_needer_without_donor() {
    let orch = Orchestrator::new(cfg_no_cooldown());
    orch.return_core_to_pool(5);
    assert_eq!(orch.free_core_pool_len(), 1);

    // A needer only — no donor in the metrics set.
    let needer = lc_needer(0);
    let decisions = orch.plan_reallocations(&[needer]);

    assert_eq!(
        decisions.len(),
        1,
        "expected single pool-activation: {decisions:?}"
    );
    let d = &decisions[0];
    assert!(d.from_pool, "decision must be a pool activation");
    assert_eq!(
        d.donor_vm, POOL_ACTIVATION_SENTINEL,
        "pool activation must stamp the sentinel"
    );
    assert_eq!(d.donor_vcpu, POOL_ACTIVATION_SENTINEL);
    assert_eq!(d.recipient_vm, 0);
    assert_eq!(d.recipient_vcpu, 1, "should pick the dormant vCPU (#1)");
    assert_eq!(d.core_id, 5, "should consume the pooled core");
    assert_eq!(orch.free_core_pool_len(), 0, "pool must be drained");
}

/// Test 2: Pool is empty; an active donor exists alongside a needer.
/// `plan_reallocations` falls through to the donor-hunt loop and emits a
/// classic harvest decision (`from_pool = false`).
#[test]
fn empty_pool_falls_through_to_harvest() {
    let orch = Orchestrator::new(cfg_no_cooldown());
    assert_eq!(orch.free_core_pool_len(), 0);

    let needer = lc_needer(0);
    let donor = be_donor(2, 4, 0, 2); // BE donor with surplus
    let decisions = orch.plan_reallocations(&[donor, needer]);

    assert_eq!(
        decisions.len(),
        1,
        "expected single harvest decision: {decisions:?}"
    );
    let d = &decisions[0];
    assert!(!d.from_pool, "decision must NOT be a pool activation");
    assert_eq!(d.donor_vm, 2);
    assert_eq!(d.recipient_vm, 0);
}

/// Test 3: Pool has 1 core, 2 needers, 1 active donor. One needer gets the
/// pool core (pool activation), the other gets a core from the donor
/// (harvest). Both decisions appear; the pool-activation always comes first
/// in priority order within the returned vector since pool drain is Phase 1.
#[test]
fn mixed_pool_and_harvest_on_same_tick() {
    let orch = Orchestrator::new(cfg_no_cooldown());
    orch.return_core_to_pool(9);

    // Two LC needers, one donor with surplus.
    let needer_a = lc_needer(0);
    let needer_b = VmMetrics::from_vcpus_with_priority_and_scheduling(
        1,
        VmPriorityClass::LatencyCritical,
        VmSchedulingConfig {
            guaranteed_cores: 1,
            initial_cores: 1,
        },
        2,
        vec![active(0, 11, 30_000, 5), dormant(1)],
    );
    let donor = be_donor(2, 4, 0, 2);

    let decisions = orch.plan_reallocations(&[needer_a, needer_b, donor]);

    assert_eq!(
        decisions.len(),
        2,
        "expected one pool + one harvest: {decisions:?}"
    );

    let pool_decisions: Vec<_> = decisions.iter().filter(|d| d.from_pool).collect();
    let harvest_decisions: Vec<_> = decisions.iter().filter(|d| !d.from_pool).collect();
    assert_eq!(
        pool_decisions.len(),
        1,
        "exactly one pool activation expected"
    );
    assert_eq!(harvest_decisions.len(), 1, "exactly one harvest expected");

    let pool = pool_decisions[0];
    assert_eq!(
        pool.core_id, 9,
        "pool activation must carry the pooled core"
    );
    assert_eq!(pool.donor_vm, POOL_ACTIVATION_SENTINEL);

    let harv = harvest_decisions[0];
    assert_eq!(harv.donor_vm, 2, "harvest's donor must be the BE donor");
    assert!(
        harv.recipient_vm == 0 || harv.recipient_vm == 1,
        "harvest recipient must be one of the LC needers, got vm_id={}",
        harv.recipient_vm
    );

    assert_eq!(orch.free_core_pool_len(), 0, "pool fully drained");
}

/// Test 4: A pool activation is NOT rate-limited by the pair-cooldown map —
/// the cooldown is keyed on `(donor_vm, recipient_vm)` and pool activations
/// have no donor. Back-to-back ticks can both deliver pool cores to the same
/// recipient without any suppression. Guards against accidental
/// `pair_cooldowns` bookkeeping for zero-donor decisions.
#[test]
fn pool_activation_is_not_pair_cooldown_gated() {
    // Default cooldown (500 ms) intentionally ENABLED.
    let orch = Orchestrator::with_defaults();
    orch.return_core_to_pool(7);
    orch.return_core_to_pool(8);

    let needer = lc_needer(0);
    let d1 = orch.plan_reallocations(&[needer.clone()]);
    assert_eq!(d1.len(), 1);
    assert!(d1[0].from_pool);

    // Second tick immediately after: pool still has core 7 (or 8), needer
    // still above grant threshold. A harvest with the same recipient would
    // be suppressed by pair cooldown for 500 ms; a pool activation must
    // proceed regardless since there is no donor to pair with.
    let d2 = orch.plan_reallocations(&[needer]);
    assert_eq!(
        d2.len(),
        1,
        "pool activation must not be pair-cooldown-gated"
    );
    assert!(d2[0].from_pool);
    assert_eq!(
        orch.free_core_pool_len(),
        0,
        "both pool entries drained over two ticks"
    );
}

/// Test 5: `set_free_pool` replaces pool contents (not appends). The
/// dataplane rebuilds the pool each tick from ground truth, so stale entries
/// from the previous tick MUST be discarded.
#[test]
fn set_free_pool_replaces_contents() {
    let orch = Orchestrator::with_defaults();
    orch.return_core_to_pool(1);
    orch.return_core_to_pool(2);
    assert_eq!(orch.free_core_pool_len(), 2);

    orch.set_free_pool([10usize, 11, 12]);
    assert_eq!(orch.free_core_pool_len(), 3);

    // Drain and verify values — order is implementation-defined
    // (sort_unstable + dedup then pop from end → descending).
    let mut drained = Vec::new();
    while let Some(c) = orch.try_take_core_from_pool() {
        drained.push(c);
    }
    drained.sort_unstable();
    assert_eq!(
        drained,
        vec![10, 11, 12],
        "previous-tick entries must be gone"
    );
}

/// Test 6: A needer at its `num_vcpus` ceiling cannot receive a pool core.
/// Mirrors the same ceiling gate the donor-hunt loop enforces — the pool
/// drain loop must not exceed per-VM capacity.
#[test]
fn pool_activation_respects_num_vcpus_ceiling() {
    let orch = Orchestrator::new(cfg_no_cooldown());
    orch.return_core_to_pool(3);

    // Needer with num_vcpus = 1 and already one active vCPU → no room.
    let saturated_needer = VmMetrics {
        num_vcpus: 1,
        ..VmMetrics::from_vcpus_with_priority_and_scheduling(
            0,
            VmPriorityClass::LatencyCritical,
            VmSchedulingConfig {
                guaranteed_cores: 1,
                initial_cores: 1,
            },
            2, // vec has 2 entries but num_vcpus=1 overrides the ceiling
            vec![active(0, 4, 50_000, 10), dormant(1)],
        )
    };

    let decisions = orch.plan_reallocations(&[saturated_needer]);
    assert!(
        decisions.is_empty(),
        "pool must not push a core through the num_vcpus ceiling: {decisions:?}"
    );
    // The pool entry was not consumed (plan_reallocations popped it only if
    // all gates passed; the ceiling gate triggers BEFORE the pop).
    assert_eq!(
        orch.free_core_pool_len(),
        1,
        "pool entry must be retained when ceiling blocks"
    );
}

/// Test 7: round-trip the pool through the bitmap repr.
/// Insert several cores via `return_core_to_pool`, drain them fully via
/// `try_take_core_from_pool`, and verify every inserted bit came back out
/// exactly once and the pool ends empty. Pins the BitSet upgrade's set/clear
/// primitives and duplicate-insert idempotency.
#[test]
fn test_free_core_pool_bitset_roundtrip() {
    let orch = Orchestrator::new(cfg_no_cooldown());
    assert_eq!(orch.free_core_pool_len(), 0);

    // Insert a handful of non-contiguous core ids, including a duplicate
    // to exercise the BitSet's implicit dedup.
    let inserted = [3usize, 17, 5, 42, 17];
    for &c in &inserted {
        orch.return_core_to_pool(c);
    }
    // 4 distinct bits set — duplicates collapse.
    assert_eq!(orch.free_core_pool_len(), 4);

    // Drain fully; collect the bits returned.
    let mut drained = Vec::new();
    while let Some(c) = orch.try_take_core_from_pool() {
        drained.push(c);
    }
    drained.sort_unstable();
    assert_eq!(drained, vec![3usize, 5, 17, 42]);
    assert_eq!(orch.free_core_pool_len(), 0);
    assert!(orch.try_take_core_from_pool().is_none());
}

/// Test 8: `free_core_pool_len` reflects `count_ones` on the
/// underlying bitmap, i.e. it counts distinct cores rather than raw pushes.
/// Guards the len accessor against an implementation that accidentally
/// returned bitmap capacity or similar.
#[test]
fn test_free_core_pool_count_matches_len() {
    let orch = Orchestrator::new(cfg_no_cooldown());

    // Ramp up: each unique core adds 1 to the count.
    orch.return_core_to_pool(0);
    assert_eq!(orch.free_core_pool_len(), 1);
    orch.return_core_to_pool(100);
    assert_eq!(orch.free_core_pool_len(), 2);
    // Re-inserting an existing bit is a no-op.
    orch.return_core_to_pool(0);
    assert_eq!(orch.free_core_pool_len(), 2);

    // set_free_pool replaces — len tracks the new set, not a union.
    orch.set_free_pool([7usize, 8, 9, 9]);
    assert_eq!(
        orch.free_core_pool_len(),
        3,
        "duplicates in input must collapse"
    );

    // Drain decrements len by exactly one per take.
    let _ = orch.try_take_core_from_pool();
    assert_eq!(orch.free_core_pool_len(), 2);
    let _ = orch.try_take_core_from_pool();
    let _ = orch.try_take_core_from_pool();
    assert_eq!(orch.free_core_pool_len(), 0);
}
