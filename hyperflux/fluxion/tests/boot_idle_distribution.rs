//! End-to-end idle-distribution integration tests.
//!
//! Exercises the full Phase 1 → Phase 2 flow inside
//! `plan_reallocations_with_reserved`: two VMs (one LC, one BE) are booted
//! with different `guaranteed_cores` allocations; a few free-pool cores are
//! pushed onto the orchestrator; one policy tick is run; the resulting
//! `ReallocationDecision` list is asserted against the expected scoring and
//! SLA-floor semantics.
//!
//! **Three scenarios:**
//!
//! 1. `test_e2e_lc_wins_idle_distribution` — both VMs have runqueue work; the
//!    LC VM has a lower active-core count relative to its elastic ceiling and
//!    the is_lc scoring term (`n_cores * 2`) dominates, routing all three free
//!    cores to it. Mirrors Caladan's `ias_kthread_score` is_lc bias at
//!    `ias.c:509`.
//!
//! 2. `test_e2e_lc_sla_floor_fills_before_be` — LC has `active < guaranteed`
//!    and zero runqueue depth; `wants_more`'s SLA-floor branch
//!    (`active < guaranteed`, even when idle) hands it exactly 1 core to reach
//!    the guaranteed floor, after which LC is no longer eligible; the remaining
//!    2 free cores flow to the BE VM.
//!
//! 3. `test_e2e_mixed_priority_reserved_affinity` — LC and BE hold disjoint
//!    `reserved_cores` bitmaps; one pool core falls in LC's reserved set, the
//!    other in BE's. The dominant `has_resv * n_cores * 4` term routes each
//!    core to the VM that reserved it, demonstrating that reservation affinity
//!    overrides the LC-priority bonus.
//!
//! **Pattern:** deliberately pure-function — no `Dataplane`, no KVM, no tmux.
//! `VmMetrics` are fabricated directly; `plan_reallocations_with_reserved` is
//! called with a `HashMap<vm_id, &FixedBitSet>` for the reserved-cores map.
//! Follows the same structure as `boot_core_selection.rs` and
//! `reserved_cores_attach.rs`.

use std::collections::HashMap;

use fixedbitset::FixedBitSet;
use hyperflux_vmm::control::VcpuState;
use hyperflux_vmm::orchestrator::{
    Orchestrator, OrchestratorConfig, POOL_ACTIVATION_SENTINEL, VcpuMetrics, VmMetrics,
    VmPriorityClass, VmSchedulingConfig, score_vm_for_core, wants_more,
};

// ── Shared helpers ─────────────────────────────────────────────────────────────

/// Bitmap capacity matching `fluxion::managed_vm::RESERVED_CORES_CAPACITY` and
/// `Orchestrator::acquire_reserved_cores` return-bitmap width. Keeps every
/// synthetic reservation the same shape as the production attach path.
const RESERVED_CAPACITY: usize = 256;

/// Build a `FixedBitSet` with the given cores set.
fn reserved(cores: &[usize]) -> FixedBitSet {
    let mut bits = FixedBitSet::with_capacity(RESERVED_CAPACITY);
    for &c in cores {
        bits.insert(c);
    }
    bits
}

/// Active vCPU with the given queue delay (ns) and runqueue depth.
/// `queue_delay_ns_oldest` mirrors `queue_delay_ns` so the OldestReadyMax
/// signal matches the legacy Avg signal — both stay on the same side of the
/// grant threshold under test control.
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

/// Fully dormant vCPU — no runqueue work, no core assignment.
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

/// `OrchestratorConfig` with pair-cooldown disabled so sequential ticks inside
/// the same test are never suppressed by the cooldown map.
fn cfg_no_cooldown() -> OrchestratorConfig {
    OrchestratorConfig {
        cooldown_ms: 0,
        ..Default::default()
    }
}

// ── Idle distribution test 1 ──────────────────────────────────────────────────

/// when both VMs have runqueue work and the same
/// idle pool of 3 cores, the LC VM wins all three via the is_lc scoring term.
///
/// Setup (scenario 1):
/// - managed cores = 8; free pool = {4, 5, 6}.
/// - LC (vm_id=0): `vcpus_max=8, guaranteed=4`, Active on cores {0-3} with
///   queue_delay=1000 ns (below the 10 µs grant threshold → `needs_cores=false`
///   so Phase 1 is skipped), `total_runqueue_depth=5`.
/// - BE (vm_id=1): `vcpus_max=8, guaranteed=0`, Active on core 20 with
///   queue_delay=1000 ns, `total_runqueue_depth=8`.
///
/// With neither VM satisfying `needs_cores`, Phase 1 issues no decisions.
/// Phase 2 evaluates `score_vm_for_core` for each pool core:
///   LC score = `is_lc * n_cores * 2 + burst_score` = 32 + 16 = 48 (n_cores=16)
///   BE score = `burst_score` = 16 − 1 = 15
/// LC wins every round. Expected outcome: LC Active 4 → 7, BE stays at 1.
#[test]
fn test_e2e_lc_wins_idle_distribution() {
    let orch = Orchestrator::new(cfg_no_cooldown());
    orch.set_free_pool([4usize, 5, 6]);

    // LC: 4 active vCPUs on reserved cores {0-3}, 4 dormant vCPUs {4-7}.
    // queue_delay=1 µs < 10 µs threshold → needs_cores=false; runqueue>0 →
    // wants_more=true.
    let lc_vm = VmMetrics::from_vcpus_with_priority_and_scheduling(
        0,
        VmPriorityClass::LatencyCritical,
        VmSchedulingConfig {
            guaranteed_cores: 4,
            initial_cores: 4,
        },
        8, // num_vcpus
        vec![
            active(0, 0, 1_000, 2),
            active(1, 1, 1_000, 1),
            active(2, 2, 1_000, 1),
            active(3, 3, 1_000, 1),
            dormant(4),
            dormant(5),
            dormant(6),
            dormant(7),
        ],
    );

    // BE: 1 active vCPU on core 20 (away from pool-core IDs), 7 dormant.
    let be_vm = VmMetrics::from_vcpus_with_priority_and_scheduling(
        1,
        VmPriorityClass::BestEffort,
        VmSchedulingConfig {
            guaranteed_cores: 0,
            initial_cores: 1,
        },
        8, // num_vcpus
        vec![
            active(0, 20, 1_000, 8),
            dormant(1),
            dormant(2),
            dormant(3),
            dormant(4),
            dormant(5),
            dormant(6),
            dormant(7),
        ],
    );

    // ── Pre-conditions ────────────────────────────────────────────────────────
    assert!(
        wants_more(&lc_vm),
        "LC must want_more: active(4) < num_vcpus(8) AND runqueue(5) > 0"
    );
    assert!(
        wants_more(&be_vm),
        "BE must want_more: active(1) < num_vcpus(8) AND runqueue(8) > 0"
    );

    // Score ordering: LC beats BE for every pool core.
    // Pool cores {4,5,6} are NOT in LC's reserved set {0-3}, so has_resv=0 for
    // both VMs; the is_lc bonus is the sole discriminator.
    let n_cores = 16usize; // OrchestratorConfig::default().active_core_limit
    let lc_reserved = reserved(&[0, 1, 2, 3]);
    let empty_reserved = reserved(&[]);
    for &pool_core in &[4usize, 5, 6] {
        let lc_score = score_vm_for_core(&lc_vm, &lc_reserved, pool_core, n_cores);
        let be_score = score_vm_for_core(&be_vm, &empty_reserved, pool_core, n_cores);
        assert!(
            lc_score > be_score,
            "LC (score={lc_score}) must outrank BE (score={be_score}) \
             for pool core {pool_core}: is_lc bonus must dominate"
        );
    }

    // ── Policy tick ───────────────────────────────────────────────────────────
    let mut reserved_by_vm: HashMap<usize, &FixedBitSet> = HashMap::new();
    reserved_by_vm.insert(0, &lc_reserved);

    let decisions = orch.plan_reallocations_with_reserved(&[lc_vm, be_vm], &reserved_by_vm);

    // ── Assertions ────────────────────────────────────────────────────────────
    assert_eq!(
        decisions.len(),
        3,
        "expected exactly 3 pool-activation decisions; got {decisions:?}"
    );

    let lc_count = decisions.iter().filter(|d| d.recipient_vm == 0).count();
    let be_count = decisions.iter().filter(|d| d.recipient_vm == 1).count();
    assert_eq!(
        lc_count, 3,
        "all 3 pool cores must be routed to LC (vm_id=0); BE received {be_count}"
    );
    assert_eq!(
        be_count, 0,
        "BE must receive no cores when LC scores higher on every round"
    );

    for d in &decisions {
        assert!(
            d.from_pool,
            "every decision must be a pool activation (from_pool=true)"
        );
        assert_eq!(
            d.donor_vm, POOL_ACTIVATION_SENTINEL,
            "pool activations must stamp the sentinel into donor_vm"
        );
    }

    // The three distinct pool cores must all appear in the decisions.
    let mut allocated_cores: Vec<usize> = decisions.iter().map(|d| d.core_id).collect();
    allocated_cores.sort_unstable();
    assert_eq!(
        allocated_cores,
        vec![4, 5, 6],
        "allocated core IDs must exactly match the free pool contents"
    );

    assert_eq!(
        orch.free_core_pool_len(),
        0,
        "free pool must be fully drained"
    );
}

// ── Idle distribution test 2 ──────────────────────────────────────────────────

/// LC with `active < guaranteed` and zero runqueue gets
/// exactly one core via `wants_more`'s SLA-floor branch; the remaining two
/// cores flow to BE.
///
/// Setup (scenario 2):
/// - LC (vm_id=0): `guaranteed=4`, `active=3`, `runqueue_depth=0`. Below its
///   guaranteed floor → `wants_more` returns true (SLA-floor branch, even with
///   no runqueue work).
/// - BE (vm_id=1): `guaranteed=0`, `active=1`, `runqueue_depth=8`. Wants more
///   via the normal runqueue branch.
/// - Free pool = {4, 5, 6}.
///
/// Phase 2 iteration:
/// - Core 4: both want_more. LC scores higher (is_lc bonus). LC gets core 4;
///   `consumed_dormant[0]` = {vcpu_id}. Effective active for LC = 4.
/// - Core 5: `wants_more_effective(LC, 1)` → effective=4 ≥ guaranteed=4 AND
///   runqueue=0 → **false**. Only BE wants_more → BE gets core 5.
/// - Core 6: same; BE gets core 6.
///
/// Expected outcome: LC 3 → 4 Active (+1 SLA floor), BE 1 → 3 Active (+2).
#[test]
fn test_e2e_lc_sla_floor_fills_before_be() {
    let orch = Orchestrator::new(cfg_no_cooldown());
    orch.set_free_pool([4usize, 5, 6]);

    // LC: 3 active vCPUs, all with runqueue_depth=0; 5 dormant.
    // queue_delay=1000 ns < threshold → needs_cores=false.
    // active(3) < guaranteed(4) → wants_more=true (SLA-floor branch).
    let lc_vm = VmMetrics::from_vcpus_with_priority_and_scheduling(
        0,
        VmPriorityClass::LatencyCritical,
        VmSchedulingConfig {
            guaranteed_cores: 4,
            initial_cores: 4,
        },
        8,
        vec![
            active(0, 0, 1_000, 0),
            active(1, 1, 1_000, 0),
            active(2, 2, 1_000, 0),
            dormant(3),
            dormant(4),
            dormant(5),
            dormant(6),
            dormant(7),
        ],
    );

    // BE: 1 active vCPU with non-zero runqueue; 7 dormant.
    let be_vm = VmMetrics::from_vcpus_with_priority_and_scheduling(
        1,
        VmPriorityClass::BestEffort,
        VmSchedulingConfig {
            guaranteed_cores: 0,
            initial_cores: 1,
        },
        8,
        vec![
            active(0, 20, 1_000, 8),
            dormant(1),
            dormant(2),
            dormant(3),
            dormant(4),
            dormant(5),
            dormant(6),
            dormant(7),
        ],
    );

    // ── Pre-conditions ────────────────────────────────────────────────────────
    assert!(
        wants_more(&lc_vm),
        "LC must want_more via SLA-floor branch: active(3) < guaranteed(4), runqueue=0"
    );
    assert!(
        wants_more(&be_vm),
        "BE must want_more: runqueue(8) > 0 AND active(1) < num_vcpus(8)"
    );

    // ── Policy tick (empty reserved map — no affinity bias) ───────────────────
    let decisions = orch.plan_reallocations_with_reserved(&[lc_vm, be_vm], &HashMap::new());

    // ── Assertions ────────────────────────────────────────────────────────────
    assert_eq!(
        decisions.len(),
        3,
        "expected 3 pool-activation decisions (one per pool core); got {decisions:?}"
    );

    let lc_decisions: Vec<_> = decisions.iter().filter(|d| d.recipient_vm == 0).collect();
    let be_decisions: Vec<_> = decisions.iter().filter(|d| d.recipient_vm == 1).collect();

    assert_eq!(
        lc_decisions.len(),
        1,
        "LC must receive exactly 1 core — the SLA-floor grant that brings active to guaranteed(4); \
         got {lc_decisions:?}"
    );
    assert_eq!(
        be_decisions.len(),
        2,
        "BE must receive the remaining 2 cores once LC is no longer eligible; \
         got {be_decisions:?}"
    );

    assert!(
        lc_decisions[0].from_pool,
        "LC's single grant must be a pool activation"
    );
    for d in &be_decisions {
        assert!(d.from_pool, "BE's grants must be pool activations");
    }

    assert_eq!(
        orch.free_core_pool_len(),
        0,
        "free pool must be fully drained"
    );
}

// ── Idle distribution test 3 ──────────────────────────────────────────────────

/// LC and BE each own disjoint reserved-core sets; the
/// pool contains exactly one core from each VM's reserved set. Reservation
/// affinity routes each pool core to the VM that reserved it, demonstrating
/// that the dominant `has_resv * n_cores * 4` scoring term overrides the
/// LC-priority bonus (`is_lc * n_cores * 2`).
///
/// Setup (optional scenario):
/// - LC (vm_id=0): `reserved={0,1,2,3}`, `active=1` on core 0,
///   `guaranteed=2`, `runqueue_depth=3`.
/// - BE (vm_id=1): `reserved={4,5,6,7}`, `active=1` on core 4,
///   `guaranteed=1`, `runqueue_depth=5`.
/// - Free pool = {1, 5}  ← core 1 ∈ LC-reserved; core 5 ∈ BE-reserved.
///
/// Score for core 1 (LC-reserved):
///   LC: `has_resv=1` → n_cores*4 + n_cores*2 + burst_score = 64+32+16 = 112
///   BE: `has_resv=0` → 0 + 0 + burst_score = 16
///   LC wins.
///
/// Score for core 5 (BE-reserved):
///   BE: `has_resv=1` → n_cores*4 + 0 + burst_score = 64+16 = 80
///   LC: `has_resv=0` → 0 + n_cores*2 + burst_score = 32+16 = 48  (is_lc bonus!)
///   BE wins — reservation affinity overrides the LC-priority bonus.
///
/// Expected outcome: LC ← core 1, BE ← core 5.
#[test]
fn test_e2e_mixed_priority_reserved_affinity() {
    let orch = Orchestrator::new(cfg_no_cooldown());
    orch.set_free_pool([1usize, 5]);

    // LC: 1 active vCPU on its first reserved core (0), dormant vCPUs 1-3.
    let lc_vm = VmMetrics::from_vcpus_with_priority_and_scheduling(
        0,
        VmPriorityClass::LatencyCritical,
        VmSchedulingConfig {
            guaranteed_cores: 2,
            initial_cores: 1,
        },
        4, // num_vcpus
        vec![active(0, 0, 1_000, 3), dormant(1), dormant(2), dormant(3)],
    );

    // BE: 1 active vCPU on its first reserved core (4), dormant vCPUs 1-3.
    let be_vm = VmMetrics::from_vcpus_with_priority_and_scheduling(
        1,
        VmPriorityClass::BestEffort,
        VmSchedulingConfig {
            guaranteed_cores: 1,
            initial_cores: 1,
        },
        4, // num_vcpus
        vec![active(0, 4, 1_000, 5), dormant(1), dormant(2), dormant(3)],
    );

    let lc_reserved = reserved(&[0, 1, 2, 3]);
    let be_reserved = reserved(&[4, 5, 6, 7]);

    // ── Score-ordering pre-check ──────────────────────────────────────────────
    let n_cores = 16usize; // OrchestratorConfig::default().active_core_limit

    // Core 1 is LC-reserved → LC must win despite BE also wanting it.
    let lc_score_c1 = score_vm_for_core(&lc_vm, &lc_reserved, 1, n_cores);
    let be_score_c1 = score_vm_for_core(&be_vm, &be_reserved, 1, n_cores);
    assert!(
        lc_score_c1 > be_score_c1,
        "LC (score={lc_score_c1}) must beat BE (score={be_score_c1}) for \
         its own reserved core 1 (has_resv=1 dominant term)"
    );

    // Core 5 is BE-reserved → BE must win, overriding LC's is_lc bonus.
    let lc_score_c5 = score_vm_for_core(&lc_vm, &lc_reserved, 5, n_cores);
    let be_score_c5 = score_vm_for_core(&be_vm, &be_reserved, 5, n_cores);
    assert!(
        be_score_c5 > lc_score_c5,
        "BE (score={be_score_c5}) must beat LC (score={lc_score_c5}) for \
         its own reserved core 5: reservation term (n_cores*4) must dominate \
         LC priority bonus (n_cores*2)"
    );

    // ── Policy tick ───────────────────────────────────────────────────────────
    let mut reserved_by_vm: HashMap<usize, &FixedBitSet> = HashMap::new();
    reserved_by_vm.insert(0, &lc_reserved);
    reserved_by_vm.insert(1, &be_reserved);

    let decisions = orch.plan_reallocations_with_reserved(&[lc_vm, be_vm], &reserved_by_vm);

    // ── Assertions ────────────────────────────────────────────────────────────
    assert_eq!(
        decisions.len(),
        2,
        "expected exactly 2 pool-activation decisions (one per pool core); got {decisions:?}"
    );

    let lc_decisions: Vec<_> = decisions.iter().filter(|d| d.recipient_vm == 0).collect();
    let be_decisions: Vec<_> = decisions.iter().filter(|d| d.recipient_vm == 1).collect();

    assert_eq!(lc_decisions.len(), 1, "LC must receive exactly 1 core");
    assert_eq!(be_decisions.len(), 1, "BE must receive exactly 1 core");

    assert_eq!(
        lc_decisions[0].core_id, 1,
        "LC must receive its own reserved core 1 (affinity routing)"
    );
    assert_eq!(
        be_decisions[0].core_id, 5,
        "BE must receive its own reserved core 5: reservation affinity overrides LC is_lc bonus"
    );

    for d in &decisions {
        assert!(
            d.from_pool,
            "all decisions must be pool activations (from_pool=true)"
        );
        assert_eq!(
            d.donor_vm, POOL_ACTIVATION_SENTINEL,
            "pool activations must carry the sentinel in donor_vm"
        );
    }

    assert_eq!(
        orch.free_core_pool_len(),
        0,
        "both pool cores must be consumed"
    );
}
