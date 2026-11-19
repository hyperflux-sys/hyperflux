//! End-to-end idle-distribution integration tests.
//!
//! Exercises the full Phase 1 → Phase 2 flow inside
//! `plan_reallocations_with_reserved`: two VMs (one LC, one BE) are booted
//! with different `guaranteed_cores` allocations; a few free-pool cores are
//! pushed onto the orchestrator; one policy tick is run; the resulting
//! `ReallocationDecision` list is asserted against the expected scoring and
//! demand-gated guarantee semantics.
//!
//! **Three scenarios:**
//!
//! 1. `test_e2e_lc_wins_idle_distribution` — both VMs have queue-delay
//!    pressure; the LC VM has a lower active-core count relative to its elastic
//!    ceiling and the is_lc scoring term (`n_cores * 2`) dominates, routing all
//!    three free cores to it through the LC scoring bias.
//!
//! 2. `test_e2e_idle_lc_below_floor_does_not_preempt_be_demand` — LC has
//!    `active < guaranteed` and zero runqueue depth; guarantees no longer
//!    cause eager idle fill, so the BE VM with real runqueue demand receives
//!    the free cores.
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
    Orchestrator, OrchestratorConfig, POOL_ACTIVATION_SENTINEL, QueueDelaySignal, VcpuMetrics,
    VmMetrics, VmPriorityClass, VmSchedulingConfig, score_vm_for_core, wants_more,
};

// ── Shared helpers ─────────────────────────────────────────────────────────────

/// Bitmap capacity matching `fluxion::managed_vm::RESERVED_CORES_CAPACITY` and
/// `Orchestrator::acquire_reserved_cores` return-bitmap width. Keeps every
/// synthetic reservation the same shape as the production attach path.
const RESERVED_CAPACITY: usize = 256;
const GRANT_THRESHOLD_NS: u64 = 10_000;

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
        inactive_queue_delay_ns: Some(queue_delay_ns),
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
        inactive_queue_delay_ns: Some(0),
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

/// LC: 4 active vCPUs on reserved cores {0-3}, 4 dormant vCPUs {4-7}, all
/// active vCPUs reporting `queue_delay_ns`.
fn lc_on_reserved_cores(queue_delay_ns: u64) -> VmMetrics {
    VmMetrics::from_vcpus_with_priority_and_scheduling(
        0,
        VmPriorityClass::LatencyCritical,
        VmSchedulingConfig {
            guaranteed_cores: 4,
        },
        8, // num_vcpus
        vec![
            active(0, 0, queue_delay_ns, 2),
            active(1, 1, queue_delay_ns, 1),
            active(2, 2, queue_delay_ns, 1),
            active(3, 3, queue_delay_ns, 1),
            dormant(4),
            dormant(5),
            dormant(6),
            dormant(7),
        ],
    )
}

/// BE: 1 active vCPU on core 20 (away from pool-core IDs), 7 dormant, with
/// queued work above the grant threshold. `guaranteed=1` keeps the fixture
/// focused on free-pool distribution; the BE has no surplus donor core for
/// the later preempt phase.
fn be_with_queued_work() -> VmMetrics {
    VmMetrics::from_vcpus_with_priority_and_scheduling(
        1,
        VmPriorityClass::BestEffort,
        VmSchedulingConfig {
            guaranteed_cores: 1,
        },
        8, // num_vcpus
        vec![
            active(0, 20, 50_000, 8),
            dormant(1),
            dormant(2),
            dormant(3),
            dormant(4),
            dormant(5),
            dormant(6),
            dormant(7),
        ],
    )
}

// ── Idle distribution test 1 ──────────────────────────────────────────────────

/// when both VMs have queue-delay pressure and the
/// same idle pool of 3 cores, the LC VM wins all three via priority plus the
/// is_lc scoring term.
///
/// Setup (scenario 1):
/// - managed cores = 8; free pool = {4, 5, 6}.
/// - LC (vm_id=0): `vcpus_max=8, guaranteed=4`, Active on cores {0-3} with
///   queue_delay=800_000 ns (at the fast-reclaim level, a burst),
///   `total_runqueue_depth=5`.
/// - BE (vm_id=1): `vcpus_max=8, guaranteed=1`, Active on core 20 with
///   queue_delay=50_000 ns, `total_runqueue_depth=8`.
///
/// The synthetic VMs are post-warmup so Phase 2 evaluates `score_vm_for_core`
/// for each pool core:
///   LC score = `is_lc * n_cores * 2 + burst_score` = 32 + 16 = 48 (n_cores=16)
///   BE score = `burst_score` = 16 − 1 = 15
/// LC wins every round. Expected outcome: LC Active 4 → 7, BE stays at 1.
#[test]
fn test_e2e_lc_wins_idle_distribution() {
    let orch = Orchestrator::new(cfg_no_cooldown());
    orch.set_free_pool([4usize, 5, 6]);

    // LC queue delay at the fast-reclaim level (500 µs): a burst, which keeps
    // the multi-core response. Ordinary pressure is covered below.
    let lc_vm = lc_on_reserved_cores(800_000);
    let be_vm = be_with_queued_work();

    // ── Pre-conditions ────────────────────────────────────────────────────────
    assert!(
        wants_more(&lc_vm, GRANT_THRESHOLD_NS, QueueDelaySignal::OldestReadyMax),
        "LC must want_more: active(4) < num_vcpus(8) and queue delay is above threshold"
    );
    assert!(
        wants_more(&be_vm, GRANT_THRESHOLD_NS, QueueDelaySignal::OldestReadyMax),
        "BE must want_more: active(1) < num_vcpus(8) and queue delay is above threshold"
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

/// Under ordinary pressure LC gets one core per pass. The other free cores
/// stay in the pool for LC's next grant rather than going to BE: a core given
/// to BE now would have to be taken back with a forced park once LC's grant
/// lands and it is still congested.
#[test]
fn test_e2e_lc_under_ordinary_pressure_holds_the_pool_for_its_next_grant() {
    let orch = Orchestrator::new(cfg_no_cooldown());
    orch.set_free_pool([4usize, 5, 6]);
    let lc_reserved = reserved(&[0, 1, 2, 3]);
    let mut reserved_by_vm: HashMap<usize, &FixedBitSet> = HashMap::new();
    reserved_by_vm.insert(0, &lc_reserved);

    let decisions = orch.plan_reallocations_with_reserved(
        &[lc_on_reserved_cores(50_000), be_with_queued_work()],
        &reserved_by_vm,
    );

    assert_eq!(decisions.len(), 1, "one grant per pass: {decisions:?}");
    assert_eq!(
        (decisions[0].recipient_vm, decisions[0].from_pool),
        (0, true)
    );
    assert_eq!(orch.free_core_pool_len(), 2, "the rest stay held for LC");
}

// ── Idle distribution test 2 ──────────────────────────────────────────────────

/// LC with `active < guaranteed` and zero runqueue does
/// not consume idle cores; the BE VM with real queue-delay pressure receives them.
///
/// Setup (scenario 2):
/// - LC (vm_id=0): `guaranteed=4`, `active=3`, `runqueue_depth=0`. Below its
///   guaranteed floor but idle → `wants_more` returns false.
/// - BE (vm_id=1): `guaranteed=0`, `active=1`, `runqueue_depth=8`,
///   queue_delay=50_000 ns. Wants more because it is actually pressured.
/// - Free pool = {4, 5, 6}.
///
/// Phase 2 iteration:
/// - Core 4/5/6: LC is idle and not a candidate; BE wants more and receives
///   each pool core.
///
/// Expected outcome: LC stays at 3 Active, BE 1 → 4 Active (+3).
#[test]
fn test_e2e_idle_lc_below_floor_does_not_preempt_be_demand() {
    let orch = Orchestrator::new(cfg_no_cooldown());
    orch.set_free_pool([4usize, 5, 6]);

    // LC: 3 active vCPUs, all with runqueue_depth=0; 5 dormant.
    // queue_delay=1000 ns < threshold and runqueue=0.
    // active(3) < guaranteed(4), but there is no pressure → wants_more=false.
    let lc_vm = VmMetrics::from_vcpus_with_priority_and_scheduling(
        0,
        VmPriorityClass::LatencyCritical,
        VmSchedulingConfig {
            guaranteed_cores: 4,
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

    // BE: 1 active vCPU with non-zero runqueue and pressure above threshold;
    // 7 dormant.
    let be_vm = VmMetrics::from_vcpus_with_priority_and_scheduling(
        1,
        VmPriorityClass::BestEffort,
        VmSchedulingConfig {
            guaranteed_cores: 0,
        },
        8,
        vec![
            active(0, 20, 50_000, 8),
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
        !wants_more(&lc_vm, GRANT_THRESHOLD_NS, QueueDelaySignal::OldestReadyMax),
        "idle LC must not want_more solely because active(3) < guaranteed(4)"
    );
    assert!(
        wants_more(&be_vm, GRANT_THRESHOLD_NS, QueueDelaySignal::OldestReadyMax),
        "BE must want_more: queue delay is above threshold and active(1) < num_vcpus(8)"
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
        0,
        "LC must receive no core without demand; got {lc_decisions:?}"
    );
    assert_eq!(
        be_decisions.len(),
        3,
        "BE must receive all 3 cores while LC is idle; got {be_decisions:?}"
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
///   `guaranteed=2`, `runqueue_depth=3`, queue-delay pressure, and one dormant
///   vCPU. Once it receives core 1, it has no remaining dormant headroom.
/// - BE (vm_id=1): `reserved={4,5,6,7}`, `active=1` on core 4,
///   `guaranteed=1`, `runqueue_depth=5`, queue_delay above threshold.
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

    // LC: 1 active vCPU on its first reserved core (0), one dormant vCPU.
    // This lets LC consume its own reserved core 1, then leaves no LC dormant
    // headroom so BE's reserved core 5 can be tested independently.
    let lc_vm = VmMetrics::from_vcpus_with_priority_and_scheduling(
        0,
        VmPriorityClass::LatencyCritical,
        VmSchedulingConfig {
            guaranteed_cores: 2,
        },
        2, // num_vcpus
        vec![active(0, 0, 50_000, 3), dormant(1)],
    );

    // BE: 1 active vCPU on its first reserved core (4), dormant vCPUs 1-3.
    let be_vm = VmMetrics::from_vcpus_with_priority_and_scheduling(
        1,
        VmPriorityClass::BestEffort,
        VmSchedulingConfig {
            guaranteed_cores: 1,
        },
        4, // num_vcpus
        vec![active(0, 4, 50_000, 5), dormant(1), dormant(2), dormant(3)],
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
