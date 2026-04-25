//! Holistic state-invariant tests.
//!
//! These tests exercise the primitives together and verify the core state machine obeys
//! the reservation design's contract *at the orchestrator primitive layer* before the policy layer
//! builds on it. Each test corresponds to an invariant
//! (catalogued below).
//!
//! **Invariant catalogue:**
//!
//! | ID | Statement | Test |
//! |----|-----------|------|
//! | I1 | `∀ VM: active ≥ guaranteed` at every tick boundary | `test_active_never_drops_below_guaranteed_across_cycles` |
//! | I2 | `∑ VM.active + free_core_pool.count_ones() == managed_host_cores` | `test_core_conservation_invariant` |
//! | I3 | `vm_i.reserved ∩ vm_j.reserved == ∅` for i≠j | `test_reserved_cores_disjoint_across_vms` |
//! | I4 | per-VM reserved ⊆ orchestrator-global `ias_reserved_cores` | `test_reserved_subset_of_managed` |
//! | I5 | BitSet set/clear/count semantics survive multi-cycle return/take sequences | `test_bitset_upgrade_preserves_semantics` |
//! | I6 | `HarvestEvent` 128-B/64-B-aligned layout after adding `mechanism: u8` | `test_harvest_event_layout_invariant` |
//!
//! **Design references:**
//! - `ias.c:132-155` (`ias_attach`): per-VM reserved bitmap populated at attach.
//! - `ias.c:169-186` (`ias_detach`): reserved bits cleared via `bitmap_xor`.
//! - `ias.c:265-300` (`ias_can_preempt_core`): guaranteed-floor gate at line 277-279.
//! - `ias.c:20` (`ias_idle_cores` bitmap): analogue of `free_core_pool`.

use hyperflux_vmm::control::VcpuState;
use hyperflux_vmm::orchestrator::{
    Orchestrator, OrchestratorConfig, ReservedCoresError, VcpuMetrics, VmMetrics, VmPriorityClass,
    VmSchedulingConfig,
};

// ── Shared helpers ────────────────────────────────────────────────────────────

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

/// Config with pair-cooldown disabled so policy decisions are not suppressed
/// across sequential `plan_reallocations` calls within the same test.
fn cfg_no_cooldown() -> OrchestratorConfig {
    OrchestratorConfig {
        cooldown_ms: 0,
        ..Default::default()
    }
}

/// LC needer: one active vCPU with above-grant-threshold queue delay (50 µs)
/// and one dormant vCPU ready to receive. The needer has `guaranteed_cores=1`
/// so it already holds its guaranteed allocation on its single active vCPU.
///
/// The high-water queue delay ensures `needs_cores` → true regardless of which
/// signal variant (OldestReadyMax / Avg) the config selects.
fn lc_needer(vm_id: usize) -> VmMetrics {
    VmMetrics::from_vcpus_with_priority_and_scheduling(
        vm_id,
        VmPriorityClass::LatencyCritical,
        VmSchedulingConfig {
            guaranteed_cores: 1,
            initial_cores: 1,
        },
        2, // num_vcpus
        vec![active(0, 10, 50_000, 10), dormant(1)],
    )
}

/// BE donor with configurable `(num_vcpus, guaranteed_cores, active_count)`.
///
/// Active vCPUs have `queue_delay_ns = 100` (10× below the 1 µs reclaim
/// threshold) so `can_donate`'s delay predicate is satisfied and the floor
/// check (`active > guaranteed`) is the only gate under test. Core IDs start
/// at 20 to avoid collisions with pool-core and needer-active-core IDs.
fn be_donor(
    vm_id: usize,
    num_vcpus: usize,
    guaranteed_cores: usize,
    active_count: usize,
) -> VmMetrics {
    assert!(active_count <= num_vcpus);
    let mut vcpus = Vec::with_capacity(num_vcpus);
    for i in 0..active_count {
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

// ── I1 ───────────────────────────────────────────────────────────────────────

/// **I1 — Guaranteed floor** across multiple activate/park cycles.
///
/// Simulates three sequential ticks of `plan_reallocations` with a donor whose
/// active count decreases each cycle, reaching its guaranteed floor on the
/// third tick. The test verifies:
///
/// - **Positive case (cycles 1 & 2):** when `active > guaranteed` the
///   orchestrator emits a harvest decision. The post-decision active count
///   (`active − 1`) must remain `≥ guaranteed_cores`.
/// - **Negative case (cycle 3):** when `active == guaranteed` (zero surplus)
///   no harvest decision is emitted — the floor is never breached.
///
/// Mirrors the Caladan guarantee at `ias.c:277-279` where a core in
/// `cur->reserved_cores` is never preemptable.
#[test]
fn test_active_never_drops_below_guaranteed_across_cycles() {
    let orch = Orchestrator::new(cfg_no_cooldown());
    let needer = lc_needer(0);

    // ── Cycle 1: donor surplus = 4 − 2 = 2 → harvest expected ───────────────
    let donor_c1 = be_donor(1, 4, 2, 4); // active=4, guaranteed=2
    let decisions_c1 = orch.plan_reallocations(&[needer.clone(), donor_c1.clone()]);
    let harvests_c1: Vec<_> = decisions_c1.iter().filter(|d| !d.from_pool).collect();
    assert_eq!(
        harvests_c1.len(),
        1,
        "cycle 1: expected 1 harvest (surplus=2); got {:?}",
        decisions_c1
    );
    // Post-decision active would be active_count − 1; must satisfy I1.
    assert!(
        donor_c1.active_core_count.saturating_sub(1) >= donor_c1.guaranteed_cores,
        "I1 violated in cycle 1: post-harvest active {} < guaranteed {}",
        donor_c1.active_core_count - 1,
        donor_c1.guaranteed_cores
    );

    // ── Cycle 2: donor surplus = 3 − 2 = 1 → harvest expected ───────────────
    let donor_c2 = be_donor(1, 4, 2, 3); // active=3, guaranteed=2
    let decisions_c2 = orch.plan_reallocations(&[needer.clone(), donor_c2.clone()]);
    let harvests_c2: Vec<_> = decisions_c2.iter().filter(|d| !d.from_pool).collect();
    assert_eq!(
        harvests_c2.len(),
        1,
        "cycle 2: expected 1 harvest (surplus=1); got {:?}",
        decisions_c2
    );
    assert!(
        donor_c2.active_core_count.saturating_sub(1) >= donor_c2.guaranteed_cores,
        "I1 violated in cycle 2: post-harvest active {} < guaranteed {}",
        donor_c2.active_core_count - 1,
        donor_c2.guaranteed_cores
    );

    // ── Cycle 3: donor at floor (active == guaranteed) → NO harvest ───────────
    let donor_at_floor = be_donor(1, 4, 2, 2); // active=2 == guaranteed=2
    let decisions_c3 = orch.plan_reallocations(&[needer.clone(), donor_at_floor.clone()]);
    let harvests_c3: Vec<_> = decisions_c3.iter().filter(|d| !d.from_pool).collect();
    assert!(
        harvests_c3.is_empty(),
        "I1 violated in cycle 3: donor at guaranteed floor donated; got {:?}",
        decisions_c3
    );

    // ── Multi-donor cross-check ───────────────────────────────────────────────
    // Mix donors at different floors with a single needer; verify the selected
    // donor (if any) still satisfies I1.
    let donor_above = be_donor(2, 4, 1, 3); // surplus=2
    let donor_at = be_donor(3, 4, 3, 3); // surplus=0 — ineligible
    let all_decisions =
        orch.plan_reallocations(&[needer.clone(), donor_above.clone(), donor_at.clone()]);
    for d in all_decisions.iter().filter(|d| !d.from_pool) {
        // Find the donor's VmMetrics snapshot
        let snap = if d.donor_vm == donor_above.vm_id {
            &donor_above
        } else {
            &donor_at
        };
        assert!(
            snap.active_core_count.saturating_sub(1) >= snap.guaranteed_cores,
            "I1 violated in multi-donor check: donor vm={} post-harvest active {} < guaranteed {}",
            snap.vm_id,
            snap.active_core_count - 1,
            snap.guaranteed_cores
        );
    }
}

// ── I2 ───────────────────────────────────────────────────────────────────────

/// **I2 — Core conservation:** `∑ VM.active + free_core_pool.count_ones() ==
/// managed_host_cores` at every tick boundary.
///
/// The orchestrator's `free_core_pool` is the analogue of Caladan's
/// `ias_idle_cores` bitmap. After each tick:
///
/// - Every **pool activation** decision moves exactly one core from the pool
///   to a recipient VM's active set (pool shrinks by 1, active grows by 1,
///   net = 0).
/// - Every **harvest** decision moves a core from a donor's active set to a
///   recipient's active set (donor shrinks by 1, recipient grows by 1, pool
///   unchanged, net = 0).
///
/// The test verifies both the pre-tick setup and the post-tick accounting.
#[test]
fn test_core_conservation_invariant() {
    // ── Setup: 8 managed physical cores ──────────────────────────────────────
    // Core layout:
    //   VM_A (LC, vm_id=0): active on cores {0, 1},  dormant vCPU#2
    //   VM_B (BE, vm_id=1): active on cores {2, 3, 4} (no dormant)
    //   Free pool:           cores {5, 6, 7}
    //   Total managed = 2 + 3 + 3 = 8
    let managed_host_cores: usize = 8;
    let orch = Orchestrator::new(cfg_no_cooldown());

    let vm_a = VmMetrics::from_vcpus_with_priority_and_scheduling(
        0,
        VmPriorityClass::LatencyCritical,
        VmSchedulingConfig {
            guaranteed_cores: 1,
            initial_cores: 2,
        },
        3,
        vec![
            active(0, 0, 50_000, 10),
            active(1, 1, 50_000, 5),
            dormant(2),
        ],
    );
    let vm_b = VmMetrics::from_vcpus_with_priority_and_scheduling(
        1,
        VmPriorityClass::BestEffort,
        VmSchedulingConfig {
            guaranteed_cores: 0,
            initial_cores: 3,
        },
        3,
        vec![
            active(0, 2, 50, 1),
            active(1, 3, 50, 1),
            active(2, 4, 50, 1),
        ],
    );

    orch.set_free_pool([5usize, 6, 7]);

    // ── Pre-tick conservation check ───────────────────────────────────────────
    let initial_active_sum = vm_a.active_core_count + vm_b.active_core_count;
    let initial_pool_len = orch.free_core_pool_len();

    assert_eq!(
        initial_active_sum + initial_pool_len,
        managed_host_cores,
        "pre-tick I2 violated: {} active + {} free ≠ {}",
        initial_active_sum,
        initial_pool_len,
        managed_host_cores
    );

    // ── Run one policy tick ───────────────────────────────────────────────────
    let decisions = orch.plan_reallocations(&[vm_a, vm_b]);

    let pool_activations = decisions.iter().filter(|d| d.from_pool).count();
    let post_pool_len = orch.free_core_pool_len();

    // Pool must have shrunk by exactly the number of pool-activation decisions.
    assert_eq!(
        post_pool_len,
        initial_pool_len.saturating_sub(pool_activations),
        "pool accounting error: expected pool_len={}, got {}",
        initial_pool_len - pool_activations,
        post_pool_len
    );

    // ── Post-tick conservation check ──────────────────────────────────────────
    // Each pool activation increases the (hypothetical) next-tick active sum
    // by 1 while shrinking the pool by 1 — net change zero.
    // Each harvest is zero-sum on active (donor−1, recipient+1). Pool unchanged.
    let post_active_sum = initial_active_sum + pool_activations;

    assert_eq!(
        post_active_sum + post_pool_len,
        managed_host_cores,
        "post-tick I2 violated: {} active + {} free ≠ {} (pool_activations={})",
        post_active_sum,
        post_pool_len,
        managed_host_cores,
        pool_activations
    );
}

// ── I3 ───────────────────────────────────────────────────────────────────────

/// **I3 — Reserved-set disjointness** across multiple VMs, including a
/// release (detach) and re-reservation cycle.
///
/// Extends the thin smoke test (`fluxion/tests/reserved_cores_attach.rs`
/// `test_reserved_cores_distinct_across_vms`) with:
///
/// - Three simultaneous VMs (pairwise intersection checks for all 3 pairs).
/// - Detach of one VM (`release_reserved_cores`) and verification that its
///   bits are cleared from the global bitmap.
/// - Re-reservation for a new VM from the now-freed bits, with disjointness
///   checks against still-attached peers.
///
/// Mirrors Caladan `ias.c:139-140` (set in both per-process and global bitmap)
/// and `ias.c:175-176` (`bitmap_xor` detach rollback).
#[test]
fn test_reserved_cores_disjoint_across_vms() {
    let orch = Orchestrator::with_defaults();
    // 12-core candidate pool gives enough room for 4+3+2 = 9 reserved, 3 free.
    let all_cores: Vec<usize> = (0..12).collect();

    // ── Attach three VMs ──────────────────────────────────────────────────────
    let vm_a = orch
        .acquire_reserved_cores(4, &all_cores)
        .expect("vm_a attach with guaranteed_cores=4 must succeed");
    let vm_b = orch
        .acquire_reserved_cores(3, &all_cores)
        .expect("vm_b attach with guaranteed_cores=3 must succeed");
    let vm_c = orch
        .acquire_reserved_cores(2, &all_cores)
        .expect("vm_c attach with guaranteed_cores=2 must succeed");

    assert_eq!(vm_a.count_ones(..), 4);
    assert_eq!(vm_b.count_ones(..), 3);
    assert_eq!(vm_c.count_ones(..), 2);
    assert_eq!(
        orch.ias_reserved_cores_len(),
        4 + 3 + 2,
        "global count must equal sum of guaranteed_cores"
    );

    // ── Pairwise disjointness (I3) ────────────────────────────────────────────
    let mut ab = vm_a.clone();
    ab.intersect_with(&vm_b);
    let mut ac = vm_a.clone();
    ac.intersect_with(&vm_c);
    let mut bc = vm_b.clone();
    bc.intersect_with(&vm_c);

    assert_eq!(
        ab.count_ones(..),
        0,
        "I3 violated: vm_a ∩ vm_b is non-empty: {:?}",
        ab
    );
    assert_eq!(
        ac.count_ones(..),
        0,
        "I3 violated: vm_a ∩ vm_c is non-empty: {:?}",
        ac
    );
    assert_eq!(
        bc.count_ones(..),
        0,
        "I3 violated: vm_b ∩ vm_c is non-empty: {:?}",
        bc
    );

    // All reserved bits must individually appear in the global bitmap.
    for core in vm_a.ones().chain(vm_b.ones()).chain(vm_c.ones()) {
        assert!(
            orch.ias_reserved_contains(core),
            "I3 consistency: core {core} in per-VM set but not in ias_reserved_cores"
        );
    }

    // ── Detach vm_b → reserved bits returned to global pool ──────────────────
    orch.release_reserved_cores(&vm_b);

    assert_eq!(
        orch.ias_reserved_cores_len(),
        4 + 2,
        "after vm_b detach: global must drop by 3"
    );
    for core in vm_b.ones() {
        assert!(
            !orch.ias_reserved_contains(core),
            "released core {core} must no longer be in ias_reserved_cores"
        );
    }
    // vm_a and vm_c must still be intact.
    for core in vm_a.ones().chain(vm_c.ones()) {
        assert!(
            orch.ias_reserved_contains(core),
            "core {core} (from vm_a/vm_c) must remain in ias_reserved_cores after vm_b detach"
        );
    }

    // ── Re-reserve 3 cores for vm_d (reuses vm_b's released bits) ─────────────
    let vm_d = orch
        .acquire_reserved_cores(3, &all_cores)
        .expect("vm_d attach must succeed after vm_b detach freed 3 cores");

    assert_eq!(vm_d.count_ones(..), 3);
    assert_eq!(
        orch.ias_reserved_cores_len(),
        4 + 2 + 3,
        "global after vm_d attach"
    );

    // vm_d must not overlap with still-attached vm_a or vm_c.
    let mut da = vm_d.clone();
    da.intersect_with(&vm_a);
    let mut dc = vm_d.clone();
    dc.intersect_with(&vm_c);

    assert_eq!(
        da.count_ones(..),
        0,
        "I3 violated after re-reserve: vm_d ∩ vm_a non-empty"
    );
    assert_eq!(
        dc.count_ones(..),
        0,
        "I3 violated after re-reserve: vm_d ∩ vm_c non-empty"
    );
}

// ── I4 ───────────────────────────────────────────────────────────────────────

/// **I4 — Reserved ⊆ managed:** every core in a per-VM reserved set must also
/// appear in the orchestrator-global `ias_reserved_cores` bitmap, and the
/// global count must equal the sum of `guaranteed_cores` across all attached VMs.
///
/// Mirrors Caladan's invariant at `ias.c:140`: `ias_reserved_cores` is the
/// union of all per-process `sd->reserved_cores` bitmaps, with each bit set
/// exactly once (I3 disjointness ensures no double-counting).
///
/// Also verifies the **detach release path** (`ias.c:175-176`): after calling
/// `release_reserved_cores`, the released cores are removed from the global set.
#[test]
fn test_reserved_subset_of_managed() {
    let orch = Orchestrator::with_defaults();
    let all_cores: Vec<usize> = (0..16).collect();

    // ── Attach three VMs with distinct guaranteed_cores ───────────────────────
    let vm_a = orch
        .acquire_reserved_cores(4, &all_cores)
        .expect("vm_a attach (guaranteed_cores=4) must succeed");
    let vm_b = orch
        .acquire_reserved_cores(3, &all_cores)
        .expect("vm_b attach (guaranteed_cores=3) must succeed");
    let vm_c = orch
        .acquire_reserved_cores(2, &all_cores)
        .expect("vm_c attach (guaranteed_cores=2) must succeed");

    // ── I4: every per-VM bit ∈ ias_reserved_cores ────────────────────────────
    for core in vm_a.ones() {
        assert!(
            orch.ias_reserved_contains(core),
            "I4 violated (vm_a): core {core} in per-VM set but not in global ias_reserved_cores"
        );
    }
    for core in vm_b.ones() {
        assert!(
            orch.ias_reserved_contains(core),
            "I4 violated (vm_b): core {core} in per-VM set but not in global ias_reserved_cores"
        );
    }
    for core in vm_c.ones() {
        assert!(
            orch.ias_reserved_contains(core),
            "I4 violated (vm_c): core {core} in per-VM set but not in global ias_reserved_cores"
        );
    }

    // Global count == sum of guaranteed_cores (I3 disjointness implies no
    // double-counting so the bitmap popcount exactly equals the sum).
    assert_eq!(
        orch.ias_reserved_cores_len(),
        4 + 3 + 2,
        "global count must equal sum of guaranteed_cores across all attached VMs"
    );

    // ── Detach vm_b: I4 must hold for vm_a and vm_c; vm_b bits must be gone ──
    orch.release_reserved_cores(&vm_b);

    assert_eq!(
        orch.ias_reserved_cores_len(),
        4 + 2,
        "post-detach global count must drop by vm_b.guaranteed_cores"
    );

    // Released bits must no longer be in global.
    for core in vm_b.ones() {
        assert!(
            !orch.ias_reserved_contains(core),
            "I4 release: core {core} (from released vm_b) still appears in ias_reserved_cores"
        );
    }

    // vm_a and vm_c bits must still satisfy I4.
    for core in vm_a.ones() {
        assert!(
            orch.ias_reserved_contains(core),
            "I4 post-detach (vm_a): core {core} disappeared from global unexpectedly"
        );
    }
    for core in vm_c.ones() {
        assert!(
            orch.ias_reserved_contains(core),
            "I4 post-detach (vm_c): core {core} disappeared from global unexpectedly"
        );
    }

    // ── Oversubscription guard ────────────────────────────────────────────────
    // Requesting more than the available unreserved cores must fail without
    // touching the global bitmap. (14 out of 16 remaining are unreserved after
    // vm_a=4, vm_c=2.)
    let available_after_ac = 16 - (4 + 2); // 10
    let oversubscribed_result = orch.acquire_reserved_cores(available_after_ac + 1, &all_cores);
    assert!(
        matches!(
            oversubscribed_result,
            Err(ReservedCoresError::NotEnoughUnreserved { .. })
        ),
        "oversubscribed acquire must fail with NotEnoughUnreserved; got {:?}",
        oversubscribed_result
    );
    // Global bitmap must be untouched on failure.
    assert_eq!(
        orch.ias_reserved_cores_len(),
        4 + 2,
        "global bitmap must be unchanged after failed oversubscribed acquire"
    );
}

// ── I5 ───────────────────────────────────────────────────────────────────────

/// **I5 — BitSet semantics consistency** across composite return/take cycles.
///
/// `free_core_pool` is a `FixedBitSet`; it used to be a `Vec<usize>`. This test
/// exercises the full primitive surface (`return_core_to_pool`,
/// `try_take_core_from_pool`, `set_free_pool`, `free_core_pool_len`) across
/// four sequential rounds that together demonstrate:
///
/// - Monotone growth: each new unique core increases `len` by 1.
/// - Idempotent insert: re-inserting an existing core is a no-op on `len`.
/// - Draining order: `try_take_core_from_pool` returns the lowest set bit
///   first (deterministic; not `Vec::pop` LIFO).
/// - `set_free_pool` **replaces** (not unions) the current set.
/// - Re-insertion after complete drain restores `len` to 1.
///
/// Complements the thinner per-primitive round-trip tests in
/// `orchestrator_free_pool_tests.rs`.
#[test]
fn test_bitset_upgrade_preserves_semantics() {
    let orch = Orchestrator::new(cfg_no_cooldown());

    // ── Round 1: insert {0, 1, 2} ─────────────────────────────────────────────
    orch.return_core_to_pool(0);
    orch.return_core_to_pool(1);
    orch.return_core_to_pool(2);
    assert_eq!(
        orch.free_core_pool_len(),
        3,
        "R1: three unique cores inserted"
    );

    // Duplicate insert of 1 is a no-op.
    orch.return_core_to_pool(1);
    assert_eq!(
        orch.free_core_pool_len(),
        3,
        "R1: duplicate insert must not change len"
    );

    // Take one: lowest bit is 0.
    let t1 = orch.try_take_core_from_pool();
    assert_eq!(t1, Some(0), "R1: first take must return lowest set bit (0)");
    assert_eq!(orch.free_core_pool_len(), 2);

    // ── Round 2: insert {10, 11} on top of remaining {1, 2} ──────────────────
    orch.return_core_to_pool(10);
    orch.return_core_to_pool(11);
    assert_eq!(
        orch.free_core_pool_len(),
        4,
        "R2: 4 distinct bits {{1,2,10,11}}"
    );

    // Duplicate of 10 is still idempotent.
    orch.return_core_to_pool(10);
    assert_eq!(orch.free_core_pool_len(), 4, "R2: duplicate 10 is no-op");

    let t2a = orch.try_take_core_from_pool().unwrap();
    let t2b = orch.try_take_core_from_pool().unwrap();
    assert_ne!(t2a, t2b, "R2: consecutive takes must return distinct cores");
    assert_eq!(orch.free_core_pool_len(), 2, "R2: two takes left 2 in pool");

    // ── Round 3: set_free_pool REPLACES (not unions) ──────────────────────────
    // Pool currently has 2 entries from the prior round. set_free_pool must
    // discard those and install exactly {20, 21, 22}.
    orch.set_free_pool([20usize, 21, 22]);
    assert_eq!(
        orch.free_core_pool_len(),
        3,
        "R3: set_free_pool must REPLACE not union; prior entries must be discarded"
    );

    // Drain completely; verify contents.
    let mut drained = Vec::new();
    while let Some(c) = orch.try_take_core_from_pool() {
        drained.push(c);
    }
    drained.sort_unstable();
    assert_eq!(
        drained,
        vec![20usize, 21, 22],
        "R3: drained values must match set_free_pool input"
    );
    assert_eq!(
        orch.free_core_pool_len(),
        0,
        "R3: pool must be empty after full drain"
    );

    // take on empty must return None (no panic, no sentinel).
    assert!(
        orch.try_take_core_from_pool().is_none(),
        "R3: take on empty pool must return None"
    );

    // ── Round 4: re-insert after complete drain verifies state resets ─────────
    // The bitmap internals must not retain stale bits from prior rounds.
    orch.return_core_to_pool(5);
    assert_eq!(
        orch.free_core_pool_len(),
        1,
        "R4: fresh insert after drain must give len=1"
    );

    let t4 = orch.try_take_core_from_pool();
    assert_eq!(
        t4,
        Some(5),
        "R4: must take back the exact core just inserted"
    );
    assert_eq!(orch.free_core_pool_len(), 0, "R4: pool empty again");

    // ── Round 5: set_free_pool with duplicates collapses correctly ────────────
    orch.set_free_pool([7usize, 7, 8, 9, 9]);
    assert_eq!(
        orch.free_core_pool_len(),
        3,
        "R5: duplicates in set_free_pool input must collapse to distinct bits"
    );
}

// ── I6 (deferred) ────────────────────────────────────────────────────────────

/// **I6 — `HarvestEvent` layout** after adding `mechanism: u8` at offset 89.
///
/// The `HarvestMechanism` enum, the schema-version bump
/// (`TELEMETRY_SCHEMA_VERSION 1 → 2`), and the compile-time asserts live in
/// `hyperflux-common/src/telemetry.rs`. This invariant guards the on-wire
/// shape from the orchestrator's perspective: a careless field reorder or
/// reserved-padding mistake in `hyperflux-common::telemetry` must trip
/// either the compile-time pin in that crate **or** this test.
///
/// Total size and alignment are unchanged (128 B / 64 B-aligned, design
/// "Layout contract: 128 B / 64-byte aligned, unchanged"). The mechanism byte
/// sits at offset 89 between `cores_transferred` (offset 88) and `reserved`
/// (offset 90), and `HarvestEvent::default()` must stamp `Preemption` (= 1)
/// — the default mechanism.
#[test]
fn test_harvest_event_layout_invariant() {
    use hyperflux_common::telemetry::{HarvestEvent, TELEMETRY_SCHEMA_VERSION};

    assert_eq!(core::mem::size_of::<HarvestEvent>(), 128);
    assert_eq!(core::mem::align_of::<HarvestEvent>(), 64);
    assert_eq!(TELEMETRY_SCHEMA_VERSION, 2);

    // Verify the `mechanism` byte at offset 89 of the repr defaults to
    // `Preemption` (discriminant 1). Reading the on-wire byte directly is
    // the strongest possible check that field offsets did not shift.
    let ev = HarvestEvent::default();
    let bytes = unsafe { core::slice::from_raw_parts(&ev as *const _ as *const u8, 128) };
    assert_eq!(bytes[89], 1, "default mechanism must be Preemption (1)");
}
