//! Regression tests: per-VM `reserved_cores` bitmap.
//!
//! These pin the attach-time reservation primitive that seeds
//! [`fluxion::managed_vm::ManagedVm::reserved_cores`]. Each test targets
//! [`hyperflux_vmm::orchestrator::Orchestrator::acquire_reserved_cores`],
//! which is the single state-mutating call on the attach path in
//! `fluxion::dataplane::Dataplane::cmd_create`.
//!
//! Mirrors Caladan's `ias_attach` bitmap plumbing
//! (`deps/caladan/iokernel/ias.c:132-155`):
//! - one VM: `guaranteed_cores=4` → `reserved_cores.count_ones() == 4`.
//! - two VMs, 2 cores each: bitsets disjoint (invariant **I3**).
//! - oversubscription: `Err(NotEnoughUnreserved)`, global
//!   `ias_reserved_cores` left untouched (rollback shape).
//!
//! Deliberately at the `Orchestrator` primitive layer, not the full
//! `Dataplane::cmd_create` path: the dataplane wrapper is a thin forwarder
//! that only adds a `clone()` + field assignment; exercising it would require
//! standing up KVM + kFlux machinery just to read two bits.

use hyperflux_vmm::orchestrator::{Orchestrator, ReservedCoresError};

/// `acquire_reserved_cores(4, &[0..8])` returns a bitmap with exactly 4
/// bits set, each corresponding to a core from the candidate slice. Mirrors
/// Caladan's post-loop invariant at `ias.c:147-148`: after
/// `bitmap_set(sd->reserved_cores, core)` runs `threads_guaranteed` times,
/// `bitmap_popcount(sd->reserved_cores, NCPU) == threads_guaranteed`.
#[test]
fn test_reserved_cores_populated_at_attach() {
    let orch = Orchestrator::with_defaults();
    let vm_cores: Vec<usize> = (0..8).collect();

    let reserved = orch
        .acquire_reserved_cores(4, &vm_cores)
        .expect("attach with guaranteed_cores=4 should succeed on an empty global bitmap");

    assert_eq!(
        reserved.count_ones(..),
        4,
        "per-VM reserved bitmap must have exactly guaranteed_cores bits set"
    );
    assert_eq!(
        orch.ias_reserved_cores_len(),
        4,
        "global ias_reserved_cores must reflect the attach"
    );
    for core in reserved.ones() {
        assert!(
            vm_cores.contains(&core),
            "reserved core {core} must come from the candidate set"
        );
        assert!(
            orch.ias_reserved_contains(core),
            "global bitmap must agree with the per-VM bitmap on core {core}"
        );
    }
}

/// Two back-to-back attaches (2 cores each) against a 4-core candidate
/// slice produce bitmaps whose intersection is empty (invariant I3).
/// Mirrors the Caladan guarantee at `ias.c:140` — `ias_reserved_cores` is
/// the union over all attached processes, and each bit is set at most once.
#[test]
fn test_reserved_cores_distinct_across_vms() {
    let orch = Orchestrator::with_defaults();
    let vm_cores: Vec<usize> = (0..4).collect();

    let vm_a = orch
        .acquire_reserved_cores(2, &vm_cores)
        .expect("attach A should succeed");
    let vm_b = orch
        .acquire_reserved_cores(2, &vm_cores)
        .expect("attach B should succeed");

    // Disjointness: intersection must be empty.
    let mut intersection = vm_a.clone();
    intersection.intersect_with(&vm_b);
    assert_eq!(
        intersection.count_ones(..),
        0,
        "per-VM reserved sets must be disjoint (invariant I3)"
    );

    assert_eq!(vm_a.count_ones(..), 2);
    assert_eq!(vm_b.count_ones(..), 2);
    // Union equals the global.
    assert_eq!(
        orch.ias_reserved_cores_len(),
        4,
        "global must equal the sum of per-VM reserved counts"
    );
    for core in vm_a.ones().chain(vm_b.ones()) {
        assert!(orch.ias_reserved_contains(core));
    }
}

/// Requesting more cores than remain unreserved fails with
/// [`ReservedCoresError::NotEnoughUnreserved`] and leaves the global
/// bitmap untouched. Mirrors the `-ENOENT` branch at `ias.c:149-154` where
/// the partial reservation is rolled back via `bitmap_xor` before the
/// error propagates.
#[test]
fn test_reserved_cores_fails_when_oversubscribed() {
    let orch = Orchestrator::with_defaults();
    let vm_cores: Vec<usize> = (0..4).collect();

    // First attach takes 3 of 4 cores.
    let _vm_a = orch
        .acquire_reserved_cores(3, &vm_cores)
        .expect("first attach should succeed");
    assert_eq!(orch.ias_reserved_cores_len(), 3);

    // Second attach wants 2 but only 1 is unreserved — must fail.
    let err = orch
        .acquire_reserved_cores(2, &vm_cores)
        .expect_err("oversubscribed attach must fail");
    assert_eq!(
        err,
        ReservedCoresError::NotEnoughUnreserved {
            requested: 2,
            available: 1,
        },
    );

    // Global bitmap unchanged on failure — the rollback guarantee.
    assert_eq!(
        orch.ias_reserved_cores_len(),
        3,
        "global bitmap must roll back to its pre-attempt state on failure"
    );

    // Also: requesting more than the entire candidate set fails even from
    // a clean slate.
    let fresh = Orchestrator::with_defaults();
    let err = fresh
        .acquire_reserved_cores(5, &vm_cores)
        .expect_err("request beyond candidate-set size must fail");
    assert_eq!(
        err,
        ReservedCoresError::NotEnoughUnreserved {
            requested: 5,
            available: 4,
        },
    );
    assert_eq!(fresh.ias_reserved_cores_len(), 0);
}
