//! Regression tests: boot-time core-pin selection.
//!
//! These pin `Dataplane::select_boot_pins_for` — the pure helper that
//! `cmd_boot` calls to decide which physical cores the initial `initial_cores`
//! vCPUs land on. The rule is:
//!
//!   1. Prefer cores from this VM's own `reserved_cores` bitmap (pre-acquired
//!      at `cmd_create`). Mirrors Caladan's treatment of
//!      `sd->reserved_cores` as the pool a VM draws from first
//!      (`deps/caladan/iokernel/ias.c:188-214`).
//!   2. Fall back to `vm_cores` entries that are not:
//!        - in any *other* VM's `reserved_cores` (invariant I3 disjointness),
//!        - already assigned to some VM's Active/Parking vCPU, or
//!        - pending a donor-restore (Caladan-style reservation on a
//!          recovering donor core).
//!   3. If (1)+(2) cannot produce `initial_cores` cores, fail the attach
//!      with `Err(String)` — no preemption at boot.
//!
//! Deliberately **pure-function** tests: no `Dataplane`, no KVM, no ELF.
//! The same pattern `fluxion/tests/reserved_cores_attach.rs` uses for the
//! reserved-core primitive layer, scaled up to the boot-path decision logic.

use std::collections::HashSet;

use fixedbitset::FixedBitSet;
use fluxion::dataplane::Dataplane;

/// Shared capacity that matches `fluxion::managed_vm::RESERVED_CORES_CAPACITY`
/// and the `Orchestrator::acquire_reserved_cores` return-bitmap width. Keeps
/// every synthetic reservation in this file the same shape the production
/// attach path produces.
const RESERVED_CAPACITY: usize = 256;

fn reserved(cores: &[usize]) -> FixedBitSet {
    let mut bits = FixedBitSet::with_capacity(RESERVED_CAPACITY);
    for &c in cores {
        bits.insert(c);
    }
    bits
}

fn set_of(cores: &[usize]) -> HashSet<usize> {
    cores.iter().copied().collect()
}

/// **Guaranteed cores at boot** — `guaranteed_cores=4` (LC): post-attach the VM
/// must boot with exactly 4 Active vCPUs, each pinned to a core from its
/// own `reserved_cores` bitmap.
///
/// Equivalent of the spec's `test_vm_boots_with_guaranteed_cores_activated`.
/// Because the create path synthesises `initial_cores = max(guaranteed_cores, 1)` when
/// autostart is on, an LC VM with `guaranteed_cores=4` arrives here with
/// `initial_cores=4`. The selector must return 4 pins, all drawn from
/// `reserved_cores`, keyed to sequential vCPU ids.
#[test]
fn test_vm_boots_with_guaranteed_cores_activated() {
    let reserved_bits = reserved(&[0, 1, 2, 3]);
    let pins = Dataplane::select_boot_pins_for(
        /*initial_cores=*/ 4,
        &reserved_bits,
        &HashSet::new(), // no other VMs attached
        &HashSet::new(), // no existing assignments
        &HashSet::new(), // no pending donor restores
        /*vm_cores=*/ &[0, 1, 2, 3, 4, 5, 6, 7],
    )
    .expect("LC boot with guaranteed_cores=4 must succeed on an empty cluster");

    assert_eq!(pins.len(), 4, "must emit exactly initial_cores=4 pins");

    // Every pin's core_id must come from the reserved bitmap.
    let pinned_cores: HashSet<usize> = pins.iter().map(|(_, c)| *c).collect();
    for core in &pinned_cores {
        assert!(
            reserved_bits.contains(*core),
            "core {core} was chosen outside the VM's reserved set"
        );
    }

    // vCPU ids must be 0..4 sequential — the invariant the cmd_boot caller
    // relies on when threading `boot_pins` into `activate_on_core`.
    let vcpu_ids: Vec<usize> = pins.iter().map(|(v, _)| *v).collect();
    assert_eq!(
        vcpu_ids,
        (0..4).collect::<Vec<_>>(),
        "vCPU ids must be sequential 0..initial_cores"
    );

    // And every reserved bit must actually have been consumed (since
    // initial_cores == reserved.count_ones()).
    assert_eq!(
        pinned_cores.len(),
        reserved_bits.count_ones(..),
        "all 4 reserved cores must be consumed"
    );
}

/// **BE with no guarantee** — BE VM with `guaranteed_cores=0, autostart=true`
/// still boots 1 vCPU. The `max(guaranteed_cores, 1)` rule yields
/// `initial_cores=1` in this case; the selector must find that 1 core from
/// the free pool because the reserved bitmap is empty.
///
/// Equivalent of `test_vm_boots_with_be_guaranteed_zero_still_runs`.
#[test]
fn test_vm_boots_with_be_guaranteed_zero_still_runs() {
    let reserved_bits = reserved(&[]);
    let pins = Dataplane::select_boot_pins_for(
        /*initial_cores=*/ 1,
        &reserved_bits,
        &HashSet::new(),
        &HashSet::new(),
        &HashSet::new(),
        /*vm_cores=*/ &[4, 5, 6, 7],
    )
    .expect("BE boot with guaranteed_cores=0 + autostart must satisfy initial_cores=1");

    assert_eq!(
        pins.len(),
        1,
        "BE VM with autostart must boot exactly 1 vCPU"
    );
    assert_eq!(pins[0].0, 0, "first (and only) pin must target vCPU 0");
    assert!(
        [4usize, 5, 6, 7].contains(&pins[0].1),
        "fallback core must come from vm_cores; got {}",
        pins[0].1,
    );
}

/// **No capacity** — attach fails cleanly when neither `reserved_cores`
/// nor the free pool can supply `initial_cores` cores.
///
/// Equivalent of `test_vm_boot_fails_on_insufficient_cores`. Caladan's
/// `ias_attach` takes the same shape when `bitmap_popcount` of the unreserved
/// set falls short of `threads_guaranteed` (`ias.c:149-154`).
#[test]
fn test_vm_boot_fails_on_insufficient_cores() {
    // VM has 1 reserved core; needs 4 at boot. The remaining 3 candidate
    // cores are ALL reserved by another VM (I3 disjointness means we can't
    // steal them). Free-pool fallback can supply 0 cores, so the selector
    // must reject the attach.
    let reserved_bits = reserved(&[0]);
    let other_reserved = set_of(&[1, 2, 3]);
    let result = Dataplane::select_boot_pins_for(
        /*initial_cores=*/ 4,
        &reserved_bits,
        &other_reserved,
        &HashSet::new(),
        &HashSet::new(),
        /*vm_cores=*/ &[0, 1, 2, 3],
    );

    let err = result.expect_err("boot must fail when reserved + free < initial_cores");
    assert!(
        err.contains("initial_cores=4"),
        "error must name the requested count; got {err:?}"
    );
    assert!(
        err.contains("only 1"),
        "error must report the fragmentary count (1 reserved core pinned); got {err:?}"
    );

    // Sanity: the "available but already assigned" path also fails. Here the
    // 3 remaining cores are unreserved but busy serving some other VM's vCPU.
    let assigned = set_of(&[1, 2, 3]);
    let result = Dataplane::select_boot_pins_for(
        /*initial_cores=*/ 4,
        &reserved_bits,
        &HashSet::new(),
        &assigned,
        &HashSet::new(),
        &[0, 1, 2, 3],
    );
    let err = result.expect_err("boot must also fail when free cores are all assigned");
    assert!(
        err.contains("initial_cores=4"),
        "assigned-path error must still name the requested count; got {err:?}"
    );
}

/// **Reserved cores first** — boot prefers reserved cores even when free
/// candidates are available earlier in the `vm_cores` iteration order.
///
/// Equivalent of `test_vm_boot_prefers_reserved_cores`. This pins the
/// affinity property: a VM with `guaranteed_cores=2` whose reserved cores are
/// `{10, 11}` must ignore the lower-indexed free cores `{0, 1, 2, 3}` and
/// pin both vCPUs onto its reserved bits. Mirrors Caladan's preference for
/// `sd->reserved_cores` over `ias_idle_cores` at `ias.c:188-214`.
#[test]
fn test_vm_boot_prefers_reserved_cores() {
    let reserved_bits = reserved(&[10, 11]);
    let pins = Dataplane::select_boot_pins_for(
        /*initial_cores=*/ 2,
        &reserved_bits,
        &HashSet::new(),
        &HashSet::new(),
        &HashSet::new(),
        // Plenty of unreserved free cores come earlier in the slice; a naive
        // selector would grab those instead of the reserved bits.
        /*vm_cores=*/
        &[0, 1, 2, 3, 10, 11],
    )
    .expect("boot with 2 reserved cores must succeed");

    assert_eq!(pins.len(), 2, "must pin all initial_cores=2 vCPUs");

    for (_, core) in &pins {
        assert!(
            reserved_bits.contains(*core),
            "core {core} outside the reserved set was chosen despite free alternatives"
        );
    }

    // Both reserved cores must be consumed (the set of pinned cores equals
    // the reserved bitmap exactly).
    let pinned: HashSet<usize> = pins.iter().map(|(_, c)| *c).collect();
    assert_eq!(
        pinned,
        set_of(&[10, 11]),
        "pinned set must match the reserved bitmap exactly"
    );

    // When `initial_cores > reserved.count_ones()` the remainder still comes
    // from free cores. Rerun with initial_cores=3 to confirm the ordering
    // property holds in mixed mode.
    let pins_mixed = Dataplane::select_boot_pins_for(
        /*initial_cores=*/ 3,
        &reserved_bits,
        &HashSet::new(),
        &HashSet::new(),
        &HashSet::new(),
        &[0, 1, 2, 3, 10, 11],
    )
    .expect("boot with 2 reserved + 1 free-pool core must succeed");

    assert_eq!(pins_mixed.len(), 3);

    // The first two pins (vCPU 0 and 1) must pin to reserved cores; the
    // third pin (vCPU 2) comes from the free pool — specifically the
    // earliest vm_cores entry that is neither reserved by this VM nor
    // already consumed.
    let (v0, c0) = pins_mixed[0];
    let (v1, c1) = pins_mixed[1];
    let (v2, c2) = pins_mixed[2];
    assert_eq!((v0, v1, v2), (0, 1, 2));
    assert!(
        reserved_bits.contains(c0) && reserved_bits.contains(c1),
        "first two vCPUs must pin to reserved cores (got {c0}, {c1})"
    );
    assert_eq!(
        c2, 0,
        "third vCPU must pin to the first free candidate in vm_cores (got {c2})"
    );
}
