//! Policy-timing regression tests.
//!
//! Asserts that the needer-warmup grace filter added to
//! `Orchestrator::plan_reallocations` behaves in BOTH directions:
//! - A VM tagged `is_warming_up = true` is suppressed from the needers set
//!   (no decisions emitted), even under queue-delay pressure that would
//!   otherwise trigger a harvest.
//! - The SAME metrics with `is_warming_up = false` produce exactly one
//!   adv→lc decision.
//!
//! A unidirectional test would let a bug through where the filter is
//! permanently stuck open (never warming) or permanently stuck closed (always
//! warming). Both shapes must be exercised.
//!

use hyperflux_vmm::control::VcpuState;
use hyperflux_vmm::orchestrator::{
    Orchestrator, OrchestratorConfig, VcpuMetrics, VmMetrics, VmPriorityClass, VmSchedulingConfig,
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

/// Build a dormant vCPU placeholder (target for a harvest wake).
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

/// Build the canonical two-VM needer-under-pressure scenario used by these tests:
/// - vm_id=2 "adv": best-effort donor, 2 active cores, zero pressure.
/// - vm_id=0 "lc" : latency-critical needer, 1 active core with 50µs queue
///   delay (well above the default 10µs grant threshold) + 1 dormant vCPU.
///
/// `lc_is_warming_up` is the single lever under test; everything else is held
/// constant between (a) and (b) so the only causally relevant change is the
/// filter input.
fn build_adv_and_lc(lc_is_warming_up: bool) -> (VmMetrics, VmMetrics) {
    // "adv" — best-effort donor with surplus capacity.
    let adv = VmMetrics::from_vcpus_with_priority_and_scheduling(
        2,
        VmPriorityClass::BestEffort,
        VmSchedulingConfig {
            guaranteed_cores: 1,
            initial_cores: 2,
        },
        2,
        vec![active(0, 0, 100, 0), active(1, 1, 100, 0)],
    );

    // "lc" — latency-critical needer with boot-like queue-delay pressure.
    let mut lc = VmMetrics::from_vcpus_with_priority_and_scheduling(
        0,
        VmPriorityClass::LatencyCritical,
        VmSchedulingConfig {
            guaranteed_cores: 1,
            initial_cores: 1,
        },
        2,
        vec![active(0, 2, 50_000, 10), dormant(1)],
    );
    lc.is_warming_up = lc_is_warming_up;

    (adv, lc)
}

/// Warmup filter (a): a warming-up needer is suppressed — even with textbook
/// harvest geometry (high queue delay, dormant vCPU to activate, willing
/// donor), `plan_reallocations` must produce zero decisions.
#[test]
fn warmup_grace_suppresses_needer_decision() {
    let orch = Orchestrator::new(OrchestratorConfig::default());
    let (adv, lc) = build_adv_and_lc(/* lc_is_warming_up = */ true);

    let decisions = orch.plan_reallocations(&[adv, lc]);

    assert!(
        decisions.is_empty(),
        "warmup_grace filter must suppress LC (is_warming_up=true) as a needer \
         even under grant-worthy queue delay; got {decisions:?}"
    );
}

/// Warmup filter (b): the SAME metrics without the warming-up tag must produce
/// exactly one adv→lc decision. This guards against the filter being stuck
/// closed (suppress-everything) — the regression's "other direction".
#[test]
fn no_warmup_emits_exactly_one_decision() {
    let orch = Orchestrator::new(OrchestratorConfig::default());
    let (adv, lc) = build_adv_and_lc(/* lc_is_warming_up = */ false);

    let decisions = orch.plan_reallocations(&[adv, lc]);

    assert_eq!(
        decisions.len(),
        1,
        "with is_warming_up=false, the identical metrics must harvest one \
         core adv→lc; got {decisions:?}"
    );
    let d = &decisions[0];
    assert_eq!(d.donor_vm, 2, "donor must be adv (vm_id=2)");
    assert_eq!(d.recipient_vm, 0, "recipient must be lc (vm_id=0)");
    assert_eq!(
        d.recipient_vcpu, 1,
        "recipient vcpu must be the dormant one"
    );
}
