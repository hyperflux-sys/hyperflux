//! Best-Effort Donor Throughput Diagnostic.
//!
//! For each active-loan window, checks that the donor's observed throughput
//! during the window satisfies the allocation-scaled bound:
//!
//! ```text
//! τ_during(W) ≥ (A_retained / A_pre) × τ_baseline(D) − ε
//! ```
//!
//! where:
//! - `A_pre` = donor baseline active-core count
//! - `A_retained` = donor retained active-core count during the loan
//! - `τ_baseline(D)` = `donor_throughput_pre`
//! - `τ_during(W)` = mean of `donor_throughput_during[..]` samples
//! - `ε` = empirical noise budget (default 10 % of baseline)
//!
//! The retained-throughput lower bound is diagnostic only. The gate targets LC
//! protection while BE donors are explicitly best-effort, so a donor throughput
//! collapse is reported through `bound_pass`, `violation_count`, and
//! `violations`, but it does not fail the gate verdict.
//!
//! # Total-cores source
//!
//! New enriched snapshots may carry `donor_retained_fraction`, derived from
//! allocation snapshots. When present, that value wins because it reflects the
//! whole active loan state. Legacy snapshots fall back to the original
//! `(N - C) / N` estimate from `cores_transferred`.

use std::collections::HashMap;

use serde::{Deserialize, Serialize};

use crate::evaluator::HarvestEventRecord;

/// Noise budget: fraction of baseline within which a throughput-bound violation is forgiven.
pub const THROUGHPUT_NOISE_BUDGET: f64 = 0.10;
/// Minimum fraction of windows that must satisfy the historical throughput bound.
pub const THROUGHPUT_PASS_THRESHOLD: f64 = 0.95;

/// Per-harvest-window throughput analysis record.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ThroughputWindowResult {
    pub harvest_id: u64,
    /// Mean of the 8 donor_throughput_during samples.
    pub observed_throughput_mean: f64,
    /// Pre-harvest baseline (donor_throughput_pre).
    pub baseline_throughput: u32,
    /// Retained-cores fraction used: (N-C)/N.
    pub retained_fraction: f64,
    /// Theoretical bound: retained_fraction * baseline.
    pub theoretical_bound: f64,
    /// Whether the bound (minus noise ε) is satisfied.
    pub within_bound: bool,
    /// (baseline - observed) / baseline as a percentage.
    pub dip_pct: f64,
}

/// Result of the donor-throughput sub-evaluation.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ThroughputResult {
    /// Fraction of harvest windows that satisfied the throughput bound.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub within_bound_fraction: Option<f64>,
    /// Maximum observed dip relative to baseline, as a percentage.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub worst_case_dip_pct: Option<f64>,
    /// Number of harvest windows analyzed.
    pub harvest_windows_analyzed: usize,
    /// Number of windows where the throughput bound was violated.
    pub violation_count: usize,
    /// `true` iff the historical retained-throughput bound is satisfied.
    pub bound_pass: bool,
    /// Whether this result is reported as diagnostic rather than gating the verdict.
    pub diagnostic_only: bool,
    /// Gate-facing pass bit. Always true because this check is diagnostic-only.
    pub pass: bool,
    /// Human-readable note.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub note: Option<String>,
    /// Per-window details for any violating windows (empty on full pass).
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub violations: Vec<ThroughputWindowResult>,
    /// Whether N (total donor cores) was inferred rather than read from manifest.
    pub total_cores_inferred: bool,
}

/// Evaluate the donor-throughput check.
///
/// `vm_total_cores` maps `daemon_vm_id` → `vcpus_max` (from manifest).
pub fn evaluate(events: &[HarvestEventRecord], vm_total_cores: &HashMap<u32, u8>) -> ThroughputResult {
    if events.is_empty() {
        return ThroughputResult {
            within_bound_fraction: None,
            worst_case_dip_pct: None,
            harvest_windows_analyzed: 0,
            violation_count: 0,
            bound_pass: true,
            diagnostic_only: true,
            pass: true,
            note: Some("no harvest events in this run".into()),
            violations: vec![],
            total_cores_inferred: false,
        };
    }

    let mut windows: Vec<ThroughputWindowResult> = Vec::with_capacity(events.len());
    let mut total_cores_inferred = false;

    for ev in events {
        let baseline = ev.donor_throughput_pre;
        let c = u32::from(ev.cores_transferred);

        // Determine N (total donor cores).
        let n = if let Some(&vcpus) = vm_total_cores.get(&ev.donor_vm_id) {
            u32::from(vcpus)
        } else {
            // Fallback: minimum possible N given cores transferred.
            total_cores_inferred = true;
            c.max(1) + 1
        };

        let retained_fraction = ev.donor_retained_fraction.unwrap_or_else(|| {
            if n > 0 && n > c {
                (n - c) as f64 / n as f64
            } else {
                // Degenerate: all cores harvested.
                0.0
            }
        });

        let theoretical_bound = retained_fraction * baseline as f64;
        let noise_budget = THROUGHPUT_NOISE_BUDGET * baseline as f64;

        // Mean of the 8 in-window samples.
        let sample_count = ev.donor_throughput_during.len();
        let observed_mean = if sample_count > 0 {
            ev.donor_throughput_during
                .iter()
                .map(|&s| s as f64)
                .sum::<f64>()
                / sample_count as f64
        } else {
            baseline as f64
        };

        let within_bound = observed_mean >= (theoretical_bound - noise_budget);

        let dip_pct = if baseline > 0 {
            ((baseline as f64 - observed_mean) / baseline as f64) * 100.0
        } else {
            0.0
        };

        windows.push(ThroughputWindowResult {
            harvest_id: ev.harvest_id,
            observed_throughput_mean: observed_mean,
            baseline_throughput: baseline,
            retained_fraction,
            theoretical_bound,
            within_bound,
            dip_pct,
        });
    }

    let violation_count = windows.iter().filter(|w| !w.within_bound).count();
    let within_bound_fraction = 1.0 - (violation_count as f64 / windows.len() as f64);
    let worst_case_dip_pct = windows
        .iter()
        .map(|w| w.dip_pct)
        .fold(f64::NEG_INFINITY, f64::max);
    let bound_pass = within_bound_fraction >= THROUGHPUT_PASS_THRESHOLD;

    let violations: Vec<ThroughputWindowResult> = windows.into_iter().filter(|w| !w.within_bound).collect();

    let mut notes = vec![
        "The retained-throughput bound is diagnostic only for best-effort donors; \
         it does not gate the colocation verdict"
            .to_string(),
    ];
    if total_cores_inferred {
        notes.push(
            "N (total donor cores) not in manifest for some events; \
             fell back to cores_transferred+1 — bound may be over-conservative"
                .into(),
        );
    }
    let note = Some(notes.join("; "));

    ThroughputResult {
        within_bound_fraction: Some(within_bound_fraction),
        worst_case_dip_pct: Some(worst_case_dip_pct),
        harvest_windows_analyzed: events.len(),
        violation_count,
        bound_pass,
        diagnostic_only: true,
        pass: true,
        note,
        violations,
        total_cores_inferred,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::evaluator::parse_harvest_events;

    /// Two harvest events where the donor retains 7/8 cores and the
    /// observed throughput stays well within the 10% noise budget.
    const THROUGHPUT_PASS_FIXTURE: &str = r#"
{"kind":"harvest_event","schema_version":1,"rdtsc_at_emit":1000,"harvest_id":1,"harvest_start_tsc":1000000,"harvest_end_tsc":1001000,"recovery_point_tsc":1001500,"donor_vm_id":2,"recipient_vm_id":5,"donor_throughput_pre":1000,"donor_throughput_post":900,"stall_count":0,"donor_throughput_during":[895,890,888,892,893,890,891,892],"cores_transferred":1}
{"kind":"harvest_event","schema_version":1,"rdtsc_at_emit":2000,"harvest_id":2,"harvest_start_tsc":2000000,"harvest_end_tsc":2001000,"recovery_point_tsc":2001800,"donor_vm_id":2,"recipient_vm_id":5,"donor_throughput_pre":1000,"donor_throughput_post":900,"stall_count":0,"donor_throughput_during":[897,893,890,888,891,892,893,892],"cores_transferred":1}
"#;

    /// One harvest event where throughput collapses well below the bound.
    const THROUGHPUT_FAIL_FIXTURE: &str = r#"
{"kind":"harvest_event","schema_version":1,"rdtsc_at_emit":1000,"harvest_id":1,"harvest_start_tsc":1000000,"harvest_end_tsc":1001000,"recovery_point_tsc":1002000,"donor_vm_id":2,"recipient_vm_id":5,"donor_throughput_pre":1000,"donor_throughput_post":200,"stall_count":0,"donor_throughput_during":[200,180,175,170,172,173,174,175],"cores_transferred":1}
"#;

    /// Enriched event where the donor is intentionally retained at 1/4 cores
    /// during an active LC loan. The old event-local `(N-C)/N = 3/4` estimate
    /// would fail; the allocation-derived retained fraction should pass.
    const THROUGHPUT_ALLOCATION_SCALED_FIXTURE: &str = r#"
{"kind":"harvest_event","schema_version":2,"rdtsc_at_emit":1000,"harvest_id":1,"harvest_start_tsc":1000000,"harvest_end_tsc":1001000,"recovery_point_tsc":1002000,"donor_vm_id":2,"recipient_vm_id":5,"donor_throughput_pre":1000,"donor_throughput_post":300,"stall_count":0,"donor_throughput_during":[280,290,300,310,300,295,305,300],"cores_transferred":1,"donor_retained_fraction":0.25}
"#;

    /// Build a vm_total_cores map: donor vm_id=2 has 8 total cores.
    fn cores_map() -> HashMap<u32, u8> {
        let mut m = HashMap::new();
        m.insert(2u32, 8u8);
        m
    }

    #[test]
    fn throughput_pass_within_bound() {
        let events = parse_harvest_events(THROUGHPUT_PASS_FIXTURE);
        assert_eq!(events.len(), 2);
        let result = evaluate(&events, &cores_map());
        // retained = 7/8 = 0.875; bound = 875; noise = 100; threshold = 775
        // observed mean ≈ 891 → within bound
        assert_eq!(result.harvest_windows_analyzed, 2);
        assert_eq!(result.violation_count, 0);
        assert!(result.bound_pass);
        assert!(result.diagnostic_only);
        assert!(result.pass);
        assert!(!result.total_cores_inferred);
    }

    #[test]
    fn throughput_fail_throughput_collapse() {
        let events = parse_harvest_events(THROUGHPUT_FAIL_FIXTURE);
        assert_eq!(events.len(), 1);
        let result = evaluate(&events, &cores_map());
        // retained = 7/8 = 0.875; bound = 875; noise = 100; threshold = 775
        // observed mean ≈ 177 → violates bound
        assert_eq!(result.violation_count, 1);
        assert!(!result.bound_pass);
        assert!(result.diagnostic_only);
        assert!(result.pass);
    }

    #[test]
    fn throughput_vacuous_no_harvest_events() {
        let result = evaluate(&[], &HashMap::new());
        assert_eq!(result.harvest_windows_analyzed, 0);
        assert!(result.bound_pass);
        assert!(result.diagnostic_only);
        assert!(result.pass);
        assert!(result.note.as_deref() == Some("no harvest events in this run"));
    }

    #[test]
    fn throughput_fallback_inferred_total_cores() {
        // No vm_total_cores entry for donor_vm_id=2 → inferred N = cores_transferred+1 = 2
        let events = parse_harvest_events(THROUGHPUT_PASS_FIXTURE);
        let result = evaluate(&events, &HashMap::new());
        assert!(result.total_cores_inferred, "should flag inferred cores");
    }

    #[test]
    fn throughput_uses_allocation_retained_fraction_when_present() {
        let events = parse_harvest_events(THROUGHPUT_ALLOCATION_SCALED_FIXTURE);
        let result = evaluate(&events, &cores_map());
        assert_eq!(result.violation_count, 0);
        assert!(result.bound_pass);
        assert!(result.pass);
        let within = result.within_bound_fraction.expect("fraction");
        assert_eq!(within, 1.0);
    }
}
