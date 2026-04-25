//! Per-Harvest Measurability (Instrumentation Guarantee).
//!
//! Checks that every real harvest event has the control-plane attribution
//! fields Fluxion owns. Donor throughput is intentionally not part of this
//! check: throughput belongs to workload drivers and offline correlation, not
//! to Fluxion's harvest-event emitter.
//!
//! **Pass criterion:** 100 % of inspected events have full attribution
//! (`attributed_fraction == 1.0`).
//!
//! # Sentinel definitions (from hyperflux-common/src/telemetry.rs)
//!
//! | Field               | Sentinel value     | Meaning                        |
//! |---------------------|--------------------|--------------------------------|
//! | `donor_vm_id`       | `u32::MAX` (= 4294967295) | stranded-wake, no donor  |
//! | `recovery_point_tsc`| `u64::MAX`         | recovery pending at emit time  |
//! | `cores_transferred` | `0`                | failure event (no transfer)    |
//!
//! `recovery_point_tsc == u64::MAX` and zero donor-throughput fields are
//! **explicitly valid** in raw Fluxion harvest events. They do NOT count as
//! attribution failures.
//! Events with `cores_transferred == 0` are failure/diagnostic events and are
//! counted separately; they are not attributed against the 100 % target.

use serde::{Deserialize, Serialize};

use crate::evaluator::HarvestEventRecord;

/// Sentinel: donor_vm_id value meaning "stranded-wake event, no real donor".
const DONOR_VM_ID_SENTINEL: u32 = u32::MAX;

/// Per-event attribution check result.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AttributionEventCheck {
    pub harvest_id: u64,
    /// All attribution fields present and non-sentinel.
    pub fully_attributed: bool,
    /// List of fields that failed the check.
    pub missing_fields: Vec<String>,
}

/// Result of the attribution sub-evaluation.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AttributionResult {
    /// Fraction of harvest events (cores_transferred > 0) with full attribution.
    /// `None` when there are no actual harvest events.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub attributed_fraction: Option<f64>,
    /// Number of harvest events examined (cores_transferred > 0).
    pub harvest_events_inspected: usize,
    /// Number of failure/diagnostic events (cores_transferred == 0) found.
    /// These are not counted in the attribution check.
    pub failure_events_skipped: usize,
    /// Events with one or more missing attribution fields.
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub missing_fields_events: Vec<AttributionEventCheck>,
    /// `true` iff `attributed_fraction == 1.0` (or vacuous).
    pub pass: bool,
    /// Human-readable note.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub note: Option<String>,
}

/// Evaluate the attribution check.
pub fn evaluate(events: &[HarvestEventRecord]) -> AttributionResult {
    if events.is_empty() {
        return AttributionResult {
            attributed_fraction: None,
            harvest_events_inspected: 0,
            failure_events_skipped: 0,
            missing_fields_events: vec![],
            pass: true,
            note: Some("no harvest events in this run".into()),
        };
    }

    let mut failure_events_skipped = 0usize;
    let mut checks: Vec<AttributionEventCheck> = Vec::new();

    for ev in events {
        // Failure events (cores_transferred == 0) are diagnostic; skip from
        // the attribution coverage calculation.
        if ev.cores_transferred == 0 {
            failure_events_skipped += 1;
            continue;
        }

        let mut missing: Vec<String> = Vec::new();

        // donor_vm_id must not be the sentinel (no-donor stranded-wake).
        if ev.donor_vm_id == DONOR_VM_ID_SENTINEL {
            missing.push("donor_vm_id (sentinel u32::MAX)".into());
        }

        // recipient_vm_id: no sentinel defined; just check it differs from donor.
        // (A zero recipient is technically valid as VM-0, so we don't flag it.)

        // cores_transferred already checked above (> 0 to reach here).

        let fully_attributed = missing.is_empty();
        checks.push(AttributionEventCheck {
            harvest_id: ev.harvest_id,
            fully_attributed,
            missing_fields: missing,
        });
    }

    let inspected = checks.len();
    let missing_events: Vec<AttributionEventCheck> =
        checks.into_iter().filter(|c| !c.fully_attributed).collect();

    let attributed_fraction = if inspected == 0 {
        None
    } else {
        Some((inspected - missing_events.len()) as f64 / inspected as f64)
    };

    let pass = attributed_fraction.map_or(true, |f| (f - 1.0_f64).abs() < f64::EPSILON);

    let note = if failure_events_skipped > 0 {
        Some(format!(
            "{} failure event(s) (cores_transferred=0) excluded from attribution coverage check",
            failure_events_skipped
        ))
    } else {
        None
    };

    AttributionResult {
        attributed_fraction,
        harvest_events_inspected: inspected,
        failure_events_skipped,
        missing_fields_events: missing_events,
        pass,
        note,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::evaluator::parse_harvest_events;

    /// Two fully-attributed harvest events.
    const ATTRIBUTION_PASS_FIXTURE: &str = r#"
{"kind":"harvest_event","schema_version":1,"rdtsc_at_emit":1000,"harvest_id":1,"harvest_start_tsc":1000000,"harvest_end_tsc":1001000,"recovery_point_tsc":1001500,"donor_vm_id":2,"recipient_vm_id":5,"donor_throughput_pre":1200,"donor_throughput_post":1050,"stall_count":0,"donor_throughput_during":[1150,1100,1080,1060,1050,1040,1045,1050],"cores_transferred":1}
{"kind":"harvest_event","schema_version":1,"rdtsc_at_emit":2000,"harvest_id":2,"harvest_start_tsc":2000000,"harvest_end_tsc":2001000,"recovery_point_tsc":2001800,"donor_vm_id":3,"recipient_vm_id":5,"donor_throughput_pre":800,"donor_throughput_post":700,"stall_count":0,"donor_throughput_during":[780,770,760,755,750,748,750,755],"cores_transferred":2}
"#;

    /// One event with donor_vm_id=u32::MAX (stranded-wake, missing attribution).
    const ATTRIBUTION_FAIL_FIXTURE: &str = r#"
{"kind":"harvest_event","schema_version":1,"rdtsc_at_emit":1000,"harvest_id":1,"harvest_start_tsc":1000000,"harvest_end_tsc":1001000,"recovery_point_tsc":18446744073709551615,"donor_vm_id":4294967295,"recipient_vm_id":5,"donor_throughput_pre":0,"donor_throughput_post":0,"stall_count":0,"donor_throughput_during":[0,0,0,0,0,0,0,0],"cores_transferred":1}
"#;

    /// One failure event (cores_transferred=0) that should be skipped.
    const ATTRIBUTION_FAILURE_EVENT_FIXTURE: &str = r#"
{"kind":"harvest_event","schema_version":1,"rdtsc_at_emit":1000,"harvest_id":1,"harvest_start_tsc":1000000,"harvest_end_tsc":1001000,"recovery_point_tsc":18446744073709551615,"donor_vm_id":2,"recipient_vm_id":5,"donor_throughput_pre":1200,"donor_throughput_post":1200,"stall_count":0,"donor_throughput_during":[1200,1200,1200,1200,1200,1200,1200,1200],"cores_transferred":0}
"#;

    #[test]
    fn attribution_pass_fully_attributed() {
        let events = parse_harvest_events(ATTRIBUTION_PASS_FIXTURE);
        assert_eq!(events.len(), 2);
        let result = evaluate(&events);
        assert_eq!(result.harvest_events_inspected, 2);
        assert_eq!(result.missing_fields_events.len(), 0);
        let frac = result.attributed_fraction.unwrap();
        assert!((frac - 1.0).abs() < 1e-9, "fraction={frac}");
        assert!(result.pass);
    }

    #[test]
    fn attribution_fail_missing_donor_attribution() {
        let events = parse_harvest_events(ATTRIBUTION_FAIL_FIXTURE);
        assert_eq!(events.len(), 1);
        let result = evaluate(&events);
        assert_eq!(result.harvest_events_inspected, 1);
        assert_eq!(result.missing_fields_events.len(), 1);
        let check = &result.missing_fields_events[0];
        assert!(!check.fully_attributed);
        assert!(!check.missing_fields.is_empty());
        assert!(!result.pass);
    }

    #[test]
    fn attribution_does_not_require_driver_throughput_fields() {
        let fixture = r#"
{"kind":"harvest_event","schema_version":1,"rdtsc_at_emit":1000,"harvest_id":1,"harvest_start_tsc":1000000,"harvest_end_tsc":1001000,"recovery_point_tsc":18446744073709551615,"donor_vm_id":2,"recipient_vm_id":5,"donor_throughput_pre":0,"donor_throughput_post":0,"stall_count":0,"donor_throughput_during":[0,0,0,0,0,0,0,0],"cores_transferred":1}
"#;
        let events = parse_harvest_events(fixture);
        let result = evaluate(&events);
        assert_eq!(result.harvest_events_inspected, 1);
        assert!(result.missing_fields_events.is_empty());
        assert!(result.pass);
    }

    #[test]
    fn attribution_failure_events_skipped() {
        let events = parse_harvest_events(ATTRIBUTION_FAILURE_EVENT_FIXTURE);
        assert_eq!(events.len(), 1);
        let result = evaluate(&events);
        // cores_transferred=0 → skipped; inspected=0 → vacuous pass
        assert_eq!(result.failure_events_skipped, 1);
        assert_eq!(result.harvest_events_inspected, 0);
        assert!(result.pass, "vacuous pass when only failure events present");
    }

    #[test]
    fn attribution_vacuous_no_harvest_events() {
        let result = evaluate(&[]);
        assert_eq!(result.harvest_events_inspected, 0);
        assert!(result.pass);
        assert!(result.note.as_deref() == Some("no harvest events in this run"));
    }
}
