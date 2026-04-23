//! No Stranded Work (Mechanism Guarantee).
//!
//! Counts the total `stall_count` across all harvest events. Under
//! HyperFlux full this must be exactly zero — any non-zero value is a
//! forced-park progressiveness contract violation, not a tuning issue.
//!
//! **Pass criterion:** `stall_count_total == 0` across all events.

use serde::{Deserialize, Serialize};

use crate::evaluator::HarvestEventRecord;

/// Result of the stranded-work sub-evaluation.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct StallResult {
    /// Sum of `stall_count` across all inspected harvest events.
    pub stall_count_total: u64,
    /// Number of harvest events examined.
    pub harvest_events_inspected: usize,
    /// `true` iff `stall_count_total == 0` (includes vacuous pass).
    pub pass: bool,
    /// Human-readable note (e.g. vacuous-pass reason).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub note: Option<String>,
}

/// Evaluate the stranded-work check from a slice of parsed harvest events.
///
/// Empty slice → vacuous pass with `note` set.
pub fn evaluate(events: &[HarvestEventRecord]) -> StallResult {
    if events.is_empty() {
        return StallResult {
            stall_count_total: 0,
            harvest_events_inspected: 0,
            pass: true,
            note: Some("no harvest events in this run".into()),
        };
    }

    let stall_count_total: u64 = events.iter().map(|e| u64::from(e.stall_count)).sum();
    let pass = stall_count_total == 0;
    StallResult {
        stall_count_total,
        harvest_events_inspected: events.len(),
        pass,
        note: if pass {
            None
        } else {
            Some(format!(
                "{} harvest event(s) reported non-zero stall_count; \
                 this is a forced-park progressiveness contract violation",
                events.iter().filter(|e| e.stall_count > 0).count()
            ))
        },
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::evaluator::parse_harvest_events;

    /// Fabricated telemetry: two harvest events, both with stall_count=0.
    const STALL_PASS_FIXTURE: &str = r#"
{"kind":"harvest_event","schema_version":1,"rdtsc_at_emit":1000,"harvest_id":1,"harvest_start_tsc":1000000,"harvest_end_tsc":1001000,"recovery_point_tsc":1001500,"donor_vm_id":2,"recipient_vm_id":5,"donor_throughput_pre":1200,"donor_throughput_post":1050,"stall_count":0,"donor_throughput_during":[1150,1100,1080,1060,1050,1040,1045,1050],"cores_transferred":1}
{"kind":"harvest_event","schema_version":1,"rdtsc_at_emit":2000,"harvest_id":2,"harvest_start_tsc":2000000,"harvest_end_tsc":2001000,"recovery_point_tsc":2001800,"donor_vm_id":2,"recipient_vm_id":5,"donor_throughput_pre":1200,"donor_throughput_post":1100,"stall_count":0,"donor_throughput_during":[1150,1120,1110,1100,1095,1090,1100,1110],"cores_transferred":1}
{"kind":"workload_metric","schema_version":1,"rdtsc_at_emit":0,"target":"lc_a","query_id":1,"rtt_ns":5000,"submit_tsc":999,"exec_start_tsc":100,"exec_end_tsc":200,"reply_tsc":210}
"#;

    /// Fabricated telemetry: one harvest event with stall_count=3 (contract violation).
    const STALL_FAIL_FIXTURE: &str = r#"
{"kind":"harvest_event","schema_version":1,"rdtsc_at_emit":1000,"harvest_id":1,"harvest_start_tsc":1000000,"harvest_end_tsc":1001000,"recovery_point_tsc":18446744073709551615,"donor_vm_id":2,"recipient_vm_id":5,"donor_throughput_pre":1200,"donor_throughput_post":800,"stall_count":3,"donor_throughput_during":[1000,950,900,880,850,840,830,820],"cores_transferred":1}
"#;

    #[test]
    fn stall_pass_zero_stall_counts() {
        let events = parse_harvest_events(STALL_PASS_FIXTURE);
        assert_eq!(events.len(), 2, "expected 2 harvest events");
        let result = evaluate(&events);
        assert_eq!(result.stall_count_total, 0);
        assert_eq!(result.harvest_events_inspected, 2);
        assert!(result.pass);
        assert!(result.note.is_none(), "no note expected on clean pass");
    }

    #[test]
    fn stall_fail_nonzero_stall_count() {
        let events = parse_harvest_events(STALL_FAIL_FIXTURE);
        assert_eq!(events.len(), 1);
        let result = evaluate(&events);
        assert_eq!(result.stall_count_total, 3);
        assert!(!result.pass);
        assert!(result.note.is_some());
    }

    #[test]
    fn stall_vacuous_pass_no_harvest_events() {
        let result = evaluate(&[]);
        assert_eq!(result.stall_count_total, 0);
        assert_eq!(result.harvest_events_inspected, 0);
        assert!(result.pass);
        assert!(result.note.as_deref() == Some("no harvest events in this run"));
    }
}
