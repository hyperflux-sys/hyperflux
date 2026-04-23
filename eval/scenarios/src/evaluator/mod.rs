//! Colocation gate evaluator — computes the four donor-harm checks from a snapshot directory.
//!
//! # TSC-domain safety
//!
//! The snapshot telemetry mixes two TSC domains that MUST NOT be subtracted
//! across:
//!
//! | Record kind         | Field(s)                                         | Domain           |
//! |---------------------|--------------------------------------------------|------------------|
//! | `harvest_event`     | `harvest_start_tsc`, `harvest_end_tsc`, `recovery_point_tsc`, `rdtsc_at_emit` | **Host TSC** (Fluxion dataplane rdtscp) |
//! | `workload_metric`   | `submit_tsc` (Pattern A only)                    | **Host TSC** (driver-side rdtscp at submission) |
//! | `workload_metric`   | `exec_start_tsc`, `exec_end_tsc`, `reply_tsc`    | **Guest TSC** (echoed from guest) |
//! | `workload_metric`   | `rtt_ns`                                         | Host wall-clock nanoseconds (safe for latency) |
//!
//! **Rules enforced here:**
//! - Recovery uses `recovery_point_tsc - harvest_end_tsc`: both host-domain, same record → **safe**.
//! - `rtt_ns` is used for workload end-to-end latency analysis → **safe**.
//! - `exec_end_tsc - exec_start_tsc` may be used for within-guest compute phase analysis
//!   (both guest-domain within one record) → **safe**.
//! - `submit_tsc` (host) MUST NOT be subtracted from `exec_start_tsc` (guest) → **forbidden**.
//! - Pattern B workload_metric records: all TSC fields are guest-domain; never mix with
//!   host-domain fields from other records.
//!
//! # Structure
//!
//! Sub-modules:
//! - [`stall`] — no stranded work (mechanism guarantee; pass = total stall_count == 0)
//! - [`throughput`] — throughput lower-bound during harvest (policy bound; pass ≥ 95 %)
//! - [`recovery`] — bounded recovery time (p99 ≤ 1 ms; zero non-recovery events)
//! - [`attribution`] — per-harvest measurability (100 % attribution coverage)

pub mod stall;
pub mod throughput;
pub mod recovery;
pub mod attribution;

use std::collections::HashMap;
use std::fs;
use std::io::{BufRead, BufReader};
use std::path::{Path, PathBuf};

use serde::{Deserialize, Serialize};
use serde_json::Value;

pub use stall::StallResult;
pub use throughput::ThroughputResult;
pub use recovery::RecoveryResult;
pub use attribution::AttributionResult;

/// Sentinel for `recovery_point_tsc`: donor had not recovered at emit time.
/// Matches `hyperflux_common::telemetry::HARVEST_RECOVERY_PENDING`.
pub const HARVEST_RECOVERY_PENDING: u64 = u64::MAX;

// ---------------------------------------------------------------------------
// Parsed record types
// ---------------------------------------------------------------------------

/// Parsed `harvest_event` record from telemetry.jsonl.
///
/// Field names match the JSON keys verbatim (see `docs/reference/telemetry-format.md §3.1`).
#[derive(Debug, Clone)]
pub struct HarvestEventRecord {
    pub harvest_id: u64,
    pub harvest_start_tsc: u64,
    pub harvest_end_tsc: u64,
    /// `HARVEST_RECOVERY_PENDING` (u64::MAX) if not yet recovered at emit.
    pub recovery_point_tsc: u64,
    /// `u32::MAX` = stranded-wake event with no donor.
    pub donor_vm_id: u32,
    pub recipient_vm_id: u32,
    /// Pre-harvest donor throughput baseline.
    pub donor_throughput_pre: u32,
    /// Post-harvest donor throughput sample.
    pub donor_throughput_post: u32,
    /// Stranded uThread count. Mechanism-guaranteed 0 under HyperFlux full.
    pub stall_count: u32,
    /// 8 in-window throughput samples at ~125 µs cadence.
    pub donor_throughput_during: Vec<u32>,
    /// Cores transferred; 0 = failure / diagnostic event.
    pub cores_transferred: u8,
}

/// Snapshot context derived from `manifest.json`.
#[derive(Debug, Default)]
pub struct SnapshotContext {
    /// Host TSC frequency in Hz (from `host_topology.tsc_frequency_hz_if_known`).
    pub tsc_freq_hz: Option<u64>,
    /// Maps daemon `vm_id` → `vcpus_max` (for the retained-cores calculation).
    pub vm_total_cores: HashMap<u32, u8>,
}

// ---------------------------------------------------------------------------
// Output types
// ---------------------------------------------------------------------------

/// Full colocation gate evaluation result for a single snapshot.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ColocationResult {
    /// Absolute path of the evaluated snapshot directory.
    pub snapshot_dir: String,
    /// Overall gate verdict: `"pass"` or `"fail"`.
    pub colocation_verdict: String,
    /// Total harvest events found in telemetry.jsonl.
    pub harvest_events_total: usize,
    pub stall: StallResult,
    pub throughput: ThroughputResult,
    pub recovery: RecoveryResult,
    pub attribution: AttributionResult,
}

/// Aggregate colocation gate result across multiple snapshot directories.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ColocationAggregateResult {
    /// Overall aggregate verdict.
    pub colocation_aggregate_verdict: String,
    /// Number of snapshot directories evaluated.
    pub snapshot_count: usize,
    /// Total harvest events across all snapshots.
    pub harvest_events_total: usize,
    /// Per-snapshot results.
    pub runs: Vec<ColocationResult>,
    /// Reason for aggregate failure (if any).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub fail_reason: Option<String>,
}

// ---------------------------------------------------------------------------
// Evaluation entry points
// ---------------------------------------------------------------------------

/// Evaluate a single snapshot directory.
///
/// Reads `manifest.json` (optional; used for TSC freq + vm core counts),
/// reads `raw/telemetry.jsonl`, computes the four checks, returns a [`ColocationResult`].
/// Also writes `derived/colocation_result.json` into the snapshot directory.
pub fn evaluate_snapshot(snapshot_dir: &Path, tsc_freq_override: Option<u64>) -> ColocationResult {
    let ctx = load_snapshot_context(snapshot_dir, tsc_freq_override);
    let events = load_harvest_events(snapshot_dir);

    let tsc_freq = ctx.tsc_freq_hz.or_else(recovery::tsc_freq_from_proc_cpuinfo);

    let stall = stall::evaluate(&events);
    let throughput = throughput::evaluate(&events, &ctx.vm_total_cores);
    let recovery = recovery::evaluate(&events, tsc_freq);
    let attribution = attribution::evaluate(&events);

    let colocation_verdict = if stall.pass && throughput.pass && recovery.pass && attribution.pass {
        "pass".into()
    } else {
        "fail".into()
    };

    ColocationResult {
        snapshot_dir: snapshot_dir.display().to_string(),
        colocation_verdict,
        harvest_events_total: events.len(),
        stall,
        throughput,
        recovery,
        attribution,
    }
}

/// Evaluate multiple snapshot directories and produce an aggregate result.
///
/// Aggregate-level pass rule:
/// - Individual snapshot pass/fail per the standard four-check criteria.
/// - If **all** snapshots had zero harvest events → aggregate verdict is `fail`
///   with reason `"no harvest events across N runs — policy did not trigger"`.
/// - Otherwise, aggregate is `pass` iff every individual snapshot passed.
pub fn evaluate_aggregate(
    snapshot_dirs: &[PathBuf],
    tsc_freq_override: Option<u64>,
) -> ColocationAggregateResult {
    let runs: Vec<ColocationResult> = snapshot_dirs
        .iter()
        .map(|d| evaluate_snapshot(d, tsc_freq_override))
        .collect();

    let snapshot_count = runs.len();
    let harvest_events_total: usize = runs.iter().map(|r| r.harvest_events_total).sum();

    // Aggregate pass logic.
    let fail_reason = if harvest_events_total == 0 {
        Some(format!(
            "no harvest events across {} run(s) — policy did not trigger",
            snapshot_count
        ))
    } else {
        let failed: Vec<&str> = runs
            .iter()
            .filter(|r| r.colocation_verdict == "fail")
            .map(|r| r.snapshot_dir.as_str())
            .collect();
        if failed.is_empty() {
            None
        } else {
            Some(format!("{} snapshot(s) failed: {}", failed.len(), failed.join(", ")))
        }
    };

    let colocation_aggregate_verdict = if fail_reason.is_some() { "fail" } else { "pass" }.into();

    ColocationAggregateResult {
        colocation_aggregate_verdict,
        snapshot_count,
        harvest_events_total,
        runs,
        fail_reason,
    }
}

// ---------------------------------------------------------------------------
// Snapshot I/O helpers
// ---------------------------------------------------------------------------

/// Load the snapshot context from `manifest.json` (best-effort; returns default on error).
fn load_snapshot_context(snapshot_dir: &Path, tsc_freq_override: Option<u64>) -> SnapshotContext {
    let manifest_path = snapshot_dir.join("manifest.json");
    let mut ctx = SnapshotContext {
        tsc_freq_hz: tsc_freq_override,
        ..Default::default()
    };

    let text = match fs::read_to_string(&manifest_path) {
        Ok(t) => t,
        Err(e) => {
            eprintln!(
                "[colocation-evaluate] WARN: cannot read manifest.json ({}): {}",
                manifest_path.display(),
                e
            );
            return ctx;
        }
    };

    let manifest: Value = match serde_json::from_str(&text) {
        Ok(v) => v,
        Err(e) => {
            eprintln!("[colocation-evaluate] WARN: manifest.json parse error: {}", e);
            return ctx;
        }
    };

    // TSC frequency (only if not overridden by CLI).
    if tsc_freq_override.is_none() {
        if let Some(freq) = manifest
            .pointer("/host_topology/tsc_frequency_hz_if_known")
            .and_then(|v| v.as_u64())
        {
            ctx.tsc_freq_hz = Some(freq);
        }
    }

    // Build vm_total_cores: daemon_vm_id → vcpus_max.
    // Path: manifest.vm_ids[].daemon_vm_id → manifest.experiment_config.vms[id=scenario_id].vcpus_max
    let vm_ids_arr = manifest
        .get("vm_ids")
        .and_then(|v| v.as_array())
        .cloned()
        .unwrap_or_default();

    let vms_arr = manifest
        .pointer("/experiment_config/vms")
        .and_then(|v| v.as_array())
        .cloned()
        .unwrap_or_default();

    // Build scenario_id → vcpus_max index from vms array.
    let mut scenario_cores: HashMap<String, u8> = HashMap::new();
    for vm in &vms_arr {
        if let (Some(id), Some(vcpus)) = (
            vm.get("id").and_then(|v| v.as_str()),
            vm.get("vcpus_max").and_then(|v| v.as_u64()),
        ) {
            scenario_cores.insert(id.to_string(), vcpus.min(u8::MAX as u64) as u8);
        }
    }

    for entry in &vm_ids_arr {
        if let (Some(daemon_id), Some(scenario_id)) = (
            entry.get("daemon_vm_id").and_then(|v| v.as_u64()),
            entry.get("scenario_id").and_then(|v| v.as_str()),
        ) {
            if let Some(&cores) = scenario_cores.get(scenario_id) {
                ctx.vm_total_cores.insert(daemon_id as u32, cores);
            }
        }
    }

    ctx
}

/// Read and parse all `harvest_event` records from the snapshot's telemetry file.
///
/// Checks `raw/telemetry.jsonl` first (actual implementation path), then falls
/// back to `telemetry.jsonl` at the snapshot root (format-doc canonical path).
fn load_harvest_events(snapshot_dir: &Path) -> Vec<HarvestEventRecord> {
    // Actual implementation writes to raw/telemetry.jsonl (snapshot.rs).
    let raw_path = snapshot_dir.join("raw").join("telemetry.jsonl");
    let root_path = snapshot_dir.join("telemetry.jsonl");

    let path = if raw_path.exists() {
        raw_path
    } else if root_path.exists() {
        root_path
    } else {
        eprintln!(
            "[colocation-evaluate] WARN: no telemetry.jsonl found under {}",
            snapshot_dir.display()
        );
        return vec![];
    };

    let file = match fs::File::open(&path) {
        Ok(f) => f,
        Err(e) => {
            eprintln!("[colocation-evaluate] ERROR: cannot open {}: {}", path.display(), e);
            return vec![];
        }
    };

    let mut events = Vec::new();
    let reader = BufReader::new(file);
    for (line_no, line) in reader.lines().enumerate() {
        let line = match line {
            Ok(l) => l,
            Err(e) => {
                eprintln!("[colocation-evaluate] WARN: unreadable line {}: {}", line_no + 1, e);
                continue;
            }
        };
        let trimmed = line.trim();
        if trimmed.is_empty() {
            continue;
        }
        let v: Value = match serde_json::from_str(trimmed) {
            Ok(v) => v,
            Err(e) => {
                eprintln!(
                    "[colocation-evaluate] WARN: line {} JSON parse error: {}",
                    line_no + 1,
                    e
                );
                continue;
            }
        };
        if v.get("kind").and_then(|k| k.as_str()) != Some("harvest_event") {
            continue;
        }
        if let Some(ev) = parse_harvest_event_value(&v) {
            events.push(ev);
        } else {
            eprintln!(
                "[colocation-evaluate] WARN: line {}: harvest_event missing required fields",
                line_no + 1
            );
        }
    }

    events
}

/// Parse a single `harvest_event` JSON value into a [`HarvestEventRecord`].
/// Returns `None` if any required field is absent.
fn parse_harvest_event_value(v: &Value) -> Option<HarvestEventRecord> {
    Some(HarvestEventRecord {
        harvest_id: v.get("harvest_id")?.as_u64()?,
        harvest_start_tsc: v.get("harvest_start_tsc")?.as_u64()?,
        harvest_end_tsc: v.get("harvest_end_tsc")?.as_u64()?,
        recovery_point_tsc: v.get("recovery_point_tsc")?.as_u64()?,
        donor_vm_id: v.get("donor_vm_id")?.as_u64()? as u32,
        recipient_vm_id: v.get("recipient_vm_id")?.as_u64()? as u32,
        donor_throughput_pre: v.get("donor_throughput_pre")?.as_u64()? as u32,
        donor_throughput_post: v.get("donor_throughput_post")?.as_u64()? as u32,
        stall_count: v.get("stall_count")?.as_u64()? as u32,
        donor_throughput_during: v
            .get("donor_throughput_during")?
            .as_array()?
            .iter()
            .filter_map(|s| s.as_u64().map(|n| n as u32))
            .collect(),
        cores_transferred: v.get("cores_transferred")?.as_u64()? as u8,
    })
}

// ---------------------------------------------------------------------------
// Output helper
// ---------------------------------------------------------------------------

/// Write `derived/colocation_result.json` into the snapshot directory.
pub fn write_colocation_result(snapshot_dir: &Path, result: &ColocationResult) -> std::io::Result<()> {
    let derived = snapshot_dir.join("derived");
    fs::create_dir_all(&derived)?;
    let json = serde_json::to_string_pretty(result).expect("ColocationResult serialization failed");
    fs::write(derived.join("colocation_result.json"), json + "\n")
}

/// Write `derived/colocation_aggregate_result.json` for an aggregate run.
pub fn write_colocation_aggregate_result(
    output_dir: &Path,
    result: &ColocationAggregateResult,
) -> std::io::Result<()> {
    fs::create_dir_all(output_dir)?;
    let json =
        serde_json::to_string_pretty(result).expect("ColocationAggregateResult serialization failed");
    fs::write(output_dir.join("colocation_aggregate_result.json"), json + "\n")
}

// ---------------------------------------------------------------------------
// Test helpers (pub(crate) so G sub-modules can use them)
// ---------------------------------------------------------------------------

/// Parse harvest events from a `&str` fixture (newline-delimited JSONL).
/// Used only in tests; skips non-harvest_event lines silently.
#[cfg(test)]
pub fn parse_harvest_events(fixture: &str) -> Vec<HarvestEventRecord> {
    let mut events = Vec::new();
    for line in fixture.lines() {
        let trimmed = line.trim();
        if trimmed.is_empty() {
            continue;
        }
        let v: Value = match serde_json::from_str(trimmed) {
            Ok(v) => v,
            Err(_) => continue,
        };
        if v.get("kind").and_then(|k| k.as_str()) != Some("harvest_event") {
            continue;
        }
        if let Some(ev) = parse_harvest_event_value(&v) {
            events.push(ev);
        }
    }
    events
}

// ---------------------------------------------------------------------------
// Evaluator-level integration tests
// ---------------------------------------------------------------------------

#[cfg(test)]
mod tests {
    use super::*;

    /// Fabricated snapshot with zero harvest events (LC-only run).
    /// Expect: all G-metrics vacuous pass; colocation_verdict = "pass".
    const NO_HARVEST_JSONL: &str = r#"
{"kind":"workload_metric","schema_version":1,"rdtsc_at_emit":0,"target":"lc_a","query_id":1,"rtt_ns":5000,"submit_tsc":999,"exec_start_tsc":100,"exec_end_tsc":200,"reply_tsc":210}
{"kind":"workload_metric","schema_version":1,"rdtsc_at_emit":0,"target":"lc_a","query_id":2,"rtt_ns":4800,"submit_tsc":1099,"exec_start_tsc":200,"exec_end_tsc":300,"reply_tsc":310}
"#;

    /// Fabricated snapshot with real harvest events — all G-metrics should pass.
    const WITH_HARVEST_JSONL: &str = r#"
{"kind":"harvest_event","schema_version":1,"rdtsc_at_emit":1000,"harvest_id":1,"harvest_start_tsc":1000000,"harvest_end_tsc":1001000,"recovery_point_tsc":1001500,"donor_vm_id":2,"recipient_vm_id":5,"donor_throughput_pre":1200,"donor_throughput_post":1050,"stall_count":0,"donor_throughput_during":[1100,1090,1080,1075,1070,1072,1078,1085],"cores_transferred":1}
{"kind":"workload_metric","schema_version":1,"rdtsc_at_emit":0,"target":"lc_a","query_id":1,"rtt_ns":5000,"submit_tsc":999,"exec_start_tsc":100,"exec_end_tsc":200,"reply_tsc":210}
"#;

    fn write_fixture(dir: &Path, jsonl: &str) {
        let raw = dir.join("raw");
        fs::create_dir_all(&raw).unwrap();
        fs::write(raw.join("telemetry.jsonl"), jsonl).unwrap();
    }

    #[test]
    fn evaluate_snapshot_no_harvest_vacuous_pass() {
        let tmp = std::env::temp_dir().join(format!("colocation-test-no-harvest-{}", std::process::id()));
        write_fixture(&tmp, NO_HARVEST_JSONL);

        let result = evaluate_snapshot(&tmp, None);
        assert_eq!(result.harvest_events_total, 0);
        assert_eq!(result.colocation_verdict, "pass", "vacuous pass expected");
        assert!(result.stall.pass && result.throughput.pass && result.recovery.pass && result.attribution.pass);

        fs::remove_dir_all(&tmp).ok();
    }

    #[test]
    fn evaluate_snapshot_with_harvest_pass() {
        let tmp = std::env::temp_dir().join(format!("colocation-test-harvest-{}", std::process::id()));
        // write a minimal manifest with tsc_freq
        let manifest = serde_json::json!({
            "schema_version": 1,
            "host_topology": { "tsc_frequency_hz_if_known": 3_000_000_000u64 },
            "vm_ids": [{ "scenario_id": "be", "daemon_vm_id": 2, "workload_kind": "tpch" }],
            "experiment_config": { "vms": [{ "id": "be", "vcpus_max": 8 }] }
        });
        fs::create_dir_all(&tmp).unwrap();
        fs::write(
            tmp.join("manifest.json"),
            serde_json::to_string_pretty(&manifest).unwrap(),
        )
        .unwrap();
        write_fixture(&tmp, WITH_HARVEST_JSONL);

        let result = evaluate_snapshot(&tmp, None);
        assert_eq!(result.harvest_events_total, 1);
        assert_eq!(result.colocation_verdict, "pass");

        fs::remove_dir_all(&tmp).ok();
    }

    #[test]
    fn evaluate_aggregate_all_vacuous_is_fail() {
        // Two snapshots, both with zero harvest events → aggregate fail.
        let base = std::env::temp_dir().join(format!("colocation-agg-{}", std::process::id()));

        let dirs: Vec<PathBuf> = (0..2)
            .map(|i| {
                let d = base.join(format!("snap{}", i));
                write_fixture(&d, NO_HARVEST_JSONL);
                d
            })
            .collect();

        let agg = evaluate_aggregate(&dirs, None);
        assert_eq!(agg.harvest_events_total, 0);
        assert_eq!(agg.colocation_aggregate_verdict, "fail");
        assert!(agg.fail_reason.is_some());

        fs::remove_dir_all(&base).ok();
    }
}
