//! Snapshot directory creation + manifest seeding + finalization.
//!
//! Thin wrapper over the `eval-snapshots` crate so the orchestrator
//! has a single entry point for the snapshot plumbing. Beyond creation, it (this
//! module) adds:
//!
//!   * [`finalize`] — flushes the shared telemetry sink, counts records
//!     by `(kind, target)` into `raw/telemetry_summary.txt`, and
//!     rewrites `manifest.json` with the runner-effective
//!     `actuation_mode`, `lc_pattern`, `vm_ids`, and
//!     `telemetry_summary` fields via
//!     [`eval_snapshots::finalize_manifest`].
//!   * [`mark_incomplete`] — writes `raw/INCOMPLETE` as a sentinel when
//!     the runner aborts mid-execution.

use std::collections::BTreeMap;
use std::fs;
use std::io::{BufRead, BufReader};
use std::path::{Path, PathBuf};
use std::sync::Arc;

use eval_snapshots::{
    FinalizeFields, FluxionCoreConfig, VmIdMapping, create_snapshot, finalize_manifest,
};
use hyperflux_common::telemetry::JsonlSink;

use crate::config::{ActuationMode, LcPattern, Scenario};

/// Errors from the snapshot-plumbing surface.
#[derive(Debug)]
pub enum SnapshotError {
    Io(std::io::Error),
    InvalidExperimentConfig(serde_json::Error),
    HostTsc(hyperflux_vmm::HostTscCalibrationError),
}

impl std::fmt::Display for SnapshotError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Io(e) => write!(f, "snapshot i/o error: {}", e),
            Self::InvalidExperimentConfig(e) => write!(f, "invalid experiment config: {}", e),
            Self::HostTsc(e) => write!(f, "host TSC calibration failed: {}", e),
        }
    }
}

impl std::error::Error for SnapshotError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Io(e) => Some(e),
            Self::InvalidExperimentConfig(e) => Some(e),
            Self::HostTsc(e) => Some(e),
        }
    }
}

impl From<std::io::Error> for SnapshotError {
    fn from(e: std::io::Error) -> Self {
        Self::Io(e)
    }
}

/// Paths + shared telemetry sink produced by [`create`]. Consumed by
/// the orchestrator so workload adapters and the Fluxion dataplane all
/// emit through the same `JsonlSink`.
pub struct SnapshotPaths {
    /// Absolute path of the per-run snapshot directory
    /// (e.g. `results/colocation-canonical/20260423T143022Z/`).
    pub root: PathBuf,
    /// Absolute path of `raw/<telemetry.file_name>`.
    pub telemetry_path: PathBuf,
    /// Shared writer feeding `telemetry_path`. Implements both
    /// `HarvestSink` (consumed by `fluxion::testing::FluxionDaemonHandle::
    /// spawn_with_harvest_sink`) and `WorkloadMetricSink` (consumed by
    /// each [`crate::workloads::Workload`] adapter via
    /// [`crate::workloads::WorkloadContext::telemetry_sink`]).
    pub sink: Arc<JsonlSink>,
}

/// Seed a new snapshot directory under the scenario's `snapshot_root`.
///
/// Delegates to `eval_snapshots::create_snapshot` for directory +
/// manifest construction, then opens the shared telemetry sink the
/// orchestrator passes into both the Fluxion dataplane and every
/// workload adapter.
pub fn create(scenario: &Scenario, results_root: &Path) -> Result<SnapshotPaths, SnapshotError> {
    let exp_config =
        serde_json::to_value(scenario).map_err(SnapshotError::InvalidExperimentConfig)?;
    let root = create_snapshot(results_root, &scenario.name, exp_config)?;
    let telemetry_path = root.join("raw").join(&scenario.telemetry.file_name);
    let sink = Arc::new(JsonlSink::open(&telemetry_path).map_err(SnapshotError::Io)?);
    Ok(SnapshotPaths {
        root,
        telemetry_path,
        sink,
    })
}

/// Manifest overrides for a two-host run, whose runner (and therefore the
/// snapshot's creation-time TSC and calibration) is on the client host.
pub struct ServerClockFinalize {
    /// Creation-time `start_tsc` mapped into the server's TSC domain.
    pub start_tsc: u64,
    /// The server's TSC frequency, which every TSC in the snapshot now uses.
    pub tsc_hz: u64,
    pub testbed: serde_json::Value,
}

/// Read the creation-time `start_tsc` from `manifest.json`.
pub fn read_start_tsc(paths: &SnapshotPaths) -> Result<u64, SnapshotError> {
    let bytes = fs::read(paths.root.join("manifest.json"))?;
    let manifest: serde_json::Value =
        serde_json::from_slice(&bytes).map_err(|e| SnapshotError::Io(std::io::Error::other(e)))?;
    manifest["start_tsc"].as_u64().ok_or_else(|| {
        SnapshotError::Io(std::io::Error::other(
            "manifest.json has no integer start_tsc",
        ))
    })
}

/// Finalize a completed scenario run.
///
/// Performs four steps in order:
///
///   1. Flush the shared [`JsonlSink`] so all buffered records reach disk.
///   2. Walk the resulting `telemetry.jsonl` and count records by
///      `(kind, target)`. `target` is absent on `harvest_event` records,
///      so that key collapses to just `"harvest_event"`.
///   3. Write the same counts as a human-readable
///      `raw/telemetry_summary.txt` alongside the NDJSON.
///   4. Rewrite `manifest.json` via
///      [`eval_snapshots::finalize_manifest`] with the runner-effective
///      `actuation_mode`, `lc_pattern`, `vm_ids`, and structured
///      `telemetry_summary` fields.
pub fn finalize(
    paths: &SnapshotPaths,
    actuation_mode: ActuationMode,
    lc_pattern: LcPattern,
    vm_ids: Vec<VmIdMapping>,
    phase_windows: Option<Vec<eval_snapshots::PhaseWindow>>,
    fluxion_core_config: Option<FluxionCoreConfig>,
    server_clock: Option<ServerClockFinalize>,
) -> Result<BTreeMap<String, u64>, SnapshotError> {
    // Step 1: flush the shared sink. Best-effort — the Mutex
    // serialization inside JsonlSink guarantees every completed emit
    // already wrote, but pending buffered bytes drain here.
    paths.sink.flush().map_err(SnapshotError::Io)?;

    // Step 2 + 3: count records + write raw/telemetry_summary.txt.
    let counts = count_records_by_kind_target(&paths.telemetry_path)?;
    write_summary_file(
        &paths.root.join("raw").join("telemetry_summary.txt"),
        &counts,
    )?;

    // Step 4: rewrite manifest.json with runner-effective fields.
    let host_tsc_hz = match &server_clock {
        Some(clock) => clock.tsc_hz,
        None => hyperflux_vmm::calibrated_host_tsc_khz()
            .map_err(SnapshotError::HostTsc)?
            .hz()
            .ok_or(SnapshotError::HostTsc(
                hyperflux_vmm::HostTscCalibrationError::Overflow,
            ))?,
    };
    let (start_tsc, testbed) = match server_clock {
        Some(clock) => (Some(clock.start_tsc), Some(clock.testbed)),
        None => (None, None),
    };
    finalize_manifest(
        &paths.root,
        FinalizeFields {
            actuation_mode: Some(actuation_mode_str(actuation_mode).to_string()),
            lc_pattern: Some(lc_pattern_str(lc_pattern).to_string()),
            vm_ids: Some(vm_ids),
            telemetry_summary: Some(counts.clone()),
            tsc_frequency_hz_if_known: Some(host_tsc_hz),
            phase_windows,
            fluxion_core_config,
            start_tsc,
            testbed,
        },
    )
    .map_err(SnapshotError::Io)?;

    Ok(counts)
}

/// Write an `INCOMPLETE` sentinel file into the snapshot's `raw/`
/// directory. Called by the orchestrator on any failure path after
/// [`create`] has returned but before [`finalize`] completes.
///
/// The sentinel contains a short machine-readable reason so downstream
/// tooling (analysis scripts, human triage) can route accordingly.
pub fn mark_incomplete(root: &Path, reason: &str) -> std::io::Result<()> {
    let raw = root.join("raw");
    // `raw/` is created by `eval_snapshots::create_snapshot`; the
    // create_dir_all here is defence-in-depth for the rare race where
    // finalize is called against a hand-assembled directory.
    fs::create_dir_all(&raw)?;
    fs::write(raw.join("INCOMPLETE"), format!("{reason}\n"))
}

// ── Internal helpers ─────────────────────────────────────────────────

/// Scan `telemetry_path` line-by-line and count JSONL records by
/// `(kind, target)`. Non-JSON lines are counted under
/// `"<malformed>"` and logged to stderr.
///
/// Key convention: `"<kind>:<target>"` for records that have a
/// `target` field, `"<kind>"` otherwise. Matches the structured
/// manifest map + the human-readable summary file.
fn count_records_by_kind_target(
    telemetry_path: &Path,
) -> Result<BTreeMap<String, u64>, SnapshotError> {
    let mut counts: BTreeMap<String, u64> = BTreeMap::new();
    // Non-existent file = zero records. This can happen if a run
    // aborts before any workload adapter emits.
    let file = match fs::File::open(telemetry_path) {
        Ok(f) => f,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(counts),
        Err(e) => return Err(SnapshotError::Io(e)),
    };
    let reader = BufReader::new(file);
    for line in reader.lines() {
        let line = match line {
            Ok(l) => l,
            Err(e) => {
                eprintln!("[scenarios] WARN: skipping unreadable telemetry line: {e}");
                *counts.entry("<unreadable>".into()).or_insert(0) += 1;
                continue;
            }
        };
        if line.trim().is_empty() {
            continue;
        }
        let parsed: serde_json::Value = match serde_json::from_str(&line) {
            Ok(v) => v,
            Err(_) => {
                *counts.entry("<malformed>".into()).or_insert(0) += 1;
                continue;
            }
        };
        let kind = parsed
            .get("kind")
            .and_then(|v| v.as_str())
            .unwrap_or("<unknown>");
        let key = match parsed.get("target").and_then(|v| v.as_str()) {
            Some(t) if !t.is_empty() => format!("{}:{}", kind, t),
            _ => kind.to_string(),
        };
        *counts.entry(key).or_insert(0) += 1;
    }
    Ok(counts)
}

/// Write the human-readable summary file. One line per bucket:
/// `<key> count=<N>`. Stable ordering from the `BTreeMap`.
fn write_summary_file(path: &Path, counts: &BTreeMap<String, u64>) -> Result<(), SnapshotError> {
    let mut body = String::new();
    body.push_str("# telemetry_summary — counts by (kind, target)\n");
    body.push_str("# format: <kind[:target]> count=<n>\n");
    if counts.is_empty() {
        body.push_str("(no records)\n");
    } else {
        for (k, n) in counts {
            body.push_str(&format!("{} count={}\n", k, n));
        }
    }
    fs::write(path, body).map_err(SnapshotError::Io)
}

fn actuation_mode_str(mode: ActuationMode) -> &'static str {
    match mode {
        ActuationMode::Affinity => "affinity",
        ActuationMode::Kflux => "kflux",
    }
}

fn lc_pattern_str(pattern: LcPattern) -> &'static str {
    match pattern {
        LcPattern::A => "a",
        LcPattern::B => "b",
        LcPattern::C => "c",
    }
}

// Re-export the eval-snapshots VmIdMapping type so orchestrator users
// stay inside the scenarios module tree.
pub use eval_snapshots::VmIdMapping as VmIdMappingReexport;

// Also expose a convenient way to build a VmIdMapping. `eval_snapshots`
// defines the struct; we just re-export.
pub fn vm_id_mapping(
    scenario_id: impl Into<String>,
    daemon_vm_id: Option<usize>,
    workload_kind: impl Into<String>,
) -> VmIdMapping {
    VmIdMapping {
        scenario_id: scenario_id.into(),
        daemon_vm_id,
        workload_kind: workload_kind.into(),
    }
}
