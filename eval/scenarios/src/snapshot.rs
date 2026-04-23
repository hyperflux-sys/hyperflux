//! Snapshot directory creation + manifest seeding.
//!
//! Thin wrapper over the `eval-snapshots` crate so the orchestrator
//! has a single entry point for the snapshot plumbing. A later change (telemetry
//! + finalization) will extend this with `finalize_snapshot` once the
//! `FileSink` drain path lands.

use std::path::{Path, PathBuf};

use eval_snapshots::create_snapshot;

use crate::config::Scenario;

/// Errors from the snapshot-plumbing surface.
#[derive(Debug)]
pub enum SnapshotError {
    Io(std::io::Error),
    InvalidExperimentConfig(serde_json::Error),
}

impl std::fmt::Display for SnapshotError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Io(e) => write!(f, "snapshot i/o error: {}", e),
            Self::InvalidExperimentConfig(e) => write!(f, "invalid experiment config: {}", e),
        }
    }
}

impl std::error::Error for SnapshotError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Io(e) => Some(e),
            Self::InvalidExperimentConfig(e) => Some(e),
        }
    }
}

impl From<std::io::Error> for SnapshotError {
    fn from(e: std::io::Error) -> Self {
        Self::Io(e)
    }
}

/// Paths produced by [`create`]. Returned to the orchestrator so
/// workload threads can write into `telemetry.jsonl` directly.
pub struct SnapshotPaths {
    /// Absolute path of the per-run snapshot directory
    /// (e.g. `results/colocation-canonical/20260423T143022Z/`).
    pub root: PathBuf,
    /// Absolute path of `raw/<telemetry.file_name>`. Does not exist
    /// on disk until the first record is flushed.
    pub telemetry_path: PathBuf,
}

/// Seed a new snapshot directory under the scenario's `snapshot_root`.
///
/// Delegates to `eval_snapshots::create_snapshot` for the actual
/// directory + manifest construction, then resolves the telemetry
/// path the workload adapters will write into. The manifest is
/// seeded with the full scenario JSON so downstream consumers
/// (snapshot finalization, the colocation evaluator) can reconstruct the
/// experiment inputs without reading the JSON file again.
pub fn create(
    scenario: &Scenario,
    results_root: &Path,
) -> Result<SnapshotPaths, SnapshotError> {
    let exp_config = serde_json::to_value(scenario).map_err(SnapshotError::InvalidExperimentConfig)?;
    let root = create_snapshot(results_root, &scenario.name, exp_config)?;
    let telemetry_path = root.join("raw").join(&scenario.telemetry.file_name);
    Ok(SnapshotPaths {
        root,
        telemetry_path,
    })
}
