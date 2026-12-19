//! Snapshot harness for Hyperflux experiment runs.
//!
//! Given an experiment name and an opaque experiment-config JSON blob, this
//! crate creates a per-run directory with the canonical layout:
//!
//! ```text
//! results/<exp-name>/<YYYYMMDDTHHMMSSZ>/
//!   manifest.json    -- run metadata (commit hash, kernel, host topology, config)
//!   raw/             -- empty; reserved for per-run raw artifacts (VM serial logs, etc.)
//!                       NOTE: telemetry.jsonl lives at the date-dir ROOT, NOT under raw/
//!                       per docs/reference/telemetry-format.md section 1
//!   derived/         -- empty; populated by analysis scripts
//!   figures/         -- empty; populated by figure-generation scripts
//! ```
//!
//! The crate is a standalone package (not a member of the hyperflux/
//! workspace) so that eval-tooling dependencies (clap, serde_json) stay out
//! of the shipping kernel surface.
//!
//! Schema version is pinned to match `docs/reference/telemetry-format.md`.

use serde::{Deserialize, Serialize};
use std::fs;
use std::io;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::time::{SystemTime, UNIX_EPOCH};

/// Schema version written into manifest.json. Must match the
/// TELEMETRY_SCHEMA_VERSION pinned in hyperflux-common/src/telemetry.rs and
/// the value declared in docs/reference/telemetry-format.md §2.
pub const SCHEMA_VERSION: u32 = 1;

/// Version of this snapshot tool itself. Bumped when the manifest schema
/// changes or when the directory-layout convention evolves.
pub const SNAPSHOT_TOOL_VERSION: &str = "0.1.0";

/// Host-topology snapshot. Captured once per run at manifest write time.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct HostTopology {
    pub cpu_count: usize,
    pub numa_nodes: usize,
    pub cpu_model: String,
    pub tsc_frequency_hz_if_known: Option<u64>,
}

/// Full manifest written to <snapshot-dir>/manifest.json.
///
/// The final fields (after `snapshot_tool_version`) are populated
/// by [`finalize_manifest`] at the end of a scenario run. They are
/// `Option` + `serde(skip_serializing_if = "Option::is_none")` so a
/// freshly-seeded manifest with no runner-finalize pass still round-trips
/// and existing `manifest.json` files on disk remain readable by newer
/// `eval-snapshots` builds.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Manifest {
    pub schema_version: u32,
    pub commit_hash: String,
    pub dirty_tree_flag: bool,
    pub branch: String,
    pub kernel_version: String,
    pub kflux_version: String,
    pub host_topology: HostTopology,
    pub experiment_config: serde_json::Value,
    pub start_timestamp_iso8601: String,
    pub start_tsc: u64,
    pub snapshot_tool_version: String,
    /// Runner-effective actuation mode (`"affinity"` | `"kflux"`), if
    /// finalized. Distinct from any value inside `experiment_config`
    /// because CLI flags (`--actuation`) override the scenario JSON.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub actuation_mode: Option<String>,
    /// Runner-effective LC pattern (`"a"` | `"b"`), if finalized.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub lc_pattern: Option<String>,
    /// Observed post-boot mapping from scenario VM id to the runtime
    /// vm id assigned by the Fluxion daemon. Slots whose workload
    /// adapter opted out of daemon boot (TPC-H Mode B, noop) get
    /// `daemon_vm_id = null`. Populated by [`finalize_manifest`].
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub vm_ids: Option<Vec<VmIdMapping>>,
    /// Wall-clock end timestamp of the run (UTC, ISO-8601).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub end_timestamp_iso8601: Option<String>,
    /// Aggregate counts of telemetry records, keyed by
    /// `"<kind>:<target>"` (e.g. `"workload_metric:lc_a"`,
    /// `"harvest_event"`). Duplicates the `raw/telemetry_summary.txt`
    /// file in structured form for offline analysis.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub telemetry_summary: Option<std::collections::BTreeMap<String, u64>>,
    /// Runner-effective phase windows in host-TSC time. Warmup phases are
    /// retained here and in raw artifacts, while evaluators use `measured`
    /// to choose headline windows.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub phase_windows: Option<Vec<PhaseWindow>>,
    /// Fluxion core-pool metadata for this run. Scenario JSON captures VM
    /// vCPU ceilings/floors; this captures the host core pool Fluxion actually
    /// managed for the run.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub fluxion_core_config: Option<FluxionCoreConfig>,
    /// Testbed description for runs whose load generators and server do not
    /// share a host. Absent for same-host runs, whose host fields above
    /// describe the only machine involved.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub testbed: Option<serde_json::Value>,
}

/// Post-boot mapping from the scenario-level VM id to the daemon-assigned
/// VM id. `daemon_vm_id` is `None` for slots that skipped daemon boot
/// (TPC-H Mode B or a noop stub).
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct VmIdMapping {
    pub scenario_id: String,
    pub daemon_vm_id: Option<usize>,
    pub workload_kind: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PhaseWindow {
    pub name: String,
    pub measured: bool,
    pub lc_pressure: bool,
    pub lc_rate_qps: Option<f64>,
    pub start_offset_ns: u64,
    pub end_offset_ns: u64,
    pub start_tsc: u64,
    pub end_tsc: u64,
}

/// Core-pool metadata for a Fluxion-backed scenario run.
///
/// `requested_*` fields reflect runner/script intent. The assignment fields
/// reflect the daemon's `Info` response after topology filtering and core
/// reservation.
#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq, Eq)]
pub struct FluxionCoreConfig {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub daemon_mode: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub core_policy: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub bounded_cores: Option<usize>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub requested_allowed_cores_raw: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub requested_allowed_cores: Option<Vec<usize>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub fluxion_launch_affinity_cores_raw: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub fluxion_launch_affinity_cores: Option<Vec<usize>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub host_affinity_cores_raw: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub host_affinity_cores: Option<Vec<usize>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub effective_allowed_cores: Option<Vec<usize>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub control_core: Option<usize>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub dataplane_core: Option<usize>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub net_core: Option<usize>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub vm_cores: Option<Vec<usize>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub num_vm_cores: Option<usize>,
}

/// Fields supplied by the scenario runner to [`finalize_manifest`].
#[derive(Debug, Clone, Default)]
pub struct FinalizeFields {
    pub actuation_mode: Option<String>,
    pub lc_pattern: Option<String>,
    pub vm_ids: Option<Vec<VmIdMapping>>,
    pub telemetry_summary: Option<std::collections::BTreeMap<String, u64>>,
    pub tsc_frequency_hz_if_known: Option<u64>,
    pub phase_windows: Option<Vec<PhaseWindow>>,
    pub fluxion_core_config: Option<FluxionCoreConfig>,
    /// Replacement for the creation-time `start_tsc`, used when the runner's
    /// clock is not the clock the snapshot's other TSC fields use.
    pub start_tsc: Option<u64>,
    pub testbed: Option<serde_json::Value>,
}

/// Rewrite `<snapshot_dir>/manifest.json` with the runner-effective
/// finalization fields filled in. Reads the existing manifest, merges
/// the provided fields, stamps `end_timestamp_iso8601`, and writes the
/// file back atomically-ish (write-then-rename via a `.tmp` sibling).
///
/// Idempotent: repeat calls overwrite the same fields. Missing
/// `manifest.json` produces an `io::Error::NotFound`.
pub fn finalize_manifest(snapshot_dir: &Path, fields: FinalizeFields) -> io::Result<()> {
    let manifest_path = snapshot_dir.join("manifest.json");
    let bytes = fs::read(&manifest_path)?;
    let mut manifest: Manifest = serde_json::from_slice(&bytes)
        .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))?;

    if fields.actuation_mode.is_some() {
        manifest.actuation_mode = fields.actuation_mode;
    }
    if fields.lc_pattern.is_some() {
        manifest.lc_pattern = fields.lc_pattern;
    }
    if fields.vm_ids.is_some() {
        manifest.vm_ids = fields.vm_ids;
    }
    if fields.telemetry_summary.is_some() {
        manifest.telemetry_summary = fields.telemetry_summary;
    }
    if fields.phase_windows.is_some() {
        manifest.phase_windows = fields.phase_windows;
    }
    if fields.fluxion_core_config.is_some() {
        manifest.fluxion_core_config = fields.fluxion_core_config;
    }
    if let Some(start_tsc) = fields.start_tsc {
        manifest.start_tsc = start_tsc;
    }
    if fields.testbed.is_some() {
        manifest.testbed = fields.testbed;
    }
    if fields.tsc_frequency_hz_if_known.is_some() {
        manifest.host_topology.tsc_frequency_hz_if_known = fields.tsc_frequency_hz_if_known;
    }
    manifest.end_timestamp_iso8601 = Some(iso8601_utc_now());

    let rendered = serde_json::to_string_pretty(&manifest)
        .map_err(|e| io::Error::new(io::ErrorKind::Other, e))?;
    let tmp = snapshot_dir.join("manifest.json.tmp");
    fs::write(&tmp, rendered)?;
    fs::rename(&tmp, &manifest_path)?;
    Ok(())
}

/// Create a new snapshot directory under `results_root/<exp_name>/<timestamp>/`.
///
/// Returns the absolute path of the created snapshot directory.
///
/// Side effects:
///  - creates `<snapshot-dir>/` (parents included)
///  - creates `<snapshot-dir>/raw/`, `<snapshot-dir>/derived/`, `<snapshot-dir>/figures/`
///  - writes `<snapshot-dir>/manifest.json`
///
/// The `exp_config` parameter is embedded opaquely into the manifest — the
/// snapshot tool does not interpret its structure.
pub fn create_snapshot(
    results_root: &Path,
    exp_name: &str,
    exp_config: serde_json::Value,
) -> io::Result<PathBuf> {
    validate_exp_name(exp_name)?;

    let timestamp = compact_iso8601_utc_now();
    let snapshot_dir = results_root.join(exp_name).join(&timestamp);

    fs::create_dir_all(snapshot_dir.join("raw"))?;
    fs::create_dir_all(snapshot_dir.join("derived"))?;
    fs::create_dir_all(snapshot_dir.join("figures"))?;

    let manifest = build_manifest(exp_config)?;
    let manifest_json = serde_json::to_string_pretty(&manifest)
        .map_err(|e| io::Error::new(io::ErrorKind::Other, e))?;
    fs::write(snapshot_dir.join("manifest.json"), manifest_json)?;

    Ok(snapshot_dir)
}

/// Assemble a `Manifest` by sampling git, uname, /proc, and wall-clock.
pub fn build_manifest(exp_config: serde_json::Value) -> io::Result<Manifest> {
    Ok(Manifest {
        schema_version: SCHEMA_VERSION,
        commit_hash: git_rev_parse("HEAD")?,
        dirty_tree_flag: git_dirty_tree()?,
        branch: git_rev_parse_abbrev("HEAD")?,
        kernel_version: uname_r()?,
        kflux_version: kflux_version_or_unknown(),
        host_topology: sample_host_topology(),
        experiment_config: exp_config,
        start_timestamp_iso8601: iso8601_utc_now(),
        start_tsc: rdtscp(),
        snapshot_tool_version: SNAPSHOT_TOOL_VERSION.to_string(),
        // Populated later by `finalize_manifest`.
        actuation_mode: None,
        lc_pattern: None,
        vm_ids: None,
        end_timestamp_iso8601: None,
        telemetry_summary: None,
        phase_windows: None,
        fluxion_core_config: None,
        testbed: None,
    })
}

// ────────────────────────────────────────────────────────────────────────
// Internal helpers
// ────────────────────────────────────────────────────────────────────────

fn validate_exp_name(exp_name: &str) -> io::Result<()> {
    if exp_name.is_empty() {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "empty exp_name",
        ));
    }
    if exp_name.contains('/') || exp_name.contains("..") {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "exp_name may not contain '/' or '..'",
        ));
    }
    Ok(())
}

fn compact_iso8601_utc_now() -> String {
    let now = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .expect("time pre-epoch");
    let secs = now.as_secs();
    let (year, month, day, hour, minute, second) = epoch_to_utc_components(secs);
    format!(
        "{:04}{:02}{:02}T{:02}{:02}{:02}Z",
        year, month, day, hour, minute, second
    )
}

fn iso8601_utc_now() -> String {
    let now = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .expect("time pre-epoch");
    let secs = now.as_secs();
    let (year, month, day, hour, minute, second) = epoch_to_utc_components(secs);
    format!(
        "{:04}-{:02}-{:02}T{:02}:{:02}:{:02}Z",
        year, month, day, hour, minute, second
    )
}

/// Convert Unix epoch seconds (UTC) to (year, month, day, hour, minute, second).
/// Handles the Gregorian calendar including leap years.
fn epoch_to_utc_components(secs: u64) -> (u32, u32, u32, u32, u32, u32) {
    let second = (secs % 60) as u32;
    let total_minutes = secs / 60;
    let minute = (total_minutes % 60) as u32;
    let total_hours = total_minutes / 60;
    let hour = (total_hours % 24) as u32;
    let total_days = total_hours / 24;

    // Convert days since 1970-01-01 to (year, month, day) using a
    // well-known algorithm (Howard Hinnant's date math, adapted).
    let z = total_days as i64 + 719_468;
    let era = if z >= 0 {
        z / 146_097
    } else {
        (z - 146_096) / 146_097
    };
    let doe = (z - era * 146_097) as u64;
    let yoe = (doe - doe / 1460 + doe / 36_524 - doe / 146_096) / 365;
    let y = (yoe as i64 + era * 400) as u32;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = (doy - (153 * mp + 2) / 5 + 1) as u32;
    let m = (if mp < 10 { mp + 3 } else { mp - 9 }) as u32;
    let year = if m <= 2 { y + 1 } else { y };

    (year, m, d, hour, minute, second)
}

fn rdtscp() -> u64 {
    #[cfg(target_arch = "x86_64")]
    unsafe {
        let mut aux: u32 = 0;
        core::arch::x86_64::__rdtscp(&mut aux)
    }
    #[cfg(not(target_arch = "x86_64"))]
    {
        0
    }
}

fn git_rev_parse(rev: &str) -> io::Result<String> {
    let out = Command::new("git").arg("rev-parse").arg(rev).output()?;
    Ok(String::from_utf8_lossy(&out.stdout).trim().to_string())
}

fn git_rev_parse_abbrev(rev: &str) -> io::Result<String> {
    let out = Command::new("git")
        .arg("rev-parse")
        .arg("--abbrev-ref")
        .arg(rev)
        .output()?;
    Ok(String::from_utf8_lossy(&out.stdout).trim().to_string())
}

fn git_dirty_tree() -> io::Result<bool> {
    let out = Command::new("git")
        .arg("status")
        .arg("--porcelain")
        .output()?;
    Ok(!out.stdout.is_empty())
}

fn uname_r() -> io::Result<String> {
    let out = Command::new("uname").arg("-r").output()?;
    Ok(String::from_utf8_lossy(&out.stdout).trim().to_string())
}

fn kflux_version_or_unknown() -> String {
    // Look for a well-known kFlux version file. If absent, report "unknown".
    let candidates = ["hyperflux/kflux/VERSION", "hyperflux/kflux/version"];
    for c in candidates {
        if let Ok(s) = fs::read_to_string(c) {
            let s = s.trim();
            if !s.is_empty() {
                return s.to_string();
            }
        }
    }
    "unknown".to_string()
}

fn sample_host_topology() -> HostTopology {
    let cpu_count = std::thread::available_parallelism()
        .map(|n| n.get())
        .unwrap_or(1);
    let numa_nodes = count_numa_nodes().unwrap_or(1);
    let cpu_model = read_cpu_model().unwrap_or_else(|| "unknown".to_string());
    let tsc_frequency_hz_if_known = None;
    HostTopology {
        cpu_count,
        numa_nodes,
        cpu_model,
        tsc_frequency_hz_if_known,
    }
}

fn count_numa_nodes() -> io::Result<usize> {
    let entries = fs::read_dir("/sys/devices/system/node")?;
    let n = entries
        .filter_map(|e| e.ok())
        .filter(|e| e.file_name().to_string_lossy().starts_with("node"))
        .count();
    Ok(n.max(1))
}

fn read_cpu_model() -> Option<String> {
    let contents = fs::read_to_string("/proc/cpuinfo").ok()?;
    for line in contents.lines() {
        if let Some(val) = line.strip_prefix("model name") {
            return Some(
                val.trim_start_matches(|c: char| c == ':' || c.is_whitespace())
                    .to_string(),
            );
        }
    }
    None
}

#[cfg(test)]
mod tests {
    use super::*;

    fn test_root(name: &str) -> PathBuf {
        let mut path = std::env::temp_dir();
        path.push(format!(
            "eval-snapshots-{name}-{}-{}",
            std::process::id(),
            rdtscp()
        ));
        path
    }

    #[test]
    fn finalize_manifest_records_fluxion_core_config() {
        let root = test_root("fluxion-core-config");
        let snapshot =
            create_snapshot(&root, "core-config", serde_json::json!({})).expect("snapshot created");
        let core_config = FluxionCoreConfig {
            daemon_mode: Some("external".to_string()),
            core_policy: Some("bounded".to_string()),
            bounded_cores: Some(14),
            requested_allowed_cores_raw: Some("0,1,2,3".to_string()),
            requested_allowed_cores: Some(vec![0, 1, 2, 3]),
            fluxion_launch_affinity_cores_raw: Some("0,1,2".to_string()),
            fluxion_launch_affinity_cores: Some(vec![0, 1, 2]),
            host_affinity_cores_raw: Some("4,5".to_string()),
            host_affinity_cores: Some(vec![4, 5]),
            effective_allowed_cores: Some(vec![0, 1, 2, 3]),
            control_core: Some(0),
            dataplane_core: Some(1),
            net_core: Some(2),
            vm_cores: Some(vec![3]),
            num_vm_cores: Some(1),
        };

        finalize_manifest(
            &snapshot,
            FinalizeFields {
                fluxion_core_config: Some(core_config.clone()),
                ..FinalizeFields::default()
            },
        )
        .expect("manifest finalized");

        let manifest: Manifest = serde_json::from_slice(
            &fs::read(snapshot.join("manifest.json")).expect("manifest readable"),
        )
        .expect("manifest parses");
        assert_eq!(manifest.fluxion_core_config, Some(core_config));

        let _ = fs::remove_dir_all(root);
    }
}
