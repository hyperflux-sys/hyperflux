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
    })
}

// ────────────────────────────────────────────────────────────────────────
// Internal helpers
// ────────────────────────────────────────────────────────────────────────

fn validate_exp_name(exp_name: &str) -> io::Result<()> {
    if exp_name.is_empty() {
        return Err(io::Error::new(io::ErrorKind::InvalidInput, "empty exp_name"));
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
    let now = SystemTime::now().duration_since(UNIX_EPOCH).expect("time pre-epoch");
    let secs = now.as_secs();
    let (year, month, day, hour, minute, second) = epoch_to_utc_components(secs);
    format!(
        "{:04}{:02}{:02}T{:02}{:02}{:02}Z",
        year, month, day, hour, minute, second
    )
}

fn iso8601_utc_now() -> String {
    let now = SystemTime::now().duration_since(UNIX_EPOCH).expect("time pre-epoch");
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
    let era = if z >= 0 { z / 146_097 } else { (z - 146_096) / 146_097 };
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
    let out = Command::new("git").arg("status").arg("--porcelain").output()?;
    Ok(!out.stdout.is_empty())
}

fn uname_r() -> io::Result<String> {
    let out = Command::new("uname").arg("-r").output()?;
    Ok(String::from_utf8_lossy(&out.stdout).trim().to_string())
}

fn kflux_version_or_unknown() -> String {
    // Look for a well-known kFlux version file. If absent, report "unknown".
    let candidates = [
        "hyperflux/kflux/VERSION",
        "hyperflux/kflux/version",
    ];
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
        .filter(|e| {
            e.file_name()
                .to_string_lossy()
                .starts_with("node")
        })
        .count();
    Ok(n.max(1))
}

fn read_cpu_model() -> Option<String> {
    let contents = fs::read_to_string("/proc/cpuinfo").ok()?;
    for line in contents.lines() {
        if let Some(val) = line.strip_prefix("model name") {
            return Some(val.trim_start_matches(|c: char| c == ':' || c.is_whitespace()).to_string());
        }
    }
    None
}
