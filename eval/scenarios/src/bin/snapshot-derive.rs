//! `snapshot-derive` — offline analysis files for a finished snapshot.
//!
//! Reads a snapshot directory, loads `raw/telemetry.jsonl`, and writes
//! `derived/harvest-enriched.jsonl` with driver throughput fields and
//! post-release recovery anchors that Fluxion's dataplane leaves out to keep
//! its control loop small, plus the per-phase summary in
//! `derived/phase-summary.json`. Run once per snapshot.
//!
//! # Usage
//!
//! ```sh
//! snapshot-derive results/colocation-canonical-short/<run-timestamp>/
//! ```
//!
//! # Exit codes
//!
//! | Code | Meaning |
//! |------|---------|
//! | 0    | Derivation succeeded; `derived/harvest-enriched.jsonl` written. |
//! | 1    | I/O error or missing TSC frequency for real-harvest snapshot. |
//! | 2    | CLI usage error. |

use std::path::PathBuf;
use std::process::ExitCode;

use clap::Parser;

use eval_scenarios::derive::harvest::{derive_enriched_events_with_tsc, write_enriched_events};
use eval_scenarios::derive::phase_summary::write_phase_summary;

/// Offline deriver for harvest_event throughput + recovery fields and the
/// per-phase summary.
#[derive(Debug, Parser)]
#[command(name = "snapshot-derive", about, version)]
struct Cli {
    /// Snapshot directory containing `raw/telemetry.jsonl` + `manifest.json`.
    ///
    /// Writes `derived/harvest-enriched.jsonl` into this directory on success.
    #[arg(required = true, value_name = "SNAPSHOT_DIR")]
    snapshot_dir: PathBuf,

    /// Host TSC frequency in Hz, used for throughput windows and recovery
    /// timestamps.
    ///
    /// If omitted, the deriver tries manifest.json's
    /// host_topology.tsc_frequency_hz_if_known, then measured TSC fallback.
    #[arg(long, value_name = "HZ")]
    tsc_freq_hz: Option<u64>,
}

fn main() -> ExitCode {
    let cli = Cli::parse();

    if !cli.snapshot_dir.exists() {
        eprintln!(
            "[snapshot-derive] error: snapshot dir does not exist: {}",
            cli.snapshot_dir.display()
        );
        return ExitCode::from(2);
    }

    let events = match derive_enriched_events_with_tsc(&cli.snapshot_dir, cli.tsc_freq_hz) {
        Ok(e) => e,
        Err(e) => {
            eprintln!(
                "[snapshot-derive] error deriving events from {}: {e}",
                cli.snapshot_dir.display()
            );
            return ExitCode::from(1);
        }
    };

    let path = match write_enriched_events(&cli.snapshot_dir, &events) {
        Ok(p) => p,
        Err(e) => {
            eprintln!(
                "[snapshot-derive] error writing harvest-enriched.jsonl under {}: {e}",
                cli.snapshot_dir.display()
            );
            return ExitCode::from(1);
        }
    };

    let real = events.iter().filter(|e| !e.is_stranded()).count();
    let stranded = events.len() - real;
    println!(
        "snapshot-derive: {n} enriched events ({real} real, {stranded} stranded) → {path}",
        n = events.len(),
        path = path.display(),
    );

    match write_phase_summary(&cli.snapshot_dir) {
        Ok(Some((json, md))) => {
            println!(
                "snapshot-derive: phase summary → {}, {}",
                json.display(),
                md.display()
            );
        }
        Ok(None) => {}
        Err(e) => {
            eprintln!(
                "[snapshot-derive] error writing phase summary under {}: {e}",
                cli.snapshot_dir.display()
            );
            return ExitCode::from(1);
        }
    }

    ExitCode::SUCCESS
}
