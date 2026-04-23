//! `snapshot-derive` — offline harvest-event deriver for colocation snapshots.
//!
//! Reads a snapshot directory, loads `raw/telemetry.jsonl`, and writes
//! `derived/harvest-enriched.jsonl` with the throughput + recovery fields that
//! Fluxion's dataplane deliberately leaves at defaults. Run once per snapshot
//! before `colocation-evaluate`.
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

use eval_scenarios::evaluator::harvest_derive::{
    derive_enriched_events, write_enriched_events,
};

/// Offline deriver for harvest_event throughput + recovery fields.
#[derive(Debug, Parser)]
#[command(name = "snapshot-derive", about, version)]
struct Cli {
    /// Snapshot directory containing `raw/telemetry.jsonl` + `manifest.json`.
    ///
    /// Writes `derived/harvest-enriched.jsonl` into this directory on success.
    #[arg(required = true, value_name = "SNAPSHOT_DIR")]
    snapshot_dir: PathBuf,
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

    let events = match derive_enriched_events(&cli.snapshot_dir) {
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

    ExitCode::SUCCESS
}
