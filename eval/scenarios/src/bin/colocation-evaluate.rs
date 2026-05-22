//! `colocation-evaluate` — colocation gate evaluator: three gates plus a throughput diagnostic.
//!
//! Reads a snapshot directory (produced by `colocation-runner`), computes the
//! stranded-work, recovery and attribution gates plus the BE-throughput diagnostic from
//! `raw/telemetry.jsonl`, writes
//! `derived/colocation_result.json`, and prints a one-line verdict to stdout.
//!
//! # Usage
//!
//! ```sh
//! # Single snapshot:
//! colocation-evaluate results/colocation-canonical/20260423T143022Z/
//!
//! # Aggregate across 4 canonical runs:
//! colocation-evaluate --aggregate \
//!     results/colocation-canonical/20260423T143022Z/ \
//!     results/colocation-canonical/20260423T163022Z/ \
//!     results/colocation-canonical/20260423T183022Z/ \
//!     results/colocation-canonical/20260423T203022Z/
//!
//! # Override TSC frequency for cycle→µs conversion (recovery check):
//! colocation-evaluate --tsc-freq-hz 3000000000 results/colocation-canonical/20260423T143022Z/
//! ```
//!
//! # Exit codes
//!
//! | Code | Meaning |
//! |------|---------|
//! | 0    | gate verdict = pass |
//! | 1    | gate verdict = fail |
//! | 2    | CLI usage error |
//! | 3    | I/O or parse error |

use std::path::PathBuf;
use std::process::ExitCode;

use clap::Parser;

use eval_scenarios::evaluator::{
    evaluate_aggregate, evaluate_snapshot, write_colocation_aggregate_result, write_colocation_result,
};

/// Colocation gate evaluator: compute the gating checks and throughput diagnostic for a snapshot.
///
/// Reads raw/telemetry.jsonl from the snapshot, computes the LC-facing gates
/// plus the donor-throughput diagnostic, writes derived/colocation_result.json, and
/// prints the verdict.
#[derive(Debug, Parser)]
#[command(name = "colocation-evaluate", about, version)]
struct Cli {
    /// Snapshot directory (or directories when --aggregate is set).
    ///
    /// Each directory must contain raw/telemetry.jsonl (produced by
    /// colocation-runner) and optionally manifest.json for TSC freq +
    /// VM-core-count context.
    #[arg(required = true, value_name = "SNAPSHOT_DIR")]
    dirs: Vec<PathBuf>,

    /// Aggregate mode: evaluate all listed snapshot directories together.
    ///
    /// Aggregate verdict is fail if all snapshots had zero harvest events
    /// (policy never triggered), or if any individual snapshot failed a gating check.
    #[arg(long)]
    aggregate: bool,

    /// Host TSC frequency in Hz, for converting recovery-time cycles to µs.
    ///
    /// If omitted, the evaluator uses manifest.json's
    /// host_topology.tsc_frequency_hz_if_known. It does not infer a host
    /// frequency from cpuinfo or nominal CPU leaves.
    #[arg(long, value_name = "HZ")]
    tsc_freq_hz: Option<u64>,

    /// Write aggregate result JSON to this file instead of the default
    /// (first snapshot's derived/colocation_aggregate_result.json).
    #[arg(long, value_name = "PATH")]
    aggregate_out: Option<PathBuf>,

    /// Print the full colocation_result.json to stdout in addition to the verdict line.
    #[arg(long)]
    verbose: bool,
}

fn main() -> ExitCode {
    let cli = Cli::parse();

    if cli.dirs.is_empty() {
        eprintln!("[colocation-evaluate] error: at least one snapshot directory is required");
        return ExitCode::from(2);
    }

    // Validate that all provided directories exist.
    for d in &cli.dirs {
        if !d.exists() {
            eprintln!(
                "[colocation-evaluate] error: snapshot dir does not exist: {}",
                d.display()
            );
            return ExitCode::from(2);
        }
    }

    if cli.aggregate || cli.dirs.len() > 1 {
        // ── Aggregate mode ─────────────────────────────────────────────────
        let agg = evaluate_aggregate(&cli.dirs, cli.tsc_freq_hz);

        if cli.verbose {
            let json = serde_json::to_string_pretty(&agg)
                .expect("ColocationAggregateResult serialization failed");
            println!("{json}");
        }

        let default_out = cli.dirs[0]
            .join("derived")
            .join("colocation_aggregate_result.json");
        let out_path = cli.aggregate_out.as_deref().unwrap_or(&default_out);

        if let Err(e) =
            write_colocation_aggregate_result(out_path.parent().unwrap_or(std::path::Path::new(".")), &agg)
        {
            eprintln!("[colocation-evaluate] error writing aggregate result: {e}");
            return ExitCode::from(3);
        }
        // Also write the file at the exact path if aggregate_out was specified.
        if cli.aggregate_out.is_some() {
            if let Some(parent) = out_path.parent() {
                let _ = std::fs::create_dir_all(parent);
            }
            let json = serde_json::to_string_pretty(&agg)
                .expect("ColocationAggregateResult serialization failed");
            if let Err(e) = std::fs::write(out_path, json + "\n") {
                eprintln!(
                    "[colocation-evaluate] error writing to {}: {e}",
                    out_path.display()
                );
                return ExitCode::from(3);
            }
        }

        let verdict = &agg.colocation_aggregate_verdict;
        let n = agg.snapshot_count;
        let real = agg.real_harvest_events_total;
        let stranded = agg.stranded_wake_events_total;

        if let Some(reason) = &agg.fail_reason {
            println!(
                "Colocation aggregate [{n} runs, real_harvest_events={real} stranded_wake_events={stranded}]: {verdict} — {reason}"
            );
        } else {
            println!(
                "Colocation aggregate [{n} runs, real_harvest_events={real} stranded_wake_events={stranded}]: {verdict}"
            );
        }

        if verdict == "pass" {
            ExitCode::SUCCESS
        } else {
            ExitCode::from(1)
        }
    } else {
        // ── Single-snapshot mode ────────────────────────────────────────────
        let snapshot_dir = &cli.dirs[0];
        let result = evaluate_snapshot(snapshot_dir, cli.tsc_freq_hz);

        if cli.verbose {
            let json =
                serde_json::to_string_pretty(&result).expect("ColocationResult serialization failed");
            println!("{json}");
        }

        if let Err(e) = write_colocation_result(snapshot_dir, &result) {
            eprintln!("[colocation-evaluate] error writing derived/colocation_result.json: {e}");
            return ExitCode::from(3);
        }

        let verdict = &result.colocation_verdict;
        let real = result.real_harvest_events;
        let stranded = result.stranded_wake_events;
        let stall_pass = if result.stall.pass { "✓" } else { "✗" };
        let throughput_pass = if result.throughput.diagnostic_only {
            "~"
        } else if result.throughput.pass {
            "✓"
        } else {
            "✗"
        };
        let recovery_pass = if result.recovery.pass { "✓" } else { "✗" };
        let attribution_pass = if result.attribution.pass { "✓" } else { "✗" };

        // Stranded-work check: stall total.
        let stall_detail = format!("stalls={}", result.stall.stall_count_total);

        // Donor-throughput fraction (or "vacuous" if no events).
        let mut throughput_detail = result
            .throughput
            .within_bound_fraction
            .map(|f| format!("within_bound={:.1}%", f * 100.0))
            .unwrap_or_else(|| "vacuous".into());
        if result.throughput.diagnostic_only {
            throughput_detail.push_str(",diagnostic");
            if !result.throughput.bound_pass {
                throughput_detail.push_str(",bound_fail");
            }
        }

        // Recovery p99 (or "vacuous" / "cycles-only").
        let mut recovery_detail = match (result.recovery.p99_recovery_us, result.recovery.p99_recovery_cycles) {
            (Some(us), _) => format!("p99={us}µs"),
            (None, Some(cyc)) => format!("p99={cyc}cyc(freq_unknown)"),
            (None, None) => "vacuous".into(),
        };
        if result.recovery.deferred_events > 0 {
            recovery_detail.push_str(&format!(",deferred={}", result.recovery.deferred_events));
        }
        if let Some(ratio) = result.recovery.throughput_recovery_ratio {
            recovery_detail.push_str(&format!(",tput_recovery={:.1}%", ratio * 100.0));
        }

        // Attribution fraction (or "vacuous").
        let attribution_detail = result
            .attribution
            .attributed_fraction
            .map(|f| format!("attributed={:.1}%", f * 100.0))
            .unwrap_or_else(|| "vacuous".into());

        println!(
            "Colocation [real_harvest_events={real} stranded_wake_events={stranded}]: {verdict} | \
             stranded{stall_pass}({stall_detail}) \
             donor_tput{throughput_pass}({throughput_detail}) \
             recovery{recovery_pass}({recovery_detail}) \
             attribution{attribution_pass}({attribution_detail})"
        );
        println!(
            "  written: {}/derived/colocation_result.json",
            snapshot_dir.display()
        );

        if verdict == "pass" {
            ExitCode::SUCCESS
        } else {
            ExitCode::from(1)
        }
    }
}
