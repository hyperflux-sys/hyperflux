//! `colocation-runner` — colocation scenario runner.
//!
//! CLI entry point for the `eval-scenarios` crate. Parses a scenario
//! JSON file (schema v1), applies CLI overrides, and runs the
//! `Orchestrator` end-to-end.
//!
//! # Usage
//!
//! ```sh
//! # Short-variant smoke test, no VMs, no daemon:
//! cargo run --manifest-path eval/scenarios/Cargo.toml \
//!     --bin colocation-runner -- \
//!     --config eval/scenarios/colocation-canonical-short.json \
//!     --workload-noop
//!
//! # Full run (requires the real workload adapters):
//! cargo run --manifest-path eval/scenarios/Cargo.toml --release \
//!     --bin colocation-runner -- \
//!     --config eval/scenarios/colocation-canonical.json \
//!     --actuation affinity --lc-pattern a
//! ```

use std::path::PathBuf;
use std::process::ExitCode;

use clap::Parser;

use eval_scenarios::{
    ActuationMode, LcPattern, Orchestrator, OrchestratorError, RunMode, Scenario,
};

/// Drive one colocation scenario end-to-end.
#[derive(Debug, Parser)]
#[command(name = "colocation-runner", about, version)]
struct Cli {
    /// Path to the scenario JSON (schema v1). Canonical:
    /// `eval/scenarios/colocation-canonical.json`.
    #[arg(long, value_name = "PATH")]
    config: PathBuf,

    /// Override the scenario's `actuation_mode` field. Affinity is
    /// always safe; kflux requires the kernel module to be loaded.
    #[arg(long, value_enum)]
    actuation: Option<ActuationModeArg>,

    /// Override the scenario's `lc_pattern` field.
    #[arg(long, value_enum)]
    lc_pattern: Option<LcPatternArg>,

    /// Override the scenario's `snapshot_root` field (directory for
    /// per-run snapshots). The runner will create a
    /// `<snapshot_root>/<name>/<timestamp>/` subdirectory.
    #[arg(long, value_name = "DIR")]
    snapshot_root: Option<PathBuf>,

    /// Substitute the no-op stub for every VM workload. Skips daemon
    /// + VM creation entirely; still produces a structurally-valid
    /// snapshot directory. Used for validation before the real workload
    /// adapters land.
    #[arg(long)]
    workload_noop: bool,
}

#[derive(Debug, Clone, Copy, clap::ValueEnum)]
enum ActuationModeArg {
    Affinity,
    Kflux,
}

impl From<ActuationModeArg> for ActuationMode {
    fn from(a: ActuationModeArg) -> Self {
        match a {
            ActuationModeArg::Affinity => ActuationMode::Affinity,
            ActuationModeArg::Kflux => ActuationMode::Kflux,
        }
    }
}

#[derive(Debug, Clone, Copy, clap::ValueEnum)]
enum LcPatternArg {
    A,
    B,
}

impl From<LcPatternArg> for LcPattern {
    fn from(a: LcPatternArg) -> Self {
        match a {
            LcPatternArg::A => LcPattern::A,
            LcPatternArg::B => LcPattern::B,
        }
    }
}

fn main() -> ExitCode {
    let cli = Cli::parse();

    let scenario = match Scenario::load(&cli.config) {
        Ok(s) => s,
        Err(e) => {
            eprintln!("[colocation-runner] failed to load scenario: {}", e);
            return ExitCode::from(2);
        }
    };
    eprintln!(
        "[colocation-runner] scenario={} duration_s={} vms={}",
        scenario.name,
        scenario.duration_s,
        scenario.vms.len()
    );

    let mut orch = Orchestrator::new(scenario);
    if cli.workload_noop {
        orch = orch.with_mode(RunMode::Noop);
    }
    if let Some(a) = cli.actuation {
        orch = orch.with_actuation_mode(a.into());
    }
    if let Some(p) = cli.lc_pattern {
        orch = orch.with_lc_pattern(p.into());
    }
    if let Some(root) = cli.snapshot_root {
        orch = orch.with_results_root(root);
    }

    match orch.run() {
        Ok(report) => {
            eprintln!(
                "[colocation-runner] done scenario={} mode={:?} actuation={:?} lc_pattern={:?} elapsed={:?}",
                report.scenario_name,
                report.mode,
                report.actuation_mode,
                report.lc_pattern,
                report.elapsed
            );
            eprintln!(
                "[colocation-runner] snapshot_dir={}",
                report.snapshot_dir.display()
            );
            let mut had_failure = false;
            for (slot, res) in &report.driver_results {
                match res {
                    Ok(()) => eprintln!("[colocation-runner] driver[{}] ok", slot),
                    Err(e) => {
                        eprintln!("[colocation-runner] driver[{}] ERROR: {}", slot, e);
                        had_failure = true;
                    }
                }
            }
            if had_failure {
                ExitCode::from(1)
            } else {
                ExitCode::SUCCESS
            }
        }
        Err(OrchestratorError::Workload(e)) => {
            eprintln!("[colocation-runner] workload setup error: {}", e);
            ExitCode::from(3)
        }
        Err(e) => {
            eprintln!("[colocation-runner] orchestrator error: {}", e);
            ExitCode::from(4)
        }
    }
}
