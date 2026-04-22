//! CLI entry for the `eval-snapshots` snapshot harness.
//!
//! Usage:
//!   eval-snapshots --exp-name <name> --exp-config <json-or-@file>
//!                  [--results-root <path>]
//!
//! Prints the created snapshot path on stdout.

use clap::Parser;
use std::path::PathBuf;

use eval_snapshots::create_snapshot;

#[derive(Parser, Debug)]
#[command(
    name = "eval-snapshots",
    about = "Create a per-run snapshot directory with manifest.json"
)]
struct Cli {
    /// Experiment slug (e.g., "lc-burst-kflux"). Becomes the second path
    /// component of the snapshot directory.
    #[arg(long)]
    exp_name: String,

    /// Experiment config, passed through opaquely into the manifest. Accepts
    /// either inline JSON or `@path/to/file.json` to read from disk.
    #[arg(long)]
    exp_config: String,

    /// Base directory for results. Defaults to `results`.
    #[arg(long, default_value = "results")]
    results_root: PathBuf,
}

fn main() -> std::io::Result<()> {
    let cli = Cli::parse();

    let cfg_str = if let Some(path) = cli.exp_config.strip_prefix('@') {
        std::fs::read_to_string(path)?
    } else {
        cli.exp_config.clone()
    };

    let cfg: serde_json::Value = serde_json::from_str(&cfg_str)
        .map_err(|e| std::io::Error::new(std::io::ErrorKind::InvalidInput, e))?;

    let snap = create_snapshot(&cli.results_root, &cli.exp_name, cfg)?;
    println!("{}/", snap.display());
    Ok(())
}
