//! `tsc-sync` — TSC correspondence between the two hosts of a two-host
//! testbed.
//!
//! `serve` runs on the server (the Fluxion host) for the duration of a run
//! and answers each UDP request with the server's TSC. Client tools (the
//! colocation runner, the resource-efficiency peer) probe it before and after
//! their measured work; see the `hf_tsc_sync` library. `probe` is the same
//! measurement as a standalone check, for testbed bring-up.
//!
//! ```text
//! tsc-sync serve --bind 10.10.2.4:7719
//! tsc-sync probe --server 10.10.2.4:7719 --tsc-freq-hz 2000000000
//! ```

use std::process::ExitCode;
use std::time::Duration;

use clap::{Parser, Subcommand};
use hf_tsc_sync::ClockMap;

#[derive(Debug, Parser)]
#[command(name = "tsc-sync", about, version)]
struct Cli {
    #[command(subcommand)]
    command: Command,
}

#[derive(Debug, Subcommand)]
enum Command {
    /// Answer probes with this host's TSC until killed.
    Serve {
        /// UDP address to listen on, e.g. the management-network address.
        #[arg(long, value_name = "ADDR:PORT")]
        bind: String,
    },
    /// Probe a server twice and print the fitted map and its error bound.
    Probe {
        #[arg(long, value_name = "HOST:PORT")]
        server: String,
        /// Seconds between the two probes.
        #[arg(long, default_value_t = 5)]
        interval_s: u64,
        /// Server TSC frequency, used to express the error bound in ns.
        #[arg(long, value_name = "HZ")]
        tsc_freq_hz: u64,
    },
}

fn main() -> ExitCode {
    match Cli::parse().command {
        Command::Serve { bind } => {
            eprintln!("[tsc-sync] serving on {bind}");
            match hf_tsc_sync::serve(&bind) {
                Ok(()) => ExitCode::SUCCESS,
                Err(e) => {
                    eprintln!("[tsc-sync] serve failed: {e}");
                    ExitCode::FAILURE
                }
            }
        }
        Command::Probe {
            server,
            interval_s,
            tsc_freq_hz,
        } => {
            let result = hf_tsc_sync::probe(&server).and_then(|before| {
                std::thread::sleep(Duration::from_secs(interval_s));
                let after = hf_tsc_sync::probe(&server)?;
                ClockMap::fit(before, after)
            });
            match result {
                Ok(map) => {
                    let report = serde_json::json!({
                        "server": server,
                        "map": map,
                        "rate_ratio": map.rate_ratio(),
                        "max_error_ns": map.max_error_ns(tsc_freq_hz),
                    });
                    println!("{}", serde_json::to_string_pretty(&report).unwrap());
                    ExitCode::SUCCESS
                }
                Err(e) => {
                    eprintln!("[tsc-sync] probe failed: {e}");
                    ExitCode::FAILURE
                }
            }
        }
    }
}
