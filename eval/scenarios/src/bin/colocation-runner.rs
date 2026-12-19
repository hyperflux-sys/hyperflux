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
//! # Full Packet run (default; requires external Fluxion with AF_PACKET):
//! cargo run --manifest-path eval/scenarios/Cargo.toml --release \
//!     --bin colocation-runner -- \
//!     --config eval/scenarios/colocation-canonical.json \
//!     --actuation kflux --lc-pattern a \
//!     --fluxion-socket /tmp/fluxion.sock
//!
//! ```

use std::path::PathBuf;
use std::process::ExitCode;

use clap::Parser;

use eval_scenarios::{
    ActuationMode, LcPattern, Orchestrator, OrchestratorError, RunMode, Scenario,
};
use fluxion::topology::parse_cpu_list;

/// Drive one colocation scenario end-to-end.
#[derive(Debug, Parser)]
#[command(name = "colocation-runner", about, version)]
struct Cli {
    /// Path to the scenario JSON (schema v1). Canonical:
    /// `eval/scenarios/colocation-canonical.json`.
    #[arg(long, value_name = "PATH")]
    config: PathBuf,

    /// Override the scenario's `actuation_mode` field. kFlux is the
    /// evaluation default; affinity is fallback/debug only.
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

    /// Connect to an already-running `fluxion` daemon
    /// at the given Unix-socket path instead of spawning a daemon
    /// in-process. Used by `scripts/run-colocation-scenario.sh` to run
    /// four-run colocation gate against a real fluxion + kflux stack.
    /// When omitted, the runner falls back to the in-process
    /// `FluxionDaemonHandle::spawn(...)` path (the CI regression).
    ///
    /// Note: in external-daemon mode the runner cannot wire its
    /// `HarvestSink` into the daemon's dataplane (the dataplane lives
    /// in another process). Workload-metric records still land in
    /// `telemetry.jsonl`; harvest-event records emitted by the
    /// daemon process are not captured into the snapshot until the
    /// daemon gains a `--telemetry-output <path>` flag.
    #[arg(long, value_name = "PATH")]
    fluxion_socket: Option<PathBuf>,

    /// Network backend for workload VMs. Packet is the only supported
    /// benchmark path and requires `--fluxion-socket` pointed at an
    /// external Fluxion daemon with AF_PACKET enabled.
    #[arg(long, value_enum, default_value = "packet")]
    net_mode: NetModeArg,

    /// Deprecated alias for the default Packet mode. Kept so older scripts
    /// fail less abruptly; use `--net-mode packet` instead.
    #[arg(long)]
    packet_net_profile: bool,

    /// Last-octet base for Packet workload VM IPs. VM slots receive
    /// `10.77.0.<base + slot_index>` and matching locally-administered
    /// MAC addresses.
    #[arg(long, default_value_t = 40)]
    packet_net_base_octet: u8,

    /// Runner/script-level Fluxion core-pool policy, recorded in the snapshot
    /// manifest for reproducibility.
    #[arg(long, value_name = "POLICY")]
    fluxion_core_policy: Option<String>,

    /// Runner/script-level bounded core count before Fluxion reserves
    /// control/dataplane/network cores.
    #[arg(long, value_name = "N")]
    fluxion_bounded_cores: Option<usize>,

    /// Exact `--allowed-cores` list passed to Fluxion by the outer runner.
    #[arg(long, value_name = "LIST")]
    fluxion_allowed_cores: Option<String>,

    /// CPU affinity used to launch the Fluxion process and inherited helper
    /// threads before explicit per-thread pinning takes over.
    #[arg(long, value_name = "LIST")]
    fluxion_launch_affinity_cores: Option<String>,

    /// CPU affinity used for host-side scenario work and workload clients.
    #[arg(long, value_name = "LIST")]
    host_affinity_cores: Option<String>,
    /// Two-host testbeds: `host:port` of `tsc-sync serve` on the server
    /// running Fluxion. Client-stamped TSCs are mapped into the server's
    /// domain before they are written. Omit when the runner shares a host
    /// with Fluxion.
    #[arg(long, value_name = "HOST:PORT", requires = "server_tsc_freq_hz")]
    server_clock: Option<String>,
    /// The server's calibrated TSC frequency (`hf-ctl tsc-freq` there).
    #[arg(long, value_name = "HZ", requires = "server_clock")]
    server_tsc_freq_hz: Option<u64>,
    /// Reject the run when the clock map's offset error bound exceeds this.
    #[arg(long, value_name = "US", default_value_t = eval_scenarios::client_clock::DEFAULT_MAX_ERROR_NS / 1000)]
    server_clock_max_error_us: u64,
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
    C,
}

impl From<LcPatternArg> for LcPattern {
    fn from(a: LcPatternArg) -> Self {
        match a {
            LcPatternArg::A => LcPattern::A,
            LcPatternArg::B => LcPattern::B,
            LcPatternArg::C => LcPattern::C,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, clap::ValueEnum)]
enum NetModeArg {
    Packet,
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
    if let Some(socket) = cli.fluxion_socket {
        eprintln!(
            "[colocation-runner] external-daemon mode: socket={}",
            socket.display()
        );
        orch = orch.with_external_daemon(socket);
    }
    if cli.fluxion_core_policy.is_some()
        || cli.fluxion_bounded_cores.is_some()
        || cli.fluxion_allowed_cores.is_some()
        || cli.fluxion_launch_affinity_cores.is_some()
        || cli.host_affinity_cores.is_some()
    {
        let requested_allowed_cores = cli
            .fluxion_allowed_cores
            .as_deref()
            .map(parse_cpu_list)
            .filter(|cores| !cores.is_empty());
        let fluxion_launch_affinity_cores = cli
            .fluxion_launch_affinity_cores
            .as_deref()
            .map(parse_cpu_list)
            .filter(|cores| !cores.is_empty());
        let host_affinity_cores = cli
            .host_affinity_cores
            .as_deref()
            .map(parse_cpu_list)
            .filter(|cores| !cores.is_empty());
        orch = orch.with_fluxion_core_config(eval_snapshots::FluxionCoreConfig {
            daemon_mode: None,
            core_policy: cli.fluxion_core_policy,
            bounded_cores: cli.fluxion_bounded_cores,
            requested_allowed_cores_raw: cli.fluxion_allowed_cores,
            requested_allowed_cores,
            fluxion_launch_affinity_cores_raw: cli.fluxion_launch_affinity_cores,
            fluxion_launch_affinity_cores,
            host_affinity_cores_raw: cli.host_affinity_cores,
            host_affinity_cores,
            effective_allowed_cores: None,
            control_core: None,
            dataplane_core: None,
            net_core: None,
            vm_cores: None,
            num_vm_cores: None,
        });
    }
    if cli.packet_net_profile {
        eprintln!("[colocation-runner] --packet-net-profile is deprecated; Packet is the default");
    }
    match cli.net_mode {
        NetModeArg::Packet => {}
    }
    eprintln!(
        "[colocation-runner] packet workload networking: base_ip=10.77.0.{}",
        cli.packet_net_base_octet
    );
    orch = orch.with_packet_net_profile(cli.packet_net_base_octet);
    if let (Some(endpoint), Some(server_tsc_hz)) = (cli.server_clock, cli.server_tsc_freq_hz) {
        eprintln!(
            "[colocation-runner] two-host client: server clock={endpoint} server_tsc_hz={server_tsc_hz}"
        );
        orch = orch.with_server_clock(eval_scenarios::client_clock::ServerClockConfig {
            endpoint,
            server_tsc_hz,
            max_error_ns: cli.server_clock_max_error_us.saturating_mul(1000),
        });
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
