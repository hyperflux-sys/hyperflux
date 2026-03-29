//! hf-ctl: CLI tool for managing VMs through the Fluxion daemon.
//!
//! Communicates with the Fluxion daemon over a Unix socket using
//! newline-delimited JSON protocol.
//!
//! Resolves relative ELF paths to absolute paths client-side before
//! sending to the daemon.

use std::io::{BufRead, BufReader, Write};
use std::os::unix::net::UnixStream;
use std::path::{Path, PathBuf};
use std::process;
use std::time::Duration;

use clap::{Parser, Subcommand};
use serde_json::json;

/// Default socket path matching Fluxion's default.
const DEFAULT_SOCKET: &str = "/var/run/fluxion.sock";

#[derive(Clone, Copy, Debug, Default, clap::ValueEnum, serde::Serialize)]
#[serde(rename_all = "snake_case")]
enum PriorityArg {
    #[value(alias = "lc", alias = "latency_critical")]
    LatencyCritical,
    #[default]
    #[value(alias = "be", alias = "best_effort")]
    BestEffort,
}

impl std::fmt::Display for PriorityArg {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let value = match self {
            Self::LatencyCritical => "latency-critical",
            Self::BestEffort => "best-effort",
        };
        f.write_str(value)
    }
}

/// hf-ctl: Manage VMs through the Fluxion daemon
#[derive(Parser)]
#[command(name = "hf-ctl", version, about)]
struct Cli {
    /// Path to the Fluxion daemon's Unix socket.
    #[arg(long, default_value = DEFAULT_SOCKET)]
    socket: PathBuf,

    #[command(subcommand)]
    command: Command,
}

#[derive(Subcommand)]
enum Command {
    /// Create a new VM.
    Create {
        /// Number of vCPUs.
        #[arg(long)]
        vcpus: usize,
        /// Memory in MB.
        #[arg(long)]
        memory: usize,
        /// Scheduling priority class for this VM.
        #[arg(long, default_value_t = PriorityArg::BestEffort)]
        priority: PriorityArg,
        /// Hard floor of cores preserved for this VM after boot.
        #[arg(long, default_value_t = 0)]
        guaranteed_cores: usize,
        /// Bootstrap target for the number of active cores after boot.
        #[arg(long)]
        initial_cores: Option<usize>,
        /// Convenience flag for `--initial-cores 1` when `--initial-cores` is omitted.
        #[arg(long, default_value_t = false)]
        autostart: bool,
        /// Host-side ceiling on simultaneously active cores for this VM.
        #[arg(long)]
        max_active_cores: Option<usize>,
    },
    /// Load an ELF binary and boot a VM.
    Boot {
        /// VM ID (from create).
        #[arg(long)]
        vm: usize,
        /// Path to the compiled guest ELF binary (relative or absolute).
        #[arg(long)]
        elf: PathBuf,
    },
    /// Destroy a VM.
    Destroy {
        /// VM ID to destroy.
        #[arg(long)]
        vm: usize,
    },
    /// List all managed VMs.
    List,
    /// Show live orchestrator metrics.
    Metrics {
        /// Optional VM ID (show all if omitted).
        #[arg(long)]
        vm: Option<usize>,
    },
    /// Show Fluxion daemon status.
    Info,
    /// Request safe parking of a vCPU.
    Park {
        /// VM ID.
        #[arg(long)]
        vm: usize,
        /// vCPU ID to park.
        #[arg(long)]
        vcpu: usize,
    },
    /// Force-activate a dormant vCPU on a specific core (wake a 0-core VM).
    Wake {
        /// VM ID.
        #[arg(long)]
        vm: usize,
        /// vCPU ID to activate.
        #[arg(long)]
        vcpu: usize,
        /// Physical core to pin the vCPU to.
        #[arg(long)]
        core: usize,
    },
}

fn main() {
    let cli = Cli::parse();

    let cmd_json = match &cli.command {
        Command::Create {
            vcpus,
            memory,
            priority,
            guaranteed_cores,
            initial_cores,
            autostart,
            max_active_cores,
        } => {
            json!({
                "cmd": "create",
                "vcpus": vcpus,
                "memory_mb": memory,
                "priority": priority,
                "guaranteed_cores": guaranteed_cores,
                "initial_cores": initial_cores,
                "autostart": autostart,
                "max_active_cores": max_active_cores,
            })
        }
        Command::Boot { vm, elf } => {
            // Resolve relative path to absolute path client-side
            let abs_path = canonicalize_elf_path(elf);
            json!({"cmd": "boot", "vm_id": vm, "elf_path": abs_path})
        }
        Command::Destroy { vm } => {
            json!({"cmd": "destroy", "vm_id": vm})
        }
        Command::List => json!({"cmd": "list"}),
        Command::Metrics { vm } => {
            json!({"cmd": "metrics", "vm_id": vm})
        }
        Command::Info => json!({"cmd": "info"}),
        Command::Park { vm, vcpu } => {
            json!({"cmd": "park", "vm_id": vm, "vcpu_id": vcpu})
        }
        Command::Wake { vm, vcpu, core } => {
            json!({"cmd": "wake", "vm_id": vm, "vcpu_id": vcpu, "core_id": core})
        }
    };

    let response = send_command(&cli.socket, &cmd_json);

    // Pretty-print the response
    match serde_json::from_str::<serde_json::Value>(&response) {
        Ok(value) => {
            let success = value["success"].as_bool().unwrap_or(false);

            if let Some(msg) = value["message"].as_str() {
                if success {
                    eprintln!("✓ {msg}");
                } else {
                    eprintln!("✗ {msg}");
                }
            }

            if let Some(data) = value.get("data") {
                // For create command, print just the vm_id for scripting
                if let Command::Create { .. } = &cli.command {
                    if success {
                        if let Some(vm_id) = data.get("vm_id") {
                            println!("{vm_id}");
                            return;
                        }
                    }
                }

                // Pretty-print data
                println!(
                    "{}",
                    serde_json::to_string_pretty(data).unwrap_or_else(|_| data.to_string())
                );
            }

            if !success {
                process::exit(1);
            }
        }
        Err(_) => {
            // Raw output fallback
            println!("{response}");
        }
    }
}

/// Resolve an ELF path to an absolute path.
///
/// Uses std::fs::canonicalize to resolve relative paths, symlinks, etc.
/// Exits with an error if the file doesn't exist.
fn canonicalize_elf_path(path: &Path) -> String {
    match std::fs::canonicalize(path) {
        Ok(abs_path) => abs_path.to_string_lossy().into_owned(),
        Err(e) => {
            eprintln!("Error: cannot resolve ELF path '{}': {e}", path.display());
            eprintln!("Make sure the file exists and the path is correct.");
            process::exit(1);
        }
    }
}

/// Connect to the Fluxion daemon and send a JSON command.
///
/// Returns the response as a string.
/// Connection timeout for the Fluxion daemon.
const SOCKET_TIMEOUT: Duration = Duration::from_secs(5);

fn send_command(socket_path: &Path, cmd: &serde_json::Value) -> String {
    let mut stream = match UnixStream::connect(socket_path) {
        Ok(s) => s,
        Err(e) => {
            eprintln!(
                "Error: cannot connect to Fluxion daemon at '{}': {e}",
                socket_path.display()
            );
            eprintln!("Is the Fluxion daemon running? Start it with: sudo ./fluxion");
            process::exit(1);
        }
    };

    // Set timeouts so hf-ctl doesn't hang if the daemon is unresponsive
    let _ = stream.set_read_timeout(Some(SOCKET_TIMEOUT));
    let _ = stream.set_write_timeout(Some(SOCKET_TIMEOUT));

    let cmd_str = serde_json::to_string(cmd).expect("Failed to serialize command");

    if let Err(e) = writeln!(stream, "{cmd_str}") {
        eprintln!("Error: failed to send command: {e}");
        process::exit(1);
    }

    if let Err(e) = stream.flush() {
        eprintln!("Error: failed to flush: {e}");
        process::exit(1);
    }

    // Shut down write side to signal end of request
    let _ = stream.shutdown(std::net::Shutdown::Write);

    // Read response
    let reader = BufReader::new(&stream);
    let mut response = String::new();
    for line in reader.lines() {
        match line {
            Ok(line) => {
                response = line;
                break; // We expect exactly one response line
            }
            Err(e) => {
                eprintln!("Error: failed to read response: {e}");
                process::exit(1);
            }
        }
    }

    if response.is_empty() {
        eprintln!("Error: empty response from daemon");
        process::exit(1);
    }

    response
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_create_command_json() {
        let cmd = json!({
            "cmd": "create",
            "vcpus": 4,
            "memory_mb": 64,
            "priority": PriorityArg::BestEffort
        });
        assert_eq!(cmd["cmd"], "create");
        assert_eq!(cmd["vcpus"], 4);
        assert_eq!(cmd["memory_mb"], 64);
        assert_eq!(cmd["priority"], "best_effort");
    }

    #[test]
    fn test_create_command_supports_explicit_latency_critical_priority() {
        let cmd = json!({
            "cmd": "create",
            "vcpus": 4,
            "memory_mb": 64,
            "priority": PriorityArg::LatencyCritical
        });
        assert_eq!(cmd["priority"], "latency_critical");
    }

    #[test]
    fn test_cli_accepts_wire_priority_spelling() {
        let cli = Cli::try_parse_from([
            "hf-ctl",
            "create",
            "--vcpus",
            "4",
            "--memory",
            "64",
            "--priority",
            "latency_critical",
        ])
        .expect("parse create command");

        match cli.command {
            Command::Create { priority, .. } => {
                assert!(matches!(priority, PriorityArg::LatencyCritical));
            }
            _ => panic!("expected create command"),
        }
    }

    #[test]
    fn test_cli_parses_create_scheduling_flags() {
        let cli = Cli::try_parse_from([
            "hf-ctl",
            "create",
            "--vcpus",
            "4",
            "--memory",
            "64",
            "--guaranteed-cores",
            "1",
            "--initial-cores",
            "2",
            "--autostart",
            "--max-active-cores",
            "3",
        ])
        .expect("parse create command with scheduling flags");

        match cli.command {
            Command::Create {
                guaranteed_cores,
                initial_cores,
                autostart,
                max_active_cores,
                ..
            } => {
                assert_eq!(guaranteed_cores, 1);
                assert_eq!(initial_cores, Some(2));
                assert!(autostart);
                assert_eq!(max_active_cores, Some(3));
            }
            _ => panic!("expected create command"),
        }
    }

    #[test]
    fn test_boot_command_json() {
        let cmd = json!({"cmd": "boot", "vm_id": 0, "elf_path": "/abs/path/to/app"});
        assert_eq!(cmd["cmd"], "boot");
        assert_eq!(cmd["vm_id"], 0);
        assert_eq!(cmd["elf_path"], "/abs/path/to/app");
    }

    #[test]
    fn test_list_command_json() {
        let cmd = json!({"cmd": "list"});
        assert_eq!(cmd["cmd"], "list");
    }

    #[test]
    fn test_info_command_json() {
        let cmd = json!({"cmd": "info"});
        assert_eq!(cmd["cmd"], "info");
    }

    #[test]
    fn test_destroy_command_json() {
        let cmd = json!({"cmd": "destroy", "vm_id": 2});
        assert_eq!(cmd["cmd"], "destroy");
        assert_eq!(cmd["vm_id"], 2);
    }

    #[test]
    fn test_metrics_command_with_vm() {
        let cmd = json!({"cmd": "metrics", "vm_id": 1});
        assert_eq!(cmd["vm_id"], 1);
    }

    #[test]
    fn test_metrics_command_without_vm() {
        let cmd = json!({"cmd": "metrics", "vm_id": null});
        assert!(cmd["vm_id"].is_null());
    }

    #[test]
    fn test_park_command_json() {
        let cmd = json!({"cmd": "park", "vm_id": 0, "vcpu_id": 2});
        assert_eq!(cmd["vcpu_id"], 2);
    }

    #[test]
    fn test_wake_command_json() {
        let cmd = json!({"cmd": "wake", "vm_id": 1, "vcpu_id": 0, "core_id": 3});
        assert_eq!(cmd["cmd"], "wake");
        assert_eq!(cmd["vm_id"], 1);
        assert_eq!(cmd["vcpu_id"], 0);
        assert_eq!(cmd["core_id"], 3);
    }
}
