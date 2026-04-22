//! bench_elf_runner: run a FluxOS ELF under a single-vCPU VM.
//!
//! Usage:
//!   bench_elf_runner [--attach-dir LABEL=PATH]... <elf-path>
//!
//! `--attach-dir` is repeatable (up to 4 per VM) and wires an operator-supplied
//! host directory into the guest via the `attached_dir` subsystem. Invalid
//! configurations (duplicate label, reserved label, count > 4) are rejected at
//! VM construction.

use std::path::PathBuf;

use hyperflux_vmm::{AttachedDirSpec, ShutdownReason, Vm, VmConfig};

fn main() {
    let (elf_path, attached_dirs) = parse_args();

    let bytes = match std::fs::read(&elf_path) {
        Ok(bytes) => bytes,
        Err(err) => {
            eprintln!("failed to read {}: {}", elf_path, err);
            std::process::exit(1);
        }
    };

    let result = (|| -> hyperflux_vmm::Result<_> {
        let mut vm = Vm::new(VmConfig {
            num_vcpus: 1,
            memory_size: 0x2000000,
            attached_dirs,
            ..VmConfig::default()
        })?;
        let loaded = vm.load_elf(&bytes)?;
        vm.setup_vcpus(loaded.entry_point)?;
        vm.activate_on_core(0, 0);
        Ok(vm.run()?)
    })();

    let output = match result {
        Ok(output) => output,
        Err(err) => {
            eprintln!("{}", err);
            std::process::exit(1);
        }
    };

    print!("{}", output.serial_output);

    match output.shutdown_reason {
        ShutdownReason::Halted => std::process::exit(0),
        reason => {
            eprintln!("unexpected shutdown reason: {:?}", reason);
            std::process::exit(1);
        }
    }
}

fn parse_args() -> (String, Vec<AttachedDirSpec>) {
    let mut attached_dirs: Vec<AttachedDirSpec> = Vec::new();
    let mut elf_path: Option<String> = None;

    let mut args = std::env::args().skip(1);
    while let Some(arg) = args.next() {
        if arg == "--attach-dir" {
            let spec = match args.next() {
                Some(s) => s,
                None => {
                    eprintln!("error: --attach-dir requires a LABEL=PATH argument");
                    std::process::exit(2);
                }
            };
            let (label, path) = match spec.split_once('=') {
                Some(pair) => pair,
                None => {
                    eprintln!("error: --attach-dir expects LABEL=PATH, got '{spec}'");
                    std::process::exit(2);
                }
            };
            attached_dirs.push(AttachedDirSpec {
                label: label.to_string(),
                host_path: PathBuf::from(path),
            });
        } else if let Some(rest) = arg.strip_prefix("--attach-dir=") {
            let (label, path) = match rest.split_once('=') {
                Some(pair) => pair,
                None => {
                    eprintln!("error: --attach-dir expects LABEL=PATH, got '{rest}'");
                    std::process::exit(2);
                }
            };
            attached_dirs.push(AttachedDirSpec {
                label: label.to_string(),
                host_path: PathBuf::from(path),
            });
        } else if arg == "--help" || arg == "-h" {
            eprintln!(
                "Usage: bench_elf_runner [--attach-dir LABEL=PATH]... <elf-path>\n\n\
                 Options:\n  \
                   --attach-dir LABEL=PATH  Attach a host directory into the guest\n  \
                                            (repeatable up to {})\n",
                hyperflux_common::MAX_ATTACHED_DIRS
            );
            std::process::exit(0);
        } else if elf_path.is_none() {
            elf_path = Some(arg);
        } else {
            eprintln!("error: unexpected positional argument '{arg}'");
            std::process::exit(2);
        }
    }

    let elf = match elf_path {
        Some(p) => p,
        None => {
            eprintln!("Usage: bench_elf_runner [--attach-dir LABEL=PATH]... <elf-path>");
            std::process::exit(2);
        }
    };
    (elf, attached_dirs)
}
