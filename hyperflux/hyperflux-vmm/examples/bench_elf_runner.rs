//! bench_elf_runner: run a FluxOS ELF with every vCPU active.
//!
//! Usage:
//!   bench_elf_runner [--vcpus N] [--cores LIST] [--spinning-vcpus S]
//!                    [--memory-mb M] [--attach-dir LABEL=PATH]...
//!                    [--env NAME=VALUE]... <elf-path>
//!
//! vCPU i is activated on the i-th host core of `--cores`, a comma-separated
//! list (default: cores 0..N-1). That sets the core the guest sees as
//! assigned; it does not pin the vCPU thread, so confine the process with
//! `taskset` to keep it on those cores. `--spinning-vcpus` keeps that many
//! idle vCPUs polling for work instead of yielding their core (default 0);
//! this runner does not reliably wake a yielded vCPU for new movable work.
//! `--memory-mb` sets the guest memory size (default: the VMM default).
//!
//! `--attach-dir` is repeatable (up to 4 per VM) and wires an operator-supplied
//! host directory into the guest via the `attached_dir` subsystem. Invalid
//! configurations (duplicate label, reserved label, count > 4) are rejected at
//! VM construction.

use std::path::PathBuf;

use hyperflux_vmm::{AttachedDirSpec, ShutdownReason, Vm, VmConfig};

fn main() {
    let Args {
        elf_path,
        attached_dirs,
        env,
        vcpus,
        cores,
        spinning_vcpus,
        memory_mb,
    } = parse_args();

    let bytes = match std::fs::read(&elf_path) {
        Ok(bytes) => bytes,
        Err(err) => {
            eprintln!("failed to read {}: {}", elf_path, err);
            std::process::exit(1);
        }
    };

    let result = (|| -> hyperflux_vmm::Result<_> {
        let mut config = VmConfig {
            num_vcpus: vcpus,
            spinning_vcpus,
            attached_dirs,
            env,
            ..VmConfig::default()
        };
        if let Some(mb) = memory_mb {
            config.memory_size = mb << 20;
        }
        let mut vm = Vm::new(config)?;
        let loaded = vm.load_elf(&bytes)?;
        vm.setup_vcpus(loaded.entry_point)?;
        for (vcpu, &core) in cores.iter().enumerate() {
            vm.activate_on_core(vcpu, core);
        }
        vm.run()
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

struct Args {
    elf_path: String,
    attached_dirs: Vec<AttachedDirSpec>,
    env: Vec<(String, String)>,
    vcpus: usize,
    cores: Vec<usize>,
    spinning_vcpus: usize,
    memory_mb: Option<u64>,
}

fn number<T: std::str::FromStr>(flag: &str, value: Option<String>) -> T {
    match value.as_deref().map(str::parse) {
        Some(Ok(n)) => n,
        _ => {
            eprintln!("error: {flag} requires a number");
            std::process::exit(2);
        }
    }
}

fn parse_args() -> Args {
    let mut attached_dirs: Vec<AttachedDirSpec> = Vec::new();
    let mut env = Vec::new();
    let mut elf_path: Option<String> = None;
    let mut vcpus = 1;
    let mut cores: Option<Vec<usize>> = None;
    let mut memory_mb = None;
    let mut spinning_vcpus = 0;

    let mut args = std::env::args().skip(1);
    while let Some(arg) = args.next() {
        if arg == "--vcpus" {
            vcpus = number("--vcpus", args.next());
        } else if arg == "--cores" {
            let list = args.next().unwrap_or_default();
            let parsed: Result<Vec<usize>, _> = list.split(',').map(str::parse).collect();
            match parsed {
                Ok(list) => cores = Some(list),
                Err(_) => {
                    eprintln!("error: --cores expects a comma-separated list of core numbers");
                    std::process::exit(2);
                }
            }
        } else if arg == "--spinning-vcpus" {
            spinning_vcpus = number("--spinning-vcpus", args.next());
        } else if arg == "--memory-mb" {
            memory_mb = Some(number("--memory-mb", args.next()));
        } else if arg == "--env" {
            let variable = args.next().unwrap_or_default();
            let Some((name, value)) = variable.split_once('=') else {
                eprintln!("error: --env expects NAME=VALUE, got '{variable}'");
                std::process::exit(2);
            };
            env.push((name.to_string(), value.to_string()));
        } else if arg == "--attach-dir" {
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
                "Usage: bench_elf_runner [options] <elf-path>\n\n\
                 Options:\n  \
                   --vcpus N                Number of vCPUs, all active (default 1)\n  \
                   --cores LIST             Assigned core of each vCPU, comma-separated\n  \
                                            (default 0..N-1); does not pin\n  \
                   --spinning-vcpus S       Idle vCPUs that keep polling (default 0)\n  \
                   --memory-mb M            Guest memory in MiB (default: VMM default)\n  \
                   --attach-dir LABEL=PATH  Attach a host directory into the guest\n  \
                                            (repeatable up to {})\n  \
                   --env NAME=VALUE         Environment variable of the guest (repeatable)\n",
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
            eprintln!("Usage: bench_elf_runner [options] <elf-path>");
            std::process::exit(2);
        }
    };
    if vcpus == 0 {
        eprintln!("error: --vcpus must be at least 1");
        std::process::exit(2);
    }
    let cores = cores.unwrap_or_else(|| (0..vcpus).collect());
    if cores.len() != vcpus {
        eprintln!(
            "error: --cores lists {} cores for {vcpus} vCPUs",
            cores.len()
        );
        std::process::exit(2);
    }
    Args {
        elf_path: elf,
        attached_dirs,
        env,
        vcpus,
        cores,
        spinning_vcpus,
        memory_mb,
    }
}
