use std::path::PathBuf;

use hyperflux_vmm::{Vm, VmConfig};

fn main() {
    let mut args = std::env::args().skip(1);
    let mut elf_path: Option<PathBuf> = None;
    let mut memory_mib: u64 = 64;
    let mut vcpus: usize = 1;

    while let Some(arg) = args.next() {
        match arg.as_str() {
            "--elf" => {
                elf_path = args.next().map(PathBuf::from);
            }
            "--memory-mib" => {
                memory_mib = parse_next(&mut args, "--memory-mib");
            }
            "--vcpus" => {
                vcpus = parse_next(&mut args, "--vcpus");
            }
            "--help" | "-h" => {
                eprintln!(
                    "Usage: mem_overhead_hyperflux_runner --elf PATH [--memory-mib N] [--vcpus N]"
                );
                return;
            }
            _ => {
                eprintln!("unknown argument: {arg}");
                std::process::exit(2);
            }
        }
    }

    let elf_path = match elf_path {
        Some(path) => path,
        None => {
            eprintln!("missing --elf PATH");
            std::process::exit(2);
        }
    };

    let bytes = match std::fs::read(&elf_path) {
        Ok(bytes) => bytes,
        Err(err) => {
            eprintln!("failed to read {}: {err}", elf_path.display());
            std::process::exit(1);
        }
    };

    let result = (|| -> hyperflux_vmm::Result<_> {
        let mut vm = Vm::new(VmConfig {
            num_vcpus: vcpus,
            memory_size: memory_mib * 1024 * 1024,
            ..VmConfig::default()
        })?;
        let loaded = vm.load_elf(&bytes)?;
        vm.setup_vcpus(loaded.entry_point)?;
        for vcpu in 0..vcpus {
            vm.activate_on_core(vcpu, vcpu);
        }
        println!("MEM_OVERHEAD_READY hyperflux");
        vm.run()
    })();

    match result {
        Ok(output) => {
            print!("{}", output.serial_output);
        }
        Err(err) => {
            eprintln!("{err}");
            std::process::exit(1);
        }
    }
}

fn parse_next<T>(args: &mut impl Iterator<Item = String>, name: &str) -> T
where
    T: std::str::FromStr,
{
    match args.next() {
        Some(value) => match value.parse() {
            Ok(parsed) => parsed,
            Err(_) => {
                eprintln!("invalid value for {name}: {value}");
                std::process::exit(2);
            }
        },
        None => {
            eprintln!("missing value for {name}");
            std::process::exit(2);
        }
    }
}
