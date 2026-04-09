use hyperflux_vmm::{ShutdownReason, Vm, VmConfig};

fn main() {
    let elf_path = if let Some(path) = std::env::args().nth(1) {
        path
    } else {
        eprintln!("Usage: bench_elf_runner <elf-path>");
        std::process::exit(2);
    };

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
