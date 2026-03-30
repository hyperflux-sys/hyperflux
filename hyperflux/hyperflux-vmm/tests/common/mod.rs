use std::collections::BTreeSet;
use std::fs;
use std::path::PathBuf;
use std::sync::Once;

use hyperflux_vmm::{Vm, VmConfig, VmOutput};

static INIT: Once = Once::new();

/// Initialize tracing for tests. Safe to call multiple times.
pub fn init_tracing() {
    INIT.call_once(|| {
        tracing_subscriber::fmt()
            .with_max_level(tracing::Level::TRACE)
            .with_test_writer()
            .with_file(true)
            .with_line_number(true)
            .with_target(false)
            .init();
    });
}

#[allow(dead_code)]
pub fn load_guest_app_binary(name: &str) -> Option<Vec<u8>> {
    let path = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .parent()
        .unwrap()
        .join(format!(
            "hyperflux-guest-apps/target/x86_64-unknown-none/release/examples/{}",
            name
        ));

    if path.exists() {
        fs::read(&path).ok()
    } else {
        None
    }
}

#[allow(dead_code)]
pub fn run_app(binary: &[u8], num_vcpus: usize) -> VmOutput {
    let config = VmConfig {
        num_vcpus,
        memory_size: 0x2000000,
        ..VmConfig::default()
    };
    let mut vm = Vm::new(config).expect("Failed to create VM");
    let loaded = vm.load_elf(binary).expect("Failed to load ELF");
    vm.setup_vcpus(loaded.entry_point)
        .expect("Failed to setup vCPUs");
    vm.run().expect("Failed to run VM")
}

#[allow(dead_code)]
pub fn run_app_with_vm(binary: &[u8], num_vcpus: usize) -> (VmOutput, Vm) {
    let config = VmConfig {
        num_vcpus,
        memory_size: 0x2000000,
        ..VmConfig::default()
    };
    let mut vm = Vm::new(config).expect("Failed to create VM");
    let loaded = vm.load_elf(binary).expect("Failed to load ELF");
    vm.setup_vcpus(loaded.entry_point)
        .expect("Failed to setup vCPUs");
    let output = vm.run().expect("Failed to run VM");
    (output, vm)
}

#[allow(dead_code)]
pub fn parse_work_stealing_vcpu_ids(output: &str) -> BTreeSet<usize> {
    let mut ids = BTreeSet::new();

    for line in output.lines() {
        if !line.contains("work_stealing worker") {
            continue;
        }

        if let Some(pos) = line.find("on vCPU ") {
            let raw = &line[(pos + 8)..];
            if let Ok(vcpu_id) = raw.trim().parse::<usize>() {
                ids.insert(vcpu_id);
            }
        }
    }

    ids
}

#[allow(dead_code)]
pub fn parse_percpu_test_vcpu_ids(output: &str) -> BTreeSet<usize> {
    let mut ids = BTreeSet::new();

    for line in output.lines() {
        if !line.contains("percpu_test") {
            continue;
        }

        if let Some(pos) = line.find("on vCPU ") {
            let raw = &line[(pos + 8)..];
            if let Ok(vcpu_id) = raw.trim().parse::<usize>() {
                ids.insert(vcpu_id);
            }
        }
    }

    ids
}
