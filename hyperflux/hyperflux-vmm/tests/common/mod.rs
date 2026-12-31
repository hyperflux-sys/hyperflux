#[allow(dead_code)]
pub mod attached_dir;
pub mod guests;
#[allow(dead_code)]
pub mod interactive;

use std::collections::BTreeSet;
use std::fs;
use std::path::Path;
use std::sync::Once;

use hyperflux_vmm::{Vm, VmConfig, VmOutput};

use guests::{avx2_guest_path, guest_app_path, std_guest_path};

#[allow(dead_code)]
static INIT: Once = Once::new();

/// Initialize tracing for tests. Safe to call multiple times.
#[allow(dead_code)]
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

/// Load an example from `hyperflux-guest-apps`. Fails the test if it is missing.
#[allow(dead_code)]
pub fn load_guest_app_binary(name: &str) -> Vec<u8> {
    load(&guest_app_path(name))
}

/// Load a guest from `fluxos-std/guests`. Fails the test if it is missing.
#[allow(dead_code)]
pub fn load_std_guest_binary(name: &str) -> Vec<u8> {
    load(&std_guest_path(name))
}

/// Load the guest `avx2`, built with the feature of the same name.
#[allow(dead_code)]
pub fn load_avx2_guest_binary() -> Vec<u8> {
    load(&avx2_guest_path())
}

fn load(path: &Path) -> Vec<u8> {
    fs::read(path).unwrap_or_else(|e| panic!("cannot read {}: {e}", path.display()))
}

#[allow(dead_code)]
fn with_vcpus(num_vcpus: usize) -> VmConfig {
    VmConfig {
        num_vcpus,
        ..VmConfig::default()
    }
}

/// Creates a VM that is ready to run `binary`. No vCPU is active yet.
#[allow(dead_code)]
pub fn build_vm(binary: &[u8], config: VmConfig) -> Vm {
    let mut vm = Vm::new(config).expect("Failed to create VM");
    let loaded = vm.load_elf(binary).expect("Failed to load ELF");
    vm.setup_vcpus(loaded.entry_point)
        .expect("Failed to setup vCPUs");
    vm
}

#[allow(dead_code)]
fn activate_vcpus(vm: &mut Vm, num_vcpus: usize, active_vcpus: &[(usize, usize)]) {
    assert!(
        !active_vcpus.is_empty(),
        "use run_app_unmanaged when you want no initial active vCPUs"
    );

    let mut activated = BTreeSet::new();
    for &(vcpu_id, core_id) in active_vcpus {
        assert!(
            vcpu_id < num_vcpus,
            "active vCPU {} exceeds configured vCPU count {}",
            vcpu_id,
            num_vcpus
        );
        assert!(
            activated.insert(vcpu_id),
            "duplicate activation for vCPU {}",
            vcpu_id
        );
        vm.activate_on_core(vcpu_id, core_id);
    }
}

#[allow(dead_code)]
pub fn run_app_unmanaged(binary: &[u8], num_vcpus: usize) -> VmOutput {
    run_app_with_vm_unmanaged(binary, num_vcpus).0
}

#[allow(dead_code)]
pub fn run_app_with_vm_unmanaged(binary: &[u8], num_vcpus: usize) -> (VmOutput, Vm) {
    let mut vm = build_vm(binary, with_vcpus(num_vcpus));
    let output = vm.run().expect("Failed to run VM");
    (output, vm)
}

#[allow(dead_code)]
pub fn run_app_active_vcpus(
    binary: &[u8],
    num_vcpus: usize,
    active_vcpus: &[(usize, usize)],
) -> VmOutput {
    run_app_with_vm_active_vcpus(binary, num_vcpus, active_vcpus).0
}

#[allow(dead_code)]
pub fn run_app_all_active(binary: &[u8], num_vcpus: usize) -> VmOutput {
    run_app_with_vm_all_active(binary, num_vcpus).0
}

#[allow(dead_code)]
pub fn run_app_with_vm_all_active(binary: &[u8], num_vcpus: usize) -> (VmOutput, Vm) {
    let active_vcpus: Vec<(usize, usize)> =
        (0..num_vcpus).map(|vcpu_id| (vcpu_id, vcpu_id)).collect();
    run_app_with_vm_active_vcpus(binary, num_vcpus, &active_vcpus)
}

#[allow(dead_code)]
pub fn run_app_with_vm_active_vcpus(
    binary: &[u8],
    num_vcpus: usize,
    active_vcpus: &[(usize, usize)],
) -> (VmOutput, Vm) {
    let mut vm = build_vm(binary, with_vcpus(num_vcpus));
    activate_vcpus(&mut vm, num_vcpus, active_vcpus);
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
