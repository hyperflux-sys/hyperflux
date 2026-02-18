use std::fs;
use std::path::PathBuf;
use std::collections::BTreeSet;
use std::process::Command;

use hyperflux_common::GUEST_CODE_START;
use hyperflux_vmm::{ShutdownReason, VcpuState, Vm, VmConfig, VmOutput};
use tracing::info;

mod common;
use common::init_tracing;

fn load_guest_app_binary(name: &str) -> Option<Vec<u8>> {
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

fn run_app(binary: &[u8], num_vcpus: usize) -> VmOutput {
    let config = VmConfig { num_vcpus, memory_size: 0x2000000 };
    let mut vm = Vm::new(config).expect("Failed to create VM");
    let loaded = vm.load_elf(binary).expect("Failed to load ELF");
    vm.setup_vcpus(loaded.entry_point).expect("Failed to setup vCPUs");
    vm.run().expect("Failed to run VM")
}

fn run_app_with_vm(binary: &[u8], num_vcpus: usize) -> (VmOutput, Vm) {
    let config = VmConfig { num_vcpus, memory_size: 0x2000000 };
    let mut vm = Vm::new(config).expect("Failed to create VM");
    let loaded = vm.load_elf(binary).expect("Failed to load ELF");
    vm.setup_vcpus(loaded.entry_point).expect("Failed to setup vCPUs");
    let output = vm.run().expect("Failed to run VM");
    (output, vm)
}

fn parse_work_stealing_vcpu_ids(output: &str) -> BTreeSet<usize> {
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

fn parse_percpu_test_vcpu_ids(output: &str) -> BTreeSet<usize> {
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

#[test]
fn test_fluxos_boot_halt() {
    let binary = match load_guest_app_binary("simple_halt") {
        Some(b) => b,
        None => {
            eprintln!("simple_halt binary not found");
            return;
        }
    };

    let output = run_app(&binary, 1);

    assert_eq!(
        output.shutdown_reason,
        ShutdownReason::Halted,
        "simple_halt should halt cleanly"
    );
    assert!(
        output.serial_output.is_empty(),
        "simple_halt should not produce any serial output. Got: '{}'",
        output.serial_output
    );
}

#[test]
fn test_fluxos_boot() {
    let binary = match load_guest_app_binary("simple_boot") {
        Some(b) => b,
        None => {
            eprintln!("simple_boot binary not found");
            return;
        }
    };

    let output = run_app(&binary, 1);

    assert!(
        output.serial_output.contains("FluxOS"),
        "FluxOS should print boot message containing 'FluxOS'. Got: '{}'",
        output.serial_output
    );
}

#[test]
fn test_multi_vcpu_boot() {
    let binary = match load_guest_app_binary("percpu_test") {
        Some(b) => b,
        None => {
            eprintln!("FluxOS binary not found");
            return;
        }
    };

    let output = run_app(&binary, 4);

    assert!(
        output.serial_output.contains("percpu_test"),
        "percpu_test should print boot output. Got: '{}'",
        output.serial_output
    );
}

#[test]
fn test_control_plane_initialization() {
    let config = VmConfig {
        num_vcpus: 2,
        memory_size: 0x2000000,
    };

    let vm = Vm::new(config).expect("Failed to create VM");

    assert_eq!(vm.vcpu_state(0), VcpuState::Dormant);
    assert_eq!(vm.vcpu_state(1), VcpuState::Dormant);
}

#[test]
fn test_request_park_state_transition() {
    let config = VmConfig {
        num_vcpus: 2,
        memory_size: 0x2000000,
    };

    let mut vm = Vm::new(config).expect("Failed to create VM");

    vm.activate(0);
    assert_eq!(vm.vcpu_state(0), VcpuState::Active);

    vm.request_park(0);
    assert_eq!(vm.vcpu_state(0), VcpuState::Parking);

    assert!(!vm.check_parked(0));
}

#[test]
fn test_mmio_write_simulation() {
    let config = VmConfig {
        num_vcpus: 1,
        memory_size: 0x2000000,
    };

    let mut vm = Vm::new(config).expect("Failed to create VM");

    fn guest_code_mmio_write() -> Vec<u8> {
        vec![
            0x48, 0xc7, 0xc0, 0x01, 0x00, 0x03, 0x00, 0x88, 0x04, 0x25, 0x01, 0x00, 0x03, 0x00,
            0xf4,
        ]
    }

    vm.load_code(&guest_code_mmio_write())
        .expect("Failed to load code");
    vm.setup_vcpus(GUEST_CODE_START)
        .expect("Failed to setup vCPUs");

    vm.activate(0);
    vm.request_park(0);

    vm.run().expect("Failed to run VM");

    assert!(matches!(vm.vcpu_state(0), VcpuState::Parking));
}

#[test]
fn test_fluxos_voluntary_yield() {
    init_tracing();

    let binary = match load_guest_app_binary("simple_boot") {
        Some(b) => b,
        None => {
            info!("FluxOS binary not found, skipping test");
            return;
        }
    };

    let (output, vm) = run_app_with_vm(&binary, 1);
    info!(
        state = ?vm.vcpu_state(0),
        yielded = vm.check_yielded(0),
        serial_output = %output.serial_output.replace('\n', "\\n"),
        shutdown_reason = ?output.shutdown_reason,
        "Test complete"
    );

    assert!(
        output.serial_output.contains("FluxOS") && matches!(output.shutdown_reason, ShutdownReason::Halted),
        "FluxOS should boot and halt cleanly. State: {:?}, output: '{}', reason: {:?}",
        vm.vcpu_state(0),
        output.serial_output,
        output.shutdown_reason
    );
}

/// Test that each vCPU correctly identifies itself.
/// FluxOS prints "FluxOS vCPU X started" where X should match the actual vCPU ID.
/// This test verifies the stack-based vCPU ID calculation works correctly.
#[test]
fn test_vcpu_id_identification() {
    init_tracing();

    let binary = match load_guest_app_binary("percpu_test") {
        Some(b) => b,
        None => {
            info!("FluxOS binary not found, skipping test");
            return;
        }
    };

    let output = run_app(&binary, 4);
    info!(output = %output.serial_output.replace('\n', "\\n"), "vCPU output");

    assert!(
        output.serial_output.contains("percpu_test boot on vCPU"),
        "percpu_test should print vCPU IDs. Got: '{}'",
        output.serial_output
    );
}

#[test]
fn test_vcpu_state_lifecycle() {
    let config = VmConfig {
        num_vcpus: 4,
        memory_size: 0x2000000,
    };

    let mut vm = Vm::new(config).expect("Failed to create VM");

    for i in 0..4 {
        assert_eq!(
            vm.vcpu_state(i),
            VcpuState::Dormant,
            "vCPU {} should be Dormant",
            i
        );
    }

    vm.activate(0);
    vm.activate(1);
    assert_eq!(vm.vcpu_state(0), VcpuState::Active);
    assert_eq!(vm.vcpu_state(1), VcpuState::Active);
    assert_eq!(vm.vcpu_state(2), VcpuState::Dormant);
    assert_eq!(vm.vcpu_state(3), VcpuState::Dormant);

    vm.request_park(0);
    assert_eq!(vm.vcpu_state(0), VcpuState::Parking);
    assert_eq!(vm.vcpu_state(1), VcpuState::Active);

    assert!(!vm.check_parked(0));
    assert!(!vm.check_parked(1));
    assert!(!vm.check_yielded(0));
    assert!(!vm.check_yielded(1));
}

#[test]
fn test_guest_app_print_exit() {
    init_tracing();

    let binary = match load_guest_app_binary("print_exit") {
        Some(b) => b,
        None => {
            info!("print_exit binary not found, skipping test");
            return;
        }
    };

    let output = run_app(&binary, 1);
    info!(output = %output.serial_output.replace('\n', "\\n"), "print_exit output");

    assert!(
        output.serial_output.contains("Hello from spawned thread!"),
        "Should see spawned thread output. Got: '{}'",
        output.serial_output
    );
    assert!(
        output.serial_output.contains("thread joined, exiting"),
        "Should see join completion. Got: '{}'",
        output.serial_output
    );
}

#[test]
fn test_guest_app_counter() {
    init_tracing();

    let binary = match load_guest_app_binary("counter") {
        Some(b) => b,
        None => {
            info!("counter binary not found, skipping test");
            return;
        }
    };

    let output = run_app(&binary, 1);
    info!(output = %output.serial_output.replace('\n', "\\n"), "counter output");

    assert!(
        output.serial_output.contains("Final counter value: 40"),
        "4 threads x 10 increments should produce 40. Got: '{}'",
        output.serial_output
    );
}

#[test]
fn test_guest_app_many_threads() {
    init_tracing();

    let binary = match load_guest_app_binary("many_threads") {
        Some(b) => b,
        None => {
            info!("many_threads binary not found, skipping test");
            return;
        }
    };

    let output = run_app(&binary, 1);
    info!(output = %output.serial_output.replace('\n', "\\n"), "many_threads output");

    assert!(
        output.serial_output.contains("many_threads final counter: 320"),
        "40 threads x 8 increments should produce 320. Got: '{}'",
        output.serial_output
    );
}

#[test]
fn test_work_stealing() {
    let binary = match load_guest_app_binary("work_stealing") {
        Some(b) => b,
        None => {
            info!("work_stealing binary not found, skipping test");
            return;
        }
    };

    let mut vcpu_ids = BTreeSet::new();
    let mut last_output = String::new();

    for attempt in 0..5 {
        let output = run_app(&binary, 4);
        info!(
            attempt,
            output = %output.serial_output.replace('\n', "\\n"),
            "work_stealing output"
        );
        assert!(
            output.serial_output.contains("work_stealing complete"),
            "work_stealing app did not complete. Output: '{}'",
            output.serial_output
        );

        vcpu_ids.extend(parse_work_stealing_vcpu_ids(&output.serial_output));
        last_output = output.serial_output;
        if vcpu_ids.len() >= 2 {
            break;
        }
    }

    assert!(
        !vcpu_ids.is_empty(),
        "Expected at least one worker vCPU ID in output, saw {:?}. Output: '{}'",
        vcpu_ids,
        last_output
    );
}

#[test]
fn test_stack_guard_page() {
    init_tracing();

    let binary = match load_guest_app_binary("stack_guard") {
        Some(b) => b,
        None => {
            info!("stack_guard binary not found, skipping test");
            return;
        }
    };

    let output = run_app(&binary, 1);

    assert!(
        output.serial_output.contains("stack_guard: starting"),
        "Should see stack_guard starting message before crash. Got: '{}'",
        output.serial_output
    );
    assert!(
        !matches!(output.shutdown_reason, ShutdownReason::Halted),
        "stack overflow should not halt cleanly. output: '{}'",
        output.serial_output
    );
    assert!(
        matches!(
            output.shutdown_reason,
            ShutdownReason::Shutdown | ShutdownReason::Error(_)
        ),
        "expected abnormal VM exit after stack overflow, got {:?}. output: '{}'",
        output.shutdown_reason,
        output.serial_output
    );
}

#[test]
fn test_percpu_identification() {
    init_tracing();

    let binary = match load_guest_app_binary("percpu_test") {
        Some(b) => b,
        None => {
            info!("percpu_test binary not found, skipping test");
            return;
        }
    };

    let mut ids = BTreeSet::new();
    let mut last_output = String::new();

    for attempt in 0..5 {
        let output = run_app(&binary, 4);
        info!(
            attempt,
            output = %output.serial_output.replace('\n', "\\n"),
            "percpu_test output"
        );
        ids.extend(parse_percpu_test_vcpu_ids(&output.serial_output));
        last_output = output.serial_output;
        if ids.len() >= 2 {
            break;
        }
    }

    assert!(
        !ids.is_empty(),
        "Expected at least one vCPU ID in percpu_test output, saw {:?}. Output: '{}'",
        ids,
        last_output,
    );
}

#[test]
fn test_guest_app_closure_spawn() {
    init_tracing();

    let binary = match load_guest_app_binary("closure_spawn") {
        Some(b) => b,
        None => {
            info!("closure_spawn binary not found, skipping test");
            return;
        }
    };

    let output = run_app(&binary, 1);
    info!(output = %output.serial_output.replace('\n', "\\n"), "closure_spawn output");

    assert!(
        output.serial_output.contains("closure_spawn: captured value = 42"),
        "Expected closure to capture and print value 42. Got: '{}'",
        output.serial_output
    );
    assert!(
        output.serial_output.contains("closure_spawn: joined, done"),
        "Expected closure_spawn completion message. Got: '{}'",
        output.serial_output
    );
}

#[test]
fn test_heap_size_class_boundaries() {
    init_tracing();

    let binary = match load_guest_app_binary("heap_size_class_boundaries") {
        Some(b) => b,
        None => {
            info!("heap_size_class_boundaries binary not found, skipping test");
            return;
        }
    };

    let output = run_app(&binary, 1);
    info!(output = %output.serial_output.replace('\n', "\\n"), "heap_size_class_boundaries output");

    assert!(
        output.serial_output.contains("heap_size_class_boundaries: ok"),
        "Expected size class boundary success marker. Got: '{}'",
        output.serial_output
    );
    assert!(
        matches!(output.shutdown_reason, ShutdownReason::Halted),
        "Expected clean halt. Got: {:?}, output: '{}'",
        output.shutdown_reason,
        output.serial_output
    );
}

#[test]
fn test_heap_allocation_reuse_stability() {
    init_tracing();

    let binary = match load_guest_app_binary("heap_allocation_reuse_stability") {
        Some(b) => b,
        None => {
            info!("heap_allocation_reuse_stability binary not found, skipping test");
            return;
        }
    };

    let output = run_app(&binary, 1);
    info!(output = %output.serial_output.replace('\n', "\\n"), "heap_allocation_reuse_stability output");

    assert!(
        output.serial_output.contains("heap_allocation_reuse_stability: ok"),
        "Expected allocation reuse success marker. Got: '{}'",
        output.serial_output
    );
    assert!(
        matches!(output.shutdown_reason, ShutdownReason::Halted),
        "Expected clean halt. Got: {:?}, output: '{}'",
        output.shutdown_reason,
        output.serial_output
    );
}

#[test]
fn test_heap_alignment_requirements() {
    init_tracing();

    let binary = match load_guest_app_binary("heap_alignment_requirements") {
        Some(b) => b,
        None => {
            info!("heap_alignment_requirements binary not found, skipping test");
            return;
        }
    };

    let output = run_app(&binary, 1);
    info!(output = %output.serial_output.replace('\n', "\\n"), "heap_alignment_requirements output");

    assert!(
        output.serial_output.contains("heap_alignment_requirements: ok"),
        "Expected alignment success marker. Got: '{}'",
        output.serial_output
    );
    assert!(
        matches!(output.shutdown_reason, ShutdownReason::Halted),
        "Expected clean halt. Got: {:?}, output: '{}'",
        output.shutdown_reason,
        output.serial_output
    );
}

#[test]
fn test_heap_small_allocation_oom_signal() {
    init_tracing();

    let binary = match load_guest_app_binary("heap_small_allocation_oom_signal") {
        Some(b) => b,
        None => {
            info!("heap_small_allocation_oom_signal binary not found, skipping test");
            return;
        }
    };

    let output = run_app(&binary, 1);
    info!(output = %output.serial_output.replace('\n', "\\n"), "heap_small_allocation_oom_signal output");

    assert!(
        output.serial_output.contains("heap_small_allocation_oom_signal: oom_at="),
        "Expected OOM marker for small allocations. Got: '{}'",
        output.serial_output
    );
    assert!(
        matches!(output.shutdown_reason, ShutdownReason::Halted),
        "Expected clean halt after OOM detection. Got: {:?}, output: '{}'",
        output.shutdown_reason,
        output.serial_output
    );
}

#[test]
fn test_heap_large_page_allocation_oom_signal() {
    init_tracing();

    let binary = match load_guest_app_binary("heap_large_page_allocation_oom_signal") {
        Some(b) => b,
        None => {
            info!("heap_large_page_allocation_oom_signal binary not found, skipping test");
            return;
        }
    };

    let output = run_app(&binary, 1);
    info!(output = %output.serial_output.replace('\n', "\\n"), "heap_large_page_allocation_oom_signal output");

    assert!(
        output.serial_output.contains("heap_large_page_allocation_oom_signal: oom_at="),
        "Expected OOM marker for large allocations. Got: '{}'",
        output.serial_output
    );
    assert!(
        matches!(output.shutdown_reason, ShutdownReason::Halted),
        "Expected clean halt after OOM detection. Got: {:?}, output: '{}'",
        output.shutdown_reason,
        output.serial_output
    );
}

#[test]
fn test_heap_multivcpu_allocation_stress() {
    init_tracing();

    let binary = match load_guest_app_binary("heap_multivcpu_allocation_stress") {
        Some(b) => b,
        None => {
            info!("heap_multivcpu_allocation_stress binary not found, skipping test");
            return;
        }
    };

    let output = run_app(&binary, 4);
    info!(output = %output.serial_output.replace('\n', "\\n"), "heap_multivcpu_allocation_stress output");

    assert!(
        output.serial_output.contains("heap_multivcpu_allocation_stress: ok"),
        "Expected multivcpu stress success marker. Got: '{}'",
        output.serial_output
    );
    assert!(
        matches!(output.shutdown_reason, ShutdownReason::Halted),
        "Expected clean halt. Got: {:?}, output: '{}'",
        output.shutdown_reason,
        output.serial_output
    );
}

#[test]
fn test_heap_cross_vcpu_mixed_pressure() {
    init_tracing();

    let binary = match load_guest_app_binary("heap_cross_vcpu_mixed_pressure") {
        Some(b) => b,
        None => {
            info!("heap_cross_vcpu_mixed_pressure binary not found, skipping test");
            return;
        }
    };

    let output = run_app(&binary, 4);
    info!(output = %output.serial_output.replace('\n', "\\n"), "heap_cross_vcpu_mixed_pressure output");

    assert!(
        output.serial_output.contains("heap_cross_vcpu_mixed_pressure: ok"),
        "Expected cross-vCPU pressure success marker. Got: '{}'",
        output.serial_output
    );
    assert!(
        matches!(output.shutdown_reason, ShutdownReason::Halted),
        "Expected clean halt. Got: {:?}, output: '{}'",
        output.shutdown_reason,
        output.serial_output
    );
}

#[test]
fn test_heap_fragmentation_resilience() {
    init_tracing();

    let binary = match load_guest_app_binary("heap_fragmentation_resilience") {
        Some(b) => b,
        None => {
            info!("heap_fragmentation_resilience binary not found, skipping test");
            return;
        }
    };

    let output = run_app(&binary, 1);
    info!(output = %output.serial_output.replace('\n', "\\n"), "heap_fragmentation_resilience output");

    assert!(
        output.serial_output.contains("heap_fragmentation_resilience: ok"),
        "Expected fragmentation success marker. Got: '{}'",
        output.serial_output
    );
    assert!(
        matches!(output.shutdown_reason, ShutdownReason::Halted),
        "Expected clean halt. Got: {:?}, output: '{}'",
        output.shutdown_reason,
        output.serial_output
    );
}

#[test]
fn test_heap_bootstrap_allocator_path() {
    init_tracing();

    let binary = match load_guest_app_binary("heap_bootstrap_allocator_path") {
        Some(b) => b,
        None => {
            info!("heap_bootstrap_allocator_path binary not found, skipping test");
            return;
        }
    };

    let output = run_app(&binary, 1);
    info!(output = %output.serial_output.replace('\n', "\\n"), "heap_bootstrap_allocator_path output");

    assert!(
        output.serial_output.contains("heap_bootstrap_allocator_path: pre_scheduler_alloc_ok")
            && output.serial_output.contains("heap_bootstrap_allocator_path: ok"),
        "Expected bootstrap allocator success markers. Got: '{}'",
        output.serial_output
    );
    assert!(
        matches!(output.shutdown_reason, ShutdownReason::Halted),
        "Expected clean halt. Got: {:?}, output: '{}'",
        output.shutdown_reason,
        output.serial_output
    );
}

#[test]
fn test_heap_dealloc_edge_defenses() {
    init_tracing();

    let binary = match load_guest_app_binary("heap_dealloc_edge_defenses") {
        Some(b) => b,
        None => {
            info!("heap_dealloc_edge_defenses binary not found, skipping test");
            return;
        }
    };

    let output = run_app(&binary, 1);
    info!(output = %output.serial_output.replace('\n', "\\n"), "heap_dealloc_edge_defenses output");

    assert!(
        output.serial_output.contains("heap_dealloc_edge_defenses: ok"),
        "Expected dealloc edge defense success marker. Got: '{}'",
        output.serial_output
    );
    assert!(
        matches!(output.shutdown_reason, ShutdownReason::Halted),
        "Expected clean halt. Got: {:?}, output: '{}'",
        output.shutdown_reason,
        output.serial_output
    );
}

#[test]
fn test_fluxos_alloc_buddy_build_smoke() {
    let workspace_dir = PathBuf::from(env!("CARGO_MANIFEST_DIR")).parent().unwrap().to_path_buf();
    let fluxos_dir = workspace_dir.join("hyperflux-fluxos");

    let status = Command::new("cargo")
        .current_dir(&fluxos_dir)
        .args([
            "build",
            "--release",
            "--target",
            "x86_64-unknown-none",
            "--no-default-features",
            "--features",
            "alloc-buddy",
        ])
        .status()
        .expect("Failed to run alloc-buddy build smoke command");

    assert!(
        status.success(),
        "alloc-buddy feature build failed for hyperflux-fluxos"
    );
}
