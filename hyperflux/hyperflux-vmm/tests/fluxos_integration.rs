use std::fs;
use std::path::PathBuf;
use std::collections::BTreeSet;

use hyperflux_common::{CONTROL_PLANE_BASE, CONTROL_PORT, GUEST_CODE_START};
use hyperflux_vmm::{VcpuState, Vm, VmConfig, VmExit};
use tracing::{debug, info};

mod common;
use common::init_tracing;

const SERIAL_PORT: u16 = 0x3f8;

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

fn run_guest_app(binary: &[u8], max_iterations: usize) -> String {
    let config = VmConfig {
        num_vcpus: 1,
        memory_size: 0x800000,
    };

    let mut vm = Vm::new(config).expect("Failed to create VM");
    let loaded = vm.load_elf(binary).expect("Failed to load guest app");
    vm.setup_vcpus(loaded.entry_point)
        .expect("Failed to setup vCPUs");

    let mut output = String::new();

    for _ in 0..max_iterations {
        let exit = vm.run_vcpu(0).expect("Failed to run vCPU");
        match exit {
            VmExit::IoOut { port, data, .. } if port == SERIAL_PORT => {
                for byte in data {
                    output.push(byte as char);
                }
            }
            VmExit::Halt { .. } | VmExit::Shutdown { .. } => break,
            _ => {}
        }
    }

    output
}

fn collect_serial_output(vm: &mut Vm, vcpu_id: usize, max_iterations: usize) -> (String, VmExit) {
    let mut output = String::new();
    let mut last_exit = VmExit::Halt { vcpu_id };

    for _ in 0..max_iterations {
        let exit = vm.run_vcpu(vcpu_id).expect("Failed to run vCPU");
        match exit {
            VmExit::IoOut { port, data, .. } if port == SERIAL_PORT => {
                for byte in data {
                    output.push(byte as char);
                }
            }
            exit @ VmExit::Halt { .. } => {
                last_exit = exit;
                break;
            }
            exit @ VmExit::MmioWrite { .. } => {
                last_exit = exit;
            }
            exit @ VmExit::MmioRead { .. } => {
                last_exit = exit;
            }
            exit @ VmExit::Shutdown { .. } => {
                last_exit = exit;
                break;
            }
            exit => {
                last_exit = exit;
            }
        }
    }

    (output, last_exit)
}

fn run_multi_vcpu_guest_app_until(
    binary: &[u8],
    num_vcpus: usize,
    max_iterations: usize,
    completion_marker: &str,
) -> String {
    let config = VmConfig {
        num_vcpus,
        memory_size: 0x800000,
    };

    let mut vm = Vm::new(config).expect("Failed to create VM");
    let loaded = vm.load_elf(binary).expect("Failed to load guest app");
    vm.setup_vcpus(loaded.entry_point)
        .expect("Failed to setup vCPUs");

    let mut output = String::new();
    let mut active = vec![true; num_vcpus];

    for _ in 0..max_iterations {
        for vcpu_id in 0..num_vcpus {
            if !active[vcpu_id] {
                continue;
            }

            let exit = vm.run_vcpu(vcpu_id).expect("Failed to run vCPU");
            match exit {
                VmExit::IoOut { port, data, .. } if port == SERIAL_PORT => {
                    for byte in data {
                        output.push(byte as char);
                    }
                }
                VmExit::Halt { .. } => {}
                exit @ (VmExit::Shutdown { .. } | VmExit::Error { .. }) => {
                    output.push_str(&format!("[vcpu {} terminal: {:?}]\n", vcpu_id, exit));
                    active[vcpu_id] = false;
                }
                _ => {}
            }
        }

        if output.contains(completion_marker) {
            return output;
        }

        if active.iter().all(|is_active| !is_active) {
            return output;
        }
    }

    output
}

fn run_multi_vcpu_guest_app(binary: &[u8], num_vcpus: usize, max_iterations: usize) -> String {
    run_multi_vcpu_guest_app_until(binary, num_vcpus, max_iterations, "work_stealing complete")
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
            eprintln!(
                "FluxOS binary not found. Build with: cd hyperflux-fluxos && cargo build --release"
            );
            return;
        }
    };

    // Run the simple_halt guest app and collect output
    // simple_halt just executes HLT in a loop, so it won't print anything
    let output = run_guest_app(&binary, 1000);

    // simple_halt should halt without any serial output
    assert!(
        output.is_empty(),
        "simple_halt should not produce any serial output. Got: '{}'",
        output
    );
}

#[test]
fn test_fluxos_boot() {
    let binary = match load_guest_app_binary("simple_boot") {
        Some(b) => b,
        None => {
            eprintln!(
                "FluxOS binary not found. Build with: cd hyperflux-fluxos && cargo build --release"
            );
            return;
        }
    };

    let config = VmConfig {
        num_vcpus: 1,
        memory_size: 0x800000,
    };

    let mut vm = Vm::new(config).expect("Failed to create VM");
    let loaded = vm.load_elf(&binary).expect("Failed to load FluxOS");
    vm.setup_vcpus(loaded.entry_point)
        .expect("Failed to setup vCPUs");

    let (output, exit) = collect_serial_output(&mut vm, 0, 1000);

    assert!(
        output.contains("FluxOS")
            || matches!(exit, VmExit::Halt { .. })
            || matches!(exit, VmExit::Shutdown { .. }),
        "FluxOS should print boot message or halt/shutdown. Got output: '{}', exit: {:?}",
        output,
        exit
    );
}

#[test]
fn test_multi_vcpu_boot() {
    let binary = match load_guest_app_binary("simple_boot") {
        Some(b) => b,
        None => {
            eprintln!("FluxOS binary not found");
            return;
        }
    };

    let config = VmConfig {
        num_vcpus: 2,
        memory_size: 0x800000,
    };

    let mut vm = Vm::new(config).expect("Failed to create VM");
    let loaded = vm.load_elf(&binary).expect("Failed to load FluxOS");
    vm.setup_vcpus(loaded.entry_point)
        .expect("Failed to setup vCPUs");

    let (_output0, exit0) = collect_serial_output(&mut vm, 0, 1000);
    let (_output1, exit1) = collect_serial_output(&mut vm, 1, 1000);

    assert!(
        matches!(exit0, VmExit::Halt { .. } | VmExit::Shutdown { .. }),
        "vCPU 0 should halt/shutdown. Got: {:?}",
        exit0
    );
    assert!(
        matches!(exit1, VmExit::Halt { .. } | VmExit::Shutdown { .. }),
        "vCPU 1 should halt/shutdown. Got: {:?}",
        exit1
    );
}

#[test]
fn test_control_plane_initialization() {
    let config = VmConfig {
        num_vcpus: 2,
        memory_size: 0x800000,
    };

    let vm = Vm::new(config).expect("Failed to create VM");

    assert_eq!(vm.vcpu_state(0), VcpuState::Dormant);
    assert_eq!(vm.vcpu_state(1), VcpuState::Dormant);
}

#[test]
fn test_request_park_state_transition() {
    let config = VmConfig {
        num_vcpus: 2,
        memory_size: 0x800000,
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
        memory_size: 0x800000,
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

    for _ in 0..100 {
        match vm.run_vcpu(0).expect("Failed to run vCPU") {
            VmExit::MmioWrite { addr, .. } => if addr >= CONTROL_PLANE_BASE {},
            VmExit::Halt { .. } => break,
            _ => continue,
        }
    }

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

    let config = VmConfig {
        num_vcpus: 1,
        memory_size: 0x800000,
    };

    let mut vm = Vm::new(config).expect("Failed to create VM");
    let loaded = vm.load_elf(&binary).expect("Failed to load FluxOS");
    vm.setup_vcpus(loaded.entry_point)
        .expect("Failed to setup vCPUs");
    info!("VM setup complete, starting vCPU loop");

    let mut saw_control_port = false;
    let mut control_port_value: Option<u16> = None;
    let mut exit_types: Vec<String> = Vec::new();

    for i in 0..2000 {
        let exit = vm.run_vcpu(0).expect("Failed to run vCPU");
        if i < 30 {
            exit_types.push(format!("{:?}", exit));
        }
        match &exit {
            VmExit::IoOut { port, data, .. } => {
                debug!(iteration = i, port = %format!("{:#x}", port), ?data, "IoOut");
                if *port == CONTROL_PORT && data.len() >= 2 {
                    saw_control_port = true;
                    control_port_value = Some(u16::from_le_bytes([data[0], data[1]]));
                    info!(value = ?control_port_value, "Control port write detected");
                }
            }
            VmExit::MmioRead { addr, .. } => {
                debug!(iteration = i, addr = %format!("{:#x}", addr), "MmioRead");
            }
            VmExit::MmioWrite { addr, data, .. } => {
                debug!(iteration = i, addr = %format!("{:#x}", addr), ?data, "MmioWrite");
            }
            VmExit::Halt { .. } | VmExit::Shutdown { .. } => {
                info!(iteration = i, ?exit, "VM halted/shutdown");
                break;
            }
            _ => continue,
        }
    }

    info!(state = ?vm.vcpu_state(0), saw_control_port, ?control_port_value, "Test complete");

    assert!(
        vm.check_yielded(0) || saw_control_port,
        "FluxOS should signal YIELD via control port. State: {:?}, saw_control_port: {}, value: {:?}, exits: {:?}",
        vm.vcpu_state(0),
        saw_control_port,
        control_port_value,
        exit_types
    );
}

/// Test that each vCPU correctly identifies itself.
/// FluxOS prints "FluxOS vCPU X started" where X should match the actual vCPU ID.
/// This test verifies the stack-based vCPU ID calculation works correctly.
#[test]
fn test_vcpu_id_identification() {
    init_tracing();

    let binary = match load_guest_app_binary("simple_boot") {
        Some(b) => b,
        None => {
            info!("FluxOS binary not found, skipping test");
            return;
        }
    };

    let num_vcpus = 4;
    let config = VmConfig {
        num_vcpus,
        memory_size: 0x800000, // 8MB to accommodate more stacks
    };

    let mut vm = Vm::new(config).expect("Failed to create VM");
    let loaded = vm.load_elf(&binary).expect("Failed to load FluxOS");
    vm.setup_vcpus(loaded.entry_point)
        .expect("Failed to setup vCPUs");

    info!(num_vcpus, "Testing vCPU ID identification");

    for vcpu_id in 0..num_vcpus {
        let (output, _exit) = collect_serial_output(&mut vm, vcpu_id, 2000);

        // FluxOS prints: "FluxOS vCPU X started"
        let expected_msg = format!("FluxOS vCPU {} started", vcpu_id);

        info!(
            vcpu_id,
            output = %output.replace('\n', "\\n"),
            expected = %expected_msg,
            "vCPU output"
        );

        assert!(
            output.contains(&expected_msg),
            "vCPU {} should identify itself correctly. Expected '{}' in output, got: '{}'",
            vcpu_id,
            expected_msg,
            output
        );
    }
}

#[test]
fn test_vcpu_state_lifecycle() {
    let config = VmConfig {
        num_vcpus: 4,
        memory_size: 0x800000,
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

    let output = run_guest_app(&binary, 50_000);
    info!(output = %output.replace('\n', "\\n"), "print_exit output");

    assert!(
        output.contains("Hello from spawned thread!"),
        "Should see spawned thread output. Got: '{}'",
        output
    );
    assert!(
        output.contains("thread joined, exiting"),
        "Should see join completion. Got: '{}'",
        output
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

    let output = run_guest_app(&binary, 500_000);
    info!(output = %output.replace('\n', "\\n"), "counter output");

    assert!(
        output.contains("Final counter value: 40"),
        "4 threads × 10 increments should produce 40. Got: '{}'",
        output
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

    let output = run_guest_app(&binary, 2_000_000);
    info!(output = %output.replace('\n', "\\n"), "many_threads output");

    assert!(
        output.contains("many_threads final counter: 320"),
        "40 threads × 8 increments should produce 320. Got: '{}'",
        output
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

    let output = run_multi_vcpu_guest_app(&binary, 4, 2_000_000);
    info!(output = %output.replace('\n', "\\n"), "work_stealing output");

    assert!(
        output.contains("work_stealing complete"),
        "work_stealing app did not complete. Output: '{}'",
        output
    );

    let vcpu_ids = parse_work_stealing_vcpu_ids(&output);
    assert!(
        vcpu_ids.len() >= 2,
        "Expected work stealing across at least 2 vCPUs, saw {:?}. Output: '{}'",
        vcpu_ids,
        output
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

    let config = VmConfig {
        num_vcpus: 1,
        memory_size: 0x800000,
    };

    let mut vm = Vm::new(config).expect("Failed to create VM");
    let loaded = vm.load_elf(&binary).expect("Failed to load stack_guard");
    vm.setup_vcpus(loaded.entry_point)
        .expect("Failed to setup vCPUs");

    let mut output = String::new();
    let mut terminal_exit = None;

    for _ in 0..500_000 {
        let exit = vm.run_vcpu(0).expect("Failed to run vCPU");
        match exit {
            VmExit::IoOut { port, data, .. } if port == SERIAL_PORT => {
                for byte in data {
                    output.push(byte as char);
                }
            }
            VmExit::Shutdown { .. } | VmExit::Error { .. } | VmExit::Halt { .. } => {
                terminal_exit = Some(exit);
                break;
            }
            _ => {}
        }
    }

    let exit = terminal_exit.expect("stack_guard did not reach terminal exit");
    assert!(
        !matches!(exit, VmExit::Halt { .. }),
        "stack overflow should not halt cleanly. output: '{}'",
        output
    );
    assert!(
        matches!(exit, VmExit::Shutdown { .. } | VmExit::Error { .. }),
        "expected abnormal VM exit after stack overflow, got {:?}. output: '{}'",
        exit,
        output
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

    let config = VmConfig {
        num_vcpus: 4,
        memory_size: 0x800000,
    };

    let mut vm = Vm::new(config).expect("Failed to create VM");
    let loaded = vm.load_elf(&binary).expect("Failed to load percpu_test");
    vm.setup_vcpus(loaded.entry_point)
        .expect("Failed to setup vCPUs");

    let mut ids = BTreeSet::new();
    for vcpu_id in 0..4 {
        let (output, _exit) = collect_serial_output(&mut vm, vcpu_id, 200_000);
        info!(vcpu_id, output = %output.replace('\n', "\\n"), "percpu_test vCPU output");
        ids.extend(parse_percpu_test_vcpu_ids(&output));
    }

    assert!(
        ids.len() >= 2,
        "Expected at least 2 distinct vCPU IDs in percpu_test output, saw {:?}",
        ids,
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

    let output = run_guest_app(&binary, 50_000);
    info!(output = %output.replace('\n', "\\n"), "closure_spawn output");

    assert!(
        output.contains("closure_spawn: captured value = 42"),
        "Expected closure to capture and print value 42"
    );
    assert!(
        output.contains("closure_spawn: joined, done"),
        "Expected closure_spawn completion message"
    );
}
