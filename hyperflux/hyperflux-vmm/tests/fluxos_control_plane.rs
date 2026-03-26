use hyperflux_common::GUEST_CODE_START;
use hyperflux_vmm::{ShutdownReason, VcpuState, Vm, VmConfig};
use tracing::info;

mod common;
use common::{init_tracing, load_guest_app_binary, run_app, run_app_with_vm};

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
    assert_eq!(vm.vcpu_state(0), VcpuState::Active(0));

    vm.request_park(0);
    assert_eq!(vm.vcpu_state(0), VcpuState::Parking(0));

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

    assert!(matches!(vm.vcpu_state(0), VcpuState::Parking(_)));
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
        output.serial_output.contains("FluxOS")
            && matches!(output.shutdown_reason, ShutdownReason::Halted),
        "FluxOS should boot and halt cleanly. State: {:?}, output: '{}', reason: {:?}",
        vm.vcpu_state(0),
        output.serial_output,
        output.shutdown_reason
    );
}

#[test]
fn test_fluxos_publishes_live_queue_delay_under_runnable_pressure() {
    init_tracing();

    let binary = match load_guest_app_binary("control_metrics_probe") {
        Some(b) => b,
        None => {
            info!("control_metrics_probe binary not found, skipping test");
            return;
        }
    };

    let (output, vm) = run_app_with_vm(&binary, 1);
    info!(
        serial_output = %output.serial_output.replace('\n', "\\n"),
        shutdown_reason = ?output.shutdown_reason,
        "queue_delay live publication probe complete"
    );

    assert!(
        matches!(
            output.shutdown_reason,
            ShutdownReason::Shutdown | ShutdownReason::Error(_)
        ),
        "control_metrics_probe should terminate after observing live pressure. Output: '{}', reason: {:?}",
        output.serial_output,
        output.shutdown_reason
    );
    assert!(
        output
            .serial_output
            .contains("control_metrics_probe: queue_delay_ns="),
        "probe should report a non-zero queue delay. Output: '{}'",
        output.serial_output
    );

    let metrics = vm.control.read_metrics_snapshot(0);
    let timing = vm.control.read_timing_snapshot(0);
    assert!(metrics.queue_delay_ns > 0, "queue_delay_ns should be live");
    assert!(
        metrics.runqueue_depth > 0,
        "probe should halt while runnable work is still queued"
    );
    assert!(
        timing.inactive_queue_delay_ns > 0,
        "inactive_queue_delay_ns should preserve the last live queue signal"
    );
    assert!(
        timing.event_seq > 0,
        "queue-delay publication should advance the timing freshness sequence"
    );
}

#[test]
fn test_fluxos_queue_delay_resets_to_zero_after_scheduler_drain() {
    init_tracing();

    let binary = match load_guest_app_binary("queue_drain_probe") {
        Some(b) => b,
        None => {
            info!("queue_drain_probe binary not found, skipping test");
            return;
        }
    };

    let (output, vm) = run_app_with_vm(&binary, 1);
    info!(
        serial_output = %output.serial_output.replace('\n', "\\n"),
        shutdown_reason = ?output.shutdown_reason,
        "queue_delay drain reset test complete"
    );

    assert!(
        matches!(output.shutdown_reason, ShutdownReason::Halted),
        "queue_drain_probe should halt cleanly. Output: '{}', reason: {:?}",
        output.serial_output,
        output.shutdown_reason
    );

    for vcpu_id in 0..1 {
        let timing = vm.control.read_timing_snapshot(vcpu_id);
        assert_eq!(
            vm.control.read_metrics_snapshot(vcpu_id).queue_delay_ns,
            0,
            "queue_delay_ns should reset to zero once the run queue drains for vCPU {}",
            vcpu_id
        );
        assert_eq!(
            timing.inactive_queue_delay_ns, 0,
            "inactive_queue_delay_ns should clear once runnable pressure drains for vCPU {}",
            vcpu_id
        );
    }
}

#[test]
fn test_fluxos_publishes_guest_local_park_timing() {
    init_tracing();

    let binary = match load_guest_app_binary("park_timing_probe") {
        Some(b) => b,
        None => {
            info!("park_timing_probe binary not found, skipping test");
            return;
        }
    };

    let config = VmConfig {
        num_vcpus: 1,
        memory_size: 0x2000000,
    };
    let mut vm = Vm::new(config).expect("Failed to create VM");
    let loaded = vm.load_elf(&binary).expect("Failed to load ELF");
    vm.setup_vcpus(loaded.entry_point)
        .expect("Failed to setup vCPUs");
    vm.activate_on_core(0, 0);
    vm.request_park(0);

    let output = vm.run().expect("Failed to run VM");
    info!(
        serial_output = %output.serial_output.replace('\n', "\\n"),
        shutdown_reason = ?output.shutdown_reason,
        state = ?vm.vcpu_state(0),
        "park timing publication probe complete"
    );

    assert!(
        matches!(output.shutdown_reason, ShutdownReason::Halted),
        "park_timing_probe should stop once the parked guest reaches HLT. Output: '{}', reason: {:?}",
        output.serial_output,
        output.shutdown_reason
    );
    assert!(
        vm.check_parked(0),
        "guest should acknowledge the park request"
    );

    let timing = vm.control.read_timing_snapshot(0);
    assert!(
        timing.last_park_latency_ns > 0,
        "guest-local park timing should be published after ParkAck"
    );
    assert!(
        timing.event_seq > 0,
        "park timing publication should advance the timing freshness sequence"
    );
}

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
    assert_eq!(vm.vcpu_state(0), VcpuState::Active(0));
    assert_eq!(vm.vcpu_state(1), VcpuState::Active(0));
    assert_eq!(vm.vcpu_state(2), VcpuState::Dormant);
    assert_eq!(vm.vcpu_state(3), VcpuState::Dormant);

    vm.request_park(0);
    assert_eq!(vm.vcpu_state(0), VcpuState::Parking(0));
    assert_eq!(vm.vcpu_state(1), VcpuState::Active(0));

    assert!(!vm.check_parked(0));
    assert!(!vm.check_parked(1));
    assert!(!vm.check_yielded(0));
    assert!(!vm.check_yielded(1));
}
