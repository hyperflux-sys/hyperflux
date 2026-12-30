use hyperflux_vmm::{ShutdownReason, VcpuState};

mod common;
use common::{load_guest_app_binary, run_app_all_active, run_app_with_vm_all_active};

#[test]
fn test_fluxos_boot_halt() {
    let binary = load_guest_app_binary("simple_halt");

    let output = run_app_all_active(&binary, 1);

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
    let binary = load_guest_app_binary("simple_boot");

    let output = run_app_all_active(&binary, 1);

    assert!(
        output.serial_output.contains("FluxOS"),
        "FluxOS should print boot message containing 'FluxOS'. Got: '{}'",
        output.serial_output
    );
}

#[test]
fn test_boot_keeps_statics_in_custom_sections() {
    let binary = load_guest_app_binary("custom_section_static");

    let output = run_app_all_active(&binary, 1);

    assert!(
        output
            .serial_output
            .contains("custom_section_static: value=0x1122334455667788"),
        "the static should still have its initial value after boot. Got: '{}'",
        output.serial_output
    );
}

#[test]
fn test_multi_vcpu_boot() {
    let binary = load_guest_app_binary("percpu_test");

    let (output, vm) = run_app_with_vm_all_active(&binary, 4);

    assert!(
        output.serial_output.contains("percpu_test"),
        "percpu_test should print boot output. shutdown_reason={:?} output='{}'",
        output.shutdown_reason,
        output.serial_output
    );
    for vcpu_id in 0..4 {
        assert!(
            !matches!(vm.vcpu_state(vcpu_id), VcpuState::Dormant),
            "boot helper should not leave vCPU {} in Dormant state; state was {:?}",
            vcpu_id,
            vm.vcpu_state(vcpu_id)
        );
    }
}
