use hyperflux_vmm::ShutdownReason;

mod common;
use common::{load_guest_app_binary, run_app};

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
        "percpu_test should print boot output. shutdown_reason={:?} output='{}'",
        output.shutdown_reason,
        output.serial_output
    );
}
