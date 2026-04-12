use std::collections::BTreeSet;

use hyperflux_vmm::ShutdownReason;
use tracing::info;

mod common;
use common::{
    init_tracing, load_guest_app_binary, parse_percpu_test_vcpu_ids, parse_work_stealing_vcpu_ids,
    run_app_all_active,
};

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

    let output = run_app_all_active(&binary, 1);
    info!(output = %output.serial_output.replace('\n', "\\n"), "print_exit output");

    assert!(
        output.serial_output.contains("Hello from spawned thread!"),
        "Should see spawned thread output. shutdown_reason={:?} output='{}'",
        output.shutdown_reason,
        output.serial_output
    );
    assert!(
        output.serial_output.contains("thread joined, exiting"),
        "Should see join completion. shutdown_reason={:?} output='{}'",
        output.shutdown_reason,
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

    let output = run_app_all_active(&binary, 1);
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

    let output = run_app_all_active(&binary, 1);
    info!(output = %output.serial_output.replace('\n', "\\n"), "many_threads output");

    assert!(
        output
            .serial_output
            .contains("many_threads final counter: 320"),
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
        let output = run_app_all_active(&binary, 4);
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
fn test_parking_recovery_probe_smoke() {
    init_tracing();

    let binary = match load_guest_app_binary("parking_recovery_probe") {
        Some(b) => b,
        None => {
            info!("parking_recovery_probe binary not found, skipping test");
            return;
        }
    };

    let output = run_app_all_active(&binary, 1);
    info!(
        output = %output.serial_output.replace('\n', "\\n"),
        "parking_recovery_probe output"
    );

    assert!(
        output
            .serial_output
            .contains("parking_recovery_probe: recovered"),
        "parking_recovery_probe should complete as a standalone guest-app smoke test. Got: '{}'",
        output.serial_output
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

    let output = run_app_all_active(&binary, 1);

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
        let output = run_app_all_active(&binary, 4);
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

    let output = run_app_all_active(&binary, 1);
    info!(output = %output.serial_output.replace('\n', "\\n"), "closure_spawn output");

    assert!(
        output
            .serial_output
            .contains("closure_spawn: captured value = 42"),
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
fn test_guest_app_notify_coordination() {
    init_tracing();

    let binary = match load_guest_app_binary("notify_coordination") {
        Some(b) => b,
        None => {
            info!("notify_coordination binary not found, skipping test");
            return;
        }
    };

    let output = run_app_all_active(&binary, 1);
    info!(
        output = %output.serial_output.replace('\n', "\\n"),
        "notify_coordination output"
    );

    assert!(
        output
            .serial_output
            .contains("notify_coordination: worker woke"),
        "notify worker never resumed. Got: '{}'",
        output.serial_output
    );
    assert!(
        output.serial_output.contains("notify_coordination: done"),
        "notify coordination app did not complete. Got: '{}'",
        output.serial_output
    );
}

#[test]
fn test_guest_app_condvar_coordination() {
    init_tracing();

    let binary = match load_guest_app_binary("condvar_coordination") {
        Some(b) => b,
        None => {
            info!("condvar_coordination binary not found, skipping test");
            return;
        }
    };

    let output = run_app_all_active(&binary, 1);
    info!(
        output = %output.serial_output.replace('\n', "\\n"),
        "condvar_coordination output"
    );

    assert!(
        output
            .serial_output
            .contains("condvar_coordination: worker woke"),
        "condvar worker never resumed. Got: '{}'",
        output.serial_output
    );
    assert!(
        output
            .serial_output
            .contains("condvar_coordination: done"),
        "condvar coordination app did not complete. Got: '{}'",
        output.serial_output
    );
}
