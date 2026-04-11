use hyperflux_vmm::ShutdownReason;
use tracing::info;

mod common;
use common::{init_tracing, load_guest_app_binary, run_app_all_active};

fn run_tcache_app(name: &str, vcpus: usize, expected_marker: &str) {
    init_tracing();

    let binary = match load_guest_app_binary(name) {
        Some(b) => b,
        Option::None => {
            info!(name, "{} binary not found, skipping test", name);
            return;
        }
    };

    let output = run_app_all_active(&binary, vcpus);
    info!(output = %output.serial_output.replace('\n', "\\n"), "{} output", name);

    assert!(
        output.serial_output.contains(expected_marker),
        "Expected marker '{}' in output. Got: '{}'",
        expected_marker,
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
fn stack_reuse_test() {
    run_tcache_app("stack_reuse_test", 1, "STACK_REUSE_PASS");
}

#[test]
fn cross_vcpu_reuse_test() {
    run_tcache_app("cross_vcpu_reuse_test", 4, "CROSS_VCPU_PASS: counter=200");
}

#[test]
fn guard_page_reuse() {
    // Guard page test: stack overflow triggers fault → VM shuts down abnormally (not Halted)
    init_tracing();
    let binary = match load_guest_app_binary("stack_guard") {
        Some(b) => b,
        Option::None => {
            info!("stack_guard binary not found, skipping test");
            return;
        }
    };
    let output = run_app_all_active(&binary, 1);
    info!(output = %output.serial_output.replace('\n', "\\n"), "guard_page_reuse output");
    assert!(
        output.serial_output.contains("stack_guard: starting"),
        "Expected 'stack_guard: starting' in output. Got: '{}'",
        output.serial_output
    );
    assert!(
        matches!(
            output.shutdown_reason,
            ShutdownReason::Shutdown | ShutdownReason::Error(_)
        ),
        "Expected abnormal VM exit after guard page fault. Got: {:?}, output: '{}'",
        output.shutdown_reason,
        output.serial_output
    );
}

#[test]
fn oom_recovery() {
    run_tcache_app("oom_test", 1, "OOM_RECOVERY_PASS");
}

#[test]
fn stack_slowpath() {
    run_tcache_app("stack_slowpath_test", 1, "STACK_SLOWPATH_PASS");
}

#[test]
fn concurrent_alloc() {
    run_tcache_app("concurrent_alloc_test", 4, "CONCURRENT_ALLOC_PASS");
}

#[test]
fn stack_churn_stress() {
    run_tcache_app("stack_churn_stress_test", 2, "STACK_CHURN_PASS");
}
