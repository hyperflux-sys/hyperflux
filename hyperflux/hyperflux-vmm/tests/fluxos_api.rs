use tracing::info;

mod common;
use common::{init_tracing, load_guest_app_binary, run_app_all_active};

fn run_guest_and_assert_marker(name: &str, vcpus: usize, marker: &str) {
    init_tracing();

    let binary = match load_guest_app_binary(name) {
        Some(b) => b,
        None => {
            info!(name, "guest binary not found, skipping test");
            return;
        }
    };

    let output = run_app_all_active(&binary, vcpus);
    info!(
        name,
        output = %output.serial_output.replace('\n', "\\n"),
        "guest output"
    );

    assert!(
        output.serial_output.contains(marker),
        "Expected marker '{}' in output. shutdown_reason={:?} output='{}'",
        marker,
        output.shutdown_reason,
        output.serial_output
    );
}

#[test]
fn test_api_thread_advisory() {
    run_guest_and_assert_marker(
        "api_thread_advisory",
        3,
        "api_thread_advisory: success active=3",
    );
}

#[test]
fn test_api_blocking_time() {
    run_guest_and_assert_marker("api_blocking_time", 1, "api_blocking_time: success");
}

#[test]
fn test_api_sync() {
    run_guest_and_assert_marker("api_sync", 1, "api_sync: success");
}

#[test]
fn test_api_channels() {
    run_guest_and_assert_marker("api_channels", 1, "api_channels: success");
}

#[test]
fn test_api_runtime_capacity() {
    run_guest_and_assert_marker("api_runtime_capacity", 2, "api_runtime_capacity: success");
}
