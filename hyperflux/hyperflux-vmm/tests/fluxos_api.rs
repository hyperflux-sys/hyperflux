use tracing::info;

mod common;
use common::{init_tracing, load_guest_app_binary, run_app_all_active};
use hyperflux_vmm::{Vm, VmConfig};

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

fn run_guest_with_config_and_assert_marker(name: &str, config: VmConfig, marker: &str) {
    init_tracing();

    let binary = match load_guest_app_binary(name) {
        Some(b) => b,
        None => {
            info!(name, "guest binary not found, skipping test");
            return;
        }
    };

    let mut vm = Vm::new(config).expect("Failed to create VM");
    let loaded = vm.load_elf(&binary).expect("Failed to load ELF");
    vm.setup_vcpus(loaded.entry_point)
        .expect("Failed to setup vCPUs");
    vm.activate_on_core(0, 0);
    let output = vm.run().expect("Failed to run VM");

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
fn test_api_thread_advisory_cross_queue_fifo() {
    run_guest_and_assert_marker(
        "api_thread_advisory",
        1,
        "api_thread_advisory: cross-queue-fifo success",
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

#[test]
fn test_api_runtime_config_empty() {
    run_guest_and_assert_marker("api_runtime_config", 1, "api_runtime_config: empty");
}

#[test]
fn test_api_runtime_config_populated() {
    let config = VmConfig {
        num_vcpus: 1,
        memory_size: 0x2000000,
        args: vec![
            "guest-app".to_string(),
            "--mode".to_string(),
            "serve".to_string(),
        ],
        env: vec![
            ("MODE".to_string(), "serve".to_string()),
            ("PORT".to_string(), "8080".to_string()),
        ],
        config_blob: b"guest-config-v1".to_vec(),
        ..VmConfig::default()
    };
    run_guest_with_config_and_assert_marker(
        "api_runtime_config",
        config,
        "api_runtime_config: populated",
    );
}

#[test]
fn test_api_cancellation() {
    run_guest_and_assert_marker("api_cancellation", 1, "api_cancellation: success");
}

#[test]
fn test_api_time_plus_interval() {
    run_guest_and_assert_marker(
        "api_time_plus_interval",
        1,
        "api_time_plus_interval: success",
    );
}
