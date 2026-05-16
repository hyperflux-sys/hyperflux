use std::path::PathBuf;
use std::process::Command;

use hyperflux_vmm::ShutdownReason;
use tracing::info;

mod common;
use common::{init_tracing, load_guest_app_binary, run_app_all_active};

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

    let output = run_app_all_active(&binary, 1);
    info!(output = %output.serial_output.replace('\n', "\\n"), "heap_size_class_boundaries output");

    assert!(
        output
            .serial_output
            .contains("heap_size_class_boundaries: ok"),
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

    let output = run_app_all_active(&binary, 1);
    info!(output = %output.serial_output.replace('\n', "\\n"), "heap_allocation_reuse_stability output");

    assert!(
        output
            .serial_output
            .contains("heap_allocation_reuse_stability: ok"),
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

    let output = run_app_all_active(&binary, 1);
    info!(output = %output.serial_output.replace('\n', "\\n"), "heap_alignment_requirements output");

    assert!(
        output
            .serial_output
            .contains("heap_alignment_requirements: ok"),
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

    let output = run_app_all_active(&binary, 1);
    info!(output = %output.serial_output.replace('\n', "\\n"), "heap_small_allocation_oom_signal output");

    assert!(
        output
            .serial_output
            .contains("heap_small_allocation_oom_signal: oom_at="),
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

    let output = run_app_all_active(&binary, 1);
    info!(output = %output.serial_output.replace('\n', "\\n"), "heap_large_page_allocation_oom_signal output");

    assert!(
        output
            .serial_output
            .contains("heap_large_page_allocation_oom_signal: oom_at="),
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

    let output = run_app_all_active(&binary, 4);
    info!(output = %output.serial_output.replace('\n', "\\n"), "heap_multivcpu_allocation_stress output");

    assert!(
        output
            .serial_output
            .contains("heap_multivcpu_allocation_stress: ok"),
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

    let output = run_app_all_active(&binary, 4);
    info!(output = %output.serial_output.replace('\n', "\\n"), "heap_cross_vcpu_mixed_pressure output");

    assert!(
        output
            .serial_output
            .contains("heap_cross_vcpu_mixed_pressure: ok"),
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
fn test_heap_slab_live_reuse_integrity() {
    init_tracing();

    let binary = match load_guest_app_binary("heap_slab_live_reuse_integrity") {
        Some(b) => b,
        None => {
            info!("heap_slab_live_reuse_integrity binary not found, skipping test");
            return;
        }
    };

    let output = run_app_all_active(&binary, 8);
    info!(output = %output.serial_output.replace('\n', "\\n"), "heap_slab_live_reuse_integrity output");

    assert!(
        output
            .serial_output
            .contains("heap_slab_live_reuse_integrity: ok"),
        "Expected live slab reuse integrity success marker. Got: '{}'",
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

    let output = run_app_all_active(&binary, 1);
    info!(output = %output.serial_output.replace('\n', "\\n"), "heap_fragmentation_resilience output");

    assert!(
        output
            .serial_output
            .contains("heap_fragmentation_resilience: ok"),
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

    let output = run_app_all_active(&binary, 1);
    info!(output = %output.serial_output.replace('\n', "\\n"), "heap_bootstrap_allocator_path output");

    assert!(
        output
            .serial_output
            .contains("heap_bootstrap_allocator_path: pre_scheduler_alloc_ok")
            && output
                .serial_output
                .contains("heap_bootstrap_allocator_path: ok"),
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

    let output = run_app_all_active(&binary, 1);
    info!(output = %output.serial_output.replace('\n', "\\n"), "heap_dealloc_edge_defenses output");

    assert!(
        output
            .serial_output
            .contains("heap_dealloc_edge_defenses: ok"),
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
    let workspace_dir = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .parent()
        .unwrap()
        .to_path_buf();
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
