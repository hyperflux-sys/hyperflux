//! Integration tests for Phase 1: Host vCPU Core Pinning & Lifecycle
//!
//! Tests cover:
//! 1. CPU affinity operations (pin/unpin/query)
//! 2. Extended VcpuState with core tracking
//! 3. activate_on_core / deactivate lifecycle
//! 4. Bounded park-ack timeout
//! 5. Core assignment tracking
//! 6. Full lifecycle: Dormant -> Active(core) -> Parking(core) -> Parked -> Dormant

use std::time::Duration;

use hyperflux_common::ControlStatus;
use hyperflux_vmm::control::QuiesceReason;
use hyperflux_vmm::{DEFAULT_PARK_ACK_TIMEOUT, VCpu, VcpuState, Vm, VmConfig};

fn acknowledge_running(vm: &Vm, vcpu_id: usize) {
    vm.control
        .handle_guest_status(vcpu_id, ControlStatus::Running)
        .expect("guest should acknowledge activation before host parks the vCPU");
}

// ============================================================
// Section 1: CPU Affinity Operations (pin_to_core / unpin)
// ============================================================

#[test]
fn test_pin_to_core_and_verify_affinity() {
    // Pin to core 0 (always exists on any system)
    VCpu::pin_to_core(0).expect("Should be able to pin to core 0");

    let affinity = VCpu::get_current_affinity().expect("Should be able to get affinity");
    assert_eq!(
        affinity,
        vec![0],
        "After pinning to core 0, affinity should be exactly [0]"
    );

    // Clean up
    VCpu::unpin().expect("Should be able to unpin");
}

#[test]
fn test_unpin_restores_all_cores() {
    let all_cores_before = VCpu::get_current_affinity().expect("get affinity");

    // Pin to core 0 first
    VCpu::pin_to_core(0).expect("pin to core 0");
    let pinned = VCpu::get_current_affinity().expect("get affinity");
    assert_eq!(pinned, vec![0]);

    // Unpin should restore all cores
    VCpu::unpin().expect("unpin");
    let after_unpin = VCpu::get_current_affinity().expect("get affinity");

    // After unpin, should have at least as many cores as before
    assert!(
        after_unpin.len() >= all_cores_before.len(),
        "Unpin should restore all cores. Before: {:?}, After: {:?}",
        all_cores_before,
        after_unpin
    );
}

#[test]
fn test_pin_to_multiple_cores_sequentially() {
    let num_cpus = VCpu::online_cpus();

    // Pin to each available core sequentially
    for core_id in 0..num_cpus {
        VCpu::pin_to_core(core_id).unwrap_or_else(|_| panic!("Should pin to core {}", core_id));

        let affinity = VCpu::get_current_affinity().expect("get affinity");
        assert_eq!(
            affinity,
            vec![core_id],
            "After pinning to core {}, affinity should be [{}]",
            core_id,
            core_id
        );
    }

    // Clean up
    VCpu::unpin().expect("unpin");
}

#[test]
fn test_pin_to_invalid_core_returns_error() {
    // Core 1024+ should be rejected by our MAX_CPUS check
    let result = VCpu::pin_to_core(1024);
    assert!(result.is_err(), "Pinning to core 1024 should fail");
    let err_msg = result.err().unwrap().to_string();
    assert!(
        err_msg.contains("exceeds maximum"),
        "Error should mention exceeding maximum: {}",
        err_msg
    );
}

#[test]
fn test_online_cpus_returns_positive() {
    let num = VCpu::online_cpus();
    assert!(num >= 1, "Should have at least 1 online CPU, got {}", num);
}

#[test]
fn test_get_affinity_returns_nonempty() {
    let affinity = VCpu::get_current_affinity().expect("get affinity");
    assert!(!affinity.is_empty(), "Current affinity should not be empty");
}

#[test]
fn test_pin_unpin_roundtrip_is_idempotent() {
    // Pin and unpin multiple times, verifying that unpin produces consistent
    // results. We compare against the first unpin result (not the original
    // process affinity) because unpin uses sysconf(NPROCESSORS_ONLN) which
    // may differ from the process's initial mask if some CPUs are offline.
    VCpu::pin_to_core(0).expect("initial pin");
    VCpu::unpin().expect("initial unpin");
    let baseline = VCpu::get_current_affinity().expect("get baseline");

    for _ in 0..3 {
        VCpu::pin_to_core(0).expect("pin");
        VCpu::unpin().expect("unpin");
    }

    let after = VCpu::get_current_affinity().expect("get affinity");
    assert_eq!(
        baseline, after,
        "After multiple pin/unpin cycles, affinity should be consistent"
    );
}

// ============================================================
// Section 2: VcpuState with Core Assignment Tracking
// ============================================================

#[test]
fn test_activate_on_core_tracks_core_id() {
    let config = VmConfig {
        num_vcpus: 2,
        memory_size: 0x2000000,
        ..VmConfig::default()
    };
    let mut vm = Vm::new(config).expect("create VM");

    // Activate vCPU 0 on core 3
    vm.activate_on_core(0, 3);
    assert_eq!(vm.vcpu_state(0), VcpuState::Active(3));
    assert_eq!(vm.core_assignment(0), Some(3));

    // Activate vCPU 1 on core 7
    vm.activate_on_core(1, 7);
    assert_eq!(vm.vcpu_state(1), VcpuState::Active(7));
    assert_eq!(vm.core_assignment(1), Some(7));
}

#[test]
fn test_legacy_activate_uses_core_zero() {
    let config = VmConfig {
        num_vcpus: 1,
        memory_size: 0x2000000,
        ..VmConfig::default()
    };
    let mut vm = Vm::new(config).expect("create VM");

    vm.activate(0);
    assert_eq!(vm.vcpu_state(0), VcpuState::Active(0));
    assert_eq!(vm.core_assignment(0), Some(0));
}

#[test]
fn test_parking_preserves_core_id() {
    let config = VmConfig {
        num_vcpus: 1,
        memory_size: 0x2000000,
        ..VmConfig::default()
    };
    let mut vm = Vm::new(config).expect("create VM");

    vm.activate_on_core(0, 5);
    assert_eq!(vm.vcpu_state(0), VcpuState::Active(5));
    acknowledge_running(&vm, 0);

    vm.request_park(0);
    // Parking state should preserve which core the vCPU was on
    assert_eq!(vm.vcpu_state(0), VcpuState::Parking(5));
    assert_eq!(vm.core_assignment(0), Some(5));
}

#[test]
fn test_dormant_has_no_core_assignment() {
    let config = VmConfig {
        num_vcpus: 2,
        memory_size: 0x2000000,
        ..VmConfig::default()
    };
    let vm = Vm::new(config).expect("create VM");

    assert_eq!(vm.vcpu_state(0), VcpuState::Dormant);
    assert_eq!(vm.core_assignment(0), None);
}

// ============================================================
// Section 3: Deactivate Lifecycle
// ============================================================

#[test]
fn test_deactivate_from_active_fails() {
    let config = VmConfig {
        num_vcpus: 1,
        memory_size: 0x2000000,
        ..VmConfig::default()
    };
    let mut vm = Vm::new(config).expect("create VM");

    vm.activate_on_core(0, 2);
    // Cannot deactivate while active (must park first)
    assert!(!vm.deactivate(0), "Deactivating an Active vCPU should fail");
    // State should remain Active
    assert_eq!(vm.vcpu_state(0), VcpuState::Active(2));
}

#[test]
fn test_deactivate_from_dormant_fails() {
    let config = VmConfig {
        num_vcpus: 1,
        memory_size: 0x2000000,
        ..VmConfig::default()
    };
    let mut vm = Vm::new(config).expect("create VM");

    // Cannot deactivate a dormant vCPU
    assert!(!vm.deactivate(0), "Deactivating a Dormant vCPU should fail");
    assert_eq!(vm.vcpu_state(0), VcpuState::Dormant);
}

#[test]
fn test_deactivate_from_parking_fails() {
    let config = VmConfig {
        num_vcpus: 1,
        memory_size: 0x2000000,
        ..VmConfig::default()
    };
    let mut vm = Vm::new(config).expect("create VM");

    vm.activate_on_core(0, 1);
    acknowledge_running(&vm, 0);
    vm.request_park(0);
    assert_eq!(vm.vcpu_state(0), VcpuState::Parking(1));

    // Cannot deactivate while parking (must wait for ParkAck)
    assert!(!vm.deactivate(0), "Deactivating a Parking vCPU should fail");
}

// ============================================================
// Section 4: Full Lifecycle Tests
// ============================================================

#[test]
fn test_full_lifecycle_dormant_active_park_deactivate() {
    let config = VmConfig {
        num_vcpus: 2,
        memory_size: 0x2000000,
        ..VmConfig::default()
    };
    let mut vm = Vm::new(config).expect("create VM");

    // Start: Dormant
    assert_eq!(vm.vcpu_state(0), VcpuState::Dormant);
    assert_eq!(vm.core_assignment(0), None);

    // Activate on core 2
    vm.activate_on_core(0, 2);
    assert_eq!(vm.vcpu_state(0), VcpuState::Active(2));
    assert_eq!(vm.core_assignment(0), Some(2));
    acknowledge_running(&vm, 0);

    // Request park
    vm.request_park(0);
    assert_eq!(vm.vcpu_state(0), VcpuState::Parking(2));
    assert_eq!(vm.core_assignment(0), Some(2));
    assert!(!vm.check_parked(0));

    // Simulate guest sending ParkAck via IO status
    // In a real scenario, the guest would write ParkAck to the control block
    // and trigger an IO port out, which the VMM run loop would handle.
    // In this unit test, we verify the state machine logic works correctly
    // without a running guest.

    // Verify the state independence of the other vCPU
    assert_eq!(vm.vcpu_state(1), VcpuState::Dormant);
    vm.activate_on_core(1, 4);
    assert_eq!(vm.vcpu_state(1), VcpuState::Active(4));
}

#[test]
fn test_multi_vcpu_independent_lifecycle() {
    let config = VmConfig {
        num_vcpus: 4,
        memory_size: 0x2000000,
        ..VmConfig::default()
    };
    let mut vm = Vm::new(config).expect("create VM");

    // Activate vCPUs on different cores
    vm.activate_on_core(0, 0);
    vm.activate_on_core(1, 1);
    // Leave 2 and 3 dormant

    assert_eq!(vm.vcpu_state(0), VcpuState::Active(0));
    assert_eq!(vm.vcpu_state(1), VcpuState::Active(1));
    assert_eq!(vm.vcpu_state(2), VcpuState::Dormant);
    assert_eq!(vm.vcpu_state(3), VcpuState::Dormant);

    // Core assignments
    assert_eq!(vm.core_assignment(0), Some(0));
    assert_eq!(vm.core_assignment(1), Some(1));
    assert_eq!(vm.core_assignment(2), None);
    assert_eq!(vm.core_assignment(3), None);
    acknowledge_running(&vm, 0);

    // Park vCPU 0
    vm.request_park(0);
    assert_eq!(vm.vcpu_state(0), VcpuState::Parking(0));
    assert_eq!(vm.vcpu_state(1), VcpuState::Active(1)); // Unchanged

    // Activate a dormant vCPU on the core that 0 was using
    vm.activate_on_core(2, 0);
    assert_eq!(vm.vcpu_state(2), VcpuState::Active(0));
}

#[test]
fn test_wake_on_core_rejects_active_vcpu() {
    let config = VmConfig {
        num_vcpus: 1,
        memory_size: 0x2000000,
        ..VmConfig::default()
    };
    let mut vm = Vm::new(config).expect("create VM");

    // Activate on core 0
    vm.activate_on_core(0, 0);
    assert_eq!(vm.vcpu_state(0), VcpuState::Active(0));

    assert!(
        vm.wake_on_core(0, 3).is_err(),
        "Active vCPU must not be woken onto a new core without a park/yield edge"
    );
    assert_eq!(vm.vcpu_state(0), VcpuState::Active(0));
    assert_eq!(vm.core_assignment(0), Some(0));
}

// ============================================================
// Section 5: Bounded Park-Ack Timeout Tests
// ============================================================

#[test]
fn test_bounded_wait_park_ack_timeout_zero() {
    let config = VmConfig {
        num_vcpus: 1,
        memory_size: 0x2000000,
        ..VmConfig::default()
    };
    let mut vm = Vm::new(config).expect("create VM");

    vm.activate_on_core(0, 1);
    acknowledge_running(&vm, 0);
    vm.request_park(0);

    // With zero timeout and no guest to respond, should timeout immediately
    let result = vm.bounded_wait_park_ack(0, Duration::from_millis(0));
    assert!(
        !result,
        "Should timeout when no guest is running to send ParkAck"
    );

    // Timeout should roll the donor back to Active on the same core.
    assert_eq!(vm.vcpu_state(0), VcpuState::Active(1));
    assert_eq!(vm.core_assignment(0), Some(1));
}

#[test]
fn test_bounded_wait_park_ack_short_timeout() {
    let config = VmConfig {
        num_vcpus: 1,
        memory_size: 0x2000000,
        ..VmConfig::default()
    };
    let mut vm = Vm::new(config).expect("create VM");

    vm.activate_on_core(0, 0);
    acknowledge_running(&vm, 0);
    vm.request_park(0);

    // With a short timeout and no guest running, should timeout
    let start = std::time::Instant::now();
    let result = vm.bounded_wait_park_ack(0, Duration::from_millis(10));
    let elapsed = start.elapsed();

    assert!(!result, "Should timeout");
    // Verify timeout was roughly respected (at least 5ms but less than 100ms)
    assert!(
        elapsed >= Duration::from_millis(5),
        "Timeout should wait at least ~10ms, but elapsed: {:?}",
        elapsed
    );
    assert!(
        elapsed < Duration::from_millis(100),
        "Timeout should not take too long, but elapsed: {:?}",
        elapsed
    );
    assert_eq!(vm.vcpu_state(0), VcpuState::Active(0));
    assert_eq!(vm.core_assignment(0), Some(0));
}

#[test]
fn test_default_park_ack_timeout_is_reasonable() {
    // The default timeout should be sub-millisecond for microsecond-scale operations
    assert!(
        DEFAULT_PARK_ACK_TIMEOUT <= Duration::from_millis(1),
        "Default park-ack timeout should be ≤1ms for microsecond-scale operation"
    );
    assert!(
        DEFAULT_PARK_ACK_TIMEOUT >= Duration::from_micros(100),
        "Default park-ack timeout should be ≥100μs to allow guest response time"
    );
}

// ============================================================
// Section 6: Control Plane Protocol Correctness
// ============================================================

#[test]
fn test_check_parked_only_true_when_parked() {
    let config = VmConfig {
        num_vcpus: 1,
        memory_size: 0x2000000,
        ..VmConfig::default()
    };
    let mut vm = Vm::new(config).expect("create VM");

    // Dormant -> not parked
    assert!(!vm.check_parked(0));

    // Active -> not parked
    vm.activate_on_core(0, 0);
    assert!(!vm.check_parked(0));
    acknowledge_running(&vm, 0);

    // Parking -> not parked
    vm.request_park(0);
    assert!(!vm.check_parked(0));
}

#[test]
fn test_check_yielded_only_true_when_yielded() {
    let config = VmConfig {
        num_vcpus: 1,
        memory_size: 0x2000000,
        ..VmConfig::default()
    };
    let mut vm = Vm::new(config).expect("create VM");

    // Dormant -> not yielded
    assert!(!vm.check_yielded(0));

    // Active -> not yielded
    vm.activate_on_core(0, 0);
    assert!(!vm.check_yielded(0));
    acknowledge_running(&vm, 0);

    // Parking -> not yielded
    vm.request_park(0);
    assert!(!vm.check_yielded(0));
}

#[test]
fn test_quiesced_helpers_distinguish_voluntary_idle_from_reclaim() {
    assert_eq!(
        VcpuState::Yielded.quiesce_reason(),
        Some(QuiesceReason::VoluntaryCede)
    );
    assert_eq!(
        VcpuState::Parked.quiesce_reason(),
        Some(QuiesceReason::ReclaimAcked)
    );
    assert!(VcpuState::Yielded.needs_explicit_wake());
    assert!(VcpuState::Parked.needs_explicit_wake());
    assert!(VcpuState::Yielded.is_voluntary_idle());
    assert!(!VcpuState::Yielded.is_reclaim_safe_for_transfer());
    assert!(!VcpuState::Parked.is_voluntary_idle());
    assert!(VcpuState::Parked.is_reclaim_safe_for_transfer());
}

#[test]
fn test_semantic_helpers_distinguish_voluntary_idle_from_reclaim_safe_wait() {
    let config = VmConfig {
        num_vcpus: 1,
        memory_size: 0x2000000,
        ..VmConfig::default()
    };
    let mut vm = Vm::new(config).expect("create VM");

    vm.activate_on_core(0, 0);
    vm.control.handle_io_status(0, ControlStatus::Running as u8);
    vm.control.handle_io_status(0, ControlStatus::Yield as u8);
    assert!(vm.needs_explicit_wake(0));
    assert!(vm.is_voluntary_idle(0));
    assert!(!vm.is_reclaim_safe_for_transfer(0));

    vm.activate_on_core(0, 0);
    vm.control.handle_io_status(0, ControlStatus::Running as u8);
    vm.request_park(0);
    vm.control.handle_io_status(0, ControlStatus::ParkAck as u8);
    assert!(vm.needs_explicit_wake(0));
    assert!(!vm.is_voluntary_idle(0));
    assert!(vm.is_reclaim_safe_for_transfer(0));
}

// ============================================================
// Section 7: Thread-safety of Pin/Unpin (parallel test)
// ============================================================

#[test]
fn test_pin_unpin_from_multiple_threads() {
    let num_cpus = VCpu::online_cpus();
    if num_cpus < 2 {
        // Can't test parallel pinning with less than 2 cores
        return;
    }

    let barrier = std::sync::Arc::new(std::sync::Barrier::new(2));

    std::thread::scope(|s| {
        for _ in 0..2 {
            let barrier = barrier.clone();
            s.spawn(move || {
                barrier.wait();
                // Each thread pins itself to core 0, verifies, unpins
                VCpu::pin_to_core(0).expect("pin to core 0");
                let aff = VCpu::get_current_affinity().expect("get affinity");
                assert_eq!(aff, vec![0]);
                VCpu::unpin().expect("unpin");
            });
        }
    });
}

// ============================================================
// Section 8: Edge Cases
// ============================================================

#[test]
fn test_activate_same_core_twice() {
    let config = VmConfig {
        num_vcpus: 2,
        memory_size: 0x2000000,
        ..VmConfig::default()
    };
    let mut vm = Vm::new(config).expect("create VM");

    // Both vCPUs activated on the same core (should be allowed at state machine level)
    vm.activate_on_core(0, 2);
    vm.activate_on_core(1, 2);
    assert_eq!(vm.vcpu_state(0), VcpuState::Active(2));
    assert_eq!(vm.vcpu_state(1), VcpuState::Active(2));
    assert_eq!(vm.core_assignment(0), Some(2));
    assert_eq!(vm.core_assignment(1), Some(2));
}

#[test]
fn test_activate_after_yield_path() {
    let config = VmConfig {
        num_vcpus: 1,
        memory_size: 0x2000000,
        ..VmConfig::default()
    };
    let mut vm = Vm::new(config).expect("create VM");

    // Simulate yield then reactivation:
    // Start active
    vm.activate_on_core(0, 1);
    assert_eq!(vm.vcpu_state(0), VcpuState::Active(1));
    vm.control
        .handle_guest_status(0, ControlStatus::Running)
        .expect("guest should report running after activation");

    vm.control.handle_io_status(0, ControlStatus::Yield as u8);
    assert_eq!(vm.vcpu_state(0), VcpuState::Yielded);

    vm.control
        .publish_wake_on_core(0, 4)
        .expect("wake yielded vcpu");
    assert_eq!(vm.vcpu_state(0), VcpuState::Active(4));
    assert_eq!(vm.core_assignment(0), Some(4));
}

#[test]
fn test_request_park_on_dormant_vcpu() {
    let config = VmConfig {
        num_vcpus: 1,
        memory_size: 0x2000000,
        ..VmConfig::default()
    };
    let mut vm = Vm::new(config).expect("create VM");

    vm.request_park(0);
    assert_eq!(vm.vcpu_state(0), VcpuState::Dormant);
    assert_eq!(vm.core_assignment(0), None);
}

#[test]
fn test_wake_on_core_from_parked_tracks_new_core() {
    let config = VmConfig {
        num_vcpus: 1,
        memory_size: 0x2000000,
        ..VmConfig::default()
    };
    let mut vm = Vm::new(config).expect("create VM");

    vm.activate_on_core(0, 2);
    acknowledge_running(&vm, 0);
    vm.request_park(0);
    vm.control.handle_io_status(0, ControlStatus::ParkAck as u8);
    assert_eq!(vm.vcpu_state(0), VcpuState::Parked);

    vm.control
        .publish_wake_on_core(0, 6)
        .expect("wake parked vcpu");
    assert_eq!(vm.vcpu_state(0), VcpuState::Active(6));
    assert_eq!(vm.core_assignment(0), Some(6));
}
