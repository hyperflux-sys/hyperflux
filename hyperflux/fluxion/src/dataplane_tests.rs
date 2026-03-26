use std::alloc::{Layout, alloc_zeroed, dealloc};
use std::sync::Arc;
use std::sync::mpsc;

use hyperflux_vmm::control::{ControlPlane, VcpuState};
use hyperflux_vmm::orchestrator::{Orchestrator, OrchestratorConfig, ReallocationDecision};
use hyperflux_vmm::vm::VmConfig;

use super::*;

struct AlignedMemory {
    ptr: *mut u8,
    layout: Layout,
}

impl AlignedMemory {
    fn new(size: usize) -> Self {
        let layout = Layout::from_size_align(size, 64).expect("aligned layout");
        let ptr = unsafe { alloc_zeroed(layout) };
        Self { ptr, layout }
    }

    fn as_mut_ptr(&mut self) -> *mut u8 {
        self.ptr
    }
}

impl Drop for AlignedMemory {
    fn drop(&mut self) {
        unsafe { dealloc(self.ptr, self.layout) };
    }
}

struct TestVmFixture {
    vm: ManagedVm,
    _memory: AlignedMemory,
}

fn test_vm(id: VmId, tid: i32) -> TestVmFixture {
    let config = VmConfig {
        num_vcpus: 1,
        memory_size: 0x20_00000,
    };
    let mut vm = ManagedVm::new(id, config.clone()).expect("create managed vm");
    let mut memory = AlignedMemory::new(0x10_0000);

    vm.control = Arc::new(ControlPlane::new(config.num_vcpus, memory.as_mut_ptr()));
    vm.status = VmStatus::Running;
    vm.vcpu_tids = vec![tid];

    TestVmFixture {
        vm,
        _memory: memory,
    }
}

fn test_dataplane(vm_cores: Vec<usize>, vms: Vec<ManagedVm>) -> Dataplane {
    let (_tx, rx) = mpsc::channel();
    Dataplane {
        orchestrator: Orchestrator::new(OrchestratorConfig::default()),
        kflux: None,
        vms,
        next_vm_id: 0,
        vm_cores,
        cmd_rx: rx,
        dp_core: 0,
        ctrl_core: 1,
        test_hooks: DataplaneTestHooks::default(),
    }
}

#[test]
fn test_wake_vcpu_rolls_back_state_on_actuation_failure() {
    let fixture = test_vm(0, 101);
    let mut dataplane = test_dataplane(vec![2], vec![fixture.vm]);
    dataplane.test_hooks.core_affinity = Some(Arc::new(|_, _| false));

    assert!(!dataplane.wake_vcpu(0, 0, 2));
    assert_eq!(dataplane.vms[0].control.vcpu_state(0), VcpuState::Dormant);
}

#[test]
fn test_cmd_wake_failure_preserves_original_state() {
    let fixture = test_vm(0, 101);
    let mut dataplane = test_dataplane(vec![2], vec![fixture.vm]);
    dataplane.test_hooks.core_affinity = Some(Arc::new(|_, _| false));

    let response = dataplane.cmd_wake(0, 0, 2);

    assert!(!response.success);
    assert_eq!(dataplane.vms[0].control.vcpu_state(0), VcpuState::Dormant);
}

#[test]
fn test_actuate_restores_donor_when_affinity_unpin_fails() {
    let donor = test_vm(0, 101);
    let recipient = test_vm(1, 202);
    donor
        .vm
        .control
        .wake_on_core(0, 1)
        .expect("activate donor");
    let mut dataplane = test_dataplane(vec![1, 2], vec![donor.vm, recipient.vm]);
    dataplane.test_hooks.park_wait_result = Some(true);
    dataplane.test_hooks.pool_affinity = Some(Arc::new(|_, _| false));
    dataplane.test_hooks.core_affinity = Some(Arc::new(|_, _| true));

    dataplane.actuate(&ReallocationDecision {
        donor_vm: 0,
        donor_vcpu: 0,
        recipient_vm: 1,
        recipient_vcpu: 0,
        core_id: 1,
    });

    assert_eq!(dataplane.vms[0].control.vcpu_state(0), VcpuState::Active(1));
    assert_eq!(dataplane.vms[1].control.vcpu_state(0), VcpuState::Dormant);
}

#[test]
fn test_actuate_rolls_back_recipient_and_restores_donor_on_pin_failure() {
    let donor = test_vm(0, 101);
    let recipient = test_vm(1, 202);
    donor
        .vm
        .control
        .wake_on_core(0, 1)
        .expect("activate donor");
    let mut dataplane = test_dataplane(vec![1, 2], vec![donor.vm, recipient.vm]);
    dataplane.test_hooks.park_wait_result = Some(true);
    dataplane.test_hooks.pool_affinity = Some(Arc::new(|_, _| true));
    dataplane.test_hooks.core_affinity = Some(Arc::new(|tid, _| tid != 202));

    dataplane.actuate(&ReallocationDecision {
        donor_vm: 0,
        donor_vcpu: 0,
        recipient_vm: 1,
        recipient_vcpu: 0,
        core_id: 1,
    });

    assert_eq!(dataplane.vms[0].control.vcpu_state(0), VcpuState::Active(1));
    assert_eq!(dataplane.vms[1].control.vcpu_state(0), VcpuState::Dormant);
}
