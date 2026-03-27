use std::alloc::{Layout, alloc_zeroed, dealloc};
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::mpsc;
use std::sync::Once;
use std::time::{Duration, Instant};

use hyperflux_vmm::control::{ControlPlane, VcpuState};
use hyperflux_vmm::orchestrator::{
    Orchestrator, OrchestratorConfig, ReallocationDecision, VcpuMetrics, VmMetrics, VmPriorityClass,
};
use hyperflux_vmm::vm::VmConfig;
use hyperflux_vmm::VCpu;

use super::*;

static SIGUSR1_INIT: Once = Once::new();

fn install_sigusr1_handler() {
    SIGUSR1_INIT.call_once(|| unsafe {
        libc::signal(libc::SIGUSR1, libc::SIG_IGN);
    });
}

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
    test_vm_with_vcpus(id, tid, 1)
}

fn test_vm_with_vcpus(id: VmId, tid: i32, num_vcpus: usize) -> TestVmFixture {
    let config = VmConfig {
        num_vcpus,
        memory_size: 0x20_00000,
    };
    let mut vm = ManagedVm::new(id, config.clone()).expect("create managed vm");
    let mut memory = AlignedMemory::new(0x10_0000);

    vm.control = Arc::new(ControlPlane::new(config.num_vcpus, memory.as_mut_ptr()));
    vm.status = VmStatus::Running;
    vm.vcpu_tids = vec![tid; config.num_vcpus];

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

fn successful_transfer_decision() -> ReallocationDecision {
    ReallocationDecision {
        donor_vm: 0,
        donor_vcpu: 0,
        recipient_vm: 1,
        recipient_vcpu: 0,
        core_id: 1,
    }
}

fn guest_app_path(name: &str) -> Option<PathBuf> {
    let path = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .parent()
        .unwrap()
        .join(format!(
            "hyperflux-guest-apps/target/x86_64-unknown-none/release/examples/{}",
            name
        ));

    path.exists().then_some(path)
}

fn available_vm_cores(count: usize) -> Vec<usize> {
    let affinity = VCpu::get_current_affinity().expect("read current affinity");
    assert!(
        affinity.len() >= count,
        "need at least {count} available cores for live dataplane test, got {:?}",
        affinity
    );
    affinity.into_iter().take(count).collect()
}

fn serial_text(vm: &ManagedVm) -> String {
    String::from_utf8_lossy(&vm.serial_output.lock().unwrap()).into_owned()
}

fn wait_until<F>(timeout: Duration, mut predicate: F) -> bool
where
    F: FnMut() -> bool,
{
    let deadline = Instant::now() + timeout;
    while Instant::now() < deadline {
        if predicate() {
            return true;
        }
        std::thread::sleep(Duration::from_millis(1));
    }
    predicate()
}

fn wait_for_live_transfer_decision(dataplane: &Dataplane, timeout: Duration) -> ReallocationDecision {
    let deadline = Instant::now() + timeout;
    loop {
        let donor_metrics = dataplane
            .orchestrator
            .read_vm_metrics(0, VmPriorityClass::BestEffort, &dataplane.vms[0].control);
        let recipient_metrics = dataplane
            .orchestrator
            .read_vm_metrics(1, VmPriorityClass::LatencyCritical, &dataplane.vms[1].control);
        let decisions = dataplane
            .orchestrator
            .plan_reallocations(&[donor_metrics.clone(), recipient_metrics.clone()]);
        if decisions.len() == 1 {
            return decisions[0].clone();
        }
        if Instant::now() >= deadline {
            panic!(
                "timed out waiting for live dataplane transfer decision. donor_metrics={:?} recipient_metrics={:?} donor_serial='{}' recipient_serial='{}'",
                donor_metrics,
                recipient_metrics,
                serial_text(&dataplane.vms[0]),
                serial_text(&dataplane.vms[1])
            );
        }
        std::thread::sleep(Duration::from_millis(1));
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
fn test_actuate_live_affinity_transfer_completes_guest_work() {
    install_sigusr1_handler();

    let Some(donor_path) = guest_app_path("transfer_donor") else {
        return;
    };
    let Some(recipient_path) = guest_app_path("transfer_recipient") else {
        return;
    };

    let cores = available_vm_cores(4);
    let config = VmConfig {
        num_vcpus: 2,
        memory_size: 0x20_00000,
    };

    let mut donor = ManagedVm::new_with_priority(0, config.clone(), VmPriorityClass::BestEffort)
        .expect("create donor vm");
    donor
        .boot_with_active_vcpus(&donor_path, None, &[(0, cores[0]), (1, cores[1])])
        .expect("boot donor vm");

    let mut recipient =
        ManagedVm::new_with_priority(1, config, VmPriorityClass::LatencyCritical)
            .expect("create recipient vm");
    recipient
        .boot_with_active_vcpus(&recipient_path, None, &[(0, cores[2]), (1, cores[3])])
        .expect("boot recipient vm");

    let mut dataplane = test_dataplane(cores.clone(), vec![donor, recipient]);
    dataplane.orchestrator = Orchestrator::new(OrchestratorConfig {
        queue_delay_grant_threshold_ns: 1,
        queue_delay_reclaim_threshold_ns: 1_000_000,
        min_hold_time: Duration::ZERO,
        ..Default::default()
    });

    assert!(
        wait_until(Duration::from_secs(2), || {
            serial_text(&dataplane.vms[0]).contains("transfer_donor: armed")
        }),
        "donor did not arm. Serial: '{}'",
        serial_text(&dataplane.vms[0])
    );
    assert!(
        wait_until(Duration::from_secs(2), || {
            serial_text(&dataplane.vms[1]).contains("transfer_recipient: armed")
        }),
        "recipient did not arm. Serial: '{}'",
        serial_text(&dataplane.vms[1])
    );
    assert!(
        wait_until(Duration::from_secs(2), || {
            dataplane.vms[1].control.vcpu_state(1) == VcpuState::Yielded
        }),
        "recipient secondary vCPU never reached Yielded. State: {:?}, serial: '{}'",
        dataplane.vms[1].control.vcpu_state(1),
        serial_text(&dataplane.vms[1])
    );

    std::thread::sleep(Duration::from_millis(50));
    assert!(
        !serial_text(&dataplane.vms[1]).contains("transfer_recipient: worker on vCPU 1"),
        "recipient made secondary-vCPU progress before live dataplane transfer. Serial: '{}'",
        serial_text(&dataplane.vms[1])
    );

    let decision = wait_for_live_transfer_decision(&dataplane, Duration::from_secs(5));
    assert_eq!(decision.donor_vm, 0);
    assert_eq!(decision.recipient_vm, 1);
    assert_eq!(decision.recipient_vcpu, 1);

    dataplane.actuate(&decision);

    assert!(
        wait_until(Duration::from_secs(5), || {
            serial_text(&dataplane.vms[1]).contains("transfer_recipient: worker on vCPU 1")
        }),
        "recipient never resumed work on vCPU 1 after live dataplane transfer. State: {:?}, serial: '{}'",
        dataplane.vms[1].control.vcpu_state(1),
        serial_text(&dataplane.vms[1])
    );
    assert!(
        wait_until(Duration::from_secs(10), || {
            serial_text(&dataplane.vms[1]).contains("transfer_recipient: done")
        }),
        "recipient never completed after live dataplane transfer. State: {:?}, serial: '{}'",
        dataplane.vms[1].control.vcpu_state(1),
        serial_text(&dataplane.vms[1])
    );
}

#[test]
fn test_actuate_success_matches_final_states_for_affinity_and_kflux() {
    for use_kflux in [false, true] {
        let donor = test_vm(0, 101);
        let recipient = test_vm(1, 202);
        donor.vm.control.wake_on_core(0, 1).expect("activate donor");
        let mut dataplane = test_dataplane(vec![1, 2], vec![donor.vm, recipient.vm]);
        dataplane.test_hooks.park_wait_result = Some(true);

        if use_kflux {
            dataplane.test_hooks.force_kflux = true;
            dataplane.test_hooks.kflux_activate = Some(Arc::new(|_, _| true));
        } else {
            dataplane.test_hooks.pool_affinity = Some(Arc::new(|_, _| true));
            dataplane.test_hooks.core_affinity = Some(Arc::new(|_, _| true));
        }

        dataplane.actuate(&successful_transfer_decision());

        assert_eq!(
            dataplane.vms[0].control.vcpu_state(0),
            VcpuState::Parked,
            "donor should park in both actuation modes"
        );
        assert_eq!(
            dataplane.vms[1].control.vcpu_state(0),
            VcpuState::Active(1),
            "recipient should become active on the transferred core in both actuation modes"
        );
    }
}

#[test]
fn test_actuate_kflux_timeout_rolls_back_recipient_and_restores_donor() {
    let donor = test_vm(0, 101);
    let recipient = test_vm(1, 202);
    donor.vm.control.wake_on_core(0, 1).expect("activate donor");
    let mut dataplane = test_dataplane(vec![1, 2], vec![donor.vm, recipient.vm]);
    dataplane.test_hooks.force_kflux = true;
    dataplane.test_hooks.kflux_activate = Some(Arc::new(|_, _| true));
    dataplane.test_hooks.park_wait_result = Some(false);

    dataplane.actuate(&successful_transfer_decision());

    assert_eq!(dataplane.vms[0].control.vcpu_state(0), VcpuState::Active(1));
    assert_eq!(dataplane.vms[1].control.vcpu_state(0), VcpuState::Dormant);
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
    donor.vm.control.wake_on_core(0, 1).expect("activate donor");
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
    donor.vm.control.wake_on_core(0, 1).expect("activate donor");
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

#[test]
fn test_cmd_create_persists_priority_in_list_surface() {
    let mut dataplane = test_dataplane(vec![1, 2], Vec::new());

    let response = dataplane.cmd_create(2, 64, VmPriorityClass::LatencyCritical);
    assert!(response.success);

    let listed = dataplane.cmd_list();
    let data = listed.data.expect("list payload");
    let vms = data.as_array().expect("vm list");
    assert_eq!(vms.len(), 1);
    assert_eq!(vms[0]["priority"], "latency_critical");
}

#[test]
fn test_cmd_metrics_includes_vm_priority() {
    let fixture = test_vm(0, 101);
    let mut dataplane = test_dataplane(vec![1, 2], vec![fixture.vm]);
    dataplane.vms[0].priority = VmPriorityClass::LatencyCritical;

    let response = dataplane.cmd_metrics(Some(0));
    assert!(response.success);

    let data = response.data.expect("metrics payload");
    let metrics = data.as_array().expect("metrics list");
    assert_eq!(metrics.len(), 1);
    assert_eq!(metrics[0]["priority"], "latency_critical");
}

#[test]
fn test_wake_stranded_vms_prioritizes_latency_critical_vm_for_free_core() {
    let best_effort = test_vm_with_vcpus(0, 101, 2);
    let latency_critical = test_vm_with_vcpus(1, 202, 2);
    let mut dataplane = test_dataplane(vec![7], vec![best_effort.vm, latency_critical.vm]);
    dataplane.test_hooks.core_affinity = Some(Arc::new(|_, _| true));

    let metrics = vec![
        VmMetrics::from_vcpus_with_priority(
            0,
            VmPriorityClass::BestEffort,
            vec![
                VcpuMetrics {
                    vcpu_id: 0,
                    state: VcpuState::Parked,
                    core_id: None,
                    runqueue_depth: 6,
                    queue_delay_ns: 0,
                    inactive_queue_delay_ns: 55_000,
                    yield_count: 0,
                    steal_count: 0,
                },
                VcpuMetrics {
                    vcpu_id: 1,
                    state: VcpuState::Dormant,
                    core_id: None,
                    ..Default::default()
                },
            ],
        ),
        VmMetrics::from_vcpus_with_priority(
            1,
            VmPriorityClass::LatencyCritical,
            vec![
                VcpuMetrics {
                    vcpu_id: 0,
                    state: VcpuState::Parked,
                    core_id: None,
                    runqueue_depth: 2,
                    queue_delay_ns: 0,
                    inactive_queue_delay_ns: 15_000,
                    yield_count: 0,
                    steal_count: 0,
                },
                VcpuMetrics {
                    vcpu_id: 1,
                    state: VcpuState::Dormant,
                    core_id: None,
                    ..Default::default()
                },
            ],
        ),
    ];

    dataplane.wake_stranded_vms(&metrics);

    assert_eq!(dataplane.vms[0].control.vcpu_state(0), VcpuState::Dormant);
    assert_eq!(dataplane.vms[0].control.vcpu_state(1), VcpuState::Dormant);
    assert_eq!(dataplane.vms[1].control.vcpu_state(0), VcpuState::Active(7));
    assert_eq!(dataplane.vms[1].control.vcpu_state(1), VcpuState::Dormant);
}
