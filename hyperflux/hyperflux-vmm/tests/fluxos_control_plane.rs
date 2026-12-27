use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, Once, mpsc};
use std::thread::JoinHandle;
use std::time::{Duration, Instant};

use hyperflux_common::{
    CONTROL_PLANE_BASE, CONTROL_PORT, ControlCommand, ControlStatus, GUEST_CODE_START,
};
use hyperflux_vmm::control::{ControlPlane, DEFAULT_PARK_ACK_TIMEOUT, TransitionError};
use hyperflux_vmm::orchestrator::{
    Orchestrator, OrchestratorConfig, ReallocationDecision, VmPriorityClass, VmSchedulingConfig,
};
use hyperflux_vmm::vcpu::VcpuRunResult;
use hyperflux_vmm::{ForcedPreemption, ShutdownReason, VCpu, VcpuState, Vm, VmConfig};
use tracing::info;

mod common;
use common::{
    init_tracing, load_guest_app_binary, run_app_all_active, run_app_with_vm_active_vcpus,
};

static SIGUSR1_INIT: Once = Once::new();
const LOADED_DONOR_PARK_TIMEOUT: Duration = Duration::from_millis(10);
const TEST_PROBE_PORT: u16 = 0x511;
const HIGH_CONCURRENCY_GUEST_MEMORY_SIZE: u64 = 0x40_00000;
const BATCH_STEAL_GUEST_MEMORY_SIZE: u64 = 0x80_00000;

fn acknowledge_running(vm: &Vm, vcpu_id: usize) {
    vm.control
        .handle_guest_status(vcpu_id, ControlStatus::Running)
        .expect("guest should acknowledge activation before host parks the vCPU");
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum ProbeEventKind {
    Armed = 1,
    WakeObserved = 2,
    Completed = 3,
    MovableProgress = 4,
    PinnedClosure = 5,
    PinnedAfterSleep = 6,
}

impl ProbeEventKind {
    fn from_byte(byte: u8) -> Option<Self> {
        match byte {
            1 => Some(Self::Armed),
            2 => Some(Self::WakeObserved),
            3 => Some(Self::Completed),
            4 => Some(Self::MovableProgress),
            5 => Some(Self::PinnedClosure),
            6 => Some(Self::PinnedAfterSleep),
            _ => None,
        }
    }
}

#[derive(Clone, Copy, Debug)]
struct ProbeEvent {
    vcpu_id: usize,
    kind: ProbeEventKind,
}

extern "C" fn noop_sigusr1_handler(_: i32) {}

fn install_sigusr1_handler() {
    SIGUSR1_INIT.call_once(|| unsafe {
        let mut action: libc::sigaction = std::mem::zeroed();
        action.sa_sigaction = noop_sigusr1_handler as *const () as usize;
        action.sa_flags = 0;
        libc::sigemptyset(&mut action.sa_mask);
        let rc = libc::sigaction(libc::SIGUSR1, &action, std::ptr::null_mut());
        assert_eq!(rc, 0, "install SIGUSR1 handler");
    });
}

struct InteractiveVm {
    _vm: Vm,
    control: Arc<ControlPlane>,
    serial_output: Arc<Mutex<Vec<u8>>>,
    probe_events: Arc<Mutex<Vec<ProbeEvent>>>,
    shutdown: Arc<AtomicBool>,
    forced_preemption: Arc<ForcedPreemption>,
    tids: Vec<i32>,
    handles: Vec<JoinHandle<()>>,
}

impl InteractiveVm {
    fn forced_preempt_delivery_is_coherent(control: &ControlPlane, vcpu_id: usize) -> bool {
        match control.vcpu_state(vcpu_id) {
            VcpuState::Parking(_) => control.check_command(vcpu_id) == ControlCommand::ParkRequest,
            VcpuState::Active(_) => {
                control.check_command(vcpu_id) == ControlCommand::None
                    && control.check_status(vcpu_id) == ControlStatus::Running
            }
            VcpuState::Dormant
            | VcpuState::Activating(_)
            | VcpuState::Parked
            | VcpuState::Yielded
            | VcpuState::Stopped => false,
        }
    }

    fn publish_wake(&self, vcpu_id: usize, core_id: usize) {
        self.control
            .publish_wake_on_core(vcpu_id, core_id)
            .expect("wake parked/yielded vCPU");
        self.interrupt_vcpu(vcpu_id);
    }

    fn stage_wake(&self, vcpu_id: usize, core_id: usize) {
        self.control
            .wake_on_core(vcpu_id, core_id)
            .expect("stage wake for parked/yielded vCPU");
    }

    fn complete_wake(&self, vcpu_id: usize) {
        self.control.complete_wake(vcpu_id);
        self.interrupt_vcpu(vcpu_id);
    }

    fn set_vcpu_affinity_to_core(&self, vcpu_id: usize, core_id: usize) -> std::io::Result<()> {
        self.set_vcpu_affinity(vcpu_id, &[core_id])
    }

    fn set_vcpu_affinity_to_empty(&self, vcpu_id: usize) -> std::io::Result<()> {
        self.set_vcpu_affinity(vcpu_id, &[])
    }

    fn set_vcpu_affinity(&self, vcpu_id: usize, cores: &[usize]) -> std::io::Result<()> {
        let tid = *self
            .tids
            .get(vcpu_id)
            .expect("interactive vCPU thread id should exist");
        assert!(tid > 0, "interactive vCPU thread id must be initialized");

        let mut set: libc::cpu_set_t = unsafe { std::mem::zeroed() };
        unsafe {
            libc::CPU_ZERO(&mut set);
            for &core_id in cores {
                libc::CPU_SET(core_id, &mut set);
            }
        }

        let ret =
            unsafe { libc::sched_setaffinity(tid, std::mem::size_of::<libc::cpu_set_t>(), &set) };
        if ret == 0 {
            Ok(())
        } else {
            Err(std::io::Error::last_os_error())
        }
    }

    fn interrupt_vcpu(&self, vcpu_id: usize) {
        let tid = *self
            .tids
            .get(vcpu_id)
            .expect("interactive vCPU thread id should exist");
        assert!(tid > 0, "interactive vCPU thread id must be initialized");

        unsafe {
            libc::syscall(libc::SYS_tgkill, libc::getpid(), tid, libc::SIGUSR1);
        }
    }

    fn wait_for_explicit_wake(
        vcpu_id: usize,
        observed_seq: u64,
        shutdown: &Arc<AtomicBool>,
        control: &Arc<ControlPlane>,
    ) -> bool {
        control.wait_for_wake_completion(vcpu_id, observed_seq, || shutdown.load(Ordering::Acquire))
    }

    fn build_vm_with_config(binary: &[u8], config: VmConfig) -> Vm {
        let mut vm = Vm::new(config).expect("Failed to create VM");
        let loaded = vm.load_elf(binary).expect("Failed to load ELF");
        vm.setup_vcpus(loaded.entry_point)
            .expect("Failed to setup vCPUs");
        vm
    }

    fn spawn_vcpu_threads(
        vcpus: Vec<hyperflux_vmm::VCpu>,
        control: Arc<ControlPlane>,
        serial_output: Arc<Mutex<Vec<u8>>>,
        probe_events: Arc<Mutex<Vec<ProbeEvent>>>,
        shutdown: Arc<AtomicBool>,
        forced_preemption: Arc<ForcedPreemption>,
    ) -> (Vec<i32>, Vec<JoinHandle<()>>) {
        let (tid_tx, tid_rx) = mpsc::channel();
        let mut handles = Vec::with_capacity(vcpus.len());

        for mut vcpu in vcpus {
            let control = control.clone();
            let serial_output = serial_output.clone();
            let probe_events = probe_events.clone();
            let shutdown = shutdown.clone();
            let forced_preemption = forced_preemption.clone();
            let tid_tx = tid_tx.clone();

            handles.push(
                std::thread::Builder::new()
                    .name(format!("interactive-vcpu-{}", vcpu.id()))
                    .spawn(move || {
                        let tid = unsafe { libc::syscall(libc::SYS_gettid) } as i32;
                        let _ = tid_tx.send((vcpu.id(), tid));

                        // Like Fluxion, run no guest code before the first
                        // activation. A yield that races with it cancels it.
                        let observed_seq = control.wake_completion_seq(vcpu.id());
                        if control.vcpu_state(vcpu.id()) == VcpuState::Dormant {
                            Self::wait_for_explicit_wake(
                                vcpu.id(),
                                observed_seq,
                                &shutdown,
                                &control,
                            );
                        }

                        loop {
                            if shutdown.load(Ordering::Acquire) {
                                break;
                            }

                            if forced_preemption.is_pending(vcpu.id()) {
                                if !Self::forced_preempt_delivery_is_coherent(&control, vcpu.id()) {
                                    forced_preemption.clear(vcpu.id());
                                    vcpu.request_interrupt_window(false);
                                    continue;
                                }
                                let ready = vcpu.interrupt_window_ready();
                                if !ready {
                                    vcpu.request_interrupt_window(true);
                                } else {
                                    vcpu.inject_forced_preempt_interrupt().unwrap_or_else(
                                        |error| {
                                            panic!(
                                                "failed to inject forced-preempt interrupt: {error}"
                                            )
                                        },
                                    );
                                    forced_preemption.clear(vcpu.id());
                                    vcpu.request_interrupt_window(false);
                                }
                            }

                            match vcpu.run() {
                                Ok(VcpuRunResult::Halt) => {
                                    if control.check_status(vcpu.id()) == ControlStatus::Yield {
                                        let observed_seq =
                                            control.wake_completion_seq(vcpu.id());
                                        let action =
                                            control.handle_guest_status(vcpu.id(), ControlStatus::Yield);
                                        if matches!(
                                            action,
                                            Ok(hyperflux_vmm::control::GuestStatusAction::WaitForWake)
                                        ) && Self::wait_for_explicit_wake(
                                            vcpu.id(),
                                            observed_seq,
                                            &shutdown,
                                            &control,
                                        ) {
                                            continue;
                                        }
                                    }
                                    if let Some(observed_seq) = control
                                        .needs_explicit_wake(vcpu.id())
                                        .then(|| control.wake_completion_seq(vcpu.id()))
                                        && Self::wait_for_explicit_wake(
                                            vcpu.id(),
                                            observed_seq,
                                            &shutdown,
                                            &control,
                                        )
                                    {
                                        continue;
                                    }
                                    if shutdown.load(Ordering::Acquire) {
                                        break;
                                    }
                                }
                                Ok(VcpuRunResult::IoOut { port, data }) => {
                                    if port == 0x3f8 {
                                        serial_output.lock().unwrap().extend_from_slice(&data);
                                    } else if port == TEST_PROBE_PORT && data.len() >= 2 {
                                        let value = u16::from_le_bytes([data[0], data[1]]);
                                        if let Some(kind) =
                                            ProbeEventKind::from_byte((value & 0xFF) as u8)
                                        {
                                            probe_events.lock().unwrap().push(ProbeEvent {
                                                vcpu_id: (value >> 8) as usize,
                                                kind,
                                            });
                                        }
                                    } else if port == CONTROL_PORT && data.len() >= 2 {
                                        let value = u16::from_le_bytes([data[0], data[1]]);
                                        let guest_vcpu_id = (value >> 8) as usize;
                                        let status = (value & 0xFF) as u8;
                                        let observed_seq =
                                            control.wake_completion_seq(guest_vcpu_id);
                                        let action = control.handle_io_status(guest_vcpu_id, status);
                                        if guest_vcpu_id == vcpu.id()
                                            && matches!(
                                                action,
                                                hyperflux_vmm::control::GuestStatusAction::WaitForWake
                                            )
                                        {
                                            let _ = Self::wait_for_explicit_wake(
                                                vcpu.id(),
                                                observed_seq,
                                                &shutdown,
                                                &control,
                                            );
                                        }
                                    }
                                }
                                Ok(VcpuRunResult::MmioWrite { addr, data }) => {
                                    if addr >= CONTROL_PLANE_BASE {
                                        control.handle_mmio_write(addr, &data);
                                    }
                                }
                                Ok(VcpuRunResult::MmioRead { addr }) => {
                                    if addr >= CONTROL_PLANE_BASE {
                                        let _ = control.handle_mmio_read(addr);
                                    }
                                }
                                Ok(VcpuRunResult::Shutdown) => {
                                    shutdown.store(true, Ordering::Release);
                                    break;
                                }
                                Ok(VcpuRunResult::IrqWindowOpen) => continue,
                                Ok(
                                    VcpuRunResult::Interrupted
                                    | VcpuRunResult::Retry
                                    | VcpuRunResult::IoIn { .. }
                                    | VcpuRunResult::Unknown(_),
                                ) => {}
                                Err(error) => panic!("vCPU {} failed: {error}", vcpu.id()),
                            }
                        }
                    })
                    .expect("Failed to spawn interactive vCPU thread"),
            );
        }

        let mut tids = vec![0; handles.len()];
        for _ in 0..handles.len() {
            let (vcpu_id, tid) = tid_rx.recv().expect("interactive vCPU thread registered");
            if vcpu_id < tids.len() {
                tids[vcpu_id] = tid;
            }
        }

        (tids, handles)
    }

    fn boot_with_active_vcpus(
        binary: &[u8],
        num_vcpus: usize,
        active_vcpus: &[(usize, usize)],
    ) -> Self {
        Self::boot_with_active_vcpus_and_memory(binary, num_vcpus, active_vcpus, 0x2000000)
    }

    fn boot_with_active_vcpus_and_memory(
        binary: &[u8],
        num_vcpus: usize,
        active_vcpus: &[(usize, usize)],
        memory_size: u64,
    ) -> Self {
        Self::boot_with_active_vcpus_and_config(
            binary,
            VmConfig {
                num_vcpus,
                memory_size,
                ..VmConfig::default()
            },
            active_vcpus,
        )
    }

    fn boot_with_active_vcpus_and_config(
        binary: &[u8],
        config: VmConfig,
        active_vcpus: &[(usize, usize)],
    ) -> Self {
        install_sigusr1_handler();

        let num_vcpus = config.num_vcpus;
        let mut vm = Self::build_vm_with_config(binary, config);
        let vcpus = std::mem::take(&mut vm.vcpus);
        let control = Arc::new(std::mem::replace(&mut vm.control, ControlPlane::empty()));
        for &(vcpu_id, core_id) in active_vcpus {
            control.activate_on_core(vcpu_id, core_id);
        }
        let serial_output = Arc::new(Mutex::new(Vec::new()));
        let probe_events = Arc::new(Mutex::new(Vec::new()));
        let shutdown = Arc::new(AtomicBool::new(false));
        let forced_preemption = Arc::new(ForcedPreemption::new(num_vcpus));
        let (tids, handles) = Self::spawn_vcpu_threads(
            vcpus,
            control.clone(),
            serial_output.clone(),
            probe_events.clone(),
            shutdown.clone(),
            forced_preemption.clone(),
        );

        Self {
            _vm: vm,
            control,
            serial_output,
            probe_events,
            shutdown,
            forced_preemption,
            tids,
            handles,
        }
    }

    fn boot_active(binary: &[u8], num_vcpus: usize, core_id: usize) -> Self {
        Self::boot_with_active_vcpus(binary, num_vcpus, &[(0, core_id)])
    }

    fn vcpu_state_counts(&self) -> (usize, usize) {
        let mut active = 0;
        let mut yielded = 0;
        for vcpu_id in 0..self.tids.len() {
            match self.control.vcpu_state(vcpu_id) {
                VcpuState::Active(_) => active += 1,
                VcpuState::Yielded => yielded += 1,
                _ => {}
            }
        }
        (active, yielded)
    }

    fn serial_text(&self) -> String {
        String::from_utf8_lossy(&self.serial_output.lock().unwrap()).into_owned()
    }

    fn probe_events(&self) -> Vec<ProbeEvent> {
        self.probe_events.lock().unwrap().clone()
    }

    fn probe_event_count(&self) -> usize {
        self.probe_events.lock().unwrap().len()
    }

    fn has_probe_event<F>(&self, predicate: F) -> bool
    where
        F: FnMut(ProbeEvent) -> bool,
    {
        self.probe_events
            .lock()
            .unwrap()
            .iter()
            .copied()
            .any(predicate)
    }

    fn has_probe_event_since<F>(&self, start: usize, predicate: F) -> bool
    where
        F: FnMut(ProbeEvent) -> bool,
    {
        self.probe_events
            .lock()
            .unwrap()
            .iter()
            .skip(start)
            .copied()
            .any(predicate)
    }

    fn wait_for_probe_event<F>(&self, timeout: Duration, predicate: F) -> bool
    where
        F: FnMut(ProbeEvent) -> bool + Copy,
    {
        self.wait_until(timeout, |fixture| fixture.has_probe_event(predicate))
    }

    fn wait_for_probe_event_since<F>(&self, start: usize, timeout: Duration, predicate: F) -> bool
    where
        F: FnMut(ProbeEvent) -> bool + Copy,
    {
        self.wait_until(timeout, |fixture| {
            fixture.has_probe_event_since(start, predicate)
        })
    }

    fn wait_until<F>(&self, timeout: Duration, mut predicate: F) -> bool
    where
        F: FnMut(&Self) -> bool,
    {
        let deadline = Instant::now() + timeout;
        while Instant::now() < deadline {
            if predicate(self) {
                return true;
            }
            std::thread::sleep(Duration::from_millis(1));
        }
        predicate(self)
    }

    fn request_park_with_wake_retry(
        &self,
        vcpu_id: usize,
        core_id: usize,
        attempts: usize,
    ) -> Result<(), TransitionError> {
        let mut last_error = None;

        for _ in 0..attempts {
            match self.control.try_request_park(vcpu_id) {
                Ok(()) => return Ok(()),
                Err(error)
                    if matches!(
                        error,
                        TransitionError::IllegalTransition {
                            from: VcpuState::Yielded,
                            ..
                        }
                    ) =>
                {
                    self.control
                        .publish_wake_on_core(vcpu_id, core_id)
                        .expect("reactivate yielded vCPU before park retry");
                    last_error = Some(error);
                    std::thread::yield_now();
                }
                Err(error) => return Err(error),
            }
        }

        Err(last_error.expect("park retry loop should capture a yielded-state error"))
    }

    fn request_forced_park(&self, vcpu_id: usize) -> Result<(), TransitionError> {
        self.control.try_request_park(vcpu_id)?;
        self.forced_preemption.request(vcpu_id);
        self.interrupt_vcpu(vcpu_id);
        Ok(())
    }

    fn assert_forced_park_cycle(&self, vcpu_id: usize, expected_marker: &str) {
        self.request_forced_park(vcpu_id)
            .expect("request forced park");
        assert!(
            self.control
                .bounded_wait_park_ack(vcpu_id, Duration::from_millis(50)),
            "forced-preempt cycle did not reach ParkAck. State: {:?}, status: {:?}, command: {:?}, serial: '{}'",
            self.control.vcpu_state(vcpu_id),
            self.control.check_status(vcpu_id),
            self.control.check_command(vcpu_id),
            self.serial_text()
        );
        assert_eq!(
            self.control.vcpu_state(vcpu_id),
            VcpuState::Parked,
            "forced-preempted vCPU should become Parked"
        );

        let serial_while_parked = self.serial_text();
        std::thread::sleep(Duration::from_millis(20));
        assert_eq!(
            self.serial_text(),
            serial_while_parked,
            "parked non-yielding vCPU should not keep making progress before explicit wake"
        );

        self.publish_wake(vcpu_id, vcpu_id);
        assert!(
            self.wait_until(Duration::from_secs(15), |fixture| {
                fixture.serial_text().contains(expected_marker)
                    && fixture.control.check_status(vcpu_id) == ControlStatus::Running
            }),
            "forced-preempted vCPU did not resume after explicit wake. State: {:?}, status: {:?}, command: {:?}, probe_events: {:?}, serial: '{}'",
            self.control.vcpu_state(vcpu_id),
            self.control.check_status(vcpu_id),
            self.control.check_command(vcpu_id),
            self.probe_events(),
            self.serial_text()
        );
    }

    fn finish(mut self) -> String {
        self.shutdown.store(true, Ordering::Release);
        for &tid in &self.tids {
            if tid > 0 {
                unsafe {
                    libc::syscall(libc::SYS_tgkill, libc::getpid(), tid, libc::SIGUSR1);
                }
            }
        }
        for handle in self.handles.drain(..) {
            let _ = handle.join();
        }
        self.serial_text()
    }
}

impl Drop for InteractiveVm {
    fn drop(&mut self) {
        if !self.handles.is_empty() {
            self.shutdown.store(true, Ordering::Release);
            for &tid in &self.tids {
                if tid > 0 {
                    unsafe {
                        libc::syscall(libc::SYS_tgkill, libc::getpid(), tid, libc::SIGUSR1);
                    }
                }
            }
            for handle in self.handles.drain(..) {
                let _ = handle.join();
            }
        }
    }
}

fn available_vm_cores(count: usize) -> Vec<usize> {
    let affinity = VCpu::get_current_affinity().expect("read current affinity");
    assert!(
        affinity.len() >= count,
        "need at least {count} available cores for two-VM transfer test, got {:?}",
        affinity
    );
    affinity.into_iter().take(count).collect()
}

fn parse_batch_probe_counts(output: &str) -> Option<[usize; 4]> {
    let line = output
        .lines()
        .find(|line| line.starts_with("work_stealing_batch_probe: counts "))?;
    let mut counts = [0; 4];
    for (index, prefix) in ["v0=", "v1=", "v2=", "v3="].iter().enumerate() {
        let value = line
            .split_whitespace()
            .find_map(|field| field.strip_prefix(prefix))?;
        counts[index] = value.parse().ok()?;
    }
    Some(counts)
}

fn wait_for_transfer_decision(
    orchestrator: &Orchestrator,
    donor: &InteractiveVm,
    recipient: &InteractiveVm,
    timeout: Duration,
) -> ReallocationDecision {
    let deadline = Instant::now() + timeout;
    let (last_donor_metrics, last_recipient_metrics) = loop {
        // tsc_offsets and host_tsc_khz feed `vcpu_queue_delay_ns` for the
        // oldest-ready signal; in this control-plane test no guest publisher
        // is writing `oldest_ready_tsc` (blocks init to sentinel `u64::MAX`),
        // so the computed delay is 0 regardless of the values passed here.
        let donor_metrics = orchestrator.read_vm_metrics(
            0,
            VmPriorityClass::BestEffort,
            VmSchedulingConfig::default(),
            &donor.control,
            &[],
            3_200_000,
            false,
            false,
        );
        let recipient_metrics = orchestrator.read_vm_metrics(
            1,
            VmPriorityClass::LatencyCritical,
            VmSchedulingConfig::default(),
            &recipient.control,
            &[],
            3_200_000,
            false,
            false,
        );
        let decisions =
            orchestrator.plan_reallocations(&[donor_metrics.clone(), recipient_metrics.clone()]);
        if decisions.len() == 1 {
            return decisions[0].clone();
        }
        if Instant::now() >= deadline {
            break (donor_metrics, recipient_metrics);
        }
        std::thread::sleep(Duration::from_millis(1));
    };

    panic!(
        "timed out waiting for a two-VM transfer decision. donor_metrics={:?} recipient_metrics={:?} donor_serial='{}' recipient_serial='{}'",
        last_donor_metrics,
        last_recipient_metrics,
        donor.serial_text(),
        recipient.serial_text()
    );
}

#[test]
fn test_control_plane_initialization() {
    let config = VmConfig {
        num_vcpus: 2,
        memory_size: 0x2000000,
        ..VmConfig::default()
    };

    let vm = Vm::new(config).expect("Failed to create VM");

    assert_eq!(vm.vcpu_state(0), VcpuState::Dormant);
    assert_eq!(vm.vcpu_state(1), VcpuState::Dormant);
}

#[test]
fn test_request_park_state_transition() {
    let config = VmConfig {
        num_vcpus: 2,
        memory_size: 0x2000000,
        ..VmConfig::default()
    };

    let mut vm = Vm::new(config).expect("Failed to create VM");

    vm.activate(0);
    assert_eq!(vm.vcpu_state(0), VcpuState::Active(0));
    acknowledge_running(&vm, 0);

    vm.request_park(0);
    assert_eq!(vm.vcpu_state(0), VcpuState::Parking(0));

    assert!(!vm.check_parked(0));
}

#[test]
fn test_mmio_write_simulation() {
    let config = VmConfig {
        num_vcpus: 1,
        memory_size: 0x2000000,
        ..VmConfig::default()
    };

    let mut vm = Vm::new(config).expect("Failed to create VM");

    fn guest_code_mmio_write() -> Vec<u8> {
        // mov rax,0x30001; mov [0x30001],al; mov edx,0x520; out dx,al; hlt
        vec![
            0x48, 0xc7, 0xc0, 0x01, 0x00, 0x03, 0x00, 0x88, 0x04, 0x25, 0x01, 0x00, 0x03, 0x00,
            0xBA, 0x20, 0x05, 0x00, 0x00, 0xEE, 0xF4,
        ]
    }

    vm.load_code(&guest_code_mmio_write())
        .expect("Failed to load code");
    vm.setup_vcpus(GUEST_CODE_START)
        .expect("Failed to setup vCPUs");

    vm.activate(0);
    acknowledge_running(&vm, 0);
    vm.request_park(0);

    vm.run().expect("Failed to run VM");

    assert!(matches!(vm.vcpu_state(0), VcpuState::Parking(_)));
}

#[test]
fn test_fluxos_voluntary_yield() {
    init_tracing();

    let binary = load_guest_app_binary("simple_boot");

    let (output, vm) = run_app_with_vm_active_vcpus(&binary, 1, &[(0, 0)]);
    info!(
        state = ?vm.vcpu_state(0),
        yielded = vm.check_yielded(0),
        serial_output = %output.serial_output.replace('\n', "\\n"),
        shutdown_reason = ?output.shutdown_reason,
        "Test complete"
    );

    assert!(
        output.serial_output.contains("FluxOS")
            && matches!(output.shutdown_reason, ShutdownReason::Halted),
        "FluxOS should boot and halt cleanly. State: {:?}, output: '{}', reason: {:?}",
        vm.vcpu_state(0),
        output.serial_output,
        output.shutdown_reason
    );
}

#[test]
fn test_fluxos_spinning_vcpus_zero_preserves_idle_yield() {
    init_tracing();

    let binary = load_guest_app_binary("simple_boot");
    let core = available_vm_cores(1)[0];
    let vm = InteractiveVm::boot_with_active_vcpus_and_config(
        &binary,
        VmConfig {
            num_vcpus: 1,
            memory_size: 0x2000000,
            spinning_vcpus: 0,
            ..VmConfig::default()
        },
        &[(0, core)],
    );

    assert!(
        vm.wait_until(Duration::from_secs(2), |fixture| {
            fixture.serial_text().contains("FluxOS booted successfully")
                && fixture.control.vcpu_state(0) == VcpuState::Yielded
        }),
        "spinning_vcpus=0 should preserve voluntary idle yield. State: {:?}, status: {:?}, serial: '{}'",
        vm.control.vcpu_state(0),
        vm.control.check_status(0),
        vm.serial_text()
    );
    let output = vm.finish();
    assert!(output.contains("FluxOS booted successfully"));
}

/// Runs a guest to completion with every vCPU active and polling when idle.
fn run_polling_vm(binary: &[u8], num_vcpus: usize) -> hyperflux_vmm::VmOutput {
    let binary = binary.to_vec();
    let cores = available_vm_cores(num_vcpus);
    let (tx, rx) = mpsc::channel();
    std::thread::spawn(move || {
        let mut vm = Vm::new(VmConfig {
            num_vcpus,
            memory_size: 0x8000000,
            spinning_vcpus: num_vcpus,
            ..VmConfig::default()
        })
        .expect("Failed to create VM");
        let loaded = vm.load_elf(&binary).expect("Failed to load ELF");
        vm.setup_vcpus(loaded.entry_point)
            .expect("Failed to set up vCPUs");
        for (vcpu, &core) in cores.iter().enumerate() {
            vm.activate_on_core(vcpu, core);
        }
        let _ = tx.send(vm.run().expect("Failed to run VM"));
    });
    rx.recv_timeout(Duration::from_secs(30))
        .expect("Vm::run() did not return after the guest shut down")
}

/// Waking a sleeping thread from another vCPU must leave the timeouts of the
/// other threads that sleep on its old vCPU in place.
#[test]
fn test_fluxos_remote_wake_keeps_other_sleepers() {
    init_tracing();

    let binary = load_guest_app_binary("remote_wake_sleep_probe");
    let output = run_polling_vm(&binary, 2);
    assert!(
        output.serial_output.contains("remote_wake_sleep_probe: ok"),
        "serial: '{}'",
        output.serial_output
    );
}

/// Every join has to notice a thread that finishes while it starts to wait, and
/// must not take an unrelated wake for the end of the thread.
#[test]
fn test_fluxos_joins_wait_for_completion() {
    init_tracing();

    let binary = load_guest_app_binary("join_completion_probe");
    let output = run_polling_vm(&binary, 3);
    assert!(
        output.serial_output.contains("join_completion_probe: ok"),
        "serial: '{}'",
        output.serial_output
    );
}

/// The guest has 128 MiB. Threads that leaked their descriptors would need
/// about 400 MiB before it finishes.
#[test]
fn test_fluxos_exited_threads_are_reused_safely() {
    init_tracing();

    let binary = load_guest_app_binary("thread_reuse_stress");
    for num_vcpus in [1, 4, 8] {
        let output = run_polling_vm(&binary, num_vcpus);
        assert!(
            output
                .serial_output
                .contains("thread_reuse_stress: races ok"),
            "{num_vcpus} vCPUs, serial: '{}'",
            output.serial_output
        );
    }
}

/// Threads that yield must not keep other ready threads from running.
#[test]
fn test_fluxos_yielding_threads_all_get_turns() {
    init_tracing();

    let binary = load_guest_app_binary("yield_fairness_probe");
    let output = run_polling_vm(&binary, 1);
    assert!(
        output.serial_output.contains("yield_fairness_probe: ok"),
        "serial: '{}'",
        output.serial_output
    );
}

/// A vCPU that runs out of stacks gets the ones that running vCPUs cache.
#[test]
fn test_fluxos_cached_stacks_are_shared() {
    init_tracing();

    let binary = load_guest_app_binary("stack_reclaim_probe");
    for num_vcpus in [1, 4, 8] {
        let output = run_polling_vm(&binary, num_vcpus);
        assert!(
            output.serial_output.contains("stack_reclaim_probe: ok"),
            "{num_vcpus} vCPUs, serial: '{}'",
            output.serial_output
        );
    }
}

#[test]
fn test_fluxos_vcpus_start_when_threads_use_every_stack() {
    check_late_vcpu_start("stacks");
}

#[test]
fn test_fluxos_vcpus_start_when_the_heap_is_full() {
    check_late_vcpu_start("heap");
}

/// Gives the guest two more cores only after it has used up its memory. One is
/// not enough: thread stacks can leave a gap that is just right for one vCPU.
fn check_late_vcpu_start(used_up: &str) {
    // Only a hang or a panic takes this long.
    const TIMEOUT: Duration = Duration::from_secs(30);

    init_tracing();

    let binary = load_guest_app_binary("late_vcpu_start_probe");
    let cores = available_vm_cores(3);
    let vm = InteractiveVm::boot_with_active_vcpus_and_config(
        &binary,
        VmConfig {
            num_vcpus: 3,
            args: vec![used_up.to_string()],
            ..VmConfig::default()
        },
        &[(0, cores[0])],
    );

    assert!(
        vm.wait_until(TIMEOUT, |vm| vm.serial_text().contains("used up")),
        "the guest did not use up its {used_up}. Serial: '{}'",
        vm.serial_text()
    );

    for (vcpu_id, &core_id) in cores.iter().enumerate().skip(1) {
        vm.set_vcpu_affinity_to_core(vcpu_id, core_id)
            .expect("pin vCPU before activation");
        vm.control.activate_on_core(vcpu_id, core_id);
        vm.interrupt_vcpu(vcpu_id);
    }

    assert!(
        vm.wait_until(TIMEOUT, |vm| vm
            .serial_text()
            .contains("late_vcpu_start_probe: ok")),
        "both vCPUs should start and run threads. Serial: '{}'",
        vm.serial_text()
    );
    vm.finish();
}

/// 32 vCPUs need all of the 4 MB that a 16 MB VM has for stacks, which leaves
/// none for the main thread.
#[test]
fn test_fluxos_names_the_problem_when_vcpus_do_not_fit() {
    init_tracing();

    let binary = load_guest_app_binary("late_vcpu_start_probe");
    let cores = available_vm_cores(1);
    let vm = InteractiveVm::boot_with_active_vcpus_and_memory(
        &binary,
        32,
        &[(0, cores[0])],
        16 * 1024 * 1024,
    );
    assert!(
        vm.wait_until(Duration::from_secs(30), |vm| vm
            .serial_text()
            .contains("Give the VM more memory or fewer vCPUs")),
        "boot should say what is wrong. Serial: '{}'",
        vm.serial_text()
    );
    let output = vm.finish();
    assert!(
        output.contains("a VM with 32 vCPUs needs at least 4352 KB for stacks"),
        "Serial: '{output}'"
    );
}

#[test]
fn test_vm_run_returns_when_polling_vcpus_never_halt() {
    init_tracing();

    let binary = load_guest_app_binary("print_exit");
    // The vCPU that does not run main polls for work and never halts, so
    // `run()` returns only if the host stops it once the guest shuts down.
    let output = run_polling_vm(&binary, 2);
    assert!(
        output
            .serial_output
            .contains("print_exit: thread joined, exiting"),
        "serial: '{}'",
        output.serial_output
    );
    assert!(
        matches!(output.shutdown_reason, ShutdownReason::Halted),
        "Expected clean halt. Got: {:?}",
        output.shutdown_reason
    );
}

#[test]
fn test_fluxos_spinning_vcpus_holds_single_idle_vcpu_resident() {
    init_tracing();

    let binary = load_guest_app_binary("simple_boot");
    let core = available_vm_cores(1)[0];
    let vm = InteractiveVm::boot_with_active_vcpus_and_config(
        &binary,
        VmConfig {
            num_vcpus: 1,
            memory_size: 0x2000000,
            spinning_vcpus: 1,
            ..VmConfig::default()
        },
        &[(0, core)],
    );

    assert!(
        vm.wait_until(Duration::from_secs(2), |fixture| {
            fixture.serial_text().contains("FluxOS booted successfully")
        }),
        "spinning_vcpus=1 guest did not boot. State: {:?}, status: {:?}, serial: '{}'",
        vm.control.vcpu_state(0),
        vm.control.check_status(0),
        vm.serial_text()
    );
    std::thread::sleep(Duration::from_millis(50));
    assert!(
        matches!(vm.control.vcpu_state(0), VcpuState::Active(_)),
        "spinning_vcpus=1 should keep the last resident idle vCPU active. State: {:?}, status: {:?}, serial: '{}'",
        vm.control.vcpu_state(0),
        vm.control.check_status(0),
        vm.serial_text()
    );
    assert!(
        !vm.control.check_yielded(0),
        "last resident idle vCPU should not publish Yield while spin floor is 1"
    );
    let output = vm.finish();
    assert!(output.contains("FluxOS booted successfully"));
}

#[test]
fn test_fluxos_blocked_idle_yields_without_spin_floor() {
    init_tracing();

    let binary = load_guest_app_binary("blocked_idle_probe");
    let core = available_vm_cores(1)[0];
    let vm = InteractiveVm::boot_with_active_vcpus_and_config(
        &binary,
        VmConfig {
            num_vcpus: 1,
            memory_size: 0x2000000,
            spinning_vcpus: 0,
            ..VmConfig::default()
        },
        &[(0, core)],
    );

    assert!(
        vm.wait_until(Duration::from_secs(2), |fixture| {
            fixture.serial_text().contains("blocked_idle_probe: ready")
                && fixture.control.vcpu_state(0) == VcpuState::Yielded
                && fixture.control.check_status(0) == ControlStatus::Yield
        }),
        "blocked idle without spin floor should cede through Yield. State: {:?}, status: {:?}, serial: '{}'",
        vm.control.vcpu_state(0),
        vm.control.check_status(0),
        vm.serial_text()
    );
    let output = vm.finish();
    assert!(output.contains("blocked_idle_probe: ready"));
}

#[test]
fn test_fluxos_spinning_vcpus_vetoes_blocked_idle_active_halt() {
    init_tracing();

    let binary = load_guest_app_binary("blocked_idle_probe");
    let core = available_vm_cores(1)[0];
    let vm = InteractiveVm::boot_with_active_vcpus_and_config(
        &binary,
        VmConfig {
            num_vcpus: 1,
            memory_size: 0x2000000,
            spinning_vcpus: 1,
            ..VmConfig::default()
        },
        &[(0, core)],
    );

    assert!(
        vm.wait_until(Duration::from_secs(2), |fixture| {
            fixture.serial_text().contains("blocked_idle_probe: ready")
                && matches!(fixture.control.vcpu_state(0), VcpuState::Active(_))
        }),
        "spinning blocked-idle vCPU did not become active/resident. State: {:?}, status: {:?}, serial: '{}'",
        vm.control.vcpu_state(0),
        vm.control.check_status(0),
        vm.serial_text()
    );
    std::thread::sleep(Duration::from_millis(50));
    assert_eq!(
        vm.control.check_status(0),
        ControlStatus::Running,
        "spinning_vcpus=1 should route blocked idle through the spin-floor veto instead of ActiveHalt. State: {:?}, serial: '{}'",
        vm.control.vcpu_state(0),
        vm.serial_text()
    );
    assert!(
        !vm.control.check_yielded(0),
        "spinning blocked-idle vCPU should not publish Yield while at the spin floor"
    );
    let output = vm.finish();
    assert!(output.contains("blocked_idle_probe: ready"));
}

#[test]
fn test_fluxos_spinning_vcpus_allows_idle_yield_above_floor() {
    init_tracing();

    let binary = load_guest_app_binary("simple_boot");
    let cores = available_vm_cores(2);
    let vm = InteractiveVm::boot_with_active_vcpus_and_config(
        &binary,
        VmConfig {
            num_vcpus: 2,
            memory_size: 0x2000000,
            spinning_vcpus: 1,
            ..VmConfig::default()
        },
        &[(0, cores[0]), (1, cores[1])],
    );

    assert!(
        vm.wait_until(Duration::from_secs(2), |fixture| {
            let (active, yielded) = fixture.vcpu_state_counts();
            fixture.serial_text().contains("FluxOS booted successfully")
                && active == 1
                && yielded == 1
        }),
        "spinning_vcpus=1 with two residents should allow one idle vCPU to yield but keep one active. Counts: {:?}, states: [{:?}, {:?}], serial: '{}'",
        vm.vcpu_state_counts(),
        vm.control.vcpu_state(0),
        vm.control.vcpu_state(1),
        vm.serial_text()
    );
    std::thread::sleep(Duration::from_millis(20));
    assert_eq!(
        vm.vcpu_state_counts(),
        (1, 1),
        "resident count should remain at the spin floor after one idle yield. States: [{:?}, {:?}], serial: '{}'",
        vm.control.vcpu_state(0),
        vm.control.vcpu_state(1),
        vm.serial_text()
    );
    let output = vm.finish();
    assert!(output.contains("FluxOS booted successfully"));
}

#[test]
fn test_fluxos_spinning_vcpus_forced_park_bypasses_floor() {
    init_tracing();

    let binary = load_guest_app_binary("simple_boot");
    let core = available_vm_cores(1)[0];
    let vm = InteractiveVm::boot_with_active_vcpus_and_config(
        &binary,
        VmConfig {
            num_vcpus: 1,
            memory_size: 0x2000000,
            spinning_vcpus: 1,
            ..VmConfig::default()
        },
        &[(0, core)],
    );

    assert!(
        vm.wait_until(Duration::from_secs(2), |fixture| {
            fixture.serial_text().contains("FluxOS booted successfully")
                && matches!(fixture.control.vcpu_state(0), VcpuState::Active(_))
        }),
        "spinning idle vCPU did not become active/resident. State: {:?}, status: {:?}, serial: '{}'",
        vm.control.vcpu_state(0),
        vm.control.check_status(0),
        vm.serial_text()
    );
    vm.request_forced_park(0)
        .expect("forced park request should bypass spinning floor");
    assert!(
        vm.control
            .bounded_wait_park_ack(0, Duration::from_millis(50)),
        "forced park should get ParkAck even when spinning_vcpus=1. State: {:?}, status: {:?}, serial: '{}'",
        vm.control.vcpu_state(0),
        vm.control.check_status(0),
        vm.serial_text()
    );
    assert_eq!(
        vm.control.vcpu_state(0),
        VcpuState::Parked,
        "forced park should reclaim the last spinning resident vCPU"
    );
    let output = vm.finish();
    assert!(output.contains("FluxOS booted successfully"));
}

/// A yielded vCPU that the host resumes without an Activate command must
/// end its wait and publish Running.
#[test]
fn test_fluxos_yield_resumed_without_activate_publishes_running() {
    init_tracing();

    let binary = load_guest_app_binary("simple_boot");
    let cores = available_vm_cores(2);
    let vm = InteractiveVm::boot_with_active_vcpus_and_config(
        &binary,
        VmConfig {
            num_vcpus: 2,
            memory_size: 0x2000000,
            spinning_vcpus: 1,
            ..VmConfig::default()
        },
        &[(0, cores[0]), (1, cores[1])],
    );
    assert!(
        vm.wait_until(Duration::from_secs(2), |fixture| {
            fixture.serial_text().contains("FluxOS booted successfully")
                && fixture.vcpu_state_counts() == (1, 1)
        }),
        "one idle vCPU should yield above the spin floor. States: [{:?}, {:?}], serial: '{}'",
        vm.control.vcpu_state(0),
        vm.control.vcpu_state(1),
        vm.serial_text()
    );
    let yielded = usize::from(vm.control.check_yielded(1));
    let spinning = 1 - yielded;

    // With the spinning vCPU parked, the spin floor keeps the resumed vCPU
    // from yielding again, so the status it publishes stays visible.
    vm.request_forced_park(spinning)
        .expect("forced park request should bypass spinning floor");
    assert!(
        vm.control
            .bounded_wait_park_ack(spinning, Duration::from_millis(50)),
        "spinning vCPU should acknowledge the forced park"
    );

    // Completing the wake as if the guest already reported Running withdraws
    // the Activate while the vCPU thread is still held at the wake boundary.
    vm.stage_wake(yielded, cores[yielded]);
    vm.control
        .handle_guest_status(yielded, ControlStatus::Running)
        .expect("complete the wake without a command");

    assert!(
        vm.wait_until(Duration::from_secs(1), |fixture| {
            fixture.control.check_status(yielded) == ControlStatus::Running
        }),
        "a vCPU resumed without Activate should publish Running. State: {:?}, status: {:?}, command: {:?}",
        vm.control.vcpu_state(yielded),
        vm.control.check_status(yielded),
        vm.control.check_command(yielded)
    );
    let output = vm.finish();
    assert!(output.contains("FluxOS booted successfully"));
}

#[test]
fn test_fluxos_closure_stack_churn_survives_forced_preempt_cycles() {
    init_tracing();

    let binary = load_guest_app_binary("closure_stack_churn_preempt_test");

    let cores = available_vm_cores(4);
    let active_vcpus = [(0, cores[0]), (1, cores[1]), (2, cores[2]), (3, cores[3])];
    let vm = InteractiveVm::boot_with_active_vcpus_and_config(
        &binary,
        VmConfig {
            num_vcpus: 4,
            memory_size: 0x20000000,
            spinning_vcpus: 4,
            ..VmConfig::default()
        },
        &active_vcpus,
    );

    assert!(
        vm.wait_until(Duration::from_secs(2), |fixture| {
            fixture
                .serial_text()
                .contains("closure_stack_churn_preempt_test: starting")
        }),
        "closure churn probe did not start. States: {:?}, serial: '{}'",
        (0..4)
            .map(|vcpu_id| vm.control.vcpu_state(vcpu_id))
            .collect::<Vec<_>>(),
        vm.serial_text()
    );

    let mut forced_park_cycles = 0usize;
    for cycle in 0..64 {
        if vm
            .serial_text()
            .contains("CLOSURE_STACK_CHURN_PREEMPT_PASS")
        {
            break;
        }

        let vcpu_id = cycle % 4;
        let core_id = cores[vcpu_id];
        match vm.control.vcpu_state(vcpu_id) {
            VcpuState::Active(_) if vm.control.check_status(vcpu_id) != ControlStatus::Idle => {
                vm.request_forced_park(vcpu_id)
                    .expect("forced park request during closure churn");
                if !vm
                    .control
                    .bounded_wait_park_ack(vcpu_id, Duration::from_millis(50))
                {
                    let status = vm.control.check_status(vcpu_id);
                    let serial = vm.serial_text();
                    if status == ControlStatus::Idle && !serial.contains("FATAL:") {
                        if matches!(
                            vm.control.vcpu_state(vcpu_id),
                            VcpuState::Parked | VcpuState::Yielded
                        ) {
                            vm.publish_wake(vcpu_id, core_id);
                        }
                        continue;
                    }
                    std::thread::sleep(Duration::from_millis(100));
                    panic!(
                        "closure churn donor failed to acknowledge forced park. vCPU={} state={:?} status={:?} serial: '{}'",
                        vcpu_id,
                        vm.control.vcpu_state(vcpu_id),
                        vm.control.check_status(vcpu_id),
                        vm.serial_text()
                    );
                }
                vm.publish_wake(vcpu_id, core_id);
                forced_park_cycles += 1;
            }
            VcpuState::Active(_) => {
                std::thread::yield_now();
            }
            VcpuState::Parked | VcpuState::Yielded | VcpuState::Stopped => {
                vm.publish_wake(vcpu_id, core_id);
            }
            VcpuState::Parking(_) | VcpuState::Activating(_) | VcpuState::Dormant => {
                std::thread::yield_now();
            }
        }
    }

    assert!(
        forced_park_cycles >= 8
            || vm
                .serial_text()
                .contains("CLOSURE_STACK_CHURN_PREEMPT_PASS"),
        "closure churn preempt regression did not exercise enough park cycles. cycles={} states={:?} serial='{}'",
        forced_park_cycles,
        (0..4)
            .map(|vcpu_id| vm.control.vcpu_state(vcpu_id))
            .collect::<Vec<_>>(),
        vm.serial_text()
    );

    assert!(
        vm.wait_until(Duration::from_secs(15), |fixture| {
            fixture
                .serial_text()
                .contains("CLOSURE_STACK_CHURN_PREEMPT_PASS")
        }),
        "closure churn probe did not finish after forced-preempt cycles. States: {:?}, metrics: {:?}, serial: '{}'",
        (0..4)
            .map(|vcpu_id| vm.control.vcpu_state(vcpu_id))
            .collect::<Vec<_>>(),
        (0..4)
            .map(|vcpu_id| vm.control.read_metrics_snapshot(vcpu_id))
            .collect::<Vec<_>>(),
        vm.serial_text()
    );

    let output = vm.finish();
    assert!(
        !output.contains("FATAL:"),
        "closure churn forced-preempt regression hit a FluxOS fatal path. Output: '{}'",
        output
    );
    assert!(
        output.contains("CLOSURE_STACK_CHURN_PREEMPT_PASS"),
        "closure churn probe should pass. Output: '{}'",
        output
    );
}

#[test]
fn test_fluxos_publishes_live_queue_delay_under_runnable_pressure() {
    init_tracing();

    let binary = load_guest_app_binary("control_metrics_probe");

    let (output, vm) = run_app_with_vm_active_vcpus(&binary, 1, &[(0, 0)]);
    info!(
        serial_output = %output.serial_output.replace('\n', "\\n"),
        shutdown_reason = ?output.shutdown_reason,
        "queue_delay live publication probe complete"
    );

    assert!(
        matches!(
            output.shutdown_reason,
            ShutdownReason::Shutdown | ShutdownReason::Error(_)
        ),
        "control_metrics_probe should terminate after observing live pressure. Output: '{}', reason: {:?}",
        output.serial_output,
        output.shutdown_reason
    );
    assert!(
        output
            .serial_output
            .contains("control_metrics_probe: queue_delay_ns="),
        "probe should report a non-zero queue delay. Output: '{}'",
        output.serial_output
    );

    let metrics = vm.control.read_metrics_snapshot(0);
    let timing = vm
        .control
        .read_timing_snapshot(0)
        .expect("stable guest timing checkpoint");
    assert!(metrics.queue_delay_ns > 0, "queue_delay_ns should be live");
    assert!(
        metrics.runqueue_depth > 0,
        "probe should halt while runnable work is still queued"
    );
    assert!(
        timing.inactive_queue_delay_ns > 0,
        "inactive_queue_delay_ns should preserve the last live queue signal"
    );
    assert!(
        timing.event_seq > 0,
        "queue-delay publication should advance the timing freshness sequence"
    );
}

#[test]
fn test_fluxos_queue_delay_resets_to_zero_after_scheduler_drain() {
    init_tracing();

    let binary = load_guest_app_binary("queue_drain_probe");

    let (output, vm) = run_app_with_vm_active_vcpus(&binary, 1, &[(0, 0)]);
    info!(
        serial_output = %output.serial_output.replace('\n', "\\n"),
        shutdown_reason = ?output.shutdown_reason,
        "queue_delay drain reset test complete"
    );

    assert!(
        matches!(output.shutdown_reason, ShutdownReason::Halted),
        "queue_drain_probe should halt cleanly. Output: '{}', reason: {:?}",
        output.serial_output,
        output.shutdown_reason
    );

    for vcpu_id in 0..1 {
        let timing = vm
            .control
            .read_timing_snapshot(vcpu_id)
            .expect("stable guest timing checkpoint");
        assert_eq!(
            vm.control.read_metrics_snapshot(vcpu_id).queue_delay_ns,
            0,
            "queue_delay_ns should reset to zero once the run queue drains for vCPU {}",
            vcpu_id
        );
        assert_eq!(
            timing.inactive_queue_delay_ns, 0,
            "inactive_queue_delay_ns should clear once runnable pressure drains for vCPU {}",
            vcpu_id
        );
    }
}

#[test]
fn test_fluxos_publishes_guest_local_park_timing() {
    init_tracing();

    let binary = load_guest_app_binary("park_timing_probe");

    let vm = InteractiveVm::boot_active(&binary, 1, 0);
    assert!(
        vm.wait_until(Duration::from_secs(2), |fixture| {
            fixture.serial_text().contains("park_timing_probe: ready")
        }),
        "park_timing_probe did not boot under an active host lifecycle. Serial: '{}'",
        vm.serial_text()
    );

    vm.control.try_request_park(0).expect("request park");
    assert!(
        vm.control
            .bounded_wait_park_ack(0, DEFAULT_PARK_ACK_TIMEOUT),
        "park_timing_probe should acknowledge park once its run queue drains. State: {:?}, serial: '{}'",
        vm.control.vcpu_state(0),
        vm.serial_text()
    );
    assert!(
        vm.control.check_parked(0),
        "guest should acknowledge the park request"
    );
    assert!(
        vm.control.check_status(0) == ControlStatus::ParkAck,
        "guest should publish a wait-for-wake status after acknowledging park"
    );

    let timing = vm
        .control
        .read_timing_snapshot(0)
        .expect("stable guest timing checkpoint");
    assert!(
        timing.last_park_latency_ns > 0,
        "guest-local park timing should be published after ParkAck"
    );
    assert!(
        timing.event_seq > 0,
        "park timing publication should advance the timing freshness sequence"
    );

    let final_state = vm.control.vcpu_state(0);
    let output = vm.finish();
    info!(
        serial_output = %output.replace('\n', "\\n"),
        state = ?final_state,
        "park timing publication probe complete"
    );
    assert!(
        output.contains("park_timing_probe: ready"),
        "park_timing_probe should reach its ready marker before the host shuts it down. Output: '{}'",
        output
    );
}

#[test]
fn test_fluxos_parked_vcpu_resumes_running_after_wake() {
    init_tracing();

    let binary = load_guest_app_binary("park_timing_probe");

    let vm = InteractiveVm::boot_active(&binary, 1, 0);
    assert!(
        vm.wait_until(Duration::from_secs(2), |fixture| {
            fixture.serial_text().contains("park_timing_probe: ready")
        }),
        "park_timing_probe did not boot under an active host lifecycle. Serial: '{}'",
        vm.serial_text()
    );

    vm.control.try_request_park(0).expect("request park");
    assert!(
        vm.control
            .bounded_wait_park_ack(0, DEFAULT_PARK_ACK_TIMEOUT),
        "park_timing_probe should acknowledge park once its run queue drains"
    );
    assert_eq!(
        vm.control.vcpu_state(0),
        VcpuState::Parked,
        "park acknowledgement should move the host-side state to Parked"
    );
    assert!(
        vm.wait_until(Duration::from_secs(2), |fixture| {
            fixture.control.check_status(0) == ControlStatus::ParkAck
        }),
        "interactive wake test did not reach the host-visible wait-for-wake boundary. Status: {:?}, serial: '{}'",
        vm.control.check_status(0),
        vm.serial_text()
    );

    vm.publish_wake(0, 0);
    assert!(
        vm.wait_until(Duration::from_secs(2), |fixture| {
            fixture.control.vcpu_state(0) == VcpuState::Active(0)
                && fixture.control.check_status(0) == ControlStatus::Running
        }),
        "parked vCPU did not resume running after wake. State: {:?}, status: {:?}, serial: '{}'",
        vm.control.vcpu_state(0),
        vm.control.check_status(0),
        vm.serial_text()
    );

    let output = vm.finish();
    assert!(
        output.contains("park_timing_probe: ready"),
        "park timing probe should have produced its startup output. Output: '{}'",
        output
    );
}

#[test]
fn test_fluxos_loaded_single_vcpu_donor_requires_explicit_wake_to_resume_progress() {
    init_tracing();

    let binary = load_guest_app_binary("parking_recovery_probe");

    let vm = InteractiveVm::boot_active(&binary, 1, 0);
    assert!(
        vm.wait_until(Duration::from_secs(2), |fixture| {
            fixture
                .serial_text()
                .contains("parking_recovery_probe: starting")
        }),
        "parking_recovery_probe did not boot. Serial: '{}'",
        vm.serial_text()
    );

    vm.control.try_request_park(0).expect("request park");
    assert!(
        vm.control
            .bounded_wait_park_ack(0, LOADED_DONOR_PARK_TIMEOUT),
        "loaded single-vCPU donor should now acknowledge park once its parked-work set is published"
    );
    assert_eq!(
        vm.control.vcpu_state(0),
        VcpuState::Parked,
        "guest should reach the parked wait-for-wake boundary after park acknowledgement"
    );

    let metrics = vm.control.read_metrics_snapshot(0);
    let timing = vm
        .control
        .read_timing_snapshot(0)
        .expect("stable guest timing checkpoint");
    assert!(
        metrics.runqueue_depth > 0,
        "parked single-vCPU donor should still publish runnable backlog until the host wakes it"
    );
    assert!(
        timing.inactive_queue_delay_ns > 0,
        "inactive queue delay should remain non-zero while parked work is stranded behind explicit wake"
    );

    std::thread::sleep(Duration::from_millis(50));
    assert!(
        !vm.serial_text()
            .contains("parking_recovery_probe: recovered"),
        "single-vCPU parked donor should not complete queued work before the host publishes an explicit wake"
    );

    vm.publish_wake(0, 0);
    assert!(
        vm.wait_until(Duration::from_secs(5), |fixture| {
            fixture
                .serial_text()
                .contains("parking_recovery_probe: recovered")
        }),
        "parking recovery probe did not complete after timeout cancel. Serial: '{}'",
        vm.serial_text()
    );
    let output = vm.finish();
    assert!(
        output.contains("parking_recovery_probe: recovered"),
        "parking recovery probe should halt cleanly. Output: '{}'",
        output
    );
}

#[test]
fn test_fluxos_forced_preempt_parks_non_yielding_vcpu() {
    init_tracing();

    let binary = load_guest_app_binary("forced_preempt_probe");

    let vm = InteractiveVm::boot_active(&binary, 1, 0);
    assert!(
        vm.wait_until(Duration::from_secs(2), |fixture| {
            let serial = fixture.serial_text();
            serial.contains("forced_preempt_probe: armed")
                && serial.contains("forced_preempt_probe: busy loop active")
        }),
        "forced_preempt_probe did not reach the busy loop. Serial: '{}'",
        vm.serial_text()
    );

    vm.assert_forced_park_cycle(0, "forced_preempt_probe: checkpoint 1");

    let output = vm.finish();
    assert!(
        output.contains("forced_preempt_probe: checkpoint 1"),
        "forced_preempt_probe should continue running after explicit wake. Output: '{}'",
        output
    );
}

#[test]
fn test_fluxos_forced_preempt_supports_repeated_park_wake_cycles() {
    init_tracing();

    let binary = load_guest_app_binary("forced_preempt_probe");

    let vm = InteractiveVm::boot_active(&binary, 1, 0);
    assert!(
        vm.wait_until(Duration::from_secs(2), |fixture| {
            let serial = fixture.serial_text();
            serial.contains("forced_preempt_probe: armed")
                && serial.contains("forced_preempt_probe: busy loop active")
        }),
        "forced_preempt_probe did not reach the busy loop. Serial: '{}'",
        vm.serial_text()
    );

    vm.assert_forced_park_cycle(0, "forced_preempt_probe: checkpoint 1");
    vm.assert_forced_park_cycle(0, "forced_preempt_probe: checkpoint 2");
    vm.assert_forced_park_cycle(0, "forced_preempt_probe: checkpoint 3");

    let output = vm.finish();
    assert!(
        output.contains("forced_preempt_probe: checkpoint 3"),
        "forced-preempt_probe should continue running after repeated forced parks. Output: '{}'",
        output
    );
}

#[test]
fn test_fluxos_forced_parked_work_drains_on_active_sibling_without_explicit_wake() {
    init_tracing();

    let binary = load_guest_app_binary("parking_steal_pressure_probe");

    let vm = InteractiveVm::boot_with_active_vcpus_and_memory(
        &binary,
        2,
        &[(0, 0), (1, 1)],
        HIGH_CONCURRENCY_GUEST_MEMORY_SIZE,
    );
    assert!(
        vm.wait_until(Duration::from_secs(2), |fixture| {
            fixture.control.vcpu_state(1) == VcpuState::Yielded
                && fixture.control.read_metrics_snapshot(0).runqueue_depth > 32
        }),
        "parking_steal_pressure_probe never built enough donor backlog before waking the helper. vCPU1 state: {:?}, vCPU0 metrics: {:?}, serial: '{}'",
        vm.control.vcpu_state(1),
        vm.control.read_metrics_snapshot(0),
        vm.serial_text()
    );
    vm.publish_wake(1, 1);
    assert!(
        vm.wait_until(Duration::from_secs(5), |fixture| {
            fixture
                .serial_text()
                .contains("parking_steal_pressure_probe: armed")
        }),
        "parking_steal_pressure_probe did not boot. Serial: '{}'",
        vm.serial_text()
    );

    vm.request_park_with_wake_retry(1, 1, 32)
        .expect("request park on helper vCPU");
    assert!(
        vm.control
            .bounded_wait_park_ack(1, LOADED_DONOR_PARK_TIMEOUT),
        "parked donor should now acknowledge park under loaded steal pressure once its parked-work set is reachable"
    );
    assert_eq!(
        vm.control.vcpu_state(1),
        VcpuState::Parked,
        "helper vCPU should remain parked while an active sibling drains its queued work"
    );

    std::thread::sleep(Duration::from_millis(50));
    assert!(
        !vm.serial_text()
            .contains("parking_steal_pressure_probe: coordinator done on vCPU 1"),
        "parked helper vCPU should not resume local execution without an explicit wake. Serial: '{}'",
        vm.serial_text()
    );
    assert!(
        vm.wait_until(Duration::from_secs(5), |fixture| {
            fixture
                .serial_text()
                .contains("parking_steal_pressure_probe: recovered")
        }),
        "cross-vCPU steal-pressure probe did not complete after a sibling drained the parked donor. Serial: '{}'",
        vm.serial_text()
    );

    assert!(
        vm.serial_text()
            .contains("parking_steal_pressure_probe: post-park enqueue drained on vCPU 0"),
        "work spawned after ParkAck should remain reachable on the active sibling. Serial: '{}'",
        vm.serial_text()
    );
    assert!(
        vm.serial_text()
            .contains("parking_steal_pressure_probe: coordinator done on vCPU 0"),
        "saved current context from the parked donor should have resumed on the active sibling. Serial: '{}'",
        vm.serial_text()
    );
    assert_eq!(
        vm.control.vcpu_state(1),
        VcpuState::Parked,
        "parked donor should stay behind the explicit wake boundary even after its work drains"
    );
    let donor_metrics = vm.control.read_metrics_snapshot(1);
    let donor_timing = vm
        .control
        .read_timing_snapshot(1)
        .expect("stable guest timing checkpoint");
    assert_eq!(
        donor_metrics.runqueue_depth, 0,
        "remote steals should drain the parked donor's backlog completely"
    );
    assert_eq!(
        donor_timing.inactive_queue_delay_ns, 0,
        "remote steals should clear the parked donor's inactive pressure once its backlog drains"
    );

    let output = vm.finish();
    assert!(
        output.contains("parking_steal_pressure_probe: recovered"),
        "cross-vCPU steal-pressure probe should halt cleanly after parked-work drain. Output: '{}'",
        output
    );
}

#[test]
fn test_fluxos_batch_steals_ring_resident_work_after_cold_vcpu_activation() {
    init_tracing();

    let binary = load_guest_app_binary("work_stealing_batch_probe");

    let cores = available_vm_cores(4);
    let vm = InteractiveVm::boot_with_active_vcpus_and_memory(
        &binary,
        4,
        &[(0, cores[0])],
        BATCH_STEAL_GUEST_MEMORY_SIZE,
    );

    assert!(
        vm.wait_until(Duration::from_secs(5), |fixture| {
            fixture.control.read_metrics_snapshot(0).runqueue_depth > 32
        }),
        "batch-steal probe never built a ring-plus-overflow backlog on vCPU0. vCPU0 metrics: {:?}, serial: '{}'",
        vm.control.read_metrics_snapshot(0),
        vm.serial_text()
    );

    for (vcpu_id, core_id) in cores.iter().copied().enumerate().skip(1) {
        vm.set_vcpu_affinity_to_core(vcpu_id, core_id)
            .expect("pin cold vCPU before activation");
        vm.control.activate_on_core(vcpu_id, core_id);
        vm.interrupt_vcpu(vcpu_id);
    }

    assert!(
        vm.wait_until(Duration::from_secs(10), |fixture| {
            fixture
                .serial_text()
                .contains("work_stealing_batch_probe: complete")
        }),
        "batch-steal probe did not complete after activating cold vCPUs. States: {:?}; serial: '{}'",
        (0..4)
            .map(|vcpu_id| vm.control.vcpu_state(vcpu_id))
            .collect::<Vec<_>>(),
        vm.serial_text()
    );

    let output_before_finish = vm.serial_text();
    let counts = parse_batch_probe_counts(&output_before_finish).unwrap_or_else(|| {
        panic!(
            "missing batch probe counts. Output: '{}'",
            output_before_finish
        )
    });
    let cold_vcpu_count: usize = counts[1..].iter().sum();
    let total_steals: u64 = (0..4)
        .map(|vcpu_id| vm.control.read_metrics_snapshot(vcpu_id).steal_count)
        .sum();

    assert_eq!(
        counts.iter().sum::<usize>(),
        96,
        "batch probe should account for every worker. Counts: {:?}; output: '{}'",
        counts,
        output_before_finish
    );
    assert!(
        cold_vcpu_count > 0,
        "cold vCPUs should execute stolen movable work. Counts: {:?}; output: '{}'",
        counts,
        output_before_finish
    );
    assert!(
        total_steals > 0,
        "scheduler metrics should record stolen uThreads. Counts: {:?}; output: '{}'",
        counts,
        output_before_finish
    );

    let output = vm.finish();
    assert!(
        output.contains("work_stealing_batch_probe: complete"),
        "batch-steal probe should finish cleanly. Output: '{}'",
        output
    );
}

#[test]
fn test_fluxos_barrier_waiter_takes_over_work_queued_behind_a_running_thread() {
    init_tracing();

    let binary = load_guest_app_binary("barrier_waiter_takeover_probe");

    let cores = available_vm_cores(2);
    let vm = InteractiveVm::boot_with_active_vcpus(&binary, 2, &[(0, cores[0])]);

    assert!(
        vm.wait_until(Duration::from_secs(5), |fixture| {
            fixture
                .serial_text()
                .contains("barrier_waiter_takeover_probe: waiter queued")
        }),
        "probe never queued its waiter. Serial: '{}'",
        vm.serial_text()
    );

    // The waiter starts on vCPU1 and stays there in its barrier poll loop, so
    // vCPU1 is never idle while both workers sit on vCPU0.
    vm.set_vcpu_affinity_to_core(1, cores[1])
        .expect("pin cold vCPU before activation");
    vm.control.activate_on_core(1, cores[1]);
    vm.interrupt_vcpu(1);

    assert!(
        vm.wait_until(Duration::from_secs(20), |fixture| {
            fixture
                .serial_text()
                .contains("barrier_waiter_takeover_probe: complete")
        }),
        "probe did not complete. States: {:?}; serial: '{}'",
        (0..2)
            .map(|vcpu_id| vm.control.vcpu_state(vcpu_id))
            .collect::<Vec<_>>(),
        vm.serial_text()
    );

    let output = vm.finish();
    let chunks_elsewhere: usize = output
        .lines()
        .find(|line| line.starts_with("barrier_waiter_takeover_probe: chunks "))
        .and_then(|line| {
            line.split_whitespace()
                .find_map(|field| field.strip_prefix("elsewhere="))
        })
        .and_then(|value| value.parse().ok())
        .unwrap_or_else(|| panic!("missing chunk counts. Output: '{}'", output));
    assert!(
        chunks_elsewhere > 0,
        "the waiting vCPU should run one of the two workers queued on vCPU0. Output: '{}'",
        output
    );
}

#[test]
fn test_fluxos_dependency_gated_parked_work_drains_on_active_sibling_without_explicit_wake() {
    init_tracing();

    let binary = load_guest_app_binary("parking_hostile_progress_probe");

    let vm = InteractiveVm::boot_with_active_vcpus_and_memory(
        &binary,
        2,
        &[(0, 0), (1, 1)],
        HIGH_CONCURRENCY_GUEST_MEMORY_SIZE,
    );
    assert!(
        vm.wait_until(Duration::from_secs(2), |fixture| {
            fixture.control.vcpu_state(1) == VcpuState::Yielded
                && fixture
                    .serial_text()
                    .contains("parking_hostile_progress_probe: seed backlog ready")
        }),
        "parking_hostile_progress_probe never reported seed backlog before waking the helper. vCPU1 state: {:?}, serial: '{}'",
        vm.control.vcpu_state(1),
        vm.serial_text()
    );
    vm.publish_wake(1, 1);
    assert!(
        vm.wait_until(Duration::from_secs(5), |fixture| {
            fixture
                .serial_text()
                .contains("parking_hostile_progress_probe: armed")
                && fixture.control.vcpu_state(1) == VcpuState::Active(1)
        }),
        "parking_hostile_progress_probe did not arm on an active helper backlog. State: {:?}, serial: '{}'",
        vm.control.vcpu_state(1),
        vm.serial_text()
    );

    vm.request_park_with_wake_retry(1, 1, 32)
        .expect("request park on hostile helper vCPU");
    assert!(
        vm.control
            .bounded_wait_park_ack(1, LOADED_DONOR_PARK_TIMEOUT),
        "dependency-gated donor should acknowledge park once its parked-work set is reachable"
    );
    assert_eq!(
        vm.control.vcpu_state(1),
        VcpuState::Parked,
        "hostile helper vCPU should remain parked while an active sibling drains dependency-sensitive work"
    );

    assert!(
        !vm.serial_text()
            .contains("parking_hostile_progress_probe: coordinator done on vCPU 1"),
        "parked hostile helper should not resume local execution without an explicit wake. Serial: '{}'",
        vm.serial_text()
    );
    assert!(
        vm.wait_until(Duration::from_secs(5), |fixture| {
            fixture
                .serial_text()
                .contains("parking_hostile_progress_probe: recovered")
        }),
        "dependency-gated parked-drain probe did not complete after sibling drain. Serial: '{}'",
        vm.serial_text()
    );

    assert!(
        vm.serial_text()
            .contains("parking_hostile_progress_probe: gate opened on vCPU 0"),
        "saved donor continuation never reopened the dependency gate on the active sibling. Serial: '{}'",
        vm.serial_text()
    );
    assert!(
        vm.serial_text()
            .contains("parking_hostile_progress_probe: post-gate enqueue drained on vCPU 0"),
        "work issued after the dependency gate reopened did not drain on the active sibling. Serial: '{}'",
        vm.serial_text()
    );
    assert!(
        vm.serial_text()
            .contains("parking_hostile_progress_probe: coordinator done on vCPU 0"),
        "dependency-gated donor continuation did not resume on the active sibling. Serial: '{}'",
        vm.serial_text()
    );
    assert_eq!(
        vm.control.vcpu_state(1),
        VcpuState::Parked,
        "hostile parked donor should stay behind the explicit wake boundary even after dependency drain"
    );
    let donor_metrics = vm.control.read_metrics_snapshot(1);
    let donor_timing = vm
        .control
        .read_timing_snapshot(1)
        .expect("stable guest timing checkpoint");
    assert_eq!(
        donor_metrics.runqueue_depth, 0,
        "dependency-gated remote steals should drain the parked donor backlog completely"
    );
    assert_eq!(
        donor_timing.inactive_queue_delay_ns, 0,
        "dependency-gated remote steals should clear the parked donor inactive pressure once its backlog drains"
    );

    let output = vm.finish();
    assert!(
        output.contains("parking_hostile_progress_probe: recovered"),
        "dependency-gated parked-drain probe should halt cleanly after parked-work drain. Output: '{}'",
        output
    );
}

#[test]
fn test_runtime_capacity_wait_observes_host_park_transition() {
    init_tracing();

    let binary = load_guest_app_binary("runtime_capacity_change_probe");

    let cores = available_vm_cores(2);
    let parked_core = cores[1];
    let vm = InteractiveVm::boot_with_active_vcpus_and_config(
        &binary,
        VmConfig {
            num_vcpus: 2,
            spinning_vcpus: 2,
            ..VmConfig::default()
        },
        &[(0, cores[0]), (1, parked_core)],
    );

    assert!(
        vm.wait_until(Duration::from_secs(2), |fixture| {
            fixture
                .serial_text()
                .contains("runtime_capacity_change_probe: initial")
                && ((fixture.control.check_status(1) == ControlStatus::Running
                    && fixture.control.check_command(1) == ControlCommand::None)
                    || fixture.control.vcpu_state(1) == VcpuState::Yielded)
        }),
        "runtime_capacity_change_probe did not publish its initial snapshot before helper park. State: {:?}, status: {:?}, command: {:?}, serial: '{}'",
        vm.control.vcpu_state(1),
        vm.control.check_status(1),
        vm.control.check_command(1),
        vm.serial_text()
    );

    vm.request_park_with_wake_retry(1, parked_core, 32)
        .expect("request park on runtime-capacity helper vCPU");
    assert!(
        vm.control
            .bounded_wait_park_ack(1, LOADED_DONOR_PARK_TIMEOUT),
        "runtime-capacity helper vCPU did not reach ParkAck. State: {:?}, serial: '{}'",
        vm.control.vcpu_state(1),
        vm.serial_text()
    );

    assert!(
        vm.wait_until(Duration::from_secs(5), |fixture| {
            fixture
                .serial_text()
                .contains("runtime_capacity_change_probe: changed")
                && fixture.control.vcpu_state(1) == VcpuState::Parked
        }),
        "runtime-capacity change probe did not observe the parked helper transition. State: {:?}, serial: '{}'",
        vm.control.vcpu_state(1),
        vm.serial_text()
    );

    // The guest still has to join its workers and print its last line. Stopping
    // the VM before then cuts off the output checked below.
    assert!(
        vm.wait_until(Duration::from_secs(5), |fixture| {
            fixture
                .serial_text()
                .contains("runtime_capacity_change_probe: success")
        }),
        "runtime-capacity change probe did not finish after the helper parked. State: {:?}, serial: '{}'",
        vm.control.vcpu_state(1),
        vm.serial_text()
    );

    let output = vm.finish();
    assert!(
        output.contains("runtime_capacity_change_probe: success"),
        "runtime-capacity change probe did not finish cleanly. Output: '{}'",
        output
    );
}

#[test]
fn test_pinned_tasks_stay_local_and_strand_until_explicit_wake() {
    init_tracing();

    let binary = load_guest_app_binary("pinned_task_probe");

    let cores = available_vm_cores(2);
    let pinned_core = cores[0];
    let vm = InteractiveVm::boot_with_active_vcpus(&binary, 2, &[(0, pinned_core), (1, cores[1])]);

    assert!(
        vm.wait_until(Duration::from_secs(2), |fixture| {
            let serial = fixture.serial_text();
            serial.contains("pinned_task_probe: pinned-start vcpu=0")
                && serial.contains("pinned_task_probe: pinned-closure vcpu=0")
                && serial.contains("pinned_task_probe: backlog ready")
        }),
        "pinned probe did not reach the expected initial markers. Serial: '{}'",
        vm.serial_text()
    );
    assert!(
        vm.wait_for_probe_event(Duration::from_secs(2), |event| {
            event.kind == ProbeEventKind::Armed
        }),
        "pinned probe did not emit structured armed event. Events: {:?}, serial: '{}'",
        vm.probe_events(),
        vm.serial_text()
    );
    assert!(
        vm.wait_for_probe_event(Duration::from_secs(2), |event| {
            event.kind == ProbeEventKind::PinnedClosure && event.vcpu_id == 0
        }),
        "pinned closure did not run on vCPU 0. Events: {:?}, serial: '{}'",
        vm.probe_events(),
        vm.serial_text()
    );
    assert!(
        vm.wait_until(Duration::from_secs(2), |fixture| {
            if fixture.control.vcpu_state(1) == VcpuState::Yielded {
                fixture.publish_wake(1, cores[1]);
            }
            fixture.has_probe_event(|event| {
                event.kind == ProbeEventKind::MovableProgress && event.vcpu_id == 1
            })
        }),
        "movable work never ran on active sibling vCPU 1. State: {:?}, events: {:?}, serial: '{}'",
        vm.control.vcpu_state(1),
        vm.probe_events(),
        vm.serial_text()
    );

    vm.request_park_with_wake_retry(0, pinned_core, 32)
        .expect("request park on pinned worker vCPU");
    assert!(
        vm.control
            .bounded_wait_park_ack(0, LOADED_DONOR_PARK_TIMEOUT),
        "pinned worker vCPU did not reach ParkAck. State: {:?}, serial: '{}'",
        vm.control.vcpu_state(0),
        vm.serial_text()
    );

    let event_count_after_park = vm.probe_event_count();
    assert!(
        vm.wait_until(Duration::from_secs(2), |fixture| {
            fixture.control.vcpu_state(0) == VcpuState::Parked
                && fixture.has_probe_event_since(event_count_after_park, |event| {
                    event.kind == ProbeEventKind::MovableProgress && event.vcpu_id == 1
                })
        }),
        "movable work did not continue draining while the pinned vCPU was parked. Events: {:?}, serial: '{}'",
        vm.probe_events(),
        vm.serial_text()
    );

    std::thread::sleep(Duration::from_millis(2_100));
    assert_eq!(
        vm.control.vcpu_state(0),
        VcpuState::Parked,
        "pinned vCPU should remain parked until the explicit wake"
    );
    assert!(
        !vm.has_probe_event(|event| event.kind == ProbeEventKind::PinnedAfterSleep),
        "pinned task should not resume its delayed timer while its bound vCPU is parked. Events: {:?}, serial: '{}'",
        vm.probe_events(),
        vm.serial_text()
    );

    vm.publish_wake(0, pinned_core);
    assert!(
        vm.wait_until(Duration::from_secs(5), |fixture| {
            fixture.has_probe_event(|event| {
                event.kind == ProbeEventKind::PinnedAfterSleep && event.vcpu_id == 0
            }) && fixture.serial_text().contains("pinned_task_probe: success")
        }),
        "pinned task did not resume on its bound vCPU after explicit wake. State: {:?}, events: {:?}, serial: '{}'",
        vm.control.vcpu_state(0),
        vm.probe_events(),
        vm.serial_text()
    );

    let output = vm.finish();
    assert!(
        output.contains("pinned_task_probe: pinned-start vcpu=0")
            && output.contains("pinned_task_probe: pinned-closure vcpu=0")
            && output.contains("pinned_task_probe: pinned-after-sleep vcpu=0"),
        "pinned probe should keep all pinned markers on vCPU 0. Output: '{}'",
        output
    );
}

#[test]
fn test_interactive_yield_requires_explicit_wake_before_progress_resumes() {
    init_tracing();

    let binary = load_guest_app_binary("yield_gate_probe");

    let vm = InteractiveVm::boot_with_active_vcpus_and_memory(
        &binary,
        2,
        &[(0, 0), (1, 1)],
        HIGH_CONCURRENCY_GUEST_MEMORY_SIZE,
    );
    assert!(
        vm.wait_for_probe_event(Duration::from_secs(2), |event| {
            event.kind == ProbeEventKind::Armed
        }),
        "yield_gate_probe did not reach its armed marker. events: {:?}, serial: '{}'",
        vm.probe_events(),
        vm.serial_text()
    );
    assert!(
        vm.wait_until(Duration::from_secs(2), |fixture| {
            fixture.control.vcpu_state(1) == VcpuState::Yielded
        }),
        "yield_gate_probe never parked the secondary vCPU at the yielded wait-for-wake boundary. State: {:?}, serial: '{}'",
        vm.control.vcpu_state(1),
        vm.serial_text()
    );
    let probe_mark = vm.probe_event_count();

    std::thread::sleep(Duration::from_millis(50));
    assert!(
        !vm.has_probe_event_since(probe_mark, |event| {
            event.kind == ProbeEventKind::WakeObserved && event.vcpu_id == 1
        }),
        "yielded secondary vCPU stole work without an explicit wake. State: {:?}, events: {:?}, serial: '{}'",
        vm.control.vcpu_state(1),
        vm.probe_events(),
        vm.serial_text()
    );

    vm.publish_wake(1, 1);
    assert!(
        vm.wait_for_probe_event_since(probe_mark, Duration::from_secs(10), |event| {
            event.kind == ProbeEventKind::WakeObserved && event.vcpu_id == 1
        }),
        "yielded secondary vCPU did not resume guest progress after explicit wake. State: {:?}, events: {:?}, serial: '{}'",
        vm.control.vcpu_state(1),
        vm.probe_events(),
        vm.serial_text()
    );
    assert!(
        vm.wait_until(Duration::from_secs(10), |fixture| {
            fixture.serial_text().contains("yield_gate_probe: done")
        }),
        "yield gate probe did not complete cleanly after explicit wake. events: {:?}, serial: '{}'",
        vm.probe_events(),
        vm.serial_text()
    );
    let output = vm.finish();
    assert!(
        output.contains("yield_gate_probe: done"),
        "yield gate probe did not preserve its completion marker after explicit wake. output: '{}'",
        output
    );
}

#[test]
fn test_interactive_affinity_wake_does_not_resume_before_affinity_success_and_publish() {
    init_tracing();

    let binary = load_guest_app_binary("yield_gate_probe");

    let vm = InteractiveVm::boot_with_active_vcpus_and_memory(
        &binary,
        2,
        &[(0, 0), (1, 1)],
        HIGH_CONCURRENCY_GUEST_MEMORY_SIZE,
    );
    assert!(
        vm.wait_for_probe_event(Duration::from_secs(2), |event| {
            event.kind == ProbeEventKind::Armed
        }),
        "yield_gate_probe did not reach its armed marker. events: {:?}, serial: '{}'",
        vm.probe_events(),
        vm.serial_text()
    );
    assert!(
        vm.wait_until(Duration::from_secs(2), |fixture| {
            fixture.control.vcpu_state(1) == VcpuState::Yielded
        }),
        "yield_gate_probe never reached the yielded wait-for-wake boundary. State: {:?}, serial: '{}'",
        vm.control.vcpu_state(1),
        vm.serial_text()
    );
    let probe_mark = vm.probe_event_count();

    vm.stage_wake(1, 1);
    assert!(
        vm.set_vcpu_affinity_to_empty(1).is_err(),
        "empty affinity mask should fail so the wake remains unpublished"
    );

    std::thread::sleep(Duration::from_millis(50));
    assert!(
        !vm.has_probe_event_since(probe_mark, |event| {
            event.kind == ProbeEventKind::WakeObserved && event.vcpu_id == 1
        }),
        "staged wake plus failed affinity should not release the yielded vCPU. State: {:?}, events: {:?}, serial: '{}'",
        vm.control.vcpu_state(1),
        vm.probe_events(),
        vm.serial_text()
    );

    vm.set_vcpu_affinity_to_core(1, 1)
        .expect("pin yielded vCPU thread before publishing wake");
    let publish_mark = vm.probe_event_count();
    vm.complete_wake(1);
    assert!(
        vm.wait_for_probe_event_since(publish_mark, Duration::from_secs(10), |event| {
            event.kind == ProbeEventKind::WakeObserved && event.vcpu_id == 1
        }),
        "yielded secondary vCPU did not resume after affinity succeeded and wake was published. State: {:?}, events: {:?}, serial: '{}'",
        vm.control.vcpu_state(1),
        vm.probe_events(),
        vm.serial_text()
    );
    assert!(
        vm.wait_until(Duration::from_secs(10), |fixture| {
            fixture.serial_text().contains("yield_gate_probe: done")
        }),
        "yield gate probe did not complete cleanly after published wake. events: {:?}, serial: '{}'",
        vm.probe_events(),
        vm.serial_text()
    );
    let output = vm.finish();
    assert!(
        output.contains("yield_gate_probe: done"),
        "yield gate probe did not preserve its completion marker after published wake. output: '{}'",
        output
    );
}

#[test]
fn test_two_vm_transfer_regression_uses_live_metrics_and_completes_guest_work() {
    init_tracing();

    let donor_binary = load_guest_app_binary("transfer_donor");
    let recipient_binary = load_guest_app_binary("transfer_recipient");

    let cores = available_vm_cores(4);
    let donor_core0 = cores[0];
    let donor_core1 = cores[1];
    let recipient_core0 = cores[2];
    let recipient_core1 = cores[3];

    let donor = InteractiveVm::boot_with_active_vcpus(
        &donor_binary,
        2,
        &[(0, donor_core0), (1, donor_core1)],
    );
    let recipient = InteractiveVm::boot_with_active_vcpus_and_memory(
        &recipient_binary,
        2,
        &[(0, recipient_core0), (1, recipient_core1)],
        HIGH_CONCURRENCY_GUEST_MEMORY_SIZE,
    );

    assert!(
        donor.wait_until(Duration::from_secs(2), |fixture| {
            fixture.serial_text().contains("transfer_donor: armed")
        }),
        "donor did not arm. Serial: '{}'",
        donor.serial_text()
    );
    assert!(
        recipient.wait_until(Duration::from_secs(2), |fixture| {
            fixture.serial_text().contains("transfer_recipient: armed")
        }),
        "recipient did not arm. Serial: '{}'",
        recipient.serial_text()
    );
    assert!(
        recipient.wait_until(Duration::from_secs(2), |fixture| {
            fixture.control.vcpu_state(1) == VcpuState::Yielded
        }),
        "recipient secondary vCPU never reached Yielded. State: {:?}, serial: '{}'",
        recipient.control.vcpu_state(1),
        recipient.serial_text()
    );

    std::thread::sleep(Duration::from_millis(50));
    assert!(
        !recipient
            .serial_text()
            .contains("transfer_recipient: worker on vCPU 1"),
        "recipient made secondary-vCPU progress before transfer. Serial: '{}'",
        recipient.serial_text()
    );

    let orchestrator = Orchestrator::new(OrchestratorConfig {
        queue_delay_grant_threshold_ns: 1,
        queue_delay_reclaim_threshold_ns: 1_000_000,
        min_hold_time: Duration::ZERO,
        ..Default::default()
    });
    let decision =
        wait_for_transfer_decision(&orchestrator, &donor, &recipient, Duration::from_secs(5));

    assert_eq!(decision.donor_vm, 0);
    assert_eq!(decision.recipient_vm, 1);
    assert_eq!(decision.recipient_vcpu, 1);
    assert!(
        decision.donor_vcpu <= 1,
        "unexpected donor vCPU: {:?}",
        decision
    );
    assert!(
        decision.core_id == donor_core0 || decision.core_id == donor_core1,
        "decision should donate one of the donor's active cores: {:?}",
        decision
    );

    donor
        .request_park_with_wake_retry(decision.donor_vcpu, decision.core_id, 32)
        .expect("request donor park");
    assert!(
        donor
            .control
            .bounded_wait_park_ack(decision.donor_vcpu, DEFAULT_PARK_ACK_TIMEOUT),
        "donor did not reach ParkAck. Serial: '{}'",
        donor.serial_text()
    );
    donor
        .set_vcpu_affinity(
            decision.donor_vcpu,
            &[donor_core0, donor_core1, recipient_core0],
        )
        .expect("move donor off transferred core");

    recipient.stage_wake(1, decision.core_id);
    recipient
        .set_vcpu_affinity_to_core(1, decision.core_id)
        .expect("pin recipient to transferred core");
    recipient.complete_wake(1);

    assert!(
        recipient.wait_until(Duration::from_secs(5), |fixture| {
            fixture
                .serial_text()
                .contains("transfer_recipient: worker on vCPU 1")
        }),
        "recipient never resumed work on vCPU 1 after transfer. State: {:?}, serial: '{}'",
        recipient.control.vcpu_state(1),
        recipient.serial_text()
    );
    assert!(
        recipient.wait_until(Duration::from_secs(10), |fixture| {
            fixture.serial_text().contains("transfer_recipient: done")
        }),
        "recipient never completed after transfer. State: {:?}, serial: '{}'",
        recipient.control.vcpu_state(1),
        recipient.serial_text()
    );
}

#[test]
fn test_vcpu_id_identification() {
    init_tracing();

    let binary = load_guest_app_binary("percpu_test");

    let output = run_app_all_active(&binary, 4);
    info!(output = %output.serial_output.replace('\n', "\\n"), "vCPU output");

    assert!(
        output.serial_output.contains("percpu_test boot on vCPU"),
        "percpu_test should print vCPU IDs. Got: '{}'",
        output.serial_output
    );
}

#[test]
fn test_vcpu_state_lifecycle() {
    let config = VmConfig {
        num_vcpus: 4,
        memory_size: 0x2000000,
        ..VmConfig::default()
    };

    let mut vm = Vm::new(config).expect("Failed to create VM");

    for i in 0..4 {
        assert_eq!(
            vm.vcpu_state(i),
            VcpuState::Dormant,
            "vCPU {} should be Dormant",
            i
        );
    }

    vm.activate(0);
    vm.activate(1);
    assert_eq!(vm.vcpu_state(0), VcpuState::Active(0));
    assert_eq!(vm.vcpu_state(1), VcpuState::Active(0));
    assert_eq!(vm.vcpu_state(2), VcpuState::Dormant);
    assert_eq!(vm.vcpu_state(3), VcpuState::Dormant);
    acknowledge_running(&vm, 0);

    vm.request_park(0);
    assert_eq!(vm.vcpu_state(0), VcpuState::Parking(0));
    assert_eq!(vm.vcpu_state(1), VcpuState::Active(0));

    assert!(!vm.check_parked(0));
    assert!(!vm.check_parked(1));
    assert!(!vm.check_yielded(0));
    assert!(!vm.check_yielded(1));
}
