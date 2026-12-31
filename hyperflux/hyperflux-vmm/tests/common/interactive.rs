//! A VM whose vCPU threads run while the test gives and takes cores.

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, Once, mpsc};
use std::thread::JoinHandle;
use std::time::{Duration, Instant};

use hyperflux_common::{
    ATTACHED_DIR_PORT, CONTROL_PLANE_BASE, CONTROL_PORT, ControlCommand, ControlStatus,
};
use hyperflux_vmm::control::{ControlPlane, TransitionError};
use hyperflux_vmm::vcpu::VcpuRunResult;
use hyperflux_vmm::{AttachedDirState, ForcedPreemption, OnFixedCore, VcpuState, Vm, VmConfig};

static SIGUSR1_INIT: Once = Once::new();
const TEST_PROBE_PORT: u16 = 0x511;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ProbeEventKind {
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
pub struct ProbeEvent {
    pub vcpu_id: usize,
    pub kind: ProbeEventKind,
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

pub struct InteractiveVm {
    _vm: Vm,
    pub control: Arc<ControlPlane>,
    pub serial_output: Arc<Mutex<Vec<u8>>>,
    probe_events: Arc<Mutex<Vec<ProbeEvent>>>,
    shutdown: Arc<AtomicBool>,
    forced_preemption: Arc<ForcedPreemption>,
    tids: Vec<i32>,
    handles: Vec<JoinHandle<()>>,
}

impl InteractiveVm {
    fn forced_preempt_delivery_is_coherent(control: &ControlPlane, vcpu_id: usize) -> bool {
        match control.vcpu_state(vcpu_id) {
            VcpuState::Parking(_) | VcpuState::Detached => {
                control.check_command(vcpu_id) == ControlCommand::ParkRequest
            }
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

    pub fn publish_wake(&self, vcpu_id: usize, core_id: usize) {
        self.control
            .publish_wake_on_core(vcpu_id, core_id)
            .expect("wake parked/yielded vCPU");
        self.interrupt_vcpu(vcpu_id);
    }

    pub fn stage_wake(&self, vcpu_id: usize, core_id: usize) {
        self.control
            .wake_on_core(vcpu_id, core_id)
            .expect("stage wake for parked/yielded vCPU");
    }

    pub fn complete_wake(&self, vcpu_id: usize) {
        self.control.complete_wake(vcpu_id);
        self.interrupt_vcpu(vcpu_id);
    }

    pub fn set_vcpu_affinity_to_core(&self, vcpu_id: usize, core_id: usize) -> std::io::Result<()> {
        self.set_vcpu_affinity(vcpu_id, &[core_id])
    }

    pub fn set_vcpu_affinity_to_empty(&self, vcpu_id: usize) -> std::io::Result<()> {
        self.set_vcpu_affinity(vcpu_id, &[])
    }

    pub fn set_vcpu_affinity(&self, vcpu_id: usize, cores: &[usize]) -> std::io::Result<()> {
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

    pub fn interrupt_vcpu(&self, vcpu_id: usize) {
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

    fn spawn_vcpu_threads(
        vcpus: Vec<hyperflux_vmm::VCpu>,
        control: Arc<ControlPlane>,
        attached_dir: Arc<AttachedDirState>,
        serial_output: Arc<Mutex<Vec<u8>>>,
        probe_events: Arc<Mutex<Vec<ProbeEvent>>>,
        shutdown: Arc<AtomicBool>,
        forced_preemption: Arc<ForcedPreemption>,
    ) -> (Vec<i32>, Vec<JoinHandle<()>>) {
        let (tid_tx, tid_rx) = mpsc::channel();
        let mut handles = Vec::with_capacity(vcpus.len());

        for mut vcpu in vcpus {
            let control = control.clone();
            let attached_dir = attached_dir.clone();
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
                                    } else if port == ATTACHED_DIR_PORT {
                                        attached_dir.handle_doorbell(&data, &mut OnFixedCore);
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

    pub fn boot_with_active_vcpus(
        binary: &[u8],
        num_vcpus: usize,
        active_vcpus: &[(usize, usize)],
    ) -> Self {
        Self::boot_with_active_vcpus_and_memory(binary, num_vcpus, active_vcpus, 0x2000000)
    }

    pub fn boot_with_active_vcpus_and_memory(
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

    pub fn boot_with_active_vcpus_and_config(
        binary: &[u8],
        config: VmConfig,
        active_vcpus: &[(usize, usize)],
    ) -> Self {
        install_sigusr1_handler();

        let num_vcpus = config.num_vcpus;
        let mut vm = super::build_vm(binary, config);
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
            vm.attached_dir().clone(),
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

    pub fn boot_active(binary: &[u8], num_vcpus: usize, core_id: usize) -> Self {
        Self::boot_with_active_vcpus(binary, num_vcpus, &[(0, core_id)])
    }

    pub fn vcpu_state_counts(&self) -> (usize, usize) {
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

    pub fn serial_text(&self) -> String {
        String::from_utf8_lossy(&self.serial_output.lock().unwrap()).into_owned()
    }

    pub fn probe_events(&self) -> Vec<ProbeEvent> {
        self.probe_events.lock().unwrap().clone()
    }

    pub fn probe_event_count(&self) -> usize {
        self.probe_events.lock().unwrap().len()
    }

    pub fn has_probe_event<F>(&self, predicate: F) -> bool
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

    pub fn has_probe_event_since<F>(&self, start: usize, predicate: F) -> bool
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

    pub fn wait_for_probe_event<F>(&self, timeout: Duration, predicate: F) -> bool
    where
        F: FnMut(ProbeEvent) -> bool + Copy,
    {
        self.wait_until(timeout, |fixture| fixture.has_probe_event(predicate))
    }

    pub fn wait_for_probe_event_since<F>(
        &self,
        start: usize,
        timeout: Duration,
        predicate: F,
    ) -> bool
    where
        F: FnMut(ProbeEvent) -> bool + Copy,
    {
        self.wait_until(timeout, |fixture| {
            fixture.has_probe_event_since(start, predicate)
        })
    }

    pub fn wait_until<F>(&self, timeout: Duration, mut predicate: F) -> bool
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

    pub fn request_park_with_wake_retry(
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

    pub fn request_forced_park(&self, vcpu_id: usize) -> Result<(), TransitionError> {
        self.control.try_request_park(vcpu_id)?;
        self.forced_preemption.request(vcpu_id);
        self.interrupt_vcpu(vcpu_id);
        Ok(())
    }

    /// Waits until the vCPU gives up its core after `request_forced_park`. FluxOS drops
    /// a request that arrives while it switches threads, so this asks again, like
    /// Fluxion.
    pub fn wait_for_forced_park(&self, vcpu_id: usize, timeout: Duration) -> bool {
        let deadline = Instant::now() + timeout;
        while !self
            .control
            .bounded_wait_park_ack(vcpu_id, Duration::from_millis(1))
        {
            if Instant::now() >= deadline {
                return false;
            }
            self.forced_preemption.request(vcpu_id);
            self.interrupt_vcpu(vcpu_id);
        }
        true
    }

    pub fn assert_forced_park_cycle(&self, vcpu_id: usize, expected_marker: &str) {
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

    pub fn finish(mut self) -> String {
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
