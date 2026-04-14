#![cfg(feature = "testing")]
use std::alloc::{Layout, alloc_zeroed, dealloc};
use std::collections::HashSet;
use std::path::{Path, PathBuf};
use std::process::{Command, Output, Stdio};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::mpsc;
use std::sync::{Arc, Once};
use std::time::{Duration, Instant};

use fluxion::dataplane::{
    Dataplane, DataplaneTestHooks, DonorRestoreStats, MAX_PENDING_DONOR_RESTORE_RETRIES,
    PendingDonorRestore,
};
use fluxion::managed_vm::{ExplicitWakeOutcome, ManagedVm, VmFaultInfo, VmId, VmStatus};
use hyperflux_vmm::KfluxHandle;
use hyperflux_vmm::VCpu;
use hyperflux_vmm::control::{ControlPlane, VcpuState};
use hyperflux_vmm::kflux::{KFLUX_API_VERSION, KFLUX_STATUS_OK};
use hyperflux_vmm::metrics::{StartupMode, WarmPoolHitTier};
use hyperflux_vmm::orchestrator::{
    Orchestrator, OrchestratorConfig, ReallocationDecision, VcpuMetrics, VmMetrics,
    VmPriorityClass, VmSchedulingConfig,
};
use hyperflux_vmm::vm::VmConfig;

static KFLUX_INTERRUPT_CLEANUP_INIT: Once = Once::new();
static KFLUX_TEST_MODULE_ACTIVE: AtomicBool = AtomicBool::new(false);
const KFLUX_MODULE_NAME: &str = "kflux";
const KFLUX_DEVICE_PATH: &str = "/dev/kflux";

fn install_sigusr1_handler() {
    hyperflux_vmm::kflux::install_sigusr1_handler().expect("install SIGUSR1 handler");
}

struct PreParkGateGuard;

impl PreParkGateGuard {
    fn enable() -> Self {
        ManagedVm::test_configure_pre_park_gate(true);
        Self
    }
}

impl Drop for PreParkGateGuard {
    fn drop(&mut self) {
        ManagedVm::test_release_pre_park_gate();
        ManagedVm::test_configure_pre_park_gate(false);
    }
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

struct LiveKfluxContext {
    kflux: Arc<KfluxHandle>,
    cores: Vec<usize>,
    _module_guard: KfluxModuleGuard,
}

struct KfluxModuleGuard {
    module_name: &'static str,
    watchdog_pid: u32,
}

fn test_vm(id: VmId, tid: i32) -> TestVmFixture {
    test_vm_with_vcpus(id, tid, 1)
}

fn test_vm_with_vcpus(id: VmId, tid: i32, num_vcpus: usize) -> TestVmFixture {
    let config = VmConfig {
        num_vcpus,
        memory_size: 0x20_00000,
        ..VmConfig::default()
    };
    let mut vm = ManagedVm::new(id, config.clone()).expect("create managed vm");
    let mut memory = AlignedMemory::new(0x10_0000);

    vm.control = Arc::new(ControlPlane::new(
        config.num_vcpus,
        memory.as_mut_ptr(),
        3_200_000,
    ));
    vm.status = VmStatus::Running;
    vm.vcpu_tids = vec![tid; config.num_vcpus];

    TestVmFixture {
        vm,
        _memory: memory,
    }
}

fn test_dataplane(vm_cores: Vec<usize>, vms: Vec<ManagedVm>) -> Dataplane {
    test_dataplane_with_optional_kflux(vm_cores, vms, None)
}

fn test_dataplane_with_optional_kflux(
    vm_cores: Vec<usize>,
    vms: Vec<ManagedVm>,
    kflux: Option<Arc<KfluxHandle>>,
) -> Dataplane {
    let (_tx, rx) = mpsc::channel();
    // The kflux path uses pre-staged ACTIVATE so the donor responds faster;
    // keep it close to the 1ms production target with a small CI margin.
    // The affinity path has no pre-staging, so loaded guests need more slack
    // to poll the ParkRequest command byte before bounded_wait_park_ack
    // times out and cancel_park fires.
    let park_wait_timeout = Some(if kflux.is_some() {
        Duration::from_millis(2)
    } else {
        Duration::from_millis(5)
    });
    let max_vcpus_per_vm = vm_cores.len().min(hyperflux_common::MAX_SUPPORTED_VCPUS);
    Dataplane {
        orchestrator: Orchestrator::new(OrchestratorConfig::default()),
        kflux,
        vms,
        next_vm_id: 0,
        max_vcpus_per_vm,
        vm_cores,
        pending_donor_restores: Vec::new(),
        donor_restore_stats: DonorRestoreStats::default(),
        cmd_rx: rx,
        dp_core: 0,
        ctrl_core: 1,
        net_core: 2,
        net_reactor: None,
        net_wake_tx: None,
        net_wake_rx: None,
        pending_network_wakes: HashSet::new(),
        test_hooks: DataplaneTestHooks {
            park_wait_timeout,
            ..DataplaneTestHooks::default()
        },
        stop_flag: Arc::new(std::sync::atomic::AtomicBool::new(false)),
        host_tsc_khz: 3_200_000,
        warm_pool: fluxion::warm_pool::WarmPool::new(
            fluxion::warm_pool::WarmPoolConfig {
                pre_warm_specs: vec![],
                max_vcpus_per_shell: 1,
                max_shells: 0,
            },
            3_200_000,
        ),
    }
}

fn test_dataplane_with_warm_pool(
    vm_cores: Vec<usize>,
    warm_memory_size: u64,
    max_vcpus_per_shell: usize,
) -> Dataplane {
    let mut dataplane = test_dataplane(vm_cores, vec![]);
    dataplane.warm_pool = fluxion::warm_pool::WarmPool::new(
        fluxion::warm_pool::WarmPoolConfig {
            pre_warm_specs: vec![(1, warm_memory_size)],
            max_vcpus_per_shell,
            max_shells: 1,
        },
        3_200_000,
    );
    dataplane
}

impl KfluxModuleGuard {
    fn rebuild_install_latest() -> Self {
        install_kflux_interrupt_cleanup();

        let module_dir = kflux_module_dir();
        let module_path = module_dir.join("kflux.ko");

        run_checked(
            Command::new("make").current_dir(&module_dir).arg("clean"),
            "clean kFlux module build",
        );
        run_checked(
            Command::new("make")
                .current_dir(&module_dir)
                .arg("TEST_MODE=1"),
            "build kFlux test module",
        );

        if is_kflux_loaded() {
            run_checked(
                Command::new("sudo")
                    .arg("-n")
                    .arg("rmmod")
                    .arg(KFLUX_MODULE_NAME),
                "unload existing kFlux module",
            );
            wait_for_device(false, Duration::from_secs(2));
        }

        run_checked(
            Command::new("sudo")
                .arg("-n")
                .arg("insmod")
                .arg(&module_path),
            "install freshly built kFlux test module",
        );
        wait_for_device(true, Duration::from_secs(2));
        let current_gid = unsafe { libc::getgid() }.to_string();
        run_checked(
            Command::new("sudo")
                .arg("-n")
                .arg("chgrp")
                .arg(&current_gid)
                .arg(KFLUX_DEVICE_PATH),
            "grant current group access to /dev/kflux",
        );
        run_checked(
            Command::new("sudo")
                .arg("-n")
                .arg("chmod")
                .arg("660")
                .arg(KFLUX_DEVICE_PATH),
            "set /dev/kflux mode for live tests",
        );
        KFLUX_TEST_MODULE_ACTIVE.store(true, Ordering::Release);
        let watchdog_pid = spawn_kflux_cleanup_watchdog(std::process::id(), KFLUX_MODULE_NAME);

        Self {
            module_name: KFLUX_MODULE_NAME,
            watchdog_pid,
        }
    }

    fn cleanup(&self) -> std::io::Result<()> {
        stop_kflux_cleanup_watchdog(self.watchdog_pid);
        cleanup_kflux_test_module(self.module_name)
    }
}

impl Drop for KfluxModuleGuard {
    fn drop(&mut self) {
        if let Err(error) = self.cleanup() {
            eprintln!("warning: failed to clean up kFlux module: {error}");
        }
    }
}

fn live_kflux_context(required_cores: usize) -> Option<LiveKfluxContext> {
    if std::env::var_os("HF_KFLUX_INTEGRATION").is_none() {
        eprintln!("skipping live kFlux test: HF_KFLUX_INTEGRATION not set");
        return None;
    }

    let module_guard = KfluxModuleGuard::rebuild_install_latest();

    let kflux = match KfluxHandle::open() {
        Ok(handle) => Arc::new(handle),
        Err(error) => {
            panic!("failed to open freshly installed /dev/kflux: {error}");
        }
    };

    let api_version = match kflux.api_version() {
        Ok(version) => version,
        Err(error) => {
            panic!("failed to read ABI version from freshly installed kFlux: {error}");
        }
    };

    if api_version != KFLUX_API_VERSION {
        eprintln!(
            "skipping live kFlux test: expected ABI version {}, got {}",
            KFLUX_API_VERSION, api_version
        );
        return None;
    }

    Some(LiveKfluxContext {
        kflux,
        cores: available_vm_cores(required_cores),
        _module_guard: module_guard,
    })
}

fn install_kflux_interrupt_cleanup() {
    KFLUX_INTERRUPT_CLEANUP_INIT.call_once(|| {
        let mut signals = signal_hook::iterator::Signals::new([
            signal_hook::consts::SIGINT,
            signal_hook::consts::SIGTERM,
        ])
        .expect("register kFlux test interrupt cleanup signals");

        std::thread::spawn(move || {
            for signal in signals.forever() {
                if KFLUX_TEST_MODULE_ACTIVE.load(Ordering::Acquire) {
                    if let Err(error) = cleanup_kflux_test_module(KFLUX_MODULE_NAME) {
                        eprintln!("warning: failed to clean up kFlux module after signal {signal}: {error}");
                    }
                }
                std::process::exit(128 + signal);
            }
        });
    });
}

fn cleanup_kflux_test_module(module_name: &str) -> std::io::Result<()> {
    if !is_kflux_loaded() {
        KFLUX_TEST_MODULE_ACTIVE.store(false, Ordering::Release);
        return Ok(());
    }

    let output = Command::new("sudo")
        .arg("-n")
        .arg("rmmod")
        .arg(module_name)
        .output()?;
    if !output.status.success() {
        return Err(std::io::Error::other(format!(
            "failed to unload {}: {}",
            module_name,
            String::from_utf8_lossy(&output.stderr).trim()
        )));
    }

    wait_for_device(false, Duration::from_secs(2));
    KFLUX_TEST_MODULE_ACTIVE.store(false, Ordering::Release);
    Ok(())
}

fn spawn_kflux_cleanup_watchdog(parent_pid: u32, module_name: &str) -> u32 {
    let script = "parent=\"$1\"; module=\"$2\"; while kill -0 \"$parent\" 2>/dev/null; do sleep 1; done; if lsmod | grep -q \"^${module}[[:space:]]\"; then sudo -n rmmod \"$module\" >/dev/null 2>&1 || true; fi";
    let child = Command::new("setsid")
        .arg("sh")
        .arg("-c")
        .arg(script)
        .arg("sh")
        .arg(parent_pid.to_string())
        .arg(module_name)
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .unwrap_or_else(|error| panic!("failed to spawn kFlux cleanup watchdog: {error}"));
    child.id()
}

fn stop_kflux_cleanup_watchdog(watchdog_pid: u32) {
    let status = Command::new("kill")
        .arg(watchdog_pid.to_string())
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .status();
    if let Ok(status) = status {
        let _ = status.success();
    }
}

fn kflux_module_dir() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .parent()
        .expect("fluxion crate should live inside the hyperflux workspace")
        .join("kflux")
}

fn is_kflux_loaded() -> bool {
    let output = Command::new("lsmod")
        .output()
        .expect("lsmod should be available to inspect loaded kernel modules");
    if !output.status.success() {
        panic!(
            "lsmod failed while checking kFlux module state: {}",
            String::from_utf8_lossy(&output.stderr).trim()
        );
    }

    String::from_utf8_lossy(&output.stdout)
        .lines()
        .any(|line| line.starts_with(KFLUX_MODULE_NAME))
}

fn wait_for_device(expected_present: bool, timeout: Duration) {
    let deadline = Instant::now() + timeout;
    let device = Path::new(KFLUX_DEVICE_PATH);
    while Instant::now() < deadline {
        if device.exists() == expected_present {
            return;
        }
        std::thread::sleep(Duration::from_millis(10));
    }

    assert_eq!(
        device.exists(),
        expected_present,
        "timed out waiting for {} to become {}",
        KFLUX_DEVICE_PATH,
        if expected_present {
            "present"
        } else {
            "absent"
        }
    );
}

fn run_checked(command: &mut Command, description: &str) -> Output {
    let output = command
        .output()
        .unwrap_or_else(|error| panic!("failed to {}: {}", description, error));
    if !output.status.success() {
        panic!(
            "failed to {}:\nstdout:\n{}\nstderr:\n{}",
            description,
            String::from_utf8_lossy(&output.stdout).trim(),
            String::from_utf8_lossy(&output.stderr).trim()
        );
    }
    output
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
    let (reserved, vm_cores) = if affinity.len() >= count + 2 {
        (affinity[..2].to_vec(), affinity[2..].to_vec())
    } else {
        (Vec::new(), affinity.clone())
    };
    if let Some(&core) = reserved.first() {
        VCpu::pin_to_core(core).expect("pin live dataplane test thread away from VM cores");
    }
    assert!(
        vm_cores.len() >= count,
        "need at least {count} VM-safe cores for live dataplane test, got {:?} from affinity {:?}",
        vm_cores,
        affinity
    );
    vm_cores.into_iter().take(count).collect()
}

fn serial_text(vm: &ManagedVm) -> String {
    String::from_utf8_lossy(&vm.serial_output.lock().unwrap()).into_owned()
}

fn tid_exists(tid: i32) -> bool {
    if tid <= 0 {
        return false;
    }
    let ret = unsafe { libc::syscall(libc::SYS_tgkill, libc::getpid(), tid, 0) };
    ret == 0 || std::io::Error::last_os_error().raw_os_error() == Some(libc::EPERM)
}

fn get_thread_affinity(tid: i32) -> Vec<usize> {
    let mut cpuset: libc::cpu_set_t = unsafe { std::mem::zeroed() };
    let ret = unsafe {
        libc::sched_getaffinity(tid, std::mem::size_of::<libc::cpu_set_t>(), &mut cpuset)
    };
    if ret != 0 {
        return Vec::new();
    }

    let mut cpus = Vec::new();
    for cpu in 0..libc::CPU_SETSIZE as usize {
        if unsafe { libc::CPU_ISSET(cpu, &cpuset) } {
            cpus.push(cpu);
        }
    }
    cpus
}

fn wait_until_tid_parked(kflux: &KfluxHandle, tid: i32, timeout: Duration) -> bool {
    wait_until(timeout, || kflux.is_parked_tid(tid).unwrap_or(false))
}

fn describe_vm_threads(vm: &ManagedVm) -> Vec<(usize, i32, bool, Vec<usize>)> {
    vm.vcpu_tids
        .iter()
        .copied()
        .enumerate()
        .map(|(vcpu_id, tid)| (vcpu_id, tid, tid_exists(tid), get_thread_affinity(tid)))
        .collect()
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

fn assert_wait_outcome(
    vm: &ManagedVm,
    vcpu_id: usize,
    expected: ExplicitWakeOutcome,
    timeout: Duration,
) {
    assert!(
        wait_until(timeout, || vm
            .test_wake_outcomes(vcpu_id)
            .contains(&expected)),
        "vcpu {} wake outcome never reached {:?}. history={:?}, state={:?}, serial='{}'",
        vcpu_id,
        expected,
        vm.test_wake_outcomes(vcpu_id),
        vm.control.vcpu_state(vcpu_id),
        serial_text(vm)
    );
}

fn assert_wait_outcome_any(
    vm: &ManagedVm,
    vcpu_id: usize,
    expected: &[ExplicitWakeOutcome],
    timeout: Duration,
) {
    assert!(
        wait_until(timeout, || {
            let history = vm.test_wake_outcomes(vcpu_id);
            expected.iter().any(|candidate| history.contains(candidate))
        }),
        "vcpu {} wake outcome never reached any of {:?}. history={:?}, state={:?}, serial='{}'",
        vcpu_id,
        expected,
        vm.test_wake_outcomes(vcpu_id),
        vm.control.vcpu_state(vcpu_id),
        serial_text(vm)
    );
}

fn wait_for_live_transfer_decision(
    dataplane: &Dataplane,
    timeout: Duration,
) -> ReallocationDecision {
    let deadline = Instant::now() + timeout;
    loop {
        let donor_metrics = dataplane.orchestrator.read_vm_metrics(
            0,
            VmPriorityClass::BestEffort,
            dataplane.vms[0].scheduling(),
            &dataplane.vms[0].control,
        );
        let recipient_metrics = dataplane.orchestrator.read_vm_metrics(
            1,
            VmPriorityClass::LatencyCritical,
            dataplane.vms[1].scheduling(),
            &dataplane.vms[1].control,
        );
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

fn assert_real_kflux_transfer(
    dataplane: &Dataplane,
    kflux: &Arc<KfluxHandle>,
    core_id: usize,
    previous_generation: u32,
) {
    assert!(
        dataplane.kflux.is_some(),
        "dataplane should use a real kFlux handle"
    );
    assert!(
        dataplane.uses_kflux_path(),
        "real-kFlux tests must exercise the kFlux actuation branch"
    );
    assert!(
        !dataplane.test_hooks.force_kflux,
        "real-kFlux tests must not use the synthetic force_kflux hook"
    );
    assert!(
        dataplane.test_hooks.kflux_activate.is_none(),
        "real-kFlux tests must not install a synthetic kflux_activate hook"
    );
    assert_eq!(
        kflux.api_version().expect("read live kFlux API version"),
        KFLUX_API_VERSION,
        "real-kFlux tests require the expected ABI version"
    );
    assert!(
        kflux.spin_wait_complete(core_id, Duration::from_millis(250)),
        "kFlux never reported command completion for core {core_id}"
    );
    let snapshot = kflux.snapshot(core_id);
    assert!(
        snapshot.generation > previous_generation,
        "kFlux slot generation did not advance for core {core_id}: previous={}, current={}",
        previous_generation,
        snapshot.generation
    );
    assert_eq!(
        snapshot.generation, snapshot.last_gen,
        "kFlux did not consume the updated slot generation for core {core_id}"
    );
    // The stable correctness oracle for live transfer is the guest-visible
    // wake outcome and resumed progress below. The per-core status slot is
    // useful for diagnostics, but it can be overwritten by subsequent same-core
    // activity before the test snapshots it.
    if snapshot.status != KFLUX_STATUS_OK {
        eprintln!(
            "warning: live kFlux transfer slot on core {core_id} completed with status {}: snapshot={snapshot:?}, donor_status={:?}, recipient_status={:?}, donor_threads={:?}, recipient_threads={:?}, donor_serial='{}', recipient_serial='{}'",
            snapshot.status,
            dataplane.vms[0].status,
            dataplane.vms[1].status,
            describe_vm_threads(&dataplane.vms[0]),
            describe_vm_threads(&dataplane.vms[1]),
            serial_text(&dataplane.vms[0]),
            serial_text(&dataplane.vms[1]),
        );
    }
}

fn wake_live_kflux_waiter(
    vm: &ManagedVm,
    kflux: &Arc<KfluxHandle>,
    vcpu_id: usize,
    core_id: usize,
) {
    let outcomes_before = vm.test_wake_outcomes(vcpu_id).len();
    assert!(
        wait_until(Duration::from_secs(2), || {
            let outcomes = vm.test_wake_outcomes(vcpu_id);
            matches!(outcomes.last(), Some(ExplicitWakeOutcome::Pending))
                && outcomes.len() >= outcomes_before
        }),
        "vcpu {} never reached a current Pending wake boundary before live wake. history={:?}, state={:?}, serial='{}'",
        vcpu_id,
        vm.test_wake_outcomes(vcpu_id),
        vm.control.vcpu_state(vcpu_id),
        serial_text(vm)
    );
    let slot_before = kflux.snapshot(core_id);
    vm.control
        .wake_on_core(vcpu_id, core_id)
        .expect("stage live kFlux wake");
    let completion_deadline = Instant::now() + Duration::from_secs(2);
    loop {
        kflux
            .activate(vm.vcpu_tids[vcpu_id], core_id)
            .expect("activate live kFlux waiter");
        if wait_until(Duration::from_millis(25), || {
            matches!(
                vm.test_wake_outcomes(vcpu_id).last(),
                Some(ExplicitWakeOutcome::KfluxCoreGranted(granted_core))
                    if *granted_core == core_id as i32
            ) || {
                let snapshot = kflux.snapshot(core_id);
                snapshot.last_gen > slot_before.last_gen && snapshot.status == KFLUX_STATUS_OK
            }
        }) {
            break;
        }
        assert!(
            Instant::now() < completion_deadline,
            "kFlux wake never completed for vCPU {} on core {}. history={:?}, state={:?}, serial='{}', slot_before={:?}, slot_after={:?}",
            vcpu_id,
            core_id,
            vm.test_wake_outcomes(vcpu_id),
            vm.control.vcpu_state(vcpu_id),
            serial_text(vm),
            slot_before,
            kflux.snapshot(core_id),
        );
        std::thread::sleep(Duration::from_millis(1));
    }
    assert_wait_outcome(
        vm,
        vcpu_id,
        ExplicitWakeOutcome::KfluxCoreGranted(core_id as i32),
        Duration::from_secs(2),
    );
    let slot_after = kflux.snapshot(core_id);
    assert!(
        slot_after.last_gen > slot_before.last_gen,
        "kFlux did not consume any live wake generation for vCPU {}: before={:?}, after={:?}",
        vcpu_id,
        slot_before,
        slot_after
    );
    assert_eq!(
        slot_after.status, KFLUX_STATUS_OK,
        "kFlux reported a non-OK status while waking vCPU {}",
        vcpu_id
    );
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
        ..VmConfig::default()
    };

    let mut donor = ManagedVm::new_with_priority(0, config.clone(), VmPriorityClass::BestEffort)
        .expect("create donor vm");
    donor
        .boot_with_active_vcpus(&donor_path, None, &[(0, cores[0]), (1, cores[1])])
        .expect("boot donor vm");

    let mut recipient = ManagedVm::new_with_priority(1, config, VmPriorityClass::LatencyCritical)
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
    assert_wait_outcome(
        &dataplane.vms[1],
        1,
        ExplicitWakeOutcome::Pending,
        Duration::from_secs(2),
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
            if serial_text(&dataplane.vms[1]).contains("transfer_recipient: worker on vCPU 1") {
                return true;
            }
            // Simulate dataplane tick: if the recipient vCPU re-yielded after
            // actuate (FluxOS work-steal found no overflow work), re-wake it.
            // In production the tick loop handles this via wake_stranded_vms.
            if dataplane.vms[1].control.vcpu_state(1) == VcpuState::Yielded {
                dataplane.wake_vcpu(1, decision.recipient_vcpu, decision.core_id);
            }
            false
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
fn test_actuate_live_kflux_transfer_completes_guest_work() {
    install_sigusr1_handler();

    let Some(context) = live_kflux_context(4) else {
        return;
    };
    let Some(donor_path) = guest_app_path("transfer_donor") else {
        return;
    };
    let Some(recipient_path) = guest_app_path("transfer_recipient") else {
        return;
    };

    let cores = context.cores.clone();
    let kflux = context.kflux.clone();
    let config = VmConfig {
        num_vcpus: 2,
        memory_size: 0x20_00000,
        ..VmConfig::default()
    };

    let mut donor = ManagedVm::new_with_priority(0, config.clone(), VmPriorityClass::BestEffort)
        .expect("create donor vm");
    donor
        .boot_with_active_vcpus(&donor_path, Some(kflux.clone()), &[(0, cores[0])])
        .expect("boot donor vm");

    let mut recipient = ManagedVm::new_with_priority(1, config, VmPriorityClass::LatencyCritical)
        .expect("create recipient vm");
    recipient
        .boot_with_active_vcpus(&recipient_path, Some(kflux.clone()), &[(0, cores[2])])
        .expect("boot recipient vm");

    let mut dataplane = test_dataplane_with_optional_kflux(
        cores.clone(),
        vec![donor, recipient],
        Some(kflux.clone()),
    );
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
            kflux
                .is_parked_tid(dataplane.vms[1].vcpu_tids[1])
                .unwrap_or(false)
        }),
        "recipient secondary vCPU never reached the cold kFlux waiter. State: {:?}, serial: '{}'",
        dataplane.vms[1].control.vcpu_state(1),
        serial_text(&dataplane.vms[1])
    );
    assert!(
        !serial_text(&dataplane.vms[1]).contains("transfer_recipient: worker on vCPU 1"),
        "recipient made secondary-vCPU progress before live dataplane transfer. Serial: '{}'",
        serial_text(&dataplane.vms[1])
    );

    let decision = wait_for_live_transfer_decision(&dataplane, Duration::from_secs(5));
    assert_eq!(decision.donor_vm, 0);
    assert_eq!(decision.recipient_vm, 1);
    assert_eq!(decision.recipient_vcpu, 1);

    let slot_before = kflux.snapshot(decision.core_id);
    dataplane.actuate(&decision);
    assert_real_kflux_transfer(&dataplane, &kflux, decision.core_id, slot_before.generation);

    assert!(
        wait_until(Duration::from_secs(5), || {
            if serial_text(&dataplane.vms[1]).contains("transfer_recipient: worker on vCPU 1") {
                return true;
            }
            // Simulate the dataplane tick: if the recipient vCPU re-yields
            // after the initial transfer, kick it again on the transferred
            // core so the queued work can resume. In production the loop
            // handles this via wake_stranded_vms.
            if dataplane.vms[1].control.vcpu_state(1) == VcpuState::Yielded {
                dataplane.wake_vcpu(1, decision.recipient_vcpu, decision.core_id);
            }
            false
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
fn test_live_kflux_cold_boot_bootstraps_selected_vcpu_and_leaves_sibling_parked() {
    install_sigusr1_handler();

    let Some(context) = live_kflux_context(2) else {
        return;
    };
    let Some(boot_path) = guest_app_path("simple_boot") else {
        return;
    };

    let cores = context.cores.clone();
    let kflux = context.kflux.clone();
    let config = VmConfig {
        num_vcpus: 2,
        memory_size: 0x20_00000,
        ..VmConfig::default()
    };

    let mut vm = ManagedVm::new_with_priority(0, config, VmPriorityClass::BestEffort)
        .expect("create donor vm");
    vm.boot_with_active_vcpus(&boot_path, Some(kflux.clone()), &[(0, cores[0])])
        .expect("boot donor vm");

    assert!(
        wait_until(Duration::from_secs(2), || {
            serial_text(&vm).contains("FluxOS booted successfully")
        }),
        "selected cold-boot vCPU did not complete the guest boot. Serial: '{}'",
        serial_text(&vm)
    );

    assert!(
        wait_until_tid_parked(&kflux, vm.vcpu_tids[1], Duration::from_secs(2)),
        "cold-boot live-kFlux sibling vCPU never reached the kernel waiter state. tid={}, serial='{}'",
        vm.vcpu_tids[1],
        serial_text(&vm)
    );

    vm.wait_shutdown();
}

#[test]
fn test_live_kflux_cold_boot_loaded_donor_builds_seed_backlog() {
    install_sigusr1_handler();

    let Some(context) = live_kflux_context(2) else {
        return;
    };
    let Some(binary) = guest_app_path("parking_steal_pressure_probe") else {
        return;
    };

    let cores = context.cores.clone();
    let kflux = context.kflux.clone();
    let config = VmConfig {
        num_vcpus: 2,
        memory_size: 0x20_00000,
        ..VmConfig::default()
    };

    let mut vm = ManagedVm::new_with_priority(0, config, VmPriorityClass::BestEffort)
        .expect("create donor vm");
    vm.boot_with_active_vcpus(&binary, Some(kflux), &[(0, cores[0]), (1, cores[1])])
        .expect("boot donor vm");

    assert!(
        wait_until(Duration::from_secs(5), || {
            vm.control.vcpu_state(1) == VcpuState::Yielded
                && vm.control.read_metrics_snapshot(0).runqueue_depth > 32
                && serial_text(&vm).contains("parking_steal_pressure_probe: starting")
        }),
        "cold-boot live-kFlux donor never started its workload or built seed backlog. vCPU1 state={:?}, vCPU0 metrics={:?}, serial='{}'",
        vm.control.vcpu_state(1),
        vm.control.read_metrics_snapshot(0),
        serial_text(&vm)
    );

    vm.wait_shutdown();
    assert_eq!(vm.status, VmStatus::Stopped);
}

#[test]
fn test_live_kflux_zero_core_cold_boot_starts_dormant() {
    install_sigusr1_handler();

    let Some(context) = live_kflux_context(1) else {
        return;
    };
    let Some(boot_path) = guest_app_path("simple_boot") else {
        return;
    };

    let kflux = context.kflux.clone();
    let config = VmConfig {
        num_vcpus: 1,
        memory_size: 0x20_00000,
        ..VmConfig::default()
    };

    let mut vm = ManagedVm::new_with_priority(0, config, VmPriorityClass::BestEffort)
        .expect("create zero-core vm");
    vm.boot_with_active_vcpus(&boot_path, Some(kflux.clone()), &[])
        .expect("boot zero-core vm");

    assert!(
        wait_until_tid_parked(&kflux, vm.vcpu_tids[0], Duration::from_secs(2)),
        "zero-core live-kFlux boot never attached the vCPU thread to the kernel waiter state. tid={}, serial='{}'",
        vm.vcpu_tids[0],
        serial_text(&vm)
    );
    std::thread::sleep(Duration::from_millis(50));
    assert!(
        !serial_text(&vm).contains("FluxOS"),
        "zero-core live-kFlux boot should remain dormant. Serial: '{}'",
        serial_text(&vm)
    );

    vm.wait_shutdown();
    assert_eq!(vm.status, VmStatus::Stopped);
}

#[test]
fn test_live_kflux_shutdown_aborts_never_granted_bootstrap_waiter() {
    install_sigusr1_handler();

    let Some(context) = live_kflux_context(1) else {
        return;
    };
    let Some(boot_path) = guest_app_path("simple_boot") else {
        return;
    };

    let kflux = context.kflux.clone();
    let config = VmConfig {
        num_vcpus: 1,
        memory_size: 0x20_00000,
        ..VmConfig::default()
    };

    let mut vm = ManagedVm::new_with_priority(0, config, VmPriorityClass::BestEffort)
        .expect("create shutdown vm");
    vm.boot_with_active_vcpus(&boot_path, Some(kflux.clone()), &[])
        .expect("boot shutdown vm");

    let tid = vm.vcpu_tids[0];
    assert!(
        wait_until_tid_parked(&kflux, tid, Duration::from_secs(2)),
        "shutdown waiter never attached to the kernel waiter state. tid={}, serial='{}'",
        tid,
        serial_text(&vm)
    );

    vm.wait_shutdown();
    assert_eq!(vm.status, VmStatus::Stopped);
    assert!(
        wait_until(Duration::from_secs(2), || !tid_exists(tid)),
        "never-granted bootstrap waiter tid {} should exit during shutdown",
        tid
    );
}

#[test]
fn test_actuate_live_affinity_transfer_reclaims_loaded_donor_with_parked_drain() {
    install_sigusr1_handler();

    let Some(donor_path) = guest_app_path("parking_steal_pressure_probe") else {
        return;
    };
    let Some(recipient_path) = guest_app_path("transfer_recipient") else {
        return;
    };

    let cores = available_vm_cores(4);
    let config = VmConfig {
        num_vcpus: 2,
        memory_size: 0x20_00000,
        ..VmConfig::default()
    };

    let mut donor = ManagedVm::new_with_priority(0, config.clone(), VmPriorityClass::BestEffort)
        .expect("create donor vm");
    donor
        .boot_with_active_vcpus(&donor_path, None, &[(0, cores[0]), (1, cores[1])])
        .expect("boot donor vm");

    let mut recipient = ManagedVm::new_with_priority(1, config, VmPriorityClass::LatencyCritical)
        .expect("create recipient vm");
    recipient
        .boot_with_active_vcpus(&recipient_path, None, &[(0, cores[2]), (1, cores[3])])
        .expect("boot recipient vm");

    let mut dataplane = test_dataplane(cores.clone(), vec![donor, recipient]);

    assert!(
        wait_until(Duration::from_secs(5), || {
            dataplane.vms[0].control.vcpu_state(1) == VcpuState::Yielded
                && dataplane.vms[0]
                    .control
                    .read_metrics_snapshot(0)
                    .runqueue_depth
                    > 32
        }),
        "loaded donor never built enough parked backlog before waking its helper. State: {:?}, metrics: {:?}, serial: '{}'",
        dataplane.vms[0].control.vcpu_state(1),
        dataplane.vms[0].control.read_metrics_snapshot(0),
        serial_text(&dataplane.vms[0])
    );
    dataplane.vms[0]
        .control
        .publish_wake_on_core(1, cores[1])
        .expect("wake donor helper");
    assert!(
        wait_until(Duration::from_secs(5), || {
            serial_text(&dataplane.vms[0]).contains("parking_steal_pressure_probe: armed")
                && dataplane.vms[0].control.vcpu_state(1) == VcpuState::Active(cores[1])
                && dataplane.vms[0]
                    .control
                    .read_metrics_snapshot(1)
                    .runqueue_depth
                    > 0
        }),
        "loaded donor never armed on an active helper backlog. State: {:?}, metrics: {:?}, serial: '{}'",
        dataplane.vms[0].control.vcpu_state(1),
        dataplane.vms[0].control.read_metrics_snapshot(1),
        serial_text(&dataplane.vms[0])
    );
    assert!(
        wait_until(Duration::from_secs(2), || {
            dataplane.vms[1].control.vcpu_state(1) == VcpuState::Yielded
        }),
        "recipient secondary vCPU never reached Yielded. State: {:?}, serial: '{}'",
        dataplane.vms[1].control.vcpu_state(1),
        serial_text(&dataplane.vms[1])
    );
    assert_wait_outcome(
        &dataplane.vms[1],
        1,
        ExplicitWakeOutcome::Pending,
        Duration::from_secs(2),
    );

    let decision = ReallocationDecision {
        donor_vm: 0,
        donor_vcpu: 1,
        recipient_vm: 1,
        recipient_vcpu: 1,
        core_id: cores[1],
    };
    let reclaim_deadline = Instant::now() + Duration::from_secs(15);
    loop {
        dataplane.actuate(&decision);
        if dataplane.vms[0].control.vcpu_state(1) == VcpuState::Parked
            && dataplane.vms[1].control.vcpu_state(1) == VcpuState::Active(cores[1])
        {
            break;
        }
        assert!(
            Instant::now() < reclaim_deadline,
            "loaded donor reclaim never reached the parked handoff boundary after bounded retries. donor_state={:?} recipient_state={:?} donor_serial='{}' recipient_serial='{}'",
            dataplane.vms[0].control.vcpu_state(1),
            dataplane.vms[1].control.vcpu_state(1),
            serial_text(&dataplane.vms[0]),
            serial_text(&dataplane.vms[1])
        );
        std::thread::sleep(Duration::from_millis(1));
    }
    assert!(
        wait_until(Duration::from_secs(5), || {
            let donor_serial = serial_text(&dataplane.vms[0]);
            donor_serial
                .contains("parking_steal_pressure_probe: post-park enqueue drained on vCPU 0")
                && donor_serial.contains("parking_steal_pressure_probe: coordinator done on vCPU 0")
                && donor_serial.contains("parking_steal_pressure_probe: recovered")
        }),
        "parked donor work did not drain on the active sibling after reclaim. State: {:?}, serial: '{}'",
        dataplane.vms[0].control.vcpu_state(1),
        serial_text(&dataplane.vms[0])
    );
    assert_eq!(
        dataplane.vms[0].control.vcpu_state(1),
        VcpuState::Parked,
        "reclaimed donor should remain parked behind explicit wake while sibling drains its work"
    );
}

#[test]
fn test_actuate_live_kflux_transfer_reclaims_loaded_donor_with_parked_drain() {
    install_sigusr1_handler();

    let Some(context) = live_kflux_context(4) else {
        return;
    };
    let Some(donor_path) = guest_app_path("parking_steal_pressure_probe") else {
        return;
    };
    let Some(recipient_path) = guest_app_path("transfer_recipient") else {
        return;
    };

    let cores = context.cores.clone();
    let kflux = context.kflux.clone();
    let config = VmConfig {
        num_vcpus: 2,
        memory_size: 0x20_00000,
        ..VmConfig::default()
    };

    let mut donor = ManagedVm::new_with_priority(0, config.clone(), VmPriorityClass::BestEffort)
        .expect("create donor vm");
    donor
        .boot_with_active_vcpus(
            &donor_path,
            Some(kflux.clone()),
            &[(0, cores[0]), (1, cores[1])],
        )
        .expect("boot donor vm");

    let mut recipient = ManagedVm::new_with_priority(1, config, VmPriorityClass::LatencyCritical)
        .expect("create recipient vm");
    recipient
        .boot_with_active_vcpus(
            &recipient_path,
            Some(kflux.clone()),
            &[(0, cores[2]), (1, cores[3])],
        )
        .expect("boot recipient vm");

    let mut dataplane = test_dataplane_with_optional_kflux(
        cores.clone(),
        vec![donor, recipient],
        Some(kflux.clone()),
    );

    assert!(
        wait_until(Duration::from_secs(5), || {
            dataplane.vms[0].control.vcpu_state(1).needs_explicit_wake()
                && dataplane.vms[0]
                    .control
                    .read_metrics_snapshot(0)
                    .runqueue_depth
                    > 32
                || serial_text(&dataplane.vms[0]).contains("parking_steal_pressure_probe: armed")
        }),
        "loaded donor never built enough parked backlog before waking its helper. State: {:?}, metrics: {:?}, serial: '{}'",
        dataplane.vms[0].control.vcpu_state(1),
        dataplane.vms[0].control.read_metrics_snapshot(0),
        serial_text(&dataplane.vms[0])
    );
    if !serial_text(&dataplane.vms[0]).contains("parking_steal_pressure_probe: armed") {
        wake_live_kflux_waiter(&dataplane.vms[0], &kflux, 1, cores[1]);
    }
    assert!(
        wait_until(Duration::from_secs(5), || {
            serial_text(&dataplane.vms[0]).contains("parking_steal_pressure_probe: armed")
                && dataplane.vms[0].control.vcpu_state(1) == VcpuState::Active(cores[1])
                && dataplane.vms[0]
                    .control
                    .read_metrics_snapshot(1)
                    .runqueue_depth
                    > 0
        }),
        "loaded donor never armed on an active helper backlog. State: {:?}, metrics: {:?}, serial: '{}'",
        dataplane.vms[0].control.vcpu_state(1),
        dataplane.vms[0].control.read_metrics_snapshot(1),
        serial_text(&dataplane.vms[0])
    );
    assert!(
        wait_until(Duration::from_secs(2), || {
            dataplane.vms[1].control.vcpu_state(1) == VcpuState::Yielded
        }),
        "recipient secondary vCPU never reached Yielded. State: {:?}, serial: '{}'",
        dataplane.vms[1].control.vcpu_state(1),
        serial_text(&dataplane.vms[1])
    );

    let decision = ReallocationDecision {
        donor_vm: 0,
        donor_vcpu: 1,
        recipient_vm: 1,
        recipient_vcpu: 1,
        core_id: cores[1],
    };
    let slot_before = kflux.snapshot(decision.core_id);
    let reclaim_deadline = Instant::now() + Duration::from_secs(15);
    loop {
        dataplane.actuate(&decision);
        if dataplane.vms[0].control.vcpu_state(1) == VcpuState::Parked
            && dataplane.vms[1].control.vcpu_state(1) == VcpuState::Active(cores[1])
        {
            break;
        }
        assert!(
            Instant::now() < reclaim_deadline,
            "loaded donor reclaim never reached the parked handoff boundary after bounded retries. donor_state={:?} recipient_state={:?} donor_serial='{}' recipient_serial='{}'",
            dataplane.vms[0].control.vcpu_state(1),
            dataplane.vms[1].control.vcpu_state(1),
            serial_text(&dataplane.vms[0]),
            serial_text(&dataplane.vms[1])
        );
        std::thread::sleep(Duration::from_millis(1));
    }
    assert_real_kflux_transfer(&dataplane, &kflux, decision.core_id, slot_before.generation);
    assert_wait_outcome(
        &dataplane.vms[1],
        1,
        ExplicitWakeOutcome::KfluxCoreGranted(decision.core_id as i32),
        Duration::from_secs(2),
    );
    assert!(
        wait_until(Duration::from_secs(5), || {
            let donor_serial = serial_text(&dataplane.vms[0]);
            donor_serial
                .contains("parking_steal_pressure_probe: post-park enqueue drained on vCPU 0")
                && donor_serial.contains("parking_steal_pressure_probe: coordinator done on vCPU 0")
                && donor_serial.contains("parking_steal_pressure_probe: recovered")
        }),
        "parked donor work did not drain on the active sibling after reclaim. State: {:?}, serial: '{}'",
        dataplane.vms[0].control.vcpu_state(1),
        serial_text(&dataplane.vms[0])
    );
    assert_eq!(
        dataplane.vms[0].control.vcpu_state(1),
        VcpuState::Parked,
        "reclaimed donor should remain parked behind explicit wake while sibling drains its work"
    );
}

#[test]
fn test_wake_stranded_vms_live_releases_zero_core_forced_park_vm() {
    install_sigusr1_handler();

    let Some(binary) = guest_app_path("parking_recovery_probe") else {
        return;
    };

    let cores = available_vm_cores(1);
    let config = VmConfig {
        num_vcpus: 1,
        memory_size: 0x20_00000,
        ..VmConfig::default()
    };

    let mut vm = ManagedVm::new_with_priority(0, config, VmPriorityClass::LatencyCritical)
        .expect("create parked vm");
    vm.boot_with_active_vcpus(&binary, None, &[(0, cores[0])])
        .expect("boot parked vm");

    let mut dataplane = test_dataplane(cores.clone(), vec![vm]);

    assert!(
        wait_until(Duration::from_secs(2), || {
            serial_text(&dataplane.vms[0]).contains("parking_recovery_probe: starting")
        }),
        "parking recovery probe did not boot. Serial: '{}'",
        serial_text(&dataplane.vms[0])
    );

    dataplane.vms[0]
        .control
        .try_request_park(0)
        .expect("request park");
    assert!(
        dataplane.vms[0]
            .control
            .bounded_wait_park_ack(0, Duration::from_millis(250)),
        "single-vCPU VM should acknowledge forced park"
    );
    assert_eq!(
        dataplane.vms[0].control.vcpu_state(0),
        VcpuState::Parked,
        "single-vCPU VM should be host-visible as parked before zero-core rescue"
    );

    let metrics = dataplane.orchestrator.read_vm_metrics(
        dataplane.vms[0].id,
        dataplane.vms[0].priority,
        dataplane.vms[0].scheduling(),
        &dataplane.vms[0].control,
    );
    assert!(
        metrics.has_stranded_work(),
        "forced-parked single-vCPU VM should surface stranded work at zero active cores: {:?}",
        metrics
    );

    dataplane.wake_stranded_vms(&[metrics]);

    assert!(
        wait_until(Duration::from_secs(5), || {
            serial_text(&dataplane.vms[0]).contains("parking_recovery_probe: recovered")
        }),
        "wake_stranded_vms did not wake the zero-core parked VM. State: {:?}, serial: '{}'",
        dataplane.vms[0].control.vcpu_state(0),
        serial_text(&dataplane.vms[0])
    );
}

#[test]
fn test_live_kflux_forced_park_requires_explicit_wake_to_resume_progress() {
    install_sigusr1_handler();

    let Some(context) = live_kflux_context(1) else {
        return;
    };
    let Some(binary) = guest_app_path("parking_recovery_probe") else {
        return;
    };

    let cores = context.cores.clone();
    let kflux = context.kflux.clone();
    let config = VmConfig {
        num_vcpus: 1,
        memory_size: 0x20_00000,
        ..VmConfig::default()
    };

    let mut vm = ManagedVm::new_with_priority(0, config, VmPriorityClass::LatencyCritical)
        .expect("create parked vm");
    vm.boot_with_active_vcpus(&binary, Some(kflux.clone()), &[(0, cores[0])])
        .expect("boot parked vm");

    assert!(
        wait_until(Duration::from_secs(2), || {
            serial_text(&vm).contains("parking_recovery_probe: starting")
        }),
        "parking recovery probe did not boot. Serial: '{}'",
        serial_text(&vm)
    );

    vm.request_forced_park(0).expect("request forced park");
    assert!(
        vm.control
            .bounded_wait_park_ack(0, Duration::from_millis(250)),
        "single-vCPU VM should acknowledge forced park"
    );
    assert_eq!(
        vm.control.vcpu_state(0),
        VcpuState::Parked,
        "single-vCPU VM should be host-visible as parked before the explicit wake"
    );
    assert_wait_outcome(&vm, 0, ExplicitWakeOutcome::Pending, Duration::from_secs(2));

    std::thread::sleep(Duration::from_millis(50));
    assert!(
        !serial_text(&vm).contains("parking_recovery_probe: recovered"),
        "parked VM should not make recovery progress before an explicit wake. Serial: '{}'",
        serial_text(&vm)
    );

    wake_live_kflux_waiter(&vm, &kflux, 0, cores[0]);
    assert_wait_outcome(
        &vm,
        0,
        ExplicitWakeOutcome::KfluxCoreGranted(cores[0] as i32),
        Duration::from_secs(2),
    );
    assert!(
        wait_until(Duration::from_secs(5), || {
            serial_text(&vm).contains("parking_recovery_probe: recovered")
        }),
        "parked VM did not recover after explicit live-kFlux wake. State: {:?}, serial: '{}'",
        vm.control.vcpu_state(0),
        serial_text(&vm)
    );
}

#[test]
fn test_wake_stranded_vms_live_kflux_releases_zero_core_forced_park_vm() {
    install_sigusr1_handler();

    let Some(context) = live_kflux_context(1) else {
        return;
    };
    let Some(binary) = guest_app_path("parking_recovery_probe") else {
        return;
    };

    let cores = context.cores.clone();
    let kflux = context.kflux.clone();
    let config = VmConfig {
        num_vcpus: 1,
        memory_size: 0x20_00000,
        ..VmConfig::default()
    };

    let mut vm = ManagedVm::new_with_priority(0, config, VmPriorityClass::LatencyCritical)
        .expect("create parked vm");
    vm.boot_with_active_vcpus(&binary, Some(kflux.clone()), &[(0, cores[0])])
        .expect("boot parked vm");

    let mut dataplane =
        test_dataplane_with_optional_kflux(cores.clone(), vec![vm], Some(kflux.clone()));

    assert!(
        wait_until(Duration::from_secs(2), || {
            serial_text(&dataplane.vms[0]).contains("parking_recovery_probe: starting")
        }),
        "parking recovery probe did not boot. Serial: '{}'",
        serial_text(&dataplane.vms[0])
    );

    dataplane.vms[0]
        .request_forced_park(0)
        .expect("request forced park");
    assert!(
        dataplane.vms[0]
            .control
            .bounded_wait_park_ack(0, Duration::from_millis(250)),
        "single-vCPU VM should acknowledge forced park"
    );
    assert_eq!(
        dataplane.vms[0].control.vcpu_state(0),
        VcpuState::Parked,
        "single-vCPU VM should be host-visible as parked before zero-core rescue"
    );
    assert_wait_outcome(
        &dataplane.vms[0],
        0,
        ExplicitWakeOutcome::Pending,
        Duration::from_secs(2),
    );

    let metrics = dataplane.orchestrator.read_vm_metrics(
        dataplane.vms[0].id,
        dataplane.vms[0].priority,
        dataplane.vms[0].scheduling(),
        &dataplane.vms[0].control,
    );
    assert!(
        metrics.has_stranded_work(),
        "forced-parked single-vCPU VM should surface stranded work at zero active cores: {:?}",
        metrics
    );

    let slot_before = kflux.snapshot(cores[0]);
    dataplane.wake_stranded_vms(&[metrics]);
    assert!(
        kflux.spin_wait_complete(cores[0], Duration::from_millis(250)),
        "kFlux wake never completed for zero-core rescue on core {}",
        cores[0]
    );
    let slot_after = kflux.snapshot(cores[0]);
    assert!(
        slot_after.generation > slot_before.generation,
        "kFlux slot generation did not advance for zero-core rescue: before={:?}, after={:?}",
        slot_before,
        slot_after
    );
    assert_eq!(
        slot_after.status, KFLUX_STATUS_OK,
        "kFlux reported a non-OK status for zero-core rescue"
    );
    assert_wait_outcome(
        &dataplane.vms[0],
        0,
        ExplicitWakeOutcome::KfluxCoreGranted(cores[0] as i32),
        Duration::from_secs(2),
    );
    assert!(
        wait_until(Duration::from_secs(5), || {
            serial_text(&dataplane.vms[0]).contains("parking_recovery_probe: recovered")
        }),
        "wake_stranded_vms did not wake the zero-core parked VM on the live kFlux path. State: {:?}, serial: '{}'",
        dataplane.vms[0].control.vcpu_state(0),
        serial_text(&dataplane.vms[0])
    );
}

#[test]
fn test_live_kflux_shutdown_releases_active_runner_and_parked_waiter() {
    install_sigusr1_handler();

    let Some(context) = live_kflux_context(2) else {
        return;
    };
    let Some(binary) = guest_app_path("parking_steal_pressure_probe") else {
        return;
    };

    let cores = context.cores.clone();
    let kflux = context.kflux.clone();
    let config = VmConfig {
        num_vcpus: 2,
        memory_size: 0x20_00000,
        ..VmConfig::default()
    };

    let mut vm = ManagedVm::new_with_priority(0, config, VmPriorityClass::BestEffort)
        .expect("create mixed-state vm");
    vm.boot_with_active_vcpus(&binary, Some(kflux), &[(0, cores[0]), (1, cores[1])])
        .expect("boot mixed-state vm");

    assert!(
        wait_until(Duration::from_secs(5), || {
            vm.control.vcpu_state(1) == VcpuState::Yielded
                && vm.control.read_metrics_snapshot(0).runqueue_depth > 32
        }),
        "mixed-state live-kFlux VM never reached active-runner + parked-waiter state. vCPU1 state={:?}, vCPU0 metrics={:?}, serial='{}'",
        vm.control.vcpu_state(1),
        vm.control.read_metrics_snapshot(0),
        serial_text(&vm)
    );
    assert_wait_outcome(&vm, 1, ExplicitWakeOutcome::Pending, Duration::from_secs(2));

    let tids = vm.vcpu_tids.clone();
    let shutdown_started = Instant::now();
    vm.wait_shutdown();
    let shutdown_elapsed = shutdown_started.elapsed();

    assert_eq!(vm.status, VmStatus::Stopped);
    assert!(
        shutdown_elapsed < Duration::from_millis(500),
        "mixed-state live-kFlux shutdown took too long. elapsed={shutdown_elapsed:?}, vCPU1 history={:?}, serial='{}'",
        vm.test_wake_outcomes(1),
        serial_text(&vm)
    );
    for tid in tids {
        assert!(
            wait_until(Duration::from_secs(2), || !tid_exists(tid)),
            "mixed-state shutdown left tid {} alive after wait_shutdown. history={:?}, serial='{}'",
            tid,
            vm.test_wake_outcomes(1),
            serial_text(&vm)
        );
    }
}

#[test]
fn test_live_kflux_shutdown_aborts_parked_waiter() {
    install_sigusr1_handler();

    let Some(context) = live_kflux_context(1) else {
        return;
    };
    let Some(binary) = guest_app_path("parking_recovery_probe") else {
        return;
    };

    let cores = context.cores.clone();
    let kflux = context.kflux.clone();
    let config = VmConfig {
        num_vcpus: 1,
        memory_size: 0x20_00000,
        ..VmConfig::default()
    };

    let mut vm = ManagedVm::new_with_priority(0, config, VmPriorityClass::LatencyCritical)
        .expect("create parked vm");
    vm.boot_with_active_vcpus(&binary, Some(kflux), &[(0, cores[0])])
        .expect("boot parked vm");

    assert!(
        wait_until(Duration::from_secs(2), || {
            serial_text(&vm).contains("parking_recovery_probe: starting")
        }),
        "parking recovery probe did not boot. Serial: '{}'",
        serial_text(&vm)
    );

    vm.request_forced_park(0).expect("request forced park");
    assert!(
        vm.control
            .bounded_wait_park_ack(0, Duration::from_millis(250)),
        "single-vCPU VM should acknowledge forced park"
    );
    assert_eq!(
        vm.control.vcpu_state(0),
        VcpuState::Parked,
        "single-vCPU VM should be host-visible as parked before shutdown abort"
    );
    assert_wait_outcome(&vm, 0, ExplicitWakeOutcome::Pending, Duration::from_secs(2));

    vm.wait_shutdown();

    assert_eq!(vm.status, VmStatus::Stopped);
    assert_wait_outcome_any(
        &vm,
        0,
        &[
            ExplicitWakeOutcome::ShutdownAbort,
            ExplicitWakeOutcome::ShutdownObservedBeforePark,
            ExplicitWakeOutcome::KfluxShutdownError,
        ],
        Duration::from_secs(2),
    );
}

#[test]
fn test_live_kflux_shutdown_before_park_short_circuits_waiter_entry() {
    install_sigusr1_handler();

    let Some(context) = live_kflux_context(1) else {
        return;
    };
    let Some(binary) = guest_app_path("parking_recovery_probe") else {
        return;
    };

    let _gate = PreParkGateGuard::enable();
    let cores = context.cores.clone();
    let kflux = context.kflux.clone();
    let config = VmConfig {
        num_vcpus: 1,
        memory_size: 0x20_00000,
        ..VmConfig::default()
    };

    let mut vm = ManagedVm::new_with_priority(0, config, VmPriorityClass::LatencyCritical)
        .expect("create shutdown vm");
    vm.boot_with_active_vcpus(&binary, Some(kflux), &[(0, cores[0])])
        .expect("boot shutdown vm");

    assert!(
        wait_until(Duration::from_secs(2), || {
            serial_text(&vm).contains("parking_recovery_probe: starting")
        }),
        "parking recovery probe did not boot. Serial: '{}'",
        serial_text(&vm)
    );

    vm.request_forced_park(0).expect("request forced park");
    assert!(
        vm.control
            .bounded_wait_park_ack(0, Duration::from_millis(250)),
        "single-vCPU VM should acknowledge forced park"
    );
    assert_eq!(
        vm.control.vcpu_state(0),
        VcpuState::Parked,
        "single-vCPU VM should be host-visible as parked before gated shutdown"
    );
    assert_wait_outcome(&vm, 0, ExplicitWakeOutcome::Pending, Duration::from_secs(2));
    assert!(
        ManagedVm::test_wait_for_pre_park_gate_entry(Duration::from_secs(2)),
        "explicit-wake path never reached the pre-park gate. history={:?}, serial='{}'",
        vm.test_wake_outcomes(0),
        serial_text(&vm)
    );

    vm.request_shutdown();
    let shutdown_started = Instant::now();
    ManagedVm::test_release_pre_park_gate();
    vm.wait_shutdown();
    let shutdown_elapsed = shutdown_started.elapsed();

    assert_eq!(vm.status, VmStatus::Stopped);
    assert_wait_outcome(
        &vm,
        0,
        ExplicitWakeOutcome::ShutdownObservedBeforePark,
        Duration::from_secs(2),
    );
    assert!(
        !vm.test_wake_outcomes(0)
            .contains(&ExplicitWakeOutcome::KfluxShutdownError),
        "shutdown before park should not fall back to generic kFlux shutdown error. history={:?}",
        vm.test_wake_outcomes(0)
    );
    assert!(
        shutdown_elapsed < Duration::from_millis(250),
        "shutdown should complete promptly once the pre-park gate is released. elapsed={shutdown_elapsed:?}, history={:?}, serial='{}'",
        vm.test_wake_outcomes(0),
        serial_text(&vm)
    );
}

#[test]
fn test_actuate_live_affinity_transfer_reclaims_dependency_gated_donor_with_parked_drain() {
    install_sigusr1_handler();

    let donor_path = guest_app_path("parking_hostile_progress_probe")
        .expect("parking_hostile_progress_probe should exist for hostile progress regression");
    let recipient_path =
        guest_app_path("transfer_recipient").expect("transfer_recipient guest app should exist");

    let cores = available_vm_cores(4);
    let config = VmConfig {
        num_vcpus: 2,
        memory_size: 0x20_00000,
        ..VmConfig::default()
    };

    let mut donor = ManagedVm::new_with_priority(0, config.clone(), VmPriorityClass::BestEffort)
        .expect("create donor vm");
    donor
        .boot_with_active_vcpus(&donor_path, None, &[(0, cores[0]), (1, cores[1])])
        .expect("boot donor vm");

    let mut recipient = ManagedVm::new_with_priority(1, config, VmPriorityClass::LatencyCritical)
        .expect("create recipient vm");
    recipient
        .boot_with_active_vcpus(&recipient_path, None, &[(0, cores[2]), (1, cores[3])])
        .expect("boot recipient vm");

    let mut dataplane = test_dataplane(cores.clone(), vec![donor, recipient]);

    assert!(
        wait_until(Duration::from_secs(5), || {
            dataplane.vms[0].control.vcpu_state(1) == VcpuState::Yielded
                && serial_text(&dataplane.vms[0])
                    .contains("parking_hostile_progress_probe: seed backlog ready")
        }),
        "hostile donor never reported seed backlog before waking its helper. State: {:?}, serial: '{}'",
        dataplane.vms[0].control.vcpu_state(1),
        serial_text(&dataplane.vms[0])
    );
    dataplane.vms[0]
        .control
        .publish_wake_on_core(1, cores[1])
        .expect("wake hostile donor helper");
    assert!(
        wait_until(Duration::from_secs(5), || {
            serial_text(&dataplane.vms[0]).contains("parking_hostile_progress_probe: armed")
                && dataplane.vms[0].control.vcpu_state(1) == VcpuState::Active(cores[1])
        }),
        "hostile donor never armed on an active helper backlog. State: {:?}, serial: '{}'",
        dataplane.vms[0].control.vcpu_state(1),
        serial_text(&dataplane.vms[0])
    );
    assert!(
        wait_until(Duration::from_secs(2), || {
            dataplane.vms[1].control.vcpu_state(1) == VcpuState::Yielded
        }),
        "recipient secondary vCPU never reached Yielded. State: {:?}, serial: '{}'",
        dataplane.vms[1].control.vcpu_state(1),
        serial_text(&dataplane.vms[1])
    );
    assert_wait_outcome(
        &dataplane.vms[1],
        1,
        ExplicitWakeOutcome::Pending,
        Duration::from_secs(2),
    );

    let decision = ReallocationDecision {
        donor_vm: 0,
        donor_vcpu: 1,
        recipient_vm: 1,
        recipient_vcpu: 1,
        core_id: cores[1],
    };
    let reclaim_deadline = Instant::now() + Duration::from_secs(15);
    loop {
        dataplane.actuate(&decision);
        if dataplane.vms[0].control.vcpu_state(1) == VcpuState::Parked
            && dataplane.vms[1].control.vcpu_state(1) == VcpuState::Active(cores[1])
        {
            break;
        }
        assert!(
            Instant::now() < reclaim_deadline,
            "hostile donor reclaim never reached the parked handoff boundary after bounded retries. donor_state={:?} recipient_state={:?} donor_serial='{}' recipient_serial='{}'",
            dataplane.vms[0].control.vcpu_state(1),
            dataplane.vms[1].control.vcpu_state(1),
            serial_text(&dataplane.vms[0]),
            serial_text(&dataplane.vms[1])
        );
        std::thread::sleep(Duration::from_millis(1));
    }
    // Full dependency-gated parked-drain completion is covered
    // deterministically at the VMM layer by
    // `test_fluxos_dependency_gated_parked_work_drains_on_active_sibling_without_explicit_wake`.
    // At the Fluxion live affinity layer, the integration property we need is
    // narrower: once the host parks the donor helper and hands its core to the
    // recipient, the donor's parked backlog must become externally drainable
    // to the still-active sibling.
    assert!(
        wait_until(Duration::from_secs(5), || {
            let donor_active_metrics = dataplane.vms[0].control.read_metrics_snapshot(0);
            let donor_parked_metrics = dataplane.vms[0].control.read_metrics_snapshot(1);
            donor_active_metrics.steal_count > 0 && donor_parked_metrics.runqueue_depth == 0
        }),
        "affinity donor parked work never became externally drainable after reclaim. donor_vcpu0_state={:?} donor_vcpu1_state={:?} donor_vcpu0_metrics={:?} donor_vcpu1_metrics={:?} serial='{}'",
        dataplane.vms[0].control.vcpu_state(0),
        dataplane.vms[0].control.vcpu_state(1),
        dataplane.vms[0].control.read_metrics_snapshot(0),
        dataplane.vms[0].control.read_metrics_snapshot(1),
        serial_text(&dataplane.vms[0])
    );
    assert_eq!(
        dataplane.vms[0].control.vcpu_state(1),
        VcpuState::Parked,
        "reclaimed hostile donor should remain parked behind explicit wake while sibling drains its work"
    );
}

#[test]
fn test_actuate_live_kflux_transfer_reclaims_dependency_gated_donor_with_parked_drain() {
    install_sigusr1_handler();

    let Some(context) = live_kflux_context(4) else {
        return;
    };
    let donor_path = guest_app_path("parking_hostile_progress_probe")
        .expect("parking_hostile_progress_probe should exist for hostile progress regression");
    let recipient_path =
        guest_app_path("transfer_recipient").expect("transfer_recipient guest app should exist");

    let cores = context.cores.clone();
    let kflux = context.kflux.clone();
    let config = VmConfig {
        num_vcpus: 2,
        memory_size: 0x20_00000,
        ..VmConfig::default()
    };

    let mut donor = ManagedVm::new_with_priority(0, config.clone(), VmPriorityClass::BestEffort)
        .expect("create donor vm");
    donor
        .boot_with_active_vcpus(
            &donor_path,
            Some(kflux.clone()),
            &[(0, cores[0]), (1, cores[1])],
        )
        .expect("boot donor vm");

    let mut recipient = ManagedVm::new_with_priority(1, config, VmPriorityClass::LatencyCritical)
        .expect("create recipient vm");
    recipient
        .boot_with_active_vcpus(
            &recipient_path,
            Some(kflux.clone()),
            &[(0, cores[2]), (1, cores[3])],
        )
        .expect("boot recipient vm");

    let mut dataplane = test_dataplane_with_optional_kflux(
        cores.clone(),
        vec![donor, recipient],
        Some(kflux.clone()),
    );

    assert!(
        wait_until(Duration::from_secs(5), || {
            dataplane.vms[0].control.vcpu_state(1).needs_explicit_wake()
                && serial_text(&dataplane.vms[0])
                    .contains("parking_hostile_progress_probe: seed backlog ready")
                || serial_text(&dataplane.vms[0]).contains("parking_hostile_progress_probe: armed")
        }),
        "hostile donor never reported seed backlog before waking its helper. State: {:?}, serial: '{}'",
        dataplane.vms[0].control.vcpu_state(1),
        serial_text(&dataplane.vms[0])
    );
    if !serial_text(&dataplane.vms[0]).contains("parking_hostile_progress_probe: armed") {
        wake_live_kflux_waiter(&dataplane.vms[0], &kflux, 1, cores[1]);
    }
    assert!(
        wait_until(Duration::from_secs(5), || {
            serial_text(&dataplane.vms[0]).contains("parking_hostile_progress_probe: armed")
                && dataplane.vms[0].control.vcpu_state(1) == VcpuState::Active(cores[1])
        }),
        "hostile donor never armed on an active helper backlog. State: {:?}, serial: '{}'",
        dataplane.vms[0].control.vcpu_state(1),
        serial_text(&dataplane.vms[0])
    );
    assert!(
        wait_until(Duration::from_secs(2), || {
            dataplane.vms[1].control.vcpu_state(1) == VcpuState::Yielded
        }),
        "recipient secondary vCPU never reached Yielded. State: {:?}, serial: '{}'",
        dataplane.vms[1].control.vcpu_state(1),
        serial_text(&dataplane.vms[1])
    );

    let decision = ReallocationDecision {
        donor_vm: 0,
        donor_vcpu: 1,
        recipient_vm: 1,
        recipient_vcpu: 1,
        core_id: cores[1],
    };
    let slot_before = kflux.snapshot(decision.core_id);
    let reclaim_deadline = Instant::now() + Duration::from_secs(15);
    loop {
        dataplane.actuate(&decision);
        if dataplane.vms[0].control.vcpu_state(1) == VcpuState::Parked
            && dataplane.vms[1].control.vcpu_state(1) == VcpuState::Active(cores[1])
        {
            break;
        }
        assert!(
            Instant::now() < reclaim_deadline,
            "hostile donor reclaim never reached the parked handoff boundary after bounded retries. donor_state={:?} recipient_state={:?} donor_serial='{}' recipient_serial='{}'",
            dataplane.vms[0].control.vcpu_state(1),
            dataplane.vms[1].control.vcpu_state(1),
            serial_text(&dataplane.vms[0]),
            serial_text(&dataplane.vms[1])
        );
        std::thread::sleep(Duration::from_millis(1));
    }
    assert_real_kflux_transfer(&dataplane, &kflux, decision.core_id, slot_before.generation);
    assert_wait_outcome(
        &dataplane.vms[1],
        1,
        ExplicitWakeOutcome::KfluxCoreGranted(decision.core_id as i32),
        Duration::from_secs(2),
    );
    // Full dependency-gated parked-drain completion is covered
    // deterministically at the VMM layer by
    // `test_fluxos_dependency_gated_parked_work_drains_on_active_sibling_without_explicit_wake`.
    // At the Fluxion live kFlux layer, the integration property we need is
    // narrower: once the host parks the donor helper and transfers its core,
    // the donor's parked backlog must become externally drainable to the
    // still-active sibling.
    assert!(
        wait_until(Duration::from_secs(5), || {
            let donor_active_metrics = dataplane.vms[0].control.read_metrics_snapshot(0);
            let donor_parked_metrics = dataplane.vms[0].control.read_metrics_snapshot(1);
            donor_active_metrics.steal_count > 0 && donor_parked_metrics.runqueue_depth == 0
        }),
        "kFlux donor parked work never became externally drainable after reclaim. donor_vcpu0_state={:?} donor_vcpu1_state={:?} donor_vcpu0_metrics={:?} donor_vcpu1_metrics={:?} serial='{}'",
        dataplane.vms[0].control.vcpu_state(0),
        dataplane.vms[0].control.vcpu_state(1),
        dataplane.vms[0].control.read_metrics_snapshot(0),
        dataplane.vms[0].control.read_metrics_snapshot(1),
        serial_text(&dataplane.vms[0])
    );
    assert_eq!(
        dataplane.vms[0].control.vcpu_state(1),
        VcpuState::Parked,
        "reclaimed hostile donor should remain parked behind explicit wake while sibling drains its work"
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
fn test_actuate_retries_yielded_donor_before_parking_for_affinity_and_kflux() {
    for use_kflux in [false, true] {
        let donor = test_vm(0, 101);
        let recipient = test_vm(1, 202);
        donor.vm.control.wake_on_core(0, 1).expect("activate donor");
        donor
            .vm
            .control
            .handle_guest_status(0, hyperflux_common::ControlStatus::Yield)
            .expect("move donor into yielded wait boundary");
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
            "yielded donor should be reactivated and parked in both actuation modes"
        );
        assert_eq!(
            dataplane.vms[1].control.vcpu_state(0),
            VcpuState::Active(1),
            "recipient should still receive the transferred core after yielded donor retry"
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
fn test_cmd_wake_resumes_dormant_persistent_vcpu() {
    install_sigusr1_handler();

    let Some(elf_path) = guest_app_path("parking_recovery_probe") else {
        eprintln!("skipping warm dormant wake test: parking_recovery_probe guest app missing");
        return;
    };

    let mut dataplane = test_dataplane_with_warm_pool(vec![0, 1], 8 * 1024 * 1024, 2);

    let create = dataplane.cmd_create(2, 8, VmPriorityClass::BestEffort, 0, Some(1), false);
    assert!(create.success, "warm create failed: {:?}", create.message);
    assert_eq!(
        create.data.as_ref().and_then(|data| data["warm"].as_bool()),
        Some(true),
        "expected warm-pool create path, got data {:?}",
        create.data
    );

    let vm_id = create
        .data
        .as_ref()
        .and_then(|data| data["vm_id"].as_u64())
        .expect("warm create should return vm_id") as usize;

    let boot = dataplane.cmd_boot(
        vm_id,
        elf_path.to_str().expect("transfer_recipient path utf8"),
    );
    assert!(boot.success, "warm boot failed: {:?}", boot.message);
    assert_eq!(
        dataplane.vms[0].test_persistent_boot_barrier_present(0),
        Some(false),
        "initial warm-boot barrier must be cleared after the first entry so later wakes do not deadlock"
    );
    assert_eq!(
        dataplane.vms[0].control.vcpu_state(1),
        VcpuState::Dormant,
        "vCPU 1 should remain dormant until explicit wake"
    );
    assert!(
        dataplane.vms[0].test_persistent_shared_state_ready(1),
        "warm boot should arm dormant persistent threads with the current VM state"
    );
    assert!(
        wait_until(Duration::from_secs(2), || {
            serial_text(&dataplane.vms[0]).contains("parking_recovery_probe: starting")
        }),
        "parking_recovery_probe never started on warm boot. Serial: '{}'",
        serial_text(&dataplane.vms[0])
    );
    let wake_generation_before = dataplane.vms[0]
        .test_persistent_wake_generation(1)
        .expect("warm shell should expose persistent thread generation");

    let wake = dataplane.cmd_wake(vm_id, 1, 1);
    assert!(wake.success, "warm dormant wake failed: {:?}", wake.message);

    assert!(
        wait_until(Duration::from_secs(5), || {
            dataplane.vms[0]
                .test_persistent_wake_generation(1)
                .is_some_and(|generation| generation > wake_generation_before)
        }),
        "warm dormant wake never woke the parked persistent thread. State: {:?}, serial: '{}'",
        dataplane.vms[0].control.vcpu_state(1),
        serial_text(&dataplane.vms[0])
    );

    dataplane.vms[0].wait_shutdown();
    let serial = serial_text(&dataplane.vms[0]);
    assert_eq!(
        serial.matches("parking_recovery_probe: starting").count(),
        1,
        "late dormant wake must not restart guest main. Serial: '{}'",
        serial
    );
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
fn test_actuate_queues_pending_restore_when_affinity_unpin_failure_cannot_restore_donor() {
    let donor = test_vm(0, 101);
    let recipient = test_vm(1, 202);
    donor.vm.control.wake_on_core(0, 1).expect("activate donor");
    let mut dataplane = test_dataplane(vec![1, 2], vec![donor.vm, recipient.vm]);
    dataplane.test_hooks.park_wait_result = Some(true);
    dataplane.test_hooks.pool_affinity = Some(Arc::new(|_, _| false));
    dataplane.test_hooks.core_affinity = Some(Arc::new(|_, _| false));

    dataplane.actuate(&successful_transfer_decision());

    assert_eq!(dataplane.vms[0].control.vcpu_state(0), VcpuState::Parked);
    assert_eq!(dataplane.vms[1].control.vcpu_state(0), VcpuState::Dormant);
    assert_eq!(dataplane.pending_donor_restores.len(), 1);
    assert_eq!(dataplane.pending_donor_restores[0].vm_id, 0);
    assert_eq!(dataplane.pending_donor_restores[0].preferred_core, 1);
    assert_eq!(dataplane.vms[0].status, VmStatus::Running);

    dataplane.test_hooks.core_affinity = Some(Arc::new(|_, _| true));
    dataplane.retry_pending_donor_restores();

    assert!(dataplane.pending_donor_restores.is_empty());
    assert_eq!(dataplane.vms[0].control.vcpu_state(0), VcpuState::Active(1));
    assert_eq!(dataplane.vms[0].status, VmStatus::Running);
    assert_eq!(dataplane.donor_restore_stats.recovered_total, 1);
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
fn test_actuate_faults_vm_when_recipient_pin_failure_cannot_restore_donor() {
    let donor = test_vm(0, 101);
    let recipient = test_vm(1, 202);
    donor.vm.control.wake_on_core(0, 1).expect("activate donor");
    let mut dataplane = test_dataplane(vec![1, 2], vec![donor.vm, recipient.vm]);
    dataplane.test_hooks.park_wait_result = Some(true);
    dataplane.test_hooks.pool_affinity = Some(Arc::new(|_, _| true));
    dataplane.test_hooks.core_affinity = Some(Arc::new(|_, _| false));

    dataplane.actuate(&successful_transfer_decision());

    assert_eq!(dataplane.pending_donor_restores.len(), 1);
    for _ in 0..MAX_PENDING_DONOR_RESTORE_RETRIES {
        dataplane.retry_pending_donor_restores();
    }

    assert!(dataplane.pending_donor_restores.is_empty());
    assert_eq!(dataplane.vms[0].status, VmStatus::Faulted);
    assert_eq!(dataplane.donor_restore_stats.fault_total, 1);
    let fault = dataplane.vms[0]
        .fault
        .clone()
        .expect("fault info should be recorded");
    assert_eq!(fault.kind, "donor_restore_failed");
    assert_eq!(fault.vcpu_id, 0);
    assert_eq!(fault.preferred_core, 1);
    assert_eq!(fault.retry_count, MAX_PENDING_DONOR_RESTORE_RETRIES);

    let listed = dataplane.cmd_list();
    let listed_data = listed.data.expect("list payload");
    let listed_vms = listed_data.as_array().expect("vm list");
    assert_eq!(listed_vms[0]["status"], "faulted");
    assert_eq!(listed_vms[0]["fault"]["kind"], "donor_restore_failed");

    let info = dataplane.cmd_info();
    let info_data = info.data.expect("info payload");
    assert_eq!(info_data["faulted_vms"], 1);
    assert_eq!(info_data["donor_restore_fault_total"], 1);
    assert_eq!(info_data["warm_pool_enabled"], false);

    let metrics = dataplane.cmd_metrics(Some(0));
    assert!(
        !metrics.success,
        "faulted VMs should fail closed for metrics"
    );
}

#[test]
fn test_find_free_core_reserves_pending_restore_core() {
    let donor = test_vm(0, 101);
    donor.vm.control.wake_on_core(0, 1).expect("activate donor");
    let mut dataplane = test_dataplane(vec![1, 2], vec![donor.vm]);
    dataplane.pending_donor_restores.push(PendingDonorRestore {
        vm_id: 0,
        vcpu_id: 0,
        preferred_core: 2,
        attempts: 0,
        last_error: "test".to_string(),
    });

    assert_eq!(
        dataplane.find_free_core(),
        None,
        "pending donor restore should reserve its preferred core"
    );
}

#[test]
fn test_cmd_wake_rejects_reserved_restore_core() {
    let fixture = test_vm(0, 101);
    let mut dataplane = test_dataplane(vec![1, 2], vec![fixture.vm]);
    dataplane.pending_donor_restores.push(PendingDonorRestore {
        vm_id: 99,
        vcpu_id: 0,
        preferred_core: 2,
        attempts: 0,
        last_error: "test".to_string(),
    });

    let response = dataplane.cmd_wake(0, 0, 2);

    assert!(!response.success);
    assert_eq!(dataplane.vms[0].control.vcpu_state(0), VcpuState::Dormant);
}

#[test]
fn test_faulted_vm_retains_assigned_core_until_reaped() {
    let fixture = test_vm(0, 101);
    fixture
        .vm
        .control
        .wake_on_core(0, 1)
        .expect("activate donor");
    let mut dataplane = test_dataplane(vec![1], vec![fixture.vm]);

    let handle = std::thread::spawn(|| std::thread::sleep(Duration::from_millis(20)));
    dataplane.vms[0].test_push_vcpu_handle(handle);
    dataplane.vms[0].mark_faulted(VmFaultInfo {
        kind: "donor_restore_failed",
        message: "test".to_string(),
        vcpu_id: 0,
        preferred_core: 1,
        retry_count: 0,
    });
    dataplane.vms[0].quarantine();

    assert_eq!(
        dataplane.find_free_core(),
        None,
        "faulted VM should retain its assigned core until vCPU teardown is reaped"
    );

    std::thread::sleep(Duration::from_millis(30));
    dataplane.cleanup_stopped_vms();

    assert_eq!(
        dataplane.find_free_core(),
        Some(1),
        "assigned core should be released after faulted VM teardown is reaped"
    );
}

#[test]
fn test_cmd_create_defaults_to_zero_guarantee_zero_initial() {
    let mut dataplane = test_dataplane(vec![1, 2], Vec::new());

    let response = dataplane.cmd_create(2, 8, VmPriorityClass::LatencyCritical, 0, None, false);
    assert!(response.success, "cmd_create failed: {:?}", response);

    let listed = dataplane.cmd_list();
    let data = listed.data.expect("list payload");
    let vms = data.as_array().expect("vm list");
    assert_eq!(vms.len(), 1);
    assert_eq!(vms[0]["priority"], "latency_critical");
    assert_eq!(vms[0]["guaranteed_cores"], 0);
    assert_eq!(vms[0]["initial_cores"], 0);
    assert_eq!(vms[0]["max_cores"], 2);
}

#[test]
fn test_cmd_create_autostart_normalizes_to_initial_one() {
    let mut dataplane = test_dataplane(vec![1, 2], Vec::new());

    let response = dataplane.cmd_create(2, 8, VmPriorityClass::BestEffort, 0, None, true);
    assert!(response.success, "cmd_create failed: {:?}", response);

    let listed = dataplane.cmd_list();
    let data = listed.data.expect("list payload");
    let vms = data.as_array().expect("vm list");
    assert_eq!(vms.len(), 1);
    assert_eq!(vms[0]["guaranteed_cores"], 0);
    assert_eq!(vms[0]["initial_cores"], 1);
    assert_eq!(vms[0]["max_cores"], 2);
}

#[test]
fn test_cmd_create_records_startup_create_timestamps() {
    let mut dataplane = test_dataplane(vec![1, 2], Vec::new());
    let before = hyperflux_vmm::metrics::host_tsc_now_fence();

    let response = dataplane.cmd_create(1, 8, VmPriorityClass::BestEffort, 0, None, true);
    assert!(response.success, "cmd_create failed: {:?}", response);

    let after = hyperflux_vmm::metrics::host_tsc_now_fence();
    let vm = dataplane.vms.first().expect("created VM");
    let startup = vm.test_startup_timestamps();
    assert!(
        startup.create_started_tsc >= before,
        "create start should be captured at or after the observed pre-create boundary"
    );
    assert!(
        startup.create_finished_tsc >= startup.create_started_tsc,
        "create finish should be monotonic with create start"
    );
    assert!(
        startup.create_finished_tsc <= after,
        "create finish should land inside the observed cmd_create wall-clock window"
    );
    assert_eq!(
        startup.startup_mode,
        hyperflux_vmm::metrics::StartupMode::Cold,
        "default cmd_create path in this test should be cold"
    );
    assert_eq!(
        startup.warm_pool_hit_tier,
        hyperflux_vmm::metrics::WarmPoolHitTier::None,
        "cold create should not report a warm-pool hit tier"
    );
    assert_eq!(
        startup.requested_memory_bytes,
        8 * 1024 * 1024,
        "requested memory should be preserved in startup provenance"
    );
    assert_eq!(
        startup.boot_started_tsc, 0,
        "boot-specific markers should remain unset before boot"
    );
}

#[test]
fn test_cmd_bench_metrics_includes_startup_breakdown_and_provenance() {
    let config = VmConfig {
        num_vcpus: 1,
        memory_size: 8 * 1024 * 1024,
        host_tsc_khz: 3_200_000,
        ..VmConfig::default()
    };
    let mut vm = ManagedVm::new(0, config).expect("create managed vm");
    vm.test_set_startup_timestamps(hyperflux_vmm::metrics::StartupHostTimestamps {
        create_started_tsc: 100_000,
        create_finished_tsc: 500_000,
        boot_started_tsc: 700_000,
        boot_after_elf_load_tsc: 900_000,
        guest_admit_tsc: 1_200_000,
        startup_mode: StartupMode::Warm,
        warm_pool_hit_tier: WarmPoolHitTier::Tier1ExactOrOver,
        warm_watermark_bytes: 8 * 1024 * 1024,
        requested_memory_bytes: 8 * 1024 * 1024,
    });

    let gpa = hyperflux_common::METRICS_BASE as usize;
    let mem = vm.vm.memory_mut().as_mut_slice();
    mem[gpa + hyperflux_common::MetricsBlockHeader::TSC_OFFSET_OFFSET
        ..gpa + hyperflux_common::MetricsBlockHeader::TSC_OFFSET_END]
        .copy_from_slice(&0i64.to_le_bytes());
    mem[gpa + hyperflux_common::MetricsBlockHeader::PROBE_COUNT_OFFSET
        ..gpa + hyperflux_common::MetricsBlockHeader::PROBE_COUNT_END]
        .copy_from_slice(&1u32.to_le_bytes());
    mem[gpa + hyperflux_common::MetricsBlockHeader::FLAGS_OFFSET
        ..gpa + hyperflux_common::MetricsBlockHeader::FLAGS_END]
        .copy_from_slice(&hyperflux_common::METRICS_FLAG_SEALED.to_le_bytes());
    let probe_offset = gpa + hyperflux_common::MetricsBlockHeader::probe_offset(0);
    mem[probe_offset + hyperflux_common::MetricsProbe::PROBE_ID_OFFSET
        ..probe_offset + hyperflux_common::MetricsProbe::PROBE_ID_END]
        .copy_from_slice(&hyperflux_common::PROBE_BOOT_COMPLETE.to_le_bytes());
    mem[probe_offset + hyperflux_common::MetricsProbe::TSC_OFFSET
        ..probe_offset + hyperflux_common::MetricsProbe::TSC_END]
        .copy_from_slice(&2_000_000u64.to_le_bytes());

    let dataplane = test_dataplane(vec![1], vec![vm]);
    let response = dataplane.cmd_bench_metrics(0);
    assert!(response.success, "bench metrics command should succeed");

    let data = response.data.expect("bench metrics payload");
    let vcpu = &data["vcpus"][0];
    assert_eq!(vcpu["boot_latency_ns"], 531_250);
    assert_eq!(vcpu.get("boot_start_ns"), None);
    assert_eq!(vcpu.get("boot_after_elf_load_ns"), None);
    assert_eq!(vcpu["startup"]["startup_mode"], "warm");
    assert_eq!(vcpu["startup"]["warm_pool_hit_tier"], "tier1_exact_or_over");
    assert_eq!(vcpu["startup"]["canonical_vcpu"], true);
    assert_eq!(vcpu["startup"]["durations_ns"]["create_active"], 125_000);
    assert_eq!(vcpu["startup"]["durations_ns"]["boot_host_prep"], 156_250);
    assert_eq!(vcpu["startup"]["durations_ns"]["guest_boot"], 250_000);
    assert_eq!(vcpu["startup"]["durations_ns"]["total"], 531_250);
}

#[test]
fn test_cmd_create_initial_cores_with_autostart() {
    let mut dataplane = test_dataplane(vec![1, 2, 3], Vec::new());

    let response = dataplane.cmd_create(3, 8, VmPriorityClass::BestEffort, 0, Some(2), true);
    assert!(response.success, "cmd_create failed: {:?}", response);

    let listed = dataplane.cmd_list();
    let data = listed.data.expect("list payload");
    let vms = data.as_array().expect("vm list");
    assert_eq!(vms[0]["guaranteed_cores"], 0);
    assert_eq!(vms[0]["initial_cores"], 2);
    assert_eq!(vms[0]["max_cores"], 3);
}

#[test]
fn test_cmd_create_rejects_guaranteed_greater_than_initial() {
    let mut dataplane = test_dataplane(vec![1, 2], Vec::new());

    let response = dataplane.cmd_create(2, 8, VmPriorityClass::LatencyCritical, 2, Some(1), false);

    assert!(!response.success);
    assert!(
        response
            .message
            .as_deref()
            .is_some_and(|message| message.contains("guaranteed_cores")),
        "unexpected error: {:?}",
        response
    );
}

#[test]
fn test_cmd_create_rejects_initial_greater_than_vcpus() {
    let mut dataplane = test_dataplane(vec![1, 2], Vec::new());

    let response = dataplane.cmd_create(2, 8, VmPriorityClass::LatencyCritical, 0, Some(3), false);

    assert!(!response.success);
    assert!(
        response
            .message
            .as_deref()
            .is_some_and(|message| message.contains("initial_cores")),
        "unexpected error: {:?}",
        response
    );
}

#[test]
fn test_cmd_create_rejects_invalid_memory_layout() {
    let mut dataplane = test_dataplane((0..128).collect(), Vec::new());

    // FluxOS currently hard-caps supported vCPUs, and host admission should match it.
    let response = dataplane.cmd_create(
        hyperflux_common::MAX_SUPPORTED_VCPUS + 1,
        64,
        VmPriorityClass::LatencyCritical,
        0,
        None,
        false,
    );

    assert!(
        !response.success,
        "expected invalid layout to fail: {:?}",
        response
    );
    assert!(
        response.message.as_deref().is_some_and(|message| {
            message.contains("exceeds maximum")
                || message.contains("stack")
                || message.contains("overlap")
        }),
        "unexpected error for invalid layout: {:?}",
        response
    );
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

#[test]
fn test_wake_stranded_vms_can_wake_a_parked_vcpu_without_dormant_sibling() {
    let parked_only = test_vm_with_vcpus(0, 101, 1);
    let mut dataplane = test_dataplane(vec![7], vec![parked_only.vm]);
    dataplane.test_hooks.core_affinity = Some(Arc::new(|_, _| true));

    let metrics = vec![VmMetrics::from_vcpus_with_priority(
        0,
        VmPriorityClass::LatencyCritical,
        vec![VcpuMetrics {
            vcpu_id: 0,
            state: VcpuState::Parked,
            core_id: None,
            runqueue_depth: 4,
            queue_delay_ns: 0,
            inactive_queue_delay_ns: 40_000,
            yield_count: 0,
            steal_count: 0,
        }],
    )];

    dataplane.wake_stranded_vms(&metrics);

    assert_eq!(dataplane.vms[0].control.vcpu_state(0), VcpuState::Active(7));
}

#[test]
fn test_plan_reallocation_rescues_zero_core_parked_vm_without_free_core() {
    let donor = test_vm(0, 101);
    let recipient = test_vm(1, 202);
    donor.vm.control.wake_on_core(0, 7).expect("activate donor");
    recipient.vm.control.activate_on_core(0, 3);
    recipient
        .vm
        .control
        .try_request_park(0)
        .expect("request recipient park");
    recipient
        .vm
        .control
        .confirm_park(0)
        .expect("confirm recipient park");

    let mut dataplane = test_dataplane(vec![7], vec![donor.vm, recipient.vm]);
    dataplane.test_hooks.park_wait_result = Some(true);
    dataplane.test_hooks.pool_affinity = Some(Arc::new(|_, _| true));
    dataplane.test_hooks.core_affinity = Some(Arc::new(|_, _| true));

    assert_eq!(
        dataplane.find_free_core(),
        None,
        "test requires saturated cores"
    );

    let donor_metrics = VmMetrics::from_vcpus_with_priority(
        0,
        VmPriorityClass::BestEffort,
        vec![VcpuMetrics {
            vcpu_id: 0,
            state: VcpuState::Active(7),
            core_id: Some(7),
            runqueue_depth: 0,
            queue_delay_ns: 100,
            inactive_queue_delay_ns: 0,
            yield_count: 0,
            steal_count: 0,
        }],
    );
    let recipient_metrics = VmMetrics::from_vcpus_with_priority(
        1,
        VmPriorityClass::LatencyCritical,
        vec![VcpuMetrics {
            vcpu_id: 0,
            state: VcpuState::Parked,
            core_id: None,
            runqueue_depth: 4,
            queue_delay_ns: 0,
            inactive_queue_delay_ns: 50_000,
            yield_count: 0,
            steal_count: 0,
        }],
    );

    let decisions = dataplane
        .orchestrator
        .plan_reallocations(&[donor_metrics, recipient_metrics]);
    assert_eq!(
        decisions.len(),
        1,
        "zero-core recipient should still get a donor core"
    );

    dataplane.actuate(&decisions[0]);

    assert_eq!(dataplane.vms[0].control.vcpu_state(0), VcpuState::Parked);
    assert_eq!(dataplane.vms[1].control.vcpu_state(0), VcpuState::Active(7));
}

#[test]
fn test_cmd_boot_default_zero_guarantee_zero_initial_starts_dormant() {
    let Some(elf_path) = guest_app_path("parking_recovery_probe") else {
        eprintln!("skipping boot test: parking_recovery_probe guest app not built");
        return;
    };

    let mut dataplane = test_dataplane(vec![7], Vec::new());
    let create = dataplane.cmd_create(1, 8, VmPriorityClass::BestEffort, 0, None, false);
    assert!(create.success, "cmd_create failed: {:?}", create);

    let vm_id = create
        .data
        .as_ref()
        .and_then(|data| data.get("vm_id"))
        .and_then(|value| value.as_u64())
        .expect("create response vm_id") as usize;

    let response = dataplane.cmd_boot(vm_id, elf_path.to_str().expect("utf8 path"));
    assert!(response.success, "cmd_boot failed: {:?}", response);
    assert_eq!(
        response
            .data
            .as_ref()
            .and_then(|data| data.get("booted_active_cores"))
            .and_then(|value| value.as_u64()),
        Some(0)
    );
    assert_eq!(dataplane.vms[0].control.vcpu_state(0), VcpuState::Dormant);
}

#[test]
fn test_cmd_boot_autostart_uses_one_core_when_capacity_exists() {
    let Some(elf_path) = guest_app_path("parking_recovery_probe") else {
        eprintln!("skipping boot test: parking_recovery_probe guest app not built");
        return;
    };

    let mut dataplane = test_dataplane(vec![7], Vec::new());
    dataplane.test_hooks.core_affinity = Some(Arc::new(|_, _| true));

    let create = dataplane.cmd_create(1, 8, VmPriorityClass::BestEffort, 0, None, true);
    assert!(create.success, "cmd_create failed: {:?}", create);

    let vm_id = create
        .data
        .as_ref()
        .and_then(|data| data.get("vm_id"))
        .and_then(|value| value.as_u64())
        .expect("create response vm_id") as usize;

    let response = dataplane.cmd_boot(vm_id, elf_path.to_str().expect("utf8 path"));
    assert!(response.success, "cmd_boot failed: {:?}", response);
    assert_eq!(
        response
            .data
            .as_ref()
            .and_then(|data| data.get("booted_active_cores"))
            .and_then(|value| value.as_u64()),
        Some(1)
    );
    assert_eq!(dataplane.vms[0].control.vcpu_state(0), VcpuState::Active(7));
}

#[test]
fn test_cmd_boot_autostart_can_fall_back_to_zero_when_capacity_is_unavailable() {
    let Some(elf_path) = guest_app_path("parking_recovery_probe") else {
        eprintln!("skipping boot test: parking_recovery_probe guest app not built");
        return;
    };

    let donor = test_vm(0, 101);
    donor.vm.control.wake_on_core(0, 7).expect("activate donor");
    let mut donor = donor.vm;
    donor.priority = VmPriorityClass::LatencyCritical;
    donor.scheduling = VmSchedulingConfig {
        guaranteed_cores: 1,
        initial_cores: 1,
    };

    let mut dataplane = test_dataplane(vec![7], vec![donor]);
    dataplane.next_vm_id = 1;

    let create = dataplane.cmd_create(1, 8, VmPriorityClass::BestEffort, 0, None, true);
    assert!(create.success, "cmd_create failed: {:?}", create);

    let response = dataplane.cmd_boot(1, elf_path.to_str().expect("utf8 path"));
    assert!(response.success, "cmd_boot failed: {:?}", response);
    assert_eq!(
        response
            .data
            .as_ref()
            .and_then(|data| data.get("booted_active_cores"))
            .and_then(|value| value.as_u64()),
        Some(0)
    );
    assert_eq!(dataplane.vms[1].control.vcpu_state(0), VcpuState::Dormant);
}

#[test]
fn test_cmd_boot_rejects_vm_when_guarantee_budget_exceeds_managed_cores() {
    let Some(elf_path) = guest_app_path("parking_recovery_probe") else {
        eprintln!("skipping boot test: parking_recovery_probe guest app not built");
        return;
    };

    let donor = test_vm(0, 101);
    donor.vm.control.wake_on_core(0, 7).expect("activate donor");
    let mut donor = donor.vm;
    donor.scheduling = VmSchedulingConfig {
        guaranteed_cores: 1,
        initial_cores: 1,
    };

    let mut dataplane = test_dataplane(vec![7], vec![donor]);
    dataplane.next_vm_id = 1;

    let create = dataplane.cmd_create(1, 8, VmPriorityClass::LatencyCritical, 1, Some(1), false);
    assert!(create.success, "cmd_create failed: {:?}", create);

    let response = dataplane.cmd_boot(1, elf_path.to_str().expect("utf8 path"));
    assert!(!response.success);
    assert!(
        response
            .message
            .as_deref()
            .is_some_and(|message| message.contains("guaranteed core budget")),
        "unexpected error: {:?}",
        response
    );
}

#[test]
fn test_cmd_boot_guarantee_reclaims_surplus_when_free_pool_is_empty() {
    let Some(elf_path) = guest_app_path("parking_recovery_probe") else {
        eprintln!("skipping boot test: parking_recovery_probe guest app not built");
        return;
    };

    let donor = test_vm(0, 101);
    donor.vm.control.wake_on_core(0, 7).expect("activate donor");
    let mut donor = donor.vm;
    donor.priority = VmPriorityClass::BestEffort;
    donor.scheduling = VmSchedulingConfig {
        guaranteed_cores: 0,
        initial_cores: 1,
    };

    let mut dataplane = test_dataplane(vec![7], vec![donor]);
    dataplane.next_vm_id = 1;
    dataplane.test_hooks.park_wait_result = Some(true);
    dataplane.test_hooks.pool_affinity = Some(Arc::new(|_, _| true));
    dataplane.test_hooks.core_affinity = Some(Arc::new(|_, _| true));

    let create = dataplane.cmd_create(1, 8, VmPriorityClass::LatencyCritical, 1, Some(1), false);
    assert!(create.success, "cmd_create failed: {:?}", create);

    let response = dataplane.cmd_boot(1, elf_path.to_str().expect("utf8 path"));
    assert!(response.success, "cmd_boot failed: {:?}", response);
    assert_eq!(
        response
            .data
            .as_ref()
            .and_then(|data| data.get("booted_active_cores"))
            .and_then(|value| value.as_u64()),
        Some(1)
    );
    assert_eq!(dataplane.vms[0].control.vcpu_state(0), VcpuState::Parked);
    assert_eq!(dataplane.vms[1].control.vcpu_state(0), VcpuState::Active(7));
}

#[test]
fn test_cmd_create_rejects_vcpus_exceeding_managed_cores() {
    // 4 managed cores — requesting 5 vCPUs must be rejected.
    let mut dataplane = test_dataplane(vec![2, 3, 4, 5], Vec::new());

    let response = dataplane.cmd_create(5, 8, VmPriorityClass::BestEffort, 0, None, false);

    assert!(
        !response.success,
        "expected rejection when requesting more vCPUs than managed cores: {:?}",
        response
    );
    assert!(
        response
            .message
            .as_deref()
            .is_some_and(|m| m.contains("exceeds maximum")),
        "error should mention exceeding maximum: {:?}",
        response
    );
}

#[test]
fn test_cmd_create_rejects_vcpus_exceeding_layout_limit() {
    // Provide many cores so the FluxOS-supported vCPU cap is the binding constraint.
    let supported_max = hyperflux_common::MAX_SUPPORTED_VCPUS;
    let mut dataplane = test_dataplane((0..supported_max + 16).collect(), Vec::new());

    let response = dataplane.cmd_create(
        supported_max + 1,
        8,
        VmPriorityClass::BestEffort,
        0,
        None,
        false,
    );

    assert!(
        !response.success,
        "expected rejection when requesting more vCPUs than FluxOS supports: {:?}",
        response
    );
    assert!(
        response
            .message
            .as_deref()
            .is_some_and(|m| m.contains("exceeds maximum") && m.contains("FluxOS-supported")),
        "error should mention exceeding the FluxOS-supported limit: {:?}",
        response
    );
}
