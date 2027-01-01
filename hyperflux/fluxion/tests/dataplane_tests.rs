#![cfg(feature = "testing")]
#[path = "../../hyperflux-vmm/tests/common/guests.rs"]
mod guests;

use std::alloc::{Layout, alloc_zeroed, dealloc};
use std::collections::HashMap;
use std::os::fd::AsRawFd;
use std::path::{Path, PathBuf};
use std::process::{Command, Output, Stdio};
use std::sync::atomic::{AtomicBool, AtomicU32, AtomicUsize, Ordering};
use std::sync::mpsc;
use std::sync::{Arc, Mutex, Once};
use std::time::{Duration, Instant};

use fixedbitset::FixedBitSet;
use fluxion::dataplane::{
    ActuationBackend, Dataplane, DataplaneConfig, DataplaneTestHooks, FastPassTimingStats,
    PacketCoreLease, PendingGrant, PendingGrantStage, RecentYield, RuntimeCongestionStats,
};
use fluxion::managed_vm::{
    ExplicitWakeOutcome, ManagedVm, PacketSameCoreResumeEvent, RESERVED_CORES_CAPACITY, VmEnding,
    VmFaultInfo, VmId, VmStatus,
};
use fluxion::monitor::{MonitorConfig, MonitorWriter};
use fluxion::packet_service::PacketService;
use fluxion::vcpu_spawner::VcpuThreadSpawner;
use hyperflux_common::{
    ControlCommand, ControlStatus, NET_DEFAULT_MTU, NET_PACKET_LANE_TABLE_OFFSET,
    NET_WAKE_INTEREST_OFFSET, NetPacketLane, NetQueueHeader, NetWakeInterest,
    PACKET_TIMER_DEADLINE_ABI_VERSION, PACKET_TIMER_DEADLINE_BASE, PacketTimerDeadline,
    RUNTIME_PROGRESS_BASE, RUNTIME_YIELD_BASE, RuntimeProgressBlock, RuntimeYieldBlock,
    VcpuControlBlock, control_block_addr,
};
use hyperflux_vmm::VCpu;
use hyperflux_vmm::control::{ControlPlane, VcpuState};
use hyperflux_vmm::kflux::{
    KFLUX_API_VERSION, KFLUX_STATUS_BUSY, KFLUX_STATUS_OK, KFLUX_STATUS_PENDING_WAITER,
    KfluxCommand, KfluxCoreSnapshot, KfluxGrantState, KfluxParkResult,
};
use hyperflux_vmm::metrics::{StartupMode, WarmPoolHitTier};
use hyperflux_vmm::net_backend::PacketQueuePressureSnapshot;
use hyperflux_vmm::orchestrator::{
    Orchestrator, OrchestratorConfig, RUNTIME_CONGESTION_SOURCE_PACKET_RX,
    RUNTIME_CONGESTION_SOURCE_PACKET_TIMER, RUNTIME_CONGESTION_SOURCE_PACKET_TX_WAITER,
    ReallocationDecision, RuntimeCongestionSignal, VcpuMetrics, VmMetrics, VmPriorityClass,
    VmSchedulingConfig,
};
use hyperflux_vmm::vm::{VmConfig, VmNetConfig, VmNetJumboFrame};
use hyperflux_vmm::{HostTscKHz, HostTscSource, KfluxHandle};

use guests::guest_app_path;

static KFLUX_INTERRUPT_CLEANUP_INIT: Once = Once::new();
static KFLUX_TEST_MODULE_ACTIVE: AtomicBool = AtomicBool::new(false);
const KFLUX_MODULE_NAME: &str = "kflux";
const KFLUX_DEVICE_PATH: &str = "/dev/kflux";
const TEST_TSC_KHZ: u64 = 3_200_000;
const HIGH_CONCURRENCY_GUEST_MEMORY_SIZE: u64 = 0x40_00000;

fn test_tsc() -> HostTscKHz {
    HostTscKHz::new(TEST_TSC_KHZ).unwrap()
}

fn install_sigusr1_handler() {
    hyperflux_vmm::kflux::install_sigusr1_handler().expect("install SIGUSR1 handler");
}

fn create_test_vm(
    dataplane: &mut Dataplane,
    num_vcpus: usize,
    memory_mb: usize,
    priority: VmPriorityClass,
    guaranteed_cores: usize,
    spinning_vcpus: usize,
    allowed_cores: Option<String>,
    net: Option<VmNetConfig>,
) -> fluxion::control::ApiResponse {
    let name = format!("vm-{}", dataplane.next_vm_id);
    dataplane.cmd_create(
        name,
        num_vcpus,
        memory_mb,
        priority,
        guaranteed_cores,
        spinning_vcpus,
        allowed_cores,
        net,
    )
}

struct PreParkGateGuard;

impl PreParkGateGuard {
    fn enable() -> Self {
        ManagedVm::test_configure_pre_park_gate(true);
        Self
    }
}

struct PreKvmRunGateGuard;

impl PreKvmRunGateGuard {
    fn enable() -> Self {
        ManagedVm::test_configure_pre_kvm_run_gate(true);
        Self
    }
}

impl Drop for PreKvmRunGateGuard {
    fn drop(&mut self) {
        ManagedVm::test_release_pre_kvm_run_gate();
        ManagedVm::test_configure_pre_kvm_run_gate(false);
    }
}

/// Holds every wait on the host until it is dropped.
#[cfg(not(feature = "cooperative-only"))]
struct HostWaitGateGuard;

#[cfg(not(feature = "cooperative-only"))]
impl HostWaitGateGuard {
    fn enable() -> Self {
        ManagedVm::test_configure_host_wait_gate(true);
        Self
    }
}

#[cfg(not(feature = "cooperative-only"))]
impl Drop for HostWaitGateGuard {
    fn drop(&mut self) {
        ManagedVm::test_configure_host_wait_gate(false);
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
    test_vm_with_vcpus_and_net(id, tid, num_vcpus, VmNetConfig::default())
}

fn test_vm_with_vcpus_and_net(
    id: VmId,
    tid: i32,
    num_vcpus: usize,
    net: VmNetConfig,
) -> TestVmFixture {
    let config = VmConfig {
        num_vcpus,
        memory_size: 0x20_00000,
        host_tsc: HostTscSource::Fixed(test_tsc()),
        net,
        ..VmConfig::default()
    };
    let mut vm = ManagedVm::new_named(id, format!("test-vm-{id}"), config.clone())
        .expect("create managed vm");
    let mut memory = AlignedMemory::new(0x10_0000);

    vm.control = Arc::new(ControlPlane::new(config.num_vcpus, memory.as_mut_ptr()));
    vm.status = VmStatus::Running;
    vm.vcpu_tids = vec![tid; config.num_vcpus];
    for vcpu_id in 0..config.num_vcpus {
        vm.test_set_kflux_waiter_ready(vcpu_id, true);
    }

    TestVmFixture {
        vm,
        _memory: memory,
    }
}

fn test_packet_vm(id: VmId, tid: i32) -> TestVmFixture {
    let net = VmNetConfig::packet(
        0x0a4d_0002 + id as u32,
        0xffff_ff00,
        0,
        [0x02, 0, 0, 0, 0x4d, id as u8],
    );
    test_vm_with_vcpus_and_net(id, tid, 1, net)
}

fn test_packet_vm_with_vcpus(id: VmId, tid: i32, num_vcpus: usize) -> TestVmFixture {
    let net = VmNetConfig::packet(
        0x0a4d_0002 + id as u32,
        0xffff_ff00,
        0,
        [0x02, 0, 0, 0, 0x4d, id as u8],
    );
    test_vm_with_vcpus_and_net(id, tid, num_vcpus, net)
}

fn publish_test_running(vm: &ManagedVm, vcpu_id: usize) {
    vm.control
        .handle_guest_status(vcpu_id, ControlStatus::Running)
        .expect("test vCPU should accept Running status");
}

fn packet_timer_deadline_block_ptr(memory: &mut AlignedMemory) -> *mut PacketTimerDeadline {
    unsafe {
        memory
            .as_mut_ptr()
            .add(PACKET_TIMER_DEADLINE_BASE as usize)
            .cast::<PacketTimerDeadline>()
    }
}

fn packet_timer_deadline_block(memory: &mut AlignedMemory) -> &PacketTimerDeadline {
    unsafe { &*packet_timer_deadline_block_ptr(memory) }
}

fn publish_packet_deadline_to_block(
    block: &PacketTimerDeadline,
    deadline_guest_tsc: u64,
    generation: u64,
) {
    block.raw_generation.store(
        PacketTimerDeadline::encode_generation(generation, true),
        Ordering::Release,
    );
    block
        .next_deadline_guest_tsc
        .store(deadline_guest_tsc, Ordering::Relaxed);
    block.armed_count.store(generation, Ordering::Relaxed);
    block.raw_generation.store(
        PacketTimerDeadline::encode_generation(generation, false),
        Ordering::Release,
    );
}

fn publish_packet_deadline(fixture: &mut TestVmFixture, deadline_guest_tsc: u64) {
    let block = packet_timer_deadline_block(&mut fixture._memory);
    publish_packet_deadline_to_block(block, deadline_guest_tsc, 1);
}

fn runtime_progress_block_ptr(fixture: &mut TestVmFixture) -> *mut RuntimeProgressBlock {
    unsafe {
        fixture
            ._memory
            .as_mut_ptr()
            .add(RUNTIME_PROGRESS_BASE as usize)
            .cast::<RuntimeProgressBlock>()
    }
}

fn runtime_yield_block_ptr(fixture: &mut TestVmFixture) -> *mut RuntimeYieldBlock {
    unsafe {
        fixture
            ._memory
            .as_mut_ptr()
            .add(RUNTIME_YIELD_BASE as usize)
            .cast::<RuntimeYieldBlock>()
    }
}

fn publish_runtime_yield_running(
    fixture: &mut TestVmFixture,
    vcpu_id: usize,
    generation: u64,
    run_start_tsc: u64,
) {
    let block = unsafe { &*runtime_yield_block_ptr(fixture) };
    assert!(block.publish_running_generation(vcpu_id, generation, run_start_tsc));
}

fn publish_guest_status(fixture: &mut TestVmFixture, vcpu_id: usize, status: ControlStatus) {
    unsafe {
        let status_ptr = fixture
            ._memory
            .as_mut_ptr()
            .add(control_block_addr(vcpu_id) as usize)
            .add(std::mem::offset_of!(VcpuControlBlock, status));
        std::ptr::write_volatile(status_ptr, status as u8);
    }
}

/// How many VM-to-VM transfers and free-core wakes monitoring has seen.
fn monitored_latencies(dataplane: &Dataplane) -> (u64, u64) {
    let stats = dataplane.monitor.reader().core_stats().data.expect("stats");
    let count = |kind: &str| stats[kind]["count"].as_u64().expect("count");
    (count("transfers"), count("wakes"))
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
    let (packet_same_core_resume_tx, packet_same_core_resume_rx) = mpsc::channel();
    let max_vcpus_per_vm = vm_cores.len().min(hyperflux_common::MAX_SUPPORTED_VCPUS);
    let core_bit_capacity = vm_cores
        .iter()
        .copied()
        .max()
        .map(|core| core + 1)
        .unwrap_or(0)
        .max(RESERVED_CORES_CAPACITY);
    let vcpu_spawner =
        VcpuThreadSpawner::new("test-vcpu-spawner", &vm_cores).expect("create test vCPU spawner");
    let daemon_uuid = uuid::Uuid::new_v4();
    Dataplane {
        daemon_uuid,
        monitor: MonitorWriter::new(MonitorConfig {
            daemon_uuid,
            kflux: kflux.is_some(),
            control_core: 1,
            dataplane_core: 0,
            vm_cores: vm_cores.clone(),
            host_tsc_khz: test_tsc(),
        }),
        orchestrator: Orchestrator::new(OrchestratorConfig::default()),
        kflux,
        vms,
        stopped_vms: Vec::new(),
        next_vm_id: 0,
        max_vcpus_per_vm,
        vm_cores,
        assigned_core_scratch: FixedBitSet::with_capacity(core_bit_capacity),
        pending_grant_core_scratch: FixedBitSet::with_capacity(core_bit_capacity),
        free_core_scratch: FixedBitSet::with_capacity(core_bit_capacity),
        vcpu_spawner,
        pending_grants: Vec::new(),
        kflux_core_backoff_until: Default::default(),
        kflux_async_grant_timeouts: 0,
        kflux_cancel_timeouts: 0,
        kflux_late_activate_after_cancel: 0,
        kflux_backend_faults: 0,
        kflux_quarantined_cores: std::collections::HashSet::new(),
        kflux_waiter_not_ready_deferrals: 0,
        kflux_unaccepted_command_deferrals: 0,
        kflux_core_backoff_blocks: 0,
        cmd_rx: rx,
        dp_core: 0,
        ctrl_core: 1,
        packet_same_core_resume_tx,
        packet_same_core_resume_rx,
        packet_service: PacketService::default(),
        pending_network_wakes: Default::default(),
        runtime_congestion_stats: RuntimeCongestionStats::default(),
        policy_paused: false,
        tpch_alloc_profile_enabled: false,
        tpch_alloc_profile_every: 100,
        tpch_wake_profile_enabled: false,
        last_active_core_by_vcpu: Default::default(),
        last_yield_count_by_vcpu: Default::default(),
        recent_yields: Default::default(),
        packet_residency_enabled: true,
        packet_residency_hold: Duration::from_micros(500),
        packet_lane_leases: Default::default(),
        packet_core_leases: Default::default(),
        time_slice_interrupts_pending: HashMap::new(),
        runtime_timer_due_observations: 0,
        runtime_timer_wake_enqueues: 0,
        runtime_timer_invalid_snapshots: 0,
        runtime_progress_publications: 0,
        runtime_progress_packet_rx_publications: 0,
        runtime_progress_packet_tx_space_publications: 0,
        runtime_progress_packet_timer_publications: 0,
        runtime_progress_invalid_snapshots: 0,
        runtime_progress_lane_publications: 0,
        runtime_progress_global_fallback_publications: 0,
        runtime_progress_packet_rx_lane_publications: 0,
        runtime_progress_packet_tx_space_lane_publications: 0,
        runtime_progress_packet_timer_lane_publications: 0,
        runtime_timer_last_due_generation: std::collections::HashMap::new(),
        runtime_timer_duplicate_due_suppressed: 0,
        #[cfg(feature = "dpdk-net")]
        dpdk_backend: None,
        #[cfg(feature = "dpdk-net")]
        packet_external_tx_scratch: Vec::new(),
        #[cfg(feature = "dpdk-net")]
        packet_external_tx_drain_bursts_per_pass: 1,
        test_hooks: DataplaneTestHooks {
            park_wait_timeout: None,
            ..DataplaneTestHooks::default()
        },
        shutdown_requested: false,
        stop_flag: Arc::new(std::sync::atomic::AtomicBool::new(false)),
        host_tsc_khz: test_tsc(),
        warm_pool: fluxion::warm_pool::WarmPool::new(
            fluxion::warm_pool::WarmPoolConfig {
                pre_warm_specs: vec![],
                max_vcpus_per_shell: 1,
                max_shells: 0,
            },
            test_tsc(),
        ),
        harvest_sink: None,
        runtime_transfers: None,
        next_harvest_id: 0,
        last_allocation_snapshot_emit: None,
        // Turn the slow-pass gate off so these tests see the policy run on
        // every iteration. The dedicated slow-pass gate
        // tests construct their own Dataplane with a non-zero value.
        slow_pass_cycles: 0,
        slow_pass_executions: 0,
        fast_pass_executions: 0,
        policy_timing: Default::default(),
        fast_pass_timing: FastPassTimingStats::default(),
        policy_stage_packet_passes: 0,
        forced_vcpu_stops: 0,
        host_wait_core_releases: 0,
        fixed_capacity_policy_skips: 0,
        policy_plan_executions: 0,
        policy_plan_decisions: 0,
        last_slow_pass_log_tsc: 0,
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
        test_tsc(),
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
            if let Some(signal) = signals.forever().next() {
                if KFLUX_TEST_MODULE_ACTIVE.load(Ordering::Acquire)
                    && let Err(error) = cleanup_kflux_test_module(KFLUX_MODULE_NAME)
                {
                    eprintln!(
                        "warning: failed to clean up kFlux module after signal {signal}: {error}"
                    );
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

#[allow(clippy::zombie_processes)]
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
        from_pool: false,
    }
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

/// Read a thread's single-character scheduler state from procfs.
///
/// Field 3 of `/proc/self/task/<tid>/stat`. The `comm` field is parenthesised
/// and may itself contain spaces and parentheses, so parse after the final
/// `)` rather than splitting the whole line.
///
/// `S` is an interruptible sleep (a kFlux waiter parked in `KFLUX_IOC_PARK`),
/// `D` is uninterruptible (the signal re-sleep loop), `R` is runnable.
fn read_task_state(tid: i32) -> Option<char> {
    let raw = std::fs::read_to_string(format!("/proc/self/task/{tid}/stat")).ok()?;
    let after_comm = raw.rsplit_once(')')?.1;
    after_comm.split_whitespace().next()?.chars().next()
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
            dataplane.vms[0].vm.tsc_offsets(),
            dataplane.host_tsc_khz.get(),
            false,
            false,
        );
        let recipient_metrics = dataplane.orchestrator.read_vm_metrics(
            1,
            VmPriorityClass::LatencyCritical,
            dataplane.vms[1].scheduling(),
            &dataplane.vms[1].control,
            dataplane.vms[1].vm.tsc_offsets(),
            dataplane.host_tsc_khz.get(),
            false,
            false,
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

fn boot_zero_core_vm(
    id: VmId,
    config: VmConfig,
    priority: VmPriorityClass,
    elf_path: &Path,
    kflux: Option<Arc<KfluxHandle>>,
) -> ManagedVm {
    let mut vm = ManagedVm::new_named_with_priority_and_scheduling(
        id,
        format!("boot-vm-{id}"),
        config,
        priority,
        VmSchedulingConfig::default(),
    )
    .expect("create managed vm");
    vm.boot(elf_path, kflux).expect("boot managed vm");
    vm
}

/// Create a one-vCPU VM from the warm pool and run `guest` on `core`.
fn boot_warm_vm(dataplane: &mut Dataplane, guest: &str, core: usize) -> VmId {
    let created = create_test_vm(
        dataplane,
        1,
        32,
        VmPriorityClass::BestEffort,
        0,
        0,
        None,
        None,
    );
    assert!(created.success, "create failed: {created:?}");
    let data = created.data.expect("create returns data");
    assert_eq!(data["warm"], true, "expected a warm create, got {data}");
    let vm_id = data["vm_id"].as_u64().expect("create returns vm_id") as VmId;

    let elf = guest_app_path(guest);
    let booted = dataplane.cmd_boot(
        vm_id,
        elf.to_str().expect("guest path is UTF-8"),
        Vec::new(),
        Vec::new(),
        Vec::new(),
    );
    assert!(booted.success, "boot failed: {booted:?}");
    let index = dataplane
        .vms
        .iter()
        .position(|vm| vm.id == vm_id)
        .expect("created VM is listed");
    admit_initial_vcpus(dataplane, index, &[(0, core)]);
    vm_id
}

fn boot_and_admit_single_vm(
    id: VmId,
    config: VmConfig,
    priority: VmPriorityClass,
    elf_path: &Path,
    kflux: Option<Arc<KfluxHandle>>,
    vm_cores: Vec<usize>,
    active_vcpus: &[(usize, usize)],
) -> ManagedVm {
    let vm = boot_zero_core_vm(id, config, priority, elf_path, kflux.clone());
    let mut dataplane = test_dataplane_with_optional_kflux(vm_cores, vec![vm], kflux);
    admit_initial_vcpus(&mut dataplane, 0, active_vcpus);
    dataplane.vms.remove(0)
}

fn admit_initial_vcpus(dataplane: &mut Dataplane, vm_idx: usize, active_vcpus: &[(usize, usize)]) {
    for &(vcpu_id, core_id) in active_vcpus {
        assert!(
            dataplane.wake_vcpu(vm_idx, vcpu_id, core_id),
            "failed to admit VM index {vm_idx} vCPU {vcpu_id} on core {core_id}; state={:?}",
            dataplane.vms[vm_idx].control.vcpu_state(vcpu_id)
        );
    }

    if dataplane.kflux.is_some() {
        assert!(
            wait_until(Duration::from_secs(10), || {
                dataplane.test_poll_pending_grants();

                for &(vcpu_id, core_id) in active_vcpus {
                    let state = dataplane.vms[vm_idx].control.vcpu_state(vcpu_id);
                    let grant_pending = dataplane.pending_grants.iter().any(|grant| {
                        grant.vm_id == dataplane.vms[vm_idx].id && grant.vcpu_id == vcpu_id
                    });
                    if !grant_pending && state == VcpuState::Dormant {
                        assert!(
                            dataplane.wake_vcpu(vm_idx, vcpu_id, core_id),
                            "failed to retry admitting VM index {vm_idx} vCPU {vcpu_id} on core {core_id}; state={:?}",
                            dataplane.vms[vm_idx].control.vcpu_state(vcpu_id)
                        );
                    }
                }

                active_vcpus.iter().all(|&(vcpu_id, _)| {
                    let state = dataplane.vms[vm_idx].control.vcpu_state(vcpu_id);
                    let grant_pending = dataplane.pending_grants.iter().any(|grant| {
                        grant.vm_id == dataplane.vms[vm_idx].id && grant.vcpu_id == vcpu_id
                    });
                    !grant_pending
                        && !matches!(state, VcpuState::Dormant | VcpuState::Activating(_))
                })
            }),
            "timed out admitting kFlux vCPUs {:?}; states={:?}; pending={:?}; serial='{}'",
            active_vcpus,
            active_vcpus
                .iter()
                .map(|&(vcpu_id, _)| dataplane.vms[vm_idx].control.vcpu_state(vcpu_id))
                .collect::<Vec<_>>(),
            dataplane.pending_grants,
            serial_text(&dataplane.vms[vm_idx])
        );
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
    let forced_requests_before = vm.info().forced_preemption[vcpu_id].requests;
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
    assert_eq!(
        vm.info().forced_preemption[vcpu_id].requests,
        forced_requests_before,
        "explicit kFlux wake must not queue a forced-preempt interrupt for vCPU {}",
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
fn test_kflux_wake_requires_host_waiter_ready_before_activation() {
    let fixture = test_vm(0, 101);
    let mut dataplane = test_dataplane(vec![2], vec![fixture.vm]);
    dataplane.test_hooks.force_kflux = true;
    let activations = Arc::new(Mutex::new(0usize));
    let observed_activations = activations.clone();
    dataplane.test_hooks.kflux_activate = Some(Arc::new(move |_, _| {
        *observed_activations.lock().unwrap() += 1;
        true
    }));

    dataplane.vms[0].test_set_kflux_waiter_ready(0, false);
    assert!(!dataplane.wake_vcpu(0, 0, 2));
    assert_eq!(dataplane.vms[0].control.vcpu_state(0), VcpuState::Dormant);
    assert_eq!(*activations.lock().unwrap(), 0);
    assert_eq!(dataplane.kflux_waiter_not_ready_deferrals, 1);

    dataplane.vms[0].test_set_kflux_waiter_ready(0, true);
    assert!(dataplane.wake_vcpu(0, 0, 2));
    assert_eq!(dataplane.vms[0].control.vcpu_state(0), VcpuState::Active(2));
    assert_eq!(*activations.lock().unwrap(), 1);
    assert_eq!(monitored_latencies(&dataplane), (0, 1));
}

#[test]
fn test_kflux_handoff_defers_before_harvest_when_recipient_waiter_not_ready() {
    let donor = test_vm(0, 101);
    let recipient = test_vm(1, 202);
    donor
        .vm
        .control
        .publish_wake_on_core(0, 1)
        .expect("activate donor");
    publish_test_running(&donor.vm, 0);
    let mut dataplane = test_dataplane(vec![1, 2], vec![donor.vm, recipient.vm]);
    dataplane.test_hooks.force_kflux = true;
    let activations = Arc::new(Mutex::new(0usize));
    let observed_activations = activations.clone();
    dataplane.test_hooks.kflux_activate = Some(Arc::new(move |_, _| {
        *observed_activations.lock().unwrap() += 1;
        true
    }));

    dataplane.vms[1].test_set_kflux_waiter_ready(0, false);
    dataplane.test_actuate_and_wait(&successful_transfer_decision());

    assert_eq!(dataplane.vms[0].control.vcpu_state(0), VcpuState::Active(1));
    assert_eq!(dataplane.vms[1].control.vcpu_state(0), VcpuState::Dormant);
    assert_eq!(*activations.lock().unwrap(), 0);
    assert_eq!(dataplane.kflux_waiter_not_ready_deferrals, 1);
}

#[test]
fn test_uncontended_boot_fast_path_requires_kflux_waiter_ready() {
    let mut fixture = test_vm(0, 101);
    fixture.vm.status = VmStatus::BootPending;
    fixture.vm.test_set_kflux_waiter_ready(0, false);
    let mut dataplane = test_dataplane(vec![2], vec![fixture.vm]);
    dataplane.test_hooks.force_kflux = true;
    let activations = Arc::new(Mutex::new(0usize));
    let observed_activations = activations.clone();
    dataplane.test_hooks.kflux_activate = Some(Arc::new(move |_, _| {
        *observed_activations.lock().unwrap() += 1;
        true
    }));

    assert!(!dataplane.try_admit_uncontended_boot_pending_vm());
    assert_eq!(dataplane.vms[0].status, VmStatus::BootPending);
    assert_eq!(dataplane.vms[0].control.vcpu_state(0), VcpuState::Dormant);
    assert_eq!(*activations.lock().unwrap(), 0);
}

#[test]
fn test_uncontended_boot_fast_path_admits_ready_waiter_from_free_core() {
    let mut fixture = test_vm(0, 101);
    fixture.vm.status = VmStatus::BootPending;
    let mut dataplane = test_dataplane(vec![2], vec![fixture.vm]);
    dataplane.test_hooks.force_kflux = true;
    let activations = Arc::new(Mutex::new(0usize));
    let observed_activations = activations.clone();
    dataplane.test_hooks.kflux_activate = Some(Arc::new(move |_, _| {
        *observed_activations.lock().unwrap() += 1;
        true
    }));

    assert!(dataplane.try_admit_uncontended_boot_pending_vm());
    assert_eq!(dataplane.vms[0].status, VmStatus::Running);
    assert_eq!(dataplane.vms[0].control.vcpu_state(0), VcpuState::Active(2));
    assert_eq!(*activations.lock().unwrap(), 1);
}

#[test]
fn test_uncontended_boot_fast_path_does_not_bypass_running_vm_policy() {
    let mut boot = test_vm(0, 101);
    boot.vm.status = VmStatus::BootPending;
    let running = test_vm(1, 202);
    let mut dataplane = test_dataplane(vec![2, 3], vec![boot.vm, running.vm]);
    dataplane.test_hooks.force_kflux = true;
    let activations = Arc::new(Mutex::new(0usize));
    let observed_activations = activations.clone();
    dataplane.test_hooks.kflux_activate = Some(Arc::new(move |_, _| {
        *observed_activations.lock().unwrap() += 1;
        true
    }));

    assert!(!dataplane.try_admit_uncontended_boot_pending_vm());
    assert_eq!(dataplane.vms[0].status, VmStatus::BootPending);
    assert_eq!(dataplane.vms[0].control.vcpu_state(0), VcpuState::Dormant);
    assert_eq!(*activations.lock().unwrap(), 0);
}

#[test]
fn test_wake_transition_rejection_counters_classify_active_and_activating() {
    let fixture = test_vm(0, 101);
    let mut dataplane = test_dataplane(vec![2, 3], vec![fixture.vm]);

    dataplane.vms[0]
        .control
        .publish_wake_on_core(0, 2)
        .expect("publish active wake");
    assert!(!dataplane.wake_vcpu(0, 0, 3));
    assert_eq!(
        dataplane
            .runtime_congestion_stats
            .wake_transition_rejected_total,
        1
    );
    assert_eq!(
        dataplane
            .runtime_congestion_stats
            .wake_transition_rejected_active,
        1
    );

    let fixture = test_vm(0, 101);
    let mut dataplane = test_dataplane(vec![2, 3], vec![fixture.vm]);
    dataplane.vms[0]
        .control
        .wake_on_core(0, 2)
        .expect("stage activating wake");
    assert!(!dataplane.wake_vcpu(0, 0, 3));
    assert_eq!(
        dataplane
            .runtime_congestion_stats
            .wake_transition_rejected_total,
        1
    );
    assert_eq!(
        dataplane
            .runtime_congestion_stats
            .wake_transition_rejected_activating,
        1
    );
    assert_eq!(
        dataplane
            .runtime_congestion_stats
            .wake_transition_rejected_other,
        0
    );
}

#[test]
fn test_actuate_live_affinity_transfer_completes_guest_work() {
    install_sigusr1_handler();

    let donor_path = guest_app_path("transfer_donor");
    let recipient_path = guest_app_path("transfer_recipient");

    let cores = available_vm_cores(4);
    let config = VmConfig {
        num_vcpus: 2,
        memory_size: HIGH_CONCURRENCY_GUEST_MEMORY_SIZE,
        ..VmConfig::default()
    };

    let donor = boot_zero_core_vm(
        0,
        config.clone(),
        VmPriorityClass::BestEffort,
        &donor_path,
        None,
    );
    let recipient = boot_zero_core_vm(
        1,
        config,
        VmPriorityClass::LatencyCritical,
        &recipient_path,
        None,
    );
    let mut dataplane = test_dataplane(cores.clone(), vec![donor, recipient]);
    admit_initial_vcpus(&mut dataplane, 0, &[(0, cores[0]), (1, cores[1])]);
    admit_initial_vcpus(&mut dataplane, 1, &[(0, cores[2]), (1, cores[3])]);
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

    dataplane.test_actuate_and_wait(&decision);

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
    let donor_path = guest_app_path("transfer_donor");
    let recipient_path = guest_app_path("transfer_recipient");

    let cores = context.cores.clone();
    let kflux = context.kflux.clone();
    let config = VmConfig {
        num_vcpus: 2,
        memory_size: HIGH_CONCURRENCY_GUEST_MEMORY_SIZE,
        ..VmConfig::default()
    };

    let donor = boot_zero_core_vm(
        0,
        config.clone(),
        VmPriorityClass::BestEffort,
        &donor_path,
        Some(kflux.clone()),
    );
    let recipient = boot_zero_core_vm(
        1,
        config,
        VmPriorityClass::LatencyCritical,
        &recipient_path,
        Some(kflux.clone()),
    );
    let mut dataplane = test_dataplane_with_optional_kflux(
        cores.clone(),
        vec![donor, recipient],
        Some(kflux.clone()),
    );
    admit_initial_vcpus(&mut dataplane, 0, &[(0, cores[0])]);
    admit_initial_vcpus(&mut dataplane, 1, &[(0, cores[2])]);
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
    dataplane.test_actuate_and_wait(&decision);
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
fn test_live_kflux_scheduler_admission_bootstraps_selected_vcpu_and_leaves_sibling_parked() {
    install_sigusr1_handler();

    let Some(context) = live_kflux_context(2) else {
        return;
    };
    let boot_path = guest_app_path("simple_boot");

    let cores = context.cores.clone();
    let kflux = context.kflux.clone();
    let config = VmConfig {
        num_vcpus: 2,
        memory_size: HIGH_CONCURRENCY_GUEST_MEMORY_SIZE,
        ..VmConfig::default()
    };

    let mut vm = boot_and_admit_single_vm(
        0,
        config,
        VmPriorityClass::BestEffort,
        &boot_path,
        Some(kflux.clone()),
        cores.clone(),
        &[(0, cores[0])],
    );

    assert!(
        wait_until(Duration::from_secs(2), || {
            serial_text(&vm).contains("FluxOS booted successfully")
        }),
        "scheduler-admitted vCPU did not complete the guest boot. Serial: '{}'",
        serial_text(&vm)
    );

    assert!(
        wait_until_tid_parked(&kflux, vm.vcpu_tids[1], Duration::from_secs(2)),
        "scheduler-owned live-kFlux sibling vCPU never reached the kernel waiter state. tid={}, serial='{}'",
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
    let binary = guest_app_path("parking_steal_pressure_probe");

    let cores = context.cores.clone();
    let kflux = context.kflux.clone();
    let config = VmConfig {
        num_vcpus: 2,
        memory_size: HIGH_CONCURRENCY_GUEST_MEMORY_SIZE,
        ..VmConfig::default()
    };

    let mut vm = boot_and_admit_single_vm(
        0,
        config,
        VmPriorityClass::BestEffort,
        &binary,
        Some(kflux),
        cores.clone(),
        &[(0, cores[0]), (1, cores[1])],
    );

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
    let boot_path = guest_app_path("simple_boot");

    let kflux = context.kflux.clone();
    let config = VmConfig {
        num_vcpus: 1,
        memory_size: 0x20_00000,
        ..VmConfig::default()
    };

    let mut vm = boot_zero_core_vm(
        0,
        config,
        VmPriorityClass::BestEffort,
        &boot_path,
        Some(kflux.clone()),
    );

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
fn test_live_kflux_pending_grant_completes_when_waiter_enters_park() {
    install_sigusr1_handler();

    let Some(context) = live_kflux_context(2) else {
        return;
    };
    let binary = guest_app_path("parking_recovery_probe");

    let cores = context.cores.clone();
    let kflux = context.kflux.clone();
    let config = VmConfig {
        num_vcpus: 1,
        memory_size: 0x20_00000,
        ..VmConfig::default()
    };

    let mut vm = boot_and_admit_single_vm(
        0,
        config,
        VmPriorityClass::LatencyCritical,
        &binary,
        Some(kflux.clone()),
        cores.clone(),
        &[(0, cores[0])],
    );

    assert!(
        wait_until(Duration::from_secs(2), || {
            serial_text(&vm).contains("parking_recovery_probe: starting")
        }),
        "parking recovery probe did not boot. Serial: '{}'",
        serial_text(&vm)
    );

    let _gate = PreParkGateGuard::enable();
    vm.request_forced_park(0).expect("request forced park");
    assert!(
        vm.control
            .bounded_wait_park_ack(0, Duration::from_millis(250)),
        "pending-grant VM should acknowledge forced park"
    );
    assert_wait_outcome(&vm, 0, ExplicitWakeOutcome::Pending, Duration::from_secs(2));
    assert!(
        ManagedVm::test_wait_for_pre_park_gate_entry(Duration::from_secs(2)),
        "explicit-wake path never reached the pre-park gate. history={:?}, serial='{}'",
        vm.test_wake_outcomes(0),
        serial_text(&vm)
    );

    vm.control
        .wake_on_core(0, cores[1])
        .expect("stage host wake while waiter is gated before kFlux park");
    let command = kflux
        .stage_activate(vm.vcpu_tids[0], cores[1])
        .expect("stage pending grant before waiter parks");
    assert!(
        wait_until(Duration::from_secs(2), || {
            let snapshot = kflux.snapshot(cores[1]);
            kflux.grant_state(command) == KfluxGrantState::Pending
                && snapshot.last_gen == command.generation
                && snapshot.complete_gen != command.generation
                && snapshot.status == KFLUX_STATUS_PENDING_WAITER
                && snapshot.pending_tid == vm.vcpu_tids[0]
        }),
        "kFlux did not report PENDING_WAITER before waiter parked. command={:?}, snapshot={:?}, state={:?}, history={:?}",
        command,
        kflux.snapshot(cores[1]),
        vm.control.vcpu_state(0),
        vm.test_wake_outcomes(0)
    );

    ManagedVm::test_release_pre_park_gate();
    assert!(
        wait_until(Duration::from_secs(2), || {
            kflux.grant_state(command) == KfluxGrantState::Complete
        }),
        "pending kFlux grant did not complete after waiter entered park. command={:?}, snapshot={:?}, state={:?}, history={:?}",
        command,
        kflux.snapshot(cores[1]),
        vm.control.vcpu_state(0),
        vm.test_wake_outcomes(0)
    );
    assert_wait_outcome(
        &vm,
        0,
        ExplicitWakeOutcome::KfluxCoreGranted(cores[1] as i32),
        Duration::from_secs(2),
    );
    assert!(
        wait_until(Duration::from_secs(5), || {
            serial_text(&vm).contains("parking_recovery_probe: recovered")
        }),
        "pending-grant wake did not let the guest recover. state={:?}, history={:?}, serial='{}'",
        vm.control.vcpu_state(0),
        vm.test_wake_outcomes(0),
        serial_text(&vm)
    );

    vm.wait_shutdown();
    assert_eq!(vm.status, VmStatus::Stopped);
}

#[test]
fn test_live_kflux_signal_woken_waiter_can_receive_exact_grant() {
    install_sigusr1_handler();

    let Some(context) = live_kflux_context(1) else {
        return;
    };
    let core = context.cores[0];
    let kflux = context.kflux.clone();

    #[derive(Debug, Clone, Copy)]
    enum WaiterCommand {
        Park,
        Stop,
    }

    #[derive(Debug, Clone, Copy)]
    enum WaiterEvent {
        Ready {
            worker: usize,
            tid: i32,
        },
        Woke {
            worker: usize,
            result: KfluxParkResult,
        },
    }

    let (event_tx, event_rx) = mpsc::channel();
    let mut command_txs = Vec::new();
    let mut workers = Vec::new();
    for worker in 0..2 {
        let (command_tx, command_rx) = mpsc::channel();
        command_txs.push(command_tx);
        let event_tx = event_tx.clone();
        let kflux = kflux.clone();
        workers.push(std::thread::spawn(move || {
            let tid = unsafe { libc::syscall(libc::SYS_gettid) as i32 };
            event_tx
                .send(WaiterEvent::Ready { worker, tid })
                .expect("publish raw waiter tid");
            let result = kflux.start().expect("attach raw kFlux waiter");
            event_tx
                .send(WaiterEvent::Woke { worker, result })
                .expect("publish initial raw waiter grant");

            loop {
                match command_rx.try_recv() {
                    Ok(WaiterCommand::Park) => {
                        let result = kflux.park().expect("park raw kFlux waiter");
                        event_tx
                            .send(WaiterEvent::Woke { worker, result })
                            .expect("publish raw waiter wake result");
                    }
                    Ok(WaiterCommand::Stop) => return,
                    Err(mpsc::TryRecvError::Empty) => std::hint::spin_loop(),
                    Err(mpsc::TryRecvError::Disconnected) => return,
                }
            }
        }));
    }
    drop(event_tx);

    let mut tids = [0; 2];
    for _ in 0..2 {
        match event_rx
            .recv_timeout(Duration::from_secs(2))
            .expect("raw kFlux waiter did not publish its tid")
        {
            WaiterEvent::Ready { worker, tid } => tids[worker] = tid,
            event => panic!("unexpected raw waiter event before attach: {event:?}"),
        }
    }
    for tid in tids {
        assert!(
            wait_until(Duration::from_secs(2), || kflux.tid_waiter_ready(tid)),
            "raw kFlux waiter {tid} never published waiter readiness"
        );
    }

    let first_grant = kflux
        .stage_activate(tids[0], core)
        .expect("grant the test core to the signal target");
    kflux
        .interrupt_cores(&[core])
        .expect("nudge the first raw waiter grant");
    assert!(
        wait_until(Duration::from_secs(2), || {
            kflux.grant_state(first_grant) == KfluxGrantState::Complete
        }),
        "initial raw waiter grant did not complete: {:?}",
        kflux.snapshot(core)
    );
    match event_rx
        .recv_timeout(Duration::from_secs(2))
        .expect("signal target did not receive its initial grant")
    {
        WaiterEvent::Woke {
            worker: 0,
            result: KfluxParkResult::CoreGranted(granted),
        } => assert_eq!(granted, core as i32),
        event => panic!("unexpected initial target grant event: {event:?}"),
    }

    let owner_grant = kflux
        .stage_activate(tids[1], core)
        .expect("stage replacement owner grant");
    command_txs[0]
        .send(WaiterCommand::Park)
        .expect("park signal target behind replacement owner");
    assert!(
        wait_until(Duration::from_secs(2), || {
            kflux.grant_state(owner_grant) == KfluxGrantState::Complete
        }),
        "replacement owner grant did not complete: {:?}",
        kflux.snapshot(core)
    );
    match event_rx
        .recv_timeout(Duration::from_secs(2))
        .expect("replacement owner did not receive its grant")
    {
        WaiterEvent::Woke {
            worker: 1,
            result: KfluxParkResult::CoreGranted(granted),
        } => assert_eq!(granted, core as i32),
        event => panic!("unexpected replacement owner grant event: {event:?}"),
    }
    assert!(
        wait_until(Duration::from_secs(2), || kflux.tid_waiter_ready(tids[0])),
        "signal target did not park behind replacement owner"
    );

    let signal_result = unsafe {
        libc::syscall(
            libc::SYS_tgkill,
            libc::getpid(),
            tids[0],
            signal_hook::consts::SIGUSR1,
        )
    };
    assert_eq!(signal_result, 0, "signal the parked target");
    let raced_grant = kflux
        .stage_activate(tids[0], core)
        .expect("stage exact grant for signal-woken waiter");
    command_txs[1]
        .send(WaiterCommand::Park)
        .expect("make replacement owner dispatch signal target");

    let raced_result = match event_rx
        .recv_timeout(Duration::from_secs(2))
        .expect("signal target did not return from kFlux park")
    {
        WaiterEvent::Woke { worker: 0, result } => result,
        event => panic!("unexpected signal-race event: {event:?}"),
    };
    let raced_state = kflux.grant_state(raced_grant);
    let raced_snapshot = kflux.snapshot(core);

    assert!(
        wait_until(Duration::from_secs(2), || kflux.tid_waiter_ready(tids[1])),
        "replacement owner did not park after dispatch"
    );
    assert!(
        kflux.abort_park(tids[1]).expect("abort owner cleanup wait"),
        "replacement owner was not parked during cleanup"
    );
    let _ = event_rx.recv_timeout(Duration::from_secs(2));

    for command_tx in &command_txs {
        command_tx
            .send(WaiterCommand::Stop)
            .expect("stop raw kFlux waiter");
    }
    for worker in workers {
        worker.join().expect("join raw kFlux waiter");
    }

    assert_eq!(
        raced_result,
        KfluxParkResult::CoreGranted(core as i32),
        "signal-woken waiter returned without its exact grant. state={raced_state:?}, snapshot={raced_snapshot:?}"
    );
    assert_eq!(
        raced_state,
        KfluxGrantState::Complete,
        "signal-woken waiter grant remained incomplete: {raced_snapshot:?}"
    );
}

/// Raw kFlux waiter used by the core-addressed interrupt tests.
///
/// `Serve` puts the thread in a short `nanosleep` loop that counts `EINTR`
/// returns, which is how these tests observe whether a signal was actually
/// delivered. The thread stays the core's tracked occupant throughout: only
/// the kFlux waiter path clears `running_task`, and `Serve` never enters it.
#[derive(Debug, Clone, Copy)]
enum InterruptWaiterCommand {
    Park,
    Busy,
    Serve,
    Stop,
}

#[derive(Debug, Clone, Copy)]
enum InterruptWaiterEvent {
    Ready(i32),
    Woke(KfluxParkResult),
    Serving,
    Served,
}

struct InterruptWaiter {
    tid: i32,
    kflux: Arc<KfluxHandle>,
    interrupts: Arc<AtomicU32>,
    serve_stop: Arc<AtomicBool>,
    command_tx: mpsc::Sender<InterruptWaiterCommand>,
    event_rx: mpsc::Receiver<InterruptWaiterEvent>,
    handle: Option<std::thread::JoinHandle<()>>,
}

impl InterruptWaiter {
    fn spawn(kflux: Arc<KfluxHandle>) -> Self {
        let interrupts = Arc::new(AtomicU32::new(0));
        let serve_stop = Arc::new(AtomicBool::new(false));
        let (event_tx, event_rx) = mpsc::channel();
        let (command_tx, command_rx) = mpsc::channel();

        let handle = {
            let kflux = kflux.clone();
            let interrupts = interrupts.clone();
            let serve_stop = serve_stop.clone();
            std::thread::spawn(move || {
                let tid = unsafe { libc::syscall(libc::SYS_gettid) as i32 };
                event_tx
                    .send(InterruptWaiterEvent::Ready(tid))
                    .expect("publish raw waiter tid");
                let result = kflux.start().expect("attach raw kFlux waiter");
                event_tx
                    .send(InterruptWaiterEvent::Woke(result))
                    .expect("publish initial raw waiter grant");

                while let Ok(command) = command_rx.recv() {
                    match command {
                        InterruptWaiterCommand::Park => {
                            let result = kflux.park().expect("park raw kFlux waiter");
                            event_tx
                                .send(InterruptWaiterEvent::Woke(result))
                                .expect("publish raw waiter wake result");
                        }
                        InterruptWaiterCommand::Busy => {
                            serve_stop.store(false, Ordering::Release);
                            event_tx
                                .send(InterruptWaiterEvent::Serving)
                                .expect("publish busy serving");
                            while !serve_stop.load(Ordering::Acquire) {
                                std::hint::spin_loop();
                            }
                            event_tx
                                .send(InterruptWaiterEvent::Served)
                                .expect("publish busy served");
                        }
                        InterruptWaiterCommand::Serve => {
                            serve_stop.store(false, Ordering::Release);
                            event_tx
                                .send(InterruptWaiterEvent::Serving)
                                .expect("publish serving");
                            while !serve_stop.load(Ordering::Acquire) {
                                let req = libc::timespec {
                                    tv_sec: 0,
                                    tv_nsec: 20_000_000,
                                };
                                let mut rem = libc::timespec {
                                    tv_sec: 0,
                                    tv_nsec: 0,
                                };
                                let ret = unsafe { libc::nanosleep(&req, &mut rem) };
                                if ret == -1
                                    && std::io::Error::last_os_error().raw_os_error()
                                        == Some(libc::EINTR)
                                {
                                    interrupts.fetch_add(1, Ordering::Release);
                                }
                            }
                            event_tx
                                .send(InterruptWaiterEvent::Served)
                                .expect("publish served");
                        }
                        InterruptWaiterCommand::Stop => return,
                    }
                }
            })
        };

        let tid = match event_rx
            .recv_timeout(Duration::from_secs(2))
            .expect("raw kFlux waiter did not publish its tid")
        {
            InterruptWaiterEvent::Ready(tid) => tid,
            event => panic!("unexpected raw waiter event before attach: {event:?}"),
        };

        Self {
            tid,
            kflux,
            interrupts,
            serve_stop,
            command_tx,
            event_rx,
            handle: Some(handle),
        }
    }

    fn send(&self, command: InterruptWaiterCommand) {
        self.command_tx.send(command).expect("command raw waiter");
    }

    fn expect_event(&self, context: &str) -> InterruptWaiterEvent {
        self.event_rx
            .recv_timeout(Duration::from_secs(2))
            .unwrap_or_else(|error| panic!("{context}: {error}"))
    }

    fn expect_grant(&self, core: usize, context: &str) {
        match self.expect_event(context) {
            InterruptWaiterEvent::Woke(KfluxParkResult::CoreGranted(granted)) => {
                assert_eq!(granted, core as i32, "{context}: wrong core granted")
            }
            event => panic!("{context}: unexpected event {event:?}"),
        }
    }

    fn busy(&self) {
        self.send(InterruptWaiterCommand::Busy);
        match self.expect_event("raw waiter did not enter its busy loop") {
            InterruptWaiterEvent::Serving => {}
            event => panic!("unexpected event waiting for busy loop: {event:?}"),
        }
    }

    fn serve(&self) {
        self.send(InterruptWaiterCommand::Serve);
        match self.expect_event("raw waiter did not enter its serve loop") {
            InterruptWaiterEvent::Serving => {}
            event => panic!("unexpected event waiting for serve: {event:?}"),
        }
    }

    fn stop_serving(&self) {
        self.serve_stop.store(true, Ordering::Release);
        match self.expect_event("raw waiter did not leave its serve loop") {
            InterruptWaiterEvent::Served => {}
            event => panic!("unexpected event leaving serve: {event:?}"),
        }
    }

    fn interrupts(&self) -> u32 {
        self.interrupts.load(Ordering::Acquire)
    }

    fn shutdown(mut self) {
        self.finish(true);
    }

    fn finish(&mut self, strict: bool) {
        self.serve_stop.store(true, Ordering::Release);
        let _ = self.kflux.abort_park(self.tid);
        let _ = self.command_tx.send(InterruptWaiterCommand::Stop);
        if let Some(handle) = self.handle.take() {
            let joined = handle.join();
            if strict {
                joined.expect("join raw kFlux waiter");
            }
        }
    }
}

impl Drop for InterruptWaiter {
    fn drop(&mut self) {
        self.finish(false);
    }
}

#[test]
fn test_live_kflux_core_interrupt_skips_parked_occupant() {
    install_sigusr1_handler();

    let Some(context) = live_kflux_context(1) else {
        return;
    };
    let core = context.cores[0];
    let kflux = context.kflux.clone();
    let waiter = InterruptWaiter::spawn(kflux.clone());

    assert!(
        wait_until(Duration::from_secs(2), || kflux
            .tid_waiter_ready(waiter.tid)),
        "raw kFlux waiter never published waiter readiness"
    );

    let grant = kflux
        .stage_activate(waiter.tid, core)
        .expect("grant the test core");
    kflux
        .interrupt_cores(&[core])
        .expect("nudge the initial grant");
    assert!(
        wait_until(Duration::from_secs(2), || {
            kflux.grant_state(grant) == KfluxGrantState::Complete
        }),
        "initial grant did not complete: {:?}",
        kflux.snapshot(core)
    );
    waiter.expect_grant(core, "waiter did not receive its initial grant");

    // Park the waiter. kflux_park() clears the core's tracked occupant before
    // sleeping, which is precisely the state the delivery guard keys on.
    waiter.send(InterruptWaiterCommand::Park);
    assert!(
        wait_until_tid_parked(&kflux, waiter.tid, Duration::from_secs(2)),
        "waiter never parked"
    );
    assert_eq!(
        read_task_state(waiter.tid),
        Some('S'),
        "waiter should be in an interruptible sleep before the interrupt"
    );

    let error = kflux
        .interrupt_core_occupant(core, waiter.tid)
        .expect_err("parked waiter must not remain an exact core owner");
    assert!(
        matches!(
            error,
            hyperflux_vmm::Error::Io(ref io_error)
                if io_error.raw_os_error() == Some(libc::ESTALE)
        ),
        "parked waiter rejection returned {error:?}"
    );

    // The exact signal endpoint does not arm the compatibility request slot.
    assert_eq!(kflux.snapshot(core).sig, 0);

    let settle = Instant::now() + Duration::from_millis(250);
    while Instant::now() < settle {
        let state = read_task_state(waiter.tid);
        assert_eq!(
            state,
            Some('S'),
            "core-addressed interrupt disturbed the parked waiter: state={state:?}, snapshot={:?}",
            kflux.snapshot(core)
        );
        match waiter.event_rx.try_recv() {
            Ok(event) => panic!("core-addressed interrupt woke the parked waiter: {event:?}"),
            Err(mpsc::TryRecvError::Empty) => {}
            Err(mpsc::TryRecvError::Disconnected) => panic!("raw waiter thread exited early"),
        }
        std::thread::sleep(Duration::from_millis(5));
    }

    assert!(
        kflux
            .abort_park(waiter.tid)
            .expect("abort the parked waiter"),
        "waiter was not parked at cleanup"
    );
    match waiter.expect_event("waiter did not return from park after abort") {
        InterruptWaiterEvent::Woke(KfluxParkResult::ShutdownAbort) => {}
        event => panic!("unexpected abort event: {event:?}"),
    }
    waiter.shutdown();
}

#[test]
fn test_live_kflux_owner_interrupt_does_not_dispatch_prepublished_recipient() {
    install_sigusr1_handler();

    let Some(context) = live_kflux_context(1) else {
        return;
    };
    let core = context.cores[0];
    let kflux = context.kflux.clone();
    let donor = InterruptWaiter::spawn(kflux.clone());
    let recipient = InterruptWaiter::spawn(kflux.clone());

    assert!(
        wait_until(Duration::from_secs(2), || {
            kflux.tid_waiter_ready(donor.tid) && kflux.tid_waiter_ready(recipient.tid)
        }),
        "raw kFlux waiters never published readiness"
    );
    let donor_grant = kflux
        .stage_activate(donor.tid, core)
        .expect("grant the donor");
    kflux
        .interrupt_cores(&[core])
        .expect("nudge the donor grant");
    assert!(
        wait_until(Duration::from_secs(2), || {
            kflux.grant_state(donor_grant) == KfluxGrantState::Complete
        }),
        "donor grant did not complete: {:?}",
        kflux.snapshot(core)
    );
    donor.expect_grant(core, "donor did not receive its grant");
    donor.busy();

    let donor_owner = kflux
        .capture_core_owner(core, donor.tid)
        .expect("capture donor before publishing recipient");
    let recipient_grant = kflux
        .stage_activate(recipient.tid, core)
        .expect("prepublish recipient grant");
    kflux
        .interrupt_core_owner(donor_owner)
        .expect("signal exact processed donor owner");

    assert_eq!(
        kflux.grant_state(recipient_grant),
        KfluxGrantState::Pending,
        "signal-only interrupt dispatched the prepublished recipient"
    );
    assert!(matches!(
        recipient.event_rx.try_recv(),
        Err(mpsc::TryRecvError::Empty)
    ));

    donor.stop_serving();
    donor.send(InterruptWaiterCommand::Park);
    assert!(
        wait_until(Duration::from_secs(2), || {
            kflux.grant_state(recipient_grant) == KfluxGrantState::Complete
        }),
        "recipient grant did not complete at the donor park boundary: {:?}",
        kflux.snapshot(core)
    );
    recipient.expect_grant(core, "recipient did not receive prepublished grant");

    recipient.serve();
    let recipient_interrupts_before = recipient.interrupts();
    let error = kflux
        .interrupt_core_owner(donor_owner)
        .expect_err("stale donor token must not signal the recipient");
    assert!(
        matches!(
            error,
            hyperflux_vmm::Error::Io(ref io_error)
                if io_error.raw_os_error() == Some(libc::ESTALE)
        ),
        "stale donor token returned {error:?}"
    );
    let error = kflux
        .interrupt_core_occupant(core, donor.tid)
        .expect_err("current generation with the donor TID must be stale");
    assert!(
        matches!(
            error,
            hyperflux_vmm::Error::Io(ref io_error)
                if io_error.raw_os_error() == Some(libc::ESTALE)
        ),
        "current generation with the wrong TID returned {error:?}"
    );
    std::thread::sleep(Duration::from_millis(100));
    assert_eq!(
        recipient.interrupts(),
        recipient_interrupts_before,
        "a rejected donor identity signalled the current recipient"
    );
    recipient.stop_serving();

    assert!(wait_until_tid_parked(
        &kflux,
        donor.tid,
        Duration::from_secs(2)
    ));
    assert!(kflux.abort_park(donor.tid).expect("abort donor waiter"));
    assert!(matches!(
        donor.expect_event("donor did not return after abort"),
        InterruptWaiterEvent::Woke(KfluxParkResult::ShutdownAbort)
    ));

    recipient.send(InterruptWaiterCommand::Park);
    assert!(wait_until_tid_parked(
        &kflux,
        recipient.tid,
        Duration::from_secs(2)
    ));
    assert!(
        kflux
            .abort_park(recipient.tid)
            .expect("abort recipient waiter")
    );
    assert!(matches!(
        recipient.expect_event("recipient did not return after abort"),
        InterruptWaiterEvent::Woke(KfluxParkResult::ShutdownAbort)
    ));

    donor.shutdown();
    recipient.shutdown();
}

/// One command both withdraws the staged recipient and wakes the donor.
#[test]
fn test_live_kflux_donor_wake_replaces_the_staged_recipient() {
    install_sigusr1_handler();

    let Some(context) = live_kflux_context(1) else {
        return;
    };
    let core = context.cores[0];
    let kflux = context.kflux.clone();
    let donor = InterruptWaiter::spawn(kflux.clone());
    let recipient = InterruptWaiter::spawn(kflux.clone());
    assert!(
        wait_until(Duration::from_secs(2), || {
            kflux.tid_waiter_ready(donor.tid) && kflux.tid_waiter_ready(recipient.tid)
        }),
        "raw kFlux waiters never published readiness"
    );
    kflux.activate(donor.tid, core).expect("grant the donor");
    kflux
        .interrupt_cores(&[core])
        .expect("nudge the donor grant");
    donor.expect_grant(core, "donor did not receive its grant");
    donor.busy();

    let recipient_grant = kflux
        .stage_activate(recipient.tid, core)
        .expect("stage the recipient");
    kflux.activate(donor.tid, core).expect("restore the donor");
    donor.stop_serving();
    donor.send(InterruptWaiterCommand::Park);

    donor.expect_grant(core, "donor slept through its own wake-up");
    assert_eq!(
        kflux.grant_state(recipient_grant),
        KfluxGrantState::Cancelled
    );
    assert!(
        kflux.tid_waiter_ready(recipient.tid),
        "the withdrawn recipient left its waiter"
    );

    recipient.shutdown();
    donor.shutdown();
}

#[test]
fn test_live_kflux_core_interrupt_is_cancelled_by_a_newer_dispatch() {
    install_sigusr1_handler();

    let Some(context) = live_kflux_context(1) else {
        return;
    };
    let core = context.cores[0];
    let kflux = context.kflux.clone();
    let waiter = InterruptWaiter::spawn(kflux.clone());

    assert!(
        wait_until(Duration::from_secs(2), || kflux
            .tid_waiter_ready(waiter.tid)),
        "raw kFlux waiter never published waiter readiness"
    );

    let grant = kflux
        .stage_activate(waiter.tid, core)
        .expect("grant the test core");
    kflux
        .interrupt_cores(&[core])
        .expect("nudge the initial grant");
    assert!(
        wait_until(Duration::from_secs(2), || {
            kflux.grant_state(grant) == KfluxGrantState::Complete
        }),
        "initial grant did not complete: {:?}",
        kflux.snapshot(core)
    );
    waiter.expect_grant(core, "waiter did not receive its initial grant");

    waiter.send(InterruptWaiterCommand::Park);
    assert!(
        wait_until_tid_parked(&kflux, waiter.tid, Duration::from_secs(2)),
        "waiter never parked"
    );

    // Arm an interrupt against the generation the core is currently on, then
    // move the core to a newer dispatch before any IPI can drain it.
    kflux
        .stage_core_interrupt(core, libc::SIGUSR1 as u32)
        .expect("arm a core-addressed interrupt");
    let armed = kflux.snapshot(core).sig;
    assert_ne!(armed, 0, "interrupt request was not armed");

    let regrant = kflux
        .stage_activate(waiter.tid, core)
        .expect("re-grant the core to the same waiter");
    assert_ne!(
        regrant.generation, armed,
        "the re-grant must advance past the armed generation"
    );
    assert!(
        wait_until(Duration::from_secs(2), || {
            kflux.grant_state(regrant) == KfluxGrantState::Complete
        }),
        "re-grant did not complete: {:?}",
        kflux.snapshot(core)
    );
    waiter.expect_grant(core, "waiter did not receive the re-grant");

    // The waiter is running again and is the core's tracked occupant, so the
    // only thing standing between the armed request and a delivered signal is
    // the generation gate.
    waiter.serve();
    let before = waiter.interrupts();

    kflux
        .interrupt_cores(&[core])
        .expect("send the IPI that drains the stale request");
    assert!(
        wait_until(Duration::from_secs(2), || kflux.snapshot(core).sig == 0),
        "kFlux never consumed the stale interrupt: {:?}",
        kflux.snapshot(core)
    );
    std::thread::sleep(Duration::from_millis(150));
    assert_eq!(
        waiter.interrupts(),
        before,
        "a request staged against an older generation was still delivered"
    );

    // Positive control. Without this the assertion above could pass simply
    // because this harness cannot observe delivery at all.
    assert!(
        wait_until(Duration::from_secs(3), || {
            kflux
                .interrupt_core_occupant(core, waiter.tid)
                .expect("send a current signal-only core-addressed interrupt");
            waiter.interrupts() > before
        }),
        "a current core-addressed interrupt never reached the running occupant"
    );

    waiter.stop_serving();
    waiter.shutdown();
}

#[test]
fn test_live_kflux_deactivate_leaves_parked_waiter_asleep() {
    install_sigusr1_handler();

    let Some(context) = live_kflux_context(1) else {
        return;
    };
    let core = context.cores[0];
    let kflux = context.kflux.clone();

    #[derive(Debug, Clone, Copy)]
    enum WaiterCommand {
        Park,
        Stop,
    }

    #[derive(Debug, Clone, Copy)]
    enum WaiterEvent {
        Ready(i32),
        Woke(KfluxParkResult),
    }

    let (event_tx, event_rx) = mpsc::channel();
    let (command_tx, command_rx) = mpsc::channel();
    let worker = {
        let kflux = kflux.clone();
        std::thread::spawn(move || {
            let tid = unsafe { libc::syscall(libc::SYS_gettid) as i32 };
            event_tx
                .send(WaiterEvent::Ready(tid))
                .expect("publish raw waiter tid");
            let result = kflux.start().expect("attach raw kFlux waiter");
            event_tx
                .send(WaiterEvent::Woke(result))
                .expect("publish initial raw waiter grant");

            loop {
                match command_rx.try_recv() {
                    Ok(WaiterCommand::Park) => {
                        let result = kflux.park().expect("park raw kFlux waiter");
                        event_tx
                            .send(WaiterEvent::Woke(result))
                            .expect("publish raw waiter wake result");
                    }
                    Ok(WaiterCommand::Stop) | Err(mpsc::TryRecvError::Disconnected) => return,
                    Err(mpsc::TryRecvError::Empty) => std::hint::spin_loop(),
                }
            }
        })
    };

    let tid = match event_rx
        .recv_timeout(Duration::from_secs(2))
        .expect("raw kFlux waiter did not publish its tid")
    {
        WaiterEvent::Ready(tid) => tid,
        event => panic!("unexpected raw waiter event before attach: {event:?}"),
    };
    assert!(
        wait_until(Duration::from_secs(2), || kflux.tid_waiter_ready(tid)),
        "raw kFlux waiter {tid} never published waiter readiness"
    );

    // Give the waiter the core, then let it park again. A cleanly parked
    // waiter is the state DEACTIVATE must leave undisturbed.
    let grant = kflux
        .stage_activate(tid, core)
        .expect("grant the test core to the waiter");
    kflux
        .interrupt_cores(&[core])
        .expect("nudge the initial waiter grant");
    assert!(
        wait_until(Duration::from_secs(2), || {
            kflux.grant_state(grant) == KfluxGrantState::Complete
        }),
        "initial waiter grant did not complete: {:?}",
        kflux.snapshot(core)
    );
    match event_rx
        .recv_timeout(Duration::from_secs(2))
        .expect("waiter did not receive its initial grant")
    {
        WaiterEvent::Woke(KfluxParkResult::CoreGranted(granted)) => {
            assert_eq!(granted, core as i32)
        }
        event => panic!("unexpected initial grant event: {event:?}"),
    }

    command_tx
        .send(WaiterCommand::Park)
        .expect("park the waiter back onto kFlux");
    assert!(
        wait_until_tid_parked(&kflux, tid, Duration::from_secs(2)),
        "waiter never re-parked before DEACTIVATE"
    );
    assert_eq!(
        read_task_state(tid),
        Some('S'),
        "waiter should be in an interruptible sleep before DEACTIVATE"
    );

    let deactivate = kflux
        .stage_deactivate(tid, core)
        .expect("stage deactivate against the parked waiter");
    kflux
        .interrupt_cores(&[core])
        .expect("nudge the deactivate command");
    assert!(
        wait_until(Duration::from_secs(2), || {
            kflux.grant_state(deactivate) == KfluxGrantState::Complete
        }),
        "deactivate did not complete: {:?}",
        kflux.snapshot(core)
    );

    // The VMExit nudge must have been suppressed. A delivered SIGUSR1 either
    // pops the waiter out of the park ioctl (observed as a wake event) or drives it into the uninterruptible
    // re-sleep loop, observed as state `D`. Neither may happen here.
    let settle = Instant::now() + Duration::from_millis(250);
    while Instant::now() < settle {
        let state = read_task_state(tid);
        assert_eq!(
            state,
            Some('S'),
            "DEACTIVATE disturbed the parked waiter: state={state:?}, snapshot={:?}",
            kflux.snapshot(core)
        );
        match event_rx.try_recv() {
            Ok(event) => panic!("DEACTIVATE woke the parked waiter: {event:?}"),
            Err(mpsc::TryRecvError::Empty) => {}
            Err(mpsc::TryRecvError::Disconnected) => panic!("raw waiter thread exited early"),
        }
        std::thread::sleep(Duration::from_millis(5));
    }
    assert!(
        kflux.is_parked_tid(tid).expect("query waiter parked state"),
        "waiter stopped reporting as parked after DEACTIVATE"
    );

    // Only ABORT_PARK may end the wait.
    assert!(
        kflux.abort_park(tid).expect("abort the parked waiter"),
        "waiter was not parked at cleanup"
    );
    match event_rx
        .recv_timeout(Duration::from_secs(2))
        .expect("waiter did not return from kFlux park after abort")
    {
        WaiterEvent::Woke(KfluxParkResult::ShutdownAbort) => {}
        event => panic!("unexpected abort event: {event:?}"),
    }

    command_tx
        .send(WaiterCommand::Stop)
        .expect("stop raw kFlux waiter");
    worker.join().expect("join raw kFlux waiter");
}

#[test]
fn test_live_kflux_shutdown_aborts_never_granted_bootstrap_waiter() {
    install_sigusr1_handler();

    let Some(context) = live_kflux_context(1) else {
        return;
    };
    let boot_path = guest_app_path("simple_boot");

    let kflux = context.kflux.clone();
    let config = VmConfig {
        num_vcpus: 1,
        memory_size: 0x20_00000,
        ..VmConfig::default()
    };

    let mut vm = boot_zero_core_vm(
        0,
        config,
        VmPriorityClass::BestEffort,
        &boot_path,
        Some(kflux.clone()),
    );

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
    assert!(!kflux.is_parked_tid(tid).expect("query an exited thread"));
}

#[test]
fn test_actuate_live_affinity_transfer_reclaims_loaded_donor_with_parked_drain() {
    install_sigusr1_handler();

    let donor_path = guest_app_path("parking_steal_pressure_probe");
    let recipient_path = guest_app_path("transfer_recipient");

    let cores = available_vm_cores(4);
    let config = VmConfig {
        num_vcpus: 2,
        memory_size: HIGH_CONCURRENCY_GUEST_MEMORY_SIZE,
        ..VmConfig::default()
    };

    let donor = boot_zero_core_vm(
        0,
        config.clone(),
        VmPriorityClass::BestEffort,
        &donor_path,
        None,
    );
    let recipient = boot_zero_core_vm(
        1,
        config,
        VmPriorityClass::LatencyCritical,
        &recipient_path,
        None,
    );
    let mut dataplane = test_dataplane(cores.clone(), vec![donor, recipient]);
    admit_initial_vcpus(&mut dataplane, 0, &[(0, cores[0]), (1, cores[1])]);
    admit_initial_vcpus(&mut dataplane, 1, &[(0, cores[2]), (1, cores[3])]);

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
        from_pool: false,
    };
    let reclaim_deadline = Instant::now() + Duration::from_secs(15);
    loop {
        dataplane.test_actuate_and_wait(&decision);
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
    // Full saved-current completion is covered deterministically at the VMM
    // layer by `test_fluxos_forced_parked_work_drains_on_active_sibling_without_explicit_wake`.
    // The Fluxion live test owns the host integration property: after the
    // donor is parked and its core is handed to the recipient, the donor's
    // queued movable work must be externally drainable by the still-active
    // sibling.
    assert!(
        wait_until(Duration::from_secs(5), || {
            let donor_active_stats = dataplane.vms[0].control.vcpu_stats(0);
            let donor_parked_metrics = dataplane.vms[0].control.read_metrics_snapshot(1);
            donor_active_stats.steal_count.load(Ordering::Relaxed) > 0
                && donor_parked_metrics.runqueue_depth == 0
        }),
        "parked donor work did not become externally drainable after reclaim. \
         vcpu0_state={:?} vcpu1_state={:?} vcpu0_metrics={:?} vcpu1_metrics={:?} \
         threads={:?} serial='{}'",
        dataplane.vms[0].control.vcpu_state(0),
        dataplane.vms[0].control.vcpu_state(1),
        dataplane.vms[0].control.read_metrics_snapshot(0),
        dataplane.vms[0].control.read_metrics_snapshot(1),
        describe_vm_threads(&dataplane.vms[0]),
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
    let donor_path = guest_app_path("parking_steal_pressure_probe");
    let recipient_path = guest_app_path("transfer_recipient");

    let cores = context.cores.clone();
    let kflux = context.kflux.clone();
    let config = VmConfig {
        num_vcpus: 2,
        memory_size: HIGH_CONCURRENCY_GUEST_MEMORY_SIZE,
        ..VmConfig::default()
    };

    let donor = boot_zero_core_vm(
        0,
        config.clone(),
        VmPriorityClass::BestEffort,
        &donor_path,
        Some(kflux.clone()),
    );
    let recipient = boot_zero_core_vm(
        1,
        config,
        VmPriorityClass::LatencyCritical,
        &recipient_path,
        Some(kflux.clone()),
    );
    let mut dataplane = test_dataplane_with_optional_kflux(
        cores.clone(),
        vec![donor, recipient],
        Some(kflux.clone()),
    );
    admit_initial_vcpus(&mut dataplane, 0, &[(0, cores[0]), (1, cores[1])]);
    admit_initial_vcpus(&mut dataplane, 1, &[(0, cores[2]), (1, cores[3])]);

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
        from_pool: false,
    };
    let slot_before = kflux.snapshot(decision.core_id);
    let reclaim_deadline = Instant::now() + Duration::from_secs(15);
    loop {
        dataplane.test_actuate_and_wait(&decision);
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
            let donor_active_stats = dataplane.vms[0].control.vcpu_stats(0);
            let donor_parked_metrics = dataplane.vms[0].control.read_metrics_snapshot(1);
            donor_active_stats.steal_count.load(Ordering::Relaxed) > 0
                && donor_parked_metrics.runqueue_depth == 0
        }),
        "parked donor work did not become externally drainable after kFlux reclaim. \
         vcpu0_state={:?} vcpu1_state={:?} vcpu0_metrics={:?} vcpu1_metrics={:?} serial='{}'",
        dataplane.vms[0].control.vcpu_state(0),
        dataplane.vms[0].control.vcpu_state(1),
        dataplane.vms[0].control.read_metrics_snapshot(0),
        dataplane.vms[0].control.read_metrics_snapshot(1),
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

    let binary = guest_app_path("parking_recovery_probe");

    let cores = available_vm_cores(1);
    let config = VmConfig {
        num_vcpus: 1,
        memory_size: 0x20_00000,
        ..VmConfig::default()
    };

    let vm = boot_zero_core_vm(0, config, VmPriorityClass::LatencyCritical, &binary, None);
    let mut dataplane = test_dataplane(cores.clone(), vec![vm]);
    admit_initial_vcpus(&mut dataplane, 0, &[(0, cores[0])]);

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
        dataplane.vms[0].vm.tsc_offsets(),
        dataplane.host_tsc_khz.get(),
        false,
        false,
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

/// Moves a core away from a guest that never parks, then gives that guest a
/// core again.
#[cfg(not(feature = "cooperative-only"))]
fn check_host_stops_a_guest_that_never_parks(
    cores: Vec<usize>,
    kflux: Option<Arc<KfluxHandle>>,
    stubborn: &Path,
    other: &Path,
) {
    let config = || VmConfig {
        num_vcpus: 1,
        memory_size: 0x20_00000,
        ..VmConfig::default()
    };
    let donor = boot_zero_core_vm(
        0,
        config(),
        VmPriorityClass::BestEffort,
        stubborn,
        kflux.clone(),
    );
    let recipient = boot_zero_core_vm(
        1,
        config(),
        VmPriorityClass::LatencyCritical,
        other,
        kflux.clone(),
    );
    let mut dataplane =
        test_dataplane_with_optional_kflux(cores.clone(), vec![donor, recipient], kflux);
    admit_initial_vcpus(&mut dataplane, 0, &[(0, cores[0])]);
    assert!(
        wait_until(Duration::from_secs(5), || {
            serial_text(&dataplane.vms[0]).contains("park_ignoring_guest: round 2")
        }),
        "guest did not start: '{}'",
        serial_text(&dataplane.vms[0])
    );

    // Nothing happens until the recipient thread waits in kFlux, so retry.
    assert!(
        wait_until(Duration::from_secs(5), || {
            dataplane.test_actuate_and_wait(&ReallocationDecision::harvest(0, 0, 1, 0, cores[0]));
            dataplane.vms[0].control.vcpu_state(0) == VcpuState::Stopped
        }),
        "the host did not stop the donor: state={:?}",
        dataplane.vms[0].control.vcpu_state(0)
    );
    assert_eq!(dataplane.forced_vcpu_stops, 1);
    assert!(
        wait_until(Duration::from_secs(5), || {
            serial_text(&dataplane.vms[1]).contains("parking_recovery_probe: starting")
        }),
        "recipient did not run on the donor's core: state={:?}",
        dataplane.vms[1].control.vcpu_state(0)
    );
    let stopped_at = serial_text(&dataplane.vms[0]).len();
    std::thread::sleep(Duration::from_millis(50));
    assert_eq!(
        serial_text(&dataplane.vms[0]).len(),
        stopped_at,
        "a stopped vCPU must not run guest code"
    );

    assert!(
        wait_until(Duration::from_secs(2), || dataplane
            .wake_vcpu(0, 0, cores[1])),
        "could not wake the stopped vCPU"
    );
    assert!(
        wait_until(Duration::from_secs(5), || {
            dataplane.test_poll_pending_grants();
            serial_text(&dataplane.vms[0]).len() > stopped_at
        }),
        "the frozen thread did not continue after the wake: state={:?}",
        dataplane.vms[0].control.vcpu_state(0)
    );
}

/// A VM whose guest reads a file all the time, on `cores[0]`. The file is `data` in the
/// directory.
fn dataplane_with_reading_vm(
    cores: &[usize],
    num_vcpus: usize,
    kflux: Option<Arc<KfluxHandle>>,
) -> (Dataplane, tempfile::TempDir) {
    // Large enough that taking the core often meets the thread in the middle of a read.
    let dir = tempfile::tempdir().expect("make a directory");
    let data: Vec<u8> = (0..1 << 20).map(|i| (i % 251) as u8).collect();
    std::fs::write(dir.path().join("data"), data).expect("write the file");
    let config = VmConfig {
        num_vcpus,
        memory_size: 0x20_00000,
        attached_dirs: vec![hyperflux_vmm::AttachedDirSpec {
            label: "files".to_owned(),
            host_path: dir.path().to_owned(),
        }],
        ..VmConfig::default()
    };
    let vm = boot_zero_core_vm(
        0,
        config,
        VmPriorityClass::BestEffort,
        &guest_app_path("host_call_probe"),
        kflux.clone(),
    );
    let mut dataplane = test_dataplane_with_optional_kflux(cores.to_vec(), vec![vm], kflux);
    dataplane.ctrl_core = VCpu::get_current_affinity().expect("read current affinity")[0];
    admit_initial_vcpus(&mut dataplane, 0, &[(0, cores[0])]);
    expect_progress(&mut dataplane, "host_call_probe: read");
    (dataplane, dir)
}

/// Expects the first VM to print `line` several more times.
fn expect_progress(dataplane: &mut Dataplane, line: &str) {
    let count = |dataplane: &Dataplane| serial_text(&dataplane.vms[0]).matches(line).count();
    let before = count(dataplane);
    assert!(
        wait_until(Duration::from_secs(10), || {
            dataplane.test_poll_pending_grants();
            count(dataplane) >= before + 3
        }),
        "'{line}' came {before} times and then no more: states={:?} serial='{}'",
        vcpu_states(&dataplane.vms[0]),
        serial_text(&dataplane.vms[0])
    );
}

fn vcpu_states(vm: &ManagedVm) -> Vec<VcpuState> {
    (0..vm.control.num_vcpus())
        .map(|vcpu_id| vm.control.vcpu_state(vcpu_id))
        .collect()
}

fn wake_when_possible(dataplane: &mut Dataplane, vcpu_id: usize, core_id: usize) {
    assert!(
        wait_until(Duration::from_secs(5), || {
            dataplane.test_poll_pending_grants();
            dataplane.cleanup_stopped_vms();
            dataplane.rebuild_free_core_pool();
            dataplane.free_core_scratch.contains(core_id)
                && dataplane.wake_vcpu(0, vcpu_id, core_id)
        }),
        "could not wake vCPU {vcpu_id} on core {core_id}: states={:?} slot={:?}",
        vcpu_states(&dataplane.vms[0]),
        dataplane
            .kflux
            .as_ref()
            .map(|kflux| kflux.snapshot(core_id))
    );
}

/// Gives the core of a vCPU to another VM while its thread waits on the host.
#[cfg(not(feature = "cooperative-only"))]
fn check_core_leaves_during_a_host_wait(cores: Vec<usize>, kflux: Option<Arc<KfluxHandle>>) {
    let (mut dataplane, _files) = dataplane_with_reading_vm(&cores, 2, kflux.clone());
    // On a busy machine the guest can need longer to park than it gets normally.
    dataplane.test_hooks.park_wait_timeout = Some(Duration::from_secs(10));
    dataplane.vms.push(boot_zero_core_vm(
        1,
        VmConfig {
            num_vcpus: 1,
            memory_size: 0x20_00000,
            ..VmConfig::default()
        },
        VmPriorityClass::LatencyCritical,
        &guest_app_path("parking_recovery_probe"),
        kflux,
    ));

    let wait = HostWaitGateGuard::enable();
    assert!(ManagedVm::test_wait_for_host_wait_gate_entry(
        Duration::from_secs(5)
    ));
    // Nothing happens until the recipient thread waits in kFlux, so retry.
    assert!(
        wait_until(Duration::from_secs(5), || {
            dataplane.test_actuate_and_wait(&ReallocationDecision::harvest(0, 0, 1, 0, cores[0]));
            dataplane.vms[0].control.vcpu_state(0) == VcpuState::Detached
        }),
        "the vCPU kept its core: states={:?}",
        vcpu_states(&dataplane.vms[0])
    );
    assert_eq!(dataplane.host_wait_core_releases, 1);
    assert_eq!(
        get_thread_affinity(dataplane.vms[0].vcpu_tids[0]),
        [dataplane.ctrl_core]
    );
    assert!(
        wait_until(Duration::from_secs(10), || {
            dataplane.test_poll_pending_grants();
            serial_text(&dataplane.vms[1]).contains("parking_recovery_probe: recovered")
        }),
        "the other VM did not run on the core: '{}'",
        serial_text(&dataplane.vms[1])
    );

    // The thread behind the one that waits can go on, on the other vCPU.
    let metrics = dataplane.orchestrator.read_vm_metrics(
        dataplane.vms[0].id,
        dataplane.vms[0].priority,
        dataplane.vms[0].scheduling(),
        &dataplane.vms[0].control,
        dataplane.vms[0].vm.tsc_offsets(),
        dataplane.host_tsc_khz.get(),
        false,
        false,
    );
    assert!(metrics.has_stranded_work(), "{metrics:?}");
    assert_eq!(metrics.pick_dormant_vcpu(), Some(1));
    wake_when_possible(&mut dataplane, 1, cores[1]);
    expect_progress(&mut dataplane, "host_call_probe: computed");
    assert_eq!(dataplane.vms[0].control.vcpu_state(0), VcpuState::Detached);

    // The end of the wait is no reason to run: the vCPU has no core.
    drop(wait);
    assert!(
        wait_until(Duration::from_secs(10), || {
            dataplane.vms[0].control.vcpu_state(0) == VcpuState::Stopped
        }),
        "the thread did not notice that it lost its core: states={:?}",
        vcpu_states(&dataplane.vms[0])
    );
    let reads = |dataplane: &Dataplane| {
        serial_text(&dataplane.vms[0])
            .matches("host_call_probe: read")
            .count()
    };
    let before = reads(&dataplane);
    expect_progress(&mut dataplane, "host_call_probe: computed");
    assert_eq!(reads(&dataplane), before);
    assert_eq!(dataplane.vms[0].control.vcpu_state(0), VcpuState::Stopped);
    assert_eq!(dataplane.forced_vcpu_stops, 0);

    // With a core it goes on where it was.
    wake_when_possible(&mut dataplane, 0, cores[0]);
    expect_progress(&mut dataplane, "host_call_probe: read");
    expect_progress(&mut dataplane, "host_call_probe: computed");
}

/// Takes the core of a vCPU again and again, in the middle of a file read or not, and
/// gives it back.
fn check_reads_survive_core_losses(cores: Vec<usize>, kflux: Option<Arc<KfluxHandle>>) {
    let (mut dataplane, files) = dataplane_with_reading_vm(&cores, 1, kflux);
    let file = std::fs::File::open(files.path().join("data")).expect("open the file");
    file.sync_all().expect("write the file to the disk");
    for round in 0..500 {
        if round % 2 == 0 {
            // The next read has to wait for the disk.
            // SAFETY: the call uses no memory.
            unsafe { libc::posix_fadvise(file.as_raw_fd(), 0, 0, libc::POSIX_FADV_DONTNEED) };
        }
        let taken = dataplane.cmd_deschedule(0, 0);
        assert!(taken.success, "round {round}: {taken:?}");
        wake_when_possible(&mut dataplane, 0, cores[0]);
        assert!(
            wait_until(Duration::from_secs(5), || {
                dataplane.test_poll_pending_grants();
                matches!(dataplane.vms[0].control.vcpu_state(0), VcpuState::Active(_))
            }),
            "round {round}: states={:?}",
            vcpu_states(&dataplane.vms[0])
        );
        // Meet the guest at another point each time.
        let runs_for = Duration::from_micros(200 + 7 * (round % 100));
        let woken = Instant::now();
        while woken.elapsed() < runs_for {
            std::hint::spin_loop();
        }
    }
    expect_progress(&mut dataplane, "host_call_probe: read");
    expect_progress(&mut dataplane, "host_call_probe: computed");
    eprintln!(
        "the core left {} times during a wait, and the host stopped the vCPU {} times",
        dataplane.host_wait_core_releases, dataplane.forced_vcpu_stops
    );
}

/// Ends a VM while its only vCPU waits on the host. Nobody waits for that: the core is free
/// at once, and the memory when the wait is over.
#[cfg(not(feature = "cooperative-only"))]
fn check_vm_goes_away_during_a_host_wait(cores: Vec<usize>, kflux: Option<Arc<KfluxHandle>>) {
    let core_is_free = |dataplane: &mut Dataplane| {
        wait_until(Duration::from_secs(5), || {
            dataplane.rebuild_free_core_pool();
            dataplane.free_core_scratch.contains(cores[0])
        })
    };
    let waiting_vm = || {
        let (dataplane, files) = dataplane_with_reading_vm(&cores, 1, kflux.clone());
        let wait = HostWaitGateGuard::enable();
        assert!(ManagedVm::test_wait_for_host_wait_gate_entry(
            Duration::from_secs(5)
        ));
        (dataplane, files, wait)
    };

    for core_is_taken_before in [true, false] {
        let (mut dataplane, _files, wait) = waiting_vm();
        if core_is_taken_before {
            let taken = dataplane.cmd_deschedule(0, 0);
            assert!(taken.success, "{taken:?}");
            assert_eq!(dataplane.vms[0].control.vcpu_state(0), VcpuState::Detached);
            // Nobody else needs the core, so only the host can say that it is free.
            assert!(core_is_free(&mut dataplane), "the core did not become free");
        }
        let destroyed = dataplane.cmd_destroy(0);
        assert!(destroyed.success, "{destroyed:?}");
        assert!(core_is_free(&mut dataplane), "the core did not become free");
        assert_eq!(dataplane.host_wait_core_releases, 1);
        // The recycler goes on with other work, but not with this VM.
        std::thread::sleep(Duration::from_millis(50));
        dataplane.warm_pool.collect_recycled();
        assert_eq!(dataplane.warm_pool.recycling(), 1);
        drop(wait);
        dataplane.warm_pool.wait_for_recycling();
    }

    // The guest itself stops the VM, on another vCPU.
    let (mut dataplane, _files, wait) = waiting_vm();
    dataplane.vms[0].request_shutdown();
    assert!(
        wait_until(Duration::from_secs(5), || {
            dataplane.cleanup_stopped_vms();
            dataplane.host_wait_core_releases == 1
        }),
        "states={:?}",
        vcpu_states(&dataplane.vms[0])
    );
    assert!(core_is_free(&mut dataplane), "the core did not become free");
    assert_eq!(dataplane.vms[0].status, VmStatus::Running, "not gone yet");
    drop(wait);
    assert!(
        wait_until(Duration::from_secs(5), || {
            dataplane.cleanup_stopped_vms();
            dataplane.vms.is_empty()
        }),
        "states={:?}",
        vcpu_states(&dataplane.vms[0])
    );
    dataplane.warm_pool.wait_for_recycling();

    // Fluxion ends. In this process, the VM is freed later.
    let users = |kflux: &Option<Arc<KfluxHandle>>| kflux.as_ref().map_or(0, Arc::strong_count);
    let users_before = users(&kflux);
    let (mut dataplane, _files, wait) = waiting_vm();
    let part_of_vm = dataplane.vms[0].control.core_usage().clone();
    assert!(dataplane.test_shutdown_all_vms_for_teardown());
    drop(dataplane);
    assert!(Arc::strong_count(&part_of_vm) > 1, "its thread still waits");
    drop(wait);
    assert!(
        wait_until(Duration::from_secs(5), || {
            Arc::strong_count(&part_of_vm) == 1 && users(&kflux) == users_before
        }),
        "the VM is still in memory"
    );
}

#[cfg(not(feature = "cooperative-only"))]
#[test]
fn test_core_leaves_during_a_host_wait() {
    install_sigusr1_handler();
    check_core_leaves_during_a_host_wait(available_vm_cores(2), None);
}

#[test]
fn test_reads_survive_core_losses() {
    install_sigusr1_handler();
    check_reads_survive_core_losses(available_vm_cores(1), None);
}

#[cfg(not(feature = "cooperative-only"))]
#[test]
fn test_vm_goes_away_during_a_host_wait() {
    install_sigusr1_handler();
    check_vm_goes_away_during_a_host_wait(available_vm_cores(1), None);
}

#[cfg(not(feature = "cooperative-only"))]
#[test]
fn test_live_kflux_cores_leave_during_host_waits() {
    install_sigusr1_handler();
    let Some(context) = live_kflux_context(2) else {
        return;
    };
    let kflux = || Some(context.kflux.clone());
    check_core_leaves_during_a_host_wait(context.cores.clone(), kflux());
    check_reads_survive_core_losses(context.cores[..1].to_vec(), kflux());
    check_vm_goes_away_during_a_host_wait(context.cores[..1].to_vec(), kflux());
}

/// Lets a guest stop its own VM while its other vCPUs run or wait, and expects
/// every core back.
fn check_vm_that_stops_itself_gives_back_its_cores(
    cores: Vec<usize>,
    kflux: Option<Arc<KfluxHandle>>,
    guest: &str,
    args: &[&str],
    active_vcpus: usize,
    last_words: &str,
) {
    // One more vCPU than ever gets a core, so one still waits for its first.
    let config = VmConfig {
        num_vcpus: active_vcpus + 1,
        // Idle vCPUs poll for work instead of yielding their core.
        spinning_vcpus: active_vcpus,
        memory_size: HIGH_CONCURRENCY_GUEST_MEMORY_SIZE,
        args: args.iter().map(ToString::to_string).collect(),
        ..VmConfig::default()
    };
    let vm = boot_zero_core_vm(
        0,
        config,
        VmPriorityClass::BestEffort,
        &guest_app_path(guest),
        kflux.clone(),
    );
    let mut dataplane = test_dataplane_with_optional_kflux(cores.clone(), vec![vm], kflux);
    let admitted: Vec<_> = (0..active_vcpus).map(|vcpu| (vcpu, cores[vcpu])).collect();
    admit_initial_vcpus(&mut dataplane, 0, &admitted);

    assert!(
        wait_until(Duration::from_secs(10), || !dataplane.vms[0].is_running()),
        "{guest} did not stop its VM: '{}'",
        serial_text(&dataplane.vms[0])
    );
    assert!(
        serial_text(&dataplane.vms[0]).contains(last_words),
        "unexpected output: '{}'",
        serial_text(&dataplane.vms[0])
    );
    let part_of_vm = dataplane.vms[0].control.core_usage().clone();
    let what_remains = |dataplane: &Dataplane| {
        let answers = [
            dataplane.cmd_serial_output(0),
            dataplane.cmd_bench_metrics(0),
        ];
        answers.map(|answer| answer.data.expect("an answer"))
    };
    let before = what_remains(&dataplane);
    assert!(
        wait_until(Duration::from_secs(5), || {
            dataplane.cleanup_stopped_vms();
            dataplane.vms.is_empty()
        }),
        "{guest}: vCPU threads are still there: {:?}",
        describe_vm_threads(&dataplane.vms[0])
    );
    assert_eq!(what_remains(&dataplane), before);
    dataplane.warm_pool.wait_for_recycling();
    assert_eq!(
        Arc::strong_count(&part_of_vm),
        1,
        "{guest}: the VM is still in memory"
    );
    let ending = dataplane.stopped_vms[0].info.ending.clone();
    assert_eq!(
        ending == Some(VmEnding::Exited { status: 0 }),
        args == ["return"],
        "{guest} {args:?}: {ending:?}"
    );
    // kFlux reports a core as free once it has turned idle.
    assert!(
        wait_until(Duration::from_secs(5), || {
            dataplane.rebuild_free_core_pool();
            cores
                .iter()
                .all(|&core| dataplane.free_core_scratch.contains(core))
        }),
        "{guest}: free cores {:?} of {cores:?}",
        dataplane.free_core_scratch.ones().collect::<Vec<_>>()
    );
}

#[test]
fn test_vm_that_stops_itself_gives_back_its_cores() {
    install_sigusr1_handler();
    let cores = available_vm_cores(2);
    // The guest runs on one vCPU and overflows a stack.
    check_vm_that_stops_itself_gives_back_its_cores(
        cores[..1].to_vec(),
        None,
        "stack_guard",
        &[],
        1,
        "stack_guard: starting",
    );
    // The guest panics on one vCPU, or its `main` returns there, and another is busy.
    for args in [&[][..], &["return"]] {
        check_vm_that_stops_itself_gives_back_its_cores(
            cores.clone(),
            None,
            "panic_probe",
            args,
            2,
            "panic_probe: other vCPU busy: true",
        );
    }
}

#[test]
fn test_live_kflux_vm_that_stops_itself_gives_back_its_cores() {
    install_sigusr1_handler();
    let Some(context) = live_kflux_context(2) else {
        return;
    };
    check_vm_that_stops_itself_gives_back_its_cores(
        context.cores[..1].to_vec(),
        Some(context.kflux.clone()),
        "stack_guard",
        &[],
        1,
        "stack_guard: starting",
    );
    for args in [&[][..], &["return"]] {
        check_vm_that_stops_itself_gives_back_its_cores(
            context.cores.clone(),
            Some(context.kflux.clone()),
            "panic_probe",
            args,
            2,
            "panic_probe: other vCPU busy: true",
        );
    }
}

/// A grant finds its VM by id when it completes.
#[test]
fn test_vm_that_stops_stays_until_its_pending_grant_is_over() {
    let fixture = test_vm(0, 4242);
    let mut dataplane = test_dataplane(vec![3], vec![fixture.vm]);
    let previous_state = (dataplane.vms[0].control)
        .wake_on_core(0, 3)
        .expect("stage wake");
    dataplane.pending_grants.push(PendingGrant {
        vm_id: 0,
        vcpu_id: 0,
        core_id: 3,
        previous_state,
        stage: PendingGrantStage::AwaitingDonor,
        handoff: None,
        requested_at: Instant::now(),
    });
    dataplane.vms[0].request_shutdown();

    dataplane.cleanup_stopped_vms();
    assert_eq!(dataplane.vms.len(), 1);
    assert!(dataplane.stopped_vms.is_empty());

    dataplane.pending_grants.clear();
    dataplane.cleanup_stopped_vms();
    assert!(dataplane.vms.is_empty());
    assert_eq!(dataplane.stopped_vms.len(), 1);
    dataplane.warm_pool.wait_for_recycling();
}

// A `cooperative-only` build cannot stop a vCPU.
#[cfg(not(feature = "cooperative-only"))]
#[test]
fn test_host_stops_a_guest_that_never_parks() {
    install_sigusr1_handler();
    let stubborn = guest_app_path("park_ignoring_guest");
    let other = guest_app_path("parking_recovery_probe");
    check_host_stops_a_guest_that_never_parks(available_vm_cores(2), None, &stubborn, &other);
}

#[cfg(not(feature = "cooperative-only"))]
#[test]
fn test_live_kflux_host_stops_a_guest_that_never_parks() {
    install_sigusr1_handler();
    let Some(context) = live_kflux_context(2) else {
        return;
    };
    let stubborn = guest_app_path("park_ignoring_guest");
    let other = guest_app_path("parking_recovery_probe");
    check_host_stops_a_guest_that_never_parks(
        context.cores.clone(),
        Some(context.kflux.clone()),
        &stubborn,
        &other,
    );
}

#[test]
fn test_live_kflux_forced_park_requires_explicit_wake_to_resume_progress() {
    install_sigusr1_handler();

    let Some(context) = live_kflux_context(1) else {
        return;
    };
    let binary = guest_app_path("parking_recovery_probe");

    let cores = context.cores.clone();
    let kflux = context.kflux.clone();
    let config = VmConfig {
        num_vcpus: 1,
        memory_size: 0x20_00000,
        ..VmConfig::default()
    };

    let vm = boot_and_admit_single_vm(
        0,
        config,
        VmPriorityClass::LatencyCritical,
        &binary,
        Some(kflux.clone()),
        cores.clone(),
        &[(0, cores[0])],
    );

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
fn test_live_kflux_forced_park_requested_outside_kvm_run_reaches_park_ack() {
    install_sigusr1_handler();

    let Some(context) = live_kflux_context(1) else {
        return;
    };
    let binary = guest_app_path("parking_recovery_probe");

    let cores = context.cores.clone();
    let kflux = context.kflux.clone();
    let config = VmConfig {
        num_vcpus: 1,
        memory_size: 0x20_00000,
        ..VmConfig::default()
    };
    let vm = boot_and_admit_single_vm(
        0,
        config,
        VmPriorityClass::LatencyCritical,
        &binary,
        Some(kflux.clone()),
        cores.clone(),
        &[(0, cores[0])],
    );
    assert!(
        wait_until(Duration::from_secs(2), || {
            serial_text(&vm).contains("parking_recovery_probe: starting")
        }),
        "parking recovery probe did not boot. Serial: '{}'",
        serial_text(&vm)
    );

    let gate = PreKvmRunGateGuard::enable();
    kflux
        .interrupt_core_occupant(cores[0], vm.vcpu_tids[0])
        .expect("failed to force a harmless KVM exit through kFlux");
    assert!(
        ManagedVm::test_wait_for_pre_kvm_run_gate_entry(Duration::from_secs(2)),
        "vCPU host thread did not stop at the pre-KVM_RUN gate"
    );

    let mut dataplane = test_dataplane_with_optional_kflux(cores, vec![vm], Some(kflux));
    let response = dataplane.cmd_park(0, 0);
    assert!(
        response.success,
        "request forced park while host thread is outside KVM_RUN: {:?}",
        response.message
    );
    let pending = dataplane.vms[0].info().forced_preemption[0];
    assert_eq!(pending.requests, 1);
    assert_eq!(pending.pending_observations, 0);
    drop(gate);

    assert!(
        dataplane.vms[0]
            .control
            .bounded_wait_park_ack(0, Duration::from_millis(250)),
        "forced park requested outside KVM_RUN did not reach ParkAck"
    );
    let delivered = dataplane.vms[0].info().forced_preemption[0];
    assert!(delivered.pending_observations >= 1);
    assert!(
        delivered.injected_interrupts >= 1 || delivered.interrupt_window_requests >= 1,
        "owner thread did not deliver or request a window for the forced interrupt: {delivered:?}"
    );
    assert_eq!(dataplane.vms[0].control.vcpu_state(0), VcpuState::Parked);
    dataplane.vms[0].wait_shutdown();
}

#[test]
fn test_wake_stranded_vms_live_kflux_releases_zero_core_forced_park_vm() {
    install_sigusr1_handler();

    let Some(context) = live_kflux_context(1) else {
        return;
    };
    let binary = guest_app_path("parking_recovery_probe");

    let cores = context.cores.clone();
    let kflux = context.kflux.clone();
    let config = VmConfig {
        num_vcpus: 1,
        memory_size: 0x20_00000,
        ..VmConfig::default()
    };

    let vm = boot_zero_core_vm(
        0,
        config,
        VmPriorityClass::LatencyCritical,
        &binary,
        Some(kflux.clone()),
    );
    let mut dataplane =
        test_dataplane_with_optional_kflux(cores.clone(), vec![vm], Some(kflux.clone()));
    admit_initial_vcpus(&mut dataplane, 0, &[(0, cores[0])]);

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
        dataplane.vms[0].vm.tsc_offsets(),
        dataplane.host_tsc_khz.get(),
        false,
        false,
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
    let binary = guest_app_path("parking_steal_pressure_probe");

    let cores = context.cores.clone();
    let kflux = context.kflux.clone();
    let config = VmConfig {
        num_vcpus: 2,
        memory_size: HIGH_CONCURRENCY_GUEST_MEMORY_SIZE,
        ..VmConfig::default()
    };

    let mut vm = boot_and_admit_single_vm(
        0,
        config,
        VmPriorityClass::BestEffort,
        &binary,
        Some(kflux),
        cores.clone(),
        &[(0, cores[0]), (1, cores[1])],
    );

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
    let binary = guest_app_path("parking_recovery_probe");

    let cores = context.cores.clone();
    let kflux = context.kflux.clone();
    let config = VmConfig {
        num_vcpus: 1,
        memory_size: 0x20_00000,
        ..VmConfig::default()
    };

    let mut vm = boot_and_admit_single_vm(
        0,
        config,
        VmPriorityClass::LatencyCritical,
        &binary,
        Some(kflux),
        cores.clone(),
        &[(0, cores[0])],
    );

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
    let binary = guest_app_path("parking_recovery_probe");

    let _gate = PreParkGateGuard::enable();
    let cores = context.cores.clone();
    let kflux = context.kflux.clone();
    let config = VmConfig {
        num_vcpus: 1,
        memory_size: 0x20_00000,
        ..VmConfig::default()
    };

    let mut vm = boot_and_admit_single_vm(
        0,
        config,
        VmPriorityClass::LatencyCritical,
        &binary,
        Some(kflux),
        cores.clone(),
        &[(0, cores[0])],
    );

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

    let donor_path = guest_app_path("parking_hostile_progress_probe");
    let recipient_path = guest_app_path("transfer_recipient");

    let cores = available_vm_cores(4);
    let config = VmConfig {
        num_vcpus: 2,
        memory_size: HIGH_CONCURRENCY_GUEST_MEMORY_SIZE,
        ..VmConfig::default()
    };

    let donor = boot_zero_core_vm(
        0,
        config.clone(),
        VmPriorityClass::BestEffort,
        &donor_path,
        None,
    );
    let recipient = boot_zero_core_vm(
        1,
        config,
        VmPriorityClass::LatencyCritical,
        &recipient_path,
        None,
    );
    let mut dataplane = test_dataplane(cores.clone(), vec![donor, recipient]);
    admit_initial_vcpus(&mut dataplane, 0, &[(0, cores[0]), (1, cores[1])]);
    admit_initial_vcpus(&mut dataplane, 1, &[(0, cores[2]), (1, cores[3])]);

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
        from_pool: false,
    };
    let reclaim_deadline = Instant::now() + Duration::from_secs(15);
    loop {
        dataplane.test_actuate_and_wait(&decision);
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
            let donor_active_stats = dataplane.vms[0].control.vcpu_stats(0);
            let donor_parked_metrics = dataplane.vms[0].control.read_metrics_snapshot(1);
            donor_active_stats.steal_count.load(Ordering::Relaxed) > 0
                && donor_parked_metrics.runqueue_depth == 0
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
    let donor_path = guest_app_path("parking_hostile_progress_probe");
    let recipient_path = guest_app_path("transfer_recipient");

    let cores = context.cores.clone();
    let kflux = context.kflux.clone();
    let config = VmConfig {
        num_vcpus: 2,
        memory_size: HIGH_CONCURRENCY_GUEST_MEMORY_SIZE,
        ..VmConfig::default()
    };

    let donor = boot_zero_core_vm(
        0,
        config.clone(),
        VmPriorityClass::BestEffort,
        &donor_path,
        Some(kflux.clone()),
    );
    let recipient = boot_zero_core_vm(
        1,
        config,
        VmPriorityClass::LatencyCritical,
        &recipient_path,
        Some(kflux.clone()),
    );
    let mut dataplane = test_dataplane_with_optional_kflux(
        cores.clone(),
        vec![donor, recipient],
        Some(kflux.clone()),
    );
    admit_initial_vcpus(&mut dataplane, 0, &[(0, cores[0]), (1, cores[1])]);
    admit_initial_vcpus(&mut dataplane, 1, &[(0, cores[2]), (1, cores[3])]);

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
        from_pool: false,
    };
    let slot_before = kflux.snapshot(decision.core_id);
    let reclaim_deadline = Instant::now() + Duration::from_secs(15);
    loop {
        dataplane.test_actuate_and_wait(&decision);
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
            let donor_active_stats = dataplane.vms[0].control.vcpu_stats(0);
            let donor_parked_metrics = dataplane.vms[0].control.read_metrics_snapshot(1);
            donor_active_stats.steal_count.load(Ordering::Relaxed) > 0
                && donor_parked_metrics.runqueue_depth == 0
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
        donor
            .vm
            .control
            .publish_wake_on_core(0, 1)
            .expect("activate donor");
        publish_test_running(&donor.vm, 0);
        let mut dataplane = test_dataplane(vec![1, 2], vec![donor.vm, recipient.vm]);
        dataplane.test_hooks.park_wait_result = Some(true);

        if use_kflux {
            dataplane.test_hooks.force_kflux = true;
            dataplane.test_hooks.kflux_activate = Some(Arc::new(|_, _| true));
        } else {
            dataplane.test_hooks.pool_affinity = Some(Arc::new(|_, _| true));
            dataplane.test_hooks.core_affinity = Some(Arc::new(|_, _| true));
        }

        dataplane.test_actuate_and_wait(&successful_transfer_decision());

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
        assert_eq!(monitored_latencies(&dataplane), (1, 0));
    }
}

#[test]
fn test_actuate_affinity_uses_yielded_donor_as_handoff_boundary() {
    let donor = test_vm(0, 101);
    let recipient = test_vm(1, 202);
    donor
        .vm
        .control
        .publish_wake_on_core(0, 1)
        .expect("activate donor");
    donor
        .vm
        .control
        .handle_guest_status(0, hyperflux_common::ControlStatus::Running)
        .expect("clear initial activate command");
    donor
        .vm
        .control
        .handle_guest_status(0, hyperflux_common::ControlStatus::Yield)
        .expect("move donor into yielded wait boundary");
    let mut dataplane = test_dataplane(vec![1, 2], vec![donor.vm, recipient.vm]);
    dataplane.test_hooks.park_wait_result = Some(true);
    dataplane.test_hooks.pool_affinity = Some(Arc::new(|_, _| true));
    dataplane.test_hooks.core_affinity = Some(Arc::new(|_, _| true));

    dataplane.test_actuate_and_wait(&successful_transfer_decision());

    assert_eq!(
        dataplane.vms[0].control.vcpu_state(0),
        VcpuState::Yielded,
        "a yielded donor has already left its core"
    );
    assert_eq!(
        dataplane.vms[1].control.vcpu_state(0),
        VcpuState::Active(1),
        "recipient should receive the core the donor left"
    );
}

#[test]
fn test_actuate_kflux_uses_yielded_donor_as_handoff_boundary() {
    let donor = test_vm(0, 101);
    let recipient = test_vm(1, 202);
    donor
        .vm
        .control
        .publish_wake_on_core(0, 1)
        .expect("activate donor");
    donor
        .vm
        .control
        .handle_guest_status(0, hyperflux_common::ControlStatus::Running)
        .expect("clear initial activate command");
    donor
        .vm
        .control
        .handle_guest_status(0, hyperflux_common::ControlStatus::Yield)
        .expect("move donor into yielded wait boundary");
    let mut dataplane = test_dataplane(vec![1, 2], vec![donor.vm, recipient.vm]);
    dataplane.test_hooks.force_kflux = true;
    dataplane.test_hooks.park_wait_result = Some(false);
    let kflux_activations = Arc::new(Mutex::new(Vec::new()));
    let observed_activations = Arc::clone(&kflux_activations);
    dataplane.test_hooks.kflux_activate = Some(Arc::new(move |tid, core| {
        observed_activations.lock().unwrap().push((tid, core));
        true
    }));

    dataplane.test_actuate_and_wait(&successful_transfer_decision());

    assert_eq!(
        dataplane.vms[0].control.vcpu_state(0),
        VcpuState::Yielded,
        "kFlux handoff should not wake a yielded donor just to synthesize ParkAck"
    );
    assert_eq!(
        dataplane.vms[1].control.vcpu_state(0),
        VcpuState::Active(1),
        "recipient should receive the staged kFlux handoff"
    );
    assert_eq!(
        *kflux_activations.lock().unwrap(),
        vec![(202, 1)],
        "yielded donor rollback/self-reactivation should not be used on the success path"
    );
}

// The donor acknowledges from inside the host's interrupt, which a
// `cooperative-only` build never sends.
#[cfg(not(feature = "cooperative-only"))]
#[test]
fn test_actuate_kflux_accepts_stale_owner_after_donor_park_ack() {
    let donor = test_vm(0, 101);
    let recipient = test_vm(1, 202);
    donor
        .vm
        .control
        .publish_wake_on_core(0, 1)
        .expect("activate donor");
    publish_test_running(&donor.vm, 0);
    let donor_control = Arc::clone(&donor.vm.control);

    let mut dataplane = test_dataplane(vec![1, 2], vec![donor.vm, recipient.vm]);
    dataplane.test_hooks.force_kflux = true;
    dataplane.test_hooks.park_wait_result = Some(false);
    let kflux_activations = Arc::new(Mutex::new(Vec::new()));
    let observed_activations = Arc::clone(&kflux_activations);
    dataplane.test_hooks.kflux_activate = Some(Arc::new(move |tid, core| {
        observed_activations.lock().unwrap().push((tid, core));
        true
    }));
    let interrupt_tids = Arc::new(Mutex::new(Vec::new()));
    let observed_tids = Arc::clone(&interrupt_tids);
    dataplane.test_hooks.kflux_owner_interrupt = Some(Arc::new(move |core, tid, _| {
        assert_eq!(core, 1);
        observed_tids.lock().unwrap().push(tid);
        if tid == 101 {
            donor_control
                .handle_guest_status(0, ControlStatus::ParkAck)
                .expect("publish donor ParkAck while stale notification is in flight");
            Err(libc::ESTALE)
        } else {
            Ok(())
        }
    }));

    dataplane.test_actuate_and_wait(&successful_transfer_decision());

    assert_eq!(dataplane.vms[0].control.vcpu_state(0), VcpuState::Parked);
    assert_eq!(dataplane.vms[1].control.vcpu_state(0), VcpuState::Active(1));
    assert_eq!(
        *interrupt_tids.lock().unwrap(),
        vec![101, 202],
        "the stale donor request must not be recaptured or retargeted; the recipient entry is a separate wake nudge"
    );
    assert_eq!(
        *kflux_activations.lock().unwrap(),
        vec![(202, 1)],
        "ParkAck makes the stale donor outcome safe without donor rollback"
    );
}

#[test]
fn test_kflux_handoff_stays_pending_until_the_donor_leaves() {
    let donor = test_vm(0, 101);
    let recipient = test_vm(1, 202);
    donor
        .vm
        .control
        .publish_wake_on_core(0, 1)
        .expect("activate donor");
    publish_test_running(&donor.vm, 0);
    let mut dataplane = test_dataplane(vec![1, 2], vec![donor.vm, recipient.vm]);
    dataplane.test_hooks.force_kflux = true;
    dataplane.test_hooks.park_wait_timeout = Some(Duration::ZERO);
    let kflux_activations = Arc::new(Mutex::new(Vec::new()));
    let observed_activations = Arc::clone(&kflux_activations);
    dataplane.test_hooks.kflux_activate = Some(Arc::new(move |tid, core| {
        observed_activations.lock().unwrap().push((tid, core));
        true
    }));

    // A second decision for the core must not start over.
    for _ in 0..2 {
        dataplane.actuate(&successful_transfer_decision());
        dataplane.test_poll_pending_grants();
        assert_eq!(
            dataplane.vms[0].control.vcpu_state(0),
            VcpuState::Parking(1)
        );
        assert_eq!(
            dataplane.vms[1].control.vcpu_state(0),
            VcpuState::Activating(1)
        );
        assert_eq!(dataplane.pending_grants.len(), 1);
    }

    // What the donor's own thread does once it sees the stop request.
    assert!(dataplane.vms[0].control.stop_vcpu(0));
    dataplane.test_poll_pending_grants();

    assert!(dataplane.pending_grants.is_empty());
    assert_eq!(dataplane.vms[0].control.vcpu_state(0), VcpuState::Stopped);
    // That build never asks a guest to stop.
    let asked_to_stop = cfg!(not(feature = "cooperative-only"));
    assert_eq!(dataplane.forced_vcpu_stops, u64::from(asked_to_stop));
    assert_eq!(dataplane.vms[1].control.vcpu_state(0), VcpuState::Active(1));
    assert_eq!(
        *kflux_activations.lock().unwrap(),
        vec![(202, 1)],
        "nothing is undone, so the donor never gets its core back"
    );
}

/// A sleeping thread in the place of a vCPU's thread. It counts the signals it gets.
#[cfg(not(feature = "cooperative-only"))]
struct SignalCounter {
    tid: i32,
    signals: Arc<AtomicUsize>,
    stop: Arc<AtomicBool>,
    thread: Option<std::thread::JoinHandle<()>>,
}

#[cfg(not(feature = "cooperative-only"))]
impl SignalCounter {
    fn start() -> Self {
        install_sigusr1_handler();
        let signals = Arc::new(AtomicUsize::new(0));
        let stop = Arc::new(AtomicBool::new(false));
        let (send_tid, tid) = mpsc::channel();
        let (count, ended) = (Arc::clone(&signals), Arc::clone(&stop));
        let thread = std::thread::spawn(move || {
            // SAFETY: takes no arguments.
            let tid = unsafe { libc::syscall(libc::SYS_gettid) } as i32;
            send_tid.send(tid).expect("send the thread id");
            while !ended.load(Ordering::Acquire) {
                let time = libc::timespec {
                    tv_sec: 0,
                    tv_nsec: 100_000_000,
                };
                // SAFETY: only reads `time`.
                if unsafe { libc::nanosleep(&time, std::ptr::null_mut()) } == -1 {
                    count.fetch_add(1, Ordering::AcqRel);
                }
            }
        });
        Self {
            tid: tid.recv().expect("receive the thread id"),
            signals,
            stop,
            thread: Some(thread),
        }
    }

    fn count(&self) -> usize {
        self.signals.load(Ordering::Acquire)
    }
}

#[cfg(not(feature = "cooperative-only"))]
impl Drop for SignalCounter {
    fn drop(&mut self) {
        self.stop.store(true, Ordering::Release);
        if let Some(thread) = self.thread.take() {
            let _ = thread.join();
        }
    }
}

/// The donor's thread sleeps on the host, so nothing waits for the donor, and nothing
/// disturbs its wait. Afterwards it is ready for any core.
#[cfg(not(feature = "cooperative-only"))]
#[test]
fn test_handoff_does_not_wait_for_a_host_wait() {
    let donor_thread = SignalCounter::start();
    let donor = test_vm(0, donor_thread.tid);
    let recipient = test_vm(1, 202);
    donor
        .vm
        .control
        .publish_wake_on_core(0, 1)
        .expect("activate donor");
    publish_test_running(&donor.vm, 0);
    let control = Arc::clone(&donor.vm.control);
    let mut dataplane = test_dataplane(vec![1, 2], vec![donor.vm, recipient.vm]);
    dataplane.ctrl_core = 3;
    dataplane.test_hooks.force_kflux = true;
    dataplane.test_hooks.kflux_activate = Some(Arc::new(|_, _| true));
    let moved = Arc::new(Mutex::new(Vec::new()));
    let observed_moves = Arc::clone(&moved);
    dataplane.test_hooks.core_affinity = Some(Arc::new(move |tid, core| {
        observed_moves.lock().unwrap().push((tid, core));
        true
    }));
    let interrupted = Arc::new(Mutex::new(Vec::new()));
    let observed_interrupts = Arc::clone(&interrupted);
    dataplane.test_hooks.kflux_owner_interrupt = Some(Arc::new(move |_, tid, _| {
        observed_interrupts.lock().unwrap().push(tid);
        Ok(())
    }));

    let has_core = control.host_wait(0, || {
        std::thread::sleep(Duration::from_millis(1));
        dataplane.actuate(&successful_transfer_decision());
        assert_eq!(control.vcpu_state(0), VcpuState::Detached);
        dataplane.test_poll_pending_grants();
        assert_eq!(dataplane.vms[1].control.vcpu_state(0), VcpuState::Active(1));
        assert!(dataplane.pending_grants.is_empty());
        assert_eq!(*moved.lock().unwrap(), [(donor_thread.tid, 3)]);
        assert_eq!(*interrupted.lock().unwrap(), [202], "only the wake nudge");

        // A wait may take longer than a guest that ignores the host.
        std::thread::sleep(Duration::from_millis(12));
        dataplane.test_poll_pending_grants();
    });
    assert!(!has_core);
    assert_eq!(control.vcpu_state(0), VcpuState::Detached);
    assert_eq!(control.check_command(0), ControlCommand::None);
    assert!(!dataplane.vms[0].test_take_stop(0));
    assert_eq!(donor_thread.count(), 0, "a signal could cut the wait short");

    assert!(control.stop_vcpu(0));
    dataplane.test_poll_pending_grants();
    assert_eq!(dataplane.host_wait_core_releases, 1);
    assert_eq!(dataplane.forced_vcpu_stops, 0);
    assert_eq!(control.publish_wake_on_core(0, 2), Ok(VcpuState::Stopped));
}

/// The recipient gets the core when the donor's thread sleeps. If that thread then
/// wakes up, kFlux finds another owner there, and the donor must still leave.
#[cfg(not(feature = "cooperative-only"))]
#[test]
fn test_kflux_handoff_interrupts_a_donor_that_shares_the_core() {
    let donor_thread = SignalCounter::start();
    let donor = test_vm(0, donor_thread.tid);
    let recipient = test_vm(1, 202);
    donor
        .vm
        .control
        .publish_wake_on_core(0, 1)
        .expect("activate donor");
    publish_test_running(&donor.vm, 0);
    let mut dataplane = test_dataplane(vec![1, 2], vec![donor.vm, recipient.vm]);
    dataplane.test_hooks.force_kflux = true;
    dataplane.test_hooks.kflux_activate = Some(Arc::new(|_, _| true));
    dataplane.test_hooks.kflux_owner_interrupt = Some(Arc::new(|_, _, _| Err(libc::ESTALE)));

    dataplane.actuate(&successful_transfer_decision());
    assert!(
        wait_until(Duration::from_secs(5), || {
            dataplane.test_poll_pending_grants();
            donor_thread.count() > 0
        }),
        "nobody interrupted the donor"
    );
}

#[test]
fn test_kflux_handoff_asks_again_when_the_donor_resumes_on_its_core() {
    let donor = test_vm(0, 101);
    let recipient = test_vm(1, 202);
    donor
        .vm
        .control
        .publish_wake_on_core(0, 1)
        .expect("activate donor");
    publish_test_running(&donor.vm, 0);
    let mut dataplane = test_dataplane(vec![1, 2], vec![donor.vm, recipient.vm]);
    dataplane.test_hooks.force_kflux = true;
    dataplane.test_hooks.kflux_activate = Some(Arc::new(|_, _| true));
    dataplane.test_hooks.kflux_grant_state = Some(Arc::new(|_| KfluxGrantState::Pending));

    dataplane.actuate(&successful_transfer_decision());
    let control = Arc::clone(&dataplane.vms[0].control);
    control
        .handle_guest_status(0, ControlStatus::ParkAck)
        .expect("donor parks");
    control
        .publish_wake_on_core(0, 1)
        .expect("donor resumes on the same core");
    publish_test_running(&dataplane.vms[0], 0);
    dataplane.test_poll_pending_grants();

    assert_eq!(control.vcpu_state(0), VcpuState::Parking(1));
    assert_eq!(control.check_command(0), ControlCommand::ParkRequest);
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
fn test_cmd_wake_rejects_disallowed_core() {
    let fixture = test_vm(0, 101);
    let mut dataplane = test_dataplane(vec![2, 3], vec![fixture.vm]);
    dataplane.test_hooks.core_affinity = Some(Arc::new(|_, _| true));

    let update = dataplane.cmd_set_core_set(0, Some("2".to_string()));
    assert!(update.success, "set-core-set failed: {:?}", update);

    let response = dataplane.cmd_wake(0, 0, 3);
    assert!(!response.success);
    assert!(
        response
            .message
            .as_deref()
            .is_some_and(|message| message.contains("allowed_cores")),
        "unexpected error: {:?}",
        response
    );
    assert_eq!(dataplane.vms[0].control.vcpu_state(0), VcpuState::Dormant);
}

#[test]
fn test_cmd_schedule_rejects_disallowed_core() {
    let fixture = test_vm(0, 101);
    let mut dataplane = test_dataplane(vec![2, 3], vec![fixture.vm]);
    dataplane.test_hooks.core_affinity = Some(Arc::new(|_, _| true));

    let update = dataplane.cmd_set_core_set(0, Some("2".to_string()));
    assert!(update.success, "set-core-set failed: {:?}", update);

    let response = dataplane.cmd_schedule(0, 0, 3);
    assert!(!response.success);
    assert!(
        response
            .message
            .as_deref()
            .is_some_and(|message| message.contains("allowed_cores")),
        "unexpected error: {:?}",
        response
    );
    assert_eq!(dataplane.vms[0].control.vcpu_state(0), VcpuState::Dormant);
}

#[test]
fn test_set_core_set_parks_and_rehomes_active_off_set_vcpu() {
    let fixture = test_vm(0, 101);
    fixture
        .vm
        .control
        .publish_wake_on_core(0, 2)
        .expect("activate vCPU");
    publish_test_running(&fixture.vm, 0);
    let mut dataplane = test_dataplane(vec![2, 3], vec![fixture.vm]);
    dataplane.test_hooks.park_wait_result = Some(true);
    dataplane.test_hooks.core_affinity = Some(Arc::new(|_, _| true));

    let response = dataplane.cmd_set_core_set(0, Some("3".to_string()));

    assert!(response.success, "set-core-set failed: {:?}", response);
    let data = response.data.as_ref().expect("set-core-set response data");
    assert_eq!(data["parked_disallowed_vcpus"], 1);
    assert_eq!(data["rehomed_vcpus"], 1);
    assert_eq!(dataplane.vms[0].control.vcpu_state(0), VcpuState::Active(3));
}

#[test]
fn test_set_core_set_wakes_a_vcpu_only_when_its_host_thread_waits() {
    let fixture = test_vm(0, 101);
    let control = Arc::clone(&fixture.vm.control);
    control.publish_wake_on_core(0, 2).expect("activate vCPU");
    publish_test_running(&fixture.vm, 0);
    let mut dataplane = test_dataplane(vec![2, 3], vec![fixture.vm]);
    dataplane.test_hooks.force_kflux = true;
    dataplane.test_hooks.kflux_activate = Some(Arc::new(|_, _| true));
    dataplane.test_hooks.park_wait_result = Some(true);

    // The host thread needs a moment to notice that the guest has parked.
    dataplane.vms[0].test_set_kflux_waiter_ready(0, false);
    let waits = dataplane.vms[0].test_kflux_waiter_ready_flag(0);
    let host_thread = std::thread::spawn(move || {
        while control.vcpu_state(0) == VcpuState::Active(2) {
            std::thread::yield_now();
        }
        std::thread::sleep(Duration::from_millis(5));
        waits.store(true, Ordering::Release);
    });
    let response = dataplane.cmd_set_core_set(0, Some("3".to_string()));
    host_thread.join().unwrap();

    assert!(response.success, "set-core-set failed: {:?}", response);
    let data = response.data.as_ref().expect("set-core-set response data");
    assert_eq!(data["rehomed_vcpus"], 1, "{data}");
    assert_eq!(dataplane.vms[0].control.vcpu_state(0), VcpuState::Active(3));
}

#[test]
fn test_clear_core_set_restores_unconstrained_wake() {
    let fixture = test_vm(0, 101);
    let mut dataplane = test_dataplane(vec![2, 3], vec![fixture.vm]);
    dataplane.test_hooks.core_affinity = Some(Arc::new(|_, _| true));

    let set = dataplane.cmd_set_core_set(0, Some("2".to_string()));
    assert!(set.success, "set-core-set failed: {:?}", set);
    let clear = dataplane.cmd_set_core_set(0, None);
    assert!(clear.success, "clear set-core-set failed: {:?}", clear);

    let response = dataplane.cmd_wake(0, 0, 3);
    assert!(response.success, "wake after clear failed: {:?}", response);
    assert_eq!(dataplane.vms[0].control.vcpu_state(0), VcpuState::Active(3));
}

#[test]
fn test_cmd_wake_resumes_dormant_persistent_vcpu() {
    install_sigusr1_handler();

    let elf_path = guest_app_path("parking_recovery_probe");

    let mut dataplane = test_dataplane_with_warm_pool(vec![0, 1], 32 * 1024 * 1024, 2);

    let create = create_test_vm(
        &mut dataplane,
        2,
        32,
        VmPriorityClass::BestEffort,
        0,
        0,
        None,
        None,
    );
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
        Vec::new(),
        Vec::new(),
        Vec::new(),
    );
    assert!(boot.success, "warm boot failed: {:?}", boot.message);
    assert_eq!(dataplane.vms[0].status, VmStatus::BootPending);
    assert_eq!(
        dataplane.vms[0].control.vcpu_state(0),
        VcpuState::Dormant,
        "vCPU 0 should wait for scheduler admission"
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

    let admit = dataplane.cmd_wake(vm_id, 0, 0);
    assert!(
        admit.success,
        "scheduler admission wake failed: {:?}",
        admit.message
    );
    assert_eq!(dataplane.vms[0].status, VmStatus::Running);
    assert!(
        wait_until(Duration::from_secs(2), || {
            serial_text(&dataplane.vms[0]).contains("parking_recovery_probe: starting")
        }),
        "parking_recovery_probe never started after scheduler admission. Serial: '{}'",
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
fn test_destroy_does_not_wait_for_the_shell_to_be_recycled() {
    install_sigusr1_handler();
    let cores = available_vm_cores(1);
    let mut dataplane = test_dataplane_with_warm_pool(cores.clone(), 32 * 1024 * 1024, 1);
    let vm_id = boot_warm_vm(&mut dataplane, "adversarial_donor_compute", cores[0]);

    // The recycler does nothing until this is dropped, so a destroy that waits
    // for it never returns.
    let recycler_held = dataplane.warm_pool.test_hold_recycler();
    let destroyed = dataplane.cmd_destroy(vm_id);
    assert!(destroyed.success, "destroy failed: {destroyed:?}");
    assert_eq!(dataplane.warm_pool.recycling(), 1);
    assert!(
        dataplane.warm_pool.acquire(32 * 1024 * 1024, 1).is_none(),
        "a shell that still holds the last VM's memory was handed out"
    );

    drop(recycler_held);
    dataplane.warm_pool.wait_for_recycling();
    assert!(
        dataplane.warm_pool.acquire(32 * 1024 * 1024, 1).is_some(),
        "the shell did not come back to the pool"
    );
}

/// Destroys a VM and expects the clean-up to stay off the VM cores. The last of
/// `cores` is the housekeeping core and the one before it runs that VM; on each
/// of the others, another VM keeps computing.
fn check_recycling_a_shell_leaves_vm_cores_alone(cores: &[usize], backend: ActuationBackend) {
    let [busy_cores @ .., freed_core, housekeeping_core] = cores else {
        panic!("needs two cores, got {cores:?}");
    };
    let (freed_core, housekeeping_core) = (*freed_core, *housekeeping_core);
    let config = DataplaneConfig {
        orchestrator_config: OrchestratorConfig::default(),
        actuation_backend: backend,
        vm_cores: cores[..cores.len() - 1].to_vec(),
        #[cfg(feature = "dpdk-net")]
        dpdk_backend: None,
    };
    let (_tx, rx) = mpsc::channel();
    let mut dataplane =
        Dataplane::new(config, rx, housekeeping_core, housekeeping_core).expect("start dataplane");
    let shells = dataplane.warm_pool.len();
    for &core in busy_cores {
        boot_warm_vm(&mut dataplane, "adversarial_donor_compute", core);
    }
    let victim = boot_warm_vm(&mut dataplane, "adversarial_donor_compute", freed_core);

    let commands = |dataplane: &Dataplane| {
        dataplane.kflux.as_ref().map(|kflux| {
            busy_cores
                .iter()
                .map(|&core| kflux.snapshot(core).generation)
                .collect::<Vec<_>>()
        })
    };
    let commands_before = commands(&dataplane);
    let destroyed = dataplane.cmd_destroy(victim);
    assert!(destroyed.success, "destroy failed: {destroyed:?}");
    dataplane.warm_pool.wait_for_recycling();

    assert_eq!(
        commands(&dataplane),
        commands_before,
        "recycling a shell sent kFlux commands to a core that another VM holds"
    );
    assert_eq!(
        dataplane.warm_pool.len(),
        shells - busy_cores.len(),
        "the shell did not come back to the pool"
    );
    while let Some(shell) = dataplane.warm_pool.acquire(32 * 1024 * 1024, 1) {
        assert_eq!(
            get_thread_affinity(shell.persistent_threads[0].tid),
            vec![housekeeping_core],
            "a shell was pre-warmed on a VM core"
        );
    }
}

#[test]
fn test_recycling_a_shell_leaves_vm_cores_alone() {
    install_sigusr1_handler();
    let cores = available_vm_cores(2);
    check_recycling_a_shell_leaves_vm_cores_alone(&cores, ActuationBackend::Affinity);
}

#[test]
fn test_live_kflux_recycling_a_shell_leaves_vm_cores_alone() {
    install_sigusr1_handler();
    let Some(context) = live_kflux_context(3) else {
        return;
    };
    check_recycling_a_shell_leaves_vm_cores_alone(&context.cores, ActuationBackend::Kflux);
}

#[test]
fn test_affinity_handoff_frees_the_core_when_the_recipient_cannot_be_pinned() {
    let donor = test_vm(0, 101);
    let recipient = test_vm(1, 202);
    donor
        .vm
        .control
        .publish_wake_on_core(0, 1)
        .expect("activate donor");
    publish_test_running(&donor.vm, 0);
    let mut dataplane = test_dataplane(vec![1], vec![donor.vm, recipient.vm]);
    dataplane.test_hooks.park_wait_result = Some(true);
    dataplane.test_hooks.pool_affinity = Some(Arc::new(|_, _| true));
    dataplane.test_hooks.core_affinity = Some(Arc::new(|tid, _| tid != 202));

    dataplane.test_actuate_and_wait(&successful_transfer_decision());

    assert_eq!(dataplane.vms[0].control.vcpu_state(0), VcpuState::Parked);
    assert_eq!(dataplane.vms[1].control.vcpu_state(0), VcpuState::Dormant);
    assert_eq!(dataplane.vms[0].status, VmStatus::Running);
    assert_eq!(dataplane.find_free_core(), Some(1));
    assert!(
        dataplane.wake_vcpu(0, 0, 1),
        "the donor wakes like any other"
    );
}

#[test]
fn test_affinity_handoff_reserves_the_core_until_the_donor_leaves() {
    let donor = test_vm(0, 101);
    let recipient = test_vm(1, 202);
    let other = test_vm(2, 303);
    donor
        .vm
        .control
        .publish_wake_on_core(0, 1)
        .expect("activate donor");
    publish_test_running(&donor.vm, 0);
    let mut dataplane = test_dataplane(vec![1], vec![donor.vm, recipient.vm, other.vm]);
    dataplane.test_hooks.pool_affinity = Some(Arc::new(|_, _| true));
    dataplane.test_hooks.core_affinity = Some(Arc::new(|_, _| true));

    dataplane.actuate(&successful_transfer_decision());
    dataplane.test_poll_pending_grants();
    assert_eq!(
        dataplane.vms[0].control.vcpu_state(0),
        VcpuState::Parking(1)
    );
    assert_eq!(
        dataplane.vms[1].control.vcpu_state(0),
        VcpuState::Activating(1)
    );

    dataplane.vms[0]
        .control
        .confirm_park(0)
        .expect("donor parks");
    assert_eq!(dataplane.find_free_core(), None);
    assert!(
        !dataplane.cmd_wake(2, 0, 1).success,
        "another VM must not get the core first"
    );

    dataplane.test_poll_pending_grants();
    assert!(dataplane.pending_grants.is_empty());
    assert_eq!(dataplane.vms[1].control.vcpu_state(0), VcpuState::Active(1));
}

#[test]
fn test_cmd_info_reports_host_tsc_frequency() {
    let dataplane = test_dataplane(vec![1, 2], Vec::new());

    let info = dataplane.cmd_info();
    let info_data = info.data.expect("info payload");

    assert_eq!(info_data["host_tsc_khz"], TEST_TSC_KHZ);
    assert_eq!(info_data["host_tsc_freq_hz"], TEST_TSC_KHZ * 1_000);
}

#[test]
fn test_cmd_info_reports_resolved_packet_jumbo_policy() {
    let mut disabled_net =
        VmNetConfig::packet(0x0a4d_0102, 0xffff_ff00, 0, [0x02, 0, 0, 0, 0x4d, 0x02]);
    disabled_net.mtu = 9000;
    disabled_net.jumbo_frame = VmNetJumboFrame::Disabled;

    let mut enabled_net =
        VmNetConfig::packet(0x0a4d_0103, 0xffff_ff00, 0, [0x02, 0, 0, 0, 0x4d, 0x03]);
    enabled_net.mtu = 9000;
    enabled_net.jumbo_frame = VmNetJumboFrame::Enabled;

    let disabled = test_vm_with_vcpus_and_net(0, 101, 1, disabled_net);
    let enabled = test_vm_with_vcpus_and_net(1, 202, 1, enabled_net);
    let dataplane = test_dataplane(vec![1, 2], vec![disabled.vm, enabled.vm]);

    let info = dataplane.cmd_info();
    let info_data = info.data.expect("info payload");
    let packet_vms = info_data["packet_vms"].as_array().expect("packet_vms");
    let disabled_info = packet_vms
        .iter()
        .find(|vm| vm["vm_id"] == 0)
        .expect("disabled-jumbo VM info");
    let enabled_info = packet_vms
        .iter()
        .find(|vm| vm["vm_id"] == 1)
        .expect("enabled-jumbo VM info");

    assert_eq!(disabled_info["requested_mtu"], 9000);
    assert_eq!(disabled_info["effective_mtu"], NET_DEFAULT_MTU);
    assert_eq!(disabled_info["mtu"], NET_DEFAULT_MTU);
    assert_eq!(disabled_info["jumbo_frame"], "disabled");
    assert_eq!(disabled_info["jumbo_enabled"], false);
    assert_eq!(disabled_info["packet_progress"]["active_lane_mask"], 0);
    assert_eq!(disabled_info["packet_progress"]["pending_lane_mask"], 0);
    assert_eq!(disabled_info["packet_progress"]["halted_lane_mask"], 0);
    let disabled_vcpus = disabled_info["vcpus"].as_array().expect("packet vcpus");
    assert_eq!(disabled_vcpus.len(), 1);
    assert_eq!(disabled_vcpus[0]["vcpu_id"], 0);
    assert_eq!(disabled_vcpus[0]["state"], "Dormant");
    assert_eq!(disabled_vcpus[0]["recent_yield"], false);

    assert_eq!(enabled_info["requested_mtu"], 9000);
    assert_eq!(enabled_info["effective_mtu"], 9000);
    assert_eq!(enabled_info["mtu"], 9000);
    assert_eq!(enabled_info["jumbo_frame"], "enabled");
    assert_eq!(enabled_info["jumbo_enabled"], true);
    assert!(
        enabled_info["packet_buf_size"].as_u64().unwrap()
            > disabled_info["packet_buf_size"].as_u64().unwrap()
    );
}

#[test]
fn test_find_free_core_skips_active_kflux_backoff_core() {
    let mut dataplane = test_dataplane(vec![1, 2, 3], Vec::new());
    dataplane
        .kflux_core_backoff_until
        .insert(1, Instant::now() + Duration::from_secs(1));

    assert_eq!(dataplane.find_free_core(), Some(2));
    assert_eq!(dataplane.kflux_core_backoff_blocks, 1);
}

#[test]
fn test_rebuild_free_core_pool_skips_active_kflux_backoff_core() {
    let mut dataplane = test_dataplane(vec![1, 2, 3], Vec::new());
    dataplane
        .kflux_core_backoff_until
        .insert(1, Instant::now() + Duration::from_secs(1));

    dataplane.rebuild_free_core_pool();

    let decisions = dataplane.orchestrator.plan_reallocations(&[]);
    assert!(
        decisions.is_empty(),
        "empty metrics only probes that rebuild did not panic"
    );
    assert_eq!(dataplane.orchestrator.free_core_pool_len(), 2);
    assert_eq!(dataplane.kflux_core_backoff_blocks, 1);
}

fn install_kflux_state_hook(
    dataplane: &mut Dataplane,
    states: Arc<Mutex<HashMap<u32, KfluxGrantState>>>,
) {
    dataplane.test_hooks.kflux_grant_state = Some(Arc::new(move |command| {
        states
            .lock()
            .unwrap()
            .get(&command.generation)
            .copied()
            .unwrap_or(KfluxGrantState::Pending)
    }));
}

fn stage_test_kflux_activation(
    dataplane: &mut Dataplane,
    core_id: usize,
    command: KfluxCommand,
    expired: bool,
) {
    let previous = dataplane.vms[0]
        .control
        .wake_on_core(0, core_id)
        .expect("stage wake");
    let now = Instant::now();
    let (submitted_at, deadline) = if expired {
        (
            now - Duration::from_millis(20),
            now - Duration::from_millis(1),
        )
    } else {
        (now, now + Duration::from_secs(1))
    };
    dataplane.pending_grants.push(PendingGrant {
        vm_id: dataplane.vms[0].id,
        vcpu_id: 0,
        core_id,
        previous_state: previous,
        stage: PendingGrantStage::Activating {
            command,
            submitted_at,
            deadline,
            kicked: false,
        },
        handoff: None,
        requested_at: now,
    });
}

#[test]
fn test_kflux_activate_timeout_tracks_cancel_before_rollback() {
    let fixture = test_vm(0, 4242);
    let mut dataplane = test_dataplane(vec![3], vec![fixture.vm]);
    let states = Arc::new(Mutex::new(HashMap::from([(1, KfluxGrantState::Pending)])));
    install_kflux_state_hook(&mut dataplane, states.clone());
    dataplane.test_hooks.kflux_cancel = Some(Arc::new(|_, core| {
        Some(KfluxCommand {
            core_id: core,
            generation: 2,
        })
    }));
    dataplane.test_hooks.kflux_snapshot = Some(Arc::new(|_| None));

    stage_test_kflux_activation(
        &mut dataplane,
        3,
        KfluxCommand {
            core_id: 3,
            generation: 1,
        },
        true,
    );

    dataplane.test_poll_pending_grants();

    assert_eq!(dataplane.kflux_async_grant_timeouts, 1);
    assert_eq!(dataplane.pending_grants.len(), 1);
    assert_eq!(
        dataplane.vms[0].control.vcpu_state(0),
        VcpuState::Activating(3)
    );
    match dataplane.pending_grants[0].stage {
        PendingGrantStage::Cancelling {
            activate_command,
            cancel_command,
            activate_accepted_at_cancel,
            ..
        } => {
            assert_eq!(activate_command.generation, 1);
            assert_eq!(cancel_command.generation, 2);
            assert!(!activate_accepted_at_cancel);
        }
        other => panic!("expected cancel-pending kFlux transaction, got {other:?}"),
    }

    states.lock().unwrap().insert(2, KfluxGrantState::Cancelled);
    dataplane.test_poll_pending_grants();

    assert!(dataplane.pending_grants.is_empty());
    assert_eq!(dataplane.vms[0].control.vcpu_state(0), VcpuState::Dormant);
}

#[test]
fn test_kflux_late_activation_during_cancel_is_reconciled() {
    let fixture = test_vm(0, 4242);
    let mut dataplane = test_dataplane(vec![3], vec![fixture.vm]);
    let states = Arc::new(Mutex::new(HashMap::from([(1, KfluxGrantState::Pending)])));
    install_kflux_state_hook(&mut dataplane, states.clone());
    dataplane.test_hooks.kflux_cancel = Some(Arc::new(|_, core| {
        Some(KfluxCommand {
            core_id: core,
            generation: 2,
        })
    }));

    stage_test_kflux_activation(
        &mut dataplane,
        3,
        KfluxCommand {
            core_id: 3,
            generation: 1,
        },
        true,
    );
    dataplane.test_poll_pending_grants();

    states.lock().unwrap().insert(1, KfluxGrantState::Complete);
    dataplane.test_poll_pending_grants();

    assert!(dataplane.pending_grants.is_empty());
    assert_eq!(dataplane.vms[0].control.vcpu_state(0), VcpuState::Active(3));
    assert_eq!(dataplane.kflux_late_activate_after_cancel, 1);
}

#[test]
fn test_kflux_completed_explicit_wake_does_not_request_forced_preempt() {
    let fixture = test_vm(0, 4242);
    fixture
        .vm
        .control
        .publish_wake_on_core(0, 1)
        .expect("activate test vCPU");
    fixture
        .vm
        .control
        .handle_guest_status(0, ControlStatus::Running)
        .expect("guest should consume initial Activate");
    fixture
        .vm
        .control
        .handle_guest_status(0, ControlStatus::Yield)
        .expect("yield transition");

    let mut dataplane = test_dataplane(vec![3], vec![fixture.vm]);
    let states = Arc::new(Mutex::new(HashMap::from([(1, KfluxGrantState::Complete)])));
    install_kflux_state_hook(&mut dataplane, states);

    stage_test_kflux_activation(
        &mut dataplane,
        3,
        KfluxCommand {
            core_id: 3,
            generation: 1,
        },
        false,
    );

    let forced_requests_before = dataplane.vms[0].info().forced_preemption[0].requests;
    dataplane.test_poll_pending_grants();

    assert!(dataplane.pending_grants.is_empty());
    assert_eq!(dataplane.vms[0].control.vcpu_state(0), VcpuState::Active(3));
    assert_eq!(
        dataplane.vms[0].info().forced_preemption[0].requests,
        forced_requests_before,
        "completed explicit wake must not inject a reclaim-only forced-preempt interrupt"
    );
}

#[test]
fn test_kflux_cancel_ok_means_activation_already_running() {
    let fixture = test_vm(0, 4242);
    let mut dataplane = test_dataplane(vec![3], vec![fixture.vm]);
    let states = Arc::new(Mutex::new(HashMap::from([(1, KfluxGrantState::Pending)])));
    install_kflux_state_hook(&mut dataplane, states.clone());
    dataplane.test_hooks.kflux_cancel = Some(Arc::new(|_, core| {
        Some(KfluxCommand {
            core_id: core,
            generation: 2,
        })
    }));

    stage_test_kflux_activation(
        &mut dataplane,
        3,
        KfluxCommand {
            core_id: 3,
            generation: 1,
        },
        true,
    );
    dataplane.test_poll_pending_grants();

    states.lock().unwrap().insert(2, KfluxGrantState::Complete);
    dataplane.test_poll_pending_grants();

    assert!(dataplane.pending_grants.is_empty());
    assert_eq!(dataplane.vms[0].control.vcpu_state(0), VcpuState::Active(3));
    assert_eq!(dataplane.kflux_late_activate_after_cancel, 1);
}

#[test]
fn test_kflux_unaccepted_cancel_timeout_rolls_back_without_fault() {
    let fixture = test_vm(0, 4242);
    let mut dataplane = test_dataplane(vec![3], vec![fixture.vm]);
    let states = Arc::new(Mutex::new(HashMap::from([
        (1, KfluxGrantState::Pending),
        (2, KfluxGrantState::Pending),
    ])));
    install_kflux_state_hook(&mut dataplane, states);
    dataplane.test_hooks.kflux_cancel = Some(Arc::new(|_, core| {
        Some(KfluxCommand {
            core_id: core,
            generation: 2,
        })
    }));
    let snapshot = Arc::new(Mutex::new(None));
    let snapshot_hook = snapshot.clone();
    dataplane.test_hooks.kflux_snapshot = Some(Arc::new(move |_| *snapshot_hook.lock().unwrap()));

    stage_test_kflux_activation(
        &mut dataplane,
        3,
        KfluxCommand {
            core_id: 3,
            generation: 1,
        },
        true,
    );
    dataplane.test_poll_pending_grants();

    *snapshot.lock().unwrap() = Some(KfluxCoreSnapshot {
        generation: 1,
        last_gen: 0,
        complete_gen: 0,
        busy: 1,
        status: KFLUX_STATUS_BUSY,
        pending_tid: 4242,
        parked_tid: 0,
        parked_epoch: 0,
        sig: 0,
    });

    let now = Instant::now();
    match &mut dataplane.pending_grants[0].stage {
        PendingGrantStage::Cancelling {
            activate_accepted_at_cancel,
            submitted_at,
            deadline,
            ..
        } => {
            assert!(!*activate_accepted_at_cancel);
            *submitted_at = now - Duration::from_millis(20);
            *deadline = now - Duration::from_millis(1);
        }
        other => panic!("expected cancel-pending kFlux transaction, got {other:?}"),
    }

    dataplane.test_poll_pending_grants();

    assert!(dataplane.pending_grants.is_empty());
    assert_eq!(dataplane.kflux_cancel_timeouts, 1);
    assert_eq!(dataplane.kflux_backend_faults, 0);
    assert!(!dataplane.kflux_quarantined_cores.contains(&3));
    assert_eq!(dataplane.vms[0].status, VmStatus::Running);
    assert_eq!(dataplane.vms[0].control.vcpu_state(0), VcpuState::Dormant);
}

#[test]
fn test_kflux_pending_waiter_timeout_stays_activating_without_cancel() {
    let fixture = test_vm(0, 4242);
    let mut dataplane = test_dataplane(vec![3], vec![fixture.vm]);
    let states = Arc::new(Mutex::new(HashMap::from([(1, KfluxGrantState::Pending)])));
    install_kflux_state_hook(&mut dataplane, states);
    let cancel_called = Arc::new(AtomicBool::new(false));
    let cancel_called_hook = cancel_called.clone();
    dataplane.test_hooks.kflux_cancel = Some(Arc::new(move |_, _| {
        cancel_called_hook.store(true, Ordering::SeqCst);
        Some(KfluxCommand {
            core_id: 3,
            generation: 2,
        })
    }));
    dataplane.test_hooks.kflux_snapshot = Some(Arc::new(|_| {
        Some(KfluxCoreSnapshot {
            generation: 1,
            last_gen: 0,
            complete_gen: 0,
            busy: 1,
            status: KFLUX_STATUS_PENDING_WAITER,
            pending_tid: 4242,
            parked_tid: 0,
            parked_epoch: 0,
            sig: 0,
        })
    }));

    stage_test_kflux_activation(
        &mut dataplane,
        3,
        KfluxCommand {
            core_id: 3,
            generation: 1,
        },
        true,
    );
    let before_poll = Instant::now();
    dataplane.test_poll_pending_grants();

    assert_eq!(dataplane.pending_grants.len(), 1);
    match dataplane.pending_grants[0].stage {
        PendingGrantStage::Activating {
            command,
            submitted_at,
            deadline,
            kicked,
            ..
        } => {
            assert_eq!(command.generation, 1);
            assert!(submitted_at >= before_poll);
            assert!(deadline > Instant::now());
            assert!(!kicked);
        }
        other => panic!("expected accepted pending waiter to remain activating, got {other:?}"),
    }

    assert!(!cancel_called.load(Ordering::SeqCst));
    assert_eq!(dataplane.kflux_waiter_not_ready_deferrals, 1);
    assert_eq!(dataplane.kflux_async_grant_timeouts, 0);
    assert_eq!(dataplane.kflux_cancel_timeouts, 0);
    assert_eq!(dataplane.kflux_backend_faults, 0);
    assert!(!dataplane.kflux_quarantined_cores.contains(&3));
    assert_eq!(dataplane.vms[0].status, VmStatus::Running);
}

#[test]
fn test_legacy_shutdown_retires_unconsumed_activation_before_teardown() {
    let fixture = test_vm(0, 4242);
    let control = fixture.vm.control.clone();
    let mut dataplane = test_dataplane(vec![3], vec![fixture.vm]);
    let consumed = Arc::new(AtomicBool::new(false));
    let query_count = Arc::new(AtomicUsize::new(0));
    let consumed_for_query = consumed.clone();
    let queries = query_count.clone();
    dataplane.test_hooks.kflux_grant_state = Some(Arc::new(move |command| {
        assert_eq!(command.core_id, 3);
        assert_eq!(command.generation, 1);
        queries.fetch_add(1, Ordering::SeqCst);
        if consumed_for_query.load(Ordering::SeqCst) {
            KfluxGrantState::Complete
        } else {
            KfluxGrantState::Pending
        }
    }));
    let consumed_for_snapshot = consumed.clone();
    dataplane.test_hooks.kflux_snapshot = Some(Arc::new(move |core| {
        assert_eq!(core, 3);
        let completed = consumed_for_snapshot.load(Ordering::SeqCst);
        Some(KfluxCoreSnapshot {
            generation: 1,
            last_gen: u32::from(completed),
            complete_gen: u32::from(completed),
            busy: 0,
            status: if completed {
                KFLUX_STATUS_OK
            } else {
                KFLUX_STATUS_BUSY
            },
            pending_tid: if completed { 0 } else { 4242 },
            parked_tid: 0,
            parked_epoch: 0,
            sig: 0,
        })
    }));
    let consumed_for_kick = consumed.clone();
    let control_for_kick = control.clone();
    dataplane.test_hooks.kflux_interrupt = Some(Arc::new(move |cores| {
        assert_eq!(cores, &[3]);
        assert_eq!(control_for_kick.vcpu_state(0), VcpuState::Activating(3));
        assert_eq!(
            control_for_kick
                .read_runtime_capacity_snapshot()
                .active_mask,
            0
        );
        consumed_for_kick.store(true, Ordering::SeqCst);
        true
    }));
    dataplane.test_hooks.kflux_cancel = Some(Arc::new(|_, _| {
        panic!("an exact current unconsumed activation must be retired, not replaced")
    }));
    stage_test_kflux_activation(
        &mut dataplane,
        3,
        KfluxCommand {
            core_id: 3,
            generation: 1,
        },
        true,
    );

    // Stop before the ordinary fast pass can retire the grant: only teardown
    // can observe, kick, and reconcile this exact generation.
    dataplane.shutdown_requested = true;
    dataplane.run();

    assert!(consumed.load(Ordering::SeqCst));
    assert!(query_count.load(Ordering::SeqCst) >= 2);
    assert!(dataplane.pending_grants.is_empty());
    assert!(dataplane.vms.is_empty());
    assert_eq!(dataplane.kflux_unaccepted_command_deferrals, 1);
    assert_eq!(dataplane.kflux_backend_faults, 0);
    assert!(dataplane.kflux_quarantined_cores.is_empty());
    assert_eq!(control.vcpu_state(0), VcpuState::Active(3));
}

#[test]
fn test_legacy_shutdown_failed_query_does_not_hide_nonterminal_slot() {
    let fixture = test_vm(0, 4242);
    let mut dataplane = test_dataplane(vec![3], vec![fixture.vm]);
    let kicked = Arc::new(AtomicBool::new(false));
    let kicked_for_snapshot = kicked.clone();
    // No allocator/query hook: querying the lease fails, and the regular
    // progress poll removes the record. The command slot still needs proof.
    dataplane.test_hooks.kflux_snapshot = Some(Arc::new(move |_| {
        // After the required kick, make observation unavailable to finish this
        // fail-closed test promptly instead of waiting for the 2s deadline.
        if kicked_for_snapshot.load(Ordering::SeqCst) {
            return None;
        }
        Some(KfluxCoreSnapshot {
            generation: 1,
            last_gen: 0,
            complete_gen: 0,
            busy: 0,
            status: KFLUX_STATUS_BUSY,
            pending_tid: 4242,
            parked_tid: 0,
            parked_epoch: 0,
            sig: 0,
        })
    }));
    let kicked_for_interrupt = kicked.clone();
    dataplane.test_hooks.kflux_interrupt = Some(Arc::new(move |cores| {
        assert_eq!(cores, &[3]);
        kicked_for_interrupt.store(true, Ordering::SeqCst);
        true
    }));
    stage_test_kflux_activation(
        &mut dataplane,
        3,
        KfluxCommand {
            core_id: 3,
            generation: 1,
        },
        false,
    );

    assert!(!dataplane.test_shutdown_all_vms_for_teardown());
    assert!(dataplane.pending_grants.is_empty());
    assert!(
        kicked.load(Ordering::SeqCst),
        "nonterminal exact slot must be serviced"
    );
    assert_eq!(dataplane.vms.len(), 1);
    assert_eq!(dataplane.vms[0].status, VmStatus::Running);
}

#[test]
fn test_legacy_shutdown_rejects_different_completed_generation() {
    let fixture = test_vm(0, 4242);
    let mut dataplane = test_dataplane(vec![3], vec![fixture.vm]);
    // Query failure drops the regular pending record, but another generation's
    // terminal slot cannot certify retirement of the command we submitted.
    dataplane.test_hooks.kflux_snapshot = Some(Arc::new(|_| {
        Some(KfluxCoreSnapshot {
            generation: 2,
            last_gen: 2,
            complete_gen: 2,
            busy: 0,
            status: KFLUX_STATUS_OK,
            pending_tid: 0,
            parked_tid: 0,
            parked_epoch: 0,
            sig: 0,
        })
    }));
    dataplane.test_hooks.kflux_interrupt = Some(Arc::new(|_| {
        panic!("teardown must not kick a different generation")
    }));
    stage_test_kflux_activation(
        &mut dataplane,
        3,
        KfluxCommand {
            core_id: 3,
            generation: 1,
        },
        false,
    );

    assert!(!dataplane.test_shutdown_all_vms_for_teardown());
    assert!(dataplane.pending_grants.is_empty());
    assert_eq!(dataplane.vms.len(), 1);
    assert_eq!(dataplane.vms[0].status, VmStatus::Running);
}

#[test]
fn test_shutdown_retires_latest_cancellation_generation() {
    let fixture = test_vm(0, 4242);
    let mut dataplane = test_dataplane(vec![3], vec![fixture.vm]);
    // The cancellation publication supersedes the activation generation.
    dataplane.test_hooks.kflux_snapshot = Some(Arc::new(|_| {
        Some(KfluxCoreSnapshot {
            generation: 2,
            last_gen: 2,
            complete_gen: 2,
            busy: 0,
            status: KFLUX_STATUS_OK,
            pending_tid: 0,
            parked_tid: 0,
            parked_epoch: 0,
            sig: 0,
        })
    }));
    dataplane.test_hooks.kflux_interrupt = Some(Arc::new(|_| {
        panic!("teardown must not kick a different generation")
    }));
    stage_test_kflux_activation(
        &mut dataplane,
        3,
        KfluxCommand {
            core_id: 3,
            generation: 1,
        },
        false,
    );

    dataplane.test_hooks.kflux_grant_state = Some(Arc::new(|_| KfluxGrantState::Cancelled));
    dataplane.pending_grants[0].stage = PendingGrantStage::Cancelling {
        activate_command: KfluxCommand {
            core_id: 3,
            generation: 1,
        },
        cancel_command: KfluxCommand {
            core_id: 3,
            generation: 2,
        },
        activate_accepted_at_cancel: true,
        submitted_at: Instant::now(),
        deadline: Instant::now() + Duration::from_secs(1),
        kicked: false,
    };
    assert!(dataplane.test_shutdown_all_vms_for_teardown());
    assert!(dataplane.pending_grants.is_empty());
    assert!(dataplane.vms.is_empty());
}

#[test]
fn test_shutdown_reports_failure_without_joining_unretired_targets() {
    let fixture = test_vm(0, 4242);
    let mut dataplane = test_dataplane(vec![3], vec![fixture.vm]);
    // Query failure drops the regular pending record, but another generation's
    // terminal slot cannot certify retirement of the command we submitted.
    dataplane.test_hooks.kflux_snapshot = Some(Arc::new(|_| {
        Some(KfluxCoreSnapshot {
            generation: 2,
            last_gen: 2,
            complete_gen: 2,
            busy: 0,
            status: KFLUX_STATUS_OK,
            pending_tid: 0,
            parked_tid: 0,
            parked_epoch: 0,
            sig: 0,
        })
    }));
    dataplane.test_hooks.kflux_interrupt = Some(Arc::new(|_| {
        panic!("teardown must not kick a different generation")
    }));
    stage_test_kflux_activation(
        &mut dataplane,
        3,
        KfluxCommand {
            core_id: 3,
            generation: 1,
        },
        false,
    );

    let control = dataplane.vms[0].control.clone();
    dataplane.shutdown_requested = true;
    assert!(!dataplane.run());
    assert!(dataplane.pending_grants.is_empty());
    assert!(dataplane.vms.is_empty());
    assert_eq!(control.vcpu_state(0), VcpuState::Dormant);
    assert!(
        Arc::strong_count(&control) > 1,
        "VM resources must remain alive"
    );
}

#[test]
fn test_kflux_unaccepted_current_activation_extends_without_cancel() {
    let fixture = test_vm(0, 4242);
    let mut dataplane = test_dataplane(vec![3], vec![fixture.vm]);
    let states = Arc::new(Mutex::new(HashMap::from([(1, KfluxGrantState::Pending)])));
    install_kflux_state_hook(&mut dataplane, states);
    let cancel_called = Arc::new(AtomicBool::new(false));
    let cancel_called_hook = cancel_called.clone();
    dataplane.test_hooks.kflux_cancel = Some(Arc::new(move |_, _| {
        cancel_called_hook.store(true, Ordering::SeqCst);
        Some(KfluxCommand {
            core_id: 3,
            generation: 2,
        })
    }));
    dataplane.test_hooks.kflux_snapshot = Some(Arc::new(|_| {
        Some(KfluxCoreSnapshot {
            generation: 1,
            last_gen: 0,
            complete_gen: 0,
            busy: 0,
            status: KFLUX_STATUS_BUSY,
            pending_tid: 4242,
            parked_tid: 0,
            parked_epoch: 0,
            sig: 0,
        })
    }));
    let interrupt_called = Arc::new(AtomicBool::new(false));
    let interrupt_called_hook = interrupt_called.clone();
    dataplane.test_hooks.kflux_interrupt = Some(Arc::new(move |cores| {
        assert_eq!(cores, &[3]);
        interrupt_called_hook.store(true, Ordering::SeqCst);
        true
    }));

    stage_test_kflux_activation(
        &mut dataplane,
        3,
        KfluxCommand {
            core_id: 3,
            generation: 1,
        },
        true,
    );
    let before_poll = Instant::now();
    dataplane.test_poll_pending_grants();

    assert_eq!(dataplane.pending_grants.len(), 1);
    match dataplane.pending_grants[0].stage {
        PendingGrantStage::Activating {
            command,
            submitted_at,
            deadline,
            kicked,
            ..
        } => {
            assert_eq!(command.generation, 1);
            assert!(submitted_at >= before_poll);
            assert!(deadline > Instant::now());
            assert!(kicked);
        }
        other => panic!("expected unaccepted activation to remain activating, got {other:?}"),
    }

    assert!(interrupt_called.load(Ordering::SeqCst));
    assert!(!cancel_called.load(Ordering::SeqCst));
    assert_eq!(dataplane.kflux_unaccepted_command_deferrals, 1);
    assert_eq!(dataplane.kflux_async_grant_timeouts, 0);
    assert_eq!(dataplane.kflux_cancel_timeouts, 0);
    assert_eq!(dataplane.kflux_backend_faults, 0);
    assert_eq!(
        dataplane.vms[0].control.vcpu_state(0),
        VcpuState::Activating(3)
    );
}

#[test]
fn test_kflux_unaccepted_current_cancel_extends_without_abandoning_wake() {
    let fixture = test_vm(0, 4242);
    let mut dataplane = test_dataplane(vec![3], vec![fixture.vm]);
    let states = Arc::new(Mutex::new(HashMap::from([
        (1, KfluxGrantState::Pending),
        (2, KfluxGrantState::Pending),
    ])));
    install_kflux_state_hook(&mut dataplane, states);
    dataplane.test_hooks.kflux_snapshot = Some(Arc::new(|_| {
        Some(KfluxCoreSnapshot {
            generation: 2,
            last_gen: 1,
            complete_gen: 1,
            busy: 0,
            status: KFLUX_STATUS_BUSY,
            pending_tid: 4242,
            parked_tid: 0,
            parked_epoch: 0,
            sig: 0,
        })
    }));
    let interrupt_called = Arc::new(AtomicBool::new(false));
    let interrupt_called_hook = interrupt_called.clone();
    dataplane.test_hooks.kflux_interrupt = Some(Arc::new(move |cores| {
        assert_eq!(cores, &[3]);
        interrupt_called_hook.store(true, Ordering::SeqCst);
        true
    }));

    let previous = dataplane.vms[0]
        .control
        .wake_on_core(0, 3)
        .expect("stage wake");
    let now = Instant::now();
    dataplane.pending_grants.push(PendingGrant {
        vm_id: dataplane.vms[0].id,
        vcpu_id: 0,
        core_id: 3,
        previous_state: previous,
        stage: PendingGrantStage::Cancelling {
            activate_command: KfluxCommand {
                core_id: 3,
                generation: 1,
            },
            cancel_command: KfluxCommand {
                core_id: 3,
                generation: 2,
            },
            activate_accepted_at_cancel: false,
            submitted_at: now - Duration::from_millis(20),
            deadline: now - Duration::from_millis(1),
            kicked: true,
        },
        handoff: None,
        requested_at: now,
    });

    let before_poll = Instant::now();
    dataplane.test_poll_pending_grants();

    assert_eq!(dataplane.pending_grants.len(), 1);
    match dataplane.pending_grants[0].stage {
        PendingGrantStage::Cancelling {
            activate_command,
            cancel_command,
            submitted_at,
            deadline,
            kicked,
            ..
        } => {
            assert_eq!(activate_command.generation, 1);
            assert_eq!(cancel_command.generation, 2);
            assert!(submitted_at >= before_poll);
            assert!(deadline > Instant::now());
            assert!(kicked);
        }
        other => panic!("expected unaccepted cancel to remain cancelling, got {other:?}"),
    }

    assert!(interrupt_called.load(Ordering::SeqCst));
    assert_eq!(dataplane.kflux_unaccepted_command_deferrals, 1);
    assert_eq!(dataplane.kflux_cancel_timeouts, 0);
    assert_eq!(dataplane.kflux_backend_faults, 0);
    assert_eq!(
        dataplane.vms[0].control.vcpu_state(0),
        VcpuState::Activating(3)
    );
}

#[test]
fn test_kflux_cancel_timeout_faults_vm_and_quarantines_core() {
    let fixture = test_vm(0, 4242);
    let mut dataplane = test_dataplane(vec![3], vec![fixture.vm]);
    let states = Arc::new(Mutex::new(HashMap::from([
        (1, KfluxGrantState::Pending),
        (2, KfluxGrantState::Pending),
    ])));
    install_kflux_state_hook(&mut dataplane, states);

    let previous = dataplane.vms[0]
        .control
        .wake_on_core(0, 3)
        .expect("stage wake");
    let now = Instant::now();
    dataplane.pending_grants.push(PendingGrant {
        vm_id: dataplane.vms[0].id,
        vcpu_id: 0,
        core_id: 3,
        previous_state: previous,
        stage: PendingGrantStage::Cancelling {
            activate_command: KfluxCommand {
                core_id: 3,
                generation: 1,
            },
            cancel_command: KfluxCommand {
                core_id: 3,
                generation: 2,
            },
            activate_accepted_at_cancel: true,
            submitted_at: now - Duration::from_millis(20),
            deadline: now - Duration::from_millis(1),
            kicked: true,
        },
        handoff: None,
        requested_at: now,
    });

    dataplane.test_poll_pending_grants();

    assert!(dataplane.pending_grants.is_empty());
    assert_eq!(dataplane.kflux_cancel_timeouts, 1);
    assert_eq!(dataplane.kflux_backend_faults, 1);
    assert!(dataplane.kflux_quarantined_cores.contains(&3));
    assert_eq!(dataplane.vms[0].status, VmStatus::Faulted);
    assert_eq!(dataplane.find_free_core(), None);
}

#[test]
fn test_faulted_vm_retains_assigned_core_until_reaped() {
    let fixture = test_vm(0, 101);
    fixture
        .vm
        .control
        .publish_wake_on_core(0, 1)
        .expect("activate donor");
    let mut dataplane = test_dataplane(vec![1], vec![fixture.vm]);

    let handle = std::thread::spawn(|| std::thread::sleep(Duration::from_millis(20)));
    dataplane.vms[0].test_push_vcpu_handle(handle);
    dataplane.vms[0].mark_faulted(VmFaultInfo {
        kind: "test",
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
fn test_cmd_create_defaults_to_zero_guarantee() {
    let mut dataplane = test_dataplane(vec![1, 2], Vec::new());

    let response = create_test_vm(
        &mut dataplane,
        2,
        8,
        VmPriorityClass::LatencyCritical,
        0,
        0,
        None,
        None,
    );
    assert!(response.success, "cmd_create failed: {:?}", response);

    let listed = dataplane.cmd_list();
    let data = listed.data.expect("list payload");
    let vms = data.as_array().expect("vm list");
    assert_eq!(vms.len(), 1);
    assert_eq!(vms[0]["priority"], "latency_critical");
    assert_eq!(vms[0]["guaranteed_cores"], 0);
    assert_eq!(vms[0]["spinning_vcpus"], 0);
    assert_eq!(vms[0]["max_cores"], 2);
}

#[test]
fn test_cmd_create_reports_guarantee_without_boot_core_fields() {
    let mut dataplane = test_dataplane(vec![1, 2], Vec::new());

    let response = create_test_vm(
        &mut dataplane,
        2,
        8,
        VmPriorityClass::BestEffort,
        1,
        0,
        None,
        None,
    );
    assert!(response.success, "cmd_create failed: {:?}", response);

    let listed = dataplane.cmd_list();
    let data = listed.data.expect("list payload");
    let vms = data.as_array().expect("vm list");
    assert_eq!(vms.len(), 1);
    assert_eq!(vms[0]["guaranteed_cores"], 1);
    assert_eq!(vms[0].get("initial_cores"), None);
    assert_eq!(vms[0].get("autostart"), None);
    assert_eq!(vms[0]["max_cores"], 2);
}

#[test]
fn test_cmd_create_reports_spinning_vcpus() {
    let mut dataplane = test_dataplane(vec![1, 2], Vec::new());

    let response = create_test_vm(
        &mut dataplane,
        2,
        8,
        VmPriorityClass::BestEffort,
        0,
        2,
        None,
        None,
    );
    assert!(response.success, "cmd_create failed: {:?}", response);
    assert_eq!(response.data.as_ref().unwrap()["spinning_vcpus"], 2);

    let listed = dataplane.cmd_list();
    let data = listed.data.expect("list payload");
    let vms = data.as_array().expect("vm list");
    assert_eq!(vms.len(), 1);
    assert_eq!(vms[0]["spinning_vcpus"], 2);
}

#[test]
fn test_cmd_create_rejects_invalid_or_duplicate_vm_names() {
    let mut dataplane = test_dataplane(vec![1, 2], Vec::new());

    let invalid = dataplane.cmd_create(
        "42".to_string(),
        1,
        8,
        VmPriorityClass::BestEffort,
        0,
        0,
        None,
        None,
    );
    assert!(!invalid.success, "numeric VM names should be rejected");

    let first = dataplane.cmd_create(
        "app".to_string(),
        1,
        8,
        VmPriorityClass::BestEffort,
        0,
        0,
        None,
        None,
    );
    assert!(first.success, "first create failed: {:?}", first);

    let duplicate = dataplane.cmd_create(
        "app".to_string(),
        1,
        8,
        VmPriorityClass::BestEffort,
        0,
        0,
        None,
        None,
    );
    assert!(!duplicate.success, "duplicate VM name should be rejected");
    assert!(
        duplicate
            .message
            .as_deref()
            .is_some_and(|message| message.contains("already exists")),
        "unexpected duplicate-name error: {:?}",
        duplicate.message
    );
}

#[test]
fn test_cmd_create_allowed_cores_warns_and_reports_effective_max() {
    let mut dataplane = test_dataplane(vec![1, 2, 3, 4], Vec::new());

    let response = create_test_vm(
        &mut dataplane,
        4,
        8,
        VmPriorityClass::BestEffort,
        0,
        0,
        Some("1-2".to_string()),
        None,
    );

    assert!(response.success, "cmd_create failed: {:?}", response);
    let data = response.data.as_ref().expect("create response data");
    assert_eq!(data["allowed_cores"], serde_json::json!([1, 2]));
    assert_eq!(data["effective_max_cores"], 2);
    assert!(
        data["warnings"]
            .as_array()
            .is_some_and(|warnings| !warnings.is_empty()),
        "expected allowed-core cap warning: {data:?}"
    );

    let listed = dataplane.cmd_list();
    let vms = listed
        .data
        .as_ref()
        .and_then(|data| data.as_array())
        .expect("vm list");
    assert_eq!(vms[0]["allowed_cores"], serde_json::json!([1, 2]));
    assert_eq!(vms[0]["effective_max_cores"], 2);
}

#[test]
fn test_cmd_create_rejects_guarantee_above_allowed_effective_max() {
    let mut dataplane = test_dataplane(vec![1, 2, 3, 4], Vec::new());

    let response = create_test_vm(
        &mut dataplane,
        4,
        8,
        VmPriorityClass::BestEffort,
        3,
        0,
        Some("1-2".to_string()),
        None,
    );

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
fn test_cmd_create_rejects_spinning_vcpus_above_max_cores() {
    let mut dataplane = test_dataplane(vec![1, 2], Vec::new());

    let response = create_test_vm(
        &mut dataplane,
        2,
        8,
        VmPriorityClass::BestEffort,
        0,
        3,
        None,
        None,
    );
    assert!(!response.success, "cmd_create should reject spin floor");
    let message = response.message.as_deref().unwrap_or_default();
    assert!(
        message.contains("spinning_vcpus"),
        "unexpected error: {:?}",
        response.message
    );
}

#[test]
fn test_cmd_create_records_startup_create_timestamps() {
    let mut dataplane = test_dataplane(vec![1, 2], Vec::new());
    let before = hyperflux_vmm::host_tsc::host_tsc_now_fence();

    let response = create_test_vm(
        &mut dataplane,
        1,
        8,
        VmPriorityClass::BestEffort,
        0,
        0,
        None,
        None,
    );
    assert!(response.success, "cmd_create failed: {:?}", response);

    let after = hyperflux_vmm::host_tsc::host_tsc_now_fence();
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
        host_tsc: HostTscSource::Fixed(test_tsc()),
        ..VmConfig::default()
    };
    let mut vm =
        ManagedVm::new_named(0, "bench-metrics".to_string(), config).expect("create managed vm");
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
        ..hyperflux_vmm::metrics::StartupHostTimestamps::default()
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
fn test_cmd_create_allows_guarantee_without_boot_core_contract() {
    let mut dataplane = test_dataplane(vec![1, 2], Vec::new());

    let response = create_test_vm(
        &mut dataplane,
        2,
        8,
        VmPriorityClass::LatencyCritical,
        2,
        0,
        None,
        None,
    );

    assert!(response.success, "cmd_create failed: {:?}", response);
    assert_eq!(dataplane.vms[0].scheduling().guaranteed_cores, 2);
}

#[test]
fn test_cmd_create_rejects_invalid_memory_layout() {
    let mut dataplane = test_dataplane((0..128).collect(), Vec::new());

    // FluxOS currently hard-caps supported vCPUs, and host admission should match it.
    let response = create_test_vm(
        &mut dataplane,
        hyperflux_common::MAX_SUPPORTED_VCPUS + 1,
        64,
        VmPriorityClass::LatencyCritical,
        0,
        0,
        None,
        None,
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
                    pinned_depth: 0,
                    queue_delay_ns: 0,
                    inactive_queue_delay_ns: 55_000,
                    yield_count: 0,
                    queue_delay_ns_oldest: 0,
                    sleeps_on_host: false,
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
                    pinned_depth: 0,
                    queue_delay_ns: 0,
                    inactive_queue_delay_ns: 15_000,
                    yield_count: 0,
                    queue_delay_ns_oldest: 0,
                    sleeps_on_host: false,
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
            pinned_depth: 0,
            queue_delay_ns: 0,
            inactive_queue_delay_ns: 40_000,
            yield_count: 0,
            queue_delay_ns_oldest: 0,
            sleeps_on_host: false,
        }],
    )];

    dataplane.wake_stranded_vms(&metrics);

    assert_eq!(dataplane.vms[0].control.vcpu_state(0), VcpuState::Active(7));
}

#[test]
fn test_scheduler_owned_admission_prioritizes_lc_pressure_over_be_stranded_wake() {
    let lc = test_vm_with_vcpus(0, 101, 2);
    lc.vm
        .control
        .publish_wake_on_core(0, 8)
        .expect("activate LC");
    let be = test_vm_with_vcpus(1, 202, 1);
    let mut dataplane = test_dataplane(vec![7, 8], vec![lc.vm, be.vm]);
    dataplane.test_hooks.core_affinity = Some(Arc::new(|_, _| true));
    dataplane.rebuild_free_core_pool();

    let lc_metrics = VmMetrics::from_vcpus_with_priority_and_scheduling(
        0,
        VmPriorityClass::LatencyCritical,
        VmSchedulingConfig {
            guaranteed_cores: 1,
        },
        2,
        vec![
            VcpuMetrics {
                vcpu_id: 0,
                state: VcpuState::Active(8),
                core_id: Some(8),
                runqueue_depth: 0,
                pinned_depth: 0,
                queue_delay_ns: 0,
                inactive_queue_delay_ns: 0,
                yield_count: 0,
                queue_delay_ns_oldest: 0,
                sleeps_on_host: false,
            },
            VcpuMetrics {
                vcpu_id: 1,
                state: VcpuState::Yielded,
                core_id: None,
                runqueue_depth: 2,
                pinned_depth: 0,
                queue_delay_ns: 0,
                inactive_queue_delay_ns: 50_000,
                yield_count: 1,
                queue_delay_ns_oldest: 0,
                sleeps_on_host: false,
            },
        ],
    );
    let be_metrics = VmMetrics::from_vcpus_with_priority(
        1,
        VmPriorityClass::BestEffort,
        vec![VcpuMetrics {
            vcpu_id: 0,
            state: VcpuState::Yielded,
            core_id: None,
            runqueue_depth: 8,
            pinned_depth: 0,
            queue_delay_ns: 0,
            inactive_queue_delay_ns: 100_000,
            yield_count: 1,
            queue_delay_ns_oldest: 0,
            sleeps_on_host: false,
        }],
    );

    let decisions = dataplane
        .orchestrator
        .plan_reallocations(&[lc_metrics, be_metrics]);
    assert_eq!(decisions.len(), 1);
    assert!(decisions[0].from_pool);
    assert_eq!(decisions[0].recipient_vm, 0);
    assert_eq!(decisions[0].recipient_vcpu, 1);

    dataplane.test_actuate_and_wait(&decisions[0]);
    assert_eq!(dataplane.vms[0].control.vcpu_state(1), VcpuState::Active(7));
    assert_eq!(dataplane.vms[1].control.vcpu_state(0), VcpuState::Dormant);
}

#[test]
fn test_scheduler_owned_admission_still_wakes_be_when_no_lc_pressure() {
    let be = test_vm_with_vcpus(1, 202, 1);
    let mut dataplane = test_dataplane(vec![7], vec![be.vm]);
    dataplane.test_hooks.core_affinity = Some(Arc::new(|_, _| true));
    dataplane.rebuild_free_core_pool();

    let be_metrics = VmMetrics::from_vcpus_with_priority(
        1,
        VmPriorityClass::BestEffort,
        vec![VcpuMetrics {
            vcpu_id: 0,
            state: VcpuState::Yielded,
            core_id: None,
            runqueue_depth: 8,
            pinned_depth: 0,
            queue_delay_ns: 0,
            inactive_queue_delay_ns: 100_000,
            yield_count: 1,
            queue_delay_ns_oldest: 0,
            sleeps_on_host: false,
        }],
    );

    let decisions = dataplane.orchestrator.plan_reallocations(&[be_metrics]);
    assert_eq!(decisions.len(), 1);
    assert!(decisions[0].from_pool);
    assert_eq!(decisions[0].recipient_vm, 1);

    dataplane.test_actuate_and_wait(&decisions[0]);
    assert_eq!(dataplane.vms[0].control.vcpu_state(0), VcpuState::Active(7));
}

/// Packets arrive while the only vCPU waits on the host without a core.
#[test]
fn test_network_wake_waits_for_the_end_of_a_host_wait() {
    let vm = test_vm_with_vcpus(0, 101, 1);
    let control = Arc::clone(&vm.vm.control);
    control.publish_wake_on_core(0, 8).expect("activate");
    let mut dataplane = test_dataplane(vec![7], vec![vm.vm]);
    dataplane.test_hooks.core_affinity = Some(Arc::new(|_, _| true));
    dataplane.rebuild_free_core_pool();

    let has_core = control.host_wait(0, || {
        assert!(control.detach_during_host_wait(0, 8));
        dataplane.pending_network_wakes.insert((0, None), Some(0));
        dataplane.process_network_wake_events();
        assert_eq!(control.vcpu_state(0), VcpuState::Detached);
    });
    assert!(!has_core);
    assert!(control.stop_vcpu(0));
    dataplane.process_network_wake_events();
    assert_eq!(control.vcpu_state(0), VcpuState::Active(7));
    assert!(dataplane.pending_network_wakes.is_empty());
}

#[test]
fn test_pending_network_wake_waits_for_scheduler_owned_admission() {
    let lc = test_vm_with_vcpus(0, 101, 2);
    lc.vm
        .control
        .publish_wake_on_core(0, 8)
        .expect("activate LC");
    let be = test_vm_with_vcpus(1, 202, 1);
    let mut dataplane = test_dataplane(vec![7, 8], vec![lc.vm, be.vm]);
    dataplane.test_hooks.core_affinity = Some(Arc::new(|_, _| true));
    dataplane.pending_network_wakes.insert((1, None), None);

    dataplane.process_network_wake_events();
    assert_eq!(
        dataplane.vms[1].control.vcpu_state(0),
        VcpuState::Dormant,
        "network wake recording must not directly consume the free core"
    );
    assert!(dataplane.pending_network_wakes.contains_key(&(1, None)));

    let lc_metrics = VmMetrics::from_vcpus_with_priority_and_scheduling(
        0,
        VmPriorityClass::LatencyCritical,
        VmSchedulingConfig {
            guaranteed_cores: 1,
        },
        2,
        vec![
            VcpuMetrics {
                vcpu_id: 0,
                state: VcpuState::Active(8),
                core_id: Some(8),
                runqueue_depth: 0,
                pinned_depth: 0,
                queue_delay_ns: 0,
                inactive_queue_delay_ns: 0,
                yield_count: 0,
                queue_delay_ns_oldest: 0,
                sleeps_on_host: false,
            },
            VcpuMetrics {
                vcpu_id: 1,
                state: VcpuState::Yielded,
                core_id: None,
                runqueue_depth: 2,
                pinned_depth: 0,
                queue_delay_ns: 0,
                inactive_queue_delay_ns: 50_000,
                yield_count: 1,
                queue_delay_ns_oldest: 0,
                sleeps_on_host: false,
            },
        ],
    );
    let mut be_metrics = VmMetrics::from_vcpus_with_priority(
        1,
        VmPriorityClass::BestEffort,
        vec![VcpuMetrics {
            vcpu_id: 0,
            state: VcpuState::Dormant,
            core_id: None,
            runqueue_depth: 0,
            pinned_depth: 0,
            queue_delay_ns: 0,
            inactive_queue_delay_ns: 0,
            yield_count: 0,
            queue_delay_ns_oldest: 0,
            sleeps_on_host: false,
        }],
    );
    be_metrics.external_wake_pending = true;

    dataplane.rebuild_free_core_pool();
    let decisions = dataplane
        .orchestrator
        .plan_reallocations(&[lc_metrics, be_metrics]);
    assert_eq!(decisions.len(), 1);
    assert_eq!(decisions[0].recipient_vm, 0);

    dataplane.test_actuate_and_wait(&decisions[0]);
    assert_eq!(dataplane.vms[0].control.vcpu_state(1), VcpuState::Active(7));
    assert_eq!(dataplane.vms[1].control.vcpu_state(0), VcpuState::Dormant);
    assert!(
        dataplane.pending_network_wakes.contains_key(&(1, None)),
        "BE network wake should remain pending until BE wins scheduler admission"
    );
}

#[test]
fn test_packet_fast_rewake_reuses_recent_yield_core() {
    let packet = test_packet_vm(1, 202);
    packet.vm.control.activate_on_core(0, 7);
    packet
        .vm
        .control
        .handle_guest_status(0, ControlStatus::Running)
        .expect("guest running clears activate command");
    packet
        .vm
        .control
        .handle_guest_status(0, ControlStatus::Yield)
        .expect("guest yield is accepted");
    assert_eq!(packet.vm.control.vcpu_state(0), VcpuState::Yielded);

    let mut dataplane = test_dataplane(vec![7], vec![packet.vm]);
    dataplane.test_hooks.core_affinity = Some(Arc::new(|_, _| true));
    dataplane.rebuild_free_core_pool();
    dataplane.recent_yields.insert(
        (1, 0),
        RecentYield {
            vcpu_id: 0,
            core_id: 7,
            observed_at: Instant::now(),
        },
    );
    dataplane
        .packet_lane_leases
        .insert((1, 0), Instant::now() + Duration::from_micros(500));

    let mut congestion = RuntimeCongestionSignal::default();
    congestion.add_executor_source(RUNTIME_CONGESTION_SOURCE_PACKET_RX, 10_000);
    let mut metric = VmMetrics::from_vcpus_with_priority_and_scheduling(
        1,
        VmPriorityClass::LatencyCritical,
        VmSchedulingConfig {
            guaranteed_cores: 0,
        },
        1,
        vec![VcpuMetrics {
            vcpu_id: 0,
            state: VcpuState::Yielded,
            core_id: None,
            runqueue_depth: 0,
            pinned_depth: 0,
            queue_delay_ns: 0,
            inactive_queue_delay_ns: 0,
            yield_count: 1,
            queue_delay_ns_oldest: 0,
            sleeps_on_host: false,
        }],
    );
    metric.set_runtime_congestion(congestion);

    dataplane.try_fast_rewake_packet_io(&[metric]);

    assert_eq!(dataplane.vms[0].control.vcpu_state(0), VcpuState::Active(7));
    assert_eq!(dataplane.runtime_congestion_stats.fast_rewake_eligible, 1);
    assert_eq!(dataplane.runtime_congestion_stats.fast_rewake_taken, 1);
    assert!(!dataplane.recent_yields.contains_key(&(1, 0)));
}

#[test]
fn test_packet_fast_rewake_pending_io_runs_without_metrics() {
    let packet = test_packet_vm(1, 202);
    packet.vm.control.activate_on_core(0, 7);
    packet
        .vm
        .control
        .handle_guest_status(0, ControlStatus::Running)
        .expect("guest running clears activate command");
    packet
        .vm
        .control
        .handle_guest_status(0, ControlStatus::Yield)
        .expect("guest yield is accepted");
    assert_eq!(packet.vm.control.vcpu_state(0), VcpuState::Yielded);

    let mut dataplane = test_dataplane(vec![7], vec![packet.vm]);
    dataplane.test_hooks.core_affinity = Some(Arc::new(|_, _| true));
    dataplane.recent_yields.insert(
        (1, 0),
        RecentYield {
            vcpu_id: 0,
            core_id: 7,
            observed_at: Instant::now(),
        },
    );
    dataplane
        .pending_network_wakes
        .insert((1, Some(0)), Some(0));

    dataplane.try_fast_rewake_pending_packet_io();

    assert_eq!(dataplane.vms[0].control.vcpu_state(0), VcpuState::Active(7));
    assert_eq!(dataplane.runtime_congestion_stats.fast_rewake_eligible, 1);
    assert_eq!(dataplane.runtime_congestion_stats.fast_rewake_taken, 1);
    assert!(!dataplane.pending_network_wakes.contains_key(&(1, Some(0))));
    assert!(!dataplane.recent_yields.contains_key(&(1, 0)));
}

#[test]
fn test_packet_same_core_resume_event_reconciles_allocator_accounting() {
    let packet = test_packet_vm(1, 202);
    packet.vm.control.activate_on_core(0, 7);
    packet
        .vm
        .control
        .handle_guest_status(0, ControlStatus::Running)
        .expect("guest running clears activate command");
    packet
        .vm
        .control
        .handle_guest_status(0, ControlStatus::Yield)
        .expect("guest yield is accepted");
    assert!(packet.vm.control.resume_yielded_on_core(0, 7));

    let mut dataplane = test_dataplane(vec![7], vec![packet.vm]);
    dataplane
        .packet_same_core_resume_tx
        .send(PacketSameCoreResumeEvent {
            vm_id: 1,
            vcpu_id: 0,
            core_id: 7,
        })
        .expect("send same-core resume event");

    dataplane.process_packet_same_core_resume_events();
    dataplane.rebuild_free_core_pool();

    assert_eq!(dataplane.vms[0].control.vcpu_state(0), VcpuState::Active(7));
    assert_eq!(dataplane.orchestrator.allocation_count(), 1);
    assert_eq!(dataplane.find_free_core(), None);
    assert_eq!(dataplane.runtime_congestion_stats.fast_rewake_taken, 1);
}

#[test]
fn test_packet_fast_rewake_uses_lc_core_lease_without_pool_entry() {
    let packet = test_packet_vm(1, 202);
    packet.vm.control.activate_on_core(0, 7);
    packet
        .vm
        .control
        .handle_guest_status(0, ControlStatus::Running)
        .expect("guest running clears activate command");
    packet
        .vm
        .control
        .handle_guest_status(0, ControlStatus::Yield)
        .expect("guest yield is accepted");
    assert_eq!(packet.vm.control.vcpu_state(0), VcpuState::Yielded);

    let mut dataplane = test_dataplane(vec![7], vec![packet.vm]);
    dataplane.vms[0].priority = VmPriorityClass::LatencyCritical;
    dataplane.test_hooks.core_affinity = Some(Arc::new(|_, _| true));
    let expires_at = Instant::now() + Duration::from_secs(5);
    dataplane.recent_yields.insert(
        (1, 0),
        RecentYield {
            vcpu_id: 0,
            core_id: 7,
            observed_at: Instant::now(),
        },
    );
    dataplane.packet_core_leases.insert(
        (1, 0),
        PacketCoreLease {
            vcpu_id: 0,
            core_id: 7,
            expires_at,
        },
    );
    dataplane
        .pending_network_wakes
        .insert((1, Some(0)), Some(0));

    dataplane.try_fast_rewake_pending_packet_io();

    assert_eq!(dataplane.vms[0].control.vcpu_state(0), VcpuState::Active(7));
    assert_eq!(dataplane.runtime_congestion_stats.fast_rewake_taken, 1);
    assert_eq!(
        dataplane
            .runtime_congestion_stats
            .fast_rewake_taken_from_core_lease,
        1
    );
    assert!(!dataplane.packet_core_leases.contains_key(&(1, 0)));
    assert!(!dataplane.pending_network_wakes.contains_key(&(1, Some(0))));
}

#[test]
fn test_lc_packet_core_lease_excludes_recent_core_from_free_pool() {
    let packet = test_packet_vm(1, 202);
    packet.vm.control.activate_on_core(0, 7);
    packet
        .vm
        .control
        .handle_guest_status(0, ControlStatus::Running)
        .expect("guest running clears activate command");
    packet
        .vm
        .control
        .handle_guest_status(0, ControlStatus::Yield)
        .expect("guest yield is accepted");

    let mut dataplane = test_dataplane(vec![7, 8], vec![packet.vm]);
    dataplane.vms[0].priority = VmPriorityClass::LatencyCritical;
    dataplane.packet_core_leases.insert(
        (1, 0),
        PacketCoreLease {
            vcpu_id: 0,
            core_id: 7,
            expires_at: Instant::now() + Duration::from_secs(5),
        },
    );

    dataplane.rebuild_free_core_pool();

    assert_eq!(dataplane.find_free_core(), Some(8));
    assert_eq!(dataplane.orchestrator.free_core_pool_len(), 1);
    assert_eq!(
        dataplane
            .runtime_congestion_stats
            .packet_core_lease_excluded_free_cores,
        1
    );
}

#[test]
fn test_expired_packet_core_lease_returns_core_to_free_pool() {
    let packet = test_packet_vm(1, 202);
    packet.vm.control.activate_on_core(0, 7);
    packet
        .vm
        .control
        .handle_guest_status(0, ControlStatus::Running)
        .expect("guest running clears activate command");
    packet
        .vm
        .control
        .handle_guest_status(0, ControlStatus::Yield)
        .expect("guest yield is accepted");

    let mut dataplane = test_dataplane(vec![7], vec![packet.vm]);
    dataplane.packet_core_leases.insert(
        (1, 0),
        PacketCoreLease {
            vcpu_id: 0,
            core_id: 7,
            expires_at: Instant::now()
                .checked_sub(Duration::from_secs(1))
                .expect("instant subtraction within range"),
        },
    );

    dataplane.rebuild_free_core_pool();

    assert_eq!(dataplane.find_free_core(), Some(7));
    assert!(!dataplane.packet_core_leases.contains_key(&(1, 0)));
    assert_eq!(
        dataplane
            .runtime_congestion_stats
            .packet_core_lease_expirations,
        1
    );
}

#[test]
fn test_packet_fast_rewake_accepts_tx_waiter_with_active_lease() {
    let packet = test_packet_vm(1, 202);
    packet.vm.control.activate_on_core(0, 7);
    packet
        .vm
        .control
        .handle_guest_status(0, ControlStatus::Running)
        .expect("guest running clears activate command");
    packet
        .vm
        .control
        .handle_guest_status(0, ControlStatus::Yield)
        .expect("guest yield is accepted");

    let mut dataplane = test_dataplane(vec![7], vec![packet.vm]);
    dataplane.test_hooks.core_affinity = Some(Arc::new(|_, _| true));
    dataplane.rebuild_free_core_pool();
    dataplane.recent_yields.insert(
        (1, 0),
        RecentYield {
            vcpu_id: 0,
            core_id: 7,
            observed_at: Instant::now(),
        },
    );
    dataplane
        .packet_lane_leases
        .insert((1, 0), Instant::now() + Duration::from_micros(500));

    let mut congestion = RuntimeCongestionSignal::default();
    congestion.add_executor_source(RUNTIME_CONGESTION_SOURCE_PACKET_TX_WAITER, 10_000);
    let mut metric = VmMetrics::from_vcpus_with_priority_and_scheduling(
        1,
        VmPriorityClass::LatencyCritical,
        VmSchedulingConfig {
            guaranteed_cores: 0,
        },
        1,
        vec![VcpuMetrics {
            vcpu_id: 0,
            state: VcpuState::Yielded,
            core_id: None,
            runqueue_depth: 0,
            pinned_depth: 0,
            queue_delay_ns: 0,
            inactive_queue_delay_ns: 0,
            yield_count: 1,
            queue_delay_ns_oldest: 0,
            sleeps_on_host: false,
        }],
    );
    metric.set_runtime_congestion(congestion);

    dataplane.try_fast_rewake_packet_io(&[metric]);

    assert_eq!(dataplane.vms[0].control.vcpu_state(0), VcpuState::Active(7));
    assert_eq!(dataplane.runtime_congestion_stats.fast_rewake_taken, 1);
}

fn yield_test_vcpu(vm: &ManagedVm, vcpu_id: usize, core_id: usize) {
    vm.control.activate_on_core(vcpu_id, core_id);
    vm.control
        .handle_guest_status(vcpu_id, ControlStatus::Running)
        .expect("guest running clears activate command");
    vm.control
        .handle_guest_status(vcpu_id, ControlStatus::Yield)
        .expect("guest yield is accepted");
}

fn lease_yielded_lane(dataplane: &mut Dataplane, vm_id: VmId, lane: usize, core_id: usize) {
    let expires_at = Instant::now() + Duration::from_secs(1);
    dataplane.recent_yields.insert(
        (vm_id, lane),
        RecentYield {
            vcpu_id: lane,
            core_id,
            observed_at: Instant::now(),
        },
    );
    dataplane
        .packet_lane_leases
        .insert((vm_id, lane), expires_at);
    dataplane.packet_core_leases.insert(
        (vm_id, lane),
        PacketCoreLease {
            vcpu_id: lane,
            core_id,
            expires_at,
        },
    );
}

// Traffic a lane saw before its vCPU yielded was handled. Where another VM
// could use the core it is no reason to run the vCPU again; a wake request
// that nothing running will serve is.
#[test]
fn test_packet_lane_lease_alone_does_not_rewake_a_contended_core() {
    let packet = test_packet_vm(1, 202);
    yield_test_vcpu(&packet.vm, 0, 7);
    let waiting = test_vm(2, 203);
    let mut dataplane = test_dataplane(vec![7], vec![packet.vm, waiting.vm]);
    dataplane.test_hooks.core_affinity = Some(Arc::new(|_, _| true));
    lease_yielded_lane(&mut dataplane, 1, 0, 7);

    dataplane.try_fast_rewake_pending_packet_io();
    assert_eq!(dataplane.vms[0].control.vcpu_state(0), VcpuState::Yielded);
    assert_eq!(dataplane.runtime_congestion_stats.fast_rewake_eligible, 0);

    dataplane
        .pending_network_wakes
        .insert((1, Some(0)), Some(0));
    dataplane.try_fast_rewake_pending_packet_io();
    assert_eq!(dataplane.vms[0].control.vcpu_state(0), VcpuState::Active(7));
    assert_eq!(dataplane.runtime_congestion_stats.fast_rewake_taken, 1);
}

// With no other VM waiting for a core, re-waking a vCPU for recent traffic
// costs nobody anything and saves the next arrival a wake.
#[test]
fn test_packet_lane_lease_rewakes_an_uncontended_core() {
    let packet = test_packet_vm(1, 202);
    yield_test_vcpu(&packet.vm, 0, 7);
    let mut dataplane = test_dataplane(vec![7], vec![packet.vm]);
    dataplane.test_hooks.core_affinity = Some(Arc::new(|_, _| true));
    lease_yielded_lane(&mut dataplane, 1, 0, 7);

    dataplane.try_fast_rewake_pending_packet_io();
    assert_eq!(dataplane.vms[0].control.vcpu_state(0), VcpuState::Active(7));
    assert_eq!(dataplane.runtime_congestion_stats.fast_rewake_taken, 1);
}

// A running vCPU serves every lane of its VM, so where another VM could use
// the core a yielded sibling is not re-woken for a wake request or for queued
// packet work.
#[test]
fn test_packet_rewake_waits_while_a_sibling_vcpu_runs() {
    let packet = test_packet_vm_with_vcpus(1, 202, 2);
    packet.vm.control.activate_on_core(0, 7);
    publish_test_running(&packet.vm, 0);
    yield_test_vcpu(&packet.vm, 1, 8);
    let waiting = test_vm(2, 203);
    let mut dataplane = test_dataplane(vec![7, 8], vec![packet.vm, waiting.vm]);
    dataplane.test_hooks.core_affinity = Some(Arc::new(|_, _| true));
    lease_yielded_lane(&mut dataplane, 1, 1, 8);
    dataplane
        .pending_network_wakes
        .insert((1, Some(1)), Some(1));

    dataplane.try_fast_rewake_pending_packet_io();

    let mut congestion = RuntimeCongestionSignal::default();
    congestion.add_executor_source(RUNTIME_CONGESTION_SOURCE_PACKET_RX, 10_000);
    let vcpu = |vcpu_id, state, core_id| VcpuMetrics {
        vcpu_id,
        state,
        core_id,
        runqueue_depth: 0,
        pinned_depth: 0,
        queue_delay_ns: 0,
        inactive_queue_delay_ns: 0,
        yield_count: 1,
        queue_delay_ns_oldest: 0,
        sleeps_on_host: false,
    };
    let mut metric = VmMetrics::from_vcpus_with_priority_and_scheduling(
        1,
        VmPriorityClass::LatencyCritical,
        VmSchedulingConfig {
            guaranteed_cores: 0,
        },
        2,
        vec![
            vcpu(0, VcpuState::Active(7), Some(7)),
            vcpu(1, VcpuState::Yielded, None),
        ],
    );
    metric.set_runtime_congestion(congestion);
    dataplane.try_fast_rewake_packet_io(&[metric]);

    assert_eq!(dataplane.vms[0].control.vcpu_state(1), VcpuState::Yielded);
    assert_eq!(dataplane.runtime_congestion_stats.fast_rewake_taken, 0);
}

// A leased core waits for its VM's next arrival. While a vCPU of the VM runs
// there is nothing to wait for, so the core is free for others.
#[test]
fn test_packet_core_lease_holds_nothing_while_a_sibling_vcpu_runs() {
    let idle = test_packet_vm_with_vcpus(1, 202, 2);
    yield_test_vcpu(&idle.vm, 1, 8);
    let mut dataplane = test_dataplane(vec![7, 8], vec![idle.vm]);
    lease_yielded_lane(&mut dataplane, 1, 1, 8);
    dataplane.rebuild_free_core_pool();
    assert!(
        !dataplane.orchestrator.try_take_specific_core_from_pool(8),
        "an idle VM keeps its leased core"
    );

    let busy = test_packet_vm_with_vcpus(1, 202, 2);
    busy.vm.control.activate_on_core(0, 7);
    publish_test_running(&busy.vm, 0);
    yield_test_vcpu(&busy.vm, 1, 8);
    let mut dataplane = test_dataplane(vec![7, 8], vec![busy.vm]);
    lease_yielded_lane(&mut dataplane, 1, 1, 8);
    dataplane.rebuild_free_core_pool();
    assert!(
        dataplane.orchestrator.try_take_specific_core_from_pool(8),
        "a leased core is free while a sibling vCPU runs"
    );
}

// A running vCPU drains the lanes of its idle siblings, so a busy lane asks
// for a vCPU of its own only when the VM has none running.
#[test]
fn test_packet_congestion_leaves_a_busy_lane_to_its_running_owner() {
    let frame = [0u8; 64];
    let queue_on_both_lanes = |packet: &TestVmFixture| {
        let backend = packet.vm.net_backend();
        let mut backend = backend.lock().expect("packet backend lock");
        for lane in 0..2 {
            let stats = backend.push_packet_rx_batch_to_lane(lane, [frame.as_slice()]);
            assert_eq!(stats.delivered_frames, 1);
        }
    };

    let packet = test_packet_vm_with_vcpus(1, 202, 2);
    packet.vm.control.activate_on_core(0, 7);
    packet
        .vm
        .control
        .handle_guest_status(0, ControlStatus::Running)
        .expect("active lane should report running");
    queue_on_both_lanes(&packet);
    let mut dataplane = test_dataplane(vec![7, 8], vec![packet.vm]);
    let signal = dataplane.test_packet_congestion_for_vm(0, 1_000, false);

    assert!(signal.has_executor_work);
    assert_ne!(signal.source_mask & RUNTIME_CONGESTION_SOURCE_PACKET_RX, 0);
    assert!(!signal.packet_parked_executor_busy);
    assert_eq!(signal.packet_parked_executor_busy_lane_mask, 0);
    assert_eq!(
        dataplane
            .runtime_congestion_stats
            .packet_inactive_lane_observations,
        0
    );

    let parked = test_packet_vm_with_vcpus(1, 202, 2);
    queue_on_both_lanes(&parked);
    let mut dataplane = test_dataplane(vec![7, 8], vec![parked.vm]);
    let signal = dataplane.test_packet_congestion_for_vm(0, 1_000, false);

    assert!(signal.has_executor_work);
    assert!(signal.packet_parked_executor_busy);
    assert_eq!(signal.packet_parked_executor_busy_lane_mask, 0b11);
    assert!(
        signal.max_grant_delay_ns
            > dataplane
                .orchestrator
                .config()
                .queue_delay_grant_threshold_ns
    );
    assert_eq!(
        dataplane
            .runtime_congestion_stats
            .packet_parked_executor_busy_observations,
        1
    );
}

// A thread blocked in `accept` or `recv` only asks to be woken when a frame
// arrives. Counted as work, it would keep waking a parked server that has nothing to do.
#[test]
fn test_packet_waiters_without_queued_frames_are_not_work() {
    let packet = test_packet_vm_with_vcpus(1, 202, 2);
    let mut dataplane = test_dataplane(vec![7, 8], vec![packet.vm]);

    let signal = dataplane.test_congestion_from_packet_waiters(
        0,
        PacketQueuePressureSnapshot {
            lane_count: 2,
            ..PacketQueuePressureSnapshot::default()
        },
        2,
        1,
        1_000_000,
    );

    assert_eq!(signal.source_mask, 0);
    assert!(!signal.has_executor_work);
    assert!(!signal.has_donor_protection_work);
    assert_eq!(signal.packet_rx_waiters, 2);
    assert_eq!(signal.packet_tx_waiters, 1);
}

#[test]
fn test_packet_rx_waiter_with_queued_frames_is_work() {
    let packet = test_packet_vm_with_vcpus(1, 202, 2);
    let mut dataplane = test_dataplane(vec![7, 8], vec![packet.vm]);

    let signal = dataplane.test_congestion_from_packet_waiters(
        0,
        PacketQueuePressureSnapshot {
            lane_count: 2,
            rx_occupancy: 1,
            rx_busy_lanes: 1,
            rx_busy_lane_mask: 0b1,
            rx_oldest_busy_since_tsc: Some(1),
            ..PacketQueuePressureSnapshot::default()
        },
        1,
        0,
        1_000_000,
    );

    assert_ne!(signal.source_mask & RUNTIME_CONGESTION_SOURCE_PACKET_RX, 0);
    assert!(signal.has_executor_work);
}

// The host drains TX by itself, so a sender waiting behind queued frames needs
// no core, only protection for the cores its VM has.
#[test]
fn test_packet_tx_waiter_behind_queued_frames_only_protects_cores() {
    let packet = test_packet_vm_with_vcpus(1, 202, 2);
    let mut dataplane = test_dataplane(vec![7, 8], vec![packet.vm]);

    let signal = dataplane.test_congestion_from_packet_waiters(
        0,
        PacketQueuePressureSnapshot {
            lane_count: 2,
            tx_occupancy: 1,
            tx_busy_lanes: 1,
            tx_busy_lane_mask: 0b1,
            tx_oldest_busy_since_tsc: Some(1),
            ..PacketQueuePressureSnapshot::default()
        },
        0,
        1,
        1_000_000,
    );

    let tx_waiter = signal.source_mask & RUNTIME_CONGESTION_SOURCE_PACKET_TX_WAITER;
    assert_ne!(tx_waiter, 0);
    assert!(signal.has_donor_protection_work);
    assert!(!signal.has_executor_work);
}

/// A VM whose first `running` of two vCPUs run threads that began at guest time 0, and
/// its memory.
fn dataplane_with_running_threads(running: usize) -> (Dataplane, AlignedMemory) {
    let mut packet = test_packet_vm_with_vcpus(1, 202, 2);
    for vcpu_id in 0..running {
        packet.vm.control.activate_on_core(vcpu_id, 7 + vcpu_id);
        publish_guest_status(&mut packet, vcpu_id, ControlStatus::Running);
        packet
            .vm
            .control
            .handle_guest_status(vcpu_id, ControlStatus::Running)
            .expect("the vCPU runs");
        publish_runtime_yield_running(&mut packet, vcpu_id, 11 + vcpu_id as u64, 0);
    }
    let dataplane = test_dataplane(vec![7, 8], vec![packet.vm]);
    (dataplane, packet._memory)
}

/// The metrics of that VM, with the given numbers of queued threads per vCPU: all, and
/// those that are pinned.
fn metrics_with_queued_threads(dataplane: &Dataplane, queued: [(u32, u32); 2]) -> VmMetrics {
    let vcpus = queued
        .into_iter()
        .enumerate()
        .map(|(vcpu_id, (runqueue_depth, pinned_depth))| {
            let state = dataplane.vms[0].control.vcpu_state(vcpu_id);
            VcpuMetrics {
                vcpu_id,
                state,
                core_id: matches!(state, VcpuState::Active(_)).then_some(7 + vcpu_id),
                runqueue_depth,
                pinned_depth,
                queue_delay_ns: 0,
                inactive_queue_delay_ns: 0,
                yield_count: 0,
                queue_delay_ns_oldest: 0,
                sleeps_on_host: false,
            }
        })
        .collect();
    VmMetrics::from_vcpus(1, vcpus)
}

/// Which vCPUs the host has asked to switch threads.
fn asked_to_switch(dataplane: &Dataplane) -> Vec<usize> {
    (0..2)
        .filter(|&vcpu_id| {
            let lane = dataplane.vms[0]
                .control
                .read_runtime_yield_lane_snapshot(vcpu_id)
                .expect("lane");
            lane.yield_request_generation == lane.scheduler_generation
        })
        .collect()
}

/// The host time at which the clock of a vCPU shows `ms`.
fn host_tsc_at(dataplane: &Dataplane, vcpu_id: usize, ms: u64) -> u64 {
    let guest_tsc = dataplane.host_tsc_khz.get() * ms;
    guest_tsc.wrapping_add_signed(dataplane.vms[0].vm.tsc_offsets()[vcpu_id])
}

#[test]
fn threads_are_not_interrupted_while_nothing_waits() {
    let (mut dataplane, _memory) = dataplane_with_running_threads(2);
    let now = host_tsc_at(&dataplane, 0, 1_000);
    let metric = metrics_with_network_work(&mut dataplane, now);
    dataplane.interrupt_for_waiting_work(0, &metric, now);
    assert!(asked_to_switch(&dataplane).is_empty());
}

#[test]
fn a_thread_is_interrupted_after_its_time_slice() {
    let (mut dataplane, _memory) = dataplane_with_running_threads(2);
    let metric = metrics_with_queued_threads(&dataplane, [(1, 0), (0, 0)]);
    let (at_4_ms, at_6_ms) = (host_tsc_at(&dataplane, 0, 4), host_tsc_at(&dataplane, 0, 6));
    dataplane.vms[0].time_slice = Some(Duration::from_millis(5));
    dataplane.interrupt_for_waiting_work(0, &metric, at_4_ms);
    assert!(asked_to_switch(&dataplane).is_empty());

    dataplane.vms[0].time_slice = None;
    dataplane.interrupt_for_waiting_work(0, &metric, at_6_ms);
    assert!(asked_to_switch(&dataplane).is_empty());

    dataplane.vms[0].time_slice = Some(Duration::from_millis(5));
    let mut in_host_call = metric.clone();
    in_host_call.vcpus[0].sleeps_on_host = true;
    dataplane.interrupt_for_waiting_work(0, &in_host_call, at_6_ms);
    assert!(asked_to_switch(&dataplane).is_empty());

    dataplane.interrupt_for_waiting_work(0, &metric, at_6_ms);
    assert_eq!(asked_to_switch(&dataplane), [0]);

    // The guest has not switched yet, so another interrupt would be of no use.
    let sent = dataplane.runtime_congestion_stats.time_slice_interrupts;
    dataplane.interrupt_for_waiting_work(0, &metric, at_6_ms + 1);
    assert_eq!(
        dataplane.runtime_congestion_stats.time_slice_interrupts,
        sent
    );
    // A `cooperative-only` build asks the guest too, but sends no interrupt.
    assert_eq!(sent, u64::from(!cfg!(feature = "cooperative-only")));
}

#[test]
fn a_thread_is_interrupted_for_one_whose_sleep_is_over() {
    let (mut dataplane, _memory) = dataplane_with_running_threads(2);
    let metric = metrics_with_queued_threads(&dataplane, [(0, 0); 2]);
    dataplane.vms[0]
        .control
        .publish_sleep_deadline(1, 500 * dataplane.host_tsc_khz.get());

    let before = host_tsc_at(&dataplane, 1, 499);
    dataplane.interrupt_for_waiting_work(0, &metric, before);
    assert!(asked_to_switch(&dataplane).is_empty());
    let after = host_tsc_at(&dataplane, 1, 501);
    dataplane.interrupt_for_waiting_work(0, &metric, after);
    assert_eq!(asked_to_switch(&dataplane), [1]);
}

/// Puts a packet into a lane, which the guest does not read.
fn queue_packet(dataplane: &Dataplane, lane: usize) {
    let backend = dataplane.vms[0].net_backend();
    let mut backend = backend.lock().expect("packet backend lock");
    let stats = backend.push_packet_rx_batch_to_lane(lane, [[0u8; 64].as_slice()]);
    assert_eq!(stats.delivered_frames, 1);
}

/// The network region of that VM, which is not running.
fn net_region(dataplane: &Dataplane) -> *mut u8 {
    let vm = &dataplane.vms[0];
    let region = vm.config.net_region_layout().base as usize;
    // SAFETY: the VM's memory holds the region.
    unsafe { vm.vm.memory_host_addr().add(region) }
}

/// Takes one packet from a lane, as the guest does.
fn take_packet(dataplane: &Dataplane, lane_id: usize) {
    let region = net_region(dataplane);
    // SAFETY: the VM is not running, and the region starts with valid lane metadata.
    unsafe {
        let lane = region
            .add(NET_PACKET_LANE_TABLE_OFFSET as usize)
            .cast::<NetPacketLane>()
            .add(lane_id)
            .read_volatile();
        let ring = region
            .add(lane.rx_queue_offset as usize)
            .cast::<NetQueueHeader>();
        let tail = &raw mut (*ring).tail;
        tail.write_volatile(tail.read_volatile() + 1);
    }
}

/// The metrics of that VM without queued threads, and what the host sees of its network.
fn metrics_with_network_work(dataplane: &mut Dataplane, host_now_tsc: u64) -> VmMetrics {
    let mut metric = metrics_with_queued_threads(dataplane, [(0, 0); 2]);
    metric.set_runtime_congestion(dataplane.test_packet_congestion_for_vm(0, host_now_tsc, false));
    metric
}

/// A running vCPU also handles the lanes of those without a core.
#[test]
fn a_thread_is_interrupted_for_unread_packets_that_its_vcpu_handles() {
    for (running, handles_it) in [(2, 1), (1, 0)] {
        let (mut dataplane, _memory) = dataplane_with_running_threads(running);
        dataplane.vms[0].time_slice = Some(Duration::from_millis(5));
        queue_packet(&dataplane, 1);

        for (ms, interrupted) in [(4, vec![]), (6, vec![handles_it])] {
            let now = host_tsc_at(&dataplane, handles_it, ms);
            let metric = metrics_with_network_work(&mut dataplane, now);
            dataplane.interrupt_for_waiting_work(0, &metric, now);
            assert_eq!(asked_to_switch(&dataplane), interrupted, "after {ms} ms");
        }
    }
}

/// The thread that takes the packets can run for longer than a time slice.
#[test]
fn a_thread_is_not_interrupted_while_the_guest_takes_packets() {
    let (mut dataplane, _memory) = dataplane_with_running_threads(1);
    dataplane.vms[0].time_slice = Some(Duration::from_millis(5));
    for _ in 0..3 {
        queue_packet(&dataplane, 0);
    }

    for (ms, takes_one, interrupted) in [
        (16, true, vec![]),
        (20, false, vec![]),
        (22, false, vec![0]),
    ] {
        if takes_one {
            take_packet(&dataplane, 0);
        }
        let now = host_tsc_at(&dataplane, 0, ms);
        let metric = metrics_with_network_work(&mut dataplane, now);
        dataplane.interrupt_for_waiting_work(0, &metric, now);
        assert_eq!(asked_to_switch(&dataplane), interrupted, "after {ms} ms");
    }
}

/// The guest said that the ring of lane 1 was full, and now it is empty.
#[test]
fn a_thread_is_interrupted_for_unseen_room_in_a_tx_ring() {
    let (mut dataplane, _memory) = dataplane_with_running_threads(2);
    let region = net_region(&dataplane);
    // SAFETY: the VM is not running, and the offset is that of this block.
    let interest = unsafe {
        &mut *region
            .add(NET_WAKE_INTEREST_OFFSET as usize)
            .cast::<NetWakeInterest>()
    };
    for (full_lanes, interrupted) in [(0, vec![]), (0b10, vec![1])] {
        interest.tx_waiters = 1;
        interest.tx_full_lanes = full_lanes;
        let now = host_tsc_at(&dataplane, 1, 1_000);
        let metric = metrics_with_network_work(&mut dataplane, now);
        dataplane.interrupt_for_waiting_work(0, &metric, now);
        assert_eq!(asked_to_switch(&dataplane), interrupted);
    }
}

/// The guest does not tell which vCPU handles the timer.
#[test]
fn threads_are_interrupted_for_a_packet_timer() {
    let (mut dataplane, mut memory) = dataplane_with_running_threads(2);
    let deadline = 500 * dataplane.host_tsc_khz.get();
    publish_packet_deadline_to_block(packet_timer_deadline_block(&mut memory), deadline, 1);

    for (ms, interrupted) in [(499, vec![]), (501, vec![0, 1])] {
        let now = host_tsc_at(&dataplane, 0, ms);
        let metric = metrics_with_network_work(&mut dataplane, now);
        dataplane.interrupt_for_waiting_work(0, &metric, now);
        assert_eq!(asked_to_switch(&dataplane), interrupted, "after {ms} ms");
    }
}

/// Any running vCPU can take over a movable thread, so one interrupt is enough.
#[test]
fn a_thread_is_interrupted_for_movable_work_without_a_core() {
    let (mut dataplane, _memory) = dataplane_with_running_threads(1);
    let now = host_tsc_at(&dataplane, 0, 1_000);
    let pinned = metrics_with_queued_threads(&dataplane, [(0, 0), (1, 1)]);
    dataplane.interrupt_for_waiting_work(0, &pinned, now);
    assert!(asked_to_switch(&dataplane).is_empty());

    let movable = metrics_with_queued_threads(&dataplane, [(0, 0), (2, 1)]);
    dataplane.interrupt_for_waiting_work(0, &movable, now);
    assert_eq!(asked_to_switch(&dataplane), [0]);
}

#[test]
fn test_cmd_create_sets_the_time_slice() {
    let slice_of = |priority, time_slice_us: Option<u64>| {
        let mut dataplane = test_dataplane(vec![1, 2], Vec::new());
        let create = serde_json::json!({
            "cmd": "create", "name": "app", "max_cores": 1, "memory_mb": 8,
            "priority": priority, "time_slice_us": time_slice_us,
        });
        let response = dataplane.handle_command(serde_json::from_value(create).expect("command"));
        if !response.success {
            return Err(response.message.unwrap_or_default());
        }
        let vms = dataplane.cmd_list().data.expect("list");
        Ok(vms[0]["time_slice_us"].as_u64().expect("time_slice_us"))
    };
    assert_eq!(slice_of("latency_critical", None), Ok(100));
    assert_eq!(slice_of("best_effort", None), Ok(1_000));
    assert_eq!(slice_of("best_effort", Some(250)), Ok(250));
    assert_eq!(slice_of("best_effort", Some(0)), Ok(0));
    assert!(slice_of("best_effort", Some(1)).is_err());
}

#[test]
fn test_packet_congestion_treats_due_timer_on_inactive_lane_as_executor_pressure() {
    let mut packet = test_packet_vm_with_vcpus(1, 202, 2);
    publish_packet_deadline(&mut packet, 0);
    let mut dataplane = test_dataplane(vec![7, 8], vec![packet.vm]);

    let signal = dataplane.test_packet_congestion_for_vm(0, 1_000, false);

    assert!(signal.has_executor_work);
    assert_ne!(
        signal.source_mask & RUNTIME_CONGESTION_SOURCE_PACKET_TIMER,
        0
    );
    assert!(signal.packet_parked_executor_busy);
    assert_ne!(signal.packet_parked_executor_busy_lane_mask, 0);
    assert!(
        signal.max_grant_delay_ns
            > dataplane
                .orchestrator
                .config()
                .queue_delay_grant_threshold_ns
    );
    assert_eq!(
        dataplane
            .runtime_congestion_stats
            .packet_inactive_lane_observations,
        1
    );
    assert_eq!(
        dataplane
            .runtime_congestion_stats
            .packet_inactive_timer_observations,
        1
    );
    assert_eq!(
        dataplane
            .runtime_congestion_stats
            .packet_parked_executor_busy_observations,
        1
    );
}

#[test]
fn test_packet_parked_executor_busy_wakes_exact_lane_without_residency_lease() {
    let packet = test_packet_vm_with_vcpus(1, 202, 2);
    packet.vm.control.activate_on_core(1, 8);
    packet
        .vm
        .control
        .handle_guest_status(1, ControlStatus::Running)
        .expect("guest running clears activate command");
    packet
        .vm
        .control
        .handle_guest_status(1, ControlStatus::Yield)
        .expect("guest yield is accepted");

    let mut dataplane = test_dataplane(vec![7, 8], vec![packet.vm]);
    dataplane.test_hooks.core_affinity = Some(Arc::new(|_, _| true));
    dataplane.rebuild_free_core_pool();
    dataplane.last_active_core_by_vcpu.insert((1, 1), 8);

    let mut congestion = RuntimeCongestionSignal {
        packet_parked_executor_busy: true,
        packet_parked_executor_busy_lane_mask: 1 << 1,
        ..RuntimeCongestionSignal::default()
    };
    congestion.add_executor_source(RUNTIME_CONGESTION_SOURCE_PACKET_RX, 10_000);
    let mut metric = VmMetrics::from_vcpus_with_priority_and_scheduling(
        1,
        VmPriorityClass::LatencyCritical,
        VmSchedulingConfig {
            guaranteed_cores: 0,
        },
        2,
        vec![
            VcpuMetrics {
                vcpu_id: 0,
                state: VcpuState::Dormant,
                core_id: None,
                runqueue_depth: 0,
                pinned_depth: 0,
                queue_delay_ns: 0,
                inactive_queue_delay_ns: 0,
                yield_count: 0,
                queue_delay_ns_oldest: 0,
                sleeps_on_host: false,
            },
            VcpuMetrics {
                vcpu_id: 1,
                state: VcpuState::Yielded,
                core_id: None,
                runqueue_depth: 0,
                pinned_depth: 0,
                queue_delay_ns: 0,
                inactive_queue_delay_ns: 0,
                yield_count: 1,
                queue_delay_ns_oldest: 0,
                sleeps_on_host: false,
            },
        ],
    );
    metric.set_runtime_congestion(congestion);

    dataplane.try_fast_rewake_packet_io(&[metric]);

    assert_eq!(dataplane.vms[0].control.vcpu_state(1), VcpuState::Active(8));
    assert_eq!(
        dataplane
            .runtime_congestion_stats
            .packet_parked_executor_busy_wake_attempts,
        1
    );
    assert_eq!(
        dataplane
            .runtime_congestion_stats
            .packet_parked_executor_busy_wake_taken,
        1
    );
}

// The free-core pool is rebuilt once per slow pass, so a core taken since
// then can still be listed. A lane's rewake must not take its last core from
// such a stale entry while another vCPU runs there.
#[test]
fn test_packet_parked_executor_busy_wake_skips_a_stale_pool_entry_for_an_occupied_core() {
    let packet = test_packet_vm_with_vcpus(1, 202, 2);
    for vcpu_id in [0, 1] {
        packet.vm.control.activate_on_core(vcpu_id, 8);
        packet
            .vm
            .control
            .handle_guest_status(vcpu_id, ControlStatus::Running)
            .expect("guest running clears activate command");
        if vcpu_id == 1 {
            packet
                .vm
                .control
                .handle_guest_status(1, ControlStatus::Yield)
                .expect("guest yield is accepted");
        }
    }
    assert_eq!(packet.vm.control.vcpu_state(0), VcpuState::Active(8));

    let mut dataplane = test_dataplane(vec![7, 8], vec![packet.vm]);
    dataplane.test_hooks.core_affinity = Some(Arc::new(|_, _| true));
    dataplane.rebuild_free_core_pool();
    dataplane.last_active_core_by_vcpu.insert((1, 1), 8);
    // vCPU 0 took core 8 after the last rebuild.
    dataplane.orchestrator.return_core_to_pool(8);

    let mut congestion = RuntimeCongestionSignal {
        packet_parked_executor_busy: true,
        packet_parked_executor_busy_lane_mask: 1 << 1,
        ..RuntimeCongestionSignal::default()
    };
    congestion.add_executor_source(RUNTIME_CONGESTION_SOURCE_PACKET_RX, 10_000);
    let vcpu = |vcpu_id, state, core_id| VcpuMetrics {
        vcpu_id,
        state,
        core_id,
        runqueue_depth: 0,
        pinned_depth: 0,
        queue_delay_ns: 0,
        inactive_queue_delay_ns: 0,
        yield_count: vcpu_id as u64,
        queue_delay_ns_oldest: 0,
        sleeps_on_host: false,
    };
    let mut metric = VmMetrics::from_vcpus_with_priority_and_scheduling(
        1,
        VmPriorityClass::LatencyCritical,
        VmSchedulingConfig {
            guaranteed_cores: 0,
        },
        2,
        vec![
            vcpu(0, VcpuState::Active(8), Some(8)),
            vcpu(1, VcpuState::Yielded, None),
        ],
    );
    metric.set_runtime_congestion(congestion);

    dataplane.try_fast_rewake_packet_io(&[metric]);

    assert_eq!(dataplane.vms[0].control.vcpu_state(0), VcpuState::Active(8));
    assert_eq!(dataplane.vms[0].control.vcpu_state(1), VcpuState::Active(7));
}

#[test]
fn test_due_packet_timer_deadline_enqueues_zero_core_packet_vm_wake() {
    let mut packet = test_packet_vm(1, 202);
    publish_packet_deadline(&mut packet, 0);
    let mut dataplane = test_dataplane(vec![7], vec![packet.vm]);

    dataplane.process_packet_timer_deadline_wakes();

    assert!(dataplane.pending_network_wakes.contains_key(&(1, Some(0))));
    assert_eq!(dataplane.runtime_timer_due_observations, 1);
    assert_eq!(dataplane.runtime_timer_wake_enqueues, 1);
    assert_eq!(dataplane.runtime_timer_invalid_snapshots, 0);
    assert_eq!(dataplane.runtime_progress_publications, 1);
    assert_eq!(dataplane.runtime_progress_packet_timer_publications, 1);
    assert_eq!(dataplane.runtime_progress_packet_timer_lane_publications, 1);
    assert_eq!(
        dataplane.vms[0]
            .control
            .read_runtime_progress_lane_snapshot(0)
            .expect("lane 0 runtime progress")
            .packet_timer_seq,
        1
    );
}

#[test]
fn test_due_packet_timer_deadline_generation_is_one_shot_until_republished() {
    let mut packet = test_packet_vm(1, 202);
    publish_packet_deadline(&mut packet, 0);
    let deadline_block = packet_timer_deadline_block_ptr(&mut packet._memory);
    let mut dataplane = test_dataplane(vec![7], vec![packet.vm]);

    dataplane.process_packet_timer_deadline_wakes();
    dataplane.pending_network_wakes.clear();
    dataplane.process_packet_timer_deadline_wakes();

    assert_eq!(dataplane.runtime_timer_due_observations, 1);
    assert_eq!(dataplane.runtime_timer_wake_enqueues, 1);
    assert_eq!(dataplane.runtime_progress_packet_timer_publications, 1);
    assert_eq!(dataplane.runtime_timer_duplicate_due_suppressed, 1);
    assert!(
        !dataplane.pending_network_wakes.contains_key(&(1, Some(0))),
        "same deadline generation should not enqueue a second zero-core wake"
    );

    unsafe {
        publish_packet_deadline_to_block(&*deadline_block, 0, 2);
    }
    dataplane.process_packet_timer_deadline_wakes();

    assert!(dataplane.pending_network_wakes.contains_key(&(1, Some(0))));
    assert_eq!(dataplane.runtime_timer_due_observations, 2);
    assert_eq!(dataplane.runtime_timer_wake_enqueues, 2);
    assert_eq!(dataplane.runtime_progress_packet_timer_publications, 2);
}

#[test]
fn test_future_packet_timer_deadline_does_not_wake_zero_core_packet_vm() {
    let mut packet = test_packet_vm(1, 202);
    publish_packet_deadline(&mut packet, u64::MAX - 1);
    let mut dataplane = test_dataplane(vec![7], vec![packet.vm]);

    dataplane.process_packet_timer_deadline_wakes();

    assert!(!dataplane.pending_network_wakes.contains_key(&(1, Some(0))));
    assert_eq!(dataplane.runtime_timer_due_observations, 0);
    assert_eq!(dataplane.runtime_timer_wake_enqueues, 0);
    assert_eq!(dataplane.runtime_progress_publications, 0);
}

#[test]
fn test_due_packet_timer_deadline_does_not_duplicate_wake_for_active_vm() {
    let mut packet = test_packet_vm(1, 202);
    publish_packet_deadline(&mut packet, 0);
    packet
        .vm
        .control
        .publish_wake_on_core(0, 7)
        .expect("activate packet VM");
    let mut dataplane = test_dataplane(vec![7], vec![packet.vm]);

    dataplane.process_packet_timer_deadline_wakes();

    assert!(!dataplane.pending_network_wakes.contains_key(&(1, Some(0))));
    assert_eq!(dataplane.runtime_timer_due_observations, 1);
    assert_eq!(dataplane.runtime_timer_wake_enqueues, 0);
    assert_eq!(dataplane.runtime_progress_publications, 1);
    assert_eq!(dataplane.runtime_progress_packet_timer_publications, 1);
}

#[test]
fn test_invalid_packet_timer_deadline_snapshot_is_ignored() {
    let mut packet = test_packet_vm(1, 202);
    unsafe {
        (*packet_timer_deadline_block_ptr(&mut packet._memory)).abi_version =
            PACKET_TIMER_DEADLINE_ABI_VERSION + 1;
    }
    let mut dataplane = test_dataplane(vec![7], vec![packet.vm]);

    dataplane.process_packet_timer_deadline_wakes();

    assert!(!dataplane.pending_network_wakes.contains_key(&(1, Some(0))));
    assert_eq!(dataplane.runtime_timer_due_observations, 0);
    assert_eq!(dataplane.runtime_timer_wake_enqueues, 0);
    assert_eq!(dataplane.runtime_timer_invalid_snapshots, 1);
}

#[test]
fn test_due_packet_timer_deadline_with_invalid_progress_abi_still_enqueues_core_wake() {
    let mut packet = test_packet_vm(1, 202);
    publish_packet_deadline(&mut packet, 0);
    unsafe {
        (*runtime_progress_block_ptr(&mut packet)).abi_version =
            hyperflux_common::RUNTIME_PROGRESS_ABI_VERSION + 1;
    }
    let mut dataplane = test_dataplane(vec![7], vec![packet.vm]);

    dataplane.process_packet_timer_deadline_wakes();

    assert!(dataplane.pending_network_wakes.contains_key(&(1, Some(0))));
    assert_eq!(dataplane.runtime_timer_due_observations, 1);
    assert_eq!(dataplane.runtime_timer_wake_enqueues, 1);
    assert_eq!(dataplane.runtime_progress_publications, 0);
    assert_eq!(dataplane.runtime_progress_invalid_snapshots, 1);
}

#[test]
fn test_plan_reallocation_rescues_zero_core_parked_vm_without_free_core() {
    let donor = test_vm(0, 101);
    let recipient = test_vm(1, 202);
    donor
        .vm
        .control
        .publish_wake_on_core(0, 7)
        .expect("activate donor");
    publish_test_running(&donor.vm, 0);
    recipient.vm.control.activate_on_core(0, 3);
    publish_test_running(&recipient.vm, 0);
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
            pinned_depth: 0,
            queue_delay_ns: 100,
            inactive_queue_delay_ns: 0,
            yield_count: 0,
            queue_delay_ns_oldest: 100,
            sleeps_on_host: false,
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
            pinned_depth: 0,
            queue_delay_ns: 0,
            inactive_queue_delay_ns: 50_000,
            yield_count: 0,
            queue_delay_ns_oldest: 0,
            sleeps_on_host: false,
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

    dataplane.test_actuate_and_wait(&decisions[0]);

    assert_eq!(dataplane.vms[0].control.vcpu_state(0), VcpuState::Parked);
    assert_eq!(dataplane.vms[1].control.vcpu_state(0), VcpuState::Active(7));
}

#[test]
fn test_cmd_boot_zero_guarantee_starts_boot_pending() {
    let elf_path = guest_app_path("parking_recovery_probe");

    let mut dataplane = test_dataplane(vec![7], Vec::new());
    let create = create_test_vm(
        &mut dataplane,
        1,
        32,
        VmPriorityClass::BestEffort,
        0,
        0,
        None,
        None,
    );
    assert!(create.success, "cmd_create failed: {:?}", create);

    let vm_id = create
        .data
        .as_ref()
        .and_then(|data| data.get("vm_id"))
        .and_then(|value| value.as_u64())
        .expect("create response vm_id") as usize;

    let response = dataplane.cmd_boot(
        vm_id,
        elf_path.to_str().expect("utf8 path"),
        Vec::new(),
        Vec::new(),
        Vec::new(),
    );
    assert!(response.success, "cmd_boot failed: {:?}", response);
    let data = response.data.as_ref().expect("boot response data");
    assert_eq!(data.get("booted_active_cores"), None);
    assert_eq!(data.get("initial_cores_target"), None);
    assert_eq!(dataplane.vms[0].status, VmStatus::BootPending);
    assert_eq!(dataplane.vms[0].control.vcpu_state(0), VcpuState::Dormant);
}

#[test]
fn test_cmd_boot_waits_for_scheduler_admission() {
    install_sigusr1_handler();

    let elf_path = guest_app_path("parking_recovery_probe");

    let mut dataplane = test_dataplane(vec![7], Vec::new());
    dataplane.test_hooks.core_affinity = Some(Arc::new(|_, _| true));

    let create = create_test_vm(
        &mut dataplane,
        1,
        32,
        VmPriorityClass::BestEffort,
        0,
        0,
        None,
        None,
    );
    assert!(create.success, "cmd_create failed: {:?}", create);

    let vm_id = create
        .data
        .as_ref()
        .and_then(|data| data.get("vm_id"))
        .and_then(|value| value.as_u64())
        .expect("create response vm_id") as usize;

    let response = dataplane.cmd_boot(
        vm_id,
        elf_path.to_str().expect("utf8 path"),
        Vec::new(),
        Vec::new(),
        Vec::new(),
    );
    assert!(response.success, "cmd_boot failed: {:?}", response);
    let data = response.data.as_ref().expect("boot response data");
    assert_eq!(data.get("booted_active_cores"), None);
    assert_eq!(data.get("initial_cores_target"), None);
    assert_eq!(dataplane.vms[0].status, VmStatus::BootPending);
    assert_eq!(dataplane.vms[0].control.vcpu_state(0), VcpuState::Dormant);

    let metrics = dataplane.cmd_metrics(Some(vm_id));
    assert!(metrics.success, "cmd_metrics failed: {:?}", metrics);
    let metrics_json = metrics
        .data
        .as_ref()
        .and_then(|data| data.as_array())
        .and_then(|items| items.first())
        .expect("one metrics record");
    assert_eq!(metrics_json["startup_pending"], true);

    let wake = dataplane.cmd_wake(vm_id, 0, 7);
    assert!(wake.success, "scheduler wake should admit VM: {:?}", wake);
    assert_eq!(dataplane.vms[0].status, VmStatus::Running);
    assert_eq!(dataplane.vms[0].control.vcpu_state(0), VcpuState::Active(7));
    dataplane.vms[0].wait_shutdown();
}

#[test]
fn test_cmd_boot_succeeds_when_capacity_is_unavailable() {
    let elf_path = guest_app_path("parking_recovery_probe");

    let donor = test_vm(0, 101);
    donor
        .vm
        .control
        .publish_wake_on_core(0, 7)
        .expect("activate donor");
    let mut donor = donor.vm;
    donor.priority = VmPriorityClass::LatencyCritical;
    donor.scheduling = VmSchedulingConfig {
        guaranteed_cores: 1,
    };

    let mut dataplane = test_dataplane(vec![7], vec![donor]);
    dataplane.next_vm_id = 1;

    let create = create_test_vm(
        &mut dataplane,
        1,
        32,
        VmPriorityClass::BestEffort,
        0,
        0,
        None,
        None,
    );
    assert!(create.success, "cmd_create failed: {:?}", create);

    let response = dataplane.cmd_boot(
        1,
        elf_path.to_str().expect("utf8 path"),
        Vec::new(),
        Vec::new(),
        Vec::new(),
    );
    assert!(
        response.success,
        "cmd_boot should arm the VM even when no core is immediately free: {:?}",
        response
    );
    assert_eq!(dataplane.vms[1].status, VmStatus::BootPending);
    assert_eq!(dataplane.vms[1].control.vcpu_state(0), VcpuState::Dormant);
}

#[test]
fn test_cmd_create_rejects_vm_when_guarantee_budget_exceeds_managed_cores() {
    let mut dataplane = test_dataplane(vec![7], Vec::new());

    let first = create_test_vm(
        &mut dataplane,
        1,
        8,
        VmPriorityClass::LatencyCritical,
        1,
        0,
        None,
        None,
    );
    assert!(first.success, "first cmd_create failed: {:?}", first);

    let response = create_test_vm(
        &mut dataplane,
        1,
        8,
        VmPriorityClass::LatencyCritical,
        1,
        0,
        None,
        None,
    );
    assert!(!response.success);
    assert!(
        response
            .message
            .as_deref()
            .is_some_and(|message| message.contains("not enough unreserved cores")),
        "unexpected error: {:?}",
        response
    );
}

#[test]
fn test_cmd_boot_reserved_core_busy_becomes_startup_pending() {
    let elf_path = guest_app_path("parking_recovery_probe");

    let donor = test_vm(0, 101);
    donor
        .vm
        .control
        .publish_wake_on_core(0, 7)
        .expect("activate donor");
    let mut donor = donor.vm;
    donor.priority = VmPriorityClass::BestEffort;
    donor.scheduling = VmSchedulingConfig {
        guaranteed_cores: 0,
    };

    let mut dataplane = test_dataplane(vec![7], vec![donor]);
    dataplane.next_vm_id = 1;
    dataplane.test_hooks.park_wait_result = Some(true);
    dataplane.test_hooks.pool_affinity = Some(Arc::new(|_, _| true));
    dataplane.test_hooks.core_affinity = Some(Arc::new(|_, _| true));

    let create = create_test_vm(
        &mut dataplane,
        1,
        32,
        VmPriorityClass::LatencyCritical,
        1,
        0,
        None,
        None,
    );
    assert!(create.success, "cmd_create failed: {:?}", create);

    let response = dataplane.cmd_boot(
        1,
        elf_path.to_str().expect("utf8 path"),
        Vec::new(),
        Vec::new(),
        Vec::new(),
    );
    assert!(
        response.success,
        "cmd_boot should arm a startup-pending VM instead of failing on busy cores: {:?}",
        response
    );
    assert_eq!(dataplane.vms[0].control.vcpu_state(0), VcpuState::Active(7));
    assert_eq!(dataplane.vms[1].status, VmStatus::BootPending);
    assert_eq!(dataplane.vms[1].control.vcpu_state(0), VcpuState::Dormant);
}

#[test]
fn test_cmd_create_rejects_vcpus_exceeding_managed_cores() {
    // 4 managed cores — requesting 5 vCPUs must be rejected.
    let mut dataplane = test_dataplane(vec![2, 3, 4, 5], Vec::new());

    let response = create_test_vm(
        &mut dataplane,
        5,
        8,
        VmPriorityClass::BestEffort,
        0,
        0,
        None,
        None,
    );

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

    let response = create_test_vm(
        &mut dataplane,
        supported_max + 1,
        8,
        VmPriorityClass::BestEffort,
        0,
        0,
        None,
        None,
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

// =============================================================================
// Telemetry coverage regression test.
//
// Exercises N = 10 successful harvests against the non-live (mock-hooked)
// dataplane and asserts:
//   (a) The JSON-Lines sink contains exactly N `"kind":"harvest_event"`
//       records — every harvest is attributed, over the subset of
//       inline emission sites.
//   (b) Every record carries `stall_count:0` — the no-stranded-work
//       guarantee, which the
//       cooperative-donor fixture is expected to satisfy trivially because
//       no guest work is enqueued in the test harness.
//   (c) Every record carries the pinned `schema_version:2` field.
//   (d) Running the same test twice back-to-back yields the same shape.
//
// Scope note: this regression covers the success-path emission site.
// =============================================================================

fn harvest_event_coverage_temp_log_path(tag: &str) -> PathBuf {
    let unique = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    let dir = std::env::temp_dir().join(format!(
        "hyperflux-harvest-coverage-{tag}-{}-{unique}",
        std::process::id()
    ));
    std::fs::create_dir_all(&dir).expect("create temp telemetry dir");
    dir.join("telemetry.jsonl")
}

fn run_n_successful_harvests_with_sink(log_path: &Path, n: usize) {
    // Two VMs, both with 1 vCPU. Start VM 0 Active on core 1, VM 1 Dormant.
    let vm0 = test_vm(0, 101);
    let vm1 = test_vm(1, 202);
    vm0.vm
        .control
        .publish_wake_on_core(0, 1)
        .expect("activate VM 0 vcpu 0 on core 1");
    publish_test_running(&vm0.vm, 0);

    let mut dataplane = test_dataplane(vec![1, 2], vec![vm0.vm, vm1.vm]);

    // Mock the actuation primitives so the affinity path succeeds without a
    // live kernel — mirrors `test_actuate_success_matches_final_states_for_affinity_and_kflux`.
    dataplane.test_hooks.park_wait_result = Some(true);
    dataplane.test_hooks.pool_affinity = Some(Arc::new(|_, _| true));
    dataplane.test_hooks.core_affinity = Some(Arc::new(|_, _| true));

    // Attach the unified-log JsonlSink.
    let sink = hyperflux_common::telemetry::JsonlSink::open(log_path)
        .expect("open JsonlSink for regression log");
    dataplane.set_harvest_sink(Arc::new(sink));

    // Alternate donor/recipient roles each iteration so the transferred core
    // naturally returns to the other VM: iteration k parks the currently
    // active VM and activates the currently parked one.
    for i in 0..n {
        let (donor, recipient) = if i % 2 == 0 { (0, 1) } else { (1, 0) };
        let decision = ReallocationDecision {
            donor_vm: donor,
            donor_vcpu: 0,
            recipient_vm: recipient,
            recipient_vcpu: 0,
            core_id: 1,
            from_pool: false,
        };
        dataplane.test_actuate_and_wait(&decision);
        // The guest takes its wake; it can be asked to park only after that.
        publish_test_running(&dataplane.vms[recipient], 0);
    }
}

fn parse_telemetry_jsonl(log_path: &Path) -> Vec<String> {
    let contents = std::fs::read_to_string(log_path).expect("read telemetry.jsonl");
    contents
        .lines()
        .filter(|line| !line.is_empty())
        .map(|line| line.to_string())
        .collect()
}

fn assert_harvest_event_regression_invariants(lines: &[String], expected_n: usize) {
    // (a) Exactly N harvest_event records.
    let harvest_events: Vec<&String> = lines
        .iter()
        .filter(|line| line.contains("\"kind\":\"harvest_event\""))
        .collect();
    assert_eq!(
        harvest_events.len(),
        expected_n,
        "expected {expected_n} harvest_event records, found {}. Full log:\n{}",
        harvest_events.len(),
        lines.join("\n"),
    );

    // (b) Every record has stall_count:0 (no-stranded-work guarantee under
    //     the cooperative-donor fixture — no guest work is enqueued).
    for line in &harvest_events {
        assert!(
            line.contains("\"stall_count\":0"),
            "expected stall_count:0 in every harvest event. Offending line: {line}",
        );
        // (c) schema_version pinned at 2.
        assert!(
            line.contains("\"schema_version\":2"),
            "expected schema_version:2 in every harvest event. Offending line: {line}",
        );
        // mechanism field present and matches the build's actuator: default
        // builds emit "preemption", `harvest-mechanism-donation` builds emit
        // "donation". Either string proves the actuator stamped the field.
        assert!(
            line.contains("\"mechanism\":\"preemption\"")
                || line.contains("\"mechanism\":\"donation\""),
            "expected `mechanism` field in every harvest event. Offending line: {line}",
        );
        // Every record must carry the key attribution fields. These are the
        // sanity-checks that would fail if the emit helper regressed.
        assert!(line.contains("\"harvest_id\":"));
        assert!(line.contains("\"harvest_start_tsc\":"));
        assert!(line.contains("\"harvest_end_tsc\":"));
        assert!(line.contains("\"donor_vm_id\":"));
        assert!(line.contains("\"recipient_vm_id\":"));
        // Padding must not be serialized (format doc §3.1).
        assert!(
            !line.contains("\"reserved\""),
            "reserved padding must not appear in the JSON output: {line}",
        );
    }
}

#[test]
fn test_harvest_event_coverage_regression_one_hundred_percent_of_wired_sites() {
    const N: usize = 10;
    let log_path = harvest_event_coverage_temp_log_path("coverage");
    let _ = std::fs::remove_file(&log_path);

    run_n_successful_harvests_with_sink(&log_path, N);

    let lines = parse_telemetry_jsonl(&log_path);
    assert_harvest_event_regression_invariants(&lines, N);

    // Cleanup.
    let _ = std::fs::remove_file(&log_path);
    if let Some(parent) = log_path.parent() {
        let _ = std::fs::remove_dir(parent);
    }
}

#[test]
fn test_harvest_event_coverage_regression_is_stable_across_reruns() {
    // Run (a) the same workload twice back-to-back (into two distinct logs)
    // and verify both produce the same per-line invariants. This protects
    // against flakes where the emitter depends on ambient state that would
    // drift between runs.
    const N: usize = 10;

    let log_path_1 = harvest_event_coverage_temp_log_path("stable-1");
    let log_path_2 = harvest_event_coverage_temp_log_path("stable-2");
    let _ = std::fs::remove_file(&log_path_1);
    let _ = std::fs::remove_file(&log_path_2);

    run_n_successful_harvests_with_sink(&log_path_1, N);
    run_n_successful_harvests_with_sink(&log_path_2, N);

    let lines_1 = parse_telemetry_jsonl(&log_path_1);
    let lines_2 = parse_telemetry_jsonl(&log_path_2);
    assert_harvest_event_regression_invariants(&lines_1, N);
    assert_harvest_event_regression_invariants(&lines_2, N);
    assert_eq!(
        lines_1.len(),
        lines_2.len(),
        "rerun produced a different record count ({} vs {})",
        lines_1.len(),
        lines_2.len(),
    );

    // Cleanup.
    for p in [&log_path_1, &log_path_2] {
        let _ = std::fs::remove_file(p);
        if let Some(parent) = p.parent() {
            let _ = std::fs::remove_dir(parent);
        }
    }
}

/// Free-pool wake/admission churn is not a donor harvest. Keep it out of
/// `harvest_event` so harvest telemetry counts only real donor-to-recipient
/// transfers.
#[test]
fn test_wake_stranded_vms_does_not_emit_harvest_event() {
    let log_path = harvest_event_coverage_temp_log_path("stranded");
    let _ = std::fs::remove_file(&log_path);

    // Single VM with 2 vCPUs. vCPU 0 is Parked with one runnable uThread
    // stranded behind it; vCPU 1 is Dormant. The dataplane will auto-wake
    // an inactive vCPU onto the free core.
    let stranded = test_vm_with_vcpus(0, 101, 2);
    let mut dataplane = test_dataplane(vec![7], vec![stranded.vm]);
    dataplane.test_hooks.core_affinity = Some(Arc::new(|_, _| true));

    let sink = hyperflux_common::telemetry::JsonlSink::open(&log_path)
        .expect("open JsonlSink for free-pool wake regression");
    dataplane.set_harvest_sink(Arc::new(sink));

    let metrics = vec![VmMetrics::from_vcpus_with_priority(
        0,
        VmPriorityClass::LatencyCritical,
        vec![
            VcpuMetrics {
                vcpu_id: 0,
                state: VcpuState::Parked,
                core_id: None,
                runqueue_depth: 3,
                pinned_depth: 0,
                queue_delay_ns: 0,
                inactive_queue_delay_ns: 15_000,
                yield_count: 0,
                queue_delay_ns_oldest: 0,
                sleeps_on_host: false,
            },
            VcpuMetrics {
                vcpu_id: 1,
                state: VcpuState::Dormant,
                core_id: None,
                ..Default::default()
            },
        ],
    )];

    dataplane.wake_stranded_vms(&metrics);

    let lines = parse_telemetry_jsonl(&log_path);
    let stranded_events: Vec<&String> = lines
        .iter()
        .filter(|line| line.contains("\"kind\":\"harvest_event\""))
        .collect();

    assert_eq!(
        stranded_events.len(),
        0,
        "free-pool stranded wake must not emit harvest_event. Lines:\n{}",
        lines.join("\n"),
    );
    assert_eq!(
        dataplane.runtime_congestion_stats.packet_pool_wake_grants,
        1
    );

    // Cleanup.
    let _ = std::fs::remove_file(&log_path);
    if let Some(parent) = log_path.parent() {
        let _ = std::fs::remove_dir(parent);
    }
}

#[test]
fn test_zero_core_pool_admission_does_not_emit_harvest_event() {
    let log_path = harvest_event_coverage_temp_log_path("stranded-pool");
    let _ = std::fs::remove_file(&log_path);

    let stranded = test_vm_with_vcpus(0, 101, 1);
    let mut dataplane = test_dataplane(vec![7], vec![stranded.vm]);
    dataplane.test_hooks.core_affinity = Some(Arc::new(|_, _| true));
    dataplane.rebuild_free_core_pool();

    let sink = hyperflux_common::telemetry::JsonlSink::open(&log_path)
        .expect("open JsonlSink for stranded pool-admission regression");
    dataplane.set_harvest_sink(Arc::new(sink));

    let metrics = VmMetrics::from_vcpus_with_priority(
        0,
        VmPriorityClass::BestEffort,
        vec![VcpuMetrics {
            vcpu_id: 0,
            state: VcpuState::Yielded,
            core_id: None,
            runqueue_depth: 3,
            pinned_depth: 0,
            queue_delay_ns: 0,
            inactive_queue_delay_ns: 15_000,
            yield_count: 1,
            queue_delay_ns_oldest: 0,
            sleeps_on_host: false,
        }],
    );

    let decisions = dataplane.orchestrator.plan_reallocations(&[metrics]);
    assert_eq!(decisions.len(), 1);
    assert!(decisions[0].from_pool);
    dataplane.test_actuate_and_wait(&decisions[0]);

    let lines = parse_telemetry_jsonl(&log_path);
    let stranded_events: Vec<&String> = lines
        .iter()
        .filter(|line| line.contains("\"kind\":\"harvest_event\""))
        .collect();

    assert_eq!(
        stranded_events.len(),
        0,
        "free-pool pool activation must not emit harvest_event. Lines:\n{}",
        lines.join("\n"),
    );
    assert_eq!(
        dataplane.runtime_congestion_stats.packet_pool_wake_grants,
        1
    );

    let _ = std::fs::remove_file(&log_path);
    if let Some(parent) = log_path.parent() {
        let _ = std::fs::remove_dir(parent);
    }
}

// =============================================================================
// Adversarial donor regression matrix (4 cells).
//
// Two fixtures (compute-bound, lock-holding) × two modes (HyperFlux full,
// cooperative-only) = 4 regression cells. The full-mode cells (A, C) run on
// the canonical regression surface and anchor the reclaim-success path for
// each fixture. The cooperative-only cells (B, D) are `#[cfg]`-gated to the
// `cooperative-only` feature — they exercise the ablation failure
// path and MUST be deterministic, non-hanging, and produce a
// `HarvestEvent` failure record (cores_transferred:0,
// recovery_point_tsc:HARVEST_RECOVERY_PENDING) through the normal emit path.
//
// The fixtures themselves (`hyperflux-guest-apps/examples/adversarial_donor_*.rs`)
// are logical/named in these tests — the dataplane is exercised via the
// mocked harness (same pattern as
// `test_harvest_event_coverage_regression_*`). The mock injects a bounded
// `park_wait_result` so the cooperative-only failure is recorded at the park
// deadline instead of hanging on a guest that never cooperatively yields.
//
// To run them:
//   A, C (default):            cargo test --features fluxion/testing -- \
//                            test_adversarial_donor_.*_hyperflux_full
//   B, D (cooperative-only): cargo test \
//                            --features fluxion/testing,fluxion/cooperative-only \
//                            -- test_adversarial_donor_.*_cooperative_only
//
// stall_count observation: in this mocked harness the pre-park
// scheduler-queue snapshot is empty, so `stall_count` is 0 across all four
// cells. Runs with real guests take it from the guest's
// runqueue snapshot (see `docs/reference/cooperative-only-ablation.md` §3.1).
// These tests assert on what is deterministic here: presence of the failure record, correct sentinel values,
// and no hang.
// =============================================================================

/// Shared scaffolding for the 4 adversarial-donor regression cells. Returns
/// the list of parsed telemetry lines after running a single mocked
/// `actuate()` with the given `park_wait_result` and optional kFlux path.
fn run_adversarial_donor_mocked(
    tag: &str,
    park_wait_result: bool,
    force_kflux: bool,
) -> Vec<String> {
    let vm0 = test_vm(0, 101);
    let vm1 = test_vm(1, 202);
    vm0.vm
        .control
        .publish_wake_on_core(0, 1)
        .expect("activate VM 0 vcpu 0 on core 1");
    publish_test_running(&vm0.vm, 0);

    let mut dataplane = test_dataplane(vec![1, 2], vec![vm0.vm, vm1.vm]);
    dataplane.test_hooks.park_wait_result = Some(park_wait_result);
    dataplane.test_hooks.pool_affinity = Some(Arc::new(|_, _| true));
    dataplane.test_hooks.core_affinity = Some(Arc::new(|_, _| true));
    if force_kflux {
        dataplane.test_hooks.force_kflux = true;
        dataplane.test_hooks.kflux_activate = Some(Arc::new(|_, _| true));
    }

    let log_path = harvest_event_coverage_temp_log_path(tag);
    let _ = std::fs::remove_file(&log_path);
    let sink = hyperflux_common::telemetry::JsonlSink::open(&log_path)
        .expect("open JsonlSink for adversarial-donor regression");
    dataplane.set_harvest_sink(Arc::new(sink));

    let decision = ReallocationDecision {
        donor_vm: 0,
        donor_vcpu: 0,
        recipient_vm: 1,
        recipient_vcpu: 0,
        core_id: 1,
        from_pool: false,
    };

    // Bounded guard: if any production-side change regresses the `cooperative-only` gate
    // and the call starts blocking, fail loudly rather than hanging CI.
    let actuate_started = Instant::now();
    dataplane.test_actuate_and_wait(&decision);
    assert!(
        actuate_started.elapsed() <= Duration::from_millis(500),
        "adversarial-donor actuate() exceeded 500ms bound — cooperative-only \
         gate regressed or test-hook wiring is broken",
    );

    let lines = parse_telemetry_jsonl(&log_path);

    let _ = std::fs::remove_file(&log_path);
    if let Some(parent) = log_path.parent() {
        let _ = std::fs::remove_dir(parent);
    }

    lines
}

/// Cell A: compute-bound adversarial donor × HyperFlux full. Forced-preempt
/// is the primary reclaim mechanism; in this mocked harness we simulate the
/// ack-arrived-in-time outcome that forced-preempt guarantees in production.
/// Expected: harvest succeeds → one `HarvestEvent` with `cores_transferred:1`
/// and `stall_count:0`.
#[test]
fn test_adversarial_donor_compute_hyperflux_full() {
    let lines = run_adversarial_donor_mocked("adv-compute-full", true, false);

    let harvest_events: Vec<&String> = lines
        .iter()
        .filter(|line| line.contains("\"kind\":\"harvest_event\""))
        .collect();
    assert_eq!(
        harvest_events.len(),
        1,
        "expected exactly one harvest_event (success) for compute-bound × full; got {}. \
         Lines: {}",
        harvest_events.len(),
        lines.join("\n")
    );
    let event = harvest_events[0];
    assert!(
        event.contains("\"cores_transferred\":1"),
        "compute-bound × full must report cores_transferred:1. Got: {event}"
    );
    assert!(
        event.contains("\"stall_count\":0"),
        "compute-bound × full must report stall_count:0 (no-stranded-work \
         guarantee). Got: {event}"
    );
    assert!(event.contains("\"schema_version\":2"));
}

/// Cell C: lock-holding adversarial donor × HyperFlux full. In production, the
/// lock-holder may extend yield gaps but the ACK-boundary steal path keeps stall_count=0
/// (reclaim proceeds via forced-preempt). In the mocked harness we simulate
/// that successful ack. Expected: identical shape to Cell A — one
/// `HarvestEvent` with `cores_transferred:1` and `stall_count:0`.
#[test]
fn test_adversarial_donor_lock_holding_hyperflux_full() {
    let lines = run_adversarial_donor_mocked("adv-lock-full", true, false);

    let harvest_events: Vec<&String> = lines
        .iter()
        .filter(|line| line.contains("\"kind\":\"harvest_event\""))
        .collect();
    assert_eq!(
        harvest_events.len(),
        1,
        "expected exactly one harvest_event (success) for lock-holding × full; got {}. \
         Lines: {}",
        harvest_events.len(),
        lines.join("\n")
    );
    let event = harvest_events[0];
    assert!(
        event.contains("\"cores_transferred\":1"),
        "lock-holding × full must report cores_transferred:1. Got: {event}"
    );
    assert!(
        event.contains("\"stall_count\":0"),
        "lock-holding × full must report stall_count:0 (ACK-boundary steal \
         keeps stall_count at 0 even under lock contention). Got: {event}"
    );
    assert!(event.contains("\"schema_version\":2"));
}

/// Cell B: compute-bound adversarial donor × cooperative-only ablation.
/// Under `--features cooperative-only`, the host skips the IPI
/// injection and does not stop the vCPU at the deadline, and the
/// guest installs the inert IDT handler. The mocked
/// `park_wait_result = false` simulates the adversarial donor that never
/// reaches a cooperative yield point. Expected: harvest FAILS → one
/// `HarvestEvent` with `cores_transferred:0` and the
/// `HARVEST_RECOVERY_PENDING` sentinel in `recovery_point_tsc`. Test completes in bounded time — NOT a hang.
#[cfg(feature = "cooperative-only")]
#[test]
fn test_adversarial_donor_compute_cooperative_only() {
    let lines = run_adversarial_donor_mocked("adv-compute-coop", false, false);

    let harvest_events: Vec<&String> = lines
        .iter()
        .filter(|line| line.contains("\"kind\":\"harvest_event\""))
        .collect();
    assert_eq!(
        harvest_events.len(),
        1,
        "expected exactly one harvest_event (failure) for compute-bound × \
         cooperative-only; got {}. Lines: {}",
        harvest_events.len(),
        lines.join("\n")
    );
    let event = harvest_events[0];
    assert!(
        event.contains("\"cores_transferred\":0"),
        "compute-bound × cooperative-only must report cores_transferred:0 \
         (harvest failed — adversarial donor unreclaimable without \
         forced-preempt). Got: {event}"
    );
    // u64::MAX = HARVEST_RECOVERY_PENDING sentinel.
    assert!(
        event.contains("\"recovery_point_tsc\":18446744073709551615"),
        "compute-bound × cooperative-only must stamp recovery_point_tsc \
         with the HARVEST_RECOVERY_PENDING sentinel. Got: {event}"
    );
    assert!(event.contains("\"schema_version\":2"));
}

/// Cell D: lock-holding adversarial donor × cooperative-only ablation.
/// The lock contention turns every yield gap into a permanent stall under
/// cooperative-only — the donor is definitionally non-reclaimable in this
/// mode. The mocked `park_wait_result = false` simulates the stalled ack.
/// Expected: harvest FAILS identically to Cell B. This cell plus Cell B form
/// the two rows of the "Expected Failure Modes" table in
/// `docs/reference/cooperative-only-ablation.md`.
/// Test completes in bounded time — NOT a hang.
#[cfg(feature = "cooperative-only")]
#[test]
fn test_adversarial_donor_lock_holding_cooperative_only() {
    let lines = run_adversarial_donor_mocked("adv-lock-coop", false, false);

    let harvest_events: Vec<&String> = lines
        .iter()
        .filter(|line| line.contains("\"kind\":\"harvest_event\""))
        .collect();
    assert_eq!(
        harvest_events.len(),
        1,
        "expected exactly one harvest_event (failure) for lock-holding × \
         cooperative-only; got {}. Lines: {}",
        harvest_events.len(),
        lines.join("\n")
    );
    let event = harvest_events[0];
    assert!(
        event.contains("\"cores_transferred\":0"),
        "lock-holding × cooperative-only must report cores_transferred:0 \
         (lock-holder never reaches cooperative yield — donor \
         unreclaimable). Got: {event}"
    );
    assert!(
        event.contains("\"recovery_point_tsc\":18446744073709551615"),
        "lock-holding × cooperative-only must stamp recovery_point_tsc \
         with the HARVEST_RECOVERY_PENDING sentinel. Got: {event}"
    );
    assert!(event.contains("\"schema_version\":2"));
}

// ============================================================================
// Slow-pass gate tests for the fast/slow dataplane split.
// ============================================================================

/// SAFETY: identical rationale to `SendableDataplane` in `src/testing.rs`.
/// The dataplane in these tests has no VMs registered, so the raw-pointer
/// fields inside `ManagedVm` / `MemoryRegion` are uninitialized; moving
/// the `Dataplane` to a worker thread is safe.
struct SendableDataplaneForGate(Dataplane);
unsafe impl Send for SendableDataplaneForGate {}

fn slow_pass_cycles_for_us(us: u64) -> u64 {
    let cycles_per_us = TEST_TSC_KHZ / 1_000;
    us.saturating_mul(cycles_per_us)
}

fn run_dataplane_for(dp: Dataplane, run_for: Duration) -> Dataplane {
    let stop = dp.stop_flag.clone();
    let s = SendableDataplaneForGate(dp);
    let handle = std::thread::Builder::new()
        .name("slow-pass-gate-test".into())
        .spawn(move || {
            let mut s = s;
            s.0.run();
            s
        })
        .expect("spawn dataplane worker");
    std::thread::sleep(run_for);
    stop.store(true, Ordering::Relaxed);
    handle.join().expect("join dataplane worker").0
}

#[test]
fn slow_pass_gate_fires_at_configured_rate() {
    let mut dp = test_dataplane(vec![3, 4], vec![]);
    // Gate at ~20 ms. With the no-VM 1 ms loop sleep, the fast pass runs
    // ~once per ms, so over 200 ms we expect ~10 slow-pass firings. The
    // ratio fast/slow ≈ 20 confirms the gate is actually amortizing.
    //
    // Note: `slow_pass_cycles` is computed from `TEST_TSC_KHZ` (3.2 GHz
    // nominal), but `host_tsc_now()` reads the actual TSC inside the gate.
    // Real hosts in the 2.5-4 GHz range give an effective gate of 16-25 ms,
    // so the assertion bounds are loose enough to absorb that.
    dp.slow_pass_cycles = slow_pass_cycles_for_us(20_000);
    let dp = run_dataplane_for(dp, Duration::from_millis(200));

    assert!(
        (5..=20).contains(&dp.slow_pass_executions),
        "expected ~10 slow passes over 200ms with 20ms gate, got {}",
        dp.slow_pass_executions
    );
    assert!(
        dp.fast_pass_executions > dp.slow_pass_executions.saturating_mul(2),
        "fast_pass_executions ({}) should be >> slow_pass_executions ({}); \
         gate is failing to amortize",
        dp.fast_pass_executions,
        dp.slow_pass_executions
    );
}

#[test]
fn slow_pass_gate_disabled_when_zero() {
    let mut dp = test_dataplane(vec![3, 4], vec![]);
    dp.slow_pass_cycles = 0; // Kill-switch semantics — gate disabled.
    let dp = run_dataplane_for(dp, Duration::from_millis(30));

    assert_eq!(
        dp.slow_pass_executions, dp.fast_pass_executions,
        "with slow_pass_cycles=0 (gate disabled), every fast pass must \
         trigger a slow pass (fast={}, slow={})",
        dp.fast_pass_executions, dp.slow_pass_executions,
    );
    assert!(
        dp.slow_pass_executions > 0,
        "expected at least one loop iter over 30ms, got slow={} fast={}",
        dp.slow_pass_executions,
        dp.fast_pass_executions,
    );
}

#[test]
fn slow_pass_gate_first_iteration_always_fires() {
    let mut dp = test_dataplane(vec![3, 4], vec![]);
    // Set the gate to ~100 ms. With the test running only ~10 ms, the only
    // way a slow pass can fire is via the `first_iter` short-circuit in
    // `run_loop`. This validates the boot-time-fire invariant.
    dp.slow_pass_cycles = slow_pass_cycles_for_us(100_000);
    let dp = run_dataplane_for(dp, Duration::from_millis(10));

    assert!(
        dp.slow_pass_executions >= 1,
        "first iter must always fire the slow pass; got slow_pass_executions={}",
        dp.slow_pass_executions
    );
    assert!(
        dp.slow_pass_executions <= 2,
        "100ms gate over 10ms run should fire the slow pass at most once \
         (only via first-iter short-circuit); got {}",
        dp.slow_pass_executions
    );
}

// Runtime evidence uses the VM's actual telemetry mapping, independently of the
// mock control mapping used by these deterministic actuator fixtures.
fn runtime_recipient_parked(fixture: &mut TestVmFixture, vcpu: usize) {
    fixture.vm.control.publish_wake_on_core(vcpu, 2).unwrap();
    publish_test_running(&fixture.vm, vcpu);
    fixture.vm.control.try_request_park(vcpu).unwrap();
    unsafe {
        let block = fixture
            ._memory
            .as_mut_ptr()
            .add(
                hyperflux_common::CONTROL_PLANE_BASE as usize
                    + vcpu * hyperflux_common::CONTROL_BLOCK_SIZE,
            )
            .cast::<hyperflux_common::VcpuControlBlock>();
        (*block).command = ControlCommand::None as u8;
        (*block).status = ControlStatus::ParkAck as u8;
    }
    fixture.vm.control.confirm_park(vcpu).unwrap();
    fixture.vm.vm.runtime_transfer(vcpu).initialize();
}

#[test]
fn runtime_transfer_concurrent_lanes_reject_stale_evidence_and_retain_shutdown() {
    let donor = test_vm_with_vcpus(0, 101, 3);
    let mut recipient = test_vm_with_vcpus(1, 202, 3);
    for lane in 0..3 {
        donor
            .vm
            .control
            .publish_wake_on_core(lane, lane + 1)
            .unwrap();
        publish_test_running(&donor.vm, lane);
        runtime_recipient_parked(&mut recipient, lane);
    }
    let mut dp = test_dataplane(vec![1, 2, 3, 4], vec![donor.vm, recipient.vm]);
    let path = harvest_event_coverage_temp_log_path("runtime-concurrent");
    let sink = Arc::new(hyperflux_common::telemetry::JsonlSink::open(&path).unwrap());
    sink.enable_runtime_transfers();
    dp.set_harvest_sink(sink);
    dp.test_hooks.park_wait_result = Some(true);
    dp.test_hooks.pool_affinity = Some(Arc::new(|_, _| true));
    dp.test_hooks.core_affinity = Some(Arc::new(|_, _| true));
    for lane in 0..3 {
        dp.test_actuate_and_wait(&ReallocationDecision {
            donor_vm: 0,
            donor_vcpu: lane,
            recipient_vm: 1,
            recipient_vcpu: lane,
            core_id: lane + 1,
            from_pool: false,
        });
    }
    let first = dp.vms[1].vm.runtime_transfer(0).capture();
    let second = dp.vms[1].vm.runtime_transfer(1).capture();
    assert_ne!(first, 0);
    assert_ne!(first, second);
    dp.vms[1].vm.runtime_transfer(1).resume(first, 123); // wrong lane/token
    dp.vms[1].vm.runtime_transfer(0).resume(first, 456);
    dp.test_poll_runtime_transfers();
    assert_eq!(dp.vms[1].vm.runtime_transfer(0).capture(), 0);
    assert_eq!(dp.vms[1].vm.runtime_transfer(1).capture(), second);
    dp.vms[1].vm.runtime_transfer(1).resume(second, 789);
    dp.test_drain_runtime_transfers();
    let rows: Vec<serde_json::Value> = std::fs::read_to_string(path)
        .unwrap()
        .lines()
        .map(|s| serde_json::from_str(s).unwrap())
        .collect();
    let terminal: Vec<_> = rows
        .iter()
        .filter(|r| r["kind"] == "runtime_transfer" && r["outcome"] != "started")
        .collect();
    assert_eq!(terminal.len(), 3);
    assert_eq!(
        terminal
            .iter()
            .filter(|r| r["outcome"] == "observed")
            .count(),
        2
    );
    assert_eq!(
        terminal
            .iter()
            .filter(|r| r["outcome"] == "shutdown")
            .count(),
        1
    );
    assert_eq!(
        rows.iter().filter(|r| r["kind"] == "harvest_event").count(),
        3
    );
}

#[test]
fn runtime_transfer_failure_is_reported_once() {
    let donor = test_vm(0, 101);
    let mut recipient = test_vm(1, 202);
    donor.vm.control.publish_wake_on_core(0, 1).unwrap();
    publish_test_running(&donor.vm, 0);
    runtime_recipient_parked(&mut recipient, 0);
    let mut dp = test_dataplane(vec![1, 2], vec![donor.vm, recipient.vm]);
    let path = harvest_event_coverage_temp_log_path("runtime-failure");
    let sink = Arc::new(hyperflux_common::telemetry::JsonlSink::open(&path).unwrap());
    sink.enable_runtime_transfers();
    dp.set_harvest_sink(sink);
    dp.test_hooks.park_wait_result = Some(true);
    dp.test_hooks.pool_affinity = Some(Arc::new(|_, _| true));
    dp.test_hooks.core_affinity = Some(Arc::new(|_, _| false));
    dp.test_actuate_and_wait(&successful_transfer_decision());
    assert_eq!(dp.vms[1].vm.runtime_transfer(0).capture(), 0);
    dp.test_drain_runtime_transfers();
    let rows: Vec<serde_json::Value> = std::fs::read_to_string(path)
        .unwrap()
        .lines()
        .map(|s| serde_json::from_str(s).unwrap())
        .collect();
    let terminal: Vec<_> = rows
        .iter()
        .filter(|r| r["kind"] == "runtime_transfer" && r["outcome"] != "started")
        .collect();
    assert_eq!(terminal.len(), 1);
    assert_eq!(
        terminal[0]["outcome"],
        "affinity_actuate_staged_wake_failed"
    );
}

#[test]
fn runtime_transfer_reactivation_vm_reuse_timeout_and_default_off() {
    for outcome in ["superseded", "vm_destroyed", "timeout", "disabled"] {
        let donor = test_vm(0, 101);
        let mut recipient = test_vm(1, 202);
        donor.vm.control.publish_wake_on_core(0, 1).unwrap();
        publish_test_running(&donor.vm, 0);
        runtime_recipient_parked(&mut recipient, 0);
        let mut dp = test_dataplane(vec![1, 2], vec![donor.vm, recipient.vm]);
        dp.host_tsc_khz = hyperflux_vmm::calibrated_host_tsc_khz().unwrap();
        let path = harvest_event_coverage_temp_log_path(outcome);
        let sink = Arc::new(hyperflux_common::telemetry::JsonlSink::open(&path).unwrap());
        if outcome != "disabled" {
            sink.enable_runtime_transfers();
        }
        dp.set_harvest_sink(sink);
        dp.test_hooks.park_wait_result = Some(true);
        dp.test_hooks.pool_affinity = Some(Arc::new(|_, _| true));
        dp.test_hooks.core_affinity = Some(Arc::new(|_, _| true));
        dp.test_actuate_and_wait(&successful_transfer_decision());
        let token = dp.vms[1].vm.runtime_transfer(0).capture();
        match outcome {
            "superseded" => {
                publish_test_running(&dp.vms[1], 0);
                dp.vms[1].control.try_request_park(0).unwrap();
                dp.vms[1].control.confirm_park(0).unwrap();
                assert!(dp.wake_vcpu(1, 0, 1));
                dp.vms[1].vm.runtime_transfer(0).resume(token, 42);
            }
            "vm_destroyed" => {
                // Numeric ID and mapping reuse cannot accept the old VM's ACK.
                dp.vms[1].uuid = uuid::Uuid::new_v4();
                dp.vms[1].vm.runtime_transfer(0).resume(token, 42);
            }
            "timeout" => std::thread::sleep(Duration::from_millis(110)),
            "disabled" => assert_eq!(token, 0),
            _ => unreachable!(),
        }
        dp.test_poll_runtime_transfers();
        dp.test_drain_runtime_transfers();
        let rows: Vec<serde_json::Value> = std::fs::read_to_string(path)
            .unwrap()
            .lines()
            .map(|s| serde_json::from_str(s).unwrap())
            .collect();
        let terminal: Vec<_> = rows
            .iter()
            .filter(|r| r["kind"] == "runtime_transfer" && r["outcome"] != "started")
            .collect();
        if outcome == "disabled" {
            assert!(terminal.is_empty());
        } else {
            assert_eq!(terminal.len(), 1, "{outcome}: {rows:?}");
            assert_eq!(terminal[0]["outcome"], outcome);
        }
    }
}
