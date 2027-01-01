#![cfg(feature = "testing")]

#[path = "../../hyperflux-vmm/tests/common/guests.rs"]
mod guests;

use std::path::Path;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::thread;
use std::time::{Duration, Instant};

use fluxion::control::{ApiCommand, ApiResponse};
use fluxion::testing::FluxionDaemonHandle;
use hyperflux_vmm::VmNetConfig;
use hyperflux_vmm::orchestrator::VmPriorityClass;

use guests::guest_app_path;

const NETMASK_U32: u32 = 0xffff_ff00;
const STRESS_SERVER_IP_U32: u32 = 0x0a4d_0006;
const STRESS_CLIENT_IP_U32: u32 = 0x0a4d_0007;
const TEARDOWN_SERVER_IP_U32: u32 = 0x0a4d_0008;
const TEARDOWN_CLIENT_IP_U32: u32 = 0x0a4d_0009;
const DUPLICATE_A_IP_U32: u32 = 0x0a4d_000a;
const DUPLICATE_B_IP_U32: u32 = 0x0a4d_000b;
const WAIT_PRESSURE_SERVER_IP_U32: u32 = 0x0a4d_0014;
const WAIT_PRESSURE_CLIENT_IP_U32: u32 = 0x0a4d_0015;
const NET_API_SERVER_IP_U32: u32 = 0x0a4d_0018;
const NET_API_CLIENT_IP_U32: u32 = 0x0a4d_0019;
const SERVE_SERVER_IP_U32: u32 = 0x0a4d_001c;
const SERVE_CLIENT_IP_U32: u32 = 0x0a4d_001d;
const RESET_SERVER_IP_U32: u32 = 0x0a4d_0020;
const RESET_CLIENT_IP_U32: u32 = 0x0a4d_0021;
const SLEEP_SERVER_IP_U32: u32 = 0x0a4d_0024;
const COMPUTE_SERVER_IP_U32: u32 = 0x0a4d_002c;
const COMPUTE_CLIENT_IP_U32: u32 = 0x0a4d_002d;
const CONNECT_TO_NOBODY_IP_U32: u32 = 0x0a4d_002e;
const SHARED_STREAM_SERVER_IP_U32: u32 = 0x0a4d_0022;
const SHARED_STREAM_CLIENT_IP_U32: u32 = 0x0a4d_0023;
const STRESS_BULK_LEN: usize = 256 * 1024;
const STRESS_CONNECTIONS: usize = 4;
const STRESS_PAYLOAD_FLOOR: u64 = (STRESS_BULK_LEN * STRESS_CONNECTIONS * 2) as u64;
static VM_NAME_COUNTER: AtomicUsize = AtomicUsize::new(0);

fn available_cores() -> Vec<usize> {
    let affinity = hyperflux_vmm::VCpu::get_current_affinity().unwrap_or_else(|_| vec![0]);
    let reserved: Vec<usize> = affinity
        .iter()
        .copied()
        .filter(|core| *core == 0 || *core == 1)
        .collect();
    if let Some(&core) = reserved.first() {
        hyperflux_vmm::VCpu::pin_to_core(core)
            .expect("pin packet same-host test thread away from VM cores");
    }
    affinity
        .into_iter()
        .filter(|core| *core != 0 && *core != 1)
        .collect()
}

fn spawn_packet_daemon(min_cores: usize) -> Option<FluxionDaemonHandle> {
    let cores = available_cores();
    if cores.len() < min_cores {
        eprintln!(
            "SKIP: need at least {min_cores} VM-safe cores for Packet same-host test, got {}",
            cores.len()
        );
        return None;
    }
    Some(FluxionDaemonHandle::spawn(cores))
}

fn send_ok(daemon: &FluxionDaemonHandle, cmd: ApiCommand, label: &str) -> serde_json::Value {
    let response = daemon.send_cmd(&cmd);
    assert!(
        response.success,
        "{label}: control request returned error: {:?}",
        response.message
    );
    response.data.unwrap_or(serde_json::Value::Null)
}

fn try_create_packet_vm_with_cores(
    daemon: &FluxionDaemonHandle,
    ip: u32,
    mac: [u8; 6],
    max_cores: usize,
) -> ApiResponse {
    try_create_packet_vm_with_policy(daemon, ip, mac, max_cores, 0)
}

fn try_create_packet_vm_with_policy(
    daemon: &FluxionDaemonHandle,
    ip: u32,
    mac: [u8; 6],
    max_cores: usize,
    spinning_vcpus: usize,
) -> ApiResponse {
    let name = format!("packet-{}", VM_NAME_COUNTER.fetch_add(1, Ordering::Relaxed));
    daemon.send_cmd(&ApiCommand::Create {
        name: Some(name),
        uuid: None,
        labels: Default::default(),
        max_cores,
        memory_mb: 64,
        priority: VmPriorityClass::BestEffort,
        guaranteed_cores: 0,
        spinning_vcpus,
        time_slice_us: None,
        allowed_cores: None,
        net: Some(VmNetConfig::packet(ip, NETMASK_U32, 0, mac)),
    })
}

fn try_create_packet_vm(daemon: &FluxionDaemonHandle, ip: u32, mac: [u8; 6]) -> ApiResponse {
    try_create_packet_vm_with_cores(daemon, ip, mac, 1)
}

fn create_packet_vm_with_cores(
    daemon: &FluxionDaemonHandle,
    ip: u32,
    mac: [u8; 6],
    max_cores: usize,
) -> usize {
    let response = try_create_packet_vm_with_cores(daemon, ip, mac, max_cores);
    assert!(
        response.success,
        "create packet VM failed: {:?}",
        response.message
    );
    response
        .data
        .as_ref()
        .and_then(|data| data.get("vm_id"))
        .and_then(serde_json::Value::as_u64)
        .expect("create response vm_id") as usize
}

fn create_packet_vm(daemon: &FluxionDaemonHandle, ip: u32, mac: [u8; 6]) -> usize {
    create_packet_vm_with_cores(daemon, ip, mac, 1)
}

fn create_spinning_packet_vm_with_cores(
    daemon: &FluxionDaemonHandle,
    ip: u32,
    mac: [u8; 6],
    max_cores: usize,
) -> usize {
    let response = try_create_packet_vm_with_policy(daemon, ip, mac, max_cores, max_cores);
    assert!(
        response.success,
        "create spinning packet VM failed: {:?}",
        response.message
    );
    response
        .data
        .as_ref()
        .and_then(|data| data.get("vm_id"))
        .and_then(serde_json::Value::as_u64)
        .expect("create response vm_id") as usize
}

fn vm_name_for_id(daemon: &FluxionDaemonHandle, vm_id: usize) -> String {
    let data = send_ok(
        daemon,
        ApiCommand::List {
            labels: Default::default(),
        },
        "list VMs",
    );
    data.as_array()
        .and_then(|vms| {
            vms.iter().find_map(|vm| {
                (vm.get("id").and_then(serde_json::Value::as_u64) == Some(vm_id as u64))
                    .then(|| vm.get("name").and_then(serde_json::Value::as_str))
                    .flatten()
            })
        })
        .unwrap_or_else(|| panic!("VM {vm_id} not found in list response: {data:#}"))
        .to_string()
}

fn boot_vm_with_env(
    daemon: &FluxionDaemonHandle,
    vm_id: usize,
    guest_name: &str,
    env: Vec<(String, String)>,
) {
    boot_program(daemon, vm_id, &guest_app_path(guest_name), &[], env);
}

fn boot_program(
    daemon: &FluxionDaemonHandle,
    vm_id: usize,
    elf_path: &Path,
    args: &[&str],
    env: Vec<(String, String)>,
) {
    let vm = vm_name_for_id(daemon, vm_id);
    send_ok(
        daemon,
        ApiCommand::Boot {
            vm: vm.into(),
            elf_path: elf_path.to_string_lossy().into_owned(),
            attached_dirs: Vec::new(),
            args: args.iter().map(|arg| arg.to_string()).collect(),
            env,
        },
        &format!("boot {}", elf_path.display()),
    );
}

fn boot_vm(daemon: &FluxionDaemonHandle, vm_id: usize, guest_name: &str) {
    boot_vm_with_env(daemon, vm_id, guest_name, Vec::new());
}

fn sharded_packet_env() -> Vec<(String, String)> {
    vec![("HYPERFLUX_NET_PROFILE".to_string(), "1".to_string())]
}

fn destroy_vm(daemon: &FluxionDaemonHandle, vm_id: usize) {
    let vm = vm_name_for_id(daemon, vm_id);
    send_ok(
        daemon,
        ApiCommand::Destroy { vm: vm.into() },
        &format!("destroy VM {vm_id}"),
    );
}

fn wait_for_vm_count(daemon: &FluxionDaemonHandle, count: usize, timeout: Duration) {
    let deadline = Instant::now() + timeout;
    loop {
        let data = send_ok(
            daemon,
            ApiCommand::List {
                labels: Default::default(),
            },
            "list VMs",
        );
        if data.as_array().is_some_and(|vms| vms.len() == count) {
            return;
        }
        assert!(
            Instant::now() < deadline,
            "timed out waiting for {count} VMs; last List response: {data:#}"
        );
        thread::sleep(Duration::from_millis(20));
    }
}

fn info_json(daemon: &FluxionDaemonHandle) -> serde_json::Value {
    send_ok(daemon, ApiCommand::Info, "Fluxion info")
}

fn packet_stats(daemon: &FluxionDaemonHandle) -> serde_json::Value {
    let info = info_json(daemon);
    info.get("packet_service")
        .unwrap_or_else(|| panic!("packet_service missing from Fluxion info: {info:#}"))
        .clone()
}

fn packet_stat(stats: &serde_json::Value, key: &str) -> u64 {
    stats
        .get(key)
        .and_then(serde_json::Value::as_u64)
        .unwrap_or_else(|| panic!("packet_service.{key} missing from Fluxion info: {stats:#}"))
}

fn packet_profile_stat(info: &serde_json::Value, key: &str) -> u64 {
    info.get("packet_vms")
        .and_then(serde_json::Value::as_array)
        .map(|vms| {
            vms.iter()
                .filter_map(|vm| vm.get("profile").and_then(|profile| profile.get(key)))
                .filter_map(serde_json::Value::as_u64)
                .sum()
        })
        .unwrap_or(0)
}

fn serial_output(daemon: &FluxionDaemonHandle, vm_id: usize) -> String {
    let vm = vm_name_for_id(daemon, vm_id);
    let data = send_ok(
        daemon,
        ApiCommand::SerialOutput { vm: vm.into() },
        "serial output",
    );
    data.get("output")
        .and_then(serde_json::Value::as_str)
        .unwrap_or_default()
        .to_string()
}

fn wait_for_serial(
    daemon: &FluxionDaemonHandle,
    vm_id: usize,
    needle: &str,
    timeout: Duration,
) -> String {
    let deadline = Instant::now() + timeout;
    loop {
        let output = serial_output(daemon, vm_id);
        if output.contains(needle) {
            return output;
        }
        if Instant::now() >= deadline {
            let info = info_json(daemon);
            panic!(
                "timed out waiting for VM {vm_id} serial marker {needle:?}; output:\n{output}\nFluxion info:\n{info:#}"
            );
        }
        thread::sleep(Duration::from_millis(50));
    }
}

fn vm_metrics(daemon: &FluxionDaemonHandle, vm_id: usize) -> Option<serde_json::Value> {
    let vm = vm_name_for_id(daemon, vm_id);
    let response = daemon.send_cmd(&ApiCommand::Metrics {
        vm: Some(vm.into()),
    });
    if !response.success {
        return None;
    }
    response
        .data
        .as_ref()
        .and_then(serde_json::Value::as_array)
        .and_then(|vms| vms.first())
        .cloned()
}

fn active_core_count(daemon: &FluxionDaemonHandle, vm_id: usize) -> Option<u64> {
    vm_metrics(daemon, vm_id)
        .as_ref()
        .and_then(|metrics| metrics.get("active_core_count"))
        .and_then(serde_json::Value::as_u64)
}

fn metric_u64(metrics: &serde_json::Value, key: &str) -> u64 {
    metrics
        .get(key)
        .and_then(serde_json::Value::as_u64)
        .unwrap_or_else(|| panic!("metrics.{key} missing from response: {metrics:#}"))
}

fn wait_for_no_guest_queue_pressure(
    daemon: &FluxionDaemonHandle,
    vm_id: usize,
    timeout: Duration,
) -> serde_json::Value {
    let deadline = Instant::now() + timeout;
    loop {
        if let Some(metrics) = vm_metrics(daemon, vm_id) {
            let total_runqueue_depth = metric_u64(&metrics, "total_runqueue_depth");
            let avg_queue_delay_ns = metric_u64(&metrics, "avg_queue_delay_ns");
            let max_queue_delay_ns = metric_u64(&metrics, "max_queue_delay_ns");
            let active_core_count = metric_u64(&metrics, "active_core_count");
            if total_runqueue_depth == 0
                && avg_queue_delay_ns == 0
                && max_queue_delay_ns == 0
                && active_core_count == 0
            {
                return metrics;
            }
        }
        assert!(
            Instant::now() < deadline,
            "VM {vm_id} did not settle into zero-pressure Packet wait; metrics={:#?}; serial='{}'",
            vm_metrics(daemon, vm_id),
            serial_output(daemon, vm_id)
        );
        thread::sleep(Duration::from_millis(20));
    }
}

fn wait_for_zero_active_vcpus(
    daemon: &FluxionDaemonHandle,
    vm_id: usize,
    timeout: Duration,
) -> bool {
    let deadline = Instant::now() + timeout;
    loop {
        if active_core_count(daemon, vm_id) == Some(0) {
            return true;
        }
        if Instant::now() >= deadline {
            return active_core_count(daemon, vm_id) == Some(0);
        }
        thread::sleep(Duration::from_millis(20));
    }
}

/// A parked listener has nothing to do until traffic arrives, so nothing may
/// give it a core. If something did, the first frame would find it running and
/// no test could tell whether traffic wakes a parked VM.
fn assert_listener_stays_parked(daemon: &FluxionDaemonHandle, vm_id: usize) {
    let yields = |metrics: &serde_json::Value| metric_u64(metrics, "total_yield_count");
    let before = vm_metrics(daemon, vm_id).expect("listener metrics");
    thread::sleep(Duration::from_millis(300));
    let after = vm_metrics(daemon, vm_id).expect("listener metrics");
    assert!(
        metric_u64(&after, "active_core_count") == 0 && yields(&after) <= yields(&before) + 1,
        "parked Packet listener VM {vm_id} ran without traffic: {} yields in 300 ms; metrics={after:#}",
        yields(&after) - yields(&before),
    );
}

fn ensure_zero_core_listener(daemon: &FluxionDaemonHandle, vm_id: usize) {
    if wait_for_zero_active_vcpus(daemon, vm_id, Duration::from_secs(2)) {
        assert_listener_stays_parked(daemon, vm_id);
        return;
    }

    let vm = vm_name_for_id(daemon, vm_id);
    let response = daemon.send_cmd(&ApiCommand::Park {
        vm: vm.into(),
        vcpu_id: 0,
    });
    assert!(
        response.success,
        "failed to park Packet listener VM {vm_id}: {:?}; metrics={:#?}",
        response.message,
        vm_metrics(daemon, vm_id)
    );
    assert!(
        wait_for_zero_active_vcpus(daemon, vm_id, Duration::from_secs(5)),
        "Packet listener VM {vm_id} did not reach zero active vCPUs after park; metrics={:#?}; serial='{}'",
        vm_metrics(daemon, vm_id),
        serial_output(daemon, vm_id)
    );
    assert_listener_stays_parked(daemon, vm_id);
}

fn assert_stress_stats(
    daemon: &FluxionDaemonHandle,
    wake_callbacks_before: u64,
    require_wake_callback: bool,
) {
    let stats = packet_stats(daemon);
    assert!(
        packet_stat(&stats, "vm_tx_bytes") >= STRESS_PAYLOAD_FLOOR,
        "guest TX byte counter too small: {stats:#}"
    );
    assert!(
        packet_stat(&stats, "vm_rx_bytes") >= STRESS_PAYLOAD_FLOOR,
        "guest RX byte counter too small: {stats:#}"
    );
    assert!(
        packet_stat(&stats, "local_switch_bytes") >= STRESS_PAYLOAD_FLOOR,
        "local switch byte counter too small: {stats:#}"
    );
    if require_wake_callback {
        assert!(
            packet_stat(&stats, "wake_callbacks") > wake_callbacks_before,
            "Packet RX should have invoked at least one VM wake callback: {stats:#}"
        );
    } else {
        assert!(
            packet_stat(&stats, "lane_progress_requests") > 0,
            "spinning Packet RX should publish lane progress without requiring zero-core wake callbacks: {stats:#}"
        );
    }
    assert!(
        packet_stat(&stats, "lane_progress_tx_space_requests") > 0
            || packet_stat(&stats, "tx_space_wake_callbacks") > 0,
        "Packet TX drain should have published TX-space progress or invoked a zero-core wake callback: {stats:#}"
    );
}

fn run_stress_pair(daemon: &FluxionDaemonHandle, require_zero_core_listener: bool) {
    let server_vm = create_packet_vm(
        daemon,
        STRESS_SERVER_IP_U32,
        [0x02, 0x00, 0x00, 0x00, 0x77, 0x06],
    );
    boot_vm(daemon, server_vm, "packet_stress_server");
    wait_for_serial(
        daemon,
        server_vm,
        "packet_stress_server: listening",
        Duration::from_secs(20),
    );

    if require_zero_core_listener {
        ensure_zero_core_listener(daemon, server_vm);
    }

    let wake_callbacks_before = packet_stat(&packet_stats(daemon), "wake_callbacks");
    let client_vm = create_packet_vm(
        daemon,
        STRESS_CLIENT_IP_U32,
        [0x02, 0x00, 0x00, 0x00, 0x77, 0x07],
    );
    boot_vm(daemon, client_vm, "packet_stress_client");
    wait_for_serial(
        daemon,
        client_vm,
        "packet_stress_client: success",
        Duration::from_secs(60),
    );
    wait_for_serial(
        daemon,
        server_vm,
        "packet_stress_server: success",
        Duration::from_secs(60),
    );

    // Traffic must wake the listener only if the test parked it first.
    assert_stress_stats(daemon, wake_callbacks_before, require_zero_core_listener);
    destroy_vm(daemon, client_vm);
    destroy_vm(daemon, server_vm);
}

#[test]
fn packet_same_host_stress_guest_to_guest() {
    let Some(daemon) = spawn_packet_daemon(2) else {
        return;
    };

    run_stress_pair(&daemon, true);
    wait_for_vm_count(&daemon, 0, Duration::from_secs(5));
    daemon.stop();
}

#[test]
fn packet_same_host_sharded_stress_guest_to_guest() {
    let Some(daemon) = spawn_packet_daemon(4) else {
        return;
    };

    let server_vm = create_spinning_packet_vm_with_cores(
        &daemon,
        STRESS_SERVER_IP_U32,
        [0x02, 0x00, 0x00, 0x00, 0x77, 0x06],
        4,
    );
    boot_vm_with_env(
        &daemon,
        server_vm,
        "packet_stress_server",
        sharded_packet_env(),
    );
    wait_for_serial(
        &daemon,
        server_vm,
        "packet_stress_server: listening",
        Duration::from_secs(20),
    );

    let wake_callbacks_before = packet_stat(&packet_stats(&daemon), "wake_callbacks");
    let client_vm = create_spinning_packet_vm_with_cores(
        &daemon,
        STRESS_CLIENT_IP_U32,
        [0x02, 0x00, 0x00, 0x00, 0x77, 0x07],
        4,
    );
    boot_vm_with_env(
        &daemon,
        client_vm,
        "packet_stress_client",
        sharded_packet_env(),
    );
    wait_for_serial(
        &daemon,
        client_vm,
        "packet_stress_client: success",
        Duration::from_secs(60),
    );
    wait_for_serial(
        &daemon,
        server_vm,
        "packet_stress_server: success",
        Duration::from_secs(60),
    );

    assert_stress_stats(&daemon, wake_callbacks_before, false);
    let info = info_json(&daemon);
    assert_eq!(
        packet_profile_stat(&info, "rx_dispatch_drops"),
        0,
        "sharded Packet run should not drop at shard ingress: {info:#}"
    );
    assert_eq!(
        packet_profile_stat(&info, "rx_dispatch_frames"),
        0,
        "physically steered Packet lanes should bypass the guest RX dispatcher: {info:#}"
    );
    let stats = info
        .get("packet_service")
        .unwrap_or_else(|| panic!("packet_service missing from Fluxion info: {info:#}"));
    assert!(
        packet_stat(stats, "flow_hashable_frames") > 0,
        "sharded Packet run should exercise host-side flow steering: {info:#}"
    );
    assert!(
        packet_stat(stats, "lane_progress_requests") > 0,
        "sharded Packet run should publish lane-selected progress: {info:#}"
    );
    destroy_vm(&daemon, client_vm);
    destroy_vm(&daemon, server_vm);
    wait_for_vm_count(&daemon, 0, Duration::from_secs(5));
    daemon.stop();
}

#[test]
fn packet_blocked_accept_does_not_publish_guest_queue_pressure() {
    let Some(daemon) = spawn_packet_daemon(2) else {
        return;
    };

    let server_vm = create_packet_vm(
        &daemon,
        WAIT_PRESSURE_SERVER_IP_U32,
        [0x02, 0x00, 0x00, 0x00, 0x77, 0x14],
    );
    boot_vm(&daemon, server_vm, "packet_wait_pressure_server");
    wait_for_serial(
        &daemon,
        server_vm,
        "packet_wait_pressure_server: listening",
        Duration::from_secs(20),
    );
    let metrics = wait_for_no_guest_queue_pressure(&daemon, server_vm, Duration::from_secs(5));
    assert_eq!(metric_u64(&metrics, "total_runqueue_depth"), 0);
    assert_listener_stays_parked(&daemon, server_vm);

    let wake_callbacks_before = packet_stat(&packet_stats(&daemon), "wake_callbacks");
    let client_vm = create_packet_vm(
        &daemon,
        WAIT_PRESSURE_CLIENT_IP_U32,
        [0x02, 0x00, 0x00, 0x00, 0x77, 0x15],
    );
    boot_vm(&daemon, client_vm, "packet_wait_pressure_client");
    wait_for_serial(
        &daemon,
        client_vm,
        "packet_wait_pressure_client: success",
        Duration::from_secs(20),
    );
    wait_for_serial(
        &daemon,
        server_vm,
        "packet_wait_pressure_server: success",
        Duration::from_secs(20),
    );
    let stats = packet_stats(&daemon);
    assert!(
        packet_stat(&stats, "wake_callbacks") > wake_callbacks_before,
        "Packet traffic should wake the parked listener VM: {stats:#}"
    );

    destroy_vm(&daemon, client_vm);
    destroy_vm(&daemon, server_vm);
    wait_for_vm_count(&daemon, 0, Duration::from_secs(5));
    daemon.stop();
}

/// A VM that waits for a client needs no core until a thread that sleeps meanwhile
/// has to run again.
#[test]
fn packet_vm_without_a_core_wakes_up_for_its_sleeper() {
    let Some(daemon) = spawn_packet_daemon(1) else {
        return;
    };
    let server_vm = create_packet_vm(
        &daemon,
        SLEEP_SERVER_IP_U32,
        [0x02, 0x00, 0x00, 0x00, 0x77, 0x24],
    );
    boot_vm(&daemon, server_vm, "packet_sleep_server");
    wait_for_serial(
        &daemon,
        server_vm,
        "packet_sleep_server: asleep",
        Duration::from_secs(20),
    );
    assert!(
        wait_for_zero_active_vcpus(&daemon, server_vm, Duration::from_secs(2)),
        "the VM kept its core: {:#?}",
        vm_metrics(&daemon, server_vm)
    );
    assert!(
        !serial_output(&daemon, server_vm).contains("packet_sleep_server: awake"),
        "the thread was awake before the VM gave up its core"
    );
    wait_for_serial(
        &daemon,
        server_vm,
        "packet_sleep_server: awake",
        Duration::from_secs(20),
    );

    destroy_vm(&daemon, server_vm);
    wait_for_vm_count(&daemon, 0, Duration::from_secs(5));
    daemon.stop();
}

/// The guest looks at the network only between threads, so the host has to interrupt the
/// one that computes on the only vCPU.
#[test]
fn packet_vm_uses_the_network_while_a_thread_computes() {
    let Some((daemon, server_vm, client_vm)) = boot_compute_server_and_client(Vec::new()) else {
        return;
    };
    let output = wait_for_serial(
        &daemon,
        client_vm,
        "packet_compute_client: connected",
        Duration::from_secs(20),
    );
    println!("{output}");
    assert!(
        !serial_output(&daemon, server_vm).contains("packet_compute_server: computed"),
        "the VM accepted the connection only after the thread had computed"
    );

    destroy_vm(&daemon, client_vm);
    destroy_vm(&daemon, server_vm);
    wait_for_vm_count(&daemon, 0, Duration::from_secs(5));
    daemon.stop();
}

/// A thread whose data arrives while another one computes runs before that one's next turn.
#[test]
fn packet_vm_answers_before_the_next_turn_of_a_computing_thread() {
    let env = vec![("COUNT_TURNS".to_string(), "1".to_string())];
    let Some((daemon, server_vm, client_vm)) = boot_compute_server_and_client(env) else {
        return;
    };
    let output = wait_for_serial(
        &daemon,
        server_vm,
        "packet_compute_server: answered in order",
        Duration::from_secs(20),
    );
    println!("{output}");

    destroy_vm(&daemon, client_vm);
    destroy_vm(&daemon, server_vm);
    wait_for_vm_count(&daemon, 0, Duration::from_secs(5));
    daemon.stop();
}

/// Each gets one vCPU and a core of its own.
fn boot_compute_server_and_client(
    server_env: Vec<(String, String)>,
) -> Option<(FluxionDaemonHandle, usize, usize)> {
    let daemon = spawn_packet_daemon(2)?;
    let server_vm = create_packet_vm(
        &daemon,
        COMPUTE_SERVER_IP_U32,
        [0x02, 0x00, 0x00, 0x00, 0x77, 0x2c],
    );
    boot_vm_with_env(&daemon, server_vm, "packet_compute_server", server_env);
    wait_for_serial(
        &daemon,
        server_vm,
        "packet_compute_server: listening",
        Duration::from_secs(20),
    );
    let client_vm = create_packet_vm(
        &daemon,
        COMPUTE_CLIENT_IP_U32,
        [0x02, 0x00, 0x00, 0x00, 0x77, 0x2d],
    );
    boot_vm(&daemon, client_vm, "packet_compute_client");
    Some((daemon, server_vm, client_vm))
}

/// The address lookups fill the send queue and get no answer. The guest sees only between
/// threads that there is room again, so the host has to interrupt the computing one.
#[test]
fn packet_vm_gives_up_on_unknown_addresses_while_a_thread_computes() {
    let Some(daemon) = spawn_packet_daemon(1) else {
        return;
    };
    let mac = [0x02, 0x00, 0x00, 0x00, 0x77, 0x2e];
    let create = ApiCommand::Create {
        name: Some("packet-connect-to-nobody".to_string()),
        uuid: None,
        labels: Default::default(),
        max_cores: 1,
        // A quarter is for stacks, and each of the 256 connection attempts needs one.
        memory_mb: 384,
        priority: VmPriorityClass::BestEffort,
        guaranteed_cores: 0,
        spinning_vcpus: 0,
        // Long, so that all lookups come due between two interrupts.
        time_slice_us: Some(50_000),
        allowed_cores: None,
        net: Some(VmNetConfig::packet(
            CONNECT_TO_NOBODY_IP_U32,
            NETMASK_U32,
            0,
            mac,
        )),
    };
    let created = send_ok(&daemon, create, "create VM");
    let vm = created["vm_id"].as_u64().expect("create response vm_id") as usize;
    boot_vm(&daemon, vm, "packet_connect_to_nobody");
    wait_for_serial(
        &daemon,
        vm,
        "packet_connect_to_nobody: success",
        Duration::from_secs(30),
    );

    destroy_vm(&daemon, vm);
    wait_for_vm_count(&daemon, 0, Duration::from_secs(5));
    daemon.stop();
}

/// The guests check the results of the TCP calls themselves.
#[test]
fn packet_net_api_guest_to_guest() {
    let Some(daemon) = spawn_packet_daemon(2) else {
        return;
    };

    let server_vm = create_packet_vm(
        &daemon,
        NET_API_SERVER_IP_U32,
        [0x02, 0x00, 0x00, 0x00, 0x77, 0x18],
    );
    boot_vm(&daemon, server_vm, "api_net_listener");
    wait_for_serial(
        &daemon,
        server_vm,
        "api_net_listener: listening",
        Duration::from_secs(20),
    );
    let client_vm = create_packet_vm(
        &daemon,
        NET_API_CLIENT_IP_U32,
        [0x02, 0x00, 0x00, 0x00, 0x77, 0x19],
    );
    boot_vm(&daemon, client_vm, "api_net_client");
    for (vm, marker) in [
        (client_vm, "api_net_client: success"),
        (server_vm, "api_net_listener: success"),
    ] {
        wait_for_serial(&daemon, vm, marker, Duration::from_secs(20));
    }

    destroy_vm(&daemon, client_vm);
    destroy_vm(&daemon, server_vm);
    wait_for_vm_count(&daemon, 0, Duration::from_secs(5));
    daemon.stop();
}

/// Runs a program for `std` as `server` in one VM and as `client` in another. They check
/// the results. Their addresses end with `last_byte` and the number after it.
#[cfg(feature = "std-guests")]
fn run_std_server_and_client(name: &str, last_byte: u8) {
    let Some(daemon) = spawn_packet_daemon(2) else {
        return;
    };
    let program = guests::std_guest_path(name);
    // One vCPU, and several that share the connections: 4, or fewer if Fluxion has
    // fewer cores.
    let cores = info_json(&daemon)["num_vm_cores"].as_u64().unwrap() as usize;
    for vcpus in [1, cores.min(4)] {
        let addresses = |last_byte: u8| {
            let ip = u32::from_be_bytes([10, 77, 0, last_byte]);
            (ip, [0x02, 0x00, 0x00, 0x00, 0x77, last_byte])
        };
        let boot = |role, last_byte| {
            let (ip, mac) = addresses(last_byte);
            let vm = create_packet_vm_with_cores(&daemon, ip, mac, vcpus);
            boot_program(&daemon, vm, &program, &[role], Vec::new());
            vm
        };
        let limit = Duration::from_secs(60);
        let server_vm = boot("server", last_byte);
        wait_for_serial(&daemon, server_vm, "server: listening", limit);
        let client_vm = boot("client", last_byte + 1);
        // The server's program can end before the client has everything.
        wait_for_serial(&daemon, client_vm, "client: all checks passed", limit);
        wait_for_serial(&daemon, server_vm, "server: done", limit);

        // Both VMs stop then, and their addresses are free before they are destroyed.
        let mut vms = vec![client_vm, server_vm];
        for last_byte in [last_byte + 1, last_byte] {
            let (ip, mac) = addresses(last_byte);
            let deadline = Instant::now() + limit;
            let response = loop {
                let response = try_create_packet_vm(&daemon, ip, mac);
                if response.success || Instant::now() > deadline {
                    break response;
                }
                thread::sleep(Duration::from_millis(10));
            };
            assert!(response.success, "{:?}", response.message);
            vms.push(response.data.unwrap()["vm_id"].as_u64().unwrap() as usize);
        }
        let list = ApiCommand::List {
            labels: Default::default(),
        };
        let list = send_ok(&daemon, list, "list");
        for vm in &list.as_array().unwrap()[..2] {
            let success = serde_json::json!({"reason": "exited", "status": 0});
            assert_eq!(vm["ending"], success, "{vm}");
        }
        // What they have sent and received stays known.
        let info = info_json(&daemon);
        for vm in [client_vm, server_vm] {
            let network = (info["packet_vms"].as_array().unwrap().iter())
                .find(|network| network["vm_id"] == vm)
                .unwrap_or_else(|| panic!("nothing about VM {vm}: {info:#}"));
            assert_ne!(network["tx_bytes"], 0, "{network}");
            assert_ne!(network["rx_bytes"], 0, "{network}");
        }
        for vm in vms {
            destroy_vm(&daemon, vm);
        }
        wait_for_vm_count(&daemon, 0, Duration::from_secs(5));
    }
    daemon.stop();
}

/// Programs that use `std::net`.
#[cfg(feature = "std-guests")]
#[test]
fn packet_std_net_guest_to_guest() {
    run_std_server_and_client("network", 40);
}

/// Programs in which one thread waits for many connections.
#[cfg(feature = "std-guests")]
#[test]
fn packet_std_net_poller_guest_to_guest() {
    run_std_server_and_client("poller", 48);
}

/// Connections of tokio, with its runtime of one thread and with the one of many threads.
#[cfg(feature = "std-guests")]
#[test]
fn packet_std_net_tokio_guest_to_guest() {
    run_std_server_and_client("tokio_net", 56);
}

/// An axum server and a reqwest client.
#[cfg(feature = "std-guests")]
#[test]
fn packet_std_net_tokio_http_guest_to_guest() {
    run_std_server_and_client("tokio_http", 64);
}

#[test]
fn packet_serve_goes_on_after_refusing_connections() {
    let Some(daemon) = spawn_packet_daemon(2) else {
        return;
    };

    let server_vm = create_packet_vm(
        &daemon,
        SERVE_SERVER_IP_U32,
        [0x02, 0x00, 0x00, 0x00, 0x77, 0x1c],
    );
    boot_vm(&daemon, server_vm, "packet_serve_server");
    wait_for_serial(
        &daemon,
        server_vm,
        "packet_serve_server: listening",
        Duration::from_secs(20),
    );
    let client_vm = create_packet_vm(
        &daemon,
        SERVE_CLIENT_IP_U32,
        [0x02, 0x00, 0x00, 0x00, 0x77, 0x1d],
    );
    boot_vm(&daemon, client_vm, "packet_serve_client");
    wait_for_serial(
        &daemon,
        client_vm,
        "packet_serve_client: success",
        Duration::from_secs(60),
    );
    let output = serial_output(&daemon, server_vm);
    for reason in [
        "4 are open and that is the limit",
        "no memory for another thread",
    ] {
        assert!(output.contains(reason), "{reason:?} not in {output}");
    }

    destroy_vm(&daemon, client_vm);
    destroy_vm(&daemon, server_vm);
    wait_for_vm_count(&daemon, 0, Duration::from_secs(5));
    daemon.stop();
}

/// Several threads send on each connection and several receive, and together
/// they need more of the send queue than there is. A thread that nobody wakes
/// leaves the transfer unfinished.
fn run_shared_stream_pair(
    daemon: &FluxionDaemonHandle,
    max_cores: usize,
    client_env: Vec<(String, String)>,
) {
    let server_vm = create_packet_vm_with_cores(
        daemon,
        SHARED_STREAM_SERVER_IP_U32,
        [0x02, 0x00, 0x00, 0x00, 0x77, 0x22],
        max_cores,
    );
    boot_vm(daemon, server_vm, "packet_shared_stream_server");
    wait_for_serial(
        daemon,
        server_vm,
        "packet_shared_stream_server: listening",
        Duration::from_secs(20),
    );
    let client_vm = create_packet_vm_with_cores(
        daemon,
        SHARED_STREAM_CLIENT_IP_U32,
        [0x02, 0x00, 0x00, 0x00, 0x77, 0x23],
        max_cores,
    );
    boot_vm_with_env(daemon, client_vm, "packet_shared_stream_client", client_env);
    for (vm, marker) in [
        (client_vm, "packet_shared_stream_client: success"),
        (server_vm, "packet_shared_stream_server: success"),
    ] {
        wait_for_serial(daemon, vm, marker, Duration::from_secs(60));
    }
    destroy_vm(daemon, client_vm);
    destroy_vm(daemon, server_vm);
    wait_for_vm_count(daemon, 0, Duration::from_secs(5));
}

#[test]
fn packet_threads_share_streams() {
    let Some(daemon) = spawn_packet_daemon(2) else {
        return;
    };
    run_shared_stream_pair(&daemon, 1, Vec::new());
    daemon.stop();
}

#[test]
fn packet_threads_share_streams_on_several_cores() {
    let Some(daemon) = spawn_packet_daemon(4) else {
        return;
    };
    run_shared_stream_pair(&daemon, 4, Vec::new());
    daemon.stop();
}

/// Senders that the send queue turned away sleep, so they are not ready threads that the
/// host interrupts the computing one for. They go on only if it also does so for the
/// network, which tells them that there is room.
#[test]
fn packet_threads_share_streams_next_to_a_computing_thread() {
    let Some(daemon) = spawn_packet_daemon(2) else {
        return;
    };
    let compute = ("HF_COMPUTE".to_string(), "1".to_string());
    run_shared_stream_pair(&daemon, 1, vec![compute]);
    daemon.stop();
}

/// A VM that takes over the address of a vanished client does not know its
/// connection, so it answers the server's next packet with a reset.
#[test]
fn packet_blocked_send_fails_when_the_connection_is_reset() {
    let Some(daemon) = spawn_packet_daemon(2) else {
        return;
    };

    let server_vm = create_packet_vm(
        &daemon,
        RESET_SERVER_IP_U32,
        [0x02, 0x00, 0x00, 0x00, 0x77, 0x20],
    );
    boot_vm(&daemon, server_vm, "packet_reset_server");
    wait_for_serial(
        &daemon,
        server_vm,
        "packet_reset_server: listening",
        Duration::from_secs(20),
    );

    let client_mac = [0x02, 0x00, 0x00, 0x00, 0x77, 0x21];
    let client_vm = create_packet_vm(&daemon, RESET_CLIENT_IP_U32, client_mac);
    boot_vm(&daemon, client_vm, "packet_reset_client");
    wait_for_serial(
        &daemon,
        server_vm,
        "packet_reset_server: sending",
        Duration::from_secs(20),
    );
    // The client's window fills up, and the server has nothing to do but wait.
    assert!(
        wait_for_zero_active_vcpus(&daemon, server_vm, Duration::from_secs(20)),
        "the server never waited for the client"
    );
    destroy_vm(&daemon, client_vm);
    wait_for_vm_count(&daemon, 1, Duration::from_secs(5));

    let replacement_vm = create_packet_vm(&daemon, RESET_CLIENT_IP_U32, client_mac);
    boot_vm(&daemon, replacement_vm, "packet_teardown_server");
    wait_for_serial(
        &daemon,
        server_vm,
        "packet_reset_server: success",
        Duration::from_secs(20),
    );

    destroy_vm(&daemon, replacement_vm);
    destroy_vm(&daemon, server_vm);
    wait_for_vm_count(&daemon, 0, Duration::from_secs(5));
    daemon.stop();
}

#[test]
fn packet_duplicate_ip_rejected() {
    let Some(daemon) = spawn_packet_daemon(1) else {
        return;
    };

    let vm_id = create_packet_vm(
        &daemon,
        DUPLICATE_A_IP_U32,
        [0x02, 0x00, 0x00, 0x00, 0x77, 0x0a],
    );
    let response = try_create_packet_vm(
        &daemon,
        DUPLICATE_A_IP_U32,
        [0x02, 0x00, 0x00, 0x00, 0x77, 0x0b],
    );
    assert!(
        !response.success,
        "duplicate Packet IPv4 create unexpectedly succeeded: {response:?}"
    );
    let message = response.message.unwrap_or_default();
    assert!(
        message.contains("IPv4") || message.contains("ipv4"),
        "duplicate IPv4 rejection should name the address conflict, got: {message:?}"
    );
    destroy_vm(&daemon, vm_id);
    daemon.stop();
}

#[test]
fn packet_duplicate_mac_rejected() {
    let Some(daemon) = spawn_packet_daemon(1) else {
        return;
    };

    let duplicate_mac = [0x02, 0x00, 0x00, 0x00, 0x77, 0x0c];
    let vm_id = create_packet_vm(&daemon, DUPLICATE_A_IP_U32, duplicate_mac);
    let response = try_create_packet_vm(&daemon, DUPLICATE_B_IP_U32, duplicate_mac);
    assert!(
        !response.success,
        "duplicate Packet MAC create unexpectedly succeeded: {response:?}"
    );
    let message = response.message.unwrap_or_default();
    assert!(
        message.contains("MAC") || message.contains("mac"),
        "duplicate MAC rejection should name the address conflict, got: {message:?}"
    );
    destroy_vm(&daemon, vm_id);
    daemon.stop();
}

#[test]
fn packet_identity_released_after_destroy() {
    let Some(daemon) = spawn_packet_daemon(1) else {
        return;
    };

    let mac = [0x02, 0x00, 0x00, 0x00, 0x77, 0x0d];
    let vm_id = create_packet_vm(&daemon, DUPLICATE_A_IP_U32, mac);
    destroy_vm(&daemon, vm_id);
    wait_for_vm_count(&daemon, 0, Duration::from_secs(5));

    let replacement_vm = create_packet_vm(&daemon, DUPLICATE_A_IP_U32, mac);
    destroy_vm(&daemon, replacement_vm);
    daemon.stop();
}

#[test]
fn packet_teardown_during_active_connection_keeps_daemon_healthy() {
    let Some(daemon) = spawn_packet_daemon(2) else {
        return;
    };

    let server_vm = create_packet_vm(
        &daemon,
        TEARDOWN_SERVER_IP_U32,
        [0x02, 0x00, 0x00, 0x00, 0x77, 0x08],
    );
    boot_vm(&daemon, server_vm, "packet_teardown_server");
    wait_for_serial(
        &daemon,
        server_vm,
        "packet_teardown_server: listening",
        Duration::from_secs(20),
    );

    let client_vm = create_packet_vm(
        &daemon,
        TEARDOWN_CLIENT_IP_U32,
        [0x02, 0x00, 0x00, 0x00, 0x77, 0x09],
    );
    boot_vm(&daemon, client_vm, "packet_teardown_client");
    wait_for_serial(
        &daemon,
        client_vm,
        "packet_teardown_client: connected",
        Duration::from_secs(20),
    );
    wait_for_serial(
        &daemon,
        server_vm,
        "packet_teardown_server: connected",
        Duration::from_secs(20),
    );

    destroy_vm(&daemon, server_vm);
    let info = info_json(&daemon);
    assert!(
        info.get("num_vms")
            .and_then(serde_json::Value::as_u64)
            .is_some(),
        "Fluxion Info should remain available after active Packet teardown: {info:#}"
    );
    destroy_vm(&daemon, client_vm);
    wait_for_vm_count(&daemon, 0, Duration::from_secs(5));

    run_stress_pair(&daemon, false);
    wait_for_vm_count(&daemon, 0, Duration::from_secs(5));
    daemon.stop();
}
