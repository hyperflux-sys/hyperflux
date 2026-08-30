#![cfg(feature = "dpdk-net")]

use std::fs;
use std::io::{Read, Write};
use std::net::{SocketAddr, TcpListener, TcpStream};
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use fluxion::client::{send_command_with_timeout, wait_for_socket};
use fluxion::control::ApiCommand;
use hyperflux_common::NET_DEFAULT_MTU;
use hyperflux_vmm::VmNetConfig;
use hyperflux_vmm::orchestrator::VmPriorityClass;
use hyperflux_vmm::vm::VmNetJumboFrame;

const HOST_IP: &str = "10.77.0.1";
const LISTENER_IP_U32: u32 = 0x0a4d_0002;
const HOST_CLIENT_IP_U32: u32 = 0x0a4d_0004;
const GUEST_CLIENT_IP_U32: u32 = 0x0a4d_0005;
const STRESS_SERVER_IP_U32: u32 = 0x0a4d_0006;
const STRESS_CLIENT_IP_U32: u32 = 0x0a4d_0007;
const NETMASK_U32: u32 = 0xffff_ff00;
const BULK_LEN: usize = 32 * 1024;
const STRESS_BULK_LEN: usize = 256 * 1024;
const STRESS_CONNECTIONS: usize = 4;
const CHUNK: usize = 512;
const GUEST_TO_HOST_SEED: u8 = 0x35;
const HOST_TO_GUEST_CLIENT_SEED: u8 = 0xa9;
const HOST_TO_LISTENER_SEED: u8 = 0x41;
const LISTENER_TO_HOST_SEED: u8 = 0xc1;
static VM_NAME_COUNTER: AtomicUsize = AtomicUsize::new(0);

struct FluxionChild {
    child: Child,
    socket_path: PathBuf,
}

impl Drop for FluxionChild {
    fn drop(&mut self) {
        if matches!(self.child.try_wait(), Ok(Some(_))) {
            return;
        }

        let _ = send_command_with_timeout(
            &self.socket_path,
            &ApiCommand::Shutdown,
            Duration::from_secs(5),
        );
        let deadline = Instant::now() + Duration::from_secs(5);
        while Instant::now() < deadline {
            if matches!(self.child.try_wait(), Ok(Some(_))) {
                return;
            }
            std::thread::sleep(Duration::from_millis(20));
        }

        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

struct TempDir {
    path: PathBuf,
}

impl TempDir {
    fn new() -> Self {
        let now = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_nanos();
        let path = std::env::temp_dir().join(format!(
            "hyperflux-packet-live-{}-{now}",
            std::process::id()
        ));
        fs::create_dir_all(&path).expect("create packet temp dir");
        Self { path }
    }
}

impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.path);
    }
}

fn guest_app_path(name: &str) -> PathBuf {
    let path = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .parent()
        .unwrap()
        .join(format!(
            "hyperflux-guest-apps/target/x86_64-unknown-none/release/examples/{name}"
        ));
    assert!(
        path.exists(),
        "guest app {name:?} was not built at {}",
        path.display()
    );
    path
}

fn spawn_fluxion(socket_path: &Path, iface: &str) -> FluxionChild {
    let mut cmd = Command::new(env!("CARGO_BIN_EXE_fluxion"));
    cmd.arg("--socket")
        .arg(socket_path)
        .arg("--dpdk-af-packet-iface")
        .arg(iface)
        .stdout(Stdio::inherit())
        .stderr(Stdio::inherit());

    if let Ok(allowed) = std::env::var("HF_PACKET_ALLOWED_CORES")
        && !allowed.is_empty()
    {
        cmd.arg("--allowed-cores").arg(allowed);
    }
    if let Ok(core) = std::env::var("HF_PACKET_CONTROL_CORE")
        && !core.is_empty()
    {
        cmd.arg("--control-core").arg(core);
    }
    if let Ok(core) = std::env::var("HF_PACKET_DATAPLANE_CORE")
        && !core.is_empty()
    {
        cmd.arg("--dataplane-core").arg(core);
    }
    if let Ok(core) = std::env::var("HF_PACKET_NET_CORE")
        && !core.is_empty()
    {
        cmd.arg("--net-core").arg(core);
    }
    if let Ok(mtu) = std::env::var("HF_PACKET_DPDK_MTU")
        && !mtu.is_empty()
    {
        cmd.arg("--dpdk-mtu").arg(mtu);
    }

    FluxionChild {
        child: cmd.spawn().expect("spawn fluxion with dpdk-net"),
        socket_path: socket_path.to_path_buf(),
    }
}

fn send_ok(socket_path: &Path, cmd: ApiCommand, label: &str) -> serde_json::Value {
    let response = send_command_with_timeout(socket_path, &cmd, Duration::from_secs(30))
        .unwrap_or_else(|error| panic!("{label}: control request failed: {error}"));
    assert!(
        response.success,
        "{label}: control request returned error: {:?}",
        response.message
    );
    response.data.unwrap_or(serde_json::Value::Null)
}

fn info_json(socket_path: &Path) -> serde_json::Value {
    match send_command_with_timeout(socket_path, &ApiCommand::Info, Duration::from_secs(5)) {
        Ok(response) if response.success => response.data.unwrap_or(serde_json::Value::Null),
        Ok(response) => serde_json::json!({
            "info_error": response.message,
        }),
        Err(error) => serde_json::json!({
            "info_error": error.to_string(),
        }),
    }
}

fn packet_vm_mtu() -> u16 {
    std::env::var("HF_PACKET_VM_MTU")
        .ok()
        .or_else(|| std::env::var("HF_PACKET_NET_MTU").ok())
        .filter(|value| !value.is_empty())
        .and_then(|value| value.parse::<u16>().ok())
        .unwrap_or(NET_DEFAULT_MTU)
}

fn packet_vm_jumbo_frame() -> VmNetJumboFrame {
    match std::env::var("HF_PACKET_VM_JUMBO_FRAME")
        .ok()
        .filter(|value| !value.is_empty())
        .as_deref()
    {
        Some("enabled") => VmNetJumboFrame::Enabled,
        Some("disabled") => VmNetJumboFrame::Disabled,
        _ => VmNetJumboFrame::Auto,
    }
}

fn packet_vm_net_config(ip: u32, mac: [u8; 6]) -> VmNetConfig {
    let mut net = VmNetConfig::packet(ip, NETMASK_U32, 0, mac);
    net.mtu = packet_vm_mtu();
    net.jumbo_frame = packet_vm_jumbo_frame();
    net
}

fn create_packet_vm(socket_path: &Path, ip: u32, mac: [u8; 6]) -> usize {
    let name = format!(
        "packet-live-{}",
        VM_NAME_COUNTER.fetch_add(1, Ordering::Relaxed)
    );
    let data = send_ok(
        socket_path,
        ApiCommand::Create {
            name: Some(name),
            uuid: None,
            labels: Default::default(),
            max_cores: 1,
            memory_mb: 64,
            priority: VmPriorityClass::BestEffort,
            guaranteed_cores: 0,
            spinning_vcpus: 0,
            allowed_cores: None,
            net: Some(packet_vm_net_config(ip, mac)),
        },
        "create packet VM",
    );
    data["vm_id"].as_u64().expect("create response vm_id") as usize
}

fn vm_name_for_id(socket_path: &Path, vm_id: usize) -> String {
    let data = send_ok(
        socket_path,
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

fn boot_vm(socket_path: &Path, vm_id: usize, guest_name: &str) {
    let elf_path = guest_app_path(guest_name);
    let vm = vm_name_for_id(socket_path, vm_id);
    send_ok(
        socket_path,
        ApiCommand::Boot {
            vm: vm.into(),
            elf_path: elf_path.to_string_lossy().into_owned(),
            attached_dirs: Vec::new(),
            args: Vec::new(),
            env: Vec::new(),
        },
        &format!("boot {guest_name}"),
    );
}

fn serial_output(socket_path: &Path, vm_id: usize) -> String {
    let vm = vm_name_for_id(socket_path, vm_id);
    let data = send_ok(
        socket_path,
        ApiCommand::SerialOutput { vm: vm.into() },
        "serial output",
    );
    data.get("output")
        .and_then(|value| value.as_str())
        .unwrap_or_default()
        .to_string()
}

fn wait_for_serial(socket_path: &Path, vm_id: usize, needle: &str, timeout: Duration) -> String {
    let deadline = Instant::now() + timeout;
    loop {
        let output = serial_output(socket_path, vm_id);
        if output.contains(needle) {
            return output;
        }
        if Instant::now() >= deadline {
            let info = info_json(socket_path);
            panic!(
                "timed out waiting for VM {vm_id} serial marker {needle:?}; output:\n{output}\nFluxion info:\n{info:#}"
            );
        }
        std::thread::sleep(Duration::from_millis(50));
    }
}

fn connect_with_timeout(addr: SocketAddr, timeout: Duration) -> TcpStream {
    let deadline = Instant::now() + timeout;
    loop {
        match TcpStream::connect_timeout(&addr, Duration::from_millis(200)) {
            Ok(stream) => return stream,
            Err(error) => {
                if Instant::now() >= deadline {
                    panic!("timed out connecting to {addr}: {error}");
                }
                std::thread::sleep(Duration::from_millis(50));
            }
        }
    }
}

fn pattern_byte(offset: usize, seed: u8) -> u8 {
    seed ^ (offset as u8).wrapping_mul(37) ^ ((offset >> 8) as u8).wrapping_mul(13)
}

fn fill_pattern(buf: &mut [u8], offset: usize, seed: u8) {
    for (idx, byte) in buf.iter_mut().enumerate() {
        *byte = pattern_byte(offset + idx, seed);
    }
}

fn write_pattern(stream: &mut TcpStream, total: usize, seed: u8, label: &str) {
    let mut offset = 0;
    let mut buf = [0u8; CHUNK];
    while offset < total {
        let len = std::cmp::min(CHUNK, total - offset);
        fill_pattern(&mut buf[..len], offset, seed);
        stream
            .write_all(&buf[..len])
            .unwrap_or_else(|error| panic!("{label}: write pattern failed: {error}"));
        offset += len;
    }
    stream
        .flush()
        .unwrap_or_else(|error| panic!("{label}: flush pattern failed: {error}"));
}

fn read_pattern(stream: &mut TcpStream, total: usize, seed: u8, label: &str) {
    let mut offset = 0;
    let mut buf = [0u8; CHUNK];
    let mut expected = [0u8; CHUNK];
    while offset < total {
        let len = std::cmp::min(CHUNK, total - offset);
        stream
            .read_exact(&mut buf[..len])
            .unwrap_or_else(|error| panic!("{label}: read pattern failed: {error}"));
        fill_pattern(&mut expected[..len], offset, seed);
        assert_eq!(&buf[..len], &expected[..len], "{label}: pattern mismatch");
        offset += len;
    }
}

fn packet_stat(stats: &serde_json::Value, key: &str) -> u64 {
    stats
        .get(key)
        .and_then(|value| value.as_u64())
        .unwrap_or_else(|| panic!("packet_service.{key} missing from Fluxion info: {stats:#}"))
}

fn json_u64<'a>(parent: &'a serde_json::Value, key: &str, label: &str) -> u64 {
    parent
        .get(key)
        .and_then(|value| value.as_u64())
        .unwrap_or_else(|| panic!("{label}.{key} missing from Fluxion info: {parent:#}"))
}

fn expected_dpdk_mtu() -> u64 {
    std::env::var("HF_PACKET_DPDK_MTU")
        .ok()
        .and_then(|value| value.parse::<u64>().ok())
        .unwrap_or(NET_DEFAULT_MTU as u64)
}

fn assert_af_packet_dpdk_info(info: &serde_json::Value) {
    let dpdk = info
        .get("dpdk")
        .unwrap_or_else(|| panic!("dpdk missing from Fluxion info: {info:#}"));
    assert_eq!(
        dpdk.get("backend").and_then(|value| value.as_str()),
        Some("af_packet")
    );
    let expected_mtu = expected_dpdk_mtu();
    assert_eq!(json_u64(dpdk, "mtu", "dpdk"), expected_mtu);
    assert_eq!(json_u64(dpdk, "max_mtu", "dpdk"), expected_mtu);
    assert_eq!(json_u64(dpdk, "rx_queues", "dpdk"), 1);
    assert_eq!(json_u64(dpdk, "tx_queues", "dpdk"), 1);
    assert_eq!(json_u64(dpdk, "rx_truncated_frames", "dpdk"), 0);
    assert_eq!(json_u64(dpdk, "tx_oversized_drops", "dpdk"), 0);
}

fn expected_packet_mtu() -> u64 {
    packet_vm_net_config(LISTENER_IP_U32, [0x02, 0x00, 0x00, 0x00, 0x77, 0x02]).effective_mtu()
        as u64
}

fn assert_packet_vms_expected_mtu(info: &serde_json::Value) {
    let packet_vms = info
        .get("packet_vms")
        .and_then(|value| value.as_array())
        .unwrap_or_else(|| panic!("packet_vms missing from Fluxion info: {info:#}"));
    assert!(!packet_vms.is_empty(), "no Packet VM snapshots: {info:#}");
    let expected_mtu = expected_packet_mtu();
    let expected_jumbo = expected_mtu > NET_DEFAULT_MTU as u64;
    for vm in packet_vms {
        assert_eq!(
            vm.get("effective_mtu").and_then(|value| value.as_u64()),
            Some(expected_mtu),
            "Packet VM effective MTU mismatch for copy DPDK: {vm:#}"
        );
        assert_eq!(
            vm.get("jumbo_enabled").and_then(|value| value.as_bool()),
            Some(expected_jumbo),
            "Packet VM jumbo state mismatch for copy DPDK: {vm:#}"
        );
    }
}

fn host_echo_server() -> std::thread::JoinHandle<()> {
    std::thread::spawn(|| {
        let listener = TcpListener::bind((HOST_IP, 34001))
            .expect("bind host Packet server on 10.77.0.1:34001");
        listener
            .set_nonblocking(true)
            .expect("set host Packet server nonblocking");
        let deadline = Instant::now() + Duration::from_secs(20);
        let (mut stream, _) = loop {
            match listener.accept() {
                Ok(pair) => break pair,
                Err(error) if error.kind() == std::io::ErrorKind::WouldBlock => {
                    if Instant::now() >= deadline {
                        panic!("host Packet server timed out waiting for guest client");
                    }
                    std::thread::sleep(Duration::from_millis(20));
                }
                Err(error) => panic!("host Packet server accept failed: {error}"),
            }
        };
        let mut request = [0u8; 4];
        stream
            .read_exact(&mut request)
            .expect("read PING from guest");
        assert_eq!(&request, b"PING");
        stream.write_all(b"PONG").expect("write PONG to guest");
        stream.flush().expect("flush PONG to guest");
        read_pattern(
            &mut stream,
            BULK_LEN,
            GUEST_TO_HOST_SEED,
            "host server bulk request",
        );
        write_pattern(
            &mut stream,
            BULK_LEN,
            HOST_TO_GUEST_CLIENT_SEED,
            "host server bulk reply",
        );
    })
}

/// Live Packet AF_PACKET validation.
///
/// Prerequisites:
/// - compile with `--features "dpdk-net testing"`
/// - create a veth pair where Linux owns `10.77.0.1/24` on one side
/// - pass the peer interface through `HF_PACKET_AF_PACKET_IFACE`
///
/// The helper script `scripts/run-packet-af-packet-live.sh` performs that
/// setup and runs this ignored test.
#[test]
#[ignore = "requires root/CAP_NET_ADMIN setup and a DPDK AF_PACKET interface"]
fn packet_af_packet_guest_host_and_guest_guest_live() {
    let iface = std::env::var("HF_PACKET_AF_PACKET_IFACE")
        .expect("set HF_PACKET_AF_PACKET_IFACE or run scripts/run-packet-af-packet-live.sh");
    let temp = TempDir::new();
    let socket_path = temp.path.join("fluxion.sock");
    let _fluxion = spawn_fluxion(&socket_path, &iface);
    assert!(
        wait_for_socket(&socket_path, Duration::from_secs(10)),
        "Fluxion socket did not appear at {}",
        socket_path.display()
    );

    let listener_vm = create_packet_vm(
        &socket_path,
        LISTENER_IP_U32,
        [0x02, 0x00, 0x00, 0x00, 0x77, 0x02],
    );
    boot_vm(&socket_path, listener_vm, "packet_listener");
    wait_for_serial(
        &socket_path,
        listener_vm,
        "packet_listener: listening host",
        Duration::from_secs(20),
    );

    let guest_client_server = host_echo_server();
    let host_client_vm = create_packet_vm(
        &socket_path,
        HOST_CLIENT_IP_U32,
        [0x02, 0x00, 0x00, 0x00, 0x77, 0x04],
    );
    boot_vm(&socket_path, host_client_vm, "packet_host_client");
    wait_for_serial(
        &socket_path,
        host_client_vm,
        "packet_host_client: success",
        Duration::from_secs(20),
    );
    guest_client_server
        .join()
        .expect("host Packet echo server thread");

    let mut stream =
        connect_with_timeout("10.77.0.2:34002".parse().unwrap(), Duration::from_secs(20));
    stream.write_all(b"HELLO").expect("write HELLO to guest");
    stream.flush().expect("flush HELLO to guest");
    let mut reply = [0u8; 5];
    stream
        .read_exact(&mut reply)
        .expect("read WORLD from guest");
    assert_eq!(&reply, b"WORLD");
    write_pattern(
        &mut stream,
        BULK_LEN,
        HOST_TO_LISTENER_SEED,
        "host client bulk request",
    );
    read_pattern(
        &mut stream,
        BULK_LEN,
        LISTENER_TO_HOST_SEED,
        "host client bulk reply",
    );

    wait_for_serial(
        &socket_path,
        listener_vm,
        "packet_listener: listening vm",
        Duration::from_secs(20),
    );

    let guest_client_vm = create_packet_vm(
        &socket_path,
        GUEST_CLIENT_IP_U32,
        [0x02, 0x00, 0x00, 0x00, 0x77, 0x05],
    );
    boot_vm(&socket_path, guest_client_vm, "packet_guest_client");
    wait_for_serial(
        &socket_path,
        guest_client_vm,
        "packet_guest_client: success",
        Duration::from_secs(20),
    );
    wait_for_serial(
        &socket_path,
        listener_vm,
        "packet_listener: success",
        Duration::from_secs(20),
    );

    let stress_server_vm = create_packet_vm(
        &socket_path,
        STRESS_SERVER_IP_U32,
        [0x02, 0x00, 0x00, 0x00, 0x77, 0x06],
    );
    boot_vm(&socket_path, stress_server_vm, "packet_stress_server");
    wait_for_serial(
        &socket_path,
        stress_server_vm,
        "packet_stress_server: listening",
        Duration::from_secs(20),
    );

    let stress_client_vm = create_packet_vm(
        &socket_path,
        STRESS_CLIENT_IP_U32,
        [0x02, 0x00, 0x00, 0x00, 0x77, 0x07],
    );
    boot_vm(&socket_path, stress_client_vm, "packet_stress_client");
    wait_for_serial(
        &socket_path,
        stress_client_vm,
        "packet_stress_client: success",
        Duration::from_secs(60),
    );
    wait_for_serial(
        &socket_path,
        stress_server_vm,
        "packet_stress_server: success",
        Duration::from_secs(60),
    );

    let info = info_json(&socket_path);
    assert_af_packet_dpdk_info(&info);
    assert_packet_vms_expected_mtu(&info);
    let packet_stats = info
        .get("packet_service")
        .unwrap_or_else(|| panic!("packet_service missing from Fluxion info: {info:#}"));
    assert!(
        packet_stat(packet_stats, "vm_tx_bytes") >= (BULK_LEN * 2) as u64,
        "guest TX byte counter too small: {packet_stats:#}"
    );
    assert!(
        packet_stat(packet_stats, "vm_rx_bytes") >= (BULK_LEN * 2) as u64,
        "guest RX byte counter too small: {packet_stats:#}"
    );
    let external_tx_bytes = packet_stat(packet_stats, "external_tx_bytes").saturating_add(
        packet_stat(packet_stats, "external_tx_borrowed_direct_bytes"),
    );
    assert!(
        external_tx_bytes >= BULK_LEN as u64,
        "external TX byte counters too small: owned_plus_borrowed={external_tx_bytes} {packet_stats:#}"
    );
    assert!(
        packet_stat(packet_stats, "external_rx_bytes") >= BULK_LEN as u64,
        "external RX byte counter too small: {packet_stats:#}"
    );
    assert!(
        packet_stat(packet_stats, "local_switch_bytes")
            >= (BULK_LEN + STRESS_BULK_LEN * STRESS_CONNECTIONS * 2) as u64,
        "local switch byte counter too small: {packet_stats:#}"
    );

    let _ = send_command_with_timeout(
        &socket_path,
        &ApiCommand::Destroy {
            vm: vm_name_for_id(&socket_path, stress_client_vm).into(),
        },
        Duration::from_secs(10),
    );
    let _ = send_command_with_timeout(
        &socket_path,
        &ApiCommand::Destroy {
            vm: vm_name_for_id(&socket_path, stress_server_vm).into(),
        },
        Duration::from_secs(10),
    );
    let _ = send_command_with_timeout(
        &socket_path,
        &ApiCommand::Destroy {
            vm: vm_name_for_id(&socket_path, guest_client_vm).into(),
        },
        Duration::from_secs(10),
    );
    let _ = send_command_with_timeout(
        &socket_path,
        &ApiCommand::Destroy {
            vm: vm_name_for_id(&socket_path, host_client_vm).into(),
        },
        Duration::from_secs(10),
    );
    let _ = send_command_with_timeout(
        &socket_path,
        &ApiCommand::Destroy {
            vm: vm_name_for_id(&socket_path, listener_vm).into(),
        },
        Duration::from_secs(10),
    );
}
