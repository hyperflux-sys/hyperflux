#![cfg(feature = "dpdk-net")]

use std::fs;
use std::io::{Read, Write};
use std::net::{SocketAddr, TcpListener, TcpStream};
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Output, Stdio};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use fluxion::client::{send_command_with_timeout, wait_for_socket};
use fluxion::control::ApiCommand;
use hyperflux_common::NET_DEFAULT_MTU;
use hyperflux_vmm::VmNetConfig;
use hyperflux_vmm::orchestrator::VmPriorityClass;
use hyperflux_vmm::vm::VmNetJumboFrame;

const HOST_IP: &str = "10.77.0.1";
const LISTENER_IP: &str = "10.77.0.2";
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
            "hyperflux-packet-pci-live-{}-{now}",
            std::process::id()
        ));
        fs::create_dir_all(&path).expect("create packet PCI temp dir");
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

fn env_nonempty(name: &str) -> Option<String> {
    std::env::var(name).ok().filter(|value| !value.is_empty())
}

fn remote_peer() -> Option<String> {
    env_nonempty("HF_PACKET_REMOTE_PEER")
}

fn remote_ssh_command() -> Command {
    let peer = remote_peer().expect("HF_PACKET_REMOTE_PEER is required for remote peer command");
    let mut cmd = Command::new("ssh");
    cmd.arg("-o")
        .arg("BatchMode=yes")
        .arg("-o")
        .arg("ConnectTimeout=8");
    if let Some(key) = env_nonempty("HF_PACKET_REMOTE_SSH_KEY") {
        cmd.arg("-i").arg(key).arg("-o").arg("IdentitiesOnly=yes");
    }
    if let Some(known_hosts) = env_nonempty("HF_PACKET_REMOTE_KNOWN_HOSTS") {
        cmd.arg("-o")
            .arg(format!("UserKnownHostsFile={known_hosts}"));
    }
    cmd.arg(peer);
    cmd
}

fn spawn_fluxion(socket_path: &Path, pci_addr: &str) -> FluxionChild {
    let mut cmd = Command::new(env!("CARGO_BIN_EXE_fluxion"));
    cmd.arg("--socket")
        .arg(socket_path)
        .arg("--dpdk-pci-addr")
        .arg(pci_addr)
        .stdout(Stdio::inherit())
        .stderr(Stdio::inherit());

    if let Some(port_id) = env_nonempty("HF_PACKET_DPDK_PORT_ID") {
        cmd.arg("--dpdk-port-id").arg(port_id);
    }
    if let Some(rx_desc) = env_nonempty("HF_PACKET_DPDK_RX_DESC") {
        cmd.arg("--dpdk-rx-desc").arg(rx_desc);
    }
    if let Some(tx_desc) = env_nonempty("HF_PACKET_DPDK_TX_DESC") {
        cmd.arg("--dpdk-tx-desc").arg(tx_desc);
    }
    if let Some(mtu) = env_nonempty("HF_PACKET_DPDK_MTU") {
        cmd.arg("--dpdk-mtu").arg(mtu);
    }
    if let Some(eal_args) = env_nonempty("HF_PACKET_DPDK_EAL_ARGS") {
        for arg in eal_args.split_whitespace() {
            cmd.arg("--dpdk-eal-arg").arg(arg);
        }
    }

    if let Some(allowed) = env_nonempty("HF_PACKET_ALLOWED_CORES") {
        cmd.arg("--allowed-cores").arg(allowed);
    }
    if let Some(core) = env_nonempty("HF_PACKET_CONTROL_CORE") {
        cmd.arg("--control-core").arg(core);
    }
    if let Some(core) = env_nonempty("HF_PACKET_DATAPLANE_CORE") {
        cmd.arg("--dataplane-core").arg(core);
    }
    if let Some(core) = env_nonempty("HF_PACKET_NET_CORE") {
        cmd.arg("--net-core").arg(core);
    }

    FluxionChild {
        child: cmd.spawn().expect("spawn fluxion with DPDK PCI PMD"),
        socket_path: socket_path.to_path_buf(),
    }
}

fn spawn_remote_python(label: &str, script: &str) -> Child {
    let mut child = remote_ssh_command()
        .arg("python3")
        .arg("-u")
        .arg("-")
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap_or_else(|error| panic!("{label}: spawn remote python failed: {error}"));
    {
        let stdin = child
            .stdin
            .as_mut()
            .unwrap_or_else(|| panic!("{label}: remote python stdin missing"));
        stdin
            .write_all(script.as_bytes())
            .unwrap_or_else(|error| panic!("{label}: write remote python script failed: {error}"));
    }
    drop(child.stdin.take());
    child
}

fn wait_remote_file(path: &str, timeout: Duration) -> bool {
    let deadline = Instant::now() + timeout;
    while Instant::now() < deadline {
        match remote_ssh_command()
            .arg("test")
            .arg("-f")
            .arg(path)
            .status()
        {
            Ok(status) if status.success() => return true,
            Ok(_) | Err(_) => std::thread::sleep(Duration::from_millis(20)),
        }
    }
    false
}

fn wait_remote_python(mut child: Child, label: &str, timeout: Duration) -> Output {
    let deadline = Instant::now() + timeout;
    loop {
        match child.try_wait() {
            Ok(Some(_)) => {
                return child.wait_with_output().unwrap_or_else(|error| {
                    panic!("{label}: collect remote output failed: {error}")
                });
            }
            Ok(None) if Instant::now() < deadline => {
                std::thread::sleep(Duration::from_millis(20));
            }
            Ok(None) => {
                let _ = child.kill();
                let output = child.wait_with_output().unwrap_or_else(|error| {
                    panic!("{label}: collect killed remote output failed: {error}")
                });
                panic_remote_output(label, "timed out", &output);
            }
            Err(error) => panic!("{label}: wait remote python failed: {error}"),
        }
    }
}

fn panic_remote_output(label: &str, reason: &str, output: &Output) -> ! {
    panic!(
        "{label}: remote peer {reason}; status={:?}\nstdout:\n{}\nstderr:\n{}",
        output.status.code(),
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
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
    env_nonempty("HF_PACKET_VM_MTU")
        .or_else(|| env_nonempty("HF_PACKET_NET_MTU"))
        .and_then(|value| value.parse::<u16>().ok())
        .unwrap_or(NET_DEFAULT_MTU)
}

fn packet_vm_jumbo_frame() -> VmNetJumboFrame {
    match env_nonempty("HF_PACKET_VM_JUMBO_FRAME").as_deref() {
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
    let name = format!("packet-pci-{ip:08x}");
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
        "create Packet VM",
    );
    data["vm_id"].as_u64().expect("create response vm_id") as usize
}

fn boot_vm(socket_path: &Path, vm_id: usize, guest_name: &str) {
    let elf_path = guest_app_path(guest_name);
    send_ok(
        socket_path,
        ApiCommand::Boot {
            vm: vm_id.into(),
            elf_path: elf_path.to_string_lossy().into_owned(),
            attached_dirs: Vec::new(),
            args: Vec::new(),
            env: Vec::new(),
        },
        &format!("boot {guest_name}"),
    );
}

fn serial_output(socket_path: &Path, vm_id: usize) -> String {
    let data = send_ok(
        socket_path,
        ApiCommand::SerialOutput { vm: vm_id.into() },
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

fn connect_with_timeout(socket_path: &Path, addr: SocketAddr, timeout: Duration) -> TcpStream {
    let deadline = Instant::now() + timeout;
    loop {
        match TcpStream::connect_timeout(&addr, Duration::from_millis(200)) {
            Ok(stream) => return stream,
            Err(error) => {
                if Instant::now() >= deadline {
                    let info = info_json(socket_path);
                    let hint = if info
                        .get("dpdk")
                        .and_then(|dpdk| dpdk.get("rx_frames"))
                        .and_then(serde_json::Value::as_u64)
                        == Some(0)
                    {
                        "\nHint: DPDK received zero frames; verify HF_PACKET_HOST_IFACE is on the same physical L2/VLAN as the DPDK PCI NIC."
                    } else {
                        ""
                    };
                    panic!(
                        "timed out connecting to {addr}: {error}{hint}\nFluxion info:\n{info:#}"
                    );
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

fn remote_client_script() -> String {
    format!(
        r#"
import socket
import sys
import time

HOST = "{LISTENER_IP}"
PORT = 34002
BULK_LEN = {BULK_LEN}
CHUNK = {CHUNK}
HOST_TO_LISTENER_SEED = {HOST_TO_LISTENER_SEED}
LISTENER_TO_HOST_SEED = {LISTENER_TO_HOST_SEED}

def pattern_byte(offset, seed):
    return (
        seed
        ^ (((offset & 0xff) * 37) & 0xff)
        ^ (((((offset >> 8) & 0xff) * 13) & 0xff))
    ) & 0xff

def pattern_chunk(offset, length, seed):
    return bytes(pattern_byte(offset + idx, seed) for idx in range(length))

def read_exact(sock, length):
    out = bytearray()
    while len(out) < length:
        chunk = sock.recv(length - len(out))
        if not chunk:
            raise RuntimeError(f"unexpected EOF after {{len(out)}}/{{length}} bytes")
        out.extend(chunk)
    return bytes(out)

def write_pattern(sock, total, seed):
    offset = 0
    while offset < total:
        length = min(CHUNK, total - offset)
        sock.sendall(pattern_chunk(offset, length, seed))
        offset += length

def read_pattern(sock, total, seed):
    offset = 0
    while offset < total:
        length = min(CHUNK, total - offset)
        actual = read_exact(sock, length)
        expected = pattern_chunk(offset, length, seed)
        if actual != expected:
            raise RuntimeError(f"pattern mismatch at offset {{offset}}")
        offset += length

deadline = time.monotonic() + 20.0
last_error = None
while time.monotonic() < deadline:
    try:
        with socket.create_connection((HOST, PORT), timeout=0.2) as sock:
            sock.sendall(b"HELLO")
            reply = read_exact(sock, 5)
            if reply != b"WORLD":
                raise RuntimeError(f"bad reply {{reply!r}}")
            write_pattern(sock, BULK_LEN, HOST_TO_LISTENER_SEED)
            read_pattern(sock, BULK_LEN, LISTENER_TO_HOST_SEED)
            sys.exit(0)
    except OSError as exc:
        last_error = exc
        time.sleep(0.05)

raise RuntimeError(f"timed out connecting to {{HOST}}:{{PORT}}: {{last_error}}")
"#
    )
}

fn remote_echo_server_script(ready_path: &str) -> String {
    format!(
        r#"
import os
import socket

HOST = "{HOST_IP}"
PORT = 34001
READY_PATH = {ready_path:?}
BULK_LEN = {BULK_LEN}
CHUNK = {CHUNK}
GUEST_TO_HOST_SEED = {GUEST_TO_HOST_SEED}
HOST_TO_GUEST_CLIENT_SEED = {HOST_TO_GUEST_CLIENT_SEED}

def pattern_byte(offset, seed):
    return (
        seed
        ^ (((offset & 0xff) * 37) & 0xff)
        ^ (((((offset >> 8) & 0xff) * 13) & 0xff))
    ) & 0xff

def pattern_chunk(offset, length, seed):
    return bytes(pattern_byte(offset + idx, seed) for idx in range(length))

def read_exact(sock, length):
    out = bytearray()
    while len(out) < length:
        chunk = sock.recv(length - len(out))
        if not chunk:
            raise RuntimeError(f"unexpected EOF after {{len(out)}}/{{length}} bytes")
        out.extend(chunk)
    return bytes(out)

def write_pattern(sock, total, seed):
    offset = 0
    while offset < total:
        length = min(CHUNK, total - offset)
        sock.sendall(pattern_chunk(offset, length, seed))
        offset += length

def read_pattern(sock, total, seed):
    offset = 0
    while offset < total:
        length = min(CHUNK, total - offset)
        actual = read_exact(sock, length)
        expected = pattern_chunk(offset, length, seed)
        if actual != expected:
            raise RuntimeError(f"pattern mismatch at offset {{offset}}")
        offset += length

server = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
server.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
server.bind((HOST, PORT))
server.listen(1)
server.settimeout(20.0)
with open(READY_PATH, "w", encoding="utf-8") as ready:
    ready.write("ready\n")
try:
    conn, _ = server.accept()
finally:
    server.close()
    try:
        os.unlink(READY_PATH)
    except FileNotFoundError:
        pass
with conn:
    request = read_exact(conn, 4)
    if request != b"PING":
        raise RuntimeError(f"bad request {{request!r}}")
    conn.sendall(b"PONG")
    read_pattern(conn, BULK_LEN, GUEST_TO_HOST_SEED)
    write_pattern(conn, BULK_LEN, HOST_TO_GUEST_CLIENT_SEED)
"#
    )
}

fn json_u64<'a>(parent: &'a serde_json::Value, key: &str, label: &str) -> u64 {
    parent
        .get(key)
        .and_then(|value| value.as_u64())
        .unwrap_or_else(|| panic!("{label}.{key} missing from Fluxion info: {parent:#}"))
}

// External TX bytes from both paths: queued owned frames and the borrowed
// direct burst, which bypasses the queue.
fn external_tx_bytes(packet_stats: &serde_json::Value) -> u64 {
    json_u64(packet_stats, "external_tx_bytes", "packet_service").saturating_add(json_u64(
        packet_stats,
        "external_tx_borrowed_direct_bytes",
        "packet_service",
    ))
}

fn expected_dpdk_mtu() -> u64 {
    env_nonempty("HF_PACKET_DPDK_MTU")
        .and_then(|value| value.parse::<u64>().ok())
        .unwrap_or(NET_DEFAULT_MTU as u64)
}

fn assert_pci_dpdk_info(info: &serde_json::Value) {
    let dpdk = info
        .get("dpdk")
        .unwrap_or_else(|| panic!("dpdk missing from Fluxion info: {info:#}"));
    assert_eq!(
        dpdk.get("backend").and_then(|value| value.as_str()),
        Some("pci")
    );
    if let Some(expected) = env_nonempty("HF_PACKET_DPDK_EXPECT_DRIVER") {
        let actual = dpdk
            .get("driver_name")
            .and_then(|value| value.as_str())
            .unwrap_or_default();
        assert!(
            actual.contains(&expected),
            "expected DPDK driver containing {expected:?}, got {actual:?}"
        );
    }
    let expected_mtu = expected_dpdk_mtu();
    assert_eq!(json_u64(dpdk, "mtu", "dpdk"), expected_mtu);
    assert_eq!(json_u64(dpdk, "max_mtu", "dpdk"), expected_mtu);
    assert_eq!(json_u64(dpdk, "rx_queues", "dpdk"), 1);
    assert_eq!(json_u64(dpdk, "tx_queues", "dpdk"), 1);
    assert_eq!(json_u64(dpdk, "rx_truncated_frames", "dpdk"), 0);
    assert_eq!(json_u64(dpdk, "tx_oversized_drops", "dpdk"), 0);
}

fn expected_packet_mtu() -> u64 {
    packet_vm_net_config(LISTENER_IP_U32, [0x02, 0, 0, 0, 0x77, 0x02]).effective_mtu() as u64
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

enum HostEchoServer {
    Local(std::thread::JoinHandle<()>),
    Remote(Child),
}

impl HostEchoServer {
    fn join(self) {
        match self {
            Self::Local(handle) => handle.join().expect("host Packet echo server thread"),
            Self::Remote(child) => {
                let output = wait_remote_python(
                    child,
                    "remote host Packet echo server",
                    Duration::from_secs(30),
                );
                if !output.status.success() {
                    panic_remote_output("remote host Packet echo server", "failed", &output);
                }
            }
        }
    }
}

fn host_echo_server() -> HostEchoServer {
    if remote_peer().is_some() {
        let now = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_nanos();
        let ready_path = format!(
            "/tmp/hyperflux-packet-host-server-ready-{}-{now}",
            std::process::id()
        );
        let child = spawn_remote_python(
            "remote host Packet echo server",
            &remote_echo_server_script(&ready_path),
        );
        if !wait_remote_file(&ready_path, Duration::from_secs(5)) {
            let output = wait_remote_python(
                child,
                "remote host Packet echo server readiness",
                Duration::from_millis(0),
            );
            panic_remote_output(
                "remote host Packet echo server readiness",
                "did not become ready",
                &output,
            );
        }
        return HostEchoServer::Remote(child);
    }

    HostEchoServer::Local(std::thread::spawn(|| {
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
    }))
}

fn host_to_listener_exchange(socket_path: &Path) {
    if remote_peer().is_some() {
        let output = wait_remote_python(
            spawn_remote_python("remote host Packet client", &remote_client_script()),
            "remote host Packet client",
            Duration::from_secs(30),
        );
        if !output.status.success() {
            let info = info_json(socket_path);
            panic!(
                "remote host Packet client failed; Fluxion info:\n{info:#}\nstdout:\n{}\nstderr:\n{}",
                String::from_utf8_lossy(&output.stdout),
                String::from_utf8_lossy(&output.stderr)
            );
        }
        return;
    }

    let mut stream = connect_with_timeout(
        socket_path,
        format!("{LISTENER_IP}:34002").parse().unwrap(),
        Duration::from_secs(20),
    );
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
        "physical host client bulk request",
    );
    read_pattern(
        &mut stream,
        BULK_LEN,
        LISTENER_TO_HOST_SEED,
        "physical host client bulk reply",
    );
}

/// Live Packet validation for a physical DPDK PCI PMD.
///
/// Prerequisites:
/// - compile with `--features "dpdk-net testing"`
/// - configure a Linux peer interface with `10.77.0.1/24` on the same L2 as the
///   DPDK PCI NIC
/// - pass the physical PMD through `HF_PACKET_DPDK_PCI_ADDR`
///
/// The helper script `scripts/run-packet-mlx5-live.sh` performs guarded local
/// peer setup and runs this ignored test.
#[test]
#[ignore = "requires root/CAP_NET_ADMIN setup, KVM, mlx5 DPDK, and physical L2 peer wiring"]
fn packet_pci_guest_host_live() {
    let pci_addr = std::env::var("HF_PACKET_DPDK_PCI_ADDR")
        .expect("set HF_PACKET_DPDK_PCI_ADDR or run scripts/run-packet-mlx5-live.sh");
    let temp = TempDir::new();
    let socket_path = temp.path.join("fluxion.sock");
    let _fluxion = spawn_fluxion(&socket_path, &pci_addr);
    assert!(
        wait_for_socket(&socket_path, Duration::from_secs(10)),
        "Fluxion socket did not appear at {}",
        socket_path.display()
    );

    let vm_id = create_packet_vm(
        &socket_path,
        LISTENER_IP_U32,
        [0x02, 0x00, 0x00, 0x00, 0x77, 0x02],
    );
    boot_vm(&socket_path, vm_id, "packet_listener");
    wait_for_serial(
        &socket_path,
        vm_id,
        "packet_listener: listening host",
        Duration::from_secs(20),
    );

    host_to_listener_exchange(&socket_path);

    wait_for_serial(
        &socket_path,
        vm_id,
        "packet_listener: host exchange done",
        Duration::from_secs(20),
    );

    let info = info_json(&socket_path);
    assert_pci_dpdk_info(&info);
    assert_packet_vms_expected_mtu(&info);
    let dpdk = info
        .get("dpdk")
        .unwrap_or_else(|| panic!("dpdk missing from Fluxion info: {info:#}"));
    assert!(
        json_u64(dpdk, "rx_delivered_bytes", "dpdk") >= BULK_LEN as u64,
        "DPDK RX delivered too few bytes: {dpdk:#}"
    );
    assert!(
        json_u64(dpdk, "tx_bytes", "dpdk") >= BULK_LEN as u64,
        "DPDK TX sent too few bytes: {dpdk:#}"
    );

    let packet_stats = info
        .get("packet_service")
        .unwrap_or_else(|| panic!("packet_service missing from Fluxion info: {info:#}"));
    assert!(
        json_u64(packet_stats, "external_rx_bytes", "packet_service") >= BULK_LEN as u64,
        "external RX byte counter too small: {packet_stats:#}"
    );
    assert!(
        external_tx_bytes(packet_stats) >= BULK_LEN as u64,
        "external TX byte counters too small: {packet_stats:#}"
    );

    let _ = send_command_with_timeout(
        &socket_path,
        &ApiCommand::Destroy { vm: vm_id.into() },
        Duration::from_secs(10),
    );
}

/// Physical PCI PMD validation with external forwarding, MAC demux, and local
/// same-host VM switching.
#[test]
#[ignore = "requires root/CAP_NET_ADMIN setup, KVM, mlx5 DPDK, and physical L2 peer wiring"]
fn packet_pci_multi_vm_live() {
    let pci_addr = std::env::var("HF_PACKET_DPDK_PCI_ADDR")
        .expect("set HF_PACKET_DPDK_PCI_ADDR or run scripts/run-packet-mlx5-live.sh");
    let temp = TempDir::new();
    let socket_path = temp.path.join("fluxion.sock");
    let _fluxion = spawn_fluxion(&socket_path, &pci_addr);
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
    guest_client_server.join();

    host_to_listener_exchange(&socket_path);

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
    assert_pci_dpdk_info(&info);
    assert_packet_vms_expected_mtu(&info);
    let dpdk = info
        .get("dpdk")
        .unwrap_or_else(|| panic!("dpdk missing from Fluxion info: {info:#}"));
    assert!(
        json_u64(dpdk, "rx_delivered_bytes", "dpdk") >= BULK_LEN as u64,
        "DPDK RX delivered too few bytes: {dpdk:#}"
    );
    assert!(
        json_u64(dpdk, "tx_bytes", "dpdk") >= BULK_LEN as u64,
        "DPDK TX sent too few bytes: {dpdk:#}"
    );

    let packet_stats = info
        .get("packet_service")
        .unwrap_or_else(|| panic!("packet_service missing from Fluxion info: {info:#}"));
    assert!(
        json_u64(packet_stats, "vm_tx_bytes", "packet_service") >= (BULK_LEN * 2) as u64,
        "guest TX byte counter too small: {packet_stats:#}"
    );
    assert!(
        json_u64(packet_stats, "vm_rx_bytes", "packet_service") >= (BULK_LEN * 2) as u64,
        "guest RX byte counter too small: {packet_stats:#}"
    );
    assert!(
        external_tx_bytes(packet_stats) >= BULK_LEN as u64,
        "external TX byte counters too small: {packet_stats:#}"
    );
    assert!(
        json_u64(packet_stats, "external_rx_bytes", "packet_service") >= BULK_LEN as u64,
        "external RX byte counter too small: {packet_stats:#}"
    );
    assert!(
        json_u64(packet_stats, "local_switch_bytes", "packet_service")
            >= (BULK_LEN + STRESS_BULK_LEN * STRESS_CONNECTIONS * 2) as u64,
        "local switch byte counter too small: {packet_stats:#}"
    );

    for vm_id in [
        stress_client_vm,
        stress_server_vm,
        guest_client_vm,
        host_client_vm,
        listener_vm,
    ] {
        let _ = send_command_with_timeout(
            &socket_path,
            &ApiCommand::Destroy { vm: vm_id.into() },
            Duration::from_secs(10),
        );
    }
}
