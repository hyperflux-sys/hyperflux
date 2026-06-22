use std::collections::BTreeMap;
use std::fs::{self, File};
use std::io::{Read, Write};
use std::net::{SocketAddr, TcpListener, TcpStream};
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Output, Stdio};
use std::sync::OnceLock;
use std::thread;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use clap::{Parser, ValueEnum};
use fluxion::client::{send_command_with_timeout, wait_for_socket};
use fluxion::control::{ApiCommand, ApiResponse};
use fluxion::testing::FluxionDaemonHandle;
use hyperflux_vmm::orchestrator::VmPriorityClass;
use hyperflux_vmm::vm::VmNetJumboFrame;
use hyperflux_vmm::{VCpu, VmNetConfig};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};

const NETMASK_U32: u32 = 0xffff_ff00;
const NORMAL_MTU: u64 = 1500;
const ETH_HEADER_LEN: u64 = 14;
const HOST_PACKET_IP: &str = "10.77.0.1";
const BENCH_PORT: u16 = 34100;
const ZERO_PORT: u16 = 34101;
const HEADER_LEN: usize = 24;
const CHUNK_MAX: usize = 16 * 1024;
const CLIENT_SEED: u8 = 0x59;
const SERVER_SEED: u8 = 0xc7;
const BULK_UPLOAD_ACK: u8 = 0xa6;
const BULK_DOWNLOAD_GO: u8 = 0x6a;
const THROUGHPUT_UPLOAD: u8 = 0x1;
const THROUGHPUT_DOWNLOAD: u8 = 0x2;
const THROUGHPUT_BOTH: u8 = THROUGHPUT_UPLOAD | THROUGHPUT_DOWNLOAD;

static HOST_PEER_CORE: OnceLock<Option<usize>> = OnceLock::new();

#[derive(Debug, Clone, Copy, PartialEq, Eq, ValueEnum)]
enum Mode {
    PacketSameHost,
    PacketAfPacket,
    PacketDpdkPci,
    All,
}

impl Mode {
    fn as_str(self) -> &'static str {
        match self {
            Self::PacketSameHost => "packet-same-host",
            Self::PacketAfPacket => "packet-af-packet",
            Self::PacketDpdkPci => "packet-dpdk-pci",
            Self::All => "all",
        }
    }
}

#[derive(Parser, Clone)]
#[command(name = "packet-net-bench")]
struct Args {
    #[arg(long, value_enum, default_value_t = Mode::All)]
    mode: Mode,
    #[arg(long)]
    out: Option<PathBuf>,
    #[arg(long)]
    smoke: bool,
    #[arg(long, default_value_t = 1)]
    repeat: usize,
    #[arg(long, value_delimiter = ',', default_value = "8,64,512,1400")]
    payloads: Vec<usize>,
    #[arg(long, default_value_t = 1_000)]
    rtt_warmup: usize,
    #[arg(long, default_value_t = 20_000)]
    rtt_iters: usize,
    #[arg(long, default_value_t = 64 * 1024 * 1024)]
    bulk_bytes: usize,
    #[arg(long, default_value_t = 16 * 1024)]
    chunk_size: usize,
    #[arg(long)]
    af_packet_iface: Option<String>,
    #[arg(long)]
    dpdk_pci_addr: Option<String>,
    #[arg(long)]
    fluxion_bin: Option<PathBuf>,
    /// Enable guest-side Packet progress profiling counters.
    #[arg(long)]
    profile: bool,
    /// Run throughput upload and download as separate benchmark sessions.
    ///
    /// This gives phase-level Packet/DPDK/guest counter deltas for each
    /// direction instead of one combined upload+download transaction.
    #[arg(long)]
    split_throughput: bool,
    /// Pin Linux host-side benchmark peers to this CPU.
    ///
    /// This is mainly for AF_PACKET live runs, where the host peer is a
    /// regular Linux TCP thread and should not contend with Fluxion or VM
    /// vCPU threads.
    #[arg(long)]
    host_core: Option<usize>,
    /// Max/guaranteed vCPUs per Packet VM for same-host runs.
    #[arg(long, default_value_t = 1)]
    packet_vcpus: usize,
    /// Concurrent guest TCP connections per same-host throughput direction.
    #[arg(long, default_value_t = 1)]
    multi_flow_connections: usize,
    /// Skip the same-host zero-core wake microbenchmark.
    #[arg(long)]
    skip_zero_core: bool,
}

#[derive(Clone)]
struct BenchConfig {
    payloads: Vec<usize>,
    rtt_warmup: usize,
    rtt_iters: usize,
    bulk_bytes: usize,
    chunk_size: usize,
    profile: bool,
    throughput_flags: u8,
    split_throughput: bool,
    packet_vcpus: usize,
    multi_flow_connections: usize,
    skip_zero_core: bool,
}

impl BenchConfig {
    fn from_args(args: &Args) -> Self {
        if args.smoke {
            Self {
                payloads: vec![8, 64, 512, 1400],
                rtt_warmup: 5,
                rtt_iters: 20,
                bulk_bytes: 256 * 1024,
                chunk_size: 4096,
                profile: args.profile,
                throughput_flags: THROUGHPUT_BOTH,
                split_throughput: args.split_throughput,
                packet_vcpus: args.packet_vcpus.max(1),
                multi_flow_connections: args.multi_flow_connections.max(1),
                skip_zero_core: args.skip_zero_core,
            }
        } else {
            Self {
                payloads: args.payloads.clone(),
                rtt_warmup: args.rtt_warmup,
                rtt_iters: args.rtt_iters,
                bulk_bytes: args.bulk_bytes,
                chunk_size: args.chunk_size.min(CHUNK_MAX).max(1),
                profile: args.profile,
                throughput_flags: THROUGHPUT_BOTH,
                split_throughput: args.split_throughput,
                packet_vcpus: args.packet_vcpus.max(1),
                multi_flow_connections: args.multi_flow_connections.max(1),
                skip_zero_core: args.skip_zero_core,
            }
        }
    }

    fn with_throughput_flags(&self, throughput_flags: u8) -> Self {
        let mut cfg = self.clone();
        cfg.throughput_flags = throughput_flags;
        cfg
    }

    fn env(&self, peer: &str, port: u16, flow: &str, phases: &str) -> Vec<(String, String)> {
        let mut env = vec![
            ("HF_NET_BENCH_PEER".to_string(), peer.to_string()),
            ("HF_NET_BENCH_PORT".to_string(), port.to_string()),
            ("HF_NET_BENCH_FLOW".to_string(), flow.to_string()),
            ("HF_NET_BENCH_PHASES".to_string(), phases.to_string()),
            (
                "HF_NET_BENCH_PAYLOADS".to_string(),
                self.payloads
                    .iter()
                    .map(|size| size.to_string())
                    .collect::<Vec<_>>()
                    .join(","),
            ),
            (
                "HF_NET_BENCH_RTT_WARMUP".to_string(),
                self.rtt_warmup.to_string(),
            ),
            (
                "HF_NET_BENCH_RTT_ITERS".to_string(),
                self.rtt_iters.to_string(),
            ),
            (
                "HF_NET_BENCH_BULK_BYTES".to_string(),
                self.bulk_bytes.to_string(),
            ),
            (
                "HF_NET_BENCH_CHUNK_SIZE".to_string(),
                self.chunk_size.to_string(),
            ),
            (
                "HF_NET_BENCH_THROUGHPUT_DIRECTIONS".to_string(),
                throughput_flags_env(self.throughput_flags).to_string(),
            ),
            (
                "HF_NET_BENCH_CONNECTIONS".to_string(),
                self.multi_flow_connections.to_string(),
            ),
        ];
        self.add_profile_env(&mut env);
        env
    }

    fn server_env(&self, port: u16, sessions: u32) -> Vec<(String, String)> {
        let mut env = vec![
            ("HF_NET_BENCH_PORT".to_string(), port.to_string()),
            ("HF_NET_BENCH_SESSIONS".to_string(), sessions.to_string()),
        ];
        self.add_profile_env(&mut env);
        env
    }

    fn zero_core_server_env(&self, port: u16) -> Vec<(String, String)> {
        let mut env = vec![("HF_NET_BENCH_PORT".to_string(), port.to_string())];
        self.add_profile_env(&mut env);
        env
    }

    fn add_profile_env(&self, env: &mut Vec<(String, String)>) {
        if self.profile {
            env.push(("HYPERFLUX_NET_PROFILE".to_string(), "1".to_string()));
        }
    }
}

fn throughput_flags_env(flags: u8) -> &'static str {
    match flags & THROUGHPUT_BOTH {
        THROUGHPUT_UPLOAD => "upload",
        THROUGHPUT_DOWNLOAD => "download",
        _ => "upload,download",
    }
}

#[derive(Debug, Clone, Deserialize, Serialize)]
struct Sample {
    mode: String,
    flow: String,
    kind: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    payload_len: Option<usize>,
    #[serde(skip_serializing_if = "Option::is_none")]
    iteration: Option<usize>,
    #[serde(skip_serializing_if = "Option::is_none")]
    direction: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    bytes: Option<u64>,
    duration_ns: u64,
}

#[derive(Default)]
struct RunArtifacts {
    samples: Vec<Sample>,
    info_before: BTreeMap<String, Value>,
    info_after: BTreeMap<String, Value>,
    packet_deltas: BTreeMap<String, Value>,
    phase_deltas: Vec<Value>,
}

type DynError = Box<dyn std::error::Error + Send + Sync>;
type Result<T> = std::result::Result<T, DynError>;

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
            thread::sleep(Duration::from_millis(20));
        }

        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

struct TempPathGuard {
    path: PathBuf,
}

impl TempPathGuard {
    fn new(path: PathBuf) -> Self {
        Self { path }
    }

    fn path(&self) -> &Path {
        &self.path
    }
}

impl Drop for TempPathGuard {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.path);
    }
}

#[derive(Clone)]
enum ExternalDpdkBackend {
    AfPacket { iface: String },
    Pci { pci_addr: String },
}

impl ExternalDpdkBackend {
    fn mode(&self) -> Mode {
        match self {
            Self::AfPacket { .. } => Mode::PacketAfPacket,
            Self::Pci { .. } => Mode::PacketDpdkPci,
        }
    }

    fn mode_str(&self) -> &'static str {
        self.mode().as_str()
    }

    fn flow_suffix(&self) -> &'static str {
        match self {
            Self::AfPacket { .. } => "af_packet",
            Self::Pci { .. } => "dpdk_pci",
        }
    }

    fn expected_info_backend(&self) -> &'static str {
        match self {
            Self::AfPacket { .. } => "af_packet",
            Self::Pci { .. } => "pci",
        }
    }
}

fn main() -> Result<()> {
    let mut raw_args = std::env::args();
    let _program = raw_args.next();
    if matches!(raw_args.next().as_deref(), Some("__remote-host-peer")) {
        let role = raw_args.next().ok_or("missing remote host peer role")?;
        return run_remote_host_peer_process(&role);
    }

    let args = Args::parse();
    if args.repeat > 1 {
        return run_repeated(&args);
    }
    run_single(&args)
}

fn run_single(args: &Args) -> Result<()> {
    let cfg = BenchConfig::from_args(args);
    init_host_peer_core(args.host_core);
    let repo_root = repo_root()?;
    let out_dir = resolve_out_dir(&repo_root, args.out.as_deref(), args.mode)?;
    fs::create_dir_all(&out_dir)?;

    let mut artifacts = RunArtifacts::default();
    match args.mode {
        Mode::PacketSameHost => run_packet_same_host(&repo_root, &out_dir, &cfg, &mut artifacts)?,
        Mode::PacketAfPacket => {
            let iface = args
                .af_packet_iface
                .clone()
                .or_else(|| std::env::var("HF_PACKET_AF_PACKET_IFACE").ok())
                .ok_or("set --af-packet-iface or HF_PACKET_AF_PACKET_IFACE")?;
            let fluxion_bin = args
                .fluxion_bin
                .clone()
                .unwrap_or_else(|| repo_root.join("hyperflux/target/debug/fluxion"));
            run_packet_af_packet(
                &repo_root,
                &out_dir,
                &cfg,
                &mut artifacts,
                &iface,
                &fluxion_bin,
            )?;
        }
        Mode::PacketDpdkPci => {
            let pci_addr = args
                .dpdk_pci_addr
                .clone()
                .or_else(|| std::env::var("HF_PACKET_DPDK_PCI_ADDR").ok())
                .ok_or("set --dpdk-pci-addr or HF_PACKET_DPDK_PCI_ADDR")?;
            let fluxion_bin = args
                .fluxion_bin
                .clone()
                .unwrap_or_else(|| repo_root.join("hyperflux/target/debug/fluxion"));
            run_packet_dpdk_pci(
                &repo_root,
                &out_dir,
                &cfg,
                &mut artifacts,
                &pci_addr,
                &fluxion_bin,
            )?;
        }
        Mode::All => {
            run_packet_same_host(&repo_root, &out_dir, &cfg, &mut artifacts)?;
        }
    }

    write_outputs(&out_dir, &artifacts)?;
    Ok(())
}

fn run_repeated(args: &Args) -> Result<()> {
    let repo_root = repo_root()?;
    let out_dir = resolve_out_dir(&repo_root, args.out.as_deref(), args.mode)?;
    fs::create_dir_all(&out_dir)?;

    let mut runs = Vec::new();
    for iteration in 1..=args.repeat {
        let run_dir = out_dir.join(format!("repeat-{iteration:02}"));
        let mut run_args = args.clone();
        run_args.repeat = 1;
        run_args.out = Some(run_dir.clone());
        run_single(&run_args)?;

        let summary_path = run_dir.join("summary.json");
        let summary: Value = serde_json::from_slice(&fs::read(&summary_path)?)?;
        runs.push(json!({
            "iteration": iteration,
            "dir": run_dir.strip_prefix(&out_dir).unwrap_or(&run_dir).display().to_string(),
            "summary": summary,
        }));
    }

    let summary = summarize_repeats(&runs);
    fs::write(
        out_dir.join("repeat-summary.json"),
        serde_json::to_vec_pretty(&summary)?,
    )?;
    fs::write(
        out_dir.join("repeat-summary.md"),
        repeat_summary_markdown(&summary),
    )?;
    Ok(())
}

fn repo_root() -> Result<PathBuf> {
    let dir = PathBuf::from(env!("CARGO_MANIFEST_DIR"));
    Ok(dir
        .parent()
        .and_then(Path::parent)
        .ok_or("eval/packet-net must be two levels below repo root")?
        .to_path_buf())
}

fn resolve_out_dir(repo_root: &Path, out: Option<&Path>, mode: Mode) -> Result<PathBuf> {
    if let Some(out) = out {
        return Ok(out.to_path_buf());
    }
    if let Ok(run_dir) = std::env::var("EVAL_RUN_DIR") {
        if run_dir.is_empty() {
            return default_out_dir(repo_root, mode);
        }
        return Ok(PathBuf::from(run_dir));
    }
    default_out_dir(repo_root, mode)
}

fn default_out_dir(repo_root: &Path, mode: Mode) -> Result<PathBuf> {
    let now = SystemTime::now().duration_since(UNIX_EPOCH)?.as_secs();
    Ok(repo_root
        .join("results/packet-net/manual")
        .join(format!("{}-{}", now, mode.as_str())))
}

fn current_unix_nanos() -> Result<u128> {
    Ok(SystemTime::now().duration_since(UNIX_EPOCH)?.as_nanos())
}

fn init_host_peer_core(cli_core: Option<usize>) {
    let _ = HOST_PEER_CORE.set(cli_core.or_else(|| {
        std::env::var("HF_PACKET_HOST_CORE")
            .ok()
            .filter(|value| !value.is_empty())
            .and_then(|value| value.parse::<usize>().ok())
    }));
}

fn host_peer_core() -> Option<usize> {
    *HOST_PEER_CORE.get_or_init(|| {
        std::env::var("HF_PACKET_HOST_CORE")
            .ok()
            .filter(|value| !value.is_empty())
            .and_then(|value| value.parse::<usize>().ok())
    })
}

fn env_nonempty(name: &str) -> Option<String> {
    std::env::var(name).ok().filter(|value| !value.is_empty())
}

fn packet_vm_mtu() -> Result<u16> {
    match env_nonempty("HF_PACKET_VM_MTU").or_else(|| env_nonempty("HF_PACKET_NET_MTU")) {
        Some(value) => value
            .parse::<u16>()
            .map_err(|error| format!("invalid Packet VM MTU {value:?}: {error}").into()),
        None => Ok(NORMAL_MTU as u16),
    }
}

fn packet_vm_jumbo_frame() -> Result<VmNetJumboFrame> {
    match env_nonempty("HF_PACKET_VM_JUMBO_FRAME") {
        Some(value) => match value.as_str() {
            "auto" => Ok(VmNetJumboFrame::Auto),
            "enabled" => Ok(VmNetJumboFrame::Enabled),
            "disabled" => Ok(VmNetJumboFrame::Disabled),
            _ => Err(format!(
                "invalid HF_PACKET_VM_JUMBO_FRAME={value:?}; expected auto, enabled, or disabled"
            )
            .into()),
        },
        None => Ok(VmNetJumboFrame::Auto),
    }
}

fn packet_vm_net_config(ip: u32, mac: [u8; 6]) -> Result<VmNetConfig> {
    let mut net = VmNetConfig::packet(ip, NETMASK_U32, 0, mac);
    net.mtu = packet_vm_mtu()?;
    net.jumbo_frame = packet_vm_jumbo_frame()?;
    Ok(net)
}

fn remote_peer() -> Option<String> {
    env_nonempty("HF_PACKET_REMOTE_PEER").map(|peer| {
        if peer.contains('@') {
            peer
        } else {
            let user = env_nonempty("SUDO_USER")
                .or_else(|| env_nonempty("USER"))
                .unwrap_or_else(|| "root".to_string());
            format!("{user}@{peer}")
        }
    })
}

fn remote_ssh_command() -> Result<Command> {
    let peer = remote_peer().ok_or("HF_PACKET_REMOTE_PEER is required")?;
    let mut cmd = Command::new("ssh");
    cmd.arg("-o")
        .arg("BatchMode=yes")
        .arg("-o")
        .arg("ConnectTimeout=8");
    if let Some(key) = env_nonempty("HF_PACKET_REMOTE_SSH_KEY") {
        cmd.arg("-i").arg(key).arg("-o").arg("IdentitiesOnly=yes");
    }
    cmd.arg(peer);
    Ok(cmd)
}

fn spawn_remote_python(label: &str, script: &str) -> Result<Child> {
    let mut child = remote_ssh_command()?
        .arg("python3")
        .arg("-u")
        .arg("-")
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .map_err(|error| format!("{label}: spawn remote python failed: {error}"))?;
    {
        let stdin = child
            .stdin
            .as_mut()
            .ok_or_else(|| format!("{label}: remote python stdin missing"))?;
        stdin
            .write_all(script.as_bytes())
            .map_err(|error| format!("{label}: write remote python script failed: {error}"))?;
    }
    drop(child.stdin.take());
    Ok(child)
}

fn wait_remote_file(path: &str, timeout: Duration) -> Result<bool> {
    let deadline = Instant::now() + timeout;
    while Instant::now() < deadline {
        match remote_ssh_command()?
            .arg("test")
            .arg("-f")
            .arg(path)
            .status()
        {
            Ok(status) if status.success() => return Ok(true),
            Ok(_) | Err(_) => thread::sleep(Duration::from_millis(20)),
        }
    }
    Ok(false)
}

fn remove_remote_file(path: &str) {
    if let Ok(mut cmd) = remote_ssh_command() {
        let _ = cmd.arg("rm").arg("-f").arg(path).status();
    }
}

fn wait_remote_python(mut child: Child, label: &str, timeout: Duration) -> Result<Output> {
    let deadline = Instant::now() + timeout;
    loop {
        match child.try_wait() {
            Ok(Some(_)) => return Ok(child.wait_with_output()?),
            Ok(None) if Instant::now() < deadline => thread::sleep(Duration::from_millis(20)),
            Ok(None) => {
                let _ = child.kill();
                let output = child.wait_with_output()?;
                return Err(remote_output_error(label, "timed out", &output));
            }
            Err(error) => return Err(format!("{label}: wait remote python failed: {error}").into()),
        }
    }
}

fn remote_output_error(label: &str, reason: &str, output: &Output) -> DynError {
    format!(
        "{label}: remote peer {reason}; status={:?}\nstdout:\n{}\nstderr:\n{}",
        output.status.code(),
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    )
    .into()
}

fn parse_remote_samples(label: &str, output: Output) -> Result<Vec<Sample>> {
    if !output.status.success() {
        return Err(remote_output_error(label, "failed", &output));
    }
    let stdout = String::from_utf8_lossy(&output.stdout);
    for line in stdout.lines().rev() {
        if let Some(json_text) = line.strip_prefix("SAMPLES_JSON ") {
            return Ok(serde_json::from_str(json_text)?);
        }
    }
    Err(format!(
        "{label}: remote peer completed without SAMPLES_JSON marker\nstdout:\n{}\nstderr:\n{}",
        stdout,
        String::from_utf8_lossy(&output.stderr)
    )
    .into())
}

fn pin_host_peer(role: &str) -> Result<()> {
    let Some(core) = host_peer_core() else {
        return Ok(());
    };
    VCpu::pin_to_core(core)
        .map_err(|error| format!("failed to pin host benchmark {role} to core {core}: {error}"))?;
    Ok(())
}

fn guest_app_path(repo_root: &Path, name: &str) -> PathBuf {
    repo_root.join(format!(
        "hyperflux/hyperflux-guest-apps/target/x86_64-unknown-none/release/examples/{name}"
    ))
}

fn ipv4(a: u8, b: u8, c: u8, d: u8) -> u32 {
    ((a as u32) << 24) | ((b as u32) << 16) | ((c as u32) << 8) | d as u32
}

fn available_cores() -> Vec<usize> {
    static ORIGINAL_AFFINITY: OnceLock<Vec<usize>> = OnceLock::new();
    let affinity = ORIGINAL_AFFINITY
        .get_or_init(|| VCpu::get_current_affinity().unwrap_or_else(|_| vec![0]))
        .clone();
    let reserved: Vec<usize> = affinity
        .iter()
        .copied()
        .filter(|core| *core == 0 || *core == 1)
        .collect();
    if let Some(&core) = reserved.first() {
        let _ = VCpu::pin_to_core(core);
    }
    affinity
        .into_iter()
        .filter(|core| *core != 0 && *core != 1)
        .collect()
}

fn run_packet_same_host(
    repo_root: &Path,
    out_dir: &Path,
    cfg: &BenchConfig,
    artifacts: &mut RunArtifacts,
) -> Result<()> {
    let mode = Mode::PacketSameHost.as_str();
    if cfg.multi_flow_connections > 1 && !cfg.split_throughput {
        return Err("multi-flow same-host runs require --split-throughput".into());
    }
    let cores = available_cores();
    let needed_cores = cfg.packet_vcpus.saturating_mul(2).max(2);
    if cores.len() < needed_cores {
        return Err(format!(
            "packet same-host benchmark needs at least {needed_cores} VM cores, got {}",
            cores.len(),
        )
        .into());
    }
    let daemon = FluxionDaemonHandle::spawn(cores);
    let before = info_json_inproc(&daemon)?;
    artifacts
        .info_before
        .insert(mode.to_string(), before.clone());

    let server_vm = create_packet_vm_inproc_with_resources(
        &daemon,
        ipv4(10, 77, 0, 20),
        [0x02, 0, 0, 0, 0x77, 0x20],
        cfg.packet_vcpus,
        cfg.packet_vcpus,
    )?;
    let directions: &[u8] = if cfg.split_throughput {
        &[THROUGHPUT_UPLOAD, THROUGHPUT_DOWNLOAD]
    } else {
        &[THROUGHPUT_BOTH]
    };
    let server_sessions = cfg.multi_flow_connections.saturating_mul(directions.len());
    boot_vm_inproc(
        &daemon,
        server_vm,
        repo_root,
        "net_bench_server",
        cfg.server_env(BENCH_PORT, server_sessions as u32),
    )?;
    wait_for_serial_inproc(
        &daemon,
        server_vm,
        "net_bench_server: listening",
        Duration::from_secs(20),
    )?;

    let flow = if cfg.multi_flow_connections > 1 || cfg.packet_vcpus > 1 {
        "guest_to_guest_multiflow"
    } else {
        "guest_to_guest"
    };
    let mut client_vms = Vec::new();
    for (idx, &flags) in directions.iter().enumerate() {
        let phase_before = info_json_inproc(&daemon)?;
        let client_octet = 21 + idx as u8;
        let client_vm = create_packet_vm_inproc_with_resources(
            &daemon,
            ipv4(10, 77, 0, client_octet),
            [0x02, 0, 0, 0, 0x77, client_octet],
            cfg.packet_vcpus,
            cfg.packet_vcpus,
        )?;
        client_vms.push(client_vm);
        let client_cfg = cfg.with_throughput_flags(flags);
        let phases = if flags == THROUGHPUT_BOTH {
            "rtt,throughput"
        } else {
            "throughput"
        };
        boot_vm_inproc(
            &daemon,
            client_vm,
            repo_root,
            "net_bench_client",
            client_cfg.env("10.77.0.20", BENCH_PORT, flow, phases),
        )?;
        let client_serial = match wait_for_serial_inproc(
            &daemon,
            client_vm,
            "net_bench_client: success",
            Duration::from_secs(120),
        ) {
            Ok(serial) => serial,
            Err(error) => {
                write_packet_same_host_failure_diagnostics(
                    out_dir,
                    &daemon,
                    server_vm,
                    &client_vms,
                );
                return Err(error);
            }
        };
        artifacts
            .samples
            .extend(parse_guest_samples(mode, &client_serial)?);
        let phase_after = info_json_inproc(&daemon)?;
        record_phase_delta(
            artifacts,
            mode,
            flow,
            throughput_phase_name(flags),
            &phase_before,
            &phase_after,
        );
        write_serial(out_dir, mode, client_vm, &client_serial)?;
    }
    let server_serial = wait_for_serial_inproc(
        &daemon,
        server_vm,
        "net_bench_server: success",
        Duration::from_secs(120),
    )?;
    write_serial(out_dir, mode, server_vm, &server_serial)?;

    if !cfg.skip_zero_core {
        run_packet_zero_core_inproc(repo_root, out_dir, cfg, artifacts, &daemon)?;
    }

    let after = info_json_inproc(&daemon)?;
    artifacts.info_after.insert(mode.to_string(), after.clone());
    artifacts
        .packet_deltas
        .insert(mode.to_string(), packet_delta(&before, &after));
    for client_vm in client_vms {
        destroy_vm_inproc(&daemon, client_vm);
    }
    destroy_vm_inproc(&daemon, server_vm);
    Ok(())
}

fn write_packet_same_host_failure_diagnostics(
    out_dir: &Path,
    daemon: &FluxionDaemonHandle,
    server_vm: usize,
    client_vms: &[usize],
) {
    if let Ok(info) = info_json_inproc(daemon) {
        let _ = fs::write(
            out_dir.join("fluxion-info-failure.json"),
            serde_json::to_vec_pretty(&info).unwrap_or_default(),
        );
    }
    if let Ok(serial) = serial_inproc(daemon, server_vm) {
        let _ = write_serial(out_dir, Mode::PacketSameHost.as_str(), server_vm, &serial);
    }
    for &client_vm in client_vms {
        if let Ok(serial) = serial_inproc(daemon, client_vm) {
            let _ = write_serial(out_dir, Mode::PacketSameHost.as_str(), client_vm, &serial);
        }
    }
}

fn run_packet_zero_core_inproc(
    repo_root: &Path,
    out_dir: &Path,
    cfg: &BenchConfig,
    artifacts: &mut RunArtifacts,
    daemon: &FluxionDaemonHandle,
) -> Result<()> {
    let server_vm =
        create_packet_vm_inproc(daemon, ipv4(10, 77, 0, 22), [0x02, 0, 0, 0, 0x77, 0x22])?;
    boot_vm_inproc(
        daemon,
        server_vm,
        repo_root,
        "net_bench_zero_core_server",
        cfg.zero_core_server_env(ZERO_PORT),
    )?;
    wait_for_serial_inproc(
        daemon,
        server_vm,
        "net_bench_zero_core_server: listening",
        Duration::from_secs(20),
    )?;
    let phase_before = info_json_inproc(daemon)?;
    let before_wake = packet_stat(&phase_before, "wake_callbacks");
    ensure_zero_core_inproc(daemon, server_vm)?;

    let client_vm =
        create_packet_vm_inproc(daemon, ipv4(10, 77, 0, 23), [0x02, 0, 0, 0, 0x77, 0x23])?;
    boot_vm_inproc(
        daemon,
        client_vm,
        repo_root,
        "net_bench_client",
        cfg.env(
            "10.77.0.22",
            ZERO_PORT,
            "guest_to_guest_zero_core",
            "zero_core",
        ),
    )?;
    let client_serial = wait_for_serial_inproc(
        daemon,
        client_vm,
        "net_bench_client: success",
        Duration::from_secs(60),
    )?;
    let server_serial = wait_for_serial_inproc(
        daemon,
        server_vm,
        "net_bench_zero_core_server: success",
        Duration::from_secs(60),
    )?;
    let after_info = info_json_inproc(daemon)?;
    let after_wake = packet_stat(&after_info, "wake_callbacks");
    if after_wake <= before_wake {
        return Err("zero-core packet benchmark did not increase wake_callbacks".into());
    }
    record_phase_delta(
        artifacts,
        Mode::PacketSameHost.as_str(),
        "guest_to_guest_zero_core",
        "zero_core",
        &phase_before,
        &after_info,
    );
    artifacts.samples.extend(parse_guest_samples(
        Mode::PacketSameHost.as_str(),
        &client_serial,
    )?);
    write_serial(
        out_dir,
        Mode::PacketSameHost.as_str(),
        client_vm,
        &client_serial,
    )?;
    write_serial(
        out_dir,
        Mode::PacketSameHost.as_str(),
        server_vm,
        &server_serial,
    )?;
    destroy_vm_inproc(daemon, client_vm);
    destroy_vm_inproc(daemon, server_vm);
    Ok(())
}

fn run_packet_af_packet(
    repo_root: &Path,
    out_dir: &Path,
    cfg: &BenchConfig,
    artifacts: &mut RunArtifacts,
    iface: &str,
    fluxion_bin: &Path,
) -> Result<()> {
    run_packet_external_dpdk(
        repo_root,
        out_dir,
        cfg,
        artifacts,
        ExternalDpdkBackend::AfPacket {
            iface: iface.to_string(),
        },
        fluxion_bin,
    )
}

fn run_packet_dpdk_pci(
    repo_root: &Path,
    out_dir: &Path,
    cfg: &BenchConfig,
    artifacts: &mut RunArtifacts,
    pci_addr: &str,
    fluxion_bin: &Path,
) -> Result<()> {
    run_packet_external_dpdk(
        repo_root,
        out_dir,
        cfg,
        artifacts,
        ExternalDpdkBackend::Pci {
            pci_addr: pci_addr.to_string(),
        },
        fluxion_bin,
    )
}

fn run_packet_external_dpdk(
    repo_root: &Path,
    out_dir: &Path,
    cfg: &BenchConfig,
    artifacts: &mut RunArtifacts,
    backend: ExternalDpdkBackend,
    fluxion_bin: &Path,
) -> Result<()> {
    let mode = backend.mode_str();
    let temp_dir = TempPathGuard::new(std::env::temp_dir().join(format!(
        "hyperflux-packet-net-bench-{}-{}",
        std::process::id(),
        current_unix_nanos()?
    )));
    fs::create_dir_all(temp_dir.path())?;
    let socket_path = temp_dir.path().join("fluxion.sock");
    let fluxion = spawn_fluxion(fluxion_bin, &socket_path, &backend)?;
    if !wait_for_socket(&socket_path, Duration::from_secs(10)) {
        return Err(format!("Fluxion socket did not appear at {}", socket_path.display()).into());
    }
    let before = info_json_socket(&socket_path)?;
    validate_external_dpdk_info(&before, &backend)?;
    artifacts
        .info_before
        .insert(mode.to_string(), before.clone());

    if cfg.split_throughput {
        run_packet_external_dpdk_guest_to_host_direction(
            &socket_path,
            repo_root,
            out_dir,
            cfg,
            artifacts,
            &backend,
            THROUGHPUT_UPLOAD,
            24,
        )?;
        run_packet_external_dpdk_guest_to_host_direction(
            &socket_path,
            repo_root,
            out_dir,
            cfg,
            artifacts,
            &backend,
            THROUGHPUT_DOWNLOAD,
            34,
        )?;
    } else {
        run_packet_external_dpdk_guest_to_host_direction(
            &socket_path,
            repo_root,
            out_dir,
            cfg,
            artifacts,
            &backend,
            THROUGHPUT_BOTH,
            24,
        )?;
    }

    run_packet_external_dpdk_host_to_guest(
        &socket_path,
        repo_root,
        out_dir,
        cfg,
        artifacts,
        &backend,
    )?;

    run_packet_external_dpdk_guest_to_guest(
        &socket_path,
        repo_root,
        out_dir,
        cfg,
        artifacts,
        &backend,
    )?;

    if let Err(error) = run_packet_external_dpdk_zero_core(
        &socket_path,
        repo_root,
        out_dir,
        cfg,
        artifacts,
        &backend,
    ) {
        eprintln!(
            "[packet-net-bench] {} zero-core phase skipped: {error}. \
             Same-host zero-core remains the deterministic wake benchmark.",
            mode
        );
    }

    let after = info_json_socket(&socket_path)?;
    artifacts.info_after.insert(mode.to_string(), after.clone());
    artifacts
        .packet_deltas
        .insert(mode.to_string(), packet_delta(&before, &after));
    drop(fluxion);
    Ok(())
}

fn throughput_phase_name(flags: u8) -> &'static str {
    match flags & THROUGHPUT_BOTH {
        THROUGHPUT_UPLOAD => "throughput_upload",
        THROUGHPUT_DOWNLOAD => "throughput_download",
        _ => "rtt_throughput",
    }
}

fn run_packet_external_dpdk_guest_to_host_direction(
    socket_path: &Path,
    repo_root: &Path,
    out_dir: &Path,
    cfg: &BenchConfig,
    artifacts: &mut RunArtifacts,
    backend: &ExternalDpdkBackend,
    flags: u8,
    host_octet: u8,
) -> Result<()> {
    let mode = backend.mode_str();
    let flow = format!("guest_to_host_{}", backend.flow_suffix());
    let phase_before = info_json_socket(socket_path)?;
    let host_server = spawn_host_bench_server(
        format!("{HOST_PACKET_IP}:{BENCH_PORT}").parse()?,
        cfg.clone(),
        mode,
        &flow,
    )?;
    let guest_client = create_packet_vm_socket_with_guarantee(
        socket_path,
        ipv4(10, 77, 0, host_octet),
        [0x02, 0, 0, 0, 0x77, host_octet],
        1,
    )?;
    let client_cfg = cfg.with_throughput_flags(flags);
    let phases = if flags == THROUGHPUT_BOTH {
        "rtt,throughput"
    } else {
        "throughput"
    };
    boot_vm_socket(
        socket_path,
        guest_client,
        repo_root,
        "net_bench_client",
        client_cfg.env(HOST_PACKET_IP, BENCH_PORT, &flow, phases),
    )?;
    let client_serial = match wait_for_serial_socket(
        socket_path,
        guest_client,
        "net_bench_client: success",
        Duration::from_secs(120),
    ) {
        Ok(serial) => serial,
        Err(error) => {
            write_packet_external_failure_diagnostics(
                socket_path,
                out_dir,
                mode,
                &flow,
                throughput_phase_name(flags),
                &[guest_client],
            );
            let host_error = join_host_server(host_server)
                .err()
                .map(|error| error.to_string())
                .unwrap_or_else(|| "host server completed without guest success".to_string());
            return Err(format!("{error}; host_server={host_error}").into());
        }
    };
    artifacts.samples.extend(join_host_server(host_server)?);
    artifacts
        .samples
        .extend(parse_guest_samples(mode, &client_serial)?);
    let phase_after = info_json_socket(socket_path)?;
    record_phase_delta(
        artifacts,
        mode,
        &flow,
        throughput_phase_name(flags),
        &phase_before,
        &phase_after,
    );
    write_serial(out_dir, mode, guest_client, &client_serial)?;
    Ok(())
}

fn run_packet_external_dpdk_host_to_guest(
    socket_path: &Path,
    repo_root: &Path,
    out_dir: &Path,
    cfg: &BenchConfig,
    artifacts: &mut RunArtifacts,
    backend: &ExternalDpdkBackend,
) -> Result<()> {
    let mode = backend.mode_str();
    let flow = format!("host_to_guest_{}", backend.flow_suffix());
    let guest_server = create_packet_vm_socket_with_guarantee(
        socket_path,
        ipv4(10, 77, 0, 25),
        [0x02, 0, 0, 0, 0x77, 0x25],
        1,
    )?;
    let sessions = if cfg.split_throughput { 2 } else { 1 };
    boot_vm_socket(
        socket_path,
        guest_server,
        repo_root,
        "net_bench_server",
        cfg.server_env(BENCH_PORT, sessions),
    )?;
    if let Err(error) = wait_for_serial_socket(
        socket_path,
        guest_server,
        "net_bench_server: listening",
        Duration::from_secs(20),
    ) {
        write_packet_external_failure_diagnostics(
            socket_path,
            out_dir,
            mode,
            &flow,
            "server_listen",
            &[guest_server],
        );
        return Err(error);
    }

    let directions: &[u8] = if cfg.split_throughput {
        &[THROUGHPUT_UPLOAD, THROUGHPUT_DOWNLOAD]
    } else {
        &[THROUGHPUT_BOTH]
    };
    for &flags in directions {
        let phase_before = info_json_socket(socket_path)?;
        let client_cfg = cfg.with_throughput_flags(flags);
        let mut host_samples =
            spawn_host_bench_client(mode, &flow, "10.77.0.25:34100".parse()?, &client_cfg, false)?;
        artifacts.samples.append(&mut host_samples);
        let phase_after = info_json_socket(socket_path)?;
        record_phase_delta(
            artifacts,
            mode,
            &flow,
            throughput_phase_name(flags),
            &phase_before,
            &phase_after,
        );
    }

    let server_serial = match wait_for_serial_socket(
        socket_path,
        guest_server,
        "net_bench_server: success",
        Duration::from_secs(120),
    ) {
        Ok(serial) => serial,
        Err(error) => {
            write_packet_external_failure_diagnostics(
                socket_path,
                out_dir,
                mode,
                &flow,
                "server_success",
                &[guest_server],
            );
            return Err(error);
        }
    };
    write_serial(out_dir, mode, guest_server, &server_serial)?;
    Ok(())
}

fn run_packet_external_dpdk_guest_to_guest(
    socket_path: &Path,
    repo_root: &Path,
    out_dir: &Path,
    cfg: &BenchConfig,
    artifacts: &mut RunArtifacts,
    backend: &ExternalDpdkBackend,
) -> Result<()> {
    let mode = backend.mode_str();
    let flow = format!("guest_to_guest_{}", backend.flow_suffix());
    let server_vm = create_packet_vm_socket_with_guarantee(
        socket_path,
        ipv4(10, 77, 0, 27),
        [0x02, 0, 0, 0, 0x77, 0x27],
        1,
    )?;
    let sessions = if cfg.split_throughput { 2 } else { 1 };
    boot_vm_socket(
        socket_path,
        server_vm,
        repo_root,
        "net_bench_server",
        cfg.server_env(BENCH_PORT, sessions),
    )?;
    if let Err(error) = wait_for_serial_socket(
        socket_path,
        server_vm,
        "net_bench_server: listening",
        Duration::from_secs(20),
    ) {
        write_packet_external_failure_diagnostics(
            socket_path,
            out_dir,
            mode,
            &flow,
            "server_listen",
            &[server_vm],
        );
        return Err(error);
    }
    let directions: &[u8] = if cfg.split_throughput {
        &[THROUGHPUT_UPLOAD, THROUGHPUT_DOWNLOAD]
    } else {
        &[THROUGHPUT_BOTH]
    };
    for (idx, &flags) in directions.iter().enumerate() {
        let phase_before = info_json_socket(socket_path)?;
        let client_octet = 28 + idx as u8;
        let client_vm = create_packet_vm_socket_with_guarantee(
            socket_path,
            ipv4(10, 77, 0, client_octet),
            [0x02, 0, 0, 0, 0x77, client_octet],
            1,
        )?;
        let client_cfg = cfg.with_throughput_flags(flags);
        let phases = if flags == THROUGHPUT_BOTH {
            "rtt,throughput"
        } else {
            "throughput"
        };
        boot_vm_socket(
            socket_path,
            client_vm,
            repo_root,
            "net_bench_client",
            client_cfg.env("10.77.0.27", BENCH_PORT, &flow, phases),
        )?;
        let client_serial = match wait_for_serial_socket(
            socket_path,
            client_vm,
            "net_bench_client: success",
            Duration::from_secs(120),
        ) {
            Ok(serial) => serial,
            Err(error) => {
                write_packet_external_failure_diagnostics(
                    socket_path,
                    out_dir,
                    mode,
                    &flow,
                    throughput_phase_name(flags),
                    &[server_vm, client_vm],
                );
                return Err(error);
            }
        };
        artifacts
            .samples
            .extend(parse_guest_samples(mode, &client_serial)?);
        let phase_after = info_json_socket(socket_path)?;
        record_phase_delta(
            artifacts,
            mode,
            &flow,
            throughput_phase_name(flags),
            &phase_before,
            &phase_after,
        );
        write_serial(out_dir, mode, client_vm, &client_serial)?;
    }
    let server_serial = match wait_for_serial_socket(
        socket_path,
        server_vm,
        "net_bench_server: success",
        Duration::from_secs(120),
    ) {
        Ok(serial) => serial,
        Err(error) => {
            write_packet_external_failure_diagnostics(
                socket_path,
                out_dir,
                mode,
                &flow,
                "server_success",
                &[server_vm],
            );
            return Err(error);
        }
    };
    write_serial(out_dir, mode, server_vm, &server_serial)?;
    Ok(())
}

fn run_packet_external_dpdk_zero_core(
    socket_path: &Path,
    repo_root: &Path,
    out_dir: &Path,
    cfg: &BenchConfig,
    artifacts: &mut RunArtifacts,
    backend: &ExternalDpdkBackend,
) -> Result<()> {
    let mode = backend.mode_str();
    let flow = format!("host_to_guest_zero_core_{}", backend.flow_suffix());
    let zero_server = create_packet_vm_socket(
        socket_path,
        ipv4(10, 77, 0, 26),
        [0x02, 0, 0, 0, 0x77, 0x26],
    )?;
    boot_vm_socket(
        socket_path,
        zero_server,
        repo_root,
        "net_bench_zero_core_server",
        cfg.zero_core_server_env(ZERO_PORT),
    )?;
    if let Err(error) = wait_for_serial_socket(
        socket_path,
        zero_server,
        "net_bench_zero_core_server: listening",
        Duration::from_secs(20),
    ) {
        write_packet_external_failure_diagnostics(
            socket_path,
            out_dir,
            mode,
            &flow,
            "zero_server_listen",
            &[zero_server],
        );
        return Err(error);
    }
    let phase_before = info_json_socket(socket_path)?;
    ensure_zero_core_socket(socket_path, zero_server)?;
    let mut zero_samples =
        spawn_host_bench_client(mode, &flow, "10.77.0.26:34101".parse()?, cfg, true)?;
    artifacts.samples.append(&mut zero_samples);
    let zero_serial = match wait_for_serial_socket(
        socket_path,
        zero_server,
        "net_bench_zero_core_server: success",
        Duration::from_secs(60),
    ) {
        Ok(serial) => serial,
        Err(error) => {
            write_packet_external_failure_diagnostics(
                socket_path,
                out_dir,
                mode,
                &flow,
                "zero_server_success",
                &[zero_server],
            );
            return Err(error);
        }
    };
    let phase_after = info_json_socket(socket_path)?;
    record_phase_delta(
        artifacts,
        mode,
        &flow,
        "zero_core",
        &phase_before,
        &phase_after,
    );
    write_serial(out_dir, mode, zero_server, &zero_serial)?;
    Ok(())
}

fn create_packet_vm_inproc(daemon: &FluxionDaemonHandle, ip: u32, mac: [u8; 6]) -> Result<usize> {
    create_packet_vm_inproc_with_guarantee(daemon, ip, mac, 0)
}

fn create_packet_vm_inproc_with_guarantee(
    daemon: &FluxionDaemonHandle,
    ip: u32,
    mac: [u8; 6],
    guaranteed_cores: usize,
) -> Result<usize> {
    create_packet_vm_inproc_with_resources(daemon, ip, mac, 1, guaranteed_cores)
}

fn create_packet_vm_inproc_with_resources(
    daemon: &FluxionDaemonHandle,
    ip: u32,
    mac: [u8; 6],
    max_cores: usize,
    guaranteed_cores: usize,
) -> Result<usize> {
    let response = daemon.send_cmd(&ApiCommand::Create {
        max_cores,
        memory_mb: 64,
        priority: VmPriorityClass::BestEffort,
        guaranteed_cores,
        spinning_vcpus: 0,
        allowed_cores: None,
        net: Some(packet_vm_net_config(ip, mac)?),
    });
    response_vm_id(response)
}

fn boot_vm_inproc(
    daemon: &FluxionDaemonHandle,
    vm_id: usize,
    repo_root: &Path,
    guest: &str,
    env: Vec<(String, String)>,
) -> Result<()> {
    let response = daemon.send_cmd(&ApiCommand::Boot {
        vm_id,
        elf_path: guest_app_path(repo_root, guest)
            .to_string_lossy()
            .into_owned(),
        attached_dirs: Vec::new(),
        args: Vec::new(),
        env,
    });
    response_ok(response, "boot VM")
}

fn destroy_vm_inproc(daemon: &FluxionDaemonHandle, vm_id: usize) {
    let _ = daemon.send_cmd(&ApiCommand::Destroy { vm_id });
}

fn park_vm_inproc(daemon: &FluxionDaemonHandle, vm_id: usize) -> Result<()> {
    response_ok(
        daemon.send_cmd(&ApiCommand::Park { vm_id, vcpu_id: 0 }),
        "park VM",
    )
}

fn ensure_zero_core_inproc(daemon: &FluxionDaemonHandle, vm_id: usize) -> Result<()> {
    if wait_for_zero_active_inproc(daemon, vm_id, Duration::from_secs(2))? {
        return Ok(());
    }
    park_vm_inproc(daemon, vm_id)?;
    if wait_for_zero_active_inproc(daemon, vm_id, Duration::from_secs(5))? {
        Ok(())
    } else {
        let metrics = response_data(
            daemon.send_cmd(&ApiCommand::Metrics { vm_id: Some(vm_id) }),
            "metrics",
        )
        .unwrap_or(Value::Null);
        Err(format!("VM {vm_id} did not reach zero active cores; metrics={metrics:#}").into())
    }
}

fn wait_for_zero_active_inproc(
    daemon: &FluxionDaemonHandle,
    vm_id: usize,
    timeout: Duration,
) -> Result<bool> {
    let deadline = Instant::now() + timeout;
    loop {
        if active_core_count(response_data(
            daemon.send_cmd(&ApiCommand::Metrics { vm_id: Some(vm_id) }),
            "metrics",
        )?) == Some(0)
        {
            return Ok(true);
        }
        if Instant::now() >= deadline {
            return Ok(false);
        }
        thread::sleep(Duration::from_millis(20));
    }
}

fn info_json_inproc(daemon: &FluxionDaemonHandle) -> Result<Value> {
    response_data(daemon.send_cmd(&ApiCommand::Info), "info")
}

fn serial_inproc(daemon: &FluxionDaemonHandle, vm_id: usize) -> Result<String> {
    let data = response_data(
        daemon.send_cmd(&ApiCommand::SerialOutput { vm_id }),
        "serial",
    )?;
    Ok(data
        .get("output")
        .and_then(Value::as_str)
        .unwrap_or_default()
        .to_string())
}

fn wait_for_serial_inproc(
    daemon: &FluxionDaemonHandle,
    vm_id: usize,
    needle: &str,
    timeout: Duration,
) -> Result<String> {
    let deadline = Instant::now() + timeout;
    loop {
        let output = serial_inproc(daemon, vm_id)?;
        if output.contains(needle) {
            return Ok(output);
        }
        if Instant::now() >= deadline {
            return Err(format!(
                "timed out waiting for VM {vm_id} serial marker {needle:?}; output={output}"
            )
            .into());
        }
        thread::sleep(Duration::from_millis(50));
    }
}

fn spawn_fluxion(
    fluxion_bin: &Path,
    socket_path: &Path,
    backend: &ExternalDpdkBackend,
) -> Result<FluxionChild> {
    let mut cmd = Command::new(fluxion_bin);
    cmd.arg("--socket").arg(socket_path);
    match backend {
        ExternalDpdkBackend::AfPacket { iface } => {
            cmd.arg("--dpdk-af-packet-iface").arg(iface);
        }
        ExternalDpdkBackend::Pci { pci_addr } => {
            cmd.arg("--dpdk-pci-addr").arg(pci_addr);
            for (env_key, flag) in [
                ("HF_PACKET_DPDK_PORT_ID", "--dpdk-port-id"),
                ("HF_PACKET_DPDK_RX_DESC", "--dpdk-rx-desc"),
                ("HF_PACKET_DPDK_TX_DESC", "--dpdk-tx-desc"),
            ] {
                if let Ok(value) = std::env::var(env_key)
                    && !value.is_empty()
                {
                    cmd.arg(flag).arg(value);
                }
            }
            if let Ok(value) = std::env::var("HF_PACKET_DPDK_EAL_ARGS") {
                for arg in value.split_whitespace().filter(|arg| !arg.is_empty()) {
                    cmd.arg("--dpdk-eal-arg").arg(arg);
                }
            }
        }
    }
    cmd.stdout(Stdio::inherit()).stderr(Stdio::inherit());
    for (env_key, flag) in [
        ("HF_PACKET_ALLOWED_CORES", "--allowed-cores"),
        ("HF_PACKET_CONTROL_CORE", "--control-core"),
        ("HF_PACKET_DATAPLANE_CORE", "--dataplane-core"),
        ("HF_PACKET_NET_CORE", "--net-core"),
        ("HF_PACKET_DPDK_MTU", "--dpdk-mtu"),
    ] {
        if let Ok(value) = std::env::var(env_key)
            && !value.is_empty()
        {
            cmd.arg(flag).arg(value);
        }
    }
    Ok(FluxionChild {
        child: cmd.spawn()?,
        socket_path: socket_path.to_path_buf(),
    })
}

fn validate_external_dpdk_info(info: &Value, backend: &ExternalDpdkBackend) -> Result<()> {
    let expected_driver = std::env::var("HF_PACKET_DPDK_EXPECT_DRIVER")
        .ok()
        .filter(|value| !value.is_empty());
    validate_external_dpdk_info_with_expected_driver(info, backend, expected_driver.as_deref())
}

fn expected_dpdk_mtu() -> u64 {
    std::env::var("HF_PACKET_DPDK_MTU")
        .ok()
        .and_then(|value| value.parse::<u64>().ok())
        .unwrap_or(NORMAL_MTU)
}

fn validate_external_dpdk_info_with_expected_driver(
    info: &Value,
    backend: &ExternalDpdkBackend,
    expected_driver: Option<&str>,
) -> Result<()> {
    let dpdk = info
        .get("dpdk")
        .ok_or_else(|| format!("Fluxion info is missing dpdk section: {info:#}"))?;
    let actual_backend = dpdk
        .get("backend")
        .and_then(Value::as_str)
        .unwrap_or_default();
    if actual_backend != backend.expected_info_backend() {
        return Err(format!(
            "Fluxion DPDK backend mismatch: expected {}, got {}; info={dpdk:#}",
            backend.expected_info_backend(),
            actual_backend
        )
        .into());
    }
    let actual_mtu = dpdk.get("mtu").and_then(Value::as_u64).unwrap_or_default();
    let actual_max_mtu = dpdk
        .get("max_mtu")
        .and_then(Value::as_u64)
        .unwrap_or_default();
    let expected_mtu = expected_dpdk_mtu();
    if actual_mtu != expected_mtu || actual_max_mtu != expected_mtu {
        return Err(format!(
            "Fluxion DPDK MTU mismatch: expected mtu=max_mtu={}, got mtu={} max_mtu={}; info={dpdk:#}",
            expected_mtu, actual_mtu, actual_max_mtu
        )
        .into());
    }
    let actual_frame_capacity = dpdk
        .get("frame_capacity")
        .and_then(Value::as_u64)
        .unwrap_or_default();
    let expected_frame_capacity = expected_mtu + ETH_HEADER_LEN;
    if actual_frame_capacity < expected_frame_capacity {
        return Err(format!(
            "Fluxion DPDK frame capacity too small: expected at least {}, got {}; info={dpdk:#}",
            expected_frame_capacity, actual_frame_capacity
        )
        .into());
    }
    let rx_queues = dpdk
        .get("rx_queues")
        .and_then(Value::as_u64)
        .unwrap_or_default();
    let tx_queues = dpdk
        .get("tx_queues")
        .and_then(Value::as_u64)
        .unwrap_or_default();
    if rx_queues != 1 || tx_queues != 1 {
        return Err(format!(
            "Fluxion DPDK queue mismatch: expected one RX/TX queue, got rx_queues={} tx_queues={}; info={dpdk:#}",
            rx_queues, tx_queues
        )
        .into());
    }
    if let ExternalDpdkBackend::Pci { .. } = backend
        && let Some(expected_driver) = expected_driver
    {
        let actual_driver = dpdk
            .get("driver_name")
            .and_then(Value::as_str)
            .unwrap_or_default();
        if !actual_driver.contains(&expected_driver) {
            return Err(format!(
                "Fluxion DPDK driver mismatch: expected substring {expected_driver:?}, got {actual_driver:?}"
            )
            .into());
        }
    }
    Ok(())
}

fn create_packet_vm_socket(socket: &Path, ip: u32, mac: [u8; 6]) -> Result<usize> {
    create_packet_vm_socket_with_guarantee(socket, ip, mac, 0)
}

fn create_packet_vm_socket_with_guarantee(
    socket: &Path,
    ip: u32,
    mac: [u8; 6],
    guaranteed_cores: usize,
) -> Result<usize> {
    let response = send_command_with_timeout(
        socket,
        &ApiCommand::Create {
            max_cores: 1,
            memory_mb: 64,
            priority: VmPriorityClass::BestEffort,
            guaranteed_cores,
            spinning_vcpus: 0,
            allowed_cores: None,
            net: Some(packet_vm_net_config(ip, mac)?),
        },
        Duration::from_secs(30),
    )?;
    response_vm_id(response)
}

fn boot_vm_socket(
    socket: &Path,
    vm_id: usize,
    repo_root: &Path,
    guest: &str,
    env: Vec<(String, String)>,
) -> Result<()> {
    let response = send_command_with_timeout(
        socket,
        &ApiCommand::Boot {
            vm_id,
            elf_path: guest_app_path(repo_root, guest)
                .to_string_lossy()
                .into_owned(),
            attached_dirs: Vec::new(),
            args: Vec::new(),
            env,
        },
        Duration::from_secs(30),
    )?;
    response_ok(response, "boot VM")
}

fn park_vm_socket(socket: &Path, vm_id: usize) -> Result<()> {
    let response = send_command_with_timeout(
        socket,
        &ApiCommand::Park { vm_id, vcpu_id: 0 },
        Duration::from_secs(30),
    )?;
    response_ok(response, "park VM")
}

fn ensure_zero_core_socket(socket: &Path, vm_id: usize) -> Result<()> {
    if wait_for_zero_active_socket(socket, vm_id, Duration::from_secs(2))? {
        return Ok(());
    }
    park_vm_socket(socket, vm_id)?;
    if wait_for_zero_active_socket(socket, vm_id, Duration::from_secs(5))? {
        Ok(())
    } else {
        let response = send_command_with_timeout(
            socket,
            &ApiCommand::Metrics { vm_id: Some(vm_id) },
            Duration::from_secs(10),
        )?;
        let metrics = response_data(response, "metrics").unwrap_or(Value::Null);
        Err(format!("VM {vm_id} did not reach zero active cores; metrics={metrics:#}").into())
    }
}

fn wait_for_zero_active_socket(socket: &Path, vm_id: usize, timeout: Duration) -> Result<bool> {
    let deadline = Instant::now() + timeout;
    loop {
        let response = send_command_with_timeout(
            socket,
            &ApiCommand::Metrics { vm_id: Some(vm_id) },
            Duration::from_secs(10),
        )?;
        if active_core_count(response_data(response, "metrics")?) == Some(0) {
            return Ok(true);
        }
        if Instant::now() >= deadline {
            return Ok(false);
        }
        thread::sleep(Duration::from_millis(20));
    }
}

fn active_core_count(data: Value) -> Option<u64> {
    data.as_array()
        .and_then(|vms| vms.first())
        .and_then(|metrics| metrics.get("active_core_count"))
        .and_then(Value::as_u64)
}

fn info_json_socket(socket: &Path) -> Result<Value> {
    let response = send_command_with_timeout(socket, &ApiCommand::Info, Duration::from_secs(10))?;
    response_data(response, "info")
}

fn serial_socket(socket: &Path, vm_id: usize) -> Result<String> {
    let response = send_command_with_timeout(
        socket,
        &ApiCommand::SerialOutput { vm_id },
        Duration::from_secs(10),
    )?;
    let data = response_data(response, "serial")?;
    Ok(data
        .get("output")
        .and_then(Value::as_str)
        .unwrap_or_default()
        .to_string())
}

fn wait_for_serial_socket(
    socket: &Path,
    vm_id: usize,
    needle: &str,
    timeout: Duration,
) -> Result<String> {
    let deadline = Instant::now() + timeout;
    loop {
        let output = serial_socket(socket, vm_id)?;
        if output.contains(needle) {
            return Ok(output);
        }
        if Instant::now() >= deadline {
            return Err(format!(
                "timed out waiting for VM {vm_id} serial marker {needle:?}; output={output}"
            )
            .into());
        }
        thread::sleep(Duration::from_millis(50));
    }
}

fn response_ok(response: ApiResponse, label: &str) -> Result<()> {
    if response.success {
        Ok(())
    } else {
        Err(format!("{label} failed: {:?}", response.message).into())
    }
}

fn response_data(response: ApiResponse, label: &str) -> Result<Value> {
    if response.success {
        Ok(response.data.unwrap_or(Value::Null))
    } else {
        Err(format!("{label} failed: {:?}", response.message).into())
    }
}

fn response_vm_id(response: ApiResponse) -> Result<usize> {
    let data = response_data(response, "create VM")?;
    data.get("vm_id")
        .and_then(Value::as_u64)
        .map(|id| id as usize)
        .ok_or_else(|| format!("create response missing vm_id: {data:#}").into())
}

#[derive(Deserialize)]
struct RemoteHostPeerConfig {
    bind_host: Option<String>,
    target_host: Option<String>,
    port: u16,
    ready_path: Option<String>,
    mode: String,
    flow: String,
    payloads: Vec<usize>,
    rtt_warmup: usize,
    rtt_iters: usize,
    bulk_bytes: usize,
    chunk_size: usize,
    throughput_flags: u8,
    zero_core: bool,
}

fn remote_peer_bench_config(config: &RemoteHostPeerConfig) -> BenchConfig {
    BenchConfig {
        payloads: config.payloads.clone(),
        rtt_warmup: config.rtt_warmup,
        rtt_iters: config.rtt_iters,
        bulk_bytes: config.bulk_bytes,
        chunk_size: config.chunk_size.min(CHUNK_MAX).max(1),
        profile: false,
        throughput_flags: config.throughput_flags,
        split_throughput: false,
        packet_vcpus: 1,
        multi_flow_connections: 1,
        skip_zero_core: false,
    }
}

fn emit_remote_samples(samples: &[Sample]) -> Result<()> {
    println!("SAMPLES_JSON {}", serde_json::to_string(samples)?);
    Ok(())
}

fn run_remote_host_peer_process(role: &str) -> Result<()> {
    let mut input = String::new();
    std::io::stdin().read_to_string(&mut input)?;
    let config: RemoteHostPeerConfig = serde_json::from_str(&input)?;
    let cfg = remote_peer_bench_config(&config);
    match role {
        "server" => run_remote_host_peer_server(config, cfg),
        "client" => run_remote_host_peer_client(config, cfg),
        _ => Err(format!("unknown remote host peer role {role:?}").into()),
    }
}

fn run_remote_host_peer_server(config: RemoteHostPeerConfig, cfg: BenchConfig) -> Result<()> {
    let bind_host = config
        .bind_host
        .as_deref()
        .ok_or("remote host peer server missing bind_host")?;
    if let Some(path) = &config.ready_path {
        let _ = fs::remove_file(path);
    }
    let listener = TcpListener::bind((bind_host, config.port))?;
    listener.set_nonblocking(true)?;
    if let Some(path) = &config.ready_path {
        fs::write(path, b"ready\n")?;
    }

    let deadline = Instant::now() + Duration::from_secs(30);
    let (mut stream, _) = loop {
        match listener.accept() {
            Ok(pair) => break pair,
            Err(error) if error.kind() == std::io::ErrorKind::WouldBlock => {
                if Instant::now() >= deadline {
                    return Err("remote host peer server timed out waiting for client".into());
                }
                thread::sleep(Duration::from_millis(20));
            }
            Err(error) => return Err(error.into()),
        }
    };
    let samples = serve_host_protocol(&mut stream, &cfg, &config.mode, &config.flow)?;
    emit_remote_samples(&samples)
}

fn run_remote_host_peer_client(config: RemoteHostPeerConfig, cfg: BenchConfig) -> Result<()> {
    let target_host = config
        .target_host
        .as_deref()
        .ok_or("remote host peer client missing target_host")?;
    let addr: SocketAddr = format!("{target_host}:{}", config.port).parse()?;
    let samples = run_host_client(&config.mode, &config.flow, addr, &cfg, config.zero_core)?;
    emit_remote_samples(&samples)
}

enum HostBenchServer {
    Local(thread::JoinHandle<Result<Vec<Sample>>>),
    Remote { child: Child, label: String },
}

fn spawn_remote_host_peer(label: &str, role: &str, config: Value) -> Result<Child> {
    if let Some(remote_bin) = env_nonempty("HF_PACKET_REMOTE_BENCH_BIN") {
        let config_json = serde_json::to_string(&config)?;
        let mut child = remote_ssh_command()?
            .arg(remote_bin)
            .arg("__remote-host-peer")
            .arg(role)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .map_err(|error| format!("{label}: spawn remote Rust host peer failed: {error}"))?;
        {
            let stdin = child
                .stdin
                .as_mut()
                .ok_or_else(|| format!("{label}: remote Rust host peer stdin missing"))?;
            stdin.write_all(config_json.as_bytes()).map_err(|error| {
                format!("{label}: write remote host peer config failed: {error}")
            })?;
        }
        drop(child.stdin.take());
        return Ok(child);
    }

    let script = remote_bench_script(config, role)?;
    spawn_remote_python(label, &script)
}

fn remote_bench_script(config: Value, role: &str) -> Result<String> {
    let config_json = serde_json::to_string(&config)?;
    let mut script =
        format!("import json\nCONFIG = json.loads({config_json:?})\nROLE = {role:?}\n");
    script.push_str(
        r#"
import os
import socket
import time

HEADER_LEN = 24
BULK_UPLOAD_ACK = 0xa6
BULK_DOWNLOAD_GO = 0x6a
THROUGHPUT_UPLOAD = 0x1
THROUGHPUT_DOWNLOAD = 0x2
THROUGHPUT_BOTH = THROUGHPUT_UPLOAD | THROUGHPUT_DOWNLOAD
CLIENT_SEED = 0x59
SERVER_SEED = 0xc7

def elapsed_ns(start):
    return max(0, time.monotonic_ns() - start)

def decode_flags(raw):
    flags = raw & THROUGHPUT_BOTH
    return flags if flags else THROUGHPUT_BOTH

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
            raise RuntimeError("unexpected EOF after %d/%d bytes" % (len(out), length))
        out.extend(chunk)
    return bytes(out)

def read_exact_or_eof(sock, length):
    out = bytearray()
    while len(out) < length:
        chunk = sock.recv(length - len(out))
        if not chunk:
            if not out:
                return None
            raise RuntimeError("unexpected EOF after %d/%d bytes" % (len(out), length))
        out.extend(chunk)
    return bytes(out)

def write_pattern(sock, total, chunk, seed):
    offset = 0
    while offset < total:
        length = min(chunk, total - offset)
        sock.sendall(pattern_chunk(offset, length, seed))
        offset += length

def read_pattern(sock, total, chunk, seed):
    offset = 0
    while offset < total:
        length = min(chunk, total - offset)
        actual = read_exact(sock, length)
        expected = pattern_chunk(offset, length, seed)
        if actual != expected:
            raise RuntimeError("bulk pattern mismatch at offset %d" % offset)
        offset += length

def sample(kind, duration_ns, **extra):
    out = {
        "mode": CONFIG["mode"],
        "flow": CONFIG["flow"],
        "kind": kind,
        "duration_ns": duration_ns,
    }
    out.update(extra)
    return out

def host_io_sample(direction, total, duration_ns):
    return sample(
        "host_io_sample",
        duration_ns,
        direction=direction,
        bytes=total,
    )

def run_server():
    ready_path = CONFIG.get("ready_path")
    if ready_path:
        try:
            os.unlink(ready_path)
        except FileNotFoundError:
            pass

    server = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    server.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    server.bind((CONFIG["bind_host"], int(CONFIG["port"])))
    server.listen(1)
    server.settimeout(30.0)
    if ready_path:
        with open(ready_path, "w", encoding="utf-8") as ready:
            ready.write("ready\n")

    conn, _ = server.accept()
    conn.settimeout(300.0)
    samples = []
    with conn:
        while True:
            header = read_exact_or_eof(conn, HEADER_LEN)
            if header is None:
                break
            magic = header[:4]
            if magic == b"RTT1":
                payload_len = int.from_bytes(header[4:8], "little")
                iterations = int.from_bytes(header[8:12], "little")
                for _ in range(iterations):
                    buf = read_exact(conn, payload_len)
                    conn.sendall(buf)
            elif magic == b"BLK1":
                total = int.from_bytes(header[4:12], "little")
                chunk = int.from_bytes(header[12:16], "little")
                client_seed = header[16]
                server_seed = header[17]
                directions = decode_flags(header[18])
                if directions & THROUGHPUT_UPLOAD:
                    start = time.monotonic_ns()
                    read_pattern(conn, total, chunk, client_seed)
                    samples.append(host_io_sample("server_recv_upload", total, elapsed_ns(start)))
                    conn.sendall(bytes([BULK_UPLOAD_ACK]))
                if directions & THROUGHPUT_DOWNLOAD:
                    go = read_exact(conn, 1)
                    if go[0] != BULK_DOWNLOAD_GO:
                        raise RuntimeError("invalid download go byte")
                    start = time.monotonic_ns()
                    write_pattern(conn, total, chunk, server_seed)
                    samples.append(host_io_sample("server_send_download", total, elapsed_ns(start)))
            elif magic == b"DON1":
                break
            else:
                raise RuntimeError("unknown command %r" % (magic,))
            if int(CONFIG["bulk_bytes"]) == 0:
                break
    print("SAMPLES_JSON " + json.dumps(samples), flush=True)

def connect_with_timeout(host, port, timeout):
    deadline = time.monotonic() + timeout
    last_error = None
    while time.monotonic() < deadline:
        try:
            return socket.create_connection((host, port), timeout=0.2)
        except OSError as exc:
            last_error = exc
            time.sleep(0.05)
    raise RuntimeError("timed out connecting to %s:%s: %s" % (host, port, last_error))

def run_client():
    host = CONFIG["target_host"]
    port = int(CONFIG["port"])
    samples = []
    with connect_with_timeout(host, port, 30.0) as sock:
        sock.settimeout(300.0)
        if CONFIG.get("zero_core"):
            start = time.monotonic_ns()
            sock.sendall(bytes([0xa5]))
            ack = read_exact(sock, 1)
            if ack[0] != 0x5a:
                raise RuntimeError("zero-core ack mismatch")
            samples.append(sample("zero_core_sample", elapsed_ns(start)))
            print("SAMPLES_JSON " + json.dumps(samples), flush=True)
            return

        for payload_len in CONFIG["payloads"]:
            total = int(CONFIG["rtt_warmup"]) + int(CONFIG["rtt_iters"])
            header = (
                b"RTT1"
                + int(payload_len).to_bytes(4, "little")
                + int(total).to_bytes(4, "little")
                + b"\x00" * (HEADER_LEN - 12)
            )
            sock.sendall(header)
            tx = pattern_chunk(0, int(payload_len), CLIENT_SEED)
            for iteration in range(total):
                start = time.monotonic_ns()
                sock.sendall(tx)
                rx = read_exact(sock, int(payload_len))
                duration = elapsed_ns(start)
                if rx != tx:
                    raise RuntimeError("RTT echo mismatch")
                if iteration >= int(CONFIG["rtt_warmup"]):
                    samples.append(sample(
                        "rtt_sample",
                        duration,
                        payload_len=int(payload_len),
                        iteration=iteration - int(CONFIG["rtt_warmup"]),
                    ))

        header = bytearray(HEADER_LEN)
        header[:4] = b"BLK1"
        header[4:12] = int(CONFIG["bulk_bytes"]).to_bytes(8, "little")
        header[12:16] = int(CONFIG["chunk_size"]).to_bytes(4, "little")
        header[16] = CLIENT_SEED
        header[17] = SERVER_SEED
        header[18] = int(CONFIG["throughput_flags"])
        sock.sendall(bytes(header))
        if int(CONFIG["throughput_flags"]) & THROUGHPUT_UPLOAD:
            start = time.monotonic_ns()
            write_pattern(sock, int(CONFIG["bulk_bytes"]), int(CONFIG["chunk_size"]), CLIENT_SEED)
            ack = read_exact(sock, 1)
            if ack[0] != BULK_UPLOAD_ACK:
                raise RuntimeError("invalid upload ack")
            samples.append(sample(
                "throughput_sample",
                elapsed_ns(start),
                direction="upload",
                bytes=int(CONFIG["bulk_bytes"]),
            ))
        if int(CONFIG["throughput_flags"]) & THROUGHPUT_DOWNLOAD:
            sock.sendall(bytes([BULK_DOWNLOAD_GO]))
            start = time.monotonic_ns()
            read_pattern(sock, int(CONFIG["bulk_bytes"]), int(CONFIG["chunk_size"]), SERVER_SEED)
            samples.append(sample(
                "throughput_sample",
                elapsed_ns(start),
                direction="download",
                bytes=int(CONFIG["bulk_bytes"]),
            ))
        done = bytearray(HEADER_LEN)
        done[:4] = b"DON1"
        sock.sendall(bytes(done))
    print("SAMPLES_JSON " + json.dumps(samples), flush=True)

if ROLE == "server":
    run_server()
elif ROLE == "client":
    run_client()
else:
    raise RuntimeError("unknown role %r" % (ROLE,))
"#,
    );
    Ok(script)
}

fn spawn_host_bench_server(
    addr: SocketAddr,
    cfg: BenchConfig,
    mode: &str,
    flow: &str,
) -> Result<HostBenchServer> {
    if remote_peer().is_some() {
        return spawn_remote_host_bench_server(addr, cfg, mode, flow);
    }

    let listener = TcpListener::bind(addr)?;
    listener.set_nonblocking(true)?;
    let mode = mode.to_string();
    let flow = flow.to_string();
    Ok(HostBenchServer::Local(thread::spawn(move || {
        pin_host_peer("server")?;
        let deadline = Instant::now() + Duration::from_secs(30);
        let (mut stream, _) = loop {
            match listener.accept() {
                Ok(pair) => break pair,
                Err(error) if error.kind() == std::io::ErrorKind::WouldBlock => {
                    if Instant::now() >= deadline {
                        return Err("host benchmark server timed out waiting for client".into());
                    }
                    thread::sleep(Duration::from_millis(20));
                }
                Err(error) => return Err(error.into()),
            }
        };
        serve_host_protocol(&mut stream, &cfg, &mode, &flow)
    })))
}

fn spawn_remote_host_bench_server(
    addr: SocketAddr,
    cfg: BenchConfig,
    mode: &str,
    flow: &str,
) -> Result<HostBenchServer> {
    let label = format!("remote host benchmark server {mode}/{flow}");
    let ready_path = format!(
        "/tmp/hyperflux-packet-net-bench-{}-{}-ready",
        std::process::id(),
        current_unix_nanos()?
    );
    remove_remote_file(&ready_path);
    let child = spawn_remote_host_peer(
        &label,
        "server",
        json!({
            "bind_host": addr.ip().to_string(),
            "port": addr.port(),
            "ready_path": ready_path,
            "mode": mode,
            "flow": flow,
            "payloads": cfg.payloads,
            "rtt_warmup": cfg.rtt_warmup,
            "rtt_iters": cfg.rtt_iters,
            "bulk_bytes": cfg.bulk_bytes,
            "chunk_size": cfg.chunk_size,
            "throughput_flags": cfg.throughput_flags,
            "zero_core": false,
        }),
    )?;
    if !wait_remote_file(&ready_path, Duration::from_secs(10))? {
        let output = wait_remote_python(child, &label, Duration::from_millis(1))?;
        return Err(remote_output_error(&label, "exited before ready", &output));
    }
    remove_remote_file(&ready_path);
    Ok(HostBenchServer::Remote { child, label })
}

fn join_host_server(server: HostBenchServer) -> Result<Vec<Sample>> {
    match server {
        HostBenchServer::Local(handle) => join_host_thread(handle),
        HostBenchServer::Remote { child, label } => {
            let output = wait_remote_python(child, &label, Duration::from_secs(300))?;
            parse_remote_samples(&label, output)
        }
    }
}

fn join_host_thread(handle: thread::JoinHandle<Result<Vec<Sample>>>) -> Result<Vec<Sample>> {
    let samples = handle
        .join()
        .map_err(|_| "host benchmark thread panicked")??;
    Ok(samples)
}

fn decode_throughput_flags(raw: u8) -> u8 {
    match raw & THROUGHPUT_BOTH {
        0 => THROUGHPUT_BOTH,
        flags => flags,
    }
}

fn host_io_sample(
    mode: &str,
    flow: &str,
    direction: &str,
    bytes: usize,
    duration_ns: u64,
) -> Sample {
    Sample {
        mode: mode.to_string(),
        flow: flow.to_string(),
        kind: "host_io_sample".to_string(),
        payload_len: None,
        iteration: None,
        direction: Some(direction.to_string()),
        bytes: Some(bytes as u64),
        duration_ns,
    }
}

fn serve_host_protocol(
    stream: &mut TcpStream,
    cfg: &BenchConfig,
    mode: &str,
    flow: &str,
) -> Result<Vec<Sample>> {
    let mut samples = Vec::new();
    loop {
        let mut header = [0u8; HEADER_LEN];
        if !read_exact_or_eof(stream, &mut header)? {
            return Ok(samples);
        }
        match &header[..4] {
            b"RTT1" => {
                let payload_len = u32::from_le_bytes(header[4..8].try_into()?) as usize;
                let iterations = u32::from_le_bytes(header[8..12].try_into()?) as usize;
                let mut buf = vec![0u8; payload_len];
                for _ in 0..iterations {
                    stream.read_exact(&mut buf)?;
                    stream.write_all(&buf)?;
                }
            }
            b"BLK1" => {
                let total = u64::from_le_bytes(header[4..12].try_into()?) as usize;
                let chunk = u32::from_le_bytes(header[12..16].try_into()?) as usize;
                let client_seed = header[16];
                let server_seed = header[17];
                let directions = decode_throughput_flags(header[18]);
                if directions & THROUGHPUT_UPLOAD != 0 {
                    let start = Instant::now();
                    read_pattern_host(stream, total, chunk, client_seed)?;
                    samples.push(host_io_sample(
                        mode,
                        flow,
                        "server_recv_upload",
                        total,
                        elapsed_ns(start),
                    ));
                    stream.write_all(&[BULK_UPLOAD_ACK])?;
                }
                if directions & THROUGHPUT_DOWNLOAD != 0 {
                    let mut go = [0u8; 1];
                    stream.read_exact(&mut go)?;
                    if go[0] != BULK_DOWNLOAD_GO {
                        return Err("host benchmark server received invalid download go".into());
                    }
                    let start = Instant::now();
                    write_pattern_host(stream, total, chunk, server_seed)?;
                    samples.push(host_io_sample(
                        mode,
                        flow,
                        "server_send_download",
                        total,
                        elapsed_ns(start),
                    ));
                }
            }
            b"DON1" => return Ok(samples),
            _ => return Err("host benchmark server received unknown command".into()),
        }
        if cfg.bulk_bytes == 0 {
            return Ok(samples);
        }
    }
}

fn spawn_host_bench_client(
    mode: &str,
    flow: &str,
    addr: SocketAddr,
    cfg: &BenchConfig,
    zero_core: bool,
) -> Result<Vec<Sample>> {
    if remote_peer().is_some() {
        return run_remote_host_bench_client(mode, flow, addr, cfg, zero_core);
    }

    let mode = mode.to_string();
    let flow = flow.to_string();
    let cfg = cfg.clone();
    thread::spawn(move || run_host_client(&mode, &flow, addr, &cfg, zero_core))
        .join()
        .map_err(|_| "host benchmark client thread panicked")?
}

fn run_remote_host_bench_client(
    mode: &str,
    flow: &str,
    addr: SocketAddr,
    cfg: &BenchConfig,
    zero_core: bool,
) -> Result<Vec<Sample>> {
    let label = format!("remote host benchmark client {mode}/{flow}");
    let child = spawn_remote_host_peer(
        &label,
        "client",
        json!({
            "target_host": addr.ip().to_string(),
            "port": addr.port(),
            "mode": mode,
            "flow": flow,
            "payloads": cfg.payloads,
            "rtt_warmup": cfg.rtt_warmup,
            "rtt_iters": cfg.rtt_iters,
            "bulk_bytes": cfg.bulk_bytes,
            "chunk_size": cfg.chunk_size,
            "throughput_flags": cfg.throughput_flags,
            "zero_core": zero_core,
        }),
    )?;
    let output = wait_remote_python(child, &label, Duration::from_secs(300))?;
    parse_remote_samples(&label, output)
}

fn run_host_client(
    mode: &str,
    flow: &str,
    addr: SocketAddr,
    cfg: &BenchConfig,
    zero_core: bool,
) -> Result<Vec<Sample>> {
    pin_host_peer("client")?;
    let mut stream = connect_with_timeout(addr, Duration::from_secs(30))?;
    if zero_core {
        let start = Instant::now();
        stream.write_all(&[0xa5])?;
        let mut ack = [0u8; 1];
        stream.read_exact(&mut ack)?;
        if ack[0] != 0x5a {
            return Err("zero-core ack mismatch".into());
        }
        return Ok(vec![Sample {
            mode: mode.to_string(),
            flow: flow.to_string(),
            kind: "zero_core_sample".to_string(),
            payload_len: None,
            iteration: None,
            direction: None,
            bytes: None,
            duration_ns: elapsed_ns(start),
        }]);
    }

    let mut samples = Vec::new();
    for &payload_len in &cfg.payloads {
        let mut header = [0u8; HEADER_LEN];
        header[..4].copy_from_slice(b"RTT1");
        header[4..8].copy_from_slice(&(payload_len as u32).to_le_bytes());
        let total = cfg.rtt_warmup + cfg.rtt_iters;
        header[8..12].copy_from_slice(&(total as u32).to_le_bytes());
        stream.write_all(&header)?;
        let mut tx = vec![0u8; payload_len];
        let mut rx = vec![0u8; payload_len];
        fill_pattern_host(&mut tx, 0, CLIENT_SEED);
        for iter in 0..total {
            let start = Instant::now();
            stream.write_all(&tx)?;
            stream.read_exact(&mut rx)?;
            let duration_ns = elapsed_ns(start);
            if rx != tx {
                return Err("RTT echo mismatch".into());
            }
            if iter >= cfg.rtt_warmup {
                samples.push(Sample {
                    mode: mode.to_string(),
                    flow: flow.to_string(),
                    kind: "rtt_sample".to_string(),
                    payload_len: Some(payload_len),
                    iteration: Some(iter - cfg.rtt_warmup),
                    direction: None,
                    bytes: None,
                    duration_ns,
                });
            }
        }
    }

    let mut header = [0u8; HEADER_LEN];
    header[..4].copy_from_slice(b"BLK1");
    header[4..12].copy_from_slice(&(cfg.bulk_bytes as u64).to_le_bytes());
    header[12..16].copy_from_slice(&(cfg.chunk_size as u32).to_le_bytes());
    header[16] = CLIENT_SEED;
    header[17] = SERVER_SEED;
    header[18] = cfg.throughput_flags;
    stream.write_all(&header)?;
    if cfg.throughput_flags & THROUGHPUT_UPLOAD != 0 {
        let upload_start = Instant::now();
        write_pattern_host(&mut stream, cfg.bulk_bytes, cfg.chunk_size, CLIENT_SEED)?;
        let mut ack = [0u8; 1];
        stream.read_exact(&mut ack)?;
        if ack[0] != BULK_UPLOAD_ACK {
            return Err("host benchmark client received invalid upload ack".into());
        }
        samples.push(Sample {
            mode: mode.to_string(),
            flow: flow.to_string(),
            kind: "throughput_sample".to_string(),
            payload_len: None,
            iteration: None,
            direction: Some("upload".to_string()),
            bytes: Some(cfg.bulk_bytes as u64),
            duration_ns: elapsed_ns(upload_start),
        });
    }
    if cfg.throughput_flags & THROUGHPUT_DOWNLOAD != 0 {
        stream.write_all(&[BULK_DOWNLOAD_GO])?;
        let download_start = Instant::now();
        read_pattern_host(&mut stream, cfg.bulk_bytes, cfg.chunk_size, SERVER_SEED)?;
        samples.push(Sample {
            mode: mode.to_string(),
            flow: flow.to_string(),
            kind: "throughput_sample".to_string(),
            payload_len: None,
            iteration: None,
            direction: Some("download".to_string()),
            bytes: Some(cfg.bulk_bytes as u64),
            duration_ns: elapsed_ns(download_start),
        });
    }
    let mut done = [0u8; HEADER_LEN];
    done[..4].copy_from_slice(b"DON1");
    stream.write_all(&done)?;
    Ok(samples)
}

fn connect_with_timeout(addr: SocketAddr, timeout: Duration) -> Result<TcpStream> {
    let deadline = Instant::now() + timeout;
    loop {
        match TcpStream::connect_timeout(&addr, Duration::from_millis(200)) {
            Ok(stream) => return Ok(stream),
            Err(error) => {
                if Instant::now() >= deadline {
                    return Err(format!("timed out connecting to {addr}: {error}").into());
                }
                thread::sleep(Duration::from_millis(50));
            }
        }
    }
}

fn read_exact_or_eof(stream: &mut TcpStream, buf: &mut [u8]) -> Result<bool> {
    let mut offset = 0;
    while offset < buf.len() {
        let read = stream.read(&mut buf[offset..])?;
        if read == 0 {
            return Ok(offset != 0);
        }
        offset += read;
    }
    Ok(true)
}

fn pattern_byte(offset: usize, seed: u8) -> u8 {
    seed ^ (offset as u8).wrapping_mul(37) ^ ((offset >> 8) as u8).wrapping_mul(13)
}

fn fill_pattern_host(buf: &mut [u8], offset: usize, seed: u8) {
    for (idx, byte) in buf.iter_mut().enumerate() {
        *byte = pattern_byte(offset + idx, seed);
    }
}

fn write_pattern_host(stream: &mut TcpStream, total: usize, chunk: usize, seed: u8) -> Result<()> {
    let mut offset = 0;
    let mut buf = vec![0u8; chunk];
    while offset < total {
        let len = chunk.min(total - offset);
        fill_pattern_host(&mut buf[..len], offset, seed);
        stream.write_all(&buf[..len])?;
        offset += len;
    }
    Ok(())
}

fn read_pattern_host(stream: &mut TcpStream, total: usize, chunk: usize, seed: u8) -> Result<()> {
    let mut offset = 0;
    let mut buf = vec![0u8; chunk];
    let mut expected = vec![0u8; chunk];
    while offset < total {
        let len = chunk.min(total - offset);
        stream.read_exact(&mut buf[..len])?;
        fill_pattern_host(&mut expected[..len], offset, seed);
        if buf[..len] != expected[..len] {
            return Err("bulk pattern mismatch".into());
        }
        offset += len;
    }
    Ok(())
}

fn elapsed_ns(start: Instant) -> u64 {
    start.elapsed().as_nanos().min(u64::MAX as u128) as u64
}

fn parse_guest_samples(mode: &str, serial: &str) -> Result<Vec<Sample>> {
    let mut out = Vec::new();
    for line in serial.lines() {
        let Some(json_text) = line.strip_prefix("BENCH_JSON ") else {
            continue;
        };
        let value: Value = serde_json::from_str(json_text)?;
        let kind = value
            .get("kind")
            .and_then(Value::as_str)
            .ok_or("BENCH_JSON missing kind")?;
        let flow = value
            .get("flow")
            .and_then(Value::as_str)
            .unwrap_or("guest")
            .to_string();
        out.push(Sample {
            mode: mode.to_string(),
            flow,
            kind: kind.to_string(),
            payload_len: value
                .get("payload_len")
                .and_then(Value::as_u64)
                .map(|v| v as usize),
            iteration: value
                .get("iteration")
                .and_then(Value::as_u64)
                .map(|v| v as usize),
            direction: value
                .get("direction")
                .and_then(Value::as_str)
                .map(str::to_string),
            bytes: value.get("bytes").and_then(Value::as_u64),
            duration_ns: value
                .get("duration_ns")
                .and_then(Value::as_u64)
                .ok_or("BENCH_JSON missing duration_ns")?,
        });
    }
    Ok(out)
}

fn packet_stat(info: &Value, key: &str) -> u64 {
    stat_from_section(info, "packet_service", key)
}

fn dpdk_stat(info: &Value, key: &str) -> u64 {
    stat_from_section(info, "dpdk", key)
}

fn runtime_progress_stat(info: &Value, key: &str) -> u64 {
    stat_from_section(info, "runtime_progress", key)
}

fn stat_from_section(info: &Value, section: &str, key: &str) -> u64 {
    info.get(section)
        .and_then(|stats| stats.get(key))
        .and_then(Value::as_u64)
        .unwrap_or(0)
}

const PACKET_VM_PROFILE_KEYS: &[&str] = &[
    "poll_calls",
    "poll_iterations",
    "poll_progress_calls",
    "poll_budget_exhausted",
    "timer_immediate_deadlines",
    "timer_future_deadlines",
    "timer_deadline_clears",
    "active_poll_calls",
    "active_poll_iterations",
    "active_poll_progress_calls",
    "active_poll_budget_exhausted",
    "active_poll_interest_cleared",
    "rx_token_empty",
    "rx_token_invalid_desc",
    "rx_frames_consumed",
    "tx_token_ring_full",
    "tx_token_invalid_ring",
    "tx_frames_published",
    "tx_ring_high_water_guest",
    "rx_ring_high_water_guest",
    "try_send_calls",
    "try_send_bytes",
    "try_send_would_block",
    "send_waits",
    "try_recv_calls",
    "try_recv_bytes",
    "try_recv_would_block",
    "recv_waits",
    "softirq_needed_checks",
    "softirq_runs",
    "softirq_poll_iterations",
    "softirq_progress_calls",
    "softirq_budget_exhausted",
    "softirq_owner_contention",
    "softirq_progress_rx",
    "softirq_progress_tx_space",
    "softirq_progress_timer",
    "readiness_wake_signals",
    "softirq_lane_progress_observations",
    "softirq_not_targeted_skips",
    "readiness_wake_one_signals",
    "readiness_wake_all_signals",
    "rx_dispatch_calls",
    "rx_dispatch_frames",
    "rx_dispatch_drops",
    "rx_dispatch_contention",
    "rx_dispatch_arp_fanout",
];

fn packet_vm_profile_stat(info: &Value, key: &str) -> u64 {
    info.get("packet_vms")
        .and_then(Value::as_array)
        .map(|vms| {
            vms.iter()
                .filter_map(|vm| vm.get("profile").and_then(|profile| profile.get(key)))
                .filter_map(Value::as_u64)
                .fold(0u64, u64::saturating_add)
        })
        .unwrap_or(0)
}

fn packet_delta(before: &Value, after: &Value) -> Value {
    let keys = [
        "poll_calls",
        "vm_tx_drain_nonempty_calls",
        "vm_tx_budget_exhausted",
        "vm_tx_max_burst",
        "vm_tx_frames",
        "vm_rx_frames",
        "vm_tx_bytes",
        "vm_rx_bytes",
        "local_switch_frames",
        "local_switch_bytes",
        "external_rx_frames",
        "external_rx_bytes",
        "external_rx_delivered_frames",
        "external_rx_broadcast_frames",
        "external_rx_ignored_frames",
        "external_rx_ignored_bytes",
        "external_rx_dropped_frames",
        "external_tx_frames",
        "external_tx_bytes",
        "external_tx_queue_high_water",
        "external_tx_drain_calls",
        "external_tx_drain_nonempty_calls",
        "external_tx_budget_exhausted",
        "external_tx_max_burst",
        "dropped_frames",
        "dropped_bytes",
        "wake_callbacks",
        "rx_wake_callbacks",
        "tx_space_wake_callbacks",
        "wake_callbacks_coalesced",
        "rx_wake_suppressed",
        "tx_space_wake_suppressed",
        "rx_wake_active_suppressed",
        "tx_space_wake_active_suppressed",
        "rx_wake_zero_core",
        "tx_space_wake_zero_core",
        "wake_interest_invalid_snapshots",
        "progress_requests",
        "progress_rx_requests",
        "progress_tx_space_requests",
        "progress_requests_coalesced",
        "flow_hashable_frames",
        "flow_unhashable_frames",
        "flow_table_recomputes",
        "lane_progress_requests",
        "lane_progress_rx_requests",
        "lane_progress_tx_space_requests",
        "fallback_progress_requests",
        "zero_core_preferred_wakes",
        "borrowed_local_frames",
        "borrowed_local_bytes",
        "rx_batch_calls",
        "rx_batch_frames",
        "rx_batch_max",
        "external_copied_frames",
        "external_copied_bytes",
        "vm_tx_coalesce_deferrals",
        "vm_tx_coalesce_deadline_flushes",
        "vm_tx_coalesce_occupancy_flushes",
        "vm_tx_coalesce_max_polls",
    ];
    let absolute_keys = [
        "vm_tx_max_burst",
        "external_tx_queue_high_water",
        "external_tx_max_burst",
        "rx_batch_max",
        "vm_tx_coalesce_max_polls",
    ];
    let mut map = serde_json::Map::new();
    for key in keys {
        let value = if absolute_keys.contains(&key) {
            packet_stat(after, key)
        } else {
            packet_stat(after, key).saturating_sub(packet_stat(before, key))
        };
        map.insert(key.to_string(), json!(value));
    }
    for key in PACKET_VM_PROFILE_KEYS {
        map.insert(
            format!("guest_{key}"),
            json!(
                packet_vm_profile_stat(after, key)
                    .saturating_sub(packet_vm_profile_stat(before, key))
            ),
        );
    }
    map.insert(
        "packet_vms_after".to_string(),
        after.get("packet_vms").cloned().unwrap_or(Value::Null),
    );
    Value::Object(map)
}

fn runtime_progress_delta(before: &Value, after: &Value) -> Value {
    let keys = [
        "publications",
        "packet_rx_publications",
        "packet_tx_space_publications",
        "packet_timer_publications",
        "invalid_snapshots",
    ];
    let mut map = serde_json::Map::new();
    for key in keys {
        map.insert(
            key.to_string(),
            json!(
                runtime_progress_stat(after, key)
                    .saturating_sub(runtime_progress_stat(before, key))
            ),
        );
    }
    Value::Object(map)
}

fn dpdk_delta(before: &Value, after: &Value) -> Value {
    let keys = [
        "rx_frames",
        "rx_bytes",
        "rx_bursts",
        "rx_empty_bursts",
        "rx_full_bursts",
        "rx_max_burst",
        "eth_rx_packets",
        "eth_rx_bytes",
        "eth_rx_missed",
        "eth_rx_errors",
        "eth_rx_nombuf",
        "tx_attempted_frames",
        "tx_attempted_bytes",
        "tx_frames",
        "tx_bytes",
        "eth_tx_packets",
        "eth_tx_bytes",
        "eth_tx_errors",
        "tx_bursts",
        "tx_partial_bursts",
        "tx_full_bursts",
        "tx_unsent_frames",
        "tx_max_burst",
    ];
    let absolute_keys = ["rx_max_burst", "tx_max_burst"];
    let mut map = serde_json::Map::new();
    for key in keys {
        let value = if absolute_keys.contains(&key) {
            dpdk_stat(after, key)
        } else {
            dpdk_stat(after, key).saturating_sub(dpdk_stat(before, key))
        };
        map.insert(key.to_string(), json!(value));
    }
    Value::Object(map)
}

fn info_delta(before: &Value, after: &Value) -> Value {
    json!({
        "packet_service": packet_delta(before, after),
        "runtime_progress": runtime_progress_delta(before, after),
        "dpdk": dpdk_delta(before, after),
    })
}

fn record_phase_delta(
    artifacts: &mut RunArtifacts,
    mode: &str,
    flow: &str,
    phase: &str,
    before: &Value,
    after: &Value,
) {
    artifacts.phase_deltas.push(json!({
        "mode": mode,
        "flow": flow,
        "phase": phase,
        "delta": info_delta(before, after),
    }));
}

fn dpdk_backend_snapshot(mode: &str, info: &Value) -> Option<Value> {
    let dpdk = info.get("dpdk")?;
    if dpdk.is_null() {
        return None;
    }

    let mut out = serde_json::Map::new();
    out.insert("mode".to_string(), json!(mode));
    for key in [
        "backend",
        "pci_addr",
        "port_id",
        "driver_name",
        "mac",
        "mtu",
        "max_mtu",
        "frame_capacity",
        "rx_desc",
        "tx_desc",
        "rx_queues",
        "tx_queues",
    ] {
        if let Some(value) = dpdk.get(key) {
            out.insert(key.to_string(), value.clone());
        }
    }
    Some(Value::Object(out))
}

fn dpdk_backend_snapshots(infos: &BTreeMap<String, Value>) -> Vec<Value> {
    infos
        .iter()
        .filter_map(|(mode, info)| dpdk_backend_snapshot(mode, info))
        .collect()
}

fn repeat_dpdk_backend_snapshots(runs: &[Value]) -> Vec<Value> {
    let mut unique = BTreeMap::new();
    for run in runs {
        let Some(backends) = run
            .get("summary")
            .and_then(|summary| summary.get("dpdk_backends"))
            .and_then(Value::as_array)
        else {
            continue;
        };
        for backend in backends {
            if let Ok(key) = serde_json::to_string(backend) {
                unique.entry(key).or_insert_with(|| backend.clone());
            }
        }
    }
    unique.into_values().collect()
}

fn write_serial(out_dir: &Path, mode: &str, vm_id: usize, serial: &str) -> Result<()> {
    fs::write(out_dir.join(format!("serial-{mode}-{vm_id}.log")), serial)?;
    Ok(())
}

fn write_packet_external_failure_diagnostics(
    socket: &Path,
    out_dir: &Path,
    mode: &str,
    flow: &str,
    phase: &str,
    vm_ids: &[usize],
) {
    let prefix = format!("failure-{mode}-{flow}-{phase}");
    if let Ok(info) = info_json_socket(socket) {
        let _ = fs::write(
            out_dir.join(format!("{prefix}-fluxion-info.json")),
            serde_json::to_vec_pretty(&info).unwrap_or_default(),
        );
    }
    for &vm_id in vm_ids {
        if let Ok(serial) = serial_socket(socket, vm_id) {
            let _ = fs::write(out_dir.join(format!("{prefix}-serial-{vm_id}.log")), serial);
        }
    }
}

fn write_outputs(out_dir: &Path, artifacts: &RunArtifacts) -> Result<()> {
    let mut raw = File::create(out_dir.join("raw_samples.jsonl"))?;
    for sample in &artifacts.samples {
        serde_json::to_writer(&mut raw, sample)?;
        raw.write_all(b"\n")?;
    }

    fs::write(
        out_dir.join("fluxion-info-before.json"),
        serde_json::to_vec_pretty(&artifacts.info_before)?,
    )?;
    fs::write(
        out_dir.join("fluxion-info-after.json"),
        serde_json::to_vec_pretty(&artifacts.info_after)?,
    )?;

    let summary = summarize(artifacts);
    fs::write(
        out_dir.join("summary.json"),
        serde_json::to_vec_pretty(&summary)?,
    )?;
    fs::write(out_dir.join("summary.md"), summary_markdown(&summary))?;
    Ok(())
}

const REPEAT_PACKET_KEYS: &[&str] = &[
    "poll_calls",
    "vm_tx_drain_nonempty_calls",
    "vm_tx_budget_exhausted",
    "vm_tx_max_burst",
    "vm_tx_bytes",
    "vm_rx_bytes",
    "local_switch_bytes",
    "external_rx_bytes",
    "external_tx_bytes",
    "external_tx_drain_nonempty_calls",
    "external_tx_budget_exhausted",
    "external_tx_max_burst",
    "dropped_frames",
    "wake_callbacks",
    "rx_wake_callbacks",
    "tx_space_wake_callbacks",
    "wake_callbacks_coalesced",
    "rx_wake_suppressed",
    "tx_space_wake_suppressed",
    "rx_wake_active_suppressed",
    "tx_space_wake_active_suppressed",
    "rx_wake_zero_core",
    "tx_space_wake_zero_core",
    "progress_requests",
    "progress_rx_requests",
    "progress_tx_space_requests",
    "progress_requests_coalesced",
    "flow_hashable_frames",
    "flow_unhashable_frames",
    "flow_table_recomputes",
    "lane_progress_requests",
    "lane_progress_rx_requests",
    "lane_progress_tx_space_requests",
    "fallback_progress_requests",
    "zero_core_preferred_wakes",
    "borrowed_local_frames",
    "borrowed_local_bytes",
    "rx_batch_calls",
    "rx_batch_frames",
    "rx_batch_max",
    "external_copied_frames",
    "external_copied_bytes",
    "vm_tx_coalesce_deferrals",
    "vm_tx_coalesce_deadline_flushes",
    "vm_tx_coalesce_occupancy_flushes",
    "vm_tx_coalesce_max_polls",
    "guest_poll_calls",
    "guest_poll_iterations",
    "guest_poll_progress_calls",
    "guest_poll_budget_exhausted",
    "guest_timer_immediate_deadlines",
    "guest_timer_future_deadlines",
    "guest_timer_deadline_clears",
    "guest_active_poll_calls",
    "guest_active_poll_iterations",
    "guest_active_poll_progress_calls",
    "guest_active_poll_budget_exhausted",
    "guest_active_poll_interest_cleared",
    "guest_rx_token_empty",
    "guest_rx_token_invalid_desc",
    "guest_rx_frames_consumed",
    "guest_tx_token_ring_full",
    "guest_tx_token_invalid_ring",
    "guest_tx_frames_published",
    "guest_tx_ring_high_water_guest",
    "guest_rx_ring_high_water_guest",
    "guest_try_send_calls",
    "guest_try_send_bytes",
    "guest_try_send_would_block",
    "guest_send_waits",
    "guest_try_recv_calls",
    "guest_try_recv_bytes",
    "guest_try_recv_would_block",
    "guest_recv_waits",
    "guest_softirq_needed_checks",
    "guest_softirq_runs",
    "guest_softirq_poll_iterations",
    "guest_softirq_progress_calls",
    "guest_softirq_budget_exhausted",
    "guest_softirq_owner_contention",
    "guest_softirq_progress_rx",
    "guest_softirq_progress_tx_space",
    "guest_softirq_progress_timer",
    "guest_readiness_wake_signals",
    "guest_softirq_lane_progress_observations",
    "guest_softirq_not_targeted_skips",
    "guest_readiness_wake_one_signals",
    "guest_readiness_wake_all_signals",
    "guest_rx_dispatch_calls",
    "guest_rx_dispatch_frames",
    "guest_rx_dispatch_drops",
    "guest_rx_dispatch_contention",
    "guest_rx_dispatch_arp_fanout",
];

const REPEAT_RUNTIME_PROGRESS_KEYS: &[&str] = &[
    "publications",
    "packet_rx_publications",
    "packet_tx_space_publications",
    "packet_timer_publications",
    "invalid_snapshots",
    "lane_publications",
    "global_fallback_publications",
    "packet_rx_lane_publications",
    "packet_tx_space_lane_publications",
    "packet_timer_lane_publications",
];

const REPEAT_DPDK_KEYS: &[&str] = &[
    "rx_frames",
    "rx_bytes",
    "rx_bursts",
    "rx_empty_bursts",
    "rx_full_bursts",
    "rx_max_burst",
    "eth_rx_packets",
    "eth_rx_bytes",
    "eth_rx_missed",
    "eth_rx_errors",
    "eth_rx_nombuf",
    "tx_attempted_frames",
    "tx_attempted_bytes",
    "tx_frames",
    "tx_bytes",
    "eth_tx_packets",
    "eth_tx_bytes",
    "eth_tx_errors",
    "tx_bursts",
    "tx_partial_bursts",
    "tx_full_bursts",
    "tx_unsent_frames",
    "tx_max_burst",
];

fn u64_distribution(values: &mut [u64]) -> Value {
    let stats = percentile_stats(values);
    json!({
        "min": stats.min,
        "p50": stats.p50,
        "p90": stats.p90,
        "p99": stats.p99,
        "max": stats.max,
    })
}

fn f64_distribution(values: &mut [f64]) -> Value {
    if values.is_empty() {
        return json!({
            "min": 0.0,
            "p50": 0.0,
            "p90": 0.0,
            "p99": 0.0,
            "max": 0.0,
        });
    }
    values.sort_by(|a, b| a.total_cmp(b));
    let idx = |pct: u64| -> usize {
        let len = values.len();
        (((len - 1) as u128 * pct as u128) / 100) as usize
    };
    json!({
        "min": values[0],
        "p50": values[idx(50)],
        "p90": values[idx(90)],
        "p99": values[idx(99)],
        "max": values[values.len() - 1],
    })
}

fn summarize_repeats(runs: &[Value]) -> Value {
    let mut rtt_groups: BTreeMap<(String, String, u64, String), Vec<u64>> = BTreeMap::new();
    let mut throughput_groups: BTreeMap<(String, String, String), Vec<f64>> = BTreeMap::new();
    let mut host_io_groups: BTreeMap<(String, String, String), Vec<f64>> = BTreeMap::new();
    let mut zero_groups: BTreeMap<(String, String), Vec<u64>> = BTreeMap::new();
    let mut packet_groups: BTreeMap<(String, String), Vec<u64>> = BTreeMap::new();
    let mut phase_packet_groups: BTreeMap<(String, String, String, String), Vec<u64>> =
        BTreeMap::new();
    let mut phase_runtime_progress_groups: BTreeMap<(String, String, String, String), Vec<u64>> =
        BTreeMap::new();
    let mut phase_dpdk_groups: BTreeMap<(String, String, String, String), Vec<u64>> =
        BTreeMap::new();

    for run in runs {
        let summary = &run["summary"];
        if let Some(rows) = summary.get("rtt").and_then(Value::as_array) {
            for row in rows {
                let mode = row["mode"].as_str().unwrap_or("").to_string();
                let flow = row["flow"].as_str().unwrap_or("").to_string();
                let payload_len = row["payload_len"].as_u64().unwrap_or(0);
                for metric in ["p50_ns", "p90_ns", "p99_ns", "max_ns"] {
                    if let Some(value) = row[metric].as_u64() {
                        rtt_groups
                            .entry((mode.clone(), flow.clone(), payload_len, metric.to_string()))
                            .or_default()
                            .push(value);
                    }
                }
            }
        }
        if let Some(rows) = summary.get("throughput").and_then(Value::as_array) {
            for row in rows {
                let mode = row["mode"].as_str().unwrap_or("").to_string();
                let flow = row["flow"].as_str().unwrap_or("").to_string();
                let direction = row["direction"].as_str().unwrap_or("").to_string();
                if let Some(value) = row["mibps"].as_f64() {
                    throughput_groups
                        .entry((mode, flow, direction))
                        .or_default()
                        .push(value);
                }
            }
        }
        if let Some(rows) = summary.get("host_io").and_then(Value::as_array) {
            for row in rows {
                let mode = row["mode"].as_str().unwrap_or("").to_string();
                let flow = row["flow"].as_str().unwrap_or("").to_string();
                let direction = row["direction"].as_str().unwrap_or("").to_string();
                if let Some(value) = row["mibps"].as_f64() {
                    host_io_groups
                        .entry((mode, flow, direction))
                        .or_default()
                        .push(value);
                }
            }
        }
        if let Some(rows) = summary.get("zero_core").and_then(Value::as_array) {
            for row in rows {
                let mode = row["mode"].as_str().unwrap_or("").to_string();
                let flow = row["flow"].as_str().unwrap_or("").to_string();
                if let Some(value) = row["zero_core_wake_to_read_upper_bound_ns"].as_u64() {
                    zero_groups.entry((mode, flow)).or_default().push(value);
                }
            }
        }
        if let Some(modes) = summary.get("packet_deltas").and_then(Value::as_object) {
            for (mode, delta) in modes {
                for key in REPEAT_PACKET_KEYS {
                    if let Some(value) = delta.get(*key).and_then(Value::as_u64) {
                        packet_groups
                            .entry((mode.clone(), (*key).to_string()))
                            .or_default()
                            .push(value);
                    }
                }
            }
        }
        if let Some(rows) = summary.get("phase_deltas").and_then(Value::as_array) {
            for row in rows {
                let mode = row["mode"].as_str().unwrap_or("").to_string();
                let flow = row["flow"].as_str().unwrap_or("").to_string();
                let phase = row["phase"].as_str().unwrap_or("").to_string();
                let packet = &row["delta"]["packet_service"];
                for key in REPEAT_PACKET_KEYS {
                    if let Some(value) = packet.get(*key).and_then(Value::as_u64) {
                        phase_packet_groups
                            .entry((
                                mode.clone(),
                                flow.clone(),
                                phase.clone(),
                                (*key).to_string(),
                            ))
                            .or_default()
                            .push(value);
                    }
                }
                let runtime_progress = &row["delta"]["runtime_progress"];
                for key in REPEAT_RUNTIME_PROGRESS_KEYS {
                    if let Some(value) = runtime_progress.get(*key).and_then(Value::as_u64) {
                        phase_runtime_progress_groups
                            .entry((
                                mode.clone(),
                                flow.clone(),
                                phase.clone(),
                                (*key).to_string(),
                            ))
                            .or_default()
                            .push(value);
                    }
                }
                let dpdk = &row["delta"]["dpdk"];
                for key in REPEAT_DPDK_KEYS {
                    if let Some(value) = dpdk.get(*key).and_then(Value::as_u64) {
                        phase_dpdk_groups
                            .entry((
                                mode.clone(),
                                flow.clone(),
                                phase.clone(),
                                (*key).to_string(),
                            ))
                            .or_default()
                            .push(value);
                    }
                }
            }
        }
    }

    let rtt = rtt_groups
        .into_iter()
        .map(|((mode, flow, payload_len, metric), mut values)| {
            json!({
                "mode": mode,
                "flow": flow,
                "payload_len": payload_len,
                "metric": metric,
                "runs": values.len(),
                "stats": u64_distribution(&mut values),
            })
        })
        .collect::<Vec<_>>();
    let throughput = throughput_groups
        .into_iter()
        .map(|((mode, flow, direction), mut values)| {
            json!({
                "mode": mode,
                "flow": flow,
                "direction": direction,
                "runs": values.len(),
                "stats_mibps": f64_distribution(&mut values),
            })
        })
        .collect::<Vec<_>>();
    let host_io = host_io_groups
        .into_iter()
        .map(|((mode, flow, direction), mut values)| {
            json!({
                "mode": mode,
                "flow": flow,
                "direction": direction,
                "runs": values.len(),
                "stats_mibps": f64_distribution(&mut values),
            })
        })
        .collect::<Vec<_>>();
    let zero_core = zero_groups
        .into_iter()
        .map(|((mode, flow), mut values)| {
            json!({
                "mode": mode,
                "flow": flow,
                "runs": values.len(),
                "stats_ns": u64_distribution(&mut values),
            })
        })
        .collect::<Vec<_>>();
    let packet_deltas = packet_groups
        .into_iter()
        .map(|((mode, key), mut values)| {
            json!({
                "mode": mode,
                "key": key,
                "runs": values.len(),
                "stats": u64_distribution(&mut values),
            })
        })
        .collect::<Vec<_>>();
    let mut phase_deltas = phase_packet_groups
        .into_iter()
        .map(|((mode, flow, phase, key), mut values)| {
            json!({
                "mode": mode,
                "flow": flow,
                "phase": phase,
                "section": "packet_service",
                "key": key,
                "runs": values.len(),
                "stats": u64_distribution(&mut values),
            })
        })
        .collect::<Vec<_>>();
    phase_deltas.extend(phase_dpdk_groups.into_iter().map(
        |((mode, flow, phase, key), mut values)| {
            json!({
                "mode": mode,
                "flow": flow,
                "phase": phase,
                "section": "dpdk",
                "key": key,
                "runs": values.len(),
                "stats": u64_distribution(&mut values),
            })
        },
    ));
    phase_deltas.extend(phase_runtime_progress_groups.into_iter().map(
        |((mode, flow, phase, key), mut values)| {
            json!({
                "mode": mode,
                "flow": flow,
                "phase": phase,
                "section": "runtime_progress",
                "key": key,
                "runs": values.len(),
                "stats": u64_distribution(&mut values),
            })
        },
    ));

    let mut summary = json!({
        "run_count": runs.len(),
        "runs": runs,
        "rtt": rtt,
        "throughput": throughput,
        "host_io": host_io,
        "zero_core": zero_core,
        "packet_deltas": packet_deltas,
        "phase_deltas": phase_deltas,
        "dpdk_backends": repeat_dpdk_backend_snapshots(runs),
    });
    let verdict = repeat_bottleneck_verdict(&summary);
    summary["bottleneck_verdict"] = verdict;
    summary
}

fn repeat_summary_markdown(summary: &Value) -> String {
    let mut out = String::from("# Packet Net Repeated Benchmark Summary\n\n");
    out.push_str(&format!(
        "- runs: {}\n",
        summary
            .get("run_count")
            .and_then(Value::as_u64)
            .unwrap_or(0)
    ));
    out.push_str("\n## Bottleneck Verdict\n\n");
    append_bottleneck_markdown(&mut out, &summary["bottleneck_verdict"]);
    out.push_str("\n## DPDK Backends\n\n");
    if let Some(backends) = summary.get("dpdk_backends").and_then(Value::as_array) {
        for backend in backends {
            out.push_str(&format!(
                "- {} backend={} driver={} pci={} mtu={} max_mtu={} rxq={} txq={} rx_desc={} tx_desc={}\n",
                backend["mode"].as_str().unwrap_or(""),
                backend["backend"].as_str().unwrap_or(""),
                backend["driver_name"].as_str().unwrap_or(""),
                backend
                    .get("pci_addr")
                    .and_then(Value::as_str)
                    .unwrap_or("none"),
                backend["mtu"].as_u64().unwrap_or(0),
                backend["max_mtu"].as_u64().unwrap_or(0),
                backend["rx_queues"].as_u64().unwrap_or(0),
                backend["tx_queues"].as_u64().unwrap_or(0),
                backend["rx_desc"].as_u64().unwrap_or(0),
                backend["tx_desc"].as_u64().unwrap_or(0),
            ));
        }
    }
    out.push_str("\n## Throughput\n\n");
    if let Some(rows) = summary.get("throughput").and_then(Value::as_array) {
        for row in rows {
            let stats = &row["stats_mibps"];
            out.push_str(&format!(
                "- {} {} {}: min={:.2} p50={:.2} p90={:.2} max={:.2} MiB/s runs={}\n",
                row["mode"].as_str().unwrap_or(""),
                row["flow"].as_str().unwrap_or(""),
                row["direction"].as_str().unwrap_or(""),
                stats["min"].as_f64().unwrap_or(0.0),
                stats["p50"].as_f64().unwrap_or(0.0),
                stats["p90"].as_f64().unwrap_or(0.0),
                stats["max"].as_f64().unwrap_or(0.0),
                row["runs"].as_u64().unwrap_or(0),
            ));
        }
    }
    out.push_str("\n## Host I/O\n\n");
    if let Some(rows) = summary.get("host_io").and_then(Value::as_array) {
        for row in rows {
            let stats = &row["stats_mibps"];
            out.push_str(&format!(
                "- {} {} {}: min={:.2} p50={:.2} p90={:.2} max={:.2} MiB/s runs={}\n",
                row["mode"].as_str().unwrap_or(""),
                row["flow"].as_str().unwrap_or(""),
                row["direction"].as_str().unwrap_or(""),
                stats["min"].as_f64().unwrap_or(0.0),
                stats["p50"].as_f64().unwrap_or(0.0),
                stats["p90"].as_f64().unwrap_or(0.0),
                stats["max"].as_f64().unwrap_or(0.0),
                row["runs"].as_u64().unwrap_or(0),
            ));
        }
    }
    out.push_str("\n## Zero Core\n\n");
    if let Some(rows) = summary.get("zero_core").and_then(Value::as_array) {
        for row in rows {
            let stats = &row["stats_ns"];
            out.push_str(&format!(
                "- {} {}: p50={}ns p90={}ns max={}ns runs={}\n",
                row["mode"].as_str().unwrap_or(""),
                row["flow"].as_str().unwrap_or(""),
                stats["p50"].as_u64().unwrap_or(0),
                stats["p90"].as_u64().unwrap_or(0),
                stats["max"].as_u64().unwrap_or(0),
                row["runs"].as_u64().unwrap_or(0),
            ));
        }
    }
    out.push_str("\n## Packet Whole-Run Deltas\n\n");
    if let Some(rows) = summary.get("packet_deltas").and_then(Value::as_array) {
        for row in rows {
            let key = row["key"].as_str().unwrap_or("");
            if !matches!(
                key,
                "wake_callbacks"
                    | "rx_wake_callbacks"
                    | "tx_space_wake_callbacks"
                    | "wake_callbacks_coalesced"
                    | "rx_wake_active_suppressed"
                    | "tx_space_wake_active_suppressed"
                    | "rx_wake_zero_core"
                    | "tx_space_wake_zero_core"
                    | "local_switch_bytes"
                    | "borrowed_local_frames"
                    | "borrowed_local_bytes"
                    | "rx_batch_calls"
                    | "rx_batch_frames"
                    | "rx_batch_max"
                    | "external_copied_frames"
                    | "vm_tx_coalesce_deferrals"
                    | "vm_tx_coalesce_deadline_flushes"
                    | "vm_tx_coalesce_occupancy_flushes"
                    | "vm_tx_coalesce_max_polls"
                    | "external_tx_bytes"
                    | "external_rx_bytes"
                    | "dropped_frames"
                    | "vm_tx_budget_exhausted"
                    | "external_tx_budget_exhausted"
                    | "guest_poll_calls"
                    | "guest_poll_iterations"
                    | "guest_poll_progress_calls"
                    | "guest_poll_budget_exhausted"
                    | "guest_active_poll_calls"
                    | "guest_active_poll_iterations"
                    | "guest_active_poll_budget_exhausted"
                    | "guest_rx_frames_consumed"
                    | "guest_tx_frames_published"
                    | "guest_tx_token_ring_full"
                    | "guest_try_send_calls"
                    | "guest_try_send_bytes"
                    | "guest_try_send_would_block"
                    | "guest_send_waits"
                    | "guest_try_recv_calls"
                    | "guest_try_recv_bytes"
                    | "guest_try_recv_would_block"
                    | "guest_recv_waits"
                    | "guest_softirq_runs"
                    | "guest_softirq_poll_iterations"
                    | "guest_softirq_budget_exhausted"
                    | "guest_softirq_owner_contention"
                    | "guest_softirq_progress_rx"
                    | "guest_softirq_progress_tx_space"
                    | "guest_softirq_progress_timer"
                    | "guest_softirq_lane_progress_observations"
                    | "guest_softirq_not_targeted_skips"
                    | "guest_readiness_wake_one_signals"
                    | "guest_readiness_wake_all_signals"
                    | "guest_rx_dispatch_calls"
                    | "guest_rx_dispatch_frames"
                    | "guest_rx_dispatch_drops"
                    | "guest_rx_dispatch_contention"
                    | "guest_rx_dispatch_arp_fanout"
            ) {
                continue;
            }
            let stats = &row["stats"];
            out.push_str(&format!(
                "- {} {}: min={} p50={} p90={} max={}\n",
                row["mode"].as_str().unwrap_or(""),
                key,
                stats["min"].as_u64().unwrap_or(0),
                stats["p50"].as_u64().unwrap_or(0),
                stats["p90"].as_u64().unwrap_or(0),
                stats["max"].as_u64().unwrap_or(0),
            ));
        }
    }
    out.push_str("\n## Phase Diagnostics\n\n");
    if let Some(rows) = summary.get("phase_deltas").and_then(Value::as_array) {
        for row in rows {
            let section = row["section"].as_str().unwrap_or("");
            let key = row["key"].as_str().unwrap_or("");
            let interesting = match section {
                "packet_service" => matches!(
                    key,
                    "wake_callbacks"
                        | "rx_wake_callbacks"
                        | "tx_space_wake_callbacks"
                        | "wake_callbacks_coalesced"
                        | "progress_requests"
                        | "progress_rx_requests"
                        | "progress_tx_space_requests"
                        | "progress_requests_coalesced"
                        | "flow_hashable_frames"
                        | "flow_unhashable_frames"
                        | "flow_table_recomputes"
                        | "lane_progress_requests"
                        | "lane_progress_rx_requests"
                        | "lane_progress_tx_space_requests"
                        | "fallback_progress_requests"
                        | "zero_core_preferred_wakes"
                        | "local_switch_bytes"
                        | "borrowed_local_frames"
                        | "borrowed_local_bytes"
                        | "rx_batch_calls"
                        | "rx_batch_frames"
                        | "rx_batch_max"
                        | "external_copied_frames"
                        | "vm_tx_coalesce_deferrals"
                        | "vm_tx_coalesce_deadline_flushes"
                        | "vm_tx_coalesce_occupancy_flushes"
                        | "vm_tx_coalesce_max_polls"
                        | "external_tx_bytes"
                        | "external_rx_bytes"
                        | "dropped_frames"
                        | "external_tx_budget_exhausted"
                        | "guest_poll_calls"
                        | "guest_poll_iterations"
                        | "guest_poll_progress_calls"
                        | "guest_poll_budget_exhausted"
                        | "guest_active_poll_calls"
                        | "guest_active_poll_iterations"
                        | "guest_active_poll_budget_exhausted"
                        | "guest_rx_frames_consumed"
                        | "guest_tx_frames_published"
                        | "guest_tx_token_ring_full"
                        | "guest_try_send_calls"
                        | "guest_try_send_bytes"
                        | "guest_try_send_would_block"
                        | "guest_send_waits"
                        | "guest_try_recv_calls"
                        | "guest_try_recv_bytes"
                        | "guest_try_recv_would_block"
                        | "guest_recv_waits"
                        | "guest_softirq_runs"
                        | "guest_softirq_poll_iterations"
                        | "guest_softirq_budget_exhausted"
                        | "guest_softirq_owner_contention"
                        | "guest_softirq_progress_rx"
                        | "guest_softirq_progress_tx_space"
                        | "guest_softirq_progress_timer"
                        | "guest_softirq_lane_progress_observations"
                        | "guest_softirq_not_targeted_skips"
                        | "guest_readiness_wake_one_signals"
                        | "guest_readiness_wake_all_signals"
                        | "guest_rx_dispatch_calls"
                        | "guest_rx_dispatch_frames"
                        | "guest_rx_dispatch_drops"
                        | "guest_rx_dispatch_contention"
                        | "guest_rx_dispatch_arp_fanout"
                ),
                "runtime_progress" => matches!(
                    key,
                    "publications"
                        | "packet_rx_publications"
                        | "packet_tx_space_publications"
                        | "packet_timer_publications"
                        | "invalid_snapshots"
                        | "lane_publications"
                        | "global_fallback_publications"
                        | "packet_rx_lane_publications"
                        | "packet_tx_space_lane_publications"
                        | "packet_timer_lane_publications"
                ),
                "dpdk" => matches!(
                    key,
                    "rx_frames"
                        | "tx_frames"
                        | "tx_partial_bursts"
                        | "tx_unsent_frames"
                        | "eth_rx_missed"
                        | "eth_rx_errors"
                        | "eth_rx_nombuf"
                        | "eth_tx_errors"
                        | "rx_empty_bursts"
                        | "rx_max_burst"
                        | "tx_max_burst"
                ),
                _ => false,
            };
            if !interesting {
                continue;
            }
            let stats = &row["stats"];
            out.push_str(&format!(
                "- {} {} {} {}.{}: p50={} p90={} max={}\n",
                row["mode"].as_str().unwrap_or(""),
                row["flow"].as_str().unwrap_or(""),
                row["phase"].as_str().unwrap_or(""),
                section,
                key,
                stats["p50"].as_u64().unwrap_or(0),
                stats["p90"].as_u64().unwrap_or(0),
                stats["max"].as_u64().unwrap_or(0),
            ));
        }
    }
    out
}

const SYNTHETIC_THROUGHPUT_WARN_MIBPS: f64 = 150.0;

fn bottleneck_verdict(summary: &Value) -> Value {
    let packet_drops = single_packet_counter(summary, "dropped_frames")
        .saturating_add(single_packet_counter(summary, "external_rx_dropped_frames"));
    let guest_tx_ring_full = single_packet_counter(summary, "guest_tx_token_ring_full");
    let dpdk_partial_tx = single_phase_counter(summary, "dpdk", "tx_partial_bursts");
    let dpdk_unsent_tx = single_phase_counter(summary, "dpdk", "tx_unsent_frames");
    let dpdk_full_tx = single_phase_counter(summary, "dpdk", "tx_full_bursts");
    let dpdk_hw_errors = single_phase_counter(summary, "dpdk", "eth_rx_missed")
        .saturating_add(single_phase_counter(summary, "dpdk", "eth_rx_errors"))
        .saturating_add(single_phase_counter(summary, "dpdk", "eth_rx_nombuf"))
        .saturating_add(single_phase_counter(summary, "dpdk", "eth_tx_errors"));
    let guest_budget_exhausted = single_packet_counter(summary, "guest_poll_budget_exhausted")
        .saturating_add(single_packet_counter(
            summary,
            "guest_active_poll_budget_exhausted",
        ))
        .saturating_add(single_packet_counter(
            summary,
            "guest_softirq_budget_exhausted",
        ));
    let guest_waits = single_packet_counter(summary, "guest_recv_waits")
        .saturating_add(single_packet_counter(summary, "guest_send_waits"));
    let packet_mibps_for_classification = min_single_throughput(summary, true);
    let host_io_mibps_for_classification = min_single_host_io(summary);

    build_bottleneck_verdict(BottleneckInputs {
        packet_counters_present: packet_counters_present(summary),
        packet_drops,
        guest_tx_ring_full,
        dpdk_partial_tx,
        dpdk_unsent_tx,
        dpdk_full_tx,
        dpdk_hw_errors,
        guest_budget_exhausted,
        guest_waits,
        packet_mibps_for_classification,
        host_io_mibps_for_classification,
    })
}

fn repeat_bottleneck_verdict(summary: &Value) -> Value {
    let packet_drops = repeat_packet_counter(summary, "dropped_frames")
        .saturating_add(repeat_packet_counter(summary, "external_rx_dropped_frames"));
    let guest_tx_ring_full = repeat_packet_counter(summary, "guest_tx_token_ring_full");
    let dpdk_partial_tx = repeat_phase_counter(summary, "dpdk", "tx_partial_bursts");
    let dpdk_unsent_tx = repeat_phase_counter(summary, "dpdk", "tx_unsent_frames");
    let dpdk_full_tx = repeat_phase_counter(summary, "dpdk", "tx_full_bursts");
    let dpdk_hw_errors = repeat_phase_counter(summary, "dpdk", "eth_rx_missed")
        .saturating_add(repeat_phase_counter(summary, "dpdk", "eth_rx_errors"))
        .saturating_add(repeat_phase_counter(summary, "dpdk", "eth_rx_nombuf"))
        .saturating_add(repeat_phase_counter(summary, "dpdk", "eth_tx_errors"));
    let guest_budget_exhausted = repeat_packet_counter(summary, "guest_poll_budget_exhausted")
        .saturating_add(repeat_packet_counter(
            summary,
            "guest_active_poll_budget_exhausted",
        ))
        .saturating_add(repeat_packet_counter(
            summary,
            "guest_softirq_budget_exhausted",
        ));
    let guest_waits = repeat_packet_counter(summary, "guest_recv_waits")
        .saturating_add(repeat_packet_counter(summary, "guest_send_waits"));
    let packet_mibps_for_classification = min_repeat_throughput_p50(summary, true);
    let host_io_mibps_for_classification = min_repeat_host_io_p50(summary);

    build_bottleneck_verdict(BottleneckInputs {
        packet_counters_present: repeat_packet_counters_present(summary),
        packet_drops,
        guest_tx_ring_full,
        dpdk_partial_tx,
        dpdk_unsent_tx,
        dpdk_full_tx,
        dpdk_hw_errors,
        guest_budget_exhausted,
        guest_waits,
        packet_mibps_for_classification,
        host_io_mibps_for_classification,
    })
}

struct BottleneckInputs {
    packet_counters_present: bool,
    packet_drops: u64,
    guest_tx_ring_full: u64,
    dpdk_partial_tx: u64,
    dpdk_unsent_tx: u64,
    dpdk_full_tx: u64,
    dpdk_hw_errors: u64,
    guest_budget_exhausted: u64,
    guest_waits: u64,
    packet_mibps_for_classification: Option<f64>,
    host_io_mibps_for_classification: Option<f64>,
}

fn build_bottleneck_verdict(inputs: BottleneckInputs) -> Value {
    let mut reasons = Vec::new();
    let classification = if !inputs.packet_counters_present {
        reasons.push("no packet-mode counters were present in this run".to_string());
        "clean"
    } else if inputs.packet_drops > 0
        || inputs.guest_tx_ring_full > 0
        || inputs.dpdk_partial_tx > 0
        || inputs.dpdk_unsent_tx > 0
        || inputs.dpdk_hw_errors > 0
    {
        if inputs.packet_drops > 0 {
            reasons.push(format!("packet drops observed: {}", inputs.packet_drops));
        }
        if inputs.guest_tx_ring_full > 0 {
            reasons.push(format!(
                "guest TX ring full events observed: {}",
                inputs.guest_tx_ring_full
            ));
        }
        if inputs.dpdk_partial_tx > 0 || inputs.dpdk_unsent_tx > 0 {
            reasons.push(format!(
                "DPDK TX pressure observed: partial_bursts={} unsent_frames={}",
                inputs.dpdk_partial_tx, inputs.dpdk_unsent_tx
            ));
        }
        if inputs.dpdk_hw_errors > 0 {
            reasons.push(format!(
                "DPDK ethdev hardware drops/errors observed: {}",
                inputs.dpdk_hw_errors
            ));
        }
        "network-limited"
    } else if inputs
        .host_io_mibps_for_classification
        .is_some_and(|mibps| mibps < SYNTHETIC_THROUGHPUT_WARN_MIBPS)
        && inputs.guest_budget_exhausted == 0
    {
        reasons.push(format!(
            "host-side peer I/O below synthetic warning floor: {:.2} MiB/s",
            inputs.host_io_mibps_for_classification.unwrap_or(0.0)
        ));
        "host-limited"
    } else if inputs
        .packet_mibps_for_classification
        .is_some_and(|mibps| mibps < SYNTHETIC_THROUGHPUT_WARN_MIBPS)
        && (inputs.guest_budget_exhausted > 0 || inputs.guest_waits > 0)
    {
        reasons.push(format!(
            "packet throughput below synthetic warning floor: {:.2} MiB/s",
            inputs.packet_mibps_for_classification.unwrap_or(0.0)
        ));
        reasons.push(format!(
            "guest runtime wait/progress counters: budget_exhausted={} waits={}",
            inputs.guest_budget_exhausted, inputs.guest_waits
        ));
        "guest-runtime-limited"
    } else {
        reasons.push("packet guardrails were clean".to_string());
        "clean"
    };

    json!({
        "classification": classification,
        "clean": classification == "clean",
        "stop_signal": if classification == "clean" {
            "synthetic guardrails clean; use workload gate to decide whether to stop"
        } else {
            "run the bounded tuning matrix before making another architecture change"
        },
        "synthetic_throughput_warning_mibps": SYNTHETIC_THROUGHPUT_WARN_MIBPS,
        "guardrails": {
            "zero_packet_drops": inputs.packet_drops == 0,
            "zero_guest_tx_ring_full": inputs.guest_tx_ring_full == 0,
            "zero_dpdk_partial_or_unsent_tx": inputs.dpdk_partial_tx == 0
                && inputs.dpdk_unsent_tx == 0,
            "zero_dpdk_eth_errors": inputs.dpdk_hw_errors == 0,
        },
        "evidence": {
            "packet_drops": inputs.packet_drops,
            "guest_tx_ring_full": inputs.guest_tx_ring_full,
            "dpdk_tx_partial_bursts": inputs.dpdk_partial_tx,
            "dpdk_tx_unsent_frames": inputs.dpdk_unsent_tx,
            "dpdk_tx_full_bursts": inputs.dpdk_full_tx,
            "dpdk_eth_errors": inputs.dpdk_hw_errors,
            "guest_budget_exhausted": inputs.guest_budget_exhausted,
            "guest_waits": inputs.guest_waits,
            "packet_mibps_for_classification": inputs.packet_mibps_for_classification,
            "host_io_mibps_for_classification": inputs.host_io_mibps_for_classification,
        },
        "reasons": reasons,
    })
}

fn packet_counters_present(summary: &Value) -> bool {
    summary
        .get("packet_deltas")
        .and_then(Value::as_object)
        .is_some_and(|modes| !modes.is_empty())
        || summary
            .get("phase_deltas")
            .and_then(Value::as_array)
            .is_some_and(|rows| !rows.is_empty())
}

fn repeat_packet_counters_present(summary: &Value) -> bool {
    summary
        .get("packet_deltas")
        .and_then(Value::as_array)
        .is_some_and(|rows| !rows.is_empty())
        || summary
            .get("phase_deltas")
            .and_then(Value::as_array)
            .is_some_and(|rows| !rows.is_empty())
}

fn single_packet_counter(summary: &Value, key: &str) -> u64 {
    let whole_run = summary
        .get("packet_deltas")
        .and_then(Value::as_object)
        .map(|modes| {
            modes
                .values()
                .filter_map(|delta| delta.get(key).and_then(Value::as_u64))
                .fold(0u64, u64::saturating_add)
        })
        .unwrap_or(0);
    whole_run.saturating_add(single_phase_counter(summary, "packet_service", key))
}

fn single_phase_counter(summary: &Value, section: &str, key: &str) -> u64 {
    summary
        .get("phase_deltas")
        .and_then(Value::as_array)
        .map(|rows| {
            rows.iter()
                .filter_map(|row| row["delta"][section][key].as_u64())
                .fold(0u64, u64::saturating_add)
        })
        .unwrap_or(0)
}

fn repeat_packet_counter(summary: &Value, key: &str) -> u64 {
    let whole_run = summary
        .get("packet_deltas")
        .and_then(Value::as_array)
        .map(|rows| {
            rows.iter()
                .filter(|row| row["key"].as_str() == Some(key))
                .filter_map(|row| row["stats"]["max"].as_u64())
                .fold(0u64, u64::saturating_add)
        })
        .unwrap_or(0);
    whole_run.saturating_add(repeat_phase_counter(summary, "packet_service", key))
}

fn repeat_phase_counter(summary: &Value, section: &str, key: &str) -> u64 {
    summary
        .get("phase_deltas")
        .and_then(Value::as_array)
        .map(|rows| {
            rows.iter()
                .filter(|row| {
                    row["section"].as_str() == Some(section) && row["key"].as_str() == Some(key)
                })
                .filter_map(|row| row["stats"]["max"].as_u64())
                .fold(0u64, u64::saturating_add)
        })
        .unwrap_or(0)
}

fn min_single_throughput(summary: &Value, packet_only: bool) -> Option<f64> {
    summary
        .get("throughput")
        .and_then(Value::as_array)
        .into_iter()
        .flatten()
        .filter(|row| {
            !packet_only
                || row["mode"]
                    .as_str()
                    .is_some_and(|mode| mode.starts_with("packet-"))
        })
        .filter_map(|row| row["mibps"].as_f64())
        .min_by(|a, b| a.total_cmp(b))
}

fn min_repeat_throughput_p50(summary: &Value, packet_only: bool) -> Option<f64> {
    summary
        .get("throughput")
        .and_then(Value::as_array)
        .into_iter()
        .flatten()
        .filter(|row| {
            !packet_only
                || row["mode"]
                    .as_str()
                    .is_some_and(|mode| mode.starts_with("packet-"))
        })
        .filter_map(|row| row["stats_mibps"]["p50"].as_f64())
        .min_by(|a, b| a.total_cmp(b))
}

fn min_single_host_io(summary: &Value) -> Option<f64> {
    summary
        .get("host_io")
        .and_then(Value::as_array)
        .into_iter()
        .flatten()
        .filter_map(|row| row["mibps"].as_f64())
        .min_by(|a, b| a.total_cmp(b))
}

fn min_repeat_host_io_p50(summary: &Value) -> Option<f64> {
    summary
        .get("host_io")
        .and_then(Value::as_array)
        .into_iter()
        .flatten()
        .filter_map(|row| row["stats_mibps"]["p50"].as_f64())
        .min_by(|a, b| a.total_cmp(b))
}

fn append_bottleneck_markdown(out: &mut String, verdict: &Value) {
    out.push_str(&format!(
        "- classification: {}\n",
        verdict["classification"].as_str().unwrap_or("unknown")
    ));
    out.push_str(&format!(
        "- stop_signal: {}\n",
        verdict["stop_signal"].as_str().unwrap_or("")
    ));
    let guardrails = &verdict["guardrails"];
    out.push_str(&format!(
        "- guardrails: packet_drops={} guest_tx_ring_full={} dpdk_tx={} dpdk_eth={}\n",
        guardrails["zero_packet_drops"].as_bool().unwrap_or(false),
        guardrails["zero_guest_tx_ring_full"]
            .as_bool()
            .unwrap_or(false),
        guardrails["zero_dpdk_partial_or_unsent_tx"]
            .as_bool()
            .unwrap_or(false),
        guardrails["zero_dpdk_eth_errors"]
            .as_bool()
            .unwrap_or(false),
    ));
    if let Some(reasons) = verdict["reasons"].as_array() {
        for reason in reasons {
            out.push_str(&format!("- reason: {}\n", reason.as_str().unwrap_or("")));
        }
    }
}

fn summarize(artifacts: &RunArtifacts) -> Value {
    let mut rtt_groups: BTreeMap<(String, String, usize), Vec<u64>> = BTreeMap::new();
    let mut throughput = Vec::new();
    let mut host_io = Vec::new();
    let mut zero_core = Vec::new();
    for sample in &artifacts.samples {
        match sample.kind.as_str() {
            "rtt_sample" => {
                if let Some(payload_len) = sample.payload_len {
                    rtt_groups
                        .entry((sample.mode.clone(), sample.flow.clone(), payload_len))
                        .or_default()
                        .push(sample.duration_ns);
                }
            }
            "throughput_sample" => {
                let mibps = sample.bytes.map(|bytes| {
                    if sample.duration_ns == 0 {
                        0.0
                    } else {
                        (bytes as f64 / (1024.0 * 1024.0)) / (sample.duration_ns as f64 / 1e9)
                    }
                });
                throughput.push(json!({
                    "mode": sample.mode,
                    "flow": sample.flow,
                    "direction": sample.direction,
                    "bytes": sample.bytes,
                    "duration_ns": sample.duration_ns,
                    "mibps": mibps,
                }));
            }
            "zero_core_sample" => zero_core.push(json!({
                "mode": sample.mode,
                "flow": sample.flow,
                "zero_core_wake_to_read_upper_bound_ns": sample.duration_ns,
            })),
            "host_io_sample" => {
                let mibps = sample.bytes.map(|bytes| {
                    if sample.duration_ns == 0 {
                        0.0
                    } else {
                        (bytes as f64 / (1024.0 * 1024.0)) / (sample.duration_ns as f64 / 1e9)
                    }
                });
                host_io.push(json!({
                    "mode": sample.mode,
                    "flow": sample.flow,
                    "direction": sample.direction,
                    "bytes": sample.bytes,
                    "duration_ns": sample.duration_ns,
                    "mibps": mibps,
                }));
            }
            _ => {}
        }
    }

    let rtt: Vec<Value> = rtt_groups
        .into_iter()
        .map(|((mode, flow, payload_len), mut samples)| {
            let stats = percentile_stats(&mut samples);
            json!({
                "mode": mode,
                "flow": flow,
                "payload_len": payload_len,
                "samples": samples.len(),
                "min_ns": stats.min,
                "p50_ns": stats.p50,
                "p90_ns": stats.p90,
                "p99_ns": stats.p99,
                "max_ns": stats.max,
            })
        })
        .collect();

    let mut summary = json!({
        "sample_count": artifacts.samples.len(),
        "rtt": rtt,
        "throughput": throughput,
        "host_io": host_io,
        "zero_core": zero_core,
        "packet_deltas": artifacts.packet_deltas,
        "phase_deltas": artifacts.phase_deltas,
        "dpdk_backends": dpdk_backend_snapshots(&artifacts.info_after),
    });
    let verdict = bottleneck_verdict(&summary);
    summary["bottleneck_verdict"] = verdict;
    summary
}

fn summary_markdown(summary: &Value) -> String {
    let mut out = String::from("# Packet Net Benchmark Summary\n\n");
    out.push_str(&format!(
        "- samples: {}\n",
        summary
            .get("sample_count")
            .and_then(Value::as_u64)
            .unwrap_or(0)
    ));
    out.push_str("\n## Bottleneck Verdict\n\n");
    append_bottleneck_markdown(&mut out, &summary["bottleneck_verdict"]);
    out.push_str("\n## RTT\n\n");
    if let Some(rows) = summary.get("rtt").and_then(Value::as_array) {
        for row in rows {
            out.push_str(&format!(
                "- {} {} payload={} p50={}ns p99={}ns samples={}\n",
                row["mode"].as_str().unwrap_or(""),
                row["flow"].as_str().unwrap_or(""),
                row["payload_len"].as_u64().unwrap_or(0),
                row["p50_ns"].as_u64().unwrap_or(0),
                row["p99_ns"].as_u64().unwrap_or(0),
                row["samples"].as_u64().unwrap_or(0),
            ));
        }
    }
    out.push_str("\n## Throughput\n\n");
    if let Some(rows) = summary.get("throughput").and_then(Value::as_array) {
        for row in rows {
            out.push_str(&format!(
                "- {} {} {:?}: {:.2} MiB/s\n",
                row["mode"].as_str().unwrap_or(""),
                row["flow"].as_str().unwrap_or(""),
                row["direction"].as_str().unwrap_or(""),
                row["mibps"].as_f64().unwrap_or(0.0),
            ));
        }
    }
    out.push_str("\n## Host I/O\n\n");
    if let Some(rows) = summary.get("host_io").and_then(Value::as_array) {
        for row in rows {
            out.push_str(&format!(
                "- {} {} {:?}: {:.2} MiB/s\n",
                row["mode"].as_str().unwrap_or(""),
                row["flow"].as_str().unwrap_or(""),
                row["direction"].as_str().unwrap_or(""),
                row["mibps"].as_f64().unwrap_or(0.0),
            ));
        }
    }
    out.push_str("\n## Zero Core\n\n");
    if let Some(rows) = summary.get("zero_core").and_then(Value::as_array) {
        for row in rows {
            out.push_str(&format!(
                "- {} {} upper_bound={}ns\n",
                row["mode"].as_str().unwrap_or(""),
                row["flow"].as_str().unwrap_or(""),
                row["zero_core_wake_to_read_upper_bound_ns"]
                    .as_u64()
                    .unwrap_or(0),
            ));
        }
    }
    out.push_str("\n## Packet Phase Deltas\n\n");
    if let Some(rows) = summary.get("phase_deltas").and_then(Value::as_array) {
        for row in rows {
            let packet = &row["delta"]["packet_service"];
            let runtime_progress = &row["delta"]["runtime_progress"];
            let dpdk = &row["delta"]["dpdk"];
            out.push_str(&format!(
                "- {} {} {}: wakes={} rx_wakes={} tx_wakes={} coalesced={} progress={} drops={} local_bytes={} external_tx_bytes={} external_rx_bytes={} dpdk_rx={} dpdk_tx={} dpdk_partial_tx={}\n",
                row["mode"].as_str().unwrap_or(""),
                row["flow"].as_str().unwrap_or(""),
                row["phase"].as_str().unwrap_or(""),
                packet["wake_callbacks"].as_u64().unwrap_or(0),
                packet["rx_wake_callbacks"].as_u64().unwrap_or(0),
                packet["tx_space_wake_callbacks"].as_u64().unwrap_or(0),
                packet["wake_callbacks_coalesced"].as_u64().unwrap_or(0),
                runtime_progress["publications"].as_u64().unwrap_or(0),
                packet["dropped_frames"].as_u64().unwrap_or(0),
                packet["local_switch_bytes"].as_u64().unwrap_or(0),
                packet["external_tx_bytes"].as_u64().unwrap_or(0),
                packet["external_rx_bytes"].as_u64().unwrap_or(0),
                dpdk["rx_frames"].as_u64().unwrap_or(0),
                dpdk["tx_frames"].as_u64().unwrap_or(0),
                dpdk["tx_partial_bursts"].as_u64().unwrap_or(0),
            ));
            out.push_str(&format!(
                "  coalesce_defers={} deadline_flushes={} occupancy_flushes={} rx_batch_calls={} rx_batch_max={} softirq_runs={} softirq_budget={} readiness_wakes={}\n",
                packet["vm_tx_coalesce_deferrals"].as_u64().unwrap_or(0),
                packet["vm_tx_coalesce_deadline_flushes"].as_u64().unwrap_or(0),
                packet["vm_tx_coalesce_occupancy_flushes"].as_u64().unwrap_or(0),
                packet["rx_batch_calls"].as_u64().unwrap_or(0),
                packet["rx_batch_max"].as_u64().unwrap_or(0),
                packet["guest_softirq_runs"].as_u64().unwrap_or(0),
                packet["guest_softirq_budget_exhausted"]
                    .as_u64()
                    .unwrap_or(0),
                packet["guest_readiness_wake_signals"].as_u64().unwrap_or(0),
            ));
        }
    }
    out
}

#[derive(Default)]
struct PercentileStats {
    min: u64,
    p50: u64,
    p90: u64,
    p99: u64,
    max: u64,
}

fn percentile_stats(samples: &mut [u64]) -> PercentileStats {
    if samples.is_empty() {
        return PercentileStats::default();
    }
    samples.sort_unstable();
    let idx = |pct: u64| -> usize {
        let len = samples.len();
        (((len - 1) as u128 * pct as u128) / 100) as usize
    };
    PercentileStats {
        min: samples[0],
        p50: samples[idx(50)],
        p90: samples[idx(90)],
        p99: samples[idx(99)],
        max: samples[samples.len() - 1],
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn percentile_stats_handles_empty_and_sorted_samples() {
        let mut empty = [];
        assert_eq!(percentile_stats(&mut empty).p99, 0);

        let mut samples = [10, 50, 20, 40, 30];
        let stats = percentile_stats(&mut samples);
        assert_eq!(stats.min, 10);
        assert_eq!(stats.p50, 30);
        assert_eq!(stats.p90, 40);
        assert_eq!(stats.p99, 40);
        assert_eq!(stats.max, 50);
    }

    #[test]
    fn parses_guest_bench_json_lines() {
        let serial = "noise\nBENCH_JSON {\"kind\":\"rtt_sample\",\"flow\":\"guest_to_guest\",\"payload_len\":8,\"iteration\":0,\"duration_ns\":42}\n";
        let samples = parse_guest_samples("packet-same-host", serial).unwrap();
        assert_eq!(samples.len(), 1);
        assert_eq!(samples[0].mode, "packet-same-host");
        assert_eq!(samples[0].payload_len, Some(8));
        assert_eq!(samples[0].duration_ns, 42);
    }

    #[test]
    fn external_dpdk_backend_metadata_distinguishes_pci_from_af_packet() {
        let af_packet = ExternalDpdkBackend::AfPacket {
            iface: "hf-pkt-dpdk".to_string(),
        };
        assert_eq!(af_packet.mode_str(), "packet-af-packet");
        assert_eq!(af_packet.flow_suffix(), "af_packet");
        assert_eq!(af_packet.expected_info_backend(), "af_packet");

        let pci = ExternalDpdkBackend::Pci {
            pci_addr: "0000:9b:00.0".to_string(),
        };
        assert_eq!(pci.mode_str(), "packet-dpdk-pci");
        assert_eq!(pci.flow_suffix(), "dpdk_pci");
        assert_eq!(pci.expected_info_backend(), "pci");
    }

    #[test]
    fn validate_external_dpdk_info_accepts_matching_backend_info() {
        let af_info = json!({
            "dpdk": {
                "backend": "af_packet",
                "mtu": 1500,
                "max_mtu": 1500,
                "frame_capacity": 1514,
                "rx_queues": 1,
                "tx_queues": 1,
                "driver_name": "net_af_packet"
            }
        });
        validate_external_dpdk_info_with_expected_driver(
            &af_info,
            &ExternalDpdkBackend::AfPacket {
                iface: "hf-pkt-dpdk".to_string(),
            },
            Some("ignored-for-af-packet"),
        )
        .expect("AF_PACKET backend info should validate");

        let pci_info = json!({
            "dpdk": {
                "backend": "pci",
                "mtu": 1500,
                "max_mtu": 1500,
                "frame_capacity": 1514,
                "rx_queues": 1,
                "tx_queues": 1,
                "driver_name": "net_mlx5"
            }
        });
        validate_external_dpdk_info_with_expected_driver(
            &pci_info,
            &ExternalDpdkBackend::Pci {
                pci_addr: "0000:9b:00.0".to_string(),
            },
            Some("mlx5"),
        )
        .expect("PCI backend info should validate with expected mlx5 driver");

        let pci_driver_info = json!({
            "dpdk": {
                "backend": "pci",
                "mtu": 1500,
                "max_mtu": 1500,
                "frame_capacity": 1514,
                "rx_queues": 1,
                "tx_queues": 1,
                "driver_name": "mlx5_pci"
            }
        });
        validate_external_dpdk_info_with_expected_driver(
            &pci_driver_info,
            &ExternalDpdkBackend::Pci {
                pci_addr: "0000:9b:00.0".to_string(),
            },
            Some("mlx5"),
        )
        .expect("PCI backend info should accept mlx5_pci driver names");
    }

    #[test]
    fn validate_external_dpdk_info_rejects_wrong_pci_backend_or_driver() {
        let wrong_backend = json!({
            "dpdk": {
                "backend": "af_packet",
                "driver_name": "net_af_packet"
            }
        });
        let err = validate_external_dpdk_info_with_expected_driver(
            &wrong_backend,
            &ExternalDpdkBackend::Pci {
                pci_addr: "0000:9b:00.0".to_string(),
            },
            Some("mlx5"),
        )
        .expect_err("PCI benchmark must not accept an AF_PACKET DPDK backend");
        assert!(err.to_string().contains("backend mismatch"), "{err}");

        let wrong_driver = json!({
            "dpdk": {
                "backend": "pci",
                "mtu": 1500,
                "max_mtu": 1500,
                "frame_capacity": 1514,
                "rx_queues": 1,
                "tx_queues": 1,
                "driver_name": "net_ixgbe"
            }
        });
        let err = validate_external_dpdk_info_with_expected_driver(
            &wrong_driver,
            &ExternalDpdkBackend::Pci {
                pci_addr: "0000:9b:00.0".to_string(),
            },
            Some("mlx5"),
        )
        .expect_err("PCI benchmark should validate the expected physical PMD");
        assert!(err.to_string().contains("driver mismatch"), "{err}");

        let wrong_queues = json!({
            "dpdk": {
                "backend": "pci",
                "mtu": 1500,
                "max_mtu": 1500,
                "frame_capacity": 1514,
                "rx_queues": 2,
                "tx_queues": 1,
                "driver_name": "net_mlx5"
            }
        });
        let err = validate_external_dpdk_info_with_expected_driver(
            &wrong_queues,
            &ExternalDpdkBackend::Pci {
                pci_addr: "0000:9b:00.0".to_string(),
            },
            Some("mlx5"),
        )
        .expect_err("PCI benchmark should validate one RX/TX queue");
        assert!(err.to_string().contains("queue mismatch"), "{err}");
    }

    #[test]
    fn summarize_records_dpdk_backend_metadata() {
        let mut artifacts = RunArtifacts::default();
        artifacts.info_after.insert(
            "packet-dpdk-pci".to_string(),
            json!({
                "dpdk": {
                    "backend": "pci",
                    "pci_addr": "0000:9b:00.0",
                    "port_id": 0,
                    "driver_name": "net_mlx5",
                    "mac": "00:11:22:33:44:55",
                    "mtu": 1500,
                    "max_mtu": 1500,
                    "rx_desc": 2048,
                    "tx_desc": 2048,
                    "rx_queues": 1,
                    "tx_queues": 1
                }
            }),
        );

        let summary = summarize(&artifacts);
        let backends = summary["dpdk_backends"].as_array().expect("dpdk_backends");
        assert_eq!(backends.len(), 1);
        assert_eq!(backends[0]["mode"], "packet-dpdk-pci");
        assert_eq!(backends[0]["backend"], "pci");
        assert_eq!(backends[0]["rx_queues"], 1);
        assert_eq!(backends[0]["tx_queues"], 1);
    }

    #[test]
    fn deltas_keep_high_water_counters_absolute() {
        let before = json!({
            "packet_service": {
                "wake_callbacks": 10,
                "rx_batch_max": 32,
                "external_tx_queue_high_water": 16
            },
            "dpdk": {
                "rx_frames": 100,
                "rx_max_burst": 8,
                "eth_rx_packets": 1000,
                "eth_rx_missed": 2
            }
        });
        let after = json!({
            "packet_service": {
                "wake_callbacks": 15,
                "rx_batch_max": 32,
                "external_tx_queue_high_water": 64
            },
            "dpdk": {
                "rx_frames": 130,
                "rx_max_burst": 16,
                "eth_rx_packets": 1100,
                "eth_rx_missed": 5
            }
        });

        let delta = info_delta(&before, &after);
        assert_eq!(delta["packet_service"]["wake_callbacks"].as_u64(), Some(5));
        assert_eq!(delta["packet_service"]["rx_batch_max"].as_u64(), Some(32));
        assert_eq!(
            delta["packet_service"]["external_tx_queue_high_water"].as_u64(),
            Some(64)
        );
        assert_eq!(delta["dpdk"]["rx_frames"].as_u64(), Some(30));
        assert_eq!(delta["dpdk"]["rx_max_burst"].as_u64(), Some(16));
        assert_eq!(delta["dpdk"]["eth_rx_packets"].as_u64(), Some(100));
        assert_eq!(delta["dpdk"]["eth_rx_missed"].as_u64(), Some(3));
    }

    #[test]
    fn repeated_summary_aggregates_throughput_and_phase_diagnostics() {
        let runs = vec![
            json!({
                "iteration": 1,
                "dir": "repeat-01",
                "summary": {
                    "dpdk_backends": [{
                        "mode": "packet-af-packet",
                        "backend": "af_packet",
                        "driver_name": "net_af_packet",
                        "mac": "02:00:00:00:00:01",
                        "mtu": 1500,
                        "max_mtu": 1500,
                        "pci_addr": null,
                        "port_id": 0,
                        "rx_desc": 1024,
                        "tx_desc": 1024,
                        "rx_queues": 1,
                        "tx_queues": 1
                    }],
                    "throughput": [{
                        "mode": "packet-af-packet",
                        "flow": "guest_to_guest_af_packet",
                        "direction": "upload",
                        "mibps": 10.0
                    }],
                    "phase_deltas": [{
                        "mode": "packet-af-packet",
                        "flow": "guest_to_guest_af_packet",
                        "phase": "rtt_throughput",
                        "delta": {
                            "packet_service": {"wake_callbacks": 5},
                            "dpdk": {"tx_partial_bursts": 2, "eth_rx_errors": 1}
                        }
                    }]
                }
            }),
            json!({
                "iteration": 2,
                "dir": "repeat-02",
                "summary": {
                    "dpdk_backends": [{
                        "mode": "packet-af-packet",
                        "backend": "af_packet",
                        "driver_name": "net_af_packet",
                        "mac": "02:00:00:00:00:01",
                        "mtu": 1500,
                        "max_mtu": 1500,
                        "pci_addr": null,
                        "port_id": 0,
                        "rx_desc": 1024,
                        "tx_desc": 1024,
                        "rx_queues": 1,
                        "tx_queues": 1
                    }],
                    "throughput": [{
                        "mode": "packet-af-packet",
                        "flow": "guest_to_guest_af_packet",
                        "direction": "upload",
                        "mibps": 30.0
                    }],
                    "phase_deltas": [{
                        "mode": "packet-af-packet",
                        "flow": "guest_to_guest_af_packet",
                        "phase": "rtt_throughput",
                        "delta": {
                            "packet_service": {"wake_callbacks": 7},
                            "dpdk": {"tx_partial_bursts": 4, "eth_rx_errors": 3}
                        }
                    }]
                }
            }),
        ];

        let summary = summarize_repeats(&runs);
        assert_eq!(summary["run_count"].as_u64(), Some(2));
        let backends = summary["dpdk_backends"].as_array().unwrap();
        assert_eq!(backends.len(), 1);
        assert_eq!(backends[0]["backend"], "af_packet");
        assert_eq!(backends[0]["rx_queues"].as_u64(), Some(1));
        assert_eq!(
            summary["throughput"][0]["stats_mibps"]["min"].as_f64(),
            Some(10.0)
        );
        assert_eq!(
            summary["throughput"][0]["stats_mibps"]["max"].as_f64(),
            Some(30.0)
        );
        let phase_rows = summary["phase_deltas"].as_array().unwrap();
        assert!(phase_rows.iter().any(|row| {
            row["section"] == "packet_service"
                && row["key"] == "wake_callbacks"
                && row["stats"]["max"].as_u64() == Some(7)
        }));
        assert!(phase_rows.iter().any(|row| {
            row["section"] == "dpdk"
                && row["key"] == "tx_partial_bursts"
                && row["stats"]["max"].as_u64() == Some(4)
        }));
        assert!(phase_rows.iter().any(|row| {
            row["section"] == "dpdk"
                && row["key"] == "eth_rx_errors"
                && row["stats"]["max"].as_u64() == Some(3)
        }));
        assert_eq!(
            summary["bottleneck_verdict"]["evidence"]["dpdk_eth_errors"].as_u64(),
            Some(3)
        );
        let markdown = repeat_summary_markdown(&summary);
        assert!(markdown.contains("## DPDK Backends"));
        assert!(markdown.contains("backend=af_packet"));
    }

    #[test]
    fn bottleneck_verdict_treats_dpdk_eth_errors_as_network_limited() {
        let summary = json!({
            "phase_deltas": [{
                "mode": "packet-dpdk-pci",
                "flow": "guest_to_host_dpdk_pci",
                "phase": "throughput",
                "delta": {
                    "packet_service": {},
                    "dpdk": {"eth_rx_missed": 1}
                }
            }]
        });

        let verdict = bottleneck_verdict(&summary);
        assert_eq!(verdict["classification"].as_str(), Some("network-limited"));
        assert_eq!(
            verdict["guardrails"]["zero_dpdk_eth_errors"].as_bool(),
            Some(false)
        );
        assert_eq!(verdict["evidence"]["dpdk_eth_errors"].as_u64(), Some(1));
    }
}
