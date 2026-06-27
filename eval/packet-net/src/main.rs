use std::collections::BTreeMap;
use std::ffi::OsString;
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
const CALADAN_TCP_WIN: usize = 0x1ffff;
const CHUNK_MAX: usize = CALADAN_TCP_WIN;
const DEFAULT_THROUGHPUT_CHUNK_SIZE: usize = CHUNK_MAX;
const CLIENT_SEED: u8 = 0x59;
const SERVER_SEED: u8 = 0xc7;
const BULK_UPLOAD_ACK: u8 = 0xa6;
const BULK_DOWNLOAD_GO: u8 = 0x6a;
const THROUGHPUT_UPLOAD: u8 = 0x1;
const THROUGHPUT_DOWNLOAD: u8 = 0x2;
const THROUGHPUT_BOTH: u8 = THROUGHPUT_UPLOAD | THROUGHPUT_DOWNLOAD;
const DEFAULT_GUEST_SUCCESS_TIMEOUT_SECS: u64 = 120;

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

#[derive(Debug, Clone, Copy, PartialEq, Eq, ValueEnum)]
enum PacketPriorityArg {
    LatencyCritical,
    BestEffort,
}

impl PacketPriorityArg {
    fn as_vm_priority(self) -> VmPriorityClass {
        match self {
            Self::LatencyCritical => VmPriorityClass::LatencyCritical,
            Self::BestEffort => VmPriorityClass::BestEffort,
        }
    }

    fn as_wire_str(self) -> &'static str {
        match self {
            Self::LatencyCritical => "latency_critical",
            Self::BestEffort => "best_effort",
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, ValueEnum, Deserialize, Serialize)]
#[serde(rename_all = "kebab-case")]
enum ThroughputPayloadMode {
    Pattern,
    Zero,
}

impl ThroughputPayloadMode {
    fn as_wire_str(self) -> &'static str {
        match self {
            Self::Pattern => "pattern",
            Self::Zero => "zero",
        }
    }

    fn from_wire_str(value: &str) -> Self {
        match value {
            "zero" | "netperf" | "unchecked-zero" => Self::Zero,
            _ => Self::Pattern,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, ValueEnum)]
enum PacketJumboFrameArg {
    Auto,
    Enabled,
    Disabled,
}

impl PacketJumboFrameArg {
    fn as_wire_str(self) -> &'static str {
        match self {
            Self::Auto => "auto",
            Self::Enabled => "enabled",
            Self::Disabled => "disabled",
        }
    }

    fn as_vm_policy(self) -> VmNetJumboFrame {
        match self {
            Self::Auto => VmNetJumboFrame::Auto,
            Self::Enabled => VmNetJumboFrame::Enabled,
            Self::Disabled => VmNetJumboFrame::Disabled,
        }
    }

    fn from_env_or_default() -> Self {
        match env_nonempty("HF_PACKET_VM_JUMBO_FRAME").as_deref() {
            Some("enabled") => Self::Enabled,
            Some("disabled") => Self::Disabled,
            _ => Self::Auto,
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
    #[arg(long, default_value_t = DEFAULT_THROUGHPUT_CHUNK_SIZE)]
    chunk_size: usize,
    /// Timed throughput payload behavior.
    ///
    /// `pattern` fills and verifies each chunk in the timed path. `zero`
    /// sends a stable zeroed buffer and only verifies byte counts, matching
    /// Caladan's netperf tcpstream workload shape.
    #[arg(long, value_enum, default_value_t = ThroughputPayloadMode::Pattern)]
    throughput_payload_mode: ThroughputPayloadMode,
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
    /// Guaranteed vCPUs per Packet VM for same-host runs.
    ///
    /// Defaults to `--packet-vcpus`, as in a Caladan LC runtime
    /// (`runtime_guaranteed_kthreads=N`). Set this explicitly for BE
    /// comparisons, for example `0` when matching Caladan BE configs with no
    /// guaranteed kthreads.
    #[arg(long)]
    packet_guaranteed_vcpus: Option<usize>,
    /// Voluntary-yield spin floor per Packet VM for same-host runs.
    ///
    /// This is the HyperFlux analogue of Caladan's
    /// `runtime_spinning_kthreads` and is capped at `--packet-vcpus`.
    #[arg(long, default_value_t = 0)]
    packet_spinning_vcpus: usize,
    /// Scheduler priority for same-host Packet VMs.
    ///
    /// Caladan same-host reference runs use `runtime_priority lc`, so the
    /// default matches that artifact. Use `best-effort` for BE comparisons.
    #[arg(long, value_enum, default_value_t = PacketPriorityArg::LatencyCritical)]
    packet_priority: PacketPriorityArg,
    /// Concurrent guest TCP connections per same-host throughput direction.
    #[arg(long, default_value_t = 1)]
    multi_flow_connections: usize,
    /// Packet VM MTU for same-host benchmark VMs.
    #[arg(long)]
    packet_mtu: Option<u16>,
    /// Packet VM jumbo-frame policy.
    #[arg(long, value_enum)]
    packet_jumbo_frame: Option<PacketJumboFrameArg>,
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
    throughput_payload_mode: ThroughputPayloadMode,
    profile: bool,
    throughput_flags: u8,
    split_throughput: bool,
    packet_vcpus: usize,
    packet_guaranteed_vcpus: usize,
    packet_spinning_vcpus: usize,
    packet_priority: PacketPriorityArg,
    multi_flow_connections: usize,
    packet_mtu: u16,
    packet_jumbo_frame: PacketJumboFrameArg,
    skip_zero_core: bool,
    guest_success_timeout_secs: u64,
}

impl BenchConfig {
    fn from_args(args: &Args) -> Self {
        let packet_vcpus = args.packet_vcpus.max(1);
        let packet_guaranteed_vcpus = args
            .packet_guaranteed_vcpus
            .unwrap_or(packet_vcpus)
            .min(packet_vcpus);
        let packet_spinning_vcpus = args.packet_spinning_vcpus.min(packet_vcpus);
        let packet_mtu = args
            .packet_mtu
            .unwrap_or_else(packet_vm_mtu_from_env_or_default);
        let packet_jumbo_frame = args
            .packet_jumbo_frame
            .unwrap_or_else(PacketJumboFrameArg::from_env_or_default);
        let guest_success_timeout_secs = guest_success_timeout_secs_from_env_or_default();
        if args.smoke {
            Self {
                payloads: vec![8, 64, 512, 1400],
                rtt_warmup: 5,
                rtt_iters: 20,
                bulk_bytes: 256 * 1024,
                chunk_size: 4096,
                throughput_payload_mode: args.throughput_payload_mode,
                profile: args.profile,
                throughput_flags: THROUGHPUT_BOTH,
                split_throughput: args.split_throughput,
                packet_vcpus,
                packet_guaranteed_vcpus,
                packet_spinning_vcpus,
                packet_priority: args.packet_priority,
                multi_flow_connections: args.multi_flow_connections.max(1),
                packet_mtu,
                packet_jumbo_frame,
                skip_zero_core: args.skip_zero_core,
                guest_success_timeout_secs,
            }
        } else {
            Self {
                payloads: args.payloads.clone(),
                rtt_warmup: args.rtt_warmup,
                rtt_iters: args.rtt_iters,
                bulk_bytes: args.bulk_bytes,
                chunk_size: args.chunk_size.min(CHUNK_MAX).max(1),
                throughput_payload_mode: args.throughput_payload_mode,
                profile: args.profile,
                throughput_flags: THROUGHPUT_BOTH,
                split_throughput: args.split_throughput,
                packet_vcpus,
                packet_guaranteed_vcpus,
                packet_spinning_vcpus,
                packet_priority: args.packet_priority,
                multi_flow_connections: args.multi_flow_connections.max(1),
                packet_mtu,
                packet_jumbo_frame,
                skip_zero_core: args.skip_zero_core,
                guest_success_timeout_secs,
            }
        }
    }

    fn with_throughput_flags(&self, throughput_flags: u8) -> Self {
        let mut cfg = self.clone();
        cfg.throughput_flags = throughput_flags;
        cfg
    }

    fn summary_config(&self) -> Value {
        json!({
            "packet_vcpus": self.packet_vcpus,
            "packet_guaranteed_vcpus": self.packet_guaranteed_vcpus,
            "packet_spinning_vcpus": self.packet_spinning_vcpus,
            "packet_priority": self.packet_priority.as_wire_str(),
            "multi_flow_connections": self.multi_flow_connections,
            "packet_mtu": self.packet_mtu,
            "packet_jumbo_frame": self.packet_jumbo_frame.as_wire_str(),
            "split_throughput": self.split_throughput,
            "bulk_bytes": self.bulk_bytes,
            "chunk_size": self.chunk_size,
            "throughput_payload_mode": self.throughput_payload_mode.as_wire_str(),
            "guest_success_timeout_secs": self.guest_success_timeout_secs,
        })
    }

    fn guest_success_timeout(&self) -> Duration {
        Duration::from_secs(self.guest_success_timeout_secs)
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
                "HF_NET_BENCH_PAYLOAD_MODE".to_string(),
                self.throughput_payload_mode.as_wire_str().to_string(),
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
            (
                "HF_NET_BENCH_PAYLOAD_MODE".to_string(),
                self.throughput_payload_mode.as_wire_str().to_string(),
            ),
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
        for key in [
            "HF_NET_BENCH_TRACE_PROGRESS",
            "HF_NET_BENCH_TRACE_EVERY",
            "HYPERFLUX_PACKET_TX_RETAINED_SLOTS",
        ] {
            if let Ok(value) = std::env::var(key) {
                env.push((key.to_string(), value));
            }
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
    profile: bool,
    config: Option<Value>,
    samples: Vec<Sample>,
    info_before: BTreeMap<String, Value>,
    info_after: BTreeMap<String, Value>,
    packet_deltas: BTreeMap<String, Value>,
    phase_deltas: Vec<Value>,
}

type DynError = Box<dyn std::error::Error + Send + Sync>;
type Result<T> = std::result::Result<T, DynError>;

struct ScopedEnvVar {
    key: &'static str,
    previous: Option<OsString>,
    active: bool,
}

impl ScopedEnvVar {
    fn set_if(enabled: bool, key: &'static str, value: &str) -> Self {
        if !enabled {
            return Self {
                key,
                previous: None,
                active: false,
            };
        }
        let previous = std::env::var_os(key);
        unsafe {
            std::env::set_var(key, value);
        }
        Self {
            key,
            previous,
            active: true,
        }
    }
}

impl Drop for ScopedEnvVar {
    fn drop(&mut self) {
        if !self.active {
            return;
        }
        unsafe {
            if let Some(previous) = &self.previous {
                std::env::set_var(self.key, previous);
            } else {
                std::env::remove_var(self.key);
            }
        }
    }
}

#[derive(Clone, Copy, Debug, Default)]
struct ProcessUsageSnapshot {
    user_time_us: u64,
    system_time_us: u64,
    minor_faults: u64,
    major_faults: u64,
    voluntary_ctxt_switches: u64,
    involuntary_ctxt_switches: u64,
}

impl ProcessUsageSnapshot {
    fn capture() -> Self {
        #[cfg(target_family = "unix")]
        {
            let mut usage = std::mem::MaybeUninit::<libc::rusage>::uninit();
            let rc = unsafe { libc::getrusage(libc::RUSAGE_SELF, usage.as_mut_ptr()) };
            if rc != 0 {
                return Self::default();
            }
            let usage = unsafe { usage.assume_init() };
            return Self {
                user_time_us: timeval_to_us(usage.ru_utime),
                system_time_us: timeval_to_us(usage.ru_stime),
                minor_faults: usage.ru_minflt.max(0) as u64,
                major_faults: usage.ru_majflt.max(0) as u64,
                voluntary_ctxt_switches: usage.ru_nvcsw.max(0) as u64,
                involuntary_ctxt_switches: usage.ru_nivcsw.max(0) as u64,
            };
        }

        #[allow(unreachable_code)]
        Self::default()
    }

    fn delta_since(self, before: Self) -> Self {
        Self {
            user_time_us: self.user_time_us.saturating_sub(before.user_time_us),
            system_time_us: self.system_time_us.saturating_sub(before.system_time_us),
            minor_faults: self.minor_faults.saturating_sub(before.minor_faults),
            major_faults: self.major_faults.saturating_sub(before.major_faults),
            voluntary_ctxt_switches: self
                .voluntary_ctxt_switches
                .saturating_sub(before.voluntary_ctxt_switches),
            involuntary_ctxt_switches: self
                .involuntary_ctxt_switches
                .saturating_sub(before.involuntary_ctxt_switches),
        }
    }

    fn to_json(self) -> Value {
        json!({
            "user_time_us": self.user_time_us,
            "system_time_us": self.system_time_us,
            "minor_faults": self.minor_faults,
            "major_faults": self.major_faults,
            "voluntary_ctxt_switches": self.voluntary_ctxt_switches,
            "involuntary_ctxt_switches": self.involuntary_ctxt_switches,
        })
    }
}

#[cfg(target_family = "unix")]
fn timeval_to_us(time: libc::timeval) -> u64 {
    (time.tv_sec.max(0) as u64)
        .saturating_mul(1_000_000)
        .saturating_add(time.tv_usec.max(0) as u64)
}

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

    let mut artifacts = RunArtifacts {
        profile: cfg.profile,
        config: Some(cfg.summary_config()),
        ..RunArtifacts::default()
    };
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

fn guest_success_timeout_secs_from_env_or_default() -> u64 {
    env_nonempty("HF_PACKET_NET_GUEST_SUCCESS_TIMEOUT_SECS")
        .and_then(|value| value.parse::<u64>().ok())
        .filter(|&secs| secs > 0)
        .unwrap_or(DEFAULT_GUEST_SUCCESS_TIMEOUT_SECS)
}

fn packet_vm_mtu() -> Result<u16> {
    match env_nonempty("HF_PACKET_VM_MTU").or_else(|| env_nonempty("HF_PACKET_NET_MTU")) {
        Some(value) => value
            .parse::<u16>()
            .map_err(|error| format!("invalid Packet VM MTU {value:?}: {error}").into()),
        None => Ok(NORMAL_MTU as u16),
    }
}

fn packet_vm_mtu_from_env_or_default() -> u16 {
    packet_vm_mtu().unwrap_or(NORMAL_MTU as u16)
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

fn packet_vm_net_config(
    ip: u32,
    mac: [u8; 6],
    mtu: u16,
    jumbo_frame: VmNetJumboFrame,
) -> VmNetConfig {
    let mut net = VmNetConfig::packet(ip, NETMASK_U32, 0, mac);
    net.mtu = mtu;
    net.jumbo_frame = jumbo_frame;
    net
}

fn packet_vm_net_config_from_env(ip: u32, mac: [u8; 6]) -> Result<VmNetConfig> {
    Ok(packet_vm_net_config(
        ip,
        mac,
        packet_vm_mtu()?,
        packet_vm_jumbo_frame()?,
    ))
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
    let _frame_mix_counter_guard =
        ScopedEnvVar::set_if(cfg.profile, "FLUXION_PACKET_FRAME_MIX_COUNTERS", "1");
    let _packet_service_timing_guard =
        ScopedEnvVar::set_if(cfg.profile, "FLUXION_PACKET_SERVICE_TIMING", "1");
    let daemon = FluxionDaemonHandle::spawn(cores);
    let result = run_packet_same_host_with_daemon(repo_root, out_dir, cfg, artifacts, &daemon);
    let _shutdown_elapsed = daemon.stop();
    result
}

fn run_packet_same_host_with_daemon(
    repo_root: &Path,
    out_dir: &Path,
    cfg: &BenchConfig,
    artifacts: &mut RunArtifacts,
    daemon: &FluxionDaemonHandle,
) -> Result<()> {
    let mode = Mode::PacketSameHost.as_str();
    let before = info_json_inproc(daemon)?;
    artifacts
        .info_before
        .insert(mode.to_string(), before.clone());

    let server_vm = create_packet_vm_inproc_with_resources(
        daemon,
        ipv4(10, 77, 0, 20),
        [0x02, 0, 0, 0, 0x77, 0x20],
        cfg.packet_vcpus,
        cfg.packet_guaranteed_vcpus,
        cfg.packet_spinning_vcpus,
        cfg.packet_priority.as_vm_priority(),
        cfg.packet_mtu,
        cfg.packet_jumbo_frame.as_vm_policy(),
    )?;
    let directions: &[u8] = if cfg.split_throughput {
        &[THROUGHPUT_UPLOAD, THROUGHPUT_DOWNLOAD]
    } else {
        &[THROUGHPUT_BOTH]
    };
    let server_sessions = cfg.multi_flow_connections.saturating_mul(directions.len());
    boot_vm_inproc(
        daemon,
        server_vm,
        repo_root,
        "net_bench_server",
        cfg.server_env(BENCH_PORT, server_sessions as u32),
    )?;
    wait_for_serial_inproc(
        daemon,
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
        let phase_before = info_json_inproc(daemon)?;
        let client_octet = 21 + idx as u8;
        let client_vm = create_packet_vm_inproc_with_resources(
            daemon,
            ipv4(10, 77, 0, client_octet),
            [0x02, 0, 0, 0, 0x77, client_octet],
            cfg.packet_vcpus,
            cfg.packet_guaranteed_vcpus,
            cfg.packet_spinning_vcpus,
            cfg.packet_priority.as_vm_priority(),
            cfg.packet_mtu,
            cfg.packet_jumbo_frame.as_vm_policy(),
        )?;
        client_vms.push(client_vm);
        let client_cfg = cfg.with_throughput_flags(flags);
        let phases = if flags == THROUGHPUT_BOTH {
            "rtt,throughput"
        } else {
            "throughput"
        };
        boot_vm_inproc(
            daemon,
            client_vm,
            repo_root,
            "net_bench_client",
            client_cfg.env("10.77.0.20", BENCH_PORT, flow, phases),
        )?;
        let usage_before = ProcessUsageSnapshot::capture();
        let client_serial = match wait_for_serial_inproc(
            daemon,
            client_vm,
            "net_bench_client: success",
            cfg.guest_success_timeout(),
        ) {
            Ok(serial) => serial,
            Err(error) => {
                write_packet_same_host_failure_diagnostics(out_dir, daemon, server_vm, &client_vms);
                return Err(error);
            }
        };
        let usage_after = ProcessUsageSnapshot::capture();
        artifacts
            .samples
            .extend(parse_guest_samples(mode, &client_serial)?);
        let phase_after = info_json_inproc(daemon)?;
        record_phase_delta_with_usage(
            artifacts,
            mode,
            flow,
            throughput_phase_name(flags),
            &phase_before,
            &phase_after,
            usage_after.delta_since(usage_before),
        );
        write_serial(out_dir, mode, client_vm, &client_serial)?;
    }
    let server_serial = wait_for_serial_inproc(
        daemon,
        server_vm,
        "net_bench_server: success",
        cfg.guest_success_timeout(),
    )?;
    write_serial(out_dir, mode, server_vm, &server_serial)?;

    if !cfg.skip_zero_core {
        run_packet_zero_core_inproc(repo_root, out_dir, cfg, artifacts, daemon)?;
    }

    let after = info_json_inproc(daemon)?;
    artifacts.info_after.insert(mode.to_string(), after.clone());
    artifacts
        .packet_deltas
        .insert(mode.to_string(), packet_delta(&before, &after));
    for client_vm in client_vms {
        destroy_vm_inproc(daemon, client_vm);
    }
    destroy_vm_inproc(daemon, server_vm);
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
        cfg.guest_success_timeout(),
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
        cfg.guest_success_timeout(),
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
            cfg.guest_success_timeout(),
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
        cfg.guest_success_timeout(),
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
    create_packet_vm_inproc_with_resources(
        daemon,
        ip,
        mac,
        1,
        guaranteed_cores,
        0,
        VmPriorityClass::BestEffort,
        packet_vm_mtu()?,
        packet_vm_jumbo_frame()?,
    )
}

fn create_packet_vm_inproc_with_resources(
    daemon: &FluxionDaemonHandle,
    ip: u32,
    mac: [u8; 6],
    max_cores: usize,
    guaranteed_cores: usize,
    spinning_vcpus: usize,
    priority: VmPriorityClass,
    mtu: u16,
    jumbo_frame: VmNetJumboFrame,
) -> Result<usize> {
    let response = daemon.send_cmd(&ApiCommand::Create {
        max_cores,
        memory_mb: 64,
        priority,
        guaranteed_cores,
        spinning_vcpus,
        allowed_cores: None,
        net: Some(packet_vm_net_config(ip, mac, mtu, jumbo_frame)),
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
            net: Some(packet_vm_net_config_from_env(ip, mac)?),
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
    throughput_payload_mode: String,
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
        throughput_payload_mode: ThroughputPayloadMode::from_wire_str(
            &config.throughput_payload_mode,
        ),
        profile: false,
        throughput_flags: config.throughput_flags,
        split_throughput: false,
        packet_vcpus: 1,
        packet_guaranteed_vcpus: 1,
        packet_spinning_vcpus: 0,
        packet_priority: PacketPriorityArg::LatencyCritical,
        multi_flow_connections: 1,
        packet_mtu: NORMAL_MTU as u16,
        packet_jumbo_frame: PacketJumboFrameArg::Auto,
        skip_zero_core: false,
        guest_success_timeout_secs: guest_success_timeout_secs_from_env_or_default(),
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

	def write_zero(sock, total, chunk):
	    offset = 0
	    buf = bytes(chunk)
	    while offset < total:
	        length = min(chunk, total - offset)
	        sock.sendall(buf[:length])
	        offset += length

	def read_zero(sock, total, chunk):
	    offset = 0
	    while offset < total:
	        length = min(chunk, total - offset)
	        read_exact(sock, length)
	        offset += length

	def write_payload(sock, total, chunk, seed):
	    if CONFIG.get("throughput_payload_mode", "pattern") == "zero":
	        write_zero(sock, total, chunk)
	    else:
	        write_pattern(sock, total, chunk, seed)

	def read_payload(sock, total, chunk, seed):
	    if CONFIG.get("throughput_payload_mode", "pattern") == "zero":
	        read_zero(sock, total, chunk)
	    else:
	        read_pattern(sock, total, chunk, seed)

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
	                    read_payload(conn, total, chunk, client_seed)
                    samples.append(host_io_sample("server_recv_upload", total, elapsed_ns(start)))
                    conn.sendall(bytes([BULK_UPLOAD_ACK]))
                if directions & THROUGHPUT_DOWNLOAD:
                    go = read_exact(conn, 1)
                    if go[0] != BULK_DOWNLOAD_GO:
                        raise RuntimeError("invalid download go byte")
                    start = time.monotonic_ns()
	                    write_payload(conn, total, chunk, server_seed)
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
	            write_payload(sock, int(CONFIG["bulk_bytes"]), int(CONFIG["chunk_size"]), CLIENT_SEED)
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
	            read_payload(sock, int(CONFIG["bulk_bytes"]), int(CONFIG["chunk_size"]), SERVER_SEED)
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
            "throughput_payload_mode": cfg.throughput_payload_mode.as_wire_str(),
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
                    read_payload_host(
                        stream,
                        total,
                        chunk,
                        client_seed,
                        cfg.throughput_payload_mode,
                    )?;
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
                    write_payload_host(
                        stream,
                        total,
                        chunk,
                        server_seed,
                        cfg.throughput_payload_mode,
                    )?;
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
            "throughput_payload_mode": cfg.throughput_payload_mode.as_wire_str(),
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
        write_payload_host(
            &mut stream,
            cfg.bulk_bytes,
            cfg.chunk_size,
            CLIENT_SEED,
            cfg.throughput_payload_mode,
        )?;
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
        read_payload_host(
            &mut stream,
            cfg.bulk_bytes,
            cfg.chunk_size,
            SERVER_SEED,
            cfg.throughput_payload_mode,
        )?;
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

fn write_zero_host(stream: &mut TcpStream, total: usize, chunk: usize) -> Result<()> {
    let mut offset = 0;
    let buf = vec![0u8; chunk];
    while offset < total {
        let len = chunk.min(total - offset);
        stream.write_all(&buf[..len])?;
        offset += len;
    }
    Ok(())
}

fn read_zero_host(stream: &mut TcpStream, total: usize, chunk: usize) -> Result<()> {
    let mut offset = 0;
    let mut buf = vec![0u8; chunk];
    while offset < total {
        let len = chunk.min(total - offset);
        stream.read_exact(&mut buf[..len])?;
        offset += len;
    }
    Ok(())
}

fn write_payload_host(
    stream: &mut TcpStream,
    total: usize,
    chunk: usize,
    seed: u8,
    payload_mode: ThroughputPayloadMode,
) -> Result<()> {
    match payload_mode {
        ThroughputPayloadMode::Pattern => write_pattern_host(stream, total, chunk, seed),
        ThroughputPayloadMode::Zero => write_zero_host(stream, total, chunk),
    }
}

fn read_payload_host(
    stream: &mut TcpStream,
    total: usize,
    chunk: usize,
    seed: u8,
    payload_mode: ThroughputPayloadMode,
) -> Result<()> {
    match payload_mode {
        ThroughputPayloadMode::Pattern => read_pattern_host(stream, total, chunk, seed),
        ThroughputPayloadMode::Zero => read_zero_host(stream, total, chunk),
    }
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

fn runtime_congestion_stat(info: &Value, key: &str) -> u64 {
    stat_from_section(info, "runtime_congestion", key)
}

fn stat_from_section(info: &Value, section: &str, key: &str) -> u64 {
    info.get(section)
        .and_then(|stats| stats.get(key))
        .and_then(Value::as_u64)
        .unwrap_or(0)
}

fn array_stat_from_section(info: &Value, section: &str, key: &str) -> Vec<u64> {
    info.get(section)
        .and_then(|stats| stats.get(key))
        .and_then(Value::as_array)
        .map(|values| {
            values
                .iter()
                .map(|value| value.as_u64().unwrap_or(0))
                .collect()
        })
        .unwrap_or_default()
}

fn packet_array_stat(info: &Value, key: &str) -> Vec<u64> {
    array_stat_from_section(info, "packet_service", key)
}

fn saturating_array_delta(before: &[u64], after: &[u64]) -> Vec<u64> {
    let len = before.len().max(after.len());
    (0..len)
        .map(|idx| {
            after
                .get(idx)
                .copied()
                .unwrap_or(0)
                .saturating_sub(before.get(idx).copied().unwrap_or(0))
        })
        .collect()
}

fn lane_array_total(values: &[u64]) -> u64 {
    values.iter().copied().fold(0u64, u64::saturating_add)
}

fn lane_array_active_lanes(values: &[u64]) -> u64 {
    values.iter().filter(|&&value| value > 0).count() as u64
}

fn lane_array_max(values: &[u64]) -> u64 {
    values.iter().copied().max().unwrap_or(0)
}

fn lane_array_min_nonzero(values: &[u64]) -> u64 {
    values
        .iter()
        .copied()
        .filter(|&value| value > 0)
        .min()
        .unwrap_or(0)
}

fn insert_lane_array_delta(map: &mut serde_json::Map<String, Value>, key: &str, values: Vec<u64>) {
    let total = lane_array_total(&values);
    let active_lanes = lane_array_active_lanes(&values);
    let max_lane = lane_array_max(&values);
    let min_nonzero_lane = lane_array_min_nonzero(&values);
    map.insert(key.to_string(), json!(values));
    map.insert(format!("{key}_total"), json!(total));
    map.insert(format!("{key}_active_lanes"), json!(active_lanes));
    map.insert(format!("{key}_max_lane"), json!(max_lane));
    map.insert(format!("{key}_min_nonzero_lane"), json!(min_nonzero_lane));
}

fn compact_u64_array(value: &Value) -> String {
    let Some(values) = value.as_array() else {
        return "[]".to_string();
    };
    let nonzero = values
        .iter()
        .enumerate()
        .filter_map(|(idx, value)| {
            let value = value.as_u64().unwrap_or(0);
            (value > 0).then(|| format!("{idx}:{value}"))
        })
        .collect::<Vec<_>>();
    if nonzero.is_empty() {
        "[]".to_string()
    } else {
        format!("[{}]", nonzero.join(","))
    }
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
    "tx_publish_permit_acquires",
    "tx_publish_permit_busy",
    "tx_publish_permit_frames",
    "tx_publish_permit_max_frames",
    "tx_active_mark_calls",
    "tx_active_mark_already_set",
    "tx_active_mark_sets",
    "tx_retained_alloc_attempts",
    "tx_retained_alloc_successes",
    "tx_retained_alloc_misses",
    "tx_retained_release_scans",
    "try_send_retained_frames",
    "try_send_retained_max_frames",
    "try_send_queued_frames",
    "try_send_queued_max_frames",
    "flush_tx_calls",
    "flush_tx_frames",
    "flush_tx_max_frames",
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
    "runtime_yield_checkpoint_requests",
    "runtime_yield_checkpoint_wrong_owner",
    "runtime_yield_checkpoint_no_source",
    "runtime_yield_checkpoint_no_progress",
    "runtime_yield_checkpoint_completed",
    "runtime_yield_checkpoint_post_progress_no_request",
    "runtime_yield_checkpoint_owner_missing",
    "readiness_wake_one_signals",
    "readiness_wake_all_signals",
    "rx_dispatch_calls",
    "rx_dispatch_frames",
    "rx_dispatch_drops",
    "rx_dispatch_contention",
    "rx_dispatch_arp_fanout",
    "rx_slot_copied_frames",
    "rx_slot_copied_bytes",
    "tcp_rx_payload_copied_chunks",
    "tcp_rx_payload_copied_bytes",
    "tcp_app_rx_copied_chunks",
    "tcp_app_rx_copied_bytes",
    "tcp_tx_payload_copied_chunks",
    "tcp_tx_payload_copied_bytes",
    "tcp_tx_frame_render_copied_chunks",
    "tcp_tx_frame_render_copied_bytes",
    "tcp_rx_ip_checksum_unnecessary",
    "tcp_rx_tcp_checksum_unnecessary",
    "tcp_mbuf_pool_hits",
    "tcp_mbuf_pool_misses",
    "tcp_mbuf_pool_recycles",
    "tcp_mbuf_pool_drops",
    "tcp_mbuf_pool_free_high_water",
    "tcp_rxq_high_water",
    "tcp_rx_ooo_high_water",
    "tcp_pending_tx_high_water",
    "tcp_tx_inflight_high_water",
    "tcp_tx_remote_window_high_water",
    "tcp_tx_write_budget_high_water",
    "tcp_tx_window_limited",
    "tcp_tx_stack_limited",
    "tcp_tx_zero_write_budget",
    "tcp_ack_data_frames",
    "tcp_ack_pure_immediate",
    "tcp_ack_pure_delayed_threshold",
    "tcp_ack_pure_delayed_timer",
    "tcp_ack_pure_window_update",
    "tcp_ack_pure_zero_window_probe",
    "tcp_ack_control_frames",
    "tcp_ack_pure_other",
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

fn packet_vm_status_stat(info: &Value, key: &str) -> u64 {
    info.get("packet_vms")
        .and_then(Value::as_array)
        .map(|vms| {
            vms.iter()
                .filter_map(|vm| vm.get(key))
                .filter_map(Value::as_u64)
                .fold(0u64, u64::saturating_add)
        })
        .unwrap_or(0)
}

fn packet_delta(before: &Value, after: &Value) -> Value {
    let keys = [
        "poll_calls",
        "vm_poll_order_rebuilds",
        "vm_poll_order_entries",
        "vm_poll_order_max_entries",
        "vm_tx_source_visits",
        "vm_tx_zero_frame_source_visits",
        "vm_tx_zero_active_mask_source_visits",
        "vm_tx_fast_empty_source_skips",
        "vm_tx_nonempty_source_passes",
        "vm_tx_single_nonempty_source_passes",
        "vm_tx_multi_nonempty_source_passes",
        "vm_tx_nonempty_sources_per_pass",
        "vm_tx_max_nonempty_sources_per_pass",
        "vm_tx_drain_lane_scans",
        "vm_tx_drain_empty_lane_scans",
        "vm_tx_drain_nonempty_lane_scans",
        "vm_tx_drain_nonempty_calls",
        "vm_tx_budget_exhausted",
        "vm_tx_max_burst",
        "vm_tx_drain_burst_1",
        "vm_tx_drain_burst_2_3",
        "vm_tx_drain_burst_4_7",
        "vm_tx_drain_burst_8_15",
        "vm_tx_drain_burst_16_plus",
        "vm_tx_active_mask_1",
        "vm_tx_active_mask_2_3",
        "vm_tx_active_mask_4_7",
        "vm_tx_active_mask_8_plus",
        "vm_tx_lane_occupancy_1",
        "vm_tx_lane_occupancy_2_3",
        "vm_tx_lane_occupancy_4_7",
        "vm_tx_lane_occupancy_8_15",
        "vm_tx_lane_occupancy_16_plus",
        "vm_tx_retained_buf_frames",
        "vm_tx_ring_buf_frames",
        "vm_tx_host_released_retained_frames",
        "vm_tx_retained_tail_early_commit_calls",
        "vm_tx_retained_tail_early_commit_lanes",
        "vm_tx_retained_tail_early_commit_frames",
        "vm_tx_retained_lease_blocked_ring_frames",
        "vm_tx_staged_handoff_calls",
        "vm_tx_staged_handoff_frames",
        "vm_tx_staged_retained_ref_frames",
        "vm_tx_staged_leased_ring_frames",
        "vm_tx_staged_owned_ring_frames",
        "vm_tx_staged_owned_inline_frames",
        "vm_tx_staged_owned_heap_frames",
        "vm_tx_global_staged_passes",
        "vm_tx_global_staged_full_passes",
        "vm_tx_global_staged_frames",
        "vm_tx_global_staged_sources",
        "vm_tx_global_staged_max_frames",
        "vm_tx_retained_sweep_rounds",
        "vm_tx_retained_sweep_multi_round_passes",
        "vm_tx_retained_sweep_max_rounds",
        "timing_source_drain_calls",
        "timing_source_drain_cycles",
        "timing_route_calls",
        "timing_route_cycles",
        "timing_route_target_lookup_calls",
        "timing_route_target_lookup_cycles",
        "timing_route_rx_lane_select_calls",
        "timing_route_rx_lane_select_cycles",
        "timing_route_direct_queue_calls",
        "timing_route_direct_queue_cycles",
        "timing_route_direct_flush_calls",
        "timing_route_direct_flush_cycles",
        "timing_rx_flush_calls",
        "timing_rx_flush_cycles",
        "timing_release_calls",
        "timing_release_cycles",
        "vm_tx_callback_calls",
        "local_target_direct_lane_batch_flushes",
        "local_target_direct_lane_batch_frames",
        "local_target_direct_lane_batch_fallbacks",
        "local_target_direct_lane_batch_end_flushes",
        "local_target_direct_lane_batch_end_frames",
        "local_target_direct_lane_batch_target_switch_flushes",
        "local_target_direct_lane_batch_target_switch_frames",
        "local_target_direct_lane_batch_fallback_flushes",
        "local_target_direct_lane_batch_fallback_frames",
        "local_target_direct_lane_batch_broadcast_flushes",
        "local_target_direct_lane_batch_broadcast_frames",
        "local_target_direct_lane_batch_lane_full_flushes",
        "local_target_direct_lane_batch_lane_full_frames",
        "vm_tx_callback_full_flushes",
        "vm_tx_callback_frames",
        "vm_tx_callback_max_frames",
        "vm_tx_callback_tcp_data_frames",
        "vm_tx_callback_tcp_control_frames",
        "vm_tx_callback_non_tcp_frames",
        "vm_tx_callback_tcp_data_batches",
        "vm_tx_callback_tcp_data_max_frames",
        "vm_tx_tail_commit_calls",
        "vm_tx_tail_commit_lanes",
        "vm_tx_frames",
        "vm_rx_frames",
        "vm_tx_bytes",
        "vm_rx_bytes",
        "local_switch_frames",
        "local_switch_bytes",
        "local_ip_target_candidates",
        "local_ip_target_hits",
        "local_ip_target_misses",
        "local_ip_target_mac_mismatches",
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
        "external_tx_redundant_ack_drops",
        "external_tx_purged_frames",
        "external_tx_purged_bytes",
        "dropped_frames",
        "dropped_bytes",
        "wake_callbacks",
        "rx_wake_callbacks",
        "tx_space_wake_callbacks",
        "wake_callbacks_coalesced",
        "rx_wake_suppressed",
        "tx_space_wake_suppressed",
        "rx_wake_fast_suppressed",
        "rx_wake_active_suppressed",
        "tx_space_wake_active_suppressed",
        "rx_wake_zero_core",
        "tx_space_wake_zero_core",
        "wake_interest_invalid_snapshots",
        "progress_requests",
        "progress_rx_requests",
        "progress_tx_space_requests",
        "progress_requests_coalesced",
        "inline_progress_publications",
        "inline_progress_lane_publications",
        "inline_progress_global_fallback_publications",
        "inline_progress_packet_rx_publications",
        "inline_progress_packet_tx_space_publications",
        "inline_progress_invalid_snapshots",
        "rx_progress_nonempty_suppressed",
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
        "local_target_batch_flushes",
        "local_target_batch_full_flushes",
        "local_target_batch_target_overflows",
        "local_target_batch_frames",
        "local_target_batch_max_frames",
        "local_target_batch_1",
        "local_target_batch_2_3",
        "local_target_batch_4_7",
        "local_target_batch_8_15",
        "local_target_batch_16_plus",
        "local_target_batch_tcp_data_frames",
        "local_target_batch_tcp_control_frames",
        "local_target_batch_non_tcp_frames",
        "local_target_batch_tcp_data_batches",
        "local_target_batch_tcp_data_max_frames",
        "rx_batch_calls",
        "rx_batch_frames",
        "rx_batch_max",
        "rx_batch_1",
        "rx_batch_2_3",
        "rx_batch_4_7",
        "rx_batch_8_15",
        "rx_batch_16_plus",
        "rx_backend_lock_acquires",
        "rx_backend_lock_zero_delivery",
        "rx_backend_lock_lane_flushes",
        "rx_staged_lane_flushes",
        "rx_staged_head_publishes",
        "rx_staged_head_publish_failures",
        "rx_staged_published_frames",
        "rx_lane_batch_full_flushes",
        "rx_release_scans",
        "rx_release_scan_skips",
        "external_copied_frames",
        "external_copied_bytes",
        "external_tx_pool_hits",
        "external_tx_pool_misses",
        "external_tx_pool_grows",
        "external_tx_pool_returns",
        "external_tx_pool_drops",
        "external_tx_pool_high_water",
        "local_rx_retry_enqueued_frames",
        "local_rx_retry_copied_frames",
        "local_rx_retry_copied_bytes",
        "local_rx_retry_delivered_frames",
        "local_rx_retry_dropped_frames",
        "local_rx_retry_purged_frames",
        "local_rx_retry_high_water",
        "local_rx_retry_pool_hits",
        "local_rx_retry_pool_misses",
        "local_rx_retry_pool_grows",
        "local_rx_retry_pool_returns",
        "local_rx_retry_pool_drops",
        "local_rx_retry_pool_high_water",
        "flow_hint_valid_frames",
        "flow_hint_bad_frames",
        "flow_hint_missing_frames",
        "flow_hint_cached_frames",
        "flow_state_hits",
        "flow_state_new_syn",
        "flow_state_hash_fallback",
        "flow_state_fixed_table_frames",
        "flow_state_high_water",
        "flow_state_evictions",
        "vm_rx_copied_frames",
        "vm_rx_copied_bytes",
        "local_rx_copied_frames",
        "local_rx_copied_bytes",
        "external_rx_copied_frames",
        "external_rx_copied_bytes",
        "external_tx_borrowed_direct_frames",
        "external_tx_borrowed_direct_bytes",
        "external_tx_borrowed_direct_bursts",
        "external_tx_borrowed_direct_partial_bursts",
    ];
    let absolute_keys = [
        "vm_tx_max_burst",
        "vm_poll_order_max_entries",
        "external_tx_queue_high_water",
        "external_tx_max_burst",
        "rx_batch_max",
        "vm_tx_callback_max_frames",
        "vm_tx_callback_tcp_data_max_frames",
        "local_target_batch_max_frames",
        "local_target_batch_tcp_data_max_frames",
        "external_tx_pool_high_water",
        "local_rx_retry_high_water",
        "local_rx_retry_pool_high_water",
        "flow_state_high_water",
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
    for key in [
        "rx_buffer_releases",
        "rx_buffer_release_invalid",
        "rx_buffer_free_empty",
    ] {
        map.insert(
            format!("guest_{key}"),
            json!(
                packet_vm_status_stat(after, key)
                    .saturating_sub(packet_vm_status_stat(before, key))
            ),
        );
    }
    for key in [
        "rx_lane_delivered_frames",
        "external_rx_lane_delivered_frames",
        "local_rx_lane_delivered_frames",
        "flow_lane_assignments",
    ] {
        insert_lane_array_delta(
            &mut map,
            key,
            saturating_array_delta(
                &packet_array_stat(before, key),
                &packet_array_stat(after, key),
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
        "lane_publications",
        "global_fallback_publications",
        "packet_rx_lane_publications",
        "packet_tx_space_lane_publications",
        "packet_timer_lane_publications",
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

fn runtime_congestion_delta(before: &Value, after: &Value) -> Value {
    let keys = [
        "observations",
        "packet_rx_observations",
        "packet_tx_backpressure_observations",
        "packet_timeshare_preempt_progress_suppressed",
        "runtime_timeshare_preempt_candidates",
        "runtime_timeshare_preempt_not_ready",
        "runtime_timeshare_preempt_requests",
        "runtime_timeshare_preempt_sent",
        "runtime_timeshare_preempt_rate_limited",
        "runtime_timeshare_preempt_outstanding",
        "runtime_timeshare_preempt_completions",
        "runtime_timeshare_preempt_completion_sum_ns",
        "runtime_timeshare_preempt_completion_max_ns",
        "runtime_timeshare_coop_requests",
        "runtime_timeshare_coop_waits",
        "runtime_timeshare_coop_completions",
        "runtime_timeshare_coop_fallbacks",
        "fast_rewake_eligible",
        "fast_rewake_taken",
        "fast_rewake_missed_no_recent_yield",
        "fast_rewake_missed_core_busy",
        "packet_parked_executor_busy_lane_active_suppressed",
    ];
    let absolute_keys = ["runtime_timeshare_preempt_completion_max_ns"];
    let mut map = serde_json::Map::new();
    for key in keys {
        let value = if absolute_keys.contains(&key) {
            runtime_congestion_stat(after, key)
        } else {
            runtime_congestion_stat(after, key).saturating_sub(runtime_congestion_stat(before, key))
        };
        map.insert(key.to_string(), json!(value));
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
        "rx_scratch_copied_frames",
        "rx_scratch_copied_bytes",
        "rx_borrowed_frames",
        "rx_borrowed_bytes",
        "rx_borrowed_bursts",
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
        "tx_mbuf_copy_attempted_frames",
        "tx_mbuf_copy_attempted_bytes",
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
        "runtime_congestion": runtime_congestion_delta(before, after),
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

fn record_phase_delta_with_usage(
    artifacts: &mut RunArtifacts,
    mode: &str,
    flow: &str,
    phase: &str,
    before: &Value,
    after: &Value,
    process_usage_delta: ProcessUsageSnapshot,
) {
    artifacts.phase_deltas.push(json!({
        "mode": mode,
        "flow": flow,
        "phase": phase,
        "delta": info_delta(before, after),
        "process_usage_delta": process_usage_delta.to_json(),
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

fn repeat_config_snapshot(runs: &[Value]) -> Value {
    let configs = runs
        .iter()
        .filter_map(|run| run.get("summary").and_then(|summary| summary.get("config")))
        .cloned()
        .collect::<Vec<_>>();
    if configs.is_empty() {
        return Value::Null;
    }
    if configs.iter().all(|config| config == &configs[0]) {
        return configs[0].clone();
    }
    Value::Array(configs)
}

fn append_config_markdown(out: &mut String, config: Option<&Value>) {
    let Some(config) = config.and_then(Value::as_object) else {
        return;
    };
    out.push_str(&format!(
        "- packet_vcpus: {}\n",
        config
            .get("packet_vcpus")
            .and_then(Value::as_u64)
            .unwrap_or(0)
    ));
    out.push_str(&format!(
        "- packet_guaranteed_vcpus: {}\n",
        config
            .get("packet_guaranteed_vcpus")
            .and_then(Value::as_u64)
            .unwrap_or(0)
    ));
    out.push_str(&format!(
        "- packet_spinning_vcpus: {}\n",
        config
            .get("packet_spinning_vcpus")
            .and_then(Value::as_u64)
            .unwrap_or(0)
    ));
    out.push_str(&format!(
        "- packet_priority: {}\n",
        config
            .get("packet_priority")
            .and_then(Value::as_str)
            .unwrap_or("unknown")
    ));
    out.push_str(&format!(
        "- multi_flow_connections: {}\n",
        config
            .get("multi_flow_connections")
            .and_then(Value::as_u64)
            .unwrap_or(0)
    ));
    out.push_str(&format!(
        "- packet_mtu: {}\n",
        config
            .get("packet_mtu")
            .and_then(Value::as_u64)
            .unwrap_or(NORMAL_MTU)
    ));
    out.push_str(&format!(
        "- packet_jumbo_frame: {}\n",
        config
            .get("packet_jumbo_frame")
            .and_then(Value::as_str)
            .unwrap_or("unknown")
    ));
    out.push_str(&format!(
        "- throughput_payload_mode: {}\n",
        config
            .get("throughput_payload_mode")
            .and_then(Value::as_str)
            .unwrap_or("unknown")
    ));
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
    "vm_poll_order_rebuilds",
    "vm_poll_order_entries",
    "vm_poll_order_max_entries",
    "vm_tx_source_visits",
    "vm_tx_zero_frame_source_visits",
    "vm_tx_zero_active_mask_source_visits",
    "vm_tx_fast_empty_source_skips",
    "vm_tx_nonempty_source_passes",
    "vm_tx_single_nonempty_source_passes",
    "vm_tx_multi_nonempty_source_passes",
    "vm_tx_nonempty_sources_per_pass",
    "vm_tx_max_nonempty_sources_per_pass",
    "vm_tx_drain_lane_scans",
    "vm_tx_drain_empty_lane_scans",
    "vm_tx_drain_nonempty_lane_scans",
    "vm_tx_drain_nonempty_calls",
    "vm_tx_budget_exhausted",
    "vm_tx_max_burst",
    "vm_tx_drain_burst_1",
    "vm_tx_drain_burst_2_3",
    "vm_tx_drain_burst_4_7",
    "vm_tx_drain_burst_8_15",
    "vm_tx_drain_burst_16_plus",
    "vm_tx_active_mask_1",
    "vm_tx_active_mask_2_3",
    "vm_tx_active_mask_4_7",
    "vm_tx_active_mask_8_plus",
    "vm_tx_lane_occupancy_1",
    "vm_tx_lane_occupancy_2_3",
    "vm_tx_lane_occupancy_4_7",
    "vm_tx_lane_occupancy_8_15",
    "vm_tx_lane_occupancy_16_plus",
    "vm_tx_retained_buf_frames",
    "vm_tx_ring_buf_frames",
    "vm_tx_host_released_retained_frames",
    "vm_tx_retained_tail_early_commit_calls",
    "vm_tx_retained_tail_early_commit_lanes",
    "vm_tx_retained_tail_early_commit_frames",
    "vm_tx_retained_lease_blocked_ring_frames",
    "vm_tx_staged_handoff_calls",
    "vm_tx_staged_handoff_frames",
    "vm_tx_staged_retained_ref_frames",
    "vm_tx_staged_leased_ring_frames",
    "vm_tx_staged_owned_ring_frames",
    "vm_tx_staged_owned_inline_frames",
    "vm_tx_staged_owned_heap_frames",
    "vm_tx_global_staged_passes",
    "vm_tx_global_staged_full_passes",
    "vm_tx_global_staged_frames",
    "vm_tx_global_staged_sources",
    "vm_tx_global_staged_max_frames",
    "vm_tx_retained_sweep_rounds",
    "vm_tx_retained_sweep_multi_round_passes",
    "vm_tx_retained_sweep_max_rounds",
    "timing_source_drain_calls",
    "timing_source_drain_cycles",
    "timing_route_calls",
    "timing_route_cycles",
    "timing_route_target_lookup_calls",
    "timing_route_target_lookup_cycles",
    "timing_route_rx_lane_select_calls",
    "timing_route_rx_lane_select_cycles",
    "timing_route_direct_queue_calls",
    "timing_route_direct_queue_cycles",
    "timing_route_direct_flush_calls",
    "timing_route_direct_flush_cycles",
    "timing_rx_flush_calls",
    "timing_rx_flush_cycles",
    "timing_release_calls",
    "timing_release_cycles",
    "vm_tx_callback_calls",
    "local_target_direct_lane_batch_flushes",
    "local_target_direct_lane_batch_frames",
    "local_target_direct_lane_batch_fallbacks",
    "local_target_direct_lane_batch_end_flushes",
    "local_target_direct_lane_batch_end_frames",
    "local_target_direct_lane_batch_target_switch_flushes",
    "local_target_direct_lane_batch_target_switch_frames",
    "local_target_direct_lane_batch_fallback_flushes",
    "local_target_direct_lane_batch_fallback_frames",
    "local_target_direct_lane_batch_broadcast_flushes",
    "local_target_direct_lane_batch_broadcast_frames",
    "local_target_direct_lane_batch_lane_full_flushes",
    "local_target_direct_lane_batch_lane_full_frames",
    "vm_tx_callback_full_flushes",
    "vm_tx_callback_frames",
    "vm_tx_callback_max_frames",
    "vm_tx_callback_tcp_data_frames",
    "vm_tx_callback_tcp_control_frames",
    "vm_tx_callback_non_tcp_frames",
    "vm_tx_callback_tcp_data_batches",
    "vm_tx_callback_tcp_data_max_frames",
    "vm_tx_tail_commit_calls",
    "vm_tx_tail_commit_lanes",
    "vm_tx_frames",
    "vm_tx_bytes",
    "vm_rx_bytes",
    "local_switch_bytes",
    "local_ip_target_candidates",
    "local_ip_target_hits",
    "local_ip_target_misses",
    "local_ip_target_mac_mismatches",
    "external_rx_bytes",
    "external_tx_bytes",
    "external_tx_drain_nonempty_calls",
    "external_tx_budget_exhausted",
    "external_tx_max_burst",
    "external_tx_redundant_ack_drops",
    "external_tx_purged_frames",
    "external_tx_purged_bytes",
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
    "inline_progress_publications",
    "inline_progress_lane_publications",
    "inline_progress_global_fallback_publications",
    "inline_progress_packet_rx_publications",
    "inline_progress_packet_tx_space_publications",
    "inline_progress_invalid_snapshots",
    "rx_progress_nonempty_suppressed",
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
    "local_target_batch_flushes",
    "local_target_batch_full_flushes",
    "local_target_batch_target_overflows",
    "local_target_batch_frames",
    "local_target_batch_max_frames",
    "local_target_batch_1",
    "local_target_batch_2_3",
    "local_target_batch_4_7",
    "local_target_batch_8_15",
    "local_target_batch_16_plus",
    "local_target_batch_tcp_data_frames",
    "local_target_batch_tcp_control_frames",
    "local_target_batch_non_tcp_frames",
    "local_target_batch_tcp_data_batches",
    "local_target_batch_tcp_data_max_frames",
    "rx_batch_calls",
    "rx_batch_frames",
    "rx_batch_max",
    "rx_batch_1",
    "rx_batch_2_3",
    "rx_batch_4_7",
    "rx_batch_8_15",
    "rx_batch_16_plus",
    "rx_backend_lock_acquires",
    "rx_backend_lock_zero_delivery",
    "rx_backend_lock_lane_flushes",
    "rx_staged_lane_flushes",
    "rx_staged_head_publishes",
    "rx_staged_head_publish_failures",
    "rx_staged_published_frames",
    "rx_lane_batch_full_flushes",
    "rx_wake_fast_suppressed",
    "rx_release_scans",
    "rx_release_scan_skips",
    "external_copied_frames",
    "external_copied_bytes",
    "external_tx_pool_hits",
    "external_tx_pool_misses",
    "external_tx_pool_grows",
    "external_tx_pool_returns",
    "external_tx_pool_drops",
    "external_tx_pool_high_water",
    "local_rx_retry_enqueued_frames",
    "local_rx_retry_copied_frames",
    "local_rx_retry_copied_bytes",
    "local_rx_retry_delivered_frames",
    "local_rx_retry_dropped_frames",
    "local_rx_retry_purged_frames",
    "local_rx_retry_high_water",
    "local_rx_retry_pool_hits",
    "local_rx_retry_pool_misses",
    "local_rx_retry_pool_grows",
    "local_rx_retry_pool_returns",
    "local_rx_retry_pool_drops",
    "local_rx_retry_pool_high_water",
    "flow_hint_valid_frames",
    "flow_hint_bad_frames",
    "flow_hint_missing_frames",
    "flow_hint_cached_frames",
    "flow_state_hits",
    "flow_state_new_syn",
    "flow_state_hash_fallback",
    "flow_state_fixed_table_frames",
    "flow_state_high_water",
    "flow_state_evictions",
    "rx_lane_delivered_frames_total",
    "rx_lane_delivered_frames_active_lanes",
    "rx_lane_delivered_frames_max_lane",
    "rx_lane_delivered_frames_min_nonzero_lane",
    "external_rx_lane_delivered_frames_total",
    "external_rx_lane_delivered_frames_active_lanes",
    "external_rx_lane_delivered_frames_max_lane",
    "external_rx_lane_delivered_frames_min_nonzero_lane",
    "local_rx_lane_delivered_frames_total",
    "local_rx_lane_delivered_frames_active_lanes",
    "local_rx_lane_delivered_frames_max_lane",
    "local_rx_lane_delivered_frames_min_nonzero_lane",
    "flow_lane_assignments_total",
    "flow_lane_assignments_active_lanes",
    "flow_lane_assignments_max_lane",
    "flow_lane_assignments_min_nonzero_lane",
    "vm_rx_copied_frames",
    "vm_rx_copied_bytes",
    "local_rx_copied_frames",
    "local_rx_copied_bytes",
    "external_rx_copied_frames",
    "external_rx_copied_bytes",
    "external_tx_borrowed_direct_frames",
    "external_tx_borrowed_direct_bytes",
    "external_tx_borrowed_direct_bursts",
    "external_tx_borrowed_direct_partial_bursts",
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
    "guest_tx_publish_permit_acquires",
    "guest_tx_publish_permit_busy",
    "guest_tx_publish_permit_frames",
    "guest_tx_publish_permit_max_frames",
    "guest_tx_active_mark_calls",
    "guest_tx_active_mark_already_set",
    "guest_tx_active_mark_sets",
    "guest_tx_retained_alloc_attempts",
    "guest_tx_retained_alloc_successes",
    "guest_tx_retained_alloc_misses",
    "guest_tx_retained_release_scans",
    "guest_try_send_retained_frames",
    "guest_try_send_retained_max_frames",
    "guest_try_send_queued_frames",
    "guest_try_send_queued_max_frames",
    "guest_flush_tx_calls",
    "guest_flush_tx_frames",
    "guest_flush_tx_max_frames",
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
    "guest_runtime_yield_checkpoint_requests",
    "guest_runtime_yield_checkpoint_wrong_owner",
    "guest_runtime_yield_checkpoint_no_source",
    "guest_runtime_yield_checkpoint_no_progress",
    "guest_runtime_yield_checkpoint_completed",
    "guest_runtime_yield_checkpoint_post_progress_no_request",
    "guest_runtime_yield_checkpoint_owner_missing",
    "guest_readiness_wake_one_signals",
    "guest_readiness_wake_all_signals",
    "guest_rx_dispatch_calls",
    "guest_rx_dispatch_frames",
    "guest_rx_dispatch_drops",
    "guest_rx_dispatch_contention",
    "guest_rx_dispatch_arp_fanout",
    "guest_rx_slot_copied_frames",
    "guest_rx_slot_copied_bytes",
    "guest_tcp_rx_payload_copied_chunks",
    "guest_tcp_rx_payload_copied_bytes",
    "guest_tcp_app_rx_copied_chunks",
    "guest_tcp_app_rx_copied_bytes",
    "guest_tcp_tx_payload_copied_chunks",
    "guest_tcp_tx_payload_copied_bytes",
    "guest_tcp_tx_frame_render_copied_chunks",
    "guest_tcp_tx_frame_render_copied_bytes",
    "guest_tcp_rx_ip_checksum_unnecessary",
    "guest_tcp_rx_tcp_checksum_unnecessary",
    "guest_tcp_mbuf_pool_hits",
    "guest_tcp_mbuf_pool_misses",
    "guest_tcp_mbuf_pool_recycles",
    "guest_tcp_mbuf_pool_drops",
    "guest_tcp_mbuf_pool_free_high_water",
    "guest_tcp_rxq_high_water",
    "guest_tcp_rx_ooo_high_water",
    "guest_tcp_pending_tx_high_water",
    "guest_tcp_tx_inflight_high_water",
    "guest_tcp_tx_remote_window_high_water",
    "guest_tcp_tx_write_budget_high_water",
    "guest_tcp_tx_window_limited",
    "guest_tcp_tx_stack_limited",
    "guest_tcp_tx_zero_write_budget",
    "guest_tcp_ack_data_frames",
    "guest_tcp_ack_pure_immediate",
    "guest_tcp_ack_pure_delayed_threshold",
    "guest_tcp_ack_pure_delayed_timer",
    "guest_tcp_ack_pure_window_update",
    "guest_tcp_ack_pure_zero_window_probe",
    "guest_tcp_ack_control_frames",
    "guest_tcp_ack_pure_other",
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

const REPEAT_RUNTIME_CONGESTION_KEYS: &[&str] = &[
    "observations",
    "packet_rx_observations",
    "packet_tx_backpressure_observations",
    "packet_timeshare_preempt_progress_suppressed",
    "runtime_timeshare_preempt_candidates",
    "runtime_timeshare_preempt_not_ready",
    "runtime_timeshare_preempt_requests",
    "runtime_timeshare_preempt_sent",
    "runtime_timeshare_preempt_rate_limited",
    "runtime_timeshare_preempt_outstanding",
    "runtime_timeshare_preempt_completions",
    "runtime_timeshare_preempt_completion_sum_ns",
    "runtime_timeshare_preempt_completion_max_ns",
    "runtime_timeshare_coop_requests",
    "runtime_timeshare_coop_waits",
    "runtime_timeshare_coop_completions",
    "runtime_timeshare_coop_fallbacks",
    "fast_rewake_eligible",
    "fast_rewake_taken",
    "fast_rewake_missed_no_recent_yield",
    "fast_rewake_missed_core_busy",
    "packet_parked_executor_busy_lane_active_suppressed",
];

const REPEAT_DPDK_KEYS: &[&str] = &[
    "rx_frames",
    "rx_bytes",
    "rx_bursts",
    "rx_empty_bursts",
    "rx_full_bursts",
    "rx_max_burst",
    "rx_scratch_copied_frames",
    "rx_scratch_copied_bytes",
    "rx_borrowed_frames",
    "rx_borrowed_bytes",
    "rx_borrowed_bursts",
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
    "tx_mbuf_copy_attempted_frames",
    "tx_mbuf_copy_attempted_bytes",
];

const REPEAT_PROCESS_USAGE_KEYS: &[&str] = &[
    "user_time_us",
    "system_time_us",
    "minor_faults",
    "major_faults",
    "voluntary_ctxt_switches",
    "involuntary_ctxt_switches",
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

const PACKET_COPY_RATIO_KEYS: &[&str] = &[
    "vm_rx_copied_bytes",
    "local_rx_copied_bytes",
    "external_rx_copied_bytes",
    "external_copied_bytes",
    "local_rx_retry_copied_bytes",
    "guest_rx_slot_copied_bytes",
    "guest_tcp_rx_payload_copied_bytes",
    "guest_tcp_app_rx_copied_bytes",
    "guest_tcp_tx_payload_copied_bytes",
    "guest_tcp_tx_frame_render_copied_bytes",
];

const PACKET_TOTAL_COPY_RATIO_KEYS: &[&str] = &[
    "vm_rx_copied_bytes",
    "external_copied_bytes",
    "local_rx_retry_copied_bytes",
    "guest_rx_slot_copied_bytes",
    "guest_tcp_rx_payload_copied_bytes",
    "guest_tcp_app_rx_copied_bytes",
    "guest_tcp_tx_payload_copied_bytes",
    "guest_tcp_tx_frame_render_copied_bytes",
];

const DPDK_COPY_RATIO_KEYS: &[&str] = &["rx_scratch_copied_bytes", "tx_mbuf_copy_attempted_bytes"];

fn ratio_to_delivered(bytes: u64, delivered_bytes: u64) -> f64 {
    if delivered_bytes == 0 {
        0.0
    } else {
        bytes as f64 / delivered_bytes as f64
    }
}

fn throughput_direction_for_phase(phase: &str) -> Option<&'static str> {
    if phase.contains("upload") {
        Some("upload")
    } else if phase.contains("download") {
        Some("download")
    } else {
        None
    }
}

fn throughput_bytes_for_phase(summary: &Value, mode: &str, flow: &str, phase: &str) -> u64 {
    let direction = throughput_direction_for_phase(phase);
    if direction.is_none() && !phase.contains("throughput") {
        return 0;
    }
    summary
        .get("throughput")
        .and_then(Value::as_array)
        .map(|rows| {
            rows.iter()
                .filter(|row| row["mode"].as_str() == Some(mode))
                .filter(|row| row["flow"].as_str() == Some(flow))
                .filter(|row| direction.is_none() || row["direction"].as_str() == direction)
                .filter_map(|row| row["bytes"].as_u64())
                .fold(0u64, u64::saturating_add)
        })
        .unwrap_or(0)
}

fn build_copy_ratio_rows(summary: &Value) -> Vec<Value> {
    let Some(rows) = summary.get("phase_deltas").and_then(Value::as_array) else {
        return Vec::new();
    };
    rows.iter()
        .filter_map(|row| {
            let mode = row["mode"].as_str().unwrap_or("");
            let flow = row["flow"].as_str().unwrap_or("");
            let phase = row["phase"].as_str().unwrap_or("");
            let delivered_bytes = throughput_bytes_for_phase(summary, mode, flow, phase);
            if delivered_bytes == 0 {
                return None;
            }

            let packet = &row["delta"]["packet_service"];
            let dpdk = &row["delta"]["dpdk"];
            let mut packet_map = serde_json::Map::new();
            let mut dpdk_map = serde_json::Map::new();
            let mut total_known_copy_bytes = 0u64;

            for key in PACKET_COPY_RATIO_KEYS {
                let bytes = packet[*key].as_u64().unwrap_or(0);
                if PACKET_TOTAL_COPY_RATIO_KEYS.contains(key) {
                    total_known_copy_bytes = total_known_copy_bytes.saturating_add(bytes);
                }
                packet_map.insert((*key).to_string(), json!(bytes));
                packet_map.insert(
                    format!("{key}_per_delivered_byte"),
                    json!(ratio_to_delivered(bytes, delivered_bytes)),
                );
            }

            for key in DPDK_COPY_RATIO_KEYS {
                let bytes = dpdk[*key].as_u64().unwrap_or(0);
                total_known_copy_bytes = total_known_copy_bytes.saturating_add(bytes);
                dpdk_map.insert((*key).to_string(), json!(bytes));
                dpdk_map.insert(
                    format!("{key}_per_delivered_byte"),
                    json!(ratio_to_delivered(bytes, delivered_bytes)),
                );
            }

            let borrowed_tx = packet["external_tx_borrowed_direct_bytes"]
                .as_u64()
                .unwrap_or(0);
            Some(json!({
                "mode": mode,
                "flow": flow,
                "phase": phase,
                "delivered_bytes": delivered_bytes,
                "packet_service": packet_map,
                "dpdk": dpdk_map,
                "total_known_copy_bytes": total_known_copy_bytes,
                "total_known_copy_bytes_per_delivered_byte": ratio_to_delivered(
                    total_known_copy_bytes,
                    delivered_bytes,
                ),
                "external_tx_borrowed_direct_bytes": borrowed_tx,
                "external_tx_borrowed_direct_bytes_per_delivered_byte": ratio_to_delivered(
                    borrowed_tx,
                    delivered_bytes,
                ),
            }))
        })
        .collect()
}

fn collect_copy_ratio_metrics(
    row: &Value,
    groups: &mut BTreeMap<(String, String, String, String, String), Vec<f64>>,
) {
    let mode = row["mode"].as_str().unwrap_or("").to_string();
    let flow = row["flow"].as_str().unwrap_or("").to_string();
    let phase = row["phase"].as_str().unwrap_or("").to_string();

    for key in [
        "total_known_copy_bytes_per_delivered_byte",
        "external_tx_borrowed_direct_bytes_per_delivered_byte",
    ] {
        if let Some(value) = row[key].as_f64() {
            groups
                .entry((
                    mode.clone(),
                    flow.clone(),
                    phase.clone(),
                    "total".to_string(),
                    key.to_string(),
                ))
                .or_default()
                .push(value);
        }
    }

    for section in ["packet_service", "dpdk"] {
        if let Some(metrics) = row.get(section).and_then(Value::as_object) {
            for (key, value) in metrics {
                if !key.ends_with("_per_delivered_byte") {
                    continue;
                }
                if let Some(value) = value.as_f64() {
                    groups
                        .entry((
                            mode.clone(),
                            flow.clone(),
                            phase.clone(),
                            section.to_string(),
                            key.clone(),
                        ))
                        .or_default()
                        .push(value);
                }
            }
        }
    }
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
    let mut phase_runtime_congestion_groups: BTreeMap<(String, String, String, String), Vec<u64>> =
        BTreeMap::new();
    let mut phase_dpdk_groups: BTreeMap<(String, String, String, String), Vec<u64>> =
        BTreeMap::new();
    let mut phase_process_groups: BTreeMap<(String, String, String, String), Vec<u64>> =
        BTreeMap::new();
    let mut copy_ratio_groups: BTreeMap<(String, String, String, String, String), Vec<f64>> =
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
                let runtime_congestion = &row["delta"]["runtime_congestion"];
                for key in REPEAT_RUNTIME_CONGESTION_KEYS {
                    if let Some(value) = runtime_congestion.get(*key).and_then(Value::as_u64) {
                        phase_runtime_congestion_groups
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
                if let Some(process) = row.get("process_usage_delta") {
                    for key in REPEAT_PROCESS_USAGE_KEYS {
                        if let Some(value) = process.get(*key).and_then(Value::as_u64) {
                            phase_process_groups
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
        if let Some(rows) = summary.get("copy_ratios").and_then(Value::as_array) {
            for row in rows {
                collect_copy_ratio_metrics(row, &mut copy_ratio_groups);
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
    phase_deltas.extend(phase_runtime_congestion_groups.into_iter().map(
        |((mode, flow, phase, key), mut values)| {
            json!({
                "mode": mode,
                "flow": flow,
                "phase": phase,
                "section": "runtime_congestion",
                "key": key,
                "runs": values.len(),
                "stats": u64_distribution(&mut values),
            })
        },
    ));
    phase_deltas.extend(phase_process_groups.into_iter().map(
        |((mode, flow, phase, key), mut values)| {
            json!({
                "mode": mode,
                "flow": flow,
                "phase": phase,
                "section": "process_usage",
                "key": key,
                "runs": values.len(),
                "stats": u64_distribution(&mut values),
            })
        },
    ));
    let copy_ratios = copy_ratio_groups
        .into_iter()
        .map(|((mode, flow, phase, section, key), mut values)| {
            json!({
                "mode": mode,
                "flow": flow,
                "phase": phase,
                "section": section,
                "key": key,
                "runs": values.len(),
                "stats": f64_distribution(&mut values),
            })
        })
        .collect::<Vec<_>>();

    let profile_values = runs
        .iter()
        .filter_map(|run| run["summary"].get("profile").and_then(Value::as_bool))
        .collect::<Vec<_>>();
    let profile = profile_values.iter().copied().any(|enabled| enabled);
    let profile_consistent = profile_values.len() == runs.len()
        && profile_values.iter().all(|enabled| *enabled == profile);

    let mut summary = json!({
        "run_count": runs.len(),
        "profile": profile,
        "profile_consistent": profile_consistent,
        "config": repeat_config_snapshot(runs),
        "runs": runs,
        "rtt": rtt,
        "throughput": throughput,
        "host_io": host_io,
        "zero_core": zero_core,
        "packet_deltas": packet_deltas,
        "phase_deltas": phase_deltas,
        "copy_ratios": copy_ratios,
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
    let profile = summary
        .get("profile")
        .and_then(Value::as_bool)
        .unwrap_or(false);
    let profile_consistent = summary
        .get("profile_consistent")
        .and_then(Value::as_bool)
        .unwrap_or(false);
    out.push_str(&format!(
        "- profile: {}{}\n",
        if profile { "enabled" } else { "disabled" },
        if profile_consistent {
            ""
        } else {
            " (mixed or unknown)"
        }
    ));
    append_config_markdown(&mut out, summary.get("config"));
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
                    | "rx_wake_fast_suppressed"
                    | "rx_wake_active_suppressed"
                    | "tx_space_wake_active_suppressed"
                    | "rx_wake_zero_core"
                    | "tx_space_wake_zero_core"
                    | "vm_poll_order_rebuilds"
                    | "vm_poll_order_entries"
                    | "vm_poll_order_max_entries"
                    | "vm_tx_source_visits"
                    | "vm_tx_zero_frame_source_visits"
                    | "vm_tx_zero_active_mask_source_visits"
                    | "vm_tx_fast_empty_source_skips"
                    | "vm_tx_nonempty_source_passes"
                    | "vm_tx_single_nonempty_source_passes"
                    | "vm_tx_multi_nonempty_source_passes"
                    | "vm_tx_nonempty_sources_per_pass"
                    | "vm_tx_max_nonempty_sources_per_pass"
                    | "vm_tx_drain_lane_scans"
                    | "vm_tx_drain_empty_lane_scans"
                    | "vm_tx_drain_nonempty_lane_scans"
                    | "vm_tx_drain_nonempty_calls"
                    | "vm_tx_frames"
                    | "vm_tx_drain_burst_1"
                    | "vm_tx_drain_burst_2_3"
                    | "vm_tx_drain_burst_4_7"
                    | "vm_tx_drain_burst_8_15"
                    | "vm_tx_drain_burst_16_plus"
                    | "vm_tx_active_mask_1"
                    | "vm_tx_active_mask_2_3"
                    | "vm_tx_active_mask_4_7"
                    | "vm_tx_active_mask_8_plus"
                    | "vm_tx_lane_occupancy_1"
                    | "vm_tx_lane_occupancy_2_3"
                    | "vm_tx_lane_occupancy_4_7"
                    | "vm_tx_lane_occupancy_8_15"
                    | "vm_tx_lane_occupancy_16_plus"
                    | "vm_tx_retained_buf_frames"
                    | "vm_tx_ring_buf_frames"
                    | "vm_tx_host_released_retained_frames"
                    | "vm_tx_retained_tail_early_commit_calls"
                    | "vm_tx_retained_tail_early_commit_lanes"
                    | "vm_tx_retained_tail_early_commit_frames"
                    | "vm_tx_retained_lease_blocked_ring_frames"
                    | "vm_tx_staged_handoff_calls"
                    | "vm_tx_staged_handoff_frames"
                    | "vm_tx_staged_retained_ref_frames"
                    | "vm_tx_staged_leased_ring_frames"
                    | "vm_tx_staged_owned_ring_frames"
                    | "vm_tx_staged_owned_inline_frames"
                    | "vm_tx_staged_owned_heap_frames"
                    | "vm_tx_global_staged_passes"
                    | "vm_tx_global_staged_full_passes"
                    | "vm_tx_global_staged_frames"
                    | "vm_tx_global_staged_sources"
                    | "vm_tx_global_staged_max_frames"
                    | "vm_tx_retained_sweep_rounds"
                    | "vm_tx_retained_sweep_multi_round_passes"
                    | "vm_tx_retained_sweep_max_rounds"
                    | "timing_source_drain_calls"
                    | "timing_source_drain_cycles"
                    | "timing_route_calls"
                    | "timing_route_cycles"
                    | "timing_route_target_lookup_calls"
                    | "timing_route_target_lookup_cycles"
                    | "timing_route_rx_lane_select_calls"
                    | "timing_route_rx_lane_select_cycles"
                    | "timing_route_direct_queue_calls"
                    | "timing_route_direct_queue_cycles"
                    | "timing_route_direct_flush_calls"
                    | "timing_route_direct_flush_cycles"
                    | "timing_rx_flush_calls"
                    | "timing_rx_flush_cycles"
                    | "timing_release_calls"
                    | "timing_release_cycles"
                    | "vm_tx_callback_calls"
                    | "local_target_direct_lane_batch_flushes"
                    | "local_target_direct_lane_batch_frames"
                    | "local_target_direct_lane_batch_fallbacks"
                    | "local_target_direct_lane_batch_end_flushes"
                    | "local_target_direct_lane_batch_end_frames"
                    | "local_target_direct_lane_batch_target_switch_flushes"
                    | "local_target_direct_lane_batch_target_switch_frames"
                    | "local_target_direct_lane_batch_fallback_flushes"
                    | "local_target_direct_lane_batch_fallback_frames"
                    | "local_target_direct_lane_batch_broadcast_flushes"
                    | "local_target_direct_lane_batch_broadcast_frames"
                    | "local_target_direct_lane_batch_lane_full_flushes"
                    | "local_target_direct_lane_batch_lane_full_frames"
                    | "vm_tx_callback_full_flushes"
                    | "vm_tx_callback_frames"
                    | "vm_tx_callback_max_frames"
                    | "vm_tx_callback_tcp_data_frames"
                    | "vm_tx_callback_tcp_control_frames"
                    | "vm_tx_callback_non_tcp_frames"
                    | "vm_tx_callback_tcp_data_batches"
                    | "vm_tx_callback_tcp_data_max_frames"
                    | "vm_tx_tail_commit_calls"
                    | "vm_tx_tail_commit_lanes"
                    | "local_switch_bytes"
                    | "borrowed_local_frames"
                    | "borrowed_local_bytes"
                    | "local_target_batch_flushes"
                    | "local_target_batch_full_flushes"
                    | "local_target_batch_target_overflows"
                    | "local_target_batch_frames"
                    | "local_target_batch_max_frames"
                    | "local_target_batch_1"
                    | "local_target_batch_2_3"
                    | "local_target_batch_4_7"
                    | "local_target_batch_8_15"
                    | "local_target_batch_16_plus"
                    | "local_target_batch_tcp_data_frames"
                    | "local_target_batch_tcp_control_frames"
                    | "local_target_batch_non_tcp_frames"
                    | "local_target_batch_tcp_data_batches"
                    | "local_target_batch_tcp_data_max_frames"
                    | "rx_batch_calls"
                    | "rx_batch_frames"
                    | "rx_batch_max"
                    | "rx_batch_1"
                    | "rx_batch_2_3"
                    | "rx_batch_4_7"
                    | "rx_batch_8_15"
                    | "rx_batch_16_plus"
                    | "rx_backend_lock_acquires"
                    | "rx_backend_lock_zero_delivery"
                    | "rx_backend_lock_lane_flushes"
                    | "rx_lane_batch_full_flushes"
                    | "external_copied_frames"
                    | "external_copied_bytes"
                    | "external_tx_pool_hits"
                    | "external_tx_pool_misses"
                    | "external_tx_pool_returns"
                    | "external_tx_pool_high_water"
                    | "local_rx_retry_copied_frames"
                    | "local_rx_retry_copied_bytes"
                    | "local_rx_retry_pool_hits"
                    | "local_rx_retry_pool_misses"
                    | "local_rx_retry_pool_returns"
                    | "local_rx_retry_pool_high_water"
                    | "flow_hint_valid_frames"
                    | "flow_hint_bad_frames"
                    | "flow_hint_missing_frames"
                    | "flow_hint_cached_frames"
                    | "flow_state_hits"
                    | "flow_state_fixed_table_frames"
                    | "flow_state_evictions"
                    | "flow_lane_assignments_total"
                    | "flow_lane_assignments_active_lanes"
                    | "flow_lane_assignments_max_lane"
                    | "rx_lane_delivered_frames_active_lanes"
                    | "external_rx_lane_delivered_frames_active_lanes"
                    | "local_rx_lane_delivered_frames_active_lanes"
                    | "vm_rx_copied_frames"
                    | "vm_rx_copied_bytes"
                    | "local_rx_copied_frames"
                    | "local_rx_copied_bytes"
                    | "external_rx_copied_frames"
                    | "external_rx_copied_bytes"
                    | "external_tx_borrowed_direct_frames"
                    | "external_tx_borrowed_direct_bytes"
                    | "external_tx_borrowed_direct_bursts"
                    | "external_tx_borrowed_direct_partial_bursts"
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
                    | "guest_tx_publish_permit_acquires"
                    | "guest_tx_publish_permit_busy"
                    | "guest_tx_publish_permit_frames"
                    | "guest_tx_publish_permit_max_frames"
                    | "guest_tx_active_mark_calls"
                    | "guest_tx_active_mark_already_set"
                    | "guest_tx_active_mark_sets"
                    | "guest_tx_retained_alloc_attempts"
                    | "guest_tx_retained_alloc_successes"
                    | "guest_tx_retained_alloc_misses"
                    | "guest_tx_retained_release_scans"
                    | "guest_try_send_retained_frames"
                    | "guest_try_send_retained_max_frames"
                    | "guest_try_send_queued_frames"
                    | "guest_try_send_queued_max_frames"
                    | "guest_flush_tx_calls"
                    | "guest_flush_tx_frames"
                    | "guest_flush_tx_max_frames"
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
                    | "guest_runtime_yield_checkpoint_requests"
                    | "guest_runtime_yield_checkpoint_wrong_owner"
                    | "guest_runtime_yield_checkpoint_no_source"
                    | "guest_runtime_yield_checkpoint_no_progress"
                    | "guest_runtime_yield_checkpoint_completed"
                    | "guest_runtime_yield_checkpoint_post_progress_no_request"
                    | "guest_runtime_yield_checkpoint_owner_missing"
                    | "guest_readiness_wake_one_signals"
                    | "guest_readiness_wake_all_signals"
                    | "guest_rx_dispatch_calls"
                    | "guest_rx_dispatch_frames"
                    | "guest_rx_dispatch_drops"
                    | "guest_rx_dispatch_contention"
                    | "guest_rx_dispatch_arp_fanout"
                    | "guest_rx_slot_copied_frames"
                    | "guest_rx_slot_copied_bytes"
                    | "guest_tcp_rx_payload_copied_chunks"
                    | "guest_tcp_rx_payload_copied_bytes"
                    | "guest_tcp_app_rx_copied_chunks"
                    | "guest_tcp_app_rx_copied_bytes"
                    | "guest_tcp_tx_payload_copied_chunks"
                    | "guest_tcp_tx_payload_copied_bytes"
                    | "guest_tcp_tx_frame_render_copied_chunks"
                    | "guest_tcp_tx_frame_render_copied_bytes"
                    | "guest_tcp_rx_ip_checksum_unnecessary"
                    | "guest_tcp_rx_tcp_checksum_unnecessary"
                    | "guest_tcp_mbuf_pool_hits"
                    | "guest_tcp_mbuf_pool_misses"
                    | "guest_tcp_mbuf_pool_recycles"
                    | "guest_tcp_mbuf_pool_drops"
                    | "guest_tcp_mbuf_pool_free_high_water"
                    | "guest_tcp_rxq_high_water"
                    | "guest_tcp_rx_ooo_high_water"
                    | "guest_tcp_pending_tx_high_water"
                    | "guest_tcp_tx_inflight_high_water"
                    | "guest_tcp_tx_remote_window_high_water"
                    | "guest_tcp_tx_write_budget_high_water"
                    | "guest_tcp_tx_window_limited"
                    | "guest_tcp_tx_stack_limited"
                    | "guest_tcp_tx_zero_write_budget"
                    | "guest_tcp_ack_data_frames"
                    | "guest_tcp_ack_pure_immediate"
                    | "guest_tcp_ack_pure_delayed_threshold"
                    | "guest_tcp_ack_pure_delayed_timer"
                    | "guest_tcp_ack_pure_window_update"
                    | "guest_tcp_ack_pure_zero_window_probe"
                    | "guest_tcp_ack_control_frames"
                    | "guest_tcp_ack_pure_other"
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
                        | "inline_progress_publications"
                        | "inline_progress_lane_publications"
                        | "inline_progress_global_fallback_publications"
                        | "inline_progress_packet_rx_publications"
                        | "inline_progress_packet_tx_space_publications"
                        | "inline_progress_invalid_snapshots"
                        | "rx_progress_nonempty_suppressed"
                        | "flow_hashable_frames"
                        | "flow_unhashable_frames"
                        | "flow_table_recomputes"
                        | "lane_progress_requests"
                        | "lane_progress_rx_requests"
                        | "lane_progress_tx_space_requests"
                        | "fallback_progress_requests"
                        | "zero_core_preferred_wakes"
                        | "vm_poll_order_rebuilds"
                        | "vm_poll_order_entries"
                        | "vm_poll_order_max_entries"
                        | "vm_tx_source_visits"
                        | "vm_tx_zero_frame_source_visits"
                        | "vm_tx_zero_active_mask_source_visits"
                        | "vm_tx_fast_empty_source_skips"
                        | "vm_tx_nonempty_source_passes"
                        | "vm_tx_single_nonempty_source_passes"
                        | "vm_tx_multi_nonempty_source_passes"
                        | "vm_tx_nonempty_sources_per_pass"
                        | "vm_tx_max_nonempty_sources_per_pass"
                        | "vm_tx_drain_lane_scans"
                        | "vm_tx_drain_empty_lane_scans"
                        | "vm_tx_drain_nonempty_lane_scans"
                        | "vm_tx_drain_nonempty_calls"
                        | "vm_tx_frames"
                        | "vm_tx_drain_burst_1"
                        | "vm_tx_drain_burst_2_3"
                        | "vm_tx_drain_burst_4_7"
                        | "vm_tx_drain_burst_8_15"
                        | "vm_tx_drain_burst_16_plus"
                        | "vm_tx_active_mask_1"
                        | "vm_tx_active_mask_2_3"
                        | "vm_tx_active_mask_4_7"
                        | "vm_tx_active_mask_8_plus"
                        | "vm_tx_lane_occupancy_1"
                        | "vm_tx_lane_occupancy_2_3"
                        | "vm_tx_lane_occupancy_4_7"
                        | "vm_tx_lane_occupancy_8_15"
                        | "vm_tx_lane_occupancy_16_plus"
                        | "vm_tx_retained_buf_frames"
                        | "vm_tx_ring_buf_frames"
                        | "vm_tx_host_released_retained_frames"
                        | "vm_tx_retained_tail_early_commit_calls"
                        | "vm_tx_retained_tail_early_commit_lanes"
                        | "vm_tx_retained_tail_early_commit_frames"
                        | "vm_tx_retained_lease_blocked_ring_frames"
                        | "vm_tx_staged_handoff_calls"
                        | "vm_tx_staged_handoff_frames"
                        | "vm_tx_staged_retained_ref_frames"
                        | "vm_tx_staged_leased_ring_frames"
                        | "vm_tx_staged_owned_ring_frames"
                        | "vm_tx_staged_owned_inline_frames"
                        | "vm_tx_staged_owned_heap_frames"
                        | "vm_tx_global_staged_passes"
                        | "vm_tx_global_staged_full_passes"
                        | "vm_tx_global_staged_frames"
                        | "vm_tx_global_staged_sources"
                        | "vm_tx_global_staged_max_frames"
                        | "vm_tx_retained_sweep_rounds"
                        | "vm_tx_retained_sweep_multi_round_passes"
                        | "vm_tx_retained_sweep_max_rounds"
                        | "timing_source_drain_calls"
                        | "timing_source_drain_cycles"
                        | "timing_route_calls"
                        | "timing_route_cycles"
                        | "timing_route_target_lookup_calls"
                        | "timing_route_target_lookup_cycles"
                        | "timing_route_rx_lane_select_calls"
                        | "timing_route_rx_lane_select_cycles"
                        | "timing_route_direct_queue_calls"
                        | "timing_route_direct_queue_cycles"
                        | "timing_route_direct_flush_calls"
                        | "timing_route_direct_flush_cycles"
                        | "timing_rx_flush_calls"
                        | "timing_rx_flush_cycles"
                        | "timing_release_calls"
                        | "timing_release_cycles"
                        | "vm_tx_callback_calls"
                        | "local_target_direct_lane_batch_flushes"
                        | "local_target_direct_lane_batch_frames"
                        | "local_target_direct_lane_batch_fallbacks"
                        | "local_target_direct_lane_batch_end_flushes"
                        | "local_target_direct_lane_batch_end_frames"
                        | "local_target_direct_lane_batch_target_switch_flushes"
                        | "local_target_direct_lane_batch_target_switch_frames"
                        | "local_target_direct_lane_batch_fallback_flushes"
                        | "local_target_direct_lane_batch_fallback_frames"
                        | "local_target_direct_lane_batch_broadcast_flushes"
                        | "local_target_direct_lane_batch_broadcast_frames"
                        | "local_target_direct_lane_batch_lane_full_flushes"
                        | "local_target_direct_lane_batch_lane_full_frames"
                        | "vm_tx_callback_full_flushes"
                        | "vm_tx_callback_frames"
                        | "vm_tx_callback_max_frames"
                        | "vm_tx_callback_tcp_data_frames"
                        | "vm_tx_callback_tcp_control_frames"
                        | "vm_tx_callback_non_tcp_frames"
                        | "vm_tx_callback_tcp_data_batches"
                        | "vm_tx_callback_tcp_data_max_frames"
                        | "vm_tx_tail_commit_calls"
                        | "vm_tx_tail_commit_lanes"
                        | "local_switch_bytes"
                        | "borrowed_local_frames"
                        | "borrowed_local_bytes"
                        | "local_target_batch_flushes"
                        | "local_target_batch_full_flushes"
                        | "local_target_batch_target_overflows"
                        | "local_target_batch_frames"
                        | "local_target_batch_max_frames"
                        | "local_target_batch_1"
                        | "local_target_batch_2_3"
                        | "local_target_batch_4_7"
                        | "local_target_batch_8_15"
                        | "local_target_batch_16_plus"
                        | "local_target_batch_tcp_data_frames"
                        | "local_target_batch_tcp_control_frames"
                        | "local_target_batch_non_tcp_frames"
                        | "local_target_batch_tcp_data_batches"
                        | "local_target_batch_tcp_data_max_frames"
                        | "rx_batch_calls"
                        | "rx_batch_frames"
                        | "rx_batch_max"
                        | "rx_batch_1"
                        | "rx_batch_2_3"
                        | "rx_batch_4_7"
                        | "rx_batch_8_15"
                        | "rx_batch_16_plus"
                        | "rx_backend_lock_acquires"
                        | "rx_backend_lock_zero_delivery"
                        | "rx_backend_lock_lane_flushes"
                        | "rx_lane_batch_full_flushes"
                        | "external_copied_frames"
                        | "external_copied_bytes"
                        | "external_tx_pool_hits"
                        | "external_tx_pool_misses"
                        | "external_tx_pool_returns"
                        | "external_tx_pool_high_water"
                        | "local_rx_retry_copied_frames"
                        | "local_rx_retry_copied_bytes"
                        | "local_rx_retry_pool_hits"
                        | "local_rx_retry_pool_misses"
                        | "local_rx_retry_pool_returns"
                        | "local_rx_retry_pool_high_water"
                        | "flow_hint_valid_frames"
                        | "flow_hint_bad_frames"
                        | "flow_hint_missing_frames"
                        | "flow_state_hits"
                        | "flow_state_fixed_table_frames"
                        | "flow_state_evictions"
                        | "flow_lane_assignments_total"
                        | "flow_lane_assignments_active_lanes"
                        | "flow_lane_assignments_max_lane"
                        | "rx_lane_delivered_frames_active_lanes"
                        | "external_rx_lane_delivered_frames_active_lanes"
                        | "local_rx_lane_delivered_frames_active_lanes"
                        | "vm_rx_copied_frames"
                        | "vm_rx_copied_bytes"
                        | "local_rx_copied_frames"
                        | "local_rx_copied_bytes"
                        | "external_rx_copied_frames"
                        | "external_rx_copied_bytes"
                        | "external_tx_borrowed_direct_frames"
                        | "external_tx_borrowed_direct_bytes"
                        | "external_tx_borrowed_direct_bursts"
                        | "external_tx_borrowed_direct_partial_bursts"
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
                        | "guest_tx_publish_permit_acquires"
                        | "guest_tx_publish_permit_busy"
                        | "guest_tx_publish_permit_frames"
                        | "guest_tx_publish_permit_max_frames"
                        | "guest_tx_active_mark_calls"
                        | "guest_tx_active_mark_already_set"
                        | "guest_tx_active_mark_sets"
                        | "guest_tx_retained_alloc_attempts"
                        | "guest_tx_retained_alloc_successes"
                        | "guest_tx_retained_alloc_misses"
                        | "guest_tx_retained_release_scans"
                        | "guest_try_send_retained_frames"
                        | "guest_try_send_retained_max_frames"
                        | "guest_try_send_queued_frames"
                        | "guest_try_send_queued_max_frames"
                        | "guest_flush_tx_calls"
                        | "guest_flush_tx_frames"
                        | "guest_flush_tx_max_frames"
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
                        | "guest_runtime_yield_checkpoint_requests"
                        | "guest_runtime_yield_checkpoint_wrong_owner"
                        | "guest_runtime_yield_checkpoint_no_source"
                        | "guest_runtime_yield_checkpoint_no_progress"
                        | "guest_runtime_yield_checkpoint_completed"
                        | "guest_runtime_yield_checkpoint_post_progress_no_request"
                        | "guest_runtime_yield_checkpoint_owner_missing"
                        | "guest_readiness_wake_one_signals"
                        | "guest_readiness_wake_all_signals"
                        | "guest_rx_dispatch_calls"
                        | "guest_rx_dispatch_frames"
                        | "guest_rx_dispatch_drops"
                        | "guest_rx_dispatch_contention"
                        | "guest_rx_dispatch_arp_fanout"
                        | "guest_rx_slot_copied_frames"
                        | "guest_rx_slot_copied_bytes"
                        | "guest_tcp_rx_payload_copied_chunks"
                        | "guest_tcp_rx_payload_copied_bytes"
                        | "guest_tcp_app_rx_copied_chunks"
                        | "guest_tcp_app_rx_copied_bytes"
                        | "guest_tcp_tx_payload_copied_chunks"
                        | "guest_tcp_tx_payload_copied_bytes"
                        | "guest_tcp_tx_frame_render_copied_chunks"
                        | "guest_tcp_tx_frame_render_copied_bytes"
                        | "guest_tcp_rx_ip_checksum_unnecessary"
                        | "guest_tcp_rx_tcp_checksum_unnecessary"
                        | "guest_tcp_mbuf_pool_hits"
                        | "guest_tcp_mbuf_pool_misses"
                        | "guest_tcp_mbuf_pool_recycles"
                        | "guest_tcp_mbuf_pool_drops"
                        | "guest_tcp_mbuf_pool_free_high_water"
                        | "guest_tcp_rxq_high_water"
                        | "guest_tcp_rx_ooo_high_water"
                        | "guest_tcp_pending_tx_high_water"
                        | "guest_tcp_tx_inflight_high_water"
                        | "guest_tcp_tx_remote_window_high_water"
                        | "guest_tcp_tx_write_budget_high_water"
                        | "guest_tcp_tx_window_limited"
                        | "guest_tcp_tx_stack_limited"
                        | "guest_tcp_tx_zero_write_budget"
                        | "guest_tcp_ack_data_frames"
                        | "guest_tcp_ack_pure_immediate"
                        | "guest_tcp_ack_pure_delayed_threshold"
                        | "guest_tcp_ack_pure_delayed_timer"
                        | "guest_tcp_ack_pure_window_update"
                        | "guest_tcp_ack_pure_zero_window_probe"
                        | "guest_tcp_ack_control_frames"
                        | "guest_tcp_ack_pure_other"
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
                        | "rx_scratch_copied_frames"
                        | "rx_scratch_copied_bytes"
                        | "rx_borrowed_frames"
                        | "rx_borrowed_bytes"
                        | "rx_borrowed_bursts"
                        | "tx_max_burst"
                        | "tx_mbuf_copy_attempted_frames"
                        | "tx_mbuf_copy_attempted_bytes"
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
    out.push_str("\n## Copy Ratios\n\n");
    if let Some(rows) = summary.get("copy_ratios").and_then(Value::as_array) {
        for row in rows {
            let stats = &row["stats"];
            out.push_str(&format!(
                "- {} {} {} {}.{}: p50={:.3} p90={:.3} max={:.3} runs={}\n",
                row["mode"].as_str().unwrap_or(""),
                row["flow"].as_str().unwrap_or(""),
                row["phase"].as_str().unwrap_or(""),
                row["section"].as_str().unwrap_or(""),
                row["key"].as_str().unwrap_or(""),
                stats["p50"].as_f64().unwrap_or(0.0),
                stats["p90"].as_f64().unwrap_or(0.0),
                stats["max"].as_f64().unwrap_or(0.0),
                row["runs"].as_u64().unwrap_or(0),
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
        "profile": artifacts.profile,
        "config": artifacts.config.clone().unwrap_or(Value::Null),
        "rtt": rtt,
        "throughput": throughput,
        "host_io": host_io,
        "zero_core": zero_core,
        "packet_deltas": artifacts.packet_deltas,
        "phase_deltas": artifacts.phase_deltas,
        "dpdk_backends": dpdk_backend_snapshots(&artifacts.info_after),
    });
    summary["copy_ratios"] = Value::Array(build_copy_ratio_rows(&summary));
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
    out.push_str(&format!(
        "- profile: {}\n",
        if summary
            .get("profile")
            .and_then(Value::as_bool)
            .unwrap_or(false)
        {
            "enabled"
        } else {
            "disabled"
        }
    ));
    append_config_markdown(&mut out, summary.get("config"));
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
                "  rx_batch_calls={} rx_batch_max={} softirq_runs={} softirq_budget={} readiness_wakes={}\n",
                packet["rx_batch_calls"].as_u64().unwrap_or(0),
                packet["rx_batch_max"].as_u64().unwrap_or(0),
                packet["guest_softirq_runs"].as_u64().unwrap_or(0),
                packet["guest_softirq_budget_exhausted"]
                    .as_u64()
                    .unwrap_or(0),
                packet["guest_readiness_wake_signals"].as_u64().unwrap_or(0),
            ));
            out.push_str(&format!(
                "  pollset: rebuilds={} entries={} max_entries={} source_visits={} zero_frame_visits={} zero_active_mask_visits={} fast_empty_source_skips={} nonempty_passes={} single_source_passes={} multi_source_passes={} nonempty_sources={} max_sources_per_pass={}\n",
                packet["vm_poll_order_rebuilds"].as_u64().unwrap_or(0),
                packet["vm_poll_order_entries"].as_u64().unwrap_or(0),
                packet["vm_poll_order_max_entries"].as_u64().unwrap_or(0),
                packet["vm_tx_source_visits"].as_u64().unwrap_or(0),
                packet["vm_tx_zero_frame_source_visits"]
                    .as_u64()
                    .unwrap_or(0),
                packet["vm_tx_zero_active_mask_source_visits"]
                    .as_u64()
                    .unwrap_or(0),
                packet["vm_tx_fast_empty_source_skips"]
                    .as_u64()
                    .unwrap_or(0),
                packet["vm_tx_nonempty_source_passes"]
                    .as_u64()
                    .unwrap_or(0),
                packet["vm_tx_single_nonempty_source_passes"]
                    .as_u64()
                    .unwrap_or(0),
                packet["vm_tx_multi_nonempty_source_passes"]
                    .as_u64()
                    .unwrap_or(0),
                packet["vm_tx_nonempty_sources_per_pass"]
                    .as_u64()
                    .unwrap_or(0),
                packet["vm_tx_max_nonempty_sources_per_pass"]
                    .as_u64()
                    .unwrap_or(0),
            ));
            out.push_str(&format!(
                "  handoff: tx_callbacks={} tx_callback_max={} tx_full_flushes={} tx_tail_commits={} tx_tail_lanes={} retained_host_release={} retained_early_frames={} retained_lease_blocked_ring={} target_flushes={} target_full_flushes={} target_max={} rx_locks={} rx_zero_delivery_locks={} rx_lane_flushes={} rx_staged_lane_flushes={} rx_staged_publishes={} rx_staged_publish_failures={} rx_staged_frames={} rx_lane_full_flushes={} rx_wake_fast_suppressed={} rx_release_scans={} rx_release_scan_skips={}\n",
                packet["vm_tx_callback_calls"].as_u64().unwrap_or(0),
                packet["vm_tx_callback_max_frames"].as_u64().unwrap_or(0),
                packet["vm_tx_callback_full_flushes"].as_u64().unwrap_or(0),
                packet["vm_tx_tail_commit_calls"].as_u64().unwrap_or(0),
                packet["vm_tx_tail_commit_lanes"].as_u64().unwrap_or(0),
                packet["vm_tx_host_released_retained_frames"]
                    .as_u64()
                    .unwrap_or(0),
                packet["vm_tx_retained_tail_early_commit_frames"]
                    .as_u64()
                    .unwrap_or(0),
                packet["vm_tx_retained_lease_blocked_ring_frames"]
                    .as_u64()
                    .unwrap_or(0),
                packet["local_target_batch_flushes"].as_u64().unwrap_or(0),
                packet["local_target_batch_full_flushes"].as_u64().unwrap_or(0),
                packet["local_target_batch_max_frames"].as_u64().unwrap_or(0),
                packet["rx_backend_lock_acquires"].as_u64().unwrap_or(0),
                packet["rx_backend_lock_zero_delivery"]
                    .as_u64()
                    .unwrap_or(0),
                packet["rx_backend_lock_lane_flushes"].as_u64().unwrap_or(0),
                packet["rx_staged_lane_flushes"].as_u64().unwrap_or(0),
                packet["rx_staged_head_publishes"].as_u64().unwrap_or(0),
                packet["rx_staged_head_publish_failures"]
                    .as_u64()
                    .unwrap_or(0),
                packet["rx_staged_published_frames"].as_u64().unwrap_or(0),
                packet["rx_lane_batch_full_flushes"].as_u64().unwrap_or(0),
                packet["rx_wake_fast_suppressed"].as_u64().unwrap_or(0),
                packet["rx_release_scans"].as_u64().unwrap_or(0),
                packet["rx_release_scan_skips"].as_u64().unwrap_or(0),
            ));
            out.push_str(&format!(
                "  handoff_buckets: target[1={},2-3={},4-7={},8-15={},16+={}] rx[1={},2-3={},4-7={},8-15={},16+={}]\n",
                packet["local_target_batch_1"].as_u64().unwrap_or(0),
                packet["local_target_batch_2_3"].as_u64().unwrap_or(0),
                packet["local_target_batch_4_7"].as_u64().unwrap_or(0),
                packet["local_target_batch_8_15"].as_u64().unwrap_or(0),
                packet["local_target_batch_16_plus"].as_u64().unwrap_or(0),
                packet["rx_batch_1"].as_u64().unwrap_or(0),
                packet["rx_batch_2_3"].as_u64().unwrap_or(0),
                packet["rx_batch_4_7"].as_u64().unwrap_or(0),
                packet["rx_batch_8_15"].as_u64().unwrap_or(0),
                packet["rx_batch_16_plus"].as_u64().unwrap_or(0),
            ));
            out.push_str(&format!(
                "  source: guest_try_send_retained={} guest_try_send_retained_max={} guest_try_send_queued={} guest_try_send_queued_max={} guest_retained_alloc_attempts={} guest_retained_alloc_successes={} guest_retained_alloc_misses={} guest_retained_release_scans={} guest_permit_acquires={} guest_permit_busy={} guest_permit_frames={} guest_permit_max={} guest_active_marks={} guest_active_sets={} guest_active_already_set={} guest_flush_tx_calls={} guest_flush_tx_frames={} guest_flush_tx_max={}\n",
                packet["guest_try_send_retained_frames"]
                    .as_u64()
                    .unwrap_or(0),
                packet["guest_try_send_retained_max_frames"]
                    .as_u64()
                    .unwrap_or(0),
                packet["guest_try_send_queued_frames"].as_u64().unwrap_or(0),
                packet["guest_try_send_queued_max_frames"]
                    .as_u64()
                    .unwrap_or(0),
                packet["guest_tx_retained_alloc_attempts"]
                    .as_u64()
                    .unwrap_or(0),
                packet["guest_tx_retained_alloc_successes"]
                    .as_u64()
                    .unwrap_or(0),
                packet["guest_tx_retained_alloc_misses"]
                    .as_u64()
                    .unwrap_or(0),
                packet["guest_tx_retained_release_scans"]
                    .as_u64()
                    .unwrap_or(0),
                packet["guest_tx_publish_permit_acquires"]
                    .as_u64()
                    .unwrap_or(0),
                packet["guest_tx_publish_permit_busy"].as_u64().unwrap_or(0),
                packet["guest_tx_publish_permit_frames"]
                    .as_u64()
                    .unwrap_or(0),
                packet["guest_tx_publish_permit_max_frames"]
                    .as_u64()
                    .unwrap_or(0),
                packet["guest_tx_active_mark_calls"].as_u64().unwrap_or(0),
                packet["guest_tx_active_mark_sets"].as_u64().unwrap_or(0),
                packet["guest_tx_active_mark_already_set"]
                    .as_u64()
                    .unwrap_or(0),
                packet["guest_flush_tx_calls"].as_u64().unwrap_or(0),
                packet["guest_flush_tx_frames"].as_u64().unwrap_or(0),
                packet["guest_flush_tx_max_frames"].as_u64().unwrap_or(0),
            ));
            if let Some(usage) = row.get("process_usage_delta") {
                out.push_str(&format!(
                    "  process: minor_faults={} major_faults={} voluntary_cs={} involuntary_cs={} user_us={} system_us={}\n",
                    usage["minor_faults"].as_u64().unwrap_or(0),
                    usage["major_faults"].as_u64().unwrap_or(0),
                    usage["voluntary_ctxt_switches"].as_u64().unwrap_or(0),
                    usage["involuntary_ctxt_switches"].as_u64().unwrap_or(0),
                    usage["user_time_us"].as_u64().unwrap_or(0),
                    usage["system_time_us"].as_u64().unwrap_or(0),
                ));
            }
            out.push_str(&format!(
                "  copies: vm_rx_bytes={} local_rx_bytes={} external_rx_bytes={} external_owned_tx_bytes={} borrowed_tx_bytes={} guest_rx_slot_bytes={} guest_tcp_rx_bytes={} guest_tcp_app_rx_bytes={} guest_tcp_tx_bytes={} guest_tcp_tx_frame_render_bytes={} dpdk_rx_borrowed_bytes={} dpdk_rx_scratch_bytes={} dpdk_tx_copy_bytes={}\n",
                packet["vm_rx_copied_bytes"].as_u64().unwrap_or(0),
                packet["local_rx_copied_bytes"].as_u64().unwrap_or(0),
                packet["external_rx_copied_bytes"].as_u64().unwrap_or(0),
                packet["external_copied_bytes"].as_u64().unwrap_or(0),
                packet["external_tx_borrowed_direct_bytes"].as_u64().unwrap_or(0),
                packet["guest_rx_slot_copied_bytes"].as_u64().unwrap_or(0),
                packet["guest_tcp_rx_payload_copied_bytes"].as_u64().unwrap_or(0),
                packet["guest_tcp_app_rx_copied_bytes"].as_u64().unwrap_or(0),
                packet["guest_tcp_tx_payload_copied_bytes"].as_u64().unwrap_or(0),
                packet["guest_tcp_tx_frame_render_copied_bytes"]
                    .as_u64()
                    .unwrap_or(0),
                dpdk["rx_borrowed_bytes"].as_u64().unwrap_or(0),
                dpdk["rx_scratch_copied_bytes"].as_u64().unwrap_or(0),
                dpdk["tx_mbuf_copy_attempted_bytes"].as_u64().unwrap_or(0),
            ));
            out.push_str(&format!(
                "  tcp_pool: hits={} misses={} recycles={} drops={} free_high_water={} rxq_high_water={} rx_ooo_high_water={} pending_tx_high_water={} ip_csum_unnecessary={} tcp_csum_unnecessary={}\n",
                packet["guest_tcp_mbuf_pool_hits"].as_u64().unwrap_or(0),
                packet["guest_tcp_mbuf_pool_misses"].as_u64().unwrap_or(0),
                packet["guest_tcp_mbuf_pool_recycles"].as_u64().unwrap_or(0),
                packet["guest_tcp_mbuf_pool_drops"].as_u64().unwrap_or(0),
                packet["guest_tcp_mbuf_pool_free_high_water"].as_u64().unwrap_or(0),
                packet["guest_tcp_rxq_high_water"].as_u64().unwrap_or(0),
                packet["guest_tcp_rx_ooo_high_water"].as_u64().unwrap_or(0),
                packet["guest_tcp_pending_tx_high_water"].as_u64().unwrap_or(0),
                packet["guest_tcp_rx_ip_checksum_unnecessary"]
                    .as_u64()
                    .unwrap_or(0),
                packet["guest_tcp_rx_tcp_checksum_unnecessary"]
                    .as_u64()
                    .unwrap_or(0),
            ));
            out.push_str(&format!(
                "  tcp_tx_limits: inflight_high_water={} remote_window_high_water={} write_budget_high_water={} window_limited={} stack_limited={} zero_write_budget={}\n",
                packet["guest_tcp_tx_inflight_high_water"]
                    .as_u64()
                    .unwrap_or(0),
                packet["guest_tcp_tx_remote_window_high_water"]
                    .as_u64()
                    .unwrap_or(0),
                packet["guest_tcp_tx_write_budget_high_water"]
                    .as_u64()
                    .unwrap_or(0),
                packet["guest_tcp_tx_window_limited"].as_u64().unwrap_or(0),
                packet["guest_tcp_tx_stack_limited"].as_u64().unwrap_or(0),
                packet["guest_tcp_tx_zero_write_budget"]
                    .as_u64()
                    .unwrap_or(0),
            ));
            out.push_str(&format!(
                "  tcp_ack: data={} immediate={} delayed_threshold={} delayed_timer={} window_update={} zero_window_probe={} control={} other={}\n",
                packet["guest_tcp_ack_data_frames"].as_u64().unwrap_or(0),
                packet["guest_tcp_ack_pure_immediate"].as_u64().unwrap_or(0),
                packet["guest_tcp_ack_pure_delayed_threshold"].as_u64().unwrap_or(0),
                packet["guest_tcp_ack_pure_delayed_timer"].as_u64().unwrap_or(0),
                packet["guest_tcp_ack_pure_window_update"].as_u64().unwrap_or(0),
                packet["guest_tcp_ack_pure_zero_window_probe"].as_u64().unwrap_or(0),
                packet["guest_tcp_ack_control_frames"].as_u64().unwrap_or(0),
                packet["guest_tcp_ack_pure_other"].as_u64().unwrap_or(0),
            ));
            out.push_str(&format!(
                "  steering: flow_hint_valid={} flow_hint_bad={} flow_hint_missing={} flow_hint_cached={} flow_state_hits={} flow_state_fixed_table={} flow_state_evictions={} local_ip_targets={}/{} misses={} mac_mismatch={} flow_lane_assignments_total={} active_lanes={} lanes={} rx_lanes={} external_rx_lanes={} local_rx_lanes={} external_tx_pool_hits={} misses={} local_retry_pool_hits={} misses={}\n",
                packet["flow_hint_valid_frames"].as_u64().unwrap_or(0),
                packet["flow_hint_bad_frames"].as_u64().unwrap_or(0),
                packet["flow_hint_missing_frames"].as_u64().unwrap_or(0),
                packet["flow_hint_cached_frames"].as_u64().unwrap_or(0),
                packet["flow_state_hits"].as_u64().unwrap_or(0),
                packet["flow_state_fixed_table_frames"]
                    .as_u64()
                    .unwrap_or(0),
                packet["flow_state_evictions"].as_u64().unwrap_or(0),
                packet["local_ip_target_hits"].as_u64().unwrap_or(0),
                packet["local_ip_target_candidates"].as_u64().unwrap_or(0),
                packet["local_ip_target_misses"].as_u64().unwrap_or(0),
                packet["local_ip_target_mac_mismatches"]
                    .as_u64()
                    .unwrap_or(0),
                packet["flow_lane_assignments_total"].as_u64().unwrap_or(0),
                packet["flow_lane_assignments_active_lanes"]
                    .as_u64()
                    .unwrap_or(0),
                compact_u64_array(&packet["flow_lane_assignments"]),
                compact_u64_array(&packet["rx_lane_delivered_frames"]),
                compact_u64_array(&packet["external_rx_lane_delivered_frames"]),
                compact_u64_array(&packet["local_rx_lane_delivered_frames"]),
                packet["external_tx_pool_hits"].as_u64().unwrap_or(0),
                packet["external_tx_pool_misses"].as_u64().unwrap_or(0),
                packet["local_rx_retry_pool_hits"].as_u64().unwrap_or(0),
                packet["local_rx_retry_pool_misses"].as_u64().unwrap_or(0),
            ));
        }
    }
    out.push_str("\n## Copy Ratios\n\n");
    if let Some(rows) = summary.get("copy_ratios").and_then(Value::as_array) {
        for row in rows {
            out.push_str(&format!(
                "- {} {} {}: delivered={} total_copy_per_delivered={:.3} vm_rx={:.3} local_rx={:.3} external_rx={:.3} external_owned_tx={:.3} guest_rx_slot={:.3} guest_tcp_rx={:.3} guest_tcp_app_rx={:.3} guest_tcp_tx={:.3} guest_tcp_tx_frame_render={:.3} dpdk_rx_scratch={:.3} dpdk_tx_copy={:.3} borrowed_tx={:.3}\n",
                row["mode"].as_str().unwrap_or(""),
                row["flow"].as_str().unwrap_or(""),
                row["phase"].as_str().unwrap_or(""),
                row["delivered_bytes"].as_u64().unwrap_or(0),
                row["total_known_copy_bytes_per_delivered_byte"].as_f64().unwrap_or(0.0),
                row["packet_service"]["vm_rx_copied_bytes_per_delivered_byte"]
                    .as_f64()
                    .unwrap_or(0.0),
                row["packet_service"]["local_rx_copied_bytes_per_delivered_byte"]
                    .as_f64()
                    .unwrap_or(0.0),
                row["packet_service"]["external_rx_copied_bytes_per_delivered_byte"]
                    .as_f64()
                    .unwrap_or(0.0),
                row["packet_service"]["external_copied_bytes_per_delivered_byte"]
                    .as_f64()
                    .unwrap_or(0.0),
                row["packet_service"]["guest_rx_slot_copied_bytes_per_delivered_byte"]
                    .as_f64()
                    .unwrap_or(0.0),
                row["packet_service"]["guest_tcp_rx_payload_copied_bytes_per_delivered_byte"]
                    .as_f64()
                    .unwrap_or(0.0),
                row["packet_service"]["guest_tcp_app_rx_copied_bytes_per_delivered_byte"]
                    .as_f64()
                    .unwrap_or(0.0),
                row["packet_service"]["guest_tcp_tx_payload_copied_bytes_per_delivered_byte"]
                    .as_f64()
                    .unwrap_or(0.0),
                row["packet_service"]
                    ["guest_tcp_tx_frame_render_copied_bytes_per_delivered_byte"]
                    .as_f64()
                    .unwrap_or(0.0),
                row["dpdk"]["rx_scratch_copied_bytes_per_delivered_byte"]
                    .as_f64()
                    .unwrap_or(0.0),
                row["dpdk"]["tx_mbuf_copy_attempted_bytes_per_delivered_byte"]
                    .as_f64()
                    .unwrap_or(0.0),
                row["external_tx_borrowed_direct_bytes_per_delivered_byte"]
                    .as_f64()
                    .unwrap_or(0.0),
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
    fn bench_config_caps_and_reports_packet_spinning_vcpus() {
        let args = Args {
            mode: Mode::PacketSameHost,
            out: None,
            smoke: false,
            repeat: 1,
            payloads: vec![8],
            rtt_warmup: 0,
            rtt_iters: 0,
            bulk_bytes: 1024,
            chunk_size: 1024,
            throughput_payload_mode: ThroughputPayloadMode::Pattern,
            af_packet_iface: None,
            dpdk_pci_addr: None,
            fluxion_bin: None,
            profile: false,
            split_throughput: true,
            host_core: None,
            packet_vcpus: 2,
            packet_guaranteed_vcpus: Some(3),
            packet_spinning_vcpus: 4,
            packet_priority: PacketPriorityArg::LatencyCritical,
            multi_flow_connections: 2,
            packet_mtu: Some(9000),
            packet_jumbo_frame: Some(PacketJumboFrameArg::Enabled),
            skip_zero_core: true,
        };
        let cfg = BenchConfig::from_args(&args);
        assert_eq!(cfg.packet_vcpus, 2);
        assert_eq!(cfg.packet_guaranteed_vcpus, 2);
        assert_eq!(cfg.packet_spinning_vcpus, 2);
        assert_eq!(cfg.packet_priority, PacketPriorityArg::LatencyCritical);

        let config = cfg.summary_config();
        assert_eq!(config["packet_guaranteed_vcpus"].as_u64(), Some(2));
        assert_eq!(config["packet_spinning_vcpus"].as_u64(), Some(2));
        assert_eq!(config["packet_priority"].as_str(), Some("latency_critical"));
        assert_eq!(config["packet_mtu"].as_u64(), Some(9000));
        assert_eq!(config["packet_jumbo_frame"].as_str(), Some("enabled"));
        assert_eq!(config["throughput_payload_mode"].as_str(), Some("pattern"));
        let summary = json!({
            "sample_count": 0,
            "profile": false,
            "config": config,
            "bottleneck_verdict": {"kind": "clean", "reasons": []},
            "rtt": [],
            "throughput": [],
            "host_io": [],
            "zero_core": [],
            "packet_deltas": {},
            "phase_deltas": [],
            "copy_ratios": [],
            "dpdk_backends": [],
        });
        let markdown = summary_markdown(&summary);
        assert!(markdown.contains("- packet_vcpus: 2"));
        assert!(markdown.contains("- packet_guaranteed_vcpus: 2"));
        assert!(markdown.contains("- packet_spinning_vcpus: 2"));
        assert!(markdown.contains("- packet_priority: latency_critical"));
        assert!(markdown.contains("- multi_flow_connections: 2"));
        assert!(markdown.contains("- packet_mtu: 9000"));
        assert!(markdown.contains("- packet_jumbo_frame: enabled"));
        assert!(markdown.contains("- throughput_payload_mode: pattern"));
    }

    #[test]
    fn default_chunk_size_is_caladan_window_sized() {
        let args = Args::try_parse_from(["packet-net-bench"]).expect("parse defaults");
        let cfg = BenchConfig::from_args(&args);
        assert_eq!(CALADAN_TCP_WIN, 0x1ffff);
        assert_eq!(cfg.chunk_size, CHUNK_MAX);
        assert_eq!(cfg.chunk_size, DEFAULT_THROUGHPUT_CHUNK_SIZE);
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
        assert_eq!(summary["profile"].as_bool(), Some(false));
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
            },
            "runtime_congestion": {
                "runtime_timeshare_preempt_sent": 20,
                "runtime_timeshare_coop_requests": 3,
                "runtime_timeshare_coop_completions": 2,
                "runtime_timeshare_preempt_completion_max_ns": 700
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
            },
            "runtime_congestion": {
                "runtime_timeshare_preempt_sent": 27,
                "runtime_timeshare_coop_requests": 11,
                "runtime_timeshare_coop_completions": 8,
                "runtime_timeshare_preempt_completion_max_ns": 900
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
        assert_eq!(
            delta["runtime_congestion"]["runtime_timeshare_preempt_sent"].as_u64(),
            Some(7)
        );
        assert_eq!(
            delta["runtime_congestion"]["runtime_timeshare_coop_requests"].as_u64(),
            Some(8)
        );
        assert_eq!(
            delta["runtime_congestion"]["runtime_timeshare_coop_completions"].as_u64(),
            Some(6)
        );
        assert_eq!(
            delta["runtime_congestion"]["runtime_timeshare_preempt_completion_max_ns"].as_u64(),
            Some(900)
        );
    }

    #[test]
    fn packet_delta_preserves_lane_arrays_and_derived_summaries() {
        let before = json!({
            "packet_service": {
                "rx_lane_delivered_frames": [1, 3, 0, 0],
                "external_rx_lane_delivered_frames": [5, 0, 2],
                "local_rx_lane_delivered_frames": [0, 7],
                "flow_lane_assignments": [2, 1, 0]
            }
        });
        let after = json!({
            "packet_service": {
                "rx_lane_delivered_frames": [4, 3, 9, 0],
                "external_rx_lane_delivered_frames": [8, 0, 2],
                "local_rx_lane_delivered_frames": [4, 9],
                "flow_lane_assignments": [2, 6, 4]
            }
        });

        let delta = info_delta(&before, &after);
        let packet = &delta["packet_service"];
        assert_eq!(packet["rx_lane_delivered_frames"], json!([3, 0, 9, 0]));
        assert_eq!(packet["rx_lane_delivered_frames_total"].as_u64(), Some(12));
        assert_eq!(
            packet["rx_lane_delivered_frames_active_lanes"].as_u64(),
            Some(2)
        );
        assert_eq!(
            packet["rx_lane_delivered_frames_max_lane"].as_u64(),
            Some(9)
        );
        assert_eq!(
            packet["rx_lane_delivered_frames_min_nonzero_lane"].as_u64(),
            Some(3)
        );
        assert_eq!(packet["flow_lane_assignments"], json!([0, 5, 4]));
        assert_eq!(packet["flow_lane_assignments_total"].as_u64(), Some(9));
        assert_eq!(
            packet["flow_lane_assignments_active_lanes"].as_u64(),
            Some(2)
        );
        assert_eq!(packet["flow_lane_assignments_max_lane"].as_u64(), Some(5));
        assert_eq!(
            packet["flow_lane_assignments_min_nonzero_lane"].as_u64(),
            Some(4)
        );
    }

    #[test]
    fn summary_reports_copy_ratios_per_delivered_byte() {
        let mut artifacts = RunArtifacts::default();
        artifacts.samples.push(Sample {
            mode: "packet-dpdk-pci".to_string(),
            flow: "guest_to_host_dpdk_pci".to_string(),
            kind: "throughput_sample".to_string(),
            payload_len: None,
            iteration: None,
            direction: Some("upload".to_string()),
            bytes: Some(1000),
            duration_ns: 1000,
        });
        artifacts.phase_deltas.push(json!({
            "mode": "packet-dpdk-pci",
            "flow": "guest_to_host_dpdk_pci",
            "phase": "upload_throughput",
            "delta": {
                "packet_service": {
                    "vm_rx_copied_bytes": 100,
                    "local_rx_copied_bytes": 60,
                    "external_rx_copied_bytes": 40,
                    "external_copied_bytes": 200,
                    "guest_tcp_app_rx_copied_bytes": 80,
                    "guest_tcp_tx_payload_copied_bytes": 50,
                    "guest_tcp_tx_frame_render_copied_bytes": 70,
                    "external_tx_borrowed_direct_bytes": 700
                },
                "dpdk": {
                    "rx_scratch_copied_bytes": 25,
                    "tx_mbuf_copy_attempted_bytes": 125
                }
            }
        }));

        let summary = summarize(&artifacts);
        let ratios = summary["copy_ratios"].as_array().unwrap();
        assert_eq!(ratios.len(), 1);
        let row = &ratios[0];
        assert_eq!(row["delivered_bytes"].as_u64(), Some(1000));
        assert_eq!(row["total_known_copy_bytes"].as_u64(), Some(650));
        assert_eq!(
            row["total_known_copy_bytes_per_delivered_byte"].as_f64(),
            Some(0.65)
        );
        assert_eq!(
            row["packet_service"]["vm_rx_copied_bytes_per_delivered_byte"].as_f64(),
            Some(0.1)
        );
        assert_eq!(
            row["packet_service"]["local_rx_copied_bytes_per_delivered_byte"].as_f64(),
            Some(0.06)
        );
        assert_eq!(
            row["packet_service"]["external_rx_copied_bytes_per_delivered_byte"].as_f64(),
            Some(0.04)
        );
        assert_eq!(
            row["packet_service"]["external_copied_bytes_per_delivered_byte"].as_f64(),
            Some(0.2)
        );
        assert_eq!(
            row["packet_service"]["guest_tcp_app_rx_copied_bytes_per_delivered_byte"].as_f64(),
            Some(0.08)
        );
        assert_eq!(
            row["packet_service"]["guest_tcp_tx_payload_copied_bytes_per_delivered_byte"].as_f64(),
            Some(0.05)
        );
        assert_eq!(
            row["packet_service"]["guest_tcp_tx_frame_render_copied_bytes_per_delivered_byte"]
                .as_f64(),
            Some(0.07)
        );
        assert_eq!(
            row["dpdk"]["tx_mbuf_copy_attempted_bytes_per_delivered_byte"].as_f64(),
            Some(0.125)
        );
        assert_eq!(
            row["external_tx_borrowed_direct_bytes_per_delivered_byte"].as_f64(),
            Some(0.7)
        );
        let markdown = summary_markdown(&summary);
        assert!(markdown.contains("- profile: disabled"));
        assert!(markdown.contains("## Copy Ratios"));
        assert!(markdown.contains("total_copy_per_delivered=0.650"));
        assert!(markdown.contains("guest_tcp_app_rx=0.080"));
        assert!(markdown.contains("guest_tcp_tx_frame_render=0.070"));
    }

    #[test]
    fn repeated_summary_aggregates_throughput_and_phase_diagnostics() {
        let runs = vec![
            json!({
                "iteration": 1,
                "dir": "repeat-01",
                "summary": {
                    "profile": false,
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
                    }],
                    "copy_ratios": [{
                        "mode": "packet-af-packet",
                        "flow": "guest_to_guest_af_packet",
                        "phase": "rtt_throughput",
                        "delivered_bytes": 1000,
                        "packet_service": {
                            "vm_rx_copied_bytes_per_delivered_byte": 0.1
                        },
                        "dpdk": {
                            "tx_mbuf_copy_attempted_bytes_per_delivered_byte": 0.05
                        },
                        "total_known_copy_bytes_per_delivered_byte": 0.2,
                        "external_tx_borrowed_direct_bytes_per_delivered_byte": 0.8
                    }]
                }
            }),
            json!({
                "iteration": 2,
                "dir": "repeat-02",
                "summary": {
                    "profile": false,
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
                    }],
                    "copy_ratios": [{
                        "mode": "packet-af-packet",
                        "flow": "guest_to_guest_af_packet",
                        "phase": "rtt_throughput",
                        "delivered_bytes": 1000,
                        "packet_service": {
                            "vm_rx_copied_bytes_per_delivered_byte": 0.2
                        },
                        "dpdk": {
                            "tx_mbuf_copy_attempted_bytes_per_delivered_byte": 0.1
                        },
                        "total_known_copy_bytes_per_delivered_byte": 0.4,
                        "external_tx_borrowed_direct_bytes_per_delivered_byte": 0.9
                    }]
                }
            }),
        ];

        let summary = summarize_repeats(&runs);
        assert_eq!(summary["run_count"].as_u64(), Some(2));
        assert_eq!(summary["profile"].as_bool(), Some(false));
        assert_eq!(summary["profile_consistent"].as_bool(), Some(true));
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
        let copy_rows = summary["copy_ratios"].as_array().unwrap();
        assert!(copy_rows.iter().any(|row| {
            row["section"] == "total"
                && row["key"] == "total_known_copy_bytes_per_delivered_byte"
                && row["stats"]["max"].as_f64() == Some(0.4)
        }));
        assert!(copy_rows.iter().any(|row| {
            row["section"] == "packet_service"
                && row["key"] == "vm_rx_copied_bytes_per_delivered_byte"
                && row["stats"]["max"].as_f64() == Some(0.2)
        }));
        let markdown = repeat_summary_markdown(&summary);
        assert!(markdown.contains("- profile: disabled"));
        assert!(markdown.contains("## DPDK Backends"));
        assert!(markdown.contains("backend=af_packet"));
        assert!(markdown.contains("## Copy Ratios"));
        assert!(markdown.contains("packet_service.vm_rx_copied_bytes_per_delivered_byte"));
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
