use std::collections::BTreeMap;
use std::fs::{self, File};
use std::io::{Read, Write};
use std::net::{SocketAddr, TcpListener, TcpStream};
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::sync::OnceLock;
use std::thread;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use clap::{Parser, ValueEnum};
use fluxion::client::{send_command_with_timeout, wait_for_socket};
use fluxion::control::{ApiCommand, ApiResponse};
use fluxion::testing::FluxionDaemonHandle;
use hyperflux_vmm::orchestrator::VmPriorityClass;
use hyperflux_vmm::{ShutdownReason, VCpu, Vm, VmConfig, VmNetConfig};
use serde::Serialize;
use serde_json::{Value, json};

const NETMASK_U32: u32 = 0xffff_ff00;
const HOST_PACKET_IP: &str = "10.77.0.1";
const BENCH_PORT: u16 = 34100;
const ZERO_PORT: u16 = 34101;
const HEADER_LEN: usize = 24;
const CHUNK_MAX: usize = 16 * 1024;
const CLIENT_SEED: u8 = 0x59;
const SERVER_SEED: u8 = 0xc7;
const BULK_UPLOAD_ACK: u8 = 0xa6;
const BULK_DOWNLOAD_GO: u8 = 0x6a;

#[derive(Debug, Clone, Copy, PartialEq, Eq, ValueEnum)]
enum Mode {
    HostSocket,
    PacketSameHost,
    PacketAfPacket,
    All,
}

impl Mode {
    fn as_str(self) -> &'static str {
        match self {
            Self::HostSocket => "host-socket",
            Self::PacketSameHost => "packet-same-host",
            Self::PacketAfPacket => "packet-af-packet",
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
    fluxion_bin: Option<PathBuf>,
}

#[derive(Clone)]
struct BenchConfig {
    payloads: Vec<usize>,
    rtt_warmup: usize,
    rtt_iters: usize,
    bulk_bytes: usize,
    chunk_size: usize,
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
            }
        } else {
            Self {
                payloads: args.payloads.clone(),
                rtt_warmup: args.rtt_warmup,
                rtt_iters: args.rtt_iters,
                bulk_bytes: args.bulk_bytes,
                chunk_size: args.chunk_size.min(CHUNK_MAX).max(1),
            }
        }
    }

    fn env(&self, peer: &str, port: u16, flow: &str, phases: &str) -> Vec<(String, String)> {
        vec![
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
        ]
    }
}

#[derive(Debug, Clone, Serialize)]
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

fn main() -> Result<()> {
    let args = Args::parse();
    if args.repeat > 1 {
        return run_repeated(&args);
    }
    run_single(&args)
}

fn run_single(args: &Args) -> Result<()> {
    let cfg = BenchConfig::from_args(args);
    let repo_root = repo_root()?;
    let out_dir = resolve_out_dir(&repo_root, args.out.as_deref(), args.mode)?;
    fs::create_dir_all(&out_dir)?;

    let mut artifacts = RunArtifacts::default();
    match args.mode {
        Mode::HostSocket => run_host_socket(&repo_root, &out_dir, &cfg, &mut artifacts)?,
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
        Mode::All => {
            run_host_socket(&repo_root, &out_dir, &cfg, &mut artifacts)?;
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

fn guest_app_path(repo_root: &Path, name: &str) -> PathBuf {
    repo_root.join(format!(
        "hyperflux/hyperflux-guest-apps/target/x86_64-unknown-none/release/examples/{name}"
    ))
}

fn ipv4(a: u8, b: u8, c: u8, d: u8) -> u32 {
    ((a as u32) << 24) | ((b as u32) << 16) | ((c as u32) << 8) | d as u32
}

fn run_vm(repo_root: &Path, app: &str, config: VmConfig) -> Result<String> {
    let elf = fs::read(guest_app_path(repo_root, app))?;
    let mut vm = Vm::new(config)?;
    let loaded = vm.load_elf(&elf)?;
    vm.setup_vcpus(loaded.entry_point)?;
    let output = vm.run()?;
    if let ShutdownReason::Error(error) = output.shutdown_reason {
        return Err(format!(
            "guest {app} failed: {error}; serial={}",
            output.serial_output
        )
        .into());
    }
    Ok(output.serial_output)
}

fn host_socket_vm_config(env: Vec<(String, String)>) -> VmConfig {
    VmConfig {
        num_vcpus: 1,
        memory_size: 64 * 1024 * 1024,
        env,
        ..VmConfig::default()
    }
}

fn run_host_socket(
    repo_root: &Path,
    out_dir: &Path,
    cfg: &BenchConfig,
    artifacts: &mut RunArtifacts,
) -> Result<()> {
    let mode = Mode::HostSocket.as_str();
    let server = spawn_host_bench_server(format!("127.0.0.1:{BENCH_PORT}").parse()?, cfg.clone())?;
    let serial = run_vm(
        repo_root,
        "net_bench_client",
        host_socket_vm_config(cfg.env("127.0.0.1", BENCH_PORT, "guest_to_host", "rtt,throughput")),
    )?;
    join_host_thread(server)?;
    write_serial(out_dir, mode, 0, &serial)?;
    artifacts
        .samples
        .extend(parse_guest_samples(mode, &serial)?);

    let server_env = vec![
        ("HF_NET_BENCH_PORT".to_string(), BENCH_PORT.to_string()),
        ("HF_NET_BENCH_SESSIONS".to_string(), "1".to_string()),
    ];
    let server_repo = repo_root.to_path_buf();
    let server_handle = thread::spawn(move || {
        run_vm(
            &server_repo,
            "net_bench_server",
            host_socket_vm_config(server_env),
        )
    });
    thread::sleep(Duration::from_millis(100));
    let mut host_samples = run_host_client(
        mode,
        "host_to_guest",
        "127.0.0.1:34100".parse()?,
        cfg,
        false,
    )?;
    artifacts.samples.append(&mut host_samples);
    let server_serial = server_handle
        .join()
        .map_err(|_| "host-socket guest server thread panicked")??;
    write_serial(out_dir, mode, 1, &server_serial)?;
    Ok(())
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
    let cores = available_cores();
    if cores.len() < 2 {
        return Err(format!(
            "packet same-host benchmark needs at least 2 VM cores, got {}",
            cores.len()
        )
        .into());
    }
    let daemon = FluxionDaemonHandle::spawn(cores);
    let before = info_json_inproc(&daemon)?;
    artifacts
        .info_before
        .insert(mode.to_string(), before.clone());

    let server_vm = create_packet_vm_inproc_with_guarantee(
        &daemon,
        ipv4(10, 77, 0, 20),
        [0x02, 0, 0, 0, 0x77, 0x20],
        1,
    )?;
    boot_vm_inproc(
        &daemon,
        server_vm,
        repo_root,
        "net_bench_server",
        vec![
            ("HF_NET_BENCH_PORT".to_string(), BENCH_PORT.to_string()),
            ("HF_NET_BENCH_SESSIONS".to_string(), "1".to_string()),
        ],
    )?;
    wait_for_serial_inproc(
        &daemon,
        server_vm,
        "net_bench_server: listening",
        Duration::from_secs(20),
    )?;
    let phase_before = info_json_inproc(&daemon)?;

    let client_vm = create_packet_vm_inproc_with_guarantee(
        &daemon,
        ipv4(10, 77, 0, 21),
        [0x02, 0, 0, 0, 0x77, 0x21],
        1,
    )?;
    boot_vm_inproc(
        &daemon,
        client_vm,
        repo_root,
        "net_bench_client",
        cfg.env("10.77.0.20", BENCH_PORT, "guest_to_guest", "rtt,throughput"),
    )?;
    let client_serial = wait_for_serial_inproc(
        &daemon,
        client_vm,
        "net_bench_client: success",
        Duration::from_secs(120),
    )?;
    let server_serial = wait_for_serial_inproc(
        &daemon,
        server_vm,
        "net_bench_server: success",
        Duration::from_secs(120),
    )?;
    artifacts
        .samples
        .extend(parse_guest_samples(mode, &client_serial)?);
    let phase_after = info_json_inproc(&daemon)?;
    record_phase_delta(
        artifacts,
        mode,
        "guest_to_guest",
        "rtt_throughput",
        &phase_before,
        &phase_after,
    );
    write_serial(out_dir, mode, client_vm, &client_serial)?;
    write_serial(out_dir, mode, server_vm, &server_serial)?;

    run_packet_zero_core_inproc(repo_root, out_dir, cfg, artifacts, &daemon)?;

    let after = info_json_inproc(&daemon)?;
    artifacts.info_after.insert(mode.to_string(), after.clone());
    artifacts
        .packet_deltas
        .insert(mode.to_string(), packet_delta(&before, &after));
    destroy_vm_inproc(&daemon, client_vm);
    destroy_vm_inproc(&daemon, server_vm);
    Ok(())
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
        vec![("HF_NET_BENCH_PORT".to_string(), ZERO_PORT.to_string())],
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
    let mode = Mode::PacketAfPacket.as_str();
    let temp_dir = TempPathGuard::new(std::env::temp_dir().join(format!(
        "hyperflux-packet-net-bench-{}-{}",
        std::process::id(),
        current_unix_nanos()?
    )));
    fs::create_dir_all(temp_dir.path())?;
    let socket_path = temp_dir.path().join("fluxion.sock");
    let fluxion = spawn_fluxion(fluxion_bin, &socket_path, iface)?;
    if !wait_for_socket(&socket_path, Duration::from_secs(10)) {
        return Err(format!("Fluxion socket did not appear at {}", socket_path.display()).into());
    }
    let before = info_json_socket(&socket_path)?;
    artifacts
        .info_before
        .insert(mode.to_string(), before.clone());

    let phase_before = info_json_socket(&socket_path)?;
    let host_server = spawn_host_bench_server(
        format!("{HOST_PACKET_IP}:{BENCH_PORT}").parse()?,
        cfg.clone(),
    )?;
    let guest_client = create_packet_vm_socket_with_guarantee(
        &socket_path,
        ipv4(10, 77, 0, 24),
        [0x02, 0, 0, 0, 0x77, 0x24],
        1,
    )?;
    boot_vm_socket(
        &socket_path,
        guest_client,
        repo_root,
        "net_bench_client",
        cfg.env(
            HOST_PACKET_IP,
            BENCH_PORT,
            "guest_to_host_af_packet",
            "rtt,throughput",
        ),
    )?;
    let client_serial = wait_for_serial_socket(
        &socket_path,
        guest_client,
        "net_bench_client: success",
        Duration::from_secs(120),
    )?;
    join_host_thread(host_server)?;
    artifacts
        .samples
        .extend(parse_guest_samples(mode, &client_serial)?);
    let phase_after = info_json_socket(&socket_path)?;
    record_phase_delta(
        artifacts,
        mode,
        "guest_to_host_af_packet",
        "rtt_throughput",
        &phase_before,
        &phase_after,
    );
    write_serial(out_dir, mode, guest_client, &client_serial)?;

    let guest_server = create_packet_vm_socket_with_guarantee(
        &socket_path,
        ipv4(10, 77, 0, 25),
        [0x02, 0, 0, 0, 0x77, 0x25],
        1,
    )?;
    boot_vm_socket(
        &socket_path,
        guest_server,
        repo_root,
        "net_bench_server",
        vec![
            ("HF_NET_BENCH_PORT".to_string(), BENCH_PORT.to_string()),
            ("HF_NET_BENCH_SESSIONS".to_string(), "1".to_string()),
        ],
    )?;
    wait_for_serial_socket(
        &socket_path,
        guest_server,
        "net_bench_server: listening",
        Duration::from_secs(20),
    )?;
    let phase_before = info_json_socket(&socket_path)?;
    let mut host_samples = run_host_client(
        mode,
        "host_to_guest_af_packet",
        "10.77.0.25:34100".parse()?,
        cfg,
        false,
    )?;
    artifacts.samples.append(&mut host_samples);
    let server_serial = wait_for_serial_socket(
        &socket_path,
        guest_server,
        "net_bench_server: success",
        Duration::from_secs(120),
    )?;
    let phase_after = info_json_socket(&socket_path)?;
    record_phase_delta(
        artifacts,
        mode,
        "host_to_guest_af_packet",
        "rtt_throughput",
        &phase_before,
        &phase_after,
    );
    write_serial(out_dir, mode, guest_server, &server_serial)?;

    run_packet_af_packet_guest_to_guest(&socket_path, repo_root, out_dir, cfg, artifacts)?;

    if let Err(error) =
        run_packet_af_packet_zero_core(&socket_path, repo_root, out_dir, cfg, artifacts)
    {
        eprintln!(
            "[packet-net-bench] AF_PACKET zero-core phase skipped: {error}. \
             Same-host zero-core remains the deterministic wake benchmark."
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

fn run_packet_af_packet_guest_to_guest(
    socket_path: &Path,
    repo_root: &Path,
    out_dir: &Path,
    cfg: &BenchConfig,
    artifacts: &mut RunArtifacts,
) -> Result<()> {
    let mode = Mode::PacketAfPacket.as_str();
    let server_vm = create_packet_vm_socket_with_guarantee(
        socket_path,
        ipv4(10, 77, 0, 27),
        [0x02, 0, 0, 0, 0x77, 0x27],
        1,
    )?;
    boot_vm_socket(
        socket_path,
        server_vm,
        repo_root,
        "net_bench_server",
        vec![
            ("HF_NET_BENCH_PORT".to_string(), BENCH_PORT.to_string()),
            ("HF_NET_BENCH_SESSIONS".to_string(), "1".to_string()),
        ],
    )?;
    wait_for_serial_socket(
        socket_path,
        server_vm,
        "net_bench_server: listening",
        Duration::from_secs(20),
    )?;
    let phase_before = info_json_socket(socket_path)?;

    let client_vm = create_packet_vm_socket_with_guarantee(
        socket_path,
        ipv4(10, 77, 0, 28),
        [0x02, 0, 0, 0, 0x77, 0x28],
        1,
    )?;
    boot_vm_socket(
        socket_path,
        client_vm,
        repo_root,
        "net_bench_client",
        cfg.env(
            "10.77.0.27",
            BENCH_PORT,
            "guest_to_guest_af_packet",
            "rtt,throughput",
        ),
    )?;
    let client_serial = wait_for_serial_socket(
        socket_path,
        client_vm,
        "net_bench_client: success",
        Duration::from_secs(120),
    )?;
    let server_serial = wait_for_serial_socket(
        socket_path,
        server_vm,
        "net_bench_server: success",
        Duration::from_secs(120),
    )?;
    artifacts
        .samples
        .extend(parse_guest_samples(mode, &client_serial)?);
    let phase_after = info_json_socket(socket_path)?;
    record_phase_delta(
        artifacts,
        mode,
        "guest_to_guest_af_packet",
        "rtt_throughput",
        &phase_before,
        &phase_after,
    );
    write_serial(out_dir, mode, client_vm, &client_serial)?;
    write_serial(out_dir, mode, server_vm, &server_serial)?;
    Ok(())
}

fn run_packet_af_packet_zero_core(
    socket_path: &Path,
    repo_root: &Path,
    out_dir: &Path,
    cfg: &BenchConfig,
    artifacts: &mut RunArtifacts,
) -> Result<()> {
    let mode = Mode::PacketAfPacket.as_str();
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
        vec![("HF_NET_BENCH_PORT".to_string(), ZERO_PORT.to_string())],
    )?;
    wait_for_serial_socket(
        socket_path,
        zero_server,
        "net_bench_zero_core_server: listening",
        Duration::from_secs(20),
    )?;
    let phase_before = info_json_socket(socket_path)?;
    ensure_zero_core_socket(socket_path, zero_server)?;
    let mut zero_samples = run_host_client(
        mode,
        "host_to_guest_zero_core_af_packet",
        "10.77.0.26:34101".parse()?,
        cfg,
        true,
    )?;
    artifacts.samples.append(&mut zero_samples);
    let zero_serial = wait_for_serial_socket(
        socket_path,
        zero_server,
        "net_bench_zero_core_server: success",
        Duration::from_secs(60),
    )?;
    let phase_after = info_json_socket(socket_path)?;
    record_phase_delta(
        artifacts,
        mode,
        "host_to_guest_zero_core_af_packet",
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
    let response = daemon.send_cmd(&ApiCommand::Create {
        max_cores: 1,
        memory_mb: 64,
        priority: VmPriorityClass::BestEffort,
        guaranteed_cores,
        net: Some(VmNetConfig::packet(ip, NETMASK_U32, 0, mac)),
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

fn spawn_fluxion(fluxion_bin: &Path, socket_path: &Path, iface: &str) -> Result<FluxionChild> {
    let mut cmd = Command::new(fluxion_bin);
    cmd.arg("--socket")
        .arg(socket_path)
        .arg("--dpdk-af-packet-iface")
        .arg(iface)
        .stdout(Stdio::inherit())
        .stderr(Stdio::inherit());
    for (env_key, flag) in [
        ("HF_PACKET_ALLOWED_CORES", "--allowed-cores"),
        ("HF_PACKET_CONTROL_CORE", "--control-core"),
        ("HF_PACKET_DATAPLANE_CORE", "--dataplane-core"),
        ("HF_PACKET_NET_CORE", "--net-core"),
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
            net: Some(VmNetConfig::packet(ip, NETMASK_U32, 0, mac)),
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

fn spawn_host_bench_server(
    addr: SocketAddr,
    cfg: BenchConfig,
) -> Result<thread::JoinHandle<Result<()>>> {
    let listener = TcpListener::bind(addr)?;
    listener.set_nonblocking(true)?;
    Ok(thread::spawn(move || {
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
        serve_host_protocol(&mut stream, &cfg)
    }))
}

fn join_host_thread(handle: thread::JoinHandle<Result<()>>) -> Result<()> {
    handle
        .join()
        .map_err(|_| "host benchmark thread panicked")??;
    Ok(())
}

fn serve_host_protocol(stream: &mut TcpStream, cfg: &BenchConfig) -> Result<()> {
    loop {
        let mut header = [0u8; HEADER_LEN];
        if !read_exact_or_eof(stream, &mut header)? {
            return Ok(());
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
                read_pattern_host(stream, total, chunk, client_seed)?;
                stream.write_all(&[BULK_UPLOAD_ACK])?;
                let mut go = [0u8; 1];
                stream.read_exact(&mut go)?;
                if go[0] != BULK_DOWNLOAD_GO {
                    return Err("host benchmark server received invalid download go".into());
                }
                write_pattern_host(stream, total, chunk, server_seed)?;
            }
            b"DON1" => return Ok(()),
            _ => return Err("host benchmark server received unknown command".into()),
        }
        if cfg.bulk_bytes == 0 {
            return Ok(());
        }
    }
}

fn run_host_client(
    mode: &str,
    flow: &str,
    addr: SocketAddr,
    cfg: &BenchConfig,
    zero_core: bool,
) -> Result<Vec<Sample>> {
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
    stream.write_all(&header)?;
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

fn stat_from_section(info: &Value, section: &str, key: &str) -> u64 {
    info.get(section)
        .and_then(|stats| stats.get(key))
        .and_then(Value::as_u64)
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
        "wake_interest_invalid_snapshots",
        "borrowed_local_frames",
        "borrowed_local_bytes",
        "rx_batch_calls",
        "rx_batch_frames",
        "rx_batch_max",
        "external_copied_frames",
        "external_copied_bytes",
    ];
    let mut map = serde_json::Map::new();
    for key in keys {
        map.insert(
            key.to_string(),
            json!(packet_stat(after, key).saturating_sub(packet_stat(before, key))),
        );
    }
    map.insert(
        "packet_vms_after".to_string(),
        after.get("packet_vms").cloned().unwrap_or(Value::Null),
    );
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
        "tx_attempted_frames",
        "tx_attempted_bytes",
        "tx_frames",
        "tx_bytes",
        "tx_bursts",
        "tx_partial_bursts",
        "tx_full_bursts",
        "tx_unsent_frames",
        "tx_max_burst",
    ];
    let mut map = serde_json::Map::new();
    for key in keys {
        map.insert(
            key.to_string(),
            json!(dpdk_stat(after, key).saturating_sub(dpdk_stat(before, key))),
        );
    }
    Value::Object(map)
}

fn info_delta(before: &Value, after: &Value) -> Value {
    json!({
        "packet_service": packet_delta(before, after),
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

fn write_serial(out_dir: &Path, mode: &str, vm_id: usize, serial: &str) -> Result<()> {
    fs::write(out_dir.join(format!("serial-{mode}-{vm_id}.log")), serial)?;
    Ok(())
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
    "borrowed_local_frames",
    "borrowed_local_bytes",
    "rx_batch_calls",
    "rx_batch_frames",
    "rx_batch_max",
    "external_copied_frames",
    "external_copied_bytes",
];

const REPEAT_DPDK_KEYS: &[&str] = &[
    "rx_frames",
    "rx_bytes",
    "rx_bursts",
    "rx_empty_bursts",
    "rx_full_bursts",
    "rx_max_burst",
    "tx_attempted_frames",
    "tx_attempted_bytes",
    "tx_frames",
    "tx_bytes",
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
    let mut zero_groups: BTreeMap<(String, String), Vec<u64>> = BTreeMap::new();
    let mut packet_groups: BTreeMap<(String, String), Vec<u64>> = BTreeMap::new();
    let mut phase_packet_groups: BTreeMap<(String, String, String, String), Vec<u64>> =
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

    json!({
        "run_count": runs.len(),
        "runs": runs,
        "rtt": rtt,
        "throughput": throughput,
        "zero_core": zero_core,
        "packet_deltas": packet_deltas,
        "phase_deltas": phase_deltas,
    })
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
                    | "local_switch_bytes"
                    | "borrowed_local_frames"
                    | "borrowed_local_bytes"
                    | "rx_batch_max"
                    | "external_copied_frames"
                    | "external_tx_bytes"
                    | "external_rx_bytes"
                    | "dropped_frames"
                    | "vm_tx_budget_exhausted"
                    | "external_tx_budget_exhausted"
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
                        | "local_switch_bytes"
                        | "borrowed_local_frames"
                        | "borrowed_local_bytes"
                        | "rx_batch_max"
                        | "external_copied_frames"
                        | "external_tx_bytes"
                        | "external_rx_bytes"
                        | "dropped_frames"
                        | "external_tx_budget_exhausted"
                ),
                "dpdk" => matches!(
                    key,
                    "rx_frames"
                        | "tx_frames"
                        | "tx_partial_bursts"
                        | "tx_unsent_frames"
                        | "rx_empty_bursts"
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

fn summarize(artifacts: &RunArtifacts) -> Value {
    let mut rtt_groups: BTreeMap<(String, String, usize), Vec<u64>> = BTreeMap::new();
    let mut throughput = Vec::new();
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

    json!({
        "sample_count": artifacts.samples.len(),
        "rtt": rtt,
        "throughput": throughput,
        "zero_core": zero_core,
        "packet_deltas": artifacts.packet_deltas,
        "phase_deltas": artifacts.phase_deltas,
    })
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
            let dpdk = &row["delta"]["dpdk"];
            out.push_str(&format!(
                "- {} {} {}: wakes={} rx_wakes={} tx_wakes={} coalesced={} drops={} local_bytes={} external_tx_bytes={} external_rx_bytes={} dpdk_rx={} dpdk_tx={} dpdk_partial_tx={}\n",
                row["mode"].as_str().unwrap_or(""),
                row["flow"].as_str().unwrap_or(""),
                row["phase"].as_str().unwrap_or(""),
                packet["wake_callbacks"].as_u64().unwrap_or(0),
                packet["rx_wake_callbacks"].as_u64().unwrap_or(0),
                packet["tx_space_wake_callbacks"].as_u64().unwrap_or(0),
                packet["wake_callbacks_coalesced"].as_u64().unwrap_or(0),
                packet["dropped_frames"].as_u64().unwrap_or(0),
                packet["local_switch_bytes"].as_u64().unwrap_or(0),
                packet["external_tx_bytes"].as_u64().unwrap_or(0),
                packet["external_rx_bytes"].as_u64().unwrap_or(0),
                dpdk["rx_frames"].as_u64().unwrap_or(0),
                dpdk["tx_frames"].as_u64().unwrap_or(0),
                dpdk["tx_partial_bursts"].as_u64().unwrap_or(0),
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
    fn repeated_summary_aggregates_throughput_and_phase_diagnostics() {
        let runs = vec![
            json!({
                "iteration": 1,
                "dir": "repeat-01",
                "summary": {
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
                            "dpdk": {"tx_partial_bursts": 2}
                        }
                    }]
                }
            }),
            json!({
                "iteration": 2,
                "dir": "repeat-02",
                "summary": {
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
                            "dpdk": {"tx_partial_bursts": 4}
                        }
                    }]
                }
            }),
        ];

        let summary = summarize_repeats(&runs);
        assert_eq!(summary["run_count"].as_u64(), Some(2));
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
    }
}
