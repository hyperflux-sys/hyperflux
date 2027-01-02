//! Fluxion: The HyperFlux IoKernel
//!
//! A long-running daemon that manages VMs and performs microsecond-scale core
//! reallocation.
//!
//! Architecture:
//! - **Dataplane thread** (dedicated core): busy-polls VM metrics and
//!   actuates core reallocation via kFlux shm or sched_setaffinity.
//! - **Control thread** (separate core): Unix socket server for VM
//!   lifecycle management via `hf-ctl`.
//!
//! Usage: fluxion [OPTIONS]
//!
//! The dataplane and control cores are auto-detected from CPU topology: first
//! available core for control, its HT sibling for dataplane.

use fluxion::control;
use fluxion::dataplane;
use fluxion::topology;

use std::path::PathBuf;
use std::sync::{Arc, OnceLock, mpsc};
use std::thread;
use std::time::Duration;

use clap::Parser;
use tracing::{info, warn};
use tracing_appender::non_blocking::{NonBlocking, NonBlockingBuilder, WorkerGuard};
use tracing_subscriber::prelude::*;
use tracing_throttle::{Policy, TracingRateLimitLayer};

use control::{ControlFiles, ControlServer, SocketAccess};
use dataplane::{ActuationBackend, Dataplane, DataplaneConfig};
use hyperflux_common::telemetry::{HarvestSink, JsonlSink, open_log};
use hyperflux_vmm::orchestrator::OrchestratorConfig;
use topology::{Topology, parse_cpu_list_for_pool, pin_thread_to_core};

/// Fluxion: HyperFlux IoKernel — manages VMs with microsecond-scale core reallocation
#[derive(Parser, Debug)]
#[command(name = "fluxion", version, about)]
struct Cli {
    /// Core to pin the control thread to.
    /// Default: first available core (auto-detected from topology).
    #[arg(long)]
    control_core: Option<usize>,

    /// Core to pin the dataplane thread to.
    /// Default: HT sibling of control core (auto-detected from topology).
    #[arg(long)]
    dataplane_core: Option<usize>,

    /// Core for the thread that writes the telemetry file. The thread is
    /// pinned to it, and it is never given to a VM. Must differ from the
    /// dataplane core. Default: the control core.
    #[arg(long, requires = "telemetry_output")]
    telemetry_core: Option<usize>,

    /// Core for the threads that read files for VMs. They are pinned to it,
    /// and it is never given to a VM. Must differ from the dataplane core.
    /// Use this if VMs read a lot that is not in the memory of the host.
    /// Default: the control core.
    #[arg(long)]
    io_core: Option<usize>,

    /// Comma-separated list or range of cores available for VMs.
    /// Example: "0-7" or "2,4,6,8". Default: all cores except control/dataplane.
    #[arg(long)]
    allowed_cores: Option<String>,

    /// Path to the Unix socket for the control plane.
    #[arg(long, default_value = control::DEFAULT_SOCKET_PATH)]
    socket: PathBuf,

    /// Let the members of this group, by name or number, use the control
    /// socket. A client can do anything Fluxion can, including reading files
    /// through a guest, so name a group you trust with Fluxion's account.
    /// Default: only root and the user who started Fluxion, also under sudo.
    #[arg(long, value_name = "GROUP", value_parser = control::parse_group)]
    socket_group: Option<u32>,

    /// Path to the telemetry log that the dataplane will
    /// append `harvest_event` NDJSON records to. When set, fluxion opens
    /// its own `JsonlSink` at this path and wires it into the dataplane
    /// as the `HarvestSink` — mirroring what `FluxionDaemonHandle::
    /// spawn_with_harvest_sink` does for the in-process (CI) path.
    ///
    /// Absent (default): no harvest-event sink is attached and the
    /// dataplane silently drops records.
    ///
    /// Parent directories are created on demand. Records are buffered and
    /// written by a background thread on `--telemetry-core`, so a crash loses the
    /// most recent ones; a normal shutdown writes them all.
    #[arg(long, value_name = "PATH")]
    telemetry_output: Option<PathBuf>,

    /// Collect token-correlated guest-runtime resume evidence in telemetry output.
    #[arg(long, requires = "telemetry_output")]
    runtime_transfer_telemetry: bool,

    /// Select host-side vCPU actuation.
    ///
    /// `auto` uses kFlux when it is available and falls back to affinity. Pass
    /// `affinity` or `kflux` to rule out a silent fallback.
    #[arg(long, value_enum, default_value_t = ActuationBackendArg::Auto)]
    actuation_backend: ActuationBackendArg,

    /// Start although the CPU or Linux says that the TSC is not reliable.
    ///
    /// Fluxion and its guests take the time from the TSC. If the cores' TSCs
    /// disagree or change their rate, sleeps and timeouts end early or late, and
    /// Fluxion moves cores based on wrong waiting times.
    #[arg(long)]
    allow_unreliable_tsc: bool,

    /// Enable Packet external I/O through DPDK AF_PACKET on this Linux interface.
    #[cfg(feature = "dpdk-net")]
    #[arg(long, value_name = "IFACE")]
    dpdk_af_packet_iface: Option<String>,

    /// Enable Packet external I/O through a DPDK PCI PMD, e.g. a Mellanox mlx5 NIC.
    ///
    /// The PCI address is passed to EAL as `-a <PCI>,class=eth` unless it already
    /// contains explicit DPDK devargs after a comma.
    #[cfg(feature = "dpdk-net")]
    #[arg(long, value_name = "PCI_ADDR", conflicts_with = "dpdk_af_packet_iface")]
    dpdk_pci_addr: Option<String>,

    /// DPDK ethdev port id to open after EAL probing.
    #[cfg(feature = "dpdk-net")]
    #[arg(long, default_value_t = 0)]
    dpdk_port_id: u16,

    /// Override DPDK RX descriptor count. Defaults to 1024 for AF_PACKET and
    /// 2048 for PCI PMDs.
    #[cfg(feature = "dpdk-net")]
    #[arg(long, value_name = "N")]
    dpdk_rx_desc: Option<u16>,

    /// Override DPDK TX descriptor count. Defaults to 1024 for AF_PACKET and
    /// 2048 for PCI PMDs.
    #[cfg(feature = "dpdk-net")]
    #[arg(long, value_name = "N")]
    dpdk_tx_desc: Option<u16>,

    /// Configure the copy-based DPDK backend MTU. Defaults to 1500; set to a
    /// jumbo value such as 9000 only when the physical/peer path supports it.
    #[cfg(feature = "dpdk-net")]
    #[arg(long, default_value_t = fluxion::dpdk::DPDK_NORMAL_MTU, value_name = "MTU")]
    dpdk_mtu: u16,

    /// Extra EAL argument for PCI PMD runs. Repeat for multiple arguments.
    #[cfg(feature = "dpdk-net")]
    #[arg(long = "dpdk-eal-arg", value_name = "ARG")]
    dpdk_eal_args: Vec<String>,
}

#[derive(clap::ValueEnum, Clone, Copy, Debug)]
enum ActuationBackendArg {
    Auto,
    Affinity,
    Kflux,
}

impl From<ActuationBackendArg> for ActuationBackend {
    fn from(value: ActuationBackendArg) -> Self {
        match value {
            ActuationBackendArg::Auto => ActuationBackend::Auto,
            ActuationBackendArg::Affinity => ActuationBackend::Affinity,
            ActuationBackendArg::Kflux => ActuationBackend::Kflux,
        }
    }
}

fn env_u64_override(name: &str) -> Option<u64> {
    let raw = std::env::var(name).ok()?;
    match raw.parse::<u64>() {
        Ok(value) => Some(value),
        Err(error) => {
            warn!(
                env = name,
                value = %raw,
                error = %error,
                "Ignoring invalid unsigned integer policy override"
            );
            None
        }
    }
}

/// Block SIGTERM and SIGINT before any thread exists, so every thread inherits
/// the mask and only the stop-signal thread receives them.
fn block_stop_signals() -> libc::sigset_t {
    // SAFETY: the set is initialized by sigemptyset before use.
    unsafe {
        let mut set: libc::sigset_t = std::mem::zeroed();
        libc::sigemptyset(&mut set);
        libc::sigaddset(&mut set, libc::SIGTERM);
        libc::sigaddset(&mut set, libc::SIGINT);
        let rc = libc::pthread_sigmask(libc::SIG_BLOCK, &set, std::ptr::null_mut());
        assert_eq!(rc, 0, "block SIGTERM and SIGINT");
        set
    }
}

/// Raise the limit of open files to the highest that the system allows. The usual
/// limit of 1024 is there for programs that use `select`, and a few guests with hundreds
/// of open files would use it up.
fn raise_open_file_limit() {
    // SAFETY: both calls only access `limit`.
    let (result, limit) = unsafe {
        let mut limit: libc::rlimit = std::mem::zeroed();
        let mut result = libc::getrlimit(libc::RLIMIT_NOFILE, &mut limit);
        if result == 0 {
            limit.rlim_cur = limit.rlim_max;
            result = libc::setrlimit(libc::RLIMIT_NOFILE, &limit);
        }
        (result, limit.rlim_max)
    };
    if result == 0 {
        info!(limit, "open files for all VMs together");
    } else {
        let error = std::io::Error::last_os_error();
        warn!(%error, "cannot raise the limit of open files");
    }
}

/// Turn the first SIGTERM or SIGINT into a `shutdown` command, so a stopped
/// daemon tears its VMs and kFlux waiters down in order instead of dying
/// mid-teardown. A second signal ends the process at once.
fn spawn_stop_signal_thread(set: libc::sigset_t, cmd_tx: mpsc::Sender<control::InternalCommand>) {
    thread::Builder::new()
        .name("fluxion-signal".to_string())
        .spawn(move || {
            let mut signal = 0;
            // SAFETY: `set` was initialized by block_stop_signals.
            if unsafe { libc::sigwait(&set, &mut signal) } != 0 {
                return;
            }
            info!(signal, "Stop signal received; shutting down");
            let (response_tx, _response_rx) = mpsc::channel();
            let _ = cmd_tx.send(control::InternalCommand {
                api_cmd: control::ApiCommand::Shutdown,
                response_tx,
            });
            // SAFETY: unblocks only this thread's mask; the default action
            // of the next signal then ends the process.
            unsafe { libc::pthread_sigmask(libc::SIG_UNBLOCK, &set, std::ptr::null_mut()) };
            loop {
                thread::park();
            }
        })
        .expect("Failed to spawn stop-signal thread");
}

/// `process::exit` drops nothing, so remove the control files first.
fn exit_after_cleanup(control_files: ControlFiles, code: i32) -> ! {
    drop(control_files);
    std::process::exit(code)
}

/// Let an identical log line through 10 times, then once a second. The
/// dataplane retries a failing core transfer every few microseconds, and
/// writing a warning for each attempt slows down everything else it does.
/// Lines that name a different VM, vCPU or core are counted separately.
fn log_repeat_limit() -> TracingRateLimitLayer {
    TracingRateLimitLayer::builder()
        .with_policy(Policy::token_bucket(10.0, 1.0).expect("valid log limit"))
        // Differs on every slow-reallocation warning.
        .with_excluded_fields(vec!["elapsed_us".to_string()])
        .with_max_signatures(1024)
        .build()
        .expect("valid log limit")
}

/// Batches of records (up to 8 KiB each) that may wait for the disk before
/// new ones are dropped: over ten seconds of a busy run, in at most 32 MiB.
const TELEMETRY_QUEUE_BATCHES: usize = 4096;

/// Start the thread that writes the telemetry file, pinned to `core`. It
/// inherits its affinity from the thread that starts it, which would otherwise
/// be the dataplane, and the library has no setting for it.
fn spawn_telemetry_writer(
    file: std::fs::File,
    core: usize,
) -> std::io::Result<(NonBlocking, WorkerGuard)> {
    thread::spawn(move || {
        pin_thread_to_core(core)?;
        Ok(NonBlockingBuilder::default()
            .buffered_lines_limit(TELEMETRY_QUEUE_BATCHES)
            .finish(file))
    })
    .join()
    .expect("telemetry writer startup panicked")
}

fn main() {
    let stop_signals = block_stop_signals();
    let log_filter = if std::env::var_os("RUST_LOG").is_some() {
        tracing_subscriber::EnvFilter::from_default_env()
    } else {
        tracing_subscriber::EnvFilter::new("fluxion=info")
    };
    let repeat_limit = log_repeat_limit();
    let log_counts = repeat_limit.metrics().clone();
    tracing_subscriber::registry()
        .with(log_filter)
        .with(tracing_subscriber::fmt::layer().with_filter(repeat_limit))
        .init();

    let cli = Cli::parse();

    info!("Fluxion starting...");
    raise_open_file_limit();

    // Install a no-op SIGUSR1 handler. This is needed because:
    // 1. kFlux uses SIGUSR1 to trigger VMExits during deactivation
    // 2. wait_shutdown() sends SIGUSR1 to wake vCPU threads from KVM_RUN
    // Without this, the default SIGUSR1 action would terminate the process.
    // (KfluxHandle::open() also installs this, but we need it even when
    // kFlux is unavailable.)
    hyperflux_vmm::kflux::install_sigusr1_handler().expect("install SIGUSR1 handler");

    if let Err(problem) = hyperflux_vmm::host_tsc::check_host_tsc() {
        if !cli.allow_unreliable_tsc {
            eprintln!(
                "fluxion: this host's TSC is not reliable: {problem}. Fluxion and its guests \
                 take the time from it. To start anyway, pass --allow-unreliable-tsc; sleeps \
                 and timeouts can then end early or late."
            );
            std::process::exit(3);
        }
        warn!(%problem, "Starting although this host's TSC is not reliable");
    }

    if matches!(cli.actuation_backend, ActuationBackendArg::Kflux) {
        match hyperflux_vmm::KfluxHandle::open() {
            Ok(_) => info!("Explicit kFlux backend preflight succeeded"),
            Err(e) => {
                eprintln!("fluxion: --actuation-backend kflux unavailable: {e}");
                std::process::exit(3);
            }
        }
    }

    // 1. Scan CPU topology
    let topo = Topology::scan().expect("Failed to scan CPU topology");
    info!(num_cpus = topo.cpus.len(), "CPU topology scanned");

    // 2. Parse allowed cores (if specified)
    let online_cores: Vec<usize> = topo.cpus.keys().copied().collect();
    let allowed_cores: Option<Vec<usize>> = match cli.allowed_cores.as_ref() {
        Some(value) => match parse_cpu_list_for_pool(value, &online_cores) {
            Ok(cores) => Some(cores),
            Err(error) => {
                eprintln!("fluxion: invalid --allowed-cores '{value}': {error}");
                std::process::exit(2);
            }
        },
        None => None,
    };

    // 3. Determine control and dataplane cores
    let (ctrl_core, dp_core) = match (cli.control_core, cli.dataplane_core) {
        (Some(c), Some(d)) => (c, d),
        (Some(c), None) => {
            let d = topo
                .ht_sibling(c)
                .or_else(|| topo.cpus.keys().find(|&&k| k != c).copied())
                .unwrap_or(c);
            (c, d)
        }
        (None, Some(d)) => {
            let c = topo
                .ht_sibling(d)
                .or_else(|| topo.cpus.keys().find(|&&k| k != d).copied())
                .unwrap_or(d);
            (c, d)
        }
        (None, None) => topo
            .auto_select_cores(allowed_cores.as_deref())
            .expect("No cores available for Fluxion"),
    };

    info!(ctrl_core, dp_core, "Core assignment");

    // A core for other threads of Fluxion. They would delay the dataplane.
    let other_core = |option, chosen: Option<usize>| match chosen {
        Some(core) if core == dp_core || !topo.cpus.contains_key(&core) => {
            eprintln!(
                "fluxion: {option} {core} must be an online core other than the dataplane \
                 core ({dp_core})"
            );
            std::process::exit(2);
        }
        chosen => chosen.unwrap_or(ctrl_core),
    };
    let telemetry_core = other_core("--telemetry-core", cli.telemetry_core);
    let io_core = other_core("--io-core", cli.io_core);

    // 4. Compute VM-available cores (everything except those of Fluxion)
    let mut vm_cores = topo.vm_cores(ctrl_core, dp_core, allowed_cores.as_deref());
    vm_cores.retain(|&core| core != telemetry_core && core != io_core);
    info!(vm_cores = ?vm_cores, "Cores available for VMs");

    info!(io_core, "Core for reading files");
    hyperflux_vmm::file_io::start(vec![io_core]);

    // 5. Initialize the DPDK backend, if external networking is requested
    #[cfg(feature = "dpdk-net")]
    let dpdk_backend = match (
        cli.dpdk_af_packet_iface.as_deref(),
        cli.dpdk_pci_addr.as_deref(),
    ) {
        (None, None) => None,
        (Some(iface), None) => {
            let rx_desc = cli
                .dpdk_rx_desc
                .unwrap_or(fluxion::dpdk::DPDK_AF_PACKET_DESC);
            let tx_desc = cli
                .dpdk_tx_desc
                .unwrap_or(fluxion::dpdk::DPDK_AF_PACKET_DESC);
            Some(
                fluxion::dpdk::DpdkBackend::init_af_packet_with_desc_and_mtu(
                    iface,
                    rx_desc,
                    tx_desc,
                    cli.dpdk_mtu,
                )
                .unwrap_or_else(|error| {
                    eprintln!("fluxion: failed to initialize DPDK AF_PACKET on {iface}: {error}");
                    std::process::exit(5);
                }),
            )
        }
        (None, Some(pci_addr)) => {
            let mut config = fluxion::dpdk::DpdkPciConfig::new(pci_addr);
            config.port_id = cli.dpdk_port_id;
            config.rx_desc = cli.dpdk_rx_desc.unwrap_or(fluxion::dpdk::DPDK_PCI_DESC);
            config.tx_desc = cli.dpdk_tx_desc.unwrap_or(fluxion::dpdk::DPDK_PCI_DESC);
            config.mtu = cli.dpdk_mtu;
            config.eal_args = cli.dpdk_eal_args.clone();
            Some(
                fluxion::dpdk::DpdkBackend::init_pci(config).unwrap_or_else(|error| {
                    eprintln!("fluxion: failed to initialize DPDK PCI PMD for {pci_addr}: {error}");
                    std::process::exit(5);
                }),
            )
        }
        (Some(_), Some(_)) => {
            eprintln!("fluxion: --dpdk-af-packet-iface and --dpdk-pci-addr are mutually exclusive");
            std::process::exit(2);
        }
    };

    // 6. Create the command channel (control → dataplane)
    let (cmd_tx, cmd_rx) = mpsc::channel();
    spawn_stop_signal_thread(stop_signals, cmd_tx.clone());

    // 7. Open the control socket and spawn the control thread
    let access = SocketAccess::for_starting_user(cli.socket_group);
    let monitor = Arc::new(OnceLock::new());
    let (server, control_files) =
        ControlServer::bind(cli.socket.clone(), access, cmd_tx, monitor.clone()).unwrap_or_else(
            |error| {
                eprintln!(
                    "fluxion: cannot open control socket {}: {error}",
                    cli.socket.display()
                );
                std::process::exit(6);
            },
        );
    let _control_handle = thread::Builder::new()
        .name("fluxion-ctrl".to_string())
        .spawn(move || {
            // Pin to control core
            if let Err(e) = pin_thread_to_core(ctrl_core) {
                tracing::warn!(
                    core = ctrl_core,
                    error = %e,
                    "Failed to pin control thread (non-fatal)"
                );
            } else {
                info!(core = ctrl_core, "Control thread pinned");
            }

            server.run();
        })
        .expect("Failed to spawn control thread");

    // 8. Pin current thread to dataplane core
    if let Err(e) = pin_thread_to_core(dp_core) {
        tracing::warn!(
            core = dp_core,
            error = %e,
            "Failed to pin dataplane thread (non-fatal)"
        );
    } else {
        info!(core = dp_core, "Dataplane thread pinned");
    }

    // 9. Enter the dataplane loop. This normally runs until the process is
    // terminated, but benchmark/live harnesses can request graceful shutdown
    // so owned resources such as DPDK ports are dropped cleanly.
    //
    // Policy tunables can be overridden via environment variables for
    // live sensitivity sweeps. All other fields stay at their validated
    // defaults.
    //
    //   FLUXION_POLL_US              — poll_interval_us (u64, microseconds).
    //                                  Gates the dataplane slow pass (metric
    //                                  collection + policy + actuation).
    //                                  Setting `0` disables the gate, so the
    //                                  policy runs on every iteration.
    //   FLUXION_GRANT_THRESHOLD_NS   — queue_delay_grant_threshold_ns (u64, ns)
    //   FLUXION_MIN_HOLD_US          — min_hold_time (u64, microseconds)
    //   FLUXION_COOLDOWN_MS          — cooldown_ms (u64, milliseconds)
    //
    // Absent (default): each field falls back to OrchestratorConfig::default().
    let oc_base = OrchestratorConfig::default();
    let poll_interval_us = env_u64_override("FLUXION_POLL_US").unwrap_or(oc_base.poll_interval_us);
    let queue_delay_grant_threshold_ns = env_u64_override("FLUXION_GRANT_THRESHOLD_NS")
        .unwrap_or(oc_base.queue_delay_grant_threshold_ns);
    let min_hold_time = env_u64_override("FLUXION_MIN_HOLD_US")
        .map(Duration::from_micros)
        .unwrap_or(oc_base.min_hold_time);
    let cooldown_ms = env_u64_override("FLUXION_COOLDOWN_MS").unwrap_or(oc_base.cooldown_ms);
    let orchestrator_config = OrchestratorConfig {
        active_core_limit: vm_cores.len(),
        poll_interval_us,
        queue_delay_grant_threshold_ns,
        min_hold_time,
        cooldown_ms,
        ..oc_base
    };
    if std::env::var("FLUXION_POLL_US").is_ok()
        || std::env::var("FLUXION_GRANT_THRESHOLD_NS").is_ok()
        || std::env::var("FLUXION_MIN_HOLD_US").is_ok()
        || std::env::var("FLUXION_COOLDOWN_MS").is_ok()
    {
        info!(
            poll_us = orchestrator_config.poll_interval_us,
            grant_ns = orchestrator_config.queue_delay_grant_threshold_ns,
            min_hold_us = orchestrator_config.min_hold_time.as_micros(),
            cooldown_ms = orchestrator_config.cooldown_ms,
            "OrchestratorConfig overridden via env vars (sweep mode)"
        );
    }
    let config = DataplaneConfig {
        orchestrator_config,
        actuation_backend: cli.actuation_backend.into(),
        vm_cores,
        #[cfg(feature = "dpdk-net")]
        dpdk_backend,
    };

    let mut dataplane = match Dataplane::new(config, cmd_rx, dp_core, ctrl_core) {
        Ok(dataplane) => dataplane,
        Err(e) => {
            eprintln!("fluxion: failed to initialize dataplane: {e}");
            exit_after_cleanup(control_files, 4);
        }
    };

    let _ = monitor.set(dataplane.monitor.reader().clone());

    // Wire an out-of-process harvest-event sink if the
    // operator requested one via `--telemetry-output`. Mirrors the
    // in-process `FluxionDaemonHandle::spawn_with_harvest_sink` path so
    // snapshots produced by `scripts/run-colocation-scenario.sh` contain
    // `harvest_event` NDJSON records alongside the `workload_metric`
    // records emitted by the scenario runner.
    let mut telemetry_writer = None;
    if let Some(path) = cli.telemetry_output.as_ref() {
        match open_log(path).and_then(|file| spawn_telemetry_writer(file, telemetry_core)) {
            Ok((writer, guard)) => {
                telemetry_writer = Some((writer.error_counter(), guard));
                let sink = JsonlSink::batched(writer);
                if cli.runtime_transfer_telemetry {
                    sink.enable_runtime_transfers();
                }
                let sink: Arc<dyn HarvestSink> = Arc::new(sink);
                dataplane.set_harvest_sink(sink);
                info!(path = %path.display(), telemetry_core, "Harvest-event sink attached");
                if topo.ht_sibling(dp_core) == Some(telemetry_core) {
                    warn!(
                        telemetry_core,
                        dp_core,
                        "Telemetry writer shares a physical core with the dataplane; \
                         use --telemetry-core to move it"
                    );
                }
            }
            Err(e) => {
                // Fail loudly — telemetry is the whole reason the flag
                // was passed. Exiting here avoids silently producing a
                // "vacuous pass via zero events" snapshot downstream.
                eprintln!("fluxion: --telemetry-output {}: {}", path.display(), e);
                exit_after_cleanup(control_files, 1);
            }
        }
    }

    info!("Entering dataplane loop");
    let succeeded = dataplane.run();
    if let Some((dropped, guard)) = telemetry_writer {
        // Waits for the queued records; `process::exit` would skip it.
        drop(guard);
        if dropped.dropped_lines() > 0 {
            warn!(
                dropped_batches = dropped.dropped_lines(),
                "telemetry file is incomplete: the disk could not keep up"
            );
        }
    }
    if log_counts.events_suppressed() > 0 {
        warn!(
            suppressed = log_counts.events_suppressed(),
            "repeated log lines were left out"
        );
    }
    if !succeeded {
        exit_after_cleanup(control_files, 1);
    }
    drop(control_files);
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Mutex;

    #[test]
    fn repeated_log_lines_are_limited_per_vm_and_core() {
        let log = Arc::new(Mutex::new(Vec::new()));
        let writer = log.clone();
        let limit = log_repeat_limit();
        let counts = limit.metrics().clone();
        let layer = tracing_subscriber::fmt::layer()
            .with_ansi(false)
            .with_writer(move || VecWriter(writer.clone()))
            .with_filter(limit);
        tracing::subscriber::with_default(tracing_subscriber::registry().with(layer), || {
            for attempt in 0..1000u64 {
                for vcpu_id in 0..2 {
                    warn!(vcpu_id, elapsed_us = attempt, "transfer failed");
                }
            }
        });
        let log = String::from_utf8(log.lock().unwrap().clone()).unwrap();
        for vcpu in ["vcpu_id=0", "vcpu_id=1"] {
            let lines = log.lines().filter(|line| line.contains(vcpu)).count();
            // A slow test run may earn a few one-per-second extras.
            assert!((10..20).contains(&lines), "{lines} lines for {vcpu:?}");
        }
        assert_eq!(
            log.lines().count() as u64 + counts.events_suppressed(),
            2000
        );
    }

    struct VecWriter(Arc<Mutex<Vec<u8>>>);

    impl std::io::Write for VecWriter {
        fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
            self.0.lock().unwrap().write(buf)
        }
        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }
}
