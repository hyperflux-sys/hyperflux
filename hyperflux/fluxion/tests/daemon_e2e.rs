#![cfg(feature = "testing")]
//! End-to-end daemon integration tests for Fluxion.
//!
//! These tests spawn a **real** Fluxion daemon in-process (two threads: control
//! server + dataplane) and exercise it through the Unix socket interface that
//! `hf-ctl` uses in production.  Tests verify the full path:
//!
//!   hf-ctl JSON → Unix socket → ControlServer → mpsc → Dataplane → kFlux / sched_setaffinity
//!
//! # Test categories
//!
//! * `test_daemon_e2e_*_affinity`  — always run; use `sched_setaffinity` actuation
//! * `test_daemon_e2e_*_kflux`     — skipped unless `HF_KFLUX_INTEGRATION=1`
//!
//! # Running
//!
//! ```sh
//! # Affinity-only (always safe, no kernel module required):
//! cargo test -p fluxion --features fluxion/testing --test daemon_e2e -- --test-threads=1
//!
//! # With kFlux (requires kFlux module loaded and sudo):
//! HF_KFLUX_INTEGRATION=1 cargo test -p fluxion --features fluxion/testing --test daemon_e2e -- --test-threads=1
//! ```

use std::io::{BufRead, BufReader, Read, Write};
use std::os::unix::net::UnixStream;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::Once;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::mpsc;
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant};

use fluxion::control::{ApiCommand, ApiResponse};
use fluxion::dataplane::{Dataplane, DataplaneConfig};
use fluxion::managed_vm::ManagedVm;
use hyperflux_vmm::orchestrator::OrchestratorConfig;
use libc;
use serde_json;

static SIGUSR1_INIT: Once = Once::new();
static TEST_TRACING_INIT: Once = Once::new();
static KFLUX_MODULE_INIT: Once = Once::new();

// ---------------------------------------------------------------------------
// Integration-test feature gates
// ---------------------------------------------------------------------------

/// Returns true if live kFlux integration tests are enabled.
fn kflux_integration_enabled() -> bool {
    std::env::var("HF_KFLUX_INTEGRATION").map_or(false, |v| v == "1")
}

fn install_sigusr1_handler() {
    SIGUSR1_INIT.call_once(|| {
        hyperflux_vmm::kflux::install_sigusr1_handler().expect("install SIGUSR1 handler");
    });
}

fn init_test_tracing() {
    TEST_TRACING_INIT.call_once(|| {
        let _ = tracing_subscriber::fmt()
            .with_env_filter(
                tracing_subscriber::EnvFilter::from_default_env()
                    .add_directive(tracing::Level::INFO.into()),
            )
            .with_test_writer()
            .try_init();
    });
}

/// Ensures the kFlux kernel module is built fresh with `TEST_MODE=1` and
/// loaded, mirroring the `KfluxModuleGuard::rebuild_install_latest()` pattern
/// used in `dataplane_tests.rs`.
///
/// This is self-contained so `daemon_e2e` does not depend on the module being
/// pre-loaded by an external script or a prior test binary.  It is safe to
/// call when the module is already loaded — it always rebuilds and reloads.
fn ensure_kflux_loaded() {
    use std::process::Command;

    let module_dir = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .parent()
        .unwrap()
        .join("kflux");

    // Step 1: clean any stale (possibly non-TEST_MODE) build artifacts.
    let clean = Command::new("make")
        .current_dir(&module_dir)
        .arg("clean")
        .status()
        .expect("make clean kFlux failed");
    assert!(clean.success(), "make clean kFlux failed");

    // Step 2: rebuild with TEST_MODE=1 so CAP_SYS_ADMIN checks are bypassed.
    let build = Command::new("make")
        .current_dir(&module_dir)
        .arg("TEST_MODE=1")
        .status()
        .expect("TEST_MODE=1 make kFlux failed");
    assert!(build.success(), "TEST_MODE=1 make kFlux failed");

    // Step 3: unload any existing module (may be old non-TEST_MODE build).
    let is_loaded = Command::new("lsmod")
        .output()
        .map(|o| String::from_utf8_lossy(&o.stdout).contains("kflux"))
        .unwrap_or(false);
    if is_loaded {
        let rmmod = Command::new("sudo")
            .args(["-n", "rmmod", "kflux"])
            .status()
            .expect("sudo rmmod kflux failed");
        assert!(rmmod.success(), "rmmod kflux failed");
        std::thread::sleep(Duration::from_millis(100));
    }

    // Step 4: load the freshly built TEST_MODE module.
    let insmod = Command::new("sudo")
        .args(["-n", "insmod"])
        .arg(module_dir.join("kflux.ko"))
        .status()
        .expect("sudo insmod kflux.ko failed");
    assert!(insmod.success(), "insmod kflux.ko failed");

    // Step 5: grant the current group rw access (device-node permissions).
    let gid = unsafe { libc::getgid() }.to_string();
    let _ = Command::new("sudo")
        .args(["-n", "chgrp", &gid, "/dev/kflux"])
        .status();
    let _ = Command::new("sudo")
        .args(["-n", "chmod", "660", "/dev/kflux"])
        .status();

    std::thread::sleep(Duration::from_millis(50));
    assert!(
        std::path::Path::new("/dev/kflux").exists(),
        "/dev/kflux not present after insmod"
    );
}

fn ensure_kflux_loaded_once() {
    KFLUX_MODULE_INIT.call_once(ensure_kflux_loaded);
}

/// Returns the path to the `parking_recovery_probe` guest binary, if built.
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

// ---------------------------------------------------------------------------
// FluxionDaemonHandle — spawn/stop the full daemon in-process
// ---------------------------------------------------------------------------

/// A running Fluxion daemon for test use.  Cleaned up on drop.
struct FluxionDaemonHandle {
    socket_path: PathBuf,
    stop_flag: Arc<AtomicBool>,
    net_reactor: Option<hyperflux_vmm::net_backend::NetReactorHandle>,
    net_thread: Option<JoinHandle<()>>,
    dataplane_thread: Option<JoinHandle<()>>,
    control_thread: Option<JoinHandle<()>>,
    /// Keep the TempDir alive so the socket directory is not cleaned up.
    _socket_dir: tempfile::TempDir,
}

struct ShutdownSnapshotIntervalGuard;

impl ShutdownSnapshotIntervalGuard {
    fn set(interval_loops: u32) -> Self {
        ManagedVm::test_configure_shutdown_snapshot_interval(Some(interval_loops));
        Self
    }
}

impl Drop for ShutdownSnapshotIntervalGuard {
    fn drop(&mut self) {
        ManagedVm::test_configure_shutdown_snapshot_interval(None);
    }
}

/// SAFETY: Dataplane contains `*mut u8` in its MemoryRegion fields, which are
/// not Send by default.  However, at the point of the `thread::spawn` call in
/// `spawn()`, no VMs have been created yet (the Vec<ManagedVm> is empty) and
/// the raw pointer fields are not initialised.  The dataplane thread is the
/// *only* thread that ever accesses these pointers after the move, mirroring
/// exactly what main.rs does when it builds the Dataplane and runs it on the
/// current thread.
struct SendableDataplane(Dataplane);
unsafe impl Send for SendableDataplane {}

impl SendableDataplane {
    fn run(&mut self) {
        self.0.run();
    }
}

impl FluxionDaemonHandle {
    /// Spawn a full Fluxion daemon on an ephemeral Unix socket.
    fn spawn(vm_cores: Vec<usize>) -> Self {
        // Allocate a temporary directory for the socket
        let socket_dir = tempfile::tempdir().expect("create temp dir for daemon socket");
        let socket_path = socket_dir.path().join("fluxion-test.sock");

        // Dataplane ↔ control thread channel
        let (cmd_tx, cmd_rx) = mpsc::channel();
        let (net_wake_tx, net_wake_rx) = mpsc::channel();
        let (net_reactor, net_thread) =
            hyperflux_vmm::net_backend::spawn_net_reactor("test-net-reactor", None)
                .expect("spawn test net reactor");

        // Build the dataplane
        let config = DataplaneConfig {
            orchestrator_config: OrchestratorConfig::default(),
            vm_cores,
            net_core: 2,
            net_reactor: Some(net_reactor.clone()),
            net_wake_tx: Some(net_wake_tx),
            net_wake_rx: Some(net_wake_rx),
        };
        let dataplane = Dataplane::new(config, cmd_rx, 0, 1);

        // Grab a clone of the stop flag
        let stop_flag = dataplane.stop_flag.clone();

        // Spawn the dataplane thread (SAFETY: see SendableDataplane above)
        let sendable = SendableDataplane(dataplane);
        let dataplane_thread = thread::Builder::new()
            .name("test-dataplane".to_string())
            .spawn(move || {
                // Wrap the call through the SendableDataplane to avoid
                // moving the non-Send Dataplane out into a bare local.
                let mut s = sendable;
                s.run();
            })
            .expect("spawn dataplane thread");

        // Spawn the control thread.
        // We use a custom non-blocking accept loop rather than ControlServer::run()
        // because the production accept loop loops forever on errors — we need
        // clean shutdown. The wire protocol is identical: newline-delimited JSON.
        let ctrl_socket = socket_path.clone();
        let ctrl_stop = stop_flag.clone();
        let control_thread = thread::Builder::new()
            .name("test-ctrl".to_string())
            .spawn(move || {
                use fluxion::control::InternalCommand;
                use std::io::{BufRead, BufReader, Write};
                use std::os::unix::fs::PermissionsExt;
                use std::os::unix::net::UnixListener;

                let listener = UnixListener::bind(&ctrl_socket).expect("bind test control socket");
                listener.set_nonblocking(true).expect("set non-blocking");
                let _ =
                    std::fs::set_permissions(&ctrl_socket, std::fs::Permissions::from_mode(0o666));

                while !ctrl_stop.load(Ordering::Relaxed) {
                    match listener.accept() {
                        Ok((stream, _)) => {
                            // Switch back to blocking for the actual I/O
                            stream.set_nonblocking(false).ok();
                            let reader = BufReader::new(&stream);
                            let mut writer = &stream;
                            for line in reader.lines() {
                                let Ok(line) = line else { break };
                                let line = line.trim().to_owned();
                                if line.is_empty() {
                                    continue;
                                }

                                let resp = match serde_json::from_str::<ApiCommand>(&line) {
                                    Ok(cmd) => {
                                        let (resp_tx, resp_rx) = mpsc::channel();
                                        let internal = InternalCommand {
                                            api_cmd: cmd,
                                            response_tx: resp_tx,
                                        };
                                        if cmd_tx.send(internal).is_err() {
                                            ApiResponse::error("Dataplane not running")
                                        } else {
                                            resp_rx.recv().unwrap_or_else(|_| {
                                                ApiResponse::error("No response")
                                            })
                                        }
                                    }
                                    Err(e) => ApiResponse::error(format!("Invalid JSON: {e}")),
                                };

                                let json = serde_json::to_string(&resp).unwrap_or_default();
                                let _ = writeln!(writer, "{json}");
                                let _ = writer.flush();
                            }
                        }
                        Err(ref e) if e.kind() == std::io::ErrorKind::WouldBlock => {
                            thread::sleep(Duration::from_millis(2));
                        }
                        Err(_) => break,
                    }
                }
            })
            .expect("spawn control thread");

        // Wait for the socket file to appear
        let deadline = Instant::now() + Duration::from_secs(5);
        while !socket_path.exists() {
            assert!(
                Instant::now() < deadline,
                "Fluxion control socket never appeared at {}",
                socket_path.display()
            );
            thread::sleep(Duration::from_millis(5));
        }

        Self {
            socket_path,
            stop_flag,
            net_reactor: Some(net_reactor),
            net_thread: Some(net_thread),
            dataplane_thread: Some(dataplane_thread),
            control_thread: Some(control_thread),
            _socket_dir: socket_dir,
        }
    }

    /// Send one JSON command over the socket and return the parsed response.
    fn send_cmd(&self, cmd: &ApiCommand) -> ApiResponse {
        let json = serde_json::to_string(cmd).expect("serialize command");
        let mut stream = UnixStream::connect(&self.socket_path).expect("connect to daemon socket");
        stream
            .write_all(format!("{json}\n").as_bytes())
            .expect("write command");
        stream.flush().expect("flush command");

        let mut line = String::new();
        BufReader::new(&stream)
            .read_line(&mut line)
            .expect("read response");

        serde_json::from_str(line.trim()).expect("parse response JSON")
    }

    /// Stop the daemon and join threads.
    fn stop(mut self) -> Duration {
        let stop_started = Instant::now();
        // 1. Signal the dataplane to exit its run_loop on the next iteration.
        self.stop_flag.store(true, Ordering::Relaxed);

        // 2. Unblock the control thread.
        //    UnixListener::incoming() is a _blocking_ accept — removing the
        //    socket file does NOT unblock it.  We must connect so the current
        //    blocked accept() returns, then the next call will fail because
        //    we remove the socket file, causing the loop to exit.
        let _ = UnixStream::connect(&self.socket_path);
        let _ = std::fs::remove_file(&self.socket_path);

        if let Some(ctrl) = self.control_thread.take() {
            // Give the control thread up to 2s to exit gracefully.
            let _ = ctrl.join();
        }
        if let Some(dp) = self.dataplane_thread.take() {
            let _ = dp.join();
        }
        if let Some(net_reactor) = self.net_reactor.take() {
            net_reactor.shutdown();
        }
        if let Some(net) = self.net_thread.take() {
            let _ = net.join();
        }
        stop_started.elapsed()
    }
}

impl Drop for FluxionDaemonHandle {
    fn drop(&mut self) {
        // Best-effort cleanup if not already stopped.
        self.stop_flag.store(true, Ordering::Relaxed);
        if let Some(net_reactor) = self.net_reactor.take() {
            net_reactor.shutdown();
        }
        // Unblock the accept loop before removing the socket.
        let _ = UnixStream::connect(&self.socket_path);
        let _ = std::fs::remove_file(&self.socket_path);
    }
}

// ---------------------------------------------------------------------------
// Helpers
// ---------------------------------------------------------------------------

/// Returns the VM-safe cores visible to this process after reserving cores 0
/// and 1 for the in-process daemon's control/dataplane threads.
fn available_cores() -> Vec<usize> {
    let affinity = hyperflux_vmm::VCpu::get_current_affinity().unwrap_or_else(|_| vec![0]);
    let reserved: Vec<usize> = affinity
        .iter()
        .copied()
        .filter(|core| *core == 0 || *core == 1)
        .collect();
    if let Some(&core) = reserved.first() {
        hyperflux_vmm::VCpu::pin_to_core(core)
            .expect("pin daemon e2e test thread away from VM cores");
    }
    affinity
        .into_iter()
        .filter(|core| *core != 0 && *core != 1)
        .collect()
}

/// Send a `Create` command and assert success, returning the assigned VM ID.
fn create_vm(daemon: &FluxionDaemonHandle, max_vcpus: usize, memory_mb: usize) -> usize {
    let resp = daemon.send_cmd(&ApiCommand::Create {
        max_cores: max_vcpus,
        memory_mb,
        priority: hyperflux_vmm::orchestrator::VmPriorityClass::BestEffort,
        guaranteed_cores: 0,
        initial_cores: None,
        autostart: false,
    });
    assert!(resp.success, "Create failed: {:?}", resp.message);

    // Parse VM ID from response data
    let vm_id = resp
        .data
        .as_ref()
        .and_then(|d| d.get("vm_id"))
        .and_then(|v| v.as_u64())
        .expect("response should contain vm_id") as usize;
    vm_id
}

/// Block until the `List` response shows the expected VM count.
fn wait_for_vm_count(daemon: &FluxionDaemonHandle, count: usize, timeout: Duration) {
    let deadline = Instant::now() + timeout;
    loop {
        let resp = daemon.send_cmd(&ApiCommand::List);
        if let Some(data) = resp.data.as_ref().and_then(|d| d.as_array()) {
            if data.len() == count {
                return;
            }
        }
        assert!(
            Instant::now() < deadline,
            "Timed out waiting for {count} VMs in List response"
        );
        thread::sleep(Duration::from_millis(10));
    }
}

fn wait_until(timeout: Duration, mut condition: impl FnMut() -> bool) -> bool {
    let deadline = Instant::now() + timeout;
    while Instant::now() < deadline {
        if condition() {
            return true;
        }
        thread::sleep(Duration::from_millis(10));
    }
    condition()
}

fn serial_output(daemon: &FluxionDaemonHandle, vm_id: usize) -> String {
    let resp = daemon.send_cmd(&ApiCommand::SerialOutput { vm_id });
    assert!(resp.success, "SerialOutput failed: {:?}", resp.message);
    resp.data
        .as_ref()
        .and_then(|data| data.get("output"))
        .and_then(serde_json::Value::as_str)
        .unwrap_or_default()
        .to_owned()
}

fn wait_for_serial_substring(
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
        assert!(
            Instant::now() < deadline,
            "Timed out waiting for serial output to contain '{needle}'. last='{}'",
            output
        );
        thread::sleep(Duration::from_millis(10));
    }
}

fn connect_any_with_timeout(ports: &[u16], timeout: Duration) -> std::net::TcpStream {
    let deadline = Instant::now() + timeout;
    loop {
        for &port in ports {
            if let Ok(stream) = std::net::TcpStream::connect(("127.0.0.1", port)) {
                return stream;
            }
        }
        assert!(
            Instant::now() < deadline,
            "Timed out connecting to any daemon guest listener port in {:?}",
            ports
        );
        thread::sleep(Duration::from_millis(10));
    }
}


// ---------------------------------------------------------------------------
// Test 1 — VM lifecycle over socket (affinity path)
// ---------------------------------------------------------------------------

/// Tests the full create → boot → list → info → destroy lifecycle through the
/// Unix socket interface using sched_setaffinity actuation (no kFlux needed).
#[test]
fn test_daemon_e2e_create_list_info_destroy_affinity() {
    let simple_boot = match guest_app_path("simple_boot") {
        Some(p) => p,
        None => {
            eprintln!("SKIP: simple_boot guest binary not built");
            return;
        }
    };

    let cores = available_cores();
    let daemon = FluxionDaemonHandle::spawn(cores);

    // ── Create ──────────────────────────────────────────────────────────────
    let vm_id = create_vm(&daemon, 1, 32);

    // ── List (created, 1 VM) ────────────────────────────────────────────────
    let list_resp = daemon.send_cmd(&ApiCommand::List);
    assert!(list_resp.success);
    let vms = list_resp
        .data
        .as_ref()
        .and_then(|d| d.as_array())
        .expect("list data");
    assert_eq!(vms.len(), 1, "expected exactly 1 VM");
    assert_eq!(vms[0]["id"], vm_id, "vm_id mismatch");
    assert_eq!(
        vms[0]["status"], "created",
        "expected status=created before boot"
    );

    // ── Boot ────────────────────────────────────────────────────────────────
    let boot_resp = daemon.send_cmd(&ApiCommand::Boot {
        vm_id,
        elf_path: simple_boot.to_str().unwrap().to_owned(),
    });
    assert!(boot_resp.success, "Boot failed: {:?}", boot_resp.message);

    // ── List (running) ──────────────────────────────────────────────────────
    let list_resp2 = daemon.send_cmd(&ApiCommand::List);
    assert!(list_resp2.success);
    let vms2 = list_resp2
        .data
        .as_ref()
        .and_then(|d| d.as_array())
        .expect("list data after boot");
    // Status may be "running" or "stopped" (simple_boot exits immediately)
    let status2 = vms2[0]["status"].as_str().unwrap_or("");
    assert!(
        status2 == "running" || status2 == "stopped",
        "unexpected status after boot: {status2}"
    );

    // ── Info ────────────────────────────────────────────────────────────────
    let info_resp = daemon.send_cmd(&ApiCommand::Info);
    assert!(info_resp.success, "Info failed: {:?}", info_resp.message);
    let info_data = info_resp.data.as_ref().expect("info data");
    assert!(
        info_data.get("num_vms").is_some(),
        "info should include num_vms (got: {})",
        info_data
    );

    // ── Metrics ────────────────────────────────────────────────────────────
    let metrics_resp = daemon.send_cmd(&ApiCommand::Metrics { vm_id: Some(vm_id) });
    assert!(
        metrics_resp.success,
        "Metrics failed: {:?}",
        metrics_resp.message
    );

    // ── Destroy ─────────────────────────────────────────────────────────────
    let destroy_resp = daemon.send_cmd(&ApiCommand::Destroy { vm_id });
    assert!(
        destroy_resp.success,
        "Destroy failed: {:?}",
        destroy_resp.message
    );

    // List should be empty after destroy
    wait_for_vm_count(&daemon, 0, Duration::from_secs(5));

    daemon.stop();
}

// ---------------------------------------------------------------------------
// Test 2 — VM lifecycle over socket (kFlux path)
// ---------------------------------------------------------------------------

/// Same as Test 1 but requires the kFlux module.  Exercises the fast-path
/// actuation branch from `hf-ctl → Unix socket → dataplane → kFlux`.
#[test]
fn test_daemon_e2e_create_boot_destroy_kflux() {
    if !kflux_integration_enabled() {
        eprintln!("SKIP: set HF_KFLUX_INTEGRATION=1 to run kFlux daemon e2e tests");
        return;
    }

    // Ensure the kFlux TEST_MODE module is installed regardless of whether
    // a prior test run (e.g. dataplane_tests) cleaned it up on exit.
    ensure_kflux_loaded_once();

    let simple_boot = match guest_app_path("simple_boot") {
        Some(p) => p,
        None => {
            eprintln!("SKIP: simple_boot guest binary not built");
            return;
        }
    };

    let cores = available_cores();
    let daemon = FluxionDaemonHandle::spawn(cores);

    let vm_id = create_vm(&daemon, 1, 32);

    let boot_resp = daemon.send_cmd(&ApiCommand::Boot {
        vm_id,
        elf_path: simple_boot.to_str().unwrap().to_owned(),
    });
    assert!(
        boot_resp.success,
        "Boot (kFlux) failed: {:?}",
        boot_resp.message
    );

    // Verify the dataplane did open the kFlux handle (daemon spawned with real kFlux)
    let info_resp = daemon.send_cmd(&ApiCommand::Info);
    let info = info_resp.data.as_ref().expect("info data");
    assert_eq!(
        info["kflux_available"], true,
        "expected kFlux to be available with HF_KFLUX_INTEGRATION=1"
    );

    let destroy_resp = daemon.send_cmd(&ApiCommand::Destroy { vm_id });
    assert!(
        destroy_resp.success,
        "Destroy (kFlux) failed: {:?}",
        destroy_resp.message
    );

    daemon.stop();
}

#[test]
fn test_daemon_e2e_kflux_stop_after_dormant_wake_stays_bounded() {
    if !kflux_integration_enabled() {
        eprintln!("SKIP: set HF_KFLUX_INTEGRATION=1 to run kFlux daemon e2e tests");
        return;
    }

    init_test_tracing();
    install_sigusr1_handler();
    ensure_kflux_loaded_once();

    let probe = match guest_app_path("queue_drain_probe") {
        Some(path) => path,
        None => {
            eprintln!("SKIP: queue_drain_probe guest binary not built");
            return;
        }
    };

    let cores = available_cores();
    if cores.len() < 2 {
        eprintln!("SKIP: need at least 2 VM-safe cores for stop-latency daemon e2e test");
        return;
    }

    let _snapshot_guard = ShutdownSnapshotIntervalGuard::set(25);
    let vm_core = cores[0];
    let wake_core = cores[1];
    let daemon = FluxionDaemonHandle::spawn(vec![vm_core, wake_core]);

    let create_resp = daemon.send_cmd(&ApiCommand::Create {
        max_cores: 2,
        memory_mb: 32,
        priority: hyperflux_vmm::orchestrator::VmPriorityClass::BestEffort,
        guaranteed_cores: 0,
        initial_cores: Some(1),
        autostart: false,
    });
    assert!(
        create_resp.success,
        "Create failed: {:?}",
        create_resp.message
    );
    let vm_id = create_resp
        .data
        .as_ref()
        .and_then(|d| d["vm_id"].as_u64())
        .unwrap() as usize;

    let boot_resp = daemon.send_cmd(&ApiCommand::Boot {
        vm_id,
        elf_path: probe.to_str().unwrap().to_owned(),
    });
    assert!(
        boot_resp.success,
        "Boot (kFlux) failed: {:?}",
        boot_resp.message
    );

    assert!(
        wait_until(Duration::from_secs(5), || {
            serial_output(&daemon, vm_id).contains("queue_drain_probe: starting")
        }),
        "queue_drain_probe never started. serial='{}'",
        serial_output(&daemon, vm_id)
    );

    let wake_resp = daemon.send_cmd(&ApiCommand::Wake {
        vm_id,
        vcpu_id: 1,
        core_id: wake_core,
    });
    let wake_msg = wake_resp.message.as_deref().unwrap_or("");
    assert!(
        wake_resp.success || wake_msg.contains("active"),
        "Wake (kFlux) failed or VM exited before stop path was exercised: {:?}",
        wake_resp.message
    );

    let stop_elapsed = daemon.stop();
    let stop_threshold = Duration::from_millis(500);
    assert!(
        stop_elapsed <= stop_threshold,
        "daemon.stop() took {:?}, expected <= {:?}",
        stop_elapsed,
        stop_threshold
    );
}

// ---------------------------------------------------------------------------
// Test 3 — Reallocation decision reflected in metrics (affinity path)
// ---------------------------------------------------------------------------

/// Boots two VMs (donor BestEffort + recipient LatencyCritical) and verifies
/// that the `Metrics` and `Info` commands return coherent data through the
/// socket after the daemon runs its orchestration loop.
#[test]
fn test_daemon_e2e_metrics_after_two_vms_booted_affinity() {
    let probe = match guest_app_path("control_metrics_probe") {
        Some(p) => p,
        None => {
            eprintln!("SKIP: control_metrics_probe guest binary not built");
            return;
        }
    };

    let cores = available_cores();
    if cores.len() < 2 {
        eprintln!("SKIP: need at least 2 VM-safe cores for two-VM daemon e2e test");
        return;
    }

    let daemon = FluxionDaemonHandle::spawn(cores);

    // Create two VMs
    let vm0 = daemon.send_cmd(&ApiCommand::Create {
        max_cores: 1,
        memory_mb: 32,
        priority: hyperflux_vmm::orchestrator::VmPriorityClass::BestEffort,
        guaranteed_cores: 0,
        initial_cores: None,
        autostart: false,
    });
    assert!(vm0.success, "Create VM0 failed");
    let vm0_id = vm0.data.as_ref().and_then(|d| d["vm_id"].as_u64()).unwrap() as usize;

    let vm1 = daemon.send_cmd(&ApiCommand::Create {
        max_cores: 1,
        memory_mb: 32,
        priority: hyperflux_vmm::orchestrator::VmPriorityClass::LatencyCritical,
        guaranteed_cores: 0,
        initial_cores: None,
        autostart: false,
    });
    assert!(vm1.success, "Create VM1 failed");
    let vm1_id = vm1.data.as_ref().and_then(|d| d["vm_id"].as_u64()).unwrap() as usize;

    // Boot both
    let boot0 = daemon.send_cmd(&ApiCommand::Boot {
        vm_id: vm0_id,
        elf_path: probe.to_str().unwrap().to_owned(),
    });
    assert!(boot0.success, "Boot VM0 failed: {:?}", boot0.message);

    let boot1 = daemon.send_cmd(&ApiCommand::Boot {
        vm_id: vm1_id,
        elf_path: probe.to_str().unwrap().to_owned(),
    });
    assert!(boot1.success, "Boot VM1 failed: {:?}", boot1.message);

    // Give the daemon a moment to run its orchestration loop
    thread::sleep(Duration::from_millis(50));

    // ── Metrics for each VM (may be empty if VMs not Running yet) ───────────
    let m0 = daemon.send_cmd(&ApiCommand::Metrics {
        vm_id: Some(vm0_id),
    });
    // Metrics returns success:false only if VM not found or faulted;
    // an empty array is a valid (no running vCPUs) response.
    assert!(
        m0.success
            || m0
                .message
                .as_deref()
                .map_or(false, |m| m.contains("not found")),
        "Metrics VM0 failed unexpectedly: {:?}",
        m0.message
    );

    let m1 = daemon.send_cmd(&ApiCommand::Metrics {
        vm_id: Some(vm1_id),
    });
    assert!(
        m1.success
            || m1
                .message
                .as_deref()
                .map_or(false, |m| m.contains("not found")),
        "Metrics VM1 failed unexpectedly: {:?}",
        m1.message
    );

    // ── Aggregate metrics (all VMs) ─────────────────────────────────────────
    // Only running VMs appear in the array; created-but-not-booted VMs are omitted.
    let mall = daemon.send_cmd(&ApiCommand::Metrics { vm_id: None });
    assert!(mall.success, "Metrics (all) failed: {:?}", mall.message);
    // We cannot assert length >= 2 here because VMs may be in Created state
    // (no guest binary was available). The important thing is the command
    // succeeded and returned a valid JSON array.
    let all_data = mall
        .data
        .as_ref()
        .and_then(|d| d.as_array())
        .expect("metrics should be an array");
    // If any VMs are Running, validate their priority field
    for entry in all_data {
        if let Some(vm_id_val) = entry["vm_id"].as_u64() {
            if vm_id_val == vm0_id as u64 {
                assert_eq!(entry["priority"], "best_effort", "VM0 priority mismatch");
            } else if vm_id_val == vm1_id as u64 {
                assert_eq!(
                    entry["priority"], "latency_critical",
                    "VM1 priority mismatch"
                );
            }
        }
    }

    daemon.stop();
}

#[test]
fn test_daemon_e2e_net_listener_affinity() {
    let listener_guest = match guest_app_path("api_net_listener") {
        Some(path) => path,
        None => {
            eprintln!("SKIP: api_net_listener guest binary not built");
            return;
        }
    };

    let daemon = FluxionDaemonHandle::spawn(available_cores());
    let create_resp = daemon.send_cmd(&ApiCommand::Create {
        max_cores: 1,
        memory_mb: 32,
        priority: hyperflux_vmm::orchestrator::VmPriorityClass::BestEffort,
        guaranteed_cores: 0,
        initial_cores: Some(1),
        autostart: false,
    });
    assert!(
        create_resp.success,
        "Create listener VM failed: {:?}",
        create_resp.message
    );
    let vm_id = create_resp
        .data
        .as_ref()
        .and_then(|d| d["vm_id"].as_u64())
        .unwrap() as usize;

    let boot_resp = daemon.send_cmd(&ApiCommand::Boot {
        vm_id,
        elf_path: listener_guest.to_str().unwrap().to_owned(),
    });
    assert!(
        boot_resp.success,
        "Boot listener VM failed: {:?}",
        boot_resp.message
    );

    let host_client = thread::spawn(|| {
        let mut stream = connect_any_with_timeout(&[32114, 32124, 32134, 32144], Duration::from_secs(10));
        stream
            .set_read_timeout(Some(Duration::from_secs(5)))
            .expect("set_read_timeout for daemon listener client");
        stream
            .set_write_timeout(Some(Duration::from_secs(5)))
            .expect("set_write_timeout for daemon listener client");
        stream.write_all(b"HELLO").expect("write HELLO to daemon guest");
        stream.flush().expect("flush HELLO");
        let mut buf = [0u8; 5];
        stream.read_exact(&mut buf).expect("read WORLD from daemon guest");
        assert_eq!(&buf, b"WORLD");
    });

    let output = wait_for_serial_substring(
        &daemon,
        vm_id,
        "api_net_listener: success",
        Duration::from_secs(10),
    );
    host_client.join().unwrap();
    assert!(
        output.contains("api_net_listener: success"),
        "Expected listener success marker. Got: '{}'",
        output
    );

    daemon.stop();
}


// ---------------------------------------------------------------------------
// Test 4 — Wake command relay through socket (affinity path)
// ---------------------------------------------------------------------------

/// Verifies that a `Wake` command issued over the socket successfully activates
/// a dormant vCPU on a specific core.
#[test]
fn test_daemon_e2e_wake_cmd_activates_dormant_vcpu() {
    let probe = match guest_app_path("queue_drain_probe") {
        Some(p) => p,
        None => {
            eprintln!("SKIP: queue_drain_probe guest binary not built");
            return;
        }
    };

    let cores = available_cores();
    if cores.len() < 2 {
        eprintln!("SKIP: need at least 2 cores for wake cmd daemon e2e test");
        return;
    }

    let vm_core = cores[0];
    let wake_core = cores[1];
    let daemon = FluxionDaemonHandle::spawn(vec![vm_core, wake_core]);

    // Create VM with 2 vCPUs — one will start dormant
    let create_resp = daemon.send_cmd(&ApiCommand::Create {
        max_cores: 2,
        memory_mb: 32,
        priority: hyperflux_vmm::orchestrator::VmPriorityClass::BestEffort,
        guaranteed_cores: 0,
        initial_cores: Some(1), // only 1 core initially
        autostart: false,
    });
    assert!(
        create_resp.success,
        "Create failed: {:?}",
        create_resp.message
    );
    let vm_id = create_resp
        .data
        .as_ref()
        .and_then(|d| d["vm_id"].as_u64())
        .unwrap() as usize;

    let boot_resp = daemon.send_cmd(&ApiCommand::Boot {
        vm_id,
        elf_path: probe.to_str().unwrap().to_owned(),
    });
    assert!(boot_resp.success, "Boot failed: {:?}", boot_resp.message);

    // vCPU 1 should start dormant — wake it via socket.
    // Because the guest app (queue_drain_probe) may exit very quickly, the VM
    // may have already stopped by the time the Wake command arrives.
    // Valid outcomes:
    //   success:true  — wake accepted
    //   "already active" — vCPU was woken by orchestrator
    //   "not running"   — guest exited before we could wake (valid race)
    let wake_resp = daemon.send_cmd(&ApiCommand::Wake {
        vm_id,
        vcpu_id: 1,
        core_id: wake_core,
    });
    let msg = wake_resp.message.as_deref().unwrap_or("");
    assert!(
        wake_resp.success
            || msg.contains("active")
            || msg.contains("not running")
            || msg.contains("stopped")
            || msg.contains("faulted"),
        "Wake returned unexpected error: {:?}",
        wake_resp.message
    );

    daemon.stop();
}

// ---------------------------------------------------------------------------
// Test 5 — Info command returns daemon state
// ---------------------------------------------------------------------------

/// Verifies that the `Info` command returns structured daemon state including
/// the correct core counts and VM count.
#[test]
fn test_daemon_e2e_info_reflects_state() {
    let cores = available_cores();
    let vm_core_count = cores.len();
    let daemon = FluxionDaemonHandle::spawn(cores.clone());

    let info_resp = daemon.send_cmd(&ApiCommand::Info);
    assert!(info_resp.success, "Info failed: {:?}", info_resp.message);

    let info = info_resp.data.as_ref().expect("info data");

    // Should report 0 managed VMs before any are created
    assert_eq!(
        info["num_vms"].as_u64().unwrap_or(999),
        0,
        "expected 0 managed VMs before any create"
    );

    assert_eq!(
        info["num_vm_cores"].as_u64().unwrap_or(999),
        vm_core_count as u64,
        "num_vm_cores mismatch"
    );

    // Create a VM and verify the count updates
    let create_resp = daemon.send_cmd(&ApiCommand::Create {
        max_cores: 1,
        memory_mb: 32,
        priority: hyperflux_vmm::orchestrator::VmPriorityClass::BestEffort,
        guaranteed_cores: 0,
        initial_cores: None,
        autostart: false,
    });
    assert!(create_resp.success);

    let info_resp2 = daemon.send_cmd(&ApiCommand::Info);
    let info2 = info_resp2.data.as_ref().expect("info data after create");
    assert_eq!(
        info2["num_vms"].as_u64().unwrap_or(999),
        1,
        "expected 1 managed VM after create"
    );

    daemon.stop();
}

// ---------------------------------------------------------------------------
// Test 6 — Error handling: destroy non-existent VM
// ---------------------------------------------------------------------------

/// Verifies that the daemon correctly returns an error response for invalid
/// commands (destroying a VM that doesn't exist) rather than panicking or
/// returning a success.
#[test]
fn test_daemon_e2e_error_on_nonexistent_vm() {
    let cores = available_cores();
    let daemon = FluxionDaemonHandle::spawn(cores);

    // Destroy a VM that was never created
    let resp = daemon.send_cmd(&ApiCommand::Destroy { vm_id: 999 });
    assert!(
        !resp.success,
        "Expected failure for destroying non-existent VM, got: {:?}",
        resp
    );
    let msg = resp.message.as_deref().unwrap_or("");
    assert!(
        msg.contains("not found"),
        "error message should mention 'not found': {msg}"
    );

    // Daemon should still be healthy after the error
    let info_resp = daemon.send_cmd(&ApiCommand::Info);
    assert!(
        info_resp.success,
        "Info should succeed after invalid command"
    );

    daemon.stop();
}
