//! Test-support utilities for Fluxion.
//!
//! This module is gated on the `testing` cargo feature and is **not**
//! compiled in production builds. It exposes a [`FluxionDaemonHandle`]
//! that spawns a real Fluxion daemon in-process (control thread +
//! dataplane thread behind a Unix socket) for end-to-end integration
//! tests and the scenario runner (`eval/scenarios/`).
//!
//! The handle mirrors what `src/main.rs` does when the production
//! daemon boots, minus systemd/signal plumbing. Consumers drive it
//! through the same newline-delimited JSON wire protocol that `hf-ctl`
//! uses in production.
//!
//! # Why this lives in the library
//!
//! The scenario runner in `eval/scenarios/` needs the exact same
//! daemon-spawn behavior to exercise 3-VM colocation; extracting to one
//! source-of-truth keeps both consumers in lockstep (see
//! `tests/daemon_e2e.rs`).

use std::io::{BufRead, BufReader, Write};
use std::os::unix::net::{UnixListener, UnixStream};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::mpsc;
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant};

use hyperflux_common::telemetry::HarvestSink;
use hyperflux_vmm::net_backend::{self, NetReactorHandle};
use hyperflux_vmm::orchestrator::OrchestratorConfig;

use crate::control::{ApiCommand, ApiResponse, InternalCommand};
use crate::dataplane::{ActuationBackend, Dataplane, DataplaneConfig};

/// A running Fluxion daemon spawned in-process.
///
/// Owns the control/dataplane threads, the Unix socket temp directory,
/// and the net reactor handle. Dropping the handle performs a
/// best-effort shutdown; callers should prefer [`Self::stop`] for a
/// deterministic join and timing capture.
pub struct FluxionDaemonHandle {
    socket_path: PathBuf,
    stop_flag: Arc<AtomicBool>,
    net_reactor: Option<NetReactorHandle>,
    net_thread: Option<JoinHandle<()>>,
    dataplane_thread: Option<JoinHandle<()>>,
    control_thread: Option<JoinHandle<()>>,
    /// Keep the TempDir alive so the socket directory is not cleaned up.
    _socket_dir: tempfile::TempDir,
}

/// SAFETY: [`Dataplane`] contains `*mut u8` in its `MemoryRegion`
/// fields, which are not `Send` by default. However, at the point of
/// the `thread::spawn` call in [`FluxionDaemonHandle::spawn`], no VMs
/// have been created yet (the internal `Vec<ManagedVm>` is empty) and
/// the raw pointer fields are not initialised. The dataplane thread is
/// the *only* thread that ever accesses these pointers after the move,
/// mirroring exactly what `main.rs` does when it builds the `Dataplane`
/// and runs it on the current thread.
struct SendableDataplane(Dataplane);
// SAFETY: see the doc comment above the struct.
unsafe impl Send for SendableDataplane {}

impl SendableDataplane {
    fn run(&mut self) {
        self.0.run();
    }
}

impl FluxionDaemonHandle {
    /// Spawn a full Fluxion daemon on an ephemeral Unix socket.
    ///
    /// `vm_cores` is the list of physical cores the dataplane may
    /// schedule VM vCPUs on. Callers must have pinned themselves away
    /// from any core in `vm_cores` before invoking, so the dataplane's
    /// core allocations do not collide with the driver thread; the
    /// `available_cores()` helper used by daemon-e2e tests handles this
    /// by reserving cores 0 and 1 for the daemon.
    pub fn spawn(vm_cores: Vec<usize>) -> Self {
        Self::spawn_inner(
            vm_cores,
            None,
            OrchestratorConfig::default(),
            ActuationBackend::Affinity,
        )
    }

    /// Like [`Self::spawn`] but selects the dataplane actuation backend.
    ///
    /// The default test helper intentionally uses affinity so ordinary
    /// non-root integration tests do not depend on `/dev/kflux`. Live kFlux
    /// tests can opt into `ActuationBackend::Kflux` after installing the test
    /// kernel module.
    pub fn spawn_with_actuation_backend(
        vm_cores: Vec<usize>,
        actuation_backend: ActuationBackend,
    ) -> Self {
        Self::spawn_inner(
            vm_cores,
            None,
            OrchestratorConfig::default(),
            actuation_backend,
        )
    }

    /// Like [`Self::spawn`] but also wires an `Arc<dyn HarvestSink>`
    /// into the dataplane before launching its thread. Used by the
    /// scenario runner so harvest-event + workload-metric records
    /// land in the **same** `telemetry.jsonl` file.
    ///
    /// Callers pass `None` to mirror [`Self::spawn`] exactly. Passing
    /// `Some(sink)` is equivalent to calling `Dataplane::set_harvest_sink`
    /// pre-thread-spawn.
    pub fn spawn_with_harvest_sink(
        vm_cores: Vec<usize>,
        harvest_sink: Option<Arc<dyn HarvestSink>>,
    ) -> Self {
        Self::spawn_inner(
            vm_cores,
            harvest_sink,
            OrchestratorConfig::default(),
            ActuationBackend::Affinity,
        )
    }

    /// Like [`Self::spawn`] but overrides the [`OrchestratorConfig`] used by
    /// the dataplane. Intended for policy-sweep tests that need
    /// to exercise non-default tunable values (e.g. reduced
    /// `needer_warmup_grace_ms` or `queue_delay_grant_threshold_ns`) without
    /// touching the production defaults.
    pub fn spawn_with_config(
        vm_cores: Vec<usize>,
        orchestrator_config: OrchestratorConfig,
    ) -> Self {
        Self::spawn_inner(
            vm_cores,
            None,
            orchestrator_config,
            ActuationBackend::Affinity,
        )
    }

    /// Combines [`Self::spawn_with_harvest_sink`] and [`Self::spawn_with_config`]:
    /// overrides both the [`OrchestratorConfig`] and the harvest-event sink.
    /// Used by the policy burst regression test so harvest events are captured
    /// in-memory alongside a custom tunable surface.
    pub fn spawn_with_config_and_harvest_sink(
        vm_cores: Vec<usize>,
        harvest_sink: Option<Arc<dyn HarvestSink>>,
        orchestrator_config: OrchestratorConfig,
    ) -> Self {
        Self::spawn_inner(
            vm_cores,
            harvest_sink,
            orchestrator_config,
            ActuationBackend::Affinity,
        )
    }

    /// Internal: the actual spawn body. Split out so all public entry points
    /// share one implementation and can't drift.
    fn spawn_inner(
        vm_cores: Vec<usize>,
        harvest_sink: Option<Arc<dyn HarvestSink>>,
        orchestrator_config: OrchestratorConfig,
        actuation_backend: ActuationBackend,
    ) -> Self {
        hyperflux_vmm::kflux::install_sigusr1_handler()
            .expect("install SIGUSR1 handler for in-process Fluxion daemon");

        // Allocate a temporary directory for the socket
        let socket_dir = tempfile::tempdir().expect("create temp dir for daemon socket");
        let socket_path = socket_dir.path().join("fluxion-test.sock");

        // Dataplane ↔ control thread channel
        let (cmd_tx, cmd_rx) = mpsc::channel();
        let (net_wake_tx, net_wake_rx) = mpsc::channel();
        let (net_reactor, net_thread) = net_backend::spawn_net_reactor("test-net-reactor", None)
            .expect("spawn test net reactor");

        // Build the dataplane
        let config = DataplaneConfig {
            orchestrator_config,
            actuation_backend,
            vm_cores,
            net_core: 2,
            net_reactor: Some(net_reactor.clone()),
            net_wake_tx: Some(net_wake_tx),
            net_wake_rx: Some(net_wake_rx),
            #[cfg(feature = "dpdk-net")]
            dpdk_backend: None,
        };
        let mut dataplane =
            Dataplane::new(config, cmd_rx, 0, 1).expect("initialize test dataplane");

        // Wire the harvest sink BEFORE the dataplane moves into its
        // thread — `set_harvest_sink` takes `&mut self` and the
        // dataplane is thereafter owned exclusively by the dataplane
        // thread.
        if let Some(sink) = harvest_sink {
            dataplane.set_harvest_sink(sink);
        }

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
                use std::os::unix::fs::PermissionsExt;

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

    /// The Unix-socket path that `hf-ctl`-style clients connect to.
    pub fn socket_path(&self) -> &Path {
        &self.socket_path
    }

    /// Send one JSON command over the socket and return the parsed response.
    pub fn send_cmd(&self, cmd: &ApiCommand) -> ApiResponse {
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

    /// Stop the daemon and join the control/dataplane/net threads.
    /// Returns the elapsed shutdown duration.
    pub fn stop(mut self) -> Duration {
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
