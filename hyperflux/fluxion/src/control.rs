//! Control plane for Fluxion.
//!
//! Provides a Unix socket server for VM lifecycle management.
//! Uses JSON-over-Unix-socket requests so lifecycle commands stay scriptable
//! and serialized through the dataplane.
//!
//! The control thread runs an accept loop, deserializes JSON commands,
//! and sends them to the dataplane thread via an MPSC channel.

use std::collections::BTreeMap;
use std::io::{BufRead, BufReader, Write};
use std::os::unix::net::UnixListener;
use std::path::{Path, PathBuf};
use std::sync::mpsc;
use std::thread;

use hyperflux_vmm::AttachedDirSpec;
use hyperflux_vmm::VmNetConfig;
use hyperflux_vmm::orchestrator::VmPriorityClass;
use serde::{Deserialize, Serialize};
use tracing::{debug, error, info, warn};
use uuid::Uuid;

/// Default socket path for the Fluxion control plane.
pub const DEFAULT_SOCKET_PATH: &str = "/var/run/fluxion.sock";

// ---------------------------------------------------------------------------
// Wire protocol: JSON commands and responses
// ---------------------------------------------------------------------------

/// Unambiguous external reference to one VM.
///
/// Structured selectors are the canonical wire representation. The legacy
/// string form remains readable so clients from the name-only API transition
/// can continue to operate while migrating to explicit selectors.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(untagged, deny_unknown_fields)]
pub enum VmSelector {
    Id { id: usize },
    Uuid { uuid: Uuid },
    Name { name: String },
    LegacyName(String),
}

impl VmSelector {
    pub fn id(id: usize) -> Self {
        Self::Id { id }
    }

    pub fn uuid(uuid: Uuid) -> Self {
        Self::Uuid { uuid }
    }

    pub fn name(name: impl Into<String>) -> Self {
        Self::Name { name: name.into() }
    }
}

impl From<usize> for VmSelector {
    fn from(id: usize) -> Self {
        Self::id(id)
    }
}

impl From<String> for VmSelector {
    fn from(name: String) -> Self {
        Self::name(name)
    }
}

impl From<&str> for VmSelector {
    fn from(name: &str) -> Self {
        Self::name(name)
    }
}

impl PartialEq<&str> for VmSelector {
    fn eq(&self, other: &&str) -> bool {
        matches!(
            self,
            Self::Name { name } | Self::LegacyName(name) if name == other
        )
    }
}

/// A command received from hf-ctl over the Unix socket.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "cmd", rename_all = "snake_case", deny_unknown_fields)]
pub enum ApiCommand {
    /// Create a new VM with the given configuration.
    Create {
        /// Optional stable operator-facing alias. Fluxion generates `vm-<id>`
        /// when omitted. Names remain unique among managed VMs.
        #[serde(default)]
        name: Option<String>,
        /// Optional persistent identity supplied by restore/migration tooling.
        /// Normal creates omit this and let Fluxion generate a UUIDv4.
        #[serde(default)]
        uuid: Option<Uuid>,
        /// Non-unique operator metadata used for filtering and grouping.
        #[serde(default)]
        labels: BTreeMap<String, String>,
        /// Total vCPUs / elastic ceiling.
        max_cores: usize,
        memory_mb: usize,
        #[serde(default)]
        priority: VmPriorityClass,
        #[serde(default)]
        guaranteed_cores: usize,
        #[serde(default)]
        spinning_vcpus: usize,
        /// Optional Linux-style physical core set this VM may use.
        #[serde(default)]
        allowed_cores: Option<String>,
        /// Optional static guest network identity. Omitted means networking is
        /// disabled; set `mode = "packet"` for guest-owned TCP/IP.
        #[serde(default)]
        net: Option<VmNetConfig>,
    },
    /// Load an ELF binary and boot a VM.
    ///
    /// `vm` selects by daemon-local ID, persistent UUID, or unique name.
    ///
    /// `attached_dirs` is an optional list of host directories exposed
    /// to the guest via the `attached_dir` subsystem. When empty, the daemon
    /// leaves the VM's attachment table untouched and the subsystem is dormant.
    Boot {
        vm: VmSelector,
        elf_path: String,
        #[serde(default)]
        attached_dirs: Vec<AttachedDirSpec>,
        #[serde(default)]
        args: Vec<String>,
        #[serde(default)]
        env: Vec<(String, String)>,
    },
    /// Destroy a running VM.
    Destroy { vm: VmSelector },
    /// List managed VMs, optionally matching all supplied labels.
    List {
        /// Exact-match label constraints. All entries must match.
        #[serde(default)]
        labels: BTreeMap<String, String>,
    },
    /// Get metrics for a specific VM (or all if vm is None).
    Metrics {
        #[serde(default)]
        vm: Option<VmSelector>,
    },
    /// Get Fluxion daemon status.
    Info,
    /// Request safe parking of a vCPU.
    Park { vm: VmSelector, vcpu_id: usize },
    /// Park a vCPU and wait until the host can reclaim its core.
    Deschedule { vm: VmSelector, vcpu_id: usize },
    /// Force-activate a dormant vCPU on a specific physical core.
    /// Used to wake a VM that has reached 0 active cores and cannot self-activate.
    Wake {
        vm: VmSelector,
        vcpu_id: usize,
        core_id: usize,
    },
    /// Activate a vCPU on a physical core and wait until activation completes.
    Schedule {
        vm: VmSelector,
        vcpu_id: usize,
        core_id: usize,
    },
    /// Set or clear a VM's allowed physical core set.
    SetCoreSet {
        vm: VmSelector,
        /// `Some("1-4,7")` applies a Linux-style set; `None` clears it.
        allowed_cores: Option<String>,
    },
    /// Benchmark helper: deschedule and then schedule a vCPU without letting
    /// the normal dataplane policy loop interleave between the two operations.
    CoreAllocCycle {
        vm: VmSelector,
        vcpu_id: usize,
        core_id: usize,
    },
    /// Benchmark helper: transfer a donor core to a recipient vCPU through
    /// the normal park/handoff path in one dataplane command.
    CoreTransfer {
        donor_vm: VmSelector,
        donor_vcpu: usize,
        recipient_vm: VmSelector,
        recipient_vcpu: usize,
        /// Opt-in benchmark: require fresh application progress and report
        /// token-correlated donor park/preemption evidence.
        #[serde(default)]
        measure_guest_progress: bool,
    },
    /// Pause or resume the normal slow-pass reallocation policy. Explicit
    /// control-plane commands still run; used by benchmark teardown/drain
    /// guards that need deterministic core residency after the measured phase.
    SetPolicyPaused { paused: bool },
    /// Retrieve buffered serial console output for a VM.
    SerialOutput { vm: VmSelector },
    /// Get benchmark probe metrics from guest metrics region.
    BenchMetrics { vm: VmSelector },
    /// Gracefully stop the daemon after all prior control work is applied.
    Shutdown,
}

/// Response sent back to hf-ctl.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ApiResponse {
    pub success: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub message: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub data: Option<serde_json::Value>,
}

impl ApiResponse {
    pub fn ok(message: impl Into<String>) -> Self {
        Self {
            success: true,
            message: Some(message.into()),
            data: None,
        }
    }

    pub fn ok_with_data(message: impl Into<String>, data: serde_json::Value) -> Self {
        Self {
            success: true,
            message: Some(message.into()),
            data: Some(data),
        }
    }

    pub fn error(message: impl Into<String>) -> Self {
        Self {
            success: false,
            message: Some(message.into()),
            data: None,
        }
    }
}

// ---------------------------------------------------------------------------
// Internal commands sent from control thread to dataplane
// ---------------------------------------------------------------------------

/// Internal command sent from the control thread to the dataplane thread.
///
/// Each command carries a oneshot sender for the response, so the control
/// thread can block until the dataplane processes the command and respond
/// to the client.
pub struct InternalCommand {
    pub api_cmd: ApiCommand,
    pub response_tx: mpsc::Sender<ApiResponse>,
}

// ---------------------------------------------------------------------------
// Control server
// ---------------------------------------------------------------------------

/// The control server listens on a Unix socket and dispatches commands
/// to the dataplane thread.
pub struct ControlServer {
    socket_path: PathBuf,
    cmd_tx: mpsc::Sender<InternalCommand>,
}

impl ControlServer {
    /// Create a new control server.
    pub fn new(socket_path: PathBuf, cmd_tx: mpsc::Sender<InternalCommand>) -> Self {
        Self {
            socket_path,
            cmd_tx,
        }
    }

    /// Run the control server loop. This blocks forever.
    ///
    /// Each accepted client connection gets a small blocking handler thread.
    /// The dataplane still serializes all VM state changes through `cmd_tx`,
    /// but a long-lived client connection cannot starve unrelated `hf-ctl`
    /// commands from being accepted.
    pub fn run(&self) -> std::io::Result<()> {
        // Check for an already-running Fluxion instance via pidfile
        let pidfile_path = self.socket_path.with_extension("pid");
        if let Ok(old_pid_str) = std::fs::read_to_string(&pidfile_path)
            && let Ok(old_pid) = old_pid_str.trim().parse::<i32>()
        {
            // Check if the process is still alive (signal 0 = existence test)
            let alive = unsafe { libc::kill(old_pid, 0) } == 0;
            if alive {
                return Err(std::io::Error::new(
                    std::io::ErrorKind::AddrInUse,
                    format!(
                        "Another Fluxion instance is running (PID {old_pid}). \
                         Remove {} to force start.",
                        pidfile_path.display()
                    ),
                ));
            }
            // Stale pidfile — remove it
            info!(old_pid, "Removing stale pidfile from crashed instance");
        }

        // Write our PID
        let pid = std::process::id();
        std::fs::write(&pidfile_path, pid.to_string()).map_err(|e| {
            std::io::Error::new(
                e.kind(),
                format!("Failed to write pidfile {}: {e}", pidfile_path.display()),
            )
        })?;

        // Clean up stale socket file if it exists
        if self.socket_path.exists() {
            std::fs::remove_file(&self.socket_path)?;
        }

        // Ensure parent directory exists
        if let Some(parent) = self.socket_path.parent() {
            std::fs::create_dir_all(parent).ok();
        }

        let listener = UnixListener::bind(&self.socket_path)?;
        info!(
            socket_path = %self.socket_path.display(),
            "Fluxion control server started"
        );

        // Set socket permissions to 0666 so non-root clients can connect
        set_socket_permissions(&self.socket_path);

        for stream in listener.incoming() {
            match stream {
                Ok(stream) => {
                    let cmd_tx = self.cmd_tx.clone();
                    thread::spawn(move || {
                        if let Err(e) = Self::handle_connection(stream, cmd_tx) {
                            warn!(error = %e, "Error handling client connection");
                        }
                    });
                }
                Err(e) => {
                    error!(error = %e, "Error accepting connection");
                }
            }
        }

        Ok(())
    }

    /// Handle a single client connection.
    ///
    /// Protocol: client sends one JSON line, server responds with one JSON line.
    fn handle_connection(
        stream: std::os::unix::net::UnixStream,
        cmd_tx: mpsc::Sender<InternalCommand>,
    ) -> std::io::Result<()> {
        let reader = BufReader::new(&stream);
        let mut writer = &stream;

        for line in reader.lines() {
            let line = line?;
            let line = line.trim();
            if line.is_empty() {
                continue;
            }

            debug!(cmd = %line, "Received command");

            let response = match serde_json::from_str::<ApiCommand>(line) {
                Ok(cmd) => Self::dispatch_command(&cmd_tx, cmd),
                Err(e) => ApiResponse::error(format!("Invalid JSON: {e}")),
            };

            let response_json = serde_json::to_string(&response).unwrap_or_else(|e| {
                format!("{{\"success\":false,\"message\":\"Serialization error: {e}\"}}")
            });

            writeln!(writer, "{response_json}")?;
            writer.flush()?;
        }

        Ok(())
    }

    /// Send a command to the dataplane and wait for a response.
    fn dispatch_command(cmd_tx: &mpsc::Sender<InternalCommand>, cmd: ApiCommand) -> ApiResponse {
        let (response_tx, response_rx) = mpsc::channel();

        let internal = InternalCommand {
            api_cmd: cmd,
            response_tx,
        };

        if cmd_tx.send(internal).is_err() {
            return ApiResponse::error("Dataplane thread is not running");
        }

        // Wait for the dataplane to process the command and respond
        match response_rx.recv() {
            Ok(response) => response,
            Err(_) => ApiResponse::error("Dataplane dropped response channel"),
        }
    }
}

impl Drop for ControlServer {
    fn drop(&mut self) {
        // Clean up socket file and pidfile
        let _ = std::fs::remove_file(&self.socket_path);
        let pidfile_path = self.socket_path.with_extension("pid");
        let _ = std::fs::remove_file(&pidfile_path);
    }
}

/// Set socket permissions to allow non-root access.
fn set_socket_permissions(path: &Path) {
    use std::os::unix::fs::PermissionsExt;
    if let Err(e) = std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o666)) {
        warn!(error = %e, "Failed to set socket permissions");
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use hyperflux_vmm::VmNetMode;

    #[test]
    fn test_parse_create_command() {
        let json = r#"{"cmd":"create","name":"app","max_cores":4,"memory_mb":64}"#;
        let cmd: ApiCommand = serde_json::from_str(json).unwrap();
        match cmd {
            ApiCommand::Create {
                name,
                uuid,
                labels,
                max_cores,
                memory_mb,
                priority,
                spinning_vcpus,
                net,
                ..
            } => {
                assert_eq!(name.as_deref(), Some("app"));
                assert!(uuid.is_none());
                assert!(labels.is_empty());
                assert_eq!(max_cores, 4);
                assert_eq!(memory_mb, 64);
                assert_eq!(priority, VmPriorityClass::BestEffort);
                assert_eq!(spinning_vcpus, 0);
                assert!(net.is_none());
            }
            _ => panic!("Expected Create command"),
        }
    }

    #[test]
    fn test_parse_create_command_with_explicit_priority() {
        let json = r#"{"cmd":"create","name":"app","max_cores":4,"memory_mb":64,"priority":"latency_critical"}"#;
        let cmd: ApiCommand = serde_json::from_str(json).unwrap();
        match cmd {
            ApiCommand::Create {
                max_cores,
                memory_mb,
                priority,
                spinning_vcpus,
                net,
                ..
            } => {
                assert_eq!(max_cores, 4);
                assert_eq!(memory_mb, 64);
                assert_eq!(priority, VmPriorityClass::LatencyCritical);
                assert_eq!(spinning_vcpus, 0);
                assert!(net.is_none());
            }
            _ => panic!("Expected Create command"),
        }
    }

    #[test]
    fn test_parse_create_command_with_guaranteed_cores() {
        let json = r#"{"cmd":"create","name":"app","max_cores":4,"memory_mb":64,"priority":"latency_critical","guaranteed_cores":1}"#;
        let cmd: ApiCommand = serde_json::from_str(json).unwrap();
        match cmd {
            ApiCommand::Create {
                max_cores,
                memory_mb,
                priority,
                guaranteed_cores,
                spinning_vcpus,
                net,
                allowed_cores,
                ..
            } => {
                assert_eq!(max_cores, 4);
                assert_eq!(memory_mb, 64);
                assert_eq!(priority, VmPriorityClass::LatencyCritical);
                assert_eq!(guaranteed_cores, 1);
                assert_eq!(spinning_vcpus, 0);
                assert_eq!(allowed_cores, None);
                assert!(net.is_none());
            }
            _ => panic!("Expected Create command"),
        }
    }

    #[test]
    fn test_parse_create_command_with_allowed_cores() {
        let json =
            r#"{"cmd":"create","name":"app","max_cores":4,"memory_mb":64,"allowed_cores":"1-4,7"}"#;
        let cmd: ApiCommand = serde_json::from_str(json).unwrap();
        match cmd {
            ApiCommand::Create { allowed_cores, .. } => {
                assert_eq!(allowed_cores.as_deref(), Some("1-4,7"));
            }
            _ => panic!("Expected Create command"),
        }
    }

    #[test]
    fn test_parse_create_command_with_spinning_vcpus() {
        let json =
            r#"{"cmd":"create","name":"app","max_cores":4,"memory_mb":64,"spinning_vcpus":2}"#;
        let cmd: ApiCommand = serde_json::from_str(json).unwrap();
        match cmd {
            ApiCommand::Create {
                max_cores,
                spinning_vcpus,
                ..
            } => {
                assert_eq!(max_cores, 4);
                assert_eq!(spinning_vcpus, 2);
            }
            _ => panic!("Expected Create command"),
        }
    }

    #[test]
    fn test_parse_create_command_with_packet_net_config() {
        let json = r#"{"cmd":"create","name":"app","max_cores":2,"memory_mb":64,"net":{"mode":"packet","ipv4":168427522,"netmask":4294967040,"gateway":168427521,"mac":[2,0,0,0,0,2],"mtu":9000,"jumbo_frame":"disabled"}}"#;
        let cmd: ApiCommand = serde_json::from_str(json).unwrap();
        match cmd {
            ApiCommand::Create { net, .. } => {
                use hyperflux_vmm::vm::VmNetJumboFrame;

                let net = net.expect("packet net config");
                assert_eq!(net.mode, VmNetMode::Packet);
                assert_eq!(net.mac, [2, 0, 0, 0, 0, 2]);
                assert_eq!(net.mtu, 9000);
                assert_eq!(net.jumbo_frame, VmNetJumboFrame::Disabled);
                assert_eq!(net.effective_mtu(), hyperflux_common::NET_DEFAULT_MTU);
            }
            _ => panic!("Expected Create command"),
        }
    }

    #[test]
    fn test_parse_create_rejects_removed_boot_core_fields() {
        let json =
            r#"{"cmd":"create","name":"app","max_cores":4,"memory_mb":64,"initial_cores":2}"#;
        let err = serde_json::from_str::<ApiCommand>(json).expect_err("field must be gone");
        assert!(
            err.to_string().contains("unknown field `initial_cores`"),
            "unexpected error: {err}"
        );

        let json = r#"{"cmd":"create","name":"app","max_cores":4,"memory_mb":64,"autostart":true}"#;
        let err = serde_json::from_str::<ApiCommand>(json).expect_err("field must be gone");
        assert!(
            err.to_string().contains("unknown field `autostart`"),
            "unexpected error: {err}"
        );
    }

    #[test]
    fn test_parse_boot_command() {
        let json = r#"{"cmd":"boot","vm":"app","elf_path":"/abs/path/to/app"}"#;
        let cmd: ApiCommand = serde_json::from_str(json).unwrap();
        match cmd {
            ApiCommand::Boot {
                vm,
                elf_path,
                attached_dirs,
                args,
                env,
            } => {
                assert_eq!(vm, "app");
                assert_eq!(elf_path, "/abs/path/to/app");
                assert!(attached_dirs.is_empty());
                assert!(args.is_empty(), "boot args should default to empty");
                assert!(env.is_empty(), "boot env should default to empty");
            }
            _ => panic!("Expected Boot command"),
        }
    }

    #[test]
    fn test_parse_boot_command_with_attached_dirs() {
        let json = r#"{
            "cmd":"boot",
            "vm":"app",
            "elf_path":"/bin/guest",
            "attached_dirs":[
                {"label":"data","host_path":"/tmp/dataset"},
                {"label":"config","host_path":"/tmp/cfg"}
            ]
        }"#;
        let cmd: ApiCommand = serde_json::from_str(json).unwrap();
        match cmd {
            ApiCommand::Boot {
                vm,
                elf_path,
                attached_dirs,
                args,
                env,
            } => {
                assert_eq!(vm, "app");
                assert_eq!(elf_path, "/bin/guest");
                assert_eq!(attached_dirs.len(), 2);
                assert_eq!(attached_dirs[0].label, "data");
                assert_eq!(attached_dirs[1].label, "config");
                assert!(args.is_empty());
                assert!(env.is_empty());
            }
            _ => panic!("Expected Boot command"),
        }
    }

    #[test]
    fn test_parse_boot_command_with_args_and_env() {
        let json = r#"{
            "cmd":"boot",
            "vm":"app",
            "elf_path":"/bin/bench",
            "args":["--mode","bench"],
            "env":[["MODE","bench"],["PORT","34100"]]
        }"#;
        let cmd: ApiCommand = serde_json::from_str(json).unwrap();
        match cmd {
            ApiCommand::Boot {
                vm,
                elf_path,
                args,
                env,
                ..
            } => {
                assert_eq!(vm, "app");
                assert_eq!(elf_path, "/bin/bench");
                assert_eq!(args, vec!["--mode".to_string(), "bench".to_string()]);
                assert_eq!(
                    env,
                    vec![
                        ("MODE".to_string(), "bench".to_string()),
                        ("PORT".to_string(), "34100".to_string())
                    ]
                );
            }
            _ => panic!("Expected Boot command"),
        }
    }

    #[test]
    fn test_parse_list_command() {
        let json = r#"{"cmd":"list"}"#;
        let cmd: ApiCommand = serde_json::from_str(json).unwrap();
        assert!(matches!(cmd, ApiCommand::List { labels } if labels.is_empty()));
    }

    #[test]
    fn test_parse_filtered_list_command() {
        let json = r#"{"cmd":"list","labels":{"app":"memcached"}}"#;
        let cmd: ApiCommand = serde_json::from_str(json).unwrap();
        match cmd {
            ApiCommand::List { labels } => {
                assert_eq!(labels.get("app").map(String::as_str), Some("memcached"));
            }
            _ => panic!("Expected List command"),
        }
    }

    #[test]
    fn test_parse_destroy_command() {
        let json = r#"{"cmd":"destroy","vm":"app"}"#;
        let cmd: ApiCommand = serde_json::from_str(json).unwrap();
        match cmd {
            ApiCommand::Destroy { vm } => assert_eq!(vm, "app"),
            _ => panic!("Expected Destroy command"),
        }
    }

    #[test]
    fn test_parse_info_command() {
        let json = r#"{"cmd":"info"}"#;
        let cmd: ApiCommand = serde_json::from_str(json).unwrap();
        assert!(matches!(cmd, ApiCommand::Info));
    }

    #[test]
    fn test_parse_shutdown_command() {
        let json = r#"{"cmd":"shutdown"}"#;
        let cmd: ApiCommand = serde_json::from_str(json).unwrap();
        assert!(matches!(cmd, ApiCommand::Shutdown));
    }

    #[test]
    fn test_parse_set_core_set_command() {
        let json = r#"{"cmd":"set_core_set","vm":"app","allowed_cores":"2,3"}"#;
        let cmd: ApiCommand = serde_json::from_str(json).unwrap();
        match cmd {
            ApiCommand::SetCoreSet { vm, allowed_cores } => {
                assert_eq!(vm, "app");
                assert_eq!(allowed_cores.as_deref(), Some("2,3"));
            }
            _ => panic!("Expected SetCoreSet command"),
        }

        let json = r#"{"cmd":"set_core_set","vm":"app","allowed_cores":null}"#;
        let cmd: ApiCommand = serde_json::from_str(json).unwrap();
        match cmd {
            ApiCommand::SetCoreSet { vm, allowed_cores } => {
                assert_eq!(vm, "app");
                assert_eq!(allowed_cores, None);
            }
            _ => panic!("Expected SetCoreSet command"),
        }
    }

    #[test]
    fn test_parse_metrics_command_with_vm_name() {
        let json = r#"{"cmd":"metrics","vm":"app"}"#;
        let cmd: ApiCommand = serde_json::from_str(json).unwrap();
        match cmd {
            ApiCommand::Metrics { vm } => {
                assert_eq!(vm, Some(VmSelector::LegacyName("app".to_string())))
            }
            _ => panic!("Expected Metrics command"),
        }
    }

    #[test]
    fn test_parse_structured_vm_selectors() {
        let by_id: ApiCommand =
            serde_json::from_str(r#"{"cmd":"destroy","vm":{"id":42}}"#).unwrap();
        assert!(matches!(
            by_id,
            ApiCommand::Destroy {
                vm: VmSelector::Id { id: 42 }
            }
        ));

        let expected = Uuid::parse_str("70b7f1aa-8d82-4a86-9e8d-6cfe838fbea1").unwrap();
        let by_uuid: ApiCommand = serde_json::from_str(
            r#"{"cmd":"destroy","vm":{"uuid":"70b7f1aa-8d82-4a86-9e8d-6cfe838fbea1"}}"#,
        )
        .unwrap();
        assert!(matches!(
            by_uuid,
            ApiCommand::Destroy {
                vm: VmSelector::Uuid { uuid }
            } if uuid == expected
        ));

        let by_name: ApiCommand =
            serde_json::from_str(r#"{"cmd":"destroy","vm":{"name":"app"}}"#).unwrap();
        assert!(matches!(
            by_name,
            ApiCommand::Destroy {
                vm: VmSelector::Name { ref name }
            } if name == "app"
        ));

        let mixed =
            serde_json::from_str::<ApiCommand>(r#"{"cmd":"destroy","vm":{"id":42,"name":"app"}}"#);
        assert!(mixed.is_err(), "mixed selector objects must be rejected");
    }

    #[test]
    fn test_parse_metrics_command_without_vm_name() {
        let json = r#"{"cmd":"metrics"}"#;
        let cmd: ApiCommand = serde_json::from_str(json).unwrap();
        match cmd {
            ApiCommand::Metrics { vm } => assert_eq!(vm, None),
            _ => panic!("Expected Metrics command"),
        }
    }

    #[test]
    fn test_parse_park_command() {
        let json = r#"{"cmd":"park","vm":"app","vcpu_id":2}"#;
        let cmd: ApiCommand = serde_json::from_str(json).unwrap();
        match cmd {
            ApiCommand::Park { vm, vcpu_id } => {
                assert_eq!(vm, "app");
                assert_eq!(vcpu_id, 2);
            }
            _ => panic!("Expected Park command"),
        }
    }

    #[test]
    fn test_parse_deschedule_command() {
        let json = r#"{"cmd":"deschedule","vm":"app","vcpu_id":2}"#;
        let cmd: ApiCommand = serde_json::from_str(json).unwrap();
        match cmd {
            ApiCommand::Deschedule { vm, vcpu_id } => {
                assert_eq!(vm, "app");
                assert_eq!(vcpu_id, 2);
            }
            _ => panic!("Expected Deschedule command"),
        }
    }

    #[test]
    fn test_parse_wake_command() {
        let json = r#"{"cmd":"wake","vm":"app","vcpu_id":0,"core_id":3}"#;
        let cmd: ApiCommand = serde_json::from_str(json).unwrap();
        match cmd {
            ApiCommand::Wake {
                vm,
                vcpu_id,
                core_id,
            } => {
                assert_eq!(vm, "app");
                assert_eq!(vcpu_id, 0);
                assert_eq!(core_id, 3);
            }
            _ => panic!("Expected Wake command"),
        }
    }

    #[test]
    fn test_parse_schedule_command() {
        let json = r#"{"cmd":"schedule","vm":"app","vcpu_id":0,"core_id":3}"#;
        let cmd: ApiCommand = serde_json::from_str(json).unwrap();
        match cmd {
            ApiCommand::Schedule {
                vm,
                vcpu_id,
                core_id,
            } => {
                assert_eq!(vm, "app");
                assert_eq!(vcpu_id, 0);
                assert_eq!(core_id, 3);
            }
            _ => panic!("Expected Schedule command"),
        }
    }

    #[test]
    fn test_parse_core_alloc_cycle_command() {
        let json = r#"{"cmd":"core_alloc_cycle","vm":"app","vcpu_id":0,"core_id":3}"#;
        let cmd: ApiCommand = serde_json::from_str(json).unwrap();
        match cmd {
            ApiCommand::CoreAllocCycle {
                vm,
                vcpu_id,
                core_id,
            } => {
                assert_eq!(vm, "app");
                assert_eq!(vcpu_id, 0);
                assert_eq!(core_id, 3);
            }
            _ => panic!("Expected CoreAllocCycle command"),
        }
    }

    #[test]
    fn test_parse_core_transfer_command() {
        let json = r#"{"cmd":"core_transfer","donor_vm":"be","donor_vcpu":1,"recipient_vm":"lc","recipient_vcpu":4}"#;
        let cmd: ApiCommand = serde_json::from_str(json).unwrap();
        match cmd {
            ApiCommand::CoreTransfer {
                donor_vm,
                donor_vcpu,
                recipient_vm,
                recipient_vcpu,
                measure_guest_progress,
            } => {
                assert!(!measure_guest_progress);
                assert_eq!(donor_vm, "be");
                assert_eq!(donor_vcpu, 1);
                assert_eq!(recipient_vm, "lc");
                assert_eq!(recipient_vcpu, 4);
            }
            _ => panic!("Expected CoreTransfer command"),
        }
    }

    #[test]
    fn test_parse_measured_core_transfer_command() {
        let json = r#"{"cmd":"core_transfer","donor_vm":{"id":1},"donor_vcpu":0,"recipient_vm":{"id":2},"recipient_vcpu":0,"measure_guest_progress":true}"#;
        let cmd: ApiCommand = serde_json::from_str(json).unwrap();
        assert!(matches!(
            cmd,
            ApiCommand::CoreTransfer {
                measure_guest_progress: true,
                ..
            }
        ));
    }

    #[test]
    fn test_parse_set_policy_paused_command() {
        let json = r#"{"cmd":"set_policy_paused","paused":true}"#;
        let cmd: ApiCommand = serde_json::from_str(json).unwrap();
        match cmd {
            ApiCommand::SetPolicyPaused { paused } => assert!(paused),
            _ => panic!("Expected SetPolicyPaused command"),
        }
    }

    #[test]
    fn test_api_response_ok() {
        let resp = ApiResponse::ok("done");
        let json = serde_json::to_string(&resp).unwrap();
        assert!(json.contains("\"success\":true"));
        assert!(json.contains("\"message\":\"done\""));
        assert!(!json.contains("\"data\""));
    }

    #[test]
    fn test_api_response_error() {
        let resp = ApiResponse::error("bad input");
        let json = serde_json::to_string(&resp).unwrap();
        assert!(json.contains("\"success\":false"));
    }

    #[test]
    fn test_api_response_with_data() {
        let data = serde_json::json!({"vm_id": 42});
        let resp = ApiResponse::ok_with_data("created", data);
        let json = serde_json::to_string(&resp).unwrap();
        assert!(json.contains("\"vm_id\":42"));
    }

    #[test]
    fn test_parse_bench_metrics_command() {
        let json = r#"{"cmd":"bench_metrics","vm":"app"}"#;
        let cmd: ApiCommand = serde_json::from_str(json).unwrap();
        match cmd {
            ApiCommand::BenchMetrics { vm } => assert_eq!(vm, "app"),
            _ => panic!("Expected BenchMetrics command"),
        }
    }

    #[test]
    fn test_invalid_json_handling() {
        let result = serde_json::from_str::<ApiCommand>("not json");
        assert!(result.is_err());
    }
}
