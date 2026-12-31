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
use std::os::unix::fs::lchown;
use std::os::unix::net::UnixListener;
use std::path::{Path, PathBuf};
use std::sync::{Arc, OnceLock, mpsc};
use std::thread;

use hyperflux_vmm::AttachedDirSpec;
use hyperflux_vmm::VmNetConfig;
use hyperflux_vmm::orchestrator::VmPriorityClass;
use serde::{Deserialize, Serialize};
use tracing::{debug, error, info, warn};
use uuid::Uuid;

use crate::monitor::Monitor;

/// Default socket path for the Fluxion control plane.
pub const DEFAULT_SOCKET_PATH: &str = "/var/run/fluxion.sock";

// ---------------------------------------------------------------------------
// Wire protocol: JSON commands and responses
// ---------------------------------------------------------------------------

/// Unambiguous external reference to one VM.
///
/// Structured selectors are the canonical wire representation. A plain string
/// is also accepted and names a VM.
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
        /// Optional persistent identity supplied by the caller.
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
        /// How long a thread may run while other threads of the VM wait for its vCPU, in
        /// microseconds. 0 means that the host never interrupts it for them. The default
        /// depends on `priority`.
        #[serde(default)]
        time_slice_us: Option<u64>,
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
    /// Get each VM's run time per core and the core switching latency, as totals.
    /// Control threads answer it, so polling it does not slow down the dataplane.
    CoreStats,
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

/// Who may connect to the control socket. Root always can.
///
/// A client can boot any guest program and attach any host directory that
/// Fluxion itself can read, so access to the socket is worth as much as the
/// account Fluxion runs under.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct SocketAccess {
    /// User to give the socket to. `None` keeps the user Fluxion runs as.
    pub owner: Option<u32>,
    /// Group whose members may connect too. `None` admits no group.
    pub group: Option<u32>,
}

impl SocketAccess {
    /// Access for the user who started Fluxion, and for `group` if given.
    /// Under sudo that is the user who ran sudo, not root.
    pub fn for_starting_user(group: Option<u32>) -> Self {
        // SAFETY: geteuid has no preconditions and cannot fail.
        let is_root = unsafe { libc::geteuid() } == 0;
        let sudo_uid = std::env::var("SUDO_UID").ok();
        Self {
            owner: sudo_uid
                .filter(|_| is_root)
                .and_then(|uid| uid.parse().ok()),
            group,
        }
    }

    /// Create the socket so that nobody else can connect, not even before
    /// this returns.
    fn bind(self, path: &Path) -> std::io::Result<UnixListener> {
        let denied = if self.group.is_some() { 0o117 } else { 0o177 };
        let listener = bind_with_umask(path, denied)?;
        // Not `chown`: that would follow a link put in the socket's place.
        if let Err(error) = lchown(path, self.owner, self.group) {
            let _ = std::fs::remove_file(path);
            let reason = match self.group {
                Some(gid) => format!(
                    "cannot give the socket to group {gid}: {error}. \
                     Fluxion must run as root or belong to the group"
                ),
                None => format!("cannot give the socket to its user: {error}"),
            };
            return Err(std::io::Error::new(error.kind(), reason));
        }
        Ok(listener)
    }
}

/// All threads of a process share one umask, so changing it would also change the mode
/// of files that others create meanwhile. This uses a thread with a umask of its own.
fn bind_with_umask(path: &Path, umask: libc::mode_t) -> std::io::Result<UnixListener> {
    let bind = || {
        // SAFETY: this only gives the thread its own umask and current directory.
        if unsafe { libc::unshare(libc::CLONE_FS) } != 0 {
            return Err(std::io::Error::last_os_error());
        }
        // SAFETY: umask cannot fail.
        unsafe { libc::umask(umask) };
        UnixListener::bind(path)
    };
    thread::scope(|scope| scope.spawn(bind).join()).expect("binding a socket does not panic")
}

/// Look up a group by name or number, for `--socket-group`.
pub fn parse_group(group: &str) -> Result<u32, String> {
    if let Ok(gid) = group.parse() {
        // chown reads -1 as "leave the group alone".
        return if gid == u32::MAX {
            Err("invalid group number".to_string())
        } else {
            Ok(gid)
        };
    }
    let name = std::ffi::CString::new(group).map_err(|_| "invalid group name".to_string())?;
    // SAFETY: `name` is a valid C string. The returned entry is static storage
    // that the next lookup overwrites, and it is read before this returns.
    // Fluxion looks up groups only while parsing its options.
    let entry = unsafe { libc::getgrnam(name.as_ptr()).as_ref() };
    entry
        .map(|entry| entry.gr_gid)
        .ok_or_else(|| format!("no group named '{group}'"))
}

/// The socket and pidfile of a control server. Dropping this removes them.
#[must_use = "dropping this removes the control socket"]
pub struct ControlFiles {
    socket: PathBuf,
    pidfile: PathBuf,
}

impl Drop for ControlFiles {
    fn drop(&mut self) {
        // Somebody may have removed the files and started another Fluxion.
        let ours = std::fs::read_to_string(&self.pidfile)
            .is_ok_and(|pid| pid.trim() == std::process::id().to_string());
        if ours {
            let _ = std::fs::remove_file(&self.socket);
            let _ = std::fs::remove_file(&self.pidfile);
        }
    }
}

/// Remove a file that an earlier Fluxion left behind.
fn remove_leftover(path: &Path) -> std::io::Result<()> {
    match std::fs::remove_file(path) {
        Err(error) if error.kind() != std::io::ErrorKind::NotFound => Err(std::io::Error::new(
            error.kind(),
            format!(
                "cannot remove {}, which an earlier Fluxion left behind: {error}. \
                 Remove it as its owner or as root, or choose another --socket",
                path.display()
            ),
        )),
        _ => Ok(()),
    }
}

fn process_exists(pid: i32) -> bool {
    // SAFETY: signal 0 only checks that the process exists.
    let found = unsafe { libc::kill(pid, 0) } == 0;
    // Not allowed to signal it: it belongs to another user.
    found || std::io::Error::last_os_error().raw_os_error() == Some(libc::EPERM)
}

/// The control server listens on a Unix socket and dispatches commands
/// to the dataplane thread.
pub struct ControlServer {
    listener: UnixListener,
    commands: Commands,
}

/// Where a connection's commands go.
#[derive(Clone)]
struct Commands {
    dataplane: mpsc::Sender<InternalCommand>,
    /// Empty until the dataplane exists: the socket opens before it.
    monitor: Arc<OnceLock<Arc<Monitor>>>,
}

impl ControlServer {
    /// Create the control socket and its pidfile. Fails if another Fluxion
    /// uses the same socket, or if `access` cannot be applied.
    ///
    /// The files are returned separately, because the thread that runs the
    /// server never ends. Drop them when Fluxion stops.
    pub fn bind(
        socket_path: PathBuf,
        access: SocketAccess,
        cmd_tx: mpsc::Sender<InternalCommand>,
        monitor: Arc<OnceLock<Arc<Monitor>>>,
    ) -> std::io::Result<(Self, ControlFiles)> {
        // Check for an already-running Fluxion instance via pidfile
        let pidfile_path = socket_path.with_extension("pid");
        if let Ok(old_pid_str) = std::fs::read_to_string(&pidfile_path)
            && let Ok(old_pid) = old_pid_str.trim().parse::<i32>()
        {
            if process_exists(old_pid) {
                return Err(std::io::Error::new(
                    std::io::ErrorKind::AddrInUse,
                    format!(
                        "Another Fluxion instance is running (PID {old_pid}). \
                         Remove {} to force start.",
                        pidfile_path.display()
                    ),
                ));
            }
            info!(
                old_pid,
                "Replacing the control files of a Fluxion that did not stop cleanly"
            );
        }

        if let Some(parent) = socket_path.parent() {
            std::fs::create_dir_all(parent).ok();
        }

        // Replace old files, never write into them. In a shared directory such as
        // /tmp the kernel refuses to open another user's file for writing, even
        // for root, and the name could be a link to some other file.
        remove_leftover(&pidfile_path)?;
        remove_leftover(&socket_path)?;
        std::fs::File::create_new(&pidfile_path)
            .and_then(|mut file| write!(file, "{}", std::process::id()))
            .map_err(|e| {
                std::io::Error::new(
                    e.kind(),
                    format!("Failed to write pidfile {}: {e}", pidfile_path.display()),
                )
            })?;
        let files = ControlFiles {
            socket: socket_path.clone(),
            pidfile: pidfile_path,
        };

        let listener = access.bind(&socket_path)?;
        info!(
            socket_path = %socket_path.display(),
            owner = access.owner,
            group = access.group,
            "Fluxion control server started"
        );
        let commands = Commands {
            dataplane: cmd_tx,
            monitor,
        };
        Ok((Self { listener, commands }, files))
    }

    /// Run the control server loop. This blocks forever.
    ///
    /// Each accepted client connection gets a small blocking handler thread.
    /// The dataplane still serializes all VM state changes through `cmd_tx`,
    /// but a long-lived client connection cannot starve unrelated `hf-ctl`
    /// commands from being accepted.
    pub fn run(&self) {
        for stream in self.listener.incoming() {
            match stream {
                Ok(stream) => {
                    let commands = self.commands.clone();
                    thread::spawn(move || {
                        if let Err(e) = Self::handle_connection(stream, &commands) {
                            warn!(error = %e, "Error handling client connection");
                        }
                    });
                }
                Err(e) => {
                    error!(error = %e, "Error accepting connection");
                }
            }
        }
    }

    /// Handle a single client connection.
    ///
    /// Protocol: client sends one JSON line, server responds with one JSON line.
    fn handle_connection(
        stream: std::os::unix::net::UnixStream,
        commands: &Commands,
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
                Ok(cmd) => commands.run(cmd),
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
}

impl Commands {
    fn run(&self, cmd: ApiCommand) -> ApiResponse {
        let monitor = self.monitor.get();
        if matches!(cmd, ApiCommand::CoreStats) {
            return monitor.map_or_else(
                || ApiResponse::error("Fluxion is still starting"),
                |monitor| monitor.core_stats(),
            );
        }
        let response = self.run_on_dataplane(cmd);
        if let Some(monitor) = monitor {
            monitor.catch_up();
        }
        response
    }

    /// Send a command to the dataplane and wait for a response.
    fn run_on_dataplane(&self, cmd: ApiCommand) -> ApiResponse {
        let (response_tx, response_rx) = mpsc::channel();

        let internal = InternalCommand {
            api_cmd: cmd,
            response_tx,
        };

        if self.dataplane.send(internal).is_err() {
            return ApiResponse::error("Dataplane thread is not running");
        }

        // Wait for the dataplane to process the command and respond
        match response_rx.recv() {
            Ok(response) => response,
            Err(_) => ApiResponse::error("Dataplane dropped response channel"),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use hyperflux_vmm::VmNetMode;
    use std::os::unix::fs::MetadataExt;

    fn bind_in(dir: &Path, access: SocketAccess) -> std::io::Result<(ControlServer, ControlFiles)> {
        let (cmd_tx, _cmd_rx) = mpsc::channel();
        ControlServer::bind(dir.join("fluxion.sock"), access, cmd_tx, Arc::default())
    }

    fn socket_dir(name: &str) -> PathBuf {
        let dir = std::env::temp_dir().join(format!("fluxion-{name}-{}", std::process::id()));
        std::fs::create_dir_all(&dir).expect("create socket dir");
        dir
    }

    #[test]
    fn control_socket_admits_only_its_owner_by_default() {
        let dir = socket_dir("socket-owner");
        let server = bind_in(&dir, SocketAccess::for_starting_user(None)).expect("bind");
        let socket = std::fs::metadata(dir.join("fluxion.sock")).expect("stat socket");
        assert_eq!(socket.mode() & 0o777, 0o600);
        drop(server);
        std::fs::remove_dir(&dir).expect("server removes its socket and pidfile");
    }

    #[test]
    fn control_socket_admits_the_configured_group() {
        let dir = socket_dir("socket-group");
        // SAFETY: getegid has no preconditions and cannot fail.
        let gid = unsafe { libc::getegid() };
        let group = parse_group(&gid.to_string()).expect("own group");
        let server = bind_in(&dir, SocketAccess::for_starting_user(Some(group))).expect("bind");
        let socket = std::fs::metadata(dir.join("fluxion.sock")).expect("stat socket");
        assert_eq!(socket.mode() & 0o777, 0o660);
        assert_eq!(socket.gid(), gid);
        drop(server);
        std::fs::remove_dir(&dir).expect("server removes its socket and pidfile");
    }

    #[test]
    fn creating_the_socket_does_not_affect_other_threads() {
        let dir = socket_dir("socket-umask");
        let mode = |name: &str| {
            let path = dir.join(name);
            std::fs::write(&path, "").expect("create a file");
            let mode = std::fs::metadata(&path).expect("stat the file").mode();
            std::fs::remove_file(&path).expect("remove the file");
            mode
        };
        let expected = mode("file");
        let stop = std::sync::atomic::AtomicBool::new(false);
        thread::scope(|scope| {
            let files = scope.spawn(|| {
                while !stop.load(std::sync::atomic::Ordering::Relaxed) {
                    assert_eq!(mode("other-file"), expected);
                }
            });
            for _ in 0..200 {
                drop(bind_in(&dir, SocketAccess::default()).expect("bind"));
            }
            stop.store(true, std::sync::atomic::Ordering::Relaxed);
            files.join().expect("the mode stays the same");
        });
        std::fs::remove_dir(&dir).expect("server removes its socket and pidfile");
    }

    #[test]
    fn control_socket_in_use_is_refused() {
        let dir = socket_dir("socket-in-use");
        let server = bind_in(&dir, SocketAccess::default()).expect("bind");
        let error = bind_in(&dir, SocketAccess::default())
            .err()
            .expect("socket in use");
        assert_eq!(error.kind(), std::io::ErrorKind::AddrInUse);
        assert!(
            dir.join("fluxion.sock").exists(),
            "the first server keeps its socket"
        );
        drop(server);
        std::fs::remove_dir(&dir).expect("server removes its socket and pidfile");
    }

    /// The id of a process that has ended.
    fn ended_pid() -> u32 {
        let mut child = std::process::Command::new("true").spawn().expect("spawn");
        child.wait().expect("wait");
        child.id()
    }

    #[test]
    fn leftover_control_files_are_replaced() {
        let dir = socket_dir("socket-leftover");
        // Writing to the old pidfile would change the file it links to.
        let other = dir.join("other");
        std::fs::write(&other, ended_pid().to_string()).expect("write");
        let before = std::fs::read(&other).expect("read");
        std::os::unix::fs::symlink(&other, dir.join("fluxion.pid")).expect("link");
        drop(UnixListener::bind(dir.join("fluxion.sock")).expect("old socket"));

        let server = bind_in(&dir, SocketAccess::default()).expect("bind");
        assert_eq!(std::fs::read(&other).expect("read"), before);
        assert_eq!(
            std::fs::read_to_string(dir.join("fluxion.pid")).expect("read pidfile"),
            std::process::id().to_string()
        );
        drop(server);
        std::fs::remove_file(&other).expect("remove");
        std::fs::remove_dir(&dir).expect("server removes its socket and pidfile");
    }

    #[test]
    fn control_files_of_a_later_server_are_kept() {
        let dir = socket_dir("socket-taken-over");
        let server = bind_in(&dir, SocketAccess::default()).expect("bind");
        std::fs::write(dir.join("fluxion.pid"), ended_pid().to_string()).expect("write");
        drop(server);
        assert!(dir.join("fluxion.sock").exists());
        assert!(dir.join("fluxion.pid").exists());
        std::fs::remove_dir_all(&dir).expect("remove");
    }

    #[test]
    fn unknown_groups_are_rejected() {
        assert_eq!(parse_group("root"), Ok(0));
        assert!(parse_group("no-such-group-here").is_err());
        assert!(parse_group("4294967295").is_err());
    }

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
