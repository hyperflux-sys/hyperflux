//! Reusable JSON-over-Unix-socket client for talking to a Fluxion daemon.
//!
//! Both the production `hf-ctl` CLI and the scenario runner's
//! external-daemon mode speak the same newline-delimited
//! JSON wire protocol against the daemon's control socket. This module
//! is the shared transport: callers serialize a typed [`ApiCommand`],
//! and receive a parsed [`ApiResponse`].
//!
//! The module is *not* gated behind `feature = "testing"` — it is
//! production-safe and has no test-only dependencies. The in-process
//! [`crate::testing::FluxionDaemonHandle::send_cmd`] keeps its own
//! panic-on-error implementation so test failures surface as panics
//! at the call site (legacy semantics from `tests/daemon_e2e.rs`); the
//! external-daemon path uses [`send_command`] below for graceful
//! `Result`-based error reporting.

use std::io::{BufRead, BufReader, Write};
use std::os::unix::net::UnixStream;
use std::path::Path;
use std::time::Duration;

use crate::control::{ApiCommand, ApiResponse};

/// Default per-request socket timeout matching `hf-ctl`'s constant.
const DEFAULT_SOCKET_TIMEOUT: Duration = Duration::from_secs(5);

/// Errors surfaced by [`send_command`]. Coarse-grained on purpose —
/// callers either log + retry (script orchestration) or convert to an
/// [`ApiResponse::error`] for downstream uniformity.
#[derive(Debug)]
pub enum ClientError {
    /// Could not connect to the Unix socket (daemon down, wrong path,
    /// permission denied, etc.).
    Connect(std::io::Error),
    /// Failed to write the request line.
    Write(std::io::Error),
    /// Failed to read the response line.
    Read(std::io::Error),
    /// Daemon closed the connection without sending a response.
    EmptyResponse,
    /// JSON serialization of the [`ApiCommand`] failed.
    Serialize(serde_json::Error),
    /// JSON deserialization of the [`ApiResponse`] failed; raw payload
    /// is preserved for diagnostics.
    Deserialize {
        error: serde_json::Error,
        payload: String,
    },
}

impl std::fmt::Display for ClientError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Connect(e) => write!(f, "connect failed: {e}"),
            Self::Write(e) => write!(f, "write failed: {e}"),
            Self::Read(e) => write!(f, "read failed: {e}"),
            Self::EmptyResponse => write!(f, "daemon closed connection without sending a response"),
            Self::Serialize(e) => write!(f, "serialize command: {e}"),
            Self::Deserialize { error, payload } => {
                write!(f, "deserialize response ({error}): payload={payload:?}")
            }
        }
    }
}

impl std::error::Error for ClientError {}

/// Wait up to `timeout` for the daemon's Unix socket to appear at
/// `socket_path`. Returns `true` when the socket exists, `false` on
/// timeout. Used by orchestration scripts that start a daemon and
/// then need to know when it's ready to accept clients.
pub fn wait_for_socket(socket_path: &Path, timeout: Duration) -> bool {
    let deadline = std::time::Instant::now() + timeout;
    while std::time::Instant::now() < deadline {
        if socket_path.exists() {
            return true;
        }
        std::thread::sleep(Duration::from_millis(20));
    }
    socket_path.exists()
}

/// Send one [`ApiCommand`] over the daemon's Unix socket and return the
/// parsed [`ApiResponse`]. The protocol is a single newline-delimited
/// JSON request followed by a single newline-delimited JSON response,
/// matching `hf-ctl`'s wire format and the daemon's
/// [`crate::control::ControlServer::handle_connection`] loop.
///
/// Uses the default per-request socket timeout
/// ([`DEFAULT_SOCKET_TIMEOUT`]).
pub fn send_command(socket_path: &Path, cmd: &ApiCommand) -> Result<ApiResponse, ClientError> {
    send_command_with_timeout(socket_path, cmd, DEFAULT_SOCKET_TIMEOUT)
}

/// Like [`send_command`] but with a caller-specified per-request socket
/// timeout. Used by orchestration scripts that need a generous Boot
/// timeout (real-VM boot can take 1–2s) without slowing down quick
/// info/list/metrics calls elsewhere.
pub fn send_command_with_timeout(
    socket_path: &Path,
    cmd: &ApiCommand,
    timeout: Duration,
) -> Result<ApiResponse, ClientError> {
    let json = serde_json::to_string(cmd).map_err(ClientError::Serialize)?;

    let mut stream = UnixStream::connect(socket_path).map_err(ClientError::Connect)?;
    let _ = stream.set_read_timeout(Some(timeout));
    let _ = stream.set_write_timeout(Some(timeout));

    stream
        .write_all(format!("{json}\n").as_bytes())
        .map_err(ClientError::Write)?;
    stream.flush().map_err(ClientError::Write)?;
    // Signal end-of-request so the daemon's BufReader::lines() returns;
    // mirrors `hf-ctl`'s shutdown(Write) in production.
    let _ = stream.shutdown(std::net::Shutdown::Write);

    let mut line = String::new();
    let read_bytes = BufReader::new(&stream)
        .read_line(&mut line)
        .map_err(ClientError::Read)?;
    if read_bytes == 0 {
        return Err(ClientError::EmptyResponse);
    }
    let trimmed = line.trim();
    serde_json::from_str(trimmed).map_err(|e| ClientError::Deserialize {
        error: e,
        payload: trimmed.to_string(),
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::path::PathBuf;

    #[test]
    fn send_command_returns_connect_error_on_missing_socket() {
        let nonexistent = PathBuf::from("/tmp/fluxion-client-nonexistent.sock");
        let cmd = ApiCommand::Info;
        let res = send_command(&nonexistent, &cmd);
        assert!(matches!(res, Err(ClientError::Connect(_))));
    }

    #[test]
    fn wait_for_socket_returns_false_on_timeout() {
        let nonexistent = PathBuf::from("/tmp/fluxion-client-never-appears.sock");
        let appeared = wait_for_socket(&nonexistent, Duration::from_millis(50));
        assert!(!appeared);
    }
}
