//! A connection to the Fluxion daemon.

use std::io::{self, BufRead, BufReader, Write};
use std::os::unix::net::UnixStream;
use std::path::{Path, PathBuf};
use std::time::Duration;

/// The socket Fluxion opens by default.
pub const DEFAULT_SOCKET: &str = "/var/run/fluxion.sock";

/// How long to wait for the daemon by default.
pub const DEFAULT_TIMEOUT: Duration = Duration::from_secs(5);

/// A connection that can carry any number of commands, one at a time.
pub struct Client {
    stream: BufReader<UnixStream>,
}

/// Why a command got no answer. The text tells the user what to do about it.
#[derive(Debug)]
pub enum ClientError {
    Connect {
        socket: PathBuf,
        error: io::Error,
    },
    Send(io::Error),
    Receive(io::Error),
    /// The daemon closed the connection without an answer.
    NoAnswer,
}

impl std::fmt::Display for ClientError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Connect { socket, error } => {
                let socket = socket.display();
                writeln!(f, "cannot connect to Fluxion daemon at '{socket}': {error}")?;
                if error.kind() == io::ErrorKind::PermissionDenied {
                    f.write_str(
                        "Only root, the user who started Fluxion, and the group given to it with \
                         --socket-group may connect.",
                    )
                } else {
                    write!(
                        f,
                        "Is Fluxion running? Start it with 'fluxion --socket {socket}', or give \
                         --socket PATH here if it runs with another socket.",
                    )
                }
            }
            Self::Send(error) => write!(f, "failed to send command: {error}"),
            Self::Receive(error) => write!(f, "failed to read response: {error}"),
            Self::NoAnswer => f.write_str("empty response from daemon"),
        }
    }
}

impl std::error::Error for ClientError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Connect { error, .. } | Self::Send(error) | Self::Receive(error) => Some(error),
            Self::NoAnswer => None,
        }
    }
}

impl Client {
    /// Connect to the daemon. Each later wait for it takes at most `timeout`.
    pub fn connect(socket: &Path, timeout: Duration) -> Result<Self, ClientError> {
        let connect = || {
            let stream = UnixStream::connect(socket)?;
            stream.set_read_timeout(Some(timeout))?;
            stream.set_write_timeout(Some(timeout))?;
            Ok(stream)
        };
        connect()
            .map(|stream| Self {
                stream: BufReader::new(stream),
            })
            .map_err(|error| ClientError::Connect {
                socket: socket.to_owned(),
                error,
            })
    }

    /// Send one command and return the daemon's answer, a line of JSON.
    ///
    /// Drop the client after an error: a late answer would be taken for the next one.
    pub fn request(&mut self, command: &serde_json::Value) -> Result<String, ClientError> {
        let mut line = command.to_string();
        line.push('\n');
        self.stream
            .get_mut()
            .write_all(line.as_bytes())
            .map_err(ClientError::Send)?;

        let mut answer = String::new();
        self.stream
            .read_line(&mut answer)
            .map_err(ClientError::Receive)?;
        answer.truncate(answer.trim_end().len());
        if answer.is_empty() {
            return Err(ClientError::NoAnswer);
        }
        Ok(answer)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;
    use std::os::unix::net::UnixListener;

    fn socket(name: &str) -> PathBuf {
        let path = std::env::temp_dir().join(format!("hf-ctl-{name}-{}", std::process::id()));
        let _ = std::fs::remove_file(&path);
        path
    }

    #[test]
    fn one_connection_carries_many_commands() {
        let path = socket("many");
        let listener = UnixListener::bind(&path).expect("bind");
        let server = std::thread::spawn(move || {
            let (stream, _) = listener.accept().expect("accept");
            let mut lines = BufReader::new(stream.try_clone().expect("clone")).lines();
            for _ in 0..2 {
                let line = lines.next().expect("line").expect("read");
                writeln!(&stream, "{line}").expect("write");
            }
        });
        let mut client = Client::connect(&path, DEFAULT_TIMEOUT).expect("connect");
        for cmd in ["list", "info"] {
            let answer = client.request(&json!({ "cmd": cmd })).expect("answer");
            assert_eq!(answer, format!(r#"{{"cmd":"{cmd}"}}"#));
        }
        server.join().expect("server");
        assert!(matches!(
            client.request(&json!({"cmd": "info"})),
            Err(ClientError::NoAnswer | ClientError::Send(_))
        ));
        let _ = std::fs::remove_file(path);
    }

    #[test]
    fn a_missing_daemon_is_explained() {
        let path = socket("missing");
        let error = Client::connect(&path, DEFAULT_TIMEOUT)
            .err()
            .expect("nobody listens");
        assert!(error.to_string().contains("Is Fluxion running?"));
    }
}
