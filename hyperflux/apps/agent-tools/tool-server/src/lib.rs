//! A server that offers tools to agents, for programs that run in a VM of their own.
//!
//! It speaks the Model Context Protocol over HTTP, so an agent on another machine
//! connects to `http://ADDRESS/mcp` and needs nothing else. Every connection has its
//! own thread. While nobody calls, all of them wait for the network and the VM needs
//! no core.
//!
//! It also runs on Linux, for tests.

mod http;
mod limit;
mod listener;
mod mcp;
mod output;
mod text;

use std::net::{Ipv4Addr, TcpListener};
use std::num::NonZeroU16;
use std::process::ExitCode;
use std::sync::Arc;
use std::time::Duration;

use serde::de::DeserializeOwned;
use serde_json::{Value, json};

pub use limit::Limit;
pub use output::Output;
pub use text::push_line;

/// Connections beyond this are closed at once. Each needs a thread with a stack of
/// 1 MB, in a quarter of the VM's memory.
const MAX_CONNECTIONS: usize = 48;

/// A connection is closed when its client neither sends nor receives for this long, so
/// that clients that vanished do not use up `MAX_CONNECTIONS`. An agent that calls again
/// later makes a new one.
const PATIENCE: Duration = Duration::from_secs(120);

/// Of all connections together. Others wait, so that the memory is enough for those
/// that run.
const MAX_RUNNING_CALLS: usize = 16;

type Run = dyn Fn(Value) -> Result<String, String> + Send + Sync;

/// One tool, as agents see it.
pub struct Tool {
    name: &'static str,
    description: String,
    input_schema: Value,
    run: Box<Run>,
}

impl Tool {
    /// `properties` are the JSON Schemas of the fields of `Arguments`, and `required`
    /// names those that a call cannot leave out. The agent's model reads them, the
    /// description, and any error that `run` returns.
    ///
    /// Tools must not change anything: agents are told that they may call them
    /// without asking and several at a time.
    pub fn new<Arguments: DeserializeOwned>(
        name: &'static str,
        description: impl Into<String>,
        properties: Value,
        required: &[&str],
        run: impl Fn(Arguments) -> Result<String, String> + Send + Sync + 'static,
    ) -> Self {
        let run = move |mut arguments: Value| {
            // Some models send null for what they leave out.
            if let Some(arguments) = arguments.as_object_mut() {
                arguments.retain(|_, value| !value.is_null());
            }
            let arguments = serde_json::from_value(arguments)
                .map_err(|error| format!("The arguments are not valid: {error}"))?;
            run(arguments)
        };
        Self {
            name,
            description: description.into(),
            input_schema: json!({
                "type": "object",
                "properties": properties,
                "required": required,
                "additionalProperties": false,
            }),
            run: Box::new(run),
        }
    }
}

/// Offers the `tools` of the program `name` on port 80, or on the port in the
/// environment variable `PORT`. Returns only if that fails.
pub fn serve(name: &'static str, tools: Vec<Tool>) -> ExitCode {
    let port = match std::env::var("PORT")
        .as_deref()
        .map(str::parse::<NonZeroU16>)
    {
        Err(_) => 80,
        Ok(Ok(port)) => port.get(),
        Ok(Err(_)) => {
            eprintln!("PORT must be a number from 1 to 65535");
            return ExitCode::FAILURE;
        }
    };
    // On Linux, the tools are only for tests on the same machine.
    let address = if cfg!(target_os = "fluxos") {
        Ipv4Addr::UNSPECIFIED
    } else {
        Ipv4Addr::LOCALHOST
    };
    let server = Arc::new(mcp::Server::new(name, tools));
    let error = match TcpListener::bind((address, port)) {
        Ok(listener) => {
            println!("listening on port {port}");
            listener::serve(&listener, MAX_CONNECTIONS, PATIENCE, move |stream| {
                http::serve_connection(stream, |request| server.answer(request))
            })
        }
        Err(error) => error,
    };
    eprintln!("cannot accept connections on port {port}: {error}");
    ExitCode::FAILURE
}
