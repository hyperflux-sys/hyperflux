//! A server that offers tools to agents, for programs that run in a VM of their own.
//!
//! It speaks the Model Context Protocol over HTTP, so an agent on another machine
//! connects to `http://ADDRESS/mcp` and needs nothing else. While nobody calls, all
//! threads wait and the VM needs no core.
//!
//! It also runs on Linux, for tests.

mod connections;
mod limit;
mod mcp;
mod output;
mod text;

use std::io;
use std::net::Ipv4Addr;
use std::num::NonZeroU16;
use std::process::ExitCode;
use std::time::Duration;

use rmcp::model::ToolAnnotations;
use serde::de::DeserializeOwned;
use serde_json::{Value, json};
use tokio::net::TcpListener;
use tokio::runtime::Builder;

pub use limit::Limit;
pub use output::Output;
pub use text::push_line;

/// Connections beyond this are closed at once.
const MAX_CONNECTIONS: usize = 48;

/// A connection is closed when its client neither sends nor receives for this long, so
/// that clients that vanished do not use up `MAX_CONNECTIONS`. An agent that calls again
/// later makes a new one.
const PATIENCE: Duration = Duration::from_secs(120);

/// Of all connections together. Others wait, so that the memory is enough for those
/// that run. Each has a thread with a stack of 1 MB.
const MAX_RUNNING_CALLS: usize = 16;

type Run = dyn Fn(Value) -> Result<String, String> + Send + Sync;

/// One tool, as agents see it.
pub struct Tool {
    definition: rmcp::model::Tool,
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
        let schema = json!({
            "type": "object",
            "properties": properties,
            "required": required,
            "additionalProperties": false,
        });
        let Value::Object(schema) = schema else {
            unreachable!("it is an object");
        };
        // Agents call several tools at a time only if they know that this is safe.
        let annotations = ToolAnnotations::new().read_only(true).open_world(false);
        Self {
            definition: rmcp::model::Tool::new(name, description.into(), schema)
                .with_annotations(annotations),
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
    let error = match run((address, port), mcp::router(name, tools)) {
        Ok(error) | Err(error) => error,
    };
    eprintln!("cannot accept connections on port {port}: {error}");
    ExitCode::FAILURE
}

/// Returns why the server cannot accept more connections, or why it did not start.
fn run(address: (Ipv4Addr, u16), router: axum::Router) -> io::Result<io::Error> {
    let runtime = Builder::new_multi_thread()
        .enable_all()
        // Only tools run on these.
        .max_blocking_threads(MAX_RUNNING_CALLS)
        .build()?;
    runtime.block_on(async {
        let listener = TcpListener::bind(address).await?;
        println!("listening on port {}", address.1);
        Ok(connections::serve(listener, MAX_CONNECTIONS, PATIENCE, router).await)
    })
}
