//! The memcached server of the FluxOS guest, on Linux. By default each connection
//! has a thread, as in the guest. The epoll model is there to check that threads
//! are not a handicap on Linux.

use std::net::{TcpListener, TcpStream};
use std::sync::Arc;
use std::thread;
use std::time::Duration;

use memcached_common::{DEFAULT_PORT, RunConfig, parse_run_cfg};
use memcached_server::{Store, serve};

mod epoll;
mod platform;

use platform::{Connection, Linux, RxReady};

const HELP: &str = "\
Usage: memcached-linux [OPTIONS]

Options:
  --addr ADDR            address to listen on [default: 0.0.0.0]
  --port PORT            port to listen on; 0 picks a free one [default: 11211]
  --config PATH          key=value file with the settings of the FluxOS guest;
                         replaces the options before it
  --cache-mb N           memory for items [default: 64]
  --max-connections N    connections to keep open at once [default: 4096]
  --model thread|epoll   one thread per connection, or a fixed number of threads
                         that each serve many connections [default: thread]
  --threads N            threads of the epoll model [default: one per CPU]
  --timing 0|1           add the times at which the server handled a request to
                         each reply, in wall-clock nanoseconds [default: 1]
  --rx-ready read|kernel take the time at which a request arrived when read()
                         returns, or from the kernel. Only the benchmark guest
                         kernel records it [default: read]
";

pub struct Server {
    store: Store<Linux>,
    timing: bool,
    rx_ready: RxReady,
}

/// Held by each open connection, to count them.
type OpenConnection = Arc<()>;

struct Options {
    addr: String,
    port: u16,
    cfg: RunConfig,
    epoll: bool,
    threads: Option<usize>,
    rx_ready: RxReady,
}

fn main() {
    match parse_args(std::env::args().skip(1)) {
        Ok(Some(options)) => {
            if let Err(e) = run(options) {
                eprintln!("memcached-linux: {e}");
                std::process::exit(1);
            }
        }
        Ok(None) => print!("{HELP}"),
        Err(e) => {
            eprintln!("memcached-linux: {e}\n\n{HELP}");
            std::process::exit(2);
        }
    }
}

fn run(options: Options) -> Result<(), String> {
    let cfg = options.cfg;
    raise_open_file_limit();
    let server = Arc::new(Server {
        store: Store::new(
            cfg.cache_mb.saturating_mul(1024 * 1024),
            cfg.hashpower,
            cfg.item_lock_power,
        ),
        timing: cfg.timing,
        rx_ready: options.rx_ready,
    });
    let threads = options
        .threads
        .unwrap_or_else(|| thread::available_parallelism().map_or(1, |cpus| cpus.get()));
    let mut workers = if options.epoll {
        let workers = epoll::Workers::start(threads, &server)
            .map_err(|e| format!("start {threads} workers: {e}"))?;
        Some(workers)
    } else {
        None
    };

    let listener = TcpListener::bind((options.addr.as_str(), options.port))
        .map_err(|e| format!("listen on {}:{}: {e}", options.addr, options.port))?;
    let address = listener
        .local_addr()
        .map_err(|e| format!("read the listening address: {e}"))?;
    println!(
        "memcached-linux: listening on {address} model={} cache_mb={} hashpower={} item_lock_power={} max_connections={} timing={}",
        if options.epoll {
            format!("epoll threads={threads}")
        } else {
            "thread".to_string()
        },
        cfg.cache_mb,
        cfg.hashpower,
        cfg.item_lock_power,
        cfg.max_connections,
        cfg.timing as u8
    );

    let open = OpenConnection::default();
    loop {
        let stream = match listener.accept() {
            Ok((stream, _)) => stream,
            Err(e) => {
                eprintln!("memcached-linux: accept failed: {e}");
                // Out of descriptors, most likely. Give connections time to close.
                thread::sleep(Duration::from_millis(10));
                continue;
            }
        };
        if Arc::strong_count(&open) > cfg.max_connections {
            eprintln!("memcached-linux: closed a connection over the limit");
            continue;
        }
        let result = stream.set_nodelay(true).and_then(|()| match &mut workers {
            Some(workers) => workers.serve(stream, &server, open.clone()),
            None => serve_on_thread(stream, &server, open.clone()),
        });
        if let Err(e) = result {
            eprintln!("memcached-linux: closed a connection that it could not serve: {e}");
        }
    }
}

fn serve_on_thread(
    stream: TcpStream,
    server: &Arc<Server>,
    open: OpenConnection,
) -> std::io::Result<()> {
    let server = Arc::clone(server);
    thread::Builder::new()
        .spawn(move || {
            let _open = open;
            let mut connection = Connection {
                stream,
                rx_ready: server.rx_ready,
            };
            serve(&server.store, &mut connection, server.timing);
        })
        .map(drop)
}

fn raise_open_file_limit() {
    // SAFETY: the calls only read and write the struct that they are given.
    unsafe {
        let mut limit = libc::rlimit {
            rlim_cur: 0,
            rlim_max: 0,
        };
        if libc::getrlimit(libc::RLIMIT_NOFILE, &mut limit) == 0 {
            limit.rlim_cur = limit.rlim_max;
            libc::setrlimit(libc::RLIMIT_NOFILE, &limit);
        }
    }
}

/// Returns `None` if the arguments ask for help.
fn parse_args(mut args: impl Iterator<Item = String>) -> Result<Option<Options>, String> {
    let mut options = Options {
        addr: "0.0.0.0".to_string(),
        port: DEFAULT_PORT,
        cfg: RunConfig::default(),
        epoll: false,
        threads: None,
        rx_ready: RxReady::Read,
    };
    while let Some(flag) = args.next() {
        if flag == "--help" || flag == "-h" {
            return Ok(None);
        }
        let value = args.next().ok_or_else(|| format!("{flag} needs a value"))?;
        let number = || {
            value
                .parse::<usize>()
                .ok()
                .filter(|number| *number > 0)
                .ok_or_else(|| format!("{flag} must be a number above 0, not {value}"))
        };
        match (flag.as_str(), value.as_str()) {
            ("--addr", _) => options.addr = value,
            ("--port", _) => {
                options.port = value
                    .parse()
                    .map_err(|_| format!("--port must be a port number, not {value}"))?;
            }
            ("--config", _) => {
                let bytes = std::fs::read(&value).map_err(|e| format!("read {value}: {e}"))?;
                options.cfg = parse_run_cfg(&bytes).map_err(|e| format!("{value}: {e}"))?;
            }
            ("--cache-mb", _) => options.cfg.cache_mb = number()?,
            ("--max-connections", _) => options.cfg.max_connections = number()?,
            ("--threads", _) => options.threads = Some(number()?),
            ("--model", "thread") => options.epoll = false,
            ("--model", "epoll") => options.epoll = true,
            ("--timing", "0") => options.cfg.timing = false,
            ("--timing", "1") => options.cfg.timing = true,
            ("--rx-ready", "read") => options.rx_ready = RxReady::Read,
            ("--rx-ready", "kernel") => options.rx_ready = RxReady::Kernel,
            ("--model" | "--timing" | "--rx-ready", _) => {
                return Err(format!("{flag} does not take the value {value}"));
            }
            _ => return Err(format!("unknown option {flag}")),
        }
    }
    Ok(Some(options))
}
