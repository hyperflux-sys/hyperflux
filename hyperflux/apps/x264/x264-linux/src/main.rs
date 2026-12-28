use std::io::{Read, Write};
use std::net::{TcpListener, TcpStream};
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::thread;
use std::time::Duration;

use x264_common::{
    EncodeReply, EncodeRequest, EncodeStats, REQUEST_LEN, RunConfig, SHUTDOWN_SENTINEL,
    build_reply, encode_partition, merge_stats, parse_request, parse_run_cfg, worker_count,
};

#[derive(Debug)]
struct Args {
    cfg: RunConfig,
    addr: String,
}

fn main() {
    if let Err(e) = real_main() {
        eprintln!("x264-linux: {e}");
        std::process::exit(2);
    }
}

fn real_main() -> Result<(), String> {
    let args = parse_args()?;
    let bind = format!("{}:{}", args.addr, args.cfg.port);
    let listener = TcpListener::bind(&bind).map_err(|e| format!("bind {bind} failed: {e}"))?;
    listener
        .set_nonblocking(true)
        .map_err(|e| format!("set nonblocking failed: {e}"))?;
    eprintln!(
        "x264-linux: listening {} max_connections={} workers={} default={}x{} frames={} qp={} search_range={}",
        bind,
        args.cfg.max_connections,
        args.cfg.workers,
        args.cfg.default_width,
        args.cfg.default_height,
        args.cfg.default_frames,
        args.cfg.default_qp,
        args.cfg.default_search_range
    );

    let shutdown = Arc::new(AtomicBool::new(false));
    while !shutdown.load(Ordering::Acquire) {
        match listener.accept() {
            // Each open connection holds one more reference.
            Ok(_) if Arc::strong_count(&shutdown) > args.cfg.max_connections => {
                eprintln!("x264-linux: closed a connection over the limit");
            }
            Ok((stream, _)) => {
                let shutdown_conn = shutdown.clone();
                let cfg = args.cfg;
                let result = thread::Builder::new().spawn(move || {
                    serve_connection(stream, cfg, shutdown_conn);
                });
                if let Err(e) = result {
                    eprintln!("x264-linux: closed a connection without a thread: {e}");
                }
            }
            Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => {
                thread::sleep(Duration::from_millis(1));
            }
            Err(e) => eprintln!("x264-linux: accept failed: {e}"),
        }
    }

    // Requests that are still running finish first.
    while Arc::strong_count(&shutdown) > 1 {
        thread::sleep(Duration::from_millis(1));
    }
    Ok(())
}

fn parse_args() -> Result<Args, String> {
    let mut cfg = RunConfig::default();
    let mut addr = "0.0.0.0".to_string();
    let mut args = std::env::args().skip(1);
    while let Some(arg) = args.next() {
        match arg.as_str() {
            "--help" | "-h" => {
                print_help();
                std::process::exit(0);
            }
            "--addr" => addr = next_value(&mut args, "--addr")?,
            "--port" => cfg.port = parse_value(&mut args, "--port")?,
            "--max-connections" => {
                cfg.max_connections = parse_value(&mut args, "--max-connections")?
            }
            "--workers" => cfg.workers = parse_value(&mut args, "--workers")?,
            "--width" => cfg.default_width = parse_value(&mut args, "--width")?,
            "--height" => cfg.default_height = parse_value(&mut args, "--height")?,
            "--frames" => cfg.default_frames = parse_value(&mut args, "--frames")?,
            "--qp" => cfg.default_qp = parse_value(&mut args, "--qp")?,
            "--search-range" => {
                cfg.default_search_range = parse_value(&mut args, "--search-range")?
            }
            "--config" => {
                let path = PathBuf::from(next_value(&mut args, "--config")?);
                let bytes = std::fs::read(&path)
                    .map_err(|e| format!("read {} failed: {e}", path.display()))?;
                cfg = parse_run_cfg(&bytes)
                    .map_err(|e| format!("parse {} failed: {e}", path.display()))?;
            }
            other => return Err(format!("unknown argument {other}; use --help")),
        }
    }
    cfg = parse_run_cfg(render_cfg(&cfg).as_bytes()).map_err(|e| format!("invalid config: {e}"))?;
    Ok(Args { cfg, addr })
}

fn serve_connection(mut stream: TcpStream, cfg: RunConfig, shutdown: Arc<AtomicBool>) {
    loop {
        let mut req_buf = [0u8; REQUEST_LEN];
        if !read_exact(&mut stream, &mut req_buf) {
            return;
        }
        let req = match parse_request(&req_buf) {
            Ok(req) => req,
            Err(e) => {
                eprintln!("x264-linux: bad request: {e}");
                return;
            }
        };
        if req.request_id == SHUTDOWN_SENTINEL {
            eprintln!("x264-linux: shutdown sentinel");
            shutdown.store(true, Ordering::Release);
            return;
        }
        let exec_start_tsc = timestamp_ticks();
        let stats = execute_parallel(req, cfg);
        let exec_end_tsc = timestamp_ticks();
        let reply_tsc = timestamp_ticks();
        let reply = EncodeReply::from_stats(req, stats, exec_start_tsc, exec_end_tsc, reply_tsc);
        if let Err(e) = stream.write_all(&build_reply(reply)) {
            eprintln!("x264-linux: write reply failed: {e}");
            return;
        }
    }
}

fn execute_parallel(req: EncodeRequest, cfg: RunConfig) -> EncodeStats {
    let available = thread::available_parallelism()
        .map(|n| n.get())
        .unwrap_or(1);
    let workers = worker_count(available, cfg.workers);
    let mut handles = Vec::with_capacity(workers);
    for worker_id in 0..workers {
        handles.push(thread::spawn(move || {
            encode_partition(req, worker_id, workers)
        }));
    }
    let mut partials = Vec::with_capacity(workers);
    for handle in handles {
        partials.push(handle.join().expect("x264 worker panicked"));
    }
    merge_stats(&partials)
}

fn read_exact(stream: &mut TcpStream, buf: &mut [u8]) -> bool {
    let mut got = 0usize;
    while got < buf.len() {
        match stream.read(&mut buf[got..]) {
            Ok(0) | Err(_) => return false,
            Ok(n) => got += n,
        }
    }
    true
}

#[inline]
fn timestamp_ticks() -> u64 {
    #[cfg(target_arch = "x86_64")]
    unsafe {
        core::arch::x86_64::_rdtsc()
    }
    #[cfg(not(target_arch = "x86_64"))]
    {
        use std::time::{SystemTime, UNIX_EPOCH};
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_nanos() as u64
    }
}

fn render_cfg(cfg: &RunConfig) -> String {
    format!(
        "port={}\nmax_connections={}\nworkers={}\ndefault_width={}\ndefault_height={}\ndefault_frames={}\ndefault_qp={}\ndefault_search_range={}\n",
        cfg.port,
        cfg.max_connections,
        cfg.workers,
        cfg.default_width,
        cfg.default_height,
        cfg.default_frames,
        cfg.default_qp,
        cfg.default_search_range
    )
}

fn next_value(args: &mut impl Iterator<Item = String>, flag: &str) -> Result<String, String> {
    args.next()
        .ok_or_else(|| format!("{flag} requires a value"))
}

fn parse_value<T>(args: &mut impl Iterator<Item = String>, flag: &str) -> Result<T, String>
where
    T: std::str::FromStr,
    T::Err: std::fmt::Display,
{
    let value = next_value(args, flag)?;
    value
        .parse::<T>()
        .map_err(|e| format!("invalid {flag} value {value}: {e}"))
}

fn print_help() {
    println!(
        "Usage: x264-linux [OPTIONS]\n\
         \n\
         Options:\n\
           --addr ADDR              bind address [default: 0.0.0.0]\n\
           --port PORT              listen port [default: 9095]\n\
           --max-connections N      accepted connection cap [default: 4096]\n\
           --workers N              encode workers per request, 0=available CPUs\n\
           --width N                frame width, rounded down to a multiple of 16\n\
           --height N               frame height, rounded down to a multiple of 16\n\
           --frames N               frames per request\n\
           --qp N                   quantizer [10,42]\n\
           --search-range N         integer-pel motion-search range\n\
           --config PATH            key=value run.cfg; overrides prior options"
    );
}
