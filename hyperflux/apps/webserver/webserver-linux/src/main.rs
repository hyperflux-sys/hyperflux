use std::io::{Read, Write};
use std::net::{TcpListener, TcpStream};
use std::sync::Arc;
use std::thread;

use webserver_common::{
    RunConfig, build_error_response_into, build_response_into, find_header_end, parse_request,
    parse_run_cfg,
};

fn main() {
    if let Err(e) = real_main() {
        eprintln!("webserver-linux: {e}");
        std::process::exit(2);
    }
}

fn real_main() -> Result<(), String> {
    let mut cfg = RunConfig::default();
    let mut bind_addr = "0.0.0.0".to_string();
    let mut args = std::env::args().skip(1);
    while let Some(arg) = args.next() {
        match arg.as_str() {
            "--help" | "-h" => {
                print_help();
                return Ok(());
            }
            "--addr" => bind_addr = next_value(&mut args, "--addr")?,
            "--port" => cfg.port = parse_value(&mut args, "--port")?,
            "--max-connections" => {
                cfg.max_connections = parse_value(&mut args, "--max-connections")?
            }
            "--default-compute-iters" => {
                cfg.default_compute_iters = parse_value(&mut args, "--default-compute-iters")?
            }
            "--max-header-bytes" => {
                cfg.max_header_bytes = parse_value(&mut args, "--max-header-bytes")?
            }
            "--config" => {
                let path = next_value(&mut args, "--config")?;
                let bytes =
                    std::fs::read(&path).map_err(|e| format!("read config {path} failed: {e}"))?;
                cfg = parse_run_cfg(&bytes).map_err(|e| format!("parse config {path}: {e}"))?;
            }
            other => return Err(format!("unknown argument {other}; use --help")),
        }
    }

    let listener = TcpListener::bind((bind_addr.as_str(), cfg.port))
        .map_err(|e| format!("bind {}:{} failed: {e}", bind_addr, cfg.port))?;
    eprintln!(
        "webserver-linux: listening {}:{} max_connections={} default_compute_iters={}",
        bind_addr, cfg.port, cfg.max_connections, cfg.default_compute_iters
    );
    let cfg = Arc::new(cfg);
    for stream in listener.incoming() {
        let stream = stream.map_err(|e| format!("accept failed: {e}"))?;
        // Each open connection holds one more reference.
        if Arc::strong_count(&cfg) > cfg.max_connections {
            eprintln!("webserver-linux: closed a connection over the limit");
            continue;
        }
        let cfg_for_conn = cfg.clone();
        let result = thread::Builder::new().spawn(move || {
            let _ = serve_connection(stream, *cfg_for_conn);
        });
        if let Err(e) = result {
            eprintln!("webserver-linux: closed a connection without a thread: {e}");
        }
    }
    Ok(())
}

fn serve_connection(mut stream: TcpStream, cfg: RunConfig) -> Result<(), String> {
    let mut header = Vec::with_capacity(512);
    let mut chunk = [0u8; 512];
    let mut response = Vec::with_capacity(256);
    loop {
        if !read_request_header(&mut stream, cfg.max_header_bytes, &mut header, &mut chunk)? {
            return Ok(());
        }
        match parse_request(&header, cfg) {
            Ok(request) => {
                build_response_into(request.endpoint, request.keep_alive, &mut response);
                stream
                    .write_all(&response)
                    .map_err(|e| format!("send response failed: {e}"))?;
                if !request.keep_alive {
                    return Ok(());
                }
            }
            Err(error) => {
                build_error_response_into(error.status(), false, &mut response);
                let _ = stream.write_all(&response);
                return Ok(());
            }
        }
    }
}

fn read_request_header(
    stream: &mut TcpStream,
    max_header_bytes: usize,
    header: &mut Vec<u8>,
    chunk: &mut [u8; 512],
) -> Result<bool, String> {
    header.clear();
    loop {
        if header.len() >= max_header_bytes {
            return Ok(false);
        }
        let n = stream
            .read(chunk)
            .map_err(|e| format!("read request failed: {e}"))?;
        if n == 0 {
            return Ok(false);
        }
        header.extend_from_slice(&chunk[..n]);
        if let Some(end) = find_header_end(&header) {
            header.truncate(end);
            return Ok(true);
        }
    }
}

fn print_help() {
    println!(
        "Usage: webserver-linux [OPTIONS]\n\
         \n\
         Options:\n\
           --addr ADDR                  bind address [default: 0.0.0.0]\n\
           --port PORT                  listen port [default: 8080]\n\
           --max-connections N          accepted connection cap [default: 4096]\n\
           --default-compute-iters N    /compute default iterations [default: 32000]\n\
           --max-header-bytes N         request header cap [default: 8192]\n\
           --config PATH                key=value run.cfg; overrides prior options"
    );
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
