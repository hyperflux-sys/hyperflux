#![no_std]
#![no_main]

extern crate alloc;

use alloc::boxed::Box;
use alloc::sync::Arc;
use alloc::vec;
use alloc::vec::Vec;

use hyperflux_fluxos::net::{TcpListener, TcpStream};
use hyperflux_fluxos::{AttachedDirExt, open_attached_dir, serial_println, spawn_closure};
use webserver_common::{
    RunConfig, build_error_response, build_response, find_header_end, parse_request, parse_run_cfg,
};

hyperflux_fluxos::entry!(main);

const LISTEN_BACKLOG: u32 = 128;

fn main() {
    let cfg = load_config();
    serial_println!(
        "webserver_hyperflux: starting port={} max_connections={} default_compute_iters={} max_header_bytes={}",
        cfg.port,
        cfg.max_connections,
        cfg.default_compute_iters,
        cfg.max_header_bytes
    );

    let listener = match TcpListener::bind(cfg.port, LISTEN_BACKLOG) {
        Ok(listener) => listener,
        Err(e) => {
            serial_println!("webserver_hyperflux: bind failed: {:?}", e);
            return;
        }
    };

    let cfg = Arc::new(cfg);
    let mut handles = Vec::new();
    let mut accepted = 0usize;
    while accepted < cfg.max_connections {
        let stream = match listener.accept() {
            Ok(stream) => stream,
            Err(e) => {
                serial_println!("webserver_hyperflux: accept failed: {:?}", e);
                break;
            }
        };
        let cfg_for_conn = cfg.clone();
        match spawn_closure(Box::new(move || serve_connection(stream, *cfg_for_conn))) {
            Ok(handle) => {
                handles.push(handle);
                accepted += 1;
            }
            Err(e) => {
                serial_println!("webserver_hyperflux: spawn failed: {:?}", e);
                break;
            }
        }
    }

    for handle in handles {
        handle.join();
    }
}

fn load_config() -> RunConfig {
    let Some(cfg) = read_attached_run_cfg() else {
        return RunConfig::default();
    };
    cfg
}

fn read_attached_run_cfg() -> Option<RunConfig> {
    let dir = open_attached_dir("config").ok()?;
    let mut file = dir.open("/run.cfg").ok()?;
    let mut bytes = vec![0u8; file.size() as usize];
    file.read(&mut bytes).ok()?;
    match parse_run_cfg(&bytes) {
        Ok(cfg) => Some(cfg),
        Err(e) => {
            serial_println!("webserver_hyperflux: ignoring invalid run.cfg: {}", e);
            None
        }
    }
}

fn serve_connection(stream: TcpStream, cfg: RunConfig) {
    loop {
        let Some(header) = read_request_header(&stream, cfg.max_header_bytes) else {
            return;
        };
        match parse_request(&header, cfg) {
            Ok(request) => {
                let response = build_response(request.endpoint, request.keep_alive);
                if !send_all(&stream, &response) || !request.keep_alive {
                    return;
                }
            }
            Err(error) => {
                let response = build_error_response(error.status(), false);
                let _ = send_all(&stream, &response);
                return;
            }
        }
    }
}

fn read_request_header(stream: &TcpStream, max_header_bytes: usize) -> Option<Vec<u8>> {
    let mut header = Vec::with_capacity(512);
    let mut chunk = [0u8; 512];
    loop {
        if header.len() >= max_header_bytes {
            return None;
        }
        let n = match stream.recv(&mut chunk) {
            Ok(0) => return None,
            Ok(n) => n,
            Err(e) => {
                serial_println!("webserver_hyperflux: recv failed: {:?}", e);
                return None;
            }
        };
        header.extend_from_slice(&chunk[..n]);
        if let Some(end) = find_header_end(&header) {
            header.truncate(end);
            return Some(header);
        }
    }
}

fn send_all(stream: &TcpStream, mut buf: &[u8]) -> bool {
    while !buf.is_empty() {
        match stream.send(buf) {
            Ok(0) => return false,
            Ok(n) => buf = &buf[n..],
            Err(e) => {
                serial_println!("webserver_hyperflux: send failed: {:?}", e);
                return false;
            }
        }
    }
    true
}
