#![no_std]
#![no_main]

extern crate alloc;

use alloc::boxed::Box;
use alloc::sync::Arc;
use alloc::vec;
use alloc::vec::Vec;
use core::sync::atomic::{AtomicBool, Ordering};

use hyperflux_fluxos::fluxos::{experimental, runtime};
use hyperflux_fluxos::net::{TcpListener, TcpStream};
use hyperflux_fluxos::{
    AttachedDirExt, JoinHandle, open_attached_dir, serial_println, spawn_closure,
};
use x264_common::{
    EncodeReply, EncodeRequest, EncodeStats, REQUEST_LEN, RunConfig, SHUTDOWN_SENTINEL,
    build_reply, encode_partition_with_yield, merge_stats, parse_request, parse_run_cfg,
    worker_count,
};

hyperflux_fluxos::entry!(main);

const LISTEN_BACKLOG: u32 = 128;

fn main() {
    let cfg = load_config();
    serial_println!(
        "x264_hyperflux: starting port={} max_connections={} workers={} default={}x{} frames={} qp={} search_range={}",
        cfg.port,
        cfg.max_connections,
        cfg.workers,
        cfg.default_width,
        cfg.default_height,
        cfg.default_frames,
        cfg.default_qp,
        cfg.default_search_range
    );

    let listener = match TcpListener::bind(cfg.port, LISTEN_BACKLOG) {
        Ok(listener) => listener,
        Err(e) => {
            serial_println!("x264_hyperflux: bind failed: {:?}", e);
            return;
        }
    };

    let shutdown = Arc::new(AtomicBool::new(false));
    let cfg = Arc::new(cfg);
    let mut handles = Vec::new();
    let mut accepted = 0usize;
    while accepted < cfg.max_connections && !shutdown.load(Ordering::Acquire) {
        let stream = match listener.try_accept() {
            Ok(Some(stream)) => stream,
            Ok(None) => {
                hyperflux_fluxos::yield_now();
                continue;
            }
            Err(e) => {
                serial_println!("x264_hyperflux: accept failed: {:?}", e);
                break;
            }
        };
        let cfg_conn = cfg.clone();
        let shutdown_conn = shutdown.clone();
        match spawn_closure(Box::new(move || {
            serve_connection(stream, *cfg_conn, shutdown_conn)
        })) {
            Ok(handle) => {
                handles.push(handle);
                accepted += 1;
            }
            Err(e) => {
                serial_println!("x264_hyperflux: connection spawn failed: {:?}", e);
                break;
            }
        }
    }

    for handle in handles {
        handle.join();
    }
    serial_println!("x264_hyperflux: exiting");
}

fn load_config() -> RunConfig {
    read_attached_run_cfg().unwrap_or_else(RunConfig::default)
}

fn read_attached_run_cfg() -> Option<RunConfig> {
    let dir = open_attached_dir("config").ok()?;
    let mut file = dir.open("/run.cfg").ok()?;
    let mut bytes = vec![0u8; file.size() as usize];
    file.read(&mut bytes).ok()?;
    match parse_run_cfg(&bytes) {
        Ok(cfg) => Some(cfg),
        Err(e) => {
            serial_println!("x264_hyperflux: ignoring invalid run.cfg: {}", e);
            None
        }
    }
}

fn serve_connection(stream: TcpStream, cfg: RunConfig, shutdown: Arc<AtomicBool>) {
    loop {
        let mut req_buf = [0u8; REQUEST_LEN];
        if !recv_exact(&stream, &mut req_buf) {
            return;
        }
        let req = match parse_request(&req_buf) {
            Ok(req) => req,
            Err(e) => {
                serial_println!("x264_hyperflux: bad request: {}", e);
                return;
            }
        };
        if req.request_id == SHUTDOWN_SENTINEL {
            serial_println!("x264_hyperflux: shutdown sentinel");
            shutdown.store(true, Ordering::Release);
            return;
        }

        let exec_start_tsc = experimental::read_tsc_serialized();
        let stats = execute_parallel(req, cfg);
        let exec_end_tsc = experimental::read_tsc_serialized();
        let reply_tsc = experimental::read_tsc_serialized();
        let reply = EncodeReply::from_stats(req, stats, exec_start_tsc, exec_end_tsc, reply_tsc);
        let reply_buf = build_reply(reply);
        if !send_all(&stream, &reply_buf) {
            return;
        }
    }
}

fn execute_parallel(req: EncodeRequest, cfg: RunConfig) -> EncodeStats {
    let workers = worker_count(runtime::configured_vcpus(), cfg.workers);
    let mut slots = vec![EncodeStats::default(); workers];
    let mut handles: Vec<JoinHandle> = Vec::with_capacity(workers);

    for worker_id in 0..workers {
        let slot_ptr = &mut slots[worker_id] as *mut EncodeStats as usize;
        let handle = spawn_closure(Box::new(move || {
            let stats = encode_partition_with_yield(req, worker_id, workers, || {
                hyperflux_fluxos::yield_now();
            });
            unsafe {
                *(slot_ptr as *mut EncodeStats) = stats;
            }
        }))
        .expect("x264 worker spawn failed");
        handles.push(handle);
    }

    for handle in handles {
        handle.join();
    }
    merge_stats(&slots)
}

fn recv_exact(stream: &TcpStream, buf: &mut [u8]) -> bool {
    let mut got = 0usize;
    while got < buf.len() {
        match stream.recv(&mut buf[got..]) {
            Ok(0) => return false,
            Ok(n) => got += n,
            Err(e) => {
                serial_println!("x264_hyperflux: recv failed: {:?}", e);
                return false;
            }
        }
    }
    true
}

fn send_all(stream: &TcpStream, mut buf: &[u8]) -> bool {
    while !buf.is_empty() {
        match stream.send(buf) {
            Ok(0) => return false,
            Ok(n) => buf = &buf[n..],
            Err(e) => {
                serial_println!("x264_hyperflux: send failed: {:?}", e);
                return false;
            }
        }
    }
    true
}
