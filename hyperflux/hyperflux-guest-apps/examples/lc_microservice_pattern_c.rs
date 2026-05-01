//! LC microservice Pattern C: four persistent connections with
//! spawn-per-request workers.
//!
//! The host establishes exactly four persistent connections before the
//! measured phase starts. Each connection owns one reader uThread that
//! only receives request headers and spawns a short-lived worker uThread
//! per request. Workers compute and reply independently, with a
//! per-connection send mutex to keep reply frames from interleaving on
//! the TCP stream.
//!
//! Wire protocol:
//! - Request (8 bytes LE): `iterations: u32`, `request_id: u32`.
//! - Reply (48 bytes LE): 6 x u64:
//!   `[request_id, recv_tsc, worker_start_tsc, compute_start_tsc,
//!     compute_end_tsc, reply_done_tsc]`.
//!
//! `iterations == 0` is a shutdown sentinel for smoke tests. The scenario
//! driver normally ends each persistent connection with EOF after draining
//! expected replies, because a sentinel is guest-global and would stop other
//! connection readers.

#![no_std]
#![no_main]

extern crate alloc;

use alloc::boxed::Box;
use alloc::sync::Arc;
use alloc::vec::Vec;
use core::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

use hyperflux_fluxos::fluxos::experimental::read_tsc_serialized;
use hyperflux_fluxos::net::{TcpListener, TcpStream};
use hyperflux_fluxos::sync::Mutex;
use hyperflux_fluxos::thread::JoinHandle;
use hyperflux_fluxos::{serial_println, spawn_closure, yield_now};

hyperflux_fluxos::entry!(main);

const LISTEN_PORTS: [u16; 4] = [32501, 32511, 32521, 32531];
const LISTEN_BACKLOG: u32 = 1;
const EXPECTED_CONNECTIONS: u32 = 4;
const READER_HANDOFF_YIELDS: usize = 4;
const WORKER_DRAIN_THRESHOLD: usize = 16;
const MAX_ACTIVE_WORKERS: usize = 32;

#[inline(never)]
fn synthetic_compute(iterations: u32) -> u64 {
    let mut a: u64 = 1;
    let mut b: u64 = 1;
    for _ in 0..iterations {
        let c = a.wrapping_add(b);
        a = b;
        b = c;
    }
    b
}

struct Connection {
    stream: TcpStream,
    send_lock: Mutex<()>,
}

struct ActiveWorkerGuard {
    active_workers: Arc<AtomicUsize>,
}

impl Drop for ActiveWorkerGuard {
    fn drop(&mut self) {
        self.active_workers.fetch_sub(1, Ordering::Relaxed);
    }
}

fn drain_finished_worker_handles(handles: &mut Vec<JoinHandle>) {
    let mut idx = 0;
    while idx < handles.len() {
        if handles[idx].try_join().is_ok() {
            handles.swap_remove(idx).join();
        } else {
            idx += 1;
        }
    }
}

fn try_acquire_worker_slot(active_workers: &AtomicUsize) -> bool {
    loop {
        let current = active_workers.load(Ordering::Acquire);
        if current >= MAX_ACTIVE_WORKERS {
            return false;
        }
        if active_workers
            .compare_exchange_weak(current, current + 1, Ordering::AcqRel, Ordering::Acquire)
            .is_ok()
        {
            return true;
        }
    }
}

fn wait_for_worker_slot(
    worker_handles: &mut Vec<JoinHandle>,
    active_workers: &AtomicUsize,
    shutdown: &AtomicBool,
) -> bool {
    loop {
        drain_finished_worker_handles(worker_handles);
        if shutdown.load(Ordering::Relaxed) {
            return false;
        }
        if try_acquire_worker_slot(active_workers) {
            return true;
        }
        yield_now();
    }
}

fn worker_loop(
    conn: Arc<Connection>,
    iterations: u32,
    request_id: u32,
    recv_tsc: u64,
    active_workers: Arc<AtomicUsize>,
) {
    let _active = ActiveWorkerGuard { active_workers };
    let worker_start_tsc = read_tsc_serialized();
    let compute_start_tsc = read_tsc_serialized();
    let compute_result = synthetic_compute(iterations);
    let compute_end_tsc = read_tsc_serialized();

    if compute_result == 0 {
        serial_println!(
            "lc_microservice_pattern_c: unexpected zero compute result (req_id={})",
            request_id
        );
    }

    let reply_done_tsc = read_tsc_serialized();
    let mut reply = [0u8; 48];
    reply[0..8].copy_from_slice(&(request_id as u64).to_le_bytes());
    reply[8..16].copy_from_slice(&recv_tsc.to_le_bytes());
    reply[16..24].copy_from_slice(&worker_start_tsc.to_le_bytes());
    reply[24..32].copy_from_slice(&compute_start_tsc.to_le_bytes());
    reply[32..40].copy_from_slice(&compute_end_tsc.to_le_bytes());
    reply[40..48].copy_from_slice(&reply_done_tsc.to_le_bytes());

    let _send_guard = conn.send_lock.lock();
    if let Err(e) = conn.stream.send(&reply) {
        serial_println!(
            "lc_microservice_pattern_c: send failed (req_id={}): {:?}",
            request_id,
            e
        );
    }
}

fn connection_reader_loop(
    conn: Arc<Connection>,
    shutdown: Arc<AtomicBool>,
    active_workers: Arc<AtomicUsize>,
) {
    let mut worker_handles: Vec<JoinHandle> = Vec::new();

    loop {
        if shutdown.load(Ordering::Relaxed) {
            break;
        }

        let mut header = [0u8; 8];
        let mut received = 0;
        while received < header.len() {
            match conn.stream.recv(&mut header[received..]) {
                Ok(0) => {
                    for handle in worker_handles {
                        handle.join();
                    }
                    return;
                }
                Ok(n) => {
                    received += n;
                }
                Err(e) => {
                    serial_println!("lc_microservice_pattern_c: reader recv failed: {:?}", e);
                    for handle in worker_handles {
                        handle.join();
                    }
                    return;
                }
            }
        }

        let recv_tsc = read_tsc_serialized();
        let iterations = u32::from_le_bytes([header[0], header[1], header[2], header[3]]);
        let request_id = u32::from_le_bytes([header[4], header[5], header[6], header[7]]);

        if iterations == 0 {
            serial_println!(
                "lc_microservice_pattern_c: shutdown sentinel received (req_id={})",
                request_id
            );
            shutdown.store(true, Ordering::Relaxed);
            break;
        }

        if !wait_for_worker_slot(&mut worker_handles, &active_workers, &shutdown) {
            break;
        }
        let conn_for_worker = conn.clone();
        let active_for_worker = active_workers.clone();
        let mut spawn_retries = 0usize;
        loop {
            match spawn_closure(Box::new({
                let conn_for_worker = conn_for_worker.clone();
                let active_for_worker = active_for_worker.clone();
                move || {
                    worker_loop(
                        conn_for_worker,
                        iterations,
                        request_id,
                        recv_tsc,
                        active_for_worker,
                    );
                }
            })) {
                Ok(handle) => {
                    worker_handles.push(handle);
                    break;
                }
                Err(e) => {
                    active_workers.fetch_sub(1, Ordering::Relaxed);
                    drain_finished_worker_handles(&mut worker_handles);
                    if shutdown.load(Ordering::Relaxed) {
                        break;
                    }
                    spawn_retries += 1;
                    if spawn_retries <= 1024
                        && wait_for_worker_slot(&mut worker_handles, &active_workers, &shutdown)
                    {
                        continue;
                    }
                    serial_println!(
                        "lc_microservice_pattern_c: worker spawn failed (req_id={}): {:?}",
                        request_id,
                        e
                    );
                    shutdown.store(true, Ordering::Relaxed);
                    break;
                }
            }
        }

        if worker_handles.len() >= WORKER_DRAIN_THRESHOLD {
            drain_finished_worker_handles(&mut worker_handles);
        }
    }

    for handle in worker_handles {
        handle.join();
    }
}

fn main() {
    serial_println!("lc_microservice_pattern_c: starting");

    let mut listeners: Vec<(u16, TcpListener)> = Vec::new();
    for port in LISTEN_PORTS {
        match TcpListener::bind(port, LISTEN_BACKLOG) {
            Ok(l) => {
                serial_println!("lc_microservice_pattern_c: listening on {}", port);
                listeners.push((port, l));
            }
            Err(e) => {
                serial_println!(
                    "lc_microservice_pattern_c: bind port {} failed: {:?}",
                    port,
                    e
                );
            }
        }
    }
    if listeners.len() != EXPECTED_CONNECTIONS as usize {
        serial_println!(
            "lc_microservice_pattern_c: bind failed (listeners={})",
            listeners.len()
        );
        return;
    }

    let shutdown: Arc<AtomicBool> = Arc::new(AtomicBool::new(false));
    let active_workers: Arc<AtomicUsize> = Arc::new(AtomicUsize::new(0));
    let mut reader_handles: Vec<JoinHandle> = Vec::new();
    let mut served: u32 = 0;

    for (port, listener) in listeners.iter() {
        if shutdown.load(Ordering::Relaxed) {
            break;
        }
        let stream = match listener.accept() {
            Ok(s) => s,
            Err(e) => {
                serial_println!(
                    "lc_microservice_pattern_c: accept port {} failed: {:?}",
                    port,
                    e
                );
                break;
            }
        };
        serial_println!("lc_microservice_pattern_c: accepted on {}", port);

        let conn = Arc::new(Connection {
            stream,
            send_lock: Mutex::new(()),
        });
        let shutdown_for_reader = shutdown.clone();
        let active_for_reader = active_workers.clone();
        match spawn_closure(Box::new(move || {
            connection_reader_loop(conn, shutdown_for_reader, active_for_reader);
        })) {
            Ok(handle) => {
                reader_handles.push(handle);
                served += 1;
                for _ in 0..READER_HANDOFF_YIELDS {
                    if shutdown.load(Ordering::Relaxed) {
                        break;
                    }
                    yield_now();
                }
            }
            Err(e) => {
                serial_println!("lc_microservice_pattern_c: reader spawn failed: {:?}", e);
                break;
            }
        }
    }

    for handle in reader_handles {
        handle.join();
    }
    while active_workers.load(Ordering::Relaxed) != 0 {
        yield_now();
    }

    for (_, listener) in listeners {
        listener.close();
    }
    serial_println!("lc_microservice_pattern_c: served {} connections", served);
    serial_println!("lc_microservice_pattern_c: success");
}
