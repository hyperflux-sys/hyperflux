//! LC microservice Pattern A (spawn-per-request) skeleton.
//!
//! Accept loop reads a 4-byte little-endian u32 iteration count per
//! connection, spawns a closure on any worker vCPU that runs a
//! Fibonacci-style synthetic compute kernel bracketed by
//! `read_tsc_serialized()`, and writes the measured cycle count back as
//! a little-endian u64 before closing the connection.

#![no_std]
#![no_main]

extern crate alloc;

use alloc::boxed::Box;

use hyperflux_fluxos::fluxos::experimental::read_tsc_serialized;
use hyperflux_fluxos::net::{TcpListener, TcpStream};
use hyperflux_fluxos::{serial_println, spawn_closure};

hyperflux_fluxos::entry!(main);

const LISTEN_PORTS: [u16; 4] = [32201, 32211, 32221, 32231];
const LISTEN_BACKLOG: u32 = 8;

/// Number of requests to serve before the accept loop exits and the
/// guest shuts down. The smoke test sends exactly this many.
const MAX_REQUESTS: u32 = 3;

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

fn handle_connection(stream: TcpStream) {
    let mut iter_buf = [0u8; 4];
    let mut received = 0;
    while received < iter_buf.len() {
        match stream.recv(&mut iter_buf[received..]) {
            Ok(0) => {
                serial_println!(
                    "lc_microservice_skeleton: short request header ({} bytes)",
                    received
                );
                return;
            }
            Ok(n) => {
                received += n;
            }
            Err(e) => {
                serial_println!("lc_microservice_skeleton: recv failed: {:?}", e);
                return;
            }
        }
    }

    let iterations = u32::from_le_bytes(iter_buf);

    // Same-vCPU assumption: `spawn_closure` uses `ThreadPlacement::Movable`,
    // so this closure is in principle stealable across vCPUs. `rdtscp`
    // returns a per-CPU counter — if the closure migrates between the two
    // reads, `tsc_end.wrapping_sub(tsc_start)` can underflow to ~u64::MAX.
    // `synthetic_compute` is a pure arithmetic loop with no yield/I/O points,
    // so preemption is the only escape; at N=10k iterations it's rare. The
    // smoke test's 1B-cycle plausibility cap catches any migration underflow.
    // Using `spawn_pinned_closure` would tighten this when
    // percentile tails matter.
    let tsc_start = read_tsc_serialized();
    let compute_result = synthetic_compute(iterations);
    let tsc_end = read_tsc_serialized();
    let cycles = tsc_end.wrapping_sub(tsc_start);

    // Fold the compute result into the low bit of an observable side
    // channel (serial log) so the optimizer cannot elide the kernel,
    // but without making the numeric cycle reply depend on it.
    if compute_result == 0 {
        serial_println!("lc_microservice_skeleton: unexpected zero compute result");
    }

    let reply = cycles.to_le_bytes();
    if let Err(e) = stream.send(&reply) {
        serial_println!("lc_microservice_skeleton: send failed: {:?}", e);
        return;
    }

    // Drop closes the stream (sends FIN via Drop impl).
    drop(stream);
}

fn main() {
    serial_println!("lc_microservice_skeleton: starting");

    let mut listener = None;
    for port in LISTEN_PORTS {
        match TcpListener::bind(port, LISTEN_BACKLOG) {
            Ok(l) => {
                serial_println!("lc_microservice_skeleton: listening on {}", port);
                listener = Some(l);
                break;
            }
            Err(e) => {
                serial_println!(
                    "lc_microservice_skeleton: bind port {} failed: {:?}",
                    port, e
                );
            }
        }
    }
    let listener = match listener {
        Some(l) => l,
        None => {
            serial_println!("lc_microservice_skeleton: bind failed");
            return;
        }
    };

    let mut served = 0u32;
    let mut handles = alloc::vec::Vec::new();
    while served < MAX_REQUESTS {
        let stream = match listener.accept() {
            Ok(stream) => stream,
            Err(e) => {
                serial_println!("lc_microservice_skeleton: accept failed: {:?}", e);
                break;
            }
        };

        match spawn_closure(Box::new(move || {
            handle_connection(stream);
        })) {
            Ok(handle) => {
                handles.push(handle);
            }
            Err(e) => {
                serial_println!(
                    "lc_microservice_skeleton: spawn_closure failed: {:?}",
                    e
                );
                break;
            }
        }
        served += 1;
    }

    // Wait for all in-flight workers so their replies drain before
    // guest shutdown; otherwise Drop FINs may race VM teardown.
    for handle in handles {
        handle.join();
    }

    listener.close();
    serial_println!("lc_microservice_skeleton: served {} requests", served);
    serial_println!("lc_microservice_skeleton: success");
}
