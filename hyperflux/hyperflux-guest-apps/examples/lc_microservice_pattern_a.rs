//! LC microservice Pattern A (spawn-per-request).
//!
//! Accept loop reads an 8-byte little-endian request header per connection:
//!   - `iterations: u32` (little-endian) — Fibonacci kernel iteration count.
//!   - `request_id: u32`  (little-endian) — opaque client tag echoed back.
//!
//! `iterations == 0` is a shutdown sentinel that breaks the accept loop and
//! returns from `main`, letting FluxOS tear down the VM cleanly.
//!
//! Otherwise, the accept thread records `accept_tsc`, spawns a worker
//! closure via `spawn_closure`, and the worker:
//!   - records `compute_start_tsc`
//!   - runs `synthetic_compute(iterations)` (same body as the skeleton)
//!   - records `compute_end_tsc`
//!   - records `reply_done_tsc` immediately before the final `send`
//!   - emits a 40-byte reply: 5 × u64 little-endian
//!     `[request_id, accept_tsc, compute_start_tsc, compute_end_tsc, reply_done_tsc]`
//!   - drops the stream (closes connection)

#![no_std]
#![no_main]

extern crate alloc;

use alloc::boxed::Box;

use hyperflux_fluxos::fluxos::experimental::read_tsc_serialized;
use hyperflux_fluxos::net::{TcpListener, TcpStream};
use hyperflux_fluxos::{serial_println, spawn_closure};

hyperflux_fluxos::entry!(main);

const LISTEN_PORTS: [u16; 4] = [32301, 32311, 32321, 32331];
/// Listener accept-queue depth per port. Bumped from 8 → 4096 after
/// measurement showed the original value absorbed burst
/// pressure at the TCP layer (preventing FluxOS runqueue from observing
/// it). Per-port × 4 ports = 16 k total; well within memory budget, and
/// lets a sustained 8 kQPS × 100 µs burst actually saturate the guest.
const LISTEN_BACKLOG: u32 = 4096;

/// Upper bound on accept-loop iterations. Termination is driven by the
/// `iterations == 0` shutdown sentinel sent by the test harness; this cap
/// is only a belt-and-suspenders guard against a runaway driver.
///
/// Sized for the full colocation envelope: 120 s × 8 kQPS burst = ~960 k
/// requests upper bound; 10× headroom keeps the guard loose enough that
/// legitimate workloads never hit it, while still bounding runaway drivers.
/// Raised after the prior
/// 100k-cap incident.
const MAX_REQUESTS: u32 = 10_000_000;

/// Drain completed JoinHandles when the pending vec reaches this size to
/// keep memory bounded across long request streams.
const HANDLE_DRAIN_THRESHOLD: usize = 64;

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

fn handle_connection(stream: TcpStream, request_id: u32, iterations: u32, accept_tsc: u64) {
    // Same-vCPU assumption: `spawn_closure` uses `ThreadPlacement::Movable`,
    // so this closure is in principle stealable across vCPUs. `rdtscp`
    // returns a per-CPU counter — if the closure migrates between two
    // reads, `tsc_end.wrapping_sub(tsc_start)` can underflow to ~u64::MAX.
    // `synthetic_compute` is a pure arithmetic loop with no yield/I/O
    // points, so preemption is the only escape; at modest iteration counts
    // it's rare. The smoke test's sanity bound catches any migration
    // underflow. Using `spawn_pinned_closure` would tighten
    // this when percentile tails matter.
    let compute_start_tsc = read_tsc_serialized();
    let compute_result = synthetic_compute(iterations);
    let compute_end_tsc = read_tsc_serialized();

    // Elision guard: fold the compute result into an observable serial
    // side-channel so the optimizer cannot discard the kernel, without
    // polluting the numeric timing reply.
    if compute_result == 0 {
        serial_println!("lc_microservice_pattern_a: unexpected zero compute result");
    }

    // Record reply_done_tsc *immediately* before the send. This is
    // approximate: we can't measure post-send time from inside the
    // closure because the stream is about to be dropped (Drop sends FIN).
    let reply_done_tsc = read_tsc_serialized();

    let mut reply = [0u8; 40];
    reply[0..8].copy_from_slice(&(request_id as u64).to_le_bytes());
    reply[8..16].copy_from_slice(&accept_tsc.to_le_bytes());
    reply[16..24].copy_from_slice(&compute_start_tsc.to_le_bytes());
    reply[24..32].copy_from_slice(&compute_end_tsc.to_le_bytes());
    reply[32..40].copy_from_slice(&reply_done_tsc.to_le_bytes());

    if let Err(e) = stream.send(&reply) {
        serial_println!(
            "lc_microservice_pattern_a: send failed (req_id={}): {:?}",
            request_id,
            e
        );
        return;
    }

    // Drop closes the stream (sends FIN via Drop impl).
    drop(stream);
}

fn main() {
    serial_println!("lc_microservice_pattern_a: starting");

    let mut listener = None;
    for port in LISTEN_PORTS {
        match TcpListener::bind(port, LISTEN_BACKLOG) {
            Ok(l) => {
                serial_println!("lc_microservice_pattern_a: listening on {}", port);
                listener = Some(l);
                break;
            }
            Err(e) => {
                serial_println!(
                    "lc_microservice_pattern_a: bind port {} failed: {:?}",
                    port, e
                );
            }
        }
    }
    let listener = match listener {
        Some(l) => l,
        None => {
            serial_println!("lc_microservice_pattern_a: bind failed");
            return;
        }
    };

    let mut served: u32 = 0;
    let mut handles = alloc::vec::Vec::new();
    while served < MAX_REQUESTS {
        let stream = match listener.accept() {
            Ok(stream) => stream,
            Err(e) => {
                serial_println!("lc_microservice_pattern_a: accept failed: {:?}", e);
                break;
            }
        };

        let accept_tsc = read_tsc_serialized();

        let mut header = [0u8; 8];
        let mut received = 0;
        let mut header_ok = true;
        while received < header.len() {
            match stream.recv(&mut header[received..]) {
                Ok(0) => {
                    serial_println!(
                        "lc_microservice_pattern_a: short request header ({} bytes)",
                        received
                    );
                    header_ok = false;
                    break;
                }
                Ok(n) => {
                    received += n;
                }
                Err(e) => {
                    serial_println!("lc_microservice_pattern_a: recv failed: {:?}", e);
                    header_ok = false;
                    break;
                }
            }
        }
        if !header_ok {
            drop(stream);
            continue;
        }

        let iterations = u32::from_le_bytes([header[0], header[1], header[2], header[3]]);
        let request_id = u32::from_le_bytes([header[4], header[5], header[6], header[7]]);

        if iterations == 0 {
            serial_println!(
                "lc_microservice_pattern_a: shutdown sentinel received (req_id={})",
                request_id
            );
            drop(stream);
            break;
        }

        match spawn_closure(Box::new(move || {
            handle_connection(stream, request_id, iterations, accept_tsc);
        })) {
            Ok(handle) => {
                handles.push(handle);
            }
            Err(e) => {
                serial_println!(
                    "lc_microservice_pattern_a: spawn_closure failed: {:?}",
                    e
                );
                break;
            }
        }
        served += 1;

        // Bound memory by draining completed handles periodically.
        // `join()` blocks until the target thread exits; once drained,
        // capacity returns to zero so the next push is cheap.
        if handles.len() >= HANDLE_DRAIN_THRESHOLD {
            let drained = core::mem::take(&mut handles);
            for handle in drained {
                handle.join();
            }
        }
    }

    // Wait for all in-flight workers so their replies drain before
    // guest shutdown; otherwise Drop FINs may race VM teardown.
    for handle in handles {
        handle.join();
    }

    listener.close();
    serial_println!("lc_microservice_pattern_a: served {} requests", served);
    serial_println!("lc_microservice_pattern_a: success");
}
