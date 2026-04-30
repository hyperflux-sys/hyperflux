//! LC microservice Pattern A (connection-reader-as-worker).
//!
//! Accept loop reads an 8-byte little-endian request header per incoming
//! request (which may be many per TCP connection):
//!   - `iterations: u32` (little-endian) — Fibonacci kernel iteration count.
//!   - `request_id: u32`  (little-endian) — opaque client tag echoed back.
//!
//! `iterations == 0` is a shutdown sentinel that signals the main accept
//! loop to exit so FluxOS tears down the VM cleanly.
//!
//! ## Persistent connections
//!
//! Prior design: one-shot connections — each request was a fresh
//! `connect → write → read → close` cycle on the host, and the guest
//! accept loop read the header itself then spawned a per-request worker
//! uThread that died after replying. That pattern absorbed burst
//! pressure at the TCP accept layer and never let the FluxOS runqueue
//! observe concurrent uThreads (≤ 2 alive at any moment), so
//! `avg_queue_delay_ns` stayed at 0 and the harvest policy never saw LC
//! as a needer.
//!
//! Current design:
//!   - Accept loop spawns ONE long-lived `connection_reader_loop` uThread
//!     per accepted connection.
//!   - Each reader uThread owns its `TcpStream` and loops:
//!     `recv(request_header) → synthetic_compute → send(reply) → loop`
//!     until EOF or the shutdown sentinel.
//!   - With `driver_concurrency = N` persistent host connections and 1
//!     active vCPU, N long-lived readers compete for one core → natural
//!     runqueue depth of `N - 1` on burst, observable via FluxOS
//!     `avg_queue_delay_ns` / `total_runqueue_depth`.
//!
//! The legacy one-shot smoke drivers (`tests/lc_pattern_a_driver.rs`)
//! continue to work: they open a connection, send one request, read the
//! reply, and close. The reader uThread processes that single request,
//! then its next `recv` returns EOF (0 bytes) and the reader exits.
//!
//! ## Wire protocol (unchanged — contract with scenario adapter + smoke drivers)
//!
//! - Request (8 bytes LE): `iterations: u32` + `request_id: u32`.
//! - Reply (40 bytes LE): 5 × u64 in order:
//!     `[request_id, accept_tsc, compute_start_tsc, compute_end_tsc, reply_done_tsc]`
//!   where `accept_tsc` is now captured per-request when the reader
//!   observes the header (not when the connection was accepted — see
//!   docstring on `connection_reader_loop`). Downstream consumers use
//!   `reply_done - accept_tsc` as end-to-end latency; the semantic shift
//!   for persistent connections is: "per-request exec_start" rather
//!   than "per-connection accept", which is the more useful latency
//!   breakdown anyway.

#![no_std]
#![no_main]

extern crate alloc;

use alloc::boxed::Box;
use alloc::sync::Arc;
use alloc::vec::Vec;
use core::sync::atomic::{AtomicBool, Ordering};

use hyperflux_fluxos::fluxos::experimental::read_tsc_serialized;
use hyperflux_fluxos::net::{TcpListener, TcpStream};
use hyperflux_fluxos::thread::JoinHandle;
use hyperflux_fluxos::{serial_println, spawn_closure, yield_now};

hyperflux_fluxos::entry!(main);

const LISTEN_PORTS: [u16; 4] = [32301, 32311, 32321, 32331];
/// Listener accept-queue depth per port. Bumped from 8 → 4096 after
/// measurement showed the original value absorbed burst
/// pressure at the TCP layer (preventing FluxOS runqueue from observing
/// it). Per-port × 4 ports = 16 k total; well within memory budget, and
/// lets a sustained 8 kQPS × 100 µs burst actually saturate the guest.
const LISTEN_BACKLOG: u32 = 4096;

/// Upper bound on accepted connections. With the persistent-connection
/// design, `served` counts distinct TCP connections (not requests), so
/// the envelope scales with `driver_concurrency + retries` rather than
/// the full request volume. Legacy one-shot drivers still use one
/// connection per request, so the cap remains generous.
///
/// Raised after the prior
/// 100k-cap incident.
const MAX_REQUESTS: u32 = 10_000_000;

/// Drain completed connection-reader handles when the pending vec reaches
/// this size. Draining must be nonblocking because the legacy HostSocket
/// path can deliver EOF after the reader has already sent its final reply.
const HANDLE_DRAIN_THRESHOLD: usize = 64;

/// Per-accepted-connection scheduler handoffs. Accept is now a real blocking
/// Packet wait, so these handoffs only let freshly spawned readers park on
/// their streams and let the shutdown sentinel set `shutdown` before the main
/// thread blocks in the next accept.
const READER_HANDOFF_YIELDS: usize = 4;

fn drain_finished_handles(handles: &mut Vec<JoinHandle>) {
    let mut idx = 0;
    while idx < handles.len() {
        if handles[idx].try_join().is_ok() {
            handles.swap_remove(idx).join();
        } else {
            idx += 1;
        }
    }
}

/// `synthetic_compute` is intentionally yield-free to match the
/// skeleton and calibration binaries and to avoid amplifying the cooperative
/// scheduler's per-yield cost on 1-vCPU legacy-smoke runs (which has
/// no siblings to transfer to). Under the persistent-connection
/// load on 1 active vCPU, FluxOS's preemption timer is what rotates
/// between the `driver_concurrency` long-lived reader uThreads;
/// additional voluntary yields during compute would shorten each
/// reader's slice below the scheduler tick and collapse the visible
/// runqueue depth. That is the
/// yield-cadence rationale.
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

/// Long-lived per-connection reader uThread. Reads unbounded request
/// headers off `stream` and processes each inline (compute + reply)
/// before looping back for the next header. Terminates on:
///
///   - `recv` returning `Ok(0)` (peer closed — normal termination for
///     legacy one-shot drivers and for persistent drivers at scenario end).
///   - `recv` returning an error (propagated to the serial log).
///   - `iterations == 0` shutdown sentinel (signals `shutdown` so the
///     main accept loop exits too).
///
/// ## TSC field semantics (per-request, not per-connection)
///
/// `accept_tsc` in the reply is captured **immediately after the header
/// is fully read**, not at connection accept time. Under persistent-
/// connection load, the scheduling latency that matters for latency
/// percentiles is "header arrived at kernel → compute starts", which
/// this point captures. For legacy one-shot callers the distinction
/// is microseconds (negligible against the smoke tests' generous
/// sanity bounds of 5 M–10 M cycles).
fn connection_reader_loop(stream: TcpStream, shutdown: Arc<AtomicBool>) {
    loop {
        if shutdown.load(Ordering::Relaxed) {
            return;
        }
        // Read exactly one request header. Persistent scenario drivers keep
        // the stream open between requests, so timing out here would turn
        // ordinary low-load gaps into reconnect churn and can leave stale
        // headers behind if a connection id is reused. Legacy one-shot tests
        // half-close their write side after sending the header, so the next
        // loop observes EOF immediately after the reply.
        let mut header = [0u8; 8];
        let mut received = 0;
        while received < header.len() {
            match stream.recv(&mut header[received..]) {
                Ok(0) => return,
                Ok(n) => {
                    received += n;
                }
                Err(e) => {
                    serial_println!("lc_microservice_pattern_a: reader recv failed: {:?}", e);
                    return;
                }
            }
        }

        let accept_tsc = read_tsc_serialized();

        let iterations = u32::from_le_bytes([header[0], header[1], header[2], header[3]]);
        let request_id = u32::from_le_bytes([header[4], header[5], header[6], header[7]]);

        if iterations == 0 {
            serial_println!(
                "lc_microservice_pattern_a: shutdown sentinel received (req_id={})",
                request_id
            );
            shutdown.store(true, Ordering::Relaxed);
            return;
        }

        let compute_start_tsc = read_tsc_serialized();
        let compute_result = synthetic_compute(iterations);
        let compute_end_tsc = read_tsc_serialized();

        // Elision guard: fold the compute result into an observable serial
        // side-channel so the optimizer cannot discard the kernel.
        if compute_result == 0 {
            serial_println!("lc_microservice_pattern_a: unexpected zero compute result");
        }

        // `reply_done_tsc` is recorded *immediately before* send(), which
        // is approximate (we cannot measure post-send inside the closure
        // without a second read after the wire write). Downstream
        // consumers treat this as "reply departed" rather than "reply
        // delivered".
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
        // Loop back for the next request on this persistent connection.
    }
    // `stream` drops here (or at function return), sending FIN via Drop.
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
                    port,
                    e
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

    // Shared shutdown flag: set by any reader that observes the
    // `iterations == 0` sentinel. The accept loop yields to spawned readers
    // before checking it again, so a sentinel connection can shut the app down
    // without a HostSocket-era polling loop.
    let shutdown: Arc<AtomicBool> = Arc::new(AtomicBool::new(false));

    // `served` counts accepted connections, not requests. With persistent
    // connections that's typically `driver_concurrency`; with legacy
    // one-shot drivers it matches the per-request connection count.
    let mut served: u32 = 0;
    let mut handles: Vec<JoinHandle> = Vec::new();

    while served < MAX_REQUESTS && !shutdown.load(Ordering::Relaxed) {
        let stream = match listener.accept() {
            Ok(s) => s,
            Err(e) => {
                serial_println!("lc_microservice_pattern_a: accept failed: {:?}", e);
                break;
            }
        };

        let shutdown_for_reader = shutdown.clone();
        match spawn_closure(Box::new(move || {
            connection_reader_loop(stream, shutdown_for_reader);
        })) {
            Ok(handle) => {
                handles.push(handle);
                for _ in 0..READER_HANDOFF_YIELDS {
                    if shutdown.load(Ordering::Relaxed) {
                        break;
                    }
                    yield_now();
                }
            }
            Err(e) => {
                serial_println!("lc_microservice_pattern_a: spawn_closure failed: {:?}", e);
                break;
            }
        }
        served += 1;

        // Bound memory by draining completed handles periodically without
        // blocking the accept loop. A blocked reader must not prevent the
        // shutdown sentinel from being accepted.
        if handles.len() >= HANDLE_DRAIN_THRESHOLD {
            drain_finished_handles(&mut handles);
        }
    }

    if shutdown.load(Ordering::Relaxed) {
        // The shutdown sentinel is sent only after the host driver has read
        // all expected replies. Detach any idle reader still waiting for EOF
        // so HostSocket close latency cannot strand VM teardown.
        for handle in handles {
            handle.detach();
        }
    } else {
        // Non-sentinel exits still wait for readers so in-flight replies drain
        // before the listener is closed.
        for handle in handles {
            handle.join();
        }
    }

    listener.close();
    serial_println!("lc_microservice_pattern_a: served {} connections", served);
    serial_println!("lc_microservice_pattern_a: success");
}
