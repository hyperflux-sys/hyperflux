//! LC microservice Pattern B (worker-pool).
//!
//! Accept loop reads an 8-byte little-endian request header per connection:
//!   - `iterations: u32` (little-endian) — Fibonacci kernel iteration count.
//!   - `request_id: u32`  (little-endian) — opaque client tag echoed back.
//!
//! `iterations == 0` is a shutdown sentinel that breaks the accept loop,
//! drops the channel sender (causing workers to exit once the queue
//! drains), joins all workers, and returns from `main`.
//!
//! ## Architecture
//!
//! - Main uThread (auto-spawned on vCPU 0 by FluxOS) runs the accept loop.
//! - Requests are pushed onto an unbounded `fluxos::sync::mpsc` channel
//!   (one producer: accept loop; N consumers: workers).
//! - `N_active = fluxos::runtime::capacity().active_vcpus` workers-per-vCPU
//!   multiplier `K = WORKERS_PER_VCPU` gives `pool_size = N_active * K`.
//! - Each worker is a `spawn_closure` that loops on `receiver.recv()`
//!   (Ok → process, Err(Closed) → exit).
//! - A supervisor uThread observes `wait_for_capacity_change` and logs
//!   transitions. For now it is log-only; a later change will resize the
//!   pool in response.
//!
//! ## Channel choice
//!
//! Unbounded mpsc — `fluxos::sync::mpsc::channel()`. Close-aware semantics:
//! - When the accept loop drops its `Sender`, `state.sender_count` falls
//!   to zero, and `Receiver::recv()` returns `Err(RecvError::Closed)`
//!   once the queue is drained. This is exactly the worker exit signal.
//! - Bounded would add send-side backpressure but is not needed in
//!   this pool: queue depth is bounded by at-most-one-in-flight per host
//!   driver thread anyway.
//!
//! ## Wire protocol (distinct from Pattern A)
//!
//! - Request (8 bytes LE): `iterations: u32` + `request_id: u32`.
//! - Reply (56 bytes LE): 7 × u64 in order:
//!     1. `request_id_u64`
//!     2. `accept_tsc`         — TSC at listener.accept() return
//!     3. `enqueue_tsc`        — TSC immediately before channel push
//!     4. `dequeue_tsc`        — TSC immediately after channel pop
//!     5. `compute_start_tsc`  — TSC immediately before synthetic_compute
//!     6. `compute_end_tsc`    — TSC immediately after synthetic_compute
//!     7. `reply_done_tsc`     — TSC immediately before final stream.send

#![no_std]
#![no_main]

extern crate alloc;

use alloc::boxed::Box;
use alloc::sync::Arc;
use alloc::vec::Vec;

use hyperflux_fluxos::fluxos::experimental::read_tsc_serialized;
use hyperflux_fluxos::fluxos::runtime;
use hyperflux_fluxos::net::{TcpListener, TcpStream};
use hyperflux_fluxos::sync::mpsc;
use hyperflux_fluxos::{serial_println, spawn_closure};

hyperflux_fluxos::entry!(main);

const LISTEN_PORTS: [u16; 4] = [32401, 32411, 32421, 32431];
const LISTEN_BACKLOG: u32 = 8;

/// Upper bound on accept-loop iterations. Termination is driven by the
/// `iterations == 0` shutdown sentinel sent by the test harness; this cap
/// is only a belt-and-suspenders guard against a runaway driver.
const MAX_REQUESTS: u32 = 100_000;

/// Workers per active vCPU. Pool size = active_vcpus × WORKERS_PER_VCPU.
const WORKERS_PER_VCPU: usize = 2;

/// Minimum pool size if capacity reporting is degenerate.
const MIN_POOL_SIZE: usize = 2;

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

struct Request {
    iterations: u32,
    request_id: u32,
    stream: TcpStream,
    accept_tsc: u64,
    enqueue_tsc: u64,
}

fn supervisor_loop() {
    let mut generation = runtime::capacity().generation;
    loop {
        let snap = runtime::wait_for_capacity_change(generation, None);
        if snap.generation == generation {
            // Defensive: should not happen with `None` timeout, but bail
            // if it does rather than spin.
            return;
        }
        serial_println!(
            "lc_microservice_pattern_b: capacity change detected: active_vcpus={}, generation={}",
            snap.active_vcpus,
            snap.generation
        );
        generation = snap.generation;
        // Log-only for now; a later change spawns/drains workers
        // to match the new capacity.
    }
}

fn main() {
    serial_println!("lc_microservice_pattern_b: starting");

    let initial_capacity = runtime::capacity();
    let pool_size = (initial_capacity.active_vcpus.saturating_mul(WORKERS_PER_VCPU))
        .max(MIN_POOL_SIZE);
    serial_println!(
        "lc_microservice_pattern_b: active_vcpus={}, workers_per_vcpu={}, pool_size={}",
        initial_capacity.active_vcpus,
        WORKERS_PER_VCPU,
        pool_size
    );

    let mut listener = None;
    for port in LISTEN_PORTS {
        match TcpListener::bind(port, LISTEN_BACKLOG) {
            Ok(l) => {
                serial_println!("lc_microservice_pattern_b: listening on {}", port);
                listener = Some(l);
                break;
            }
            Err(e) => {
                serial_println!(
                    "lc_microservice_pattern_b: bind port {} failed: {:?}",
                    port, e
                );
            }
        }
    }
    let listener = match listener {
        Some(l) => l,
        None => {
            serial_println!("lc_microservice_pattern_b: bind failed");
            return;
        }
    };

    // Unbounded mpsc: single producer (accept loop) + `pool_size`
    // consumers (workers).
    let (sender, receiver) = mpsc::channel::<Request>();

    // Spawn worker pool. `fluxos::sync::mpsc::Receiver` is not `Clone`,
    // so we wrap it in `Arc` and share it across workers. `recv` takes
    // `&self`, so all workers contend on the single Condvar-backed
    // queue inside the channel — the expected SPMC dispatch.
    let receiver = Arc::new(receiver);

    let mut worker_handles: Vec<_> = Vec::with_capacity(pool_size);
    for worker_id in 0..pool_size {
        let rx = receiver.clone();
        match spawn_closure(Box::new(move || {
            worker_loop(rx, worker_id);
        })) {
            Ok(h) => worker_handles.push(h),
            Err(e) => {
                serial_println!(
                    "lc_microservice_pattern_b: worker spawn failed (id={}): {:?}",
                    worker_id, e
                );
                break;
            }
        }
    }

    // Spawn the capacity-change supervisor. Log-only for now.
    let supervisor_handle = match spawn_closure(Box::new(supervisor_loop)) {
        Ok(h) => Some(h),
        Err(e) => {
            serial_println!(
                "lc_microservice_pattern_b: supervisor spawn failed: {:?}",
                e
            );
            None
        }
    };

    // Accept loop on main uThread (vCPU 0).
    let mut served: u32 = 0;
    while served < MAX_REQUESTS {
        let accept_tsc;
        let stream = match listener.accept() {
            Ok(stream) => {
                accept_tsc = read_tsc_serialized();
                stream
            }
            Err(e) => {
                serial_println!("lc_microservice_pattern_b: accept failed: {:?}", e);
                break;
            }
        };

        let mut header = [0u8; 8];
        let mut received = 0;
        let mut header_ok = true;
        while received < header.len() {
            match stream.recv(&mut header[received..]) {
                Ok(0) => {
                    serial_println!(
                        "lc_microservice_pattern_b: short request header ({} bytes)",
                        received
                    );
                    header_ok = false;
                    break;
                }
                Ok(n) => {
                    received += n;
                }
                Err(e) => {
                    serial_println!("lc_microservice_pattern_b: recv failed: {:?}", e);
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
                "lc_microservice_pattern_b: shutdown sentinel received (req_id={})",
                request_id
            );
            drop(stream);
            break;
        }

        let enqueue_tsc = read_tsc_serialized();
        let req = Request {
            iterations,
            request_id,
            stream,
            accept_tsc,
            enqueue_tsc,
        };
        if let Err(mpsc::SendError::Closed(_)) = sender.send(req) {
            serial_println!(
                "lc_microservice_pattern_b: channel closed unexpectedly (req_id={})",
                request_id
            );
            break;
        }
        served += 1;
    }

    // Drop the sender so workers see `RecvError::Closed` once the queue
    // drains; this is the signal for each worker to exit its loop.
    drop(sender);

    // Join all workers before closing the listener so their replies
    // drain before guest shutdown; otherwise Drop FINs may race VM
    // teardown.
    for handle in worker_handles {
        handle.join();
    }

    // Supervisor is log-only; it parks in `wait_for_capacity_change`
    // with no timeout. We don't join it — VM shutdown will tear it
    // down. (A supervisor that resizes will need a cancellation
    // token so the supervisor can exit cleanly.)
    let _ = supervisor_handle;

    listener.close();
    serial_println!(
        "lc_microservice_pattern_b: served {} requests (pool_size={})",
        served,
        pool_size
    );
    serial_println!("lc_microservice_pattern_b: success");
}

/// Worker body — takes an `Arc<Receiver>` so multiple workers can
/// compete on the same queue. `recv` takes `&self`, so Arc deref gives
/// all workers a shared consumer view of the channel.
fn worker_loop(receiver: Arc<mpsc::Receiver<Request>>, worker_id: usize) {
    loop {
        let request = match receiver.recv() {
            Ok(req) => req,
            Err(mpsc::RecvError::Closed) => {
                serial_println!(
                    "lc_microservice_pattern_b: worker {} exiting (channel closed)",
                    worker_id
                );
                return;
            }
        };

        // Same-vCPU assumption (Pattern-B variant): `spawn_closure` uses
        // `ThreadPlacement::Movable`, so this worker is in principle
        // stealable across vCPUs. `rdtscp` returns a per-CPU counter — if
        // the worker migrates mid-closure, `tsc_end.wrapping_sub(tsc_start)`
        // can underflow to ~u64::MAX. Pattern B has a broader TSC window
        // than Pattern A (dequeue → compute_start → compute_end → reply_done
        // = four reads instead of two), so migration exposure is larger in
        // absolute terms, but each read-pair lives inside this single
        // closure body with no yield/I/O between consecutive pairs — the
        // only escape is preemption. The smoke test's queue-wait and e2e
        // sanity bounds catch any migration underflow (a migrated window
        // would underflow to hundreds of millions of cycles, well above
        // the 5 M / 10 M caps). Cross-closure deltas (accept_tsc →
        // dequeue_tsc) DO legitimately encode queue-wait plus cross-vCPU
        // clock skew and are not a concern. Using
        // `spawn_pinned_closure` would tighten this when percentile tails
        // matter for reported numbers.
        let dequeue_tsc = read_tsc_serialized();
        let compute_start_tsc = read_tsc_serialized();
        let compute_result = synthetic_compute(request.iterations);
        let compute_end_tsc = read_tsc_serialized();

        if compute_result == 0 {
            serial_println!(
                "lc_microservice_pattern_b: unexpected zero compute result (worker={}, req_id={})",
                worker_id,
                request.request_id
            );
        }

        let mut reply = [0u8; 56];
        reply[0..8].copy_from_slice(&(request.request_id as u64).to_le_bytes());
        reply[8..16].copy_from_slice(&request.accept_tsc.to_le_bytes());
        reply[16..24].copy_from_slice(&request.enqueue_tsc.to_le_bytes());
        reply[24..32].copy_from_slice(&dequeue_tsc.to_le_bytes());
        reply[32..40].copy_from_slice(&compute_start_tsc.to_le_bytes());
        reply[40..48].copy_from_slice(&compute_end_tsc.to_le_bytes());

        let reply_done_tsc = read_tsc_serialized();
        reply[48..56].copy_from_slice(&reply_done_tsc.to_le_bytes());

        if let Err(e) = request.stream.send(&reply) {
            serial_println!(
                "lc_microservice_pattern_b: send failed (worker={}, req_id={}): {:?}",
                worker_id,
                request.request_id,
                e
            );
        }

        drop(request.stream);
    }
}
