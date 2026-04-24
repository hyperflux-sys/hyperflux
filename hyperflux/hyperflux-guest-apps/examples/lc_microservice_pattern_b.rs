//! LC microservice Pattern B (worker-pool).
//!
//! Accept loop reads an 8-byte little-endian request header per connection:
//!   - `iterations: u32` (little-endian) — Fibonacci kernel iteration count.
//!   - `request_id: u32`  (little-endian) — opaque client tag echoed back.
//!
//! `iterations == 0` is a shutdown sentinel that breaks the accept loop,
//! signals supervisor cancellation, drains the channel so workers exit,
//! joins all workers and the supervisor, and returns from `main`.
//!
//! ## Architecture
//!
//! - Main uThread (auto-spawned on vCPU 0 by FluxOS) runs the accept loop.
//! - Requests are pushed onto an unbounded `fluxos::sync::mpsc` channel
//!   (one producer: accept loop; N consumers: workers).
//! - `N_active = fluxos::runtime::capacity().active_vcpus` workers-per-vCPU
//!   multiplier `K = WORKERS_PER_VCPU` gives `pool_size = N_active * K`.
//! - Each worker is a `spawn_closure` that loops on
//!   `receiver.recv_cancelable(&drain_token)` (Ok → process, Err(Closed)
//!   → exit, Err(Cancelled) → graceful drain exit).
//! - A supervisor uThread observes `wait_for_capacity_change` and resizes
//!   the pool: grow by spawning, shrink by cancelling per-worker drain
//!   tokens (worker completes its in-flight request, then exits on its
//!   next loop iteration).
//!
//! ## Cancellation primitive choice
//!
//! The shipped `fluxos::sync` surface exposes a `CancellationToken` plus
//! `mpsc::recv_cancelable(&token)`. `runtime::wait_for_capacity_change`
//! itself is NOT cancellation-token-aware — it only accepts an
//! `Option<Duration>` timeout. We therefore use the **timeout + token**
//! pattern for the supervisor: poll `wait_for_capacity_change` with a
//! short finite timeout and check `supervisor_token.is_cancelled()` each
//! round. Workers, by contrast, use `recv_cancelable` directly because
//! `mpsc::Receiver` exposes the cancellation-aware variant.
//!
//! ## Channel choice
//!
//! Unbounded mpsc — `fluxos::sync::mpsc::channel()`. Close-aware semantics:
//! - When the accept loop drops its `Sender`, `state.sender_count` falls
//!   to zero, and `Receiver::recv_cancelable(...)` returns
//!   `Err(RecvCancelableError::Closed)` once the queue is drained.
//! - Per-worker `CancellationToken`s let the supervisor graceful-drain
//!   specific workers for pool-shrink without closing the channel for
//!   everyone. `recv_cancelable` returns `Ok(value)` as long as the
//!   queue has items (cancellation only fires when the queue is empty
//!   AND the token has been cancelled), so a drained worker's in-flight
//!   request is always completed and replied before exit.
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
use core::time::Duration;

use hyperflux_fluxos::fluxos::experimental::read_tsc_serialized;
use hyperflux_fluxos::fluxos::runtime;
use hyperflux_fluxos::net::{TcpListener, TcpStream};
use hyperflux_fluxos::sync::{mpsc, CancellationToken, Mutex};
use hyperflux_fluxos::thread::JoinHandle;
use hyperflux_fluxos::{serial_println, spawn_closure};

hyperflux_fluxos::entry!(main);

const LISTEN_PORTS: [u16; 4] = [32401, 32411, 32421, 32431];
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

/// Workers per active vCPU. Pool size = active_vcpus × WORKERS_PER_VCPU.
const WORKERS_PER_VCPU: usize = 2;

/// Minimum pool size if capacity reporting is degenerate.
const MIN_POOL_SIZE: usize = 2;

/// Supervisor polling cadence for `wait_for_capacity_change`. Short
/// enough that shutdown cancellation wakes the supervisor promptly;
/// long enough that the supervisor contributes negligible CPU time
/// under quiescent capacity.
const SUPERVISOR_POLL_MS: u64 = 50;

/// Worker polling cadence for the drain-cancellation check. `recv_timeout`
/// integrates with `Sender::send`'s `recv_ready.notify_one()` via the
/// underlying Condvar, so a finite timeout here costs only bounded
/// shutdown latency, not request-dispatch latency.
const WORKER_POLL_MS: u64 = 10;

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

/// A worker slot tracked by the pool manager.
///
/// `drain_token` lets the supervisor ask this individual worker to exit
/// cleanly (after its in-flight request, if any). `handle` is the
/// worker uThread's `JoinHandle` so the supervisor can join it after
/// drain completes.
struct WorkerSlot {
    drain_token: CancellationToken,
    handle: JoinHandle,
}

/// Shared pool-manager state. Mutated only by the supervisor uThread;
/// read by nothing else. The `Mutex` is load-bearing only in that it
/// provides interior mutability across the `Arc` and a place to live
/// for the per-slot vector — contention is zero because
/// only the supervisor touches it.
struct PoolState {
    /// Active workers. Supervisor appends on grow and
    /// removes-and-joins on shrink.
    slots: Vec<WorkerSlot>,
    /// Monotonic worker id source for log correlation.
    next_worker_id: usize,
}

impl PoolState {
    fn new() -> Self {
        Self {
            slots: Vec::new(),
            next_worker_id: 0,
        }
    }

    fn len(&self) -> usize {
        self.slots.len()
    }
}

/// Spawn one worker and register it in `pool`. Returns `true` on
/// success, `false` if `spawn_closure` rejected us (ResourceExhausted).
fn spawn_one_worker(
    pool: &Arc<Mutex<PoolState>>,
    receiver: &Arc<mpsc::Receiver<Request>>,
) -> bool {
    let worker_id = {
        let mut state = pool.lock();
        let id = state.next_worker_id;
        state.next_worker_id = id.wrapping_add(1);
        id
    };

    let drain_token = CancellationToken::new();
    let drain_for_worker = drain_token.clone();
    let rx = receiver.clone();

    match spawn_closure(Box::new(move || {
        worker_loop(rx, worker_id, drain_for_worker);
    })) {
        Ok(handle) => {
            let mut state = pool.lock();
            state.slots.push(WorkerSlot {
                drain_token,
                handle,
            });
            true
        }
        Err(e) => {
            serial_println!(
                "lc_microservice_pattern_b: worker spawn failed (id={}): {:?}",
                worker_id,
                e
            );
            false
        }
    }
}

/// Drain `count` workers: pop them from the pool, cancel their drain
/// tokens so their `recv_cancelable` wakes, then join each handle.
///
/// Join is synchronous. The drained worker finishes its in-flight
/// request (if any) and exits on its next loop iteration, so the
/// supervisor blocks here only as long as one synthetic-compute unit
/// of work plus reply I/O.
fn drain_workers(pool: &Arc<Mutex<PoolState>>, count: usize) -> usize {
    let mut to_drain: Vec<WorkerSlot> = Vec::with_capacity(count);
    {
        let mut state = pool.lock();
        let effective = count.min(state.slots.len());
        for _ in 0..effective {
            // Pop from the tail so worker_id order is preserved in the
            // remaining pool — useful only for log readability.
            if let Some(slot) = state.slots.pop() {
                to_drain.push(slot);
            }
        }
    }

    let drained = to_drain.len();
    // Cancel all drain tokens first so every drained worker is
    // unblocked concurrently; otherwise the first cancel + join would
    // serialize drain latency.
    for slot in &to_drain {
        slot.drain_token.cancel();
    }
    for slot in to_drain {
        slot.handle.join();
    }
    drained
}

fn supervisor_loop(
    pool: Arc<Mutex<PoolState>>,
    receiver: Arc<mpsc::Receiver<Request>>,
    supervisor_token: CancellationToken,
) {
    let mut generation = runtime::capacity().generation;
    let poll_timeout = Duration::from_millis(SUPERVISOR_POLL_MS);

    while !supervisor_token.is_cancelled() {
        // `wait_for_capacity_change` has no cancellation-token API, so
        // we poll with a finite timeout and re-check the token on each
        // wake. The timeout also serves as a belt-and-suspenders
        // ceiling on shutdown latency.
        let snap = runtime::wait_for_capacity_change(generation, Some(poll_timeout));
        if supervisor_token.is_cancelled() {
            break;
        }
        if snap.generation == generation {
            // Timeout with no change. Loop and re-check cancellation.
            continue;
        }
        generation = snap.generation;

        let target = snap.active_vcpus.saturating_mul(WORKERS_PER_VCPU).max(MIN_POOL_SIZE);
        let current = pool.lock().len();

        serial_println!(
            "lc_microservice_pattern_b: resize event: active_vcpus={}, generation={}, current_pool={}, target_pool={}",
            snap.active_vcpus, snap.generation, current, target
        );

        if target > current {
            let mut spawned = 0usize;
            for _ in 0..(target - current) {
                if spawn_one_worker(&pool, &receiver) {
                    spawned += 1;
                }
            }
            serial_println!(
                "lc_microservice_pattern_b: resize grow: spawned={} new_pool={}",
                spawned,
                pool.lock().len()
            );
        } else if target < current {
            let drained = drain_workers(&pool, current - target);
            serial_println!(
                "lc_microservice_pattern_b: resize shrink: drained={} new_pool={}",
                drained,
                pool.lock().len()
            );
        }
    }

    serial_println!("lc_microservice_pattern_b: supervisor exiting");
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

    // `fluxos::sync::mpsc::Receiver` is not `Clone`, so we wrap it in
    // `Arc` and share it across workers (each `recv_cancelable` takes
    // `&self`). All workers contend on the single Condvar-backed queue
    // inside the channel — the expected SPMC dispatch.
    let receiver = Arc::new(receiver);

    let pool: Arc<Mutex<PoolState>> = Arc::new(Mutex::new(PoolState::new()));

    // Spawn the initial pool via the same path the supervisor uses, so
    // there is a single spawn code path in the guest.
    for _ in 0..pool_size {
        if !spawn_one_worker(&pool, &receiver) {
            break;
        }
    }

    // Supervisor gets its own cancellation token so the main uThread
    // can shut it down cleanly. It shares `pool` and `receiver` so it
    // can spawn/drain workers.
    let supervisor_token = CancellationToken::new();
    let supervisor_token_for_loop = supervisor_token.clone();
    let pool_for_supervisor = pool.clone();
    let receiver_for_supervisor = receiver.clone();
    let supervisor_handle = match spawn_closure(Box::new(move || {
        supervisor_loop(
            pool_for_supervisor,
            receiver_for_supervisor,
            supervisor_token_for_loop,
        );
    })) {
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

    // Cancel the supervisor first so it stops competing for the pool
    // Mutex while we drain the remaining workers via channel close.
    supervisor_token.cancel();
    if let Some(handle) = supervisor_handle {
        handle.join();
    }

    // Drop the sender so workers see `RecvCancelableError::Closed` once
    // the queue drains; this is the signal for each remaining worker
    // to exit its loop.
    drop(sender);

    // Join remaining workers before closing the listener so their
    // replies drain before guest shutdown; otherwise Drop FINs may
    // race VM teardown.
    let remaining: Vec<WorkerSlot> = {
        let mut state = pool.lock();
        core::mem::take(&mut state.slots)
    };
    for slot in remaining {
        slot.handle.join();
    }

    listener.close();
    serial_println!(
        "lc_microservice_pattern_b: served {} requests (pool_size={})",
        served,
        pool_size
    );
    serial_println!("lc_microservice_pattern_b: success");
}

/// Worker body — takes an `Arc<Receiver>` so multiple workers can
/// compete on the same queue. `recv_cancelable` takes `&self`, so Arc
/// deref gives all workers a shared consumer view of the channel.
///
/// The `drain` token is per-worker: cancel it to tell THIS worker to
/// exit after its next `recv_cancelable` returns (either with an item
/// to process one last time if the queue is non-empty, or with
/// `Cancelled` if the queue is empty). The top-of-loop check ensures
/// that after a drain worker completes an in-flight request, its very
/// next iteration sees the cancelled token and returns.
fn worker_loop(
    receiver: Arc<mpsc::Receiver<Request>>,
    worker_id: usize,
    drain: CancellationToken,
) {
    // IMPORTANT: we deliberately do NOT use `recv_cancelable` here. That
    // API parks via `sched::park_current`, which does not register the
    // thread on `send_ready`'s Condvar waiter queue — so `Sender::send`'s
    // `recv_ready.notify_one()` cannot wake a worker that's parked in
    // `recv_cancelable`. Until that API is fixed upstream in
    // `hyperflux-fluxos/src/sync.rs`, we poll with a short `recv_timeout`
    // and check the drain token at the top of each loop iteration.
    // `recv_timeout` goes through `recv_ready.wait_timeout(...)` which
    // properly integrates with send notifications.
    let poll_timeout = core::time::Duration::from_millis(WORKER_POLL_MS);
    loop {
        if drain.is_cancelled() {
            serial_println!(
                "lc_microservice_pattern_b: worker {} exiting (drained)",
                worker_id
            );
            return;
        }

        let request = match receiver.recv_timeout(poll_timeout) {
            Ok(req) => req,
            Err(mpsc::RecvTimeoutError::Closed) => {
                serial_println!(
                    "lc_microservice_pattern_b: worker {} exiting (channel closed)",
                    worker_id
                );
                return;
            }
            Err(mpsc::RecvTimeoutError::Timeout) => continue,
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
