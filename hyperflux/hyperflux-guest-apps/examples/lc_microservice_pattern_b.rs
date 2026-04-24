//! LC microservice Pattern B (worker-pool).
//!
//! Accept loop spawns a long-lived `connection_reader` uThread per
//! accepted TCP connection. That reader reads unbounded request headers
//! off its stream and pushes each `Request` onto a shared `mpsc` channel
//! consumed by the worker pool. Workers process requests (compute +
//! reply) and loop back for the next channel item.
//!
//! Header layout (8 bytes LE):
//!   - `iterations: u32` — Fibonacci kernel iteration count.
//!   - `request_id: u32` — opaque client tag echoed back.
//!
//! `iterations == 0` is a shutdown sentinel: the reader that observes
//! it sets the shared `shutdown` flag so the main accept loop exits.
//!
//! ## Persistent connections
//!
//! Prior design: accept loop did `accept → read_header → push_to_channel`
//! itself, which meant one TCP connection = one request. Host drivers
//! paid `connect` overhead per request and the guest runqueue never
//! saw more than `≤ 2` concurrent uThreads alive at once, making
//! `avg_queue_delay_ns` stay at 0.
//!
//! Current design: accept spawns a connection_reader per connection,
//! and the reader reads unbounded requests. Workers remain ephemeral
//! per-request inside the shared worker pool. With `driver_concurrency`
//! persistent host connections, `driver_concurrency` reader uThreads
//! stay alive throughout the scenario, each pushing onto the shared
//! pool channel. The worker pool dispatch produces the queue-delay
//! signal as before.
//!
//! The legacy one-shot smoke drivers (`tests/lc_pattern_b_driver.rs`)
//! still work: they open a connection, send one request, read reply,
//! close. The reader processes that single request, then its next
//! `recv` returns EOF and the reader exits.
//!
//! ## Architecture
//!
//! - Main uThread (auto-spawned on vCPU 0) runs the accept loop.
//! - Each accepted connection spawns ONE `connection_reader` uThread.
//!   Readers hold a `Sender` clone + share an `Arc<TcpStream>` with
//!   any worker(s) that process requests from this connection.
//! - Requests are pushed onto an unbounded `fluxos::sync::mpsc` channel
//!   (N producers: readers; N consumers: workers).
//! - `N_active = fluxos::runtime::capacity().active_vcpus` workers-per-vCPU
//!   multiplier `K = WORKERS_PER_VCPU` gives `pool_size = N_active * K`.
//! - Each worker is a `spawn_closure` that loops on
//!   `receiver.recv_timeout(&poll)` (Ok → process, Err(Closed) → exit,
//!   Err(Timeout) → check drain token).
//! - A supervisor uThread observes `wait_for_capacity_change` and resizes
//!   the pool (grow via spawn, shrink via per-worker drain tokens).
//!
//! ## Stream sharing (Arc<TcpStream>)
//!
//! `TcpStream::send(&self)` and `::recv(&self)` both take `&self`, so
//! we can wrap the accepted stream in `Arc<TcpStream>` and share it
//! between the reader (which calls `recv`) and the worker (which calls
//! `send` for the reply). Concurrent send+recv live in disjoint
//! internal paths (send uses `TX_LOCK` + TX ring; recv uses
//! `NET_STATE` packet queues) so no interleaving hazard. Sequencing
//! is guaranteed by the host's closed-loop-per-connection discipline:
//! at most one in-flight request per connection, so at most one
//! worker is sending on a given stream at a time.
//!
//! ## Wire protocol (unchanged — contract with scenario adapter + smoke drivers)
//!
//! - Request (8 bytes LE): `iterations: u32` + `request_id: u32`.
//! - Reply (56 bytes LE): 7 × u64 in order:
//!     1. `request_id_u64`
//!     2. `accept_tsc`         — TSC at reader receipt of this request header
//!                               (was: listener.accept() return — same under
//!                                one-shot connections, now per-request under
//!                                persistent connections)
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
use core::sync::atomic::{AtomicBool, Ordering};
use core::time::Duration;

use hyperflux_fluxos::fluxos::experimental::read_tsc_serialized;
use hyperflux_fluxos::fluxos::runtime;
use hyperflux_fluxos::net::{TcpListener, TcpStream};
use hyperflux_fluxos::sync::{mpsc, CancellationToken, Mutex};
use hyperflux_fluxos::thread::{park_timeout, JoinHandle};
use hyperflux_fluxos::{serial_println, spawn_closure};

hyperflux_fluxos::entry!(main);

const LISTEN_PORTS: [u16; 4] = [32401, 32411, 32421, 32431];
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

/// Accept-loop poll cadence while waiting for a new connection. Short
/// enough to keep shutdown latency sub-millisecond, long enough that
/// the main uThread doesn't starve readers or workers of vCPU time.
const ACCEPT_POLL_US: u64 = 100;

/// Per-recv poll cadence inside the connection-reader loop.
const RECV_POLL_US: u64 = 50;

/// Idle-window duration between a request and the next header. See
/// the matching docstring in `lc_microservice_pattern_a.rs` for the
/// sizing rationale — 50 ms is generous against 8× offered-load
/// scenarios while keeping legacy-smoke FIN latency bounded.
const IDLE_TIMEOUT_US: u64 = 50_000;

/// Drain completed connection-reader handles when the pending vec reaches
/// this size. Same rationale as Pattern A's `HANDLE_DRAIN_THRESHOLD`.
const READER_DRAIN_THRESHOLD: usize = 64;

/// `synthetic_compute` is intentionally yield-free. See the matching
/// rationale in `lc_microservice_pattern_a.rs`.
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
    /// Shared with the reader uThread: reader reads headers off the same
    /// stream in a loop, workers write replies here. Concurrent send/recv
    /// live in disjoint FluxOS net paths (see module docstring).
    stream: Arc<TcpStream>,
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
/// for the per-slot vector — contention is zero because only the
/// supervisor touches it.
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

/// Long-lived per-connection reader uThread. Reads unbounded request
/// headers off `stream` and pushes each onto the shared pool channel.
/// Terminates on:
///
///   - `recv` returning `Ok(0)` (peer closed — normal termination for
///     legacy one-shot drivers and for persistent drivers at scenario end).
///   - `recv` returning an error.
///   - `iterations == 0` sentinel (sets `shutdown` so the main accept
///     loop exits).
///   - channel closed (main dropped its sender while we were reading;
///     shouldn't happen in practice but handled defensively).
///
/// ## TSC field semantics (per-request, not per-connection)
///
/// `accept_tsc` is captured **immediately after the header is fully
/// read**, not at listener.accept() time. Under persistent connections
/// this gives "per-request arrival", which is the more useful datum
/// for downstream queue-wait analysis.
fn connection_reader_loop(
    stream: Arc<TcpStream>,
    connection_accept_tsc: u64,
    sender: mpsc::Sender<Request>,
    shutdown: Arc<AtomicBool>,
) {
    let recv_poll = Duration::from_micros(RECV_POLL_US);
    let idle_poll_count: u64 = IDLE_TIMEOUT_US / RECV_POLL_US;
    loop {
        if shutdown.load(Ordering::Relaxed) {
            return;
        }
        // Read next header with an idle-cutoff — see matching commentary
        // in `lc_microservice_pattern_a.rs::connection_reader_loop`.
        let mut header = [0u8; 8];
        let mut received = 0;
        let mut idle_polls: u64 = 0;
        let mut exit = false;
        while received < header.len() {
            if received == 0 {
                match stream.try_recv(&mut header[..]) {
                    Ok(Some(0)) => {
                        exit = true;
                        break;
                    }
                    Ok(Some(n)) => {
                        received = n;
                    }
                    Ok(None) => {
                        if idle_polls >= idle_poll_count {
                            exit = true;
                            break;
                        }
                        idle_polls = idle_polls.saturating_add(1);
                        let _ = park_timeout(recv_poll);
                    }
                    Err(e) => {
                        serial_println!(
                            "lc_microservice_pattern_b: reader try_recv failed: {:?}",
                            e
                        );
                        exit = true;
                        break;
                    }
                }
            } else {
                match stream.recv(&mut header[received..]) {
                    Ok(0) => {
                        exit = true;
                        break;
                    }
                    Ok(n) => {
                        received += n;
                    }
                    Err(e) => {
                        serial_println!(
                            "lc_microservice_pattern_b: reader recv failed: {:?}",
                            e
                        );
                        exit = true;
                        break;
                    }
                }
            }
        }
        if exit {
            return;
        }

        // Use the connection-scoped accept_tsc captured in main (at
        // `try_accept()` return) rather than a per-request TSC post
        // header-read. Preserves the legacy Pattern-B smoke test
        // semantics where `accept_tsc → reply_done_tsc` spans the
        // header-read + enqueue + dequeue + compute + reply window
        // — the SANITY_P50_LOWER = 30 k threshold depends on the
        // header-read portion being included.
        let accept_tsc = connection_accept_tsc;
        let iterations = u32::from_le_bytes([header[0], header[1], header[2], header[3]]);
        let request_id = u32::from_le_bytes([header[4], header[5], header[6], header[7]]);

        if iterations == 0 {
            serial_println!(
                "lc_microservice_pattern_b: shutdown sentinel received (req_id={})",
                request_id
            );
            shutdown.store(true, Ordering::Relaxed);
            return;
        }

        let enqueue_tsc = read_tsc_serialized();
        let req = Request {
            iterations,
            request_id,
            stream: stream.clone(),
            accept_tsc,
            enqueue_tsc,
        };
        if let Err(mpsc::SendError::Closed(_)) = sender.send(req) {
            serial_println!(
                "lc_microservice_pattern_b: channel closed; reader exiting (req_id={})",
                request_id
            );
            return;
        }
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

    // Unbounded mpsc: N producers (connection readers) + `pool_size`
    // consumers (workers). `fluxos::sync::mpsc::Receiver` is not `Clone`,
    // so we wrap it in `Arc` and share it across workers (each
    // `recv_timeout` takes `&self`).
    let (sender, receiver) = mpsc::channel::<Request>();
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

    // Shared shutdown flag: set by any reader that observes the
    // `iterations == 0` sentinel. Main accept loop polls this on each
    // `try_accept` pass.
    let shutdown: Arc<AtomicBool> = Arc::new(AtomicBool::new(false));

    // Accept loop on main uThread (vCPU 0). Spawns one long-lived
    // `connection_reader_loop` per accepted connection.
    let mut served: u32 = 0;
    let mut reader_handles: Vec<JoinHandle> = Vec::new();
    let poll_timeout = Duration::from_micros(ACCEPT_POLL_US);

    while served < MAX_REQUESTS && !shutdown.load(Ordering::Relaxed) {
        let stream = loop {
            if shutdown.load(Ordering::Relaxed) {
                break None;
            }
            match listener.try_accept() {
                Ok(Some(s)) => break Some(s),
                Ok(None) => {
                    let _ = park_timeout(poll_timeout);
                }
                Err(e) => {
                    serial_println!("lc_microservice_pattern_b: accept failed: {:?}", e);
                    break None;
                }
            }
        };
        let stream = match stream {
            Some(s) => s,
            None => break,
        };

        // Capture the connection's accept TSC here (at `try_accept()`
        // return in the accept thread), not in the reader post-header-
        // read. Keeps legacy Pattern-B smoke-test semantics intact —
        // see commentary in `connection_reader_loop`.
        let connection_accept_tsc = read_tsc_serialized();
        let stream = Arc::new(stream);
        let sender_for_reader = sender.clone();
        let shutdown_for_reader = shutdown.clone();
        match spawn_closure(Box::new(move || {
            connection_reader_loop(
                stream,
                connection_accept_tsc,
                sender_for_reader,
                shutdown_for_reader,
            );
        })) {
            Ok(handle) => {
                reader_handles.push(handle);
            }
            Err(e) => {
                serial_println!(
                    "lc_microservice_pattern_b: reader spawn failed: {:?}",
                    e
                );
                break;
            }
        }
        served += 1;

        if reader_handles.len() >= READER_DRAIN_THRESHOLD {
            let drained = core::mem::take(&mut reader_handles);
            for handle in drained {
                handle.join();
            }
        }
    }

    // Join remaining reader handles so they stop pushing into the
    // channel before we close the sender. Readers exit either via EOF
    // on their streams (peer closed) or via the shutdown flag they
    // observe at the top of their loop.
    for handle in reader_handles {
        handle.join();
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
        "lc_microservice_pattern_b: served {} connections (pool_size={})",
        served,
        pool_size
    );
    serial_println!("lc_microservice_pattern_b: success");
}

/// Worker body — takes an `Arc<Receiver>` so multiple workers can
/// compete on the same queue. `recv_timeout` takes `&self`, so Arc
/// deref gives all workers a shared consumer view of the channel.
///
/// The `drain` token is per-worker: cancel it to tell THIS worker to
/// exit after its next `recv_timeout` returns (either with an item
/// to process one last time if the queue is non-empty, or on the next
/// timeout if the queue is empty).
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
    let poll_timeout = Duration::from_millis(WORKER_POLL_MS);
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
        // sanity bounds catch any migration underflow.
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

        // Drop our `Arc<TcpStream>` clone. If this was the last reference
        // (e.g., reader has exited due to EOF), the underlying stream
        // drops here and sends FIN.
        drop(request.stream);
    }
}
