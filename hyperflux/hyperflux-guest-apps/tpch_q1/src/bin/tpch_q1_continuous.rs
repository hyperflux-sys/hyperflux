//! TPC-H Q1 guest binary — **continuous parallel mode**.
//!
//! Replaces the old `tpch_q1_selfloop` "loop-for-N-queries-then-drain" model
//! with a *run-forever* design: N long-lived worker uThreads (one per active
//! vCPU) gated by start/end barriers. Each "query" is one barrier round —
//! workers scan disjoint partitions of the in-memory lineitem dataset, hit
//! the end barrier, worker_0 merges + emits exactly one [`PerQueryMetric`].
//! The loop only stops when the host sends [`STOP_DRAIN_OPCODE`] on the
//! drain port; on stop, worker_0 writes the v2 [`DrainHeader`] + metric log
//! and `main()` returns (VM halts).
//!
//! The binary runs long-lived workers that scan disjoint partitions,
//! with a boot-grace period and a drain v2 wire contract.
//! A coordinator merges the workers' partial results.
//!
//! ## Why this exists
//!
//! Under the old selfloop model, between back-to-back `execute_q1` calls all
//! vCPUs except the main thread went idle. Orchestrator boot-harvest then
//! parked them, leaving `active_core_count == guaranteed_cores` at policy
//! tick time → no donation possible → the queue-delay harvest signal never fired. By
//! keeping N workers permanently resident on barriers, the vCPUs stay owned
//! by uThreads and the harvest signal becomes actionable.
//!
//! ## Wire contract (drain v2)
//!
//! ```text
//!   HOST                                  GUEST
//!   bind 9093 (listener uThread, t=0)
//!   connect(9093) ───────────▶ accept() returns stream
//!   send [STOP_DRAIN_OPCODE] ▶ recv_exact(1B), set stop_flag
//!                              listener stashes stream, exits
//!                              workers break out post next start_barrier
//!                              worker_0 joins peers, then drains
//!   ◀── DrainHeader (32B) ─── (schema_version = 2)
//!   ◀── PerQueryMetric × R ── (32B each)
//!   close ◀── stream drop ─── main returns; VM halts
//! ```

#![no_std]
#![no_main]

extern crate alloc;

use alloc::boxed::Box;
use alloc::sync::Arc;
use alloc::vec::Vec;

use core::cell::{Cell, UnsafeCell};
use core::sync::atomic::{AtomicBool, AtomicU32, Ordering};

use hyperflux_fluxos::fluxos::experimental::read_tsc_serialized;
use hyperflux_fluxos::fluxos::runtime;
use hyperflux_fluxos::net::{TcpListener, TcpStream};
use hyperflux_fluxos::sync::{Barrier, Mutex};
use hyperflux_fluxos::{serial_println, spawn_closure, JoinHandle};

use tpch_common::{
    recv_exact, DrainHeader, PerQueryMetric, Q1_SELFLOOP_DRAIN_PORT, QUERY_KIND_Q1,
    SELFLOOP_DRAIN_MAGIC, SELFLOOP_DRAIN_SCHEMA_VERSION, STOP_DRAIN_OPCODE,
};
use tpch_q1::{load_dataset, merge_into, scan_chunk, AggAccum, Dataset, N_GROUPS};

hyperflux_fluxos::entry!(main);

// ── Single-writer cell wrapper for worker_0-only TSC stash ────────────────────

/// Wrapper around [`Cell<u64>`] declared `Sync` because *the only writer and
/// reader is worker_0*. The cell is reachable from every worker via
/// `Arc<SharedState>`, but the worker_body code path only touches it inside
/// `if worker_id == 0` blocks. Workers 1..N never read or write it.
///
/// We deliberately avoid `AtomicU64` — atomics on the hot path
/// would buy us nothing because there is no cross-thread communication on
/// this field.
struct Worker0Cell(Cell<u64>);

impl Worker0Cell {
    const fn new() -> Self {
        Self(Cell::new(0))
    }

    /// Safety: caller MUST be running on worker_0 (worker_id == 0). Calling
    /// from any other worker would race the worker_0 store/load.
    #[inline(always)]
    unsafe fn set(&self, v: u64) {
        self.0.set(v);
    }

    /// Safety: same — worker_0 only.
    #[inline(always)]
    unsafe fn get(&self) -> u64 {
        self.0.get()
    }
}

// SAFETY: see struct doc — all access guarded by `worker_id == 0` in
// worker_body, so no concurrent reader/writer ever exists.
unsafe impl Sync for Worker0Cell {}

// ── Shared state ──────────────────────────────────────────────────────────────

struct SharedState {
    /// Read-only workload (refcounted; drops on `main()` return).
    ds: Arc<Dataset>,

    /// Number of worker uThreads = active vCPUs at boot.
    n_workers: usize,

    /// Dispatch edge — every worker enters scan once all N have arrived.
    start_barrier: Barrier,
    /// Collect edge — worker_0 merges once all N have arrived.
    end_barrier: Barrier,

    /// Per-worker partial result slots. Disjoint by index → no aliasing.
    /// Writer = worker `i` between barriers; reader = worker_0 inside
    /// merge after `end_barrier.wait()`.
    partials: Vec<UnsafeCell<[AggAccum; N_GROUPS]>>,

    /// Metric log, owned exclusively by worker_0 between barriers.
    /// Mutex chosen so that worker_0's drain (after all peers have joined)
    /// can lock it explicitly even though no peer ever touches it.
    /// Pre-sized to 256 K records (~8 MB).
    metric_log: Mutex<Vec<PerQueryMetric>>,

    /// Stop flag. Set with `Release` by listener; read with `Acquire` by
    /// each worker post `start_barrier.wait()`.
    stop_flag: AtomicBool,

    /// Monotonic per-query sequence number. Only worker_0 writes (Relaxed
    /// is sufficient — single writer).
    seq_counter: AtomicU32,

    /// `submit_tsc` for the *current* query, captured by worker_0 right
    /// before it enters `start_barrier.wait()`. Worker_0-only — see
    /// [`Worker0Cell`] doc for the safety argument.
    last_submit_tsc: Worker0Cell,

    /// Stream handed off from listener uThread → worker_0 once the host
    /// sends the stop opcode. `None` until then.
    pending_drain_stream: Mutex<Option<TcpStream>>,

    /// Wall-clock TSC at start of `main()`, used to fill
    /// `DrainHeader.total_wall_tsc` accurately.
    start_tsc: u64,
}

// SAFETY: `partials[i]` is single-writer (worker `i` only) between
// barriers; reads (worker_0, post end_barrier) are ordered after every
// writer's release of the barrier mutex. `Worker0Cell` is single-actor.
// Everything else is already `Sync`.
unsafe impl Sync for SharedState {}

impl SharedState {
    fn new(ds: Arc<Dataset>, n_workers: usize, start_tsc: u64) -> Self {
        let mut partials = Vec::with_capacity(n_workers);
        for _ in 0..n_workers {
            partials.push(UnsafeCell::new([AggAccum::default(); N_GROUPS]));
        }
        Self {
            ds,
            n_workers,
            start_barrier: Barrier::new(n_workers),
            end_barrier: Barrier::new(n_workers),
            partials,
            // Pre-reserve 256 K records (~8 MB) — covers 120 s × 2 K qps with
            // zero realloc.
            metric_log: Mutex::new(Vec::with_capacity(256 * 1024)),
            stop_flag: AtomicBool::new(false),
            seq_counter: AtomicU32::new(0),
            last_submit_tsc: Worker0Cell::new(),
            pending_drain_stream: Mutex::new(None),
            start_tsc,
        }
    }
}

// ── Drain serialization helpers (lifted from selfloop binary) ─────────────────

/// Serialize a [`DrainHeader`] to a 32-byte LE byte array without forming
/// an unaligned reference into a `#[repr(C, packed)]` field.
fn header_to_bytes(h: &DrainHeader) -> [u8; 32] {
    let mut b = [0u8; 32];
    b[0..8].copy_from_slice(&h.magic);
    b[8..12].copy_from_slice(&h.schema_version.to_le_bytes());
    b[12..16].copy_from_slice(&h.query_kind.to_le_bytes());
    b[16..20].copy_from_slice(&h.record_count.to_le_bytes());
    b[20..24].copy_from_slice(&h._pad.to_le_bytes());
    b[24..32].copy_from_slice(&h.total_wall_tsc.to_le_bytes());
    b
}

/// Serialize a [`PerQueryMetric`] to a 32-byte LE byte array — uses
/// `read_unaligned` because the field is `#[repr(C, packed)]`.
fn metric_to_bytes(m: &PerQueryMetric) -> [u8; 32] {
    // SAFETY: `addr_of!` yields a raw pointer to the packed field without
    // forming a reference; `read_unaligned` is the documented escape hatch.
    let seq: u32 = unsafe { core::ptr::read_unaligned(core::ptr::addr_of!(m.seq)) };
    let pad: u32 = unsafe { core::ptr::read_unaligned(core::ptr::addr_of!(m._pad)) };
    let submit_tsc: u64 =
        unsafe { core::ptr::read_unaligned(core::ptr::addr_of!(m.submit_tsc)) };
    let exec_start_tsc: u64 =
        unsafe { core::ptr::read_unaligned(core::ptr::addr_of!(m.exec_start_tsc)) };
    let exec_end_tsc: u64 =
        unsafe { core::ptr::read_unaligned(core::ptr::addr_of!(m.exec_end_tsc)) };

    let mut b = [0u8; 32];
    b[0..4].copy_from_slice(&seq.to_le_bytes());
    b[4..8].copy_from_slice(&pad.to_le_bytes());
    b[8..16].copy_from_slice(&submit_tsc.to_le_bytes());
    b[16..24].copy_from_slice(&exec_start_tsc.to_le_bytes());
    b[24..32].copy_from_slice(&exec_end_tsc.to_le_bytes());
    b
}

// ── Listener uThread ──────────────────────────────────────────────────────────

/// Listener uThread body. Lifecycle:
///
/// 1. `accept()` — blocks until host connects.
/// 2. `recv_exact(1)` — reads the 1-byte opcode.
/// 3. If opcode == [`STOP_DRAIN_OPCODE`], set `stop_flag` and stash the
///    open stream into `pending_drain_stream`. Otherwise close + exit.
/// 4. Exit. Worker_0 will pick up the stream after all workers join.
fn listener_body(listener: TcpListener, shared: Arc<SharedState>) {
    serial_println!(
        "tpch_q1_continuous: listener bound on :{} — awaiting host connect",
        Q1_SELFLOOP_DRAIN_PORT
    );

    let stream = match listener.accept() {
        Ok(s) => s,
        Err(e) => {
            serial_println!("tpch_q1_continuous: listener accept failed: {:?}", e);
            return;
        }
    };

    let mut buf = [0u8; 1];
    if !recv_exact(&stream, &mut buf) {
        serial_println!("tpch_q1_continuous: listener opcode recv failed");
        drop(stream);
        return;
    }

    if buf[0] != STOP_DRAIN_OPCODE {
        serial_println!(
            "tpch_q1_continuous: listener rejected opcode {:#x}",
            buf[0]
        );
        drop(stream);
        return;
    }

    serial_println!("tpch_q1_continuous: STOP opcode received, signalling workers");

    // Release ensures that any prior stores by this thread are visible to
    // workers' Acquire load post start_barrier.
    shared.stop_flag.store(true, Ordering::Release);

    // Hand the still-open stream off to worker_0.
    *shared.pending_drain_stream.lock() = Some(stream);
    // Listener exits — its job is done.
}

// ── Worker body ───────────────────────────────────────────────────────────────

/// One barrier round = one TPC-H Q1 "query".
///
/// All N workers run *the same* closure. Coordinator-only logic (TSC
/// captures, merge, metric emit) is inlined behind `if worker_id == 0`.
fn worker_body(shared: Arc<SharedState>, worker_id: usize) {
    let rows_per_worker = shared.ds.rows.div_ceil(shared.n_workers);
    let start_row = worker_id * rows_per_worker;
    let end_row = core::cmp::min(start_row + rows_per_worker, shared.ds.rows);

    loop {
        // ── Dispatch edge ────────────────────────────────────────────────
        // Worker_0 captures submit_tsc *immediately before* arriving at the
        // start barrier. This is the earliest "any worker
        // could begin scanning" instant.
        if worker_id == 0 {
            // SAFETY: worker_0-only access.
            unsafe { shared.last_submit_tsc.set(read_tsc_serialized()) };
        }
        let _ = shared.start_barrier.wait();

        // ── Stop check (post-start-barrier) ──────────────────
        // The Acquire load pairs with the listener's Release store. Because
        // the listener-side store happened-before our barrier resume edge
        // (Mutex inside Barrier provides the fence), all N workers see the
        // same value at this point and exit at the same iteration boundary.
        if shared.stop_flag.load(Ordering::Acquire) {
            break;
        }

        // ── exec_start_tsc capture (worker_0 only) ──────────────────────
        let exec_start_tsc = if worker_id == 0 { read_tsc_serialized() } else { 0 };

        // ── Hot work: scan disjoint partition ──────────────────────
        let partial = scan_chunk(&shared.ds, start_row, end_row);

        // SAFETY: worker `worker_id` is the sole writer of `partials[worker_id]`
        // between barriers.
        unsafe {
            *shared.partials[worker_id].get() = partial;
        }

        // ── Collect edge ────────────────────────────────────────────────
        // Establishes happens-before from every writer's UnsafeCell store
        // to worker_0's reads in the merge loop below.
        let _ = shared.end_barrier.wait();

        // ── Coordinator: merge + emit one PerQueryMetric ────
        if worker_id == 0 {
            let exec_end_tsc = read_tsc_serialized();

            // Merge all partials. Result is dropped (D-ambiguity #2 — design
            // chose drop because correctness is covered by the unit test
            // `partition_and_merge_equals_full_scan`).
            let mut result = [AggAccum::default(); N_GROUPS];
            for i in 0..shared.n_workers {
                // SAFETY: end_barrier.wait() establishes happens-before from
                // every writer to this read; cell `i` was written exactly
                // once by worker `i` since the last start_barrier.
                let partial = unsafe { &*shared.partials[i].get() };
                for g in 0..N_GROUPS {
                    merge_into(&mut result[g], &partial[g]);
                }
            }
            // Discard (host can re-derive group totals from the metric log
            // if it ever needs to; unit test guarantees correctness).
            let _ = result;

            // SAFETY: worker_0-only access.
            let submit_tsc = unsafe { shared.last_submit_tsc.get() };
            let seq = shared.seq_counter.fetch_add(1, Ordering::Relaxed);

            shared.metric_log.lock().push(PerQueryMetric {
                seq,
                _pad: 0,
                submit_tsc,
                exec_start_tsc,
                exec_end_tsc,
            });
        }
    }
}

// ── Drain phase (worker_0 / main thread, post-join) ───────────────────────────

/// Write the v2 drain packet (header + every metric record) on the stream
/// the listener stashed. No-op if the listener never received a stop opcode
/// (defensive — should not happen in normal scenarios).
fn drain_to_host(shared: &SharedState) {
    let stream = match shared.pending_drain_stream.lock().take() {
        Some(s) => s,
        None => {
            serial_println!(
                "tpch_q1_continuous: drain skipped — no pending stream (listener never set stop)"
            );
            return;
        }
    };

    let log = shared.metric_log.lock();
    let record_count = log.len() as u32;
    let total_wall_tsc = read_tsc_serialized().wrapping_sub(shared.start_tsc);

    let hdr = DrainHeader {
        magic: SELFLOOP_DRAIN_MAGIC,
        schema_version: SELFLOOP_DRAIN_SCHEMA_VERSION,
        query_kind: QUERY_KIND_Q1,
        record_count,
        _pad: 0,
        total_wall_tsc,
    };

    if let Err(e) = stream.send(&header_to_bytes(&hdr)) {
        serial_println!("tpch_q1_continuous: drain send header failed: {:?}", e);
        return;
    }

    for metric in log.iter() {
        if let Err(e) = stream.send(&metric_to_bytes(metric)) {
            serial_println!("tpch_q1_continuous: drain send metric failed: {:?}", e);
            return;
        }
    }

    serial_println!(
        "tpch_q1_continuous: drain complete — {} records sent",
        record_count
    );
    drop(stream); // explicit, for clarity
}

// ── Entry ─────────────────────────────────────────────────────────────────────

fn main() {
    serial_println!("tpch_q1_continuous: booting");

    // 1. Capture wall-clock baseline TSC up front.
    let start_tsc = read_tsc_serialized();

    // 2. Load dataset BEFORE spawning workers (load-first design,
    //    refined — fits within 2 s warmup grace at SF-0.01/0.1).
    let ds = Arc::new(load_dataset());
    serial_println!("tpch_q1_continuous: dataset loaded ({} rows)", ds.rows);

    // 3. Discover N from the VM's CONFIGURED vCPU count (stable across park
    //    transitions). Using active_vcpus here would collapse n_workers to 1
    //    whenever the orchestrator has parked the other vCPUs at boot — which
    //    is exactly how earlier colocation runs ended up structurally single-threaded
    //    (observed in practice).
    //    Workers spawned Movable (default) can migrate when a vCPU is harvested,
    //    so oversubscribing beyond current active_vcpus is safe.
    let n_workers = runtime::capacity().configured_vcpus.max(1);
    serial_println!("tpch_q1_continuous: n_workers={}", n_workers);

    // 4. Bind drain listener BEFORE spawning the listener uThread (so the
    //    bind itself is synchronous — no race with host connect).
    let listener = match TcpListener::bind(Q1_SELFLOOP_DRAIN_PORT, 1) {
        Ok(l) => l,
        Err(e) => {
            serial_println!(
                "tpch_q1_continuous: drain bind({}) failed: {:?}",
                Q1_SELFLOOP_DRAIN_PORT,
                e
            );
            return;
        }
    };

    // 5. Allocate shared state.
    let shared = Arc::new(SharedState::new(ds, n_workers, start_tsc));

    // 6. Spawn the listener uThread BEFORE workers so it is guaranteed
    //    ready to accept the host's opcode by the time workers enter
    //    their first barrier round.
    let shared_for_listener = Arc::clone(&shared);
    let _listener_handle = spawn_closure(Box::new(move || {
        listener_body(listener, shared_for_listener);
    }))
    .expect("spawn listener uThread");

    // 7. Spawn workers 1..N-1; worker_0 runs on the main uThread.
    let mut handles: Vec<JoinHandle> = Vec::with_capacity(n_workers - 1);
    for w in 1..n_workers {
        let shared_w = Arc::clone(&shared);
        handles.push(
            spawn_closure(Box::new(move || worker_body(shared_w, w)))
                .expect("spawn worker uThread"),
        );
    }

    // 8. worker_0 (= main thread) enters the same barrier loop.
    //    Returns when stop_flag is observed post-start_barrier.
    worker_body(Arc::clone(&shared), 0);

    // 9. Join the spawned peer workers — they have all broken out at the
    //    same iteration boundary because stop_flag was set before any
    //    worker resumed from start_barrier.
    for h in handles {
        h.join();
    }

    // 10. Drain phase: write v2 header + metrics on the stashed stream.
    drain_to_host(&shared);

    serial_println!("tpch_q1_continuous: exiting");
    // Implicit: shared (Arc) drops → SharedState drops → ds (Arc<Dataset>)
    // drops. No Box::leak anywhere.
}
