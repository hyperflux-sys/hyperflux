//! TPC-H Q1 guest binary — **continuous parallel mode**.
//!
//! Replaces the old `tpch_q1_selfloop` "loop-for-N-queries-then-drain" model
//! with a *run-forever* design: N long-lived movable worker uThreads partition
//! the in-memory lineitem dataset and scan independently. Each completed
//! partition scan emits one [`PerQueryMetric`]. The loop only stops when the
//! host sends [`STOP_DRAIN_OPCODE`] on the drain port; on stop, the listener
//! writes the v2 [`DrainHeader`] + metric log, then workers finish their local
//! exit path and `main()` returns (VM halts).
//!
//! The binary runs long-lived workers that scan disjoint partitions,
//! with a boot-grace period and a drain v2 wire contract.
//! The original barrier
//! round design was replaced after experiments showed that fixed-size barriers
//! are fragile under elastic vCPU activation and shutdown.
//!
//! ## Why this exists
//!
//! Under the old selfloop model, between back-to-back `execute_q1` calls all
//! vCPUs except the main thread went idle. Orchestrator boot-harvest then
//! parked them, leaving `active_core_count == guaranteed_cores` at policy
//! tick time → no donation possible → the queue-delay harvest signal never fired. By
//! keeping N workers permanently resident as movable runnable work, the vCPUs
//! stay owned by uThreads and the harvest signal becomes actionable.
//!
//! ## Wire contract (drain v2)
//!
//! ```text
//!   HOST                                  GUEST
//!   bind 9093 (listener uThread, t=0)
//!   connect(9093) ───────────▶ accept() returns stream
//!   send [STOP_DRAIN_OPCODE] ▶ recv_exact(1B), set stop_flag
//!                              listener snapshots and drains metrics
//!                              workers break out after at least one
//!                              completed metric exists
//!   ◀── DrainHeader (32B) ─── (schema_version = 2)
//!   ◀── PerQueryMetric × R ── (32B each)
//!   send [DRAIN_ACK_OPCODE] ▶ listener exits
//!   close ◀── stream drop ─── main returns; VM halts
//! ```

#![no_std]
#![no_main]

extern crate alloc;

use alloc::boxed::Box;
use alloc::sync::Arc;
use alloc::vec::Vec;

use core::sync::atomic::{AtomicBool, AtomicU32, Ordering};

use hyperflux_fluxos::fluxos::experimental::read_tsc_serialized;
use hyperflux_fluxos::fluxos::runtime;
use hyperflux_fluxos::net::{TcpListener, TcpStream};
use hyperflux_fluxos::sync::Mutex;
use hyperflux_fluxos::{JoinHandle, serial_println, spawn_closure};

use tpch_common::{
    DRAIN_ACK_OPCODE, DrainHeader, PerQueryMetric, Q1_SELFLOOP_DRAIN_PORT, QUERY_KIND_Q1,
    SELFLOOP_DRAIN_MAGIC, SELFLOOP_DRAIN_SCHEMA_VERSION, STOP_DRAIN_OPCODE, recv_exact,
};
use tpch_q1::{Dataset, load_dataset, scan_chunk};

hyperflux_fluxos::entry!(main);

const DRAIN_SEND_CHUNK_BYTES: usize = 16 * 1024;
const MAX_DRAIN_RECORDS: usize = 64 * 1024;

struct MetricLog {
    records: Vec<PerQueryMetric>,
    sample_stride: u32,
}

impl MetricLog {
    fn new() -> Self {
        Self {
            records: Vec::with_capacity(MAX_DRAIN_RECORDS),
            sample_stride: 1,
        }
    }

    fn push(&mut self, metric: PerQueryMetric) {
        let seq = unsafe { core::ptr::read_unaligned(core::ptr::addr_of!(metric.seq)) };
        let stride = self.sample_stride.max(1);
        if seq % stride == 0 {
            self.records.push(metric);
        }

        if self.records.len() >= MAX_DRAIN_RECORDS {
            let next_stride = self.sample_stride.saturating_mul(2).max(2);
            self.records.retain(|record| {
                let record_seq =
                    unsafe { core::ptr::read_unaligned(core::ptr::addr_of!(record.seq)) };
                record_seq % next_stride == 0
            });
            self.sample_stride = next_stride;
        }
    }
}

// ── Shared state ──────────────────────────────────────────────────────────────

struct SharedState {
    /// Read-only workload (refcounted; drops on `main()` return).
    ds: Arc<Dataset>,

    /// Number of worker uThreads = configured vCPUs at boot.
    n_workers: usize,

    /// Bounded metric sample shared by all independent workers.
    metric_log: Mutex<MetricLog>,

    /// Stop flag. Set with `Release` by listener; read with `Acquire` by each
    /// worker at partition boundaries.
    stop_flag: AtomicBool,

    /// Monotonic per-partition sequence number.
    seq_counter: AtomicU32,

    /// Set after any uThread successfully writes the drain packet.
    drain_sent: AtomicBool,

    /// Wall-clock TSC at start of `main()`, used to fill
    /// `DrainHeader.total_wall_tsc` accurately.
    start_tsc: u64,
}

impl SharedState {
    fn new(ds: Arc<Dataset>, n_workers: usize, start_tsc: u64) -> Self {
        Self {
            ds,
            n_workers,
            metric_log: Mutex::new(MetricLog::new()),
            stop_flag: AtomicBool::new(false),
            seq_counter: AtomicU32::new(0),
            drain_sent: AtomicBool::new(false),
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
    let submit_tsc: u64 = unsafe { core::ptr::read_unaligned(core::ptr::addr_of!(m.submit_tsc)) };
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

fn send_drain_bytes(stream: &TcpStream, bytes: &[u8], origin: &str, label: &str) -> bool {
    match stream.send(bytes) {
        Ok(written) if written == bytes.len() => true,
        Ok(written) => {
            serial_println!(
                "tpch_q1_continuous: drain {} short write from {}: {}/{}",
                label,
                origin,
                written,
                bytes.len()
            );
            false
        }
        Err(e) => {
            serial_println!(
                "tpch_q1_continuous: drain {} failed from {}: {:?}",
                label,
                origin,
                e
            );
            false
        }
    }
}

fn send_drain_metrics(log: &[PerQueryMetric], stream: &TcpStream, origin: &str) -> bool {
    let mut chunk = Vec::with_capacity(DRAIN_SEND_CHUNK_BYTES);
    for metric in log.iter() {
        let bytes = metric_to_bytes(metric);
        if chunk.len() + bytes.len() > DRAIN_SEND_CHUNK_BYTES {
            if !send_drain_bytes(stream, &chunk, origin, "metric chunk") {
                return false;
            }
            chunk.clear();
        }
        chunk.extend_from_slice(&bytes);
    }

    chunk.is_empty() || send_drain_bytes(stream, &chunk, origin, "metric chunk")
}

fn send_drain_packet(shared: &SharedState, stream: &TcpStream, origin: &str) -> bool {
    let log = shared.metric_log.lock();
    let record_count = log.records.len() as u32;
    let total_wall_tsc = read_tsc_serialized().wrapping_sub(shared.start_tsc);

    let hdr = DrainHeader {
        magic: SELFLOOP_DRAIN_MAGIC,
        schema_version: SELFLOOP_DRAIN_SCHEMA_VERSION,
        query_kind: QUERY_KIND_Q1,
        record_count,
        _pad: 0,
        total_wall_tsc,
    };

    if !send_drain_bytes(stream, &header_to_bytes(&hdr), origin, "header") {
        return false;
    }

    if !send_drain_metrics(&log.records, stream, origin) {
        return false;
    }

    let mut ack = [0u8; 1];
    if !recv_exact(stream, &mut ack) {
        serial_println!(
            "tpch_q1_continuous: drain ack recv failed from {} after {} records",
            origin,
            record_count
        );
        return false;
    }
    if ack[0] != DRAIN_ACK_OPCODE {
        serial_println!(
            "tpch_q1_continuous: drain ack rejected from {}: {:#x}",
            origin,
            ack[0]
        );
        return false;
    }

    shared.drain_sent.store(true, Ordering::Release);
    serial_println!(
        "tpch_q1_continuous: drain complete from {} — {} records sent",
        origin,
        record_count
    );
    true
}

// ── Listener uThread ──────────────────────────────────────────────────────────

/// Listener uThread body. Lifecycle:
///
/// 1. `accept()` — blocks until host connects.
/// 2. `recv_exact(1)` — reads the 1-byte opcode.
/// 3. If opcode == [`STOP_DRAIN_OPCODE`], set `stop_flag` and write the drain
///    snapshot immediately. Otherwise close + exit.
/// 4. Exit. Workers observe the stop flag and finish their local exit paths.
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
        serial_println!("tpch_q1_continuous: listener rejected opcode {:#x}", buf[0]);
        drop(stream);
        return;
    }

    serial_println!("tpch_q1_continuous: STOP opcode received, signalling workers");

    // Release ensures that any prior stores by this thread are visible to
    // workers' Acquire load at the next partition boundary.
    shared.stop_flag.store(true, Ordering::Release);

    send_drain_packet(&shared, &stream, "listener");
    drop(stream);
    // Listener exits — its job is done.
}

// ── Worker body ───────────────────────────────────────────────────────────────

/// Independent long-lived worker loop.
///
/// Each worker owns a stable partition of the dataset and emits one metric
/// record per completed partition scan. There is deliberately no global
/// barrier: under elastic vCPU activation, the host can add cores and the
/// FluxOS scheduler can steal these movable workers without requiring all
/// workers to rendezvous on a fixed-size round.
fn worker_body(shared: Arc<SharedState>, worker_id: usize) {
    let rows_per_worker = shared.ds.rows.div_ceil(shared.n_workers);
    let start_row = worker_id * rows_per_worker;
    let end_row = core::cmp::min(start_row + rows_per_worker, shared.ds.rows);

    loop {
        if shared.stop_flag.load(Ordering::Acquire)
            && shared.seq_counter.load(Ordering::Acquire) > 0
        {
            break;
        }

        let submit_tsc = read_tsc_serialized();
        let exec_start_tsc = read_tsc_serialized();
        let partial = scan_chunk(&shared.ds, start_row, end_row);
        let exec_end_tsc = read_tsc_serialized();
        let _ = partial;

        let seq = shared.seq_counter.fetch_add(1, Ordering::Relaxed);
        shared.metric_log.lock().push(PerQueryMetric {
            seq,
            _pad: worker_id as u32,
            submit_tsc,
            exec_start_tsc,
            exec_end_tsc,
        });

        hyperflux_fluxos::yield_now();
    }
}

// ── Drain phase (worker_0 / main thread, post-join) ───────────────────────────

/// Defensive completion check for the listener-owned drain path.
fn drain_to_host(shared: &SharedState) {
    if shared.drain_sent.load(Ordering::Acquire) {
        serial_println!("tpch_q1_continuous: drain already completed");
        return;
    }

    serial_println!("tpch_q1_continuous: drain skipped — listener never completed drain");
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
    //    ready to accept the host's opcode while the workers scan.
    let shared_for_listener = Arc::clone(&shared);
    let listener_handle = spawn_closure(Box::new(move || {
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

    // 8. worker_0 (= main thread) enters the same independent loop.
    //    Returns when stop_flag is observed at a partition boundary.
    worker_body(Arc::clone(&shared), 0);

    // 9. Join the spawned peer workers after they finish their current
    //    partition and observe stop_flag.
    for h in handles {
        h.join();
    }

    // 10. The listener owns the host stream; wait for it to finish before
    // returning from main, otherwise VM shutdown can truncate the drain packet.
    listener_handle.join();

    // 11. Drain phase: listener should already have written v2 header + metrics.
    drain_to_host(&shared);

    serial_println!("tpch_q1_continuous: exiting");
    // Implicit: shared (Arc) drops → SharedState drops → ds (Arc<Dataset>)
    // drops. No Box::leak anywhere.
}
