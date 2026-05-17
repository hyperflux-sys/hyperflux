//! TPC-H Q1 guest binary - continuous full-query mode.
//!
//! This binary intentionally coexists with `tpch_q1_continuous`. The current
//! binary emits one metric per worker partition scan; this binary preserves
//! full Q1 query semantics: every query round is split across movable worker
//! uThreads, every worker scans its fixed partition, worker 0 merges all
//! partial aggregates, and only then emits one [`PerQueryMetric`].
//!
//! The shape is also a scheduler regression surface. Workers are movable and
//! the worker count comes from configured vCPUs, so booting with fewer active
//! vCPUs relies on FluxOS wake/steal behavior to make barrier participants
//! progress.

#![no_std]
#![no_main]

extern crate alloc;

use alloc::boxed::Box;
use alloc::sync::Arc;
use alloc::vec::Vec;

use core::sync::atomic::{AtomicBool, AtomicU32, AtomicU64, Ordering};

use hyperflux_fluxos::fluxos::experimental::read_tsc_serialized;
use hyperflux_fluxos::fluxos::runtime;
use hyperflux_fluxos::net::{TcpListener, TcpStream};
use hyperflux_fluxos::sync::{Barrier, Mutex};
use hyperflux_fluxos::{JoinHandle, serial_println, spawn_closure, yield_now};

use tpch_common::{
    DRAIN_ACK_OPCODE, DrainHeader, PerQueryMetric, Q1_SELFLOOP_DRAIN_PORT, QUERY_KIND_Q1,
    SELFLOOP_DRAIN_MAGIC, SELFLOOP_DRAIN_SCHEMA_VERSION, STOP_DRAIN_OPCODE, recv_exact,
};
use tpch_q1::{AggAccum, Dataset, N_GROUPS, load_dataset, merge_into, scan_chunk};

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

    fn is_empty(&self) -> bool {
        self.records.is_empty()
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

struct SharedState {
    ds: Arc<Dataset>,
    n_workers: usize,
    start_barrier: Barrier,
    end_barrier: Barrier,
    partials: Mutex<Vec<[AggAccum; N_GROUPS]>>,
    metric_log: Mutex<MetricLog>,
    stop_flag: AtomicBool,
    round_stop: AtomicBool,
    seq_counter: AtomicU32,
    current_submit_tsc: AtomicU64,
    current_exec_start_tsc: AtomicU64,
    drain_sent: AtomicBool,
    start_tsc: u64,
}

impl SharedState {
    fn new(ds: Arc<Dataset>, n_workers: usize, start_tsc: u64) -> Self {
        let partials = (0..n_workers)
            .map(|_| [AggAccum::default(); N_GROUPS])
            .collect();
        Self {
            ds,
            n_workers,
            start_barrier: Barrier::new(n_workers),
            end_barrier: Barrier::new(n_workers),
            partials: Mutex::new(partials),
            metric_log: Mutex::new(MetricLog::new()),
            stop_flag: AtomicBool::new(false),
            round_stop: AtomicBool::new(false),
            seq_counter: AtomicU32::new(0),
            current_submit_tsc: AtomicU64::new(0),
            current_exec_start_tsc: AtomicU64::new(0),
            drain_sent: AtomicBool::new(false),
            start_tsc,
        }
    }
}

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

fn metric_to_bytes(m: &PerQueryMetric) -> [u8; 32] {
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
                "tpch_q1_continuous_query: drain {} short write from {}: {}/{}",
                label,
                origin,
                written,
                bytes.len()
            );
            false
        }
        Err(e) => {
            serial_println!(
                "tpch_q1_continuous_query: drain {} failed from {}: {:?}",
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
            "tpch_q1_continuous_query: drain ack recv failed from {} after {} records",
            origin,
            record_count
        );
        return false;
    }
    if ack[0] != DRAIN_ACK_OPCODE {
        serial_println!(
            "tpch_q1_continuous_query: drain ack rejected from {}: {:#x}",
            origin,
            ack[0]
        );
        return false;
    }

    shared.drain_sent.store(true, Ordering::Release);
    serial_println!(
        "tpch_q1_continuous_query: drain complete from {} - {} records sent",
        origin,
        record_count
    );
    true
}

fn stop_listener_body(listener: TcpListener, shared: Arc<SharedState>) {
    loop {
        let stream = match listener.accept() {
            Ok(s) => s,
            Err(e) => {
                serial_println!("tpch_q1_continuous_query: listener accept failed: {:?}", e);
                continue;
            }
        };

        let mut buf = [0u8; 1];
        if !recv_exact(&stream, &mut buf) {
            serial_println!("tpch_q1_continuous_query: listener opcode recv failed");
            drop(stream);
            continue;
        }

        if buf[0] != STOP_DRAIN_OPCODE {
            serial_println!(
                "tpch_q1_continuous_query: listener rejected opcode {:#x}",
                buf[0]
            );
            drop(stream);
            continue;
        }

        serial_println!("tpch_q1_continuous_query: STOP opcode received");
        shared.stop_flag.store(true, Ordering::Release);
        send_drain_packet(&shared, &stream, "listener");
        drop(stream);
        return;
    }
}

fn worker_body(shared: Arc<SharedState>, worker_id: usize) {
    let rows_per_worker = shared.ds.rows.div_ceil(shared.n_workers);
    let start_row = worker_id * rows_per_worker;
    let end_row = core::cmp::min(start_row + rows_per_worker, shared.ds.rows);

    loop {
        if worker_id == 0 {
            let should_stop =
                shared.stop_flag.load(Ordering::Acquire) && !shared.metric_log.lock().is_empty();
            shared.round_stop.store(should_stop, Ordering::Release);
            if !should_stop {
                let submit_tsc = read_tsc_serialized();
                shared
                    .current_submit_tsc
                    .store(submit_tsc, Ordering::Release);
                shared
                    .current_exec_start_tsc
                    .store(submit_tsc, Ordering::Release);
            }
        }

        shared.start_barrier.wait();
        if shared.round_stop.load(Ordering::Acquire) {
            break;
        }

        let partial = scan_chunk(&shared.ds, start_row, end_row);
        shared.partials.lock()[worker_id] = partial;

        shared.end_barrier.wait();

        if worker_id == 0 {
            let mut merged = [AggAccum::default(); N_GROUPS];
            {
                let partials = shared.partials.lock();
                for partial in partials.iter() {
                    for g in 0..N_GROUPS {
                        merge_into(&mut merged[g], &partial[g]);
                    }
                }
            }
            let exec_end_tsc = read_tsc_serialized();
            let _ = merged;

            let seq = shared.seq_counter.fetch_add(1, Ordering::Relaxed);
            shared.metric_log.lock().push(PerQueryMetric {
                seq,
                _pad: 0,
                submit_tsc: shared.current_submit_tsc.load(Ordering::Acquire),
                exec_start_tsc: shared.current_exec_start_tsc.load(Ordering::Acquire),
                exec_end_tsc,
            });
        }

        yield_now();
    }
}

fn drain_to_host(shared: &SharedState) {
    if shared.drain_sent.load(Ordering::Acquire) {
        serial_println!("tpch_q1_continuous_query: drain already completed");
        return;
    }

    serial_println!("tpch_q1_continuous_query: drain skipped - listener never completed drain");
}

fn main() {
    serial_println!("tpch_q1_continuous_query: booting");

    let start_tsc = read_tsc_serialized();
    let ds = Arc::new(load_dataset());
    serial_println!(
        "tpch_q1_continuous_query: dataset loaded ({} rows)",
        ds.rows
    );

    let n_workers = runtime::capacity().configured_vcpus.max(1);
    serial_println!("tpch_q1_continuous_query: n_workers={}", n_workers);

    let listener = match TcpListener::bind(Q1_SELFLOOP_DRAIN_PORT, 1) {
        Ok(l) => l,
        Err(e) => {
            serial_println!(
                "tpch_q1_continuous_query: drain bind({}) failed: {:?}",
                Q1_SELFLOOP_DRAIN_PORT,
                e
            );
            return;
        }
    };

    let shared = Arc::new(SharedState::new(ds, n_workers, start_tsc));
    serial_println!(
        "tpch_q1_continuous_query: listener bound on :{}",
        Q1_SELFLOOP_DRAIN_PORT
    );

    let listener_shared = Arc::clone(&shared);
    let listener_handle = spawn_closure(Box::new(move || {
        stop_listener_body(listener, listener_shared)
    }))
    .expect("spawn stop listener uThread");

    let mut handles: Vec<JoinHandle> = Vec::with_capacity(n_workers - 1);
    for w in 1..n_workers {
        let shared_w = Arc::clone(&shared);
        handles.push(
            spawn_closure(Box::new(move || worker_body(shared_w, w)))
                .expect("spawn worker uThread"),
        );
    }

    worker_body(Arc::clone(&shared), 0);

    for h in handles {
        h.join();
    }
    listener_handle.join();

    drain_to_host(&shared);
    serial_println!("tpch_q1_continuous_query: exiting");
}
