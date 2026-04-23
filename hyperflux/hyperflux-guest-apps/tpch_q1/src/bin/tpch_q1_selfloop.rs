//! TPC-H Q1 guest binary — guest self-loop Mode B.
//!
//! Loads the lineitem dataset once, then runs `execute_q1` in a tight loop for
//! up to `queries` iterations OR `duration_ms` milliseconds (whichever fires
//! first). After the loop completes, binds a single-shot TCP listener on port
//! 9093, accepts exactly one connection from the host driver, writes the binary
//! drain packet, closes the stream, and returns from main (VM shuts down).
//!
//! ## Configuration
//!
//! Read from `/run.cfg` in `attached_dirs["config"]`.  Parsed by
//! `tpch_common::parse_run_cfg`.
//!
//!   queries=<u32>      max query count   (default: 1000)
//!   duration_ms=<u64>  max run time (ms)  (default: 30000)
//!
//! ## Drain packet wire format
//!
//! `DrainHeader` (32 bytes) followed by `record_count × PerQueryMetric` (32 B each).
//! See `tpch_common` doc for field-level layout.

#![no_std]
#![no_main]

extern crate alloc;

use alloc::sync::Arc;
use alloc::vec::Vec;

use hyperflux_fluxos::fluxos::experimental::read_tsc_serialized;
use hyperflux_fluxos::net::TcpListener;
use hyperflux_fluxos::{open_attached_dir, serial_println, AttachedDirExt};

use tpch_common::{
    parse_run_cfg, DrainHeader, PerQueryMetric, Q1_SELFLOOP_DRAIN_PORT, QUERY_KIND_Q1,
    SELFLOOP_DRAIN_MAGIC, SELFLOOP_DRAIN_SCHEMA_VERSION,
};
use tpch_q1::{execute_q1, load_dataset};

hyperflux_fluxos::entry!(main);

// ── TSC → duration conversion ─────────────────────────────────────────────────

/// Assumed TSC frequency in Hz.  Soft cap — ±20 % error is acceptable for a
/// duration deadline (the query count is the primary exit condition for short runs).
const TSC_HZ: u64 = 2_500_000_000;

#[inline(always)]
fn ms_to_tsc(ms: u64) -> u64 {
    // Saturating to avoid wrapping on astronomically large durations.
    ms.saturating_mul(TSC_HZ / 1_000)
}

// ── Drain helpers ─────────────────────────────────────────────────────────────

/// Serialize a [`DrainHeader`] to a 32-byte LE byte array.
///
/// Avoids `transmute` / `from_raw_parts` on a `#[repr(C, packed)]` value;
/// instead hand-serializes each field via `.to_le_bytes()`.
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

/// Serialize a [`PerQueryMetric`] to a 32-byte LE byte array.
///
/// Uses `ptr::read_unaligned` + `core::ptr::addr_of!` to safely extract each
/// field from the `#[repr(C, packed)]` struct without creating unaligned
/// references (which would be UB in Rust).
fn metric_to_bytes(m: &PerQueryMetric) -> [u8; 32] {
    // SAFETY: `addr_of!` yields a raw pointer to the packed field without
    // forming a reference.  `read_unaligned` handles any misalignment.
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

/// Bind a drain listener on `port`, accept exactly one connection, write the
/// drain packet (header + all metric records), then close and return.
///
/// Blocks until the host driver connects.  This MUST be called before the
/// guest binary returns from `main` — if the guest exits first, the host
/// driver's `connect_with_timeout` loop would see a connection-refused error.
fn send_drain(port: u16, query_kind: u32, log: &[PerQueryMetric], total_wall_tsc: u64) {
    let listener = match TcpListener::bind(port, 1) {
        Ok(l) => l,
        Err(e) => {
            serial_println!("tpch_q1_selfloop: drain bind({}) failed: {:?}", port, e);
            return;
        }
    };
    serial_println!(
        "tpch_q1_selfloop: drain listener on :{} — blocking for host connect",
        port
    );

    let stream = match listener.accept() {
        Ok(s) => s,
        Err(e) => {
            serial_println!("tpch_q1_selfloop: drain accept failed: {:?}", e);
            return;
        }
    };

    let record_count = log.len() as u32;
    let hdr = DrainHeader {
        magic:          SELFLOOP_DRAIN_MAGIC,
        schema_version: SELFLOOP_DRAIN_SCHEMA_VERSION,
        query_kind,
        record_count,
        _pad:           0,
        total_wall_tsc,
    };

    if let Err(e) = stream.send(&header_to_bytes(&hdr)) {
        serial_println!("tpch_q1_selfloop: drain send header failed: {:?}", e);
        drop(stream);
        return;
    }

    for metric in log.iter() {
        if let Err(e) = stream.send(&metric_to_bytes(metric)) {
            serial_println!("tpch_q1_selfloop: drain send metric failed: {:?}", e);
            drop(stream);
            return;
        }
    }

    drop(stream);
    serial_println!(
        "tpch_q1_selfloop: drain complete — {} records sent",
        record_count
    );
}

// ── Entry ─────────────────────────────────────────────────────────────────────

fn main() {
    serial_println!(
        "tpch_q1_selfloop: booting, loading lineitem columns from attached_dir 'data'"
    );

    // ── Dataset ───────────────────────────────────────────────────────────────
    let ds = Arc::new(load_dataset());
    serial_println!("tpch_q1_selfloop: dataset loaded");

    // ── RunConfig ─────────────────────────────────────────────────────────────
    let cfg_dir = match open_attached_dir("config") {
        Ok(d) => d,
        Err(e) => {
            serial_println!(
                "tpch_q1_selfloop: open_attached_dir(\"config\") failed: {:?}", e
            );
            return;
        }
    };
    let mut cfg_file = match cfg_dir.open("/run.cfg") {
        Ok(f) => f,
        Err(e) => {
            serial_println!("tpch_q1_selfloop: open /run.cfg failed: {:?}", e);
            return;
        }
    };
    let cfg_size = cfg_file.size() as usize;
    let mut cfg_bytes = alloc::vec![0u8; cfg_size];
    if let Err(e) = cfg_file.read(&mut cfg_bytes) {
        serial_println!("tpch_q1_selfloop: read /run.cfg failed: {:?}", e);
        return;
    }
    let cfg = match parse_run_cfg(&cfg_bytes) {
        Ok(c) => c,
        Err(e) => {
            serial_println!("tpch_q1_selfloop: parse_run_cfg failed: {}", e);
            return;
        }
    };
    serial_println!(
        "tpch_q1_selfloop: cfg queries={} duration_ms={}",
        cfg.queries,
        cfg.duration_ms
    );

    // ── Self-loop ─────────────────────────────────────────────────────────────
    let mut log: Vec<PerQueryMetric> = Vec::with_capacity(cfg.queries as usize);
    let start_wall   = read_tsc_serialized();
    let deadline_tsc = start_wall.wrapping_add(ms_to_tsc(cfg.duration_ms));

    let mut seq: u32 = 0;
    while seq < cfg.queries {
        let submit_tsc = read_tsc_serialized();
        if submit_tsc >= deadline_tsc {
            break;
        }
        let exec_start_tsc = read_tsc_serialized();
        let _result        = execute_q1(&ds);
        let exec_end_tsc   = read_tsc_serialized();

        log.push(PerQueryMetric {
            seq,
            _pad:           0,
            submit_tsc,
            exec_start_tsc,
            exec_end_tsc,
        });
        seq += 1;
    }

    let end_wall       = read_tsc_serialized();
    let total_wall_tsc = end_wall.wrapping_sub(start_wall);
    serial_println!(
        "tpch_q1_selfloop: loop done — {} of {} queries, total_wall_tsc={}",
        log.len(),
        cfg.queries,
        total_wall_tsc
    );

    // ── Drain ─────────────────────────────────────────────────────────────────
    // INVARIANT: bind listener BEFORE returning so the host's connect loop
    // never races against VM shutdown.
    send_drain(Q1_SELFLOOP_DRAIN_PORT, QUERY_KIND_Q1, &log, total_wall_tsc);

    serial_println!("tpch_q1_selfloop: exiting");
}
