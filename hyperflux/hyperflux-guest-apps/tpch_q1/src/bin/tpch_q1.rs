//! TPC-H Q1 guest binary — host-driven Mode A.
//!
//! Thin wrapper around `tpch_q1` lib: loads dataset once, then services
//! query requests on TCP port 9091 until the `0xFFFF` shutdown sentinel.
//!
//! ## Wire protocol (matches the tpch-driver)
//!
//! REQUEST  (12 bytes, little-endian):
//!   u32 query_id    — 0xFFFF is the shutdown sentinel
//!   u64 submit_tsc  — host-side TSC at submission time
//!
//! REPLY  (264 bytes, little-endian):
//!   u32 query_id
//!   u64 submit_tsc    (echoed)
//!   u64 exec_start_tsc
//!   u64 exec_end_tsc
//!   u64 reply_tsc
//!   u32 result_count  (always 4)
//!   [per group × 4]
//!     u8  returnflag
//!     u8  linestatus
//!     u16 _pad
//!     u32 _pad2
//!     u64 sum_qty
//!     u64 sum_base_price
//!     u64 sum_disc_price   (= Σ ep × (100 − disc); divide by 10 000 for real)
//!     u64 sum_charge       (= Σ ep × (100 − disc) × (100 + tax); ÷ 1 000 000)
//!     u64 sum_disc
//!     u64 count

#![no_std]
#![no_main]

extern crate alloc;

use alloc::sync::Arc;

use hyperflux_fluxos::fluxos::experimental::read_tsc_serialized;
use hyperflux_fluxos::net::TcpListener;
use hyperflux_fluxos::serial_println;
use tpch_common::{Q1_REPLY_LEN, SHUTDOWN_SENTINEL, recv_exact};
use tpch_q1::{AggAccum, Dataset, GROUP_KEYS, N_GROUPS, execute_q1, load_dataset};

hyperflux_fluxos::entry!(main);

// ── Constants ─────────────────────────────────────────────────────────────────

/// TCP port Q1 listens on.
const Q1_PORT: u16 = 9091;
const LISTEN_BACKLOG: u32 = 4;

// ── Reply serialisation ───────────────────────────────────────────────────────

/// Serialise the Q1 reply into `buf`.
///
/// See module-level wire-protocol doc for byte layout.
fn build_reply(
    buf: &mut [u8; Q1_REPLY_LEN],
    query_id: u32,
    submit_tsc: u64,
    exec_start_tsc: u64,
    exec_end_tsc: u64,
    reply_tsc: u64,
    groups: &[AggAccum; N_GROUPS],
) {
    let mut off = 0usize;

    macro_rules! w32 {
        ($v:expr) => {
            let v: u32 = $v;
            buf[off..off + 4].copy_from_slice(&v.to_le_bytes());
            off += 4;
        };
    }
    macro_rules! w64 {
        ($v:expr) => {
            let v: u64 = $v;
            buf[off..off + 8].copy_from_slice(&v.to_le_bytes());
            off += 8;
        };
    }

    w32!(query_id); // 4  → off=4
    w64!(submit_tsc); // 8  → off=12
    w64!(exec_start_tsc); // 8  → off=20
    w64!(exec_end_tsc); // 8  → off=28
    w64!(reply_tsc); // 8  → off=36
    w32!(N_GROUPS as u32); // 4  → off=40

    for g in 0..N_GROUPS {
        let a = &groups[g];
        let (rf, ls) = GROUP_KEYS[g];
        buf[off] = rf;
        buf[off + 1] = ls;
        buf[off + 2] = 0; // _pad
        buf[off + 3] = 0; // _pad
        off += 4;
        w32!(0u32); // _pad2 → off += 4
        w64!(a.sum_qty);
        w64!(a.sum_base_price);
        w64!(a.sum_disc_price);
        w64!(a.sum_charge);
        w64!(a.sum_disc);
        w64!(a.count);
    }
    // off = 40 + 4 × (4 + 4 + 6×8) = 40 + 4 × 56 = 40 + 224 = 264.
    debug_assert_eq!(off, Q1_REPLY_LEN);
}

// ── Accept loop ───────────────────────────────────────────────────────────────

fn accept_loop(ds: &Arc<Dataset>) {
    let listener = match TcpListener::bind(Q1_PORT, LISTEN_BACKLOG) {
        Ok(l) => l,
        Err(e) => {
            serial_println!("tpch_q1: bind({}) failed: {:?}", Q1_PORT, e);
            return;
        }
    };
    serial_println!("tpch_q1: listening on port {}", Q1_PORT);

    'accept: loop {
        let stream = match listener.accept() {
            Ok(s) => s,
            Err(e) => {
                serial_println!("tpch_q1: accept failed: {:?}", e);
                break;
            }
        };

        // Service all requests on this single accepted stream (persistent connection).
        // Break to 'accept on EOF/error; break 'accept on shutdown sentinel.
        loop {
            // Read 12-byte request header.
            let mut req = [0u8; 12];
            if !recv_exact(&stream, &mut req) {
                // EOF or broken read — drop this stream and accept the next connection.
                break;
            }

            let query_id = u32::from_le_bytes([req[0], req[1], req[2], req[3]]);
            let submit_tsc = u64::from_le_bytes([
                req[4], req[5], req[6], req[7], req[8], req[9], req[10], req[11],
            ]);

            if query_id == SHUTDOWN_SENTINEL {
                serial_println!("tpch_q1: shutdown sentinel (query_id=0x{:x})", query_id);
                break 'accept;
            }

            let exec_start_tsc = read_tsc_serialized();
            let groups = execute_q1(ds);
            let exec_end_tsc = read_tsc_serialized();
            let reply_tsc = read_tsc_serialized();

            let mut reply_buf = [0u8; Q1_REPLY_LEN];
            build_reply(
                &mut reply_buf,
                query_id,
                submit_tsc,
                exec_start_tsc,
                exec_end_tsc,
                reply_tsc,
                &groups,
            );

            if let Err(e) = stream.send(&reply_buf) {
                serial_println!("tpch_q1: send reply failed: {:?}", e);
                break;
            }
            // Stream NOT dropped — loop back to serve the next request on this connection.
        }
        // stream drops here when inner loop exits (EOF or send error).
    }
}

// ── Entry ─────────────────────────────────────────────────────────────────────

fn main() {
    serial_println!("tpch_q1: booting, loading lineitem columns from attached_dir 'data'");
    let ds = Arc::new(load_dataset());
    accept_loop(&ds);
    serial_println!("tpch_q1: exiting");
}
