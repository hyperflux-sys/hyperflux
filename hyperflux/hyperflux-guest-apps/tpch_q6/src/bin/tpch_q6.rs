//! TPC-H Q6 guest binary, driven by requests from the host.
//!
//! Thin wrapper around `tpch_q6` lib: loads dataset once, then services
//! query requests on TCP port 9092 until the `0xFFFF` shutdown sentinel.
//!
//! ## Wire protocol
//!
//! Request (8 bytes LE):
//!   `query_id: u32`  — `0xFFFF` triggers graceful shutdown
//!   `_pad:     u32`  — reserved, send as zero
//!
//! Reply (48 bytes LE):
//!   `submit_tsc:     u64`  — TSC at `listener.accept()` return
//!   `exec_start_tsc: u64`  — TSC immediately before fan-out spawn loop
//!   `exec_end_tsc:   u64`  — TSC immediately after all workers joined
//!   `reply_tsc:      u64`  — TSC immediately before `stream.send`
//!   `result_lo:      u64`  — lower 64 bits of the u128 SUM
//!   `result_hi:      u64`  — upper 64 bits of the u128 SUM

#![no_std]
#![no_main]

extern crate alloc;

use alloc::sync::Arc;

use hyperflux_fluxos::fluxos::experimental::read_tsc_serialized;
use hyperflux_fluxos::net::TcpListener;
use hyperflux_fluxos::serial_println;

use tpch_common::{SHUTDOWN_SENTINEL, recv_exact};
use tpch_q6::{execute_q6, load_dataset};

hyperflux_fluxos::entry!(main);

const LISTEN_PORT: u16 = 9092;
const LISTEN_BACKLOG: u32 = 8;

fn main() {
    serial_println!("tpch_q6: starting, loading dataset");

    let dataset = match load_dataset() {
        Some(ds) => Arc::new(ds),
        None => {
            serial_println!("tpch_q6: dataset load failed — aborting");
            return;
        }
    };
    serial_println!("tpch_q6: dataset loaded ({} rows)", dataset.row_count);

    let listener = match TcpListener::bind(LISTEN_PORT, LISTEN_BACKLOG) {
        Ok(l) => l,
        Err(e) => {
            serial_println!(
                "tpch_q6: TcpListener::bind({}) failed: {:?}",
                LISTEN_PORT,
                e
            );
            return;
        }
    };
    serial_println!("tpch_q6: listening on port {}", LISTEN_PORT);

    // ── Accept loop ──────────────────────────────────────────────────────────
    // Each accepted stream services all requests until EOF or shutdown sentinel
    // (persistent-connection driver).
    'accept: loop {
        let stream = match listener.accept() {
            Ok(s) => s,
            Err(e) => {
                serial_println!("tpch_q6: accept failed: {:?}", e);
                break;
            }
        };

        // Inner per-request loop: serve multiple queries on this connection.
        loop {
            let submit_tsc = read_tsc_serialized();

            // Read 8-byte request header.
            let mut req_buf = [0u8; 8];
            if !recv_exact(&stream, &mut req_buf) {
                // EOF or broken read — drop this stream and accept the next connection.
                break;
            }

            let query_id = u32::from_le_bytes([req_buf[0], req_buf[1], req_buf[2], req_buf[3]]);

            if query_id == SHUTDOWN_SENTINEL {
                serial_println!(
                    "tpch_q6: shutdown sentinel (query_id=0x{:04x}) — exiting accept loop",
                    query_id
                );
                break 'accept;
            }

            // ── Execute Q6 ───────────────────────────────────────────────────
            let exec_start_tsc = read_tsc_serialized();
            let result = execute_q6(&dataset);
            let exec_end_tsc = read_tsc_serialized();

            // ── Build 48-byte reply ───────────────────────────────────────────
            // Layout: [submit_tsc | exec_start_tsc | exec_end_tsc | reply_tsc | result_lo | result_hi]
            let mut reply = [0u8; 48];
            reply[0..8].copy_from_slice(&submit_tsc.to_le_bytes());
            reply[8..16].copy_from_slice(&exec_start_tsc.to_le_bytes());
            reply[16..24].copy_from_slice(&exec_end_tsc.to_le_bytes());

            let reply_tsc = read_tsc_serialized();
            reply[24..32].copy_from_slice(&reply_tsc.to_le_bytes());

            // u128 split into two LE u64s: lower word first.
            reply[32..40].copy_from_slice(&(result as u64).to_le_bytes());
            reply[40..48].copy_from_slice(&((result >> 64) as u64).to_le_bytes());

            if let Err(e) = stream.send(&reply) {
                serial_println!(
                    "tpch_q6: send reply failed (query_id={}): {:?}",
                    query_id,
                    e
                );
                break;
            }
            // Stream NOT dropped — loop back to serve the next request on this connection.
        }
        // stream drops here when inner loop exits (EOF or send error).
    }
    // ── /Accept loop ─────────────────────────────────────────────────────────

    listener.close();
    serial_println!("tpch_q6: success");
}
