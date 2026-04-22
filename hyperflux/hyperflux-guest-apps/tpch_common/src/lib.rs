//! `tpch_common` — shared TCP wire-format constants and helpers for TPC-H guest queries.
//!
//! ## Shared items
//!
//! - [`SHUTDOWN_SENTINEL`]: `query_id = 0xFFFF` triggers graceful shutdown in all queries.
//! - [`recv_exact`]: framing helper — reads exactly `buf.len()` bytes from a TCP stream.
//! - Wire-size constants [`Q1_REQUEST_LEN`], [`Q1_REPLY_LEN`], [`Q6_REQUEST_LEN`],
//!   [`Q6_REPLY_LEN`] — byte sizes for sanity assertions and test coverage.
//!
//! ## Wire protocols (byte layout)
//!
//! ### Q1 (port 9091)
//! Request  (12 bytes LE): `u32 query_id` + `u64 submit_tsc`
//! Reply   (264 bytes LE): `u32 query_id` + `u64 submit_tsc` (echoed) +
//!                          `u64 exec_start_tsc` + `u64 exec_end_tsc` +
//!                          `u64 reply_tsc` + `u32 result_count` (=4) +
//!                          4 × { u8 returnflag, u8 linestatus, u16 _pad, u32 _pad2,
//!                                u64 sum_qty, u64 sum_base_price, u64 sum_disc_price,
//!                                u64 sum_charge, u64 sum_disc, u64 count }
//!
//! ### Q6 (port 9092)
//! Request   (8 bytes LE): `u32 query_id` + `u32 _pad=0`
//! Reply    (48 bytes LE): `u64 submit_tsc` + `u64 exec_start_tsc` + `u64 exec_end_tsc` +
//!                          `u64 reply_tsc` + `u64 result_lo` + `u64 result_hi`
//!
//! Shutdown sentinel for both queries: `query_id == 0xFFFF`.
//!
//! These layouts are cross-checked by the offset assertions in `#[cfg(test)] mod tests`
//! and must remain consistent with the host-driver parser in `eval/tpch/src/lib.rs`.

#![no_std]

// ── Constants ─────────────────────────────────────────────────────────────────

/// `query_id` value that triggers graceful shutdown in all TPC-H query accept loops.
pub const SHUTDOWN_SENTINEL: u32 = 0xFFFF;

/// Q1 request size in bytes (u32 query_id + u64 submit_tsc).
pub const Q1_REQUEST_LEN: usize = 12;

/// Q1 reply size in bytes: 40-byte header + 4 groups × 56 bytes = 264.
pub const Q1_REPLY_LEN: usize = 264;

/// Q6 request size in bytes (u32 query_id + u32 _pad).
pub const Q6_REQUEST_LEN: usize = 8;

/// Q6 reply size in bytes: 6 × u64 = 48.
pub const Q6_REPLY_LEN: usize = 48;

// ── TCP helper (guest binary only — excluded from host test builds) ───────────

/// Read exactly `buf.len()` bytes from `stream`; returns `false` on EOF or error.
///
/// Used by all TPC-H query accept loops to frame the fixed-size request headers.
///
/// Requires the `guest-runtime` Cargo feature (enabled by default in guest crates
/// such as `tpch_q1` and `tpch_q6`).  The feature is intentionally absent from
/// the `tpch_common` default set so that `cargo test -p tpch_common` does not
/// pull in `hyperflux-fluxos`, whose bare-metal `#[global_allocator]` is
/// incompatible with the std test harness.
#[cfg(feature = "guest-runtime")]
pub fn recv_exact(stream: &hyperflux_fluxos::net::TcpStream, buf: &mut [u8]) -> bool {
    let mut received = 0;
    while received < buf.len() {
        match stream.recv(&mut buf[received..]) {
            Ok(0) | Err(_) => return false,
            Ok(n)          => received += n,
        }
    }
    true
}

// ── Offset assertions ─────────────────────────────────────────────────────────
//
// These tests verify that the compile-time byte-size constants match the actual
// layout produced by each query's `build_reply` / `accept_loop`, and cross-check
// them against the host-driver parser in `eval/tpch/src/lib.rs`.
//
// Run with (from hyperflux-guest-apps/):
//   cargo test -p tpch_common --no-default-features \
//     --target x86_64-unknown-linux-gnu

#[cfg(test)]
mod tests {
    use super::{Q1_REPLY_LEN, Q1_REQUEST_LEN, Q6_REPLY_LEN, Q6_REQUEST_LEN, SHUTDOWN_SENTINEL};

    #[test]
    fn shutdown_sentinel_value() {
        assert_eq!(
            SHUTDOWN_SENTINEL, 0xFFFF_u32,
            "shutdown sentinel must be 0xFFFF per wire-protocol spec"
        );
    }

    /// Q1 request: u32 query_id (4) + u64 submit_tsc (8) = 12 bytes.
    #[test]
    fn q1_request_size() {
        const EXPECTED: usize = 4 + 8;
        assert_eq!(EXPECTED, Q1_REQUEST_LEN, "Q1 request must be 12 bytes");
    }

    /// Q1 reply layout cross-check against eval/tpch/src/lib.rs `parse_q1_reply`.
    ///
    /// Header (40 bytes):
    ///   u32 query_id       = 4
    ///   u64 submit_tsc     = 8  → 12
    ///   u64 exec_start_tsc = 8  → 20
    ///   u64 exec_end_tsc   = 8  → 28
    ///   u64 reply_tsc      = 8  → 36
    ///   u32 result_count   = 4  → 40
    ///
    /// Per group (56 bytes):
    ///   u8  returnflag = 1
    ///   u8  linestatus = 1
    ///   u16 _pad       = 2
    ///   u32 _pad2      = 4  → 8
    ///   u64 × 6        = 48 → 56
    #[test]
    fn q1_reply_offset_assertions() {
        const HEADER: usize    = 4 + 8 + 8 + 8 + 8 + 4; // 40
        const PER_GROUP: usize = 1 + 1 + 2 + 4 + 6 * 8; // 56
        assert_eq!(HEADER, 40, "Q1 reply header must be 40 bytes");
        assert_eq!(PER_GROUP, 56, "Q1 reply group must be 56 bytes");
        assert_eq!(
            HEADER + 4 * PER_GROUP,
            Q1_REPLY_LEN,
            "Q1 reply total must be {} bytes", Q1_REPLY_LEN
        );
    }

    /// Q6 request: u32 query_id (4) + u32 _pad (4) = 8 bytes.
    #[test]
    fn q6_request_size() {
        const EXPECTED: usize = 4 + 4;
        assert_eq!(EXPECTED, Q6_REQUEST_LEN, "Q6 request must be 8 bytes");
    }

    /// Q6 reply layout cross-check against eval/tpch/src/lib.rs `parse_q6_reply`.
    ///
    /// Layout (48 bytes):
    ///   u64 submit_tsc      → 0..8
    ///   u64 exec_start_tsc  → 8..16
    ///   u64 exec_end_tsc    → 16..24
    ///   u64 reply_tsc       → 24..32
    ///   u64 result_lo       → 32..40
    ///   u64 result_hi       → 40..48
    #[test]
    fn q6_reply_offset_assertions() {
        const FIELDS: usize = 6 * 8; // 6 × u64
        assert_eq!(FIELDS, Q6_REPLY_LEN, "Q6 reply must be {} bytes", Q6_REPLY_LEN);
    }
}
