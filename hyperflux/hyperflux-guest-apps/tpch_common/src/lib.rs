//! `tpch_common` — shared TCP wire-format constants and helpers for TPC-H guest queries.
//!
//! ## Shared items
//!
//! - [`SHUTDOWN_SENTINEL`]: `query_id = 0xFFFF` triggers graceful shutdown in all queries.
//! - [`recv_exact`]: framing helper — reads exactly `buf.len()` bytes from a TCP stream.
//! - Wire-size constants [`Q1_REQUEST_LEN`], [`Q1_REPLY_LEN`], [`Q6_REQUEST_LEN`],
//!   [`Q6_REPLY_LEN`] — byte sizes for sanity assertions and test coverage.
//!
//! ## Mode B drain protocol (schema v2 — continuous BE)
//!
//! - [`Q1_SELFLOOP_DRAIN_PORT`] / [`Q6_SELFLOOP_DRAIN_PORT`]: drain listener ports.
//! - [`QUERY_KIND_Q1`] / [`QUERY_KIND_Q6`]: `query_kind` discriminants in [`DrainHeader`].
//! - [`SELFLOOP_DRAIN_MAGIC`] / [`SELFLOOP_DRAIN_SCHEMA_VERSION`]: header magic bytes.
//! - [`STOP_DRAIN_OPCODE`]: 1-byte host→guest control opcode written *before* the
//!   guest emits its `DrainHeader`. v2 protocol only — guests running v1 do not
//!   consume any prefix byte.
//! - [`PerQueryMetric`]: per-query timing record (32 bytes, `#[repr(C, packed)]`).
//! - [`DrainHeader`]: drain packet header (32 bytes, `#[repr(C, packed)]`).
//!   Wire layout (v2): host sends 1-byte opcode → guest writes `DrainHeader`
//!   followed by `record_count × PerQueryMetric` → host sends 1-byte ACK →
//!   guest closes stream.
//!
//! ## Run-config parser
//!
//! - [`RunConfig`]: parsed representation of `/run.cfg`.
//! - [`parse_run_cfg`]: pure, no_std-compatible `key=value` parser — usable from
//!   both guest binaries and host-side test code.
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

#![cfg_attr(not(test), no_std)]

// ── Mode A constants ──────────────────────────────────────────────────────────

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

// ── Mode B drain protocol constants ──────────────────────────────────────────

/// TCP port on which the Q1 self-loop guest opens its drain listener.
pub const Q1_SELFLOOP_DRAIN_PORT: u16 = 9093;

/// TCP port on which the Q6 self-loop guest opens its drain listener.
pub const Q6_SELFLOOP_DRAIN_PORT: u16 = 9094;

/// [`DrainHeader::query_kind`] discriminant for TPC-H Q1.
pub const QUERY_KIND_Q1: u32 = 1;

/// [`DrainHeader::query_kind`] discriminant for TPC-H Q6.
pub const QUERY_KIND_Q6: u32 = 2;

/// Magic bytes at the start of every [`DrainHeader`]: ASCII `"SELFLOOP"`.
pub const SELFLOOP_DRAIN_MAGIC: [u8; 8] = *b"SELFLOOP";

/// Schema version embedded in [`DrainHeader::schema_version`].
///
/// **v2**: introduces the host→guest 1-byte opcode prefix
/// ([`STOP_DRAIN_OPCODE`]) on the drain TCP stream. Guest binaries built
/// against v2 read the opcode *before* writing the [`DrainHeader`].
/// No backwards compatibility with v1 — the host parser must reject any
/// header whose `schema_version != 2`.
pub const SELFLOOP_DRAIN_SCHEMA_VERSION: u32 = 2;

/// Host→guest control opcode: stop workers and drain accumulated metrics.
///
/// Sent as a 1-byte prefix on the drain TCP stream (port
/// [`Q1_SELFLOOP_DRAIN_PORT`] / [`Q6_SELFLOOP_DRAIN_PORT`]) by the host
/// driver, consumed by the guest's listener uThread *before* the guest
/// writes the [`DrainHeader`]. v2 protocol only
/// (`SELFLOOP_DRAIN_SCHEMA_VERSION == 2`).
pub const STOP_DRAIN_OPCODE: u8 = 0x01;

/// Host→guest acknowledgement opcode sent after the host has read the complete
/// drain packet. The guest waits for this byte before closing the Packet TCP
/// stream so large drains are not truncated by a close with queued data.
pub const DRAIN_ACK_OPCODE: u8 = 0x02;

// ── Mode B wire types ─────────────────────────────────────────────────────────

/// Per-query timing record accumulated during a self-loop run (32 bytes).
///
/// Packed layout (no internal padding):
///
/// | Offset | Size | Field            |
/// |--------|------|------------------|
/// |      0 |    4 | `seq`            |
/// |      4 |    4 | `_pad`           |
/// |      8 |    8 | `submit_tsc`     |
/// |     16 |    8 | `exec_start_tsc` |
/// |     24 |    8 | `exec_end_tsc`   |
///
/// Wire: read/write via `ptr::read_unaligned` / `ptr::write_unaligned` to avoid
/// UB on unaligned access.
#[repr(C, packed)]
pub struct PerQueryMetric {
    /// Sequential query index within the run (0-based).
    pub seq: u32,
    /// Reserved padding — must be written as `0`.
    pub _pad: u32,
    /// TSC at the moment the guest submitted the query (before `execute_q*`).
    pub submit_tsc: u64,
    /// TSC immediately before the scan begins inside `execute_q*`.
    pub exec_start_tsc: u64,
    /// TSC immediately after the scan returns from `execute_q*`.
    pub exec_end_tsc: u64,
}

/// Drain packet header written by the self-loop guest after its run (32 bytes).
///
/// Packed layout (no internal padding):
///
/// | Offset | Size | Field            |
/// |--------|------|------------------|
/// |      0 |    8 | `magic`          |
/// |      8 |    4 | `schema_version` |
/// |     12 |    4 | `query_kind`     |
/// |     16 |    4 | `record_count`   |
/// |     20 |    4 | `_pad`           |
/// |     24 |    8 | `total_wall_tsc` |
///
/// Wire layout: `DrainHeader` immediately followed by `record_count × PerQueryMetric`.
#[repr(C, packed)]
pub struct DrainHeader {
    /// Must equal [`SELFLOOP_DRAIN_MAGIC`] (`b"SELFLOOP"`).
    pub magic: [u8; 8],
    /// Must equal [`SELFLOOP_DRAIN_SCHEMA_VERSION`] (`1`).
    pub schema_version: u32,
    /// [`QUERY_KIND_Q1`] or [`QUERY_KIND_Q6`].
    pub query_kind: u32,
    /// Number of [`PerQueryMetric`] records that follow this header.
    pub record_count: u32,
    /// Reserved padding — must be written as `0`.
    pub _pad: u32,
    /// Elapsed TSC ticks from first `submit_tsc` to after the last `exec_end_tsc`.
    pub total_wall_tsc: u64,
}

// ── Run-config types + parser ─────────────────────────────────────────────────

/// Parsed representation of `/run.cfg` — controls a Mode B self-loop run.
///
/// Defaults: `queries = 1000`, `duration_ms = 30_000`.
/// The self-loop terminates when *either* limit is reached (whichever comes first).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RunConfig {
    /// Maximum number of queries to execute (default: 1000).
    pub queries: u32,
    /// Maximum wall-clock duration in milliseconds (default: 30 000).
    pub duration_ms: u64,
}

impl Default for RunConfig {
    fn default() -> Self {
        Self {
            queries: 1_000,
            duration_ms: 30_000,
        }
    }
}

/// Parse a `/run.cfg` byte slice into a [`RunConfig`].
///
/// Format: one `key=value` pair per line, UTF-8, LF or CRLF line endings.
/// Lines beginning with `#` (after optional leading whitespace) are comments.
/// Lines without `=` are silently skipped.
/// Unrecognised keys are silently ignored (warn-only semantics at call site).
/// Missing keys receive their default values.
/// Empty input is valid and returns [`RunConfig::default()`].
///
/// # Errors
///
/// Returns `Err("invalid queries")` if the value for `queries` is not a valid `u32`.
/// Returns `Err("invalid duration_ms")` if the value for `duration_ms` is not a valid `u64`.
/// Returns `Err("invalid utf8")` if `bytes` is not valid UTF-8.
///
/// # Compatibility
///
/// Pure function — depends only on `core`. No `std`, no `alloc`, no fluxos.
/// Callable from both guest binaries and host-side test code.
pub fn parse_run_cfg(bytes: &[u8]) -> Result<RunConfig, &'static str> {
    let mut cfg = RunConfig::default();
    let text = core::str::from_utf8(bytes).map_err(|_| "invalid utf8")?;
    for line in text.lines() {
        let line = line.trim();
        if line.is_empty() || line.starts_with('#') {
            continue;
        }
        let eq = match line.find('=') {
            Some(pos) => pos,
            None => continue, // no '=' on this line — malformed, skip
        };
        let key = line[..eq].trim();
        let val = line[eq + 1..].trim();
        match key {
            "queries" => {
                cfg.queries = val.parse::<u32>().map_err(|_| "invalid queries")?;
            }
            "duration_ms" => {
                cfg.duration_ms = val.parse::<u64>().map_err(|_| "invalid duration_ms")?;
            }
            _ => {} // unknown key: silently ignored
        }
    }
    Ok(cfg)
}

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
            Ok(n) => received += n,
        }
    }
    true
}

// ── Tests ──────────────────────────────────────────────────────────────────────
//
// Run with (from hyperflux-guest-apps/):
//   cargo test -p tpch_common --target x86_64-unknown-linux-gnu

#[cfg(test)]
mod tests {
    use super::*;

    // ── Existing Mode A constant / layout assertions ───────────────────────────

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
        const HEADER: usize = 4 + 8 + 8 + 8 + 8 + 4; // 40
        const PER_GROUP: usize = 1 + 1 + 2 + 4 + 6 * 8; // 56
        assert_eq!(HEADER, 40, "Q1 reply header must be 40 bytes");
        assert_eq!(PER_GROUP, 56, "Q1 reply group must be 56 bytes");
        assert_eq!(
            HEADER + 4 * PER_GROUP,
            Q1_REPLY_LEN,
            "Q1 reply total must be {} bytes",
            Q1_REPLY_LEN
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
        assert_eq!(
            FIELDS, Q6_REPLY_LEN,
            "Q6 reply must be {} bytes",
            Q6_REPLY_LEN
        );
    }

    // ── PerQueryMetric layout assertions ─────────────────────────────────────

    #[test]
    fn per_query_metric_size() {
        assert_eq!(
            core::mem::size_of::<PerQueryMetric>(),
            32,
            "PerQueryMetric must be exactly 32 bytes"
        );
    }

    #[test]
    fn per_query_metric_offsets() {
        assert_eq!(core::mem::offset_of!(PerQueryMetric, seq), 0);
        assert_eq!(core::mem::offset_of!(PerQueryMetric, _pad), 4);
        assert_eq!(core::mem::offset_of!(PerQueryMetric, submit_tsc), 8);
        assert_eq!(core::mem::offset_of!(PerQueryMetric, exec_start_tsc), 16);
        assert_eq!(core::mem::offset_of!(PerQueryMetric, exec_end_tsc), 24);
    }

    // ── DrainHeader layout assertions ─────────────────────────────────────────

    #[test]
    fn drain_header_size() {
        assert_eq!(
            core::mem::size_of::<DrainHeader>(),
            32,
            "DrainHeader must be exactly 32 bytes"
        );
    }

    #[test]
    fn drain_header_offsets() {
        assert_eq!(core::mem::offset_of!(DrainHeader, magic), 0);
        assert_eq!(core::mem::offset_of!(DrainHeader, schema_version), 8);
        assert_eq!(core::mem::offset_of!(DrainHeader, query_kind), 12);
        assert_eq!(core::mem::offset_of!(DrainHeader, record_count), 16);
        assert_eq!(core::mem::offset_of!(DrainHeader, _pad), 20);
        assert_eq!(core::mem::offset_of!(DrainHeader, total_wall_tsc), 24);
    }

    // ── parse_run_cfg unit tests ──────────────────────────────────────────────

    /// Empty input → all defaults.
    #[test]
    fn parse_run_cfg_empty() {
        let cfg = parse_run_cfg(b"").unwrap();
        assert_eq!(cfg, RunConfig::default());
        assert_eq!(cfg.queries, 1_000);
        assert_eq!(cfg.duration_ms, 30_000);
    }

    /// Valid two-key config parses both values correctly.
    #[test]
    fn parse_run_cfg_valid() {
        let input = b"queries=500\nduration_ms=60000\n";
        let cfg = parse_run_cfg(input).unwrap();
        assert_eq!(cfg.queries, 500);
        assert_eq!(cfg.duration_ms, 60_000);
    }

    /// Unknown keys are silently ignored; known keys still parse.
    #[test]
    fn parse_run_cfg_unknown_key_ignored() {
        let input = b"mode=selfloop\nqueries=200\nunknown=42\nduration_ms=5000\n";
        let cfg = parse_run_cfg(input).unwrap();
        assert_eq!(cfg.queries, 200);
        assert_eq!(cfg.duration_ms, 5_000);
    }

    /// Invalid u32 for `queries` returns Err.
    #[test]
    fn parse_run_cfg_invalid_queries() {
        let err = parse_run_cfg(b"queries=abc\n").unwrap_err();
        assert_eq!(err, "invalid queries");
    }

    /// Invalid u64 for `duration_ms` (scientific notation) returns Err.
    #[test]
    fn parse_run_cfg_invalid_duration_ms() {
        let err = parse_run_cfg(b"duration_ms=1e9\n").unwrap_err();
        assert_eq!(err, "invalid duration_ms");
    }

    /// Lines starting with '#' are treated as comments and ignored.
    #[test]
    fn parse_run_cfg_comment_lines_ignored() {
        let input = b"# this is a comment\nqueries=100\n# another comment\nduration_ms=9999\n";
        let cfg = parse_run_cfg(input).unwrap();
        assert_eq!(cfg.queries, 100);
        assert_eq!(cfg.duration_ms, 9_999);
    }

    /// Only `queries` specified — `duration_ms` uses its default.
    #[test]
    fn parse_run_cfg_partial_queries_only() {
        let cfg = parse_run_cfg(b"queries=42\n").unwrap();
        assert_eq!(cfg.queries, 42);
        assert_eq!(cfg.duration_ms, 30_000);
    }

    /// Only `duration_ms` specified — `queries` uses its default.
    #[test]
    fn parse_run_cfg_partial_duration_only() {
        let cfg = parse_run_cfg(b"duration_ms=120000\n").unwrap();
        assert_eq!(cfg.queries, 1_000);
        assert_eq!(cfg.duration_ms, 120_000);
    }

    /// Lines without '=' are skipped without error.
    #[test]
    fn parse_run_cfg_line_without_eq_skipped() {
        let cfg = parse_run_cfg(b"malformed-line\nqueries=77\n").unwrap();
        assert_eq!(cfg.queries, 77);
    }

    /// Whitespace around key and value is trimmed correctly.
    #[test]
    fn parse_run_cfg_whitespace_trimmed() {
        let cfg = parse_run_cfg(b"  queries = 300  \n  duration_ms = 15000  \n").unwrap();
        assert_eq!(cfg.queries, 300);
        assert_eq!(cfg.duration_ms, 15_000);
    }
}
