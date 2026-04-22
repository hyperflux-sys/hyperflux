//! TPC-H Q6 guest app — forecasting revenue change.
//!
//! Implements Q6 as a FluxOS guest app:
//! - Column-oriented in-memory dataset loaded once at boot via `attached_dir`.
//! - Fan-out across `runtime::capacity().active_vcpus` uThreads via `spawn_closure`.
//! - `yield_now()` every `YIELD_EVERY` (4096) rows — cooperative scheduling invariant.
//! - TCP accept on port 9092; `query_id == 0xFFFF` = shutdown sentinel.
//! - Reply: 4 TSC timestamps + u128 SUM result (48 bytes LE).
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
//!
//! ## Dataset binary format  (`data:/lineitem_q6.bin`)
//!
//! Offset   0: `[u8; 8]`             magic = `b"LITEMQ6\0"`
//! Offset   8: `u64 LE`              `row_count`
//! Offset  16: `[u32 LE; row_count]` `l_shipdate`   (days since 1970-01-01)
//! (padded to 8-byte align after the shipdate column)
//!              `[u64 LE; row_count]` `l_quantity`    (×100)
//!              `[u64 LE; row_count]` `l_extendedprice` (×100)
//!              `[u64 LE; row_count]` `l_discount`    (×100)
//!
//! ## Unit tests
//!
//! Run with:
//!   `cargo test --no-default-features --target x86_64-unknown-linux-gnu`
//!
//! The `--no-default-features` flag disables `guest-runtime` (which enables
//! `hyperflux-fluxos/alloc-slab` / `#[global_allocator]`), allowing the std
//! test harness to use its own allocator without conflict.

#![cfg_attr(not(test), no_std)]
#![cfg_attr(not(test), no_main)]

// `alloc` is needed for Vec/Arc/Box in the guest binary.
// In test mode the compiler uses std, which already provides alloc implicitly.
#[cfg(not(test))]
extern crate alloc;

// ── FluxOS imports — guest binary only ───────────────────────────────────────

#[cfg(not(test))]
use alloc::boxed::Box;
#[cfg(not(test))]
use alloc::sync::Arc;
#[cfg(not(test))]
use alloc::vec;
#[cfg(not(test))]
use alloc::vec::Vec;

#[cfg(not(test))]
use hyperflux_fluxos::fluxos::experimental::read_tsc_serialized;
#[cfg(not(test))]
use hyperflux_fluxos::fluxos::runtime;
#[cfg(not(test))]
use hyperflux_fluxos::net::TcpListener;
#[cfg(not(test))]
use hyperflux_fluxos::sync::Mutex;
#[cfg(not(test))]
use hyperflux_fluxos::thread::JoinHandle;
#[cfg(not(test))]
use hyperflux_fluxos::{open_attached_dir, AttachedDirExt};
#[cfg(not(test))]
use hyperflux_fluxos::{serial_println, spawn_closure};

#[cfg(not(test))]
hyperflux_fluxos::entry!(main);

// ── Constants ─────────────────────────────────────────────────────────────────

/// Rows scanned per cooperative yield.
///
/// MANDATORY: must be present unconditionally in the guest binary
/// scan loop. Without this, the cooperative-only ablation silently
/// fails — the park-ack timeout is never satisfied.
const YIELD_EVERY: usize = 4096;

/// TCP port the Q6 query driver connects to.
const LISTEN_PORT: u16 = 9092;
const LISTEN_BACKLOG: u32 = 8;

/// `query_id` value that triggers graceful shutdown.
const SHUTDOWN_SENTINEL: u32 = 0xFFFF;

// ── Q6 predicate constants (stored values, ×100 scaling) ─────────────────────
//
// TPC-H Q6 filter:
//   l_shipdate >= DATE '1994-01-01' AND l_shipdate < DATE '1995-01-01'
//   AND l_discount BETWEEN 0.05 AND 0.07
//   AND l_quantity < 24
//
// Stored encoding:
//   dates  → days since 1970-01-01 (u32)
//   decimals → value × 100 (u64)

/// 1994-01-01 as days since 1970-01-01.
const DATE_LO: u32 = 8766;
/// 1995-01-01 as days since 1970-01-01 (exclusive upper bound).
const DATE_HI: u32 = 9131;
/// 0.05 × 100
const DISCOUNT_LO: u64 = 5;
/// 0.07 × 100
const DISCOUNT_HI: u64 = 7;
/// 24 × 100 (quantity < 24 means stored_quantity < 2400)
const QUANTITY_MAX: u64 = 2400;

// ── Core scan — no FluxOS deps, testable on host ──────────────────────────────

/// Scan rows `[start, end)` and return the partial Q6 SUM.
///
/// Predicates (all must hold):
/// - `shipdate ∈ [DATE_LO, DATE_HI)`
/// - `discount ∈ [DISCOUNT_LO, DISCOUNT_HI]`
/// - `quantity < QUANTITY_MAX`
///
/// Accumulates `SUM(extendedprice × discount)` as `u128`.
///
/// Yields every [`YIELD_EVERY`] rows in the guest binary (unconditional —
/// omitted only in the test build via `#[cfg(not(test))]`).
fn q6_scan_range(
    shipdate: &[u32],
    quantity: &[u64],
    extendedprice: &[u64],
    discount: &[u64],
    start: usize,
    end: usize,
) -> u128 {
    // Clamp to the shortest column so index arithmetic is always safe.
    let n = shipdate
        .len()
        .min(quantity.len())
        .min(extendedprice.len())
        .min(discount.len());
    let end = end.min(n);

    let mut sum: u128 = 0;
    let mut chunk_start = start;

    while chunk_start < end {
        let chunk_end = (chunk_start + YIELD_EVERY).min(end);

        // ── Inner scan — no yield points inside this loop ──
        let mut i = chunk_start;
        while i < chunk_end {
            // SAFETY: `i < chunk_end <= end <= n` and n <= each column len.
            let sd = shipdate[i];
            let qty = quantity[i];
            let price = extendedprice[i];
            let disc = discount[i];

            if sd >= DATE_LO
                && sd < DATE_HI
                && disc >= DISCOUNT_LO
                && disc <= DISCOUNT_HI
                && qty < QUANTITY_MAX
            {
                sum += (price as u128) * (disc as u128);
            }
            i += 1;
        }
        // ── /Inner scan ───────────────────────────────────

        chunk_start = chunk_end;

        // Unconditional cooperative yield after each YIELD_EVERY-row chunk.
        // Present in the guest binary, omitted in test builds.
        #[cfg(not(test))]
        if chunk_start < end {
            hyperflux_fluxos::yield_now();
        }
    }

    sum
}

// ── Dataset (guest binary only) ───────────────────────────────────────────────

#[cfg(not(test))]
struct Dataset {
    row_count: usize,
    shipdate: Vec<u32>,
    quantity: Vec<u64>,
    extendedprice: Vec<u64>,
    discount: Vec<u64>,
}

#[cfg(not(test))]
impl Dataset {
    /// Parse the Q6 binary format from `buf`.
    ///
    /// Returns `None` if the magic is wrong, the buffer is too short, or any
    /// column slice would overflow the buffer.
    // `off` is updated by the last read_u64_col!() invocation but not read after;
    // this is intentional — the macro is uniform across all three columns.
    #[allow(unused_assignments)]
    fn from_bytes(buf: &[u8]) -> Option<Self> {
        const MAGIC: &[u8; 8] = b"LITEMQ6\0";

        if buf.len() < 16 || &buf[..8] != MAGIC {
            return None;
        }

        let row_count = u64::from_le_bytes([
            buf[8], buf[9], buf[10], buf[11], buf[12], buf[13], buf[14], buf[15],
        ]) as usize;

        let mut off = 16usize;

        // l_shipdate: row_count × u32
        let sd_bytes = row_count.checked_mul(4)?;
        let sd_end = off.checked_add(sd_bytes)?;
        if sd_end > buf.len() {
            return None;
        }
        let shipdate: Vec<u32> = buf[off..sd_end]
            .chunks_exact(4)
            .map(|c| u32::from_le_bytes([c[0], c[1], c[2], c[3]]))
            .collect();
        off = sd_end;

        // Pad to 8-byte alignment.
        let rem = off % 8;
        if rem != 0 {
            off = off.checked_add(8 - rem)?;
        }

        // Helper: parse one column of u64.
        let col_bytes = row_count.checked_mul(8)?;

        macro_rules! read_u64_col {
            () => {{
                let col_end = off.checked_add(col_bytes)?;
                if col_end > buf.len() {
                    return None;
                }
                let col: Vec<u64> = buf[off..col_end]
                    .chunks_exact(8)
                    .map(|c| {
                        u64::from_le_bytes([c[0], c[1], c[2], c[3], c[4], c[5], c[6], c[7]])
                    })
                    .collect();
                off = col_end;
                col
            }};
        }

        let quantity = read_u64_col!();
        let extendedprice = read_u64_col!();
        let discount = read_u64_col!();

        Some(Dataset {
            row_count,
            shipdate,
            quantity,
            extendedprice,
            discount,
        })
    }
}

// ── Dataset loading (guest binary only) ──────────────────────────────────────

#[cfg(not(test))]
fn load_dataset() -> Option<Dataset> {
    let dir = match open_attached_dir("data") {
        Ok(d) => d,
        Err(e) => {
            serial_println!("tpch_q6: open_attached_dir(\"data\") failed: {:?}", e);
            return None;
        }
    };
    let mut file = match dir.open("/lineitem_q6.bin") {
        Ok(f) => f,
        Err(e) => {
            serial_println!("tpch_q6: open /lineitem_q6.bin failed: {:?}", e);
            return None;
        }
    };
    let size = file.size() as usize;
    let mut buf = vec![0u8; size];
    match file.read(&mut buf) {
        Ok(_) => {}
        Err(e) => {
            serial_println!("tpch_q6: read /lineitem_q6.bin failed: {:?}", e);
            return None;
        }
    }
    match Dataset::from_bytes(&buf) {
        Some(ds) => Some(ds),
        None => {
            serial_println!("tpch_q6: dataset parse failed (bad magic or truncated file)");
            None
        }
    }
}

// ── Fan-out query execution (guest binary only) ───────────────────────────────

/// Execute Q6 with one uThread worker per active vCPU.
///
/// Each worker scans its contiguous row partition and pushes its partial sum
/// into the shared accumulator. The main uThread joins all workers before
/// reducing the partial sums into the final result.
#[cfg(not(test))]
fn execute_q6(dataset: &Arc<Dataset>) -> u128 {
    let n_workers = runtime::capacity().active_vcpus.max(1);
    let row_count = dataset.row_count;

    // Ceiling-divide rows across workers.
    let rows_per_worker = (row_count + n_workers - 1) / n_workers;

    // Shared Vec for collecting partial sums from spawned workers.
    let partial_sums: Arc<Mutex<Vec<u128>>> =
        Arc::new(Mutex::new(Vec::with_capacity(n_workers)));

    let mut handles: Vec<JoinHandle> = Vec::with_capacity(n_workers);

    for w in 0..n_workers {
        let start = w * rows_per_worker;
        if start >= row_count {
            break;
        }
        let end = (start + rows_per_worker).min(row_count);
        let ds = Arc::clone(dataset);
        let sums = Arc::clone(&partial_sums);

        match spawn_closure(Box::new(move || {
            let partial = q6_scan_range(
                &ds.shipdate,
                &ds.quantity,
                &ds.extendedprice,
                &ds.discount,
                start,
                end,
            );
            sums.lock().push(partial);
        })) {
            Ok(handle) => handles.push(handle),
            Err(_) => {
                // Spawn exhausted — run this partition inline to preserve correctness.
                serial_println!(
                    "tpch_q6: spawn_closure failed for worker {}, running inline",
                    w
                );
                let partial = q6_scan_range(
                    &dataset.shipdate,
                    &dataset.quantity,
                    &dataset.extendedprice,
                    &dataset.discount,
                    start,
                    end,
                );
                partial_sums.lock().push(partial);
            }
        }
    }

    // Barrier: join all spawned workers before reading results.
    for handle in handles {
        handle.join();
    }

    // Reduce partial sums (wrapping add — overflow in u128 is physically impossible
    // at SF-1 but wrapping is safer than panicking).
    partial_sums
        .lock()
        .iter()
        .copied()
        .fold(0u128, u128::wrapping_add)
}

// ── TCP recv helper (guest binary only) ──────────────────────────────────────

/// Read exactly `buf.len()` bytes from `stream`. Returns `false` on EOF or error.
#[cfg(not(test))]
fn recv_exact(stream: &hyperflux_fluxos::net::TcpStream, buf: &mut [u8]) -> bool {
    let mut received = 0;
    while received < buf.len() {
        match stream.recv(&mut buf[received..]) {
            Ok(0) => return false,
            Ok(n) => received += n,
            Err(_) => return false,
        }
    }
    true
}

// ── Main (guest binary only) ──────────────────────────────────────────────────

#[cfg(not(test))]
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
            serial_println!("tpch_q6: TcpListener::bind({}) failed: {:?}", LISTEN_PORT, e);
            return;
        }
    };
    serial_println!("tpch_q6: listening on port {}", LISTEN_PORT);

    // ── Accept loop ──────────────────────────────────────────────────────────
    loop {
        let stream = match listener.accept() {
            Ok(s) => s,
            Err(e) => {
                serial_println!("tpch_q6: accept failed: {:?}", e);
                break;
            }
        };
        let submit_tsc = read_tsc_serialized();

        // Read 8-byte request header.
        let mut req_buf = [0u8; 8];
        if !recv_exact(&stream, &mut req_buf) {
            serial_println!("tpch_q6: short or broken request header — dropping");
            drop(stream);
            continue;
        }

        let query_id = u32::from_le_bytes([req_buf[0], req_buf[1], req_buf[2], req_buf[3]]);

        if query_id == SHUTDOWN_SENTINEL {
            serial_println!(
                "tpch_q6: shutdown sentinel (query_id=0x{:04x}) — exiting accept loop",
                query_id
            );
            drop(stream);
            break;
        }

        // ── Execute Q6 ───────────────────────────────────────────────────────
        let exec_start_tsc = read_tsc_serialized();
        let result = execute_q6(&dataset);
        let exec_end_tsc = read_tsc_serialized();

        // ── Build 48-byte reply ───────────────────────────────────────────────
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
        }
        drop(stream);
    }
    // ── /Accept loop ─────────────────────────────────────────────────────────

    listener.close();
    serial_println!("tpch_q6: success");
}

// ── Unit tests ────────────────────────────────────────────────────────────────
//
// Build and run with:
//   cargo test --no-default-features --target x86_64-unknown-linux-gnu
//
// The `--no-default-features` flag prevents `hyperflux-fluxos/alloc-slab` from
// registering a `#[global_allocator]` that would conflict with std's allocator.
// `--target x86_64-unknown-linux-gnu` overrides the `.cargo/config.toml` default
// (x86_64-unknown-none) so the test binary can execute on the host.

#[cfg(test)]
mod tests {
    use super::{
        q6_scan_range, DATE_HI, DATE_LO, DISCOUNT_HI, DISCOUNT_LO, QUANTITY_MAX, YIELD_EVERY,
    };

    /// Basic correctness: 100-row hand-crafted dataset.
    ///
    /// 30 rows pass all four predicates; 70 rows each violate one predicate.
    /// Reference SUM = 30 × (10_000 × 6) = 1_800_000.
    #[test]
    fn test_q6_scan_basic() {
        let mut shipdate = [0u32; 100];
        let mut quantity = [0u64; 100];
        let mut extendedprice = [0u64; 100];
        let mut discount = [0u64; 100];

        // Rows 0..30 — all predicates pass.
        //   shipdate = 9000 ∈ [8766, 9131)
        //   quantity = 1000 < 2400
        //   extendedprice = 10_000 (= 100.00 × 100)
        //   discount = 6 ∈ [5, 7]
        //   contribution per row: 10_000 × 6 = 60_000
        for i in 0..30 {
            shipdate[i] = 9000;
            quantity[i] = 1000;
            extendedprice[i] = 10_000;
            discount[i] = 6;
        }

        // Rows 30..50 — shipdate < DATE_LO → predicate fails.
        for i in 30..50 {
            shipdate[i] = 8000; // 8000 < 8766
            quantity[i] = 1000;
            extendedprice[i] = 10_000;
            discount[i] = 6;
        }

        // Rows 50..70 — quantity >= QUANTITY_MAX → predicate fails.
        for i in 50..70 {
            shipdate[i] = 9000;
            quantity[i] = 3000; // 3000 >= 2400
            extendedprice[i] = 10_000;
            discount[i] = 6;
        }

        // Rows 70..80 — discount < DISCOUNT_LO → predicate fails.
        for i in 70..80 {
            shipdate[i] = 9000;
            quantity[i] = 1000;
            extendedprice[i] = 10_000;
            discount[i] = 4; // 4 < 5
        }

        // Rows 80..90 — discount > DISCOUNT_HI → predicate fails.
        for i in 80..90 {
            shipdate[i] = 9000;
            quantity[i] = 1000;
            extendedprice[i] = 10_000;
            discount[i] = 8; // 8 > 7
        }

        // Rows 90..100 — shipdate >= DATE_HI → predicate fails.
        for i in 90..100 {
            shipdate[i] = 9131; // 9131 = DATE_HI (exclusive upper bound)
            quantity[i] = 1000;
            extendedprice[i] = 10_000;
            discount[i] = 6;
        }

        // Only rows 0..30 pass.  30 × (10_000 × 6) = 1_800_000.
        let expected: u128 = 30 * (10_000u128 * 6u128);
        let result = q6_scan_range(&shipdate, &quantity, &extendedprice, &discount, 0, 100);
        assert_eq!(result, expected, "Q6 basic scan: result mismatch");
    }

    /// Boundary: discount exactly at DISCOUNT_LO and DISCOUNT_HI is inclusive.
    #[test]
    fn test_q6_scan_discount_boundaries() {
        // 4 rows: one below, one at LO, one at HI, one above.
        let shipdate = [9000u32; 4];
        let quantity = [1000u64; 4];
        let extendedprice = [5_000u64; 4]; // 50.00 × 100
        let discount = [
            DISCOUNT_LO - 1, // row 0: fails (4 < 5)
            DISCOUNT_LO,     // row 1: passes (5)
            DISCOUNT_HI,     // row 2: passes (7)
            DISCOUNT_HI + 1, // row 3: fails (8 > 7)
        ];

        // Rows 1 and 2 pass.
        let expected: u128 =
            (5_000u128 * DISCOUNT_LO as u128) + (5_000u128 * DISCOUNT_HI as u128);
        let result = q6_scan_range(&shipdate, &quantity, &extendedprice, &discount, 0, 4);
        assert_eq!(result, expected, "Q6 discount boundary: result mismatch");
    }

    /// Partial range scan: only rows [10, 20) processed.
    #[test]
    fn test_q6_scan_partial_range() {
        let shipdate = [9000u32; 30];
        let quantity = [500u64; 30];
        let extendedprice = [8_000u64; 30]; // 80.00 × 100
        let discount = [6u64; 30]; // all pass

        // Only rows 10..20 scanned → 10 rows × (8_000 × 6) = 480_000.
        let expected: u128 = 10 * (8_000u128 * 6u128);
        let result = q6_scan_range(&shipdate, &quantity, &extendedprice, &discount, 10, 20);
        assert_eq!(result, expected, "Q6 partial range: result mismatch");
    }

    /// Empty range and beyond-end start produce zero.
    #[test]
    fn test_q6_scan_empty_ranges() {
        let shipdate = [9000u32; 10];
        let quantity = [100u64; 10];
        let extendedprice = [1_000u64; 10];
        let discount = [6u64; 10];

        assert_eq!(
            q6_scan_range(&shipdate, &quantity, &extendedprice, &discount, 5, 5),
            0,
            "empty range [5, 5)"
        );
        assert_eq!(
            q6_scan_range(&shipdate, &quantity, &extendedprice, &discount, 10, 20),
            0,
            "start == len"
        );
        assert_eq!(
            q6_scan_range(&shipdate, &quantity, &extendedprice, &discount, 20, 30),
            0,
            "start > len"
        );
    }

    /// YIELD_EVERY must equal 4096: the cooperative-only ablation depends on it.
    #[test]
    fn test_yield_every_value() {
        assert_eq!(
            YIELD_EVERY,
            4096,
            "YIELD_EVERY must be exactly 4096"
        );
    }
}
