//! TPC-H Q6 library — forecasting revenue change.
//!
//! Exposes the pure scan kernel (`q6_scan_range`), dataset type, loader, and
//! fan-out executor so both the host-driven Mode A binary (`tpch_q6`) and the
//! forthcoming guest self-loop binary (`tpch_q6_selfloop`) can share identical
//! logic with zero duplication.
//!
//! ## no_std compatibility
//!
//! This crate is `no_std` when compiled as a guest binary.  In test mode the
//! compiler uses the host std library so the test harness can link normally.
//!
//! ## Unit tests
//!
//! Run with:
//!   `cargo test -p tpch_q6 --target x86_64-unknown-linux-gnu`

#![cfg_attr(not(test), no_std)]

// `alloc` is needed for Vec/Arc/Box in the guest binary.
// In test mode std already provides alloc implicitly.
#[cfg(not(test))]
extern crate alloc;

// ── Guest-runtime imports (not available in test builds) ─────────────────────

#[cfg(not(test))]
use alloc::boxed::Box;
#[cfg(not(test))]
pub use alloc::sync::Arc;
#[cfg(not(test))]
use alloc::vec;
#[cfg(not(test))]
use alloc::vec::Vec;

#[cfg(not(test))]
use hyperflux_fluxos::fluxos::runtime;
#[cfg(not(test))]
use hyperflux_fluxos::sync::Mutex;
#[cfg(not(test))]
use hyperflux_fluxos::thread::JoinHandle;
#[cfg(not(test))]
use hyperflux_fluxos::{open_attached_dir, AttachedDirExt};
#[cfg(not(test))]
use hyperflux_fluxos::{serial_println, spawn_closure};

// ── Constants ─────────────────────────────────────────────────────────────────

/// Rows scanned per cooperative yield.
///
/// MANDATORY: must be present unconditionally in the guest binary
/// scan loop. Without this, the cooperative-only ablation silently
/// fails — the park-ack timeout is never satisfied.
pub const YIELD_EVERY: usize = 4096;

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
pub const DATE_LO: u32 = 8766;
/// 1995-01-01 as days since 1970-01-01 (exclusive upper bound).
pub const DATE_HI: u32 = 9131;
/// 0.05 × 100
pub const DISCOUNT_LO: u64 = 5;
/// 0.07 × 100
pub const DISCOUNT_HI: u64 = 7;
/// 24 × 100 (quantity < 24 means stored_quantity < 2400)
pub const QUANTITY_MAX: u64 = 2400;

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
pub fn q6_scan_range(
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

// ── Dataset ───────────────────────────────────────────────────────────────────

#[cfg(not(test))]
pub struct Dataset {
    pub row_count: usize,
    pub shipdate: Vec<u32>,
    pub quantity: Vec<u64>,
    pub extendedprice: Vec<u64>,
    pub discount: Vec<u64>,
}

// ── Dataset loading ───────────────────────────────────────────────────────────
//
// Reads the canonical per-column layout from `eval/tpch/` (same convention as
// Q1). Each column is its own file under the attached "data" dir:
//   /l_shipdate.bin      — [u32 LE; row_count] days since 1970-01-01
//   /l_quantity.bin      — [u64 LE; row_count] ×100-scaled
//   /l_extendedprice.bin — [u64 LE; row_count] ×100-scaled
//   /l_discount.bin      — [u64 LE; row_count] ×100-scaled

#[cfg(not(test))]
pub fn load_dataset() -> Option<Dataset> {
    let dir = match open_attached_dir("data") {
        Ok(d) => d,
        Err(e) => {
            serial_println!("tpch_q6: open_attached_dir(\"data\") failed: {:?}", e);
            return None;
        }
    };

    macro_rules! read_col {
        ($path:literal, $elem:ty, $parse:expr) => {{
            let mut f = match dir.open($path) {
                Ok(f) => f,
                Err(e) => {
                    serial_println!("tpch_q6: open {} failed: {:?}", $path, e);
                    return None;
                }
            };
            let size_bytes = f.size() as usize;
            let elem_size = core::mem::size_of::<$elem>();
            if size_bytes % elem_size != 0 {
                serial_println!(
                    "tpch_q6: {} size {} is not a multiple of {}",
                    $path,
                    size_bytes,
                    elem_size
                );
                return None;
            }
            let mut raw = vec![0u8; size_bytes];
            if let Err(e) = f.read(&mut raw) {
                serial_println!("tpch_q6: read {} failed: {:?}", $path, e);
                return None;
            }
            let out: Vec<$elem> = raw.chunks_exact(elem_size).map($parse).collect();
            out
        }};
    }

    let shipdate: Vec<u32> = read_col!(
        "/l_shipdate.bin",
        u32,
        |c: &[u8]| u32::from_le_bytes([c[0], c[1], c[2], c[3]])
    );
    let quantity: Vec<u64> = read_col!(
        "/l_quantity.bin",
        u64,
        |c: &[u8]| u64::from_le_bytes([c[0], c[1], c[2], c[3], c[4], c[5], c[6], c[7]])
    );
    let extendedprice: Vec<u64> = read_col!(
        "/l_extendedprice.bin",
        u64,
        |c: &[u8]| u64::from_le_bytes([c[0], c[1], c[2], c[3], c[4], c[5], c[6], c[7]])
    );
    let discount: Vec<u64> = read_col!(
        "/l_discount.bin",
        u64,
        |c: &[u8]| u64::from_le_bytes([c[0], c[1], c[2], c[3], c[4], c[5], c[6], c[7]])
    );

    let row_count = shipdate.len();
    if quantity.len() != row_count
        || extendedprice.len() != row_count
        || discount.len() != row_count
    {
        serial_println!(
            "tpch_q6: column row counts differ: sd={} qty={} ep={} disc={}",
            row_count,
            quantity.len(),
            extendedprice.len(),
            discount.len()
        );
        return None;
    }

    serial_println!("tpch_q6: dataset loaded: {} rows", row_count);
    Some(Dataset { row_count, shipdate, quantity, extendedprice, discount })
}

// ── Fan-out query execution ───────────────────────────────────────────────────

/// Execute Q6 with one uThread worker per active vCPU.
///
/// Each worker scans its contiguous row partition and pushes its partial sum
/// into the shared accumulator. The main uThread joins all workers before
/// reducing the partial sums into the final result.
#[cfg(not(test))]
pub fn execute_q6(dataset: &Arc<Dataset>) -> u128 {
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

// ── Unit tests ────────────────────────────────────────────────────────────────
//
// Build and run with:
//   cargo test -p tpch_q6 --target x86_64-unknown-linux-gnu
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
