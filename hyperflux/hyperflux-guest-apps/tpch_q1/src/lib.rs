//! TPC-H Q1 library — Pricing Summary Report.
//!
//! Exposes the pure scan kernel (`scan_chunk`), dataset type, loader, and
//! fan-out executor so both the host-driven Mode A binary (`tpch_q1`) and the
//! forthcoming guest self-loop binary (`tpch_q1_selfloop`) can share identical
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
//!   `cargo test -p tpch_q1 --target x86_64-unknown-linux-gnu`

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
use alloc::vec::Vec;

#[cfg(not(test))]
use hyperflux_fluxos::fluxos::runtime;
#[cfg(not(test))]
use hyperflux_fluxos::{AttachedDirExt, AttachedFile, open_attached_dir};
#[cfg(not(test))]
use hyperflux_fluxos::{serial_println, spawn_closure};

// ── Constants ─────────────────────────────────────────────────────────────────

/// Q1 predicate: l_shipdate ≤ 1998-09-02 (= 1998-12-01 − 90 days).
/// 1998-12-01 = 10 561 days since Unix epoch; 10 561 − 90 = 10 471.
pub const Q1_SHIPDATE_CUTOFF: u32 = 10_471;

/// Cooperative-yield cadence — yield every this many rows.
///
/// **Must remain a visible literal in this file** (auditability
/// requirement).  Both Mode A and Mode B call the same `scan_chunk`, so the
/// cadence is automatically identical across modes.
pub const YIELD_EVERY: usize = 4096;

/// Number of (returnflag, linestatus) groups in Q1 at SF-1.
pub const N_GROUPS: usize = 4;

// ── AggAccum ──────────────────────────────────────────────────────────────────

/// Per-(returnflag, linestatus) accumulator.
///
/// All monetary/quantity fields use the ×100 integer scale of the binary
/// column files.  The two derived sums store un-divided numerators:
///
/// - `sum_disc_price` = Σ ep × (100 − disc)               [÷ 10 000 → real]
/// - `sum_charge`     = Σ ep × (100 − disc) × (100 + tax) [÷ 1 000 000 → real]
///
/// At SF-1 (~6 M rows per group) both sums fit in `u64`:
///   max disc_price term  = 10^7 × 100 = 10^9  → Σ ≤ 6×10^15 (u64 max 1.8×10^19 ✓)
///   max charge term      = 10^9 × 108 ≈ 10^11 → Σ ≤ 6.5×10^17 ✓
#[derive(Clone, Copy, Default)]
pub struct AggAccum {
    pub sum_qty: u64,
    pub sum_base_price: u64,
    pub sum_disc_price: u64,
    pub sum_charge: u64,
    pub sum_disc: u64,
    pub count: u64,
}

// ── Group mapping ─────────────────────────────────────────────────────────────

/// TPC-H Q1 group keys in the canonical ORDER BY order.
pub const GROUP_KEYS: [(u8, u8); N_GROUPS] =
    [(b'A', b'F'), (b'N', b'F'), (b'N', b'O'), (b'R', b'F')];

/// Map `(returnflag, linestatus)` → slot index in `[AggAccum; N_GROUPS]`.
/// Returns `N_GROUPS` (sentinel) for any row that doesn't match a known group;
/// those rows are silently skipped in the scan loop.
#[inline(always)]
pub fn group_index(rf: u8, ls: u8) -> usize {
    match (rf, ls) {
        (b'A', b'F') => 0,
        (b'N', b'F') => 1,
        (b'N', b'O') => 2,
        (b'R', b'F') => 3,
        _ => N_GROUPS, // sentinel — skip
    }
}

/// Merge `src` into `dst` (additive reduction).
///
/// Public so that out-of-crate callers (e.g., the parallel continuous binary
/// `tpch_q1_continuous`) can reuse the canonical reduction without copying
/// the six-line body. Mirrors the public visibility of [`scan_chunk`].
#[inline]
pub fn merge_into(dst: &mut AggAccum, src: &AggAccum) {
    dst.sum_qty += src.sum_qty;
    dst.sum_base_price += src.sum_base_price;
    dst.sum_disc_price += src.sum_disc_price;
    dst.sum_charge += src.sum_charge;
    dst.sum_disc += src.sum_disc;
    dst.count += src.count;
}

// ── Dataset ───────────────────────────────────────────────────────────────────

/// In-guest copy of the lineitem columns required by Q1 and Q6.
pub struct Dataset {
    pub rows: usize,
    pub returnflag: Vec<u8>,     // ASCII: 'A'=65, 'N'=78, 'R'=82
    pub linestatus: Vec<u8>,     // ASCII: 'F'=70, 'O'=79
    pub quantity: Vec<u64>,      // ×100 scaled
    pub extendedprice: Vec<u64>, // ×100 scaled
    pub discount: Vec<u64>,      // ×100 scaled (0..10 → 0%..10%)
    pub tax: Vec<u64>,           // ×100 scaled (0..8  → 0%..8%)
    pub shipdate: Vec<u32>,      // days since Unix epoch 1970-01-01
}

// ── Dataset loading (guest-runtime only) ──────────────────────────────────────

#[cfg(not(test))]
fn read_u8_col(f: &mut AttachedFile) -> Vec<u8> {
    let n = f.size() as usize;
    let mut buf = alloc::vec![0u8; n];
    f.read(&mut buf).expect("read u8 col");
    buf
}

#[cfg(not(test))]
fn read_u64_col(f: &mut AttachedFile) -> Vec<u64> {
    let n = (f.size() as usize) / 8;
    let mut raw = alloc::vec![0u8; n * 8];
    f.read(&mut raw).expect("read u64 col");
    let mut out = Vec::with_capacity(n);
    for i in 0..n {
        let b: [u8; 8] = raw[i * 8..i * 8 + 8].try_into().unwrap();
        out.push(u64::from_le_bytes(b));
    }
    out
}

#[cfg(not(test))]
fn read_u32_col(f: &mut AttachedFile) -> Vec<u32> {
    let n = (f.size() as usize) / 4;
    let mut raw = alloc::vec![0u8; n * 4];
    f.read(&mut raw).expect("read u32 col");
    let mut out = Vec::with_capacity(n);
    for i in 0..n {
        let b: [u8; 4] = raw[i * 4..i * 4 + 4].try_into().unwrap();
        out.push(u32::from_le_bytes(b));
    }
    out
}

/// Load the Q1 dataset from the host-attached "data" directory.
#[cfg(not(test))]
pub fn load_dataset() -> Dataset {
    let dir = open_attached_dir("data").expect("open attached_dir 'data'");

    let returnflag = read_u8_col(&mut dir.open("/l_returnflag.bin").expect("l_returnflag.bin"));
    let linestatus = read_u8_col(&mut dir.open("/l_linestatus.bin").expect("l_linestatus.bin"));
    let quantity = read_u64_col(&mut dir.open("/l_quantity.bin").expect("l_quantity.bin"));
    let extendedprice = read_u64_col(
        &mut dir
            .open("/l_extendedprice.bin")
            .expect("l_extendedprice.bin"),
    );
    let discount = read_u64_col(&mut dir.open("/l_discount.bin").expect("l_discount.bin"));
    let tax = read_u64_col(&mut dir.open("/l_tax.bin").expect("l_tax.bin"));
    let shipdate = read_u32_col(&mut dir.open("/l_shipdate.bin").expect("l_shipdate.bin"));

    let rows = returnflag.len();
    serial_println!("tpch_q1: dataset loaded: {} rows", rows);
    Dataset {
        rows,
        returnflag,
        linestatus,
        quantity,
        extendedprice,
        discount,
        tax,
        shipdate,
    }
}

// ── Q1 scan ───────────────────────────────────────────────────────────────────

/// Scan `ds.rows[start..end]` and return per-group partial aggregates.
///
/// **Cooperative-yield invariant:** `yield_now()` is called once
/// for every `YIELD_EVERY` rows processed in the guest binary (omitted only
/// in the test build via `#[cfg(not(test))]`).  This ensures the FluxOS
/// scheduler can park this donor uThread during a harvest window within a
/// bounded latency.  Violating this invariant breaks the cooperative-only row
/// of the ablation results.
pub fn scan_chunk(ds: &Dataset, start: usize, end: usize) -> [AggAccum; N_GROUPS] {
    let mut acc = [AggAccum::default(); N_GROUPS];

    let mut row = start;
    while row < end {
        // Mandatory cooperative yield every YIELD_EVERY rows.
        // Omitted in test builds so the host test harness links normally.
        if row != start && (row - start) % YIELD_EVERY == 0 {
            #[cfg(not(test))]
            hyperflux_fluxos::yield_now();
        }

        // Q1 predicate: shipdate ≤ cutoff.
        if ds.shipdate[row] <= Q1_SHIPDATE_CUTOFF {
            let g = group_index(ds.returnflag[row], ds.linestatus[row]);
            if g < N_GROUPS {
                let ep = ds.extendedprice[row];
                let qty = ds.quantity[row];
                let disc = ds.discount[row]; // ×100; TPC-H range 0..10
                let tax = ds.tax[row]; // ×100; TPC-H range 0..8

                // disc_factor = (100 − disc) is always ≥ 90 for valid TPC-H data.
                let disc_factor = 100u64.wrapping_sub(disc);
                let tax_factor = 100u64.wrapping_add(tax);

                acc[g].sum_qty += qty;
                acc[g].sum_base_price += ep;
                acc[g].sum_disc_price += ep * disc_factor;
                acc[g].sum_charge += ep * disc_factor * tax_factor;
                acc[g].sum_disc += disc;
                acc[g].count += 1;
            }
        }

        row += 1;
    }
    acc
}

// ── Parallel Q1 execution (guest-runtime only) ────────────────────────────────

/// Run Q1 with intra-query parallelism across all active vCPUs.
///
/// Fan-out model: one `spawn_closure` uThread per active vCPU, each scanning
/// an equal row chunk.  A `JoinHandle::join()` barrier collects all partial
/// results before the merge pass.
#[cfg(not(test))]
pub fn execute_q1(ds: &Arc<Dataset>) -> [AggAccum; N_GROUPS] {
    let n_workers = runtime::capacity().active_vcpus.max(1);
    let rows_per_worker = (ds.rows + n_workers - 1) / n_workers;

    // Allocate per-worker result slots on the heap.
    let mut slots: Vec<[AggAccum; N_GROUPS]> = (0..n_workers)
        .map(|_| [AggAccum::default(); N_GROUPS])
        .collect();

    let mut handles: Vec<hyperflux_fluxos::JoinHandle> = Vec::with_capacity(n_workers);

    for i in 0..n_workers {
        let slot_ptr = &mut slots[i] as *mut [AggAccum; N_GROUPS] as usize;
        let start = i * rows_per_worker;
        let end = core::cmp::min(start + rows_per_worker, ds.rows);
        let ds_clone = Arc::clone(ds);

        let handle = spawn_closure(Box::new(move || {
            let partial = scan_chunk(&*ds_clone, start, end);
            // Safety: slot_ptr is exclusive to this closure; join() below is
            // the ordering barrier — no aliasing possible.
            unsafe {
                *(slot_ptr as *mut [AggAccum; N_GROUPS]) = partial;
            }
        }))
        .expect("spawn_closure failed");

        handles.push(handle);
    }

    // Barrier: wait for all workers to finish.
    for h in handles {
        h.join();
    }

    // Merge partial results.
    let mut result = [AggAccum::default(); N_GROUPS];
    for slot in &slots {
        for g in 0..N_GROUPS {
            merge_into(&mut result[g], &slot[g]);
        }
    }
    result
}

// ── Unit tests ────────────────────────────────────────────────────────────────
//
// These tests exercise `scan_chunk` directly against hand-crafted column data
// and assert `[AggAccum; N_GROUPS]` matches hand-computed reference values.
//
// NOTE: compiled only under `#[cfg(test)]`; not included in the bare-metal
// release binary.  Running them requires a host-target build:
//   cargo test -p tpch_q1 --target x86_64-unknown-linux-gnu

#[cfg(test)]
mod tests {
    use super::*;

    fn make_dataset(
        rf: &[u8],
        ls: &[u8],
        qty: &[u64],
        ep: &[u64],
        disc: &[u64],
        tax: &[u64],
        sd: &[u32],
    ) -> Dataset {
        let rows = rf.len();
        Dataset {
            rows,
            returnflag: rf.to_vec(),
            linestatus: ls.to_vec(),
            quantity: qty.to_vec(),
            extendedprice: ep.to_vec(),
            discount: disc.to_vec(),
            tax: tax.to_vec(),
            shipdate: sd.to_vec(),
        }
    }

    /// Two rows below the shipdate cutoff in different groups; one row above
    /// the cutoff (should be excluded).  Verifies group routing and predicate.
    ///
    /// Row 0: (A,F), sd=8000 (<= 10471), qty=100, ep=1000, disc=5, tax=4
    /// Row 1: (R,F), sd=9000 (<= 10471), qty=200, ep=2000, disc=10, tax=6
    /// Row 2: (A,F), sd=20000 (> 10471) → excluded
    #[test]
    fn scan_two_groups_one_excluded() {
        let ds = make_dataset(
            &[b'A', b'R', b'A'],
            &[b'F', b'F', b'F'],
            &[100, 200, 300],
            &[1000, 2000, 3000],
            &[5, 10, 5],
            &[4, 6, 4],
            &[8000, 9000, 20000],
        );
        let result = scan_chunk(&ds, 0, 3);

        // Group 0 (A,F): only row 0
        let g0 = &result[0];
        assert_eq!(g0.count, 1, "group A/F count");
        assert_eq!(g0.sum_qty, 100, "group A/F sum_qty");
        assert_eq!(g0.sum_base_price, 1000, "group A/F sum_base");
        assert_eq!(g0.sum_disc_price, 1000 * (100 - 5), "group A/F disc_price");
        assert_eq!(
            g0.sum_charge,
            1000 * (100 - 5) * (100 + 4),
            "group A/F charge"
        );
        assert_eq!(g0.sum_disc, 5, "group A/F sum_disc");

        // Group 3 (R,F): only row 1
        let g3 = &result[3];
        assert_eq!(g3.count, 1, "group R/F count");
        assert_eq!(g3.sum_qty, 200, "group R/F sum_qty");
        assert_eq!(g3.sum_base_price, 2000, "group R/F sum_base");
        assert_eq!(g3.sum_disc_price, 2000 * (100 - 10), "group R/F disc_price");
        assert_eq!(
            g3.sum_charge,
            2000 * (100 - 10) * (100 + 6),
            "group R/F charge"
        );
        assert_eq!(g3.sum_disc, 10, "group R/F sum_disc");

        // Groups 1 (N,F) and 2 (N,O): no qualifying rows
        assert_eq!(result[1].count, 0, "group N/F should be empty");
        assert_eq!(result[2].count, 0, "group N/O should be empty");
    }

    /// Build a deterministic synthetic lineitem dataset of `rows` records
    /// covering all four Q1 groups.
    ///
    /// Uses a tiny linear-congruential generator (no external dep) so values
    /// are reproducible and don't pull in the `rand` crate. All numeric
    /// columns are kept comfortably within u64 range under the standard
    /// Q1 sum bound for any `rows ≤ 100_000`.
    fn make_synthetic_tpch_dataset(rows: usize) -> Dataset {
        // 32-bit LCG (Numerical Recipes constants).
        let mut state: u32 = 0x1234_5678;
        let mut next = || -> u32 {
            state = state.wrapping_mul(1_664_525).wrapping_add(1_013_904_223);
            state
        };

        let mut returnflag = Vec::with_capacity(rows);
        let mut linestatus = Vec::with_capacity(rows);
        let mut quantity = Vec::with_capacity(rows);
        let mut extendedprice = Vec::with_capacity(rows);
        let mut discount = Vec::with_capacity(rows);
        let mut tax = Vec::with_capacity(rows);
        let mut shipdate = Vec::with_capacity(rows);

        for _ in 0..rows {
            // Cycle through the 4 valid groups so each appears uniformly.
            let g = (next() % N_GROUPS as u32) as usize;
            let (rf, ls) = GROUP_KEYS[g];
            returnflag.push(rf);
            linestatus.push(ls);

            // qty: 1..=50 (TPC-H DBGEN range), scaled ×100 → 100..=5000.
            quantity.push((next() % 50 + 1) as u64 * 100);
            // ep: 900..=104_949, scaled ×100 → 90_000..=10_494_900.
            extendedprice.push(((next() % 104_050 + 900) as u64) * 100);
            // disc: 0..=10 (×100 scale already in source units).
            discount.push((next() % 11) as u64);
            // tax: 0..=8.
            tax.push((next() % 9) as u64);
            // shipdate: split half above / half below cutoff so the predicate
            // exercises both branches — required to confirm partitioning
            // doesn't accidentally drop rows on the boundary.
            let sd = if next() % 2 == 0 {
                Q1_SHIPDATE_CUTOFF.saturating_sub(next() % 5_000)
            } else {
                Q1_SHIPDATE_CUTOFF + 1 + (next() % 5_000)
            };
            shipdate.push(sd);
        }

        Dataset {
            rows,
            returnflag,
            linestatus,
            quantity,
            extendedprice,
            discount,
            tax,
            shipdate,
        }
    }

    /// Partition invariant: scanning the dataset in N disjoint partitions and
    /// merging the per-partition partials must yield the same per-group
    /// aggregate as a single full-dataset scan.
    ///
    /// This is the correctness witness that protects the new
    /// `tpch_q1_continuous` binary's partition+merge fan-out from regressions:
    /// if `merge_into` ever loses associativity for a field, or if
    /// `scan_chunk` mishandles the `[start, end)` boundary, this test fails
    /// before the binary even ships.
    #[test]
    fn partition_and_merge_equals_full_scan() {
        let ds = make_synthetic_tpch_dataset(10_000);
        let full = scan_chunk(&ds, 0, ds.rows);

        for &n_workers in &[1usize, 2, 4, 8] {
            let rows_per = ds.rows.div_ceil(n_workers);
            let mut partials: Vec<[AggAccum; N_GROUPS]> =
                vec![[AggAccum::default(); N_GROUPS]; n_workers];
            for i in 0..n_workers {
                let start = i * rows_per;
                let end = core::cmp::min(start + rows_per, ds.rows);
                partials[i] = scan_chunk(&ds, start, end);
            }

            let mut merged = [AggAccum::default(); N_GROUPS];
            for p in &partials {
                for g in 0..N_GROUPS {
                    merge_into(&mut merged[g], &p[g]);
                }
            }

            for g in 0..N_GROUPS {
                assert_eq!(
                    merged[g].sum_qty, full[g].sum_qty,
                    "n_workers={} group {} sum_qty mismatch",
                    n_workers, g
                );
                assert_eq!(
                    merged[g].sum_base_price, full[g].sum_base_price,
                    "n_workers={} group {} sum_base_price mismatch",
                    n_workers, g
                );
                assert_eq!(
                    merged[g].sum_disc_price, full[g].sum_disc_price,
                    "n_workers={} group {} sum_disc_price mismatch",
                    n_workers, g
                );
                assert_eq!(
                    merged[g].sum_charge, full[g].sum_charge,
                    "n_workers={} group {} sum_charge mismatch",
                    n_workers, g
                );
                assert_eq!(
                    merged[g].sum_disc, full[g].sum_disc,
                    "n_workers={} group {} sum_disc mismatch",
                    n_workers, g
                );
                assert_eq!(
                    merged[g].count, full[g].count,
                    "n_workers={} group {} count mismatch",
                    n_workers, g
                );
            }
        }
    }

    /// Multiple rows in the same group accumulate independently.
    ///
    /// Row 0: (N,O), sd=8000, qty=100, ep=500, disc=3, tax=2
    /// Row 1: (N,O), sd=9000, qty=200, ep=800, disc=7, tax=5
    #[test]
    fn scan_accumulation_same_group() {
        let ds = make_dataset(
            &[b'N', b'N'],
            &[b'O', b'O'],
            &[100, 200],
            &[500, 800],
            &[3, 7],
            &[2, 5],
            &[8000, 9000],
        );
        let result = scan_chunk(&ds, 0, 2);

        let g = &result[2]; // (N,O) = index 2
        assert_eq!(g.count, 2, "count");
        assert_eq!(g.sum_qty, 300, "sum_qty");
        assert_eq!(g.sum_base_price, 1300, "sum_base_price");
        assert_eq!(
            g.sum_disc_price,
            500 * (100 - 3) + 800 * (100 - 7),
            "sum_disc_price"
        );
        assert_eq!(
            g.sum_charge,
            500 * (100 - 3) * (100 + 2) + 800 * (100 - 7) * (100 + 5),
            "sum_charge"
        );
        assert_eq!(g.sum_disc, 3 + 7, "sum_disc");
    }
}
