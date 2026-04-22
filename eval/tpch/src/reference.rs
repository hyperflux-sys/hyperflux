//! Reference implementations of TPC-H Q1 and Q6 for host-side correctness checks.
//!
//! These functions compute the canonical Q1/Q6 answers against the same binary
//! column files the guest apps read, using identical predicates and aggregates.
//! Used in VMM smoke tests to assert byte-exact guest-vs-host result match.
//!
//! ## Usage (post-unblock wiring)
//!
//! 1. Add `pub mod reference;` to `eval/tpch/src/lib.rs` (and add a `[lib]`
//!    section to `eval/tpch/Cargo.toml`).
//! 2. Add `tpch-dataset-gen = { path = "../../eval/tpch" }` as a dev-dependency
//!    in `hyperflux/hyperflux-vmm/Cargo.toml`.
//! 3. Import in smoke tests: `use tpch_dataset_gen::reference::{...};`
//!
//! Alternatively, inline the function bodies directly into the test files
//! (both approaches are equivalent; inline avoids the cross-workspace dep).
//!
//! ## NOT COMPILED until wired in
//!
//! This file is a draft only — it is NOT included in any `mod` chain yet.
//! Do NOT add `mod reference;` to `main.rs`.

use std::fs;
use std::io;
use std::path::Path;

// ── Column data ───────────────────────────────────────────────────────────────

/// All lineitem columns loaded from a smoke fixture directory.
///
/// Field encoding matches the binary layout written by `generate_dummy`:
/// - `returnflag`/`linestatus`: raw ASCII bytes ('A'=65, 'N'=78, 'R'=82 / 'F'=70, 'O'=79)
/// - `quantity`, `extendedprice`, `discount`, `tax`: ×100 scaled integers (u64)
/// - `shipdate`: days since Unix epoch 1970-01-01 (u32)
pub struct TpchColumns {
    pub rows:          usize,
    pub returnflag:    Vec<u8>,
    pub linestatus:    Vec<u8>,
    pub quantity:      Vec<u64>,
    pub extendedprice: Vec<u64>,
    pub discount:      Vec<u64>,
    pub tax:           Vec<u64>,
    pub shipdate:      Vec<u32>,
}

// ── Q1 reference ─────────────────────────────────────────────────────────────

/// Per-(returnflag, linestatus) aggregate accumulator.
///
/// Byte layout matches the Q1 guest wire reply `AggAccum` (see Q1 guest `main.rs`).
/// All fields are additive — merge by summing.
#[derive(Clone, Copy, Default, Debug, PartialEq, Eq)]
pub struct AggAccum {
    pub sum_qty:        u64,
    pub sum_base_price: u64,
    /// Σ extendedprice × (100 − discount)   [÷ 10 000 → real disc_price]
    pub sum_disc_price: u64,
    /// Σ extendedprice × (100 − discount) × (100 + tax)  [÷ 1 000 000 → real charge]
    pub sum_charge:     u64,
    pub sum_disc:       u64,
    pub count:          u64,
}

/// Q1 group keys in canonical ORDER BY (returnflag, linestatus) order.
pub const GROUP_KEYS: [(u8, u8); 4] = [
    (b'A', b'F'),
    (b'N', b'F'),
    (b'N', b'O'),
    (b'R', b'F'),
];

fn group_index(rf: u8, ls: u8) -> usize {
    match (rf, ls) {
        (b'A', b'F') => 0,
        (b'N', b'F') => 1,
        (b'N', b'O') => 2,
        (b'R', b'F') => 3,
        _            => 4, // sentinel — unknown group, skip row
    }
}

/// Q1 predicate: l_shipdate ≤ 1998-09-02.
/// 1998-12-01 = 10 561 days since epoch; 10 561 − 90 = 10 471.
const Q1_SHIPDATE_CUTOFF: u32 = 10_471;

/// Host-side Q1 reference computation.
///
/// Applies the same predicate and aggregate as the Q1 guest `scan_chunk` loop:
/// - Predicate: `shipdate ≤ Q1_SHIPDATE_CUTOFF`
/// - Groups: `(returnflag, linestatus)` → slot via `group_index`
/// - Accumulators: identical wrapping arithmetic as the guest
///
/// Returns `[AggAccum; 4]` in `GROUP_KEYS` order.  Byte-exact match against
/// the guest reply's merged `[AggAccum; N_GROUPS]` is the correctness gate.
pub fn q1_reference(cols: &TpchColumns) -> [AggAccum; 4] {
    let mut acc = [AggAccum::default(); 4];
    for i in 0..cols.rows {
        if cols.shipdate[i] <= Q1_SHIPDATE_CUTOFF {
            let g = group_index(cols.returnflag[i], cols.linestatus[i]);
            if g < 4 {
                let ep   = cols.extendedprice[i];
                let qty  = cols.quantity[i];
                let disc = cols.discount[i];
                let tax  = cols.tax[i];
                // Mirror the guest's wrapping arithmetic exactly.
                let disc_factor = 100u64.wrapping_sub(disc);
                let tax_factor  = 100u64.wrapping_add(tax);
                acc[g].sum_qty        += qty;
                acc[g].sum_base_price += ep;
                acc[g].sum_disc_price += ep.wrapping_mul(disc_factor);
                acc[g].sum_charge     += ep.wrapping_mul(disc_factor).wrapping_mul(tax_factor);
                acc[g].sum_disc       += disc;
                acc[g].count          += 1;
            }
        }
    }
    acc
}

// ── Q6 reference ─────────────────────────────────────────────────────────────

/// 1994-01-01 as days since 1970-01-01.
const Q6_DATE_LO: u32 = 8766;
/// 1995-01-01 as days since 1970-01-01 (exclusive upper bound).
const Q6_DATE_HI: u32 = 9131;
/// 0.05 × 100
const Q6_DISCOUNT_LO: u64 = 5;
/// 0.07 × 100
const Q6_DISCOUNT_HI: u64 = 7;
/// 24 × 100 (l_quantity < 24 → stored_quantity < 2400)
const Q6_QUANTITY_MAX: u64 = 2400;

/// Host-side Q6 reference computation.
///
/// Applies the same four predicates and accumulates
/// `SUM(extendedprice × discount)` exactly as the Q6 guest `q6_scan_range`.
///
/// Returns `u128`.  Byte-exact match against the guest reply's
/// `result_lo | (result_hi << 64)` is the correctness gate.
pub fn q6_reference(cols: &TpchColumns) -> u128 {
    let mut sum: u128 = 0;
    for i in 0..cols.rows {
        let sd   = cols.shipdate[i];
        let qty  = cols.quantity[i];
        let ep   = cols.extendedprice[i];
        let disc = cols.discount[i];
        if sd  >= Q6_DATE_LO
            && sd  <  Q6_DATE_HI
            && disc >= Q6_DISCOUNT_LO
            && disc <= Q6_DISCOUNT_HI
            && qty  <  Q6_QUANTITY_MAX
        {
            sum += (ep as u128) * (disc as u128);
        }
    }
    sum
}

// ── Column loader ─────────────────────────────────────────────────────────────

/// Load all lineitem columns from the separate binary column files in `dir`.
///
/// Files must have been written by the dummy generator (`generate_dummy` +
/// `write_columns` from `eval/tpch/src/main.rs`).  All are little-endian.
pub fn load_columns(dir: &Path) -> io::Result<TpchColumns> {
    let returnflag    = fs::read(dir.join("l_returnflag.bin"))?;
    let linestatus    = fs::read(dir.join("l_linestatus.bin"))?;
    let q_raw         = fs::read(dir.join("l_quantity.bin"))?;
    let ep_raw        = fs::read(dir.join("l_extendedprice.bin"))?;
    let disc_raw      = fs::read(dir.join("l_discount.bin"))?;
    let tax_raw       = fs::read(dir.join("l_tax.bin"))?;
    let sd_raw        = fs::read(dir.join("l_shipdate.bin"))?;

    let rows = returnflag.len();

    fn read_u64_col(raw: Vec<u8>) -> Vec<u64> {
        raw.chunks_exact(8)
           .map(|c| u64::from_le_bytes(c.try_into().unwrap()))
           .collect()
    }
    fn read_u32_col(raw: Vec<u8>) -> Vec<u32> {
        raw.chunks_exact(4)
           .map(|c| u32::from_le_bytes(c.try_into().unwrap()))
           .collect()
    }

    Ok(TpchColumns {
        rows,
        returnflag,
        linestatus,
        quantity:      read_u64_col(q_raw),
        extendedprice: read_u64_col(ep_raw),
        discount:      read_u64_col(disc_raw),
        tax:           read_u64_col(tax_raw),
        shipdate:      read_u32_col(sd_raw),
    })
}
