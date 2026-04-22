//! TPC-H Q1 — Pricing Summary Report
//!
//! Implements TPC-H Query 1 as a FluxOS guest app.  The query scans the
//! `lineitem` table (loaded at boot from the host-attached "data" directory)
//! and computes per-(returnflag, linestatus) aggregates for all rows where
//! `l_shipdate <= 1998-09-02` (= 1998-12-01 minus 90 days).
//!
//! ## Architecture
//!
//! - `main()`: load dataset from attached_dir, then enter TCP accept loop.
//! - Per query: fan out to `active_vcpus` uThreads via `spawn_closure`, each
//!   scanning a row chunk; collect via `JoinHandle::join()` barrier; merge
//!   partial `[AggAccum; N_GROUPS]`; reply to host driver.
//! - `YIELD_EVERY = 4096`: mandatory cooperative-yield cadence.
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

use alloc::boxed::Box;
use alloc::vec::Vec;

use hyperflux_fluxos::fluxos::experimental::read_tsc_serialized;
use hyperflux_fluxos::fluxos::runtime;
use hyperflux_fluxos::net::TcpListener;
use hyperflux_fluxos::{open_attached_dir, AttachedDirExt, AttachedFile};
use hyperflux_fluxos::{serial_println, spawn_closure, yield_now};

hyperflux_fluxos::entry!(main);

// ── Constants ─────────────────────────────────────────────────────────────────

/// TCP port Q1 listens on.
const Q1_PORT: u16 = 9091;
const LISTEN_BACKLOG: u32 = 4;

/// Shutdown sentinel: query_id = 0xFFFF breaks the accept loop.
const QUERY_SHUTDOWN: u32 = 0xFFFF;

/// Q1 predicate: l_shipdate ≤ 1998-09-02 (= 1998-12-01 − 90 days).
/// 1998-12-01 = 10 561 days since Unix epoch; 10 561 − 90 = 10 471.
const Q1_SHIPDATE_CUTOFF: u32 = 10_471;

/// Cooperative-yield cadence — yield every this many rows.
const YIELD_EVERY: usize = 4096;

/// Number of (returnflag, linestatus) groups in Q1 at SF-1.
const N_GROUPS: usize = 4;

/// Reply buffer size in bytes (fixed; see module doc for layout).
const REPLY_LEN: usize = 264;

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
struct AggAccum {
    sum_qty:        u64,
    sum_base_price: u64,
    sum_disc_price: u64,
    sum_charge:     u64,
    sum_disc:       u64,
    count:          u64,
}

// ── Group mapping ─────────────────────────────────────────────────────────────

/// TPC-H Q1 group keys in the canonical ORDER BY order.
const GROUP_KEYS: [(u8, u8); N_GROUPS] = [
    (b'A', b'F'),
    (b'N', b'F'),
    (b'N', b'O'),
    (b'R', b'F'),
];

/// Map `(returnflag, linestatus)` → slot index in `[AggAccum; N_GROUPS]`.
/// Returns `N_GROUPS` (sentinel) for any row that doesn't match a known group;
/// those rows are silently skipped in the scan loop.
#[inline(always)]
fn group_index(rf: u8, ls: u8) -> usize {
    match (rf, ls) {
        (b'A', b'F') => 0,
        (b'N', b'F') => 1,
        (b'N', b'O') => 2,
        (b'R', b'F') => 3,
        _            => N_GROUPS, // sentinel — skip
    }
}

/// Merge `src` into `dst` (additive reduction).
#[inline]
fn merge_into(dst: &mut AggAccum, src: &AggAccum) {
    dst.sum_qty        += src.sum_qty;
    dst.sum_base_price += src.sum_base_price;
    dst.sum_disc_price += src.sum_disc_price;
    dst.sum_charge     += src.sum_charge;
    dst.sum_disc       += src.sum_disc;
    dst.count          += src.count;
}

// ── Dataset ───────────────────────────────────────────────────────────────────

/// In-guest copy of the lineitem columns required by Q1 and Q6.
struct Dataset {
    rows:          usize,
    returnflag:    Vec<u8>,  // ASCII: 'A'=65, 'N'=78, 'R'=82
    linestatus:    Vec<u8>,  // ASCII: 'F'=70, 'O'=79
    quantity:      Vec<u64>, // ×100 scaled
    extendedprice: Vec<u64>, // ×100 scaled
    discount:      Vec<u64>, // ×100 scaled (0..10 → 0%..10%)
    tax:           Vec<u64>, // ×100 scaled (0..8  → 0%..8%)
    shipdate:      Vec<u32>, // days since Unix epoch 1970-01-01
}

fn read_u8_col(f: &mut AttachedFile) -> Vec<u8> {
    let n = f.size() as usize;
    let mut buf = alloc::vec![0u8; n];
    f.read(&mut buf).expect("read u8 col");
    buf
}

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

fn load_dataset() -> Dataset {
    let dir = open_attached_dir("data").expect("open attached_dir 'data'");

    let returnflag    = read_u8_col (&mut dir.open("/l_returnflag.bin")   .expect("l_returnflag.bin"));
    let linestatus    = read_u8_col (&mut dir.open("/l_linestatus.bin")   .expect("l_linestatus.bin"));
    let quantity      = read_u64_col(&mut dir.open("/l_quantity.bin")     .expect("l_quantity.bin"));
    let extendedprice = read_u64_col(&mut dir.open("/l_extendedprice.bin").expect("l_extendedprice.bin"));
    let discount      = read_u64_col(&mut dir.open("/l_discount.bin")     .expect("l_discount.bin"));
    let tax           = read_u64_col(&mut dir.open("/l_tax.bin")          .expect("l_tax.bin"));
    let shipdate      = read_u32_col(&mut dir.open("/l_shipdate.bin")     .expect("l_shipdate.bin"));

    let rows = returnflag.len();
    serial_println!("tpch_q1: dataset loaded: {} rows", rows);
    Dataset { rows, returnflag, linestatus, quantity, extendedprice, discount, tax, shipdate }
}

// ── Q1 scan ───────────────────────────────────────────────────────────────────

/// Scan `ds.rows[start..end]` and return per-group partial aggregates.
///
/// **Cooperative-yield invariant:** `yield_now()` is called once
/// for every `YIELD_EVERY` rows processed.  This ensures the FluxOS scheduler
/// can park this donor uThread during a harvest window within a bounded
/// latency.  Violating this invariant breaks the cooperative-only row of the
/// ablation results.
fn scan_chunk(ds: &Dataset, start: usize, end: usize) -> [AggAccum; N_GROUPS] {
    let mut acc = [AggAccum::default(); N_GROUPS];

    let mut row = start;
    while row < end {
        // Mandatory cooperative yield every YIELD_EVERY rows.
        if row != start && (row - start) % YIELD_EVERY == 0 {
            yield_now();
        }

        // Q1 predicate: shipdate ≤ cutoff.
        if ds.shipdate[row] <= Q1_SHIPDATE_CUTOFF {
            let g = group_index(ds.returnflag[row], ds.linestatus[row]);
            if g < N_GROUPS {
                let ep   = ds.extendedprice[row];
                let qty  = ds.quantity[row];
                let disc = ds.discount[row];  // ×100; TPC-H range 0..10
                let tax  = ds.tax[row];       // ×100; TPC-H range 0..8

                // disc_factor = (100 − disc) is always ≥ 90 for valid TPC-H data.
                let disc_factor = 100u64.wrapping_sub(disc);
                let tax_factor  = 100u64.wrapping_add(tax);

                acc[g].sum_qty        += qty;
                acc[g].sum_base_price += ep;
                acc[g].sum_disc_price += ep * disc_factor;
                acc[g].sum_charge     += ep * disc_factor * tax_factor;
                acc[g].sum_disc       += disc;
                acc[g].count          += 1;
            }
        }

        row += 1;
    }
    acc
}

// ── Parallel Q1 execution ─────────────────────────────────────────────────────

/// Run Q1 with intra-query parallelism across all active vCPUs.
///
/// Fan-out model: one `spawn_closure` uThread per active vCPU, each scanning
/// an equal row chunk.  A `JoinHandle::join()` barrier collects all partial
/// results before the merge pass.
fn run_q1(ds: &'static Dataset) -> [AggAccum; N_GROUPS] {
    let n_workers = runtime::capacity().active_vcpus.max(1);
    let rows_per_worker = (ds.rows + n_workers - 1) / n_workers;

    // Allocate per-worker result slots on the heap.
    let mut slots: Vec<[AggAccum; N_GROUPS]> =
        (0..n_workers).map(|_| [AggAccum::default(); N_GROUPS]).collect();

    // Transmit raw pointers as usize to satisfy 'static closure requirement.
    // Safety: JoinHandle::join() provides the ordering barrier; each slot is
    // written by exactly one closure (no aliasing).
    let mut handles: Vec<hyperflux_fluxos::JoinHandle> = Vec::with_capacity(n_workers);
    let ds_ptr = ds as *const Dataset as usize;

    for i in 0..n_workers {
        let slot_ptr = &mut slots[i] as *mut [AggAccum; N_GROUPS] as usize;
        let start = i * rows_per_worker;
        let end   = core::cmp::min(start + rows_per_worker, ds.rows);

        let handle = spawn_closure(Box::new(move || {
            // Safety: ds lives for the process lifetime (Box::leaked in main).
            let ds_ref = unsafe { &*(ds_ptr as *const Dataset) };
            let partial = scan_chunk(ds_ref, start, end);
            // Safety: slot_ptr is exclusive; join() below is the barrier.
            unsafe { *(slot_ptr as *mut [AggAccum; N_GROUPS]) = partial; }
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

// ── Reply serialisation ───────────────────────────────────────────────────────

/// Serialise the Q1 reply into `buf`.
///
/// See module-level wire-protocol doc for byte layout.
fn build_reply(
    buf:            &mut [u8; REPLY_LEN],
    query_id:       u32,
    submit_tsc:     u64,
    exec_start_tsc: u64,
    exec_end_tsc:   u64,
    reply_tsc:      u64,
    groups:         &[AggAccum; N_GROUPS],
) {
    let mut off = 0usize;

    macro_rules! w32 { ($v:expr) => {
        let v: u32 = $v;
        buf[off..off + 4].copy_from_slice(&v.to_le_bytes()); off += 4;
    }}
    macro_rules! w64 { ($v:expr) => {
        let v: u64 = $v;
        buf[off..off + 8].copy_from_slice(&v.to_le_bytes()); off += 8;
    }}

    w32!(query_id);        // 4  → off=4
    w64!(submit_tsc);      // 8  → off=12
    w64!(exec_start_tsc);  // 8  → off=20
    w64!(exec_end_tsc);    // 8  → off=28
    w64!(reply_tsc);       // 8  → off=36
    w32!(N_GROUPS as u32); // 4  → off=40

    for g in 0..N_GROUPS {
        let a = &groups[g];
        let (rf, ls) = GROUP_KEYS[g];
        buf[off]     = rf;
        buf[off + 1] = ls;
        buf[off + 2] = 0; // _pad
        buf[off + 3] = 0; // _pad
        off += 4;
        w32!(0u32);              // _pad2 → off += 4
        w64!(a.sum_qty);
        w64!(a.sum_base_price);
        w64!(a.sum_disc_price);
        w64!(a.sum_charge);
        w64!(a.sum_disc);
        w64!(a.count);
    }
    // off = 40 + 4 × (4 + 4 + 6×8) = 40 + 4 × 56 = 40 + 224 = 264.
    debug_assert_eq!(off, REPLY_LEN);
}

// ── TCP helpers ───────────────────────────────────────────────────────────────

/// Read exactly `buf.len()` bytes; returns `false` on EOF or error.
fn read_exact(stream: &hyperflux_fluxos::net::TcpStream, buf: &mut [u8]) -> bool {
    let mut received = 0;
    while received < buf.len() {
        match stream.recv(&mut buf[received..]) {
            Ok(0) | Err(_) => return false,
            Ok(n)          => received += n,
        }
    }
    true
}

// ── Accept loop ───────────────────────────────────────────────────────────────

fn accept_loop(ds: &'static Dataset) {
    let listener = match TcpListener::bind(Q1_PORT, LISTEN_BACKLOG) {
        Ok(l)  => l,
        Err(e) => { serial_println!("tpch_q1: bind({}) failed: {:?}", Q1_PORT, e); return; }
    };
    serial_println!("tpch_q1: listening on port {}", Q1_PORT);

    loop {
        let stream = match listener.accept() {
            Ok(s)  => s,
            Err(e) => { serial_println!("tpch_q1: accept failed: {:?}", e); break; }
        };

        // Read 12-byte request header.
        let mut req = [0u8; 12];
        if !read_exact(&stream, &mut req) {
            drop(stream);
            continue;
        }

        let query_id   = u32::from_le_bytes([req[0], req[1],  req[2],  req[3]]);
        let submit_tsc = u64::from_le_bytes([req[4], req[5],  req[6],  req[7],
                                             req[8], req[9],  req[10], req[11]]);

        if query_id == QUERY_SHUTDOWN {
            serial_println!("tpch_q1: shutdown sentinel (query_id=0x{:x})", query_id);
            drop(stream);
            break;
        }

        let exec_start_tsc = read_tsc_serialized();
        let groups         = run_q1(ds);
        let exec_end_tsc   = read_tsc_serialized();
        let reply_tsc      = read_tsc_serialized();

        let mut reply_buf = [0u8; REPLY_LEN];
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
        }
        drop(stream);
    }
}

// ── Entry ─────────────────────────────────────────────────────────────────────

fn main() {
    serial_println!("tpch_q1: booting, loading lineitem columns from attached_dir 'data'");
    // Box::leak gives a 'static reference; the dataset lives for the entire
    // VM lifetime and is shared read-only across all query uThreads.
    let ds: &'static Dataset = Box::leak(Box::new(load_dataset()));
    accept_loop(ds);
    serial_println!("tpch_q1: exiting");
}

// ── Unit tests ────────────────────────────────────────────────────────────────
//
// These tests exercise `scan_chunk` directly against hand-crafted column data
// and assert `[AggAccum; N_GROUPS]` matches hand-computed reference values.
//
// NOTE: compiled only under `#[cfg(test)]`; not included in the bare-metal
// release binary.  Running them requires a host-target build (see project
// docs on guest-app unit-testing strategy).

#[cfg(test)]
mod tests {
    use super::*;

    fn make_dataset(
        rf: &[u8], ls: &[u8],
        qty: &[u64], ep: &[u64], disc: &[u64], tax: &[u64],
        sd: &[u32],
    ) -> Dataset {
        let rows = rf.len();
        Dataset {
            rows,
            returnflag:    rf.to_vec(),
            linestatus:    ls.to_vec(),
            quantity:      qty.to_vec(),
            extendedprice: ep.to_vec(),
            discount:      disc.to_vec(),
            tax:           tax.to_vec(),
            shipdate:      sd.to_vec(),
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
        assert_eq!(g0.count,          1,     "group A/F count");
        assert_eq!(g0.sum_qty,        100,   "group A/F sum_qty");
        assert_eq!(g0.sum_base_price, 1000,  "group A/F sum_base");
        assert_eq!(g0.sum_disc_price, 1000 * (100 - 5),           "group A/F disc_price");
        assert_eq!(g0.sum_charge,     1000 * (100 - 5) * (100 + 4), "group A/F charge");
        assert_eq!(g0.sum_disc,       5,     "group A/F sum_disc");

        // Group 3 (R,F): only row 1
        let g3 = &result[3];
        assert_eq!(g3.count,          1,     "group R/F count");
        assert_eq!(g3.sum_qty,        200,   "group R/F sum_qty");
        assert_eq!(g3.sum_base_price, 2000,  "group R/F sum_base");
        assert_eq!(g3.sum_disc_price, 2000 * (100 - 10),           "group R/F disc_price");
        assert_eq!(g3.sum_charge,     2000 * (100 - 10) * (100 + 6), "group R/F charge");
        assert_eq!(g3.sum_disc,       10,    "group R/F sum_disc");

        // Groups 1 (N,F) and 2 (N,O): no qualifying rows
        assert_eq!(result[1].count, 0, "group N/F should be empty");
        assert_eq!(result[2].count, 0, "group N/O should be empty");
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
        assert_eq!(g.count,          2,   "count");
        assert_eq!(g.sum_qty,        300, "sum_qty");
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
