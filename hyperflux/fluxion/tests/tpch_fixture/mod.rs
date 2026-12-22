//! A deterministic TPC-H `lineitem` dataset for tests.
//!
//! The PRNG (seed `0xdeadbeef_cafebabe`) and the column generation match
//! `generate_dummy` in `eval/tpch/src/main.rs`; change both together.

use std::fs;
use std::path::{Path, PathBuf};
use std::time::SystemTime;

// ── RAII TempDir ──────────────────────────────────────────────────────────────

/// RAII wrapper that deletes its directory on drop.
///
/// Keep this value alive for the duration of the test — dropping it removes
/// the fixture directory that the guest VM is reading from.
pub struct TempDir(PathBuf);

impl TempDir {
    fn new(tag: &str) -> Self {
        let ns = SystemTime::now()
            .duration_since(SystemTime::UNIX_EPOCH)
            .unwrap()
            .subsec_nanos();
        let path =
            std::env::temp_dir().join(format!("hf-tpch-{}-{}-{}", tag, std::process::id(), ns));
        fs::create_dir_all(&path).expect("TempDir::new create_dir_all");
        Self(path)
    }

    /// The directory path — pass this as `AttachedDirSpec.host_path`.
    pub fn path(&self) -> &Path {
        &self.0
    }
}

impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

// ── Xorshift64 PRNG — byte-identical to eval/tpch/src/main.rs ────────────────

struct Xorshift64 {
    state: u64,
}

impl Xorshift64 {
    /// Fixed seed — same as eval/tpch.  Never change without updating both.
    const SEED: u64 = 0xdeadbeef_cafebabe;

    fn new() -> Self {
        Self { state: Self::SEED }
    }

    #[inline]
    fn next_u64(&mut self) -> u64 {
        let mut x = self.state;
        x ^= x << 13;
        x ^= x >> 7;
        x ^= x << 17;
        self.state = x;
        x
    }

    /// Returns a value in `[lo, hi]` inclusive.
    #[inline]
    fn next_range(&mut self, lo: u64, hi: u64) -> u64 {
        lo + self.next_u64() % (hi - lo + 1)
    }
}

// ── Column generation — byte-identical to eval/tpch generate_dummy ────────────

const RETURNFLAG: [u8; 3] = [65, 78, 82]; // 'A', 'N', 'R'
const LINESTATUS: [u8; 2] = [70, 79]; // 'F', 'O'
const SHIPDATE_LO: u32 = 8036;
const SHIPDATE_HI: u32 = 10561;

struct Columns {
    returnflag: Vec<u8>,
    linestatus: Vec<u8>,
    quantity: Vec<u64>,
    extendedprice: Vec<u64>,
    discount: Vec<u64>,
    tax: Vec<u64>,
    shipdate: Vec<u32>,
}

fn generate_dummy(rows: usize) -> Columns {
    let mut rng = Xorshift64::new();
    let mut cols = Columns {
        returnflag: Vec::with_capacity(rows),
        linestatus: Vec::with_capacity(rows),
        quantity: Vec::with_capacity(rows),
        extendedprice: Vec::with_capacity(rows),
        discount: Vec::with_capacity(rows),
        tax: Vec::with_capacity(rows),
        shipdate: Vec::with_capacity(rows),
    };
    for _ in 0..rows {
        let rf = RETURNFLAG[(rng.next_u64() % 3) as usize];
        let ls = LINESTATUS[(rng.next_u64() % 2) as usize];
        let qty = rng.next_range(100, 5000);
        let ep = rng.next_range(100, 10_000_000);
        let disc = rng.next_range(0, 1000);
        let tax = rng.next_range(0, 800);
        let sd = SHIPDATE_LO + (rng.next_u64() % (SHIPDATE_HI - SHIPDATE_LO + 1) as u64) as u32;
        cols.returnflag.push(rf);
        cols.linestatus.push(ls);
        cols.quantity.push(qty);
        cols.extendedprice.push(ep);
        cols.discount.push(disc);
        cols.tax.push(tax);
        cols.shipdate.push(sd);
    }
    cols
}

// ── File writers ──────────────────────────────────────────────────────────────

fn write_u64_col(path: PathBuf, data: &[u64]) {
    let mut buf = Vec::with_capacity(data.len() * 8);
    for &v in data {
        buf.extend_from_slice(&v.to_le_bytes());
    }
    fs::write(path, buf).expect("write u64 col");
}

fn write_u32_col(path: PathBuf, data: &[u32]) {
    let mut buf = Vec::with_capacity(data.len() * 4);
    for &v in data {
        buf.extend_from_slice(&v.to_le_bytes());
    }
    fs::write(path, buf).expect("write u32 col");
}

/// Write the Q1 separate binary column files used by the Q1 guest.
///
/// Files written:
///   `l_returnflag.bin`, `l_linestatus.bin`, `l_quantity.bin`,
///   `l_extendedprice.bin`, `l_discount.bin`, `l_tax.bin`, `l_shipdate.bin`
fn write_q1_files(dir: &Path, cols: &Columns) {
    fs::write(dir.join("l_returnflag.bin"), &cols.returnflag).expect("write returnflag");
    fs::write(dir.join("l_linestatus.bin"), &cols.linestatus).expect("write linestatus");
    write_u64_col(dir.join("l_quantity.bin"), &cols.quantity);
    write_u64_col(dir.join("l_extendedprice.bin"), &cols.extendedprice);
    write_u64_col(dir.join("l_discount.bin"), &cols.discount);
    write_u64_col(dir.join("l_tax.bin"), &cols.tax);
    write_u32_col(dir.join("l_shipdate.bin"), &cols.shipdate);
}

// ── Public fixture generator ──────────────────────────────────────────────────

/// Generate a deterministic smoke dataset with `rows` lineitem rows.
///
/// Writes 7 separate per-column files (the canonical layout from
/// `eval/tpch/`) — both Q1 and Q6 consume this same layout.  PRNG seed is
/// fixed so the bytes are reproducible across runs.
///
/// Returns a [`TempDir`] RAII guard; keep it alive for the duration of the
/// test — dropping it deletes the directory.
///
/// Pass `fixture.path()` as `AttachedDirSpec { label: "data", host_path: ... }`.
pub fn make_smoke_fixture(rows: usize) -> TempDir {
    let d = TempDir::new("smoke");
    let cols = generate_dummy(rows);
    write_q1_files(d.path(), &cols);
    d
}
