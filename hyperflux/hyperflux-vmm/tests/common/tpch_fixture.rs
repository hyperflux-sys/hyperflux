//! Smoke fixture generator and helpers for TPC-H Q1 + Q6 integration tests.
//!
//! ## Public API
//!
//! - [`make_smoke_fixture`] — generate a deterministic 100k-row dataset in a
//!   temp directory; returns a [`TempDir`] RAII guard (deleted on drop).
//! - [`load_tpch_binary`] — load a tpch_q1 or tpch_q6 guest binary from the
//!   `hyperflux-guest-apps` workspace target directory.
//! - [`q1_reference`] / [`q6_reference`] — host-side reference computations
//!   matching the guest scan loops exactly (used for correctness assertions).
//! - [`AggAccum`] / [`GROUP_KEYS`] — Q1 accumulator and canonical group order.
//!
//! ## PRNG contract
//!
//! The `Xorshift64` PRNG (seed `0xdeadbeef_cafebabe`) and the column-generation
//! loop are kept **byte-identical** to `eval/tpch/src/main.rs` `generate_dummy`.
//! Do NOT change them without updating both files in lockstep — the reference
//! computations assume the same deterministic data the guest sees.

use std::fs;
use std::path::{Path, PathBuf};
use std::time::SystemTime;

// ── RAII TempDir ──────────────────────────────────────────────────────────────

/// RAII wrapper that deletes its directory on drop.
///
/// Keep this value alive for the duration of the test — dropping it removes
/// the fixture directory that the guest VM is reading from.
#[allow(dead_code)]
pub struct TempDir(PathBuf);

impl TempDir {
    fn new(tag: &str) -> Self {
        let ns = SystemTime::now()
            .duration_since(SystemTime::UNIX_EPOCH)
            .unwrap()
            .subsec_nanos();
        let path = std::env::temp_dir().join(format!(
            "hf-tpch-{}-{}-{}",
            tag,
            std::process::id(),
            ns
        ));
        fs::create_dir_all(&path).expect("TempDir::new create_dir_all");
        Self(path)
    }

    /// The directory path — pass this as `AttachedDirSpec.host_path`.
    #[allow(dead_code)]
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
const LINESTATUS: [u8; 2] = [70, 79];     // 'F', 'O'
const SHIPDATE_LO: u32 = 8036;
const SHIPDATE_HI: u32 = 10561;

struct Columns {
    returnflag:    Vec<u8>,
    linestatus:    Vec<u8>,
    quantity:      Vec<u64>,
    extendedprice: Vec<u64>,
    discount:      Vec<u64>,
    tax:           Vec<u64>,
    shipdate:      Vec<u32>,
}

fn generate_dummy(rows: usize) -> Columns {
    let mut rng = Xorshift64::new();
    let mut cols = Columns {
        returnflag:    Vec::with_capacity(rows),
        linestatus:    Vec::with_capacity(rows),
        quantity:      Vec::with_capacity(rows),
        extendedprice: Vec::with_capacity(rows),
        discount:      Vec::with_capacity(rows),
        tax:           Vec::with_capacity(rows),
        shipdate:      Vec::with_capacity(rows),
    };
    for _ in 0..rows {
        let rf   = RETURNFLAG[(rng.next_u64() % 3) as usize];
        let ls   = LINESTATUS[(rng.next_u64() % 2) as usize];
        let qty  = rng.next_range(100, 5000);
        let ep   = rng.next_range(100, 10_000_000);
        let disc = rng.next_range(0, 1000);
        let tax  = rng.next_range(0, 800);
        let sd   = SHIPDATE_LO
            + (rng.next_u64() % (SHIPDATE_HI - SHIPDATE_LO + 1) as u64) as u32;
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
    write_u64_col(dir.join("l_quantity.bin"),      &cols.quantity);
    write_u64_col(dir.join("l_extendedprice.bin"), &cols.extendedprice);
    write_u64_col(dir.join("l_discount.bin"),      &cols.discount);
    write_u64_col(dir.join("l_tax.bin"),           &cols.tax);
    write_u32_col(dir.join("l_shipdate.bin"),      &cols.shipdate);
}

/// Write `lineitem_q6.bin` in the packed format the Q6 guest reads.
///
/// Layout (all LE):
///   `[u8; 8]`  magic = `b"LITEMQ6\0"`
///   `u64`      row_count
///   `[u32; row_count]` l_shipdate   (8-byte aligned via padding)
///   `[u64; row_count]` l_quantity
///   `[u64; row_count]` l_extendedprice
///   `[u64; row_count]` l_discount
fn write_q6_file(dir: &Path, cols: &Columns) {
    let rows     = cols.shipdate.len();
    let sd_bytes = rows * 4;
    let sd_align = (sd_bytes + 7) & !7;
    let pad      = sd_align - sd_bytes;

    let mut buf = Vec::with_capacity(16 + sd_align + rows * 8 * 3);
    buf.extend_from_slice(b"LITEMQ6\0");
    buf.extend_from_slice(&(rows as u64).to_le_bytes());
    for &sd in &cols.shipdate {
        buf.extend_from_slice(&sd.to_le_bytes());
    }
    buf.resize(buf.len() + pad, 0u8); // alignment padding
    for &qty in &cols.quantity {
        buf.extend_from_slice(&qty.to_le_bytes());
    }
    for &ep in &cols.extendedprice {
        buf.extend_from_slice(&ep.to_le_bytes());
    }
    for &disc in &cols.discount {
        buf.extend_from_slice(&disc.to_le_bytes());
    }
    fs::write(dir.join("lineitem_q6.bin"), buf).expect("write lineitem_q6.bin");
}

// ── Public fixture generator ──────────────────────────────────────────────────

/// Generate a deterministic smoke dataset with `rows` lineitem rows.
///
/// Creates a temp directory containing both Q1 column files and the Q6 packed
/// binary.  The PRNG seed is fixed so results are reproducible across runs.
///
/// Returns a [`TempDir`] RAII guard.  Keep it alive for the duration of the
/// test — dropping it deletes the directory.
///
/// Pass `fixture.path()` as `AttachedDirSpec { label: "data", host_path: ... }`.
#[allow(dead_code)]
pub fn make_smoke_fixture(rows: usize) -> TempDir {
    let d    = TempDir::new("smoke");
    let cols = generate_dummy(rows);
    write_q1_files(d.path(), &cols);
    write_q6_file(d.path(), &cols);
    d
}

// ── Guest binary loader ───────────────────────────────────────────────────────

/// Load a tpch_q1 or tpch_q6 guest binary from the `hyperflux-guest-apps`
/// workspace target directory.
///
/// Path resolved from `CARGO_MANIFEST_DIR` (hyperflux-vmm):
///   `../hyperflux-guest-apps/target/x86_64-unknown-none/release/<name>`
///
/// Returns `None` if the binary has not been built yet (test is skipped).
#[allow(dead_code)]
pub fn load_tpch_binary(name: &str) -> Option<Vec<u8>> {
    let path = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .parent()
        .expect("hyperflux-vmm parent dir")
        .join("hyperflux-guest-apps")
        .join("target")
        .join("x86_64-unknown-none")
        .join("release")
        .join(name);

    if path.exists() {
        fs::read(&path).ok()
    } else {
        None
    }
}

// ── Reference column loader ───────────────────────────────────────────────────

/// All lineitem columns read from a fixture directory.
#[allow(dead_code)]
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

/// Load all lineitem columns from the separate binary files in `dir`.
#[allow(dead_code)]
pub fn load_columns(dir: &Path) -> std::io::Result<TpchColumns> {
    let returnflag = fs::read(dir.join("l_returnflag.bin"))?;
    let linestatus = fs::read(dir.join("l_linestatus.bin"))?;
    let q_raw      = fs::read(dir.join("l_quantity.bin"))?;
    let ep_raw     = fs::read(dir.join("l_extendedprice.bin"))?;
    let disc_raw   = fs::read(dir.join("l_discount.bin"))?;
    let tax_raw    = fs::read(dir.join("l_tax.bin"))?;
    let sd_raw     = fs::read(dir.join("l_shipdate.bin"))?;
    let rows       = returnflag.len();

    fn read_u64(raw: Vec<u8>) -> Vec<u64> {
        raw.chunks_exact(8)
           .map(|c| u64::from_le_bytes(c.try_into().unwrap()))
           .collect()
    }
    fn read_u32(raw: Vec<u8>) -> Vec<u32> {
        raw.chunks_exact(4)
           .map(|c| u32::from_le_bytes(c.try_into().unwrap()))
           .collect()
    }

    Ok(TpchColumns {
        rows,
        returnflag,
        linestatus,
        quantity:      read_u64(q_raw),
        extendedprice: read_u64(ep_raw),
        discount:      read_u64(disc_raw),
        tax:           read_u64(tax_raw),
        shipdate:      read_u32(sd_raw),
    })
}

// ── Q1 reference ─────────────────────────────────────────────────────────────

/// Per-(returnflag, linestatus) accumulator — matches Q1 guest wire layout.
#[derive(Clone, Copy, Default, Debug, PartialEq, Eq)]
#[allow(dead_code)]
pub struct AggAccum {
    pub sum_qty:        u64,
    pub sum_base_price: u64,
    pub sum_disc_price: u64,
    pub sum_charge:     u64,
    pub sum_disc:       u64,
    pub count:          u64,
}

/// Q1 group keys in canonical ORDER BY (returnflag, linestatus) order.
#[allow(dead_code)]
pub const GROUP_KEYS: [(u8, u8); 4] = [
    (b'A', b'F'),
    (b'N', b'F'),
    (b'N', b'O'),
    (b'R', b'F'),
];

fn q1_group_index(rf: u8, ls: u8) -> usize {
    match (rf, ls) {
        (b'A', b'F') => 0,
        (b'N', b'F') => 1,
        (b'N', b'O') => 2,
        (b'R', b'F') => 3,
        _            => 4, // sentinel
    }
}

/// Q1 predicate: l_shipdate ≤ 1998-09-02 (10 561 − 90 = 10 471 days since epoch).
const Q1_SHIPDATE_CUTOFF: u32 = 10_471;

/// Host-side Q1 reference — mirrors guest `scan_chunk` exactly.
///
/// Uses the same wrapping arithmetic as the guest (wrapping_sub / wrapping_mul)
/// so the returned accumulators are byte-exact matches against the guest reply.
#[allow(dead_code)]
pub fn q1_reference(cols: &TpchColumns) -> [AggAccum; 4] {
    let mut acc = [AggAccum::default(); 4];
    for i in 0..cols.rows {
        if cols.shipdate[i] <= Q1_SHIPDATE_CUTOFF {
            let g = q1_group_index(cols.returnflag[i], cols.linestatus[i]);
            if g < 4 {
                let ep   = cols.extendedprice[i];
                let qty  = cols.quantity[i];
                let disc = cols.discount[i];
                let tax  = cols.tax[i];
                let disc_factor = 100u64.wrapping_sub(disc);
                let tax_factor  = 100u64.wrapping_add(tax);
                // Use wrapping_add throughout: the dummy generator produces disc
                // up to 1000 (well outside real TPC-H range), so disc_factor and
                // subsequent products can exceed u64::MAX.  The guest (bare-metal
                // no_std) wraps silently; the reference must match exactly.
                acc[g].sum_qty        = acc[g].sum_qty.wrapping_add(qty);
                acc[g].sum_base_price = acc[g].sum_base_price.wrapping_add(ep);
                acc[g].sum_disc_price = acc[g].sum_disc_price.wrapping_add(ep.wrapping_mul(disc_factor));
                acc[g].sum_charge     = acc[g].sum_charge.wrapping_add(ep.wrapping_mul(disc_factor).wrapping_mul(tax_factor));
                acc[g].sum_disc       = acc[g].sum_disc.wrapping_add(disc);
                acc[g].count          = acc[g].count.wrapping_add(1);
            }
        }
    }
    acc
}

// ── Q6 reference ─────────────────────────────────────────────────────────────

const Q6_DATE_LO:      u32 = 8766; // 1994-01-01
const Q6_DATE_HI:      u32 = 9131; // 1995-01-01 (exclusive)
const Q6_DISCOUNT_LO:  u64 = 5;    // 0.05 × 100
const Q6_DISCOUNT_HI:  u64 = 7;    // 0.07 × 100
const Q6_QUANTITY_MAX: u64 = 2400; // 24 × 100

/// Host-side Q6 reference — mirrors guest `q6_scan_range` exactly.
///
/// Returns `SUM(extendedprice × discount)` as `u128`.
/// Byte-exact match expected against guest reply `result_lo | (result_hi << 64)`.
#[allow(dead_code)]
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

// ── Wire protocol parsers ─────────────────────────────────────────────────────

/// Q1 reply parsed from the 264-byte wire format.
///
/// See Q1 guest `build_reply` for the exact byte layout.
#[derive(Debug)]
#[allow(dead_code)]
pub struct Q1Reply {
    pub query_id:       u32,
    pub submit_tsc:     u64,
    pub exec_start_tsc: u64,
    pub exec_end_tsc:   u64,
    pub reply_tsc:      u64,
    pub result_count:   u32,
    pub groups:         [AggAccum; 4],
    pub group_keys:     [(u8, u8); 4],
}

/// Parse a 264-byte Q1 reply buffer.
///
/// Panics if `buf.len() != 264`.
#[allow(dead_code)]
pub fn parse_q1_reply(buf: &[u8; 264]) -> Q1Reply {
    let mut off = 0usize;

    macro_rules! r32 { () => {{
        let v = u32::from_le_bytes(buf[off..off+4].try_into().unwrap());
        off += 4; v
    }}}
    macro_rules! r64 { () => {{
        let v = u64::from_le_bytes(buf[off..off+8].try_into().unwrap());
        off += 8; v
    }}}

    let query_id       = r32!();
    let submit_tsc     = r64!();
    let exec_start_tsc = r64!();
    let exec_end_tsc   = r64!();
    let reply_tsc      = r64!();
    let result_count   = r32!();

    let mut groups    = [AggAccum::default(); 4];
    let mut group_keys = [(0u8, 0u8); 4];

    for g in 0..4 {
        let rf   = buf[off];
        let ls   = buf[off + 1];
        off += 8; // returnflag(1) + linestatus(1) + _pad(2) + _pad2(4)
        group_keys[g] = (rf, ls);

        let sum_qty        = r64!();
        let sum_base_price = r64!();
        let sum_disc_price = r64!();
        let sum_charge     = r64!();
        let sum_disc       = r64!();
        let count          = r64!();
        groups[g] = AggAccum {
            sum_qty, sum_base_price, sum_disc_price, sum_charge, sum_disc, count,
        };
    }

    Q1Reply {
        query_id,
        submit_tsc,
        exec_start_tsc,
        exec_end_tsc,
        reply_tsc,
        result_count,
        groups,
        group_keys,
    }
}

/// Q6 reply parsed from the 48-byte wire format.
///
/// See Q6 guest accept loop for the exact byte layout.
#[derive(Debug)]
#[allow(dead_code)]
pub struct Q6Reply {
    pub submit_tsc:     u64,
    pub exec_start_tsc: u64,
    pub exec_end_tsc:   u64,
    pub reply_tsc:      u64,
    pub result:         u128,
}

/// Parse a 48-byte Q6 reply buffer.
#[allow(dead_code)]
pub fn parse_q6_reply(buf: &[u8; 48]) -> Q6Reply {
    let submit_tsc     = u64::from_le_bytes(buf[0..8].try_into().unwrap());
    let exec_start_tsc = u64::from_le_bytes(buf[8..16].try_into().unwrap());
    let exec_end_tsc   = u64::from_le_bytes(buf[16..24].try_into().unwrap());
    let reply_tsc      = u64::from_le_bytes(buf[24..32].try_into().unwrap());
    let result_lo      = u64::from_le_bytes(buf[32..40].try_into().unwrap());
    let result_hi      = u64::from_le_bytes(buf[40..48].try_into().unwrap());
    Q6Reply {
        submit_tsc,
        exec_start_tsc,
        exec_end_tsc,
        reply_tsc,
        result: (result_lo as u128) | ((result_hi as u128) << 64),
    }
}

// ── TCP helpers ───────────────────────────────────────────────────────────────

use std::io::{Read, Write};
use std::net::{SocketAddr, TcpStream};
use std::time::{Duration, Instant};
use std::thread;

/// Connect to a guest TCP port, retrying until `timeout` expires.
#[allow(dead_code)]
pub fn connect_with_timeout(port: u16, timeout: Duration) -> TcpStream {
    let addr: SocketAddr = format!("127.0.0.1:{port}").parse().expect("loopback addr");
    let deadline = Instant::now() + timeout;
    loop {
        if let Ok(stream) = TcpStream::connect(addr) {
            return stream;
        }
        if Instant::now() > deadline {
            panic!("timed out connecting to 127.0.0.1:{port}");
        }
        thread::sleep(Duration::from_millis(10));
    }
}

/// Read exactly `buf.len()` bytes from a TcpStream.
#[allow(dead_code)]
pub fn recv_exact(stream: &mut TcpStream, buf: &mut [u8]) {
    let mut received = 0;
    while received < buf.len() {
        match stream.read(&mut buf[received..]) {
            Ok(0)  => panic!("unexpected EOF after {} bytes", received),
            Ok(n)  => received += n,
            Err(e) => panic!("recv_exact error: {e}"),
        }
    }
}

/// Send a Q1 request (12 bytes LE: `query_id u32 + submit_tsc u64`).
#[allow(dead_code)]
pub fn send_q1_request(stream: &mut TcpStream, query_id: u32, submit_tsc: u64) {
    let mut req = [0u8; 12];
    req[0..4].copy_from_slice(&query_id.to_le_bytes());
    req[4..12].copy_from_slice(&submit_tsc.to_le_bytes());
    stream.write_all(&req).expect("send Q1 request");
    stream.flush().expect("flush Q1 request");
}

/// Send the Q1 shutdown sentinel (`query_id = 0xFFFF`).
#[allow(dead_code)]
pub fn send_q1_shutdown(port: u16, connect_timeout: Duration) {
    let mut stream = connect_with_timeout(port, connect_timeout);
    stream.set_write_timeout(Some(Duration::from_secs(5))).ok();
    let mut req = [0u8; 12];
    req[0..4].copy_from_slice(&0xFFFFu32.to_le_bytes());
    let _ = stream.write_all(&req);
    let _ = stream.flush();
}

/// Send a Q6 request (8 bytes LE: `query_id u32 + _pad u32`).
#[allow(dead_code)]
pub fn send_q6_request(stream: &mut TcpStream, query_id: u32) {
    let mut req = [0u8; 8];
    req[0..4].copy_from_slice(&query_id.to_le_bytes());
    stream.write_all(&req).expect("send Q6 request");
    stream.flush().expect("flush Q6 request");
}

/// Send the Q6 shutdown sentinel (`query_id = 0xFFFF`).
#[allow(dead_code)]
pub fn send_q6_shutdown(port: u16, connect_timeout: Duration) {
    let mut stream = connect_with_timeout(port, connect_timeout);
    stream.set_write_timeout(Some(Duration::from_secs(5))).ok();
    let mut req = [0u8; 8];
    req[0..4].copy_from_slice(&0xFFFFu32.to_le_bytes());
    let _ = stream.write_all(&req);
    let _ = stream.flush();
}

// ── Spawn / recv helpers (mirrors lc_pattern_a_driver.rs) ─────────────────────

use std::sync::mpsc;

/// Spawn `f` in a new host thread; capture panics as `Err(String)`.
#[allow(dead_code)]
pub fn spawn_task<T, F>(f: F) -> mpsc::Receiver<Result<T, String>>
where
    T: Send + 'static,
    F: FnOnce() -> T + Send + 'static,
{
    let (tx, rx) = mpsc::channel();
    thread::spawn(move || {
        let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(f))
            .map_err(|e| {
                if let Some(s) = e.downcast_ref::<&str>() { s.to_string() }
                else if let Some(s) = e.downcast_ref::<String>() { s.clone() }
                else { "non-string panic".to_string() }
            });
        let _ = tx.send(result);
    });
    rx
}

/// Wait for a spawned task; panic with `label` context if it times out or panics.
#[allow(dead_code)]
pub fn recv_task<T>(label: &str, rx: mpsc::Receiver<Result<T, String>>, timeout: Duration) -> T {
    match rx.recv_timeout(timeout) {
        Ok(Ok(v))    => v,
        Ok(Err(msg)) => panic!("{label} panicked: {msg}"),
        Err(e)       => panic!("{label} recv_timeout: {e}"),
    }
}
