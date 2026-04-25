//! tpch-dataset-gen — TPC-H lineitem column-binary dataset generator.
//!
//! Produces 7 packed binary column files + manifest.json in a chosen output directory.
//! Two modes:
//!   * dummy  — deterministic PRNG, no external dependencies, fast smoke use.
//!   * dbgen  — shells out to TPC-H `dbgen`, parses `|`-delimited text, writes binary.
//!
//! Usage:
//!   tpch-dataset-gen --mode dummy  --rows 1000       --out /tmp/tpch-out
//!   tpch-dataset-gen --mode dbgen  --sf 1.0          --out /tmp/tpch-sf1 [--dbgen-path /path/to/dbgen]
//!
//! Binary layout (all values little-endian):
//!   l_returnflag    — u8  × rows   (ASCII: 'N'=78, 'R'=82, 'A'=65)
//!   l_linestatus    — u8  × rows   (ASCII: 'O'=79, 'F'=70)
//!   l_quantity      — u64 × rows   (×100 scaled; e.g. 23.45 → 2345)
//!   l_extendedprice — u64 × rows   (×100 scaled)
//!   l_discount      — u64 × rows   (×100 scaled)
//!   l_tax           — u64 × rows   (×100 scaled)
//!   l_shipdate      — u32 × rows   (days since Unix epoch 1970-01-01)

use std::fs;
use std::io::{BufRead, BufReader};
use std::path::{Path, PathBuf};
use std::process::Command;

use serde::Serialize;

// ─── CLI ──────────────────────────────────────────────────────────────────────

#[derive(Debug)]
enum Mode {
    Dummy,
    Dbgen,
}

#[derive(Debug)]
struct Args {
    mode: Mode,
    rows: u64,
    sf: f64,
    out: PathBuf,
    dbgen_path: Option<PathBuf>,
}

fn print_usage() {
    eprintln!("tpch-dataset-gen — TPC-H lineitem binary column generator");
    eprintln!();
    eprintln!("USAGE:");
    eprintln!("  tpch-dataset-gen --mode dummy  --rows <N>  --out <DIR>");
    eprintln!("  tpch-dataset-gen --mode dbgen  --sf <N>    --out <DIR> [--dbgen-path <PATH>]");
    eprintln!();
    eprintln!("OPTIONS:");
    eprintln!("  --mode dummy|dbgen   generation mode (required)");
    eprintln!("  --rows N             row count for dummy mode [default: 1000]");
    eprintln!("  --sf N               TPC-H scale factor for dbgen mode [default: 1.0]");
    eprintln!("  --out DIR            output directory (required)");
    eprintln!("  --dbgen-path PATH    path to dbgen binary [default: dbgen on PATH]");
    eprintln!("  --help, -h           show this message");
}

fn parse_args() -> Args {
    let raw: Vec<String> = std::env::args().collect();
    let mut mode: Option<Mode> = None;
    let mut rows: u64 = 1000;
    let mut sf: f64 = 1.0;
    let mut out: Option<PathBuf> = None;
    let mut dbgen_path: Option<PathBuf> = None;

    let mut i = 1usize;
    while i < raw.len() {
        match raw[i].as_str() {
            "--help" | "-h" => {
                print_usage();
                std::process::exit(0);
            }
            "--mode" => {
                i += 1;
                require_next("--mode", &raw, i);
                mode = Some(match raw[i].as_str() {
                    "dummy" => Mode::Dummy,
                    "dbgen" => Mode::Dbgen,
                    other => {
                        eprintln!("error: unknown mode {:?}; expected dummy|dbgen", other);
                        std::process::exit(1);
                    }
                });
            }
            "--rows" => {
                i += 1;
                require_next("--rows", &raw, i);
                rows = raw[i].parse().unwrap_or_else(|_| {
                    eprintln!(
                        "error: --rows requires a positive integer, got {:?}",
                        raw[i]
                    );
                    std::process::exit(1);
                });
            }
            "--sf" => {
                i += 1;
                require_next("--sf", &raw, i);
                sf = raw[i].parse().unwrap_or_else(|_| {
                    eprintln!("error: --sf requires a positive float, got {:?}", raw[i]);
                    std::process::exit(1);
                });
                if sf <= 0.0 {
                    eprintln!("error: --sf must be > 0");
                    std::process::exit(1);
                }
            }
            "--out" => {
                i += 1;
                require_next("--out", &raw, i);
                out = Some(PathBuf::from(&raw[i]));
            }
            "--dbgen-path" => {
                i += 1;
                require_next("--dbgen-path", &raw, i);
                dbgen_path = Some(PathBuf::from(&raw[i]));
            }
            other => {
                eprintln!("error: unknown argument {:?}", other);
                eprintln!("Run with --help for usage.");
                std::process::exit(1);
            }
        }
        i += 1;
    }

    let mode = mode.unwrap_or_else(|| {
        eprintln!("error: --mode dummy|dbgen is required");
        std::process::exit(1);
    });
    let out = out.unwrap_or_else(|| {
        eprintln!("error: --out DIR is required");
        std::process::exit(1);
    });

    Args {
        mode,
        rows,
        sf,
        out,
        dbgen_path,
    }
}

fn require_next(flag: &str, args: &[String], i: usize) {
    if i >= args.len() {
        eprintln!("error: {} requires a value", flag);
        std::process::exit(1);
    }
}

// ─── Manifest ─────────────────────────────────────────────────────────────────

#[derive(Serialize)]
struct ColumnMeta {
    name: &'static str,
    dtype: &'static str,
    file: &'static str,
}

#[derive(Serialize)]
struct Manifest {
    rows: u64,
    columns: Vec<ColumnMeta>,
}

fn column_metas() -> Vec<ColumnMeta> {
    vec![
        ColumnMeta {
            name: "l_returnflag",
            dtype: "u8",
            file: "l_returnflag.bin",
        },
        ColumnMeta {
            name: "l_linestatus",
            dtype: "u8",
            file: "l_linestatus.bin",
        },
        ColumnMeta {
            name: "l_quantity",
            dtype: "u64",
            file: "l_quantity.bin",
        },
        ColumnMeta {
            name: "l_extendedprice",
            dtype: "u64",
            file: "l_extendedprice.bin",
        },
        ColumnMeta {
            name: "l_discount",
            dtype: "u64",
            file: "l_discount.bin",
        },
        ColumnMeta {
            name: "l_tax",
            dtype: "u64",
            file: "l_tax.bin",
        },
        ColumnMeta {
            name: "l_shipdate",
            dtype: "u32",
            file: "l_shipdate.bin",
        },
    ]
}

// ─── PRNG — tiny Xorshift64, fixed seed, deterministic ────────────────────────

struct Xorshift64 {
    state: u64,
}

impl Xorshift64 {
    // Fixed seed: reproducible across runs and platforms.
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

    /// Returns a value in [lo, hi] (inclusive).
    #[inline]
    fn next_range(&mut self, lo: u64, hi: u64) -> u64 {
        lo + self.next_u64() % (hi - lo + 1)
    }
}

// ─── Column buffers ───────────────────────────────────────────────────────────

struct Columns {
    returnflag: Vec<u8>,
    linestatus: Vec<u8>,
    quantity: Vec<u64>,
    extendedprice: Vec<u64>,
    discount: Vec<u64>,
    tax: Vec<u64>,
    shipdate: Vec<u32>,
}

// ─── Dummy mode ───────────────────────────────────────────────────────────────

// Encoded char bytes for valid TPC-H returnflag / linestatus values.
const RETURNFLAG: [u8; 3] = [65, 78, 82]; // 'A', 'N', 'R'
const LINESTATUS: [u8; 2] = [70, 79]; // 'F', 'O'

// TPC-H shipdate range: 1992-01-02 .. 1998-12-01 (days since epoch).
// 1992-01-02 = 8036, 1998-12-01 = 10561  (calculated via gregorian_to_epoch_days).
const SHIPDATE_LO: u32 = 8036;
const SHIPDATE_HI: u32 = 10561;

fn generate_dummy(rows: u64) -> Columns {
    let n = rows as usize;
    let mut rng = Xorshift64::new();

    let mut cols = Columns {
        returnflag: Vec::with_capacity(n),
        linestatus: Vec::with_capacity(n),
        quantity: Vec::with_capacity(n),
        extendedprice: Vec::with_capacity(n),
        discount: Vec::with_capacity(n),
        tax: Vec::with_capacity(n),
        shipdate: Vec::with_capacity(n),
    };

    for _ in 0..n {
        let rf = RETURNFLAG[(rng.next_u64() % 3) as usize];
        let ls = LINESTATUS[(rng.next_u64() % 2) as usize];
        // quantity: 1.00 .. 50.00 (TPC-H spec) → ×100 → 100..5000
        let qty = rng.next_range(100, 5000);
        // extendedprice: $1.00 .. $100_000.00 → ×100 → 100..10_000_000
        let ep = rng.next_range(100, 10_000_000);
        // discount: 0.00 .. 0.10 (0%..10%) → ×100 → 0..10 — stored as percent×100 → 0..1000
        let disc = rng.next_range(0, 1000);
        // tax: 0.00 .. 0.08 → ×100 → 0..800
        let tax = rng.next_range(0, 800);
        // shipdate: days in [SHIPDATE_LO, SHIPDATE_HI]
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

// ─── Column writers ───────────────────────────────────────────────────────────

fn write_columns(out: &Path, cols: &Columns) -> std::io::Result<()> {
    fs::create_dir_all(out)?;

    // u8 columns — one byte per row, no endian concern.
    fs::write(out.join("l_returnflag.bin"), &cols.returnflag)?;
    fs::write(out.join("l_linestatus.bin"), &cols.linestatus)?;

    // u64 columns — 8 bytes per row, little-endian.
    write_u64_col(out.join("l_quantity.bin"), &cols.quantity)?;
    write_u64_col(out.join("l_extendedprice.bin"), &cols.extendedprice)?;
    write_u64_col(out.join("l_discount.bin"), &cols.discount)?;
    write_u64_col(out.join("l_tax.bin"), &cols.tax)?;

    // u32 column — 4 bytes per row, little-endian.
    write_u32_col(out.join("l_shipdate.bin"), &cols.shipdate)?;

    Ok(())
}

fn write_u64_col(path: PathBuf, data: &[u64]) -> std::io::Result<()> {
    let mut buf = Vec::with_capacity(data.len() * 8);
    for &v in data {
        buf.extend_from_slice(&v.to_le_bytes());
    }
    fs::write(path, buf)
}

fn write_u32_col(path: PathBuf, data: &[u32]) -> std::io::Result<()> {
    let mut buf = Vec::with_capacity(data.len() * 4);
    for &v in data {
        buf.extend_from_slice(&v.to_le_bytes());
    }
    fs::write(path, buf)
}

fn write_manifest(out: &Path, rows: u64) -> std::io::Result<()> {
    let m = Manifest {
        rows,
        columns: column_metas(),
    };
    let json = serde_json::to_string_pretty(&m)
        .map_err(|e| std::io::Error::new(std::io::ErrorKind::Other, e.to_string()))?;
    fs::write(out.join("manifest.json"), json)
}

// ─── dbgen mode ───────────────────────────────────────────────────────────────
//
// TPC-H lineitem | -delimited column layout (0-indexed):
//  0  l_orderkey        (skip)
//  1  l_partkey         (skip)
//  2  l_suppkey         (skip)
//  3  l_linenumber      (skip)
//  4  l_quantity        → u64 ×100
//  5  l_extendedprice   → u64 ×100
//  6  l_discount        → u64 ×100
//  7  l_tax             → u64 ×100
//  8  l_returnflag      → u8 (first byte)
//  9  l_linestatus      → u8 (first byte)
// 10  l_shipdate        → u32 days-since-epoch
// 11..15  (skip)

const IDX_QUANTITY: usize = 4;
const IDX_EXTENDEDPRICE: usize = 5;
const IDX_DISCOUNT: usize = 6;
const IDX_TAX: usize = 7;
const IDX_RETURNFLAG: usize = 8;
const IDX_LINESTATUS: usize = 9;
const IDX_SHIPDATE: usize = 10;

/// Parse "YYYY-MM-DD" → days since Unix epoch (1970-01-01 = day 0).
fn parse_date_to_epoch_days(s: &str) -> Option<u32> {
    let s = s.trim();
    let mut parts = s.splitn(3, '-');
    let y: i32 = parts.next()?.parse().ok()?;
    let m: u32 = parts.next()?.parse().ok()?;
    let d: u32 = parts.next()?.parse().ok()?;
    Some(gregorian_to_epoch_days(y, m, d))
}

/// Proleptic Gregorian calendar → days since 1970-01-01.
/// Uses the Julian Day Number formula; JDN(1970-01-01) = 2440588.
fn gregorian_to_epoch_days(y: i32, m: u32, d: u32) -> u32 {
    let a = (14i32 - m as i32) / 12;
    let y_ = y + 4800 - a;
    let m_ = m as i32 + 12 * a - 3;
    let jdn = d as i32 + (153 * m_ + 2) / 5 + 365 * y_ + y_ / 4 - y_ / 100 + y_ / 400 - 32045;
    (jdn - 2_440_588) as u32
}

/// Parse "12.34" → 1234 (×100 scaled integer).
fn parse_decimal_scaled(s: &str) -> Option<u64> {
    let s = s.trim();
    if let Some(dot) = s.find('.') {
        let int_part: u64 = if dot == 0 { 0 } else { s[..dot].parse().ok()? };
        let frac_str = &s[dot + 1..];
        let frac: u64 = match frac_str.len() {
            0 => 0,
            1 => frac_str.parse::<u64>().ok()? * 10,
            _ => frac_str[..2].parse().ok()?,
        };
        Some(int_part * 100 + frac)
    } else {
        let v: u64 = s.parse().ok()?;
        Some(v * 100)
    }
}

fn run_dbgen_mode(dbgen_path: Option<&Path>, sf: f64, out: &Path) -> std::io::Result<()> {
    let dbgen_bin = dbgen_path
        .map(|p| p.to_path_buf())
        .unwrap_or_else(|| PathBuf::from("dbgen"));

    // Create a temp work directory so dbgen can write lineitem.tbl.
    let tmpdir = std::env::temp_dir().join(format!("tpch-dbgen-{}", std::process::id()));
    fs::create_dir_all(&tmpdir)?;

    eprintln!("Running: {:?} -s {} -T L (cwd={:?})", dbgen_bin, sf, tmpdir);
    let run_result = Command::new(&dbgen_bin)
        .args(["-s", &sf.to_string(), "-T", "L"])
        .current_dir(&tmpdir)
        .status();

    match run_result {
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
            let _ = fs::remove_dir_all(&tmpdir);
            eprintln!("error: dbgen binary not found (searched: {:?})", dbgen_bin);
            eprintln!();
            eprintln!("  Install TPC-H dbgen from one of:");
            eprintln!("    https://github.com/electrum/tpch-dbgen  (community port)");
            eprintln!("    https://www.tpc.org/tpch/                (official TPC tools)");
            eprintln!();
            eprintln!("  Then either:");
            eprintln!("    • Add it to your PATH, or");
            eprintln!("    • Pass --dbgen-path /path/to/dbgen");
            std::process::exit(1);
        }
        Err(e) => {
            let _ = fs::remove_dir_all(&tmpdir);
            return Err(e);
        }
        Ok(status) if !status.success() => {
            let _ = fs::remove_dir_all(&tmpdir);
            return Err(std::io::Error::new(
                std::io::ErrorKind::Other,
                format!("dbgen exited with non-zero status: {}", status),
            ));
        }
        Ok(_) => {}
    }

    let tbl = tmpdir.join("lineitem.tbl");
    if !tbl.exists() {
        let _ = fs::remove_dir_all(&tmpdir);
        return Err(std::io::Error::new(
            std::io::ErrorKind::NotFound,
            format!("dbgen did not produce lineitem.tbl in {:?}", tmpdir),
        ));
    }

    let result = parse_tbl_and_write(&tbl, out);
    let _ = fs::remove_dir_all(&tmpdir);
    result
}

fn parse_tbl_and_write(tbl: &Path, out: &Path) -> std::io::Result<()> {
    let f = fs::File::open(tbl)?;
    let reader = BufReader::new(f);

    let mut returnflag: Vec<u8> = Vec::new();
    let mut linestatus: Vec<u8> = Vec::new();
    let mut quantity: Vec<u64> = Vec::new();
    let mut extendedprice: Vec<u64> = Vec::new();
    let mut discount: Vec<u64> = Vec::new();
    let mut tax: Vec<u64> = Vec::new();
    let mut shipdate: Vec<u32> = Vec::new();

    for (lineno, line) in reader.lines().enumerate() {
        let line = line?;
        let line = line.trim();
        if line.is_empty() {
            continue;
        }
        // dbgen uses '|' as delimiter; trailing '|' is common — split gives an empty tail.
        let fields: Vec<&str> = line.split('|').collect();
        if fields.len() < 16 {
            eprintln!(
                "warning: line {}: expected ≥16 fields, got {}; skipping",
                lineno + 1,
                fields.len()
            );
            continue;
        }

        macro_rules! field_err {
            ($col:expr, $val:expr) => {
                std::io::Error::new(
                    std::io::ErrorKind::InvalidData,
                    format!("line {}: bad {} value {:?}", lineno + 1, $col, $val),
                )
            };
        }

        let qty = parse_decimal_scaled(fields[IDX_QUANTITY])
            .ok_or_else(|| field_err!("l_quantity", fields[IDX_QUANTITY]))?;
        let ep = parse_decimal_scaled(fields[IDX_EXTENDEDPRICE])
            .ok_or_else(|| field_err!("l_extendedprice", fields[IDX_EXTENDEDPRICE]))?;
        let disc = parse_decimal_scaled(fields[IDX_DISCOUNT])
            .ok_or_else(|| field_err!("l_discount", fields[IDX_DISCOUNT]))?;
        let tx = parse_decimal_scaled(fields[IDX_TAX])
            .ok_or_else(|| field_err!("l_tax", fields[IDX_TAX]))?;
        let rf = fields[IDX_RETURNFLAG]
            .trim()
            .bytes()
            .next()
            .ok_or_else(|| field_err!("l_returnflag", fields[IDX_RETURNFLAG]))?;
        let ls = fields[IDX_LINESTATUS]
            .trim()
            .bytes()
            .next()
            .ok_or_else(|| field_err!("l_linestatus", fields[IDX_LINESTATUS]))?;
        let sd = parse_date_to_epoch_days(fields[IDX_SHIPDATE])
            .ok_or_else(|| field_err!("l_shipdate", fields[IDX_SHIPDATE]))?;

        returnflag.push(rf);
        linestatus.push(ls);
        quantity.push(qty);
        extendedprice.push(ep);
        discount.push(disc);
        tax.push(tx);
        shipdate.push(sd);
    }

    let rows = returnflag.len() as u64;
    eprintln!("Parsed {} rows from lineitem.tbl", rows);

    let cols = Columns {
        returnflag,
        linestatus,
        quantity,
        extendedprice,
        discount,
        tax,
        shipdate,
    };
    write_columns(out, &cols)?;
    write_manifest(out, rows)?;
    Ok(())
}

// ─── main ─────────────────────────────────────────────────────────────────────

fn main() {
    let args = parse_args();

    fs::create_dir_all(&args.out).unwrap_or_else(|e| {
        eprintln!(
            "error: cannot create output directory {:?}: {}",
            args.out, e
        );
        std::process::exit(1);
    });

    match args.mode {
        Mode::Dummy => {
            eprintln!("Generating {} dummy rows → {:?}", args.rows, args.out);
            let cols = generate_dummy(args.rows);
            write_columns(&args.out, &cols).unwrap_or_else(|e| {
                eprintln!("error writing columns: {}", e);
                std::process::exit(1);
            });
            write_manifest(&args.out, args.rows).unwrap_or_else(|e| {
                eprintln!("error writing manifest: {}", e);
                std::process::exit(1);
            });
            eprintln!("Done. Output: {:?}", args.out);
        }
        Mode::Dbgen => {
            eprintln!("Generating TPC-H SF-{} via dbgen → {:?}", args.sf, args.out);
            run_dbgen_mode(args.dbgen_path.as_deref(), args.sf, &args.out).unwrap_or_else(|e| {
                eprintln!("error: {}", e);
                std::process::exit(1);
            });
            eprintln!("Done. Output: {:?}", args.out);
        }
    }
}

// ─── Tests ────────────────────────────────────────────────────────────────────

#[cfg(test)]
mod tests {
    use super::*;

    /// Unique tempdir path for each test (no tempfile crate needed).
    fn test_tmpdir(label: &str) -> PathBuf {
        std::env::temp_dir().join(format!("tpch-test-{}-{}", label, std::process::id()))
    }

    #[test]
    fn dummy_1000_rows_byte_counts() {
        let dir = test_tmpdir("byte-counts");
        fs::create_dir_all(&dir).unwrap();

        let cols = generate_dummy(1000);
        write_columns(&dir, &cols).unwrap();
        write_manifest(&dir, 1000).unwrap();

        // manifest well-formed
        let raw = fs::read(dir.join("manifest.json")).unwrap();
        let v: serde_json::Value = serde_json::from_slice(&raw).unwrap();
        assert_eq!(v["rows"], 1000u64);
        assert_eq!(v["columns"].as_array().unwrap().len(), 7);

        // exact byte counts
        let rows = 1000u64;
        assert_eq!(
            fs::metadata(dir.join("l_returnflag.bin")).unwrap().len(),
            rows * 1
        );
        assert_eq!(
            fs::metadata(dir.join("l_linestatus.bin")).unwrap().len(),
            rows * 1
        );
        assert_eq!(
            fs::metadata(dir.join("l_quantity.bin")).unwrap().len(),
            rows * 8
        );
        assert_eq!(
            fs::metadata(dir.join("l_extendedprice.bin")).unwrap().len(),
            rows * 8
        );
        assert_eq!(
            fs::metadata(dir.join("l_discount.bin")).unwrap().len(),
            rows * 8
        );
        assert_eq!(fs::metadata(dir.join("l_tax.bin")).unwrap().len(), rows * 8);
        assert_eq!(
            fs::metadata(dir.join("l_shipdate.bin")).unwrap().len(),
            rows * 4
        );

        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn manifest_column_names_and_dtypes() {
        let dir = test_tmpdir("manifest");
        fs::create_dir_all(&dir).unwrap();
        let cols = generate_dummy(10);
        write_columns(&dir, &cols).unwrap();
        write_manifest(&dir, 10).unwrap();

        let raw = fs::read(dir.join("manifest.json")).unwrap();
        let v: serde_json::Value = serde_json::from_slice(&raw).unwrap();

        let columns = v["columns"].as_array().unwrap();
        let names: Vec<&str> = columns
            .iter()
            .map(|c| c["name"].as_str().unwrap())
            .collect();
        let dtypes: Vec<&str> = columns
            .iter()
            .map(|c| c["dtype"].as_str().unwrap())
            .collect();

        assert_eq!(
            names,
            [
                "l_returnflag",
                "l_linestatus",
                "l_quantity",
                "l_extendedprice",
                "l_discount",
                "l_tax",
                "l_shipdate",
            ]
        );
        assert_eq!(dtypes, ["u8", "u8", "u64", "u64", "u64", "u64", "u32"]);

        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn xorshift_is_deterministic() {
        let vals_a: Vec<u64> = {
            let mut rng = Xorshift64::new();
            (0..100).map(|_| rng.next_u64()).collect()
        };
        let vals_b: Vec<u64> = {
            let mut rng = Xorshift64::new();
            (0..100).map(|_| rng.next_u64()).collect()
        };
        assert_eq!(vals_a, vals_b);
    }

    #[test]
    fn parse_decimal_scaled_cases() {
        assert_eq!(parse_decimal_scaled("12.34"), Some(1234));
        assert_eq!(parse_decimal_scaled("0.01"), Some(1));
        assert_eq!(parse_decimal_scaled("100.00"), Some(10000));
        assert_eq!(parse_decimal_scaled("5"), Some(500));
        assert_eq!(parse_decimal_scaled("0.1"), Some(10));
        assert_eq!(parse_decimal_scaled("0.10"), Some(10));
        assert_eq!(parse_decimal_scaled("23.456"), Some(2345)); // truncates at 2 decimals
    }

    #[test]
    fn date_to_epoch_days() {
        // Unix epoch baseline.
        assert_eq!(parse_date_to_epoch_days("1970-01-01"), Some(0));
        // Well-known TPC-H reference: 1992-01-01 = 8035 days after epoch.
        assert_eq!(parse_date_to_epoch_days("1992-01-01"), Some(8035));
        // 1992-01-02 = 8036.
        assert_eq!(parse_date_to_epoch_days("1992-01-02"), Some(8036));
    }

    #[test]
    fn returnflag_values_are_valid() {
        let cols = generate_dummy(10_000);
        for &b in &cols.returnflag {
            assert!(
                b == b'A' || b == b'N' || b == b'R',
                "unexpected returnflag byte: {}",
                b,
            );
        }
        for &b in &cols.linestatus {
            assert!(b == b'F' || b == b'O', "unexpected linestatus byte: {}", b,);
        }
    }

    #[test]
    fn shipdate_in_valid_range() {
        let cols = generate_dummy(10_000);
        for &sd in &cols.shipdate {
            assert!(
                sd >= SHIPDATE_LO && sd <= SHIPDATE_HI,
                "shipdate {} out of range [{}, {}]",
                sd,
                SHIPDATE_LO,
                SHIPDATE_HI
            );
        }
    }
}
