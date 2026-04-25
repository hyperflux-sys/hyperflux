//! Host-side TPC-H Q1/Q6 reference runner.
//!
//! Loads the packed-column lineitem dataset (same format the guest apps read)
//! and prints the canonical Q1 and Q6 answers. Output is in two forms:
//!
//! 1. Raw (×100-scaled integer) — what the guest reply payload contains
//!    byte-for-byte. Used to cross-check against guest output.
//! 2. Decimal (rescaled) — what the TPC-H spec answer files publish. Used to
//!    eyeball against `third_party/tpch-kit/dbgen/answers/q1.out` or `q6.out`.
//!
//! Usage:
//!   cargo run --manifest-path eval/tpch/Cargo.toml --release \
//!     --bin tpch-reference-run -- --dataset eval/tpch/dataset/sf-1
//!
//! Default --dataset is "eval/tpch/dataset/sf-1" relative to the repo root
//! discovered via `git rev-parse --show-toplevel`.

use std::path::{Path, PathBuf};
use std::process::Command;

use tpch_dataset_gen::reference::{load_columns, q1_reference, q6_reference, GROUP_KEYS};

fn main() -> std::io::Result<()> {
    let args: Vec<String> = std::env::args().collect();
    let mut dataset: Option<PathBuf> = None;

    let mut i = 1;
    while i < args.len() {
        match args[i].as_str() {
            "--dataset" => {
                dataset = Some(PathBuf::from(&args[i + 1]));
                i += 2;
            }
            "-h" | "--help" => {
                eprintln!("Usage: tpch-reference-run [--dataset DIR]");
                eprintln!("  --dataset DIR   packed-column dataset dir");
                eprintln!("                  (default: <repo>/eval/tpch/dataset/sf-1)");
                return Ok(());
            }
            other => {
                eprintln!("unknown arg: {other}");
                std::process::exit(2);
            }
        }
    }

    let dataset = dataset.unwrap_or_else(default_dataset_path);
    if !dataset.is_dir() {
        eprintln!("error: dataset dir not found: {}", dataset.display());
        eprintln!("generate one with: eval/tpch/scripts/gen-dataset.sh --sf 1");
        std::process::exit(1);
    }

    println!("loading columns from {} ...", dataset.display());
    let t0 = std::time::Instant::now();
    let cols = load_columns(&dataset)?;
    let load_ms = t0.elapsed().as_millis();
    println!("  loaded {} rows in {} ms", cols.rows, load_ms);
    println!();

    // ── Q1 ────────────────────────────────────────────────────────────────
    println!("=== Q1 reference (pricing summary aggregate) ===");
    let t0 = std::time::Instant::now();
    let q1 = q1_reference(&cols);
    let q1_ms = t0.elapsed().as_millis();
    println!("computed in {} ms", q1_ms);
    println!();

    println!("Raw (×100-scaled integers — byte-exact guest reply payload):");
    println!(
        "{:<4} {:<4} {:>18} {:>22} {:>22} {:>22} {:>16} {:>12}",
        "rf",
        "ls",
        "sum_qty",
        "sum_base_price",
        "sum_disc_price",
        "sum_charge",
        "sum_disc",
        "count"
    );
    for (g, acc) in q1.iter().enumerate() {
        let (rf, ls) = GROUP_KEYS[g];
        println!(
            "{:<4} {:<4} {:>18} {:>22} {:>22} {:>22} {:>16} {:>12}",
            rf as char,
            ls as char,
            acc.sum_qty,
            acc.sum_base_price,
            acc.sum_disc_price,
            acc.sum_charge,
            acc.sum_disc,
            acc.count
        );
    }
    println!();

    println!("Decimal (rescaled for eyeball comparison vs answers/q1.out):");
    println!(
        "{:<4} {:<4} {:>14} {:>18} {:>18} {:>18} {:>10} {:>12} {:>10} {:>10}",
        "rf",
        "ls",
        "sum_qty",
        "sum_base_price",
        "sum_disc_price",
        "sum_charge",
        "avg_qty",
        "avg_price",
        "avg_disc",
        "count"
    );
    for (g, acc) in q1.iter().enumerate() {
        let (rf, ls) = GROUP_KEYS[g];
        if acc.count == 0 {
            continue;
        }
        // Scaling: sum_qty & sum_base_price × 100; disc_price × 10_000; charge × 1_000_000.
        let sum_qty = acc.sum_qty as f64 / 100.0;
        let sum_base_price = acc.sum_base_price as f64 / 100.0;
        let sum_disc_price = acc.sum_disc_price as f64 / 10_000.0;
        let sum_charge = acc.sum_charge as f64 / 1_000_000.0;
        let avg_qty = sum_qty / acc.count as f64;
        let avg_price = sum_base_price / acc.count as f64;
        // sum_disc is stored ×100 (each row contributes 0..100); avg = sum_disc / count / 100.
        let avg_disc = (acc.sum_disc as f64 / acc.count as f64) / 100.0;
        println!(
            "{:<4} {:<4} {:>14.2} {:>18.2} {:>18.2} {:>18.2} {:>10.2} {:>12.2} {:>10.2} {:>10}",
            rf as char,
            ls as char,
            sum_qty,
            sum_base_price,
            sum_disc_price,
            sum_charge,
            avg_qty,
            avg_price,
            avg_disc,
            acc.count
        );
    }
    println!();

    // ── Q6 ────────────────────────────────────────────────────────────────
    println!("=== Q6 reference (forecasting revenue change) ===");
    let t0 = std::time::Instant::now();
    let q6 = q6_reference(&cols);
    let q6_ms = t0.elapsed().as_millis();
    println!("computed in {} ms", q6_ms);
    println!();

    // Q6 raw is u128; byte-exact with guest reply's (result_lo | result_hi << 64).
    // Rescale: ep×disc where both are ×100-scaled → u128 ×10_000 from true decimal revenue.
    let q6_decimal = q6 as f64 / 10_000.0;
    println!("Raw (u128, byte-exact guest reply):      {}", q6);
    println!("Decimal revenue (u128 / 10_000):         {:.2}", q6_decimal);

    Ok(())
}

fn default_dataset_path() -> PathBuf {
    // Best-effort: find repo root via git; fall back to cwd/eval/tpch/dataset/sf-1.
    let output = Command::new("git")
        .args(["rev-parse", "--show-toplevel"])
        .output();
    match output {
        Ok(out) if out.status.success() => {
            let root = String::from_utf8_lossy(&out.stdout).trim().to_string();
            Path::new(&root).join("eval/tpch/dataset/sf-1")
        }
        _ => PathBuf::from("eval/tpch/dataset/sf-1"),
    }
}
