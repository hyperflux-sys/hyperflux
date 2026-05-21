use std::path::PathBuf;
use std::time::Duration;

use eval_x264::{DriverConfig, run_closed_loop};

fn main() {
    if let Err(e) = real_main() {
        eprintln!("x264-driver: {e}");
        std::process::exit(2);
    }
}

fn real_main() -> Result<(), String> {
    let cfg = parse_args()?;
    let summary = run_closed_loop(&cfg)?;
    println!(
        "backend={} requests={} errors={} throughput_req_s={:.2} p50_ms={:.3} p95_ms={:.3} p99_ms={:.3} max_ms={:.3}",
        summary.backend_label,
        summary.successful_requests,
        summary.errors,
        summary.throughput_req_s,
        ns_to_ms(summary.p50_ns),
        ns_to_ms(summary.p95_ns),
        ns_to_ms(summary.p99_ns),
        ns_to_ms(summary.max_ns)
    );
    Ok(())
}

fn parse_args() -> Result<DriverConfig, String> {
    let mut cfg = DriverConfig::default();
    let mut args = std::env::args().skip(1);
    while let Some(arg) = args.next() {
        match arg.as_str() {
            "--help" | "-h" => {
                print_help();
                std::process::exit(0);
            }
            "--addr" => cfg.addr = next_value(&mut args, "--addr")?,
            "--duration-sec" | "--duration" => {
                cfg.duration = Duration::from_secs_f64(parse_f64(&mut args, "--duration-sec")?)
            }
            "--connections" => cfg.connections = parse_value(&mut args, "--connections")?,
            "--width" => cfg.width = parse_value(&mut args, "--width")?,
            "--height" => cfg.height = parse_value(&mut args, "--height")?,
            "--frames" => cfg.frames = parse_value(&mut args, "--frames")?,
            "--qp" => cfg.qp = parse_value(&mut args, "--qp")?,
            "--search-range" => cfg.search_range = parse_value(&mut args, "--search-range")?,
            "--seed" => cfg.seed = parse_value(&mut args, "--seed")?,
            "--backend-label" => cfg.backend_label = next_value(&mut args, "--backend-label")?,
            "--out" => cfg.out_dir = PathBuf::from(next_value(&mut args, "--out")?),
            "--summary-json" => {
                cfg.summary_json = Some(PathBuf::from(next_value(&mut args, "--summary-json")?))
            }
            "--telemetry-log" => {
                cfg.telemetry_log = Some(PathBuf::from(next_value(&mut args, "--telemetry-log")?))
            }
            other => return Err(format!("unknown argument {other}; use --help")),
        }
    }
    Ok(cfg)
}

fn next_value(args: &mut impl Iterator<Item = String>, flag: &str) -> Result<String, String> {
    args.next()
        .ok_or_else(|| format!("{flag} requires a value"))
}

fn parse_value<T>(args: &mut impl Iterator<Item = String>, flag: &str) -> Result<T, String>
where
    T: std::str::FromStr,
    T::Err: std::fmt::Display,
{
    let value = next_value(args, flag)?;
    value
        .parse::<T>()
        .map_err(|e| format!("invalid {flag} value {value}: {e}"))
}

fn parse_f64(args: &mut impl Iterator<Item = String>, flag: &str) -> Result<f64, String> {
    let value: f64 = parse_value(args, flag)?;
    if !value.is_finite() || value <= 0.0 {
        return Err(format!("{flag} must be positive"));
    }
    Ok(value)
}

fn ns_to_ms(ns: u64) -> f64 {
    ns as f64 / 1_000_000.0
}

fn print_help() {
    println!(
        "Usage: x264-driver [OPTIONS]\n\
         \n\
         Closed-loop driver: each connection keeps exactly one encode request in flight.\n\
         \n\
         Options:\n\
           --addr HOST:PORT          target server [default: 127.0.0.1:9095]\n\
           --duration-sec N          measured duration [default: 10]\n\
           --connections N           closed-loop connections [default: 4]\n\
           --width N                 frame width [default: 352]\n\
           --height N                frame height [default: 288]\n\
           --frames N                frames per request [default: 8]\n\
           --qp N                    quantizer [default: 26]\n\
           --search-range N          motion search range [default: 16]\n\
           --seed N                  deterministic frame seed [default: 1]\n\
           --backend-label LABEL     summary backend label [default: linux]\n\
           --out DIR                 output directory [default: results/x264]\n\
           --summary-json PATH       optional summary JSON path\n\
           --telemetry-log PATH      optional per-request JSONL path"
    );
}
