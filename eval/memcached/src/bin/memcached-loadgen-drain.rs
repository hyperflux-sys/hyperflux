use std::net::{SocketAddr, TcpStream};
use std::path::PathBuf;
use std::time::{Duration, Instant};

use eval_memcached::drain::{
    driver_config_from_loadgen, latency_records_from_drain, read_drain_records,
};
use eval_memcached::write_run_outputs;
use memcached_common::loadgen::parse_loadgen_cfg;

fn main() {
    if let Err(e) = real_main() {
        eprintln!("memcached-loadgen-drain: {e}");
        std::process::exit(2);
    }
}

fn real_main() -> Result<(), String> {
    let mut addr = "10.77.0.41:11212".to_string();
    let mut config_path: Option<PathBuf> = None;
    let mut out_dir = PathBuf::from("results/memcached-hyperflux-local-switch");
    let mut backend_label = "hyperflux-local-switch".to_string();
    let mut server_tsc_khz = None;
    let mut connect_timeout = Duration::from_secs(60);

    let mut args = std::env::args().skip(1);
    while let Some(arg) = args.next() {
        match arg.as_str() {
            "--help" | "-h" => {
                print_help();
                return Ok(());
            }
            "--addr" => addr = next_value(&mut args, "--addr")?,
            "--config" => config_path = Some(PathBuf::from(next_value(&mut args, "--config")?)),
            "--out" => out_dir = PathBuf::from(next_value(&mut args, "--out")?),
            "--backend-label" => backend_label = next_value(&mut args, "--backend-label")?,
            "--server-tsc-khz" => {
                let value: u64 = parse_value(&mut args, "--server-tsc-khz")?;
                if value == 0 {
                    return Err("--server-tsc-khz must be > 0".to_string());
                }
                server_tsc_khz = Some(value);
            }
            "--connect-timeout" => {
                let seconds: f64 = parse_value(&mut args, "--connect-timeout")?;
                if !seconds.is_finite() || seconds <= 0.0 {
                    return Err("--connect-timeout must be finite and > 0".to_string());
                }
                connect_timeout = Duration::from_secs_f64(seconds);
            }
            other => return Err(format!("unknown argument {other}; use --help")),
        }
    }

    let config_path = config_path.ok_or_else(|| "--config is required".to_string())?;
    let config_bytes = std::fs::read(&config_path)
        .map_err(|e| format!("read {} failed: {e}", config_path.display()))?;
    let loadgen_cfg = parse_loadgen_cfg(&config_bytes).map_err(|e| e.to_string())?;
    let mut stream = connect_with_retry(&addr, connect_timeout)?;
    let (header, drain_records) = read_drain_records(&mut stream)?;
    let records = latency_records_from_drain(&drain_records);
    let driver_cfg =
        driver_config_from_loadgen(&loadgen_cfg, out_dir, backend_label, server_tsc_khz);
    let summary = write_run_outputs(
        &driver_cfg,
        &records,
        Duration::from_nanos(header.elapsed_ns),
        header.unsent_arrivals,
    )?;
    let or_inf = |value: Option<u64>| value.map_or("inf".to_string(), |value| value.to_string());
    println!(
        "memcached-loadgen-drain: backend={} profile={} ops={} offered_ops={} sent_ops={} goodput={:.3}% schedule_adherence={:.3}% latency_valid={} throughput={:.2}ops/s p99={}ns p99_loss_adjusted={}ns arrivals={} unsent_arrivals={} scheduled_p99={}ns wire_p99={}ns pipeline_wait_p99={}ns server_rx_ready_to_reply_start_p99={}ns server_recv_to_reply_start_p99={}ns server_exec_p99={}ns server_timing_samples={} server_rx_ready_timing_samples={} errors={}",
        summary.backend_label,
        summary.profile.as_str(),
        summary.total_ops,
        summary.offered_ops,
        summary.sent_ops,
        summary.goodput_pct,
        summary.schedule_adherence_pct,
        summary.latency_valid,
        summary.throughput_ops_s,
        summary.p99_ns,
        or_inf(summary.p99_loss_adjusted_ns),
        summary.arrivals,
        summary.unsent_arrivals,
        or_inf(summary.scheduled_p99_ns),
        summary.wire_p99_ns,
        summary.pipeline_wait_p99_ns,
        summary.server_rx_ready_to_reply_start_p99_ns,
        summary.server_recv_to_reply_start_p99_ns,
        summary.server_exec_p99_ns,
        summary.server_timing_samples,
        summary.server_rx_ready_timing_samples,
        summary.errors
    );
    Ok(())
}

fn connect_with_retry(addr: &str, timeout: Duration) -> Result<TcpStream, String> {
    let addr: SocketAddr = addr
        .parse()
        .map_err(|e| format!("invalid --addr {addr}: {e}"))?;
    let deadline = Instant::now() + timeout;
    loop {
        match TcpStream::connect_timeout(&addr, Duration::from_millis(200)) {
            Ok(stream) => return Ok(stream),
            Err(e) => {
                if Instant::now() >= deadline {
                    return Err(format!("connect {addr} failed: {e}"));
                }
                std::thread::sleep(Duration::from_millis(200));
            }
        }
    }
}

fn print_help() {
    println!(
        "Usage: memcached-loadgen-drain --config PATH [OPTIONS]\n\
         \n\
         Options:\n\
           --addr HOST:PORT          loadgen VM drain endpoint [default: 10.77.0.41:11212]\n\
           --config PATH            loadgen run.cfg used for the run\n\
           --out DIR                output directory for summary.json and raw/latency.csv\n\
           --backend-label LABEL    summary backend_label [default: hyperflux-local-switch]\n\
           --server-tsc-khz N       convert HyperFlux server timing cycles to ns\n\
           --connect-timeout SEC    wait for drain listener [default: 60]"
    );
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
