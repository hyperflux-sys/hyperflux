use std::path::PathBuf;
use std::time::Duration;

use eval_memcached::{DriverConfig, RatePhase, prepare_measured, run_prepared, warmup};
use memcached_common::workload::WorkloadProfile;

/// Announces on stderr that the first rate phase starts now.
/// `bench/lib/memcached-driver.sh` waits for exactly this line.
const WORKLOAD_STARTED: &str = "memcached-driver: workload started";

fn main() {
    if let Err(e) = real_main() {
        eprintln!("memcached-driver: {e}");
        std::process::exit(2);
    }
}

fn real_main() -> Result<(), String> {
    let mut cfg = DriverConfig::default();
    let mut args = std::env::args().skip(1);
    while let Some(arg) = args.next() {
        match arg.as_str() {
            "--help" | "-h" => {
                print_help();
                return Ok(());
            }
            "--addr" => cfg.addr = next_value(&mut args, "--addr")?,
            "--profile" => {
                let v = next_value(&mut args, "--profile")?;
                cfg.profile = WorkloadProfile::parse(&v).ok_or_else(|| {
                    format!("invalid --profile {v}; expected ycsb-a|ycsb-b|ycsb-c")
                })?;
            }
            "--keyspace" => cfg.keyspace = parse_value(&mut args, "--keyspace")?,
            "--value-bytes" => cfg.value_bytes = parse_value(&mut args, "--value-bytes")?,
            "--cache-mb" => cfg.cache_mb = parse_value(&mut args, "--cache-mb")?,
            "--connections" => cfg.connections = parse_value(&mut args, "--connections")?,
            "--local-port-base" => {
                cfg.local_port_base = Some(parse_value(&mut args, "--local-port-base")?)
            }
            "--pipeline-window" => {
                cfg.pipeline_window = parse_value(&mut args, "--pipeline-window")?
            }
            "--rate-rps" => cfg.rate_rps = parse_value(&mut args, "--rate-rps")?,
            "--rate-phase" => {
                let v = next_value(&mut args, "--rate-phase")?;
                cfg.rate_phases.push(parse_rate_phase(&v)?);
            }
            "--duration" => {
                let seconds: f64 = parse_value(&mut args, "--duration")?;
                if !seconds.is_finite() || seconds <= 0.0 {
                    return Err("--duration must be finite and > 0".to_string());
                }
                cfg.duration = Duration::from_secs_f64(seconds);
            }
            "--warmup-ops" => cfg.warmup_ops = parse_value(&mut args, "--warmup-ops")?,
            "--seed" => cfg.seed = parse_value(&mut args, "--seed")?,
            "--backend-label" => cfg.backend_label = next_value(&mut args, "--backend-label")?,
            "--server-tsc-khz" => {
                let value: u64 = parse_value(&mut args, "--server-tsc-khz")?;
                if value == 0 {
                    return Err("--server-tsc-khz must be > 0".to_string());
                }
                cfg.server_tsc_khz = Some(value);
            }
            "--out" => cfg.out_dir = PathBuf::from(next_value(&mut args, "--out")?),
            other => return Err(format!("unknown argument {other}; use --help")),
        }
    }

    warmup(&cfg)?;
    let prepared = prepare_measured(&cfg)?;
    // The scripts time other work, such as a second VM's load, from this line.
    // Loading the keys takes seconds and depends on the VM's round-trip time, so
    // the launch of this process is not a usable origin.
    eprintln!("{WORKLOAD_STARTED}");
    let summary = run_prepared(prepared, None, None)?;
    let or_inf = |value: Option<u64>| value.map_or("inf".to_string(), |value| value.to_string());
    println!(
        "memcached-driver: backend={} profile={} ops={} offered_ops={} sent_ops={} goodput={:.3}% schedule_adherence={:.3}% latency_valid={} throughput={:.2}ops/s p99={}ns p99_loss_adjusted={}ns arrivals={} unsent_arrivals={} scheduled_p99={}ns wire_p99={}ns pipeline_wait_p99={}ns server_rx_ready_to_reply_start_p99={}ns server_recv_to_reply_start_p99={}ns server_exec_p99={}ns server_timing_samples={} server_rx_ready_timing_samples={} errors={}",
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

fn print_help() {
    println!(
        "Usage: memcached-driver [OPTIONS]\n\
         \n\
         Options:\n\
           --addr HOST:PORT              memcached TCP endpoint [default: 127.0.0.1:11211]\n\
           --profile ycsb-a|ycsb-b|ycsb-c [default: ycsb-b]\n\
           --keyspace N                 logical key count [default: 100000]\n\
           --value-bytes N              value size [default: 256]\n\
           --cache-mb N                 cache size metadata [default: 64]\n\
           --connections N              persistent client connections [default: 8]\n\
           --local-port-base N          bind connection i to local port N+i [default: disabled]\n\
           --pipeline-window N          max in-flight requests per connection [default: 1]\n\
           --rate-rps N                 aggregate offered rate [default: 10000]\n\
           --rate-phase NAME:SECONDS:RPS[:MEASURED]\n\
                                        append one phased offered-load segment; RPS=0 requires MEASURED=false\n\
           --duration SECONDS           measured duration [default: 10]\n\
           --warmup-ops N               warmup SETs; 0 means keyspace [default: 0]\n\
           --seed N                     deterministic seed [default: 1]\n\
           --backend-label LABEL        linux|hyperflux metadata [default: linux]\n\
           --server-tsc-khz N           convert HyperFlux server timing cycles to ns\n\
           --out DIR                    output directory [default: results/memcached]"
    );
}

fn parse_rate_phase(spec: &str) -> Result<RatePhase, String> {
    let mut parts = spec.split(':');
    let name = parts
        .next()
        .ok_or_else(|| "rate phase must be NAME:SECONDS:RPS[:MEASURED]".to_string())?;
    let seconds = parts
        .next()
        .ok_or_else(|| "rate phase must include SECONDS".to_string())?;
    let rate = parts
        .next()
        .ok_or_else(|| "rate phase must include RPS".to_string())?;
    let measured = parts.next();
    if parts.next().is_some() {
        return Err(format!(
            "invalid --rate-phase {spec}; expected NAME:SECONDS:RPS[:MEASURED]"
        ));
    }
    if name.trim().is_empty() {
        return Err("rate phase name must be nonempty".to_string());
    }
    let seconds: f64 = seconds
        .parse()
        .map_err(|e| format!("invalid rate phase seconds in {spec}: {e}"))?;
    if !seconds.is_finite() || seconds <= 0.0 {
        return Err(format!("invalid rate phase seconds in {spec}: must be > 0"));
    }
    let rate_rps: f64 = rate
        .parse()
        .map_err(|e| format!("invalid rate phase rps in {spec}: {e}"))?;
    if !rate_rps.is_finite() || rate_rps < 0.0 {
        return Err(format!("invalid rate phase rps in {spec}: must be >= 0"));
    }
    let measured = match measured.unwrap_or("true") {
        "1" | "true" | "yes" | "measured" => true,
        "0" | "false" | "no" | "unmeasured" => false,
        other => {
            return Err(format!(
                "invalid rate phase measured flag {other}; expected true|false"
            ));
        }
    };
    if measured && rate_rps == 0.0 {
        return Err(format!(
            "invalid rate phase rps in {spec}: measured zero-rate phases are not allowed"
        ));
    }
    Ok(RatePhase {
        name: name.to_string(),
        duration: Duration::from_secs_f64(seconds),
        rate_rps,
        measured,
    })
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parse_rate_phase_allows_unmeasured_zero_rate() {
        let phase = parse_rate_phase("drain:10:0:false").unwrap();
        assert_eq!(phase.name, "drain");
        assert_eq!(phase.duration, Duration::from_secs(10));
        assert_eq!(phase.rate_rps, 0.0);
        assert!(!phase.measured);
    }

    #[test]
    fn parse_rate_phase_rejects_measured_zero_rate() {
        assert!(parse_rate_phase("measure:10:0:true").is_err());
    }
}
