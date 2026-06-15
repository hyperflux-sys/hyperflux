use std::path::PathBuf;
use std::time::Duration;

use eval_webserver::{DriverConfig, RatePhase, parse_endpoint, run_wrk2};

fn main() {
    if let Err(e) = real_main() {
        eprintln!("webserver-wrk2-driver: {e}");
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
            "--endpoint" => {
                let value = next_value(&mut args, "--endpoint")?;
                cfg.endpoint = parse_endpoint(&value).ok_or_else(|| {
                    format!("invalid --endpoint {value}; expected plaintext|json|compute[:iters]")
                })?;
            }
            "--threads" => cfg.threads = parse_value(&mut args, "--threads")?,
            "--connections" => cfg.connections = parse_value(&mut args, "--connections")?,
            "--rate-rps" => cfg.rate_rps = parse_value(&mut args, "--rate-rps")?,
            "--rate-phase" => {
                let value = next_value(&mut args, "--rate-phase")?;
                cfg.rate_phases.push(parse_rate_phase(&value)?);
            }
            "--duration" => {
                let seconds: f64 = parse_value(&mut args, "--duration")?;
                if !seconds.is_finite() || seconds <= 0.0 {
                    return Err("--duration must be finite and > 0".to_string());
                }
                cfg.duration = Duration::from_secs_f64(seconds);
            }
            "--warmup-seconds" => cfg.warmup_seconds = parse_value(&mut args, "--warmup-seconds")?,
            "--sample-interval-seconds" => {
                let seconds: f64 = parse_value(&mut args, "--sample-interval-seconds")?;
                if !seconds.is_finite() || seconds <= 0.0 {
                    return Err("--sample-interval-seconds must be finite and > 0".to_string());
                }
                cfg.sample_interval = Some(Duration::from_secs_f64(seconds));
            }
            "--backend-label" => cfg.backend_label = next_value(&mut args, "--backend-label")?,
            "--wrk2" => cfg.wrk2_path = Some(PathBuf::from(next_value(&mut args, "--wrk2")?)),
            "--out" => cfg.out_dir = PathBuf::from(next_value(&mut args, "--out")?),
            other => return Err(format!("unknown argument {other}; use --help")),
        }
    }

    let summary = run_wrk2(&cfg)?;
    println!(
        "webserver-wrk2-driver: backend={} endpoint={} requests={} measured_rps={:.2} p99={}ns errors={}",
        summary.backend_label,
        summary.endpoint,
        summary.measured_requests,
        summary.measured_requests_per_sec,
        summary.p99_ns,
        summary.errors
    );
    Ok(())
}

fn print_help() {
    println!(
        "Usage: webserver-wrk2-driver [OPTIONS]\n\
         \n\
         Options:\n\
           --addr HOST:PORT              HTTP endpoint [default: 127.0.0.1:8080]\n\
           --endpoint plaintext|json|compute[:iters] [default: compute:32000]\n\
           --threads N                  wrk2 threads [default: 4]\n\
           --connections N              wrk2 connections [default: 64]\n\
           --rate-rps N                 fixed offered rate [default: 10000]\n\
           --rate-phase NAME:SECONDS:RPS[:MEASURED]\n\
                                        append one phased offered-load segment; RPS=0 requires MEASURED=false\n\
           --duration SECONDS           measured duration [default: 10]\n\
           --warmup-seconds N           optional wrk2 warmup [default: 0]\n\
           --sample-interval-seconds N   split phases into N-second wrk2 bins for time-series summaries\n\
           --backend-label LABEL        linux|hyperflux|firecracker metadata [default: linux]\n\
           --wrk2 PATH                  wrk2 binary [default: deps/wrk2/wrk]\n\
           --out DIR                    output directory [default: results/webserver]"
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
