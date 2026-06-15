use std::fs::{self, File};
use std::io::Write;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::thread;
use std::time::Duration;

use webserver_common::{Endpoint, endpoint_path, route_name};

#[derive(Debug, Clone)]
pub struct RatePhase {
    pub name: String,
    pub duration: Duration,
    pub rate_rps: f64,
    pub measured: bool,
}

#[derive(Debug, Clone)]
pub struct DriverConfig {
    pub addr: String,
    pub endpoint: Endpoint,
    pub threads: usize,
    pub connections: usize,
    pub rate_rps: f64,
    pub rate_phases: Vec<RatePhase>,
    pub duration: Duration,
    pub warmup_seconds: u64,
    pub backend_label: String,
    pub out_dir: PathBuf,
    pub wrk2_path: Option<PathBuf>,
    pub sample_interval: Option<Duration>,
}

impl Default for DriverConfig {
    fn default() -> Self {
        Self {
            addr: "127.0.0.1:8080".to_string(),
            endpoint: Endpoint::Compute {
                iters: webserver_common::DEFAULT_COMPUTE_ITERS,
            },
            threads: 4,
            connections: 64,
            rate_rps: 10_000.0,
            rate_phases: Vec::new(),
            duration: Duration::from_secs(10),
            warmup_seconds: 0,
            backend_label: "linux".to_string(),
            out_dir: PathBuf::from("results/webserver"),
            wrk2_path: None,
            sample_interval: None,
        }
    }
}

#[derive(Debug, Clone)]
pub struct PhaseSummary {
    pub name: String,
    pub measured: bool,
    pub duration_s: f64,
    pub target_rps: f64,
    pub requests: u64,
    pub requests_per_sec: f64,
    pub transfer_per_sec: String,
    pub p50_ns: u64,
    pub p75_ns: u64,
    pub p90_ns: u64,
    pub p95_ns: u64,
    pub p99_ns: u64,
    pub p999_ns: u64,
    pub p9999_ns: u64,
    pub max_ns: u64,
    pub socket_errors: u64,
}

impl PhaseSummary {
    fn empty(name: String, measured: bool, duration: Duration, target_rps: f64) -> Self {
        Self {
            name,
            measured,
            duration_s: duration.as_secs_f64(),
            target_rps,
            requests: 0,
            requests_per_sec: 0.0,
            transfer_per_sec: String::new(),
            p50_ns: 0,
            p75_ns: 0,
            p90_ns: 0,
            p95_ns: 0,
            p99_ns: 0,
            p999_ns: 0,
            p9999_ns: 0,
            max_ns: 0,
            socket_errors: 0,
        }
    }
}

#[derive(Debug, Clone)]
pub struct IntervalSummary {
    pub phase_name: String,
    pub interval_name: String,
    pub bin_index: usize,
    pub measured: bool,
    pub start_offset_s: f64,
    pub end_offset_s: f64,
    pub duration_s: f64,
    pub target_rps: f64,
    pub requests: u64,
    pub requests_per_sec: f64,
    pub transfer_per_sec: String,
    pub p50_ns: u64,
    pub p75_ns: u64,
    pub p90_ns: u64,
    pub p95_ns: u64,
    pub p99_ns: u64,
    pub p999_ns: u64,
    pub p9999_ns: u64,
    pub max_ns: u64,
    pub socket_errors: u64,
}

#[derive(Debug, Clone)]
pub struct RunSummary {
    pub backend_label: String,
    pub endpoint: String,
    pub url: String,
    pub threads: usize,
    pub connections: usize,
    pub rate_rps: f64,
    pub duration_s: f64,
    pub total_requests: u64,
    pub measured_requests: u64,
    pub measured_requests_per_sec: f64,
    pub errors: u64,
    pub p50_ns: u64,
    pub p95_ns: u64,
    pub p99_ns: u64,
    pub p999_ns: u64,
    pub phases: Vec<PhaseSummary>,
    pub intervals: Vec<IntervalSummary>,
}

pub fn run_wrk2(cfg: &DriverConfig) -> Result<RunSummary, String> {
    validate_config(cfg)?;
    let wrk2 = cfg.wrk2_path.clone().unwrap_or_else(default_wrk2_path);
    if !wrk2.is_file() {
        return Err(format!(
            "wrk2 binary missing at {}; run eval/webserver/scripts/build-wrk2.sh --build",
            wrk2.display()
        ));
    }

    fs::create_dir_all(cfg.out_dir.join("raw"))
        .map_err(|e| format!("create {} failed: {e}", cfg.out_dir.display()))?;
    let url = format!("http://{}{}", cfg.addr, endpoint_path(cfg.endpoint));

    if cfg.warmup_seconds > 0 {
        let warmup_rate = cfg.rate_rps.min(1000.0).max(1.0);
        let warmup = RatePhase {
            name: "warmup".to_string(),
            duration: Duration::from_secs(cfg.warmup_seconds),
            rate_rps: warmup_rate,
            measured: false,
        };
        let _ = run_phase(cfg, &wrk2, &url, &warmup, 0)?;
    }

    let phases = effective_phases(cfg);
    let (summaries, intervals) = if can_run_native_phased_wrk2(cfg, &phases) {
        run_phases_native(cfg, &wrk2, &url, &phases)?
    } else {
        let mut summaries = Vec::with_capacity(phases.len());
        let mut intervals = Vec::new();
        let mut phase_start = Duration::ZERO;
        for (idx, phase) in phases.iter().enumerate() {
            let (summary, mut phase_intervals) =
                run_phase_with_intervals(cfg, &wrk2, &url, phase, idx + 1, phase_start)?;
            summaries.push(summary);
            intervals.append(&mut phase_intervals);
            phase_start += phase.duration;
        }
        (summaries, intervals)
    };
    let summary = summarize(cfg, &url, summaries, intervals);
    write_summary_json(cfg, &summary)?;
    Ok(summary)
}

fn can_run_native_phased_wrk2(cfg: &DriverConfig, phases: &[RatePhase]) -> bool {
    cfg.sample_interval.is_some()
        && !cfg.rate_phases.is_empty()
        && phases.iter().all(|phase| {
            phase.rate_rps.is_finite()
                && phase.rate_rps > 0.0
                && phase
                    .name
                    .chars()
                    .all(|ch| ch.is_ascii_alphanumeric() || ch == '_' || ch == '-')
        })
}

fn run_phases_native(
    cfg: &DriverConfig,
    wrk2: &Path,
    url: &str,
    phases: &[RatePhase],
) -> Result<(Vec<PhaseSummary>, Vec<IntervalSummary>), String> {
    let stdout_path = cfg.out_dir.join("raw/wrk2-phased.stdout");
    let stderr_path = cfg.out_dir.join("raw/wrk2-phased.stderr");
    let duration = format_duration(
        phases
            .iter()
            .fold(Duration::ZERO, |acc, phase| acc + phase.duration),
    );
    let first_rate = phases
        .first()
        .map(|phase| format!("{:.0}", phase.rate_rps))
        .unwrap_or_else(|| format!("{:.0}", cfg.rate_rps));

    let mut command = Command::new(wrk2);
    command
        .arg("-t")
        .arg(cfg.threads.to_string())
        .arg("-c")
        .arg(cfg.connections.to_string())
        .arg("-d")
        .arg(duration)
        .arg("-R")
        .arg(first_rate)
        .arg("--latency");
    if let Some(interval) = cfg.sample_interval {
        command
            .arg("--hf-sample-interval")
            .arg(format_duration(interval));
    }
    for phase in phases {
        command.arg("--hf-phase").arg(format!(
            "{}:{}:{:.0}:{}",
            phase.name,
            format_duration(phase.duration),
            phase.rate_rps,
            if phase.measured { 1 } else { 0 }
        ));
    }
    let output = command
        .arg(url)
        .output()
        .map_err(|e| format!("failed to run {}: {e}", wrk2.display()))?;
    fs::write(&stdout_path, &output.stdout)
        .map_err(|e| format!("write {} failed: {e}", stdout_path.display()))?;
    fs::write(&stderr_path, &output.stderr)
        .map_err(|e| format!("write {} failed: {e}", stderr_path.display()))?;
    if !output.status.success() {
        return Err(format!(
            "wrk2 phased run failed with status {}; stdout={} stderr={}",
            output.status,
            stdout_path.display(),
            stderr_path.display()
        ));
    }

    let stdout = String::from_utf8_lossy(&output.stdout);
    let intervals = parse_hf_intervals(&stdout)?;
    if intervals.is_empty() {
        return Err(format!(
            "wrk2 phased run emitted no HF_INTERVAL records; stdout={}",
            stdout_path.display()
        ));
    }

    let summaries = phases
        .iter()
        .map(|phase| {
            let phase_intervals = intervals
                .iter()
                .filter(|interval| interval.phase_name == phase.name)
                .cloned()
                .collect::<Vec<_>>();
            aggregate_phase_summary_from_intervals(phase, &phase_intervals)
        })
        .collect::<Vec<_>>();

    Ok((summaries, intervals))
}

fn run_phase_with_intervals(
    cfg: &DriverConfig,
    wrk2: &Path,
    url: &str,
    phase: &RatePhase,
    phase_idx: usize,
    phase_start: Duration,
) -> Result<(PhaseSummary, Vec<IntervalSummary>), String> {
    let Some(interval) = cfg.sample_interval else {
        let summary = run_phase(cfg, wrk2, url, phase, phase_idx)?;
        let interval = interval_from_summary(&phase.name, 0, phase_start, &summary);
        return Ok((summary, vec![interval]));
    };

    if interval.is_zero() {
        return Err("sample_interval must be > 0 when set".to_string());
    }
    if !phase.measured || interval >= phase.duration {
        let summary = run_phase(cfg, wrk2, url, phase, phase_idx)?;
        let interval = interval_from_summary(&phase.name, 0, phase_start, &summary);
        return Ok((summary, vec![interval]));
    }

    let mut elapsed = Duration::ZERO;
    let mut bin_idx = 0usize;
    let mut bin_summaries = Vec::new();
    let mut interval_summaries = Vec::new();
    while elapsed < phase.duration {
        let remaining = phase.duration - elapsed;
        let duration = remaining.min(interval);
        let bin_phase = RatePhase {
            name: format!("{}__bin{:04}", phase.name, bin_idx),
            duration,
            rate_rps: phase.rate_rps,
            measured: phase.measured,
        };
        let summary = run_phase(
            cfg,
            wrk2,
            url,
            &bin_phase,
            phase_idx.saturating_mul(1000).saturating_add(bin_idx + 1),
        )?;
        interval_summaries.push(interval_from_summary(
            &phase.name,
            bin_idx,
            phase_start + elapsed,
            &summary,
        ));
        bin_summaries.push(summary);
        elapsed += duration;
        bin_idx += 1;
    }

    Ok((
        aggregate_phase_summary(phase, &bin_summaries),
        interval_summaries,
    ))
}

fn run_phase(
    cfg: &DriverConfig,
    wrk2: &Path,
    url: &str,
    phase: &RatePhase,
    idx: usize,
) -> Result<PhaseSummary, String> {
    let safe_name = sanitize_name(&phase.name);
    let stdout_path = cfg
        .out_dir
        .join(format!("raw/wrk2-{idx:02}-{safe_name}.stdout"));
    let stderr_path = cfg
        .out_dir
        .join(format!("raw/wrk2-{idx:02}-{safe_name}.stderr"));
    if phase.rate_rps == 0.0 {
        fs::write(
            &stdout_path,
            format!(
                "zero-rate phase '{}' skipped for {:.3}s\n",
                phase.name,
                phase.duration.as_secs_f64()
            ),
        )
        .map_err(|e| format!("write {} failed: {e}", stdout_path.display()))?;
        fs::write(&stderr_path, b"")
            .map_err(|e| format!("write {} failed: {e}", stderr_path.display()))?;
        thread::sleep(phase.duration);
        return Ok(PhaseSummary::empty(
            phase.name.clone(),
            phase.measured,
            phase.duration,
            phase.rate_rps,
        ));
    }
    let duration = format_duration(phase.duration);
    let rate = format!("{:.0}", phase.rate_rps);
    let output = Command::new(wrk2)
        .arg("-t")
        .arg(cfg.threads.to_string())
        .arg("-c")
        .arg(cfg.connections.to_string())
        .arg("-d")
        .arg(duration)
        .arg("-R")
        .arg(rate)
        .arg("--latency")
        .arg(url)
        .output()
        .map_err(|e| format!("failed to run {}: {e}", wrk2.display()))?;
    fs::write(&stdout_path, &output.stdout)
        .map_err(|e| format!("write {} failed: {e}", stdout_path.display()))?;
    fs::write(&stderr_path, &output.stderr)
        .map_err(|e| format!("write {} failed: {e}", stderr_path.display()))?;
    if !output.status.success() {
        return Err(format!(
            "wrk2 phase '{}' failed with status {}; stdout={} stderr={}",
            phase.name,
            output.status,
            stdout_path.display(),
            stderr_path.display()
        ));
    }
    let stdout = String::from_utf8_lossy(&output.stdout);
    parse_wrk2_output(&stdout, phase)
}

fn parse_wrk2_output(stdout: &str, phase: &RatePhase) -> Result<PhaseSummary, String> {
    let mut summary = PhaseSummary::empty(
        phase.name.clone(),
        phase.measured,
        phase.duration,
        phase.rate_rps,
    );
    for raw in stdout.lines() {
        let line = raw.trim();
        if let Some(value) = line.strip_prefix("Requests/sec:") {
            summary.requests_per_sec = value.trim().parse::<f64>().unwrap_or(0.0);
            continue;
        }
        if let Some(value) = line.strip_prefix("Transfer/sec:") {
            summary.transfer_per_sec = value.trim().to_string();
            continue;
        }
        if let Some((requests, _)) = line.split_once(" requests in ") {
            summary.requests = requests.trim().parse::<u64>().unwrap_or(0);
            continue;
        }
        if let Some(rest) = line.strip_prefix("Socket errors:") {
            summary.socket_errors = parse_socket_errors(rest);
            continue;
        }
        let mut parts = line.split_whitespace();
        let Some(percentile) = parts.next() else {
            continue;
        };
        let Some(value) = parts.next() else {
            continue;
        };

        if percentile.ends_with('%') {
            let Ok(pct) = percentile.trim_end_matches('%').parse::<f64>() else {
                continue;
            };
            let Some(ns) = parse_latency_ns(value) else {
                continue;
            };
            record_percentile(&mut summary, pct, ns);
            continue;
        }

        if let (Some(ns), Ok(fraction)) = (
            parse_wrk2_spectrum_value_ns(percentile),
            value.parse::<f64>(),
        ) {
            record_spectrum_percentile(&mut summary, fraction * 100.0, ns);
        }
    }
    if summary.requests == 0 && summary.requests_per_sec == 0.0 {
        return Err(format!(
            "could not parse wrk2 output for phase '{}'",
            phase.name
        ));
    }
    Ok(summary)
}

fn parse_hf_intervals(stdout: &str) -> Result<Vec<IntervalSummary>, String> {
    let mut intervals = Vec::new();
    for raw in stdout.lines() {
        let line = raw.trim();
        if !line.starts_with("HF_INTERVAL ") {
            continue;
        }
        intervals.push(parse_hf_interval_line(line)?);
    }
    Ok(intervals)
}

fn parse_hf_interval_line(line: &str) -> Result<IntervalSummary, String> {
    let rest = line
        .strip_prefix("HF_INTERVAL ")
        .ok_or_else(|| "missing HF_INTERVAL prefix".to_string())?;
    let mut phase_name = None;
    let mut bin_index = None;
    let mut measured = None;
    let mut start_offset_s = None;
    let mut end_offset_s = None;
    let mut duration_s = None;
    let mut target_rps = None;
    let mut requests = None;
    let mut requests_per_sec = None;
    let mut bytes_per_sec = None;
    let mut p50_ns = None;
    let mut p75_ns = None;
    let mut p90_ns = None;
    let mut p95_ns = None;
    let mut p99_ns = None;
    let mut p999_ns = None;
    let mut p9999_ns = None;
    let mut max_ns = None;
    let mut socket_errors = None;

    for token in rest.split_whitespace() {
        let Some((key, value)) = token.split_once('=') else {
            continue;
        };
        match key {
            "phase" => phase_name = Some(value.to_string()),
            "bin" => bin_index = value.parse::<usize>().ok(),
            "measured" => measured = Some(matches!(value, "1" | "true")),
            "start_s" => start_offset_s = value.parse::<f64>().ok(),
            "end_s" => end_offset_s = value.parse::<f64>().ok(),
            "duration_s" => duration_s = value.parse::<f64>().ok(),
            "target_rps" => target_rps = value.parse::<f64>().ok(),
            "requests" => requests = value.parse::<u64>().ok(),
            "requests_per_sec" => requests_per_sec = value.parse::<f64>().ok(),
            "bytes_per_sec" => bytes_per_sec = value.parse::<f64>().ok(),
            "p50_us" => p50_ns = parse_hf_us_to_ns(value),
            "p75_us" => p75_ns = parse_hf_us_to_ns(value),
            "p90_us" => p90_ns = parse_hf_us_to_ns(value),
            "p95_us" => p95_ns = parse_hf_us_to_ns(value),
            "p99_us" => p99_ns = parse_hf_us_to_ns(value),
            "p999_us" => p999_ns = parse_hf_us_to_ns(value),
            "p9999_us" => p9999_ns = parse_hf_us_to_ns(value),
            "max_us" => max_ns = parse_hf_us_to_ns(value),
            "socket_errors" => socket_errors = value.parse::<u64>().ok(),
            _ => {}
        }
    }

    let phase_name = phase_name.ok_or_else(|| format!("HF_INTERVAL missing phase: {line}"))?;
    let bin_index = bin_index.ok_or_else(|| format!("HF_INTERVAL missing bin: {line}"))?;
    Ok(IntervalSummary {
        interval_name: format!("{phase_name}__bin{bin_index:04}"),
        phase_name,
        bin_index,
        measured: measured.ok_or_else(|| format!("HF_INTERVAL missing measured: {line}"))?,
        start_offset_s: start_offset_s
            .ok_or_else(|| format!("HF_INTERVAL missing start_s: {line}"))?,
        end_offset_s: end_offset_s.ok_or_else(|| format!("HF_INTERVAL missing end_s: {line}"))?,
        duration_s: duration_s.ok_or_else(|| format!("HF_INTERVAL missing duration_s: {line}"))?,
        target_rps: target_rps.ok_or_else(|| format!("HF_INTERVAL missing target_rps: {line}"))?,
        requests: requests.ok_or_else(|| format!("HF_INTERVAL missing requests: {line}"))?,
        requests_per_sec: requests_per_sec
            .ok_or_else(|| format!("HF_INTERVAL missing requests_per_sec: {line}"))?,
        transfer_per_sec: bytes_per_sec
            .map(|bytes| format!("{bytes:.2}B"))
            .unwrap_or_default(),
        p50_ns: p50_ns.unwrap_or(0),
        p75_ns: p75_ns.unwrap_or(0),
        p90_ns: p90_ns.unwrap_or(0),
        p95_ns: p95_ns.unwrap_or(0),
        p99_ns: p99_ns.unwrap_or(0),
        p999_ns: p999_ns.unwrap_or(0),
        p9999_ns: p9999_ns.unwrap_or(0),
        max_ns: max_ns.unwrap_or(0),
        socket_errors: socket_errors.unwrap_or(0),
    })
}

fn parse_hf_us_to_ns(value: &str) -> Option<u64> {
    let us = value.parse::<u64>().ok()?;
    us.checked_mul(1_000)
}

fn interval_from_summary(
    phase_name: &str,
    bin_index: usize,
    start_offset: Duration,
    summary: &PhaseSummary,
) -> IntervalSummary {
    IntervalSummary {
        phase_name: phase_name.to_string(),
        interval_name: summary.name.clone(),
        bin_index,
        measured: summary.measured,
        start_offset_s: start_offset.as_secs_f64(),
        end_offset_s: start_offset.as_secs_f64() + summary.duration_s,
        duration_s: summary.duration_s,
        target_rps: summary.target_rps,
        requests: summary.requests,
        requests_per_sec: summary.requests_per_sec,
        transfer_per_sec: summary.transfer_per_sec.clone(),
        p50_ns: summary.p50_ns,
        p75_ns: summary.p75_ns,
        p90_ns: summary.p90_ns,
        p95_ns: summary.p95_ns,
        p99_ns: summary.p99_ns,
        p999_ns: summary.p999_ns,
        p9999_ns: summary.p9999_ns,
        max_ns: summary.max_ns,
        socket_errors: summary.socket_errors,
    }
}

fn aggregate_phase_summary_from_intervals(
    phase: &RatePhase,
    intervals: &[IntervalSummary],
) -> PhaseSummary {
    let mut summary = PhaseSummary::empty(
        phase.name.clone(),
        phase.measured,
        phase.duration,
        phase.rate_rps,
    );
    for interval in intervals {
        summary.requests = summary.requests.saturating_add(interval.requests);
        summary.socket_errors = summary.socket_errors.saturating_add(interval.socket_errors);
        summary.p50_ns = summary.p50_ns.max(interval.p50_ns);
        summary.p75_ns = summary.p75_ns.max(interval.p75_ns);
        summary.p90_ns = summary.p90_ns.max(interval.p90_ns);
        summary.p95_ns = summary.p95_ns.max(interval.p95_ns);
        summary.p99_ns = summary.p99_ns.max(interval.p99_ns);
        summary.p999_ns = summary.p999_ns.max(interval.p999_ns);
        summary.p9999_ns = summary.p9999_ns.max(interval.p9999_ns);
        summary.max_ns = summary.max_ns.max(interval.max_ns);
    }
    summary.requests_per_sec = if summary.duration_s > 0.0 {
        summary.requests as f64 / summary.duration_s
    } else {
        0.0
    };
    summary.transfer_per_sec = intervals
        .last()
        .map(|interval| interval.transfer_per_sec.clone())
        .unwrap_or_default();
    summary
}

fn aggregate_phase_summary(phase: &RatePhase, bins: &[PhaseSummary]) -> PhaseSummary {
    let mut summary = PhaseSummary::empty(
        phase.name.clone(),
        phase.measured,
        phase.duration,
        phase.rate_rps,
    );
    if bins.is_empty() {
        return summary;
    }
    for bin in bins {
        summary.requests = summary.requests.saturating_add(bin.requests);
        summary.socket_errors = summary.socket_errors.saturating_add(bin.socket_errors);
        summary.p50_ns = summary.p50_ns.max(bin.p50_ns);
        summary.p75_ns = summary.p75_ns.max(bin.p75_ns);
        summary.p90_ns = summary.p90_ns.max(bin.p90_ns);
        summary.p95_ns = summary.p95_ns.max(bin.p95_ns);
        summary.p99_ns = summary.p99_ns.max(bin.p99_ns);
        summary.p999_ns = summary.p999_ns.max(bin.p999_ns);
        summary.p9999_ns = summary.p9999_ns.max(bin.p9999_ns);
        summary.max_ns = summary.max_ns.max(bin.max_ns);
    }
    summary.requests_per_sec = if summary.duration_s > 0.0 {
        summary.requests as f64 / summary.duration_s
    } else {
        0.0
    };
    summary.transfer_per_sec = bins
        .last()
        .map(|bin| bin.transfer_per_sec.clone())
        .unwrap_or_default();
    summary
}

fn summarize(
    cfg: &DriverConfig,
    url: &str,
    phases: Vec<PhaseSummary>,
    intervals: Vec<IntervalSummary>,
) -> RunSummary {
    let mut measured_requests = 0u64;
    let mut measured_duration_s = 0.0f64;
    let mut errors = 0u64;
    let mut p50 = 0u64;
    let mut p95 = 0u64;
    let mut p99 = 0u64;
    let mut p999 = 0u64;
    for phase in phases.iter().filter(|phase| phase.measured) {
        measured_requests = measured_requests.saturating_add(phase.requests);
        measured_duration_s += phase.duration_s;
        errors = errors.saturating_add(phase.socket_errors);
        p50 = p50.max(phase.p50_ns);
        p95 = p95.max(phase.p95_ns);
        p99 = p99.max(phase.p99_ns);
        p999 = p999.max(phase.p999_ns);
    }
    let total_requests = phases
        .iter()
        .fold(0u64, |acc, phase| acc.saturating_add(phase.requests));
    RunSummary {
        backend_label: cfg.backend_label.clone(),
        endpoint: route_name(cfg.endpoint).to_string(),
        url: url.to_string(),
        threads: cfg.threads,
        connections: cfg.connections,
        rate_rps: cfg.rate_rps,
        duration_s: effective_duration(cfg).as_secs_f64(),
        total_requests,
        measured_requests,
        measured_requests_per_sec: if measured_duration_s > 0.0 {
            measured_requests as f64 / measured_duration_s
        } else {
            0.0
        },
        errors,
        p50_ns: p50,
        p95_ns: p95,
        p99_ns: p99,
        p999_ns: p999,
        phases,
        intervals,
    }
}

fn write_summary_json(cfg: &DriverConfig, summary: &RunSummary) -> Result<(), String> {
    fs::create_dir_all(&cfg.out_dir)
        .map_err(|e| format!("create {} failed: {e}", cfg.out_dir.display()))?;
    let path = cfg.out_dir.join("summary.json");
    let mut file =
        File::create(&path).map_err(|e| format!("create {} failed: {e}", path.display()))?;
    writeln!(file, "{{").map_err(|e| e.to_string())?;
    writeln!(
        file,
        "  \"backend_label\": \"{}\",",
        escape_json(&summary.backend_label)
    )
    .map_err(|e| e.to_string())?;
    writeln!(
        file,
        "  \"endpoint\": \"{}\",",
        escape_json(&summary.endpoint)
    )
    .map_err(|e| e.to_string())?;
    writeln!(file, "  \"url\": \"{}\",", escape_json(&summary.url)).map_err(|e| e.to_string())?;
    writeln!(file, "  \"threads\": {},", summary.threads).map_err(|e| e.to_string())?;
    writeln!(file, "  \"connections\": {},", summary.connections).map_err(|e| e.to_string())?;
    writeln!(file, "  \"rate_rps\": {},", summary.rate_rps).map_err(|e| e.to_string())?;
    writeln!(file, "  \"duration_s\": {},", summary.duration_s).map_err(|e| e.to_string())?;
    writeln!(file, "  \"total_requests\": {},", summary.total_requests)
        .map_err(|e| e.to_string())?;
    writeln!(
        file,
        "  \"measured_requests\": {},",
        summary.measured_requests
    )
    .map_err(|e| e.to_string())?;
    writeln!(
        file,
        "  \"measured_requests_per_sec\": {},",
        summary.measured_requests_per_sec
    )
    .map_err(|e| e.to_string())?;
    writeln!(file, "  \"errors\": {},", summary.errors).map_err(|e| e.to_string())?;
    writeln!(file, "  \"p50_ns\": {},", summary.p50_ns).map_err(|e| e.to_string())?;
    writeln!(file, "  \"p95_ns\": {},", summary.p95_ns).map_err(|e| e.to_string())?;
    writeln!(file, "  \"p99_ns\": {},", summary.p99_ns).map_err(|e| e.to_string())?;
    writeln!(file, "  \"p999_ns\": {},", summary.p999_ns).map_err(|e| e.to_string())?;
    match cfg.sample_interval {
        Some(interval) => writeln!(file, "  \"sample_interval_s\": {},", interval.as_secs_f64())
            .map_err(|e| e.to_string())?,
        None => writeln!(file, "  \"sample_interval_s\": null,").map_err(|e| e.to_string())?,
    }
    writeln!(file, "  \"phases\": [").map_err(|e| e.to_string())?;
    for (idx, phase) in summary.phases.iter().enumerate() {
        let comma = if idx + 1 == summary.phases.len() {
            ""
        } else {
            ","
        };
        writeln!(
            file,
            "    {{\"name\":\"{}\",\"measured\":{},\"duration_s\":{},\"target_rps\":{},\"requests\":{},\"requests_per_sec\":{},\"transfer_per_sec\":\"{}\",\"p50_ns\":{},\"p75_ns\":{},\"p90_ns\":{},\"p95_ns\":{},\"p99_ns\":{},\"p999_ns\":{},\"p9999_ns\":{},\"max_ns\":{},\"socket_errors\":{}}}{}",
            escape_json(&phase.name),
            phase.measured,
            phase.duration_s,
            phase.target_rps,
            phase.requests,
            phase.requests_per_sec,
            escape_json(&phase.transfer_per_sec),
            phase.p50_ns,
            phase.p75_ns,
            phase.p90_ns,
            phase.p95_ns,
            phase.p99_ns,
            phase.p999_ns,
            phase.p9999_ns,
            phase.max_ns,
            phase.socket_errors,
            comma
        )
        .map_err(|e| e.to_string())?;
    }
    writeln!(file, "  ],").map_err(|e| e.to_string())?;
    writeln!(file, "  \"intervals\": [").map_err(|e| e.to_string())?;
    for (idx, interval) in summary.intervals.iter().enumerate() {
        let comma = if idx + 1 == summary.intervals.len() {
            ""
        } else {
            ","
        };
        writeln!(
            file,
            "    {{\"phase_name\":\"{}\",\"interval_name\":\"{}\",\"bin_index\":{},\"measured\":{},\"start_offset_s\":{},\"end_offset_s\":{},\"duration_s\":{},\"target_rps\":{},\"requests\":{},\"requests_per_sec\":{},\"transfer_per_sec\":\"{}\",\"p50_ns\":{},\"p75_ns\":{},\"p90_ns\":{},\"p95_ns\":{},\"p99_ns\":{},\"p999_ns\":{},\"p9999_ns\":{},\"max_ns\":{},\"socket_errors\":{}}}{}",
            escape_json(&interval.phase_name),
            escape_json(&interval.interval_name),
            interval.bin_index,
            interval.measured,
            interval.start_offset_s,
            interval.end_offset_s,
            interval.duration_s,
            interval.target_rps,
            interval.requests,
            interval.requests_per_sec,
            escape_json(&interval.transfer_per_sec),
            interval.p50_ns,
            interval.p75_ns,
            interval.p90_ns,
            interval.p95_ns,
            interval.p99_ns,
            interval.p999_ns,
            interval.p9999_ns,
            interval.max_ns,
            interval.socket_errors,
            comma
        )
        .map_err(|e| e.to_string())?;
    }
    writeln!(file, "  ]").map_err(|e| e.to_string())?;
    writeln!(file, "}}").map_err(|e| e.to_string())?;
    Ok(())
}

fn validate_config(cfg: &DriverConfig) -> Result<(), String> {
    if cfg.addr.trim().is_empty() {
        return Err("addr must be nonempty".to_string());
    }
    if cfg.threads == 0 {
        return Err("threads must be > 0".to_string());
    }
    if cfg.connections == 0 {
        return Err("connections must be > 0".to_string());
    }
    if !cfg.rate_rps.is_finite() || cfg.rate_rps <= 0.0 {
        return Err("rate_rps must be finite and > 0".to_string());
    }
    if cfg.duration.is_zero() {
        return Err("duration must be > 0".to_string());
    }
    if matches!(cfg.sample_interval, Some(interval) if interval.is_zero()) {
        return Err("sample_interval must be > 0 when set".to_string());
    }
    for phase in &cfg.rate_phases {
        if phase.name.trim().is_empty() {
            return Err("rate phase name must be nonempty".to_string());
        }
        if phase.duration.is_zero() {
            return Err("rate phase duration must be > 0".to_string());
        }
        if !phase.rate_rps.is_finite() || phase.rate_rps < 0.0 {
            return Err("rate phase rate_rps must be finite and >= 0".to_string());
        }
        if phase.measured && phase.rate_rps == 0.0 {
            return Err("measured rate phase rate_rps must be > 0".to_string());
        }
    }
    Ok(())
}

fn effective_phases(cfg: &DriverConfig) -> Vec<RatePhase> {
    if cfg.rate_phases.is_empty() {
        vec![RatePhase {
            name: "run".to_string(),
            duration: cfg.duration,
            rate_rps: cfg.rate_rps,
            measured: true,
        }]
    } else {
        cfg.rate_phases.clone()
    }
}

fn effective_duration(cfg: &DriverConfig) -> Duration {
    if cfg.rate_phases.is_empty() {
        cfg.duration
    } else {
        cfg.rate_phases
            .iter()
            .fold(Duration::ZERO, |acc, phase| acc + phase.duration)
    }
}

fn format_duration(duration: Duration) -> String {
    let secs = duration.as_secs_f64();
    if (secs.fract()).abs() < 1e-9 {
        format!("{}s", duration.as_secs())
    } else {
        format!("{secs:.3}s")
    }
}

fn parse_latency_ns(value: &str) -> Option<u64> {
    let split = value
        .find(|c: char| !(c.is_ascii_digit() || c == '.'))
        .unwrap_or(value.len());
    let (number, unit) = value.split_at(split);
    let number = number.parse::<f64>().ok()?;
    let scale = match unit {
        "ns" => 1.0,
        "us" => 1_000.0,
        "ms" => 1_000_000.0,
        "s" => 1_000_000_000.0,
        _ => return None,
    };
    Some((number * scale).round() as u64)
}

fn parse_wrk2_spectrum_value_ns(value: &str) -> Option<u64> {
    let ms = value.parse::<f64>().ok()?;
    ms.is_finite().then_some((ms * 1_000_000.0).round() as u64)
}

fn record_percentile(summary: &mut PhaseSummary, pct: f64, ns: u64) {
    if (pct - 50.0).abs() < 0.0001 {
        summary.p50_ns = ns;
    } else if (pct - 75.0).abs() < 0.0001 {
        summary.p75_ns = ns;
    } else if (pct - 90.0).abs() < 0.0001 {
        summary.p90_ns = ns;
    } else if (pct - 95.0).abs() < 0.0001 {
        summary.p95_ns = ns;
    } else if (pct - 99.0).abs() < 0.0001 {
        summary.p99_ns = ns;
    } else if (pct - 99.9).abs() < 0.0001 {
        summary.p999_ns = ns;
    } else if (pct - 99.99).abs() < 0.0001 {
        summary.p9999_ns = ns;
    } else if (pct - 100.0).abs() < 0.0001 {
        summary.max_ns = summary.max_ns.max(ns);
    }
}

fn record_spectrum_percentile(summary: &mut PhaseSummary, pct: f64, ns: u64) {
    record_percentile(summary, pct, ns);
    if pct >= 95.0 && summary.p95_ns == 0 {
        summary.p95_ns = ns;
    }
}

fn parse_socket_errors(rest: &str) -> u64 {
    rest.split(|c: char| !(c.is_ascii_digit()))
        .filter(|s| !s.is_empty())
        .filter_map(|s| s.parse::<u64>().ok())
        .sum()
}

fn sanitize_name(name: &str) -> String {
    let mut out = String::with_capacity(name.len());
    for ch in name.chars() {
        if ch.is_ascii_alphanumeric() || ch == '-' || ch == '_' {
            out.push(ch);
        } else {
            out.push('_');
        }
    }
    if out.is_empty() {
        "phase".to_string()
    } else {
        out
    }
}

fn escape_json(input: &str) -> String {
    let mut out = String::with_capacity(input.len());
    for ch in input.chars() {
        match ch {
            '"' => out.push_str("\\\""),
            '\\' => out.push_str("\\\\"),
            '\n' => out.push_str("\\n"),
            '\r' => out.push_str("\\r"),
            '\t' => out.push_str("\\t"),
            _ => out.push(ch),
        }
    }
    out
}

fn default_wrk2_path() -> PathBuf {
    repo_root().join("deps/wrk2/wrk")
}

fn repo_root() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .parent()
        .and_then(Path::parent)
        .map(Path::to_path_buf)
        .unwrap_or_else(|| PathBuf::from("."))
}

pub fn parse_endpoint(value: &str) -> Option<Endpoint> {
    match value {
        "plaintext" | "/plaintext" | "/" => Some(Endpoint::Plaintext),
        "json" | "/json" => Some(Endpoint::Json),
        "healthz" | "/healthz" => Some(Endpoint::Health),
        "compute" | "/compute" => Some(Endpoint::Compute {
            iters: webserver_common::DEFAULT_COMPUTE_ITERS,
        }),
        other => {
            if let Some(rest) = other.strip_prefix("compute:") {
                let iters = rest.parse::<u32>().ok()?;
                return Some(Endpoint::Compute { iters });
            }
            if let Some(rest) = other.strip_prefix("/compute?iters=") {
                let iters = rest.parse::<u32>().ok()?;
                return Some(Endpoint::Compute { iters });
            }
            None
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_wrk2_latency_summary() {
        let output = r#"
Running 30s test @ http://127.0.0.1:8080/compute?iters=100
  Latency Distribution (HdrHistogram - Recorded Latency)
 50.000%    6.67ms
 75.000%    7.78ms
 90.000%    9.14ms
 99.000%   11.18ms
 99.900%   12.30ms
 99.990%   12.45ms
100.000%   12.50ms
  Detailed Percentile spectrum:
       Value   Percentile   TotalCount 1/(1-Percentile)
       10.24     0.950000        57003        20.00
  60004 requests in 30.00s, 20.00MB read
Requests/sec:   2000.15
Transfer/sec:    676.14KB
"#;
        let phase = RatePhase {
            name: "run".to_string(),
            duration: Duration::from_secs(30),
            rate_rps: 2000.0,
            measured: true,
        };
        let summary = parse_wrk2_output(output, &phase).unwrap();
        assert_eq!(summary.requests, 60004);
        assert_eq!(summary.p50_ns, 6_670_000);
        assert_eq!(summary.p95_ns, 10_240_000);
        assert_eq!(summary.p99_ns, 11_180_000);
        assert_eq!(summary.requests_per_sec, 2000.15);
    }

    #[test]
    fn parses_hyperflux_interval_summary() {
        let output = r#"
HF_INTERVAL phase=lc2_burst bin=3 measured=1 start_s=95.000000 end_s=105.000000 duration_s=10.000000 target_rps=30000 requests=299900 requests_per_sec=29990.00 bytes=1234 bytes_per_sec=123.40 p50_us=10 p75_us=20 p90_us=30 p95_us=40 p99_us=50 p999_us=60 p9999_us=70 max_us=80 socket_errors=2 status_errors=0
"#;
        let intervals = parse_hf_intervals(output).unwrap();
        assert_eq!(intervals.len(), 1);
        let interval = &intervals[0];
        assert_eq!(interval.phase_name, "lc2_burst");
        assert_eq!(interval.interval_name, "lc2_burst__bin0003");
        assert_eq!(interval.bin_index, 3);
        assert!(interval.measured);
        assert_eq!(interval.requests, 299900);
        assert_eq!(interval.requests_per_sec, 29990.0);
        assert_eq!(interval.p99_ns, 50_000);
        assert_eq!(interval.socket_errors, 2);
    }

    #[test]
    fn endpoint_parser_accepts_compute_iters() {
        assert_eq!(
            parse_endpoint("compute:123"),
            Some(Endpoint::Compute { iters: 123 })
        );
    }

    #[test]
    fn validates_zero_rate_phases_only_when_unmeasured() {
        let cfg = DriverConfig {
            rate_phases: vec![
                RatePhase {
                    name: "drain".to_string(),
                    duration: Duration::from_secs(1),
                    rate_rps: 0.0,
                    measured: false,
                },
                RatePhase {
                    name: "measure".to_string(),
                    duration: Duration::from_secs(1),
                    rate_rps: 1000.0,
                    measured: true,
                },
            ],
            ..DriverConfig::default()
        };
        validate_config(&cfg).expect("unmeasured zero-rate phase should validate");

        let bad = DriverConfig {
            rate_phases: vec![RatePhase {
                name: "measure".to_string(),
                duration: Duration::from_secs(1),
                rate_rps: 0.0,
                measured: true,
            }],
            ..DriverConfig::default()
        };
        assert!(validate_config(&bad).unwrap_err().contains("measured"));
    }

    #[test]
    fn p95_uses_next_spectrum_bucket_when_exact_bucket_is_absent() {
        let output = r#"
  Latency Distribution (HdrHistogram - Recorded Latency)
 50.000%    0.50ms
 99.000%    2.00ms
100.000%    2.00ms
  Detailed Percentile spectrum:
       Value   Percentile   TotalCount 1/(1-Percentile)
       0.500     0.500000            5         2.00
       2.000     1.000000           10          inf
  11 requests in 1.00s, 1.42KB read
Requests/sec:     10.99
Transfer/sec:      1.42KB
"#;
        let phase = RatePhase {
            name: "run".to_string(),
            duration: Duration::from_secs(1),
            rate_rps: 10.0,
            measured: true,
        };
        let summary = parse_wrk2_output(output, &phase).unwrap();
        assert_eq!(summary.p95_ns, 2_000_000);
    }
}
