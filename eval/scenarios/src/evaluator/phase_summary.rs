//! Phase-binned scenario summary.
//!
//! `phase_windows` make warmup and measurement boundaries explicit. This module
//! keeps the raw telemetry intact but writes derived summaries where each record
//! is binned by host-TSC phase windows.

use std::collections::BTreeMap;
use std::fs::{self, File};
use std::io::{self, BufRead, BufReader};
use std::path::{Path, PathBuf};

use serde::{Deserialize, Serialize};
use serde_json::Value;

#[derive(Debug, Clone, Deserialize)]
struct ManifestPhaseWindow {
    name: String,
    measured: bool,
    lc_pressure: bool,
    lc_rate_qps: Option<f64>,
    start_offset_ns: u64,
    end_offset_ns: u64,
    start_tsc: u64,
    end_tsc: u64,
}

#[derive(Debug, Serialize)]
struct PhaseSummaryFile {
    schema_version: u32,
    phases: Vec<PhaseSummary>,
}

#[derive(Debug, Serialize)]
struct PhaseSummary {
    name: String,
    measured: bool,
    lc_pressure: bool,
    lc_rate_qps: Option<f64>,
    start_offset_ns: u64,
    end_offset_ns: u64,
    start_tsc: u64,
    end_tsc: u64,
    lc: LcSummary,
    be: BeSummary,
    allocations: BTreeMap<String, CoreSummary>,
    harvests: HarvestSummary,
    policy: PolicySummary,
}

#[derive(Debug, Default, Serialize)]
struct LcSummary {
    samples: u64,
    scheduled: u64,
    sent: u64,
    matched: u64,
    emitted: u64,
    p50_rtt_ns: Option<u64>,
    p99_rtt_ns: Option<u64>,
    p999_rtt_ns: Option<u64>,
    max_rtt_ns: Option<u64>,
    late_dropped: u64,
    in_flight: u64,
    matched_unemitted: u64,
    unaccounted: u64,
}

#[derive(Debug, Default, Serialize)]
struct BeSummary {
    /// Completed work items, after undoing the guest log's thinning.
    samples: u64,
    /// One in this many completions was logged; 1 means all of them.
    sample_stride: u64,
    throughput_qps: f64,
}

#[derive(Debug, Default, Serialize)]
struct CoreSummary {
    samples: u64,
    avg_active_cores: f64,
    max_active_cores: u32,
}

#[derive(Debug, Default, Serialize)]
struct HarvestSummary {
    total: u64,
    real: u64,
    stranded: u64,
}

#[derive(Debug, Default, Serialize)]
struct PolicySummary {
    plan_calls: u64,
    lc_congested_ticks: u64,
    lc_congested_vm_observations: u64,
    lc_pool_grants: u64,
    non_lc_pool_grants: u64,
    non_lc_pool_suppressed_while_lc_congested: u64,
    pool_to_non_lc_while_lc_congested: u64,
    lc_harvest_grants: u64,
    multi_harvest_grants: u64,
    pair_cooldown_blocks: u64,
    lc_pair_cooldown_blocks: u64,
    min_hold_blocks: u64,
    no_donor_surplus_blocks: u64,
    donor_floor_blocks: u64,
    donor_burst_floor_blocks: u64,
}

#[derive(Debug, Default, Clone)]
struct PolicyCumulative {
    plan_calls: u64,
    lc_congested_ticks: u64,
    lc_congested_vm_observations: u64,
    lc_pool_grants: u64,
    non_lc_pool_grants: u64,
    non_lc_pool_suppressed_while_lc_congested: u64,
    pool_to_non_lc_while_lc_congested: u64,
    lc_harvest_grants: u64,
    multi_harvest_grants: u64,
    pair_cooldown_blocks: u64,
    lc_pair_cooldown_blocks: u64,
    min_hold_blocks: u64,
    no_donor_surplus_blocks: u64,
    donor_floor_blocks: u64,
    donor_burst_floor_blocks: u64,
}

#[derive(Debug, Default)]
struct PhaseAccumulator {
    lc_rtt_ns: Vec<u64>,
    lc_driver_observed: bool,
    lc_scheduled: u64,
    lc_sent: u64,
    lc_matched: u64,
    lc_emitted: u64,
    lc_late_dropped: u64,
    lc_in_flight: u64,
    lc_matched_unemitted: u64,
    lc_unaccounted: u64,
    be_samples: u64,
    tpch_records: u64,
    tpch_stride: u64,
    core_samples: BTreeMap<u32, Vec<u32>>,
    harvest_total: u64,
    harvest_real: u64,
    harvest_stranded: u64,
    policy_first: Option<PolicyCumulative>,
    policy_last: Option<PolicyCumulative>,
}

pub fn write_phase_summary(snapshot_dir: &Path) -> io::Result<Option<(PathBuf, PathBuf)>> {
    let phases = load_phase_windows(snapshot_dir)?;
    if phases.is_empty() {
        return Ok(None);
    }

    let mut accumulators: Vec<PhaseAccumulator> =
        phases.iter().map(|_| PhaseAccumulator::default()).collect();
    if let Some(telemetry_path) = resolve_telemetry_path(snapshot_dir) {
        scan_telemetry(&telemetry_path, &phases, &mut accumulators)?;
    }
    scan_lc_driver_summaries(snapshot_dir, &phases, &mut accumulators)?;

    let summaries: Vec<PhaseSummary> = phases
        .iter()
        .zip(accumulators)
        .map(|(phase, accumulator)| summarize_phase(phase, accumulator))
        .collect();
    let file = PhaseSummaryFile {
        schema_version: 1,
        phases: summaries,
    };

    let derived = snapshot_dir.join("derived");
    fs::create_dir_all(&derived)?;
    let json_path = derived.join("phase-summary.json");
    let md_path = derived.join("phase-summary.md");
    let json =
        serde_json::to_vec_pretty(&file).map_err(|e| io::Error::new(io::ErrorKind::Other, e))?;
    fs::write(&json_path, json)?;
    fs::write(&md_path, render_markdown(&file))?;
    Ok(Some((json_path, md_path)))
}

fn load_phase_windows(snapshot_dir: &Path) -> io::Result<Vec<ManifestPhaseWindow>> {
    let manifest_path = snapshot_dir.join("manifest.json");
    let text = fs::read_to_string(&manifest_path)?;
    let manifest: Value =
        serde_json::from_str(&text).map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))?;
    let Some(phases) = manifest.get("phase_windows") else {
        return Ok(Vec::new());
    };
    serde_json::from_value(phases.clone())
        .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))
}

fn scan_telemetry(
    path: &Path,
    phases: &[ManifestPhaseWindow],
    accumulators: &mut [PhaseAccumulator],
) -> io::Result<()> {
    let file = File::open(path)?;
    let reader = BufReader::new(file);
    let mut tpch_id_gcd = 0;
    for line in reader.lines() {
        let line = line?;
        let trimmed = line.trim();
        if trimmed.is_empty() {
            continue;
        }
        let Ok(value) = serde_json::from_str::<Value>(trimmed) else {
            continue;
        };
        match value.get("kind").and_then(|v| v.as_str()) {
            Some("workload_metric") => {
                if is_tpch_target(&value) {
                    tpch_id_gcd = gcd(tpch_id_gcd, value_u64(&value, "query_id"));
                }
                bin_workload_metric(&value, phases, accumulators)
            }
            Some("allocation_snapshot") => bin_allocation_snapshot(&value, phases, accumulators),
            Some("harvest_event") => bin_harvest_event(&value, phases, accumulators),
            Some("policy_snapshot") => bin_policy_snapshot(&value, phases, accumulators),
            _ => {}
        }
    }
    // The guest numbers completions from 0. When its log fills it doubles a stride and
    // keeps only ids divisible by it, so the ids that remain reveal the stride. Use
    // every record in the run: the stride applies to all of it.
    for accumulator in accumulators {
        accumulator.tpch_stride = tpch_id_gcd;
    }
    Ok(())
}

fn bin_policy_snapshot(
    value: &Value,
    phases: &[ManifestPhaseWindow],
    accumulators: &mut [PhaseAccumulator],
) {
    let Some(tsc) = value.get("rdtsc_at_emit").and_then(|v| v.as_u64()) else {
        return;
    };
    let Some(idx) = phase_index(phases, tsc) else {
        return;
    };
    let snapshot = PolicyCumulative {
        plan_calls: value_u64(value, "plan_calls"),
        lc_congested_ticks: value_u64(value, "lc_congested_ticks"),
        lc_congested_vm_observations: value_u64(value, "lc_congested_vm_observations"),
        lc_pool_grants: value_u64(value, "lc_pool_grants"),
        non_lc_pool_grants: value_u64(value, "non_lc_pool_grants"),
        non_lc_pool_suppressed_while_lc_congested: value_u64(
            value,
            "non_lc_pool_suppressed_while_lc_congested",
        ),
        pool_to_non_lc_while_lc_congested: value_u64(value, "pool_to_non_lc_while_lc_congested"),
        lc_harvest_grants: value_u64(value, "lc_harvest_grants"),
        multi_harvest_grants: value_u64(value, "multi_harvest_grants"),
        pair_cooldown_blocks: value_u64(value, "pair_cooldown_blocks"),
        lc_pair_cooldown_blocks: value_u64(value, "lc_pair_cooldown_blocks"),
        min_hold_blocks: value_u64(value, "min_hold_blocks"),
        no_donor_surplus_blocks: value_u64(value, "no_donor_surplus_blocks"),
        donor_floor_blocks: value_u64(value, "donor_floor_blocks"),
        donor_burst_floor_blocks: value_u64(value, "donor_burst_floor_blocks"),
    };
    let accumulator = &mut accumulators[idx];
    if accumulator.policy_first.is_none() {
        accumulator.policy_first = Some(snapshot.clone());
    }
    accumulator.policy_last = Some(snapshot);
}

fn scan_lc_driver_summaries(
    snapshot_dir: &Path,
    phases: &[ManifestPhaseWindow],
    accumulators: &mut [PhaseAccumulator],
) -> io::Result<()> {
    let raw = snapshot_dir.join("raw");
    let entries = match fs::read_dir(&raw) {
        Ok(entries) => entries,
        Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(()),
        Err(e) => return Err(e),
    };
    for entry in entries {
        let entry = entry?;
        let name = entry.file_name();
        let name = name.to_string_lossy();
        if !name.starts_with("lc-driver-summary-") || !name.ends_with(".json") {
            continue;
        }
        let bytes = fs::read(entry.path())?;
        let value: Value = serde_json::from_slice(&bytes)
            .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))?;
        if let Some(phase_stats) = value.get("phase_stats").and_then(|v| v.as_object()) {
            for (phase_name, stats) in phase_stats {
                let Some(stats) = stats.as_object() else {
                    continue;
                };
                let Some(idx) = phases.iter().position(|phase| phase.name == *phase_name) else {
                    continue;
                };
                let acc = &mut accumulators[idx];
                acc.lc_driver_observed = true;
                acc.lc_scheduled = acc
                    .lc_scheduled
                    .saturating_add(json_u64(stats, "scheduled"));
                acc.lc_sent = acc.lc_sent.saturating_add(json_u64(stats, "sent"));
                acc.lc_matched = acc.lc_matched.saturating_add(json_u64(stats, "matched"));
                acc.lc_emitted = acc.lc_emitted.saturating_add(json_u64(stats, "emitted"));
                acc.lc_late_dropped = acc
                    .lc_late_dropped
                    .saturating_add(json_u64(stats, "late_dropped"));
                acc.lc_in_flight = acc
                    .lc_in_flight
                    .saturating_add(json_u64(stats, "in_flight"));
                acc.lc_matched_unemitted = acc
                    .lc_matched_unemitted
                    .saturating_add(json_u64(stats, "matched_unemitted"));
                acc.lc_unaccounted = acc
                    .lc_unaccounted
                    .saturating_add(json_u64(stats, "unaccounted"));
            }
            continue;
        }
        let Some(by_phase) = value
            .get("late_dropped_by_phase")
            .and_then(|v| v.as_object())
        else {
            continue;
        };
        for (phase_name, count) in by_phase {
            let Some(count) = count.as_u64() else {
                continue;
            };
            if let Some(idx) = phases.iter().position(|phase| phase.name == *phase_name) {
                accumulators[idx].lc_late_dropped =
                    accumulators[idx].lc_late_dropped.saturating_add(count);
            }
        }
    }
    Ok(())
}

fn json_u64(object: &serde_json::Map<String, Value>, key: &str) -> u64 {
    object.get(key).and_then(|v| v.as_u64()).unwrap_or(0)
}

fn value_u64(value: &Value, key: &str) -> u64 {
    value.get(key).and_then(|v| v.as_u64()).unwrap_or(0)
}

fn bin_workload_metric(
    value: &Value,
    phases: &[ManifestPhaseWindow],
    accumulators: &mut [PhaseAccumulator],
) {
    let Some(target) = value.get("target").and_then(|v| v.as_str()) else {
        return;
    };
    let tsc = workload_metric_tsc(value, target);
    let Some(idx) = phase_index(phases, tsc) else {
        return;
    };
    if is_lc_target(target) {
        if let Some(rtt_ns) = value.get("rtt_ns").and_then(|v| v.as_u64()) {
            accumulators[idx].lc_rtt_ns.push(rtt_ns);
        }
    } else if is_be_target(target) {
        if is_tpch_target(value) {
            accumulators[idx].tpch_records += 1;
        } else {
            accumulators[idx].be_samples = accumulators[idx].be_samples.saturating_add(1);
        }
    }
}

fn bin_allocation_snapshot(
    value: &Value,
    phases: &[ManifestPhaseWindow],
    accumulators: &mut [PhaseAccumulator],
) {
    let Some(tsc) = value.get("rdtsc_at_emit").and_then(|v| v.as_u64()) else {
        return;
    };
    let Some(idx) = phase_index(phases, tsc) else {
        return;
    };
    let Some(vm_id) = value
        .get("vm_id")
        .and_then(|v| v.as_u64())
        .map(|v| v as u32)
    else {
        return;
    };
    let Some(active) = value
        .get("active_core_count")
        .and_then(|v| v.as_u64())
        .map(|v| v as u32)
    else {
        return;
    };
    accumulators[idx]
        .core_samples
        .entry(vm_id)
        .or_default()
        .push(active);
}

fn bin_harvest_event(
    value: &Value,
    phases: &[ManifestPhaseWindow],
    accumulators: &mut [PhaseAccumulator],
) {
    let Some(tsc) = value.get("harvest_start_tsc").and_then(|v| v.as_u64()) else {
        return;
    };
    let Some(idx) = phase_index(phases, tsc) else {
        return;
    };
    accumulators[idx].harvest_total = accumulators[idx].harvest_total.saturating_add(1);
    let donor = value
        .get("donor_vm_id")
        .and_then(|v| v.as_u64())
        .unwrap_or(u32::MAX as u64);
    if donor == u32::MAX as u64 {
        accumulators[idx].harvest_stranded = accumulators[idx].harvest_stranded.saturating_add(1);
    } else {
        accumulators[idx].harvest_real = accumulators[idx].harvest_real.saturating_add(1);
    }
}

fn workload_metric_tsc(value: &Value, target: &str) -> u64 {
    if target.starts_with("lc_a") || target.starts_with("lc_c") {
        value
            .get("submit_tsc")
            .and_then(|v| v.as_u64())
            .unwrap_or(0)
    } else if target.starts_with("lc_b") {
        value
            .get("exec_end_tsc")
            .and_then(|v| v.as_u64())
            .unwrap_or(0)
    } else {
        value
            .get("rdtsc_at_emit")
            .and_then(|v| v.as_u64())
            .or_else(|| value.get("reply_tsc").and_then(|v| v.as_u64()))
            .unwrap_or(0)
    }
}

fn is_lc_target(target: &str) -> bool {
    target.starts_with("lc_") || target.ends_with("_lc")
}

fn is_be_target(target: &str) -> bool {
    target.starts_with('q') || target.ends_with("_be")
}

/// Continuous TPC-H records are targeted at their query, `q1` or `q6`.
fn is_tpch_target(value: &Value) -> bool {
    value
        .get("target")
        .and_then(|v| v.as_str())
        .is_some_and(|target| target.starts_with('q'))
}

fn gcd(a: u64, b: u64) -> u64 {
    if b == 0 {
        a
    } else {
        gcd(b, a % b)
    }
}

fn phase_index(phases: &[ManifestPhaseWindow], tsc: u64) -> Option<usize> {
    phases
        .iter()
        .position(|phase| tsc >= phase.start_tsc && tsc < phase.end_tsc)
}

fn summarize_phase(phase: &ManifestPhaseWindow, accumulator: PhaseAccumulator) -> PhaseSummary {
    let duration_s =
        (phase.end_offset_ns.saturating_sub(phase.start_offset_ns) as f64) / 1_000_000_000.0;
    let sample_stride = accumulator.tpch_stride.max(1);
    let be_samples = accumulator.be_samples + accumulator.tpch_records * sample_stride;
    let mut lc = summarize_lc(accumulator.lc_rtt_ns);
    if accumulator.lc_driver_observed {
        // The LC driver owns phase membership because it creates the
        // schedule from wall-clock offsets. TSC-binned telemetry remains
        // the latency source, but counts come from driver accounting to
        // avoid phase-boundary rounding artifacts like "negative missing".
        lc.samples = accumulator.lc_emitted;
        lc.scheduled = accumulator.lc_scheduled;
        lc.sent = accumulator.lc_sent;
        lc.matched = accumulator.lc_matched;
        lc.emitted = accumulator.lc_emitted;
        lc.in_flight = accumulator.lc_in_flight;
        lc.matched_unemitted = accumulator.lc_matched_unemitted;
        lc.unaccounted = accumulator.lc_unaccounted;
    }
    lc.late_dropped = accumulator.lc_late_dropped;

    let allocations = accumulator
        .core_samples
        .into_iter()
        .map(|(vm_id, samples)| {
            let count = samples.len() as u64;
            let sum: u64 = samples.iter().map(|v| u64::from(*v)).sum();
            let max = samples.iter().copied().max().unwrap_or(0);
            let avg = if count == 0 {
                0.0
            } else {
                sum as f64 / count as f64
            };
            (
                vm_id.to_string(),
                CoreSummary {
                    samples: count,
                    avg_active_cores: avg,
                    max_active_cores: max,
                },
            )
        })
        .collect();

    PhaseSummary {
        name: phase.name.clone(),
        measured: phase.measured,
        lc_pressure: phase.lc_pressure,
        lc_rate_qps: phase.lc_rate_qps,
        start_offset_ns: phase.start_offset_ns,
        end_offset_ns: phase.end_offset_ns,
        start_tsc: phase.start_tsc,
        end_tsc: phase.end_tsc,
        lc,
        be: BeSummary {
            samples: be_samples,
            sample_stride,
            throughput_qps: if duration_s > 0.0 {
                be_samples as f64 / duration_s
            } else {
                0.0
            },
        },
        allocations,
        harvests: HarvestSummary {
            total: accumulator.harvest_total,
            real: accumulator.harvest_real,
            stranded: accumulator.harvest_stranded,
        },
        policy: summarize_policy(accumulator.policy_first, accumulator.policy_last),
    }
}

fn summarize_policy(
    first: Option<PolicyCumulative>,
    last: Option<PolicyCumulative>,
) -> PolicySummary {
    let Some(last) = last else {
        return PolicySummary::default();
    };
    let first = first.unwrap_or_default();
    PolicySummary {
        plan_calls: last.plan_calls.saturating_sub(first.plan_calls),
        lc_congested_ticks: last
            .lc_congested_ticks
            .saturating_sub(first.lc_congested_ticks),
        lc_congested_vm_observations: last
            .lc_congested_vm_observations
            .saturating_sub(first.lc_congested_vm_observations),
        lc_pool_grants: last.lc_pool_grants.saturating_sub(first.lc_pool_grants),
        non_lc_pool_grants: last
            .non_lc_pool_grants
            .saturating_sub(first.non_lc_pool_grants),
        non_lc_pool_suppressed_while_lc_congested: last
            .non_lc_pool_suppressed_while_lc_congested
            .saturating_sub(first.non_lc_pool_suppressed_while_lc_congested),
        pool_to_non_lc_while_lc_congested: last
            .pool_to_non_lc_while_lc_congested
            .saturating_sub(first.pool_to_non_lc_while_lc_congested),
        lc_harvest_grants: last
            .lc_harvest_grants
            .saturating_sub(first.lc_harvest_grants),
        multi_harvest_grants: last
            .multi_harvest_grants
            .saturating_sub(first.multi_harvest_grants),
        pair_cooldown_blocks: last
            .pair_cooldown_blocks
            .saturating_sub(first.pair_cooldown_blocks),
        lc_pair_cooldown_blocks: last
            .lc_pair_cooldown_blocks
            .saturating_sub(first.lc_pair_cooldown_blocks),
        min_hold_blocks: last.min_hold_blocks.saturating_sub(first.min_hold_blocks),
        no_donor_surplus_blocks: last
            .no_donor_surplus_blocks
            .saturating_sub(first.no_donor_surplus_blocks),
        donor_floor_blocks: last
            .donor_floor_blocks
            .saturating_sub(first.donor_floor_blocks),
        donor_burst_floor_blocks: last
            .donor_burst_floor_blocks
            .saturating_sub(first.donor_burst_floor_blocks),
    }
}

fn summarize_lc(mut samples: Vec<u64>) -> LcSummary {
    if samples.is_empty() {
        return LcSummary::default();
    }
    samples.sort_unstable();
    LcSummary {
        samples: samples.len() as u64,
        scheduled: 0,
        sent: 0,
        matched: 0,
        emitted: samples.len() as u64,
        p50_rtt_ns: percentile(&samples, 0.50),
        p99_rtt_ns: percentile(&samples, 0.99),
        p999_rtt_ns: percentile(&samples, 0.999),
        max_rtt_ns: samples.last().copied(),
        late_dropped: 0,
        in_flight: 0,
        matched_unemitted: 0,
        unaccounted: 0,
    }
}

fn percentile(samples: &[u64], q: f64) -> Option<u64> {
    if samples.is_empty() {
        return None;
    }
    let idx = ((samples.len() as f64 * q).ceil() as usize)
        .saturating_sub(1)
        .min(samples.len() - 1);
    Some(samples[idx])
}

fn render_markdown(file: &PhaseSummaryFile) -> String {
    let mut out = String::new();
    out.push_str("# Phase Summary\n\n");
    out.push_str("| phase | measured | pressure | lc_qps | lc_scheduled | lc_emitted | lc_late | lc_in_flight | lc_unaccounted | lc_p99_ns | lc_p999_ns | be_qps | harvest_real | harvest_stranded | policy_lc_ticks | policy_pool_to_non_lc | policy_lc_harvest | avg/max cores |\n");
    out.push_str("| --- | --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | --- |\n");
    for phase in &file.phases {
        let cores = phase
            .allocations
            .iter()
            .map(|(vm_id, stats)| {
                format!(
                    "{}:{:.2}/{}",
                    vm_id, stats.avg_active_cores, stats.max_active_cores
                )
            })
            .collect::<Vec<_>>()
            .join(", ");
        out.push_str(&format!(
            "| {} | {} | {} | {:.0} | {} | {} | {} | {} | {} | {} | {} | {:.2} | {} | {} | {} | {} | {} | {} |\n",
            phase.name,
            phase.measured,
            phase.lc_pressure,
            phase.lc_rate_qps.unwrap_or(0.0),
            phase.lc.scheduled,
            phase.lc.samples,
            phase.lc.late_dropped,
            phase.lc.in_flight,
            phase.lc.unaccounted,
            opt_u64(phase.lc.p99_rtt_ns),
            opt_u64(phase.lc.p999_rtt_ns),
            phase.be.throughput_qps,
            phase.harvests.real,
            phase.harvests.stranded,
            phase.policy.lc_congested_ticks,
            phase.policy.pool_to_non_lc_while_lc_congested,
            phase.policy.lc_harvest_grants,
            cores
        ));
    }
    out
}

fn opt_u64(value: Option<u64>) -> String {
    value
        .map(|v| v.to_string())
        .unwrap_or_else(|| "-".to_string())
}

fn resolve_telemetry_path(snapshot_dir: &Path) -> Option<PathBuf> {
    let raw = snapshot_dir.join("raw").join("telemetry.jsonl");
    if raw.exists() {
        return Some(raw);
    }
    let root = snapshot_dir.join("telemetry.jsonl");
    if root.exists() {
        return Some(root);
    }
    None
}

#[cfg(test)]
mod tests {
    use super::*;

    fn fresh_dir(name: &str) -> PathBuf {
        let dir = std::env::temp_dir().join(format!(
            "phase-summary-{}-{}-{}",
            name,
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        let _ = fs::remove_dir_all(&dir);
        fs::create_dir_all(dir.join("raw")).unwrap();
        dir
    }

    #[test]
    fn bins_telemetry_into_phase_windows() {
        let dir = fresh_dir("bins");
        let manifest = serde_json::json!({
            "phase_windows": [
                {
                    "name": "warmup",
                    "measured": false,
                    "lc_pressure": false,
                    "lc_rate_qps": 10.0,
                    "start_offset_ns": 0,
                    "end_offset_ns": 100_000_000u64,
                    "start_tsc": 0,
                    "end_tsc": 100
                },
                {
                    "name": "measured",
                    "measured": true,
                    "lc_pressure": true,
                    "lc_rate_qps": 20.0,
                    "start_offset_ns": 100_000_000u64,
                    "end_offset_ns": 200_000_000u64,
                    "start_tsc": 100,
                    "end_tsc": 200
                }
            ]
        });
        fs::write(
            dir.join("manifest.json"),
            serde_json::to_string_pretty(&manifest).unwrap(),
        )
        .unwrap();
        fs::write(
            dir.join("raw").join("telemetry.jsonl"),
            concat!(
                "{\"kind\":\"harvest_event\",\"harvest_start_tsc\":50,\"donor_vm_id\":1}\n",
                "{\"kind\":\"workload_metric\",\"target\":\"lc_a\",\"rtt_ns\":77,\"submit_tsc\":120,\"exec_end_tsc\":0,\"rdtsc_at_emit\":0,\"reply_tsc\":0}\n",
                "{\"kind\":\"workload_metric\",\"target\":\"q1\",\"rtt_ns\":0,\"submit_tsc\":0,\"exec_end_tsc\":0,\"rdtsc_at_emit\":130,\"reply_tsc\":0}\n",
                "{\"kind\":\"allocation_snapshot\",\"rdtsc_at_emit\":150,\"vm_id\":2,\"active_core_count\":3}\n",
                "{\"kind\":\"policy_snapshot\",\"rdtsc_at_emit\":120,\"plan_calls\":10,\"lc_congested_ticks\":2,\"lc_congested_vm_observations\":2,\"lc_pool_grants\":1,\"non_lc_pool_grants\":0,\"non_lc_pool_suppressed_while_lc_congested\":4,\"pool_to_non_lc_while_lc_congested\":0,\"lc_harvest_grants\":1,\"multi_harvest_grants\":0,\"pair_cooldown_blocks\":0,\"lc_pair_cooldown_blocks\":0,\"min_hold_blocks\":1,\"no_donor_surplus_blocks\":2,\"donor_floor_blocks\":3,\"donor_burst_floor_blocks\":4}\n",
                "{\"kind\":\"policy_snapshot\",\"rdtsc_at_emit\":180,\"plan_calls\":20,\"lc_congested_ticks\":5,\"lc_congested_vm_observations\":6,\"lc_pool_grants\":2,\"non_lc_pool_grants\":0,\"non_lc_pool_suppressed_while_lc_congested\":9,\"pool_to_non_lc_while_lc_congested\":0,\"lc_harvest_grants\":4,\"multi_harvest_grants\":1,\"pair_cooldown_blocks\":0,\"lc_pair_cooldown_blocks\":0,\"min_hold_blocks\":3,\"no_donor_surplus_blocks\":4,\"donor_floor_blocks\":5,\"donor_burst_floor_blocks\":8}\n",
                "{\"kind\":\"harvest_event\",\"harvest_start_tsc\":160,\"donor_vm_id\":4294967295}\n",
            ),
        )
        .unwrap();
        fs::write(
            dir.join("raw").join("lc-driver-summary-lc.json"),
            r#"{
                "late_dropped_by_phase":{"measured":99},
                "phase_stats":{
                    "measured":{
                        "scheduled":4,
                        "sent":3,
                        "matched":2,
                        "emitted":2,
                        "late_dropped":1,
                        "in_flight":1,
                        "matched_unemitted":0,
                        "unaccounted":0
                    }
                }
            }"#,
        )
        .unwrap();

        let (json, _md) = write_phase_summary(&dir).unwrap().expect("phase summary");
        let parsed: Value = serde_json::from_slice(&fs::read(json).unwrap()).unwrap();
        assert_eq!(parsed["phases"][0]["harvests"]["real"], 1);
        assert_eq!(parsed["phases"][1]["lc"]["samples"], 2);
        assert_eq!(parsed["phases"][1]["lc"]["scheduled"], 4);
        assert_eq!(parsed["phases"][1]["lc"]["sent"], 3);
        assert_eq!(parsed["phases"][1]["lc"]["matched"], 2);
        assert_eq!(parsed["phases"][1]["lc"]["emitted"], 2);
        assert_eq!(parsed["phases"][1]["lc"]["p99_rtt_ns"], 77);
        assert_eq!(parsed["phases"][1]["be"]["samples"], 1);
        assert_eq!(parsed["phases"][1]["be"]["sample_stride"], 1);
        assert_eq!(parsed["phases"][1]["lc"]["late_dropped"], 1);
        assert_eq!(parsed["phases"][1]["lc"]["in_flight"], 1);
        assert_eq!(parsed["phases"][1]["lc"]["unaccounted"], 0);
        assert_eq!(
            parsed["phases"][1]["allocations"]["2"]["max_active_cores"],
            3
        );
        assert_eq!(parsed["phases"][1]["harvests"]["stranded"], 1);
        assert_eq!(parsed["phases"][1]["policy"]["plan_calls"], 10);
        assert_eq!(parsed["phases"][1]["policy"]["lc_congested_ticks"], 3);
        assert_eq!(
            parsed["phases"][1]["policy"]["non_lc_pool_suppressed_while_lc_congested"],
            5
        );
        assert_eq!(parsed["phases"][1]["policy"]["lc_harvest_grants"], 3);
        assert_eq!(parsed["phases"][1]["policy"]["donor_burst_floor_blocks"], 4);

        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn thinned_tpch_log_reports_completions_not_records() {
        let dir = fresh_dir("thinned");
        let window = |name: &str, start: u64| {
            serde_json::json!({
                "name": name, "measured": true, "lc_pressure": false, "lc_rate_qps": null,
                "start_offset_ns": start * 10_000_000, "end_offset_ns": (start + 100) * 10_000_000,
                "start_tsc": start, "end_tsc": start + 100
            })
        };
        let manifest =
            serde_json::json!({ "phase_windows": [window("first", 0), window("second", 100)] });
        fs::write(dir.join("manifest.json"), manifest.to_string()).unwrap();
        // 200 completions, one per tick, of which the guest kept every fourth.
        let mut telemetry: String = (0..200)
            .step_by(4)
            .map(|id| {
                format!(
                    "{{\"kind\":\"workload_metric\",\"target\":\"q1\",\"query_id\":{id},\"rdtsc_at_emit\":{id}}}\n"
                )
            })
            .collect();
        // Other best-effort apps do not thin their records, whatever their ids look like.
        telemetry.push_str(
            "{\"kind\":\"workload_metric\",\"target\":\"x264_be\",\"query_id\":6,\"rdtsc_at_emit\":150}\n",
        );
        fs::write(dir.join("raw").join("telemetry.jsonl"), telemetry).unwrap();

        let (json, _md) = write_phase_summary(&dir).unwrap().expect("phase summary");
        let parsed: Value = serde_json::from_slice(&fs::read(json).unwrap()).unwrap();
        assert_eq!(parsed["phases"][0]["be"]["samples"], 100);
        assert_eq!(parsed["phases"][0]["be"]["sample_stride"], 4);
        assert_eq!(parsed["phases"][0]["be"]["throughput_qps"], 100.0);
        assert_eq!(parsed["phases"][1]["be"]["samples"], 101);

        let _ = fs::remove_dir_all(&dir);
    }
}
