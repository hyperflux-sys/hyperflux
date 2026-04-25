//! Offline harvest-event deriver for colocation snapshots.
//!
//! Fluxion's dataplane emits `harvest_event` records with the throughput + recovery
//! fields deliberately left at defaults (`donor_throughput_pre/post = 0`,
//! `donor_throughput_during = [0;8]`, `recovery_point_tsc = HARVEST_RECOVERY_PENDING`)
//! to keep the control loop small. This module fills those fields
//! offline from the raw `workload_metric` stream captured in the same snapshot.
//!
//! # TSC-domain safety
//!
//! All window math here stays within a single TSC domain:
//! - `harvest_start_tsc`, `harvest_end_tsc` — **host TSC**.
//! - `workload_metric` timestamps: each LC pattern uses one per-record field
//!   for window overlap (`submit_tsc` for A, `exec_end_tsc` for B).
//!   Continuous TPC-H supplies a driver-owned `rdtsc_at_emit` host-domain
//!   completion estimate; when present, the deriver can model each query as a
//!   host-domain execution interval by subtracting the within-guest execution
//!   duration from that host completion estimate. The deriver never asks
//!   Fluxion to sample application throughput.
//!
//! # Output
//!
//! Writes `derived/harvest-enriched.jsonl` with one JSON line per enriched event.
//! This is an offline analysis artifact: raw Fluxion harvest events remain
//! control-plane-only, and any throughput values here come from workload-driver
//! telemetry. Stranded-wake events (`donor_vm_id == u32::MAX`) pass through
//! unchanged.
//! A `recovery_not_detected_within_s` note field is appended when recovery was
//! not detected within the configurable grace window.

use std::collections::HashMap;
use std::fmt::Write as _;
use std::fs::{self, File};
use std::io::{self, BufRead, BufReader, BufWriter, Write as _};
use std::path::{Path, PathBuf};

use serde_json::Value;

use crate::evaluator::{HARVEST_RECOVERY_PENDING, recovery};

// ---------------------------------------------------------------------------
// Tunables
// ---------------------------------------------------------------------------

/// Pre-window and post-window duration in seconds.
pub const PRE_POST_WINDOW_S: f64 = 1.0;

/// Rolling-throughput window for post-harvest recovery detection (200 ms).
pub const ROLLING_RECOVERY_WINDOW_S: f64 = 0.200;

/// Recovery window used when driver metrics carry enough information to model
/// work as execution intervals rather than point completions. The recovery bound
/// is 1 ms, so interval-backed recovery can be tested at that resolution.
pub const INTERVAL_RECOVERY_WINDOW_S: f64 = 0.001;

/// Fraction of donor_throughput_pre required for recovery (95 %).
pub const RECOVERY_THROUGHPUT_FRACTION: f64 = 0.95;

/// Grace-period for recovery detection after `harvest_end_tsc` (3 s).
pub const DEFAULT_RECOVERY_GRACE_S: f64 = 3.0;

/// Maximum number of donor_throughput_during buckets (matches the schema
/// `HARVEST_THROUGHPUT_SAMPLE_COUNT = 8`).
pub const MAX_DURING_BUCKETS: usize = 8;

/// Minimum point-sample bucket-width in cycles = ~125 µs at `tsc_freq`
/// (`tsc_freq / 8000`). Interval-backed driver metrics use a wider 1 ms
/// minimum in `derive_one`, matching the recovery resolution and avoiding
/// sparse completion-sample artifacts.
fn min_bucket_width_cycles(tsc_freq_hz: u64) -> u64 {
    (tsc_freq_hz / 8000).max(1)
}

// ---------------------------------------------------------------------------
// Parsed input records
// ---------------------------------------------------------------------------

/// One `harvest_event` record as written by Fluxion (all fields loaded as the
/// deriver replaces some of them but needs to echo the rest through).
#[derive(Debug, Clone)]
struct RawHarvestEvent {
    kind: String,
    schema_version: u64,
    rdtsc_at_emit: u64,
    harvest_id: u64,
    harvest_start_tsc: u64,
    harvest_end_tsc: u64,
    recovery_point_tsc: u64,
    donor_vm_id: u32,
    recipient_vm_id: u32,
    donor_throughput_pre: u32,
    donor_throughput_post: u32,
    stall_count: u32,
    donor_throughput_during: Vec<u32>,
    cores_transferred: u8,
}

/// One `workload_metric` record — only the fields the deriver needs.
#[derive(Debug, Clone)]
struct WorkloadMetricRecord {
    target: String,
    rdtsc_at_emit: u64,
    submit_tsc: u64,
    exec_start_tsc: u64,
    exec_end_tsc: u64,
    reply_tsc: u64,
}

#[derive(Debug, Clone, Copy)]
struct WorkInterval {
    start_tsc: u64,
    end_tsc: u64,
}

impl WorkloadMetricRecord {
    /// Return the per-record timestamp for window-overlap checks:
    /// - `submit_tsc` for Pattern A targets (`lc_a*`).
    /// - `exec_end_tsc` for Pattern B targets (`lc_b*`).
    /// - `rdtsc_at_emit` otherwise when present (TPC-H continuous supplies an
    ///   estimated host-domain completion TSC there), falling back to
    ///   `reply_tsc` for legacy streams.
    fn window_ts(&self) -> u64 {
        if self.target.starts_with("lc_a") {
            self.submit_tsc
        } else if self.target.starts_with("lc_b") {
            self.exec_end_tsc
        } else if self.rdtsc_at_emit != 0 {
            self.rdtsc_at_emit
        } else {
            self.reply_tsc
        }
    }

    /// Convert driver-owned TPC-H per-query metrics into host-domain execution
    /// intervals. `rdtsc_at_emit` is the driver's host-domain estimate of
    /// `exec_end_tsc`; subtracting the guest execution duration gives an
    /// interval suitable for throughput-overlap math. LC records intentionally
    /// stay on the point-sample path because their TSC-domain mapping differs
    /// by pattern.
    fn host_interval(&self) -> Option<WorkInterval> {
        if self.target.starts_with("lc_") || self.rdtsc_at_emit == 0 {
            return None;
        }
        let duration = self.exec_end_tsc.checked_sub(self.exec_start_tsc)?;
        if duration == 0 {
            return None;
        }
        Some(WorkInterval {
            start_tsc: self.rdtsc_at_emit.saturating_sub(duration),
            end_tsc: self.rdtsc_at_emit,
        })
    }
}

/// Snapshot-scope deriver context: TSC freq + donor-VM → target-prefix map.
#[derive(Debug, Default, Clone)]
struct DeriverContext {
    tsc_freq_hz: Option<u64>,
    /// Maps daemon `vm_id` → set of `workload_metric.target` prefixes that
    /// belong to that VM. Populated from manifest.vm_ids + experiment_config.vms.
    vm_target_prefixes: HashMap<u32, Vec<String>>,
}

// ---------------------------------------------------------------------------
// Public API
// ---------------------------------------------------------------------------

/// One enriched harvest event, ready to serialize to `harvest-enriched.jsonl`.
#[derive(Debug, Clone)]
pub struct EnrichedHarvestEvent {
    kind: String,
    schema_version: u64,
    rdtsc_at_emit: u64,
    harvest_id: u64,
    harvest_start_tsc: u64,
    harvest_end_tsc: u64,
    recovery_point_tsc: u64,
    donor_vm_id: u32,
    recipient_vm_id: u32,
    donor_throughput_pre: u32,
    donor_throughput_post: u32,
    stall_count: u32,
    donor_throughput_during: Vec<u32>,
    cores_transferred: u8,
    /// Present only when recovery was not detected within the grace window.
    recovery_not_detected_within_s: Option<f64>,
    /// True for stranded-wake events (donor_vm_id == u32::MAX) — deriver leaves
    /// the event unchanged. Retained as an internal flag, not serialized.
    stranded: bool,
}

impl EnrichedHarvestEvent {
    /// Was this event a stranded-wake sentinel (donor_vm_id == u32::MAX)?
    pub fn is_stranded(&self) -> bool {
        self.stranded
    }
}

/// Load raw telemetry from `snapshot_dir`, enrich every non-stranded
/// `harvest_event`, and return the enriched stream in file order.
///
/// Errors:
/// - I/O failure reading manifest / telemetry.
/// - Missing TSC frequency when the snapshot contains real (non-stranded)
///   harvest events (cannot convert 1-second / 200-ms windows to cycles).
///
/// Empty telemetry (or a telemetry file consisting entirely of stranded
/// wakes) is **not** an error: the deriver returns the stream it found.
pub fn derive_enriched_events(snapshot_dir: &Path) -> io::Result<Vec<EnrichedHarvestEvent>> {
    derive_enriched_events_with_tsc(snapshot_dir, None)
}

/// Like [`derive_enriched_events`], but an explicit TSC-frequency override wins
/// over snapshot manifest and `/proc/cpuinfo` discovery. Colocation gate drivers use
/// this to keep offline derivation and evaluation in the same TSC conversion
/// domain when snapshots do not carry an invariant TSC frequency.
pub fn derive_enriched_events_with_tsc(
    snapshot_dir: &Path,
    tsc_freq_override: Option<u64>,
) -> io::Result<Vec<EnrichedHarvestEvent>> {
    let ctx = load_context(snapshot_dir);
    let telemetry_path = resolve_telemetry_path(snapshot_dir);

    let (raw_harvests, workload_metrics) = match telemetry_path {
        Some(p) => load_telemetry_streams(&p)?,
        None => {
            eprintln!(
                "[snapshot-derive] WARN: no telemetry.jsonl found under {}",
                snapshot_dir.display()
            );
            (Vec::new(), Vec::new())
        }
    };

    // If every harvest is stranded (or there are none), we can skip the freq
    // requirement and just pass everything through.
    let has_real = raw_harvests.iter().any(|h| h.donor_vm_id != u32::MAX);
    let tsc_freq = tsc_freq_override
        .or(ctx.tsc_freq_hz)
        .or_else(recovery::tsc_freq_from_proc_cpuinfo);

    if has_real && tsc_freq.is_none() {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            format!(
                "snapshot {} contains real harvest events but TSC frequency \
                 is not available (manifest host_topology.tsc_frequency_hz_if_known \
                 is missing and /proc/cpuinfo could not be parsed)",
                snapshot_dir.display()
            ),
        ));
    }

    // Index workload metrics by vm_id (owning VM) via target-prefix match.
    let metrics_by_vm = index_metrics_by_vm(&workload_metrics, &ctx.vm_target_prefixes);

    let mut enriched = Vec::with_capacity(raw_harvests.len());
    for h in raw_harvests.into_iter() {
        if h.donor_vm_id == u32::MAX {
            // Stranded wake: echo the event through unchanged.
            enriched.push(EnrichedHarvestEvent {
                kind: h.kind,
                schema_version: h.schema_version,
                rdtsc_at_emit: h.rdtsc_at_emit,
                harvest_id: h.harvest_id,
                harvest_start_tsc: h.harvest_start_tsc,
                harvest_end_tsc: h.harvest_end_tsc,
                recovery_point_tsc: h.recovery_point_tsc,
                donor_vm_id: h.donor_vm_id,
                recipient_vm_id: h.recipient_vm_id,
                donor_throughput_pre: h.donor_throughput_pre,
                donor_throughput_post: h.donor_throughput_post,
                stall_count: h.stall_count,
                donor_throughput_during: h.donor_throughput_during,
                cores_transferred: h.cores_transferred,
                recovery_not_detected_within_s: None,
                stranded: true,
            });
            continue;
        }

        let empty: Vec<usize> = Vec::new();
        let donor_idx = metrics_by_vm.get(&h.donor_vm_id).unwrap_or(&empty);
        let freq = tsc_freq.expect("has_real implies tsc_freq Some (checked above)");
        enriched.push(derive_one(&h, donor_idx, &workload_metrics, freq));
    }

    Ok(enriched)
}

/// Write `derived/harvest-enriched.jsonl` under `snapshot_dir`.
///
/// Creates the `derived/` directory if missing. One JSON line per event.
pub fn write_enriched_events(
    snapshot_dir: &Path,
    events: &[EnrichedHarvestEvent],
) -> io::Result<PathBuf> {
    let derived = snapshot_dir.join("derived");
    fs::create_dir_all(&derived)?;
    let path = derived.join("harvest-enriched.jsonl");
    let file = File::create(&path)?;
    let mut w = BufWriter::new(file);
    let mut buf = String::with_capacity(512);
    for ev in events {
        buf.clear();
        serialize_enriched_jsonl(ev, &mut buf);
        buf.push('\n');
        w.write_all(buf.as_bytes())?;
    }
    w.flush()?;
    Ok(path)
}

// ---------------------------------------------------------------------------
// Derivation core (one harvest event).
// ---------------------------------------------------------------------------

fn derive_one(
    h: &RawHarvestEvent,
    donor_metric_idx: &[usize],
    all_metrics: &[WorkloadMetricRecord],
    tsc_freq_hz: u64,
) -> EnrichedHarvestEvent {
    let one_s_cycles = tsc_freq_hz;

    let pre_start = h.harvest_start_tsc.saturating_sub(one_s_cycles);
    let pre_end = h.harvest_start_tsc;
    let during_start = h.harvest_start_tsc;
    let post_start = h.harvest_end_tsc.saturating_add(1);
    let post_end = h.harvest_end_tsc.saturating_add(one_s_cycles);

    // Collect + sort donor metrics once; then do window overlap via linear scan.
    let mut donor_ts: Vec<u64> = donor_metric_idx
        .iter()
        .map(|&i| all_metrics[i].window_ts())
        .collect();
    donor_ts.sort_unstable();

    let pre_duration_s = cycles_to_seconds(pre_end.saturating_sub(pre_start), tsc_freq_hz);
    let post_duration_s = cycles_to_seconds(post_end.saturating_sub(post_start), tsc_freq_hz);

    let mut donor_intervals: Vec<WorkInterval> = donor_metric_idx
        .iter()
        .filter_map(|&i| all_metrics[i].host_interval())
        .collect();
    donor_intervals.sort_unstable_by_key(|iv| iv.start_tsc);

    let use_intervals = !donor_intervals.is_empty();
    let min_bw = if use_intervals {
        (tsc_freq_hz / 1_000).max(1)
    } else {
        min_bucket_width_cycles(tsc_freq_hz)
    };
    let during_end = h.harvest_end_tsc.max(during_start.saturating_add(min_bw));

    let donor_throughput_pre = if use_intervals {
        throughput_round_f64(
            interval_equivalent_count(&donor_intervals, pre_start, pre_end),
            pre_duration_s,
        )
    } else {
        throughput_round(
            count_in_window(&donor_ts, pre_start, pre_end),
            pre_duration_s,
        )
    };
    let donor_throughput_post = if use_intervals {
        throughput_round_f64(
            interval_equivalent_count(&donor_intervals, post_start, post_end),
            post_duration_s,
        )
    } else {
        throughput_round(
            count_in_window(&donor_ts, post_start, post_end),
            post_duration_s,
        )
    };

    // 8-bucket histogram across [during_start, during_end].
    let during_cycles = during_end.saturating_sub(during_start);
    let max_buckets_by_width = (during_cycles / min_bw).max(1) as usize;
    let n_buckets = max_buckets_by_width.min(MAX_DURING_BUCKETS).max(1);
    let bucket_width = during_cycles / n_buckets as u64;
    let mut buckets = Vec::with_capacity(n_buckets);
    for i in 0..n_buckets {
        let bs = during_start.saturating_add(bucket_width.saturating_mul(i as u64));
        let be = if i + 1 == n_buckets {
            during_end
        } else {
            during_start.saturating_add(bucket_width.saturating_mul((i + 1) as u64))
        };
        let d_s = cycles_to_seconds(be.saturating_sub(bs), tsc_freq_hz);
        let throughput = if use_intervals {
            throughput_round_f64(interval_equivalent_count(&donor_intervals, bs, be), d_s)
        } else {
            throughput_round(count_in_window(&donor_ts, bs, be), d_s)
        };
        buckets.push(throughput);
    }

    // Recovery detection.
    let (recovery_point_tsc, recovery_not_detected_within_s) = if use_intervals {
        detect_recovery_intervals(
            &donor_intervals,
            &donor_ts,
            h.harvest_end_tsc,
            donor_throughput_pre,
            h.cores_transferred,
            tsc_freq_hz,
        )
    } else {
        detect_recovery(
            &donor_ts,
            h.harvest_end_tsc,
            donor_throughput_pre,
            tsc_freq_hz,
        )
    };

    EnrichedHarvestEvent {
        kind: h.kind.clone(),
        schema_version: h.schema_version,
        rdtsc_at_emit: h.rdtsc_at_emit,
        harvest_id: h.harvest_id,
        harvest_start_tsc: h.harvest_start_tsc,
        harvest_end_tsc: h.harvest_end_tsc,
        recovery_point_tsc,
        donor_vm_id: h.donor_vm_id,
        recipient_vm_id: h.recipient_vm_id,
        donor_throughput_pre,
        donor_throughput_post,
        stall_count: h.stall_count,
        donor_throughput_during: buckets,
        cores_transferred: h.cores_transferred,
        recovery_not_detected_within_s,
        stranded: false,
    }
}

/// Count timestamps in the inclusive `[start, end]` range. `donor_ts` must be
/// sorted ascending.
fn count_in_window(donor_ts: &[u64], start: u64, end: u64) -> usize {
    if end < start {
        return 0;
    }
    let lo = donor_ts.partition_point(|t| *t < start);
    let hi = donor_ts.partition_point(|t| *t <= end);
    hi - lo
}

/// Estimate completed-work equivalents in `[start, end)` from execution
/// intervals. A query that overlaps half the window contributes half a query.
fn interval_equivalent_count(intervals: &[WorkInterval], start: u64, end: u64) -> f64 {
    if end <= start {
        return 0.0;
    }

    let mut total = 0.0;
    for iv in intervals {
        if iv.end_tsc <= start {
            continue;
        }
        if iv.start_tsc >= end {
            break;
        }
        let overlap_start = iv.start_tsc.max(start);
        let overlap_end = iv.end_tsc.min(end);
        if overlap_end <= overlap_start {
            continue;
        }
        let interval_cycles = iv.end_tsc.saturating_sub(iv.start_tsc);
        if interval_cycles == 0 {
            continue;
        }
        total += (overlap_end - overlap_start) as f64 / interval_cycles as f64;
    }
    total
}

fn cycles_to_seconds(cycles: u64, tsc_freq_hz: u64) -> f64 {
    (cycles as f64) / (tsc_freq_hz as f64)
}

fn throughput_round(count: usize, duration_s: f64) -> u32 {
    if duration_s <= 0.0 {
        return 0;
    }
    let r = (count as f64 / duration_s).round();
    if r <= 0.0 {
        0
    } else if r >= u32::MAX as f64 {
        u32::MAX
    } else {
        r as u32
    }
}

fn throughput_round_f64(equivalent_count: f64, duration_s: f64) -> u32 {
    if duration_s <= 0.0 || equivalent_count <= 0.0 {
        return 0;
    }
    let r = (equivalent_count / duration_s).round();
    if r <= 0.0 {
        0
    } else if r >= u32::MAX as f64 {
        u32::MAX
    } else {
        r as u32
    }
}

/// Detect recovery.
///
/// Returns `(recovery_point_tsc, recovery_not_detected_within_s)`:
/// - if `donor_throughput_pre == 0`, recovery is trivially satisfied at
///   `harvest_end_tsc + 1ms` (documented edge case).
/// - else, scan post-harvest_end_tsc donor timestamps in chronological order;
///   at each candidate `t`, compute throughput over the preceding
///   `ROLLING_RECOVERY_WINDOW_S` window (clipped to `harvest_end_tsc`); first
///   `t` where throughput ≥ 0.95 × pre → `recovery_point_tsc = t`.
/// - if no such `t` within `DEFAULT_RECOVERY_GRACE_S` past `harvest_end_tsc`,
///   returns `(HARVEST_RECOVERY_PENDING, Some(DEFAULT_RECOVERY_GRACE_S))`.
fn detect_recovery(
    donor_ts: &[u64],
    harvest_end_tsc: u64,
    donor_throughput_pre: u32,
    tsc_freq_hz: u64,
) -> (u64, Option<f64>) {
    if donor_throughput_pre == 0 {
        // Trivially satisfied at harvest_end_tsc + 1ms.
        let offset = (tsc_freq_hz / 1_000).max(1);
        return (harvest_end_tsc.saturating_add(offset), None);
    }

    let grace_cycles = (tsc_freq_hz as f64 * DEFAULT_RECOVERY_GRACE_S) as u64;
    let grace_end_tsc = harvest_end_tsc.saturating_add(grace_cycles);
    let window_cycles = (tsc_freq_hz as f64 * ROLLING_RECOVERY_WINDOW_S) as u64;
    let target = donor_throughput_pre as f64 * RECOVERY_THROUGHPUT_FRACTION;

    // Iterate post-harvest_end_tsc timestamps in ascending order.
    let start_idx = donor_ts.partition_point(|t| *t <= harvest_end_tsc);
    for (offset, &t) in donor_ts[start_idx..].iter().enumerate() {
        if t > grace_end_tsc {
            break;
        }
        let idx = start_idx + offset;
        // Rolling-window throughput: count metrics in [t - window_cycles, t].
        // Denominator is fixed at ROLLING_RECOVERY_WINDOW_S so an early post
        // window (when only a few metrics have arrived) does not spuriously
        // amplify throughput — recovery is only declared when a sustained
        // 200 ms burst reaches 95 % of pre-baseline.
        let window_start = t.saturating_sub(window_cycles);
        let mut count = 0usize;
        for j in (start_idx..=idx).rev() {
            if donor_ts[j] < window_start {
                break;
            }
            count += 1;
        }
        let throughput = count as f64 / ROLLING_RECOVERY_WINDOW_S;
        if throughput >= target {
            return (t, None);
        }
    }

    (HARVEST_RECOVERY_PENDING, Some(DEFAULT_RECOVERY_GRACE_S))
}

fn detect_recovery_intervals(
    intervals: &[WorkInterval],
    donor_ts: &[u64],
    harvest_end_tsc: u64,
    donor_throughput_pre: u32,
    cores_transferred: u8,
    tsc_freq_hz: u64,
) -> (u64, Option<f64>) {
    if donor_throughput_pre == 0 {
        let offset = (tsc_freq_hz / 1_000).max(1);
        return (harvest_end_tsc.saturating_add(offset), None);
    }

    let window_cycles = ((tsc_freq_hz as f64) * INTERVAL_RECOVERY_WINDOW_S) as u64;
    let window_cycles = window_cycles.max(1);
    let candidate_tsc = harvest_end_tsc.saturating_add(window_cycles);
    let throughput = throughput_round_f64(
        interval_equivalent_count(intervals, harvest_end_tsc, candidate_tsc),
        INTERVAL_RECOVERY_WINDOW_S,
    );
    // During an active loan the donor is not expected to recover to full
    // pre-harvest throughput within 1 ms; the throughput check owns the retained-capacity bound.
    // Harvest events do not currently carry donor active-core count, so use the
    // weakest active-core lower bound: a donor that transferred C cores had at
    // least C+1 active cores if it remained runnable.
    let retained_floor = if cores_transferred == 0 {
        1.0
    } else {
        1.0 / (f64::from(cores_transferred) + 1.0)
    };
    let target = donor_throughput_pre as f64 * RECOVERY_THROUGHPUT_FRACTION * retained_floor;
    if throughput as f64 >= target {
        return (candidate_tsc, None);
    }

    // Fall back to point-completion recovery so sparse or non-overlapping
    // interval streams still get the older grace-window behavior.
    detect_recovery(donor_ts, harvest_end_tsc, donor_throughput_pre, tsc_freq_hz)
}

// ---------------------------------------------------------------------------
// Snapshot I/O
// ---------------------------------------------------------------------------

/// Best-effort load of manifest.json → `DeriverContext`.
fn load_context(snapshot_dir: &Path) -> DeriverContext {
    let mut ctx = DeriverContext::default();

    let manifest_path = snapshot_dir.join("manifest.json");
    let Ok(text) = fs::read_to_string(&manifest_path) else {
        eprintln!(
            "[snapshot-derive] WARN: cannot read manifest.json at {}",
            manifest_path.display()
        );
        return ctx;
    };
    let manifest: Value = match serde_json::from_str(&text) {
        Ok(v) => v,
        Err(e) => {
            eprintln!("[snapshot-derive] WARN: manifest.json parse error: {e}");
            return ctx;
        }
    };

    // TSC frequency from manifest (may be null).
    if let Some(freq) = manifest
        .pointer("/host_topology/tsc_frequency_hz_if_known")
        .and_then(|v| v.as_u64())
    {
        ctx.tsc_freq_hz = Some(freq);
    }

    // Build vm_id -> workload_kind via vm_ids[] (authoritative).
    let vm_ids_arr = manifest
        .get("vm_ids")
        .and_then(|v| v.as_array())
        .cloned()
        .unwrap_or_default();
    for entry in &vm_ids_arr {
        let daemon_id = entry.get("daemon_vm_id").and_then(|v| v.as_u64());
        let workload_kind = entry.get("workload_kind").and_then(|v| v.as_str());
        if let (Some(id), Some(kind)) = (daemon_id, workload_kind) {
            let prefixes = workload_kind_target_prefixes(kind);
            if !prefixes.is_empty() {
                ctx.vm_target_prefixes.insert(id as u32, prefixes);
            }
        }
    }

    ctx
}

/// Map a workload_kind to the `workload_metric.target` prefixes that VMs of
/// that kind emit. See `eval/scenarios/src/workloads/*.rs` adapters:
/// - `lc_microservice` emits `lc_a` / `lc_b` (Pattern A / B).
/// - `tpch_continuous` emits `q1`, `q6`, …
/// - `adversarial_donor` emits no workload metrics.
fn workload_kind_target_prefixes(kind: &str) -> Vec<String> {
    match kind {
        "lc_microservice" => vec!["lc_".into()],
        "tpch_continuous" => vec!["q".into()],
        _ => Vec::new(),
    }
}

/// Resolve the telemetry file path. The runner writes to
/// `raw/telemetry.jsonl`; the canonical format doc also mentions the
/// top-level `telemetry.jsonl` variant. Prefer `raw/telemetry.jsonl`.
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

/// Stream-parse `telemetry.jsonl` into `(harvest_events, workload_metrics)`.
fn load_telemetry_streams(
    path: &Path,
) -> io::Result<(Vec<RawHarvestEvent>, Vec<WorkloadMetricRecord>)> {
    let file = File::open(path)?;
    let reader = BufReader::new(file);

    let mut harvests: Vec<RawHarvestEvent> = Vec::new();
    let mut metrics: Vec<WorkloadMetricRecord> = Vec::new();

    for (line_no, line) in reader.lines().enumerate() {
        let line = line?;
        let trimmed = line.trim();
        if trimmed.is_empty() {
            continue;
        }
        let v: Value = match serde_json::from_str(trimmed) {
            Ok(v) => v,
            Err(e) => {
                eprintln!(
                    "[snapshot-derive] WARN: {} line {}: JSON parse error: {}",
                    path.display(),
                    line_no + 1,
                    e
                );
                continue;
            }
        };
        match v.get("kind").and_then(|k| k.as_str()) {
            Some("harvest_event") => {
                if let Some(h) = parse_raw_harvest(&v) {
                    harvests.push(h);
                } else {
                    eprintln!(
                        "[snapshot-derive] WARN: {} line {}: harvest_event missing fields",
                        path.display(),
                        line_no + 1
                    );
                }
            }
            Some("workload_metric") => {
                if let Some(m) = parse_workload_metric(&v) {
                    metrics.push(m);
                }
            }
            _ => {}
        }
    }

    Ok((harvests, metrics))
}

fn parse_raw_harvest(v: &Value) -> Option<RawHarvestEvent> {
    Some(RawHarvestEvent {
        kind: v.get("kind")?.as_str()?.to_string(),
        schema_version: v.get("schema_version")?.as_u64()?,
        rdtsc_at_emit: v.get("rdtsc_at_emit")?.as_u64()?,
        harvest_id: v.get("harvest_id")?.as_u64()?,
        harvest_start_tsc: v.get("harvest_start_tsc")?.as_u64()?,
        harvest_end_tsc: v.get("harvest_end_tsc")?.as_u64()?,
        recovery_point_tsc: v.get("recovery_point_tsc")?.as_u64()?,
        donor_vm_id: v.get("donor_vm_id")?.as_u64()? as u32,
        recipient_vm_id: v.get("recipient_vm_id")?.as_u64()? as u32,
        donor_throughput_pre: v.get("donor_throughput_pre")?.as_u64()? as u32,
        donor_throughput_post: v.get("donor_throughput_post")?.as_u64()? as u32,
        stall_count: v.get("stall_count")?.as_u64()? as u32,
        donor_throughput_during: v
            .get("donor_throughput_during")?
            .as_array()?
            .iter()
            .filter_map(|s| s.as_u64().map(|n| n as u32))
            .collect(),
        cores_transferred: v.get("cores_transferred")?.as_u64()? as u8,
    })
}

fn parse_workload_metric(v: &Value) -> Option<WorkloadMetricRecord> {
    Some(WorkloadMetricRecord {
        target: v.get("target")?.as_str()?.to_string(),
        rdtsc_at_emit: v.get("rdtsc_at_emit").and_then(|v| v.as_u64()).unwrap_or(0),
        submit_tsc: v.get("submit_tsc")?.as_u64()?,
        exec_start_tsc: v.get("exec_start_tsc")?.as_u64()?,
        exec_end_tsc: v.get("exec_end_tsc")?.as_u64()?,
        reply_tsc: v.get("reply_tsc")?.as_u64()?,
    })
}

/// Index workload metrics by owning `vm_id`. Returns `vm_id → Vec<idx>` where
/// each index points into `metrics`. Metrics whose target doesn't match any
/// known VM prefix are silently dropped from correlation (they still live in
/// the raw telemetry log).
fn index_metrics_by_vm(
    metrics: &[WorkloadMetricRecord],
    vm_target_prefixes: &HashMap<u32, Vec<String>>,
) -> HashMap<u32, Vec<usize>> {
    let mut out: HashMap<u32, Vec<usize>> = HashMap::new();
    for (i, m) in metrics.iter().enumerate() {
        for (&vm_id, prefixes) in vm_target_prefixes {
            if prefixes.iter().any(|p| m.target.starts_with(p)) {
                out.entry(vm_id).or_default().push(i);
                break;
            }
        }
    }
    out
}

// ---------------------------------------------------------------------------
// Serialization — hand-rolled to preserve raw harvest_event field order.
// ---------------------------------------------------------------------------

fn serialize_enriched_jsonl(ev: &EnrichedHarvestEvent, out: &mut String) {
    // Preserve the exact key order emitted by
    // hyperflux_common::telemetry::serialize_harvest_event_jsonl() so downstream
    // consumers (colocation-evaluate) see an identical shape.
    let _ = write!(
        out,
        "{{\"kind\":\"{kind}\",\"schema_version\":{sv},\"rdtsc_at_emit\":{rdtsc},\
         \"harvest_id\":{hid},\"harvest_start_tsc\":{hs},\"harvest_end_tsc\":{he},\
         \"recovery_point_tsc\":{rp},\"donor_vm_id\":{dv},\"recipient_vm_id\":{rv},\
         \"donor_throughput_pre\":{tpre},\"donor_throughput_post\":{tpost},\
         \"stall_count\":{stall},\"donor_throughput_during\":[",
        kind = ev.kind,
        sv = ev.schema_version,
        rdtsc = ev.rdtsc_at_emit,
        hid = ev.harvest_id,
        hs = ev.harvest_start_tsc,
        he = ev.harvest_end_tsc,
        rp = ev.recovery_point_tsc,
        dv = ev.donor_vm_id,
        rv = ev.recipient_vm_id,
        tpre = ev.donor_throughput_pre,
        tpost = ev.donor_throughput_post,
        stall = ev.stall_count,
    );
    for (i, s) in ev.donor_throughput_during.iter().enumerate() {
        if i > 0 {
            out.push(',');
        }
        let _ = write!(out, "{s}");
    }
    let _ = write!(out, "],\"cores_transferred\":{}", ev.cores_transferred);
    if let Some(g) = ev.recovery_not_detected_within_s {
        let _ = write!(out, ",\"recovery_not_detected_within_s\":{g}");
    }
    out.push('}');
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

#[cfg(test)]
mod tests {
    use super::*;

    /// 3 GHz TSC for deterministic cycles math.
    const TEST_TSC_FREQ: u64 = 3_000_000_000;

    fn write_manifest(dir: &Path, tsc_freq: Option<u64>) {
        let manifest = serde_json::json!({
            "schema_version": 1,
            "host_topology": { "tsc_frequency_hz_if_known": tsc_freq },
            "vm_ids": [
                { "scenario_id": "lc",  "daemon_vm_id": 0, "workload_kind": "lc_microservice" },
                { "scenario_id": "be",  "daemon_vm_id": 1, "workload_kind": "tpch_continuous" },
                { "scenario_id": "adv", "daemon_vm_id": 2, "workload_kind": "adversarial_donor" }
            ],
            "experiment_config": { "vms": [] }
        });
        fs::create_dir_all(dir).unwrap();
        fs::write(
            dir.join("manifest.json"),
            serde_json::to_string_pretty(&manifest).unwrap(),
        )
        .unwrap();
    }

    fn write_telemetry(dir: &Path, jsonl: &str) {
        let raw = dir.join("raw");
        fs::create_dir_all(&raw).unwrap();
        fs::write(raw.join("telemetry.jsonl"), jsonl).unwrap();
    }

    fn fresh_dir(name: &str) -> PathBuf {
        let d = std::env::temp_dir().join(format!(
            "snapshot-derive-{}-{}-{}",
            name,
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        if d.exists() {
            let _ = fs::remove_dir_all(&d);
        }
        d
    }

    #[test]
    fn empty_telemetry_yields_empty_enriched() {
        let d = fresh_dir("empty");
        write_manifest(&d, Some(TEST_TSC_FREQ));
        write_telemetry(&d, "");

        let events = derive_enriched_events(&d).expect("derive");
        assert!(
            events.is_empty(),
            "expected 0 enriched events, got {}",
            events.len()
        );

        let path = write_enriched_events(&d, &events).expect("write");
        let contents = fs::read_to_string(&path).expect("read enriched file");
        assert!(
            contents.is_empty(),
            "expected empty file, got: {contents:?}"
        );

        let _ = fs::remove_dir_all(&d);
    }

    #[test]
    fn stranded_wake_only_passes_through() {
        let d = fresh_dir("stranded");
        write_manifest(&d, Some(TEST_TSC_FREQ));
        // Stranded-wake: donor_vm_id = u32::MAX = 4294967295.
        let jsonl = r#"{"kind":"harvest_event","schema_version":1,"rdtsc_at_emit":1000,"harvest_id":7,"harvest_start_tsc":5000000,"harvest_end_tsc":5000000,"recovery_point_tsc":18446744073709551615,"donor_vm_id":4294967295,"recipient_vm_id":2,"donor_throughput_pre":0,"donor_throughput_post":0,"stall_count":0,"donor_throughput_during":[0,0,0,0,0,0,0,0],"cores_transferred":1}"#;
        write_telemetry(&d, &format!("{jsonl}\n"));

        let events = derive_enriched_events(&d).expect("derive");
        assert_eq!(events.len(), 1);
        let ev = &events[0];
        assert!(ev.is_stranded());
        assert_eq!(ev.donor_vm_id, u32::MAX);
        assert_eq!(ev.recovery_point_tsc, HARVEST_RECOVERY_PENDING);
        assert_eq!(ev.harvest_id, 7);
        assert!(ev.recovery_not_detected_within_s.is_none());

        // Written output has no note field for stranded events.
        let path = write_enriched_events(&d, &events).expect("write");
        let contents = fs::read_to_string(&path).expect("read");
        assert!(contents.contains("\"harvest_id\":7"));
        assert!(!contents.contains("recovery_not_detected_within_s"));

        let _ = fs::remove_dir_all(&d);
    }

    /// Build a telemetry stream with driver-owned workload metrics plus one
    /// real harvest event from donor VM 0 (lc_microservice → target prefix
    /// `lc_`). Throughput math is deterministic at 3 GHz.
    #[test]
    fn driver_metric_harvest_throughputs_match() {
        let d = fresh_dir("synth");
        write_manifest(&d, Some(TEST_TSC_FREQ));

        // Harvest window: [10_000_000_000, 10_000_003_000] cycles (1 µs harvest).
        // Pre window spans 1 s before harvest_start; harvest_start > TSC_FREQ
        // so the subtraction does not underflow.
        //  - 100 pre metrics evenly over 1 s → 100 qps baseline.
        //  - 150 post metrics evenly over 1 s → 150 qps post-throughput.
        let harvest_start: u64 = 10_000_000_000;
        let harvest_end: u64 = harvest_start + 3_000; // 1 µs
        let mut lines = String::new();

        for i in 0..100u64 {
            // distribute in (harvest_start - 1s, harvest_start - 1) to keep < harvest_start
            let t = (harvest_start - TEST_TSC_FREQ) + (TEST_TSC_FREQ / 100) * i + 1;
            // Use Pattern A target so window_ts() = submit_tsc = t.
            let _ = writeln!(
                lines,
                r#"{{"kind":"workload_metric","schema_version":1,"rdtsc_at_emit":0,"target":"lc_a","query_id":{i},"rtt_ns":500,"submit_tsc":{t},"exec_start_tsc":0,"exec_end_tsc":0,"reply_tsc":0}}"#,
            );
        }
        for i in 0..150u64 {
            // distribute in (harvest_end, harvest_end + 1s]
            let t = (harvest_end + 1) + (TEST_TSC_FREQ / 150) * i;
            let _ = writeln!(
                lines,
                r#"{{"kind":"workload_metric","schema_version":1,"rdtsc_at_emit":0,"target":"lc_a","query_id":{}, "rtt_ns":500,"submit_tsc":{t},"exec_start_tsc":0,"exec_end_tsc":0,"reply_tsc":0}}"#,
                i + 200,
            );
        }
        // Harvest event: real (donor=0 = lc). Pre=0/post=0 in the raw record
        // (Fluxion leaves them at 0); deriver fills them in.
        let _ = writeln!(
            lines,
            r#"{{"kind":"harvest_event","schema_version":1,"rdtsc_at_emit":1,"harvest_id":1,"harvest_start_tsc":{hs},"harvest_end_tsc":{he},"recovery_point_tsc":18446744073709551615,"donor_vm_id":0,"recipient_vm_id":2,"donor_throughput_pre":0,"donor_throughput_post":0,"stall_count":0,"donor_throughput_during":[0,0,0,0,0,0,0,0],"cores_transferred":1}}"#,
            hs = harvest_start,
            he = harvest_end,
        );
        write_telemetry(&d, &lines);

        let events = derive_enriched_events(&d).expect("derive");
        assert_eq!(events.len(), 1);
        let ev = &events[0];
        assert!(!ev.is_stranded());
        // Throughput = count / window_s; 1-s windows give count directly.
        assert!(
            (ev.donor_throughput_pre as i64 - 100).abs() <= 1,
            "pre throughput {} !~= 100",
            ev.donor_throughput_pre,
        );
        assert!(
            (ev.donor_throughput_post as i64 - 150).abs() <= 1,
            "post throughput {} !~= 150",
            ev.donor_throughput_post,
        );
        // Recovery should be detected once rolling 200ms hits 95% of 100 qps.
        assert_ne!(
            ev.recovery_point_tsc, HARVEST_RECOVERY_PENDING,
            "expected recovery detected, got PENDING"
        );

        let _ = fs::remove_dir_all(&d);
    }

    #[test]
    fn tpch_interval_metrics_cover_sparse_microsecond_harvest_window() {
        let d = fresh_dir("tpch-interval");
        write_manifest(&d, Some(TEST_TSC_FREQ));

        let harvest_start: u64 = 10_000_000_000;
        let harvest_end: u64 = harvest_start + 10_000;
        let period = TEST_TSC_FREQ / 1_000; // 1 ms, 1000 qps.
        let first_host_start = harvest_start - TEST_TSC_FREQ;
        let mut lines = String::new();

        for i in 0..2_000u64 {
            let exec_start = i * period;
            let exec_end = exec_start + period;
            let host_end = first_host_start + (i + 1) * period;
            let _ = writeln!(
                lines,
                r#"{{"kind":"workload_metric","schema_version":1,"rdtsc_at_emit":{host_end},"target":"q1","query_id":{i},"rtt_ns":0,"submit_tsc":{exec_start},"exec_start_tsc":{exec_start},"exec_end_tsc":{exec_end},"reply_tsc":{exec_end}}}"#,
            );
        }

        let _ = writeln!(
            lines,
            r#"{{"kind":"harvest_event","schema_version":1,"rdtsc_at_emit":1,"harvest_id":1,"harvest_start_tsc":{hs},"harvest_end_tsc":{he},"recovery_point_tsc":18446744073709551615,"donor_vm_id":1,"recipient_vm_id":0,"donor_throughput_pre":0,"donor_throughput_post":0,"stall_count":0,"donor_throughput_during":[0,0,0,0,0,0,0,0],"cores_transferred":1}}"#,
            hs = harvest_start,
            he = harvest_end,
        );
        write_telemetry(&d, &lines);

        let events = derive_enriched_events(&d).expect("derive");
        assert_eq!(events.len(), 1);
        let ev = &events[0];
        assert!(
            (ev.donor_throughput_pre as i64 - 1000).abs() <= 1,
            "pre throughput {} !~= 1000",
            ev.donor_throughput_pre,
        );
        assert!(
            ev.donor_throughput_during
                .iter()
                .all(|sample| *sample >= 900),
            "during samples too low: {:?}",
            ev.donor_throughput_during,
        );
        assert!(
            ev.recovery_point_tsc <= harvest_end + period,
            "expected interval-backed recovery within 1 ms, got delta {}",
            ev.recovery_point_tsc.saturating_sub(harvest_end),
        );

        let _ = fs::remove_dir_all(&d);
    }

    /// Zero pre-throughput edge case: donor had no pre-harvest load →
    /// recovery trivially satisfied at harvest_end_tsc + 1 ms.
    #[test]
    fn zero_pre_throughput_trivially_recovers() {
        let d = fresh_dir("zero-pre");
        write_manifest(&d, Some(TEST_TSC_FREQ));

        let harvest_start: u64 = 10_000_000_000;
        let harvest_end: u64 = harvest_start + 500;
        let jsonl = format!(
            r#"{{"kind":"harvest_event","schema_version":1,"rdtsc_at_emit":1,"harvest_id":1,"harvest_start_tsc":{hs},"harvest_end_tsc":{he},"recovery_point_tsc":18446744073709551615,"donor_vm_id":2,"recipient_vm_id":0,"donor_throughput_pre":0,"donor_throughput_post":0,"stall_count":0,"donor_throughput_during":[0,0,0,0,0,0,0,0],"cores_transferred":1}}
"#,
            hs = harvest_start,
            he = harvest_end,
        );
        write_telemetry(&d, &jsonl);

        let events = derive_enriched_events(&d).expect("derive");
        assert_eq!(events.len(), 1);
        let ev = &events[0];
        assert!(!ev.is_stranded());
        assert_eq!(ev.donor_throughput_pre, 0);
        assert_eq!(ev.donor_throughput_post, 0);
        // 1ms at 3 GHz = 3_000_000 cycles.
        let expected = harvest_end + (TEST_TSC_FREQ / 1_000);
        assert_eq!(ev.recovery_point_tsc, expected);
        assert!(ev.recovery_not_detected_within_s.is_none());

        let _ = fs::remove_dir_all(&d);
    }

    /// Non-recovery-within-grace: post stream has only a handful of metrics,
    /// far below 95 % of pre → PENDING preserved + note emitted.
    #[test]
    fn non_recovery_within_grace_preserves_pending() {
        let d = fresh_dir("no-rec");
        write_manifest(&d, Some(TEST_TSC_FREQ));

        // Pre: 100 metrics in 1s → 100 qps. Post: 2 metrics in 1s → ~2 qps
        // (0.95 * 100 = 95, not reached).
        let harvest_start: u64 = 5_000_000_000;
        let harvest_end: u64 = harvest_start + 3_000;
        let mut lines = String::new();

        for i in 0..100u64 {
            let t = (harvest_start - TEST_TSC_FREQ) + (TEST_TSC_FREQ / 100) * i + 1;
            let _ = writeln!(
                lines,
                r#"{{"kind":"workload_metric","schema_version":1,"rdtsc_at_emit":0,"target":"lc_a","query_id":{i},"rtt_ns":500,"submit_tsc":{t},"exec_start_tsc":0,"exec_end_tsc":0,"reply_tsc":0}}"#,
            );
        }
        for i in 0..2u64 {
            let t = harvest_end + 1_000_000 + i * TEST_TSC_FREQ; // 1 per second
            let _ = writeln!(
                lines,
                r#"{{"kind":"workload_metric","schema_version":1,"rdtsc_at_emit":0,"target":"lc_a","query_id":{}, "rtt_ns":500,"submit_tsc":{t},"exec_start_tsc":0,"exec_end_tsc":0,"reply_tsc":0}}"#,
                i + 200,
            );
        }
        let _ = writeln!(
            lines,
            r#"{{"kind":"harvest_event","schema_version":1,"rdtsc_at_emit":1,"harvest_id":1,"harvest_start_tsc":{hs},"harvest_end_tsc":{he},"recovery_point_tsc":18446744073709551615,"donor_vm_id":0,"recipient_vm_id":2,"donor_throughput_pre":0,"donor_throughput_post":0,"stall_count":0,"donor_throughput_during":[0,0,0,0,0,0,0,0],"cores_transferred":1}}"#,
            hs = harvest_start,
            he = harvest_end,
        );
        write_telemetry(&d, &lines);

        let events = derive_enriched_events(&d).expect("derive");
        assert_eq!(events.len(), 1);
        let ev = &events[0];
        assert_eq!(
            ev.recovery_point_tsc, HARVEST_RECOVERY_PENDING,
            "expected PENDING preserved, got {}",
            ev.recovery_point_tsc,
        );
        assert_eq!(
            ev.recovery_not_detected_within_s,
            Some(DEFAULT_RECOVERY_GRACE_S)
        );

        // And the serialized line contains the note field.
        let path = write_enriched_events(&d, &events).expect("write");
        let contents = fs::read_to_string(&path).expect("read");
        assert!(
            contents.contains("\"recovery_not_detected_within_s\":3"),
            "expected note field, got: {contents}",
        );

        let _ = fs::remove_dir_all(&d);
    }
}
