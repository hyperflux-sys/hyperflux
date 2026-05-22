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
//!   for window overlap (`submit_tsc` for A/C, `exec_end_tsc` for B).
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
//! A `recovery_start_tsc` field is appended when allocation snapshots show
//! that the donor reached its recovery-target core count again. That timestamp,
//! not `harvest_end_tsc`, is where donor recovery is measured from. Events
//! whose donor cores have not returned by the end of the snapshot are
//! annotated with `recovery_deferred_reason` instead of counting as
//! non-recovery.
//! A `recovery_not_detected_within_s` note field is appended only when recovery
//! was not detected after an observed core-return point.

use std::collections::HashMap;
use std::fmt::Write as _;
use std::fs::{self, File};
use std::io::{self, BufRead, BufReader, BufWriter, Write as _};
use std::path::{Path, PathBuf};

use serde_json::Value;

use crate::evaluator::HARVEST_RECOVERY_PENDING;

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
pub const RECOVERY_THROUGHPUT_FRACTION: f64 = crate::evaluator::recovery::RECOVERY_THROUGHPUT_FRACTION;

/// Grace-period for recovery detection after the recovery start (3 s).
pub const DEFAULT_RECOVERY_GRACE_S: f64 = 3.0;

/// Maximum number of donor_throughput_during buckets (matches the schema
/// `HARVEST_THROUGHPUT_SAMPLE_COUNT = 8`).
pub const MAX_DURING_BUCKETS: usize = 8;

/// Minimum expected interval-equivalent work in an interval-backed throughput bucket.
///
/// Microsecond-scale harvests are shorter than low-QPS BE query intervals, so
/// a fixed 1 ms bucket can round to zero even when the donor keeps making
/// steady progress. Use a small adaptive window for interval metrics so the throughput check
/// reflects throughput retention instead of sparse sampling phase.
const MIN_INTERVAL_EXPECTED_SAMPLES: f64 = 4.0;

/// Minimum point-sample bucket-width in cycles = ~125 µs at `tsc_freq`
/// (`tsc_freq / 8000`). Interval-backed driver metrics use a wider 1 ms
/// minimum in `derive_one`, matching the recovery resolution and avoiding
/// sparse completion-sample artifacts.
fn min_bucket_width_cycles(tsc_freq_hz: u64) -> u64 {
    (tsc_freq_hz / 8000).max(1)
}

fn interval_bucket_width_cycles(tsc_freq_hz: u64, donor_throughput_pre: u32) -> u64 {
    let one_ms = (tsc_freq_hz / 1_000).max(1);
    if donor_throughput_pre == 0 {
        return one_ms;
    }

    let adaptive_seconds = MIN_INTERVAL_EXPECTED_SAMPLES / donor_throughput_pre as f64;
    let adaptive_cycles = (adaptive_seconds * tsc_freq_hz as f64).ceil();
    if !adaptive_cycles.is_finite() || adaptive_cycles <= 0.0 {
        one_ms
    } else {
        one_ms.max(adaptive_cycles.min(u64::MAX as f64) as u64)
    }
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

#[derive(Debug, Clone)]
struct AllocationSnapshotRecord {
    vm_id: u32,
    rdtsc_at_emit: u64,
    active_core_count: u32,
    guaranteed_cores: u32,
}

#[derive(Debug, Clone, Copy)]
struct WorkInterval {
    start_tsc: u64,
    end_tsc: u64,
}

#[derive(Debug, Clone, Copy)]
struct TscWindow {
    start_tsc: u64,
    end_tsc: u64,
}

impl TscWindow {
    fn contains(self, tsc: u64) -> bool {
        tsc >= self.start_tsc && tsc < self.end_tsc
    }
}

fn in_measured_windows(tsc: u64, windows: &[TscWindow]) -> bool {
    windows.iter().any(|window| window.contains(tsc))
}

impl WorkloadMetricRecord {
    /// Return the per-record timestamp for window-overlap checks:
    /// - `submit_tsc` for Pattern A/C targets (`lc_a*`, `lc_c*`).
    /// - `exec_end_tsc` for Pattern B targets (`lc_b*`).
    /// - `rdtsc_at_emit` otherwise when present (TPC-H continuous supplies an
    ///   estimated host-domain completion TSC there), falling back to
    ///   `reply_tsc` for legacy streams.
    fn window_ts(&self) -> u64 {
        if self.target.starts_with("lc_a") || self.target.starts_with("lc_c") {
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
    /// Maps daemon `vm_id` → configured vCPU maximum. Used as the default
    /// full-restoration target for post-release recovery.
    vm_total_cores: HashMap<u32, u32>,
    /// Daemon VM IDs for latency-critical recipients.
    lc_vm_ids: Vec<u32>,
    /// Snapshot start TSC from manifest.json.
    experiment_start_tsc: Option<u64>,
    /// Seconds from experiment start until LC step-function pressure releases.
    lc_pressure_release_after_s: Option<f64>,
    /// Explicit measured windows from manifest.phase_windows.
    measurement_windows: Vec<TscWindow>,
    /// End of the last measured `lc_pressure=true` phase.
    explicit_lc_pressure_release_tsc: Option<u64>,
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
    /// Recovery origin after donor cores return. Absent on legacy snapshots
    /// and on events deferred because the active loan has not ended.
    recovery_start_tsc: Option<u64>,
    /// Reason this harvest is excluded from recovery scoring.
    recovery_deferred_reason: Option<String>,
    /// Diagnostic: donor active-core count around the post-transfer snapshot.
    donor_active_cores_at_harvest: Option<u32>,
    /// Diagnostic: active-core target that defines full donor restoration.
    donor_recovery_target_cores: Option<u32>,
    /// Allocation-scaled donor throughput retained fraction, derived from allocation
    /// snapshots when available.
    donor_retained_fraction: Option<f64>,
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
/// over the snapshot manifest. Colocation gate drivers use this to keep offline
/// derivation and evaluation in the same TSC conversion domain when snapshots
/// do not carry an invariant TSC frequency.
pub fn derive_enriched_events_with_tsc(
    snapshot_dir: &Path,
    tsc_freq_override: Option<u64>,
) -> io::Result<Vec<EnrichedHarvestEvent>> {
    let ctx = load_context(snapshot_dir);
    let telemetry_path = resolve_telemetry_path(snapshot_dir);

    let (mut raw_harvests, mut workload_metrics, mut allocation_snapshots) = match telemetry_path {
        Some(p) => load_telemetry_streams(&p)?,
        None => {
            eprintln!(
                "[snapshot-derive] WARN: no telemetry.jsonl found under {}",
                snapshot_dir.display()
            );
            (Vec::new(), Vec::new(), Vec::new())
        }
    };

    if !ctx.measurement_windows.is_empty() {
        let before_harvests = raw_harvests.len();
        let before_metrics = workload_metrics.len();
        let before_allocations = allocation_snapshots.len();
        raw_harvests.retain(|h| in_measured_windows(h.harvest_start_tsc, &ctx.measurement_windows));
        workload_metrics.retain(|m| in_measured_windows(m.window_ts(), &ctx.measurement_windows));
        allocation_snapshots
            .retain(|s| in_measured_windows(s.rdtsc_at_emit, &ctx.measurement_windows));
        eprintln!(
            "[snapshot-derive] measured-window filter: harvests {}→{}, workload_metrics {}→{}, allocation_snapshots {}→{}",
            before_harvests,
            raw_harvests.len(),
            before_metrics,
            workload_metrics.len(),
            before_allocations,
            allocation_snapshots.len()
        );
    }

    // If every harvest is stranded (or there are none), we can skip the freq
    // requirement and just pass everything through.
    let has_real = raw_harvests.iter().any(|h| h.donor_vm_id != u32::MAX);
    let tsc_freq = tsc_freq_override.or(ctx.tsc_freq_hz);

    if has_real && tsc_freq.is_none() {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            format!(
                "snapshot {} contains real harvest events but TSC frequency \
                 is not available (manifest host_topology.tsc_frequency_hz_if_known \
                 is missing and --tsc-freq-hz was not provided)",
                snapshot_dir.display()
            ),
        ));
    }

    // Index workload metrics by vm_id (owning VM) via target-prefix match.
    let metrics_by_vm = index_metrics_by_vm(&workload_metrics, &ctx.vm_target_prefixes);
    let allocations_by_vm = index_allocations_by_vm(&allocation_snapshots);
    let legacy_lc_pressure_release_tsc = match (
        ctx.experiment_start_tsc,
        ctx.lc_pressure_release_after_s,
        tsc_freq,
    ) {
        (Some(start), Some(after_s), Some(freq)) => {
            Some(start.saturating_add((after_s * freq as f64) as u64))
        }
        _ => None,
    };
    let lc_pressure_release_tsc = ctx
        .explicit_lc_pressure_release_tsc
        .or(legacy_lc_pressure_release_tsc);
    let observed_lc_release_tsc = lc_pressure_release_tsc.and_then(|floor| {
        observed_lc_pressure_release_tsc(&allocations_by_vm, &ctx.lc_vm_ids, floor)
    });
    let saw_lc_after_nominal_release = lc_pressure_release_tsc
        .map(|floor| saw_lc_allocation_at_or_after(&allocations_by_vm, &ctx.lc_vm_ids, floor))
        .unwrap_or(false);
    let global_defer_reason =
        if saw_lc_after_nominal_release && observed_lc_release_tsc.is_none() {
            Some("lc_pressure_not_released")
        } else {
            None
        };
    let recovery_floor_tsc = observed_lc_release_tsc.or(lc_pressure_release_tsc);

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
                recovery_start_tsc: None,
                recovery_deferred_reason: None,
                donor_active_cores_at_harvest: None,
                donor_recovery_target_cores: None,
                donor_retained_fraction: None,
                recovery_not_detected_within_s: None,
                stranded: true,
            });
            continue;
        }

        let empty: Vec<usize> = Vec::new();
        let donor_idx = metrics_by_vm.get(&h.donor_vm_id).unwrap_or(&empty);
        let freq = tsc_freq.expect("has_real implies tsc_freq Some (checked above)");
        let donor_allocations = allocations_by_vm.get(&h.donor_vm_id).map(Vec::as_slice);
        let target_cores = ctx.vm_total_cores.get(&h.donor_vm_id).copied();
        enriched.push(derive_one(
            &h,
            donor_idx,
            &workload_metrics,
            donor_allocations,
            target_cores,
            recovery_floor_tsc,
            global_defer_reason,
            freq,
        ));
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
    donor_allocations: Option<&[AllocationSnapshotRecord]>,
    target_cores: Option<u32>,
    recovery_floor_tsc: Option<u64>,
    global_defer_reason: Option<&str>,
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

    let min_bw = if use_intervals {
        interval_bucket_width_cycles(tsc_freq_hz, donor_throughput_pre)
    } else {
        min_bucket_width_cycles(tsc_freq_hz)
    };
    let during_end = h.harvest_end_tsc.max(during_start.saturating_add(min_bw));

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

    let mut recovery_anchor = derive_recovery_anchor(
        h,
        donor_allocations,
        target_cores,
        recovery_floor_tsc,
        donor_throughput_pre,
    );
    if let Some(reason) = global_defer_reason {
        recovery_anchor.recovery_start_tsc = None;
        recovery_anchor.deferred_reason = Some(reason.into());
    }
    let recovery_start_tsc = recovery_anchor.recovery_start_tsc;

    // Recovery detection starts at donor core return when allocation snapshots
    // can identify it. Legacy snapshots without allocation records fall back to
    // harvest_end_tsc.
    let (recovery_point_tsc, recovery_not_detected_within_s) =
        if recovery_anchor.deferred_reason.is_some() {
            (HARVEST_RECOVERY_PENDING, None)
        } else if use_intervals {
            detect_recovery_intervals(
                &donor_intervals,
                &donor_ts,
                recovery_start_tsc.unwrap_or(h.harvest_end_tsc),
                donor_throughput_pre,
                tsc_freq_hz,
            )
        } else {
            detect_recovery(
                &donor_ts,
                recovery_start_tsc.unwrap_or(h.harvest_end_tsc),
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
        recovery_start_tsc,
        recovery_deferred_reason: recovery_anchor.deferred_reason,
        donor_active_cores_at_harvest: recovery_anchor.active_cores_at_harvest,
        donor_recovery_target_cores: recovery_anchor.target_cores,
        donor_retained_fraction: recovery_anchor.retained_fraction,
        recovery_not_detected_within_s,
        stranded: false,
    }
}

#[derive(Debug, Default)]
struct RecoveryAnchor {
    recovery_start_tsc: Option<u64>,
    deferred_reason: Option<String>,
    active_cores_at_harvest: Option<u32>,
    target_cores: Option<u32>,
    retained_fraction: Option<f64>,
}

fn derive_recovery_anchor(
    h: &RawHarvestEvent,
    donor_allocations: Option<&[AllocationSnapshotRecord]>,
    target_cores: Option<u32>,
    recovery_floor_tsc: Option<u64>,
    donor_throughput_pre: u32,
) -> RecoveryAnchor {
    let Some(allocations) = donor_allocations else {
        return RecoveryAnchor {
            recovery_start_tsc: Some(h.harvest_end_tsc),
            ..Default::default()
        };
    };
    if allocations.is_empty() {
        return RecoveryAnchor {
            recovery_start_tsc: Some(h.harvest_end_tsc),
            ..Default::default()
        };
    }

    let active_cores_at_harvest =
        first_allocation_at_or_after(allocations, h.harvest_end_tsc).map(|s| s.active_core_count);
    let target = target_cores.filter(|n| *n > 0).or_else(|| {
        latest_allocation_at_or_before(allocations, h.harvest_start_tsc)
            .map(|s| s.active_core_count)
            .filter(|n| *n > 0)
    });
    let retained_fraction = match (active_cores_at_harvest, target) {
        (Some(active), Some(target)) if target > 0 && active < target => {
            Some((active.min(target) as f64 / target as f64).clamp(0.0, 1.0))
        }
        _ => None,
    };

    let Some(target) = target else {
        return RecoveryAnchor {
            recovery_start_tsc: Some(h.harvest_end_tsc),
            active_cores_at_harvest,
            retained_fraction,
            ..Default::default()
        };
    };

    if donor_throughput_pre == 0 {
        return RecoveryAnchor {
            recovery_start_tsc: None,
            deferred_reason: Some("no_donor_workload_baseline".into()),
            active_cores_at_harvest,
            target_cores: Some(target),
            retained_fraction,
        };
    }

    let release_search_start = h
        .harvest_end_tsc
        .max(recovery_floor_tsc.unwrap_or(h.harvest_end_tsc));

    let release = first_allocation_at_or_after(allocations, release_search_start)
        .filter(|s| s.active_core_count >= target)
        .or_else(|| {
            allocations
                .iter()
                .find(|s| s.rdtsc_at_emit > release_search_start && s.active_core_count >= target)
        });

    match release {
        Some(snapshot) => RecoveryAnchor {
            recovery_start_tsc: Some(snapshot.rdtsc_at_emit),
            active_cores_at_harvest,
            target_cores: Some(target),
            retained_fraction,
            ..Default::default()
        },
        None => RecoveryAnchor {
            recovery_start_tsc: None,
            deferred_reason: Some("active_loan_core_return_not_observed".into()),
            active_cores_at_harvest,
            target_cores: Some(target),
            retained_fraction,
        },
    }
}

fn latest_allocation_at_or_before(
    allocations: &[AllocationSnapshotRecord],
    tsc: u64,
) -> Option<&AllocationSnapshotRecord> {
    allocations
        .partition_point(|s| s.rdtsc_at_emit <= tsc)
        .checked_sub(1)
        .and_then(|idx| allocations.get(idx))
}

fn saw_lc_allocation_at_or_after(
    allocations_by_vm: &HashMap<u32, Vec<AllocationSnapshotRecord>>,
    lc_vm_ids: &[u32],
    floor_tsc: u64,
) -> bool {
    lc_vm_ids.iter().any(|vm_id| {
        allocations_by_vm
            .get(vm_id)
            .is_some_and(|snapshots| snapshots.iter().any(|s| s.rdtsc_at_emit >= floor_tsc))
    })
}

fn observed_lc_pressure_release_tsc(
    allocations_by_vm: &HashMap<u32, Vec<AllocationSnapshotRecord>>,
    lc_vm_ids: &[u32],
    floor_tsc: u64,
) -> Option<u64> {
    lc_vm_ids
        .iter()
        .filter_map(|vm_id| allocations_by_vm.get(vm_id))
        .flat_map(|snapshots| snapshots.iter())
        .filter(|s| s.rdtsc_at_emit >= floor_tsc)
        .filter(|s| s.active_core_count <= s.guaranteed_cores)
        .map(|s| s.rdtsc_at_emit)
        .min()
}

fn first_allocation_at_or_after(
    allocations: &[AllocationSnapshotRecord],
    tsc: u64,
) -> Option<&AllocationSnapshotRecord> {
    allocations.get(allocations.partition_point(|s| s.rdtsc_at_emit < tsc))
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

/// Detect recovery after the post-release/core-return recovery start.
///
/// Returns `(recovery_point_tsc, recovery_not_detected_within_s)`:
/// - if `donor_throughput_pre == 0`, recovery is trivially satisfied at
///   `recovery_start_tsc + 1ms` (documented edge case).
/// - else, scan post-`recovery_start_tsc` donor timestamps in chronological order;
///   at each candidate `t`, compute throughput over the preceding
///   `ROLLING_RECOVERY_WINDOW_S` window; first
///   `t` where throughput ≥ 0.95 × pre → `recovery_point_tsc = t`.
/// - if no such `t` within `DEFAULT_RECOVERY_GRACE_S` past `recovery_start_tsc`,
///   returns `(HARVEST_RECOVERY_PENDING, Some(DEFAULT_RECOVERY_GRACE_S))`.
fn detect_recovery(
    donor_ts: &[u64],
    recovery_start_tsc: u64,
    donor_throughput_pre: u32,
    tsc_freq_hz: u64,
) -> (u64, Option<f64>) {
    if donor_throughput_pre == 0 {
        // Trivially satisfied at recovery_start_tsc + 1ms.
        let offset = (tsc_freq_hz / 1_000).max(1);
        return (recovery_start_tsc.saturating_add(offset), None);
    }

    let grace_cycles = (tsc_freq_hz as f64 * DEFAULT_RECOVERY_GRACE_S) as u64;
    let grace_end_tsc = recovery_start_tsc.saturating_add(grace_cycles);
    let window_cycles = (tsc_freq_hz as f64 * ROLLING_RECOVERY_WINDOW_S) as u64;
    let target = donor_throughput_pre as f64 * RECOVERY_THROUGHPUT_FRACTION;

    // Iterate post-recovery_start_tsc timestamps in ascending order.
    let start_idx = donor_ts.partition_point(|t| *t <= recovery_start_tsc);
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
    recovery_start_tsc: u64,
    donor_throughput_pre: u32,
    tsc_freq_hz: u64,
) -> (u64, Option<f64>) {
    if donor_throughput_pre == 0 {
        let offset = (tsc_freq_hz / 1_000).max(1);
        return (recovery_start_tsc.saturating_add(offset), None);
    }

    let window_cycles = ((tsc_freq_hz as f64) * INTERVAL_RECOVERY_WINDOW_S) as u64;
    let window_cycles = window_cycles.max(1);
    let candidate_tsc = recovery_start_tsc.saturating_add(window_cycles);
    let throughput = throughput_round_f64(
        interval_equivalent_count(intervals, recovery_start_tsc, candidate_tsc),
        INTERVAL_RECOVERY_WINDOW_S,
    );
    let target = donor_throughput_pre as f64 * RECOVERY_THROUGHPUT_FRACTION;
    if throughput as f64 >= target {
        return (candidate_tsc, None);
    }

    // Fall back to point-completion recovery so sparse or non-overlapping
    // interval streams still get the older grace-window behavior.
    detect_recovery(
        donor_ts,
        recovery_start_tsc,
        donor_throughput_pre,
        tsc_freq_hz,
    )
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
    ctx.experiment_start_tsc = manifest.get("start_tsc").and_then(|v| v.as_u64());

    if let Some(phases) = manifest.get("phase_windows").and_then(|v| v.as_array()) {
        for phase in phases {
            let measured = phase
                .get("measured")
                .and_then(|v| v.as_bool())
                .unwrap_or(false);
            let start_tsc = phase.get("start_tsc").and_then(|v| v.as_u64());
            let end_tsc = phase.get("end_tsc").and_then(|v| v.as_u64());
            if let (true, Some(start), Some(end)) = (measured, start_tsc, end_tsc) {
                if end > start {
                    ctx.measurement_windows.push(TscWindow {
                        start_tsc: start,
                        end_tsc: end,
                    });
                }
            }
            let lc_pressure = phase
                .get("lc_pressure")
                .and_then(|v| v.as_bool())
                .unwrap_or(false);
            if measured && lc_pressure {
                if let Some(end) = end_tsc {
                    ctx.explicit_lc_pressure_release_tsc = Some(
                        ctx.explicit_lc_pressure_release_tsc
                            .map_or(end, |prev| prev.max(end)),
                    );
                }
            }
        }
    }

    // Build vm_id -> workload_kind via vm_ids[] (authoritative).
    let vm_ids_arr = manifest
        .get("vm_ids")
        .and_then(|v| v.as_array())
        .cloned()
        .unwrap_or_default();

    let mut scenario_cores: HashMap<String, u32> = HashMap::new();
    let vms_arr = manifest
        .pointer("/experiment_config/vms")
        .and_then(|v| v.as_array())
        .cloned()
        .unwrap_or_default();
    for vm in &vms_arr {
        if let (Some(id), Some(vcpus)) = (
            vm.get("id").and_then(|v| v.as_str()),
            vm.get("vcpus_max").and_then(|v| v.as_u64()),
        ) {
            scenario_cores.insert(id.to_string(), vcpus.min(u32::MAX as u64) as u32);
        }
    }

    for entry in &vm_ids_arr {
        let daemon_id = entry.get("daemon_vm_id").and_then(|v| v.as_u64());
        let workload_kind = entry.get("workload_kind").and_then(|v| v.as_str());
        if let (Some(id), Some(kind)) = (daemon_id, workload_kind) {
            let prefixes = workload_kind_target_prefixes(kind);
            if !prefixes.is_empty() {
                ctx.vm_target_prefixes.insert(id as u32, prefixes);
            }
            if kind == "lc_microservice" {
                ctx.lc_vm_ids.push(id as u32);
            }
        }
        if let (Some(id), Some(scenario_id)) =
            (daemon_id, entry.get("scenario_id").and_then(|v| v.as_str()))
        {
            if let Some(&cores) = scenario_cores.get(scenario_id) {
                ctx.vm_total_cores.insert(id as u32, cores);
            }
        }
    }

    for vm in &vms_arr {
        let workload = vm.get("workload").and_then(|v| v.as_str());
        if workload != Some("lc_microservice") {
            continue;
        }
        let Some(load) = vm.get("load") else {
            continue;
        };
        let shape = load.get("shape").and_then(|v| v.as_str());
        if shape != Some("step_function") {
            continue;
        }
        let pre = load
            .get("t_low_pre_s")
            .and_then(|v| v.as_f64())
            .unwrap_or(0.0);
        let burst = load
            .get("t_burst_s")
            .and_then(|v| v.as_f64())
            .unwrap_or(0.0);
        ctx.lc_pressure_release_after_s = Some(pre + burst);
        break;
    }

    ctx
}

/// Map a workload_kind to the `workload_metric.target` prefixes that VMs of
/// that kind emit. See `eval/scenarios/src/workloads/*.rs` adapters:
/// - `lc_microservice` emits `lc_a` / `lc_b` / `lc_c` (Pattern A / B / C).
/// - `memcached_lc` emits `memcached_lc`.
/// - `webserver_lc` uses wrk2 aggregate histograms and emits no per-request workload metrics.
/// - `tpch_continuous` emits `q1`, `q6`, …
/// - `x264_be` emits `x264_be`.
/// - `adversarial_donor` emits no workload metrics.
fn workload_kind_target_prefixes(kind: &str) -> Vec<String> {
    match kind {
        "lc_microservice" => vec!["lc_".into()],
        "memcached_lc" => vec!["memcached_lc".into()],
        "webserver_lc" => Vec::new(),
        "tpch_continuous" => vec!["q".into()],
        "x264_be" => vec!["x264_be".into()],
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

/// Stream-parse `telemetry.jsonl` into
/// `(harvest_events, workload_metrics, allocation_snapshots)`.
fn load_telemetry_streams(
    path: &Path,
) -> io::Result<(
    Vec<RawHarvestEvent>,
    Vec<WorkloadMetricRecord>,
    Vec<AllocationSnapshotRecord>,
)> {
    let file = File::open(path)?;
    let reader = BufReader::new(file);

    let mut harvests: Vec<RawHarvestEvent> = Vec::new();
    let mut metrics: Vec<WorkloadMetricRecord> = Vec::new();
    let mut allocations: Vec<AllocationSnapshotRecord> = Vec::new();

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
            Some("allocation_snapshot") => {
                if let Some(s) = parse_allocation_snapshot(&v) {
                    allocations.push(s);
                }
            }
            _ => {}
        }
    }

    Ok((harvests, metrics, allocations))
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

fn parse_allocation_snapshot(v: &Value) -> Option<AllocationSnapshotRecord> {
    Some(AllocationSnapshotRecord {
        vm_id: v.get("vm_id")?.as_u64()? as u32,
        rdtsc_at_emit: v.get("rdtsc_at_emit")?.as_u64()?,
        active_core_count: v.get("active_core_count")?.as_u64()? as u32,
        guaranteed_cores: v
            .get("guaranteed_cores")
            .and_then(|v| v.as_u64())
            .unwrap_or(0) as u32,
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

fn index_allocations_by_vm(
    snapshots: &[AllocationSnapshotRecord],
) -> HashMap<u32, Vec<AllocationSnapshotRecord>> {
    let mut out: HashMap<u32, Vec<AllocationSnapshotRecord>> = HashMap::new();
    for snapshot in snapshots {
        out.entry(snapshot.vm_id)
            .or_default()
            .push(snapshot.clone());
    }
    for records in out.values_mut() {
        records.sort_unstable_by_key(|s| s.rdtsc_at_emit);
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
    if let Some(start) = ev.recovery_start_tsc {
        let _ = write!(out, ",\"recovery_start_tsc\":{start}");
    }
    if let Some(reason) = &ev.recovery_deferred_reason {
        let _ = write!(out, ",\"recovery_deferred_reason\":\"{reason}\"");
    }
    if let Some(active) = ev.donor_active_cores_at_harvest {
        let _ = write!(out, ",\"donor_active_cores_at_harvest\":{active}");
    }
    if let Some(target) = ev.donor_recovery_target_cores {
        let _ = write!(out, ",\"donor_recovery_target_cores\":{target}");
    }
    if let Some(fraction) = ev.donor_retained_fraction {
        let _ = write!(out, ",\"donor_retained_fraction\":{fraction:.6}");
    }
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
            "experiment_config": { "vms": [
                { "id": "lc", "vcpus_max": 10 },
                { "id": "be", "vcpus_max": 4 },
                { "id": "adv", "vcpus_max": 2 }
            ] }
        });
        fs::create_dir_all(dir).unwrap();
        fs::write(
            dir.join("manifest.json"),
            serde_json::to_string_pretty(&manifest).unwrap(),
        )
        .unwrap();
    }

    fn write_manifest_with_phase_windows(dir: &Path, tsc_freq: Option<u64>) {
        let manifest = serde_json::json!({
            "schema_version": 1,
            "host_topology": { "tsc_frequency_hz_if_known": tsc_freq },
            "start_tsc": 0,
            "phase_windows": [
                {
                    "name": "warmup",
                    "measured": false,
                    "lc_pressure": false,
                    "lc_rate_qps": 10.0,
                    "start_offset_ns": 0,
                    "end_offset_ns": 100,
                    "start_tsc": 0,
                    "end_tsc": 100
                },
                {
                    "name": "burst",
                    "measured": true,
                    "lc_pressure": true,
                    "lc_rate_qps": 100.0,
                    "start_offset_ns": 100,
                    "end_offset_ns": 200,
                    "start_tsc": 100,
                    "end_tsc": 200
                }
            ],
            "vm_ids": [
                { "scenario_id": "lc",  "daemon_vm_id": 0, "workload_kind": "lc_microservice" },
                { "scenario_id": "be",  "daemon_vm_id": 1, "workload_kind": "tpch_continuous" }
            ],
            "experiment_config": { "vms": [
                { "id": "lc", "vcpus_max": 10 },
                { "id": "be", "vcpus_max": 4 }
            ] }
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

    #[test]
    fn explicit_phase_windows_filter_warmup_harvests() {
        let d = fresh_dir("phase-filter");
        write_manifest_with_phase_windows(&d, Some(TEST_TSC_FREQ));
        let jsonl = concat!(
            "{\"kind\":\"harvest_event\",\"schema_version\":1,\"rdtsc_at_emit\":50,\"harvest_id\":1,\"harvest_start_tsc\":50,\"harvest_end_tsc\":51,\"recovery_point_tsc\":18446744073709551615,\"donor_vm_id\":0,\"recipient_vm_id\":2,\"donor_throughput_pre\":0,\"donor_throughput_post\":0,\"stall_count\":0,\"donor_throughput_during\":[0,0,0,0,0,0,0,0],\"cores_transferred\":1}\n",
            "{\"kind\":\"harvest_event\",\"schema_version\":1,\"rdtsc_at_emit\":150,\"harvest_id\":2,\"harvest_start_tsc\":150,\"harvest_end_tsc\":151,\"recovery_point_tsc\":18446744073709551615,\"donor_vm_id\":0,\"recipient_vm_id\":2,\"donor_throughput_pre\":0,\"donor_throughput_post\":0,\"stall_count\":0,\"donor_throughput_during\":[0,0,0,0,0,0,0,0],\"cores_transferred\":1}\n",
        );
        write_telemetry(&d, jsonl);

        let events = derive_enriched_events(&d).expect("derive");
        assert_eq!(events.len(), 1);
        assert_eq!(events[0].harvest_id, 2);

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

    #[test]
    fn tpch_interval_metrics_use_adaptive_window_for_low_qps() {
        let d = fresh_dir("tpch-interval-low-qps");
        write_manifest(&d, Some(TEST_TSC_FREQ));

        let harvest_start: u64 = 10_000_000_000;
        let harvest_end: u64 = harvest_start + 10_000;
        let period = TEST_TSC_FREQ / 400; // 2.5 ms, 400 qps.
        let first_host_start = harvest_start - TEST_TSC_FREQ;
        let mut lines = String::new();

        for i in 0..800u64 {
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
            (ev.donor_throughput_pre as i64 - 400).abs() <= 1,
            "pre throughput {} !~= 400",
            ev.donor_throughput_pre,
        );
        assert!(
            ev.donor_throughput_during
                .iter()
                .all(|sample| *sample >= 350),
            "during samples too low for low-QPS interval workload: {:?}",
            ev.donor_throughput_during,
        );

        let _ = fs::remove_dir_all(&d);
    }

    #[test]
    fn allocation_snapshots_move_recovery_start_to_core_return() {
        let d = fresh_dir("post-return-recovery");
        write_manifest(&d, Some(TEST_TSC_FREQ));

        let harvest_start: u64 = 10_000_000_000;
        let harvest_end: u64 = harvest_start + 10_000;
        let release_tsc = harvest_end + TEST_TSC_FREQ / 10; // 100 ms later.
        let period = TEST_TSC_FREQ / 1_000; // 1 ms, 1000 qps.
        let first_host_start = harvest_start - TEST_TSC_FREQ;
        let mut lines = String::new();

        // Donor BE is full before harvest, then retained at one core until
        // the release snapshot restores it to its vcpus_max target (4).
        let _ = writeln!(
            lines,
            r#"{{"kind":"allocation_snapshot","schema_version":1,"rdtsc_at_emit":{},"vm_id":1,"priority":"best_effort","status":"running","startup_pending":false,"guaranteed_cores":1,"num_vcpus":4,"active_core_count":4,"active_core_ids":[4,5,6,7],"dormant_vcpu_count":0,"yielded_vcpu_count":0,"parked_vcpu_count":0,"parking_vcpu_count":0,"total_runqueue_depth":4,"avg_queue_delay_ns":0,"max_queue_delay_ns":0,"max_inactive_queue_delay_ns":0}}"#,
            harvest_start - period
        );
        let _ = writeln!(
            lines,
            r#"{{"kind":"allocation_snapshot","schema_version":1,"rdtsc_at_emit":{},"vm_id":1,"priority":"best_effort","status":"running","startup_pending":false,"guaranteed_cores":1,"num_vcpus":4,"active_core_count":1,"active_core_ids":[4],"dormant_vcpu_count":0,"yielded_vcpu_count":0,"parked_vcpu_count":3,"parking_vcpu_count":0,"total_runqueue_depth":4,"avg_queue_delay_ns":0,"max_queue_delay_ns":0,"max_inactive_queue_delay_ns":0}}"#,
            harvest_end + 1
        );
        let _ = writeln!(
            lines,
            r#"{{"kind":"allocation_snapshot","schema_version":1,"rdtsc_at_emit":{release_tsc},"vm_id":1,"priority":"best_effort","status":"running","startup_pending":false,"guaranteed_cores":1,"num_vcpus":4,"active_core_count":4,"active_core_ids":[4,5,6,7],"dormant_vcpu_count":0,"yielded_vcpu_count":0,"parked_vcpu_count":0,"parking_vcpu_count":0,"total_runqueue_depth":4,"avg_queue_delay_ns":0,"max_queue_delay_ns":0,"max_inactive_queue_delay_ns":0}}"#,
        );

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
            r#"{{"kind":"harvest_event","schema_version":2,"rdtsc_at_emit":1,"harvest_id":1,"harvest_start_tsc":{hs},"harvest_end_tsc":{he},"recovery_point_tsc":18446744073709551615,"donor_vm_id":1,"recipient_vm_id":0,"donor_throughput_pre":0,"donor_throughput_post":0,"stall_count":0,"donor_throughput_during":[0,0,0,0,0,0,0,0],"cores_transferred":1,"mechanism":"preemption"}}"#,
            hs = harvest_start,
            he = harvest_end,
        );
        write_telemetry(&d, &lines);

        let events = derive_enriched_events(&d).expect("derive");
        assert_eq!(events.len(), 1);
        let ev = &events[0];
        assert_eq!(ev.recovery_start_tsc, Some(release_tsc));
        assert_eq!(ev.donor_recovery_target_cores, Some(4));
        assert_eq!(ev.donor_active_cores_at_harvest, Some(1));
        assert!(
            (ev.donor_retained_fraction.unwrap() - 0.25).abs() < 0.001,
            "retained fraction {:?}",
            ev.donor_retained_fraction,
        );
        assert!(
            ev.recovery_point_tsc <= release_tsc + period,
            "expected recovery within 1 ms after core return, got delta {}",
            ev.recovery_point_tsc.saturating_sub(release_tsc),
        );

        let path = write_enriched_events(&d, &events).expect("write");
        let contents = fs::read_to_string(&path).expect("read");
        assert!(contents.contains("\"recovery_start_tsc\":"));
        assert!(contents.contains("\"donor_retained_fraction\":0.250000"));

        let _ = fs::remove_dir_all(&d);
    }

    #[test]
    fn lc_pressure_release_floor_ignores_early_transient_core_return() {
        let d = fresh_dir("pressure-floor");
        let manifest = serde_json::json!({
            "schema_version": 1,
            "start_tsc": 0u64,
            "host_topology": { "tsc_frequency_hz_if_known": TEST_TSC_FREQ },
            "vm_ids": [
                { "scenario_id": "lc", "daemon_vm_id": 0, "workload_kind": "lc_microservice" },
                { "scenario_id": "be", "daemon_vm_id": 1, "workload_kind": "tpch_continuous" }
            ],
            "experiment_config": { "vms": [
                {
                    "id": "lc",
                    "vcpus_max": 10,
                    "workload": "lc_microservice",
                    "load": {
                        "shape": "step_function",
                        "t_low_pre_s": 1.0,
                        "t_burst_s": 1.0
                    }
                },
                { "id": "be", "vcpus_max": 4, "workload": "tpch_continuous" }
            ] }
        });
        fs::create_dir_all(&d).unwrap();
        fs::write(
            d.join("manifest.json"),
            serde_json::to_string_pretty(&manifest).unwrap(),
        )
        .unwrap();

        let harvest_start = TEST_TSC_FREQ + TEST_TSC_FREQ / 2; // 1.5s.
        let harvest_end = harvest_start + 10_000;
        let early_return = harvest_start + TEST_TSC_FREQ / 10; // 1.6s, still burst.
        let post_pressure_return = 2 * TEST_TSC_FREQ + TEST_TSC_FREQ / 10; // 2.1s.
        let period = TEST_TSC_FREQ / 1_000;
        let first_host_start = TEST_TSC_FREQ / 2;
        let mut lines = String::new();

        let _ = writeln!(
            lines,
            r#"{{"kind":"allocation_snapshot","schema_version":1,"rdtsc_at_emit":{},"vm_id":1,"priority":"best_effort","status":"running","startup_pending":false,"guaranteed_cores":1,"num_vcpus":4,"active_core_count":1,"active_core_ids":[4],"dormant_vcpu_count":0,"yielded_vcpu_count":0,"parked_vcpu_count":3,"parking_vcpu_count":0,"total_runqueue_depth":4,"avg_queue_delay_ns":0,"max_queue_delay_ns":0,"max_inactive_queue_delay_ns":0}}"#,
            harvest_end + 1
        );
        for t in [early_return, post_pressure_return] {
            let _ = writeln!(
                lines,
                r#"{{"kind":"allocation_snapshot","schema_version":1,"rdtsc_at_emit":{t},"vm_id":1,"priority":"best_effort","status":"running","startup_pending":false,"guaranteed_cores":1,"num_vcpus":4,"active_core_count":4,"active_core_ids":[4,5,6,7],"dormant_vcpu_count":0,"yielded_vcpu_count":0,"parked_vcpu_count":0,"parking_vcpu_count":0,"total_runqueue_depth":4,"avg_queue_delay_ns":0,"max_queue_delay_ns":0,"max_inactive_queue_delay_ns":0}}"#,
            );
        }
        for i in 0..3_000u64 {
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
            r#"{{"kind":"harvest_event","schema_version":2,"rdtsc_at_emit":1,"harvest_id":1,"harvest_start_tsc":{hs},"harvest_end_tsc":{he},"recovery_point_tsc":18446744073709551615,"donor_vm_id":1,"recipient_vm_id":0,"donor_throughput_pre":0,"donor_throughput_post":0,"stall_count":0,"donor_throughput_during":[0,0,0,0,0,0,0,0],"cores_transferred":1,"mechanism":"preemption"}}"#,
            hs = harvest_start,
            he = harvest_end,
        );
        write_telemetry(&d, &lines);

        let events = derive_enriched_events(&d).expect("derive");
        assert_eq!(events.len(), 1);
        assert_eq!(
            events[0].recovery_start_tsc,
            Some(post_pressure_return),
            "recovery must ignore the pre-pressure-release return"
        );

        let _ = fs::remove_dir_all(&d);
    }

    #[test]
    fn recovery_defers_when_lc_pressure_never_observably_releases() {
        let d = fresh_dir("pressure-not-released");
        let manifest = serde_json::json!({
            "schema_version": 1,
            "start_tsc": 0u64,
            "host_topology": { "tsc_frequency_hz_if_known": TEST_TSC_FREQ },
            "vm_ids": [
                { "scenario_id": "lc", "daemon_vm_id": 0, "workload_kind": "lc_microservice" },
                { "scenario_id": "be", "daemon_vm_id": 1, "workload_kind": "tpch_continuous" }
            ],
            "experiment_config": { "vms": [
                {
                    "id": "lc",
                    "vcpus_max": 10,
                    "workload": "lc_microservice",
                    "load": {
                        "shape": "step_function",
                        "t_low_pre_s": 1.0,
                        "t_burst_s": 1.0
                    }
                },
                { "id": "be", "vcpus_max": 4, "workload": "tpch_continuous" }
            ] }
        });
        fs::create_dir_all(&d).unwrap();
        fs::write(
            d.join("manifest.json"),
            serde_json::to_string_pretty(&manifest).unwrap(),
        )
        .unwrap();

        let harvest_start = TEST_TSC_FREQ + TEST_TSC_FREQ / 2; // 1.5s.
        let harvest_end = harvest_start + 10_000;
        let nominal_release = 2 * TEST_TSC_FREQ;
        let period = TEST_TSC_FREQ / 1_000;
        let first_host_start = TEST_TSC_FREQ / 2;
        let mut lines = String::new();

        // LC is still above its guarantee after nominal pressure release, so
        // the deriver should not measure donor recovery as if the post-burst window were
        // actually uncongested.
        let _ = writeln!(
            lines,
            r#"{{"kind":"allocation_snapshot","schema_version":1,"rdtsc_at_emit":{},"vm_id":0,"priority":"latency_critical","status":"running","startup_pending":false,"guaranteed_cores":6,"num_vcpus":10,"active_core_count":9,"active_core_ids":[1,2,3,4,5,6,7,8,9],"dormant_vcpu_count":1,"yielded_vcpu_count":0,"parked_vcpu_count":0,"parking_vcpu_count":0,"total_runqueue_depth":5,"avg_queue_delay_ns":100000,"max_queue_delay_ns":150000,"max_inactive_queue_delay_ns":0}}"#,
            nominal_release + TEST_TSC_FREQ / 10
        );
        let _ = writeln!(
            lines,
            r#"{{"kind":"allocation_snapshot","schema_version":1,"rdtsc_at_emit":{},"vm_id":1,"priority":"best_effort","status":"running","startup_pending":false,"guaranteed_cores":1,"num_vcpus":4,"active_core_count":4,"active_core_ids":[4,5,6,7],"dormant_vcpu_count":0,"yielded_vcpu_count":0,"parked_vcpu_count":0,"parking_vcpu_count":0,"total_runqueue_depth":4,"avg_queue_delay_ns":0,"max_queue_delay_ns":0,"max_inactive_queue_delay_ns":0}}"#,
            nominal_release + TEST_TSC_FREQ / 10
        );
        for i in 0..3_000u64 {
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
            r#"{{"kind":"harvest_event","schema_version":2,"rdtsc_at_emit":1,"harvest_id":1,"harvest_start_tsc":{hs},"harvest_end_tsc":{he},"recovery_point_tsc":18446744073709551615,"donor_vm_id":1,"recipient_vm_id":0,"donor_throughput_pre":0,"donor_throughput_post":0,"stall_count":0,"donor_throughput_during":[0,0,0,0,0,0,0,0],"cores_transferred":1,"mechanism":"preemption"}}"#,
            hs = harvest_start,
            he = harvest_end,
        );
        write_telemetry(&d, &lines);

        let events = derive_enriched_events(&d).expect("derive");
        assert_eq!(events.len(), 1);
        assert_eq!(events[0].recovery_start_tsc, None);
        assert_eq!(
            events[0].recovery_deferred_reason.as_deref(),
            Some("lc_pressure_not_released")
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
