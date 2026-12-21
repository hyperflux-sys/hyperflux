//! LC-microservice workload adapter (Patterns A, B, and C) for the
//! scenario runner.
//!
//! Implements the [`Workload`] trait by driving host-side load against
//! the `lc_microservice_pattern_{a,b,c}` guest binaries booted by the
//! orchestrator.
//!
//! ## Persistent connections
//!
//! Prior design: each request opened a fresh TCP connection
//! (`connect → write → read → close`). That meant N driver threads with
//! M requests/s each contributed M × N `connect` syscalls per second and
//! — critically — serialized on the guest-side TCP accept layer,
//! preventing the FluxOS runqueue from observing concurrent uThreads.
//! Observed `avg_queue_delay_ns` stayed at 0 even under a 8× burst, so
//! the harvest policy never saw LC as a needer.
//!
//! Current design: each driver thread opens ONE persistent TCP
//! connection for the duration of the scenario. The Pattern A/B driver
//! pipelines request/response over its connection in closed-loop fashion
//! (one in-flight per thread). Aggregate concurrency = `driver_concurrency`
//! long-lived host connections matched by `driver_concurrency`
//! long-lived guest reader uThreads, which on 1 active vCPU produce a
//! natural runqueue depth of `driver_concurrency - 1` under burst —
//! the signal the harvest policy needs.
//!
//! The Pattern A/B guest binaries were refactored in the same change
//! to spawn a long-lived connection-reader uThread per accepted
//! connection. Pattern C is a later benchmark variant with exactly four
//! persistent connections, per-connection pipelining, and one short-lived
//! worker uThread per request.
//!
//! ## Schema consistency
//!
//! Emitted `WorkloadMetric` records remain byte-equivalent to the legacy
//! smoke drivers' emission. TSC field mapping:
//!
//! * Pattern A: `submit_tsc` = host `rdtsc`; `exec_start_tsc` =
//!   `accept_tsc`; `exec_end_tsc` = `compute_end_tsc`;
//!   `reply_tsc` = `reply_done_tsc`.
//! * Pattern B: `submit_tsc` = `enqueue_tsc`; `exec_start_tsc` =
//!   `dequeue_tsc`; `exec_end_tsc` = `compute_end_tsc`;
//!   `reply_tsc` = `reply_done_tsc` (all four guest-domain).
//! * Pattern C: `submit_tsc` = host `rdtsc`; `exec_start_tsc` =
//!   worker-start TSC; `exec_end_tsc` = `compute_end_tsc`;
//!   `reply_tsc` = `reply_done_tsc`.
//!
//! The guest's `accept_tsc` is now recorded per-request (when
//! the reader receives the header) rather than once per connection.
//! This is a strict improvement for downstream analysis — the
//! `exec_start - submit` delta more tightly tracks scheduling latency —
//! and the TSC domain rules (host vs guest) are unchanged.
//!
//! The downstream colocation evaluator keys on these semantics; drift here
//! is a silent analysis hazard — do NOT modify without coordinating
//! with the evaluator.
//!
//! ## Lifecycle
//!
//! 1. [`LcWorkload::guest_elf`] resolves to the Pattern A/B/C
//!    ELF based on `ctx.lc_pattern`. Returns `None` if the binary
//!    isn't built.
//! 2. [`LcWorkload::run`] materializes one absolute request schedule
//!    from the load shape, partitions it across `driver_concurrency`
//!    threads, then gives each thread one persistent TCP connection.
//!    Pattern C overrides this to exactly four connections with
//!    `pipeline_window_per_connection` outstanding requests each.
//!    Per thread:
//!    * Open the connection (retry once on failure).
//!    * For each assigned timestamp: sleep → write header → read reply → emit
//!      `WorkloadMetric` (if telemetry enabled).
//!    * On connection error: try ONE reconnect, then propagate the
//!      first error and exit the thread.
//! 3. On scenario end, Pattern A/B send the shutdown sentinel on a
//!    separate one-shot connection so the guest returns cleanly. Pattern C
//!    drains and closes its four persistent streams instead; a per-connection
//!    sentinel would flip a guest-global shutdown flag while other Pattern C
//!    streams may still have in-flight requests.

use std::collections::{BTreeMap, HashMap};
use std::fs;
use std::io::{Read, Write};
use std::net::{Shutdown, SocketAddr, TcpStream};
use std::path::PathBuf;
use std::sync::atomic::Ordering;
use std::sync::{Arc, Condvar, Mutex, mpsc};
use std::thread;
use std::time::{Duration, Instant};

use eval_lc_common::{RequestSample, poisson_intervals};
use hyperflux_common::telemetry::{WorkloadMetric, WorkloadMetricSink};
use serde::Serialize;

use crate::config::{EffectivePhasePlan, LcPattern, LoadShape, VmConfig, WorkloadKind};
use crate::workloads::{Workload, WorkloadContext, WorkloadError};

/// Per-connection compute iteration count sent in every request header.
/// Matches `PATTERN_A_ITERATIONS` / `PATTERN_B_ITERATIONS` (30_000) in the
/// legacy smoke drivers so guest-side `synthetic_compute` runtime stays
/// comparable across the three consumers (Pattern A smoke, Pattern B
/// smoke, scenario adapter).
const DEFAULT_ITERATIONS_PER_REQUEST: u32 = 30_000;

/// Conservative fallback for ad hoc runs when no explicit workload
/// calibration is exported. Colocation scenario runs should provide either
/// `HF_LC_ITERATIONS_PER_US` or `COLOCATION_TSC_FREQ_HZ`.
const DEFAULT_ITERATIONS_PER_US: u64 = 2_400;

/// Port range the Pattern A guest binary attempts to bind on (first
/// successful bind wins). Mirrors `LC_PATTERN_A_PORTS` in
/// `lc_pattern_a_driver.rs`. Kept distinct from Pattern B's block.
const LC_PATTERN_A_PORTS: &[u16] = &[32301, 32311, 32321, 32331];

/// Port range for Pattern B. Mirrors `LC_PATTERN_B_PORTS` in
/// `lc_pattern_b_driver.rs`.
const LC_PATTERN_B_PORTS: &[u16] = &[32401, 32411, 32421, 32431];
/// Port range for Pattern C: four fixed persistent connections,
/// spawn-per-request workers.
const LC_PATTERN_C_PORTS: &[u16] = &[32501, 32511, 32521, 32531];

/// Wire-framing constants for each pattern (see guest source under
/// `hyperflux/hyperflux-guest-apps/examples/lc_microservice_pattern_{a,b}.rs`).
const REQUEST_HEADER_LEN: usize = 8;
const PATTERN_A_REPLY_LEN: usize = 40;
const PATTERN_B_REPLY_LEN: usize = 56;
const PATTERN_C_REPLY_LEN: usize = 48;
const PATTERN_C_CONNECTIONS: u32 = 4;

/// Sentinel request id used by the shutdown header (`iterations == 0`).
const SHUTDOWN_REQUEST_ID: u32 = 0xFFFF_FFFF;

/// LC-microservice workload adapter. Constructed by
/// [`crate::workloads::DefaultFactory`] from a scenario's
/// [`VmConfig::workload`] = [`WorkloadKind::LcMicroservice`] slot.
pub struct LcWorkload {
    /// LC pattern this adapter drives. Populated from the scenario's
    /// `lc_pattern` field; kept here (rather than read from
    /// `ctx.lc_pattern`) so `guest_elf` can be answered pre-context.
    pattern: LcPattern,
    /// Load shape (step_function or poisson) from the scenario JSON.
    load: LoadShape,
    /// Iteration count encoded in every request header. Wired from the
    /// scenario's `compute_us` field using host TSC MHz calibration.
    iterations_per_request: u32,
    /// Number of host-side driver threads. Each owns ONE persistent TCP
    /// connection to the guest and receives a disjoint shard of the
    /// scenario-wide absolute request schedule. Aggregate offered
    /// concurrency = this value, but configured QPS is total across all
    /// drivers, not per-driver.
    driver_concurrency: u32,
    /// Pattern C only: maximum outstanding requests per persistent
    /// connection. Ignored by Patterns A/B.
    pipeline_window_per_connection: u32,
}

impl LcWorkload {
    /// Build an adapter from a [`VmConfig`] and the runner-selected
    /// [`LcPattern`]. Invoked by [`crate::workloads::DefaultFactory`].
    ///
    /// Returns `Err(NotImplemented)` if `vm.workload` is not
    /// [`WorkloadKind::LcMicroservice`] — the factory dispatches by
    /// variant so this path is unreachable in well-formed scenarios,
    /// but defended-in-depth keeps future factory edits honest.
    pub fn from_vm(vm: &VmConfig, pattern: LcPattern) -> Result<Self, WorkloadError> {
        let (load, compute_us, driver_concurrency, pipeline_window_per_connection) =
            match &vm.workload {
                WorkloadKind::LcMicroservice {
                    load,
                    compute_us,
                    driver_concurrency,
                    pipeline_window_per_connection,
                    ..
                } => (
                    load.clone(),
                    *compute_us,
                    *driver_concurrency,
                    *pipeline_window_per_connection,
                ),
                _ => {
                    return Err(WorkloadError::Other(
                        "LcWorkload::from_vm: vm.workload is not lc_microservice".into(),
                    ));
                }
            };
        let iterations_per_request =
            iterations_for_compute_us(compute_us, host_iterations_per_us());
        Ok(Self {
            pattern,
            load,
            iterations_per_request,
            driver_concurrency: driver_concurrency.max(1),
            pipeline_window_per_connection: pipeline_window_per_connection.max(1),
        })
    }

    /// Host-side port block for the configured pattern.
    fn ports(&self) -> &'static [u16] {
        match self.pattern {
            LcPattern::A => LC_PATTERN_A_PORTS,
            LcPattern::B => LC_PATTERN_B_PORTS,
            LcPattern::C => LC_PATTERN_C_PORTS,
        }
    }

    /// Materialize one scenario-wide absolute request schedule from the
    /// configured load shape. Offsets are relative to the moment the LC
    /// driver starts sending requests, and are later split across driver
    /// threads. This keeps configured QPS as total offered load instead of
    /// multiplying it by `driver_concurrency`.
    fn build_request_schedule(
        &self,
        phase_plan: &EffectivePhasePlan,
        duration: Duration,
    ) -> Vec<Duration> {
        let base_seed = match &self.load {
            LoadShape::StepFunction { seed, .. }
            | LoadShape::Poisson { seed, .. }
            | LoadShape::PhasedStepFunction { seed, .. } => *seed,
        };
        let counts: Vec<usize> = phase_plan
            .phases
            .iter()
            .map(|phase| {
                let phase_duration = duration_from_nanos(
                    phase.end_offset_ns.saturating_sub(phase.start_offset_ns) as u128,
                );
                let rate = phase.lc_rate_qps.unwrap_or(0.0);
                (phase_duration.as_secs_f64() * rate).ceil() as usize
            })
            .collect();
        let capped = cap_phase_counts(&counts, MAX_INTERVALS);
        let capacity = capped.iter().sum();
        let mut out = Vec::with_capacity(capacity);
        for (idx, (phase, &count)) in phase_plan.phases.iter().zip(capped.iter()).enumerate() {
            let phase_start = duration_from_nanos(phase.start_offset_ns as u128);
            let phase_duration = duration_from_nanos(
                phase.end_offset_ns.saturating_sub(phase.start_offset_ns) as u128,
            );
            append_phase_schedule(
                &mut out,
                phase_start,
                phase_duration,
                phase.lc_rate_qps.unwrap_or(0.0),
                count,
                base_seed.wrapping_add(idx as u64),
            );
        }
        out.retain(|offset| *offset < duration);
        out.sort_unstable();
        out
    }

    fn run_pattern_c(
        &self,
        ctx: &WorkloadContext,
        schedule: &[Duration],
        mut partitions: Vec<Vec<(u32, Duration)>>,
        ports: &'static [u16],
        iterations_per_request: u32,
        sink: Option<Arc<dyn WorkloadMetricSink>>,
        target_host: String,
    ) -> Result<(), WorkloadError> {
        let streams = preconnect_fixed_port_streams(&target_host, ports)?;
        ctx.mark_ready();
        let Some(anchor) = ctx.wait_for_phase_start() else {
            return Ok(());
        };
        let driver_start = anchor.instant;
        let deadline = driver_start + ctx.duration;
        let window = self.pipeline_window_per_connection.max(1) as usize;
        let total_emitted = std::sync::atomic::AtomicU64::new(0);
        let total_dropped_late = std::sync::atomic::AtomicU64::new(0);
        let late_drops_by_phase: Mutex<BTreeMap<String, u64>> = Mutex::new(BTreeMap::new());
        let phase_stats = init_lc_phase_stats(&ctx.phase_plan, schedule);
        let first_error: Arc<Mutex<Option<String>>> = Arc::new(Mutex::new(None));
        let (sample_tx, sample_rx) = mpsc::channel::<RequestSample>();

        let mut conn_states: Vec<PatternCConnShared> = Vec::new();

        std::thread::scope(|scope| {
            for (conn_idx, stream) in streams.into_iter().enumerate() {
                let writer_stream = match stream.try_clone() {
                    Ok(s) => s,
                    Err(e) => {
                        let mut slot = first_error.lock().unwrap();
                        if slot.is_none() {
                            *slot = Some(format!("pattern-c conn-{conn_idx} clone failed: {e}"));
                        }
                        continue;
                    }
                };
                let reader_stream = stream;
                let shared = Arc::new((Mutex::new(PatternCConnState::new()), Condvar::new()));
                conn_states.push(Arc::clone(&shared));
                let schedule_t = std::mem::take(&mut partitions[conn_idx]);

                let ctx_t = ctx.clone();
                let shared_t = Arc::clone(&shared);
                let first_error_t = Arc::clone(&first_error);
                let late_drops_by_phase_t = &late_drops_by_phase;
                let total_dropped_late_t = &total_dropped_late;
                let phase_stats_t = Arc::clone(&phase_stats);
                scope.spawn(move || {
                    pattern_c_writer(
                        conn_idx,
                        writer_stream,
                        schedule_t,
                        &ctx_t,
                        driver_start,
                        deadline,
                        window,
                        iterations_per_request,
                        shared_t,
                        total_dropped_late_t,
                        late_drops_by_phase_t,
                        phase_stats_t,
                        first_error_t,
                    );
                });

                let shared_t = Arc::clone(&shared);
                let first_error_t = Arc::clone(&first_error);
                let sink_t = sink.clone();
                let sample_tx_t = sample_tx.clone();
                let total_emitted_t = &total_emitted;
                let phase_stats_t = Arc::clone(&phase_stats);
                scope.spawn(move || {
                    pattern_c_reader(
                        conn_idx,
                        reader_stream,
                        shared_t,
                        sink_t,
                        sample_tx_t,
                        total_emitted_t,
                        phase_stats_t,
                        driver_start,
                        first_error_t,
                    );
                });
            }
        });

        drop(sample_tx);
        let mut samples: Vec<RequestSample> = sample_rx.try_iter().collect();
        samples.sort_by_key(|sample| sample.request_id);

        let emitted = total_emitted.load(std::sync::atomic::Ordering::Relaxed);
        let dropped_late = total_dropped_late.load(std::sync::atomic::Ordering::Relaxed);
        let late_dropped_by_phase = late_drops_by_phase.into_inner().unwrap();
        let mut terminal_error = Arc::try_unwrap(first_error)
            .ok()
            .and_then(|mutex| mutex.into_inner().ok())
            .flatten();
        let mut total_sent = 0u64;
        let mut total_matched = 0u64;
        let mut total_in_flight = 0u64;
        let mut total_drain_timeouts = 0u64;
        let mut total_unexpected_replies = 0u64;
        let mut total_reader_errors = 0u64;
        for shared in &conn_states {
            let state = shared.0.lock().unwrap();
            total_sent = total_sent.saturating_add(state.sent);
            total_matched = total_matched.saturating_add(state.matched_replies);
            total_in_flight = total_in_flight.saturating_add(state.in_flight as u64);
            total_drain_timeouts = total_drain_timeouts.saturating_add(state.drain_timeouts);
            total_unexpected_replies =
                total_unexpected_replies.saturating_add(state.unexpected_replies);
            total_reader_errors = total_reader_errors.saturating_add(state.reader_errors);
        }
        if terminal_error.is_none() && total_matched < total_sent {
            terminal_error = Some(format!(
                "pattern-c missing replies after final drain: sent={total_sent} matched={total_matched} in_flight={total_in_flight}"
            ));
        }
        if let Some(msg) = &terminal_error {
            eprintln!("[lc] {msg}; pattern-c drivers stopped at deadline");
        }
        if let Err(error) = write_lc_driver_summary(
            ctx,
            LcPattern::C,
            schedule.len(),
            emitted,
            dropped_late,
            &late_dropped_by_phase,
            &finalize_lc_phase_stats(&phase_stats),
            Some(serde_json::json!({
                "pattern_c_sent": total_sent,
                "pattern_c_matched_replies": total_matched,
                "pattern_c_metrics_emitted": emitted,
                "pattern_c_samples_collected": samples.len(),
                "pattern_c_in_flight": total_in_flight,
                "pattern_c_drain_timeouts": total_drain_timeouts,
                "pattern_c_unexpected_replies": total_unexpected_replies,
                "pattern_c_reader_errors": total_reader_errors,
            })),
        ) {
            eprintln!("[lc] WARN: failed to write LC driver summary: {error}");
        }
        eprintln!(
            "[lc] driver exit: pattern={:?} vm={} scheduled={} sent={} matched_replies={} emitted={} dropped_late={} metrics pipeline_window_per_connection={} samples_collected={} in_flight={} drain_timeouts={}",
            LcPattern::C,
            ctx.scenario_vm_id,
            schedule.len(),
            total_sent,
            total_matched,
            emitted,
            dropped_late,
            window,
            samples.len(),
            total_in_flight,
            total_drain_timeouts
        );

        if let Some(msg) = terminal_error {
            Err(WorkloadError::Other(msg))
        } else if !schedule.is_empty() && emitted == 0 {
            Err(WorkloadError::Other(format!(
                "vm={} emitted zero Pattern C LC metrics for non-empty schedule",
                ctx.scenario_vm_id
            )))
        } else {
            Ok(())
        }
    }
}

/// Memory cap on the pre-generated interval schedule. At 8_000 qps over
/// 120 s (full canonical burst) the unscaled count approaches 2 × 10⁵;
/// the cap protects against pathological configs without biasing the
/// canonical runs.
const MAX_INTERVALS: usize = 1_000_000;

/// Drop scheduled sends that are this far behind their absolute target time.
/// This makes the driver an offered-load generator rather than an unbounded
/// backlog replayer: when the guest cannot keep up during a burst, stale burst
/// sends do not leak for seconds into the following low-load phase.
const MAX_SCHEDULE_LAG: Duration = Duration::from_millis(20);
const PERSISTENT_CONNECT_TIMEOUT: Duration = Duration::from_secs(60);
const CONNECT_ATTEMPT_TIMEOUT: Duration = Duration::from_millis(200);
const PATTERN_C_REPLY_DRAIN_GRACE: Duration = Duration::from_secs(2);

#[derive(Clone)]
struct PatternCSubmit {
    host_submit_ns: u64,
    host_submit_tsc: u64,
    rtt_start: Instant,
    phase_name: String,
}

#[derive(Clone, Default, Serialize)]
struct LcPhaseRuntimeStats {
    scheduled: u64,
    sent: u64,
    matched: u64,
    emitted: u64,
    late_dropped: u64,
}

#[derive(Clone, Default, Serialize)]
struct LcPhaseSummaryStats {
    scheduled: u64,
    sent: u64,
    matched: u64,
    emitted: u64,
    late_dropped: u64,
    in_flight: u64,
    matched_unemitted: u64,
    unaccounted: u64,
}

type LcPhaseStats = Arc<Mutex<BTreeMap<String, LcPhaseRuntimeStats>>>;

struct PatternCConnState {
    in_flight: usize,
    writer_done: bool,
    reader_done: bool,
    sent: u64,
    matched_replies: u64,
    drain_timeouts: u64,
    unexpected_replies: u64,
    reader_errors: u64,
    submits: HashMap<u32, PatternCSubmit>,
}

impl PatternCConnState {
    fn new() -> Self {
        Self {
            in_flight: 0,
            writer_done: false,
            reader_done: false,
            sent: 0,
            matched_replies: 0,
            drain_timeouts: 0,
            unexpected_replies: 0,
            reader_errors: 0,
            submits: HashMap::new(),
        }
    }
}

type PatternCConnShared = Arc<(Mutex<PatternCConnState>, Condvar)>;

fn record_pattern_c_error(first_error: &Arc<Mutex<Option<String>>>, msg: String) {
    let mut slot = first_error.lock().unwrap();
    if slot.is_none() {
        *slot = Some(msg);
    }
}

fn cap_phase_counts(counts: &[usize], cap: usize) -> Vec<usize> {
    let total: usize = counts.iter().sum();
    if total <= cap {
        return counts.to_vec();
    }
    if total == 0 || cap == 0 {
        return vec![0; counts.len()];
    }

    let scale = cap as f64 / total as f64;
    let mut scaled = vec![0usize; counts.len()];
    let mut remainders = vec![(0usize, 0.0f64); counts.len()];
    let mut used = 0usize;
    for (idx, count) in counts.iter().copied().enumerate() {
        let raw = count as f64 * scale;
        let floored = raw.floor() as usize;
        scaled[idx] = floored;
        remainders[idx] = (idx, raw - floored as f64);
        used += floored;
    }

    remainders.sort_by(|a, b| b.1.partial_cmp(&a.1).unwrap_or(std::cmp::Ordering::Equal));
    for (idx, _) in remainders {
        if used >= cap {
            break;
        }
        scaled[idx] += 1;
        used += 1;
    }
    scaled
}

fn append_phase_schedule(
    out: &mut Vec<Duration>,
    phase_start: Duration,
    phase_duration: Duration,
    rate_qps: f64,
    count: usize,
    seed: u64,
) {
    if count == 0 || rate_qps <= 0.0 || phase_duration.is_zero() {
        return;
    }
    let intervals = poisson_intervals(rate_qps, count, seed);
    out.extend(scaled_offsets_from_intervals(
        intervals,
        phase_start,
        phase_duration,
    ));
}

fn scaled_offsets_from_intervals(
    intervals: Vec<Duration>,
    phase_start: Duration,
    phase_duration: Duration,
) -> Vec<Duration> {
    if intervals.is_empty() || phase_duration.is_zero() {
        return Vec::new();
    }

    let mut cumulative = Vec::with_capacity(intervals.len());
    let mut total_ns = 0u128;
    for gap in intervals {
        total_ns = total_ns.saturating_add(gap.as_nanos());
        cumulative.push(total_ns);
    }
    if total_ns == 0 {
        return vec![phase_start; cumulative.len()];
    }

    let phase_ns = phase_duration.as_nanos();
    let max_offset_ns = phase_ns.saturating_sub(1);
    cumulative
        .into_iter()
        .map(|ns| {
            let scaled = ns.saturating_mul(phase_ns) / total_ns;
            phase_start + duration_from_nanos(scaled.min(max_offset_ns))
        })
        .collect()
}

fn duration_from_nanos(ns: u128) -> Duration {
    Duration::from_nanos(ns.min(u64::MAX as u128) as u64)
}

fn iterations_for_compute_us(compute_us: u64, iterations_per_us: u64) -> u32 {
    if compute_us == 0 {
        DEFAULT_ITERATIONS_PER_REQUEST
    } else {
        compute_us
            .saturating_mul(iterations_per_us.max(1))
            .min(u32::MAX as u64) as u32
    }
}

fn host_iterations_per_us() -> u64 {
    if let Ok(raw) = std::env::var("HF_LC_ITERATIONS_PER_US") {
        if let Ok(parsed) = raw.trim().parse::<u64>() {
            if parsed > 0 {
                return parsed;
            }
        }
    }

    if let Ok(raw) = std::env::var("COLOCATION_TSC_FREQ_HZ") {
        if let Ok(parsed) = raw.trim().parse::<u64>() {
            if let Some(iterations) = iterations_per_us_from_tsc_hz(parsed) {
                return iterations;
            }
        }
    }

    DEFAULT_ITERATIONS_PER_US
}

fn iterations_per_us_from_tsc_hz(tsc_hz: u64) -> Option<u64> {
    if tsc_hz == 0 {
        None
    } else {
        Some(((tsc_hz as f64) / 1_000_000.0).round().max(1.0) as u64)
    }
}

fn partition_request_schedule(schedule: &[Duration], n_drivers: u32) -> Vec<Vec<(u32, Duration)>> {
    let n = n_drivers.max(1) as usize;
    let mut partitions = vec![Vec::new(); n];
    for (idx, offset) in schedule.iter().copied().enumerate() {
        let request_id = (idx as u32).wrapping_add(1);
        partitions[idx % n].push((request_id, offset));
    }
    partitions
}

impl Workload for LcWorkload {
    fn kind(&self) -> &'static str {
        "lc_microservice"
    }

    fn guest_elf(&self, _ctx: &WorkloadContext) -> Option<PathBuf> {
        let bin = match self.pattern {
            LcPattern::A => "lc_microservice_pattern_a",
            LcPattern::B => "lc_microservice_pattern_b",
            LcPattern::C => "lc_microservice_pattern_c",
        };
        let path = guest_app_binary_path(bin);
        if path.exists() {
            Some(path)
        } else {
            // Matches legacy `load_guest_app_binary` opt-out behavior in
            // `tests/common/mod.rs` — the orchestrator skips VM boot
            // and `run` will no-op when the binary isn't built.
            eprintln!(
                "[lc] guest binary {:?} not found at {}; skipping VM boot",
                bin,
                path.display()
            );
            None
        }
    }

    fn run(&mut self, ctx: &WorkloadContext) -> Result<(), WorkloadError> {
        // If the orchestrator skipped VM creation (guest_elf returned
        // None), drain the duration honoring the stop flag so the
        // join+snapshot plumbing stays clean.
        if ctx.vm_id.is_none() {
            ctx.mark_ready();
            return drain_idle(ctx);
        }

        let schedule = self.build_request_schedule(&ctx.phase_plan, ctx.duration);
        let ports = self.ports();
        let pattern = self.pattern;
        let iterations_per_request = self.iterations_per_request;
        let n_drivers = if matches!(pattern, LcPattern::C) {
            PATTERN_C_CONNECTIONS
        } else {
            self.driver_concurrency.max(1)
        };
        let mut partitions = partition_request_schedule(&schedule, n_drivers);

        // Use the orchestrator's shared sink rather than opening a
        // per-adapter JsonlSink. `None` when the scenario disables
        // workload-metric emission.
        let sink = ctx.telemetry_sink.as_ref();
        let target_host = ctx.network_target_host.clone();

        if matches!(pattern, LcPattern::C) {
            return self.run_pattern_c(
                ctx,
                &schedule,
                partitions,
                ports,
                iterations_per_request,
                sink.cloned(),
                target_host,
            );
        }

        let streams = preconnect_persistent_streams(&target_host, ports, n_drivers)?;
        ctx.mark_ready();
        let Some(anchor) = ctx.wait_for_phase_start() else {
            return Ok(());
        };
        let driver_start = anchor.instant;
        let deadline = driver_start + ctx.duration;
        let total_emitted = std::sync::atomic::AtomicU64::new(0);
        let total_dropped_late = std::sync::atomic::AtomicU64::new(0);
        let late_drops_by_phase: Mutex<BTreeMap<String, u64>> = Mutex::new(BTreeMap::new());
        let phase_stats = init_lc_phase_stats(&ctx.phase_plan, &schedule);
        let first_error: std::sync::Mutex<Option<String>> = std::sync::Mutex::new(None);

        // Each driver thread owns ONE persistent TCP
        // connection for the duration of the scenario. Aggregate concurrency
        // = `n_drivers` long-lived connections, which matches
        // `n_drivers` long-lived connection-reader uThreads inside the
        // guest — on 1 active vCPU that produces a runqueue depth of
        // `n_drivers - 1` under burst, the signal the harvest policy
        // needs. This design was introduced in
        // the harvest-policy tuning work.
        std::thread::scope(|scope| {
            for (t_idx, mut stream) in streams.into_iter().enumerate() {
                let t_idx = t_idx as u32;
                let ctx_t = ctx.clone();
                let schedule_t = std::mem::take(&mut partitions[t_idx as usize]);
                let sink_t = sink.cloned();
                let total_emitted = &total_emitted;
                let total_dropped_late = &total_dropped_late;
                let late_drops_by_phase = &late_drops_by_phase;
                let phase_stats = Arc::clone(&phase_stats);
                let first_error = &first_error;
                let target_host_t = target_host.clone();
                scope.spawn(move || {
                    if schedule_t.is_empty() {
                        while !should_stop(&ctx_t, deadline) {
                            sleep_with_flag(Duration::from_millis(50), &ctx_t, deadline);
                        }
                    }
                    'outer: for (request_id, target_offset) in schedule_t {
                        if should_stop(&ctx_t, deadline) {
                            break 'outer;
                        }
                        let target = driver_start + target_offset;
                        let now = Instant::now();
                        if now < target {
                            sleep_with_flag(target.duration_since(now), &ctx_t, deadline);
                        } else if now.duration_since(target) > MAX_SCHEDULE_LAG {
                            record_lc_late_drop(
                                &ctx_t,
                                target_offset,
                                total_dropped_late,
                                late_drops_by_phase,
                                &phase_stats,
                            );
                            continue;
                        }
                        if should_stop(&ctx_t, deadline) {
                            break 'outer;
                        }
                        let sample = match send_request_on_stream(
                            pattern,
                            &mut stream,
                            iterations_per_request,
                            request_id,
                            driver_start,
                        ) {
                            Ok(s) => s,
                            Err(e) => {
                                if should_stop(&ctx_t, deadline) {
                                    break 'outer;
                                }
                                // The persistent connection dropped
                                // (guest restarted mid-scenario, TCP
                                // reset, ...). Try ONE reconnect; if
                                // that also fails, record the first
                                // error and exit this driver. Sibling
                                // threads keep driving.
                                match open_persistent_stream(&target_host_t, ports) {
                                    Ok(s2) => {
                                        stream = s2;
                                    }
                                    Err(e2) => {
                                        let mut slot =
                                            first_error.lock().unwrap();
                                        if slot.is_none() {
                                            *slot = Some(format!(
                                                "driver-{t_idx} lost connection req {request_id}: {e}; reconnect failed: {e2}"
                                            ));
                                        }
                                        break 'outer;
                                    }
                                }
                                match send_request_on_stream(
                                    pattern,
                                    &mut stream,
                                    iterations_per_request,
                                    request_id,
                                    driver_start,
                                ) {
                                    Ok(s) => s,
                                    Err(e3) => {
                                        if should_stop(&ctx_t, deadline) {
                                            break 'outer;
                                        }
                                        let mut slot =
                                            first_error.lock().unwrap();
                                        if slot.is_none() {
                                            *slot = Some(format!(
                                                "driver-{t_idx} req {request_id} after reconnect: {e3}"
                                            ));
                                        }
                                        break 'outer;
                                    }
                                }
                            }
                        };
                        let phase_name = phase_name_for_offset(&ctx_t.phase_plan, target_offset);
                        record_lc_phase_sent_matched(&phase_stats, &phase_name);
                        if let Some(sink) = sink_t.as_ref() {
                            let metric =
                                build_workload_metric(pattern, &sample);
                            // Use the host submit TSC as the record timestamp so
                            // offline analysis bins latency by offered-load
                            // phase. Pattern B's payload TSCs are guest-domain,
                            // so `rdtsc_at_emit` is the only host-domain anchor
                            // common to both LC patterns.
                            if let Err(e) = sink.emit_metric(sample.host_submit_tsc, &metric) {
                                let mut slot =
                                    first_error.lock().unwrap();
                                if slot.is_none() {
                                    *slot = Some(format!(
                                        "driver-{t_idx} sink emit: {e}"
                                    ));
                                }
                                break 'outer;
                            }
                            total_emitted.fetch_add(
                                1,
                                std::sync::atomic::Ordering::Relaxed,
                            );
                            record_lc_phase_emitted(&phase_stats, &phase_name);
                        }
                    }
                    // `stream` drops here → FIN is sent to the guest, and
                    // the guest reader uThread for this connection observes
                    // EOF and exits cleanly.
                    drop(stream);
                });
            }
        });

        let emitted = total_emitted.load(std::sync::atomic::Ordering::Relaxed);
        let dropped_late = total_dropped_late.load(std::sync::atomic::Ordering::Relaxed);
        let late_dropped_by_phase = late_drops_by_phase.into_inner().unwrap();
        let terminal_error = first_error.into_inner().unwrap();
        if let Some(msg) = &terminal_error {
            eprintln!("[lc] {msg}; remaining drivers stopped at deadline");
        }
        if let Err(error) = write_lc_driver_summary(
            ctx,
            pattern,
            schedule.len(),
            emitted,
            dropped_late,
            &late_dropped_by_phase,
            &finalize_lc_phase_stats(&phase_stats),
            None,
        ) {
            eprintln!("[lc] WARN: failed to write LC driver summary: {error}");
        }

        // Best-effort shutdown sentinel. Failures are non-fatal — the
        // guest may have already exited if the scenario ran long enough.
        // This uses its own one-shot connection (separate from the
        // driver threads' persistent streams, which have already been
        // dropped above) so the guest observes `iterations == 0` even
        // if every driver managed to exit cleanly.
        let _ = send_shutdown_sentinel(&ctx.network_target_host, ports);

        eprintln!(
            "[lc] driver exit: pattern={:?} vm={} scheduled={} emitted={} dropped_late={} metrics",
            pattern,
            ctx.scenario_vm_id,
            schedule.len(),
            emitted,
            dropped_late
        );
        // No per-adapter flush — orchestrator owns the shared sink
        // and flushes during `finalize_snapshot`.
        if let Some(msg) = terminal_error {
            Err(WorkloadError::Other(msg))
        } else if !schedule.is_empty() && emitted == 0 {
            Err(WorkloadError::Other(format!(
                "vm={} emitted zero LC metrics for non-empty schedule",
                ctx.scenario_vm_id
            )))
        } else {
            Ok(())
        }
    }
}

/// Returns the expected path for a guest ELF built under
/// `hyperflux/hyperflux-guest-apps/target/x86_64-unknown-none/release/examples/`.
///
/// The crate root is `eval/scenarios/`, so walk up two levels
/// (scenarios → eval → repo-root) and descend into `hyperflux/`.
fn guest_app_binary_path(name: &str) -> PathBuf {
    let mut p = PathBuf::from(env!("CARGO_MANIFEST_DIR"));
    p.pop(); // eval/
    p.pop(); // repo root
    p.push("hyperflux");
    p.push("hyperflux-guest-apps");
    p.push("target/x86_64-unknown-none/release/examples");
    p.push(name);
    p
}

/// Blocking connect against any port in the block, with a bounded
/// retry budget. Matches the legacy `connect_any_with_timeout` in
/// `lc_pattern_a_driver.rs`.
fn connect_any_with_timeout(
    host: &str,
    ports: &[u16],
    timeout: Duration,
) -> Result<TcpStream, String> {
    let deadline = Instant::now() + timeout;
    loop {
        for &port in ports {
            let addr: SocketAddr = format!("{host}:{port}")
                .parse()
                .map_err(|e| format!("invalid workload target {host}:{port}: {e}"))?;
            let now = Instant::now();
            if now >= deadline {
                break;
            }
            let attempt_timeout = deadline
                .saturating_duration_since(now)
                .min(CONNECT_ATTEMPT_TIMEOUT);
            if let Ok(stream) = TcpStream::connect_timeout(&addr, attempt_timeout) {
                return Ok(stream);
            }
        }
        if Instant::now() > deadline {
            return Err(format!(
                "timeout connecting to {host} on any port in {:?}",
                ports
            ));
        }
        thread::sleep(Duration::from_millis(10));
    }
}

/// Open a persistent TCP connection for a driver thread: connect to any
/// bound port, then set generous read/write timeouts so the driver can
/// detect a stalled guest without blocking the scope's shutdown forever.
fn open_persistent_stream(host: &str, ports: &[u16]) -> Result<TcpStream, String> {
    let stream = connect_any_with_timeout(host, ports, PERSISTENT_CONNECT_TIMEOUT)?;
    stream
        .set_read_timeout(Some(Duration::from_secs(30)))
        .map_err(|e| format!("set_read_timeout: {e}"))?;
    stream
        .set_write_timeout(Some(Duration::from_secs(30)))
        .map_err(|e| format!("set_write_timeout: {e}"))?;
    Ok(stream)
}

fn open_persistent_stream_on_port(host: &str, port: u16) -> Result<TcpStream, String> {
    let addr: SocketAddr = format!("{host}:{port}")
        .parse()
        .map_err(|e| format!("invalid workload target {host}:{port}: {e}"))?;
    let stream = TcpStream::connect_timeout(&addr, PERSISTENT_CONNECT_TIMEOUT)
        .map_err(|e| format!("timeout connecting to {host}:{port}: {e}"))?;
    stream
        .set_read_timeout(Some(Duration::from_secs(30)))
        .map_err(|e| format!("set_read_timeout: {e}"))?;
    stream
        .set_write_timeout(Some(Duration::from_secs(30)))
        .map_err(|e| format!("set_write_timeout: {e}"))?;
    Ok(stream)
}

fn preconnect_fixed_port_streams(
    host: &str,
    ports: &[u16],
) -> Result<Vec<TcpStream>, WorkloadError> {
    let mut streams = Vec::with_capacity(ports.len());
    std::thread::scope(|scope| {
        let mut handles = Vec::with_capacity(ports.len());
        for (conn_idx, &port) in ports.iter().enumerate() {
            handles.push(
                scope.spawn(move || (conn_idx, port, open_persistent_stream_on_port(host, port))),
            );
        }
        for handle in handles {
            let (conn_idx, port, result) = handle
                .join()
                .map_err(|_| WorkloadError::Other("LC preconnect thread panicked".into()))?;
            match result {
                Ok(stream) => streams.push(stream),
                Err(error) => {
                    return Err(WorkloadError::Other(format!(
                        "pattern-c conn-{conn_idx} port {port} initial connect: {error}"
                    )));
                }
            }
        }
        Ok(())
    })?;
    Ok(streams)
}

fn preconnect_persistent_streams(
    host: &str,
    ports: &[u16],
    n_drivers: u32,
) -> Result<Vec<TcpStream>, WorkloadError> {
    let mut streams = Vec::with_capacity(n_drivers as usize);
    std::thread::scope(|scope| {
        let mut handles = Vec::with_capacity(n_drivers as usize);
        for t_idx in 0..n_drivers {
            handles.push(scope.spawn(move || (t_idx, open_persistent_stream(host, ports))));
        }
        for handle in handles {
            let (t_idx, result) = handle
                .join()
                .map_err(|_| WorkloadError::Other("LC preconnect thread panicked".into()))?;
            match result {
                Ok(stream) => streams.push(stream),
                Err(error) => {
                    return Err(WorkloadError::Other(format!(
                        "driver-{t_idx} initial connect: {error}"
                    )));
                }
            }
        }
        Ok(())
    })?;
    Ok(streams)
}

fn pattern_c_writer(
    conn_idx: usize,
    mut stream: TcpStream,
    schedule: Vec<(u32, Duration)>,
    ctx: &WorkloadContext,
    driver_start: Instant,
    deadline: Instant,
    window: usize,
    iterations: u32,
    shared: PatternCConnShared,
    total_dropped_late: &std::sync::atomic::AtomicU64,
    late_drops_by_phase: &Mutex<BTreeMap<String, u64>>,
    phase_stats: LcPhaseStats,
    first_error: Arc<Mutex<Option<String>>>,
) {
    let (state_lock, state_cv) = &*shared;
    let mut requests = schedule.into_iter();

    'requests: while let Some((request_id, target_offset)) = requests.next() {
        if should_stop(ctx, deadline) {
            record_lc_late_drop(
                ctx,
                target_offset,
                total_dropped_late,
                late_drops_by_phase,
                &phase_stats,
            );
            for (_, remaining_offset) in requests {
                record_lc_late_drop(
                    ctx,
                    remaining_offset,
                    total_dropped_late,
                    late_drops_by_phase,
                    &phase_stats,
                );
            }
            break 'requests;
        }
        let target = driver_start + target_offset;
        let now = Instant::now();
        if now < target {
            sleep_with_flag(target.duration_since(now), ctx, deadline);
        }

        loop {
            if should_stop(ctx, deadline) {
                record_lc_late_drop(
                    ctx,
                    target_offset,
                    total_dropped_late,
                    late_drops_by_phase,
                    &phase_stats,
                );
                for (_, remaining_offset) in requests {
                    record_lc_late_drop(
                        ctx,
                        remaining_offset,
                        total_dropped_late,
                        late_drops_by_phase,
                        &phase_stats,
                    );
                }
                break 'requests;
            }
            let now = Instant::now();
            if now > target && now.duration_since(target) > MAX_SCHEDULE_LAG {
                record_lc_late_drop(
                    ctx,
                    target_offset,
                    total_dropped_late,
                    late_drops_by_phase,
                    &phase_stats,
                );
                continue 'requests;
            }

            let state = state_lock.lock().unwrap();
            if state.in_flight < window {
                break;
            }
            let (_state, _) = state_cv
                .wait_timeout(state, Duration::from_millis(1))
                .unwrap();
        }

        let host_submit_ns = driver_start.elapsed().as_nanos() as u64;
        let host_submit_tsc = read_host_tsc();
        let phase_name = phase_name_for_offset(&ctx.phase_plan, target_offset);
        let submit = PatternCSubmit {
            host_submit_ns,
            host_submit_tsc,
            rtt_start: Instant::now(),
            phase_name: phase_name.clone(),
        };

        {
            let mut state = state_lock.lock().unwrap();
            state.submits.insert(request_id, submit);
            state.in_flight += 1;
            state_cv.notify_all();
        }

        let mut header = [0u8; REQUEST_HEADER_LEN];
        header[0..4].copy_from_slice(&iterations.to_le_bytes());
        header[4..8].copy_from_slice(&request_id.to_le_bytes());
        if let Err(error) = stream.write_all(&header).and_then(|_| stream.flush()) {
            let mut state = state_lock.lock().unwrap();
            state.submits.remove(&request_id);
            state.in_flight = state.in_flight.saturating_sub(1);
            state.writer_done = true;
            state_cv.notify_all();
            drop(state);
            record_pattern_c_error(
                &first_error,
                format!("pattern-c conn-{conn_idx} request {request_id} send failed: {error}"),
            );
            return;
        }
        {
            let mut state = state_lock.lock().unwrap();
            state.sent = state.sent.saturating_add(1);
        }
        record_lc_phase_sent(&phase_stats, &phase_name);
    }

    let drain_deadline = Instant::now() + PATTERN_C_REPLY_DRAIN_GRACE;
    loop {
        let state = state_lock.lock().unwrap();
        if state.in_flight == 0 {
            break;
        }
        let now = Instant::now();
        if now >= drain_deadline {
            let mut state = state;
            state.drain_timeouts = state.drain_timeouts.saturating_add(1);
            state.writer_done = true;
            state_cv.notify_all();
            drop(state);
            eprintln!(
                "[lc] pattern-c conn-{conn_idx} hit local drain timeout; final sent/matched accounting will decide failure"
            );
            break;
        }
        let wait = drain_deadline
            .saturating_duration_since(now)
            .min(Duration::from_millis(10));
        let (_state, _) = state_cv.wait_timeout(state, wait).unwrap();
    }

    // Normal Pattern C shutdown is connection-local EOF, not the global
    // sentinel. A sentinel on one connection flips the guest-wide shutdown
    // flag and can stop other connection readers before their last in-flight
    // request has spawned/replied.
    let _ = stream.shutdown(Shutdown::Write);

    let mut state = state_lock.lock().unwrap();
    state.writer_done = true;
    state_cv.notify_all();
}

fn pattern_c_reader(
    conn_idx: usize,
    mut stream: TcpStream,
    shared: PatternCConnShared,
    sink: Option<Arc<dyn WorkloadMetricSink>>,
    sample_tx: mpsc::Sender<RequestSample>,
    total_emitted: &std::sync::atomic::AtomicU64,
    phase_stats: LcPhaseStats,
    driver_start: Instant,
    first_error: Arc<Mutex<Option<String>>>,
) {
    let (state_lock, state_cv) = &*shared;

    loop {
        let mut reply = [0u8; PATTERN_C_REPLY_LEN];
        match stream.read_exact(&mut reply) {
            Ok(()) => {}
            Err(error) => {
                let mut state = state_lock.lock().unwrap();
                let clean_shutdown = state.writer_done && state.in_flight == 0;
                state.reader_done = true;
                if !clean_shutdown {
                    state.reader_errors = state.reader_errors.saturating_add(1);
                }
                state_cv.notify_all();
                drop(state);
                if !clean_shutdown {
                    record_pattern_c_error(
                        &first_error,
                        format!("pattern-c conn-{conn_idx} read reply failed: {error}"),
                    );
                }
                break;
            }
        }

        let rid = u64::from_le_bytes(reply[0..8].try_into().unwrap()) as u32;
        let _recv_tsc = u64::from_le_bytes(reply[8..16].try_into().unwrap());
        let worker_start_tsc = u64::from_le_bytes(reply[16..24].try_into().unwrap());
        let compute_start_tsc = u64::from_le_bytes(reply[24..32].try_into().unwrap());
        let compute_end_tsc = u64::from_le_bytes(reply[32..40].try_into().unwrap());
        let reply_done_tsc = u64::from_le_bytes(reply[40..48].try_into().unwrap());

        let submit = {
            let mut state = state_lock.lock().unwrap();
            let submit = state.submits.remove(&rid);
            state.in_flight = state.in_flight.saturating_sub(1);
            if submit.is_some() {
                state.matched_replies = state.matched_replies.saturating_add(1);
            } else {
                state.unexpected_replies = state.unexpected_replies.saturating_add(1);
            }
            state_cv.notify_all();
            submit
        };
        let Some(submit) = submit else {
            record_pattern_c_error(
                &first_error,
                format!("pattern-c conn-{conn_idx} unexpected reply id {rid}"),
            );
            continue;
        };
        record_lc_phase_matched(&phase_stats, &submit.phase_name);

        let sample = RequestSample {
            request_id: rid,
            accept_tsc: worker_start_tsc,
            compute_start_tsc,
            compute_end_tsc,
            reply_done_tsc,
            host_submit_ns: submit.host_submit_ns,
            host_reply_recv_ns: driver_start.elapsed().as_nanos() as u64,
            host_submit_tsc: submit.host_submit_tsc,
            rtt_ns: submit.rtt_start.elapsed().as_nanos() as u64,
        };

        if let Some(sink) = sink.as_ref() {
            let metric = build_workload_metric(LcPattern::C, &sample);
            if let Err(error) = sink.emit_metric(sample.host_submit_tsc, &metric) {
                record_pattern_c_error(
                    &first_error,
                    format!("pattern-c conn-{conn_idx} sink emit failed: {error}"),
                );
                break;
            }
            total_emitted.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            record_lc_phase_emitted(&phase_stats, &submit.phase_name);
        }
        let _ = sample_tx.send(sample);
    }
}

/// Send one request/reply exchange over an already-connected persistent
/// stream. Wire framing is identical to the legacy
/// `lc_pattern_{a,b}_driver.rs::send_one_request*` helpers (8-byte
/// request header, 40-byte Pattern A reply or 56-byte Pattern B reply);
/// the only difference is that `stream` is reused across calls and we
/// do NOT drain a trailing FIN byte (the guest keeps the connection
/// open for the next request).
fn send_request_on_stream(
    pattern: LcPattern,
    stream: &mut TcpStream,
    iterations: u32,
    request_id: u32,
    driver_start: Instant,
) -> Result<RequestSample, String> {
    let mut header = [0u8; REQUEST_HEADER_LEN];
    header[0..4].copy_from_slice(&iterations.to_le_bytes());
    header[4..8].copy_from_slice(&request_id.to_le_bytes());

    let host_submit_ns = driver_start.elapsed().as_nanos() as u64;
    let host_submit_tsc = read_host_tsc();
    // Capture a short-lived Instant immediately before the TCP write so
    // rtt_ns measures only the wire round-trip in the host-wall-clock
    // domain. Must NOT be derived from TSC.
    // Under persistent connections this is request-level RTT (excluding
    // connect cost), which is the more useful measurement anyway.
    let rtt_start = Instant::now();
    stream
        .write_all(&header)
        .map_err(|e| format!("write header: {e}"))?;
    stream.flush().map_err(|e| format!("flush: {e}"))?;

    let sample = match pattern {
        LcPattern::A => {
            let mut reply = [0u8; PATTERN_A_REPLY_LEN];
            stream
                .read_exact(&mut reply)
                .map_err(|e| format!("read reply: {e}"))?;
            let rtt_ns = rtt_start.elapsed().as_nanos() as u64;
            let host_reply_recv_ns = driver_start.elapsed().as_nanos() as u64;

            let rid = u64::from_le_bytes(reply[0..8].try_into().unwrap()) as u32;
            validate_reply_id(pattern, request_id, rid)?;
            let accept_tsc = u64::from_le_bytes(reply[8..16].try_into().unwrap());
            let compute_start_tsc = u64::from_le_bytes(reply[16..24].try_into().unwrap());
            let compute_end_tsc = u64::from_le_bytes(reply[24..32].try_into().unwrap());
            let reply_done_tsc = u64::from_le_bytes(reply[32..40].try_into().unwrap());

            RequestSample {
                request_id: rid,
                accept_tsc,
                compute_start_tsc,
                compute_end_tsc,
                reply_done_tsc,
                host_submit_ns,
                host_reply_recv_ns,
                host_submit_tsc,
                rtt_ns,
            }
        }
        LcPattern::B => {
            let mut reply = [0u8; PATTERN_B_REPLY_LEN];
            stream
                .read_exact(&mut reply)
                .map_err(|e| format!("read reply: {e}"))?;
            let rtt_ns = rtt_start.elapsed().as_nanos() as u64;
            let host_reply_recv_ns = driver_start.elapsed().as_nanos() as u64;

            let rid = u64::from_le_bytes(reply[0..8].try_into().unwrap()) as u32;
            validate_reply_id(pattern, request_id, rid)?;
            let _accept_tsc = u64::from_le_bytes(reply[8..16].try_into().unwrap());
            let enqueue_tsc = u64::from_le_bytes(reply[16..24].try_into().unwrap());
            let dequeue_tsc = u64::from_le_bytes(reply[24..32].try_into().unwrap());
            let _compute_start_tsc = u64::from_le_bytes(reply[32..40].try_into().unwrap());
            let compute_end_tsc = u64::from_le_bytes(reply[40..48].try_into().unwrap());
            let reply_done_tsc = u64::from_le_bytes(reply[48..56].try_into().unwrap());

            // For Pattern B, overload `RequestSample` to carry the
            // WorkloadMetric fields: enqueue -> submit, dequeue ->
            // exec_start, compute_end -> exec_end. The true
            // compute_start_tsc is present in the wire reply but not
            // representable in the v1 WorkloadMetric schema.
            RequestSample {
                request_id: rid,
                accept_tsc: enqueue_tsc,
                compute_start_tsc: dequeue_tsc,
                compute_end_tsc,
                reply_done_tsc,
                host_submit_ns,
                host_reply_recv_ns,
                host_submit_tsc,
                rtt_ns,
            }
        }
        LcPattern::C => {
            return Err("Pattern C uses the pipelined driver path".to_string());
        }
    };
    Ok(sample)
}

fn validate_reply_id(pattern: LcPattern, expected: u32, actual: u32) -> Result<(), String> {
    if expected == actual {
        Ok(())
    } else {
        Err(format!(
            "reply id mismatch for {:?}: sent request_id={} but reply echoed {}",
            pattern, expected, actual
        ))
    }
}

/// Build a `WorkloadMetric` from a sample. TSC field mapping is the
/// contract shared with `lc_pattern_a_driver` (Pattern A) and `lc_pattern_b_driver`
/// (Pattern B); see the module-level doc for the full mapping table.
///
/// `rtt_ns` is taken directly from `sample.rtt_ns` (host-wall-clock,
/// measured in `send_request_on_stream`). It is NOT re-derived here to
/// ensure it stays in the host-wall-clock domain.
fn build_workload_metric(pattern: LcPattern, sample: &RequestSample) -> WorkloadMetric {
    match pattern {
        LcPattern::A => WorkloadMetric {
            target: String::from("lc_a"),
            query_id: sample.request_id,
            rtt_ns: sample.rtt_ns,
            submit_tsc: sample.host_submit_tsc,
            exec_start_tsc: sample.accept_tsc,
            exec_end_tsc: sample.compute_end_tsc,
            reply_tsc: sample.reply_done_tsc,
        },
        LcPattern::B => WorkloadMetric {
            target: String::from("lc_b"),
            query_id: sample.request_id,
            rtt_ns: sample.rtt_ns,
            // Pattern-B mapping:
            // submit_tsc     = enqueue_tsc      (stored in sample.accept_tsc)
            // exec_start_tsc = dequeue_tsc      (stored in sample.compute_start_tsc)
            // exec_end_tsc   = compute_end_tsc  (stored in sample.compute_end_tsc)
            // reply_tsc      = reply_done_tsc
            submit_tsc: sample.accept_tsc,
            exec_start_tsc: sample.compute_start_tsc,
            exec_end_tsc: sample.compute_end_tsc,
            reply_tsc: sample.reply_done_tsc,
        },
        LcPattern::C => WorkloadMetric {
            target: String::from("lc_c"),
            query_id: sample.request_id,
            rtt_ns: sample.rtt_ns,
            submit_tsc: sample.host_submit_tsc,
            exec_start_tsc: sample.accept_tsc,
            exec_end_tsc: sample.compute_end_tsc,
            reply_tsc: sample.reply_done_tsc,
        },
    }
}

/// Best-effort read of the host TSC. Scoped to x86_64; fallback on
/// other archs returns 0 so builds still link (the scenario runner
/// targets x86_64 only).
#[inline]
fn read_host_tsc() -> u64 {
    #[cfg(target_arch = "x86_64")]
    unsafe {
        core::arch::x86_64::_rdtsc()
    }
    #[cfg(not(target_arch = "x86_64"))]
    {
        0
    }
}

/// Send the shutdown sentinel (`iterations == 0`) so the guest accept
/// loop breaks and FluxOS returns cleanly. Uses its own one-shot TCP
/// connection (separate from any driver-thread persistent stream).
/// Best-effort — the guest may have already exited if the scenario
/// outran its MAX_REQUESTS cap.
fn send_shutdown_sentinel(host: &str, ports: &[u16]) -> Result<(), String> {
    fn send_one(host: &str, ports: &[u16], timeout: Duration) -> Result<(), String> {
        let mut stream = connect_any_with_timeout(host, ports, timeout)?;
        stream
            .set_write_timeout(Some(Duration::from_secs(5)))
            .map_err(|e| format!("set_write_timeout: {e}"))?;
        let mut header = [0u8; REQUEST_HEADER_LEN];
        // iterations = 0, request_id sentinel for visibility in guest logs.
        header[4..8].copy_from_slice(&SHUTDOWN_REQUEST_ID.to_le_bytes());
        let _ = stream.write_all(&header);
        let _ = stream.flush();
        drop(stream);
        Ok(())
    }

    send_one(host, ports, Duration::from_secs(2))?;
    // The first sentinel sets the guest shutdown flag in a reader uThread.
    // A second best-effort connection wakes the accept loop if it re-entered
    // accept after that flag became visible.
    thread::sleep(Duration::from_millis(20));
    let _ = send_one(host, ports, Duration::from_millis(250));
    Ok(())
}

/// True if the driver should break out of its main loop. Either the
/// scenario stop flag has been raised or the deadline has passed.
#[inline]
fn should_stop(ctx: &WorkloadContext, deadline: Instant) -> bool {
    ctx.stop_flag.load(Ordering::Relaxed) || Instant::now() >= deadline
}

/// Sleep for up to `dur`, waking periodically to observe the stop flag
/// or deadline. Guarantees sub-100ms shutdown-response regardless of
/// the requested gap, matching the trait's ≤2s contract.
fn sleep_with_flag(dur: Duration, ctx: &WorkloadContext, deadline: Instant) {
    let max_tick = Duration::from_millis(50);
    let wake = Instant::now() + dur;
    while Instant::now() < wake {
        if should_stop(ctx, deadline) {
            return;
        }
        let remaining = wake.saturating_duration_since(Instant::now());
        let tick = remaining.min(max_tick);
        if tick.is_zero() {
            break;
        }
        thread::sleep(tick);
    }
}

/// Idle wait when the orchestrator skipped VM creation (guest binary
/// missing). Matches the `NoopWorkload` shutdown cadence.
fn drain_idle(ctx: &WorkloadContext) -> Result<(), WorkloadError> {
    let Some(anchor) = ctx.wait_for_phase_start() else {
        return Ok(());
    };
    let deadline = anchor.instant + ctx.duration;
    while !should_stop(ctx, deadline) {
        thread::sleep(Duration::from_millis(50));
    }
    eprintln!(
        "[lc] vm={} drained idle (no guest binary)",
        ctx.scenario_vm_id
    );
    Ok(())
}

fn phase_name_for_offset(phase_plan: &EffectivePhasePlan, offset: Duration) -> String {
    let ns = offset.as_nanos().min(u64::MAX as u128) as u64;
    phase_plan
        .phases
        .iter()
        .find(|phase| ns >= phase.start_offset_ns && ns < phase.end_offset_ns)
        .map(|phase| phase.name.clone())
        .unwrap_or_else(|| "<outside>".to_string())
}

fn init_lc_phase_stats(phase_plan: &EffectivePhasePlan, schedule: &[Duration]) -> LcPhaseStats {
    let mut stats = BTreeMap::new();
    for phase in &phase_plan.phases {
        stats.insert(phase.name.clone(), LcPhaseRuntimeStats::default());
    }
    for &offset in schedule {
        let phase_name = phase_name_for_offset(phase_plan, offset);
        let entry = stats.entry(phase_name).or_default();
        entry.scheduled = entry.scheduled.saturating_add(1);
    }
    Arc::new(Mutex::new(stats))
}

fn update_lc_phase_stats(
    phase_stats: &LcPhaseStats,
    phase_name: &str,
    update: impl FnOnce(&mut LcPhaseRuntimeStats),
) {
    let mut stats = phase_stats.lock().unwrap();
    update(stats.entry(phase_name.to_string()).or_default());
}

fn record_lc_phase_sent(phase_stats: &LcPhaseStats, phase_name: &str) {
    update_lc_phase_stats(phase_stats, phase_name, |stats| {
        stats.sent = stats.sent.saturating_add(1);
    });
}

fn record_lc_phase_matched(phase_stats: &LcPhaseStats, phase_name: &str) {
    update_lc_phase_stats(phase_stats, phase_name, |stats| {
        stats.matched = stats.matched.saturating_add(1);
    });
}

fn record_lc_phase_emitted(phase_stats: &LcPhaseStats, phase_name: &str) {
    update_lc_phase_stats(phase_stats, phase_name, |stats| {
        stats.emitted = stats.emitted.saturating_add(1);
    });
}

fn record_lc_phase_sent_matched(phase_stats: &LcPhaseStats, phase_name: &str) {
    update_lc_phase_stats(phase_stats, phase_name, |stats| {
        stats.sent = stats.sent.saturating_add(1);
        stats.matched = stats.matched.saturating_add(1);
    });
}

fn record_lc_late_drop(
    ctx: &WorkloadContext,
    target_offset: Duration,
    total_dropped_late: &std::sync::atomic::AtomicU64,
    late_drops_by_phase: &Mutex<BTreeMap<String, u64>>,
    phase_stats: &LcPhaseStats,
) {
    total_dropped_late.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    let phase_name = phase_name_for_offset(&ctx.phase_plan, target_offset);
    *late_drops_by_phase
        .lock()
        .unwrap()
        .entry(phase_name.clone())
        .or_insert(0) += 1;
    update_lc_phase_stats(phase_stats, &phase_name, |stats| {
        stats.late_dropped = stats.late_dropped.saturating_add(1);
    });
}

fn finalize_lc_phase_stats(phase_stats: &LcPhaseStats) -> BTreeMap<String, LcPhaseSummaryStats> {
    phase_stats
        .lock()
        .unwrap()
        .iter()
        .map(|(phase, stats)| {
            let in_flight = stats.sent.saturating_sub(stats.matched);
            let matched_unemitted = stats.matched.saturating_sub(stats.emitted);
            let unaccounted = stats
                .scheduled
                .saturating_sub(stats.sent.saturating_add(stats.late_dropped));
            (
                phase.clone(),
                LcPhaseSummaryStats {
                    scheduled: stats.scheduled,
                    sent: stats.sent,
                    matched: stats.matched,
                    emitted: stats.emitted,
                    late_dropped: stats.late_dropped,
                    in_flight,
                    matched_unemitted,
                    unaccounted,
                },
            )
        })
        .collect()
}

fn write_lc_driver_summary(
    ctx: &WorkloadContext,
    pattern: LcPattern,
    scheduled: usize,
    emitted: u64,
    dropped_late: u64,
    late_dropped_by_phase: &BTreeMap<String, u64>,
    phase_stats: &BTreeMap<String, LcPhaseSummaryStats>,
    extra: Option<serde_json::Value>,
) -> std::io::Result<()> {
    let raw_dir = ctx.snapshot_dir.join("raw");
    fs::create_dir_all(&raw_dir)?;
    let mut value = serde_json::json!({
        "schema_version": 1,
        "kind": "lc_driver_summary",
        "scenario_vm_id": ctx.scenario_vm_id,
        "pattern": match pattern {
            LcPattern::A => "a",
            LcPattern::B => "b",
            LcPattern::C => "c",
        },
        "scheduled": scheduled,
        "emitted": emitted,
        "dropped_late": dropped_late,
        "late_dropped_by_phase": late_dropped_by_phase,
        "phase_stats": phase_stats,
    });
    if let Some(extra) = extra
        && let (Some(object), Some(extra_object)) = (value.as_object_mut(), extra.as_object())
    {
        for (key, value) in extra_object {
            object.insert(key.clone(), value.clone());
        }
    }
    let path = raw_dir.join(format!("lc-driver-summary-{}.json", ctx.scenario_vm_id));
    let bytes = serde_json::to_vec_pretty(&value).map_err(std::io::Error::other)?;
    fs::write(path, bytes)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn step_workload(driver_concurrency: u32) -> LcWorkload {
        LcWorkload {
            pattern: LcPattern::A,
            load: LoadShape::StepFunction {
                rate_low_qps: 10.0,
                rate_high_qps: 40.0,
                t_low_pre_s: 2,
                t_burst_s: 1,
                t_low_post_s: 2,
                t_tail_s: 0,
                seed: 7,
            },
            iterations_per_request: DEFAULT_ITERATIONS_PER_REQUEST,
            driver_concurrency,
            pipeline_window_per_connection: 16,
        }
    }

    #[test]
    fn step_schedule_counts_total_qps_once() {
        let workload = step_workload(8);
        let plan = workload.load.effective_phase_plan(5);
        let schedule = workload.build_request_schedule(&plan, Duration::from_secs(5));

        assert_eq!(
            schedule.len(),
            80,
            "schedule should be 2s*10 + 1s*40 + 2s*10 total requests, not multiplied by drivers"
        );
        assert_eq!(
            schedule
                .iter()
                .filter(|t| **t < Duration::from_secs(2))
                .count(),
            20
        );
        assert_eq!(
            schedule
                .iter()
                .filter(|t| **t >= Duration::from_secs(2) && **t < Duration::from_secs(3))
                .count(),
            40
        );
        assert_eq!(
            schedule
                .iter()
                .filter(|t| **t >= Duration::from_secs(3) && **t < Duration::from_secs(5))
                .count(),
            20
        );
    }

    #[test]
    fn phased_schedule_includes_warmup_before_measured_requests() {
        let workload = LcWorkload {
            pattern: LcPattern::A,
            load: LoadShape::PhasedStepFunction {
                seed: 9,
                phases: vec![
                    crate::config::LoadPhase {
                        name: "warmup".into(),
                        duration_s: 1,
                        rate_qps: 10.0,
                        measured: false,
                        lc_pressure: false,
                    },
                    crate::config::LoadPhase {
                        name: "measured".into(),
                        duration_s: 2,
                        rate_qps: 20.0,
                        measured: true,
                        lc_pressure: true,
                    },
                ],
            },
            iterations_per_request: DEFAULT_ITERATIONS_PER_REQUEST,
            driver_concurrency: 2,
            pipeline_window_per_connection: 16,
        };
        let plan = workload.load.effective_phase_plan(3);
        let schedule = workload.build_request_schedule(&plan, Duration::from_secs(3));

        assert_eq!(schedule.len(), 50);
        assert_eq!(
            schedule
                .iter()
                .filter(|t| **t < Duration::from_secs(1))
                .count(),
            10
        );
        assert_eq!(
            schedule
                .iter()
                .filter(|t| **t >= Duration::from_secs(1))
                .count(),
            40
        );
    }

    #[test]
    fn phased_schedule_skips_zero_rate_drain_phases() {
        let workload = LcWorkload {
            pattern: LcPattern::A,
            load: LoadShape::PhasedStepFunction {
                seed: 11,
                phases: vec![
                    crate::config::LoadPhase {
                        name: "prime".into(),
                        duration_s: 1,
                        rate_qps: 10.0,
                        measured: false,
                        lc_pressure: false,
                    },
                    crate::config::LoadPhase {
                        name: "drain".into(),
                        duration_s: 1,
                        rate_qps: 0.0,
                        measured: false,
                        lc_pressure: false,
                    },
                    crate::config::LoadPhase {
                        name: "measure".into(),
                        duration_s: 1,
                        rate_qps: 20.0,
                        measured: true,
                        lc_pressure: true,
                    },
                ],
            },
            iterations_per_request: DEFAULT_ITERATIONS_PER_REQUEST,
            driver_concurrency: 2,
            pipeline_window_per_connection: 16,
        };
        let plan = workload.load.effective_phase_plan(3);
        let schedule = workload.build_request_schedule(&plan, Duration::from_secs(3));

        assert_eq!(schedule.len(), 30);
        assert_eq!(
            schedule
                .iter()
                .filter(|t| **t >= Duration::from_secs(1) && **t < Duration::from_secs(2))
                .count(),
            0
        );
        assert_eq!(
            schedule
                .iter()
                .filter(|t| **t >= Duration::from_secs(2))
                .count(),
            20
        );
    }

    #[test]
    fn partition_schedule_covers_each_request_once() {
        let schedule: Vec<Duration> = (0..17).map(Duration::from_millis).collect();
        let partitions = partition_request_schedule(&schedule, 4);

        assert_eq!(partitions.len(), 4);
        let total: usize = partitions.iter().map(Vec::len).sum();
        assert_eq!(total, schedule.len());

        let mut request_ids: Vec<u32> = partitions
            .iter()
            .flat_map(|partition| partition.iter().map(|(id, _)| *id))
            .collect();
        request_ids.sort_unstable();
        assert_eq!(request_ids, (1..=17).collect::<Vec<_>>());
    }

    #[test]
    fn compute_us_uses_tsc_mhz_iteration_scale() {
        assert_eq!(
            iterations_for_compute_us(1_000, 2_384),
            2_384_000,
            "1000us should become about one millisecond of cycles, not the stale 300k iterations"
        );
        assert_eq!(
            iterations_for_compute_us(0, 2_384),
            DEFAULT_ITERATIONS_PER_REQUEST,
            "compute_us=0 preserves legacy smoke-test behavior"
        );
    }

    #[test]
    fn tsc_hz_maps_to_iterations_per_microsecond() {
        assert_eq!(iterations_per_us_from_tsc_hz(2_412_762_000), Some(2_413));
        assert_eq!(iterations_per_us_from_tsc_hz(0), None);
    }

    #[test]
    fn reply_id_validation_rejects_stale_replies() {
        assert!(validate_reply_id(LcPattern::A, 42, 42).is_ok());
        let err = validate_reply_id(LcPattern::B, 42, 41).unwrap_err();
        assert!(
            err.contains("sent request_id=42") && err.contains("echoed 41"),
            "error should include both ids, got {err}"
        );
    }

    #[test]
    fn pattern_b_metric_uses_compute_end_not_compute_start() {
        let sample = RequestSample {
            request_id: 7,
            accept_tsc: 100,        // enqueue_tsc
            compute_start_tsc: 200, // dequeue_tsc
            compute_end_tsc: 400,   // compute_end_tsc
            reply_done_tsc: 500,
            host_submit_ns: 0,
            host_reply_recv_ns: 0,
            host_submit_tsc: 0,
            rtt_ns: 1234,
        };

        let metric = build_workload_metric(LcPattern::B, &sample);
        assert_eq!(metric.submit_tsc, 100);
        assert_eq!(metric.exec_start_tsc, 200);
        assert_eq!(metric.exec_end_tsc, 400);
        assert_eq!(metric.reply_tsc, 500);
    }

    #[test]
    fn pattern_c_metric_uses_host_submit_and_worker_start() {
        let sample = RequestSample {
            request_id: 9,
            accept_tsc: 120,
            compute_start_tsc: 130,
            compute_end_tsc: 260,
            reply_done_tsc: 300,
            host_submit_ns: 0,
            host_reply_recv_ns: 0,
            host_submit_tsc: 77,
            rtt_ns: 4567,
        };

        let metric = build_workload_metric(LcPattern::C, &sample);
        assert_eq!(metric.target, "lc_c");
        assert_eq!(metric.submit_tsc, 77);
        assert_eq!(metric.exec_start_tsc, 120);
        assert_eq!(metric.exec_end_tsc, 260);
        assert_eq!(metric.reply_tsc, 300);
    }

    #[test]
    fn cap_phase_counts_preserves_total_cap() {
        let counts = cap_phase_counts(&[10, 30, 10, 0], 17);
        assert_eq!(counts.iter().sum::<usize>(), 17);
        assert!(
            counts[1] > counts[0],
            "high phase should retain dominant share"
        );
    }
}
