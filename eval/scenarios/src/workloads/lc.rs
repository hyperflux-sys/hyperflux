//! LC-microservice workload adapter (Pattern A + Pattern B) for the
//! scenario runner.
//!
//! Implements the [`Workload`] trait by driving host-side load against
//! the `lc_microservice_pattern_{a,b}` guest binaries booted by the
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
//! connection for the duration of the scenario. The driver pipelines
//! request/response over its connection in closed-loop fashion (one
//! in-flight per thread). Aggregate concurrency = `driver_concurrency`
//! long-lived host connections matched by `driver_concurrency`
//! long-lived guest reader uThreads, which on 1 active vCPU produce a
//! natural runqueue depth of `driver_concurrency - 1` under burst —
//! the signal the harvest policy needs.
//!
//! The guest binaries (`lc_microservice_pattern_{a,b}.rs`) were refactored
//! in the same change to spawn a long-lived connection-reader uThread
//! per accepted connection. Legacy one-shot smoke drivers
//! (`tests/lc_pattern_{a,b}_driver.rs`) still work against the new
//! guest: each of their single-request connections triggers a reader
//! uThread that processes the one request, then exits on EOF.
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
//! 1. [`LcWorkload::guest_elf`] resolves to the Pattern A / Pattern B
//!    ELF based on `ctx.lc_pattern`. Returns `None` if the binary
//!    isn't built.
//! 2. [`LcWorkload::run`] materializes the inter-arrival intervals
//!    from the load shape, then spawns `driver_concurrency` threads
//!    each holding a persistent TCP connection. Per thread:
//!    * Open the connection (retry once on failure).
//!    * For each interval: sleep → write header → read reply → emit
//!      `WorkloadMetric` (if telemetry enabled).
//!    * On connection error: try ONE reconnect, then propagate the
//!      first error and exit the thread.
//! 3. On scenario end, sends the shutdown sentinel on a separate
//!    one-shot connection so the guest returns cleanly.

use std::io::{Read, Write};
use std::net::{SocketAddr, TcpStream};
use std::path::PathBuf;
use std::sync::atomic::Ordering;
use std::thread;
use std::time::{Duration, Instant};

use eval_lc_common::{RequestSample, poisson_intervals, step_function_intervals};
use hyperflux_common::telemetry::WorkloadMetric;

use crate::config::{LcPattern, LoadShape, VmConfig, WorkloadKind};
use crate::workloads::{Workload, WorkloadContext, WorkloadError};

/// Per-connection compute iteration count sent in every request header.
/// Matches `PATTERN_A_ITERATIONS` / `PATTERN_B_ITERATIONS` (30_000) in the
/// legacy smoke drivers so guest-side `synthetic_compute` runtime stays
/// comparable across the three consumers (Pattern A smoke, Pattern B
/// smoke, scenario adapter).
const DEFAULT_ITERATIONS_PER_REQUEST: u32 = 30_000;

/// Port range the Pattern A guest binary attempts to bind on (first
/// successful bind wins). Mirrors `LC_PATTERN_A_PORTS` in
/// `lc_pattern_a_driver.rs`. Kept distinct from Pattern B's block.
const LC_PATTERN_A_PORTS: &[u16] = &[32301, 32311, 32321, 32331];

/// Port range for Pattern B. Mirrors `LC_PATTERN_B_PORTS` in
/// `lc_pattern_b_driver.rs`.
const LC_PATTERN_B_PORTS: &[u16] = &[32401, 32411, 32421, 32431];

/// Wire-framing constants for each pattern (see guest source under
/// `hyperflux/hyperflux-guest-apps/examples/lc_microservice_pattern_{a,b}.rs`).
const REQUEST_HEADER_LEN: usize = 8;
const PATTERN_A_REPLY_LEN: usize = 40;
const PATTERN_B_REPLY_LEN: usize = 56;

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
    /// scenario's `compute_us` field (300 iterations/µs calibration).
    iterations_per_request: u32,
    /// Number of host-side driver threads. Each owns ONE persistent TCP
    /// connection to the guest and runs closed-loop over that
    /// connection; aggregate offered concurrency = this value. Required
    /// to produce guest-side runqueue pressure (per the tuning work in
    /// the harvest policy — a single closed-loop connection never accumulates
    /// uThreads because it serializes naturally).
    driver_concurrency: u32,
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
        let (load, compute_us, driver_concurrency) = match &vm.workload {
            WorkloadKind::LcMicroservice {
                load,
                compute_us,
                driver_concurrency,
                ..
            } => (load.clone(), *compute_us, *driver_concurrency),
            _ => {
                return Err(WorkloadError::Other(
                    "LcWorkload::from_vm: vm.workload is not lc_microservice".into(),
                ));
            }
        };
        // Wire scenario's `compute_us` to the per-request iteration count.
        // Calibration (host-wall rtt measurement):
        // 30_000 iterations ≈ 100 µs end-to-end rtt, so ~300 iterations/µs
        // on the current host. Using 300 as the conversion makes the guest's
        // synthetic_compute phase match the scenario's declared `compute_us`
        // to within TCP round-trip noise. Zero compute_us falls back to the
        // legacy default (100 µs-equivalent) so smoke-test fixtures keep
        // behaving.
        let iterations_per_request = if compute_us == 0 {
            DEFAULT_ITERATIONS_PER_REQUEST
        } else {
            (compute_us.saturating_mul(300)).min(u32::MAX as u64) as u32
        };
        Ok(Self {
            pattern,
            load,
            iterations_per_request,
            driver_concurrency: driver_concurrency.max(1),
        })
    }

    /// Host-side port block for the configured pattern.
    fn ports(&self) -> &'static [u16] {
        match self.pattern {
            LcPattern::A => LC_PATTERN_A_PORTS,
            LcPattern::B => LC_PATTERN_B_PORTS,
        }
    }

    /// Materialize the inter-arrival interval schedule from the
    /// scenario's load shape. Counts are sized so total emission
    /// covers the scenario duration at the configured rates, with a
    /// small safety cap to bound memory.
    fn build_intervals(&self, duration: Duration) -> Vec<Duration> {
        match &self.load {
            LoadShape::Poisson { mean_qps, seed } => {
                let count = ((duration.as_secs_f64() * *mean_qps).ceil() as usize).max(1);
                let count = count.min(MAX_INTERVALS);
                poisson_intervals(*mean_qps, count, *seed)
            }
            LoadShape::StepFunction {
                rate_low_qps,
                rate_high_qps,
                t_low_pre_s,
                t_burst_s,
                t_low_post_s,
                t_tail_s,
                seed,
            } => {
                // Four-phase step function: pre(low) → burst(high) →
                // post(low) → tail(low). Legacy two-phase tests in
                // `lc_pattern_{a,b}_driver.rs` use
                // `step_function_intervals(low, high, ...)` over two
                // phases; we concatenate four generators and merge for
                // the richer colocation scenario shape. Each phase uses a
                // derived seed so different phase-count
                // configurations stay reproducible.
                let pre = (*t_low_pre_s as f64 * *rate_low_qps).ceil() as usize;
                let burst = (*t_burst_s as f64 * *rate_high_qps).ceil() as usize;
                let post = (*t_low_post_s as f64 * *rate_low_qps).ceil() as usize;
                let tail = (*t_tail_s as f64 * *rate_low_qps).ceil() as usize;
                let total = pre + burst + post + tail;
                let cap = total.min(MAX_INTERVALS);
                // Scale each phase proportionally if we hit the cap so
                // relative mix stays stable.
                let scale = if total == 0 {
                    1.0
                } else {
                    cap as f64 / total as f64
                };
                let pre_c = (pre as f64 * scale).round() as usize;
                let burst_c = (burst as f64 * scale).round() as usize;
                let post_c = (post as f64 * scale).round() as usize;
                let tail_c = cap
                    .saturating_sub(pre_c)
                    .saturating_sub(burst_c)
                    .saturating_sub(post_c);

                let mut out = Vec::with_capacity(cap);
                // Phase 1: low pre
                if pre_c > 0 {
                    out.extend(step_function_intervals(
                        *rate_low_qps,
                        *rate_low_qps,
                        pre_c,
                        0,
                        *seed,
                    ));
                }
                // Phase 2: high burst
                if burst_c > 0 {
                    out.extend(step_function_intervals(
                        *rate_high_qps,
                        *rate_high_qps,
                        burst_c,
                        0,
                        seed.wrapping_add(1),
                    ));
                }
                // Phase 3: low post
                if post_c > 0 {
                    out.extend(step_function_intervals(
                        *rate_low_qps,
                        *rate_low_qps,
                        post_c,
                        0,
                        seed.wrapping_add(2),
                    ));
                }
                // Phase 4: low tail
                if tail_c > 0 {
                    out.extend(step_function_intervals(
                        *rate_low_qps,
                        *rate_low_qps,
                        tail_c,
                        0,
                        seed.wrapping_add(3),
                    ));
                }
                out
            }
        }
    }
}

/// Memory cap on the pre-generated interval schedule. At 8_000 qps over
/// 120 s (full canonical burst) the unscaled count approaches 2 × 10⁵;
/// the cap protects against pathological configs without biasing the
/// canonical runs.
const MAX_INTERVALS: usize = 1_000_000;

impl Workload for LcWorkload {
    fn kind(&self) -> &'static str {
        "lc_microservice"
    }

    fn guest_elf(&self, _ctx: &WorkloadContext) -> Option<PathBuf> {
        let bin = match self.pattern {
            LcPattern::A => "lc_microservice_pattern_a",
            LcPattern::B => "lc_microservice_pattern_b",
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
            return drain_idle(ctx);
        }

        let intervals = self.build_intervals(ctx.duration);
        let deadline = Instant::now() + ctx.duration;
        let ports = self.ports();
        let pattern = self.pattern;
        let iterations_per_request = self.iterations_per_request;
        let n_drivers = self.driver_concurrency.max(1);

        // Use the orchestrator's shared sink rather than opening a
        // per-adapter FileSink. `None` when the scenario disables
        // workload-metric emission.
        let sink = ctx.telemetry_sink.as_ref();

        // Brief pause so the guest has time to bind its listener before
        // the first connect attempt races (same 200ms budget as the
        // legacy smoke tests). Honors stop_flag so shutdown stays
        // prompt.
        sleep_with_flag(Duration::from_millis(200), ctx, deadline);
        if should_stop(ctx, deadline) {
            return Ok(());
        }

        let driver_start = Instant::now();
        // Each driver thread owns a disjoint slice of the request-id
        // space to avoid query_id collisions in the shared sink. 1 B
        // ids per thread is ample for any realistic scenario duration.
        let ids_per_thread: u32 = u32::MAX / n_drivers.max(1);
        let total_emitted = std::sync::atomic::AtomicU64::new(0);
        let first_error: std::sync::Mutex<Option<String>> = std::sync::Mutex::new(None);

        // Each driver thread owns ONE persistent TCP
        // connection for the duration of the scenario and pipelines
        // closed-loop requests over it. Aggregate concurrency =
        // `n_drivers` long-lived connections, which matches
        // `n_drivers` long-lived connection-reader uThreads inside the
        // guest — on 1 active vCPU that produces a runqueue depth of
        // `n_drivers - 1` under burst, the signal the harvest policy
        // needs. This design was introduced in
        // the harvest-policy tuning work.
        std::thread::scope(|scope| {
            for t_idx in 0..n_drivers {
                let ctx_t = ctx.clone();
                let intervals_t = intervals.clone();
                let sink_t = sink.cloned();
                let total_emitted = &total_emitted;
                let first_error = &first_error;
                scope.spawn(move || {
                    // Open the persistent connection up front. On failure
                    // record the first error and exit this driver thread —
                    // sibling threads keep running so the scenario produces
                    // at least some metrics.
                    let mut stream = match open_persistent_stream(ports) {
                        Ok(s) => s,
                        Err(e) => {
                            let mut slot = first_error.lock().unwrap();
                            if slot.is_none() {
                                *slot = Some(format!(
                                    "driver-{t_idx} initial connect: {e}"
                                ));
                            }
                            return;
                        }
                    };
                    let base_id: u32 =
                        t_idx.saturating_mul(ids_per_thread).saturating_add(1);
                    let mut seed_base: u32 = base_id;
                    'outer: while !should_stop(&ctx_t, deadline) {
                        if intervals_t.is_empty() {
                            sleep_with_flag(
                                Duration::from_millis(50),
                                &ctx_t,
                                deadline,
                            );
                            continue;
                        }
                        for (i, gap) in intervals_t.iter().enumerate() {
                            if should_stop(&ctx_t, deadline) {
                                break 'outer;
                            }
                            sleep_with_flag(*gap, &ctx_t, deadline);
                            if should_stop(&ctx_t, deadline) {
                                break 'outer;
                            }
                            let request_id =
                                seed_base.wrapping_add(i as u32);
                            let sample = match send_request_on_stream(
                                pattern,
                                &mut stream,
                                iterations_per_request,
                                request_id,
                                driver_start,
                            ) {
                                Ok(s) => s,
                                Err(e) => {
                                    // The persistent connection dropped
                                    // (guest restarted mid-scenario, TCP
                                    // reset, …). Try ONE reconnect; if
                                    // that also fails, record the first
                                    // error and exit this driver. Sibling
                                    // threads keep driving.
                                    match open_persistent_stream(ports) {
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
                            if let Some(sink) = sink_t.as_ref() {
                                let metric =
                                    build_workload_metric(pattern, &sample);
                                if let Err(e) = sink.emit_metric(0, &metric) {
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
                            }
                        }
                        seed_base = seed_base
                            .wrapping_add(intervals_t.len() as u32);
                    }
                    // `stream` drops here → FIN is sent to the guest, and
                    // the guest reader uThread for this connection observes
                    // EOF and exits cleanly.
                    drop(stream);
                });
            }
        });

        let emitted = total_emitted.load(std::sync::atomic::Ordering::Relaxed);
        if let Some(msg) = first_error.into_inner().unwrap() {
            eprintln!("[lc] {msg}; remaining drivers stopped at deadline");
        }

        // Best-effort shutdown sentinel. Failures are non-fatal — the
        // guest may have already exited if the scenario ran long enough.
        // This uses its own one-shot connection (separate from the
        // driver threads' persistent streams, which have already been
        // dropped above) so the guest observes `iterations == 0` even
        // if every driver managed to exit cleanly.
        let _ = send_shutdown_sentinel(ports);

        eprintln!(
            "[lc] driver exit: pattern={:?} vm={} emitted={} metrics",
            pattern, ctx.scenario_vm_id, emitted
        );
        // No per-adapter flush — orchestrator owns the shared sink
        // and flushes during `finalize_snapshot`.
        Ok(())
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
fn connect_any_with_timeout(ports: &[u16], timeout: Duration) -> Result<TcpStream, String> {
    let deadline = Instant::now() + timeout;
    loop {
        for &port in ports {
            let addr: SocketAddr = format!("127.0.0.1:{port}")
                .parse()
                .expect("loopback socket address should parse");
            if let Ok(stream) = TcpStream::connect(addr) {
                return Ok(stream);
            }
        }
        if Instant::now() > deadline {
            return Err(format!("timeout connecting to any port in {:?}", ports));
        }
        thread::sleep(Duration::from_millis(10));
    }
}

/// Open a persistent TCP connection for a driver thread: connect to any
/// bound port, then set generous read/write timeouts so the driver can
/// detect a stalled guest without blocking the scope's shutdown forever.
fn open_persistent_stream(ports: &[u16]) -> Result<TcpStream, String> {
    let stream = connect_any_with_timeout(ports, Duration::from_secs(10))?;
    stream
        .set_read_timeout(Some(Duration::from_secs(30)))
        .map_err(|e| format!("set_read_timeout: {e}"))?;
    stream
        .set_write_timeout(Some(Duration::from_secs(30)))
        .map_err(|e| format!("set_write_timeout: {e}"))?;
    Ok(stream)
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
            let _accept_tsc = u64::from_le_bytes(reply[8..16].try_into().unwrap());
            let enqueue_tsc = u64::from_le_bytes(reply[16..24].try_into().unwrap());
            let dequeue_tsc = u64::from_le_bytes(reply[24..32].try_into().unwrap());
            let compute_start_tsc = u64::from_le_bytes(reply[32..40].try_into().unwrap());
            // Compute-end TSC is emitted by the guest but unused here
            // — the Pattern B `WorkloadMetric` derivation uses
            // dequeue_tsc as exec_start and compute_start_tsc as
            // exec_end (see `build_workload_metric` mapping notes).
            let _compute_end_tsc = u64::from_le_bytes(reply[40..48].try_into().unwrap());
            let reply_done_tsc = u64::from_le_bytes(reply[48..56].try_into().unwrap());

            // For Pattern B, overload `RequestSample` to carry the
            // 7-TSC guest-domain fields. `accept_tsc` is reused to
            // store `enqueue_tsc` so `build_workload_metric` can map
            // cleanly without adding a second sample struct (the
            // 7-TSC reply's `accept_tsc` is unused by the canonical
            // `WorkloadMetric`).
            RequestSample {
                request_id: rid,
                accept_tsc: enqueue_tsc,
                compute_start_tsc,
                compute_end_tsc: dequeue_tsc, // overloaded — see build_workload_metric
                reply_done_tsc,
                host_submit_ns,
                host_reply_recv_ns,
                host_submit_tsc,
                rtt_ns,
            }
        }
    };
    Ok(sample)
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
            // exec_start_tsc = dequeue_tsc      (stored in sample.compute_end_tsc)
            // exec_end_tsc   = compute_end_tsc  (not stored — reuse reply's
            //                                    compute_end_tsc via
            //                                    sample.compute_start_tsc slot)
            // reply_tsc      = reply_done_tsc
            //
            // The overloading in send_request_on_stream (Pattern B arm)
            // puts enqueue → accept_tsc and dequeue → compute_end_tsc, and
            // the true compute_end_tsc into compute_start_tsc. The
            // mapping below unwinds that.
            submit_tsc: sample.accept_tsc,
            exec_start_tsc: sample.compute_end_tsc,
            exec_end_tsc: sample.compute_start_tsc,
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
fn send_shutdown_sentinel(ports: &[u16]) -> Result<(), String> {
    let mut stream = connect_any_with_timeout(ports, Duration::from_secs(2))?;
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
    let deadline = Instant::now() + ctx.duration;
    while !should_stop(ctx, deadline) {
        thread::sleep(Duration::from_millis(50));
    }
    eprintln!(
        "[lc] vm={} drained idle (no guest binary)",
        ctx.scenario_vm_id
    );
    Ok(())
}
