use std::collections::{BTreeMap, VecDeque};
use std::fs::{self, File};
use std::io::{BufWriter, Write};
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Condvar, Mutex};
use std::thread;
use std::time::{Duration, Instant};

use hyperflux_common::telemetry::{WorkloadMetric, WorkloadMetricSink};
use memcached_common::protocol::Status;
use memcached_common::workload::{
    OperationGenerator, OperationKind, RateSpan, WorkloadProfile, XorShift64,
    count_unsent_arrivals, default_zipf_theta, key_for_id, poisson_interval, value_for_key,
    warmup_key_count,
};
use memcached_common::{DEFAULT_KEYSPACE, DEFAULT_SEED, DEFAULT_VALUE_BYTES};

use crate::client::{ClientResponse, MemcachedClient, read_response_from};

pub const TELEMETRY_TARGET: &str = "memcached_lc";
const MAX_SCHEDULE_LAG: Duration = Duration::from_millis(20);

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
    pub profile: WorkloadProfile,
    pub keyspace: u64,
    pub value_bytes: usize,
    pub cache_mb: usize,
    pub connections: usize,
    pub local_port_base: Option<u16>,
    pub pipeline_window: usize,
    pub rate_rps: f64,
    pub rate_phases: Vec<RatePhase>,
    pub duration: Duration,
    pub warmup_ops: u64,
    pub seed: u64,
    pub backend_label: String,
    pub out_dir: PathBuf,
    pub server_tsc_khz: Option<u64>,
}

impl Default for DriverConfig {
    fn default() -> Self {
        Self {
            addr: "127.0.0.1:11211".to_string(),
            profile: WorkloadProfile::YcsbB,
            keyspace: DEFAULT_KEYSPACE,
            value_bytes: DEFAULT_VALUE_BYTES,
            cache_mb: 64,
            connections: 8,
            local_port_base: None,
            pipeline_window: 1,
            rate_rps: 10_000.0,
            rate_phases: Vec::new(),
            duration: Duration::from_secs(10),
            warmup_ops: 0,
            seed: DEFAULT_SEED,
            backend_label: "linux".to_string(),
            out_dir: PathBuf::from("results/memcached"),
            server_tsc_khz: None,
        }
    }
}

#[derive(Debug, Clone)]
pub struct LatencyRecord {
    pub request_id: u64,
    pub op: OperationKind,
    pub key_id: u64,
    pub submit_ns: u128,
    pub wire_submit_ns: u128,
    pub complete_ns: u128,
    pub rtt_ns: u64,
    pub pipeline_wait_ns: u64,
    pub wire_rtt_ns: u64,
    pub server_rx_ready_tsc: u64,
    pub server_recv_done_tsc: u64,
    pub server_exec_start_tsc: u64,
    pub server_exec_end_tsc: u64,
    pub server_reply_start_tsc: u64,
    pub server_rx_ready_to_reply_start_cycles: u64,
    pub server_recv_to_reply_start_cycles: u64,
    pub server_exec_cycles: u64,
    pub status: Status,
    pub bytes: usize,
    /// When the schedule wanted the request sent. `submit_ns` is when the sender
    /// got to it, which is later if earlier requests held it up.
    pub scheduled_ns: u128,
    pub scheduled_latency_ns: u64,
}

#[derive(Debug, Clone)]
struct PendingOperation {
    request_id: u64,
    op: OperationKind,
    key_id: u64,
    scheduled_at: Instant,
    submit_at: Instant,
    submit_tsc: u64,
    wire_submit_at: Instant,
}

#[derive(Debug)]
struct ConnectionState {
    pending: VecDeque<PendingOperation>,
    sender_done: bool,
    error: Option<String>,
}

impl ConnectionState {
    fn new(window: usize) -> Self {
        Self {
            pending: VecDeque::with_capacity(window),
            sender_done: false,
            error: None,
        }
    }
}

#[derive(Debug, Default)]
struct RunAccounting {
    scheduled_ops: AtomicU64,
    sent_ops: AtomicU64,
    late_schedule_miss_ops: AtomicU64,
}

#[derive(Clone, Copy, Debug, Default)]
struct RunAccountingSnapshot {
    scheduled_ops: u64,
    sent_ops: u64,
    late_schedule_miss_ops: u64,
    /// Requests that were due but never sent, `late_schedule_miss_ops` included.
    unsent_arrivals: u64,
}

impl RunAccounting {
    fn snapshot(&self, unsent_arrivals: u64) -> RunAccountingSnapshot {
        RunAccountingSnapshot {
            scheduled_ops: self.scheduled_ops.load(Ordering::Relaxed),
            sent_ops: self.sent_ops.load(Ordering::Relaxed),
            late_schedule_miss_ops: self.late_schedule_miss_ops.load(Ordering::Relaxed),
            unsent_arrivals,
        }
    }
}

#[derive(Debug, Clone)]
pub struct RunSummary {
    pub backend_label: String,
    pub profile: WorkloadProfile,
    pub keyspace: u64,
    pub value_bytes: usize,
    pub cache_mb: usize,
    pub seed: u64,
    pub connections: usize,
    pub local_port_base: Option<u16>,
    pub pipeline_window: usize,
    pub rate_rps: f64,
    pub duration_s: f64,
    pub offered_ops: u64,
    pub scheduled_ops: u64,
    pub sent_ops: u64,
    pub total_ops: u64,
    pub missed_schedule_ops: u64,
    pub late_schedule_miss_ops: u64,
    pub incomplete_ops: u64,
    pub schedule_adherence_pct: f64,
    pub completion_ratio_pct: f64,
    pub goodput_pct: f64,
    pub latency_valid: bool,
    pub throughput_ops_s: f64,
    pub errors: u64,
    pub status_counts: BTreeMap<String, u64>,
    pub op_counts: BTreeMap<String, u64>,
    pub p50_ns: u64,
    pub p95_ns: u64,
    pub p99_ns: u64,
    pub p999_ns: u64,
    pub p99_loss_adjusted_ns: Option<u64>,
    pub p999_loss_adjusted_ns: Option<u64>,
    /// Requests that were due, whether or not the driver sent them.
    pub arrivals: u64,
    pub unsent_arrivals: u64,
    /// Latency from the scheduled time over all arrivals. `None` if the percentile
    /// falls on a request that was never answered.
    pub scheduled_p50_ns: Option<u64>,
    pub scheduled_p95_ns: Option<u64>,
    pub scheduled_p99_ns: Option<u64>,
    pub scheduled_p999_ns: Option<u64>,
    pub wire_p50_ns: u64,
    pub wire_p95_ns: u64,
    pub wire_p99_ns: u64,
    pub wire_p999_ns: u64,
    pub pipeline_wait_p50_ns: u64,
    pub pipeline_wait_p95_ns: u64,
    pub pipeline_wait_p99_ns: u64,
    pub pipeline_wait_p999_ns: u64,
    pub server_tsc_khz: Option<u64>,
    pub server_timing_samples: u64,
    pub server_rx_ready_timing_samples: u64,
    pub server_rx_ready_to_reply_start_p50_cycles: u64,
    pub server_rx_ready_to_reply_start_p95_cycles: u64,
    pub server_rx_ready_to_reply_start_p99_cycles: u64,
    pub server_rx_ready_to_reply_start_p999_cycles: u64,
    pub server_recv_to_reply_start_p50_cycles: u64,
    pub server_recv_to_reply_start_p95_cycles: u64,
    pub server_recv_to_reply_start_p99_cycles: u64,
    pub server_recv_to_reply_start_p999_cycles: u64,
    pub server_exec_p50_cycles: u64,
    pub server_exec_p95_cycles: u64,
    pub server_exec_p99_cycles: u64,
    pub server_exec_p999_cycles: u64,
    pub server_recv_to_reply_start_p50_ns: u64,
    pub server_recv_to_reply_start_p95_ns: u64,
    pub server_recv_to_reply_start_p99_ns: u64,
    pub server_recv_to_reply_start_p999_ns: u64,
    pub server_rx_ready_to_reply_start_p50_ns: u64,
    pub server_rx_ready_to_reply_start_p95_ns: u64,
    pub server_rx_ready_to_reply_start_p99_ns: u64,
    pub server_rx_ready_to_reply_start_p999_ns: u64,
    pub server_exec_p50_ns: u64,
    pub server_exec_p95_ns: u64,
    pub server_exec_p99_ns: u64,
    pub server_exec_p999_ns: u64,
}

/// The requests that a connection sent, and those it dropped, per rate phase.
type PhaseCounts = (Vec<u64>, Vec<u64>);

/// A connection, and the source of its requests.
type PreparedClient = (MemcachedClient, OperationGenerator);

pub struct PreparedRun {
    cfg: DriverConfig,
    clients: Vec<PreparedClient>,
    records: Vec<LatencyRecord>,
}

pub fn run_workload(
    cfg: &DriverConfig,
    sink: Option<Arc<dyn WorkloadMetricSink>>,
    stop_flag: Option<Arc<AtomicBool>>,
) -> Result<RunSummary, String> {
    warmup(cfg)?;
    run_measured(cfg, sink, stop_flag)
}

pub fn warmup(cfg: &DriverConfig) -> Result<(), String> {
    validate_config(cfg)?;
    let mut client = MemcachedClient::connect(&cfg.addr, Duration::from_secs(10))
        .map_err(|e| format!("warmup connect {} failed: {e}", cfg.addr))?;
    let count = warmup_key_count(cfg.keyspace, cfg.warmup_ops);
    for i in 0..count {
        let key_id = i % cfg.keyspace;
        let key = key_for_id(key_id);
        let value = value_for_key(key_id, cfg.value_bytes, cfg.seed);
        let rsp = client
            .set(i as u32, &key, &value, 0)
            .map_err(|e| format!("warmup set failed at key_id={key_id}: {e}"))?;
        if rsp.status != Status::NoError {
            return Err(format!(
                "warmup set key_id={key_id} returned {}",
                rsp.status.as_str()
            ));
        }
    }
    let _ = client.noop(0);
    Ok(())
}

pub fn prepare_measured(cfg: &DriverConfig) -> Result<PreparedRun, String> {
    validate_config(cfg)?;
    // Reserve before the caller establishes its measurement origin. Growing a
    // shared recording vector under load can stall otherwise independent readers.
    let mut records = Vec::new();
    records
        .try_reserve_exact(prepared_record_capacity(cfg)?)
        .map_err(|error| format!("reserve latency recording storage failed: {error}"))?;
    fs::create_dir_all(cfg.out_dir.join("raw"))
        .map_err(|e| format!("create output dir {} failed: {e}", cfg.out_dir.display()))?;

    let mut handles = Vec::with_capacity(cfg.connections);
    for thread_idx in 0..cfg.connections {
        let cfg_t = cfg.clone();
        handles.push(thread::spawn(
            move || -> Result<(usize, PreparedClient), String> {
                let local_port = local_port_for_connection(&cfg_t, thread_idx)?;
                let client = MemcachedClient::connect_with_local_port(
                    &cfg_t.addr,
                    Duration::from_secs(10),
                    local_port,
                )
                .map_err(|e| {
                    let binding = local_port
                        .map(|port| format!(" from local port {port}"))
                        .unwrap_or_default();
                    format!("driver connect {}{} failed: {e}", cfg_t.addr, binding)
                })?;
                // Building it takes milliseconds: do it before the clock starts.
                let op_gen = OperationGenerator::new(
                    cfg_t.profile,
                    cfg_t.keyspace,
                    cfg_t.seed ^ (thread_idx as u64 + 1).wrapping_mul(0x9e37_79b9_7f4a_7c15),
                    default_zipf_theta(),
                );
                Ok((thread_idx, (client, op_gen)))
            },
        ));
    }

    let mut clients = Vec::with_capacity(cfg.connections);
    clients.resize_with(cfg.connections, || None);
    for handle in handles {
        match handle.join() {
            Ok(Ok((thread_idx, client))) => clients[thread_idx] = Some(client),
            Ok(Err(e)) => return Err(e),
            Err(_) => return Err("memcached connection thread panicked".to_string()),
        }
    }
    let clients = clients
        .into_iter()
        .enumerate()
        .map(|(thread_idx, client)| {
            client.ok_or_else(|| format!("connection {thread_idx} was not initialized"))
        })
        .collect::<Result<Vec<_>, _>>()?;

    Ok(PreparedRun {
        cfg: cfg.clone(),
        clients,
        records,
    })
}

pub fn run_measured(
    cfg: &DriverConfig,
    sink: Option<Arc<dyn WorkloadMetricSink>>,
    stop_flag: Option<Arc<AtomicBool>>,
) -> Result<RunSummary, String> {
    run_prepared(prepare_measured(cfg)?, sink, stop_flag)
}

pub fn run_prepared(
    prepared: PreparedRun,
    sink: Option<Arc<dyn WorkloadMetricSink>>,
    stop_flag: Option<Arc<AtomicBool>>,
) -> Result<RunSummary, String> {
    let cfg = prepared.cfg;
    let run_start = Instant::now();
    let measured_duration = effective_duration(&cfg);
    let run_deadline = run_start + measured_duration;
    let prepared_capacity = prepared.records.capacity();
    let records = Arc::new(Mutex::new(prepared.records));
    let accounting = Arc::new(RunAccounting::default());
    let next_request_id = Arc::new(AtomicU64::new(1));
    // Audit-only opt-out supports a paired check of instrumentation overhead.
    let collect_phase_accounting = std::env::var("HF_REPETITION_PHASE_ACCOUNTING")
        .map(|value| value != "0")
        .unwrap_or(true);
    let mut handles = Vec::new();
    let cpus = allowed_cpus()?;

    for (thread_idx, (mut client, mut op_gen)) in prepared.clients.into_iter().enumerate() {
        let cpu = cpus[thread_idx % cpus.len()];
        let cfg_t = cfg.clone();
        let records_t = records.clone();
        let accounting_t = accounting.clone();
        let sink_t = sink.clone();
        let stop_t = stop_flag.clone();
        let next_id_t = next_request_id.clone();
        handles.push(thread::spawn(move || -> Result<PhaseCounts, String> {
            // The kernel does not balance threads across isolated CPUs, so
            // unplaced connections would all share the CPU the process
            // started on. The reader thread spawned below inherits this.
            pin_current_thread(cpu)?;
            sleep_precisely()?;
            let mut reader = client
                .try_clone_stream()
                .map_err(|e| format!("clone driver stream failed: {e}"))?;
            reader
                .set_read_timeout(Some(Duration::from_millis(10)))
                .map_err(|e| format!("set driver read timeout failed: {e}"))?;
            let window = cfg_t.pipeline_window.max(1);
            let state = Arc::new((Mutex::new(ConnectionState::new(window)), Condvar::new()));
            let reader_state = state.clone();
            let reader_records = records_t.clone();
            let reader_sink = sink_t.clone();
            let reader_handle = thread::spawn(move || {
                read_connection_responses(
                    thread_idx,
                    &mut reader,
                    reader_state,
                    reader_records,
                    reader_sink,
                    run_start,
                )
            });
            let mut rng = XorShift64::new(cfg_t.seed ^ thread_idx as u64 ^ 0xa5a5_5a5a);
            let mut next_send = run_start;
            let mut current_phase = None;
            // Per-connection counters avoid another shared atomic on each request.
            let mut phase_sent = vec![0u64; cfg_t.rate_phases.len().max(1)];
            let spans = connection_rate_spans(&cfg_t);
            // The requests that the sender drops to catch up with the schedule. They
            // have their own generator, so that counting them does not change the
            // requests that are sent.
            let mut phase_unsent = vec![0u64; spans.len()];
            let mut unsent_rng = XorShift64::new(cfg_t.seed ^ thread_idx as u64 ^ 0x5a5a_a5a5);
            let mut count_unsent = |from: Instant, until: Instant, counts: &mut [u64]| {
                count_unsent_arrivals(
                    &spans,
                    nanos(from.duration_since(run_start)),
                    nanos(until.duration_since(run_start)),
                    &mut unsent_rng,
                    counts,
                );
            };

            loop {
                if Instant::now() >= run_deadline {
                    break;
                }
                if stop_t
                    .as_ref()
                    .map(|flag| flag.load(Ordering::Relaxed))
                    .unwrap_or(false)
                {
                    break;
                }

                let now = Instant::now();
                let elapsed = now.duration_since(run_start);
                let Some(schedule) = rate_schedule_for_elapsed(&cfg_t, elapsed) else {
                    break;
                };
                let last_arrival = next_send;
                align_send_schedule(schedule, run_start, now, &mut current_phase, &mut next_send);
                count_unsent(last_arrival, next_send, &mut phase_unsent);
                let phase_end = run_start + schedule.phase_end;
                if schedule.rate_rps == 0.0 {
                    sleep_until_or_stop(phase_end, run_deadline, &stop_t);
                    continue;
                }
                next_send +=
                    poisson_interval(schedule.rate_rps / cfg_t.connections as f64, &mut rng);
                if next_send >= phase_end {
                    sleep_until_or_stop(phase_end, run_deadline, &stop_t);
                    continue;
                }
                let now = Instant::now();
                if next_send > now {
                    thread::sleep(next_send.duration_since(now));
                }
                let measured_schedule = schedule_is_measured(&cfg_t, schedule.phase_index);
                if Instant::now() >= phase_end {
                    phase_unsent[schedule.phase_index] += measured_schedule as u64;
                    continue;
                }

                let request_id = next_id_t.fetch_add(1, Ordering::Relaxed);
                let op = op_gen.next(request_id);
                let submit_tsc = read_host_tsc();
                let submit_at = Instant::now();
                if measured_schedule {
                    accounting_t.scheduled_ops.fetch_add(1, Ordering::Relaxed);
                }
                wait_for_pipeline_slot(thread_idx, &state, window)?;
                let wire_submit_at = Instant::now();
                if wire_submit_at >= run_deadline {
                    if measured_schedule {
                        phase_unsent[schedule.phase_index] += 1;
                        accounting_t
                            .late_schedule_miss_ops
                            .fetch_add(1, Ordering::Relaxed);
                    }
                    break;
                }
                if wire_submit_at >= phase_end {
                    if measured_schedule {
                        phase_unsent[schedule.phase_index] += 1;
                        accounting_t
                            .late_schedule_miss_ops
                            .fetch_add(1, Ordering::Relaxed);
                    }
                    continue;
                }
                let pending = PendingOperation {
                    request_id,
                    op: op.kind,
                    key_id: op.key_id,
                    scheduled_at: next_send,
                    submit_at,
                    submit_tsc,
                    wire_submit_at,
                };
                {
                    let (lock, _) = &*state;
                    let mut guard = lock
                        .lock()
                        .map_err(|_| format!("connection {thread_idx} state mutex poisoned"))?;
                    guard.pending.push_back(pending);
                }
                let (_, cvar) = &*state;
                cvar.notify_all();
                if measured_schedule {
                    accounting_t.sent_ops.fetch_add(1, Ordering::Relaxed);
                    if collect_phase_accounting {
                        phase_sent[schedule.phase_index] += 1;
                    }
                }
                if let Err(e) = client.send_operation(&op, cfg_t.value_bytes, cfg_t.seed) {
                    let (lock, cvar) = &*state;
                    let mut guard = lock
                        .lock()
                        .map_err(|_| format!("connection {thread_idx} state mutex poisoned"))?;
                    guard.error = Some(format!("request_id={request_id} send failed: {e}"));
                    guard.sender_done = true;
                    cvar.notify_all();
                    break;
                }
            }
            let end = Instant::now().min(run_deadline);
            count_unsent(next_send, end, &mut phase_unsent);
            finish_connection(thread_idx, state, reader_handle)?;
            Ok((phase_sent, phase_unsent))
        }));
    }

    let mut phase_sent = vec![0u64; cfg.rate_phases.len().max(1)];
    let mut phase_unsent = phase_sent.clone();
    for handle in handles {
        match handle.join() {
            Ok(Ok((sent, unsent))) => {
                for (total, count) in phase_sent.iter_mut().zip(sent) {
                    *total += count;
                }
                for (total, count) in phase_unsent.iter_mut().zip(unsent) {
                    *total += count;
                }
            }
            Ok(Err(e)) => return Err(e),
            Err(_) => return Err("memcached driver thread panicked".to_string()),
        }
    }

    let elapsed = run_start.elapsed();
    let mut records = Arc::try_unwrap(records)
        .map_err(|_| "records still shared".to_string())?
        .into_inner()
        .map_err(|_| "records mutex poisoned".to_string())?;
    records.sort_by_key(|r| (r.submit_ns, r.request_id));
    let summary = write_run_outputs_with_accounting(
        &cfg,
        &records,
        elapsed,
        accounting.snapshot(phase_unsent.iter().sum()),
        Some((prepared_capacity, records.capacity())),
    )?;
    if !collect_phase_accounting {
        return Ok(summary);
    }
    // Written after the measured workload and its response drain have ended.
    let path = cfg.out_dir.join("phase-accounting.csv");
    let file = File::create(&path).map_err(|e| format!("create {} failed: {e}", path.display()))?;
    let mut out = BufWriter::new(file);
    writeln!(out, "phase_index,sent_ops,unsent_arrivals").map_err(|e| e.to_string())?;
    for (index, (sent, unsent)) in phase_sent.iter().zip(&phase_unsent).enumerate() {
        writeln!(out, "{index},{sent},{unsent}").map_err(|e| e.to_string())?;
    }
    out.flush().map_err(|e| e.to_string())?;
    Ok(summary)
}

fn sleep_until_or_stop(
    target: Instant,
    run_deadline: Instant,
    stop_flag: &Option<Arc<AtomicBool>>,
) {
    let target = target.min(run_deadline);
    while Instant::now() < target {
        if stop_flag
            .as_ref()
            .map(|flag| flag.load(Ordering::Relaxed))
            .unwrap_or(false)
        {
            return;
        }
        let remaining = target.saturating_duration_since(Instant::now());
        thread::sleep(remaining.min(Duration::from_millis(10)));
    }
}

fn wait_for_pipeline_slot(
    thread_idx: usize,
    state: &Arc<(Mutex<ConnectionState>, Condvar)>,
    window: usize,
) -> Result<(), String> {
    let (lock, cvar) = &**state;
    let mut guard = lock
        .lock()
        .map_err(|_| format!("connection {thread_idx} state mutex poisoned"))?;
    while guard.pending.len() >= window && guard.error.is_none() {
        guard = cvar
            .wait(guard)
            .map_err(|_| format!("connection {thread_idx} state mutex poisoned"))?;
    }
    if let Some(error) = guard.error.clone() {
        return Err(error);
    }
    Ok(())
}

fn finish_connection(
    thread_idx: usize,
    state: Arc<(Mutex<ConnectionState>, Condvar)>,
    reader_handle: thread::JoinHandle<Result<(), String>>,
) -> Result<(), String> {
    let drain_deadline = Instant::now() + Duration::from_secs(30);
    let state_error = {
        let (lock, cvar) = &*state;
        let mut guard = lock
            .lock()
            .map_err(|_| format!("connection {thread_idx} state mutex poisoned"))?;
        guard.sender_done = true;
        cvar.notify_all();
        while !guard.pending.is_empty() && guard.error.is_none() {
            let now = Instant::now();
            if now >= drain_deadline {
                guard.error = Some(format!(
                    "connection {thread_idx} timed out waiting for {} pending responses",
                    guard.pending.len()
                ));
                cvar.notify_all();
                break;
            }
            let wait_for = (drain_deadline - now).min(Duration::from_millis(100));
            let (next_guard, _) = cvar
                .wait_timeout(guard, wait_for)
                .map_err(|_| format!("connection {thread_idx} state mutex poisoned"))?;
            guard = next_guard;
        }
        guard.error.clone()
    };

    let reader_result = match reader_handle.join() {
        Ok(result) => result,
        Err(_) => Err(format!("connection {thread_idx} reader thread panicked")),
    };

    if let Some(error) = state_error {
        return Err(error);
    }
    reader_result
}

fn read_connection_responses(
    thread_idx: usize,
    reader: &mut std::net::TcpStream,
    state: Arc<(Mutex<ConnectionState>, Condvar)>,
    records: Arc<Mutex<Vec<LatencyRecord>>>,
    sink: Option<Arc<dyn WorkloadMetricSink>>,
    run_start: Instant,
) -> Result<(), String> {
    let local_addr = reader
        .local_addr()
        .map(|addr| addr.to_string())
        .unwrap_or_else(|_| "unknown".to_string());
    loop {
        if !wait_for_pending_response(thread_idx, &state)? {
            return Ok(());
        }
        match read_response_from(reader) {
            Ok(rsp) => {
                let pending = pop_pending_response(thread_idx, &state, rsp.opaque)?;
                record_completed_response(run_start, &records, sink.as_ref(), pending, rsp)?;
            }
            Err(e) => {
                let (lock, cvar) = &*state;
                let mut guard = lock
                    .lock()
                    .map_err(|_| format!("connection {thread_idx} state mutex poisoned"))?;
                if guard.sender_done && guard.pending.is_empty() {
                    return Ok(());
                }
                let pending = guard
                    .pending
                    .front()
                    .map(|pending| {
                        format!(
                            "pending_request_id={} pending_op={:?} pending_key_id={} pending_count={}",
                            pending.request_id,
                            pending.op,
                            pending.key_id,
                            guard.pending.len()
                        )
                    })
                    .unwrap_or_else(|| "pending_count=0".to_string());
                let error = format!(
                    "connection {thread_idx} local_addr={local_addr} read response failed: {e}; {pending}"
                );
                guard.error = Some(error.clone());
                cvar.notify_all();
                return Err(error);
            }
        }
    }
}

fn wait_for_pending_response(
    thread_idx: usize,
    state: &Arc<(Mutex<ConnectionState>, Condvar)>,
) -> Result<bool, String> {
    let (lock, cvar) = &**state;
    let mut guard = lock
        .lock()
        .map_err(|_| format!("connection {thread_idx} state mutex poisoned"))?;
    while guard.pending.is_empty() && !guard.sender_done && guard.error.is_none() {
        guard = cvar
            .wait(guard)
            .map_err(|_| format!("connection {thread_idx} state mutex poisoned"))?;
    }
    if let Some(error) = guard.error.clone() {
        return Err(error);
    }
    Ok(!guard.pending.is_empty())
}

fn pop_pending_response(
    thread_idx: usize,
    state: &Arc<(Mutex<ConnectionState>, Condvar)>,
    opaque: u32,
) -> Result<PendingOperation, String> {
    let (lock, cvar) = &**state;
    let mut guard = lock
        .lock()
        .map_err(|_| format!("connection {thread_idx} state mutex poisoned"))?;
    let Some(pending) = guard.pending.pop_front() else {
        let error = format!("connection {thread_idx} received response with no pending request");
        guard.error = Some(error.clone());
        cvar.notify_all();
        return Err(error);
    };
    if pending.request_id as u32 != opaque {
        let error = format!(
            "connection {thread_idx} response opaque mismatch: expected {} got {}",
            pending.request_id as u32, opaque
        );
        guard.error = Some(error.clone());
        cvar.notify_all();
        return Err(error);
    }
    cvar.notify_all();
    Ok(pending)
}

fn record_completed_response(
    run_start: Instant,
    records: &Arc<Mutex<Vec<LatencyRecord>>>,
    sink: Option<&Arc<dyn WorkloadMetricSink>>,
    pending: PendingOperation,
    rsp: ClientResponse,
) -> Result<(), String> {
    let complete_at = Instant::now();
    let complete_tsc = read_host_tsc();
    let rtt_ns = complete_at.duration_since(pending.submit_at).as_nanos() as u64;
    let pipeline_wait_ns = pending
        .wire_submit_at
        .duration_since(pending.submit_at)
        .as_nanos() as u64;
    let wire_rtt_ns = complete_at
        .duration_since(pending.wire_submit_at)
        .as_nanos() as u64;
    let bytes = rsp.value.len();
    let (
        server_rx_ready_tsc,
        server_recv_done_tsc,
        server_exec_start_tsc,
        server_exec_end_tsc,
        server_reply_start_tsc,
        server_rx_ready_to_reply_start_cycles,
        server_recv_to_reply_start_cycles,
        server_exec_cycles,
    ) = if let Some(timing) = rsp.server_timing {
        let rx_ready_to_reply_start_cycles = if timing.rx_ready_tsc != 0 {
            timing.reply_start_tsc.saturating_sub(timing.rx_ready_tsc)
        } else {
            0
        };
        (
            timing.rx_ready_tsc,
            timing.recv_done_tsc,
            timing.exec_start_tsc,
            timing.exec_end_tsc,
            timing.reply_start_tsc,
            rx_ready_to_reply_start_cycles,
            timing.reply_start_tsc.saturating_sub(timing.recv_done_tsc),
            timing.exec_end_tsc.saturating_sub(timing.exec_start_tsc),
        )
    } else {
        (0, 0, 0, 0, 0, 0, 0, 0)
    };

    if let Some(sink) = sink {
        let metric = WorkloadMetric {
            target: TELEMETRY_TARGET.to_string(),
            query_id: pending.request_id as u32,
            rtt_ns,
            submit_tsc: pending.submit_tsc,
            exec_start_tsc: server_exec_start_tsc,
            exec_end_tsc: server_exec_end_tsc,
            reply_tsc: server_reply_start_tsc,
        };
        sink.emit_metric(complete_tsc, &metric)
            .map_err(|e| format!("emit workload metric failed: {e}"))?;
    }

    let record = LatencyRecord {
        request_id: pending.request_id,
        op: pending.op,
        key_id: pending.key_id,
        submit_ns: pending.submit_at.duration_since(run_start).as_nanos(),
        wire_submit_ns: pending.wire_submit_at.duration_since(run_start).as_nanos(),
        complete_ns: complete_at.duration_since(run_start).as_nanos(),
        rtt_ns,
        pipeline_wait_ns,
        wire_rtt_ns,
        server_rx_ready_tsc,
        server_recv_done_tsc,
        server_exec_start_tsc,
        server_exec_end_tsc,
        server_reply_start_tsc,
        server_rx_ready_to_reply_start_cycles,
        server_recv_to_reply_start_cycles,
        server_exec_cycles,
        status: rsp.status,
        bytes,
        scheduled_ns: pending.scheduled_at.duration_since(run_start).as_nanos(),
        scheduled_latency_ns: nanos(complete_at.duration_since(pending.scheduled_at)),
    };
    records
        .lock()
        .map_err(|_| "records mutex poisoned".to_string())?
        .push(record);
    Ok(())
}

fn validate_config(cfg: &DriverConfig) -> Result<(), String> {
    if cfg.addr.trim().is_empty() {
        return Err("addr must be nonempty".to_string());
    }
    if cfg.keyspace == 0 {
        return Err("keyspace must be > 0".to_string());
    }
    if cfg.value_bytes == 0 {
        return Err("value_bytes must be > 0".to_string());
    }
    if cfg.connections == 0 {
        return Err("connections must be > 0".to_string());
    }
    if let Some(base) = cfg.local_port_base {
        let last = base as usize + cfg.connections - 1;
        if last > u16::MAX as usize {
            return Err(format!(
                "local_port_base {base} with {} connections exceeds u16 port range",
                cfg.connections
            ));
        }
    }
    if cfg.pipeline_window == 0 {
        return Err("pipeline_window must be > 0".to_string());
    }
    if !cfg.rate_rps.is_finite() || cfg.rate_rps <= 0.0 {
        return Err("rate_rps must be finite and > 0".to_string());
    }
    for phase in &cfg.rate_phases {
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
    if !cfg.rate_phases.is_empty() && !cfg.rate_phases.iter().any(|phase| phase.measured) {
        return Err("at least one rate phase must be measured".to_string());
    }
    if cfg.duration.is_zero() {
        return Err("duration must be > 0".to_string());
    }
    if matches!(cfg.server_tsc_khz, Some(0)) {
        return Err("server_tsc_khz must be > 0 when provided".to_string());
    }
    Ok(())
}

fn local_port_for_connection(cfg: &DriverConfig, thread_idx: usize) -> Result<Option<u16>, String> {
    let Some(base) = cfg.local_port_base else {
        return Ok(None);
    };
    let port = base as usize + thread_idx;
    if port > u16::MAX as usize {
        return Err(format!(
            "local_port_base {base} plus connection index {thread_idx} exceeds u16 port range"
        ));
    }
    Ok(Some(port as u16))
}

/// Include every phase, even unmeasured warmup phases, because all responses
/// are recorded. Poisson arrivals have no finite hard bound: reserve 10% extra
/// plus in-flight requests and reject the completed measurement if growth occurs.
fn prepared_record_capacity(cfg: &DriverConfig) -> Result<usize, String> {
    let expected = if cfg.rate_phases.is_empty() {
        cfg.rate_rps * cfg.duration.as_secs_f64()
    } else {
        cfg.rate_phases
            .iter()
            .map(|phase| phase.rate_rps * phase.duration.as_secs_f64())
            .sum::<f64>()
    };
    let inflight = cfg
        .connections
        .checked_mul(cfg.pipeline_window)
        .ok_or("latency recording in-flight capacity overflow")?;
    let capacity = (expected * 1.1 + inflight as f64 + 1024.0).ceil();
    let maximum = (isize::MAX as usize / std::mem::size_of::<LatencyRecord>()) as f64;
    if !capacity.is_finite() || capacity >= maximum {
        return Err("latency recording capacity exceeds addressable storage".to_owned());
    }
    Ok(capacity as usize)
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

fn measured_duration(cfg: &DriverConfig) -> Duration {
    if cfg.rate_phases.is_empty() {
        cfg.duration
    } else {
        cfg.rate_phases
            .iter()
            .filter(|phase| phase.measured)
            .fold(Duration::ZERO, |acc, phase| acc + phase.duration)
    }
}

/// The schedule of one connection.
fn connection_rate_spans(cfg: &DriverConfig) -> Vec<RateSpan> {
    let connections = cfg.connections as f64;
    if cfg.rate_phases.is_empty() {
        return vec![RateSpan {
            start_ns: 0,
            end_ns: nanos(cfg.duration),
            rate_rps: cfg.rate_rps / connections,
            measured: true,
        }];
    }
    let mut start = Duration::ZERO;
    cfg.rate_phases
        .iter()
        .map(|phase| {
            let end = start + phase.duration;
            let span = RateSpan {
                start_ns: nanos(start),
                end_ns: nanos(end),
                rate_rps: phase.rate_rps / connections,
                measured: phase.measured,
            };
            start = end;
            span
        })
        .collect()
}

fn nanos(duration: Duration) -> u64 {
    duration.as_nanos() as u64
}

#[derive(Clone, Copy, Debug)]
struct RateSchedule {
    phase_index: usize,
    phase_start: Duration,
    phase_end: Duration,
    rate_rps: f64,
}

impl PartialEq for RateSchedule {
    fn eq(&self, other: &Self) -> bool {
        self.phase_index == other.phase_index
            && self.phase_start == other.phase_start
            && self.phase_end == other.phase_end
            && self.rate_rps.to_bits() == other.rate_rps.to_bits()
    }
}

impl Eq for RateSchedule {}

fn rate_schedule_for_elapsed(cfg: &DriverConfig, elapsed: Duration) -> Option<RateSchedule> {
    if cfg.rate_phases.is_empty() {
        return (elapsed < cfg.duration).then_some(RateSchedule {
            phase_index: 0,
            phase_start: Duration::ZERO,
            phase_end: cfg.duration,
            rate_rps: cfg.rate_rps,
        });
    }
    let mut cursor = Duration::ZERO;
    for (phase_index, phase) in cfg.rate_phases.iter().enumerate() {
        let end = cursor + phase.duration;
        if elapsed < end {
            return Some(RateSchedule {
                phase_index,
                phase_start: cursor,
                phase_end: end,
                rate_rps: phase.rate_rps,
            });
        }
        cursor = end;
    }
    None
}

fn align_send_schedule(
    schedule: RateSchedule,
    run_start: Instant,
    now: Instant,
    current_phase: &mut Option<usize>,
    next_send: &mut Instant,
) {
    if *current_phase != Some(schedule.phase_index) {
        // Arrivals start at the phase boundary, not when this sender noticed
        // it: a sender that wakes late sends the phase's overdue arrivals at
        // once instead of dropping them. The prior phase's debt is dropped.
        *current_phase = Some(schedule.phase_index);
        *next_send = run_start + schedule.phase_start;
    }

    if now > *next_send && now.duration_since(*next_send) > MAX_SCHEDULE_LAG {
        *next_send = now;
    }
}

pub fn write_run_outputs(
    cfg: &DriverConfig,
    records: &[LatencyRecord],
    elapsed: Duration,
    unsent_arrivals: u64,
) -> Result<RunSummary, String> {
    let accounting = RunAccountingSnapshot {
        unsent_arrivals,
        ..RunAccountingSnapshot::default()
    };
    write_run_outputs_with_accounting(cfg, records, elapsed, accounting, None)
}

fn write_run_outputs_with_accounting(
    cfg: &DriverConfig,
    records: &[LatencyRecord],
    elapsed: Duration,
    accounting: RunAccountingSnapshot,
    recording_capacity: Option<(usize, usize)>,
) -> Result<RunSummary, String> {
    fs::create_dir_all(cfg.out_dir.join("raw"))
        .map_err(|e| format!("create output dir {} failed: {e}", cfg.out_dir.display()))?;
    write_latency_csv(cfg, records)?;
    let mut summary = summarize_with_accounting(cfg, records, elapsed, accounting);
    let grew =
        recording_capacity.is_some_and(|(prepared, final_capacity)| final_capacity > prepared);
    if grew {
        summary.latency_valid = false;
    }
    write_summary_json(cfg, &summary)?;
    if let Some((prepared, final_capacity)) = recording_capacity {
        fs::write(
            cfg.out_dir.join("recording.json"),
            format!(
                "{{\n  \"schema\": 1,\n  \"prepared_capacity\": {prepared},\n  \"final_capacity\": {final_capacity},\n  \"records\": {},\n  \"grew_during_measurement\": {grew}\n}}\n",
                records.len()
            ),
        )
        .map_err(|error| format!("write recording capacity evidence failed: {error}"))?;
    }
    if grew {
        return Err("latency recording exceeded its prepared capacity; raw records retained, latency measurement invalid".to_owned());
    }
    Ok(summary)
}

fn write_latency_csv(cfg: &DriverConfig, records: &[LatencyRecord]) -> Result<(), String> {
    let path = cfg.out_dir.join("raw/latency.csv");
    let file = File::create(&path).map_err(|e| format!("create {} failed: {e}", path.display()))?;
    let mut w = BufWriter::new(file);
    writeln!(
        w,
        "request_id,op,key_id,submit_ns,wire_submit_ns,complete_ns,rtt_ns,pipeline_wait_ns,wire_rtt_ns,server_rx_ready_tsc,server_recv_done_tsc,server_exec_start_tsc,server_exec_end_tsc,server_reply_start_tsc,server_rx_ready_to_reply_start_cycles,server_rx_ready_to_reply_start_ns,server_recv_to_reply_start_cycles,server_recv_to_reply_start_ns,server_exec_cycles,server_exec_ns,status,bytes,scheduled_ns,scheduled_latency_ns"
    )
    .map_err(|e| format!("write {} failed: {e}", path.display()))?;
    for r in records {
        writeln!(
            w,
            "{},{},{},{},{},{},{},{},{},{},{},{},{},{},{},{},{},{},{},{},{},{},{},{}",
            r.request_id,
            r.op.as_str(),
            r.key_id,
            r.submit_ns,
            r.wire_submit_ns,
            r.complete_ns,
            r.rtt_ns,
            r.pipeline_wait_ns,
            r.wire_rtt_ns,
            r.server_rx_ready_tsc,
            r.server_recv_done_tsc,
            r.server_exec_start_tsc,
            r.server_exec_end_tsc,
            r.server_reply_start_tsc,
            r.server_rx_ready_to_reply_start_cycles,
            cycles_to_ns(r.server_rx_ready_to_reply_start_cycles, cfg.server_tsc_khz),
            r.server_recv_to_reply_start_cycles,
            cycles_to_ns(r.server_recv_to_reply_start_cycles, cfg.server_tsc_khz),
            r.server_exec_cycles,
            cycles_to_ns(r.server_exec_cycles, cfg.server_tsc_khz),
            r.status.as_str(),
            r.bytes,
            r.scheduled_ns,
            r.scheduled_latency_ns
        )
        .map_err(|e| format!("write {} failed: {e}", path.display()))?;
    }
    Ok(())
}

#[cfg(test)]
fn summarize(cfg: &DriverConfig, records: &[LatencyRecord], elapsed: Duration) -> RunSummary {
    summarize_with_accounting(cfg, records, elapsed, RunAccountingSnapshot::default())
}

fn summarize_with_accounting(
    cfg: &DriverConfig,
    records: &[LatencyRecord],
    elapsed: Duration,
    accounting: RunAccountingSnapshot,
) -> RunSummary {
    let measured_records: Vec<&LatencyRecord> = records
        .iter()
        .filter(|record| record_is_measured(cfg, record))
        .collect();
    let mut latencies: Vec<u64> = measured_records.iter().map(|r| r.rtt_ns).collect();
    latencies.sort_unstable();
    let mut scheduled_latencies: Vec<u64> = measured_records
        .iter()
        .map(|r| r.scheduled_latency_ns)
        .collect();
    scheduled_latencies.sort_unstable();
    let mut wire_latencies: Vec<u64> = measured_records.iter().map(|r| r.wire_rtt_ns).collect();
    wire_latencies.sort_unstable();
    let mut pipeline_waits: Vec<u64> = measured_records
        .iter()
        .map(|r| r.pipeline_wait_ns)
        .collect();
    pipeline_waits.sort_unstable();
    let server_timing_samples = measured_records
        .iter()
        .filter(|r| r.server_reply_start_tsc != 0 && r.server_recv_done_tsc != 0)
        .count() as u64;
    let server_rx_ready_timing_samples = measured_records
        .iter()
        .filter(|r| r.server_reply_start_tsc != 0 && r.server_rx_ready_tsc != 0)
        .count() as u64;
    let mut server_rx_ready_to_reply_start_cycles: Vec<u64> = records
        .iter()
        .filter(|r| record_is_measured(cfg, r))
        .filter_map(|r| {
            (r.server_rx_ready_to_reply_start_cycles > 0)
                .then_some(r.server_rx_ready_to_reply_start_cycles)
        })
        .collect();
    server_rx_ready_to_reply_start_cycles.sort_unstable();
    let mut server_recv_to_reply_start_cycles: Vec<u64> = records
        .iter()
        .filter(|r| record_is_measured(cfg, r))
        .filter_map(|r| {
            (r.server_recv_to_reply_start_cycles > 0).then_some(r.server_recv_to_reply_start_cycles)
        })
        .collect();
    server_recv_to_reply_start_cycles.sort_unstable();
    let mut server_exec_cycles: Vec<u64> = records
        .iter()
        .filter(|r| record_is_measured(cfg, r))
        .filter_map(|r| (r.server_exec_cycles > 0).then_some(r.server_exec_cycles))
        .collect();
    server_exec_cycles.sort_unstable();
    let mut server_recv_to_reply_start_ns: Vec<u64> = server_recv_to_reply_start_cycles
        .iter()
        .map(|cycles| cycles_to_ns(*cycles, cfg.server_tsc_khz))
        .filter(|ns| *ns > 0)
        .collect();
    server_recv_to_reply_start_ns.sort_unstable();
    let mut server_rx_ready_to_reply_start_ns: Vec<u64> = server_rx_ready_to_reply_start_cycles
        .iter()
        .map(|cycles| cycles_to_ns(*cycles, cfg.server_tsc_khz))
        .filter(|ns| *ns > 0)
        .collect();
    server_rx_ready_to_reply_start_ns.sort_unstable();
    let mut server_exec_ns: Vec<u64> = server_exec_cycles
        .iter()
        .map(|cycles| cycles_to_ns(*cycles, cfg.server_tsc_khz))
        .filter(|ns| *ns > 0)
        .collect();
    server_exec_ns.sort_unstable();
    let mut status_counts = BTreeMap::new();
    let mut op_counts = BTreeMap::new();
    let mut errors = 0u64;
    for r in &measured_records {
        *status_counts
            .entry(r.status.as_str().to_string())
            .or_insert(0) += 1;
        *op_counts.entry(r.op.as_str().to_string()).or_insert(0) += 1;
        if r.status != Status::NoError
            && !(r.op == OperationKind::Get && r.status == Status::KeyNotFound)
        {
            errors += 1;
        }
    }
    let offered_ops = measured_offered_ops(cfg);
    let completed_ops = measured_records.len() as u64;
    let scheduled_ops = accounting.scheduled_ops.max(completed_ops);
    let sent_ops = accounting.sent_ops.max(completed_ops);
    let missed_schedule_ops = offered_ops.saturating_sub(sent_ops);
    let late_schedule_miss_ops = accounting.late_schedule_miss_ops;
    let incomplete_ops = sent_ops.saturating_sub(completed_ops);
    let schedule_adherence_pct = percentage(sent_ops, offered_ops);
    let completion_ratio_pct = percentage(completed_ops, sent_ops);
    let goodput_pct = percentage(completed_ops, offered_ops);
    let p99_loss_adjusted_ns = loss_adjusted_percentile(&latencies, offered_ops, 0.99);
    let p999_loss_adjusted_ns = loss_adjusted_percentile(&latencies, offered_ops, 0.999);
    let latency_valid = p99_loss_adjusted_ns.is_some();
    let unsent_arrivals = accounting.unsent_arrivals;
    let arrivals = sent_ops + unsent_arrivals;
    let scheduled = |q| loss_adjusted_percentile(&scheduled_latencies, arrivals, q);
    let measured_s = measured_duration(cfg).as_secs_f64().max(1e-9);
    let elapsed_s = if cfg.rate_phases.is_empty() {
        elapsed.as_secs_f64().max(1e-9)
    } else {
        measured_s
    };
    RunSummary {
        backend_label: cfg.backend_label.clone(),
        profile: cfg.profile,
        keyspace: cfg.keyspace,
        value_bytes: cfg.value_bytes,
        cache_mb: cfg.cache_mb,
        seed: cfg.seed,
        connections: cfg.connections,
        local_port_base: cfg.local_port_base,
        pipeline_window: cfg.pipeline_window,
        rate_rps: cfg.rate_rps,
        duration_s: measured_duration(cfg).as_secs_f64(),
        offered_ops,
        scheduled_ops,
        sent_ops,
        total_ops: completed_ops,
        missed_schedule_ops,
        late_schedule_miss_ops,
        incomplete_ops,
        schedule_adherence_pct,
        completion_ratio_pct,
        goodput_pct,
        latency_valid,
        throughput_ops_s: completed_ops as f64 / elapsed_s,
        errors,
        status_counts,
        op_counts,
        p50_ns: percentile(&latencies, 0.50),
        p95_ns: percentile(&latencies, 0.95),
        p99_ns: percentile(&latencies, 0.99),
        p999_ns: percentile(&latencies, 0.999),
        p99_loss_adjusted_ns,
        p999_loss_adjusted_ns,
        arrivals,
        unsent_arrivals,
        scheduled_p50_ns: scheduled(0.50),
        scheduled_p95_ns: scheduled(0.95),
        scheduled_p99_ns: scheduled(0.99),
        scheduled_p999_ns: scheduled(0.999),
        wire_p50_ns: percentile(&wire_latencies, 0.50),
        wire_p95_ns: percentile(&wire_latencies, 0.95),
        wire_p99_ns: percentile(&wire_latencies, 0.99),
        wire_p999_ns: percentile(&wire_latencies, 0.999),
        pipeline_wait_p50_ns: percentile(&pipeline_waits, 0.50),
        pipeline_wait_p95_ns: percentile(&pipeline_waits, 0.95),
        pipeline_wait_p99_ns: percentile(&pipeline_waits, 0.99),
        pipeline_wait_p999_ns: percentile(&pipeline_waits, 0.999),
        server_tsc_khz: cfg.server_tsc_khz,
        server_timing_samples,
        server_rx_ready_timing_samples,
        server_rx_ready_to_reply_start_p50_cycles: percentile(
            &server_rx_ready_to_reply_start_cycles,
            0.50,
        ),
        server_rx_ready_to_reply_start_p95_cycles: percentile(
            &server_rx_ready_to_reply_start_cycles,
            0.95,
        ),
        server_rx_ready_to_reply_start_p99_cycles: percentile(
            &server_rx_ready_to_reply_start_cycles,
            0.99,
        ),
        server_rx_ready_to_reply_start_p999_cycles: percentile(
            &server_rx_ready_to_reply_start_cycles,
            0.999,
        ),
        server_recv_to_reply_start_p50_cycles: percentile(&server_recv_to_reply_start_cycles, 0.50),
        server_recv_to_reply_start_p95_cycles: percentile(&server_recv_to_reply_start_cycles, 0.95),
        server_recv_to_reply_start_p99_cycles: percentile(&server_recv_to_reply_start_cycles, 0.99),
        server_recv_to_reply_start_p999_cycles: percentile(
            &server_recv_to_reply_start_cycles,
            0.999,
        ),
        server_exec_p50_cycles: percentile(&server_exec_cycles, 0.50),
        server_exec_p95_cycles: percentile(&server_exec_cycles, 0.95),
        server_exec_p99_cycles: percentile(&server_exec_cycles, 0.99),
        server_exec_p999_cycles: percentile(&server_exec_cycles, 0.999),
        server_recv_to_reply_start_p50_ns: percentile(&server_recv_to_reply_start_ns, 0.50),
        server_recv_to_reply_start_p95_ns: percentile(&server_recv_to_reply_start_ns, 0.95),
        server_recv_to_reply_start_p99_ns: percentile(&server_recv_to_reply_start_ns, 0.99),
        server_recv_to_reply_start_p999_ns: percentile(&server_recv_to_reply_start_ns, 0.999),
        server_rx_ready_to_reply_start_p50_ns: percentile(&server_rx_ready_to_reply_start_ns, 0.50),
        server_rx_ready_to_reply_start_p95_ns: percentile(&server_rx_ready_to_reply_start_ns, 0.95),
        server_rx_ready_to_reply_start_p99_ns: percentile(&server_rx_ready_to_reply_start_ns, 0.99),
        server_rx_ready_to_reply_start_p999_ns: percentile(
            &server_rx_ready_to_reply_start_ns,
            0.999,
        ),
        server_exec_p50_ns: percentile(&server_exec_ns, 0.50),
        server_exec_p95_ns: percentile(&server_exec_ns, 0.95),
        server_exec_p99_ns: percentile(&server_exec_ns, 0.99),
        server_exec_p999_ns: percentile(&server_exec_ns, 0.999),
    }
}

fn record_is_measured(cfg: &DriverConfig, record: &LatencyRecord) -> bool {
    if cfg.rate_phases.is_empty() {
        return true;
    }
    let mut cursor_ns = 0u128;
    for phase in &cfg.rate_phases {
        let end_ns = cursor_ns.saturating_add(phase.duration.as_nanos());
        if record.submit_ns >= cursor_ns && record.submit_ns < end_ns {
            return phase.measured;
        }
        cursor_ns = end_ns;
    }
    false
}

fn schedule_is_measured(cfg: &DriverConfig, phase_index: usize) -> bool {
    if cfg.rate_phases.is_empty() {
        return true;
    }
    cfg.rate_phases
        .get(phase_index)
        .map(|phase| phase.measured)
        .unwrap_or(false)
}

fn measured_offered_ops(cfg: &DriverConfig) -> u64 {
    let offered = if cfg.rate_phases.is_empty() {
        cfg.rate_rps * cfg.duration.as_secs_f64()
    } else {
        cfg.rate_phases
            .iter()
            .filter(|phase| phase.measured)
            .map(|phase| phase.rate_rps * phase.duration.as_secs_f64())
            .sum()
    };
    offered.max(0.0).round() as u64
}

fn percentage(numerator: u64, denominator: u64) -> f64 {
    if denominator == 0 {
        return 100.0;
    }
    100.0 * numerator as f64 / denominator as f64
}

fn cycles_to_ns(cycles: u64, tsc_khz: Option<u64>) -> u64 {
    let Some(tsc_khz) = tsc_khz.filter(|freq| *freq > 0) else {
        return 0;
    };
    ((cycles as u128).saturating_mul(1_000_000) / tsc_khz as u128) as u64
}

fn percentile(sorted: &[u64], q: f64) -> u64 {
    if sorted.is_empty() {
        return 0;
    }
    let idx = ((sorted.len() as f64 * q).ceil() as usize).saturating_sub(1);
    sorted[idx.min(sorted.len() - 1)]
}

fn loss_adjusted_percentile(sorted: &[u64], denominator: u64, q: f64) -> Option<u64> {
    if denominator == 0 {
        return Some(0);
    }
    let idx = ((denominator as f64 * q).ceil() as u64).saturating_sub(1);
    sorted.get(idx as usize).copied()
}

fn write_summary_json(cfg: &DriverConfig, summary: &RunSummary) -> Result<(), String> {
    let path = cfg.out_dir.join("summary.json");
    let file = File::create(&path).map_err(|e| format!("create {} failed: {e}", path.display()))?;
    let mut w = BufWriter::new(file);
    writeln!(w, "{{").map_err(|e| format!("write {} failed: {e}", path.display()))?;
    writeln!(
        w,
        "  \"backend_label\": \"{}\",",
        escape_json(&summary.backend_label)
    )
    .map_err(|e| format!("write {} failed: {e}", path.display()))?;
    writeln!(w, "  \"profile\": \"{}\",", summary.profile.as_str())
        .map_err(|e| format!("write {} failed: {e}", path.display()))?;
    writeln!(w, "  \"keyspace\": {},", summary.keyspace)
        .map_err(|e| format!("write {} failed: {e}", path.display()))?;
    writeln!(w, "  \"value_bytes\": {},", summary.value_bytes)
        .map_err(|e| format!("write {} failed: {e}", path.display()))?;
    writeln!(w, "  \"cache_mb\": {},", summary.cache_mb)
        .map_err(|e| format!("write {} failed: {e}", path.display()))?;
    writeln!(w, "  \"seed\": {},", summary.seed)
        .map_err(|e| format!("write {} failed: {e}", path.display()))?;
    writeln!(w, "  \"connections\": {},", summary.connections)
        .map_err(|e| format!("write {} failed: {e}", path.display()))?;
    match summary.local_port_base {
        Some(port) => writeln!(w, "  \"local_port_base\": {},", port),
        None => writeln!(w, "  \"local_port_base\": null,"),
    }
    .map_err(|e| format!("write {} failed: {e}", path.display()))?;
    writeln!(w, "  \"pipeline_window\": {},", summary.pipeline_window)
        .map_err(|e| format!("write {} failed: {e}", path.display()))?;
    writeln!(w, "  \"rate_rps\": {},", summary.rate_rps)
        .map_err(|e| format!("write {} failed: {e}", path.display()))?;
    writeln!(w, "  \"duration_s\": {},", summary.duration_s)
        .map_err(|e| format!("write {} failed: {e}", path.display()))?;
    writeln!(w, "  \"offered_ops\": {},", summary.offered_ops)
        .map_err(|e| format!("write {} failed: {e}", path.display()))?;
    writeln!(w, "  \"scheduled_ops\": {},", summary.scheduled_ops)
        .map_err(|e| format!("write {} failed: {e}", path.display()))?;
    writeln!(w, "  \"sent_ops\": {},", summary.sent_ops)
        .map_err(|e| format!("write {} failed: {e}", path.display()))?;
    writeln!(w, "  \"total_ops\": {},", summary.total_ops)
        .map_err(|e| format!("write {} failed: {e}", path.display()))?;
    writeln!(
        w,
        "  \"missed_schedule_ops\": {},",
        summary.missed_schedule_ops
    )
    .map_err(|e| format!("write {} failed: {e}", path.display()))?;
    writeln!(
        w,
        "  \"late_schedule_miss_ops\": {},",
        summary.late_schedule_miss_ops
    )
    .map_err(|e| format!("write {} failed: {e}", path.display()))?;
    writeln!(w, "  \"incomplete_ops\": {},", summary.incomplete_ops)
        .map_err(|e| format!("write {} failed: {e}", path.display()))?;
    writeln!(
        w,
        "  \"schedule_adherence_pct\": {},",
        summary.schedule_adherence_pct
    )
    .map_err(|e| format!("write {} failed: {e}", path.display()))?;
    writeln!(
        w,
        "  \"completion_ratio_pct\": {},",
        summary.completion_ratio_pct
    )
    .map_err(|e| format!("write {} failed: {e}", path.display()))?;
    writeln!(w, "  \"goodput_pct\": {},", summary.goodput_pct)
        .map_err(|e| format!("write {} failed: {e}", path.display()))?;
    writeln!(w, "  \"latency_valid\": {},", summary.latency_valid)
        .map_err(|e| format!("write {} failed: {e}", path.display()))?;
    writeln!(w, "  \"throughput_ops_s\": {},", summary.throughput_ops_s)
        .map_err(|e| format!("write {} failed: {e}", path.display()))?;
    writeln!(w, "  \"errors\": {},", summary.errors)
        .map_err(|e| format!("write {} failed: {e}", path.display()))?;
    write_map(&mut w, "status_counts", &summary.status_counts, true)
        .map_err(|e| format!("write {} failed: {e}", path.display()))?;
    write_map(&mut w, "op_counts", &summary.op_counts, true)
        .map_err(|e| format!("write {} failed: {e}", path.display()))?;
    write_rate_phases(&mut w, &cfg.rate_phases)
        .map_err(|e| format!("write {} failed: {e}", path.display()))?;
    writeln!(w, "  \"p50_ns\": {},", summary.p50_ns)
        .map_err(|e| format!("write {} failed: {e}", path.display()))?;
    writeln!(w, "  \"p95_ns\": {},", summary.p95_ns)
        .map_err(|e| format!("write {} failed: {e}", path.display()))?;
    writeln!(w, "  \"p99_ns\": {},", summary.p99_ns)
        .map_err(|e| format!("write {} failed: {e}", path.display()))?;
    writeln!(w, "  \"p999_ns\": {},", summary.p999_ns)
        .map_err(|e| format!("write {} failed: {e}", path.display()))?;
    writeln!(
        w,
        "  \"p99_loss_adjusted_ns\": {},",
        optional_u64(summary.p99_loss_adjusted_ns)
    )
    .map_err(|e| format!("write {} failed: {e}", path.display()))?;
    writeln!(
        w,
        "  \"p999_loss_adjusted_ns\": {},",
        optional_u64(summary.p999_loss_adjusted_ns)
    )
    .map_err(|e| format!("write {} failed: {e}", path.display()))?;
    for (name, value) in [
        ("arrivals", Some(summary.arrivals)),
        ("unsent_arrivals", Some(summary.unsent_arrivals)),
        ("scheduled_p50_ns", summary.scheduled_p50_ns),
        ("scheduled_p95_ns", summary.scheduled_p95_ns),
        ("scheduled_p99_ns", summary.scheduled_p99_ns),
        ("scheduled_p999_ns", summary.scheduled_p999_ns),
    ] {
        writeln!(w, "  \"{name}\": {},", optional_u64(value))
            .map_err(|e| format!("write {} failed: {e}", path.display()))?;
    }
    writeln!(w, "  \"wire_p50_ns\": {},", summary.wire_p50_ns)
        .map_err(|e| format!("write {} failed: {e}", path.display()))?;
    writeln!(w, "  \"wire_p95_ns\": {},", summary.wire_p95_ns)
        .map_err(|e| format!("write {} failed: {e}", path.display()))?;
    writeln!(w, "  \"wire_p99_ns\": {},", summary.wire_p99_ns)
        .map_err(|e| format!("write {} failed: {e}", path.display()))?;
    writeln!(w, "  \"wire_p999_ns\": {},", summary.wire_p999_ns)
        .map_err(|e| format!("write {} failed: {e}", path.display()))?;
    writeln!(
        w,
        "  \"pipeline_wait_p50_ns\": {},",
        summary.pipeline_wait_p50_ns
    )
    .map_err(|e| format!("write {} failed: {e}", path.display()))?;
    writeln!(
        w,
        "  \"pipeline_wait_p95_ns\": {},",
        summary.pipeline_wait_p95_ns
    )
    .map_err(|e| format!("write {} failed: {e}", path.display()))?;
    writeln!(
        w,
        "  \"pipeline_wait_p99_ns\": {},",
        summary.pipeline_wait_p99_ns
    )
    .map_err(|e| format!("write {} failed: {e}", path.display()))?;
    writeln!(
        w,
        "  \"pipeline_wait_p999_ns\": {},",
        summary.pipeline_wait_p999_ns
    )
    .map_err(|e| format!("write {} failed: {e}", path.display()))?;
    writeln!(
        w,
        "  \"server_tsc_khz\": {},",
        optional_u64(summary.server_tsc_khz)
    )
    .map_err(|e| format!("write {} failed: {e}", path.display()))?;
    writeln!(
        w,
        "  \"server_timing_samples\": {},",
        summary.server_timing_samples
    )
    .map_err(|e| format!("write {} failed: {e}", path.display()))?;
    writeln!(
        w,
        "  \"server_rx_ready_timing_samples\": {},",
        summary.server_rx_ready_timing_samples
    )
    .map_err(|e| format!("write {} failed: {e}", path.display()))?;
    writeln!(
        w,
        "  \"server_rx_ready_to_reply_start_p50_cycles\": {},",
        summary.server_rx_ready_to_reply_start_p50_cycles
    )
    .map_err(|e| format!("write {} failed: {e}", path.display()))?;
    writeln!(
        w,
        "  \"server_rx_ready_to_reply_start_p95_cycles\": {},",
        summary.server_rx_ready_to_reply_start_p95_cycles
    )
    .map_err(|e| format!("write {} failed: {e}", path.display()))?;
    writeln!(
        w,
        "  \"server_rx_ready_to_reply_start_p99_cycles\": {},",
        summary.server_rx_ready_to_reply_start_p99_cycles
    )
    .map_err(|e| format!("write {} failed: {e}", path.display()))?;
    writeln!(
        w,
        "  \"server_rx_ready_to_reply_start_p999_cycles\": {},",
        summary.server_rx_ready_to_reply_start_p999_cycles
    )
    .map_err(|e| format!("write {} failed: {e}", path.display()))?;
    writeln!(
        w,
        "  \"server_recv_to_reply_start_p50_cycles\": {},",
        summary.server_recv_to_reply_start_p50_cycles
    )
    .map_err(|e| format!("write {} failed: {e}", path.display()))?;
    writeln!(
        w,
        "  \"server_recv_to_reply_start_p95_cycles\": {},",
        summary.server_recv_to_reply_start_p95_cycles
    )
    .map_err(|e| format!("write {} failed: {e}", path.display()))?;
    writeln!(
        w,
        "  \"server_recv_to_reply_start_p99_cycles\": {},",
        summary.server_recv_to_reply_start_p99_cycles
    )
    .map_err(|e| format!("write {} failed: {e}", path.display()))?;
    writeln!(
        w,
        "  \"server_recv_to_reply_start_p999_cycles\": {},",
        summary.server_recv_to_reply_start_p999_cycles
    )
    .map_err(|e| format!("write {} failed: {e}", path.display()))?;
    writeln!(
        w,
        "  \"server_exec_p50_cycles\": {},",
        summary.server_exec_p50_cycles
    )
    .map_err(|e| format!("write {} failed: {e}", path.display()))?;
    writeln!(
        w,
        "  \"server_exec_p95_cycles\": {},",
        summary.server_exec_p95_cycles
    )
    .map_err(|e| format!("write {} failed: {e}", path.display()))?;
    writeln!(
        w,
        "  \"server_exec_p99_cycles\": {},",
        summary.server_exec_p99_cycles
    )
    .map_err(|e| format!("write {} failed: {e}", path.display()))?;
    writeln!(
        w,
        "  \"server_exec_p999_cycles\": {},",
        summary.server_exec_p999_cycles
    )
    .map_err(|e| format!("write {} failed: {e}", path.display()))?;
    writeln!(
        w,
        "  \"server_recv_to_reply_start_p50_ns\": {},",
        summary.server_recv_to_reply_start_p50_ns
    )
    .map_err(|e| format!("write {} failed: {e}", path.display()))?;
    writeln!(
        w,
        "  \"server_recv_to_reply_start_p95_ns\": {},",
        summary.server_recv_to_reply_start_p95_ns
    )
    .map_err(|e| format!("write {} failed: {e}", path.display()))?;
    writeln!(
        w,
        "  \"server_recv_to_reply_start_p99_ns\": {},",
        summary.server_recv_to_reply_start_p99_ns
    )
    .map_err(|e| format!("write {} failed: {e}", path.display()))?;
    writeln!(
        w,
        "  \"server_recv_to_reply_start_p999_ns\": {},",
        summary.server_recv_to_reply_start_p999_ns
    )
    .map_err(|e| format!("write {} failed: {e}", path.display()))?;
    writeln!(
        w,
        "  \"server_rx_ready_to_reply_start_p50_ns\": {},",
        summary.server_rx_ready_to_reply_start_p50_ns
    )
    .map_err(|e| format!("write {} failed: {e}", path.display()))?;
    writeln!(
        w,
        "  \"server_rx_ready_to_reply_start_p95_ns\": {},",
        summary.server_rx_ready_to_reply_start_p95_ns
    )
    .map_err(|e| format!("write {} failed: {e}", path.display()))?;
    writeln!(
        w,
        "  \"server_rx_ready_to_reply_start_p99_ns\": {},",
        summary.server_rx_ready_to_reply_start_p99_ns
    )
    .map_err(|e| format!("write {} failed: {e}", path.display()))?;
    writeln!(
        w,
        "  \"server_rx_ready_to_reply_start_p999_ns\": {},",
        summary.server_rx_ready_to_reply_start_p999_ns
    )
    .map_err(|e| format!("write {} failed: {e}", path.display()))?;
    writeln!(
        w,
        "  \"server_exec_p50_ns\": {},",
        summary.server_exec_p50_ns
    )
    .map_err(|e| format!("write {} failed: {e}", path.display()))?;
    writeln!(
        w,
        "  \"server_exec_p95_ns\": {},",
        summary.server_exec_p95_ns
    )
    .map_err(|e| format!("write {} failed: {e}", path.display()))?;
    writeln!(
        w,
        "  \"server_exec_p99_ns\": {},",
        summary.server_exec_p99_ns
    )
    .map_err(|e| format!("write {} failed: {e}", path.display()))?;
    writeln!(
        w,
        "  \"server_exec_p999_ns\": {}",
        summary.server_exec_p999_ns
    )
    .map_err(|e| format!("write {} failed: {e}", path.display()))?;
    writeln!(w, "}}").map_err(|e| format!("write {} failed: {e}", path.display()))?;

    let _ = cfg;
    Ok(())
}

fn optional_u64(value: Option<u64>) -> String {
    value
        .map(|value| value.to_string())
        .unwrap_or_else(|| "null".to_string())
}

fn write_rate_phases<W: Write>(w: &mut W, phases: &[RatePhase]) -> std::io::Result<()> {
    writeln!(w, "  \"rate_phases\": [")?;
    for (idx, phase) in phases.iter().enumerate() {
        let comma = if idx + 1 == phases.len() { "" } else { "," };
        writeln!(
            w,
            "    {{\"name\": \"{}\", \"duration_s\": {}, \"rate_rps\": {}, \"measured\": {}}}{}",
            escape_json(&phase.name),
            phase.duration.as_secs_f64(),
            phase.rate_rps,
            phase.measured,
            comma
        )?;
    }
    writeln!(w, "  ],")
}

fn write_map<W: Write>(
    w: &mut W,
    name: &str,
    map: &BTreeMap<String, u64>,
    trailing_comma: bool,
) -> std::io::Result<()> {
    writeln!(w, "  \"{name}\": {{")?;
    for (idx, (k, v)) in map.iter().enumerate() {
        let comma = if idx + 1 == map.len() { "" } else { "," };
        writeln!(w, "    \"{}\": {}{}", escape_json(k), v, comma)?;
    }
    if trailing_comma {
        writeln!(w, "  }},")
    } else {
        writeln!(w, "  }}")
    }
}

fn escape_json(s: &str) -> String {
    s.replace('\\', "\\\\").replace('"', "\\\"")
}

/// The CPUs this process may run on, in ascending order.
fn allowed_cpus() -> Result<Vec<usize>, String> {
    // SAFETY: an all-zero `cpu_set_t` is a valid empty set, and the kernel
    // writes at most the size passed.
    let set = unsafe {
        let mut set: libc::cpu_set_t = std::mem::zeroed();
        if libc::sched_getaffinity(0, std::mem::size_of::<libc::cpu_set_t>(), &mut set) != 0 {
            return Err(format!(
                "read driver CPU affinity failed: {}",
                std::io::Error::last_os_error()
            ));
        }
        set
    };
    // SAFETY: `cpu` is below `CPU_SETSIZE`.
    let cpus: Vec<usize> = (0..libc::CPU_SETSIZE as usize)
        .filter(|cpu| unsafe { libc::CPU_ISSET(*cpu, &set) })
        .collect();
    if cpus.is_empty() {
        return Err("driver has no allowed CPU".to_string());
    }
    Ok(cpus)
}

/// Run the calling thread, and the threads it spawns later, on `cpu` only.
fn pin_current_thread(cpu: usize) -> Result<(), String> {
    // SAFETY: the set is initialized before use and `cpu` came from
    // `allowed_cpus`, so it is below `CPU_SETSIZE`.
    let result = unsafe {
        let mut set: libc::cpu_set_t = std::mem::zeroed();
        libc::CPU_SET(cpu, &mut set);
        libc::sched_setaffinity(0, std::mem::size_of::<libc::cpu_set_t>(), &set)
    };
    if result != 0 {
        return Err(format!(
            "pin driver thread to CPU {cpu} failed: {}",
            std::io::Error::last_os_error()
        ));
    }
    Ok(())
}

/// Let the calling thread wake from a sleep as soon as the time is up. By default
/// the kernel may add 50 us, and requests would go out that much behind schedule.
fn sleep_precisely() -> Result<(), String> {
    // SAFETY: this only changes the timer slack of the calling thread.
    if unsafe { libc::prctl(libc::PR_SET_TIMERSLACK, 1 as libc::c_ulong) } != 0 {
        return Err(format!(
            "set driver timer slack failed: {}",
            std::io::Error::last_os_error()
        ));
    }
    Ok(())
}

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

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::HashMap;
    use std::io::{Read, Write};
    use std::net::{TcpListener, TcpStream};
    use std::sync::atomic::AtomicBool;

    use memcached_common::protocol::{
        HEADER_LEN, Opcode, Request, RequestHeader, Status, build_get_response, build_response,
        parse_request,
    };

    #[test]
    fn pinned_thread_and_the_threads_it_spawns_run_on_one_cpu() {
        let cpu = *allowed_cpus().unwrap().last().unwrap();
        let spawned = thread::spawn(move || {
            pin_current_thread(cpu).unwrap();
            thread::spawn(allowed_cpus).join().unwrap()
        })
        .join()
        .unwrap();
        assert_eq!(spawned, Ok(vec![cpu]));
    }

    #[test]
    fn recording_reservation_counts_warmup_and_measured_phases() {
        let cfg = DriverConfig {
            duration: Duration::from_secs(999),
            rate_phases: vec![
                RatePhase {
                    name: "warmup".into(),
                    duration: Duration::from_secs(2),
                    rate_rps: 1000.0,
                    measured: false,
                },
                RatePhase {
                    name: "high".into(),
                    duration: Duration::from_secs(1),
                    rate_rps: 10000.0,
                    measured: true,
                },
            ],
            connections: 2,
            pipeline_window: 4,
            ..DriverConfig::default()
        };
        let capacity = prepared_record_capacity(&cfg).unwrap();
        assert!((13_200..15_000).contains(&capacity));
        assert!(
            prepared_record_capacity(&DriverConfig {
                rate_rps: f64::MAX,
                ..DriverConfig::default()
            })
            .is_err()
        );
        assert!(
            prepared_record_capacity(&DriverConfig {
                connections: usize::MAX,
                pipeline_window: 2,
                ..DriverConfig::default()
            })
            .is_err()
        );
    }

    #[test]
    fn recording_growth_preserves_outputs_but_rejects_latency_measurement() {
        let (addr, stop, server) = start_mock_memcached();
        let out_dir = std::env::temp_dir().join(format!(
            "eval-memcached-recording-growth-{}",
            std::process::id()
        ));
        let cfg = DriverConfig {
            addr: addr.clone(),
            keyspace: 16,
            value_bytes: 32,
            connections: 2,
            pipeline_window: 4,
            rate_rps: 800.0,
            duration: Duration::from_millis(150),
            warmup_ops: 0,
            out_dir: out_dir.clone(),
            ..DriverConfig::default()
        };
        let mut prepared = prepare_measured(&cfg).unwrap();
        prepared.records = Vec::new();
        let result = run_prepared(prepared, None, None);
        stop.store(true, Ordering::Relaxed);
        let _ = TcpStream::connect(&addr);
        server.join().unwrap().unwrap();
        assert!(result.unwrap_err().contains("prepared capacity"));
        assert!(out_dir.join("raw/latency.csv").exists());
        assert!(
            fs::read_to_string(out_dir.join("summary.json"))
                .unwrap()
                .contains("\"latency_valid\": false")
        );
        assert!(
            fs::read_to_string(out_dir.join("recording.json"))
                .unwrap()
                .contains("\"grew_during_measurement\": true")
        );
        fs::remove_dir_all(out_dir).unwrap();
    }

    #[test]
    fn percentile_handles_empty_and_nearest_rank() {
        assert_eq!(percentile(&[], 0.99), 0);
        assert_eq!(percentile(&[1, 2, 3, 4], 0.50), 2);
        assert_eq!(percentile(&[1, 2, 3, 4], 0.99), 4);
    }

    #[test]
    fn loss_adjusted_percentile_counts_missing_completions() {
        assert_eq!(loss_adjusted_percentile(&[], 0, 0.99), Some(0));
        assert_eq!(loss_adjusted_percentile(&[10, 20, 30], 5, 0.50), Some(30));
        assert_eq!(loss_adjusted_percentile(&[10, 20, 30], 5, 0.99), None);
    }

    #[test]
    fn validates_pipeline_window_must_be_positive() {
        let cfg = DriverConfig {
            pipeline_window: 0,
            ..DriverConfig::default()
        };
        assert!(
            validate_config(&cfg)
                .unwrap_err()
                .contains("pipeline_window")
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
        validate_config(&cfg).expect("unmeasured zero-rate drain phase should validate");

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
    fn summarize_converts_server_timing_cycles() {
        let cfg = DriverConfig {
            server_tsc_khz: Some(1_000_000),
            ..DriverConfig::default()
        };
        let records = vec![LatencyRecord {
            request_id: 1,
            op: OperationKind::Get,
            key_id: 7,
            submit_ns: 0,
            wire_submit_ns: 10,
            complete_ns: 100,
            rtt_ns: 100,
            pipeline_wait_ns: 10,
            wire_rtt_ns: 90,
            server_rx_ready_tsc: 9_000,
            server_recv_done_tsc: 10_000,
            server_exec_start_tsc: 11_000,
            server_exec_end_tsc: 12_500,
            server_reply_start_tsc: 13_000,
            server_rx_ready_to_reply_start_cycles: 4_000,
            server_recv_to_reply_start_cycles: 3_000,
            server_exec_cycles: 1_500,
            status: Status::NoError,
            bytes: 32,
            scheduled_ns: 0,
            scheduled_latency_ns: 100,
        }];

        let summary = summarize(&cfg, &records, Duration::from_millis(1));

        assert_eq!(summary.server_timing_samples, 1);
        assert_eq!(summary.server_rx_ready_timing_samples, 1);
        assert_eq!(summary.server_rx_ready_to_reply_start_p99_cycles, 4_000);
        assert_eq!(summary.server_rx_ready_to_reply_start_p99_ns, 4_000);
        assert_eq!(summary.server_recv_to_reply_start_p99_cycles, 3_000);
        assert_eq!(summary.server_recv_to_reply_start_p99_ns, 3_000);
        assert_eq!(summary.server_exec_p99_cycles, 1_500);
        assert_eq!(summary.server_exec_p99_ns, 1_500);
    }

    #[test]
    fn summarize_excludes_unmeasured_rate_phases() {
        let cfg = DriverConfig {
            rate_phases: vec![
                RatePhase {
                    name: "warmup".to_string(),
                    duration: Duration::from_secs(1),
                    rate_rps: 1000.0,
                    measured: false,
                },
                RatePhase {
                    name: "measured".to_string(),
                    duration: Duration::from_secs(1),
                    rate_rps: 1000.0,
                    measured: true,
                },
            ],
            ..DriverConfig::default()
        };
        let mut records = Vec::new();
        for (idx, (submit_ns, rtt_ns)) in [
            (100_000_000u128, 10_000_000u64),
            (200_000_000u128, 20_000_000u64),
            (1_100_000_000u128, 100_000u64),
            (1_200_000_000u128, 200_000u64),
        ]
        .into_iter()
        .enumerate()
        {
            records.push(LatencyRecord {
                request_id: idx as u64 + 1,
                op: OperationKind::Get,
                key_id: 7,
                submit_ns,
                wire_submit_ns: submit_ns,
                complete_ns: submit_ns + rtt_ns as u128,
                rtt_ns,
                pipeline_wait_ns: 0,
                wire_rtt_ns: rtt_ns,
                server_rx_ready_tsc: 0,
                server_recv_done_tsc: 0,
                server_exec_start_tsc: 0,
                server_exec_end_tsc: 0,
                server_reply_start_tsc: 0,
                server_rx_ready_to_reply_start_cycles: 0,
                server_recv_to_reply_start_cycles: 0,
                server_exec_cycles: 0,
                status: Status::NoError,
                bytes: 32,
                scheduled_ns: submit_ns,
                scheduled_latency_ns: rtt_ns,
            });
        }

        let summary = summarize(&cfg, &records, Duration::from_secs(2));

        assert_eq!(summary.duration_s, 1.0);
        assert_eq!(summary.total_ops, 2);
        assert_eq!(summary.throughput_ops_s, 2.0);
        assert_eq!(summary.p99_ns, 200_000);
    }

    #[test]
    fn summarize_marks_loss_adjusted_p99_invalid_when_offered_work_is_missing() {
        let cfg = DriverConfig {
            rate_phases: vec![RatePhase {
                name: "measure".to_string(),
                duration: Duration::from_secs(1),
                rate_rps: 1000.0,
                measured: true,
            }],
            ..DriverConfig::default()
        };
        let records: Vec<LatencyRecord> = (0..950)
            .map(|idx| LatencyRecord {
                request_id: idx + 1,
                op: OperationKind::Get,
                key_id: 7,
                submit_ns: idx as u128 * 1_000_000,
                wire_submit_ns: idx as u128 * 1_000_000,
                complete_ns: idx as u128 * 1_000_000 + idx as u128 + 1,
                rtt_ns: idx + 1,
                pipeline_wait_ns: 0,
                wire_rtt_ns: idx + 1,
                server_rx_ready_tsc: 0,
                server_recv_done_tsc: 0,
                server_exec_start_tsc: 0,
                server_exec_end_tsc: 0,
                server_reply_start_tsc: 0,
                server_rx_ready_to_reply_start_cycles: 0,
                server_recv_to_reply_start_cycles: 0,
                server_exec_cycles: 0,
                status: Status::NoError,
                bytes: 32,
                scheduled_ns: idx as u128 * 1_000_000,
                scheduled_latency_ns: 10 * (idx + 1),
            })
            .collect();

        let summary = summarize_with_accounting(
            &cfg,
            &records,
            Duration::from_secs(1),
            RunAccountingSnapshot {
                scheduled_ops: 950,
                sent_ops: 950,
                late_schedule_miss_ops: 1,
                unsent_arrivals: 5,
            },
        );

        assert_eq!(summary.offered_ops, 1000);
        assert_eq!(summary.sent_ops, 950);
        assert_eq!(summary.total_ops, 950);
        assert_eq!(summary.missed_schedule_ops, 50);
        assert_eq!(summary.schedule_adherence_pct, 95.0);
        assert_eq!(summary.goodput_pct, 95.0);
        assert!(!summary.latency_valid);
        assert!(summary.p99_ns > 0);
        assert_eq!(summary.p99_loss_adjusted_ns, None);
        // 950 of 955 requests that were due have a reply, so rank 946 has one.
        assert_eq!(summary.arrivals, 955);
        assert_eq!(summary.unsent_arrivals, 5);
        assert_eq!(summary.scheduled_p99_ns, Some(9_460));
        assert_eq!(summary.scheduled_p999_ns, None);
    }

    #[test]
    fn rate_schedule_reports_phase_start_and_index() {
        let cfg = DriverConfig {
            rate_phases: vec![
                RatePhase {
                    name: "warmup".to_string(),
                    duration: Duration::from_secs(2),
                    rate_rps: 1000.0,
                    measured: false,
                },
                RatePhase {
                    name: "measured".to_string(),
                    duration: Duration::from_secs(3),
                    rate_rps: 5000.0,
                    measured: true,
                },
            ],
            ..DriverConfig::default()
        };

        assert_eq!(
            rate_schedule_for_elapsed(&cfg, Duration::from_millis(500)),
            Some(RateSchedule {
                phase_index: 0,
                phase_start: Duration::ZERO,
                phase_end: Duration::from_secs(2),
                rate_rps: 1000.0,
            })
        );
        assert_eq!(
            rate_schedule_for_elapsed(&cfg, Duration::from_secs(2)),
            Some(RateSchedule {
                phase_index: 1,
                phase_start: Duration::from_secs(2),
                phase_end: Duration::from_secs(5),
                rate_rps: 5000.0,
            })
        );
        assert_eq!(
            rate_schedule_for_elapsed(&cfg, Duration::from_secs(5)),
            None
        );
    }

    #[test]
    fn phase_change_drops_prior_schedule_debt() {
        let run_start = Instant::now();
        let now = run_start + Duration::from_millis(1_100);
        let mut current_phase = Some(0);
        let mut next_send = run_start + Duration::from_millis(200);

        align_send_schedule(
            RateSchedule {
                phase_index: 1,
                phase_start: Duration::from_secs(1),
                phase_end: Duration::from_secs(2),
                rate_rps: 1000.0,
            },
            run_start,
            now,
            &mut current_phase,
            &mut next_send,
        );

        assert_eq!(current_phase, Some(1));
        assert_eq!(next_send, now);
    }

    #[test]
    fn late_phase_wake_keeps_arrivals_from_phase_start() {
        let run_start = Instant::now();
        let now = run_start + Duration::from_micros(1_000_080);
        let mut current_phase = Some(0);
        let mut next_send = run_start + Duration::from_millis(990);

        align_send_schedule(
            RateSchedule {
                phase_index: 1,
                phase_start: Duration::from_secs(1),
                phase_end: Duration::from_millis(1_005),
                rate_rps: 100_000.0,
            },
            run_start,
            now,
            &mut current_phase,
            &mut next_send,
        );

        assert_eq!(current_phase, Some(1));
        assert_eq!(next_send, run_start + Duration::from_secs(1));
    }

    #[test]
    fn excessive_same_phase_lag_is_skipped() {
        let run_start = Instant::now();
        let now = run_start + Duration::from_millis(100);
        let mut current_phase = Some(0);
        let mut next_send = run_start + Duration::from_millis(10);

        align_send_schedule(
            RateSchedule {
                phase_index: 0,
                phase_start: Duration::ZERO,
                phase_end: Duration::from_secs(1),
                rate_rps: 1000.0,
            },
            run_start,
            now,
            &mut current_phase,
            &mut next_send,
        );

        assert_eq!(current_phase, Some(0));
        assert_eq!(next_send, now);
    }

    #[test]
    fn small_same_phase_lag_is_preserved() {
        let run_start = Instant::now();
        let now = run_start + Duration::from_millis(25);
        let mut current_phase = Some(0);
        let original_next_send = run_start + Duration::from_millis(10);
        let mut next_send = original_next_send;

        align_send_schedule(
            RateSchedule {
                phase_index: 0,
                phase_start: Duration::ZERO,
                phase_end: Duration::from_secs(1),
                rate_rps: 1000.0,
            },
            run_start,
            now,
            &mut current_phase,
            &mut next_send,
        );

        assert_eq!(current_phase, Some(0));
        assert_eq!(next_send, original_next_send);
    }

    #[test]
    fn shared_operation_generator_is_deterministic() {
        let mut a = OperationGenerator::new(WorkloadProfile::YcsbB, 128, 7, 0.99);
        let mut b = OperationGenerator::new(WorkloadProfile::YcsbB, 128, 7, 0.99);
        for id in 1..100 {
            assert_eq!(a.next(id), b.next(id));
        }
    }

    #[test]
    fn run_workload_supports_pipelined_connections_against_mock_server() {
        let (addr, stop, server) = start_mock_memcached();
        let out_dir = std::env::temp_dir().join(format!(
            "eval-memcached-pipeline-test-{}",
            std::process::id()
        ));
        let _ = std::fs::remove_dir_all(&out_dir);

        let cfg = DriverConfig {
            addr: addr.clone(),
            keyspace: 16,
            value_bytes: 32,
            cache_mb: 8,
            connections: 2,
            pipeline_window: 4,
            rate_rps: 800.0,
            duration: Duration::from_millis(150),
            warmup_ops: 16,
            out_dir: out_dir.clone(),
            ..DriverConfig::default()
        };

        let summary = run_workload(&cfg, None, None).expect("pipelined mock workload should run");
        assert_eq!(summary.pipeline_window, 4);
        assert!(summary.total_ops > 0);
        assert_eq!(summary.errors, 0);
        assert!(out_dir.join("raw/latency.csv").exists());
        assert!(out_dir.join("summary.json").exists());
        assert!(
            fs::read_to_string(out_dir.join("recording.json"))
                .unwrap()
                .contains("\"grew_during_measurement\": false")
        );
        let latency_csv =
            std::fs::read_to_string(out_dir.join("raw/latency.csv")).expect("read latency csv");
        let header = latency_csv.lines().next().expect("latency csv header");
        assert!(header.contains("server_recv_to_reply_start_ns"));
        assert!(header.contains("server_exec_ns"));
        let summary_json =
            std::fs::read_to_string(out_dir.join("summary.json")).expect("read summary json");
        assert!(summary_json.contains("\"server_tsc_khz\": null"));
        assert!(summary_json.contains("\"server_timing_samples\": 0"));

        stop.store(true, Ordering::Relaxed);
        let _ = TcpStream::connect(&addr);
        server
            .join()
            .expect("mock server thread should join")
            .expect("mock server should not fail");
        let _ = std::fs::remove_dir_all(out_dir);
    }

    #[test]
    fn run_workload_honors_zero_rate_drain_phases_against_mock_server() {
        let (addr, stop, server) = start_mock_memcached();
        let out_dir = std::env::temp_dir().join(format!(
            "eval-memcached-zero-rate-phase-test-{}",
            std::process::id()
        ));
        let _ = std::fs::remove_dir_all(&out_dir);

        let cfg = DriverConfig {
            addr: addr.clone(),
            keyspace: 16,
            value_bytes: 32,
            cache_mb: 8,
            connections: 2,
            pipeline_window: 2,
            rate_rps: 1000.0,
            rate_phases: vec![
                RatePhase {
                    name: "prime".to_string(),
                    duration: Duration::from_millis(80),
                    rate_rps: 1000.0,
                    measured: false,
                },
                RatePhase {
                    name: "drain".to_string(),
                    duration: Duration::from_millis(80),
                    rate_rps: 0.0,
                    measured: false,
                },
                RatePhase {
                    name: "measure".to_string(),
                    duration: Duration::from_millis(120),
                    rate_rps: 1000.0,
                    measured: true,
                },
                RatePhase {
                    name: "cooldown".to_string(),
                    duration: Duration::from_millis(80),
                    rate_rps: 0.0,
                    measured: false,
                },
            ],
            duration: Duration::from_millis(360),
            warmup_ops: 16,
            out_dir: out_dir.clone(),
            ..DriverConfig::default()
        };

        let summary = run_workload(&cfg, None, None).expect("zero-rate phased workload should run");
        assert!((summary.duration_s - 0.12).abs() < 1e-9);
        assert!(summary.total_ops > 0);
        assert_eq!(summary.errors, 0);
        let phase_accounting = std::fs::read_to_string(out_dir.join("phase-accounting.csv"))
            .expect("phase accounting exists after workload");
        let sent: Vec<u64> = phase_accounting
            .lines()
            .skip(1)
            .map(|line| line.split(',').nth(1).unwrap().parse().unwrap())
            .collect();
        assert_eq!(sent.len(), 4);
        assert_eq!(sent[0], 0); // Unmeasured priming is excluded.
        assert_eq!(sent[1], 0); // Zero-rate drain.
        assert_eq!(sent[2], summary.sent_ops);
        assert_eq!(sent[3], 0); // Zero-rate cooldown.

        let latency_csv =
            std::fs::read_to_string(out_dir.join("raw/latency.csv")).expect("read latency csv");
        for line in latency_csv.lines().skip(1) {
            let cols: Vec<&str> = line.split(',').collect();
            let submit_ns = cols
                .get(3)
                .expect("submit_ns column")
                .parse::<u128>()
                .expect("submit_ns parses");
            let wire_submit_ns = cols
                .get(4)
                .expect("wire_submit_ns column")
                .parse::<u128>()
                .expect("wire_submit_ns parses");
            assert!(
                submit_ns < 80_000_000 || (160_000_000..280_000_000).contains(&submit_ns),
                "request submitted during zero-rate drain/cooldown at {submit_ns}ns"
            );
            assert!(
                wire_submit_ns < 80_000_000 || (160_000_000..280_000_000).contains(&wire_submit_ns),
                "request sent during zero-rate drain/cooldown at {wire_submit_ns}ns"
            );
        }

        stop.store(true, Ordering::Relaxed);
        let _ = TcpStream::connect(&addr);
        server
            .join()
            .expect("mock server thread should join")
            .expect("mock server should not fail");
        let _ = std::fs::remove_dir_all(out_dir);
    }

    #[test]
    fn scheduled_latency_counts_the_wait_behind_a_slow_server() {
        const RATE_RPS: f64 = 1000.0;
        const DURATION: Duration = Duration::from_millis(500);
        const STALL: Duration = Duration::from_millis(200);

        // Answers at once, except that the tenth reply takes `STALL`.
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap().to_string();
        let server = thread::spawn(move || {
            // The first connection is the warmup, the second one the measurement.
            for connection in 0..2 {
                let (mut stream, _) = listener.accept().unwrap();
                let mut requests = 0;
                let mut header = [0u8; HEADER_LEN];
                while stream.read_exact(&mut header).is_ok() {
                    let header = RequestHeader::decode(&header).unwrap();
                    let mut body = vec![0u8; header.total_body_len as usize];
                    stream.read_exact(&mut body).unwrap();
                    requests += 1;
                    if connection == 1 && requests == 10 {
                        thread::sleep(STALL);
                    }
                    let status = Status::NoError;
                    let reply = build_response(header.opcode, status, header.opaque, &[], &[], &[]);
                    if stream.write_all(&reply).is_err() {
                        break;
                    }
                }
            }
        });

        let out_dir = std::env::temp_dir().join(format!(
            "eval-memcached-scheduled-latency-{}",
            std::process::id()
        ));
        let cfg = DriverConfig {
            addr,
            keyspace: 1,
            value_bytes: 8,
            connections: 1,
            pipeline_window: 1,
            rate_rps: RATE_RPS,
            duration: DURATION,
            warmup_ops: 1,
            out_dir: out_dir.clone(),
            ..DriverConfig::default()
        };
        let summary = run_workload(&cfg, None, None).unwrap();
        server.join().unwrap();

        // About 200 requests come due during the stall. The driver sends one of them
        // late and drops the others, so `p95_ns` sees two slow requests.
        assert!(summary.unsent_arrivals > 100, "{summary:?}");
        assert_eq!(summary.arrivals, summary.sent_ops + summary.unsent_arrivals);
        assert!(summary.p95_ns < STALL.as_nanos() as u64 / 2, "{summary:?}");
        assert_eq!(summary.scheduled_p95_ns, None, "{summary:?}");

        let csv = fs::read_to_string(out_dir.join("raw/latency.csv")).unwrap();
        let mut lines = csv.lines();
        assert!(
            lines
                .next()
                .unwrap()
                .ends_with(",scheduled_ns,scheduled_latency_ns")
        );
        for line in lines {
            let columns: Vec<&str> = line.split(',').collect();
            let number = |index: usize| columns[index].parse::<u64>().unwrap();
            let (submit, complete, rtt) = (number(3), number(5), number(6));
            let (scheduled, latency) = (number(22), number(23));
            assert!(scheduled <= submit);
            assert!(latency >= rtt);
            assert!(latency.abs_diff(complete - scheduled) <= 1);
        }
        let json = fs::read_to_string(out_dir.join("summary.json")).unwrap();
        assert!(json.contains("\"scheduled_p95_ns\": null"));
        fs::remove_dir_all(out_dir).unwrap();
    }

    type MockStore = Arc<Mutex<HashMap<Vec<u8>, (u32, Vec<u8>)>>>;

    fn start_mock_memcached() -> (
        String,
        Arc<AtomicBool>,
        thread::JoinHandle<Result<(), String>>,
    ) {
        let listener = TcpListener::bind("127.0.0.1:0").expect("bind mock memcached");
        listener
            .set_nonblocking(true)
            .expect("set mock listener nonblocking");
        let addr = listener.local_addr().unwrap().to_string();
        let stop = Arc::new(AtomicBool::new(false));
        let store: MockStore = Arc::new(Mutex::new(HashMap::new()));
        let stop_t = stop.clone();
        let server = thread::spawn(move || -> Result<(), String> {
            let mut handlers = Vec::new();
            while !stop_t.load(Ordering::Relaxed) {
                match listener.accept() {
                    Ok((stream, _)) => {
                        let store_t = store.clone();
                        handlers.push(thread::spawn(move || {
                            handle_mock_connection(stream, store_t)
                        }));
                    }
                    Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => {
                        thread::sleep(Duration::from_millis(2));
                    }
                    Err(e) => return Err(format!("mock accept failed: {e}")),
                }
            }
            for handler in handlers {
                handler
                    .join()
                    .map_err(|_| "mock connection handler panicked".to_string())??;
            }
            Ok(())
        });
        (addr, stop, server)
    }

    fn handle_mock_connection(mut stream: TcpStream, store: MockStore) -> Result<(), String> {
        loop {
            let mut header_bytes = [0u8; HEADER_LEN];
            match stream.read_exact(&mut header_bytes) {
                Ok(()) => {}
                Err(e)
                    if e.kind() == std::io::ErrorKind::UnexpectedEof
                        || e.kind() == std::io::ErrorKind::ConnectionReset =>
                {
                    return Ok(());
                }
                Err(e) => return Err(format!("mock read header failed: {e}")),
            }
            let header = RequestHeader::decode(&header_bytes)
                .map_err(|e| format!("mock decode header failed: {e:?}"))?;
            let mut body = vec![0u8; header.total_body_len as usize];
            stream
                .read_exact(&mut body)
                .map_err(|e| format!("mock read body failed: {e}"))?;
            let request = parse_request(header, &body)
                .map_err(|e| format!("mock parse request failed: {e:?}"))?;
            let response = match request {
                Request::Get { key } => {
                    let got = store.lock().unwrap().get(key).cloned();
                    match got {
                        Some((flags, value)) => {
                            build_get_response(Status::NoError, header.opaque, flags, &value)
                        }
                        None => build_get_response(Status::KeyNotFound, header.opaque, 0, &[]),
                    }
                }
                Request::Set {
                    key, value, flags, ..
                } => {
                    store
                        .lock()
                        .unwrap()
                        .insert(key.to_vec(), (flags, value.to_vec()));
                    build_response(
                        Opcode::Set as u8,
                        Status::NoError,
                        header.opaque,
                        &[],
                        &[],
                        &[],
                    )
                }
                Request::Delete { key } => {
                    let status = if store.lock().unwrap().remove(key).is_some() {
                        Status::NoError
                    } else {
                        Status::KeyNotFound
                    };
                    build_response(Opcode::Delete as u8, status, header.opaque, &[], &[], &[])
                }
                Request::Noop => build_response(
                    Opcode::Noop as u8,
                    Status::NoError,
                    header.opaque,
                    &[],
                    &[],
                    &[],
                ),
                Request::Quit => {
                    let response = build_response(
                        Opcode::Quit as u8,
                        Status::NoError,
                        header.opaque,
                        &[],
                        &[],
                        &[],
                    );
                    stream
                        .write_all(&response)
                        .map_err(|e| format!("mock write quit failed: {e}"))?;
                    return Ok(());
                }
                Request::Unknown => build_response(
                    header.opcode,
                    Status::UnknownCommand,
                    header.opaque,
                    &[],
                    &[],
                    &[],
                ),
            };
            stream
                .write_all(&response)
                .map_err(|e| format!("mock write response failed: {e}"))?;
        }
    }
}
