#![no_std]

use core::sync::atomic::{AtomicU64, Ordering};

pub use hyperflux_common::bench_stats::{Percentiles, compute_percentiles};
use hyperflux_common::metrics::{
    PROBE_SPAWN_BASELINE_OVERHEAD, PROBE_SPAWN_CALL_MAX, PROBE_SPAWN_CALL_MIN,
    PROBE_SPAWN_CALL_P50, PROBE_SPAWN_CALL_P90, PROBE_SPAWN_CALL_P99, PROBE_SPAWN_DONE,
    PROBE_SPAWN_FIRST_N_CALL_BASE, PROBE_SPAWN_FIRST_N_COUNT, PROBE_SPAWN_FIRST_N_JOIN_RT_BASE,
    PROBE_SPAWN_FIRST_N_TO_ENTRY_BASE, PROBE_SPAWN_JOIN_RT_MAX, PROBE_SPAWN_JOIN_RT_MIN,
    PROBE_SPAWN_JOIN_RT_P50, PROBE_SPAWN_JOIN_RT_P90, PROBE_SPAWN_JOIN_RT_P99,
    PROBE_SPAWN_NO_RDTSCP, PROBE_SPAWN_TCACHE_AFTER_MEASURE, PROBE_SPAWN_TCACHE_AFTER_PREP,
    PROBE_SPAWN_TCACHE_AFTER_WARMUP, PROBE_SPAWN_TCACHE_INITIAL, PROBE_SPAWN_TCACHE_STATE_FAIL,
    PROBE_SPAWN_TO_ENTRY_MAX, PROBE_SPAWN_TO_ENTRY_MIN, PROBE_SPAWN_TO_ENTRY_P50,
    PROBE_SPAWN_TO_ENTRY_P90, PROBE_SPAWN_TO_ENTRY_P99,
};

use hyperflux_fluxos::fluxos::experimental::runtime::{
    preempt_disable, preempt_enable, spawn_tcache_state,
};
use hyperflux_fluxos::fluxos::experimental::{
    MetricsWriter, cpuid_has_rdtscp, read_tsc_serialized,
};
use hyperflux_fluxos::fluxos::runtime::env_var;
use hyperflux_fluxos::serial_println;
use hyperflux_fluxos::{spawn, spawn_detached, yield_to_ready};

pub const MEASUREMENT_COUNT: usize = 1000;
pub const WARMUP_COUNT: usize = 30;
pub const FIRST_N_COUNT: usize = PROBE_SPAWN_FIRST_N_COUNT;

#[derive(Clone, Copy, PartialEq, Eq)]
pub enum MetricKind {
    SpawnCall,
    SpawnToEntry,
    SpawnJoinRoundtrip,
}

impl MetricKind {
    fn from_env(value: Option<&str>) -> Option<Self> {
        match value {
            Some("spawn_call") => Some(Self::SpawnCall),
            Some("spawn_to_entry") => Some(Self::SpawnToEntry),
            Some("spawn_join_roundtrip") => Some(Self::SpawnJoinRoundtrip),
            _ => None,
        }
    }

    fn first_n_base(self) -> u16 {
        match self {
            Self::SpawnCall => PROBE_SPAWN_FIRST_N_CALL_BASE,
            Self::SpawnToEntry => PROBE_SPAWN_FIRST_N_TO_ENTRY_BASE,
            Self::SpawnJoinRoundtrip => PROBE_SPAWN_FIRST_N_JOIN_RT_BASE,
        }
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum BenchMode {
    SteadyHot,
    FirstN,
}

impl BenchMode {
    fn from_env() -> Self {
        match env_var("HF_UTHREAD_SPAWN_MODE") {
            Some("first_n") => Self::FirstN,
            _ => Self::SteadyHot,
        }
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum SpawnKind {
    Joinable,
    Detached,
}

impl SpawnKind {
    fn from_env() -> Self {
        match env_var("HF_UTHREAD_SPAWN_KIND") {
            Some("detached") => Self::Detached,
            _ => Self::Joinable,
        }
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum MetricSelection {
    All,
    One(MetricKind),
}

impl MetricSelection {
    fn from_env() -> Self {
        match env_var("HF_UTHREAD_SPAWN_METRIC") {
            Some("all") | None => Self::All,
            value => MetricKind::from_env(value)
                .map(Self::One)
                .unwrap_or(Self::All),
        }
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum PrepKind {
    None,
    WarmFast,
}

pub static ENTRY_TSC: AtomicU64 = AtomicU64::new(0);
static DONE_TSC: AtomicU64 = AtomicU64::new(0);

pub static mut SAMPLE_BUFFER: [u64; MEASUREMENT_COUNT] = [0; MEASUREMENT_COUNT];

fn noop_worker() {
    ENTRY_TSC.store(read_tsc_serialized(), Ordering::Release);
}

fn noop_detached_worker() {
    ENTRY_TSC.store(read_tsc_serialized(), Ordering::Release);
    DONE_TSC.store(1, Ordering::Release);
}

fn wait_detached_worker_done() {
    while DONE_TSC.load(Ordering::Acquire) == 0 {
        yield_to_ready();
    }
}

fn run_one_spawn(kind: SpawnKind) -> bool {
    match kind {
        SpawnKind::Joinable => match spawn(noop_worker) {
            Ok(h) => {
                h.join();
                true
            }
            Err(_) => false,
        },
        SpawnKind::Detached => {
            DONE_TSC.store(0, Ordering::Release);
            if spawn_detached(noop_detached_worker).is_err() {
                return false;
            }
            wait_detached_worker_done();
            true
        }
    }
}

fn drain_preempt_pending() {
    preempt_enable();
    preempt_disable();
}

fn pack_tcache_state() -> u64 {
    let state = spawn_tcache_state();
    let mut packed = 0u64;
    if state.thread_has_loaded {
        packed |= 1 << 0;
    }
    if state.thread_has_previous {
        packed |= 1 << 1;
    }
    if state.stack_has_loaded {
        packed |= 1 << 2;
    }
    if state.stack_has_previous {
        packed |= 1 << 3;
    }
    if state.join_has_loaded {
        packed |= 1 << 4;
    }
    if state.join_has_previous {
        packed |= 1 << 5;
    }
    packed |= ((state.thread_rounds as u64) & 0xffff) << 8;
    packed |= ((state.stack_rounds as u64) & 0xffff) << 24;
    packed |= ((state.join_rounds as u64) & 0xffff) << 40;
    packed
}

fn record_tcache_state(writer: &MetricsWriter, probe_id: u16) {
    writer.record_with_value(probe_id, pack_tcache_state());
}

fn assert_tcache_state_for(prep: PrepKind, kind: SpawnKind) -> bool {
    let state = spawn_tcache_state();

    match prep {
        PrepKind::None => true,
        PrepKind::WarmFast => {
            state.thread_has_loaded
                && state.thread_rounds > 0
                && state.stack_has_loaded
                && state.stack_rounds > 0
                && (kind == SpawnKind::Detached
                    || (state.join_has_loaded && state.join_rounds > 0))
        }
    }
}

fn prep_tcache_state(prep: PrepKind, kind: SpawnKind) {
    match prep {
        PrepKind::None => {}
        PrepKind::WarmFast => {
            let _ = run_one_spawn(kind);
        }
    }
}

fn run_spawn_warmup(kind: SpawnKind) {
    for _ in 0..WARMUP_COUNT {
        let _ = run_one_spawn(kind);
    }
}

fn measure_baseline_overhead() -> u64 {
    for i in 0..MEASUREMENT_COUNT {
        let start = read_tsc_serialized();
        let end = read_tsc_serialized();
        unsafe {
            (*(&raw mut SAMPLE_BUFFER))[i] = end.wrapping_sub(start);
        }
    }
    let buf: &mut [u64] = unsafe { &mut *(&raw mut SAMPLE_BUFFER) };
    let p = compute_percentiles(buf);
    p.p50
}

#[inline(always)]
fn first_n_probe_id(metric: MetricKind, sample: usize) -> u16 {
    metric.first_n_base() + sample as u16
}

#[inline(always)]
fn maybe_record_first_n<const RECORD_FIRST_N: bool>(
    writer: &MetricsWriter,
    metric: MetricKind,
    sample_idx: usize,
    value: u64,
) {
    if RECORD_FIRST_N && sample_idx < FIRST_N_COUNT {
        writer.record_with_value(first_n_probe_id(metric, sample_idx), value);
    }
}

fn measure_spawn_call<const RECORD_FIRST_N: bool>(writer: &MetricsWriter, kind: SpawnKind) {
    for i in 0..MEASUREMENT_COUNT {
        match kind {
            SpawnKind::Joinable => {
                let start = read_tsc_serialized();
                let h = match spawn(noop_worker) {
                    Ok(h) => h,
                    Err(_) => {
                        unsafe {
                            (*(&raw mut SAMPLE_BUFFER))[i] = u64::MAX;
                        }
                        maybe_record_first_n::<RECORD_FIRST_N>(
                            writer,
                            MetricKind::SpawnCall,
                            i,
                            u64::MAX,
                        );
                        continue;
                    }
                };
                let end = read_tsc_serialized();
                let sample = end.wrapping_sub(start);
                unsafe {
                    (*(&raw mut SAMPLE_BUFFER))[i] = sample;
                }
                maybe_record_first_n::<RECORD_FIRST_N>(writer, MetricKind::SpawnCall, i, sample);
                h.join();
            }
            SpawnKind::Detached => {
                DONE_TSC.store(0, Ordering::Release);
                let start = read_tsc_serialized();
                if spawn_detached(noop_detached_worker).is_err() {
                    unsafe {
                        (*(&raw mut SAMPLE_BUFFER))[i] = u64::MAX;
                    }
                    maybe_record_first_n::<RECORD_FIRST_N>(
                        writer,
                        MetricKind::SpawnCall,
                        i,
                        u64::MAX,
                    );
                    continue;
                }
                let end = read_tsc_serialized();
                let sample = end.wrapping_sub(start);
                unsafe {
                    (*(&raw mut SAMPLE_BUFFER))[i] = sample;
                }
                maybe_record_first_n::<RECORD_FIRST_N>(writer, MetricKind::SpawnCall, i, sample);
                wait_detached_worker_done();
            }
        }
    }
}

fn measure_spawn_to_entry<const RECORD_FIRST_N: bool>(writer: &MetricsWriter, kind: SpawnKind) {
    for i in 0..MEASUREMENT_COUNT {
        ENTRY_TSC.store(0, Ordering::Release);
        DONE_TSC.store(0, Ordering::Release);
        let start = read_tsc_serialized();
        match kind {
            SpawnKind::Joinable => match spawn(noop_worker) {
                Ok(h) => h.join(),
                Err(_) => {
                    unsafe {
                        (*(&raw mut SAMPLE_BUFFER))[i] = u64::MAX;
                    }
                    maybe_record_first_n::<RECORD_FIRST_N>(
                        writer,
                        MetricKind::SpawnToEntry,
                        i,
                        u64::MAX,
                    );
                    continue;
                }
            },
            SpawnKind::Detached => {
                if spawn_detached(noop_detached_worker).is_err() {
                    unsafe {
                        (*(&raw mut SAMPLE_BUFFER))[i] = u64::MAX;
                    }
                    maybe_record_first_n::<RECORD_FIRST_N>(
                        writer,
                        MetricKind::SpawnToEntry,
                        i,
                        u64::MAX,
                    );
                    continue;
                }
                wait_detached_worker_done();
            }
        }
        let entry = ENTRY_TSC.load(Ordering::Acquire);
        let sample = entry.wrapping_sub(start);
        unsafe {
            (*(&raw mut SAMPLE_BUFFER))[i] = sample;
        }
        maybe_record_first_n::<RECORD_FIRST_N>(writer, MetricKind::SpawnToEntry, i, sample);
    }
}

fn measure_spawn_join_roundtrip<const RECORD_FIRST_N: bool>(
    writer: &MetricsWriter,
    kind: SpawnKind,
) {
    for i in 0..MEASUREMENT_COUNT {
        DONE_TSC.store(0, Ordering::Release);
        let start = read_tsc_serialized();
        match kind {
            SpawnKind::Joinable => {
                let h = match spawn(noop_worker) {
                    Ok(h) => h,
                    Err(_) => {
                        unsafe {
                            (*(&raw mut SAMPLE_BUFFER))[i] = u64::MAX;
                        }
                        maybe_record_first_n::<RECORD_FIRST_N>(
                            writer,
                            MetricKind::SpawnJoinRoundtrip,
                            i,
                            u64::MAX,
                        );
                        continue;
                    }
                };
                h.join();
            }
            SpawnKind::Detached => {
                if spawn_detached(noop_detached_worker).is_err() {
                    unsafe {
                        (*(&raw mut SAMPLE_BUFFER))[i] = u64::MAX;
                    }
                    maybe_record_first_n::<RECORD_FIRST_N>(
                        writer,
                        MetricKind::SpawnJoinRoundtrip,
                        i,
                        u64::MAX,
                    );
                    continue;
                }
                wait_detached_worker_done();
            }
        }
        let end = read_tsc_serialized();
        let sample = end.wrapping_sub(start);
        unsafe {
            (*(&raw mut SAMPLE_BUFFER))[i] = sample;
        }
        maybe_record_first_n::<RECORD_FIRST_N>(writer, MetricKind::SpawnJoinRoundtrip, i, sample);
    }
}

fn probe_ids_for(metric: MetricKind) -> (u16, u16, u16, u16, u16) {
    match metric {
        MetricKind::SpawnCall => (
            PROBE_SPAWN_CALL_MIN,
            PROBE_SPAWN_CALL_P50,
            PROBE_SPAWN_CALL_P90,
            PROBE_SPAWN_CALL_P99,
            PROBE_SPAWN_CALL_MAX,
        ),
        MetricKind::SpawnToEntry => (
            PROBE_SPAWN_TO_ENTRY_MIN,
            PROBE_SPAWN_TO_ENTRY_P50,
            PROBE_SPAWN_TO_ENTRY_P90,
            PROBE_SPAWN_TO_ENTRY_P99,
            PROBE_SPAWN_TO_ENTRY_MAX,
        ),
        MetricKind::SpawnJoinRoundtrip => (
            PROBE_SPAWN_JOIN_RT_MIN,
            PROBE_SPAWN_JOIN_RT_P50,
            PROBE_SPAWN_JOIN_RT_P90,
            PROBE_SPAWN_JOIN_RT_P99,
            PROBE_SPAWN_JOIN_RT_MAX,
        ),
    }
}

fn publish_results(writer: &MetricsWriter, metric: MetricKind, p: &Percentiles) {
    let (min_id, p50_id, p90_id, p99_id, max_id) = probe_ids_for(metric);
    writer.record_with_value(min_id, p.min);
    writer.record_with_value(p50_id, p.p50);
    writer.record_with_value(p90_id, p.p90);
    writer.record_with_value(p99_id, p.p99);
    writer.record_with_value(max_id, p.max);
}

fn run_metric(
    writer: &MetricsWriter,
    metric: MetricKind,
    kind: SpawnKind,
    warmup: bool,
    record_first_n: bool,
    after_warmup_recorded: &mut bool,
) {
    if warmup {
        run_spawn_warmup(kind);
    }
    if !*after_warmup_recorded {
        record_tcache_state(writer, PROBE_SPAWN_TCACHE_AFTER_WARMUP);
        *after_warmup_recorded = true;
    }

    match (metric, record_first_n) {
        (MetricKind::SpawnCall, false) => measure_spawn_call::<false>(writer, kind),
        (MetricKind::SpawnCall, true) => measure_spawn_call::<true>(writer, kind),
        (MetricKind::SpawnToEntry, false) => measure_spawn_to_entry::<false>(writer, kind),
        (MetricKind::SpawnToEntry, true) => measure_spawn_to_entry::<true>(writer, kind),
        (MetricKind::SpawnJoinRoundtrip, false) => {
            measure_spawn_join_roundtrip::<false>(writer, kind)
        }
        (MetricKind::SpawnJoinRoundtrip, true) => {
            measure_spawn_join_roundtrip::<true>(writer, kind)
        }
    }

    let buf: &mut [u64] = unsafe { &mut *(&raw mut SAMPLE_BUFFER) };
    let p = compute_percentiles(buf);
    publish_results(writer, metric, &p);
}

fn finish(writer: &MetricsWriter) {
    writer.record_with_value(PROBE_SPAWN_DONE, 1);
    writer.seal();
}

fn run_with_spec(
    prep: PrepKind,
    warmup: bool,
    selection: MetricSelection,
    kind: SpawnKind,
    record_first_n: bool,
) {
    let writer = MetricsWriter::init(0);

    if !cpuid_has_rdtscp() {
        writer.record_with_value(PROBE_SPAWN_NO_RDTSCP, 1);
        finish(&writer);
        serial_println!("probe done");
        return;
    }

    preempt_disable();
    drain_preempt_pending();

    record_tcache_state(&writer, PROBE_SPAWN_TCACHE_INITIAL);
    prep_tcache_state(prep, kind);
    record_tcache_state(&writer, PROBE_SPAWN_TCACHE_AFTER_PREP);

    if !assert_tcache_state_for(prep, kind) {
        writer.record_with_value(PROBE_SPAWN_TCACHE_STATE_FAIL, 1);
        finish(&writer);
        preempt_enable();
        serial_println!("probe done");
        return;
    }

    let overhead = measure_baseline_overhead();
    writer.record_with_value(PROBE_SPAWN_BASELINE_OVERHEAD, overhead);

    let mut after_warmup_recorded = false;
    match selection {
        MetricSelection::All => {
            run_metric(
                &writer,
                MetricKind::SpawnCall,
                kind,
                warmup,
                record_first_n,
                &mut after_warmup_recorded,
            );
            run_metric(
                &writer,
                MetricKind::SpawnToEntry,
                kind,
                warmup,
                record_first_n,
                &mut after_warmup_recorded,
            );
            run_metric(
                &writer,
                MetricKind::SpawnJoinRoundtrip,
                kind,
                warmup,
                record_first_n,
                &mut after_warmup_recorded,
            );
        }
        MetricSelection::One(metric) => {
            run_metric(
                &writer,
                metric,
                kind,
                warmup,
                record_first_n,
                &mut after_warmup_recorded,
            );
        }
    }

    if !after_warmup_recorded {
        record_tcache_state(&writer, PROBE_SPAWN_TCACHE_AFTER_WARMUP);
    }
    record_tcache_state(&writer, PROBE_SPAWN_TCACHE_AFTER_MEASURE);

    finish(&writer);
    preempt_enable();
    serial_println!("probe done");
}

pub fn run_env_bench() {
    let mode = BenchMode::from_env();
    let kind = SpawnKind::from_env();
    let selection = match (mode, MetricSelection::from_env()) {
        (BenchMode::FirstN, MetricSelection::All) => MetricSelection::One(MetricKind::SpawnCall),
        (_, selection) => selection,
    };

    match mode {
        BenchMode::SteadyHot => run_with_spec(PrepKind::WarmFast, true, selection, kind, false),
        BenchMode::FirstN => run_with_spec(PrepKind::None, false, selection, kind, true),
    }
}
