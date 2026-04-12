#![no_std]

extern crate alloc;

use alloc::vec::Vec;
use core::sync::atomic::{AtomicU64, Ordering};

use hyperflux_common::metrics::{
    PROBE_SPAWN_BASELINE_OVERHEAD, PROBE_SPAWN_CALL_MAX, PROBE_SPAWN_CALL_MIN,
    PROBE_SPAWN_CALL_P50, PROBE_SPAWN_CALL_P90, PROBE_SPAWN_CALL_P99,
    PROBE_SPAWN_JOIN_RT_MAX, PROBE_SPAWN_JOIN_RT_MIN, PROBE_SPAWN_JOIN_RT_P50,
    PROBE_SPAWN_JOIN_RT_P90, PROBE_SPAWN_JOIN_RT_P99, PROBE_SPAWN_NO_RDTSCP,
    PROBE_SPAWN_TCACHE_STATE_FAIL, PROBE_SPAWN_TO_ENTRY_MAX, PROBE_SPAWN_TO_ENTRY_MIN,
    PROBE_SPAWN_TO_ENTRY_P50, PROBE_SPAWN_TO_ENTRY_P90, PROBE_SPAWN_TO_ENTRY_P99,
};
pub use hyperflux_common::bench_stats::{compute_percentiles, Percentiles};

use hyperflux_fluxos::fluxos::experimental::{
    MetricsWriter, cpuid_has_rdtscp, read_tsc_serialized,
};
use hyperflux_fluxos::fluxos::experimental::runtime::{get_percpu, preempt_disable, preempt_enable};
use hyperflux_fluxos::spawn;
use hyperflux_fluxos::serial_println;

pub const MEASUREMENT_COUNT: usize = 1000;
pub const WARMUP_COUNT: usize = 30;

#[derive(Clone, Copy)]
pub enum MetricKind {
    SpawnCall,
    SpawnToEntry,
    SpawnJoinRoundtrip,
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub enum ConfigKind {
    Cold,
    WarmFast,
    WarmSlow,
}

pub static ENTRY_TSC: AtomicU64 = AtomicU64::new(0);

pub static mut SAMPLE_BUFFER: [u64; MEASUREMENT_COUNT] = [0; MEASUREMENT_COUNT];

fn noop_worker() {
    ENTRY_TSC.store(read_tsc_serialized(), Ordering::Release);
}

fn drain_preempt_pending() {
    preempt_enable();
    preempt_disable();
}

fn assert_tcache_state_for(config: ConfigKind) -> bool {
    let percpu = get_percpu();
    let thread_local = &percpu.thread_tcache_local;
    let stack_local = &percpu.stack_tcache_local;

    match config {
        // Cold = "natural post-boot state". The probe cannot forcibly drain
        // the tcache through the public spawn() API (spawn only adds to the
        // cache, never removes from it). Cold therefore measures whatever
        // magazine state exists after FluxOS boot, with no probe warmup.
        ConfigKind::Cold => true,
        ConfigKind::WarmFast => {
            thread_local.has_loaded()
                && thread_local.rounds() > 0
                && stack_local.has_loaded()
                && stack_local.rounds() > 0
        }
        ConfigKind::WarmSlow => {
            thread_local.has_previous() && stack_local.has_previous()
        }
    }
}

fn prep_tcache_state(config: ConfigKind) {
    match config {
        ConfigKind::Cold => {}
        ConfigKind::WarmFast => {
            if let Ok(h) = spawn(noop_worker) {
                h.join();
            }
        }
        ConfigKind::WarmSlow => {
            const BATCH: usize = hyperflux_common::tcache::DEFAULT_MAGAZINE_SIZE * 3;
            let mut handles: Vec<_> = Vec::with_capacity(BATCH);
            for _ in 0..BATCH {
                if let Ok(h) = spawn(noop_worker) {
                    handles.push(h);
                }
            }
            for h in handles {
                h.join();
            }
        }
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

fn measure_spawn_call() {
    for _ in 0..WARMUP_COUNT {
        if let Ok(h) = spawn(noop_worker) {
            h.join();
        }
    }
    for i in 0..MEASUREMENT_COUNT {
        let start = read_tsc_serialized();
        let h = match spawn(noop_worker) {
            Ok(h) => h,
            Err(_) => {
                unsafe {
                    (*(&raw mut SAMPLE_BUFFER))[i] = u64::MAX;
                }
                continue;
            }
        };
        let end = read_tsc_serialized();
        unsafe {
            (*(&raw mut SAMPLE_BUFFER))[i] = end.wrapping_sub(start);
        }
        h.join();
    }
}

fn measure_spawn_to_entry() {
    for _ in 0..WARMUP_COUNT {
        ENTRY_TSC.store(0, Ordering::Release);
        if let Ok(h) = spawn(noop_worker) {
            h.join();
        }
    }
    for i in 0..MEASUREMENT_COUNT {
        ENTRY_TSC.store(0, Ordering::Release);
        let start = read_tsc_serialized();
        let h = match spawn(noop_worker) {
            Ok(h) => h,
            Err(_) => {
                unsafe {
                    (*(&raw mut SAMPLE_BUFFER))[i] = u64::MAX;
                }
                continue;
            }
        };
        h.join();
        let entry = ENTRY_TSC.load(Ordering::Acquire);
        unsafe {
            (*(&raw mut SAMPLE_BUFFER))[i] = entry.wrapping_sub(start);
        }
    }
}

fn measure_spawn_join_roundtrip() {
    for _ in 0..WARMUP_COUNT {
        if let Ok(h) = spawn(noop_worker) {
            h.join();
        }
    }
    for i in 0..MEASUREMENT_COUNT {
        let start = read_tsc_serialized();
        let h = match spawn(noop_worker) {
            Ok(h) => h,
            Err(_) => {
                unsafe {
                    (*(&raw mut SAMPLE_BUFFER))[i] = u64::MAX;
                }
                continue;
            }
        };
        h.join();
        let end = read_tsc_serialized();
        unsafe {
            (*(&raw mut SAMPLE_BUFFER))[i] = end.wrapping_sub(start);
        }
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

pub fn run_bench(config: ConfigKind) {
    let writer = MetricsWriter::init(0);

    if !cpuid_has_rdtscp() {
        writer.record_with_value(PROBE_SPAWN_NO_RDTSCP, 0);
        writer.seal();
        serial_println!("probe done");
        return;
    }

    preempt_disable();
    drain_preempt_pending();

    prep_tcache_state(config);

    if !assert_tcache_state_for(config) {
        writer.record_with_value(PROBE_SPAWN_TCACHE_STATE_FAIL, 0);
        writer.seal();
        preempt_enable();
        serial_println!("probe done");
        return;
    }

    let overhead = measure_baseline_overhead();
    writer.record_with_value(PROBE_SPAWN_BASELINE_OVERHEAD, overhead);

    measure_spawn_call();
    let call_buf: &mut [u64] = unsafe { &mut *(&raw mut SAMPLE_BUFFER) };
    let p_call = compute_percentiles(call_buf);
    publish_results(&writer, MetricKind::SpawnCall, &p_call);

    measure_spawn_to_entry();
    let entry_buf: &mut [u64] = unsafe { &mut *(&raw mut SAMPLE_BUFFER) };
    let p_entry = compute_percentiles(entry_buf);
    publish_results(&writer, MetricKind::SpawnToEntry, &p_entry);

    measure_spawn_join_roundtrip();
    let join_buf: &mut [u64] = unsafe { &mut *(&raw mut SAMPLE_BUFFER) };
    let p_join = compute_percentiles(join_buf);
    publish_results(&writer, MetricKind::SpawnJoinRoundtrip, &p_join);

    writer.seal();
    preempt_enable();
    serial_println!("probe done");
}
