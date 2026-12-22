//! Measures FluxOS paths that every vCPU uses at once.
//!
//! One worker runs on each configured vCPU. The workers run these phases in
//! order, each after an untimed warmup:
//!
//! - `alloc_depot`: worker i allocates and frees batches of 128 objects of the
//!   i-th small size class, so each vCPU uses its own class and the tcache
//!   depot absorbs the batches.
//! - `alloc_depot_same`: the same, with every worker on the 64-byte class. The
//!   workers share one depot lock, so this is true sharing.
//! - `alloc_slab`: batches of 2048, which overflow the depot into the slab
//!   classes.
//! - `alloc_slab_same`: batches of 2048 with every worker on the 64-byte class,
//!   which no per-vCPU cache holds.
//! - `spawn_join`: each worker spawns a trivial thread on its own vCPU and
//!   joins it.
//! - `pingpong`: workers pair up, and a pinned thread on each side of a pair
//!   wakes the other through a `Notify`, so every wake crosses vCPUs.
//!
//! For each phase it prints one line: the operations completed, the TSC
//! cycles from the first worker's start to the last worker's end, and cycles
//! per operation per worker. Each worker first finds a vCPU of its own and then
//! runs pinned there, so `placed`, the number of vCPUs holding a worker, equals
//! `workers` in a valid run. A failed allocation or spawn prints
//! `contention_probe: failed:` and ends the run.

#![no_std]
#![no_main]

extern crate alloc;

use alloc::alloc::{Layout, alloc, dealloc};
use alloc::boxed::Box;
use alloc::sync::Arc;
use alloc::vec::Vec;
use core::sync::atomic::{AtomicU64, AtomicUsize, Ordering};

use hyperflux_fluxos::fluxos::experimental::{current_vcpu_id, read_tsc_serialized};
use hyperflux_fluxos::fluxos::runtime::configured_vcpus;
use hyperflux_fluxos::sync::Notify;
use hyperflux_fluxos::{serial_println, spawn_closure, spawn_pinned_closure, yield_now};

hyperflux_fluxos::entry!(main);

const SMALL_SIZES: [usize; 8] = [16, 32, 64, 128, 256, 512, 1024, 2048];
const DEPOT_BATCH: usize = 128;
const SLAB_BATCH: usize = 2048;
const ALLOC_ROUNDS: usize = 400;
const SLAB_ROUNDS: usize = 40;
const SPAWNS: usize = 4000;
const PINGPONGS: usize = 4000;
const WARMUP_DIVISOR: usize = 10;

/// One bit per vCPU that holds a worker.
static CLAIMED: AtomicU64 = AtomicU64::new(0);
static ARRIVED: AtomicUsize = AtomicUsize::new(0);
static PHASE_START: AtomicU64 = AtomicU64::new(u64::MAX);
static PHASE_END: AtomicU64 = AtomicU64::new(0);

/// Reports the failure and shuts the VM down. Other workers would otherwise
/// wait at a barrier, or for a partner, forever.
fn fail(what: &str) -> ! {
    serial_println!("contention_probe: failed: {}", what);
    unsafe {
        core::arch::asm!(
            "out dx, al",
            in("dx") hyperflux_common::SHUTDOWN_PORT,
            in("al") 0u8,
            options(nomem, nostack),
        );
    }
    loop {
        core::hint::spin_loop();
    }
}

/// Waits until all workers have arrived at barrier number `round`. Yielding
/// lets a pinned helper thread on this vCPU finish.
fn barrier(workers: usize, round: usize) {
    ARRIVED.fetch_add(1, Ordering::AcqRel);
    while ARRIVED.load(Ordering::Acquire) < workers * round {
        yield_now();
    }
}

/// Moves the calling worker until it is alone on its vCPU, and returns that vCPU.
fn claim_vcpu() -> usize {
    loop {
        let vcpu = current_vcpu_id();
        let bit = 1u64 << vcpu;
        if CLAIMED.fetch_or(bit, Ordering::AcqRel) & bit == 0 {
            return vcpu;
        }
        // Another worker holds this vCPU. Requeue so an idle vCPU can steal us.
        yield_now();
    }
}

fn alloc_rounds(size: usize, batch: usize, rounds: usize, slots: &mut Vec<*mut u8>) -> u64 {
    let layout = Layout::from_size_align(size, 8).unwrap();
    for _ in 0..rounds {
        for slot in slots.iter_mut().take(batch) {
            let ptr = unsafe { alloc(layout) };
            if ptr.is_null() {
                fail("allocation");
            }
            unsafe { ptr.write_volatile(1) };
            *slot = ptr;
        }
        for &ptr in slots.iter().take(batch) {
            unsafe { dealloc(ptr, layout) };
        }
    }
    (batch * rounds) as u64
}

fn spawn_rounds(count: usize) -> u64 {
    for _ in 0..count {
        match spawn_pinned_closure(Box::new(|| {})) {
            Ok(handle) => handle.join(),
            Err(_) => fail("spawn"),
        }
    }
    count as u64
}

/// Runs `count` round trips between this worker's vCPU and its partner's.
fn pingpong_rounds(mine: &Arc<Notify>, theirs: &Arc<Notify>, leader: bool, count: usize) -> u64 {
    let (mine, theirs) = (mine.clone(), theirs.clone());
    let side = spawn_pinned_closure(Box::new(move || {
        for _ in 0..count {
            if leader {
                theirs.notify_one();
                mine.wait();
            } else {
                mine.wait();
                theirs.notify_one();
            }
        }
    }));
    match side {
        Ok(handle) => handle.join(),
        Err(_) => fail("spawn"),
    }
    if leader { count as u64 } else { 0 }
}

struct Phase {
    name: &'static str,
    ops: AtomicU64,
}

const PHASES: [&str; 6] = [
    "alloc_depot",
    "alloc_depot_same",
    "alloc_slab",
    "alloc_slab_same",
    "spawn_join",
    "pingpong",
];

fn main() {
    let workers = configured_vcpus().min(64);
    let phases: Arc<Vec<Phase>> = Arc::new(
        PHASES
            .iter()
            .map(|&name| Phase {
                name,
                ops: AtomicU64::new(0),
            })
            .collect(),
    );
    let cycles: Arc<Vec<AtomicU64>> =
        Arc::new((0..PHASES.len()).map(|_| AtomicU64::new(0)).collect());
    let notifies: Arc<Vec<Arc<Notify>>> =
        Arc::new((0..workers).map(|_| Arc::new(Notify::new())).collect());

    let mut handles = Vec::with_capacity(workers);
    for worker in 0..workers {
        let (phases, cycles, notifies) = (phases.clone(), cycles.clone(), notifies.clone());
        let handle = spawn_closure(Box::new(move || {
            claim_vcpu();
            let pinned = spawn_pinned_closure(Box::new(move || {
                run_worker(worker, workers, &phases, &cycles, &notifies)
            }));
            match pinned {
                Ok(handle) => handle.join(),
                Err(_) => fail("spawn"),
            }
        }))
        .unwrap_or_else(|_| fail("spawn"));
        handles.push(handle);
    }
    for handle in handles {
        handle.join();
    }
    report(workers, &phases, &cycles);
}

fn run_worker(
    worker: usize,
    workers: usize,
    phases: &[Phase],
    cycles: &[AtomicU64],
    notifies: &[Arc<Notify>],
) {
    let mut slots = alloc::vec![core::ptr::null_mut(); SLAB_BATCH];
    let partner = worker ^ 1;
    let paired = partner < workers;
    let mut round = 0;
    for (index, phase) in phases.iter().enumerate() {
        let run = |scale: usize, slots: &mut Vec<*mut u8>| -> u64 {
            match index {
                0 => alloc_rounds(
                    SMALL_SIZES[worker % SMALL_SIZES.len()],
                    DEPOT_BATCH,
                    ALLOC_ROUNDS / scale,
                    slots,
                ),
                1 => alloc_rounds(64, DEPOT_BATCH, ALLOC_ROUNDS / scale, slots),
                2 => alloc_rounds(
                    SMALL_SIZES[worker % SMALL_SIZES.len()],
                    SLAB_BATCH,
                    SLAB_ROUNDS / scale,
                    slots,
                ),
                3 => alloc_rounds(64, SLAB_BATCH, SLAB_ROUNDS / scale, slots),
                4 => spawn_rounds(SPAWNS / scale),
                _ if paired => pingpong_rounds(
                    &notifies[worker],
                    &notifies[partner],
                    worker & 1 == 0,
                    PINGPONGS / scale,
                ),
                _ => 0,
            }
        };
        run(WARMUP_DIVISOR, &mut slots);
        round += 1;
        barrier(workers, round);
        let start = read_tsc_serialized();
        PHASE_START.fetch_min(start, Ordering::AcqRel);
        let ops = run(1, &mut slots);
        let end = read_tsc_serialized();
        PHASE_END.fetch_max(end, Ordering::AcqRel);
        phase.ops.fetch_add(ops, Ordering::Relaxed);
        round += 1;
        barrier(workers, round);
        if worker == 0 {
            let span = PHASE_END.load(Ordering::Acquire) - PHASE_START.load(Ordering::Acquire);
            cycles[index].store(span, Ordering::Release);
            PHASE_START.store(u64::MAX, Ordering::Release);
            PHASE_END.store(0, Ordering::Release);
        }
        round += 1;
        barrier(workers, round);
    }
}

fn report(workers: usize, phases: &[Phase], cycles: &[AtomicU64]) {
    let placed = CLAIMED.load(Ordering::Acquire).count_ones();
    for (index, phase) in phases.iter().enumerate() {
        let ops = phase.ops.load(Ordering::Acquire);
        let span = cycles[index].load(Ordering::Acquire);
        let per_worker = if index == 5 {
            (workers / 2).max(1)
        } else {
            workers
        } as u64;
        serial_println!(
            "contention_probe phase={} workers={} placed={} ops={} cycles={} cycles_per_op={}",
            phase.name,
            workers,
            placed,
            ops,
            span,
            if ops == 0 { 0 } else { span * per_worker / ops }
        );
    }
    serial_println!("contention_probe: done");
}
