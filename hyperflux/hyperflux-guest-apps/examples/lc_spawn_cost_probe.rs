//! LC microservice spawn-cost probe.
//!
//! Measures the full-path latency of `spawn_closure + closure start + handle.join()`
//! across K=200 iterations at three trivial-work sizes (N=0, 100, 1000 Fibonacci
//! iterations).
//!
//! Output format (parsed by the host-side `lc_spawn_cost_smoke` test):
//!   SPAWN_COST n_trivial=X min=A p50=B p95=C p99=D max=E
//!   ... (one line per sweep point)
//!   SPAWN_COST DONE

#![no_std]
#![no_main]

extern crate alloc;
use alloc::boxed::Box;

use hyperflux_fluxos::fluxos::experimental::read_tsc_serialized;
use hyperflux_fluxos::{serial_println, spawn_closure};

hyperflux_fluxos::entry!(main);

const K: usize = 200;

/// Trivial-work sweep points: number of Fibonacci iterations in the closure body.
const N_TRIVIAL_SWEEP: [u32; 3] = [0, 100, 1000];

/// Verbatim copy from lc_microservice_calibrate.rs — same kernel, same elision guard.
#[inline(never)]
fn synthetic_compute(iterations: u32) -> u64 {
    let mut a: u64 = 1;
    let mut b: u64 = 1;
    for _ in 0..iterations {
        let c = a.wrapping_add(b);
        a = b;
        b = c;
    }
    b
}

fn measure_sweep(n_trivial: u32) {
    // Stack array — no heap alloc in the measurement loop.
    let mut samples = [0u64; K];

    for sample in samples.iter_mut() {
        let start_tsc = read_tsc_serialized();

        let handle = spawn_closure(Box::new(move || {
            if n_trivial > 0 {
                let result = synthetic_compute(n_trivial);
                // Elision guard: fold the compute result into an observable
                // side channel so the optimizer cannot discard the kernel.
                if result == 0 {
                    serial_println!("lc_spawn_cost_probe: unexpected zero compute result");
                }
            }
        }))
        .expect("spawn_closure failed — runtime broken, test should fail fast");

        handle.join();

        let end_tsc = read_tsc_serialized();
        *sample = end_tsc.wrapping_sub(start_tsc);
    }

    // Sort in place for quantile computation.
    samples.sort_unstable();

    // Integer quantile indices for K=200:
    //   p50 = floor(0.50 * (K-1)) = floor(99.5) = 99  (lower median)
    //   p95 = floor(0.95 * (K-1)) = floor(189.05) = 189
    //   p99 = floor(0.99 * (K-1)) = floor(197.01) = 197
    // Using integer arithmetic: floor(p * (K-1) / 100) via multiply-then-divide.
    const P50_IDX: usize = 50 * (K - 1) / 100; // 99
    const P95_IDX: usize = 95 * (K - 1) / 100; // 189
    const P99_IDX: usize = 99 * (K - 1) / 100; // 197

    let min_cycles = samples[0];
    let p50_cycles = samples[P50_IDX];
    let p95_cycles = samples[P95_IDX];
    let p99_cycles = samples[P99_IDX];
    let max_cycles = samples[K - 1];

    serial_println!(
        "SPAWN_COST n_trivial={} min={} p50={} p95={} p99={} max={}",
        n_trivial,
        min_cycles,
        p50_cycles,
        p95_cycles,
        p99_cycles,
        max_cycles
    );
}

fn main() {
    serial_println!("lc_spawn_cost_probe: starting");

    for &n_trivial in N_TRIVIAL_SWEEP.iter() {
        measure_sweep(n_trivial);
    }

    serial_println!("SPAWN_COST DONE");
}
