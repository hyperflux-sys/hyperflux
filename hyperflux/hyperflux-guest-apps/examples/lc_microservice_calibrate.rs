//! LC microservice Pattern A calibration binary.
//!
//! Runs the same `synthetic_compute` Fibonacci kernel as the
//! `lc_microservice_skeleton` across a logspace iteration sweep and emits cycles-per-run
//! statistics (min / p50 / max) over 100 samples per iteration count.
//!
//! Output format (parsed by the host-side calibration test):
//!   CAL iter=<N> min=<cycles> p50=<cycles> max=<cycles>
//!   ... (one line per sweep point)
//!   CAL DONE

#![no_std]
#![no_main]

extern crate alloc;

use alloc::vec::Vec;

use hyperflux_fluxos::fluxos::experimental::read_tsc_serialized;
use hyperflux_fluxos::serial_println;

hyperflux_fluxos::entry!(main);

const ITERATION_SWEEP: [u32; 7] = [100, 316, 1000, 3162, 10000, 31623, 100000];
const SAMPLES_PER_POINT: usize = 100;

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

fn main() {
    serial_println!("lc_microservice_calibrate: starting");

    for &iter in ITERATION_SWEEP.iter() {
        let mut samples: Vec<u64> = Vec::with_capacity(SAMPLES_PER_POINT);

        for _ in 0..SAMPLES_PER_POINT {
            // Mirror the skeleton's bracketed read_tsc_serialized measurement.
            // Same-vCPU assumption: no yield/I/O between reads, so the
            // counter deltas stay on one CPU in practice.
            let tsc_start = read_tsc_serialized();
            let compute_result = synthetic_compute(iter);
            let tsc_end = read_tsc_serialized();
            let cycles = tsc_end.wrapping_sub(tsc_start);

            // Elision guard: same idiom as the skeleton — fold the compute
            // result into an observable serial side-channel so the
            // optimizer cannot discard the kernel, without polluting
            // the numeric cycle value.
            if compute_result == 0 {
                serial_println!("lc_microservice_calibrate: unexpected zero compute result");
            }

            samples.push(cycles);
        }

        samples.sort_unstable();
        let min_cycles = samples[0];
        // 100 samples -> median = samples[49] (lower of the two middle
        // values), the
        // standard lower-median convention.
        let p50_cycles = samples[SAMPLES_PER_POINT / 2 - 1];
        let max_cycles = samples[SAMPLES_PER_POINT - 1];

        serial_println!(
            "CAL iter={} min={} p50={} max={}",
            iter,
            min_cycles,
            p50_cycles,
            max_cycles
        );
    }

    serial_println!("CAL DONE");
}
