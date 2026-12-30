//! Computes without ever giving up a vCPU, while the host takes cores away.
//!
//! Each thread keeps values in SSE registers and in thread-local variables, and
//! checks them. More threads than vCPUs share the CPU, so a thread that loses its
//! vCPU comes back after others ran there. A thread prints a line each time that it
//! has done a part of its work.

use hyperflux_fluxos as _;

use std::cell::Cell;
use std::hint::black_box;
use std::thread;

thread_local!(static CURRENT: Cell<u64> = const { Cell::new(u64::MAX) });

fn main() {
    let threads: Vec<_> = (0..4)
        .map(|number| thread::spawn(move || work(number)))
        .collect();
    for thread in threads {
        thread.join().unwrap();
    }
}

fn work(number: u64) {
    CURRENT.set(number);
    let expected = part(number);
    for round in 0_u64.. {
        assert_eq!(part(number).to_bits(), expected.to_bits(), "lost registers");
        assert_eq!(CURRENT.get(), number, "lost thread-local variables");
        if round.is_multiple_of(50) {
            println!("thread {number} finished part {}", round / 50);
        }
    }
}

/// The result depends on `number` in every step.
fn part(number: u64) -> f64 {
    let step = black_box(1.0 + number as f64 / 8.0);
    let mut sums = [step, step * 2.0, step * 3.0, step * 4.0];
    for _ in 0..100_000 {
        for (index, sum) in sums.iter_mut().enumerate() {
            *sum = (*sum + step) * 0.999 + index as f64;
        }
    }
    sums.iter().sum()
}
