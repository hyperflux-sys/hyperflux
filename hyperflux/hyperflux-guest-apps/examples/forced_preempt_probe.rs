#![no_std]
#![no_main]

use core::sync::atomic::{AtomicUsize, Ordering};

use hyperflux_fluxos::{serial_println, spawn, yield_now};

hyperflux_fluxos::entry!(main);

const CHECKPOINT_SPIN_ITERS: usize = 50_000_000;

static CHECKPOINTS: AtomicUsize = AtomicUsize::new(0);

fn main() {
    serial_println!("forced_preempt_probe: armed");
    spawn(worker).expect("failed to spawn forced-preempt worker");
    yield_now();

    loop {
        unsafe {
            core::arch::asm!("hlt");
        }
    }
}

fn worker() {
    serial_println!("forced_preempt_probe: busy loop active");
    loop {
        for _ in 0..CHECKPOINT_SPIN_ITERS {
            core::hint::spin_loop();
        }

        let checkpoint = CHECKPOINTS.fetch_add(1, Ordering::AcqRel) + 1;
        if checkpoint <= 3 {
            serial_println!("forced_preempt_probe: checkpoint {}", checkpoint);
        }
    }
}
