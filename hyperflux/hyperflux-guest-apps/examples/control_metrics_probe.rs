#![no_std]
#![no_main]

use core::ptr;

use hyperflux_common::{VcpuControlBlock, control_block_addr};
use hyperflux_fluxos::{serial_println, spawn, yield_now};

hyperflux_fluxos::entry!(main);

const NUM_THREADS: usize = 16;
const WORKER_ITERS: usize = 512;
const SPIN_ITERS: usize = 10_000;
const MAX_POLLS: usize = 4_096;

fn main() {
    serial_println!("control_metrics_probe: starting");

    for worker_id in 0..NUM_THREADS {
        spawn(worker).expect("failed to spawn worker");
        serial_println!("control_metrics_probe: spawned worker {}", worker_id);
    }

    spawn(observer).expect("failed to spawn observer");

    loop {
        yield_now();
    }
}

fn observer() {
    for _ in 0..MAX_POLLS {
        yield_now();

        let metrics = control_block_metrics();
        if metrics.queue_delay_ns > 0 && metrics.runqueue_depth > 0 {
            serial_println!(
                "control_metrics_probe: queue_delay_ns={} runqueue_depth={}",
                metrics.queue_delay_ns,
                metrics.runqueue_depth
            );
            unsafe { core::arch::asm!("ud2", options(noreturn)) }
        }
    }

    let metrics = control_block_metrics();
    serial_println!(
        "control_metrics_probe: queue_delay_ns={} runqueue_depth={}",
        metrics.queue_delay_ns,
        metrics.runqueue_depth
    );
    unsafe { core::arch::asm!("ud2", options(noreturn)) }
}

fn worker() {
    for _ in 0..WORKER_ITERS {
        for _ in 0..SPIN_ITERS {
            core::hint::spin_loop();
        }
        yield_now();
    }
}

fn control_block_metrics() -> hyperflux_common::VcpuControlMetrics {
    let block = control_block_addr(0) as *const VcpuControlBlock;

    unsafe {
        hyperflux_common::VcpuControlMetrics {
            runqueue_depth: ptr::read_volatile(ptr::addr_of!((*block).runqueue_depth)),
            pinned_depth: ptr::read_volatile(ptr::addr_of!((*block).pinned_depth)),
            queue_delay_ns: ptr::read_volatile(ptr::addr_of!((*block).queue_delay_ns)),
            yield_count: ptr::read_volatile(ptr::addr_of!((*block).yield_count)),
        }
    }
}
