#![no_std]
#![no_main]

use core::sync::atomic::{AtomicBool, Ordering};
use core::time::Duration;

use hyperflux_fluxos::fluxos::runtime;
use hyperflux_fluxos::{hint, serial_println, spawn, time, yield_now};

hyperflux_fluxos::entry!(main);

static RUN: AtomicBool = AtomicBool::new(true);

fn worker() {
    while RUN.load(Ordering::Acquire) {
        for _ in 0..256 {
            hint::spin_loop();
        }
        yield_now();
    }
}

fn main() {
    let workers = [
        spawn(worker).expect("worker #0 should spawn"),
        spawn(worker).expect("worker #1 should spawn"),
        spawn(worker).expect("worker #2 should spawn"),
        spawn(worker).expect("worker #3 should spawn"),
    ];

    time::sleep(Duration::from_millis(2));
    let initial = runtime::capacity();
    serial_println!(
        "api_runtime_capacity: initial configured={} active={} quiesced={} gen={}",
        initial.configured_vcpus,
        initial.active_vcpus,
        initial.quiesced_vcpus,
        initial.generation
    );

    let unchanged =
        runtime::wait_for_capacity_change(initial.generation, Some(Duration::from_millis(5)));
    assert_eq!(
        unchanged.generation, initial.generation,
        "runtime-capacity timeout should return the unchanged snapshot when no host update arrives"
    );
    serial_println!(
        "api_runtime_capacity: timeout-ok configured={} active={} quiesced={} gen={}",
        unchanged.configured_vcpus,
        unchanged.active_vcpus,
        unchanged.quiesced_vcpus,
        unchanged.generation
    );

    RUN.store(false, Ordering::Release);
    for worker in workers {
        worker.join();
    }

    serial_println!("api_runtime_capacity: success");
}
