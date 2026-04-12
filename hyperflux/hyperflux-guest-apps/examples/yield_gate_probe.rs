#![no_std]
#![no_main]

use hyperflux_fluxos::fluxos::experimental::{
    TestProbeEvent, configure_test_probe_port, emit_test_probe_event,
};
use hyperflux_fluxos::{serial_println, spawn, yield_now};

hyperflux_fluxos::entry!(main);

const TEST_PROBE_PORT: u16 = 0x511;
const NUM_WORKERS: usize = 40;
const WORKER_SPIN_ITERS: usize = 40_000;

static COMPLETED: core::sync::atomic::AtomicUsize = core::sync::atomic::AtomicUsize::new(0);

fn main() {
    configure_test_probe_port(TEST_PROBE_PORT);
    emit_test_probe_event(TestProbeEvent::Armed);
    serial_println!("yield_gate_probe: armed");

    for _ in 0..200_000 {
        core::hint::spin_loop();
    }

    let mut handles = [const { None }; NUM_WORKERS];
    for slot in &mut handles {
        *slot = Some(spawn(worker).expect("failed to spawn worker"));
    }

    while COMPLETED.load(core::sync::atomic::Ordering::Acquire) < NUM_WORKERS {
        yield_now();
    }

    for handle in handles {
        handle.expect("missing handle").join();
    }

    emit_test_probe_event(TestProbeEvent::Completed);
    serial_println!("yield_gate_probe: done");
}

fn worker() {
    for _ in 0..WORKER_SPIN_ITERS {
        core::hint::spin_loop();
    }
    COMPLETED.fetch_add(1, core::sync::atomic::Ordering::AcqRel);
    yield_now();
}
