#![no_std]
#![no_main]

extern crate alloc;

use alloc::boxed::Box;
use core::time::Duration;

use hyperflux_fluxos::fluxos::experimental::{
    TestProbeEvent, configure_test_probe_port, current_vcpu_id, emit_test_probe_event,
    read_tsc_serialized,
};
use hyperflux_fluxos::{
    hint, serial_println, spawn_batch, spawn_pinned, spawn_pinned_closure, time, yield_now,
};

hyperflux_fluxos::entry!(main);

const TEST_PROBE_PORT: u16 = 0x511;
const MOVABLE_WORKERS: [fn(); 8] = [movable_worker; 8];
const MOVABLE_RUN_CYCLES: u64 = 7_000_000_000;

fn movable_worker() {
    let start_tsc = read_tsc_serialized();
    let mut steps = 0usize;
    loop {
        for _ in 0..4096 {
            hint::spin_loop();
        }
        steps = steps.wrapping_add(4096);
        if steps.is_multiple_of(2_097_152) {
            emit_test_probe_event(TestProbeEvent::MovableProgress);
        }
        if steps.is_multiple_of(32_768) {
            yield_now();
        }
        if read_tsc_serialized().saturating_sub(start_tsc) >= MOVABLE_RUN_CYCLES {
            break;
        }
    }
    emit_test_probe_event(TestProbeEvent::MovableProgress);
}

fn pinned_worker() {
    serial_println!("pinned_task_probe: pinned-start vcpu={}", current_vcpu_id());
    time::sleep(Duration::from_millis(2_000));
    emit_test_probe_event(TestProbeEvent::PinnedAfterSleep);
    serial_println!(
        "pinned_task_probe: pinned-after-sleep vcpu={}",
        current_vcpu_id()
    );
}

fn main() {
    configure_test_probe_port(TEST_PROBE_PORT);

    let pinned = spawn_pinned(pinned_worker).expect("spawn_pinned should succeed");
    let pinned_closure = spawn_pinned_closure(Box::new(|| {
        emit_test_probe_event(TestProbeEvent::PinnedClosure);
        serial_println!(
            "pinned_task_probe: pinned-closure vcpu={}",
            current_vcpu_id()
        );
    }))
    .expect("spawn_pinned_closure should succeed");
    let movable = spawn_batch(&MOVABLE_WORKERS).expect("spawn_batch should succeed");
    serial_println!("pinned_task_probe: backlog ready");
    emit_test_probe_event(TestProbeEvent::Armed);

    for handle in movable {
        handle.join();
    }
    pinned_closure.join();
    pinned.join();

    serial_println!("pinned_task_probe: success");
}
