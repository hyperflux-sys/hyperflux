#![no_std]
#![no_main]

extern crate alloc;

use alloc::boxed::Box;
use core::time::Duration;

use hyperflux_fluxos::fluxos::experimental::current_vcpu_id;
use hyperflux_fluxos::{
    hint, serial_println, spawn_batch, spawn_pinned, spawn_pinned_closure, time, yield_now,
};

hyperflux_fluxos::entry!(main);

const MOVABLE_WORKERS: [fn(); 80] = [movable_worker; 80];

fn movable_worker() {
    for step in 0..32_768 {
        hint::spin_loop();
        if step % 128 == 0 {
            yield_now();
        }
    }
    serial_println!("pinned_task_probe: movable vcpu={}", current_vcpu_id());
}

fn pinned_worker() {
    serial_println!("pinned_task_probe: pinned-start vcpu={}", current_vcpu_id());
    time::sleep(Duration::from_millis(50));
    serial_println!(
        "pinned_task_probe: pinned-after-sleep vcpu={}",
        current_vcpu_id()
    );
}

fn main() {
    let pinned = spawn_pinned(pinned_worker).expect("spawn_pinned should succeed");
    let pinned_closure = spawn_pinned_closure(Box::new(|| {
        serial_println!(
            "pinned_task_probe: pinned-closure vcpu={}",
            current_vcpu_id()
        );
    }))
    .expect("spawn_pinned_closure should succeed");
    let movable = spawn_batch(&MOVABLE_WORKERS).expect("spawn_batch should succeed");
    serial_println!("pinned_task_probe: backlog ready");

    for handle in movable {
        handle.join();
    }
    pinned_closure.join();
    pinned.join();

    serial_println!("pinned_task_probe: success");
}
