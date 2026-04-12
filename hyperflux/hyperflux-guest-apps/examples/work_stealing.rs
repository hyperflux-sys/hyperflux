#![no_std]
#![no_main]

extern crate alloc;
use alloc::boxed::Box;
use alloc::vec::Vec;
use hyperflux_fluxos::fluxos::experimental::current_vcpu_id;
use hyperflux_fluxos::{serial_println, spawn_closure};

hyperflux_fluxos::entry!(main);

fn main() {
    serial_println!("work_stealing: starting");

    let mut handles = Vec::with_capacity(2);
    for i in 0..2u32 {
        let handle = spawn_closure(Box::new(move || {
            serial_println!("work_stealing worker {} on vCPU {}", i, current_vcpu_id());
        }))
        .expect("spawn failed");
        handles.push(handle);
    }

    for handle in handles {
        handle.join();
    }

    serial_println!("work_stealing complete");
}
