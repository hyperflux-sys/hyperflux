#![no_std]
#![no_main]

use hyperflux_fluxos::{serial_println, spawn};
use hyperflux_fluxos::sched::get_vcpu_id;

hyperflux_fluxos::entry!(main, vcpus = 4);

fn main() {
    serial_println!("percpu_test boot on vCPU {}", get_vcpu_id());

    let mut handles = [None, None, None];
    for i in 0..3 {
        let handle = spawn(worker).expect("failed to spawn worker");
        handles[i] = Some(handle);
    }

    for handle in handles {
        if let Some(h) = handle {
            h.join();
        }
    }

    serial_println!("percpu_test complete");
}

fn worker() {
    serial_println!("percpu_test worker on vCPU {}", get_vcpu_id());
}
