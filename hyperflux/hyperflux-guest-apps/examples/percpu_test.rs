#![no_std]
#![no_main]

use hyperflux_fluxos::fluxos::experimental::current_vcpu_id;
use hyperflux_fluxos::{serial_println, spawn};

hyperflux_fluxos::entry!(main);

fn main() {
    serial_println!("percpu_test boot on vCPU {}", current_vcpu_id());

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
    serial_println!("percpu_test worker on vCPU {}", current_vcpu_id());
}
