#![no_std]
#![no_main]

use hyperflux_fluxos::sched::{get_scheduler, get_vcpu_id};
use hyperflux_fluxos::{serial_println, spawn, yield_now};

hyperflux_fluxos::entry!(main);

fn main() {
    serial_println!("park_timing_probe: ready");

    spawn(worker).expect("failed to spawn park timing worker");
    get_scheduler(get_vcpu_id()).schedule();
}

fn worker() {
    loop {
        yield_now();
    }
}
