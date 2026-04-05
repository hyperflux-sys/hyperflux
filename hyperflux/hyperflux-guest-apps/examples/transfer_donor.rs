#![no_std]
#![no_main]

use hyperflux_fluxos::sched::{get_scheduler, get_vcpu_id};
use hyperflux_fluxos::{serial_println, spawn, yield_now};

hyperflux_fluxos::entry!(main, vcpus = 2);

fn main() {
    serial_println!("transfer_donor: armed");

    spawn(run_light_cycle).expect("failed to spawn transfer donor worker");
    get_scheduler(get_vcpu_id()).schedule();
}

fn run_light_cycle() {
    loop {
        yield_now();
    }
}
