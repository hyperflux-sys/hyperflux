#![no_std]
#![no_main]

use hyperflux_fluxos::{serial_println, yield_now};

hyperflux_fluxos::entry!(main, vcpus = 2);

fn main() {
    serial_println!("transfer_donor: armed");
    run_light_cycle();
}

fn run_light_cycle() {
    loop {
        yield_now();
    }
}
