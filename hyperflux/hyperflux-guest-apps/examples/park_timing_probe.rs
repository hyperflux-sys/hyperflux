#![no_std]
#![no_main]

use hyperflux_fluxos::{serial_println, yield_now};

hyperflux_fluxos::entry!(main);

fn main() {
    serial_println!("park_timing_probe: ready");

    loop {
        yield_now();
    }
}
