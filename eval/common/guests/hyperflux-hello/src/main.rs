#![no_std]
#![no_main]

use hyperflux_fluxos::{serial_println, yield_now};

hyperflux_fluxos::entry!(main);

fn main() {
    serial_println!("MEM_OVERHEAD_HELLO hyperflux");
    loop {
        yield_now();
    }
}
