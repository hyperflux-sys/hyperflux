#![no_std]
#![no_main]

use hyperflux_fluxos::serial_println;

hyperflux_fluxos::entry!(main);

fn main() {
    serial_println!("FluxOS booted successfully");
}
