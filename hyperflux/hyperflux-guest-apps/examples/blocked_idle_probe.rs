#![no_std]
#![no_main]

use hyperflux_fluxos::{park, serial_println, spawn};

hyperflux_fluxos::entry!(main);

fn main() {
    let _worker = spawn(worker).expect("blocked_idle_probe spawn");
    serial_println!("blocked_idle_probe: ready");
    park();
}

fn worker() {
    park();
}
