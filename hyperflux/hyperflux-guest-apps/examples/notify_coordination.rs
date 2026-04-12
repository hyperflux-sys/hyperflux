#![no_std]
#![no_main]

use hyperflux_fluxos::sync::Notify;
use hyperflux_fluxos::{serial_println, spawn};

hyperflux_fluxos::entry!(main);

static START: Notify = Notify::new();

fn main() {
    let worker = spawn(worker).expect("failed to spawn notify worker");
    serial_println!("notify_coordination: parked");
    START.notify_one();
    worker.join();
    serial_println!("notify_coordination: done");
}

fn worker() {
    START.wait();
    serial_println!("notify_coordination: worker woke");
}
