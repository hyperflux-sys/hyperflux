#![no_std]
#![no_main]

use hyperflux_fluxos::fluxos::experimental::current_vcpu_id;
use hyperflux_fluxos::{serial_println, spawn};

hyperflux_fluxos::entry!(main);

fn main() {
    serial_println!(
        "print_exit: main thread starting on vCPU {}",
        current_vcpu_id()
    );
    let handle = spawn(thread_work).expect("failed to spawn thread");
    serial_println!("print_exit: spawned thread, joining...");
    handle.join();
    serial_println!("print_exit: thread joined, exiting");
}

fn thread_work() {
    serial_println!("Hello from spawned thread!");
}
