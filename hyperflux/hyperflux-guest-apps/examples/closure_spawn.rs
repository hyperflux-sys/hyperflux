#![no_std]
#![no_main]

extern crate alloc;
use alloc::boxed::Box;
use hyperflux_fluxos::{serial_println, spawn_closure};

hyperflux_fluxos::entry!(main);

fn main() {
    let value = 42u32;
    let handle = spawn_closure(Box::new(move || {
        serial_println!("closure_spawn: captured value = {}", value);
    }))
    .expect("failed to spawn closure");
    handle.join();
    serial_println!("closure_spawn: joined, done");
}
