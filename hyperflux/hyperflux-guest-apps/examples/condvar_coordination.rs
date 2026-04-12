#![no_std]
#![no_main]

use hyperflux_fluxos::sync::{Condvar, Mutex};
use hyperflux_fluxos::{serial_println, spawn};

hyperflux_fluxos::entry!(main);

static READY: Mutex<bool> = Mutex::new(false);
static READY_CVAR: Condvar = Condvar::new();

fn main() {
    let worker = spawn(worker).expect("failed to spawn condvar worker");

    let mut ready = READY.lock();
    *ready = true;
    READY_CVAR.notify_one();
    drop(ready);

    worker.join();
    serial_println!("condvar_coordination: done");
}

fn worker() {
    let mut ready = READY.lock();
    while !*ready {
        ready = READY_CVAR.wait(ready);
    }
    serial_println!("condvar_coordination: worker woke");
}
