#![no_std]
#![no_main]

use hyperflux_fluxos::fluxos::experimental::current_vcpu_id;
use hyperflux_fluxos::{serial_println, spawn};

hyperflux_fluxos::entry!(main);

#[inline(never)]
fn recurse_until_overflow(depth: usize) {
    let frame = [0u8; 4096];
    unsafe {
        core::ptr::read_volatile(frame.as_ptr());
    }
    let keep = frame[0];
    let next: fn(usize) = recurse_until_overflow;
    next(depth + 1);
    core::hint::black_box(keep);
}

fn overflow_worker() {
    recurse_until_overflow(0);
}

fn main() {
    serial_println!("stack_guard: starting on vCPU {}", current_vcpu_id());

    let handle = spawn(overflow_worker).expect("failed to spawn overflow worker");
    handle.join();
    serial_println!("stack_guard: join unexpectedly returned");
}
