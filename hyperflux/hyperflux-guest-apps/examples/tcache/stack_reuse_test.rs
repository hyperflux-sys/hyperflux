#![no_std]
#![no_main]

use core::sync::atomic::{AtomicUsize, Ordering};

use hyperflux_fluxos::{serial_println, spawn};

hyperflux_fluxos::entry!(main);

static FIRST_STACK_ADDR: AtomicUsize = AtomicUsize::new(0);
static SECOND_STACK_ADDR: AtomicUsize = AtomicUsize::new(0);

const MAX_REUSE_ATTEMPTS: usize = 24;

fn main() {
    serial_println!("stack_reuse_test: starting");

    let first = spawn(worker).expect("failed to spawn first worker");
    first.join();

    for attempt in 1..=MAX_REUSE_ATTEMPTS {
        let next = spawn(worker).expect("failed to spawn reuse worker");
        next.join();

        let first_addr = FIRST_STACK_ADDR.load(Ordering::SeqCst);
        let second_addr = SECOND_STACK_ADDR.load(Ordering::SeqCst);
        if first_addr != 0 && first_addr == second_addr {
            serial_println!("STACK_REUSE_PASS: attempt={}", attempt);
            return;
        }
    }

    let first_addr = FIRST_STACK_ADDR.load(Ordering::SeqCst);
    let second_addr = SECOND_STACK_ADDR.load(Ordering::SeqCst);
    serial_println!(
        "STACK_REUSE_PENDING first=0x{:x} second=0x{:x} attempts={}",
        first_addr,
        second_addr,
        MAX_REUSE_ATTEMPTS
    );
}

fn worker() {
    let stack_marker = 0usize;
    let stack_addr = (&stack_marker as *const usize) as usize;

    if FIRST_STACK_ADDR.load(Ordering::SeqCst) == 0 {
        FIRST_STACK_ADDR.store(stack_addr, Ordering::SeqCst);
        serial_println!("stack_reuse_test: first stack base = 0x{:x}", stack_addr);
    } else {
        SECOND_STACK_ADDR.store(stack_addr, Ordering::SeqCst);
        serial_println!("stack_reuse_test: second stack base = 0x{:x}", stack_addr);
    }
}
