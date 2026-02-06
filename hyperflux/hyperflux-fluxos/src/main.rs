#![no_std]
#![no_main]

use core::arch::asm;

#[macro_use]
mod serial;
mod context;
mod panic;
mod sched;
mod sync;
mod thread;

use sched::{get_scheduler, init_scheduler};
use serial::serial_write_byte;

unsafe extern "C" {
    static __bss_start: u8;
    static __bss_end: u8;
}

unsafe fn clear_bss() {
    unsafe {
        let start = core::ptr::addr_of!(__bss_start) as *mut u8;
        let end = core::ptr::addr_of!(__bss_end) as *const u8;
        let mut ptr = start;
        while (ptr as *const u8) < end {
            core::ptr::write_volatile(ptr, 0);
            ptr = ptr.add(1);
        }
    }
}

fn get_vcpu_id() -> usize {
    let rsp: u64;
    unsafe { asm!("mov {}, rsp", out(reg) rsp) };

    let stack_top = hyperflux_common::STACK_TOP;
    let vcpu_stack_size = hyperflux_common::VCPU_STACK_SIZE;

    if rsp >= stack_top {
        0
    } else {
        ((stack_top - rsp) / vcpu_stack_size) as usize
    }
}

fn print_str(s: &str) {
    for b in s.bytes() {
        core::hint::black_box(serial_write_byte)(b);
    }
}

fn fluxos_main(vcpu_id: usize) -> ! {
    print_str("FluxOS vCPU ");
    core::hint::black_box(serial_write_byte)(b'0' + vcpu_id as u8);
    print_str(" started\n");

    init_scheduler(vcpu_id);
    let sched = get_scheduler(vcpu_id);

    print_str("FluxOS entering scheduler\n");

    loop {
        sched.schedule();
    }
}

#[unsafe(no_mangle)]
pub extern "C" fn _start() -> ! {
    unsafe { clear_bss() };

    let vcpu_id = get_vcpu_id();
    fluxos_main(vcpu_id)
}
