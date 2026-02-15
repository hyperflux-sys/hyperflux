#![no_std]
#![no_main]

use core::arch::asm;
use core::panic::PanicInfo;

use hyperflux_fluxos::sched::{init_scheduler, spawn};
use hyperflux_fluxos::serial_println;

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

fn get_vcpu_id_from_rsp() -> usize {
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

#[unsafe(no_mangle)]
pub extern "C" fn _start() -> ! {
    unsafe { clear_bss() };

    let vcpu_id = get_vcpu_id_from_rsp();
    serial_println!("stack_guard: starting on vCPU {}", vcpu_id);

    init_scheduler(vcpu_id);

    let handle = spawn(overflow_worker).expect("failed to spawn overflow worker");
    handle.join();
    serial_println!("stack_guard: join unexpectedly returned");

    loop {
        unsafe { asm!("hlt") }
    }
}

#[panic_handler]
fn panic(info: &PanicInfo) -> ! {
    serial_println!("PANIC: {}", info);
    loop {
        unsafe { asm!("hlt") }
    }
}
