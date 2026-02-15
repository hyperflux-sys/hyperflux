#![no_std]
#![no_main]

extern crate alloc;

use alloc::vec::Vec;
use core::arch::asm;
use core::panic::PanicInfo;
use core::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

use hyperflux_fluxos::sched::{get_scheduler, get_vcpu_id, init_scheduler, spawn};
use hyperflux_fluxos::{serial_println, yield_now};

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

const NUM_THREADS: usize = 2;
const TEST_VCPUS: usize = 4;
static BSS_READY: AtomicBool = AtomicBool::new(false);
static INIT_COUNT: AtomicUsize = AtomicUsize::new(0);
static PRINT_TURN: AtomicUsize = AtomicUsize::new(1);

fn worker() {
    yield_now();
    let vcpu = get_vcpu_id();
    serial_println!("work_stealing worker on vCPU {}", vcpu);
}

#[unsafe(no_mangle)]
pub extern "C" fn _start() -> ! {
    let vcpu_id = get_vcpu_id_from_rsp();

    if vcpu_id == 0 {
        unsafe { clear_bss() };
        BSS_READY.store(true, Ordering::Release);
    } else {
        while !BSS_READY.load(Ordering::Acquire) {
            core::hint::spin_loop();
        }
    }

    init_scheduler(vcpu_id);
    INIT_COUNT.fetch_add(1, Ordering::SeqCst);

    while INIT_COUNT.load(Ordering::SeqCst) < TEST_VCPUS {
        unsafe { asm!("hlt") };
    }

    if vcpu_id != 0 {
        while PRINT_TURN.load(Ordering::SeqCst) != vcpu_id {
            unsafe { asm!("hlt") };
        }
        serial_println!("work_stealing worker on vCPU {}", vcpu_id);
        PRINT_TURN.fetch_add(1, Ordering::SeqCst);
    }

    if vcpu_id == 0 {
        while PRINT_TURN.load(Ordering::SeqCst) < TEST_VCPUS {
            unsafe { asm!("hlt") };
        }
        serial_println!("work_stealing start on vCPU 0");

        let mut handles = Vec::with_capacity(NUM_THREADS);
        for i in 0..NUM_THREADS {
            match spawn(worker) {
                Ok(handle) => handles.push(handle),
                Err(_) => {
                    serial_println!("work_stealing spawn failed at {}", i);
                    break;
                }
            }
        }

        for handle in handles {
            handle.join();
        }

        serial_println!("work_stealing complete");

        loop {
            unsafe { asm!("hlt") }
        }
    }

    let sched = get_scheduler(vcpu_id);
    loop {
        sched.schedule();
    }
}

#[panic_handler]
fn panic(info: &PanicInfo) -> ! {
    serial_println!("PANIC: {}", info);
    loop {
        unsafe { asm!("hlt") }
    }
}
