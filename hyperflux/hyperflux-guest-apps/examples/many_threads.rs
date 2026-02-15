#![no_std]
#![no_main]

extern crate alloc;

use alloc::vec::Vec;
use core::arch::asm;
use core::panic::PanicInfo;
use core::sync::atomic::{AtomicU32, Ordering};

use hyperflux_fluxos::sched::{init_scheduler, spawn};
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

static COUNTER: AtomicU32 = AtomicU32::new(0);

const NUM_THREADS: usize = 40;
const INCREMENTS_PER_THREAD: u32 = 8;
const MAX_IN_FLIGHT_THREADS: usize = 8;

fn worker() {
    for _ in 0..INCREMENTS_PER_THREAD {
        COUNTER.fetch_add(1, Ordering::SeqCst);
        yield_now();
    }
}

#[unsafe(no_mangle)]
pub extern "C" fn _start() -> ! {
    unsafe { clear_bss() };

    let vcpu_id = get_vcpu_id_from_rsp();
    serial_println!("many_threads: starting on vCPU {}", vcpu_id);

    init_scheduler(vcpu_id);

    let mut launched = 0;
    while launched < NUM_THREADS {
        let batch_size = core::cmp::min(MAX_IN_FLIGHT_THREADS, NUM_THREADS - launched);
        let mut handles = Vec::with_capacity(batch_size);

        for offset in 0..batch_size {
            let thread_id = launched + offset;
            handles.push(spawn(worker).expect("failed to spawn thread"));
            serial_println!("many_threads: spawned thread {}", thread_id);
        }

        for (offset, handle) in handles.into_iter().enumerate() {
            let thread_id = launched + offset;
            handle.join();
            serial_println!("many_threads: thread {} joined", thread_id);
        }

        launched += batch_size;
    }

    let final_value = COUNTER.load(Ordering::SeqCst);
    serial_println!("many_threads final counter: {}", final_value);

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
