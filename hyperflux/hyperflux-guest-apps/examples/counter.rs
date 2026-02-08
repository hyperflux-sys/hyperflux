#![no_std]
#![no_main]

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

const NUM_THREADS: usize = 4;
const INCREMENTS_PER_THREAD: u32 = 10;

fn counter_thread() {
    for _ in 0..INCREMENTS_PER_THREAD {
        COUNTER.fetch_add(1, Ordering::SeqCst);
        yield_now();
    }
}

#[unsafe(no_mangle)]
pub extern "C" fn _start() -> ! {
    unsafe { clear_bss() };

    let vcpu_id = get_vcpu_id_from_rsp();

    serial_println!("counter: starting on vCPU {}", vcpu_id);

    init_scheduler(vcpu_id);

    let mut handles = [None, None, None, None];
    for i in 0..NUM_THREADS {
        let handle = spawn(counter_thread).expect("failed to spawn thread");
        serial_println!("counter: spawned thread {}", i);
        handles[i] = Some(handle);
    }

    for (i, handle) in handles.into_iter().enumerate() {
        if let Some(h) = handle {
            h.join();
            serial_println!("counter: thread {} joined", i);
        }
    }

    let final_value = COUNTER.load(Ordering::SeqCst);
    serial_println!("Final counter value: {}", final_value);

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
