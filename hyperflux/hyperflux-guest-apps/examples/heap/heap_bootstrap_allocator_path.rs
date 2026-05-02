#![no_std]
#![no_main]

extern crate alloc;

use alloc::boxed::Box;
use core::arch::asm;
use core::panic::PanicInfo;
use hyperflux_fluxos::fluxos::experimental::runtime::init_scheduler;
use hyperflux_fluxos::serial_println;

// Validates allocation before scheduler/per-vCPU initialization (bootstrap path).
#[panic_handler]
fn panic(info: &PanicInfo) -> ! {
    serial_println!("heap_bootstrap_allocator_path: panic {}", info);
    loop {
        unsafe { asm!("hlt") }
    }
}

fn get_vcpu_id_from_rsp() -> usize {
    let rsp: u64;
    unsafe { asm!("mov {}, rsp", out(reg) rsp) };

    let stack_top = hyperflux_common::STACK_TOP;
    let vcpu_stack_size = hyperflux_common::VCPU_BOOT_STACK_SIZE;

    if rsp >= stack_top {
        0
    } else {
        ((stack_top - rsp) / vcpu_stack_size) as usize
    }
}

#[unsafe(no_mangle)]
pub extern "C" fn _start() -> ! {
    // Initialize page allocator from boot info (required before any allocation)
    let boot_info = unsafe {
        &*(hyperflux_common::BOOT_INFO_ADDR as *const hyperflux_common::layout::BootInfo)
    };
    let stack_pool_start = if boot_info.stack_pd_boundary == 0 {
        hyperflux_common::stack_pd_boundary(boot_info.memory_size) as usize
    } else {
        boot_info.stack_pd_boundary as usize
    };
    let heap_end = if boot_info.flags & hyperflux_common::BOOT_INFO_FLAG_HAS_NET_LAYOUT != 0
        && boot_info.net_region_base != 0
        && boot_info.net_region_size != 0
        && boot_info.net_region_base + boot_info.net_region_size <= boot_info.memory_size
    {
        boot_info.net_region_base as usize
    } else {
        hyperflux_common::layout::heap_pool_end(boot_info.memory_size)
    };
    hyperflux_fluxos::fluxos::experimental::heap::PAGE_ALLOCATOR
        .init(stack_pool_start, heap_end);
    let stack_start = if boot_info.stack_start == 0 {
        hyperflux_common::STACK_TOP as usize
    } else {
        boot_info.stack_start as usize
    };
    hyperflux_fluxos::fluxos::experimental::runtime::STACK_ALLOCATOR
        .init(stack_start, stack_pool_start);

    let boxed = Box::new(0xDEAD_BEEFu64);
    if *boxed != 0xDEAD_BEEFu64 {
        serial_println!("heap_bootstrap_allocator_path: failed");
    } else {
        serial_println!("heap_bootstrap_allocator_path: pre_scheduler_alloc_ok");
    }
    drop(boxed);

    let vcpu_id = get_vcpu_id_from_rsp();
    init_scheduler(vcpu_id);
    serial_println!("heap_bootstrap_allocator_path: ok");

    unsafe {
        asm!(
            "out dx, al",
            in("dx") hyperflux_common::SHUTDOWN_PORT,
            in("al") 0u8,
            options(nomem, nostack),
        );
    }

    loop {
        unsafe { asm!("hlt") }
    }
}
