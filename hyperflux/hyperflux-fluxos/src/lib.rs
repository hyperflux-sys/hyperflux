#![no_std]

extern crate alloc;

pub mod allocator;
#[macro_use]
pub mod serial;
pub mod context;
pub mod heap;
pub mod interrupts;
pub mod metrics;
pub mod net;
pub mod page_alloc;
pub mod percpu;
pub mod sched;
pub mod slab;
pub mod sync;
pub mod thread;

pub use sched::{init_scheduler, spawn, spawn_closure, yield_now};
pub use thread::JoinHandle;

/// Declarative macro for ergonomic guest application entry points.
///
/// # Single-vCPU mode
/// ```rust,ignore
/// hyperflux_fluxos::entry!(main);
/// ```
///
/// # Multi-vCPU mode
/// ```rust,ignore
/// hyperflux_fluxos::entry!(main, vcpus = 4);
/// ```
#[macro_export]
macro_rules! entry {
    // Single-vCPU form
    ($main_fn:ident) => {
        use core::arch::asm;
        use core::panic::PanicInfo;

        unsafe extern "C" {
            static __bss_start: u8;
            static __bss_end: u8;
        }

        unsafe fn __fluxos_clear_bss() {
            unsafe {
                let start = core::ptr::addr_of!(__bss_start) as *mut u8;
                let end = core::ptr::addr_of!(__bss_end) as *const u8;
                let len = end as usize - start as usize;
                core::ptr::write_bytes(start, 0, len);
            }
        }

        #[inline(always)]
        fn __fluxos_read_tsc() -> u64 {
            let lo: u32;
            let hi: u32;
            unsafe { core::arch::asm!("rdtsc", out("eax") lo, out("edx") hi, options(nomem, nostack, preserves_flags)); }
            ((hi as u64) << 32) | (lo as u64)
        }

        fn __fluxos_get_vcpu_id_from_rsp() -> usize {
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

        #[unsafe(no_mangle)]
        pub extern "C" fn _start() -> ! {
            // Capture TSC at very first instruction — measures KVM_RUN entry overhead
            let entry_tsc = __fluxos_read_tsc();

            unsafe { __fluxos_clear_bss() };

            // Write entry TSC and post-BSS TSC (BootInfo at 0x7000 is outside BSS, safe to write after clear)
            unsafe { core::ptr::write_volatile((hyperflux_common::BOOT_INFO_ADDR + 32) as *mut u64, entry_tsc); }
            unsafe { core::ptr::write_volatile((hyperflux_common::BOOT_INFO_ADDR + 40) as *mut u64, __fluxos_read_tsc()); }

            // Read boot info written by VMM to discover actual memory size
            let boot_info = unsafe {
                &*(hyperflux_common::BOOT_INFO_ADDR as *const hyperflux_common::layout::BootInfo)
            };
            let memory_size = boot_info.memory_size;

            // Initialize page allocator with actual memory size (must precede any alloc)
            $crate::page_alloc::PAGE_ALLOCATOR.init(memory_size);
            unsafe { core::ptr::write_volatile((hyperflux_common::BOOT_INFO_ADDR + 48) as *mut u64, __fluxos_read_tsc()); }

            let vcpu_id = __fluxos_get_vcpu_id_from_rsp();

            $crate::sched::init_scheduler(vcpu_id);
            $crate::net::init_net(memory_size);
            unsafe { core::ptr::write_volatile((hyperflux_common::BOOT_INFO_ADDR + 56) as *mut u64, __fluxos_read_tsc()); }

            $main_fn();

            loop {
                unsafe { asm!("hlt") }
            }
        }

        #[panic_handler]
        fn panic(info: &PanicInfo) -> ! {
            $crate::serial_println!("PANIC: {}", info);
            loop {
                unsafe { asm!("hlt") }
            }
        }
    };

    // Multi-vCPU form
    ($main_fn:ident, vcpus = $num_vcpus:expr) => {
        use core::arch::asm;
        use core::panic::PanicInfo;
        use core::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

        unsafe extern "C" {
            static __bss_start: u8;
            static __bss_end: u8;
        }

        unsafe fn __fluxos_clear_bss() {
            unsafe {
                let start = core::ptr::addr_of!(__bss_start) as *mut u8;
                let end = core::ptr::addr_of!(__bss_end) as *const u8;
                let len = end as usize - start as usize;
                core::ptr::write_bytes(start, 0, len);
            }
        }

        #[inline(always)]
        fn __fluxos_read_tsc() -> u64 {
            let lo: u32;
            let hi: u32;
            unsafe { core::arch::asm!("rdtsc", out("eax") lo, out("edx") hi, options(nomem, nostack, preserves_flags)); }
            ((hi as u64) << 32) | (lo as u64)
        }

        fn __fluxos_get_vcpu_id_from_rsp() -> usize {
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

        static __FLUXOS_BSS_READY: AtomicBool = AtomicBool::new(false);
        static __FLUXOS_INIT_COUNT: AtomicUsize = AtomicUsize::new(0);
        static __FLUXOS_MEMORY_SIZE: core::sync::atomic::AtomicU64 =
            core::sync::atomic::AtomicU64::new(0);

        #[unsafe(no_mangle)]
        pub extern "C" fn _start() -> ! {
            // Capture TSC at very first instruction — measures KVM_RUN entry overhead
            let entry_tsc = __fluxos_read_tsc();

            let vcpu_id = __fluxos_get_vcpu_id_from_rsp();

            if vcpu_id == 0 {
                unsafe { __fluxos_clear_bss() };

                // Write entry TSC and post-BSS TSC
                unsafe { core::ptr::write_volatile((hyperflux_common::BOOT_INFO_ADDR + 32) as *mut u64, entry_tsc); }
                unsafe { core::ptr::write_volatile((hyperflux_common::BOOT_INFO_ADDR + 40) as *mut u64, __fluxos_read_tsc()); }

                // Read boot info written by VMM to discover actual memory size
                let boot_info = unsafe {
                    &*(hyperflux_common::BOOT_INFO_ADDR
                        as *const hyperflux_common::layout::BootInfo)
                };
                let memory_size = boot_info.memory_size;

                // Initialize page allocator with actual memory size (must precede any alloc)
                $crate::page_alloc::PAGE_ALLOCATOR.init(memory_size);
                unsafe { core::ptr::write_volatile((hyperflux_common::BOOT_INFO_ADDR + 48) as *mut u64, __fluxos_read_tsc()); }

                // Store memory_size for init_net after barrier
                __FLUXOS_MEMORY_SIZE.store(memory_size, Ordering::Release);

                __FLUXOS_BSS_READY.store(true, Ordering::Release);
            } else {
                while !__FLUXOS_BSS_READY.load(Ordering::Acquire) {
                    core::hint::spin_loop();
                }
            }

            $crate::sched::init_scheduler(vcpu_id);
            __FLUXOS_INIT_COUNT.fetch_add(1, Ordering::SeqCst);

            while __FLUXOS_INIT_COUNT.load(Ordering::SeqCst) < $num_vcpus {
                core::hint::spin_loop();
            }

            if vcpu_id == 0 {
                let memory_size = __FLUXOS_MEMORY_SIZE.load(Ordering::Acquire);
                $crate::net::init_net(memory_size);
                unsafe { core::ptr::write_volatile((hyperflux_common::BOOT_INFO_ADDR + 56) as *mut u64, __fluxos_read_tsc()); }
                $main_fn();

                loop {
                    unsafe { asm!("hlt") }
                }
            } else {
                let sched = $crate::sched::get_scheduler(vcpu_id);
                sched.scheduler_loop()
            }
        }

        #[panic_handler]
        fn panic(info: &PanicInfo) -> ! {
            $crate::serial_println!("PANIC: {}", info);
            loop {
                unsafe { asm!("hlt") }
            }
        }
    };
}
