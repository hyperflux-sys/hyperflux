#![no_std]

extern crate alloc;

use core::sync::atomic::{AtomicBool, AtomicU8, AtomicU64, AtomicUsize, Ordering};

pub mod attached_dir;
mod avx;
mod stack_pool;
#[macro_use]
pub mod serial;
mod context;
mod ending;
mod file;
pub mod fluxos;
#[cfg(feature = "std")]
mod fs;
#[cfg(feature = "std")]
mod futex;
mod global_heap;
pub mod hint;
mod host_events;
mod interrupts;
pub mod log;
mod mem;
pub mod metrics;
pub mod net;
mod packet_timer_deadline;
mod page_pool;
mod percpu;
mod runtime_progress;
mod sched;
mod slab;
mod stack_guard;
#[cfg(feature = "std")]
mod std_support;
pub mod sync;
mod tcache;
pub mod thread;
mod thread_alloc;
pub mod time;
#[cfg(feature = "std")]
mod tls;
mod vcpu_memory;
mod wait_list;

pub use attached_dir::{
    AttachedDir, AttachedDirError, AttachedDirExt, AttachedFile, open_attached_dir,
};
pub use sched::init_scheduler;
pub use thread::{
    JoinHandle, JoinTimeoutError, JoinWaitError, TryJoinError, available_parallelism, current,
    park, park_cancelable, park_timeout, park_timeout_cancelable, spawn, spawn_batch,
    spawn_closure, spawn_detached, spawn_head, spawn_pinned, spawn_pinned_closure, yield_now,
    yield_to_ready,
};

const BOOT_STATE_UNINITIALIZED: u8 = 0;
const BOOT_STATE_INITIALIZING: u8 = 1;
const BOOT_STATE_READY: u8 = 2;
const BOOT_STATE_FAILED: u8 = 3;

static FLUXOS_BOOT_STATE: AtomicU8 = AtomicU8::new(BOOT_STATE_UNINITIALIZED);
static FLUXOS_MAIN_SPAWNED: AtomicBool = AtomicBool::new(false);
static FLUXOS_MEMORY_SIZE: AtomicU64 = AtomicU64::new(0);
static FLUXOS_MAIN_FN: AtomicUsize = AtomicUsize::new(0);

#[doc(hidden)]
pub fn __fluxos_halt_forever() -> ! {
    loop {
        unsafe {
            core::arch::asm!("hlt");
        }
    }
}

fn signal_shutdown(code: u8, status: u8) {
    unsafe {
        core::arch::asm!(
            "out dx, ax",
            in("dx") hyperflux_common::SHUTDOWN_PORT,
            in("ax") u16::from_le_bytes([code, status]),
            options(nomem, nostack),
        );
    }
}

#[doc(hidden)]
pub fn __fluxos_panic(info: &core::panic::PanicInfo) -> ! {
    crash(format_args!("{info}"))
}

/// Prints the message and has the host stop the whole VM.
fn crash(message: core::fmt::Arguments) -> ! {
    /// Well under a second, and long enough to print a message.
    const LATER_PANIC_SPINS: usize = 10_000_000;
    static PANICKED: AtomicBool = AtomicBool::new(false);

    ending::ignore_crash_if_program_is_over();
    // A preemption would set this thread aside and leave the VM running.
    interrupts::local_irq_disable();
    if !PANICKED.swap(true, Ordering::AcqRel) {
        serial_println!("PANIC: {}", message);
    } else {
        // Stopping the VM now would cut off the first message. Do not wait for it
        // forever: this can be a second panic from inside that message.
        for _ in 0..LATER_PANIC_SPINS {
            core::hint::spin_loop();
        }
    }
    signal_shutdown(hyperflux_common::SHUTDOWN_CODE_PANIC, 0);
    __fluxos_halt_forever()
}

#[doc(hidden)]
pub unsafe fn __fluxos_clear_bss() {
    unsafe extern "C" {
        static __bss_start: u8;
        static __bss_end: u8;
    }

    let start = core::ptr::addr_of!(__bss_start) as *mut u8;
    let end = core::ptr::addr_of!(__bss_end);
    let len = end as usize - start as usize;
    unsafe {
        core::ptr::write_bytes(start, 0, len);
    }
}

#[doc(hidden)]
pub fn __fluxos_get_vcpu_id_from_rsp() -> usize {
    let rsp: u64;
    unsafe {
        core::arch::asm!("mov {}, rsp", out(reg) rsp);
    }

    let stack_top = hyperflux_common::STACK_TOP;
    let vcpu_stack_size = hyperflux_common::VCPU_BOOT_STACK_SIZE;

    if rsp >= stack_top {
        0
    } else {
        ((stack_top - rsp) / vcpu_stack_size) as usize
    }
}

#[doc(hidden)]
pub fn __fluxos_main_wrapper() {
    let main_fn_ptr = FLUXOS_MAIN_FN.load(Ordering::Acquire);
    assert!(main_fn_ptr != 0, "main function pointer not initialized");
    let main_fn: fn() = unsafe { core::mem::transmute(main_fn_ptr) };
    main_fn();
    ending::begin();
    ending::finish(0)
}

#[doc(hidden)]
pub fn __fluxos_enter_scheduler(vcpu_id: usize) -> ! {
    sched::init_scheduler(vcpu_id);

    if vcpu_id == 0 && !FLUXOS_MAIN_SPAWNED.swap(true, Ordering::AcqRel) {
        let memory_size = FLUXOS_MEMORY_SIZE.load(Ordering::Acquire);
        let boot_info = unsafe {
            &*(hyperflux_common::BOOT_INFO_ADDR as *const hyperflux_common::layout::BootInfo)
        };
        let has_valid_net_layout =
            boot_info.flags & hyperflux_common::BOOT_INFO_FLAG_HAS_NET_LAYOUT != 0
                && boot_info.net_region_base != 0
                && boot_info.net_region_size != 0
                && boot_info.net_region_base + boot_info.net_region_size <= memory_size;
        let (net_region_base, net_region_size) = if has_valid_net_layout {
            (boot_info.net_region_base, boot_info.net_region_size)
        } else {
            (
                hyperflux_common::layout::net_region_base(memory_size),
                hyperflux_common::net::NET_REGION_MAX_SIZE,
            )
        };
        let net_region_host_initialized = has_valid_net_layout
            && boot_info.flags & hyperflux_common::BOOT_INFO_FLAG_NET_REGION_HOST_INIT != 0;
        net::init_net(
            net_region_base,
            net_region_size,
            net_region_host_initialized,
        );
        metrics::record_probe(hyperflux_common::metrics::PROBE_BOOT_SCHED_INIT);
        spawn(__fluxos_main_wrapper).expect("failed to spawn main thread");
        metrics::record_probe(hyperflux_common::metrics::PROBE_BOOT_COMPLETE);
        sched::get_scheduler(vcpu_id).schedule();
        unreachable!();
    }

    sched::get_scheduler(vcpu_id).scheduler_loop()
}

#[doc(hidden)]
pub fn __fluxos_entry(main_fn: fn()) -> ! {
    #[cfg(feature = "avx2")]
    avx::enable();
    boot(main_fn)
}

// The compiler may use AVX in it, but not before it is turned on.
#[cfg_attr(feature = "avx2", inline(never))]
fn boot(main_fn: fn()) -> ! {
    let vcpu_id = __fluxos_get_vcpu_id_from_rsp();
    let bootstrap_bsp =
        vcpu_id == 0 && FLUXOS_BOOT_STATE.load(Ordering::Acquire) == BOOT_STATE_UNINITIALIZED;

    if bootstrap_bsp {
        unsafe {
            __fluxos_clear_bss();
            #[cfg(feature = "std")]
            tls::init_boot_block();
        }
        FLUXOS_BOOT_STATE.store(BOOT_STATE_INITIALIZING, Ordering::Release);

        metrics::init_metrics(0);
        metrics::record_probe(hyperflux_common::metrics::PROBE_BOOT_ENTRY);
        metrics::record_probe(hyperflux_common::metrics::PROBE_BOOT_BSS);

        let boot_info = unsafe {
            &*(hyperflux_common::BOOT_INFO_ADDR as *const hyperflux_common::layout::BootInfo)
        };
        let memory_size = boot_info.memory_size;
        let stack_pool_start = if boot_info.stack_pd_boundary == 0 {
            hyperflux_common::stack_pd_boundary(memory_size) as usize
        } else {
            boot_info.stack_pd_boundary as usize
        };
        let stack_start = if boot_info.stack_start == 0 {
            hyperflux_common::STACK_TOP as usize
        } else {
            boot_info.stack_start as usize
        };
        let (net_region_base, _) =
            if boot_info.flags & hyperflux_common::BOOT_INFO_FLAG_HAS_NET_LAYOUT != 0
                && boot_info.net_region_base != 0
                && boot_info.net_region_size != 0
                && boot_info.net_region_base + boot_info.net_region_size <= memory_size
            {
                (boot_info.net_region_base, boot_info.net_region_size)
            } else {
                (
                    hyperflux_common::layout::net_region_base(memory_size),
                    hyperflux_common::net::NET_REGION_MAX_SIZE,
                )
            };

        let boot_num_vcpus = boot_info.num_vcpus as usize;
        if boot_num_vcpus == 0 {
            serial_println!("FATAL: BootInfo num_vcpus must be non-zero");
            FLUXOS_BOOT_STATE.store(BOOT_STATE_FAILED, Ordering::Release);
            panic!("BootInfo num_vcpus must be non-zero");
        }
        if boot_num_vcpus > hyperflux_common::MAX_SUPPORTED_VCPUS {
            serial_println!(
                "FATAL: BootInfo num_vcpus ({}) exceeds MAX_SUPPORTED_VCPUS ({})",
                boot_num_vcpus,
                hyperflux_common::MAX_SUPPORTED_VCPUS
            );
            FLUXOS_BOOT_STATE.store(BOOT_STATE_FAILED, Ordering::Release);
            panic!("BootInfo num_vcpus exceeds MAX_SUPPORTED_VCPUS");
        }

        thread::set_runtime_configured_vcpus(boot_num_vcpus);
        fluxos::init_boot_config(boot_info.config_base, boot_info.config_len as usize);
        sched::set_initial_stack_pool_clean(
            boot_info.flags & hyperflux_common::BOOT_INFO_FLAG_STACK_POOL_CLEAN != 0,
        );
        if let Err(error) = vcpu_memory::init_memory(
            boot_num_vcpus,
            stack_start,
            stack_pool_start,
            net_region_base as usize,
        ) {
            FLUXOS_BOOT_STATE.store(BOOT_STATE_FAILED, Ordering::Release);
            panic!("{error}");
        }
        sync::init_shutdown_token();
        metrics::record_probe(hyperflux_common::metrics::PROBE_BOOT_PGALLOC);
        FLUXOS_MEMORY_SIZE.store(memory_size, Ordering::Release);
        FLUXOS_BOOT_STATE.store(BOOT_STATE_READY, Ordering::Release);
    }

    loop {
        match FLUXOS_BOOT_STATE.load(Ordering::Acquire) {
            BOOT_STATE_READY => break,
            BOOT_STATE_FAILED => __fluxos_halt_forever(),
            _ => core::hint::spin_loop(),
        }
    }

    if !bootstrap_bsp {
        #[cfg(feature = "std")]
        tls::use_boot_block();
        metrics::init_metrics(vcpu_id as u32);
    }
    if vcpu_id == 0 {
        FLUXOS_MAIN_FN.store(main_fn as usize, Ordering::Release);
    }
    __fluxos_enter_scheduler(vcpu_id)
}

/// Declarative macro for ergonomic guest application entry points. Programs that
/// use the standard library have an ordinary `main` instead.
///
/// ```rust,ignore
/// hyperflux_fluxos::entry!(main);
/// ```
#[macro_export]
macro_rules! entry {
    ($main_fn:ident) => {
        use core::panic::PanicInfo;

        #[unsafe(no_mangle)]
        pub extern "C" fn _start() -> ! {
            $crate::__fluxos_entry($main_fn)
        }

        #[panic_handler]
        fn panic(info: &PanicInfo) -> ! {
            $crate::__fluxos_panic(info)
        }
    };
}
