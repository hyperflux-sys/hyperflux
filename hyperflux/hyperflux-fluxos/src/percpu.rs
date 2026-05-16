use core::arch::asm;
use core::mem::size_of;
use core::ptr;
use core::sync::atomic::{AtomicBool, Ordering};

use hyperflux_common::{PAGE_SIZE, VcpuControlBlock};

use crate::page_pool::PAGE_ALLOCATOR;
use crate::sched::Scheduler;
use crate::stack_pool::StackTcacheNode;
use crate::tcache::TcacheLocal;
use crate::thread::{JoinState, Thread};

#[repr(C)]
pub struct PerVcpu {
    pub(crate) vcpu_id: usize,
    pub(crate) self_ptr: *mut PerVcpu,
    pub(crate) scheduler: Scheduler,
    pub(crate) runtime_stack_top: *mut u8,
    pub(crate) thread_count: usize,
    pub(crate) control_block: *mut VcpuControlBlock,
    pub(crate) preempt_count: u32,
    pub(crate) preempt_pending: AtomicBool,
    pub(crate) preempt_handler_active: AtomicBool,
    #[cfg(feature = "alloc-slab")]
    pub(crate) heap_tcache_locals: [TcacheLocal<usize>; crate::slab::NUM_SIZE_CLASSES],
    pub(crate) join_state_tcache_local: TcacheLocal<JoinState>,
    pub(crate) stack_tcache_local: TcacheLocal<StackTcacheNode>,
    pub(crate) thread_tcache_local: TcacheLocal<Thread>,
}

impl PerVcpu {
    pub const fn new(vcpu_id: usize) -> Self {
        Self {
            vcpu_id,
            self_ptr: ptr::null_mut(),
            scheduler: Scheduler::new(vcpu_id),
            runtime_stack_top: ptr::null_mut(),
            thread_count: 0,
            control_block: ptr::null_mut(),
            preempt_count: 0,
            preempt_pending: AtomicBool::new(false),
            preempt_handler_active: AtomicBool::new(false),
            #[cfg(feature = "alloc-slab")]
            heap_tcache_locals: [const { TcacheLocal::new() }; crate::slab::NUM_SIZE_CLASSES],
            join_state_tcache_local: TcacheLocal::new(),
            stack_tcache_local: TcacheLocal::new(),
            thread_tcache_local: TcacheLocal::new(),
        }
    }
}

pub unsafe fn wrgsbase(base: *mut PerVcpu) {
    unsafe {
        asm!("wrgsbase {}", in(reg) base as u64, options(nostack, preserves_flags));
    }
}

pub fn rdgsbase() -> *mut PerVcpu {
    let ptr: u64;
    unsafe {
        asm!("rdgsbase {}", out(reg) ptr, options(nostack, preserves_flags));
    }
    ptr as *mut PerVcpu
}

pub unsafe fn set_percpu(percpu: *mut PerVcpu) {
    unsafe { wrgsbase(percpu) }
}

pub fn get_percpu() -> &'static mut PerVcpu {
    let ptr = rdgsbase();
    assert!(!ptr.is_null(), "percpu pointer not initialized");
    unsafe { &mut *ptr }
}

pub fn this_vcpu_id() -> usize {
    get_percpu().vcpu_id
}

pub fn preempt_disable() {
    let ptr = rdgsbase();
    if ptr.is_null() {
        return;
    }
    let percpu = unsafe { &mut *ptr };
    percpu.preempt_count = percpu.preempt_count.saturating_add(1);
}

pub fn preempt_enable() {
    let ptr = rdgsbase();
    if ptr.is_null() {
        return;
    }
    let percpu = unsafe { &mut *ptr };
    assert!(percpu.preempt_count > 0, "preempt_enable underflow");
    percpu.preempt_count -= 1;
    if percpu.preempt_count == 0 {
        crate::sched::service_deferred_forced_preempt();
    }
}

pub fn preempt_is_disabled() -> bool {
    let ptr = rdgsbase();
    if ptr.is_null() {
        return false;
    }
    unsafe { &*ptr }.preempt_count > 0
}

#[allow(dead_code)]
pub fn request_forced_preempt() {
    let ptr = rdgsbase();
    if ptr.is_null() {
        return;
    }
    unsafe { &*ptr }
        .preempt_pending
        .store(true, Ordering::Release);
}

pub fn take_forced_preempt() -> bool {
    let ptr = rdgsbase();
    if ptr.is_null() {
        return false;
    }
    unsafe { &*ptr }
        .preempt_pending
        .swap(false, Ordering::AcqRel)
}

pub fn forced_preempt_pending() -> bool {
    let ptr = rdgsbase();
    if ptr.is_null() {
        return false;
    }
    unsafe { &*ptr }.preempt_pending.load(Ordering::Acquire)
}

#[allow(dead_code)]
pub fn enter_preempt_handler() -> bool {
    let ptr = rdgsbase();
    if ptr.is_null() {
        return false;
    }
    !unsafe { &*ptr }
        .preempt_handler_active
        .swap(true, Ordering::AcqRel)
}

pub fn exit_preempt_handler() {
    let ptr = rdgsbase();
    if ptr.is_null() {
        return;
    }
    unsafe { &*ptr }
        .preempt_handler_active
        .store(false, Ordering::Release);
}

pub fn init_percpu(vcpu_id: usize, control_block: *mut VcpuControlBlock) -> *mut PerVcpu {
    let pages_needed = size_of::<PerVcpu>().div_ceil(PAGE_SIZE);
    let raw = PAGE_ALLOCATOR.alloc_pages(pages_needed) as *mut PerVcpu;
    assert!(!raw.is_null(), "failed to allocate percpu storage");

    unsafe {
        ptr::write(raw, PerVcpu::new(vcpu_id));
        (*raw).self_ptr = raw;
        (*raw).control_block = control_block;
        set_percpu(raw);
        crate::thread::make_join_state_tcache().init_local(&mut (*raw).join_state_tcache_local);
        crate::stack_pool::make_stack_tcache().init_local(&mut (*raw).stack_tcache_local);
        crate::thread_alloc::make_thread_tcache().init_local(&mut (*raw).thread_tcache_local);
        #[cfg(feature = "alloc-slab")]
        for class_idx in 0..crate::slab::NUM_SIZE_CLASSES {
            crate::global_heap::make_heap_tcache(class_idx)
                .init_local(&mut (*raw).heap_tcache_locals[class_idx]);
        }
    }

    raw
}
