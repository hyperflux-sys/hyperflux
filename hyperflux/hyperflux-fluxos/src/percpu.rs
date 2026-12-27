use core::arch::asm;
#[cfg(not(test))]
use core::mem::size_of;
use core::mem::{align_of, offset_of};
use core::ptr;
use core::sync::atomic::{AtomicBool, AtomicU8, Ordering};

use hyperflux_common::{PAGE_SIZE, VcpuControlBlock};

use crate::page_pool::PAGE_ALLOCATOR;
use crate::sched::Scheduler;
use crate::stack_pool::StackTcacheNode;
use crate::tcache::TcacheLocal;
use crate::thread::{JoinState, Thread};

pub(crate) const CURRENT_THREAD_OFFSET: usize =
    offset_of!(PerVcpu, scheduler) + offset_of!(Scheduler, current);
pub(crate) const PREEMPT_COUNT_OFFSET: usize = offset_of!(PerVcpu, preempt_count);

pub(crate) const PREEMPT_OWNER_SCHEDULER: u8 = 0;
pub(crate) const PREEMPT_OWNER_THREAD: u8 = 1;
pub(crate) const PREEMPT_OWNER_SWITCHING_TO_SCHEDULER: u8 = 2;
pub(crate) const PREEMPT_OWNER_SWITCHING_TO_THREAD: u8 = 3;

#[repr(C)]
pub struct PerVcpu {
    pub(crate) vcpu_id: usize,
    pub(crate) self_ptr: *mut PerVcpu,
    pub(crate) scheduler: Scheduler,
    pub(crate) runtime_stack_top: *mut u8,
    pub(crate) preempt_stack_top: *mut u8,
    pub(crate) thread_count: usize,
    pub(crate) control_block: *mut VcpuControlBlock,
    pub(crate) preempt_count: u32,
    pub(crate) preempt_pending: AtomicBool,
    pub(crate) preempt_handler_active: AtomicBool,
    pub(crate) preempt_owner_state: AtomicU8,
    #[cfg(feature = "alloc-slab")]
    pub(crate) heap_tcache_locals:
        [TcacheLocal<crate::global_heap::HeapItem>; crate::slab::NUM_SIZE_CLASSES],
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
            preempt_stack_top: ptr::null_mut(),
            thread_count: 0,
            control_block: ptr::null_mut(),
            preempt_count: 0,
            preempt_pending: AtomicBool::new(false),
            preempt_handler_active: AtomicBool::new(false),
            preempt_owner_state: AtomicU8::new(PREEMPT_OWNER_SCHEDULER),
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

#[inline]
fn valid_percpu_ptr(percpu_ptr: *mut PerVcpu) -> bool {
    if percpu_ptr.is_null() {
        return false;
    }

    let addr = percpu_ptr as usize;
    if (addr & (align_of::<PerVcpu>() - 1)) != 0 {
        return false;
    }

    #[cfg(not(test))]
    {
        let heap_base = PAGE_ALLOCATOR.heap_base();
        let heap_end = PAGE_ALLOCATOR.heap_pool_end();
        if heap_base == 0
            || addr < heap_base
            || addr.saturating_add(size_of::<PerVcpu>()) > heap_end
        {
            return false;
        }
    }

    let self_ptr = unsafe { ptr::read(ptr::addr_of!((*percpu_ptr).self_ptr)) };
    ptr::eq(self_ptr, percpu_ptr)
}

#[inline]
pub(crate) fn current_percpu_ptr_checked() -> *mut PerVcpu {
    let ptr = rdgsbase();
    if valid_percpu_ptr(ptr) {
        ptr
    } else {
        ptr::null_mut()
    }
}

#[inline]
fn read_preempt_count(ptr: *const PerVcpu) -> u32 {
    unsafe { ptr::read_volatile(ptr::addr_of!((*ptr).preempt_count)) }
}

#[inline]
fn write_preempt_count(ptr: *mut PerVcpu, value: u32) {
    unsafe { ptr::write_volatile(ptr::addr_of_mut!((*ptr).preempt_count), value) };
}

#[inline]
pub(crate) fn preempt_count_of(percpu: &PerVcpu) -> u32 {
    read_preempt_count(percpu as *const PerVcpu)
}

#[inline]
pub(crate) fn reset_preempt_count(percpu: &mut PerVcpu) {
    write_preempt_count(percpu as *mut PerVcpu, 0);
}

pub unsafe fn set_percpu(percpu: *mut PerVcpu) {
    unsafe { wrgsbase(percpu) }
}

/// Returns the data of the vCPU this runs on.
///
/// With preemption on, the caller can move to another vCPU at any instruction
/// and keep the old vCPU's data. Turn preemption or IRQs off first, or use
/// `current_thread` and `preempt_is_disabled`, which read with one instruction.
pub fn get_percpu() -> &'static mut PerVcpu {
    let ptr = rdgsbase();
    assert!(!ptr.is_null(), "percpu pointer not initialized");
    unsafe { &mut *ptr }
}

/// Returns the running thread, or null on the scheduler's own stack.
///
/// The load is one instruction, so a thread always gets itself, even if it is
/// preempted here and resumes on another vCPU.
#[inline]
pub(crate) fn current_thread() -> *mut Thread {
    assert!(!rdgsbase().is_null(), "percpu pointer not initialized");
    let thread: *mut Thread;
    unsafe {
        asm!(
            "mov {thread}, gs:[{current_thread}]",
            thread = out(reg) thread,
            current_thread = const CURRENT_THREAD_OFFSET,
            options(nostack, preserves_flags, readonly)
        );
    }
    thread
}

pub fn this_vcpu_id() -> usize {
    get_percpu().vcpu_id
}

pub fn preempt_disable() {
    #[cfg(not(test))]
    let ptr = rdgsbase();
    #[cfg(test)]
    let ptr = current_percpu_ptr_checked();

    if ptr.is_null() {
        return;
    }

    #[cfg(not(test))]
    unsafe {
        asm!(
            "add dword ptr gs:[{preempt_count}], 1",
            preempt_count = const PREEMPT_COUNT_OFFSET,
            options(nostack)
        );
    }

    #[cfg(test)]
    {
        let count = read_preempt_count(ptr);
        write_preempt_count(ptr, count.saturating_add(1));
    }
}

#[track_caller]
pub fn preempt_enable() {
    #[cfg(not(test))]
    let ptr = rdgsbase();
    #[cfg(test)]
    let ptr = current_percpu_ptr_checked();

    if ptr.is_null() {
        return;
    }
    let count = read_preempt_count(ptr);
    if count == 0 {
        let caller = core::panic::Location::caller();
        panic!(
            "preempt_enable underflow at {}:{}",
            caller.file(),
            caller.line()
        );
    }

    #[cfg(not(test))]
    let zero: u8;
    #[cfg(not(test))]
    unsafe {
        asm!(
            "sub dword ptr gs:[{preempt_count}], 1",
            "sete {zero}",
            preempt_count = const PREEMPT_COUNT_OFFSET,
            zero = out(reg_byte) zero,
            options(nostack)
        );
    }

    #[cfg(test)]
    let zero = {
        let next = count - 1;
        write_preempt_count(ptr, next);
        u8::from(next == 0)
    };

    if zero != 0 {
        crate::sched::service_deferred_forced_preempt();
    }
}

pub fn preempt_is_disabled() -> bool {
    #[cfg(not(test))]
    let ptr = rdgsbase();
    #[cfg(test)]
    let ptr = current_percpu_ptr_checked();

    if ptr.is_null() {
        return false;
    }

    // One instruction, for the same reason as in `current_thread`: a count read
    // through `ptr` could be that of a vCPU this thread has already left.
    #[cfg(not(test))]
    let count = {
        let count: u32;
        unsafe {
            asm!(
                "mov {count:e}, dword ptr gs:[{preempt_count}]",
                count = out(reg) count,
                preempt_count = const PREEMPT_COUNT_OFFSET,
                options(nostack, preserves_flags, readonly)
            );
        }
        count
    };
    #[cfg(test)]
    let count = read_preempt_count(ptr);

    count > 0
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
            crate::global_heap::make_heap_tcache(class_idx).init_local_with_capacity(
                &mut (*raw).heap_tcache_locals[class_idx],
                crate::global_heap::heap_magazine_capacity(class_idx),
            );
        }
    }

    raw
}
