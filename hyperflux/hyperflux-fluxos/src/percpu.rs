use alloc::boxed::Box;
use core::arch::asm;
use core::ptr;

use hyperflux_common::VcpuControlBlock;

use crate::sched::Scheduler;
use crate::thread::Thread;

#[repr(C)]
pub struct PerVcpu {
    pub vcpu_id: usize,
    pub self_ptr: *mut PerVcpu,
    pub scheduler: Scheduler,
    pub runtime_stack_top: *mut u8,
    pub free_list: *mut Thread,
    pub thread_count: usize,
    pub control_block: *mut VcpuControlBlock,
    pub preempt_count: u32,
}

impl PerVcpu {
    pub const fn new(vcpu_id: usize) -> Self {
        Self {
            vcpu_id,
            self_ptr: ptr::null_mut(),
            scheduler: Scheduler::new(vcpu_id),
            runtime_stack_top: ptr::null_mut(),
            free_list: ptr::null_mut(),
            thread_count: 0,
            control_block: ptr::null_mut(),
            preempt_count: 0,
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

pub fn init_percpu(vcpu_id: usize, control_block: *mut VcpuControlBlock) -> *mut PerVcpu {
    let mut percpu = Box::new(PerVcpu::new(vcpu_id));
    let ptr = &mut *percpu as *mut PerVcpu;
    percpu.self_ptr = ptr;
    percpu.control_block = control_block;

    let raw = Box::into_raw(percpu);
    unsafe { set_percpu(raw) };
    raw
}
