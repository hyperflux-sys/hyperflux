use core::sync::atomic::{AtomicBool, Ordering};

// TODO: figure out how to properly increase this limit without causing any issues.
pub const MAX_THREADS_PER_VCPU: usize = 8;
pub const MAX_THREADS: usize = MAX_THREADS_PER_VCPU;
pub const THREAD_STACK_SIZE: usize = 8192;
// TODO: increase the max number to 256 so that it at least matches the number of supported MAX_VCPUS at VM creation time.
pub const MAX_SUPPORTED_VCPUS: usize = 4;

const _: () = assert!(MAX_SUPPORTED_VCPUS <= hyperflux_common::MAX_VCPUS);

pub static COMPLETED_FLAGS: [AtomicBool; MAX_THREADS_PER_VCPU * MAX_SUPPORTED_VCPUS] =
    [const { AtomicBool::new(false) }; MAX_THREADS_PER_VCPU * MAX_SUPPORTED_VCPUS];

#[repr(C)]
#[derive(Debug, Clone, Copy)]
pub struct ThreadContext {
    pub rsp: u64,
    pub rbx: u64,
    pub rbp: u64,
    pub r12: u64,
    pub r13: u64,
    pub r14: u64,
    pub r15: u64,
    pub rip: u64,
}

const _: () = assert!(core::mem::size_of::<ThreadContext>() == 64);

impl ThreadContext {
    pub const fn new() -> Self {
        Self {
            rsp: 0,
            rbx: 0,
            rbp: 0,
            r12: 0,
            r13: 0,
            r14: 0,
            r15: 0,
            rip: 0,
        }
    }
}

impl Default for ThreadContext {
    fn default() -> Self {
        Self::new()
    }
}

#[repr(u8)]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ThreadState {
    Dead = 0,
    Ready = 1,
    Running = 2,
    Blocked = 3,
    Parked = 4,
}

pub struct JoinHandle {
    thread_id: usize,
    vcpu_id: usize,
}

impl JoinHandle {
    pub fn new(thread_id: usize, vcpu_id: usize) -> Self {
        Self { thread_id, vcpu_id }
    }

    pub fn join(self) {
        let flag_idx = self.vcpu_id * MAX_THREADS_PER_VCPU + self.thread_id;
        while !COMPLETED_FLAGS[flag_idx].load(Ordering::Acquire) {
            crate::sched::yield_now();
        }
    }
}

pub struct Thread {
    pub id: usize,
    pub context: ThreadContext,
    pub state: ThreadState,
    pub stack_base: *mut u8,
    pub stack_size: usize,
}

impl Thread {
    pub const fn empty() -> Self {
        Self {
            id: 0,
            context: ThreadContext::new(),
            state: ThreadState::Dead,
            stack_base: core::ptr::null_mut(),
            stack_size: 0,
        }
    }
}

unsafe impl Send for Thread {}
unsafe impl Sync for Thread {}

#[repr(C, align(16))]
pub struct ThreadStack {
    pub data: [u8; THREAD_STACK_SIZE],
}

impl ThreadStack {
    pub const fn new() -> Self {
        Self {
            data: [0u8; THREAD_STACK_SIZE],
        }
    }

    pub fn top(&self) -> *mut u8 {
        unsafe { (self.data.as_ptr() as *mut u8).add(THREAD_STACK_SIZE) }
    }
}

pub struct VcpuLocalState {
    pub thread_pool: [Thread; MAX_THREADS_PER_VCPU],
    pub thread_stacks: [ThreadStack; MAX_THREADS_PER_VCPU],
}

impl VcpuLocalState {
    pub const fn new() -> Self {
        Self {
            thread_pool: [const { Thread::empty() }; MAX_THREADS_PER_VCPU],
            thread_stacks: [const { ThreadStack::new() }; MAX_THREADS_PER_VCPU],
        }
    }
}

pub static mut VCPU_STATES: [VcpuLocalState; MAX_SUPPORTED_VCPUS] =
    [const { VcpuLocalState::new() }; MAX_SUPPORTED_VCPUS];
