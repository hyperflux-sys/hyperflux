use core::sync::atomic::{AtomicBool, Ordering};

pub const THREAD_STACK_SIZE: usize = 64 * 1024;
pub const MAX_SUPPORTED_VCPUS: usize = 4;

const _: () = assert!(MAX_SUPPORTED_VCPUS <= hyperflux_common::MAX_VCPUS);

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

#[repr(C, align(16))]
pub struct FxSaveArea {
    pub bytes: [u8; 512],
}

impl FxSaveArea {
    pub const fn new() -> Self {
        Self { bytes: [0; 512] }
    }
}

#[repr(C)]
pub struct AsyncThreadContext {
    pub stack_ptr: u64,
    pub fxsave: FxSaveArea,
}

impl AsyncThreadContext {
    pub const fn new() -> Self {
        Self {
            stack_ptr: 0,
            fxsave: FxSaveArea::new(),
        }
    }
}

#[repr(u8)]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ThreadResumeKind {
    Cooperative = 0,
    AsyncInterrupt = 1,
}

#[repr(u8)]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ThreadState {
    Dead = 0,
    Ready = 1,
    Running = 2,
}

pub struct JoinHandle {
    done_flag: *const AtomicBool,
}

impl JoinHandle {
    pub fn new(done_flag: *const AtomicBool) -> Self {
        Self { done_flag }
    }

    pub fn join(self) {
        while unsafe { !(*self.done_flag).load(Ordering::Acquire) } {
            crate::sched::yield_now();
        }
    }
}

#[repr(C)]
pub struct Thread {
    pub id: usize,
    pub context: ThreadContext,
    pub async_context: AsyncThreadContext,
    pub resume_kind: ThreadResumeKind,
    pub state: ThreadState,
    pub runnable_tsc: u64,
    pub stack_base: *mut u8,
    pub stack_size: usize,
    pub done: AtomicBool,
    pub next: *mut Thread,
}

unsafe impl Send for Thread {}
unsafe impl Sync for Thread {}
