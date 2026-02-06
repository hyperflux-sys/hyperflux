pub const MAX_THREADS: usize = 8;
pub const THREAD_STACK_SIZE: usize = 4096;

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

pub static mut THREAD_POOL: [Thread; MAX_THREADS] = [const { Thread::empty() }; MAX_THREADS];
pub static mut THREAD_STACKS: [ThreadStack; MAX_THREADS] = [const { ThreadStack::new() }; MAX_THREADS];
