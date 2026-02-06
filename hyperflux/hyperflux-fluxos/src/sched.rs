use core::arch::asm;
use core::ptr;

use hyperflux_common::{
    ControlCommand, ControlStatus, VcpuControlBlock, CONTROL_BLOCK_SIZE, CONTROL_PLANE_BASE,
    CONTROL_PORT,
};

use crate::sync::SpinLock;
use crate::thread::{Thread, ThreadContext, ThreadState, MAX_THREADS, THREAD_POOL, THREAD_STACKS};

const MAX_RUN_QUEUE: usize = MAX_THREADS;

pub struct Scheduler {
    vcpu_id: usize,
    current: Option<usize>,
    run_queue: [Option<usize>; MAX_RUN_QUEUE],
    queue_head: usize,
    queue_tail: usize,
    queue_len: usize,
    idle_context: ThreadContext,
    park_requested: bool,
}

impl Scheduler {
    pub const fn new(vcpu_id: usize) -> Self {
        Self {
            vcpu_id,
            current: None,
            run_queue: [None; MAX_RUN_QUEUE],
            queue_head: 0,
            queue_tail: 0,
            queue_len: 0,
            idle_context: ThreadContext::new(),
            park_requested: false,
        }
    }

    pub fn enqueue(&mut self, thread_id: usize) {
        if self.queue_len < MAX_RUN_QUEUE {
            self.run_queue[self.queue_tail] = Some(thread_id);
            self.queue_tail = (self.queue_tail + 1) % MAX_RUN_QUEUE;
            self.queue_len += 1;
        }
    }

    pub fn dequeue(&mut self) -> Option<usize> {
        if self.queue_len == 0 {
            return None;
        }
        let thread_id = self.run_queue[self.queue_head].take();
        self.queue_head = (self.queue_head + 1) % MAX_RUN_QUEUE;
        self.queue_len -= 1;
        thread_id
    }

    fn control_block_ptr(&self) -> *mut VcpuControlBlock {
        (CONTROL_PLANE_BASE + (self.vcpu_id as u64 * CONTROL_BLOCK_SIZE as u64))
            as *mut VcpuControlBlock
    }

    fn poll_control_plane(&mut self) -> Option<ControlCommand> {
        let block = self.control_block_ptr();
        let cmd = unsafe { ptr::read_volatile(&(*block).command) };
        let command = ControlCommand::from(cmd);

        if command != ControlCommand::None {
            unsafe { ptr::write_volatile(&mut (*block).command, ControlCommand::None as u8) };
            Some(command)
        } else {
            None
        }
    }

    fn write_status(&self, status: ControlStatus) {
        let block = self.control_block_ptr();
        unsafe { ptr::write_volatile(&mut (*block).status, status as u8) };
        
        let port_value: u16 = ((self.vcpu_id as u16) << 8) | (status as u16);
        unsafe {
            asm!(
                "out dx, ax",
                in("dx") CONTROL_PORT,
                in("ax") port_value,
            );
        }
    }

    pub fn check_idle(&self) -> bool {
        self.queue_len == 0 && self.current.is_none()
    }

    pub fn voluntary_yield(&mut self) {
        self.write_status(ControlStatus::Yield);
        unsafe { asm!("hlt") };
        
        if let Some(cmd) = self.poll_control_plane() {
            if cmd == ControlCommand::Activate {
                self.write_status(ControlStatus::Running);
            }
        }
    }

    pub fn enter_parking(&mut self) {
        self.write_status(ControlStatus::ParkAck);
        
        loop {
            unsafe { asm!("hlt") };
            
            if let Some(cmd) = self.poll_control_plane() {
                if cmd == ControlCommand::Activate {
                    self.park_requested = false;
                    self.write_status(ControlStatus::Running);
                    return;
                }
            }
        }
    }

    pub fn schedule(&mut self) {
        if let Some(cmd) = self.poll_control_plane() {
            match cmd {
                ControlCommand::ParkRequest => {
                    self.park_requested = true;
                }
                ControlCommand::Activate => {
                    self.park_requested = false;
                    self.write_status(ControlStatus::Running);
                }
                ControlCommand::None => {}
            }
        }

        if self.park_requested {
            self.enter_parking();
            return;
        }

        if let Some(thread_id) = self.dequeue() {
            self.current = Some(thread_id);
            self.write_status(ControlStatus::Running);
            
            unsafe {
                THREAD_POOL[thread_id].state = ThreadState::Running;
                let ctx = &THREAD_POOL[thread_id].context;
                crate::context::context_switch_initial(ctx);
            }
        } else {
            self.voluntary_yield();
        }
    }

    pub fn yield_current(&mut self) {
        if let Some(current_id) = self.current.take() {
            unsafe {
                THREAD_POOL[current_id].state = ThreadState::Ready;
            }
            self.enqueue(current_id);
        }
        self.schedule();
    }
}

static SCHEDULER_LOCK: SpinLock<()> = SpinLock::new(());
static mut SCHEDULERS: [Scheduler; 256] = [const { Scheduler::new(0) }; 256];

pub fn init_scheduler(vcpu_id: usize) {
    let _guard = SCHEDULER_LOCK.lock();
    unsafe {
        SCHEDULERS[vcpu_id] = Scheduler::new(vcpu_id);
    }
}

pub fn get_scheduler(vcpu_id: usize) -> &'static mut Scheduler {
    unsafe { &mut SCHEDULERS[vcpu_id] }
}

fn thread_trampoline() -> ! {
    loop {
        unsafe { asm!("hlt") }
    }
}

pub fn spawn(vcpu_id: usize, entry: fn()) -> Result<usize, ()> {
    let _guard = SCHEDULER_LOCK.lock();

    for i in 0..MAX_THREADS {
        unsafe {
            if THREAD_POOL[i].state == ThreadState::Dead {
                let stack = &mut THREAD_STACKS[i];
                let stack_top = stack.top();

                let trampoline_addr = thread_trampoline as usize as u64;
                let entry_addr = entry as usize as u64;

                let rsp = (stack_top as u64) - 16;
                let ret_addr_ptr = (rsp) as *mut u64;
                ptr::write(ret_addr_ptr, trampoline_addr);

                THREAD_POOL[i] = Thread {
                    id: i,
                    context: ThreadContext {
                        rsp,
                        rbx: 0,
                        rbp: 0,
                        r12: entry_addr,
                        r13: 0,
                        r14: 0,
                        r15: 0,
                        rip: thread_entry_wrapper as usize as u64,
                    },
                    state: ThreadState::Ready,
                    stack_base: stack.data.as_mut_ptr(),
                    stack_size: stack.data.len(),
                };

                SCHEDULERS[vcpu_id].enqueue(i);
                return Ok(i);
            }
        }
    }
    Err(())
}

extern "C" fn thread_entry_wrapper() {
    unsafe {
        let entry_fn: fn() = core::mem::transmute(get_current_thread_entry());
        entry_fn();

        mark_current_thread_dead();
    }
    loop {
        unsafe { asm!("hlt") }
    }
}

fn get_current_thread_entry() -> u64 {
    0
}

unsafe fn mark_current_thread_dead() {}
