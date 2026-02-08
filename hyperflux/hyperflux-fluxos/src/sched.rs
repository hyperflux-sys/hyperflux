use core::arch::asm;
use core::ptr;
use core::sync::atomic::Ordering;

use hyperflux_common::{
    ControlCommand, ControlStatus, VcpuControlBlock, CONTROL_BLOCK_SIZE, CONTROL_PLANE_BASE,
    CONTROL_PORT,
};

use crate::thread::{
    JoinHandle, Thread, ThreadContext, ThreadState, COMPLETED_FLAGS, VCPU_STATES,
    MAX_SUPPORTED_VCPUS, MAX_THREADS_PER_VCPU,
};

const MAX_RUN_QUEUE: usize = MAX_THREADS_PER_VCPU;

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
            if self.vcpu_id >= MAX_SUPPORTED_VCPUS {
                self.current = None;
                self.voluntary_yield();
                return;
            }

            self.current = Some(thread_id);
            self.write_status(ControlStatus::Running);

            unsafe {
                let local = &mut VCPU_STATES[self.vcpu_id];
                local.thread_pool[thread_id].state = ThreadState::Running;
                let ctx = &local.thread_pool[thread_id].context;
                crate::context::context_switch_initial(ctx);
            }
        } else if self.current.is_none() && self.idle_context.rip != 0 {
            unsafe {
                crate::context::context_switch_initial(&self.idle_context as *const ThreadContext);
            }
        } else {
            self.voluntary_yield();
        }
    }

    pub fn yield_current(&mut self) {
        if let Some(current_id) = self.current.take() {
            if self.vcpu_id < MAX_SUPPORTED_VCPUS {
                unsafe {
                    VCPU_STATES[self.vcpu_id].thread_pool[current_id].state = ThreadState::Ready;
                }
            }
            self.enqueue(current_id);

            if let Some(next_id) = self.dequeue() {
                self.current = Some(next_id);
                if self.vcpu_id < MAX_SUPPORTED_VCPUS {
                    unsafe {
                        VCPU_STATES[self.vcpu_id].thread_pool[next_id].state = ThreadState::Running;

                        if next_id != current_id {
                            let from =
                                &mut VCPU_STATES[self.vcpu_id].thread_pool[current_id].context
                                    as *mut ThreadContext;
                            let to = &VCPU_STATES[self.vcpu_id].thread_pool[next_id].context
                                as *const ThreadContext;
                            crate::context::context_switch(from, to);
                        }
                    }
                }
            } else {
                self.current = Some(current_id);
                if self.vcpu_id < MAX_SUPPORTED_VCPUS {
                    unsafe {
                        VCPU_STATES[self.vcpu_id].thread_pool[current_id].state =
                            ThreadState::Running;
                    }
                }
            }
        } else if let Some(next_id) = self.dequeue() {
            if self.vcpu_id >= MAX_SUPPORTED_VCPUS {
                self.current = None;
                self.voluntary_yield();
                return;
            }

            self.current = Some(next_id);
            self.write_status(ControlStatus::Running);

            unsafe {
                VCPU_STATES[self.vcpu_id].thread_pool[next_id].state = ThreadState::Running;
                let from = &mut self.idle_context as *mut ThreadContext;
                let to =
                    &VCPU_STATES[self.vcpu_id].thread_pool[next_id].context as *const ThreadContext;
                crate::context::context_switch(from, to);
            }

            self.idle_context = ThreadContext::new();
        }
    }
}

static mut SCHEDULERS: [Scheduler; hyperflux_common::MAX_VCPUS] =
    [const { Scheduler::new(0) }; hyperflux_common::MAX_VCPUS];

pub fn init_scheduler(vcpu_id: usize) {
    unsafe {
        SCHEDULERS[vcpu_id] = Scheduler::new(vcpu_id);
    }
}

pub fn get_scheduler(vcpu_id: usize) -> &'static mut Scheduler {
    unsafe { &mut SCHEDULERS[vcpu_id] }
}

pub fn yield_now() {
    let vcpu_id = get_vcpu_id();
    let sched = get_scheduler(vcpu_id);
    sched.yield_current();
}

fn thread_trampoline() -> ! {
    loop {
        unsafe { asm!("hlt") }
    }
}

pub fn spawn(entry: fn()) -> Result<JoinHandle, ()> {
    let vcpu_id = get_vcpu_id();
    if vcpu_id >= MAX_SUPPORTED_VCPUS {
        return Err(());
    }

    for i in 0..MAX_THREADS_PER_VCPU {
        unsafe {
            let local = &mut VCPU_STATES[vcpu_id];
            if local.thread_pool[i].state == ThreadState::Dead {
                let flag_idx = vcpu_id * MAX_THREADS_PER_VCPU + i;
                COMPLETED_FLAGS[flag_idx].store(false, Ordering::Release);

                let stack = &mut local.thread_stacks[i];
                let stack_top = stack.top();

                let trampoline_addr = thread_trampoline as usize as u64;
                let entry_addr = entry as usize as u64;

                let rsp = (stack_top as u64) - 16;
                let ret_addr_ptr = rsp as *mut u64;
                ptr::write(ret_addr_ptr, trampoline_addr);

                local.thread_pool[i] = Thread {
                    id: i,
                    context: ThreadContext {
                        rsp,
                        rbx: 0,
                        rbp: 0,
                        r12: entry_addr,
                        r13: vcpu_id as u64,
                        r14: 0,
                        r15: 0,
                        rip: thread_entry_wrapper as usize as u64,
                    },
                    state: ThreadState::Ready,
                    stack_base: stack.data.as_mut_ptr(),
                    stack_size: stack.data.len(),
                };

                get_scheduler(vcpu_id).enqueue(i);
                return Ok(JoinHandle::new(i, vcpu_id));
            }
        }
    }
    Err(())
}

extern "C" fn thread_entry_wrapper() {
    let entry_addr: u64;
    unsafe {
        asm!("mov {}, r12", out(reg) entry_addr);

        let entry_fn: fn() = core::mem::transmute(entry_addr);
        entry_fn();

        mark_current_thread_dead();
    }
    loop {
        unsafe { asm!("hlt") }
    }
}

pub fn get_vcpu_id() -> usize {
    let rsp: u64;
    unsafe { asm!("mov {}, rsp", out(reg) rsp) };

    let stack_top = hyperflux_common::STACK_TOP;
    let vcpu_stack_size = hyperflux_common::VCPU_STACK_SIZE;
    let stack_base = stack_top - (MAX_SUPPORTED_VCPUS as u64 * vcpu_stack_size);

    if rsp < stack_top && rsp >= stack_base {
        ((stack_top - rsp) / vcpu_stack_size) as usize
    } else {
        let vcpu_id: u64;
        unsafe { asm!("mov {}, r13", out(reg) vcpu_id) };
        vcpu_id as usize
    }
}

unsafe fn mark_current_thread_dead() {
    let vcpu_id = get_vcpu_id();
    let sched = get_scheduler(vcpu_id);

    if let Some(thread_id) = sched.current.take() {
        let flag_idx = vcpu_id * MAX_THREADS_PER_VCPU + thread_id;
        COMPLETED_FLAGS[flag_idx].store(true, Ordering::Release);

        if vcpu_id < MAX_SUPPORTED_VCPUS {
            unsafe {
                VCPU_STATES[vcpu_id].thread_pool[thread_id].state = ThreadState::Dead;
            }
        }
    }

    sched.schedule();
}
