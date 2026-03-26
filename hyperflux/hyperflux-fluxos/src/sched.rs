use alloc::alloc::Layout;
use alloc::boxed::Box;
use core::arch::asm;
use core::ptr;
use core::sync::atomic::{AtomicBool, AtomicPtr, Ordering};

use hyperflux_common::{
    ControlCommand, ControlStatus, CONTROL_BLOCK_SIZE, CONTROL_PLANE_BASE, CONTROL_PORT, PAGE_SIZE,
};

use crate::allocator::STACK_ALLOCATOR;
use crate::percpu::{get_percpu, init_percpu, this_vcpu_id, PerVcpu};
use crate::thread::{
    JoinHandle, SpinLock, Thread, ThreadContext, ThreadState, MAX_SUPPORTED_VCPUS,
    THREAD_STACK_SIZE,
};

const RUN_QUEUE_CAPACITY: usize = 32;
const RUNTIME_STACK_SIZE: usize = 64 * 1024;

struct RunQueue {
    rq: [*mut Thread; RUN_QUEUE_CAPACITY],
    rq_head: usize,
    rq_len: usize,
    rq_overflow_head: *mut Thread,
    rq_overflow_tail: *mut Thread,
}

impl RunQueue {
    const fn new() -> Self {
        Self {
            rq: [ptr::null_mut(); RUN_QUEUE_CAPACITY],
            rq_head: 0,
            rq_len: 0,
            rq_overflow_head: ptr::null_mut(),
            rq_overflow_tail: ptr::null_mut(),
        }
    }

    fn enqueue(&mut self, thread: *mut Thread) {
        unsafe {
            (*thread).next = ptr::null_mut();
        }

        if self.rq_len < RUN_QUEUE_CAPACITY {
            let idx = (self.rq_head + self.rq_len) % RUN_QUEUE_CAPACITY;
            self.rq[idx] = thread;
            self.rq_len += 1;
            return;
        }

        if self.rq_overflow_tail.is_null() {
            self.rq_overflow_head = thread;
            self.rq_overflow_tail = thread;
            return;
        }

        unsafe {
            (*self.rq_overflow_tail).next = thread;
        }
        self.rq_overflow_tail = thread;
    }

    fn refill_from_overflow(&mut self) {
        while self.rq_len < RUN_QUEUE_CAPACITY && !self.rq_overflow_head.is_null() {
            let thread = self.rq_overflow_head;
            unsafe {
                self.rq_overflow_head = (*thread).next;
                if self.rq_overflow_head.is_null() {
                    self.rq_overflow_tail = ptr::null_mut();
                }
                (*thread).next = ptr::null_mut();
            }

            let idx = (self.rq_head + self.rq_len) % RUN_QUEUE_CAPACITY;
            self.rq[idx] = thread;
            self.rq_len += 1;
        }
    }

    fn dequeue(&mut self) -> Option<*mut Thread> {
        if self.rq_len == 0 {
            self.refill_from_overflow();
            if self.rq_len == 0 {
                return None;
            }
        }

        let thread = self.rq[self.rq_head];
        self.rq[self.rq_head] = ptr::null_mut();
        self.rq_head = (self.rq_head + 1) % RUN_QUEUE_CAPACITY;
        self.rq_len -= 1;
        Some(thread)
    }

    fn steal_overflow_one(&mut self) -> Option<*mut Thread> {
        if self.rq_overflow_head.is_null() {
            return None;
        }

        let thread = self.rq_overflow_head;
        unsafe {
            self.rq_overflow_head = (*thread).next;
            if self.rq_overflow_head.is_null() {
                self.rq_overflow_tail = ptr::null_mut();
            }
            (*thread).next = ptr::null_mut();
        }
        Some(thread)
    }

    fn is_empty(&self) -> bool {
        self.rq_len == 0 && self.rq_overflow_head.is_null()
    }

    /// Return approximate number of runnable threads in the queue.
    /// Counts both the ring buffer and overflow list entries.
    fn len(&self) -> u32 {
        let mut count = self.rq_len as u32;
        let mut p = self.rq_overflow_head;
        while !p.is_null() {
            count += 1;
            unsafe {
                p = (*p).next;
            }
        }
        count
    }
}

pub struct Scheduler {
    vcpu_id: usize,
    current: *mut Thread,
    run_queue: SpinLock<RunQueue>,
    next_thread_id: usize,
    scheduler_context: ThreadContext,
    runtime_stack_base: *mut u8,
    boot_context: ThreadContext,
    boot_pending: bool,
    park_requested: bool,
    // --- Metrics counters (published to VcpuControlBlock) ---
    yield_count: u64,
    steal_count: u64,
}

impl Scheduler {
    pub const fn new(vcpu_id: usize) -> Self {
        Self {
            vcpu_id,
            current: ptr::null_mut(),
            run_queue: SpinLock::new(RunQueue::new()),
            next_thread_id: 0,
            scheduler_context: ThreadContext::new(),
            runtime_stack_base: ptr::null_mut(),
            boot_context: ThreadContext::new(),
            boot_pending: false,
            park_requested: false,
            yield_count: 0,
            steal_count: 0,
        }
    }

    fn runtime_stack_layout() -> Result<Layout, ()> {
        Layout::from_size_align(RUNTIME_STACK_SIZE, PAGE_SIZE).map_err(|_| ())
    }

    fn init_runtime_stack(&mut self) -> Result<(), ()> {
        let layout = Self::runtime_stack_layout()?;
        let stack_base = STACK_ALLOCATOR.alloc_stack(layout);
        if stack_base.is_null() {
            return Err(());
        }
        unsafe {
            core::ptr::write_bytes(stack_base, 0, RUNTIME_STACK_SIZE);
        }

        let stack_top = unsafe { stack_base.add(RUNTIME_STACK_SIZE) };
        let trampoline_rsp = (stack_top as u64) - 16;
        let ret_addr_ptr = trampoline_rsp as *mut u64;
        unsafe {
            ptr::write(ret_addr_ptr, scheduler_trampoline as usize as u64);
        }

        self.runtime_stack_base = stack_base;
        get_percpu().runtime_stack_top = stack_top;
        self.scheduler_context = ThreadContext {
            rsp: trampoline_rsp,
            rbx: 0,
            rbp: 0,
            r12: 0,
            r13: 0,
            r14: 0,
            r15: 0,
            rip: scheduler_entry_wrapper as usize as u64,
        };
        Ok(())
    }

    pub fn enqueue(&mut self, thread: *mut Thread) {
        self.run_queue.lock().enqueue(thread);
        self.publish_metrics();
    }

    pub fn dequeue(&mut self) -> Option<*mut Thread> {
        let result = self.run_queue.lock().dequeue();
        self.publish_metrics();
        result
    }

    fn push_free_thread(&mut self, thread: *mut Thread) {
        let percpu = get_percpu();
        unsafe {
            (*thread).next = percpu.free_list;
            percpu.free_list = thread;
        }
    }

    fn get_or_create_thread(&mut self) -> Result<*mut Thread, ()> {
        let percpu = get_percpu();

        if !percpu.free_list.is_null() {
            let thread = percpu.free_list;
            unsafe {
                percpu.free_list = (*thread).next;
                (*thread).next = ptr::null_mut();
                (*thread).done.store(false, Ordering::Release);
                (*thread).state = ThreadState::Dead;
            }
            percpu.thread_count += 1;
            return Ok(thread);
        }

        let stack_layout = Layout::from_size_align(THREAD_STACK_SIZE, PAGE_SIZE).map_err(|_| ())?;
        let stack_base = STACK_ALLOCATOR.alloc_stack(stack_layout);
        if stack_base.is_null() {
            return Err(());
        }
        unsafe {
            core::ptr::write_bytes(stack_base, 0, THREAD_STACK_SIZE);
        }

        unsafe {
            crate::allocator::set_page_not_present(stack_base as usize)?;
        }

        let thread = Box::new(Thread {
            id: self.next_thread_id,
            context: ThreadContext::new(),
            state: ThreadState::Dead,
            stack_base,
            stack_size: THREAD_STACK_SIZE,
            done: AtomicBool::new(false),
            next: ptr::null_mut(),
        });
        self.next_thread_id += 1;
        percpu.thread_count += 1;
        Ok(Box::into_raw(thread))
    }

    fn control_block_ptr(&self) -> *mut hyperflux_common::VcpuControlBlock {
        get_percpu().control_block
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

    /// Publish scheduler metrics to the shared VcpuControlBlock.
    /// These are read by the host VMM (Fluxion) for core reallocation decisions.
    fn publish_metrics(&self) {
        let block = self.control_block_ptr();
        let depth = self.run_queue.lock().len();
        unsafe {
            ptr::write_volatile(&mut (*block).runqueue_depth, depth);
            // Queue delay is owned by the guest, but live publication is not
            // wired yet. Keep the field explicitly zeroed until then.
            ptr::write_volatile(&mut (*block).queue_delay_ns, 0);
            ptr::write_volatile(&mut (*block).yield_count, self.yield_count);
            ptr::write_volatile(&mut (*block).steal_count, self.steal_count);
        }
    }

    pub fn check_idle(&self) -> bool {
        self.run_queue.lock().is_empty() && self.current.is_null() && !self.boot_pending
    }

    pub fn voluntary_yield(&mut self) {
        self.yield_count += 1;
        self.publish_metrics();
        self.write_status(ControlStatus::Yield);
        unsafe { asm!("hlt") };

        if let Some(cmd) = self.poll_control_plane()
            && cmd == ControlCommand::Activate
        {
            self.write_status(ControlStatus::Running);
        }
    }

    pub fn enter_parking(&mut self) {
        // Invariant: only ACK park if there is no runnable work on this vCPU
        // and no work can be stolen from other vCPUs. If work exists, decline
        // and let the host timeout and cancel the reallocation.
        let rq_empty = self.run_queue.lock().is_empty();
        if !rq_empty {
            // Work is queued — not safe to park. Host will timeout and cancel.
            self.park_requested = false;
            return;
        }

        // Check work-stealing: if another vCPU has overflow work we could take,
        // declining to park ensures that work has a chance to run.
        if let Some(stolen) = self.steal_one() {
            // Re-enqueue the stolen thread so it isn't lost, then decline to park.
            self.run_queue.lock().enqueue(stolen);
            self.steal_count += 1;
            self.publish_metrics();
            self.park_requested = false;
            return;
        }

        // Double-check: runqueue is empty and nothing to steal — safe to ACK.
        if !self.run_queue.lock().is_empty() {
            // New work arrived between the first check and now — decline.
            self.park_requested = false;
            return;
        }

        self.write_status(ControlStatus::ParkAck);

        loop {
            unsafe { asm!("hlt") };

            if let Some(cmd) = self.poll_control_plane()
                && cmd == ControlCommand::Activate
            {
                self.park_requested = false;
                self.write_status(ControlStatus::Running);
                return;
            }
        }
    }

    fn handle_control_plane(&mut self) {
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
    }

    fn enter_scheduler_from_boot(&mut self, return_to_boot: bool) {
        self.boot_pending = return_to_boot;
        self.write_status(ControlStatus::Running);
        unsafe {
            let from = &mut self.boot_context as *mut ThreadContext;
            let to = &self.scheduler_context as *const ThreadContext;
            crate::context::context_switch(from, to);
        }
    }

    fn try_steal_from(&self, victim_id: usize) -> Option<*mut Thread> {
        let victim_ptr = SCHEDULERS[victim_id].load(Ordering::SeqCst);
        if victim_ptr.is_null() {
            return None;
        }

        let victim = unsafe { &*victim_ptr };
        victim.scheduler.run_queue.lock().steal_overflow_one()
    }

    fn steal_one(&self) -> Option<*mut Thread> {
        if MAX_SUPPORTED_VCPUS <= 1 {
            return None;
        }

        let self_vcpu = this_vcpu_id();

        let lo: u32;
        let hi: u32;
        unsafe { asm!("rdtsc", out("eax") lo, out("edx") hi) };
        let seed = ((hi as u64) << 32) | lo as u64;
        let mut start = (seed as usize) % MAX_SUPPORTED_VCPUS;
        if start == self_vcpu {
            start = (start + 1) % MAX_SUPPORTED_VCPUS;
        }

        for offset in 0..(MAX_SUPPORTED_VCPUS - 1) {
            let victim_id = (start + offset) % MAX_SUPPORTED_VCPUS;
            if victim_id == self_vcpu {
                continue;
            }

            if let Some(thread) = self.try_steal_from(victim_id) {
                return Some(thread);
            }
        }

        None
    }

    pub fn scheduler_loop(&mut self) -> ! {
        loop {
            self.handle_control_plane();

            if self.park_requested {
                self.enter_parking();
                continue;
            }

            if let Some(next) = self.dequeue() {
                self.current = next;
                self.write_status(ControlStatus::Running);

                unsafe {
                    (*next).state = ThreadState::Running;
                    let from = &mut self.scheduler_context as *mut ThreadContext;
                    let to = &(*next).context as *const ThreadContext;
                    crate::context::context_switch(from, to);
                }

                if !self.current.is_null() {
                    let current = self.current;
                    self.current = ptr::null_mut();

                    unsafe {
                        if (*current).state == ThreadState::Dead {
                            let percpu = get_percpu();
                            percpu.thread_count = percpu.thread_count.saturating_sub(1);
                            self.push_free_thread(current);
                        }
                    }
                }

                continue;
            }

            if let Some(stolen) = self.steal_one() {
                self.steal_count += 1;
                self.enqueue(stolen);
                continue;
            }

            if self.boot_pending {
                self.boot_pending = false;
                unsafe {
                    let from = &mut self.scheduler_context as *mut ThreadContext;
                    let to = &self.boot_context as *const ThreadContext;
                    crate::context::context_switch(from, to);
                }
                continue;
            }

            self.voluntary_yield();
        }
    }

    pub fn schedule(&mut self) {
        self.enter_scheduler_from_boot(false);
    }

    pub fn yield_current(&mut self) {
        if !self.current.is_null() {
            let current = self.current;

            unsafe {
                (*current).state = ThreadState::Ready;
            }
            self.enqueue(current);
            self.current = ptr::null_mut();

            unsafe {
                let from = &mut (*current).context as *mut ThreadContext;
                let to = &self.scheduler_context as *const ThreadContext;
                crate::context::context_switch(from, to);
            }
            return;
        }

        self.enter_scheduler_from_boot(true);
    }
}

static SCHEDULERS: [AtomicPtr<PerVcpu>; MAX_SUPPORTED_VCPUS] =
    [const { AtomicPtr::new(ptr::null_mut()) }; MAX_SUPPORTED_VCPUS];

fn scheduler_trampoline() -> ! {
    loop {
        unsafe { asm!("hlt") }
    }
}

extern "C" fn scheduler_entry_wrapper() -> ! {
    let percpu = get_percpu();
    percpu.scheduler.scheduler_loop()
}

pub fn init_scheduler(vcpu_id: usize) {
    if vcpu_id >= MAX_SUPPORTED_VCPUS {
        return;
    }

    let control_block = (CONTROL_PLANE_BASE + (vcpu_id as u64 * CONTROL_BLOCK_SIZE as u64))
        as *mut hyperflux_common::VcpuControlBlock;
    let percpu_ptr = init_percpu(vcpu_id, control_block);
    SCHEDULERS[vcpu_id].store(percpu_ptr, Ordering::SeqCst);

    let percpu = get_percpu();
    percpu
        .scheduler
        .init_runtime_stack()
        .expect("failed to allocate scheduler runtime stack");
}

pub fn get_scheduler(vcpu_id: usize) -> &'static mut Scheduler {
    let ptr = SCHEDULERS[vcpu_id].load(Ordering::SeqCst);
    assert!(!ptr.is_null(), "scheduler {} not initialized", vcpu_id);
    unsafe { &mut (*ptr).scheduler }
}

pub fn yield_now() {
    get_percpu().scheduler.yield_current();
}

fn thread_trampoline() -> ! {
    loop {
        unsafe { asm!("hlt") }
    }
}

pub fn spawn(entry: fn()) -> Result<JoinHandle, ()> {
    let vcpu_id = this_vcpu_id();
    if vcpu_id >= MAX_SUPPORTED_VCPUS {
        return Err(());
    }

    let sched = &mut get_percpu().scheduler;
    let thread = sched.get_or_create_thread()?;

    unsafe {
        let stack_top = (*thread).stack_base.add((*thread).stack_size);
        let trampoline_addr = thread_trampoline as usize as u64;
        let entry_addr = entry as usize as u64;

        let rsp = (stack_top as u64) - 16;
        let ret_addr_ptr = rsp as *mut u64;
        ptr::write(ret_addr_ptr, trampoline_addr);

        (*thread).context = ThreadContext {
            rsp,
            rbx: 0,
            rbp: 0,
            r12: entry_addr,
            r13: 0,
            r14: 0,
            r15: 0,
            rip: thread_entry_wrapper as usize as u64,
        };
        (*thread).state = ThreadState::Ready;
        (*thread).done.store(false, Ordering::Release);
        (*thread).next = ptr::null_mut();
    }

    sched.enqueue(thread);
    let done_flag = unsafe { &(*thread).done as *const AtomicBool };
    Ok(JoinHandle::new(done_flag))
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
    this_vcpu_id()
}

/// Spawn a closure-based thread.
///
/// IMPORTANT: Uses double-boxing (`Box<Box<dyn FnOnce()>>`) because `Box<dyn FnOnce()>`
/// is a fat pointer (16 bytes) that won't fit in a single u64 register. The double-box
/// produces a thin pointer (8 bytes) that can be stored in r12.
pub fn spawn_closure(f: Box<dyn FnOnce()>) -> Result<JoinHandle, ()> {
    let vcpu_id = this_vcpu_id();
    if vcpu_id >= MAX_SUPPORTED_VCPUS {
        return Err(());
    }

    let sched = &mut get_percpu().scheduler;
    let thread = sched.get_or_create_thread()?;

    unsafe {
        let stack_top = (*thread).stack_base.add((*thread).stack_size);
        let trampoline_addr = thread_trampoline as usize as u64;

        // Double-box to get a thin pointer: Box<Box<dyn FnOnce()>>
        let double_boxed = Box::new(f);
        let closure_ptr = Box::into_raw(double_boxed) as u64;

        let rsp = (stack_top as u64) - 16;
        let ret_addr_ptr = rsp as *mut u64;
        ptr::write(ret_addr_ptr, trampoline_addr);

        (*thread).context = ThreadContext {
            rsp,
            rbx: 0,
            rbp: 0,
            r12: closure_ptr,
            r13: 0,
            r14: 0,
            r15: 0,
            rip: closure_entry_wrapper as usize as u64,
        };
        (*thread).state = ThreadState::Ready;
        (*thread).done.store(false, Ordering::Release);
        (*thread).next = ptr::null_mut();
    }

    sched.enqueue(thread);
    let done_flag = unsafe { &(*thread).done as *const AtomicBool };
    Ok(JoinHandle::new(done_flag))
}

extern "C" fn closure_entry_wrapper() {
    unsafe {
        // Read the double-boxed closure pointer from r12
        let closure_ptr: u64;
        asm!("mov {}, r12", out(reg) closure_ptr);

        // Reconstruct the Box<Box<dyn FnOnce()>> from the raw pointer
        let double_boxed: Box<Box<dyn FnOnce()>> =
            Box::from_raw(closure_ptr as *mut Box<dyn FnOnce()>);

        // Call the inner closure
        (*double_boxed)();

        // Drop happens automatically when double_boxed goes out of scope
        // (though with bump allocator, this is a no-op)

        mark_current_thread_dead();
    }

    loop {
        unsafe { asm!("hlt") }
    }
}

unsafe fn mark_current_thread_dead() {
    let sched = &mut get_percpu().scheduler;

    if !sched.current.is_null() {
        let current = sched.current;

        unsafe {
            (*current).done.store(true, Ordering::Release);
            (*current).state = ThreadState::Dead;
        }

        unsafe {
            let to = &sched.scheduler_context as *const ThreadContext;
            crate::context::context_switch_nosave(to);
        }
    }

    loop {
        unsafe { asm!("hlt") }
    }
}
