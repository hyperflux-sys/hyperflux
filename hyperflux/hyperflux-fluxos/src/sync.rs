use core::mem::{ManuallyDrop, MaybeUninit};
use core::cell::UnsafeCell;
use core::ops::{Deref, DerefMut};
use core::sync::atomic::{AtomicBool, AtomicU8, Ordering};
use core::time::Duration;

#[repr(C)]
pub(crate) struct SpinLock<T> {
    locked: AtomicBool,
    data: UnsafeCell<T>,
}

unsafe impl<T: Send> Send for SpinLock<T> {}
unsafe impl<T: Send> Sync for SpinLock<T> {}

impl<T> SpinLock<T> {
    pub const fn new(value: T) -> Self {
        Self {
            locked: AtomicBool::new(false),
            data: UnsafeCell::new(value),
        }
    }

    pub fn lock(&self) -> SpinLockGuard<'_, T> {
        loop {
            crate::interrupts::local_irq_disable();
            if self
                .locked
                .compare_exchange(false, true, Ordering::Acquire, Ordering::Relaxed)
                .is_ok()
            {
                crate::percpu::preempt_disable();
                crate::interrupts::local_irq_enable();
                return SpinLockGuard { lock: self };
            }
            crate::interrupts::local_irq_enable();
            while self.locked.load(Ordering::Relaxed) {
                core::hint::spin_loop();
            }
        }
    }

    pub fn try_lock(&self) -> Option<SpinLockGuard<'_, T>> {
        crate::interrupts::local_irq_disable();
        if self
            .locked
            .compare_exchange(false, true, Ordering::Acquire, Ordering::Relaxed)
            .is_ok()
        {
            crate::percpu::preempt_disable();
            crate::interrupts::local_irq_enable();
            Some(SpinLockGuard { lock: self })
        } else {
            crate::interrupts::local_irq_enable();
            None
        }
    }

    #[allow(dead_code)]
    pub fn is_locked(&self) -> bool {
        self.locked.load(Ordering::Relaxed)
    }

    #[allow(dead_code)]
    pub unsafe fn force_unlock(&self) {
        self.locked.store(false, Ordering::Release);
    }
}

pub(crate) struct SpinLockGuard<'a, T> {
    lock: &'a SpinLock<T>,
}

impl<T> Deref for SpinLockGuard<'_, T> {
    type Target = T;

    fn deref(&self) -> &Self::Target {
        unsafe { &*self.lock.data.get() }
    }
}

impl<T> DerefMut for SpinLockGuard<'_, T> {
    fn deref_mut(&mut self) -> &mut Self::Target {
        unsafe { &mut *self.lock.data.get() }
    }
}

impl<T> Drop for SpinLockGuard<'_, T> {
    fn drop(&mut self) {
        crate::interrupts::local_irq_disable();
        self.lock.locked.store(false, Ordering::Release);
        crate::interrupts::local_irq_enable();
        crate::percpu::preempt_enable();
    }
}

#[repr(C)]
pub(crate) struct RawSpinLock {
    locked: AtomicBool,
}

impl RawSpinLock {
    pub const fn new() -> Self {
        Self {
            locked: AtomicBool::new(false),
        }
    }

    pub fn lock(&self) {
        loop {
            crate::interrupts::local_irq_disable();
            if self
                .locked
                .compare_exchange(false, true, Ordering::Acquire, Ordering::Relaxed)
                .is_ok()
            {
                crate::percpu::preempt_disable();
                crate::interrupts::local_irq_enable();
                return;
            }
            crate::interrupts::local_irq_enable();
            while self.locked.load(Ordering::Relaxed) {
                core::hint::spin_loop();
            }
        }
    }

    pub fn unlock(&self) {
        crate::interrupts::local_irq_disable();
        self.locked.store(false, Ordering::Release);
        crate::interrupts::local_irq_enable();
        crate::percpu::preempt_enable();
    }

    #[allow(dead_code)]
    pub fn try_lock(&self) -> bool {
        crate::interrupts::local_irq_disable();
        let acquired = self
            .locked
            .compare_exchange(false, true, Ordering::Acquire, Ordering::Relaxed)
            .is_ok();
        if acquired {
            crate::percpu::preempt_disable();
        }
        crate::interrupts::local_irq_enable();
        acquired
    }
}

impl Default for RawSpinLock {
    fn default() -> Self {
        Self::new()
    }
}

#[derive(Default)]
struct WaitQueueState {
    head: *mut crate::thread::Thread,
    tail: *mut crate::thread::Thread,
}

unsafe impl Send for WaitQueueState {}

fn push_waiter(state: &mut WaitQueueState, thread: *mut crate::thread::Thread) {
    unsafe {
        (*thread).next = core::ptr::null_mut();
    }
    if state.tail.is_null() {
        state.head = thread;
        state.tail = thread;
        return;
    }

    unsafe {
        (*state.tail).next = thread;
    }
    state.tail = thread;
}

fn pop_waiter(state: &mut WaitQueueState) -> *mut crate::thread::Thread {
    if state.head.is_null() {
        return core::ptr::null_mut();
    }

    let thread = state.head;
    unsafe {
        state.head = (*thread).next;
        if state.head.is_null() {
            state.tail = core::ptr::null_mut();
        }
        (*thread).next = core::ptr::null_mut();
    }
    thread
}

pub struct WaitTimeoutResult {
    timed_out: bool,
}

impl WaitTimeoutResult {
    pub fn timed_out(&self) -> bool {
        self.timed_out
    }
}

pub struct WaitQueue {
    waiters: SpinLock<WaitQueueState>,
}

impl WaitQueue {
    pub const fn new() -> Self {
        Self {
            waiters: SpinLock::new(WaitQueueState {
                head: core::ptr::null_mut(),
                tail: core::ptr::null_mut(),
            }),
        }
    }

    pub fn wait(&self) {
        let current = crate::sched::current_thread_ptr();
        assert!(!current.is_null(), "WaitQueue::wait() requires a running guest thread");

        {
            let mut waiters = self.waiters.lock();
            unsafe {
                if (*current).consume_park_permit() {
                    return;
                }
                (*current).set_wait_queue_waiting(true);
            }
            push_waiter(&mut waiters, current);
        }

        let _ = crate::sched::park_current(None);
        unsafe {
            (*current).set_wait_queue_waiting(false);
        }
    }

    pub fn wait_timeout(&self, timeout: Duration) -> WaitTimeoutResult {
        let current = crate::sched::current_thread_ptr();
        assert!(
            !current.is_null(),
            "WaitQueue::wait_timeout() requires a running guest thread"
        );

        {
            let mut waiters = self.waiters.lock();
            unsafe {
                if (*current).consume_park_permit() {
                    return WaitTimeoutResult { timed_out: false };
                }
                (*current).set_wait_queue_waiting(true);
            }
            push_waiter(&mut waiters, current);
        }

        let result = WaitTimeoutResult {
            timed_out: crate::sched::park_current(Some(timeout)),
        };
        unsafe {
            (*current).set_wait_queue_waiting(false);
        }
        result
    }

    pub fn wake_one(&self) -> bool {
        loop {
            let waiter = {
                let mut waiters = self.waiters.lock();
                pop_waiter(&mut waiters)
            };
            if waiter.is_null() {
                return false;
            }
            let registered = unsafe { (*waiter).take_wait_queue_waiting() };
            if !registered {
                continue;
            }
            if crate::sched::unpark_thread(waiter) {
                return true;
            }
        }
    }

    pub fn wake_all(&self) -> usize {
        let mut woken = 0;
        loop {
            if !self.wake_one() {
                return woken;
            }
            woken += 1;
        }
    }
}

impl Default for WaitQueue {
    fn default() -> Self {
        Self::new()
    }
}

pub struct Mutex<T> {
    locked: AtomicBool,
    waiters: WaitQueue,
    data: UnsafeCell<T>,
}

unsafe impl<T: Send> Send for Mutex<T> {}
unsafe impl<T: Send> Sync for Mutex<T> {}

impl<T> Mutex<T> {
    pub const fn new(value: T) -> Self {
        Self {
            locked: AtomicBool::new(false),
            waiters: WaitQueue::new(),
            data: UnsafeCell::new(value),
        }
    }

    pub fn lock(&self) -> MutexGuard<'_, T> {
        loop {
            if self
                .locked
                .compare_exchange(false, true, Ordering::Acquire, Ordering::Relaxed)
                .is_ok()
            {
                return MutexGuard { mutex: self };
            }

            let current = crate::sched::current_thread_ptr();
            assert!(!current.is_null(), "Mutex::lock() requires a running guest thread");
            {
                let mut waiters = self.waiters.waiters.lock();
                if self
                    .locked
                    .compare_exchange(false, true, Ordering::Acquire, Ordering::Relaxed)
                    .is_ok()
                {
                    return MutexGuard { mutex: self };
                }

                unsafe {
                    if (*current).consume_park_permit() {
                        continue;
                    }
                    (*current).set_wait_queue_waiting(true);
                }
                push_waiter(&mut waiters, current);
            }

            let _ = crate::sched::park_current(None);
            unsafe {
                (*current).set_wait_queue_waiting(false);
            }
        }
    }

    pub fn try_lock(&self) -> Option<MutexGuard<'_, T>> {
        self.locked
            .compare_exchange(false, true, Ordering::Acquire, Ordering::Relaxed)
            .ok()
            .map(|_| MutexGuard { mutex: self })
    }

    fn unlock(&self) {
        self.locked.store(false, Ordering::Release);
        let _ = self.waiters.wake_one();
    }
}

pub struct MutexGuard<'a, T> {
    mutex: &'a Mutex<T>,
}

impl<T> Deref for MutexGuard<'_, T> {
    type Target = T;

    fn deref(&self) -> &Self::Target {
        unsafe { &*self.mutex.data.get() }
    }
}

impl<T> DerefMut for MutexGuard<'_, T> {
    fn deref_mut(&mut self) -> &mut Self::Target {
        unsafe { &mut *self.mutex.data.get() }
    }
}

impl<T> Drop for MutexGuard<'_, T> {
    fn drop(&mut self) {
        self.mutex.unlock();
    }
}

pub struct Condvar {
    waiters: WaitQueue,
}

impl Condvar {
    pub const fn new() -> Self {
        Self {
            waiters: WaitQueue::new(),
        }
    }

    pub fn wait<'a, T>(&self, guard: MutexGuard<'a, T>) -> MutexGuard<'a, T> {
        let mutex = guard.mutex;
        let current = crate::sched::current_thread_ptr();
        assert!(!current.is_null(), "Condvar::wait() requires a running guest thread");

        let _guard = ManuallyDrop::new(guard);
        {
            let mut waiters = self.waiters.waiters.lock();
            mutex.unlock();
            unsafe {
                if !(*current).consume_park_permit() {
                    (*current).set_wait_queue_waiting(true);
                    push_waiter(&mut waiters, current);
                }
            }
        }

        let _ = crate::sched::park_current(None);
        unsafe {
            (*current).set_wait_queue_waiting(false);
        }
        mutex.lock()
    }

    pub fn wait_timeout<'a, T>(
        &self,
        guard: MutexGuard<'a, T>,
        timeout: Duration,
    ) -> (MutexGuard<'a, T>, WaitTimeoutResult) {
        let mutex = guard.mutex;
        let current = crate::sched::current_thread_ptr();
        assert!(
            !current.is_null(),
            "Condvar::wait_timeout() requires a running guest thread"
        );

        let _guard = ManuallyDrop::new(guard);
        {
            let mut waiters = self.waiters.waiters.lock();
            mutex.unlock();
            unsafe {
                if !(*current).consume_park_permit() {
                    (*current).set_wait_queue_waiting(true);
                    push_waiter(&mut waiters, current);
                }
            }
        }

        let timed_out = crate::sched::park_current(Some(timeout));
        unsafe {
            (*current).set_wait_queue_waiting(false);
        }
        (mutex.lock(), WaitTimeoutResult { timed_out })
    }

    pub fn notify_one(&self) -> bool {
        self.waiters.wake_one()
    }

    pub fn notify_all(&self) -> usize {
        self.waiters.wake_all()
    }
}

impl Default for Condvar {
    fn default() -> Self {
        Self::new()
    }
}

pub struct Notify {
    state: Mutex<usize>,
    condvar: Condvar,
}

impl Notify {
    pub const fn new() -> Self {
        Self {
            state: Mutex::new(0),
            condvar: Condvar::new(),
        }
    }

    pub fn wait(&self) {
        let mut state = self.state.lock();
        while *state == 0 {
            state = self.condvar.wait(state);
        }
        *state -= 1;
    }

    pub fn wait_timeout(&self, timeout: Duration) -> WaitTimeoutResult {
        let mut state = self.state.lock();
        while *state == 0 {
            let (next_state, result) = self.condvar.wait_timeout(state, timeout);
            state = next_state;
            if result.timed_out() && *state == 0 {
                return result;
            }
        }
        *state -= 1;
        WaitTimeoutResult { timed_out: false }
    }

    pub fn notify_one(&self) {
        let mut state = self.state.lock();
        *state = state.saturating_add(1);
        self.condvar.notify_one();
    }

    pub fn notify_all(&self) {
        let mut state = self.state.lock();
        *state = usize::MAX / 2;
        self.condvar.notify_all();
    }
}

impl Default for Notify {
    fn default() -> Self {
        Self::new()
    }
}

struct BarrierState {
    arrived: usize,
    generation: usize,
}

pub struct BarrierWaitResult {
    is_leader: bool,
}

impl BarrierWaitResult {
    pub fn is_leader(&self) -> bool {
        self.is_leader
    }
}

pub struct Barrier {
    target: usize,
    state: Mutex<BarrierState>,
    condvar: Condvar,
}

impl Barrier {
    pub const fn new(target: usize) -> Self {
        Self {
            target,
            state: Mutex::new(BarrierState {
                arrived: 0,
                generation: 0,
            }),
            condvar: Condvar::new(),
        }
    }

    pub fn wait(&self) -> BarrierWaitResult {
        let mut state = self.state.lock();
        let generation = state.generation;
        state.arrived += 1;
        if state.arrived == self.target {
            state.arrived = 0;
            state.generation += 1;
            self.condvar.notify_all();
            return BarrierWaitResult { is_leader: true };
        }

        while state.generation == generation {
            state = self.condvar.wait(state);
        }
        BarrierWaitResult { is_leader: false }
    }
}

struct SemaphoreState {
    permits: usize,
}

pub struct Semaphore {
    state: Mutex<SemaphoreState>,
    condvar: Condvar,
}

impl Semaphore {
    pub const fn new(permits: usize) -> Self {
        Self {
            state: Mutex::new(SemaphoreState { permits }),
            condvar: Condvar::new(),
        }
    }

    pub fn acquire(&self) {
        let mut state = self.state.lock();
        while state.permits == 0 {
            state = self.condvar.wait(state);
        }
        state.permits -= 1;
    }

    pub fn acquire_timeout(&self, timeout: Duration) -> WaitTimeoutResult {
        let mut state = self.state.lock();
        while state.permits == 0 {
            let (next_state, result) = self.condvar.wait_timeout(state, timeout);
            state = next_state;
            if result.timed_out() && state.permits == 0 {
                return result;
            }
        }
        state.permits -= 1;
        WaitTimeoutResult { timed_out: false }
    }

    pub fn release(&self) {
        let mut state = self.state.lock();
        state.permits = state.permits.saturating_add(1);
        self.condvar.notify_one();
    }
}

pub struct Once<T> {
    state: AtomicU8,
    waiters: WaitQueue,
    value: UnsafeCell<MaybeUninit<T>>,
}

unsafe impl<T: Send + Sync> Send for Once<T> {}
unsafe impl<T: Send + Sync> Sync for Once<T> {}

impl<T> Once<T> {
    pub const fn new() -> Self {
        Self {
            state: AtomicU8::new(0),
            waiters: WaitQueue::new(),
            value: UnsafeCell::new(MaybeUninit::uninit()),
        }
    }

    pub fn get_or_init<F>(&self, init: F) -> &T
    where
        F: FnOnce() -> T,
    {
        loop {
            match self.state.load(Ordering::Acquire) {
                2 => return unsafe { (&*self.value.get()).assume_init_ref() },
                0 => {
                    if self
                        .state
                        .compare_exchange(0, 1, Ordering::AcqRel, Ordering::Acquire)
                        .is_ok()
                    {
                        unsafe { (*self.value.get()).write(init()) };
                        self.state.store(2, Ordering::Release);
                        self.waiters.wake_all();
                        return unsafe { (&*self.value.get()).assume_init_ref() };
                    }
                }
                _ => self.waiters.wait(),
            }
        }
    }
}

pub mod mpsc {
    use super::{Condvar, Mutex};
    use alloc::collections::VecDeque;
    use alloc::sync::Arc;

    struct Inner<T> {
        queue: Mutex<VecDeque<T>>,
        ready: Condvar,
    }

    pub struct Sender<T> {
        inner: Arc<Inner<T>>,
    }

    impl<T> Clone for Sender<T> {
        fn clone(&self) -> Self {
            Self {
                inner: self.inner.clone(),
            }
        }
    }

    pub struct Receiver<T> {
        inner: Arc<Inner<T>>,
    }

    pub fn channel<T>() -> (Sender<T>, Receiver<T>) {
        let inner = Arc::new(Inner {
            queue: Mutex::new(VecDeque::new()),
            ready: Condvar::new(),
        });
        (
            Sender {
                inner: inner.clone(),
            },
            Receiver { inner },
        )
    }

    impl<T> Sender<T> {
        pub fn send(&self, value: T) {
            let mut queue = self.inner.queue.lock();
            queue.push_back(value);
            self.inner.ready.notify_one();
        }
    }

    impl<T> Receiver<T> {
        pub fn recv(&self) -> T {
            let mut queue = self.inner.queue.lock();
            loop {
                if let Some(value) = queue.pop_front() {
                    return value;
                }
                queue = self.inner.ready.wait(queue);
            }
        }

        pub fn try_recv(&self) -> Option<T> {
            self.inner.queue.lock().pop_front()
        }
    }
}

pub mod oneshot {
    use super::{Condvar, Mutex, WaitTimeoutResult};
    use alloc::sync::Arc;
    use core::time::Duration;

    struct Inner<T> {
        value: Mutex<Option<T>>,
        ready: Condvar,
    }

    pub struct Sender<T> {
        inner: Arc<Inner<T>>,
    }

    pub struct Receiver<T> {
        inner: Arc<Inner<T>>,
    }

    pub fn channel<T>() -> (Sender<T>, Receiver<T>) {
        let inner = Arc::new(Inner {
            value: Mutex::new(None),
            ready: Condvar::new(),
        });
        (
            Sender {
                inner: inner.clone(),
            },
            Receiver { inner },
        )
    }

    impl<T> Sender<T> {
        pub fn send(self, value: T) {
            let mut slot = self.inner.value.lock();
            *slot = Some(value);
            self.inner.ready.notify_one();
        }
    }

    impl<T> Receiver<T> {
        pub fn recv(self) -> T {
            let mut slot = self.inner.value.lock();
            loop {
                if let Some(value) = slot.take() {
                    return value;
                }
                slot = self.inner.ready.wait(slot);
            }
        }

        pub fn recv_timeout(self, timeout: Duration) -> Result<T, WaitTimeoutResult> {
            let mut slot = self.inner.value.lock();
            loop {
                if let Some(value) = slot.take() {
                    return Ok(value);
                }
                let (next_slot, result) = self.inner.ready.wait_timeout(slot, timeout);
                slot = next_slot;
                if result.timed_out() && slot.is_none() {
                    return Err(result);
                }
            }
        }
    }
}
