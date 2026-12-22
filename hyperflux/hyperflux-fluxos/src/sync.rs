use core::cell::UnsafeCell;
use core::mem::{ManuallyDrop, MaybeUninit};
use core::ops::{Deref, DerefMut};
use core::ptr;
use core::sync::atomic::{AtomicBool, AtomicU8, AtomicUsize, Ordering};
use core::time::Duration;

use alloc::sync::Arc;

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

    #[allow(dead_code)]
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

    /// Runs `f` with the lock held and local IRQs off, then puts the IRQ state
    /// back. `lock()` turns IRQs on once it holds the lock and may service a
    /// deferred preemption when it is released, so a caller that has to keep
    /// IRQs off uses this. Keep `f` short.
    pub fn with_irqs_off<R>(&self, f: impl FnOnce(&mut T) -> R) -> R {
        let irqs_were_on = crate::interrupts::local_irq_save();
        while self
            .locked
            .compare_exchange(false, true, Ordering::Acquire, Ordering::Relaxed)
            .is_err()
        {
            while self.locked.load(Ordering::Relaxed) {
                core::hint::spin_loop();
            }
        }
        let result = f(unsafe { &mut *self.data.get() });
        self.locked.store(false, Ordering::Release);
        if irqs_were_on {
            crate::interrupts::local_irq_enable();
        }
        result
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
        crate::percpu::preempt_enable();
        crate::interrupts::local_irq_enable();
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

    #[allow(dead_code)]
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

    #[allow(dead_code)]
    pub fn unlock(&self) {
        crate::interrupts::local_irq_disable();
        self.locked.store(false, Ordering::Release);
        crate::percpu::preempt_enable();
        crate::interrupts::local_irq_enable();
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
struct CancelWaiterState {
    head: *mut crate::thread::Thread,
    tail: *mut crate::thread::Thread,
}

unsafe impl Send for CancelWaiterState {}

fn push_cancel_waiter(state: &mut CancelWaiterState, thread: *mut crate::thread::Thread) {
    unsafe {
        (*thread).cancel_next = ptr::null_mut();
    }
    if state.tail.is_null() {
        state.head = thread;
        state.tail = thread;
        return;
    }

    unsafe {
        (*state.tail).cancel_next = thread;
    }
    state.tail = thread;
}

fn pop_cancel_waiter(state: &mut CancelWaiterState) -> *mut crate::thread::Thread {
    if state.head.is_null() {
        return ptr::null_mut();
    }

    let thread = state.head;
    unsafe {
        state.head = (*thread).cancel_next;
        if state.head.is_null() {
            state.tail = ptr::null_mut();
        }
        (*thread).cancel_next = ptr::null_mut();
    }
    thread
}

fn remove_cancel_waiter(state: &mut CancelWaiterState, thread: *mut crate::thread::Thread) -> bool {
    let mut prev: *mut crate::thread::Thread = ptr::null_mut();
    let mut current = state.head;

    while !current.is_null() {
        let next = unsafe { (*current).cancel_next };
        if current == thread {
            if prev.is_null() {
                state.head = next;
            } else {
                unsafe {
                    (*prev).cancel_next = next;
                }
            }
            if state.tail == current {
                state.tail = prev;
            }
            unsafe {
                (*current).cancel_next = ptr::null_mut();
            }
            return true;
        }
        prev = current;
        current = next;
    }

    false
}

struct CancellationState {
    cancelled: AtomicBool,
    waiters: SpinLock<CancelWaiterState>,
}

static SHUTDOWN_TOKEN_STATE: CancellationState = CancellationState {
    cancelled: AtomicBool::new(false),
    waiters: SpinLock::new(CancelWaiterState {
        head: ptr::null_mut(),
        tail: ptr::null_mut(),
    }),
};

enum CancellationTokenInner {
    Owned(Arc<CancellationState>),
    Static(&'static CancellationState),
}

pub struct CancellationToken {
    inner: CancellationTokenInner,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Cancelled;

impl CancellationToken {
    pub fn new() -> Self {
        Self {
            inner: CancellationTokenInner::Owned(Arc::new(CancellationState {
                cancelled: AtomicBool::new(false),
                waiters: SpinLock::new(CancelWaiterState::default()),
            })),
        }
    }

    fn state(&self) -> &CancellationState {
        match &self.inner {
            CancellationTokenInner::Owned(inner) => inner.as_ref(),
            CancellationTokenInner::Static(inner) => inner,
        }
    }

    pub fn cancel(&self) -> bool {
        let state = self.state();
        if state.cancelled.swap(true, Ordering::AcqRel) {
            return false;
        }

        loop {
            let waiter = {
                let mut waiters = state.waiters.lock();
                pop_cancel_waiter(&mut waiters)
            };
            if waiter.is_null() {
                return true;
            }
            let registered = unsafe { (*waiter).take_cancel_waiting() };
            if !registered {
                continue;
            }
            let _ = crate::sched::unpark_thread(waiter);
        }
    }

    pub fn is_cancelled(&self) -> bool {
        self.state().cancelled.load(Ordering::Acquire)
    }

    pub(crate) fn register_waiter(&self, thread: *mut crate::thread::Thread) -> bool {
        if thread.is_null() || self.is_cancelled() {
            return false;
        }

        let state = self.state();
        let mut waiters = state.waiters.lock();
        if self.is_cancelled() {
            return false;
        }
        unsafe {
            (*thread).set_cancel_waiting(true);
        }
        push_cancel_waiter(&mut waiters, thread);
        true
    }

    pub(crate) fn unregister_waiter(&self, thread: *mut crate::thread::Thread) {
        if thread.is_null() {
            return;
        }

        let state = self.state();
        let mut waiters = state.waiters.lock();
        let _ = remove_cancel_waiter(&mut waiters, thread);
        unsafe {
            (*thread).set_cancel_waiting(false);
            (*thread).cancel_next = ptr::null_mut();
        }
    }
}

impl Default for CancellationToken {
    fn default() -> Self {
        Self::new()
    }
}

impl Clone for CancellationToken {
    fn clone(&self) -> Self {
        match &self.inner {
            CancellationTokenInner::Owned(inner) => Self {
                inner: CancellationTokenInner::Owned(inner.clone()),
            },
            CancellationTokenInner::Static(inner) => Self {
                inner: CancellationTokenInner::Static(inner),
            },
        }
    }
}

pub(crate) fn init_shutdown_token() {
    SHUTDOWN_TOKEN_STATE
        .cancelled
        .store(false, Ordering::Release);
    let mut waiters = SHUTDOWN_TOKEN_STATE.waiters.lock();
    *waiters = CancelWaiterState::default();
}

pub(crate) fn shutdown_token() -> CancellationToken {
    CancellationToken {
        inner: CancellationTokenInner::Static(&SHUTDOWN_TOKEN_STATE),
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
        (*thread).wait_next = core::ptr::null_mut();
    }
    if state.tail.is_null() {
        state.head = thread;
        state.tail = thread;
        return;
    }

    unsafe {
        (*state.tail).wait_next = thread;
    }
    state.tail = thread;
}

fn pop_waiter(state: &mut WaitQueueState) -> *mut crate::thread::Thread {
    if state.head.is_null() {
        return core::ptr::null_mut();
    }

    let thread = state.head;
    unsafe {
        state.head = (*thread).wait_next;
        if state.head.is_null() {
            state.tail = core::ptr::null_mut();
        }
        (*thread).wait_next = core::ptr::null_mut();
    }
    thread
}

fn remove_waiter(state: &mut WaitQueueState, thread: *mut crate::thread::Thread) -> bool {
    let mut prev: *mut crate::thread::Thread = ptr::null_mut();
    let mut current = state.head;

    while !current.is_null() {
        let next = unsafe { (*current).wait_next };
        if current == thread {
            if prev.is_null() {
                state.head = next;
            } else {
                unsafe {
                    (*prev).wait_next = next;
                }
            }
            if state.tail == current {
                state.tail = prev;
            }
            unsafe {
                (*current).wait_next = ptr::null_mut();
            }
            return true;
        }
        prev = current;
        current = next;
    }

    false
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

    fn unlink_waiter(&self, thread: *mut crate::thread::Thread) {
        // A timeout, cancellation, or owner-window park permit can return from
        // park without `wake_one` popping the waiter. Remove the stale entry
        // before the thread can be reused or linked into a scheduler queue.
        let mut waiters = self.waiters.lock();
        let _ = remove_waiter(&mut waiters, thread);
    }

    pub fn wait(&self) {
        let current = crate::sched::current_thread_ptr();
        assert!(
            !current.is_null(),
            "WaitQueue::wait() requires a running guest thread"
        );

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
        self.unlink_waiter(current);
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
        self.unlink_waiter(current);
        unsafe {
            (*current).set_wait_queue_waiting(false);
        }
        result
    }

    pub fn wait_cancelable(&self, token: &CancellationToken) -> Result<(), Cancelled> {
        let current = crate::sched::current_thread_ptr();
        assert!(
            !current.is_null(),
            "WaitQueue::wait_cancelable() requires a running guest thread"
        );

        {
            let mut waiters = self.waiters.lock();
            unsafe {
                if (*current).consume_park_permit() {
                    return Ok(());
                }
                (*current).set_wait_queue_waiting(true);
            }
            push_waiter(&mut waiters, current);
        }

        let outcome = crate::thread::wait_with_cancel(None, Some(token));
        self.unlink_waiter(current);
        unsafe {
            (*current).set_wait_queue_waiting(false);
        }
        if matches!(outcome, crate::thread::WaitOutcome::Cancelled) {
            Err(Cancelled)
        } else {
            Ok(())
        }
    }

    pub fn wait_timeout_cancelable(
        &self,
        timeout: Duration,
        token: &CancellationToken,
    ) -> Result<WaitTimeoutResult, Cancelled> {
        let current = crate::sched::current_thread_ptr();
        assert!(
            !current.is_null(),
            "WaitQueue::wait_timeout_cancelable() requires a running guest thread"
        );

        {
            let mut waiters = self.waiters.lock();
            unsafe {
                if (*current).consume_park_permit() {
                    return Ok(WaitTimeoutResult { timed_out: false });
                }
                (*current).set_wait_queue_waiting(true);
            }
            push_waiter(&mut waiters, current);
        }

        let outcome = crate::thread::wait_with_cancel(Some(timeout), Some(token));
        self.unlink_waiter(current);
        unsafe {
            (*current).set_wait_queue_waiting(false);
        }
        match outcome {
            crate::thread::WaitOutcome::Cancelled => Err(Cancelled),
            crate::thread::WaitOutcome::Ready => Ok(WaitTimeoutResult { timed_out: false }),
            crate::thread::WaitOutcome::TimedOut => Ok(WaitTimeoutResult { timed_out: true }),
        }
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
            let blocked = unsafe { (*waiter).state() == crate::thread::ThreadState::Blocked };
            if !registered && !blocked {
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
            if current.is_null() || !crate::sched::current_thread_can_park() {
                // Some runtime-adjacent paths can briefly contend while no
                // uThread is installed as the current scheduler owner, or
                // while the scheduler is running on its runtime stack with a
                // stale current pointer visible during handoff cleanup. There
                // is nowhere safe to park from that context, so fall back to a
                // bounded-by-owner spin and retry the lock acquisition.
                core::hint::spin_loop();
                continue;
            }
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
            self.waiters.unlink_waiter(current);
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
        assert!(
            !current.is_null(),
            "Condvar::wait() requires a running guest thread"
        );

        let _guard = ManuallyDrop::new(guard);
        let should_park = {
            let mut waiters = self.waiters.waiters.lock();
            mutex.unlock();
            unsafe {
                if (*current).consume_park_permit() {
                    false
                } else {
                    (*current).set_wait_queue_waiting(true);
                    push_waiter(&mut waiters, current);
                    true
                }
            }
        };

        if should_park {
            let _ = crate::sched::park_current(None);
            self.waiters.unlink_waiter(current);
            unsafe {
                (*current).set_wait_queue_waiting(false);
            }
        }
        mutex.lock()
    }

    #[allow(dead_code)]
    pub(crate) fn wait_external_io<'a, T>(&self, guard: MutexGuard<'a, T>) -> MutexGuard<'a, T> {
        let mutex = guard.mutex;
        let current = crate::sched::current_thread_ptr();
        assert!(
            !current.is_null(),
            "Condvar::wait_external_io() requires a running guest thread"
        );

        let _guard = ManuallyDrop::new(guard);
        let should_park = {
            let mut waiters = self.waiters.waiters.lock();
            mutex.unlock();
            unsafe {
                if (*current).consume_park_permit() {
                    false
                } else {
                    (*current).set_wait_queue_waiting(true);
                    push_waiter(&mut waiters, current);
                    true
                }
            }
        };

        if should_park {
            let _ = crate::sched::park_current_external_io(None);
            self.waiters.unlink_waiter(current);
            unsafe {
                (*current).set_wait_queue_waiting(false);
            }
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
        let should_park = {
            let mut waiters = self.waiters.waiters.lock();
            mutex.unlock();
            unsafe {
                if (*current).consume_park_permit() {
                    false
                } else {
                    (*current).set_wait_queue_waiting(true);
                    push_waiter(&mut waiters, current);
                    true
                }
            }
        };

        let timed_out = if should_park {
            let timed_out = crate::sched::park_current(Some(timeout));
            self.waiters.unlink_waiter(current);
            unsafe {
                (*current).set_wait_queue_waiting(false);
            }
            timed_out
        } else {
            false
        };
        (mutex.lock(), WaitTimeoutResult { timed_out })
    }

    pub fn wait_cancelable<'a, T>(
        &self,
        guard: MutexGuard<'a, T>,
        token: &CancellationToken,
    ) -> (MutexGuard<'a, T>, Result<(), Cancelled>) {
        let mutex = guard.mutex;
        let current = crate::sched::current_thread_ptr();
        assert!(
            !current.is_null(),
            "Condvar::wait_cancelable() requires a running guest thread"
        );

        let _guard = ManuallyDrop::new(guard);
        let should_wait = {
            let mut waiters = self.waiters.waiters.lock();
            mutex.unlock();
            unsafe {
                if (*current).consume_park_permit() {
                    false
                } else {
                    (*current).set_wait_queue_waiting(true);
                    push_waiter(&mut waiters, current);
                    true
                }
            }
        };

        let outcome = if should_wait {
            let outcome = crate::thread::wait_with_cancel(None, Some(token));
            self.waiters.unlink_waiter(current);
            unsafe {
                (*current).set_wait_queue_waiting(false);
            }
            outcome
        } else {
            crate::thread::WaitOutcome::Ready
        };
        let mutex = mutex.lock();
        if matches!(outcome, crate::thread::WaitOutcome::Cancelled) {
            (mutex, Err(Cancelled))
        } else {
            (mutex, Ok(()))
        }
    }

    pub fn wait_timeout_cancelable<'a, T>(
        &self,
        guard: MutexGuard<'a, T>,
        timeout: Duration,
        token: &CancellationToken,
    ) -> (MutexGuard<'a, T>, Result<WaitTimeoutResult, Cancelled>) {
        let mutex = guard.mutex;
        let current = crate::sched::current_thread_ptr();
        assert!(
            !current.is_null(),
            "Condvar::wait_timeout_cancelable() requires a running guest thread"
        );

        let _guard = ManuallyDrop::new(guard);
        let should_wait = {
            let mut waiters = self.waiters.waiters.lock();
            mutex.unlock();
            unsafe {
                if (*current).consume_park_permit() {
                    false
                } else {
                    (*current).set_wait_queue_waiting(true);
                    push_waiter(&mut waiters, current);
                    true
                }
            }
        };

        let outcome = if should_wait {
            let outcome = crate::thread::wait_with_cancel(Some(timeout), Some(token));
            self.waiters.unlink_waiter(current);
            unsafe {
                (*current).set_wait_queue_waiting(false);
            }
            outcome
        } else {
            crate::thread::WaitOutcome::Ready
        };
        let mutex = mutex.lock();
        match outcome {
            crate::thread::WaitOutcome::Cancelled => (mutex, Err(Cancelled)),
            crate::thread::WaitOutcome::Ready => {
                (mutex, Ok(WaitTimeoutResult { timed_out: false }))
            }
            crate::thread::WaitOutcome::TimedOut => {
                (mutex, Ok(WaitTimeoutResult { timed_out: true }))
            }
        }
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

    pub fn wait_cancelable(&self, token: &CancellationToken) -> Result<(), Cancelled> {
        let mut state = self.state.lock();
        while *state == 0 {
            let (next_state, result) = self.condvar.wait_cancelable(state, token);
            state = next_state;
            if result.is_err() && *state == 0 {
                return Err(Cancelled);
            }
        }
        *state -= 1;
        Ok(())
    }
}

impl Default for Notify {
    fn default() -> Self {
        Self::new()
    }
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
    arrived: AtomicUsize,
    generation: AtomicUsize,
}

impl Barrier {
    pub const fn new(target: usize) -> Self {
        Self {
            target,
            arrived: AtomicUsize::new(0),
            generation: AtomicUsize::new(0),
        }
    }

    pub fn wait(&self) -> BarrierWaitResult {
        let generation = self.generation.load(Ordering::Acquire);
        let arrived = self.arrived.fetch_add(1, Ordering::AcqRel) + 1;
        if arrived == self.target {
            self.arrived.store(0, Ordering::Release);
            self.generation.fetch_add(1, Ordering::AcqRel);
            return BarrierWaitResult { is_leader: true };
        }

        // A waiter has nothing to run until the last participant arrives, so
        // it polls behind ready work rather than competing with it.
        while self.generation.load(Ordering::Acquire) == generation {
            crate::thread::yield_to_ready();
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

    pub fn acquire_cancelable(&self, token: &CancellationToken) -> Result<(), Cancelled> {
        let mut state = self.state.lock();
        while state.permits == 0 {
            let (next_state, result) = self.condvar.wait_cancelable(state, token);
            state = next_state;
            if result.is_err() && state.permits == 0 {
                return Err(Cancelled);
            }
        }
        state.permits -= 1;
        Ok(())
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

impl<T> Default for Once<T> {
    fn default() -> Self {
        Self::new()
    }
}

pub mod mpsc {
    use super::{CancellationToken, Condvar, Mutex};
    use alloc::collections::VecDeque;
    use alloc::sync::Arc;

    struct Inner<T> {
        state: Mutex<State<T>>,
        recv_ready: Condvar,
        send_ready: Condvar,
    }

    struct State<T> {
        queue: VecDeque<T>,
        capacity: Option<usize>,
        sender_count: usize,
        receiver_closed: bool,
    }

    pub struct Sender<T> {
        inner: Arc<Inner<T>>,
    }

    pub struct Receiver<T> {
        inner: Arc<Inner<T>>,
    }

    pub enum SendError<T> {
        Closed(T),
    }

    impl<T: core::fmt::Debug> core::fmt::Debug for SendError<T> {
        fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
            match self {
                SendError::Closed(value) => f.debug_tuple("Closed").field(value).finish(),
            }
        }
    }

    impl<T> SendError<T> {
        pub fn into_inner(self) -> T {
            match self {
                SendError::Closed(value) => value,
            }
        }
    }

    pub enum TrySendError<T> {
        Full(T),
        Closed(T),
    }

    impl<T: core::fmt::Debug> core::fmt::Debug for TrySendError<T> {
        fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
            match self {
                TrySendError::Full(value) => f.debug_tuple("Full").field(value).finish(),
                TrySendError::Closed(value) => f.debug_tuple("Closed").field(value).finish(),
            }
        }
    }

    impl<T> TrySendError<T> {
        pub fn into_inner(self) -> T {
            match self {
                TrySendError::Full(value) | TrySendError::Closed(value) => value,
            }
        }
    }

    pub enum SendTimeoutError<T> {
        TimedOut(T),
        Closed(T),
    }

    impl<T: core::fmt::Debug> core::fmt::Debug for SendTimeoutError<T> {
        fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
            match self {
                SendTimeoutError::TimedOut(value) => {
                    f.debug_tuple("TimedOut").field(value).finish()
                }
                SendTimeoutError::Closed(value) => f.debug_tuple("Closed").field(value).finish(),
            }
        }
    }

    impl<T> SendTimeoutError<T> {
        pub fn into_inner(self) -> T {
            match self {
                SendTimeoutError::TimedOut(value) | SendTimeoutError::Closed(value) => value,
            }
        }
    }

    #[derive(Debug, Clone, Copy, PartialEq, Eq)]
    pub enum RecvError {
        Closed,
    }

    #[derive(Debug, Clone, Copy, PartialEq, Eq)]
    pub enum TryRecvError {
        Empty,
        Closed,
    }

    #[derive(Debug, Clone, Copy, PartialEq, Eq)]
    pub enum RecvTimeoutError {
        Timeout,
        Closed,
    }

    #[derive(Debug, Clone, Copy, PartialEq, Eq)]
    pub enum RecvCancelableError {
        Closed,
        Cancelled,
    }

    pub enum SendCancelableError<T> {
        Closed(T),
        Cancelled(T),
    }

    impl<T: core::fmt::Debug> core::fmt::Debug for SendCancelableError<T> {
        fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
            match self {
                SendCancelableError::Closed(value) => f.debug_tuple("Closed").field(value).finish(),
                SendCancelableError::Cancelled(value) => {
                    f.debug_tuple("Cancelled").field(value).finish()
                }
            }
        }
    }

    pub fn channel<T>() -> (Sender<T>, Receiver<T>) {
        build_channel(None)
    }

    pub fn bounded<T>(capacity: usize) -> (Sender<T>, Receiver<T>) {
        assert!(capacity > 0, "bounded mpsc capacity must be non-zero");
        build_channel(Some(capacity))
    }

    fn build_channel<T>(capacity: Option<usize>) -> (Sender<T>, Receiver<T>) {
        let inner = Arc::new(Inner {
            state: Mutex::new(State {
                queue: VecDeque::new(),
                capacity,
                sender_count: 1,
                receiver_closed: false,
            }),
            recv_ready: Condvar::new(),
            send_ready: Condvar::new(),
        });
        (
            Sender {
                inner: inner.clone(),
            },
            Receiver { inner },
        )
    }

    impl<T> Clone for Sender<T> {
        fn clone(&self) -> Self {
            let mut state = self.inner.state.lock();
            state.sender_count = state.sender_count.saturating_add(1);
            drop(state);
            Self {
                inner: self.inner.clone(),
            }
        }
    }

    impl<T> Drop for Sender<T> {
        fn drop(&mut self) {
            let mut state = self.inner.state.lock();
            if state.sender_count > 0 {
                state.sender_count -= 1;
                if state.sender_count == 0 {
                    self.inner.recv_ready.notify_all();
                }
            }
        }
    }

    impl<T> Sender<T> {
        pub fn send(&self, value: T) -> Result<(), SendError<T>> {
            let mut state = self.inner.state.lock();
            let mut value = Some(value);

            loop {
                if state.receiver_closed {
                    return Err(SendError::Closed(value.take().unwrap()));
                }
                if state
                    .capacity
                    .is_none_or(|capacity| state.queue.len() < capacity)
                {
                    state.queue.push_back(value.take().unwrap());
                    self.inner.recv_ready.notify_one();
                    return Ok(());
                }
                state = self.inner.send_ready.wait(state);
            }
        }

        pub fn try_send(&self, value: T) -> Result<(), TrySendError<T>> {
            let mut state = self.inner.state.lock();
            if state.receiver_closed {
                return Err(TrySendError::Closed(value));
            }
            if state
                .capacity
                .is_some_and(|capacity| state.queue.len() >= capacity)
            {
                return Err(TrySendError::Full(value));
            }

            state.queue.push_back(value);
            self.inner.recv_ready.notify_one();
            Ok(())
        }

        pub fn send_timeout(
            &self,
            value: T,
            timeout: core::time::Duration,
        ) -> Result<(), SendTimeoutError<T>> {
            let deadline = crate::time::Instant::now()
                .checked_add(timeout)
                .expect("mpsc send_timeout deadline should be representable");
            let mut state = self.inner.state.lock();
            let mut value = Some(value);

            loop {
                if state.receiver_closed {
                    return Err(SendTimeoutError::Closed(value.take().unwrap()));
                }
                if state
                    .capacity
                    .is_none_or(|capacity| state.queue.len() < capacity)
                {
                    state.queue.push_back(value.take().unwrap());
                    self.inner.recv_ready.notify_one();
                    return Ok(());
                }

                let now = crate::time::Instant::now();
                if now >= deadline {
                    return Err(SendTimeoutError::TimedOut(value.take().unwrap()));
                }
                let remaining = deadline.saturating_duration_since(now);
                let (next_state, result) = self.inner.send_ready.wait_timeout(state, remaining);
                state = next_state;
                if result.timed_out()
                    && state
                        .capacity
                        .is_some_and(|capacity| state.queue.len() >= capacity)
                {
                    if state.receiver_closed {
                        return Err(SendTimeoutError::Closed(value.take().unwrap()));
                    }
                    return Err(SendTimeoutError::TimedOut(value.take().unwrap()));
                }
            }
        }

        pub fn is_closed(&self) -> bool {
            self.inner.state.lock().receiver_closed
        }

        pub fn send_cancelable(
            &self,
            value: T,
            token: &CancellationToken,
        ) -> Result<(), SendCancelableError<T>> {
            let mut state = self.inner.state.lock();
            let mut value = Some(value);

            loop {
                if state.receiver_closed {
                    return Err(SendCancelableError::Closed(value.take().unwrap()));
                }
                if state
                    .capacity
                    .is_none_or(|capacity| state.queue.len() < capacity)
                {
                    state.queue.push_back(value.take().unwrap());
                    self.inner.recv_ready.notify_one();
                    return Ok(());
                }

                drop(state);
                let outcome = crate::thread::wait_with_cancel(None, Some(token));
                state = self.inner.state.lock();
                if state.receiver_closed {
                    return Err(SendCancelableError::Closed(value.take().unwrap()));
                }
                if matches!(outcome, crate::thread::WaitOutcome::Cancelled)
                    && state
                        .capacity
                        .is_some_and(|capacity| state.queue.len() >= capacity)
                {
                    return Err(SendCancelableError::Cancelled(value.take().unwrap()));
                }
            }
        }
    }

    impl<T> Receiver<T> {
        pub fn recv(&self) -> Result<T, RecvError> {
            let mut state = self.inner.state.lock();
            loop {
                if let Some(value) = state.queue.pop_front() {
                    self.inner.send_ready.notify_one();
                    return Ok(value);
                }
                if state.sender_count == 0 || state.receiver_closed {
                    return Err(RecvError::Closed);
                }
                state = self.inner.recv_ready.wait(state);
            }
        }

        pub fn try_recv(&self) -> Result<T, TryRecvError> {
            let mut state = self.inner.state.lock();
            if let Some(value) = state.queue.pop_front() {
                self.inner.send_ready.notify_one();
                return Ok(value);
            }
            if state.sender_count == 0 || state.receiver_closed {
                Err(TryRecvError::Closed)
            } else {
                Err(TryRecvError::Empty)
            }
        }

        pub fn recv_timeout(&self, timeout: core::time::Duration) -> Result<T, RecvTimeoutError> {
            let deadline = crate::time::Instant::now()
                .checked_add(timeout)
                .expect("mpsc recv_timeout deadline should be representable");
            let mut state = self.inner.state.lock();

            loop {
                if let Some(value) = state.queue.pop_front() {
                    self.inner.send_ready.notify_one();
                    return Ok(value);
                }
                if state.sender_count == 0 || state.receiver_closed {
                    return Err(RecvTimeoutError::Closed);
                }

                let now = crate::time::Instant::now();
                if now >= deadline {
                    return Err(RecvTimeoutError::Timeout);
                }
                let remaining = deadline.saturating_duration_since(now);
                let (next_state, result) = self.inner.recv_ready.wait_timeout(state, remaining);
                state = next_state;
                if result.timed_out() && state.queue.is_empty() {
                    if state.sender_count == 0 || state.receiver_closed {
                        return Err(RecvTimeoutError::Closed);
                    }
                    return Err(RecvTimeoutError::Timeout);
                }
            }
        }

        pub fn close(&self) {
            let mut state = self.inner.state.lock();
            if !state.receiver_closed {
                state.receiver_closed = true;
                self.inner.send_ready.notify_all();
            }
        }

        pub fn recv_cancelable(&self, token: &CancellationToken) -> Result<T, RecvCancelableError> {
            let mut state = self.inner.state.lock();
            loop {
                if let Some(value) = state.queue.pop_front() {
                    self.inner.send_ready.notify_one();
                    return Ok(value);
                }
                if state.sender_count == 0 || state.receiver_closed {
                    return Err(RecvCancelableError::Closed);
                }

                drop(state);
                let outcome = crate::thread::wait_with_cancel(None, Some(token));
                state = self.inner.state.lock();
                if state.sender_count == 0 || state.receiver_closed {
                    return Err(RecvCancelableError::Closed);
                }
                if matches!(outcome, crate::thread::WaitOutcome::Cancelled)
                    && state.queue.is_empty()
                {
                    return Err(RecvCancelableError::Cancelled);
                }
            }
        }
    }

    impl<T> Drop for Receiver<T> {
        fn drop(&mut self) {
            self.close();
        }
    }
}

pub mod oneshot {
    use super::{CancellationToken, Condvar, Mutex};
    use alloc::sync::Arc;
    use core::time::Duration;

    struct Inner<T> {
        state: Mutex<State<T>>,
        ready: Condvar,
    }

    enum State<T> {
        Empty,
        Value(T),
        SenderDropped,
        ReceiverDropped,
        Consumed,
    }

    pub struct Sender<T> {
        inner: Arc<Inner<T>>,
        completed: bool,
    }

    pub struct Receiver<T> {
        inner: Arc<Inner<T>>,
    }

    #[derive(Debug, Clone, Copy, PartialEq, Eq)]
    pub enum RecvError {
        Closed,
    }

    #[derive(Debug, Clone, Copy, PartialEq, Eq)]
    pub enum RecvTimeoutError {
        Timeout,
        Closed,
    }

    #[derive(Debug, Clone, Copy, PartialEq, Eq)]
    pub enum RecvCancelableError {
        Closed,
        Cancelled,
    }

    pub fn channel<T>() -> (Sender<T>, Receiver<T>) {
        let inner = Arc::new(Inner {
            state: Mutex::new(State::Empty),
            ready: Condvar::new(),
        });
        (
            Sender {
                inner: inner.clone(),
                completed: false,
            },
            Receiver { inner },
        )
    }

    impl<T> Sender<T> {
        pub fn send(mut self, value: T) -> Result<(), T> {
            let mut state = self.inner.state.lock();
            let result = match core::mem::replace(&mut *state, State::Consumed) {
                State::Empty => {
                    *state = State::Value(value);
                    self.inner.ready.notify_one();
                    Ok(())
                }
                State::ReceiverDropped | State::Consumed | State::SenderDropped => {
                    *state = State::ReceiverDropped;
                    Err(value)
                }
                State::Value(existing) => {
                    *state = State::Value(existing);
                    Err(value)
                }
            };
            self.completed = true;
            result
        }
    }

    impl<T> Drop for Sender<T> {
        fn drop(&mut self) {
            if self.completed {
                return;
            }

            let mut state = self.inner.state.lock();
            if matches!(*state, State::Empty) {
                *state = State::SenderDropped;
                self.inner.ready.notify_one();
            }
            self.completed = true;
        }
    }

    impl<T> Receiver<T> {
        pub fn recv(&mut self) -> Result<T, RecvError> {
            let mut state = self.inner.state.lock();
            loop {
                match core::mem::replace(&mut *state, State::Consumed) {
                    State::Value(value) => return Ok(value),
                    State::SenderDropped | State::ReceiverDropped | State::Consumed => {
                        *state = State::Consumed;
                        return Err(RecvError::Closed);
                    }
                    State::Empty => {
                        *state = State::Empty;
                        state = self.inner.ready.wait(state);
                    }
                }
            }
        }

        pub fn recv_timeout(&mut self, timeout: Duration) -> Result<T, RecvTimeoutError> {
            let deadline = crate::time::Instant::now()
                .checked_add(timeout)
                .expect("oneshot recv_timeout deadline should be representable");
            let mut state = self.inner.state.lock();
            loop {
                match core::mem::replace(&mut *state, State::Consumed) {
                    State::Value(value) => return Ok(value),
                    State::SenderDropped | State::ReceiverDropped | State::Consumed => {
                        *state = State::Consumed;
                        return Err(RecvTimeoutError::Closed);
                    }
                    State::Empty => {
                        *state = State::Empty;
                        let now = crate::time::Instant::now();
                        if now >= deadline {
                            return Err(RecvTimeoutError::Timeout);
                        }
                        let remaining = deadline.saturating_duration_since(now);
                        let (next_state, result) = self.inner.ready.wait_timeout(state, remaining);
                        state = next_state;
                        if result.timed_out() && matches!(*state, State::Empty) {
                            return Err(RecvTimeoutError::Timeout);
                        }
                    }
                }
            }
        }

        pub fn recv_cancelable(
            &mut self,
            token: &CancellationToken,
        ) -> Result<T, RecvCancelableError> {
            let mut state = self.inner.state.lock();
            loop {
                match core::mem::replace(&mut *state, State::Consumed) {
                    State::Value(value) => return Ok(value),
                    State::SenderDropped | State::ReceiverDropped | State::Consumed => {
                        *state = State::Consumed;
                        return Err(RecvCancelableError::Closed);
                    }
                    State::Empty => {
                        *state = State::Empty;
                        drop(state);
                        let outcome = crate::thread::wait_with_cancel(None, Some(token));
                        state = self.inner.state.lock();
                        if matches!(outcome, crate::thread::WaitOutcome::Cancelled)
                            && matches!(*state, State::Empty)
                        {
                            return Err(RecvCancelableError::Cancelled);
                        }
                    }
                }
            }
        }
    }

    impl<T> Drop for Receiver<T> {
        fn drop(&mut self) {
            let mut state = self.inner.state.lock();
            match core::mem::replace(&mut *state, State::Consumed) {
                State::Empty => {
                    *state = State::ReceiverDropped;
                    self.inner.ready.notify_one();
                }
                State::Value(_) => {
                    *state = State::Consumed;
                }
                State::SenderDropped | State::ReceiverDropped | State::Consumed => {
                    *state = State::Consumed;
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::CancellationToken;

    #[test]
    fn test_cancellation_token_cancel_is_idempotent() {
        let token = CancellationToken::new();
        assert!(!token.is_cancelled());
        assert!(token.cancel());
        assert!(token.is_cancelled());
        assert!(!token.cancel());
    }
}
