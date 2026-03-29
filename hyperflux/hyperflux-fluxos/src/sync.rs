use core::cell::UnsafeCell;
use core::ops::{Deref, DerefMut};
use core::sync::atomic::{AtomicBool, Ordering};

#[repr(C)]
pub struct SpinLock<T> {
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

pub struct SpinLockGuard<'a, T> {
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
pub struct RawSpinLock {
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
