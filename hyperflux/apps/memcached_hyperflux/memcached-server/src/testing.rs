//! A platform on the standard library, for unit tests.

use std::cell::Cell;
use std::sync::{Mutex, MutexGuard};

use crate::{Platform, StoreMutex};

thread_local! {
    static CLOCK: Cell<u64> = const { Cell::new(100) };
}

/// How often this thread has read the clock.
pub(crate) fn clock_reads() -> u64 {
    CLOCK.get()
}

pub(crate) struct TestPlatform;

impl Platform for TestPlatform {
    type Mutex<T: Send> = TestMutex<T>;

    fn now() -> u64 {
        CLOCK.set(CLOCK.get() + 1);
        CLOCK.get()
    }
}

pub(crate) struct TestMutex<T>(Mutex<T>);

impl<T> StoreMutex<T> for TestMutex<T> {
    type Guard<'a>
        = MutexGuard<'a, T>
    where
        Self: 'a;

    fn new(value: T) -> Self {
        Self(Mutex::new(value))
    }

    fn lock(&self) -> MutexGuard<'_, T> {
        self.0.lock().unwrap()
    }

    fn try_lock(&self) -> Option<MutexGuard<'_, T>> {
        self.0.try_lock().ok()
    }
}
