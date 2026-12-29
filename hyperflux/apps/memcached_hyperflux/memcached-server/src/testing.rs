//! A platform on the standard library, for unit tests.

use std::sync::{Mutex, MutexGuard};

use crate::{Platform, StoreMutex};

pub(crate) struct TestPlatform;

impl Platform for TestPlatform {
    type Mutex<T: Send> = TestMutex<T>;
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
