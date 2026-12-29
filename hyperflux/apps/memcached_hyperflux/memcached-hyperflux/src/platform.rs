use hyperflux_fluxos::sync::{Mutex, MutexGuard};
use memcached_server::{Platform, StoreMutex};

pub struct FluxOs;

impl Platform for FluxOs {
    type Mutex<T: Send> = FluxMutex<T>;
}

pub struct FluxMutex<T>(Mutex<T>);

impl<T> StoreMutex<T> for FluxMutex<T> {
    type Guard<'a>
        = MutexGuard<'a, T>
    where
        Self: 'a;

    fn new(value: T) -> Self {
        Self(Mutex::new(value))
    }

    fn lock(&self) -> MutexGuard<'_, T> {
        self.0.lock()
    }

    fn try_lock(&self) -> Option<MutexGuard<'_, T>> {
        self.0.try_lock()
    }
}
