use core::ops::DerefMut;

/// What the server needs from the system that it runs on.
pub trait Platform: 'static {
    /// The mutex that blocks a waiting thread the way this system does.
    type Mutex<T: Send>: StoreMutex<T> + Send + Sync;

    /// The clock for the times in replies. Its unit is up to the system; the client
    /// has to know it.
    fn now() -> u64;
}

pub trait StoreMutex<T> {
    type Guard<'a>: DerefMut<Target = T>
    where
        Self: 'a;

    fn new(value: T) -> Self;
    fn lock(&self) -> Self::Guard<'_>;
    /// Returns `None` if any thread holds the lock, the calling thread included.
    /// Eviction calls this for a stripe that its own thread may hold.
    fn try_lock(&self) -> Option<Self::Guard<'_>>;
}
