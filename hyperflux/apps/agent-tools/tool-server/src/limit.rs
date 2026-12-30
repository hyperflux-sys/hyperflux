//! Limits on what runs at the same time.

use std::sync::{Condvar, Mutex};

/// How much of something may be in use at the same time.
pub struct Limit {
    /// Whoever waits for `freed` holds this. The others queue here, or small amounts
    /// could keep a large one waiting forever.
    turn: Mutex<()>,
    free: Mutex<usize>,
    freed: Condvar,
}

impl Limit {
    pub const fn new(max: usize) -> Self {
        Self {
            turn: Mutex::new(()),
            free: Mutex::new(max),
            freed: Condvar::new(),
        }
    }

    /// Runs `work`, which uses `amount`, but first waits until so much is free. An
    /// amount that is larger than the limit would wait forever.
    pub fn run<T>(&self, amount: usize, work: impl FnOnce() -> T) -> T {
        {
            let _turn = self.turn.lock().unwrap();
            let free = self.free.lock().unwrap();
            *self.freed.wait_while(free, |free| *free < amount).unwrap() -= amount;
        }
        let result = work();
        *self.free.lock().unwrap() += amount;
        self.freed.notify_one();
        result
    }
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::thread;
    use std::time::Duration;

    use super::*;

    #[test]
    fn no_more_than_the_limit_run_at_once() {
        let limit = Limit::new(7);
        let running = AtomicUsize::new(0);
        let most = AtomicUsize::new(0);
        thread::scope(|scope| {
            for _ in 0..12 {
                scope.spawn(|| {
                    limit.run(2, || {
                        let now = running.fetch_add(1, Ordering::SeqCst) + 1;
                        most.fetch_max(now, Ordering::SeqCst);
                        thread::sleep(Duration::from_millis(10));
                        running.fetch_sub(1, Ordering::SeqCst);
                    });
                });
            }
        });
        assert!((1..=3).contains(&most.into_inner()));
        assert_eq!(limit.free.into_inner().unwrap(), 7);
    }

    #[test]
    fn small_amounts_do_not_overtake_a_large_one() {
        let limit = &Limit::new(2);
        let order = &Mutex::new(Vec::new());
        thread::scope(|scope| {
            limit.run(1, || {
                let run = |amount| move || limit.run(amount, || order.lock().unwrap().push(amount));
                scope.spawn(run(2));
                while limit.turn.try_lock().is_ok() {
                    thread::yield_now();
                }
                scope.spawn(run(1));
                thread::sleep(Duration::from_millis(20));
            });
        });
        assert_eq!(*order.lock().unwrap(), [2, 1]);
    }
}
