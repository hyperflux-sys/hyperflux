//! Work on many files at once.

use std::sync::Mutex;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::thread;

/// Of all calls together, besides the threads that the calls come from. Each needs a
/// stack of 1 MB, buffers, and at times an open file.
const MAX_THREADS: usize = 32;
static THREADS: Threads = Threads(AtomicUsize::new(MAX_THREADS));

/// How many threads are left.
struct Threads(AtomicUsize);

impl Threads {
    fn take(&self) -> bool {
        let one_less = |left: usize| left.checked_sub(1);
        let order = Ordering::Relaxed;
        self.0.try_update(order, order, one_less).is_ok()
    }

    fn give_back(&self) {
        self.0.fetch_add(1, Ordering::Relaxed);
    }
}

/// Calls `work` for each item, on as many vCPUs as there are, and returns the results in
/// the order of the items.
///
/// Every thread has a state of its own, made by `new_state`. Once the results together
/// are larger than `max_size`, as measured by `size`, no more items are started. The
/// results are then those of the first items, and still larger than `max_size`.
pub fn map<Item: Sync, State, Outcome: Send>(
    items: &[Item],
    new_state: impl Fn() -> State + Sync,
    work: impl Fn(&mut State, &Item) -> Outcome + Sync,
    size: impl Fn(&Outcome) -> usize + Sync,
    max_size: usize,
) -> Vec<Outcome> {
    let next = AtomicUsize::new(0);
    let total_size = AtomicUsize::new(0);
    let outcomes = Mutex::new(Vec::new());
    // Returns false when there is nothing left to do.
    let do_next = |state: &mut State| {
        if total_size.load(Ordering::Relaxed) > max_size {
            return false;
        }
        let index = next.fetch_add(1, Ordering::Relaxed);
        let Some(item) = items.get(index) else {
            return false;
        };
        let outcome = work(state, item);
        total_size.fetch_add(size(&outcome), Ordering::Relaxed);
        outcomes.lock().unwrap().push((index, outcome));
        // Other calls may wait for this vCPU.
        thread::yield_now();
        true
    };

    let vcpus = thread::available_parallelism().map_or(1, usize::from);
    thread::scope(|scope| {
        let mut state = new_state();
        let mut helpers = 0;
        loop {
            // Other calls may have all threads now, and be done with them later.
            while helpers + 1 < vcpus.min(items.len()) && THREADS.take() {
                let help = || {
                    let mut state = new_state();
                    while do_next(&mut state) {}
                    THREADS.give_back();
                };
                if thread::Builder::new().spawn_scoped(scope, help).is_err() {
                    THREADS.give_back();
                    break;
                }
                helpers += 1;
            }
            if !do_next(&mut state) {
                break;
            }
        }
    });

    let mut outcomes = outcomes.into_inner().unwrap();
    outcomes.sort_unstable_by_key(|(index, _)| *index);
    outcomes.into_iter().map(|(_, outcome)| outcome).collect()
}

#[cfg(test)]
mod tests {
    use std::collections::HashSet;
    use std::iter;
    use std::time::Duration;

    use super::*;

    #[test]
    fn results_are_in_order_and_end_when_they_are_too_large() {
        let items: Vec<usize> = (0..1000).collect();
        let square = |_: &mut (), item: &usize| {
            if item.is_multiple_of(7) {
                thread::yield_now();
            }
            item * item
        };
        let all = map(&items, || (), square, |_| 0, 0);
        assert!(all.iter().copied().eq((0..1000).map(|i| i * i)));

        for _ in 0..50 {
            let some = map(&items, || (), square, |_| 1, 100);
            assert!((101..1000).contains(&some.len()));
            assert!(some.iter().copied().eq((0..some.len()).map(|i| i * i)));
        }
        assert!(map(&[], || (), square, |_| 0, 0).is_empty());
    }

    #[test]
    fn a_call_gets_the_threads_that_another_one_no_longer_needs() {
        let items: Vec<usize> = (0..200).collect();
        // As if other calls had them all.
        let taken = iter::from_fn(|| THREADS.take().then_some(())).count();
        let threads = Mutex::new(HashSet::new());
        let work = |_: &mut (), &item: &usize| {
            if item == 10 {
                (0..taken).for_each(|_| THREADS.give_back());
            }
            thread::sleep(Duration::from_millis(1));
            threads.lock().unwrap().insert(thread::current().id());
        };
        map(&items, || (), work, |_| 0, 0);
        let vcpus = thread::available_parallelism().unwrap().get();
        assert_eq!(threads.into_inner().unwrap().len() > 1, vcpus > 1);
    }
}
