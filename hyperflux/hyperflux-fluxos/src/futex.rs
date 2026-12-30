//! Waiting for a 32-bit number in memory to change. The locks and condition
//! variables of the Rust standard library are built on this.

use core::sync::atomic::{AtomicU32, Ordering};
use core::time::Duration;

use hyperflux_common::cache::CachePadded;

use crate::sync::SpinLock;
use crate::wait_list::{WaitList, still_waiting};

/// Threads that wait for different numbers can share a list. There are several
/// lists so that few do.
const LISTS: usize = 64;
static WAITING: [CachePadded<SpinLock<WaitList>>; LISTS] =
    [const { CachePadded::new(SpinLock::new(WaitList::new())) }; LISTS];

fn list(address: usize) -> &'static SpinLock<WaitList> {
    // Neighboring numbers are 4 bytes apart; multiplying spreads them out.
    let hash = (address as u64 / 4).wrapping_mul(0x9e37_79b9_7f4a_7c15);
    &WAITING[(hash >> 32) as usize % LISTS]
}

/// Sleeps until a wake for `futex` if it holds `expected`. Can also return
/// without one. Returns false if `timeout` passed first.
pub(crate) fn wait(futex: &AtomicU32, expected: u32, timeout: Option<Duration>) -> bool {
    let address = futex.as_ptr() as usize;
    let current = crate::sched::current_thread_ptr();
    assert!(!current.is_null(), "only a thread can wait for a futex");

    {
        let mut waiting = list(address).lock();
        // A waker changes the number before it takes this lock. So either the
        // change is visible here, or the waker finds this thread in the list.
        if futex.load(Ordering::Relaxed) != expected {
            return true;
        }
        unsafe {
            (*current).futex_address = address;
            waiting.push(current);
        }
    }

    let timed_out = crate::sched::park_current(timeout);
    // Without a wake, this thread is still in the list.
    let woken = !still_waiting(current) || !unsafe { list(address).lock().remove(current) };
    woken || !timed_out
}

/// Wakes up to `count` threads that wait for the number at `address`, and returns
/// how many.
pub(crate) fn wake(address: usize, count: u32) -> u32 {
    let waits_here = |thread: &crate::thread::Thread| thread.futex_address == address;
    // Threads that were woken can wait again before this is over. Counting first
    // makes sure that it ends.
    let count = match count {
        0 | 1 => count,
        _ => count.min(list(address).lock().count(waits_here)),
    };
    for woken in 0..count {
        let Some(thread) = list(address).lock().pop_matching(waits_here) else {
            return woken;
        };
        crate::sched::unpark_thread(thread.as_ptr());
    }
    count
}
