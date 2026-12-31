//! References to threads, and the list that wait queues keep them in.
//!
//! A thread's descriptor is freed when the last reference to it goes. The
//! scheduler holds one from spawn until the exited thread is retired. Every
//! other place that stores a thread for someone else to use holds its own: a
//! wait list, a cancellation list, a join slot, an unpark handle. Whoever takes
//! the thread out takes over that reference and drops it after the wake, so the
//! thread can resume, exit and be retired while its waker still uses it.
//!
//! A wait removes its own entry before it returns, so an exiting thread is in
//! no list.

use core::mem::ManuallyDrop;
use core::ptr;
use core::sync::atomic::{Ordering, fence};

use crate::thread::Thread;

/// A counted reference to a thread's descriptor. The thread may have exited.
pub(crate) struct ThreadRef(*mut Thread);

// Any thread may wake another through a reference, and the count is atomic.
unsafe impl Send for ThreadRef {}
unsafe impl Sync for ThreadRef {}

impl ThreadRef {
    /// Takes a new reference.
    ///
    /// # Safety
    /// `thread` is non-null and cannot be freed during the call: it is the
    /// current thread, or the caller already has a reference.
    pub(crate) unsafe fn new(thread: *mut Thread) -> Self {
        // Relaxed is enough, as in `Arc`: the caller's own access keeps the
        // descriptor alive.
        let refs = unsafe { (*thread).refs.fetch_add(1, Ordering::Relaxed) };
        assert!(refs != 0, "reference taken to a freed thread");
        Self(thread)
    }

    /// Takes over a reference that `into_raw` gave up.
    ///
    /// # Safety
    /// `thread` came from `into_raw`, and that reference is taken over once.
    pub(crate) unsafe fn from_raw(thread: *mut Thread) -> Self {
        Self(thread)
    }

    pub(crate) fn into_raw(self) -> *mut Thread {
        ManuallyDrop::new(self).0
    }

    pub(crate) fn as_ptr(&self) -> *mut Thread {
        self.0
    }
}

impl Clone for ThreadRef {
    fn clone(&self) -> Self {
        unsafe { Self::new(self.0) }
    }
}

impl Drop for ThreadRef {
    fn drop(&mut self) {
        let refs = unsafe { (*self.0).refs.fetch_sub(1, Ordering::Release) };
        assert!(refs != 0, "thread reference dropped twice");
        if refs == 1 {
            // Pairs with the Release above in every other drop, so all uses of
            // the descriptor happen before it is reused.
            fence(Ordering::Acquire);
            unsafe { crate::sched::free_thread_descriptor(self.0) };
        }
    }
}

/// Threads waiting for a wake, oldest first. The owner's lock guards it.
pub(crate) struct WaitList {
    head: *mut Thread,
    tail: *mut Thread,
}

unsafe impl Send for WaitList {}

impl WaitList {
    pub(crate) const fn new() -> Self {
        Self {
            head: ptr::null_mut(),
            tail: ptr::null_mut(),
        }
    }

    pub(crate) fn is_empty(&self) -> bool {
        self.head.is_null()
    }

    /// Appends the current thread.
    ///
    /// # Safety
    /// `thread` is the current thread.
    pub(crate) unsafe fn push(&mut self, thread: *mut Thread) {
        unsafe {
            assert!(
                !(*thread).wait_linked.load(Ordering::Relaxed),
                "thread is already in a wait list"
            );
            let thread = ThreadRef::new(thread).into_raw();
            (*thread).wait_next = ptr::null_mut();
            (*thread).wait_linked.store(true, Ordering::Relaxed);
            if self.tail.is_null() {
                self.head = thread;
            } else {
                (*self.tail).wait_next = thread;
            }
            self.tail = thread;
        }
    }

    pub(crate) fn pop(&mut self) -> Option<ThreadRef> {
        self.take(|_| true)
    }

    /// Removes `thread` and drops its reference. Returns whether it was still here.
    ///
    /// # Safety
    /// `thread` is the current thread.
    pub(crate) unsafe fn remove(&mut self, thread: *mut Thread) -> bool {
        self.take(|waiter| waiter == thread).is_some()
    }

    #[cfg(any(feature = "std", test))]
    pub(crate) fn pop_matching(&mut self, matches: impl Fn(&Thread) -> bool) -> Option<ThreadRef> {
        self.take(|waiter| matches(unsafe { &*waiter }))
    }

    #[cfg(any(feature = "std", test))]
    pub(crate) fn count(&self, matches: impl Fn(&Thread) -> bool) -> u32 {
        let mut count = 0;
        let mut current = self.head;
        while !current.is_null() {
            let waiter = unsafe { &*current };
            count += u32::from(matches(waiter));
            current = waiter.wait_next;
        }
        count
    }

    /// Takes out the oldest thread that `matches`.
    fn take(&mut self, matches: impl Fn(*mut Thread) -> bool) -> Option<ThreadRef> {
        let mut prev: *mut Thread = ptr::null_mut();
        let mut current = self.head;
        while !current.is_null() {
            unsafe {
                let next = (*current).wait_next;
                if matches(current) {
                    if prev.is_null() {
                        self.head = next;
                    } else {
                        (*prev).wait_next = next;
                    }
                    if self.tail == current {
                        self.tail = prev;
                    }
                    Self::mark_unlinked(current);
                    return Some(ThreadRef::from_raw(current));
                }
                prev = current;
                current = next;
            }
        }
        None
    }

    /// The last touch of a removed thread's links: once it sees this, the
    /// thread may join another list without the lock of this one.
    unsafe fn mark_unlinked(thread: *mut Thread) {
        unsafe {
            (*thread).wait_next = ptr::null_mut();
            (*thread).wait_linked.store(false, Ordering::Release);
        }
    }
}

/// Whether the current thread is still in the wait list it pushed itself to.
/// If not, a waker has taken it, and it need not lock the list to leave.
pub(crate) fn still_waiting(thread: *mut Thread) -> bool {
    unsafe { (*thread).wait_linked.load(Ordering::Acquire) }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn refs(thread: *mut Thread) -> usize {
        unsafe { (*thread).refs.load(Ordering::Relaxed) }
    }

    #[test]
    fn a_popped_waiter_keeps_its_reference_until_the_waker_is_done() {
        let mut list = WaitList::new();
        let threads = [(); 3].map(|_| crate::thread::test_thread());
        for &thread in &threads {
            unsafe { list.push(thread) };
            assert_eq!(refs(thread), 2);
        }

        let first = list.pop().expect("first waiter");
        assert_eq!(first.as_ptr(), threads[0]);
        assert!(!still_waiting(threads[0]));
        assert_eq!(refs(threads[0]), 2);
        drop(first);
        assert_eq!(refs(threads[0]), 1);

        // Leaving from the tail keeps the list usable for the next waiter.
        assert!(unsafe { list.remove(threads[2]) });
        assert_eq!(refs(threads[2]), 1);
        assert!(!unsafe { list.remove(threads[2]) });
        unsafe { list.push(threads[0]) };
        assert_eq!(refs(threads[2]), 1);
        assert_eq!(list.pop().map(|t| t.as_ptr()), Some(threads[1]));
        assert_eq!(list.pop().map(|t| t.as_ptr()), Some(threads[0]));
        assert!(list.pop().is_none());
        assert!(threads.iter().all(|&thread| refs(thread) == 1));
    }

    #[test]
    fn only_matching_threads_are_popped_oldest_first() {
        let mut list = WaitList::new();
        let threads = [3, 7, 3, 7].map(|id| {
            let thread = crate::thread::test_thread();
            unsafe {
                (*thread).id = id;
                list.push(thread);
            }
            thread
        });
        let is_7 = |thread: &Thread| thread.id == 7;

        assert_eq!(list.count(is_7), 2);
        for expected in [threads[1], threads[3]] {
            let popped = list.pop_matching(is_7).expect("a thread that matches");
            assert_eq!(popped.as_ptr(), expected);
            assert!(!still_waiting(expected));
        }
        assert!(list.pop_matching(is_7).is_none());
        assert_eq!(list.pop().map(|t| t.as_ptr()), Some(threads[0]));
        assert_eq!(list.pop().map(|t| t.as_ptr()), Some(threads[2]));
    }

    #[test]
    fn a_cloned_reference_counts() {
        let thread = crate::thread::test_thread();
        let first = unsafe { ThreadRef::new(thread) };
        let second = first.clone();
        assert_eq!(refs(thread), 3);
        drop((first, second));
        assert_eq!(refs(thread), 1);
    }
}
