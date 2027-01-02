//! How the host tells a guest that something a guest thread waits for has happened, such
//! as the end of a file read.
//!
//! There is one word per VM with a bit per event. The host sets a bit, and whichever vCPU
//! runs next takes all that are set and wakes the threads that wait for them. So any number
//! of events needs at most one vCPU to wake up, and nobody has to tell the host that an
//! event arrived.
//!
//! Setting a bit wakes no vCPU. The host's scheduler sees that events are waiting, and
//! decides if and where a vCPU gets a core for them. A bit stays set until a vCPU takes it,
//! so an event cannot get lost while a vCPU goes to sleep.

use core::sync::atomic::{AtomicU64, Ordering};

/// Address of the [`HostEvents`] of a VM.
pub const HOST_EVENTS_BASE: u64 = 0x000D_8000;

/// Events are numbered from 0.
pub const HOST_EVENT_COUNT: usize = 64;

#[repr(C, align(64))]
pub struct HostEvents {
    raised: AtomicU64,
    /// When the first event was raised that no vCPU has taken yet, as a value of the
    /// host's TSC. Only the host uses it.
    waiting_since: AtomicU64,
}

impl HostEvents {
    pub const fn new() -> Self {
        Self {
            raised: AtomicU64::new(0),
            waiting_since: AtomicU64::new(0),
        }
    }

    /// For the host. What the event stands for must be visible to the guest before.
    pub fn raise(&self, event: usize, host_tsc: u64) {
        debug_assert!(event < HOST_EVENT_COUNT);
        // Before the bit, so that nobody sees the bit with the time of an earlier event.
        if self.raised.load(Ordering::Relaxed) == 0 {
            self.waiting_since.store(host_tsc, Ordering::Relaxed);
        }
        self.raised.fetch_or(1 << event, Ordering::Release);
    }

    /// For the host: since when events have been waiting for a vCPU, as a value of the
    /// host's TSC.
    pub fn waiting_since(&self) -> Option<u64> {
        (self.raised.load(Ordering::Acquire) != 0)
            .then(|| self.waiting_since.load(Ordering::Relaxed))
    }

    /// For the guest: takes all events, as a set of bits. Cheap if there are none.
    pub fn take(&self) -> u64 {
        // All vCPUs look here often, so they write only if there is something to take.
        if self.raised.load(Ordering::Relaxed) == 0 {
            return 0;
        }
        self.raised.swap(0, Ordering::Acquire)
    }
}

impl Default for HostEvents {
    fn default() -> Self {
        Self::new()
    }
}

const _: () = assert!(size_of::<HostEvents>() == 64);

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn events_wait_until_a_vcpu_takes_them() {
        let events = HostEvents::new();
        assert_eq!(events.waiting_since(), None);
        assert_eq!(events.take(), 0);

        events.raise(3, 100);
        events.raise(63, 200);
        events.raise(3, 300);
        assert_eq!(events.waiting_since(), Some(100), "the first one counts");
        assert_eq!(events.take(), 1 << 3 | 1 << 63);
        assert_eq!(events.waiting_since(), None);
        assert_eq!(events.take(), 0);

        events.raise(0, 400);
        assert_eq!(events.waiting_since(), Some(400));
    }
}
