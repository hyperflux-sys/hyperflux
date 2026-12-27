//! How long a VM's vCPUs have run on each physical core.
//!
//! The dataplane and the vCPU threads record here every time a vCPU gets or
//! leaves a core, and monitoring reads it at any time without asking either of
//! them. Recording costs a TSC read and one or two atomic additions.
//!
//! Each core has one signed cycle count. Getting the core subtracts the TSC and
//! leaving it adds the TSC. Additions commute, so the two threads that see the
//! two ends of a stay need no order between them. The TSC is larger than any
//! time spent on a core, so the count is negative exactly while a vCPU is there.

use std::sync::OnceLock;
use std::sync::atomic::{AtomicI64, AtomicU64, Ordering};

use crate::host_tsc::{host_tsc_now, host_tsc_now_fence};

/// Has its own cache line, because the threads of different cores write to it.
#[derive(Default)]
#[repr(align(64))]
struct CoreSlot {
    cycles: AtomicI64,
    grants: AtomicU64,
}

/// Time and grants of one VM on one core since the VM was created.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct CoreUsageSample {
    pub busy_cycles: u64,
    /// How often a vCPU of the VM got the core.
    pub grants: u64,
    /// Whether a vCPU of the VM has the core now.
    pub running: bool,
}

/// Per-core run time of one VM.
#[derive(Default)]
pub struct CoreUsage {
    slots: Box<[CoreSlot]>,
}

/// One slot for each CPU the host has, online or not.
fn host_core_count() -> usize {
    static COUNT: OnceLock<usize> = OnceLock::new();
    *COUNT.get_or_init(|| {
        // SAFETY: sysconf has no preconditions.
        let count = unsafe { libc::sysconf(libc::_SC_NPROCESSORS_CONF) };
        usize::try_from(count).unwrap_or(1).max(1)
    })
}

impl CoreUsage {
    pub fn new() -> Self {
        Self::with_cores(host_core_count())
    }

    fn with_cores(cores: usize) -> Self {
        Self {
            slots: (0..cores).map(|_| CoreSlot::default()).collect(),
        }
    }

    /// Record that a vCPU went from running on `from` to running on `to`.
    #[inline]
    pub(crate) fn record(&self, from: Option<usize>, to: Option<usize>) {
        if from == to {
            return;
        }
        let now = host_tsc_now() as i64;
        if let Some(slot) = from.and_then(|core| self.slots.get(core)) {
            slot.cycles.fetch_add(now, Ordering::Relaxed);
        }
        if let Some(slot) = to.and_then(|core| self.slots.get(core)) {
            slot.cycles.fetch_sub(now, Ordering::Relaxed);
            slot.grants.fetch_add(1, Ordering::Relaxed);
        }
    }

    /// End every stay. Call it once the VM's vCPU threads are gone: a thread that
    /// exits leaves its vCPU's last state behind.
    pub fn close(&self) {
        for slot in &self.slots {
            if slot.cycles.load(Ordering::Relaxed) < 0 {
                slot.cycles
                    .fetch_add(host_tsc_now() as i64, Ordering::Relaxed);
            }
        }
    }

    /// The cores this VM has run on, with their samples.
    pub fn samples(&self) -> impl Iterator<Item = (usize, CoreUsageSample)> + '_ {
        self.slots.iter().enumerate().filter_map(|(core, slot)| {
            let grants = slot.grants.load(Ordering::Relaxed);
            if grants == 0 {
                return None;
            }
            let cycles = slot.cycles.load(Ordering::Relaxed);
            let running = cycles < 0;
            let busy = if running {
                cycles.wrapping_add(host_tsc_now_fence() as i64)
            } else {
                cycles
            };
            Some((
                core,
                CoreUsageSample {
                    // Negative only while one vCPU hands the core to another of
                    // the same VM and the second has been recorded first.
                    busy_cycles: busy.max(0) as u64,
                    grants,
                    running,
                },
            ))
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn sample(usage: &CoreUsage, core: usize) -> CoreUsageSample {
        usage
            .samples()
            .find(|(id, _)| *id == core)
            .map(|(_, sample)| sample)
            .unwrap_or_default()
    }

    #[test]
    fn time_runs_only_while_a_vcpu_has_the_core() {
        let usage = CoreUsage::with_cores(4);
        assert_eq!(usage.samples().count(), 0);

        let before = host_tsc_now_fence();
        usage.record(None, Some(2));
        let first = sample(&usage, 2);
        let second = sample(&usage, 2);
        assert!(first.running && second.busy_cycles > first.busy_cycles);

        usage.record(Some(2), None);
        let after = host_tsc_now_fence();
        let left = sample(&usage, 2);
        assert!(!left.running);
        assert!(left.busy_cycles <= after - before);
        assert_eq!(sample(&usage, 2), left);
        assert_eq!(left.grants, 1);
    }

    #[test]
    fn a_move_ends_one_stay_and_starts_another() {
        let usage = CoreUsage::with_cores(4);
        usage.record(None, Some(0));
        usage.record(Some(0), Some(3));
        assert!(!sample(&usage, 0).running);
        assert!(sample(&usage, 3).running);
        // Parking keeps the core, so it changes nothing.
        usage.record(Some(3), Some(3));
        assert_eq!(sample(&usage, 3).grants, 1);
    }

    #[test]
    fn the_ends_of_a_stay_may_be_recorded_in_either_order() {
        let usage = CoreUsage::with_cores(1);
        usage.record(None, Some(0));
        // The next vCPU's arrival overtakes the first one's departure.
        usage.record(None, Some(0));
        usage.record(Some(0), None);
        assert!(sample(&usage, 0).running);
        usage.record(Some(0), None);
        let done = sample(&usage, 0);
        assert!(!done.running);
        assert!(done.busy_cycles < 1 << 40, "{done:?}");
    }

    #[test]
    fn close_ends_open_stays_once() {
        let usage = CoreUsage::with_cores(2);
        usage.record(None, Some(1));
        usage.close();
        let closed = sample(&usage, 1);
        usage.close();
        assert!(!closed.running);
        assert_eq!(sample(&usage, 1), closed);
    }

    #[test]
    fn unknown_cores_are_ignored() {
        let usage = CoreUsage::with_cores(1);
        usage.record(None, Some(9));
        usage.record(Some(9), None);
        assert_eq!(usage.samples().count(), 0);
    }
}
