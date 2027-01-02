//! Threads that sleep in system calls, for the work on files that needs that; see `file_io`.
//!
//! A new thread starts only if all others are at work, so one call that hangs delays no
//! other. Threads without work go away after a while.

use std::collections::VecDeque;
use std::io;
use std::sync::{Condvar, Mutex};
use std::time::Duration;

type Job = Box<dyn FnOnce() + Send>;

/// How long a thread without work stays.
const KEEP_IDLE: Duration = Duration::from_secs(10);

static JOBS: Mutex<Jobs> = Mutex::new(Jobs {
    queue: VecDeque::new(),
    idle_threads: 0,
});
static NEW_JOB: Condvar = Condvar::new();

struct Jobs {
    /// Never more than there are idle threads.
    queue: VecDeque<Job>,
    idle_threads: usize,
}

/// Has another thread do `job`, which may sleep and may not panic. Fails if the host can
/// start no more threads.
pub(crate) fn run(job: impl FnOnce() + Send + 'static) -> io::Result<()> {
    let job: Job = Box::new(job);
    let mut jobs = JOBS.lock().unwrap();
    if jobs.idle_threads > jobs.queue.len() {
        jobs.queue.push_back(job);
        drop(jobs);
        NEW_JOB.notify_one();
        return Ok(());
    }
    drop(jobs);
    std::thread::Builder::new()
        .name("hf-waiting".into())
        .spawn(move || {
            crate::file_io::leave_core_of_vcpu();
            work(job);
        })
        .map(drop)
}

fn work(first: Job) {
    let mut next = Some(first);
    while let Some(job) = next {
        job();
        let mut jobs = JOBS.lock().unwrap();
        jobs.idle_threads += 1;
        let (mut jobs, _) = NEW_JOB
            .wait_timeout_while(jobs, KEEP_IDLE, |jobs| jobs.queue.is_empty())
            .unwrap();
        jobs.idle_threads -= 1;
        next = jobs.queue.pop_front();
    }
}

/// Lets tests have a slow disk.
#[cfg(any(test, feature = "testing"))]
mod test_gate {
    use std::sync::{Condvar, Mutex};
    use std::time::Duration;

    static GATE: Mutex<Gate> = Mutex::new(Gate {
        disk: Disk::Normal,
        waiting: 0,
    });
    static CHANGED: Condvar = Condvar::new();

    struct Gate {
        disk: Disk,
        waiting: usize,
    }

    #[derive(Clone, Copy, PartialEq)]
    enum Disk {
        Normal,
        Slow,
        HeldUp,
    }

    /// As long as this exists, nothing is in the memory of the host, and every call for a file
    /// waits. There is one at a time.
    pub struct SlowDisk(());

    impl SlowDisk {
        /// A disk that does not answer until this is dropped.
        #[allow(clippy::new_without_default)]
        pub fn new() -> Self {
            Self::set(Disk::HeldUp)
        }

        /// A disk that answers as fast as it can.
        pub fn that_answers() -> Self {
            Self::set(Disk::Slow)
        }

        fn set(disk: Disk) -> Self {
            let gate = GATE.lock().unwrap();
            let others = |gate: &mut Gate| gate.disk != Disk::Normal;
            CHANGED.wait_while(gate, others).unwrap().disk = disk;
            Self(())
        }

        /// Waits until `count` calls wait.
        pub fn wait_for_calls(&self, count: usize, timeout: Duration) -> bool {
            let gate = GATE.lock().unwrap();
            let (gate, _) = CHANGED
                .wait_timeout_while(gate, timeout, |gate| gate.waiting < count)
                .unwrap();
            gate.waiting >= count
        }
    }

    impl Drop for SlowDisk {
        fn drop(&mut self) {
            GATE.lock().unwrap().disk = Disk::Normal;
            CHANGED.notify_all();
        }
    }

    pub(crate) fn pass_test_gate() {
        let mut gate = GATE.lock().unwrap();
        gate.waiting += 1;
        CHANGED.notify_all();
        let held_up = |gate: &mut Gate| gate.disk == Disk::HeldUp;
        let mut gate = CHANGED.wait_while(gate, held_up).unwrap();
        gate.waiting -= 1;
    }

    pub(crate) fn test_disk_is_slow() -> bool {
        GATE.lock().unwrap().disk != Disk::Normal
    }

    pub(crate) fn test_disk_is_held_up() -> bool {
        GATE.lock().unwrap().disk == Disk::HeldUp
    }
}

#[cfg(any(test, feature = "testing"))]
pub use test_gate::SlowDisk;
#[cfg(any(test, feature = "testing"))]
pub(crate) use test_gate::{pass_test_gate, test_disk_is_held_up, test_disk_is_slow};

#[cfg(not(any(test, feature = "testing")))]
pub(crate) fn pass_test_gate() {}
#[cfg(not(any(test, feature = "testing")))]
pub(crate) fn test_disk_is_slow() -> bool {
    false
}
#[cfg(not(any(test, feature = "testing")))]
pub(crate) fn test_disk_is_held_up() -> bool {
    false
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::mpsc;

    const SOON: Duration = Duration::from_secs(10);

    #[test]
    fn a_job_that_hangs_delays_no_other() {
        let (release, hang) = mpsc::channel::<()>();
        let (done, results) = mpsc::channel();
        let end = done.clone();
        run(move || {
            let _ = hang.recv();
            end.send(0).unwrap();
        })
        .unwrap();
        for i in 1..=100 {
            let done = done.clone();
            run(move || done.send(i).unwrap()).unwrap();
        }
        let mut finished: Vec<_> = (0..100)
            .map(|_| results.recv_timeout(SOON).unwrap())
            .collect();
        finished.sort_unstable();
        assert!(finished.iter().copied().eq(1..=100));
        drop(release);
        assert_eq!(results.recv_timeout(SOON), Ok(0));
    }

    #[test]
    fn the_threads_do_not_stay_on_the_core_of_a_vcpu() {
        let cores = crate::vcpu::VCpu::get_current_affinity().unwrap();
        let (done, result) = mpsc::channel();
        std::thread::spawn(move || {
            crate::vcpu::VCpu::pin_to_core(cores[0]).unwrap();
            run(move || {
                done.send(crate::vcpu::VCpu::get_current_affinity().unwrap())
                    .unwrap()
            })
            .unwrap();
            cores
        })
        .join()
        .map(|cores| assert_eq!(result.recv_timeout(SOON).unwrap(), cores))
        .unwrap();
    }
}
