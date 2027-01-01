//! How a program ends, and its VM with it.

use core::ptr::null_mut;
use core::sync::atomic::{AtomicBool, AtomicPtr, Ordering};
use core::time::Duration;

use crate::sched::{current_thread_can_park, current_thread_ptr, park_stopped};
use crate::thread::Thread;
use crate::time::{Instant, sleep};

/// How long the VM stays for what the program sent and its peers have not received yet.
const DELIVERY_LIMIT: Duration = Duration::from_secs(1);

/// The thread that ends the program.
#[unsafe(link_section = ".data.fluxos_read_mostly")]
static ENDING_THREAD: AtomicPtr<Thread> = AtomicPtr::new(null_mut());

/// Whether the program is over. Until then, its other threads run as before.
#[unsafe(link_section = ".data.fluxos_read_mostly")]
static PROGRAM_IS_OVER: AtomicBool = AtomicBool::new(false);

/// Makes this thread the one that ends the program. Does not return to a second one.
pub(crate) fn begin() {
    let this = current_thread_ptr();
    let first =
        ENDING_THREAD.compare_exchange(null_mut(), this, Ordering::AcqRel, Ordering::Acquire);
    if first.is_err_and(|ending| ending != this) {
        loop {
            park_stopped();
        }
    }
}

/// Ends the program and the VM. Only for the thread for which [`begin`] returned.
///
/// The host stops the VM at once when it learns the status, and the network stack goes
/// with it. So this first closes the connections and waits for what is still on its way.
pub(crate) fn finish(status: u8) -> ! {
    PROGRAM_IS_OVER.store(true, Ordering::Release);
    crate::net::close_everything();
    let start = Instant::now();
    while !crate::net::everything_is_delivered() && start.elapsed() < DELIVERY_LIMIT {
        sleep(Duration::from_millis(1));
    }
    crate::signal_shutdown(hyperflux_common::SHUTDOWN_CODE_EXIT, status);
    crate::__fluxos_halt_forever()
}

/// Whether the program is over and this is not the thread that ends it.
fn outlives_program() -> bool {
    PROGRAM_IS_OVER.load(Ordering::Acquire)
        && current_thread_ptr() != ENDING_THREAD.load(Ordering::Acquire)
}

/// Every wait of a thread of the program ends with this call.
///
/// The other threads stop here and not wherever they happen to be, because one that is
/// sending has to finish that. They must not run on for long: the connections are closed,
/// and a thread that does not expect that can panic.
#[inline]
pub(crate) fn stop_if_program_is_over() {
    if PROGRAM_IS_OVER.load(Ordering::Relaxed) && outlives_program() {
        loop {
            park_stopped();
        }
    }
}

/// Call it before reporting a crash: what a thread does after the program is over does not
/// change how the program ended.
pub(crate) fn ignore_crash_if_program_is_over() {
    if outlives_program() && current_thread_can_park() && !crate::percpu::preempt_is_disabled() {
        loop {
            park_stopped();
        }
    }
}
