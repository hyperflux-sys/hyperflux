pub use core::time::Duration;

use core::cmp::Ordering;

use crate::sync::{CancellationToken, Cancelled};
use crate::thread::{WaitOutcome, wait_with_cancel};

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub struct Instant {
    tsc: u64,
}

impl Instant {
    pub fn now() -> Self {
        Self {
            tsc: crate::metrics::read_tsc_serialized(),
        }
    }

    pub fn checked_duration_since(self, earlier: Self) -> Option<Duration> {
        self.tsc.checked_sub(earlier.tsc).map(cycles_to_duration)
    }

    pub fn duration_since(self, earlier: Self) -> Duration {
        self.checked_duration_since(earlier)
            .unwrap_or(Duration::ZERO)
    }

    pub fn saturating_duration_since(self, earlier: Self) -> Duration {
        self.duration_since(earlier)
    }

    /// The time since a fixed point before the program started.
    #[cfg(feature = "std")]
    pub(crate) fn since_zero(self) -> Duration {
        cycles_to_duration(self.tsc)
    }

    pub fn elapsed(self) -> Duration {
        Self::now().saturating_duration_since(self)
    }

    pub fn checked_add(self, duration: Duration) -> Option<Self> {
        self.tsc
            .checked_add(duration_to_cycles(duration))
            .map(|tsc| Self { tsc })
    }

    pub fn checked_sub(self, duration: Duration) -> Option<Self> {
        self.tsc
            .checked_sub(duration_to_cycles(duration))
            .map(|tsc| Self { tsc })
    }
}

/// The time since 1970-01-01 00:00 UTC, from the host's clock. It can jump when
/// the host's clock is set; measure durations with [`Instant`]. Each call leaves
/// the VM, which takes a few microseconds.
pub fn unix_time() -> Duration {
    let mut nanoseconds = 0_u64;
    unsafe {
        core::arch::asm!(
            "rep insd",
            in("dx") hyperflux_common::CLOCK_PORT,
            inout("rdi") &raw mut nanoseconds => _,
            inout("rcx") size_of::<u64>() / size_of::<u32>() => _,
            options(nostack, preserves_flags),
        );
    }
    Duration::from_nanos(nanoseconds)
}

fn tsc_khz() -> u64 {
    crate::sched::current_tsc_khz().max(1)
}

fn duration_to_cycles(duration: Duration) -> u64 {
    duration
        .as_nanos()
        .saturating_mul(tsc_khz() as u128)
        .saturating_div(1_000_000)
        .min(u64::MAX as u128) as u64
}

fn cycles_to_duration(cycles: u64) -> Duration {
    let nanos = (cycles as u128)
        .saturating_mul(1_000_000)
        .saturating_div(tsc_khz() as u128)
        .min(u64::MAX as u128) as u64;
    Duration::from_nanos(nanos)
}

/// Blocks the thread for at least `duration`. An unpark does not end the sleep, and is
/// kept for the thread's next park.
pub fn sleep(duration: Duration) {
    let _ = sleep_unless_cancelled(duration, None);
}

/// Like [`sleep`], but ends early if `token` is cancelled.
pub fn sleep_cancelable(duration: Duration, token: &CancellationToken) -> Result<(), Cancelled> {
    sleep_unless_cancelled(duration, Some(token))
}

fn sleep_unless_cancelled(
    duration: Duration,
    token: Option<&CancellationToken>,
) -> Result<(), Cancelled> {
    let start = Instant::now();
    loop {
        let remaining = duration.saturating_sub(start.elapsed());
        if remaining.is_zero() {
            return Ok(());
        }
        // A wait can end before the time is up: because of an unpark, a late wake from
        // something the thread waited for before, or a vCPU that loses its core.
        if wait_with_cancel(Some(remaining), token) == WaitOutcome::Cancelled {
            return Err(Cancelled);
        }
    }
}

pub fn sleep_until(deadline: Instant) {
    match deadline.cmp(&Instant::now()) {
        Ordering::Less | Ordering::Equal => {}
        Ordering::Greater => {
            sleep(deadline.duration_since(Instant::now()));
        }
    }
}

pub fn sleep_until_cancelable(
    deadline: Instant,
    token: &CancellationToken,
) -> Result<(), Cancelled> {
    match deadline.cmp(&Instant::now()) {
        Ordering::Less | Ordering::Equal => Ok(()),
        Ordering::Greater => sleep_cancelable(deadline.duration_since(Instant::now()), token),
    }
}

pub fn timeout(duration: Duration) -> crate::thread::ParkTimeoutResult {
    crate::thread::park_timeout(duration)
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Deadline {
    at: Instant,
}

impl Deadline {
    pub fn at(at: Instant) -> Self {
        Self { at }
    }

    pub fn after(duration: Duration) -> Self {
        Self::at(
            Instant::now()
                .checked_add(duration)
                .expect("deadline_after should be representable"),
        )
    }

    pub fn remaining(self) -> Duration {
        self.at.saturating_duration_since(Instant::now())
    }

    pub fn is_expired(self) -> bool {
        self.at <= Instant::now()
    }

    pub fn sleep(self) {
        sleep_until(self.at);
    }

    pub fn sleep_cancelable(self, token: &CancellationToken) -> Result<(), Cancelled> {
        sleep_until_cancelable(self.at, token)
    }
}

pub fn deadline_after(duration: Duration) -> Deadline {
    Deadline::after(duration)
}

pub struct Interval {
    period: Duration,
    next_tick: Instant,
}

impl Interval {
    pub fn every(period: Duration) -> Self {
        assert!(!period.is_zero(), "interval period must be non-zero");
        let now = Instant::now();
        Self {
            period,
            next_tick: now
                .checked_add(period)
                .expect("interval next_tick should be representable"),
        }
    }

    fn advance_after_fire(&mut self, fired_at: Instant) {
        let mut next_tick = self.next_tick;
        while next_tick <= fired_at {
            next_tick = next_tick
                .checked_add(self.period)
                .expect("interval next_tick advance should be representable");
        }
        self.next_tick = next_tick;
    }

    pub fn tick(&mut self) -> Instant {
        sleep_until(self.next_tick);
        let fired_at = Instant::now();
        self.advance_after_fire(fired_at);
        fired_at
    }

    pub fn tick_cancelable(&mut self, token: &CancellationToken) -> Result<Instant, Cancelled> {
        sleep_until_cancelable(self.next_tick, token)?;
        let fired_at = Instant::now();
        self.advance_after_fire(fired_at);
        Ok(fired_at)
    }
}

pub fn interval(period: Duration) -> Interval {
    Interval::every(period)
}

pub fn ticker(period: Duration) -> Interval {
    interval(period)
}
