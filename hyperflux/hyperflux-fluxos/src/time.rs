pub use core::time::Duration;

use core::cmp::Ordering;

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
        self.tsc
            .checked_sub(earlier.tsc)
            .map(cycles_to_duration)
    }

    pub fn duration_since(self, earlier: Self) -> Duration {
        self.checked_duration_since(earlier)
            .unwrap_or(Duration::ZERO)
    }

    pub fn saturating_duration_since(self, earlier: Self) -> Duration {
        self.duration_since(earlier)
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

pub fn sleep(duration: Duration) {
    if duration.is_zero() {
        return;
    }
    let _ = crate::thread::park_timeout(duration);
}

pub fn sleep_until(deadline: Instant) {
    match deadline.cmp(&Instant::now()) {
        Ordering::Less | Ordering::Equal => {}
        Ordering::Greater => {
            sleep(deadline.duration_since(Instant::now()));
        }
    }
}

pub fn timeout(duration: Duration) -> crate::thread::ParkTimeoutResult {
    crate::thread::park_timeout(duration)
}
