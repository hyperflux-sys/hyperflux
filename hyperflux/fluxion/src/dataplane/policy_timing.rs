//! Bounded, opt-in policy timing. No output or allocation while recording.
//! The stride adapts to the configured policy interval; intervals are between adjacent
//! policy calls, not between samples. Info exports raw host TSC values so the
//! analyzer can discard boot, warmup, and cross-window intervals.
use serde::Serialize;

const CAPACITY: usize = 262_144;

#[derive(Debug, Serialize)]
pub struct PolicyTiming {
    pub enabled: bool,
    pub stride: u64,
    pub calls: u64,
    pub dropped: u64,
    /// [start TSC, end TSC, previous policy start TSC].
    pub samples: Vec<[u64; 3]>,
    #[serde(skip)]
    previous: u64,
}

impl Default for PolicyTiming {
    fn default() -> Self {
        Self::new(false, 10)
    }
}

impl PolicyTiming {
    pub fn new(enabled: bool, poll_us: u64) -> Self {
        // About 1000 samples/s for gated calls; retain every slow call.
        // Zero disables the gate, so use a bounded-density fast-loop sample.
        let stride = if poll_us == 0 {
            512
        } else {
            1000u64.div_ceil(poll_us).max(1).next_power_of_two()
        };
        Self {
            enabled,
            stride,
            calls: 0,
            dropped: 0,
            samples: Vec::with_capacity(if enabled { CAPACITY } else { 0 }),
            previous: 0,
        }
    }

    pub fn sampled(&self) -> bool {
        self.enabled && self.calls.is_multiple_of(self.stride)
    }

    pub fn record(&mut self, start: u64, end: Option<u64>) {
        if !self.enabled {
            return;
        }
        if let Some(end) = end {
            if self.samples.len() < CAPACITY {
                self.samples.push([start, end, self.previous]);
            } else {
                self.dropped += 1;
            }
        }
        self.previous = start;
        self.calls += 1;
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn samples_keep_adjacent_intervals_and_bound_memory() {
        let mut timing = PolicyTiming::new(true, 10);
        for i in 1..=257 {
            let sampled = timing.sampled();
            timing.record(i * 100, sampled.then_some(i * 100 + 7));
        }
        assert_eq!(
            timing.samples,
            [[100, 107, 0], [12900, 12907, 12800], [25700, 25707, 25600]]
        );
        timing.samples.resize(CAPACITY, [0; 3]);
        timing.record(30000, Some(30007));
        assert_eq!(timing.samples.len(), CAPACITY);
        assert_eq!(timing.dropped, 1);
    }

    #[test]
    fn slow_policy_calls_are_not_undersampled() {
        for (poll, stride) in [
            (0, 512),
            (10, 128),
            (50, 32),
            (100, 16),
            (250, 4),
            (500, 2),
            (1000, 1),
            (2000, 1),
            (5000, 1),
        ] {
            assert_eq!(PolicyTiming::new(true, poll).stride, stride);
        }
    }

    #[test]
    fn disabled_has_no_samples_or_storage() {
        let mut timing = PolicyTiming::new(false, 10);
        assert!(!timing.sampled());
        timing.record(100, Some(107));
        assert_eq!(timing.calls, 0);
        assert_eq!(timing.samples.capacity(), 0);
    }
}
