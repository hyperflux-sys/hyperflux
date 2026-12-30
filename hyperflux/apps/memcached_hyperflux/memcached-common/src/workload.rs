use alloc::format;
use alloc::vec;
use alloc::vec::Vec;
use core::time::Duration;

use crate::{DEFAULT_SEED, DEFAULT_VALUE_BYTES, DEFAULT_ZIPF_THETA};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WorkloadProfile {
    YcsbA,
    YcsbB,
    YcsbC,
}

impl WorkloadProfile {
    pub fn parse(s: &str) -> Option<Self> {
        match s {
            "ycsb-a" | "a" => Some(Self::YcsbA),
            "ycsb-b" | "b" => Some(Self::YcsbB),
            "ycsb-c" | "c" => Some(Self::YcsbC),
            _ => None,
        }
    }

    pub fn as_str(self) -> &'static str {
        match self {
            Self::YcsbA => "ycsb-a",
            Self::YcsbB => "ycsb-b",
            Self::YcsbC => "ycsb-c",
        }
    }

    pub fn set_ratio(self) -> f64 {
        match self {
            Self::YcsbA => 0.50,
            Self::YcsbB => 0.05,
            Self::YcsbC => 0.0,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum OperationKind {
    Get,
    Set,
    Noop,
}

impl OperationKind {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Get => "get",
            Self::Set => "set",
            Self::Noop => "noop",
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Operation {
    pub request_id: u64,
    pub kind: OperationKind,
    pub key_id: u64,
}

#[derive(Debug, Clone, Copy)]
pub struct XorShift64 {
    state: u64,
}

impl XorShift64 {
    pub fn new(seed: u64) -> Self {
        Self {
            state: if seed == 0 { DEFAULT_SEED } else { seed },
        }
    }

    pub fn next_u64(&mut self) -> u64 {
        let mut x = self.state;
        x ^= x << 13;
        x ^= x >> 7;
        x ^= x << 17;
        self.state = x;
        x
    }

    pub fn next_unit(&mut self) -> f64 {
        const SCALE: f64 = 1.0 / ((1u64 << 53) as f64);
        ((self.next_u64() >> 11) as f64) * SCALE
    }
}

#[derive(Debug, Clone)]
pub struct ZipfGenerator {
    cdf: Vec<f64>,
}

impl ZipfGenerator {
    pub fn new(keyspace: u64, theta: f64) -> Self {
        assert!(keyspace > 0);
        assert!(theta >= 0.0);
        let mut weights = Vec::with_capacity(keyspace as usize);
        let mut sum = 0.0;
        for i in 1..=keyspace {
            let w = if theta <= 0.0 {
                1.0
            } else {
                1.0 / libm::pow(i as f64, theta)
            };
            weights.push(w);
            sum += w;
        }

        let mut cdf = Vec::with_capacity(weights.len());
        let mut acc = 0.0;
        for w in weights {
            acc += w / sum;
            cdf.push(acc);
        }
        if let Some(last) = cdf.last_mut() {
            *last = 1.0;
        }
        Self { cdf }
    }

    pub fn sample(&self, rng: &mut XorShift64) -> u64 {
        let x = rng.next_unit();
        match self
            .cdf
            .binary_search_by(|probe| probe.partial_cmp(&x).unwrap())
        {
            Ok(i) | Err(i) => i as u64,
        }
    }
}

#[derive(Debug, Clone)]
pub struct OperationGenerator {
    profile: WorkloadProfile,
    rng: XorShift64,
    zipf: ZipfGenerator,
}

impl OperationGenerator {
    pub fn new(profile: WorkloadProfile, keyspace: u64, seed: u64, zipf_theta: f64) -> Self {
        Self {
            profile,
            rng: XorShift64::new(seed),
            zipf: ZipfGenerator::new(keyspace, zipf_theta),
        }
    }

    pub fn next(&mut self, request_id: u64) -> Operation {
        let kind = if self.rng.next_unit() < self.profile.set_ratio() {
            OperationKind::Set
        } else {
            OperationKind::Get
        };
        Operation {
            request_id,
            kind,
            key_id: self.zipf.sample(&mut self.rng),
        }
    }
}

pub fn key_for_id(key_id: u64) -> Vec<u8> {
    format!("user{:016}", key_id).into_bytes()
}

pub fn value_for_key(key_id: u64, value_bytes: usize, seed: u64) -> Vec<u8> {
    let mut rng = XorShift64::new(seed ^ key_id.rotate_left(17) ^ value_bytes as u64);
    let mut out = vec![0u8; value_bytes.max(DEFAULT_VALUE_BYTES.min(value_bytes))];
    for b in &mut out {
        *b = (rng.next_u64() & 0xff) as u8;
    }
    out
}

pub fn warmup_key_count(keyspace: u64, warmup_ops: u64) -> u64 {
    if warmup_ops == 0 {
        keyspace
    } else {
        warmup_ops
    }
}

pub fn default_zipf_theta() -> f64 {
    DEFAULT_ZIPF_THETA
}

pub fn poisson_interval_ns(rate: f64, rng: &mut XorShift64) -> u64 {
    assert!(rate.is_finite() && rate > 0.0);
    let u = clamp_open_unit(rng.next_unit());
    let seconds = -libm::log(u) / rate;
    (seconds * 1_000_000_000.0).max(0.0).min(u64::MAX as f64) as u64
}

/// A stretch of the schedule with one arrival rate. Times are since the run began.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct RateSpan {
    pub start_ns: u64,
    pub end_ns: u64,
    /// The rate of one connection.
    pub rate_rps: f64,
    pub measured: bool,
}

/// Draws the arrivals after `from_ns` and before `until_ns` that a load generator
/// did not send because it was behind, and adds those of each measured span to the
/// count with its index.
pub fn count_unsent_arrivals(
    spans: &[RateSpan],
    from_ns: u64,
    until_ns: u64,
    rng: &mut XorShift64,
    counts: &mut [u64],
) {
    for (span, count) in spans.iter().zip(counts) {
        if !span.measured || span.rate_rps <= 0.0 {
            continue;
        }
        let end = span.end_ns.min(until_ns);
        let mut at = span.start_ns.max(from_ns);
        while at < end {
            at = at.saturating_add(poisson_interval_ns(span.rate_rps, rng));
            if at < end {
                *count += 1;
            }
        }
    }
}

pub fn poisson_interval(rate: f64, rng: &mut XorShift64) -> Duration {
    Duration::from_nanos(poisson_interval_ns(rate, rng))
}

fn clamp_open_unit(value: f64) -> f64 {
    value.clamp(1e-12, 1.0 - 1e-12)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn generator_is_deterministic() {
        let mut a = OperationGenerator::new(WorkloadProfile::YcsbB, 1000, 99, 0.99);
        let mut b = OperationGenerator::new(WorkloadProfile::YcsbB, 1000, 99, 0.99);
        for i in 0..100 {
            assert_eq!(a.next(i), b.next(i));
        }
    }

    #[test]
    fn unsent_arrivals_follow_the_rate_of_each_measured_span() {
        let span = |start_s: u64, rate_rps, measured| RateSpan {
            start_ns: start_s * 1_000_000_000,
            end_ns: (start_s + 1) * 1_000_000_000,
            rate_rps,
            measured,
        };
        let spans = [
            span(0, 50_000.0, false),
            span(1, 10_000.0, true),
            span(2, 0.0, false),
            span(3, 40_000.0, true),
        ];
        let count = |from_ns, until_ns| {
            let mut counts = [0; 4];
            let mut rng = XorShift64::new(5);
            count_unsent_arrivals(&spans, from_ns, until_ns, &mut rng, &mut counts);
            counts
        };
        // Half of the second span and a quarter of the last one.
        let counts = count(1_500_000_000, 3_250_000_000);
        assert_eq!((counts[0], counts[2]), (0, 0));
        assert!((4_500..5_500).contains(&counts[1]), "{counts:?}");
        assert!((9_000..11_000).contains(&counts[3]), "{counts:?}");
        assert_eq!(count(0, 1_000_000_000), [0; 4]);
        assert_eq!(count(3_500_000_000, 3_500_000_000), [0; 4]);
        assert_eq!(count(3_500_000_000, 1_500_000_000), [0; 4]);
    }

    #[test]
    fn zipf_is_skewed_and_reproducible() {
        let zipf = ZipfGenerator::new(16, 0.99);
        let mut rng_a = XorShift64::new(7);
        let mut rng_b = XorShift64::new(7);
        let mut head = 0;
        for _ in 0..1000 {
            let a = zipf.sample(&mut rng_a);
            let b = zipf.sample(&mut rng_b);
            assert_eq!(a, b);
            if a == 0 {
                head += 1;
            }
        }
        assert!(head > 100);
    }

    #[test]
    fn key_and_value_are_stable() {
        assert_eq!(key_for_id(42), b"user0000000000000042");
        assert_eq!(value_for_key(1, 16, 2), value_for_key(1, 16, 2));
    }
}
