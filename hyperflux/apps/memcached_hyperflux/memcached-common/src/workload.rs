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
    Noop,
}

impl WorkloadProfile {
    pub fn parse(s: &str) -> Option<Self> {
        match s {
            "ycsb-a" | "a" => Some(Self::YcsbA),
            "ycsb-b" | "b" => Some(Self::YcsbB),
            "ycsb-c" | "c" => Some(Self::YcsbC),
            "noop" => Some(Self::Noop),
            _ => None,
        }
    }

    pub fn as_str(self) -> &'static str {
        match self {
            Self::YcsbA => "ycsb-a",
            Self::YcsbB => "ycsb-b",
            Self::YcsbC => "ycsb-c",
            Self::Noop => "noop",
        }
    }

    pub fn set_ratio(self) -> f64 {
        match self {
            Self::YcsbA => 0.50,
            Self::YcsbB => 0.05,
            Self::YcsbC => 0.0,
            Self::Noop => 0.0,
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
        let kind = if self.profile == WorkloadProfile::Noop {
            OperationKind::Noop
        } else if self.rng.next_unit() < self.profile.set_ratio() {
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

pub fn poisson_interval(rate: f64, rng: &mut XorShift64) -> Duration {
    Duration::from_nanos(poisson_interval_ns(rate, rng))
}

fn clamp_open_unit(value: f64) -> f64 {
    if value <= 1e-12 {
        1e-12
    } else if value >= 1.0 - 1e-12 {
        1.0 - 1e-12
    } else {
        value
    }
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
