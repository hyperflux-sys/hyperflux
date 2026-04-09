// Percentile computation for benchmark probes.
// Defined here (not in uthread_spawn_probe_common) because hyperflux-common
// supports std-target tests while the probe crate targets x86_64-unknown-none.

pub struct Percentiles {
    pub min: u64,
    pub p50: u64,
    pub p90: u64,
    pub p99: u64,
    pub max: u64,
}

/// Sorts `samples` in-place and computes percentiles.
/// Panics if samples is empty.
pub fn compute_percentiles(samples: &mut [u64]) -> Percentiles {
    // insertion sort (no_std compatible, no heap)
    let n = samples.len();
    for i in 1..n {
        let key = samples[i];
        let mut j = i;
        while j > 0 && samples[j - 1] > key {
            samples[j] = samples[j - 1];
            j -= 1;
        }
        samples[j] = key;
    }
    Percentiles {
        min: samples[0],
        p50: samples[n * 50 / 100],
        p90: samples[n * 90 / 100],
        p99: samples[n * 99 / 100],
        max: samples[n - 1],
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn percentiles_uniform() {
        let mut buf = [1u64; 1000];
        let p = compute_percentiles(&mut buf);
        assert_eq!(p.min, 1);
        assert_eq!(p.p50, 1);
        assert_eq!(p.p90, 1);
        assert_eq!(p.p99, 1);
        assert_eq!(p.max, 1);
    }

    #[test]
    fn percentiles_arithmetic() {
        let mut buf: [u64; 1000] = core::array::from_fn(|i| i as u64);
        let p = compute_percentiles(&mut buf);
        // sorted 0..1000; n=1000
        // p50 = buf[500] = 500, p90 = buf[900] = 900, p99 = buf[990] = 990
        assert_eq!(p.min, 0);
        assert_eq!(p.max, 999);
        assert!((p.p50 as i64 - 500).abs() <= 1, "p50={}", p.p50);
        assert!((p.p90 as i64 - 900).abs() <= 1, "p90={}", p.p90);
        assert!((p.p99 as i64 - 990).abs() <= 1, "p99={}", p.p99);
    }
}
