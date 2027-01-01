//! Host invariant-TSC calibration and reads.
//!
//! HyperFlux runtime time conversion is only valid when the host TSC rate is
//! known. This module is the single runtime source of truth for that rate: it
//! performs a Linux/x86_64 self-calibration against `CLOCK_MONOTONIC_RAW`, caches
//! both success and failure, and fails closed instead of guessing from nominal
//! frequency sources.

use std::num::NonZeroU64;
use std::sync::OnceLock;
use std::time::Duration;

const CALIBRATION_SAMPLE_COUNT: usize = 3;
const CALIBRATION_WINDOW: Duration = Duration::from_millis(500);
const MAX_SAMPLE_DEVIATION_PPM: u64 = 5_000;

static HOST_TSC_KHZ: OnceLock<Result<HostTscKHz, HostTscCalibrationError>> = OnceLock::new();

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct HostTscKHz(NonZeroU64);

impl HostTscKHz {
    pub fn new(khz: u64) -> Option<Self> {
        NonZeroU64::new(khz).map(Self)
    }

    pub fn get(self) -> u64 {
        self.0.get()
    }

    pub fn hz(self) -> Option<u64> {
        self.get().checked_mul(1_000)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum HostTscSource {
    #[default]
    Auto,
    Fixed(HostTscKHz),
}

#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum HostTscCalibrationError {
    #[error("host TSC calibration requires Linux on x86_64")]
    UnsupportedPlatform,

    #[error("CLOCK_MONOTONIC_RAW read failed: errno {errno}")]
    ClockGettime { errno: i32 },

    #[error("CLOCK_MONOTONIC_RAW returned a negative timestamp")]
    InvalidClockTime,

    #[error("CLOCK_MONOTONIC_RAW did not advance during calibration")]
    NonIncreasingClock,

    #[error("host TSC did not advance during calibration")]
    NonIncreasingTsc,

    #[error("host TSC calibration overflowed while converting cycles to kHz")]
    Overflow,

    #[error("host TSC calibration produced invalid frequency {khz} kHz")]
    InvalidFrequency { khz: u64 },

    #[error(
        "host TSC calibration samples unstable: min {min_khz} kHz, median {median_khz} kHz, max {max_khz} kHz, limit {limit_ppm} ppm"
    )]
    UnstableSamples {
        min_khz: u64,
        median_khz: u64,
        max_khz: u64,
        limit_ppm: u64,
    },
}

/// Why the host's TSC cannot serve as the clock of Fluxion and its guests.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum UnreliableTsc {
    #[error("the CPU does not report an invariant TSC, so its rate can change")]
    NotInvariant,

    #[error(
        "Linux does not list the TSC in {AVAILABLE_CLOCKSOURCES}, \
         which means that it found the TSC unstable (see `dmesg | grep -i tsc`)"
    )]
    RejectedByLinux,
}

const AVAILABLE_CLOCKSOURCES: &str =
    "/sys/devices/system/clocksource/clocksource0/available_clocksource";

/// Checks that the TSC runs at one rate and agrees between the cores.
///
/// Guests compare timestamps from different cores: threads and vCPUs move, and
/// the host compares its own TSC with values that guests wrote. Linux checks the
/// cores against each other when they start and watches the TSC afterwards. It
/// stops offering a TSC that fails, and KVM then no longer gives the vCPUs of a VM
/// one common offset. The clock source in use does not matter: an administrator
/// can choose another one although the TSC is fine.
pub fn check_host_tsc() -> Result<(), UnreliableTsc> {
    let clocksources = std::fs::read_to_string(AVAILABLE_CLOCKSOURCES).unwrap_or_default();
    judge_tsc(cpu_has_invariant_tsc(), &clocksources)
}

fn judge_tsc(invariant: bool, clocksources: &str) -> Result<(), UnreliableTsc> {
    if !invariant {
        return Err(UnreliableTsc::NotInvariant);
    }
    if !clocksources.split_whitespace().any(|name| name == "tsc") {
        return Err(UnreliableTsc::RejectedByLinux);
    }
    Ok(())
}

#[cfg(target_arch = "x86_64")]
fn cpu_has_invariant_tsc() -> bool {
    const POWER_MANAGEMENT_LEAF: u32 = 0x8000_0007;
    const INVARIANT_TSC: u32 = 1 << 8;
    let cpuid = |leaf| {
        #[allow(unused_unsafe)]
        unsafe {
            core::arch::x86_64::__cpuid(leaf)
        }
    };
    cpuid(0x8000_0000).eax >= POWER_MANAGEMENT_LEAF
        && cpuid(POWER_MANAGEMENT_LEAF).edx & INVARIANT_TSC != 0
}

#[cfg(not(target_arch = "x86_64"))]
fn cpu_has_invariant_tsc() -> bool {
    false
}

pub fn calibrated_host_tsc_khz() -> Result<HostTscKHz, HostTscCalibrationError> {
    cached_calibration(&HOST_TSC_KHZ, calibrate_host_tsc_khz)
}

fn cached_calibration<F>(
    cache: &OnceLock<Result<HostTscKHz, HostTscCalibrationError>>,
    calibrate: F,
) -> Result<HostTscKHz, HostTscCalibrationError>
where
    F: FnOnce() -> Result<HostTscKHz, HostTscCalibrationError>,
{
    cache.get_or_init(calibrate).clone()
}

fn calibrate_host_tsc_khz() -> Result<HostTscKHz, HostTscCalibrationError> {
    #[cfg(all(target_os = "linux", target_arch = "x86_64"))]
    {
        let mut samples = [0u64; CALIBRATION_SAMPLE_COUNT];
        for sample in &mut samples {
            *sample = measure_host_tsc_khz(CALIBRATION_WINDOW)?.get();
        }
        select_stable_median(samples)
    }

    #[cfg(not(all(target_os = "linux", target_arch = "x86_64")))]
    {
        Err(HostTscCalibrationError::UnsupportedPlatform)
    }
}

#[cfg(all(target_os = "linux", target_arch = "x86_64"))]
fn measure_host_tsc_khz(window: Duration) -> Result<HostTscKHz, HostTscCalibrationError> {
    let start_tsc = host_tsc_now_serialized_start();
    let start_ns = monotonic_raw_ns()?;
    std::thread::sleep(window);
    let end_ns = monotonic_raw_ns()?;
    let end_tsc = host_tsc_now_serialized_end();

    sample_khz_from_points(start_tsc, end_tsc, start_ns, end_ns)
}

fn sample_khz_from_points(
    start_tsc: u64,
    end_tsc: u64,
    start_ns: u128,
    end_ns: u128,
) -> Result<HostTscKHz, HostTscCalibrationError> {
    let cycles = end_tsc
        .checked_sub(start_tsc)
        .ok_or(HostTscCalibrationError::NonIncreasingTsc)?;
    let elapsed_ns = end_ns
        .checked_sub(start_ns)
        .ok_or(HostTscCalibrationError::NonIncreasingClock)?;

    tsc_khz_from_delta(cycles, elapsed_ns)
}

fn tsc_khz_from_delta(
    cycles: u64,
    elapsed_ns: u128,
) -> Result<HostTscKHz, HostTscCalibrationError> {
    if cycles == 0 {
        return Err(HostTscCalibrationError::NonIncreasingTsc);
    }
    if elapsed_ns == 0 {
        return Err(HostTscCalibrationError::NonIncreasingClock);
    }

    let khz = (cycles as u128)
        .checked_mul(1_000_000)
        .and_then(|value| value.checked_add(elapsed_ns / 2))
        .ok_or(HostTscCalibrationError::Overflow)?
        / elapsed_ns;
    let khz = u64::try_from(khz).map_err(|_| HostTscCalibrationError::Overflow)?;
    HostTscKHz::new(khz).ok_or(HostTscCalibrationError::InvalidFrequency { khz })
}

fn select_stable_median(
    mut samples: [u64; CALIBRATION_SAMPLE_COUNT],
) -> Result<HostTscKHz, HostTscCalibrationError> {
    samples.sort_unstable();
    let min_khz = samples[0];
    let median_khz = samples[CALIBRATION_SAMPLE_COUNT / 2];
    let max_khz = samples[CALIBRATION_SAMPLE_COUNT - 1];
    let spread = max_khz.saturating_sub(min_khz) as u128;
    let limit = (median_khz as u128).saturating_mul(MAX_SAMPLE_DEVIATION_PPM as u128);
    let observed = spread.saturating_mul(1_000_000);

    if observed > limit {
        return Err(HostTscCalibrationError::UnstableSamples {
            min_khz,
            median_khz,
            max_khz,
            limit_ppm: MAX_SAMPLE_DEVIATION_PPM,
        });
    }

    HostTscKHz::new(median_khz).ok_or(HostTscCalibrationError::InvalidFrequency { khz: median_khz })
}

#[cfg(all(target_os = "linux", target_arch = "x86_64"))]
fn monotonic_raw_ns() -> Result<u128, HostTscCalibrationError> {
    let mut ts = std::mem::MaybeUninit::<libc::timespec>::uninit();
    let rc = unsafe { libc::clock_gettime(libc::CLOCK_MONOTONIC_RAW, ts.as_mut_ptr()) };
    if rc != 0 {
        return Err(HostTscCalibrationError::ClockGettime {
            errno: std::io::Error::last_os_error().raw_os_error().unwrap_or(0),
        });
    }

    let ts = unsafe { ts.assume_init() };
    timespec_to_ns(ts)
}

#[cfg(all(target_os = "linux", target_arch = "x86_64"))]
fn timespec_to_ns(ts: libc::timespec) -> Result<u128, HostTscCalibrationError> {
    let secs = u128::try_from(ts.tv_sec).map_err(|_| HostTscCalibrationError::InvalidClockTime)?;
    let nanos =
        u128::try_from(ts.tv_nsec).map_err(|_| HostTscCalibrationError::InvalidClockTime)?;
    secs.checked_mul(1_000_000_000)
        .and_then(|value| value.checked_add(nanos))
        .ok_or(HostTscCalibrationError::Overflow)
}

/// Read the current host TSC with the minimum ordering needed for cheap
/// dataplane sampling.
#[inline]
pub fn host_tsc_now() -> u64 {
    #[cfg(target_arch = "x86_64")]
    {
        unsafe { core::arch::x86_64::_rdtsc() }
    }
    #[cfg(not(target_arch = "x86_64"))]
    {
        panic!("host TSC reads require x86_64");
    }
}

/// Read the current host TSC with an RDTSCP fence for event timestamps.
#[inline]
pub fn host_tsc_now_fence() -> u64 {
    #[cfg(target_arch = "x86_64")]
    {
        host_tsc_now_serialized_end()
    }
    #[cfg(not(target_arch = "x86_64"))]
    {
        panic!("host TSC reads require x86_64");
    }
}

#[cfg(target_arch = "x86_64")]
#[inline]
fn host_tsc_now_serialized_start() -> u64 {
    unsafe {
        core::arch::x86_64::__cpuid(0);
        core::arch::x86_64::_rdtsc()
    }
}

#[cfg(target_arch = "x86_64")]
#[inline]
fn host_tsc_now_serialized_end() -> u64 {
    unsafe {
        let mut aux = 0;
        let tsc = core::arch::x86_64::__rdtscp(&mut aux);
        core::arch::x86_64::__cpuid(0);
        tsc
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_tsc_is_reliable_if_the_cpu_and_linux_say_so() {
        assert_eq!(judge_tsc(true, "tsc hpet acpi_pm \n"), Ok(()));
        assert_eq!(judge_tsc(true, "hpet tsc\n"), Ok(()));
        assert_eq!(
            judge_tsc(false, "tsc hpet\n"),
            Err(UnreliableTsc::NotInvariant)
        );
        // Linux found it unstable, or only has the early, uncalibrated one.
        for clocksources in ["hpet acpi_pm \n", "tsc-early hpet\n", ""] {
            assert_eq!(
                judge_tsc(true, clocksources),
                Err(UnreliableTsc::RejectedByLinux)
            );
        }
    }
    use std::sync::atomic::{AtomicUsize, Ordering};

    #[test]
    fn host_tsc_khz_rejects_zero() {
        assert_eq!(HostTscKHz::new(0), None);
        assert_eq!(HostTscKHz::new(1).unwrap().get(), 1);
    }

    #[test]
    fn calibration_math_rejects_zero_cycles() {
        assert_eq!(
            tsc_khz_from_delta(0, 1_000_000).unwrap_err(),
            HostTscCalibrationError::NonIncreasingTsc
        );
    }

    #[test]
    fn calibration_math_rejects_zero_elapsed_time() {
        assert_eq!(
            tsc_khz_from_delta(1_000, 0).unwrap_err(),
            HostTscCalibrationError::NonIncreasingClock
        );
    }

    #[test]
    fn calibration_math_rejects_non_increasing_tsc() {
        assert_eq!(
            sample_khz_from_points(20, 10, 100, 200).unwrap_err(),
            HostTscCalibrationError::NonIncreasingTsc
        );
    }

    #[test]
    fn calibration_math_rejects_non_increasing_clock() {
        assert_eq!(
            sample_khz_from_points(10, 20, 200, 100).unwrap_err(),
            HostTscCalibrationError::NonIncreasingClock
        );
    }

    #[test]
    fn calibration_math_selects_stable_median() {
        let khz = select_stable_median([3_199_000, 3_200_000, 3_201_000]).unwrap();
        assert_eq!(khz.get(), 3_200_000);
    }

    #[test]
    fn calibration_math_rejects_unstable_samples() {
        let err = select_stable_median([3_200_000, 3_220_000, 3_240_000]).unwrap_err();
        assert!(matches!(
            err,
            HostTscCalibrationError::UnstableSamples {
                min_khz: 3_200_000,
                median_khz: 3_220_000,
                max_khz: 3_240_000,
                limit_ppm: MAX_SAMPLE_DEVIATION_PPM,
            }
        ));
    }

    #[cfg(all(target_os = "linux", target_arch = "x86_64"))]
    #[test]
    fn timespec_conversion_rejects_negative_clock_time() {
        let ts = libc::timespec {
            tv_sec: -1,
            tv_nsec: 0,
        };
        assert_eq!(
            timespec_to_ns(ts).unwrap_err(),
            HostTscCalibrationError::InvalidClockTime
        );
    }

    #[test]
    fn cached_calibration_caches_failure() {
        let cache = OnceLock::new();
        let calls = AtomicUsize::new(0);

        let first = cached_calibration(&cache, || {
            calls.fetch_add(1, Ordering::Relaxed);
            Err(HostTscCalibrationError::ClockGettime { errno: 22 })
        });
        let second = cached_calibration(&cache, || {
            calls.fetch_add(1, Ordering::Relaxed);
            Ok(HostTscKHz::new(3_200_000).unwrap())
        });

        assert_eq!(
            first.unwrap_err(),
            HostTscCalibrationError::ClockGettime { errno: 22 }
        );
        assert_eq!(
            second.unwrap_err(),
            HostTscCalibrationError::ClockGettime { errno: 22 }
        );
        assert_eq!(calls.load(Ordering::Relaxed), 1);
    }

    #[test]
    fn cached_calibration_caches_success() {
        let cache = OnceLock::new();
        let calls = AtomicUsize::new(0);

        let first = cached_calibration(&cache, || {
            calls.fetch_add(1, Ordering::Relaxed);
            Ok(HostTscKHz::new(3_200_000).unwrap())
        })
        .unwrap();
        let second = cached_calibration(&cache, || {
            calls.fetch_add(1, Ordering::Relaxed);
            Err(HostTscCalibrationError::ClockGettime { errno: 22 })
        })
        .unwrap();

        assert_eq!(first, second);
        assert_eq!(calls.load(Ordering::Relaxed), 1);
    }

    #[cfg(all(target_os = "linux", target_arch = "x86_64"))]
    #[test]
    fn calibrated_host_tsc_khz_returns_cached_result() {
        let first = calibrated_host_tsc_khz();
        let second = calibrated_host_tsc_khz();
        assert_eq!(first, second);
    }
}
