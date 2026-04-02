#![allow(dead_code)]

pub const PROBE_BOOT_ENTRY: u16 = 0x0001;
pub const PROBE_BOOT_BSS: u16 = 0x0002;
pub const PROBE_BOOT_PGALLOC: u16 = 0x0003;
pub const PROBE_BOOT_SCHED_INIT: u16 = 0x0004;
pub const PROBE_BOOT_COMPLETE: u16 = 0x0005;

pub const PROBE_PARK_REQUEST: u16 = 0x0100;
pub const PROBE_PARK_ACK: u16 = 0x0101;
pub const PROBE_WAKE_START: u16 = 0x0102;
pub const PROBE_WAKE_COMPLETE: u16 = 0x0103;

pub const PROBE_APP_BASE: u16 = 0x8000;

#[inline]
pub fn guest_tsc_to_host_ns(guest_tsc: u64, tsc_offset: i64, host_tsc_khz: u64) -> u64 {
    if host_tsc_khz == 0 {
        return 0;
    }

    let host_tsc = (guest_tsc as i64).wrapping_add(tsc_offset) as u64;
    (host_tsc as u128 * 1_000_000 / host_tsc_khz as u128) as u64
}

#[inline]
pub fn tsc_to_ns(tsc_cycles: u64, tsc_khz: u64) -> u64 {
    if tsc_khz == 0 {
        return 0;
    }

    (tsc_cycles as u128 * 1_000_000 / tsc_khz as u128) as u64
}

#[cfg(feature = "std")]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ResolvedProbe {
    pub probe_id: u16,
    pub guest_tsc: u64,
    pub host_ns: u64,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_tsc_conversion_basic() {
        assert_eq!(guest_tsc_to_host_ns(1_000_000, 0, 3_200_000), 312_500);
        assert_eq!(
            guest_tsc_to_host_ns(1_000_000, 1_000_000, 3_200_000),
            625_000
        );
        assert_eq!(tsc_to_ns(1_000_000, 3_200_000), 312_500);
        assert_eq!(tsc_to_ns(2_000_000, 3_200_000), 625_000);
    }

    #[test]
    fn test_tsc_conversion_edge_cases() {
        let _ = guest_tsc_to_host_ns(u64::MAX - 100, -50, 3_200_000);
        let _ = tsc_to_ns(u64::MAX - 100, 3_200_000);
        assert_eq!(guest_tsc_to_host_ns(42, 0, 0), 0);
        assert_eq!(tsc_to_ns(42, 0), 0);
    }
}
