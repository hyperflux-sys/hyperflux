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

pub const PROBE_SPAWN_BASELINE_OVERHEAD: u16 = PROBE_APP_BASE + 0x00;
pub const PROBE_SPAWN_CALL_MIN: u16 = PROBE_APP_BASE + 0x01;
pub const PROBE_SPAWN_CALL_P50: u16 = PROBE_APP_BASE + 0x02;
pub const PROBE_SPAWN_CALL_P90: u16 = PROBE_APP_BASE + 0x03;
pub const PROBE_SPAWN_CALL_P99: u16 = PROBE_APP_BASE + 0x04;
pub const PROBE_SPAWN_CALL_MAX: u16 = PROBE_APP_BASE + 0x05;
pub const PROBE_SPAWN_TO_ENTRY_MIN: u16 = PROBE_APP_BASE + 0x06;
pub const PROBE_SPAWN_TO_ENTRY_P50: u16 = PROBE_APP_BASE + 0x07;
pub const PROBE_SPAWN_TO_ENTRY_P90: u16 = PROBE_APP_BASE + 0x08;
pub const PROBE_SPAWN_TO_ENTRY_P99: u16 = PROBE_APP_BASE + 0x09;
pub const PROBE_SPAWN_TO_ENTRY_MAX: u16 = PROBE_APP_BASE + 0x0A;
pub const PROBE_SPAWN_JOIN_RT_MIN: u16 = PROBE_APP_BASE + 0x0B;
pub const PROBE_SPAWN_JOIN_RT_P50: u16 = PROBE_APP_BASE + 0x0C;
pub const PROBE_SPAWN_JOIN_RT_P90: u16 = PROBE_APP_BASE + 0x0D;
pub const PROBE_SPAWN_JOIN_RT_P99: u16 = PROBE_APP_BASE + 0x0E;
pub const PROBE_SPAWN_JOIN_RT_MAX: u16 = PROBE_APP_BASE + 0x0F;
pub const PROBE_SPAWN_TCACHE_STATE_FAIL: u16 = PROBE_APP_BASE + 0x10;
pub const PROBE_SPAWN_NO_RDTSCP: u16 = PROBE_APP_BASE + 0x11;
pub const PROBE_SPAWN_DONE: u16 = PROBE_APP_BASE + 0x12;

pub const PROBE_SPAWN_TCACHE_INITIAL: u16 = PROBE_APP_BASE + 0x13;
pub const PROBE_SPAWN_TCACHE_AFTER_PREP: u16 = PROBE_APP_BASE + 0x14;
pub const PROBE_SPAWN_TCACHE_AFTER_WARMUP: u16 = PROBE_APP_BASE + 0x15;
pub const PROBE_SPAWN_TCACHE_AFTER_MEASURE: u16 = PROBE_APP_BASE + 0x16;

pub const PROBE_SPAWN_FIRST_N_COUNT: usize = 32;
pub const PROBE_SPAWN_FIRST_N_CALL_BASE: u16 = PROBE_APP_BASE + 0x20;
pub const PROBE_SPAWN_FIRST_N_TO_ENTRY_BASE: u16 = PROBE_APP_BASE + 0x40;
pub const PROBE_SPAWN_FIRST_N_JOIN_RT_BASE: u16 = PROBE_APP_BASE + 0x60;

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

    #[test]
    fn test_spawn_probe_ids_unique() {
        let mut ids = std::collections::HashSet::new();
        for id in [
            PROBE_SPAWN_BASELINE_OVERHEAD,
            PROBE_SPAWN_CALL_MIN,
            PROBE_SPAWN_CALL_P50,
            PROBE_SPAWN_CALL_P90,
            PROBE_SPAWN_CALL_P99,
            PROBE_SPAWN_CALL_MAX,
            PROBE_SPAWN_TO_ENTRY_MIN,
            PROBE_SPAWN_TO_ENTRY_P50,
            PROBE_SPAWN_TO_ENTRY_P90,
            PROBE_SPAWN_TO_ENTRY_P99,
            PROBE_SPAWN_TO_ENTRY_MAX,
            PROBE_SPAWN_JOIN_RT_MIN,
            PROBE_SPAWN_JOIN_RT_P50,
            PROBE_SPAWN_JOIN_RT_P90,
            PROBE_SPAWN_JOIN_RT_P99,
            PROBE_SPAWN_JOIN_RT_MAX,
            PROBE_SPAWN_TCACHE_STATE_FAIL,
            PROBE_SPAWN_NO_RDTSCP,
            PROBE_SPAWN_DONE,
            PROBE_SPAWN_TCACHE_INITIAL,
            PROBE_SPAWN_TCACHE_AFTER_PREP,
            PROBE_SPAWN_TCACHE_AFTER_WARMUP,
            PROBE_SPAWN_TCACHE_AFTER_MEASURE,
        ] {
            assert!(ids.insert(id), "duplicate PROBE_SPAWN_* id: {id:#x}");
        }

        for base in [
            PROBE_SPAWN_FIRST_N_CALL_BASE,
            PROBE_SPAWN_FIRST_N_TO_ENTRY_BASE,
            PROBE_SPAWN_FIRST_N_JOIN_RT_BASE,
        ] {
            for sample in 0..PROBE_SPAWN_FIRST_N_COUNT {
                let id = base + sample as u16;
                assert!(ids.insert(id), "duplicate first-N probe id: {id:#x}");
            }
        }

        assert_eq!(ids.len(), 119, "All PROBE_SPAWN_* IDs must be unique");
    }
}
