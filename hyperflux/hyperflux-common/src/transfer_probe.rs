//! Opt-in, single-vCPU cross-VM benchmark telemetry. Never an ownership authority.
//!
//! Host owns `request`; guest owns the other atomics. A nonzero token is unique
//! within a VM lifetime. Release/acquire publication ties progress and parking
//! to that token without comparing guest and host clocks.

use core::sync::atomic::{AtomicU64, Ordering};

/// Dedicated page between BootInfo and the metrics pages.
pub const TRANSFER_PROBE_ADDR: u64 = 0x87_000;
const VERSION: u64 = 0x4846_5450_0001_0000;
pub const YIELDING: u64 = 1;
pub const NON_YIELDING: u64 = 2;

#[repr(C, align(64))]
pub struct TransferProbe {
    ready: AtomicU64,
    request: AtomicU64,
    progress: AtomicU64,
    parked: AtomicU64,
    forced: AtomicU64,
}

impl Default for TransferProbe {
    fn default() -> Self {
        Self {
            ready: AtomicU64::new(0),
            request: AtomicU64::new(0),
            progress: AtomicU64::new(0),
            parked: AtomicU64::new(0),
            forced: AtomicU64::new(0),
        }
    }
}

impl TransferProbe {
    /// Guest initialization, before publishing its ready marker.
    pub fn initialize(&self, workload: u64) {
        self.ready.store(0, Ordering::Release);
        self.request.store(0, Ordering::Relaxed);
        self.progress.store(0, Ordering::Relaxed);
        self.parked.store(0, Ordering::Relaxed);
        self.forced.store(0, Ordering::Relaxed);
        if matches!(workload, YIELDING | NON_YIELDING) {
            self.ready.store(VERSION | workload, Ordering::Release);
        }
    }

    pub fn workload(&self) -> Option<u64> {
        match self.ready.load(Ordering::Acquire) {
            value if value == VERSION | YIELDING => Some(YIELDING),
            value if value == VERSION | NON_YIELDING => Some(NON_YIELDING),
            _ => None,
        }
    }

    /// Host-only. Refuse wraparound instead of reusing a stale token.
    pub fn arm(&self) -> Option<u64> {
        self.workload()?;
        self.request
            .fetch_update(Ordering::AcqRel, Ordering::Acquire, |old| {
                old.checked_add(1)
            })
            .ok()
            .map(|old| old + 1)
    }

    /// Called by the benchmark application, not by the scheduler.
    pub fn publish_progress(&self) {
        let token = self.request.load(Ordering::Acquire);
        if token != self.progress.load(Ordering::Relaxed) {
            self.progress.store(token, Ordering::Release);
        }
    }

    /// Called after saving an asynchronously interrupted uThread, only while
    /// its control block contains a pending ParkRequest.
    pub fn publish_forced_preempt(&self) {
        if self.workload().is_some() {
            self.forced
                .store(self.request.load(Ordering::Acquire), Ordering::Release);
        }
    }

    /// Called after scheduler preparation and immediately before ParkAck.
    pub fn publish_park(&self) {
        if self.workload().is_some() {
            self.parked
                .store(self.request.load(Ordering::Acquire), Ordering::Release);
        }
    }

    pub fn progressed(&self, token: u64) -> bool {
        token != 0 && self.progress.load(Ordering::Acquire) == token
    }

    pub fn parked(&self, token: u64) -> bool {
        token != 0 && self.parked.load(Ordering::Acquire) == token
    }

    pub fn forced(&self, token: u64) -> bool {
        token != 0 && self.forced.load(Ordering::Acquire) == token
    }
}

const _: () = assert!(TRANSFER_PROBE_ADDR >= crate::layout::BOOT_INFO_ADDR + 4096);
const _: () = assert!(TRANSFER_PROBE_ADDR + 4096 <= crate::layout::METRICS_BASE);
const _: () = assert!(core::mem::size_of::<TransferProbe>() <= 4096);

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn stale_progress_preemption_and_park_never_validate_a_new_request() {
        let block = TransferProbe::default();
        assert_eq!(block.arm(), None);
        block.initialize(NON_YIELDING);
        let old = block.arm().unwrap();
        block.publish_progress();
        block.publish_forced_preempt();
        block.publish_park();
        assert!(block.progressed(old) && block.forced(old) && block.parked(old));
        let next = block.arm().unwrap();
        assert!(!block.progressed(next) && !block.forced(next) && !block.parked(next));
        block.publish_progress();
        block.publish_park();
        assert!(block.progressed(next) && block.parked(next));
        assert!(!block.forced(next));
    }

    #[test]
    fn invalid_version_zero_and_exhausted_tokens_fail_closed() {
        let block = TransferProbe::default();
        assert!(!block.progressed(0) && !block.parked(0) && !block.forced(0));
        block.initialize(YIELDING);
        block.request.store(u64::MAX, Ordering::Release);
        assert_eq!(block.arm(), None);
        block
            .ready
            .store((VERSION + 0x10000) | YIELDING, Ordering::Release);
        assert_eq!(block.workload(), None);
        assert_eq!(block.arm(), None);
    }
}
