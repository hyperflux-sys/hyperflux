//! Optional per-vCPU runtime-resume evidence. Never authorizes ownership.
//! The host arms only a quiescent vCPU with no outstanding command. The guest
//! captures the token BEFORE reading Activate, and acknowledges that snapshot.
use core::sync::atomic::{AtomicU64, Ordering};

pub const BASE: u64 = super::transfer_probe::TRANSFER_PROBE_ADDR + 2048;
// Version 2 requires an ordered guest timestamp at the runtime resume marker.
pub const VERSION: u64 = 2;
#[repr(C, align(32))]
#[derive(Default)]
pub struct RuntimeTransfer {
    ready: AtomicU64,
    request: AtomicU64,
    ack: AtomicU64,
    guest_tsc: AtomicU64,
}
impl RuntimeTransfer {
    pub fn initialize(&self) {
        self.ready.store(VERSION, Ordering::Release);
    }
    pub fn supported(&self) -> bool {
        self.ready.load(Ordering::Acquire) == VERSION
    }
    pub fn arm(&self, token: u64) {
        self.request.store(token, Ordering::Release);
    }
    pub fn capture(&self) -> u64 {
        self.request.load(Ordering::Acquire)
    }
    pub fn resume(&self, token: u64, tsc: u64) {
        if token != 0 && self.capture() == token && self.ack.load(Ordering::Relaxed) != token {
            self.guest_tsc.store(tsc, Ordering::Relaxed);
            self.ack.store(token, Ordering::Release);
        }
    }
    pub fn observed(&self, token: u64) -> Option<u64> {
        if token == 0 || self.ack.load(Ordering::Acquire) != token {
            return None;
        }
        let tsc = self.guest_tsc.load(Ordering::Relaxed);
        (self.ack.load(Ordering::Acquire) == token).then_some(tsc)
    }
}
pub const fn address(vcpu: usize) -> u64 {
    BASE + vcpu as u64 * 32
}
const _: () = assert!(core::mem::size_of::<RuntimeTransfer>() == 32);
const _: () = assert!(
    BASE >= super::transfer_probe::TRANSFER_PROBE_ADDR
        + core::mem::size_of::<super::transfer_probe::TransferProbe>() as u64
);
const _: () = assert!(address(crate::layout::MAX_SUPPORTED_VCPUS) <= crate::layout::METRICS_BASE);

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn delayed_resume_cannot_acknowledge_a_new_activation() {
        let slot = RuntimeTransfer::default();
        assert!(!slot.supported());
        slot.initialize();
        slot.arm(1);
        let old = slot.capture();
        slot.arm(2);
        slot.resume(old, 100);
        assert_eq!(slot.observed(2), None);
        slot.resume(slot.capture(), 200);
        assert_eq!(slot.observed(2), Some(200));
        slot.arm(0);
        slot.resume(2, 300);
        assert_eq!(slot.observed(2), Some(200));
    }
    #[test]
    fn lanes_and_disabled_marker_are_independent() {
        let a = RuntimeTransfer::default();
        let b = RuntimeTransfer::default();
        a.arm(9);
        b.arm(10);
        a.resume(a.capture(), 123);
        assert_eq!(b.observed(10), None);
        assert_eq!(a.observed(10), None);
        b.resume(0, 456);
        assert_eq!(b.observed(0), None);
    }
}
