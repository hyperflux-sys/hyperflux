use crate::sync::atomic::Atomic;
use crate::sys::pal::abi;
use crate::time::Duration;

/// An atomic for use as a futex that is at least 32-bits but may be larger
pub type Futex = Atomic<Primitive>;
/// Must be the underlying type of Futex
pub type Primitive = u32;

/// An atomic for use as a futex that is at least 8-bits but may be larger.
pub type SmallFutex = Atomic<SmallPrimitive>;
/// Must be the underlying type of SmallFutex
pub type SmallPrimitive = u32;

pub fn futex_wait(futex: &Atomic<u32>, expected: u32, timeout: Option<Duration>) -> bool {
    // A timeout of more than 584 years is none.
    let timeout = timeout
        .and_then(|timeout| timeout.as_nanos().try_into().ok())
        .unwrap_or(u64::MAX);
    // SAFETY: the reference outlives the call.
    unsafe { abi::fluxos_futex_wait(futex.as_ptr(), expected, timeout) }
}

#[inline]
pub fn futex_wake(futex: &Atomic<u32>) -> bool {
    abi::fluxos_futex_wake(futex.as_ptr(), 1) > 0
}

#[inline]
pub fn futex_wake_all(futex: &Atomic<u32>) {
    abi::fluxos_futex_wake(futex.as_ptr(), u32::MAX);
}
