//! Cache-line placement for state that different cores write.

use core::ops::{Deref, DerefMut};

/// Bytes `CachePadded` aligns to. Intel's L2 spatial prefetcher fetches cache
/// lines in aligned 128-byte pairs, so two values in one pair still contend.
pub const CACHE_PAD_BYTES: usize = 128;

/// Gives `T` its own pair of cache lines.
///
/// A value written by one core shares nothing with a neighbour written by
/// another, wherever the linker or allocator places them. Use it for state
/// that is hot and written from more than one core, such as per-vCPU or
/// per-lane slots of a shared array, or a contended atomic next to
/// read-mostly fields.
#[derive(Debug, Default)]
#[repr(C, align(128))]
pub struct CachePadded<T> {
    value: T,
}

const _: () = assert!(core::mem::align_of::<CachePadded<u8>>() == CACHE_PAD_BYTES);

impl<T> CachePadded<T> {
    pub const fn new(value: T) -> Self {
        Self { value }
    }

    pub fn into_inner(self) -> T {
        self.value
    }
}

impl<T> Deref for CachePadded<T> {
    type Target = T;

    fn deref(&self) -> &T {
        &self.value
    }
}

impl<T> DerefMut for CachePadded<T> {
    fn deref_mut(&mut self) -> &mut T {
        &mut self.value
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use core::sync::atomic::AtomicU64;

    #[test]
    fn neighbours_never_share_a_line_pair() {
        let slots: [CachePadded<AtomicU64>; 4] = Default::default();
        for pair in slots.windows(2) {
            let a = &*pair[0] as *const AtomicU64 as usize;
            let b = &*pair[1] as *const AtomicU64 as usize;
            assert_eq!(a % CACHE_PAD_BYTES, 0);
            assert!(b - a >= CACHE_PAD_BYTES);
        }
    }
}
