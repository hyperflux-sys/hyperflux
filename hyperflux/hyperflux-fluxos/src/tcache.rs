pub use hyperflux_common::tcache::{Tcache, TcacheLocal, TcacheOps, TcacheShared};

use crate::percpu::preempt_is_disabled;

#[inline]
pub fn tcache_alloc_preempt_disabled<T, O, const MAG_SIZE: usize, const DEPOT_CAP: usize>(
    tc: &Tcache<'_, T, O, MAG_SIZE, DEPOT_CAP>,
    local: &mut TcacheLocal<T>,
) -> *mut T
where
    O: TcacheOps,
{
    debug_assert!(preempt_is_disabled());
    tc.alloc(local)
}

#[inline]
pub fn tcache_free_preempt_disabled<T, O, const MAG_SIZE: usize, const DEPOT_CAP: usize>(
    tc: &Tcache<'_, T, O, MAG_SIZE, DEPOT_CAP>,
    local: &mut TcacheLocal<T>,
    item: *mut T,
) where
    O: TcacheOps,
{
    debug_assert!(preempt_is_disabled());
    tc.free(local, item);
}
