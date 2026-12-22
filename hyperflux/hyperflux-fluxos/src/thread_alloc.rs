use core::mem::size_of;

use crate::slab::{slab_alloc_batch, slab_free_batch};
use crate::tcache::{Tcache, TcacheOps, TcacheShared};
use crate::thread::Thread;

pub struct ThreadSlabBackend;

impl TcacheOps for ThreadSlabBackend {
    fn alloc_batch(&self, count: usize, items: &mut [*mut u8]) -> usize {
        slab_alloc_batch(size_of::<Thread>(), &mut items[..count])
    }

    fn free_batch(&self, count: usize, items: &[*mut u8]) {
        slab_free_batch(size_of::<Thread>(), &items[..count]);
    }
}

pub static THREAD_SLAB_BACKEND: ThreadSlabBackend = ThreadSlabBackend;
pub static THREAD_TCACHE_SHARED: TcacheShared = TcacheShared::new();

pub fn make_thread_tcache() -> Tcache<'static, Thread, ThreadSlabBackend> {
    Tcache::new(&THREAD_SLAB_BACKEND, &THREAD_TCACHE_SHARED)
}
