use core::mem::size_of;

use crate::slab::{slab_alloc, slab_free};
use crate::tcache::{Tcache, TcacheOps, TcacheShared};
use crate::thread::Thread;

pub struct ThreadSlabBackend;

impl TcacheOps for ThreadSlabBackend {
    fn alloc_batch(&self, count: usize, items: &mut [*mut u8]) -> usize {
        let mut allocated = 0;
        for slot in items.iter_mut().take(count) {
            let ptr = slab_alloc(size_of::<Thread>());
            if ptr.is_null() {
                break;
            }
            *slot = ptr;
            allocated += 1;
        }
        allocated
    }

    fn free_batch(&self, count: usize, items: &[*mut u8]) {
        for &ptr in items.iter().take(count) {
            if !ptr.is_null() {
                slab_free(ptr, size_of::<Thread>());
            }
        }
    }
}

pub static THREAD_SLAB_BACKEND: ThreadSlabBackend = ThreadSlabBackend;
pub static THREAD_TCACHE_SHARED: TcacheShared = TcacheShared::new();

pub fn make_thread_tcache() -> Tcache<'static, Thread, ThreadSlabBackend> {
    Tcache::new(&THREAD_SLAB_BACKEND, &THREAD_TCACHE_SHARED)
}
