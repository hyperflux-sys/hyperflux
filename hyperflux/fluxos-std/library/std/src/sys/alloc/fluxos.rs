use super::realloc_fallback;
use crate::alloc::Layout;
use crate::sys::pal::abi;

#[inline]
pub unsafe fn alloc(layout: Layout) -> *mut u8 {
    // SAFETY: the caller passes a valid layout.
    unsafe { abi::fluxos_alloc(layout.size(), layout.align()) }
}

#[inline]
pub unsafe fn dealloc(ptr: *mut u8, layout: Layout) {
    // SAFETY: the caller passes a block and the layout it was allocated with.
    unsafe { abi::fluxos_dealloc(ptr, layout.size(), layout.align()) }
}

#[inline]
pub unsafe fn realloc(ptr: *mut u8, layout: Layout, new_size: usize) -> *mut u8 {
    // SAFETY: as in `dealloc`.
    unsafe { realloc_fallback(ptr, layout, new_size) }
}
