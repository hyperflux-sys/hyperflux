//! Thread-local variables, for guests that use the Rust standard library.
//!
//! The compiler finds a thread-local variable at a fixed distance below the
//! address in the FS base register. Every thread has a block with its own copies
//! at the top of its stack:
//!
//! ```text
//!   stack_base                                        FS base   stack_top
//!   | guard page | stack ...  <- grows | variables ... | address |
//! ```
//!
//! The word at the FS base holds that address itself, as the ABI wants. The
//! scheduler sets the register each time it resumes a thread, on whatever vCPU.
//! Nothing needs to save it, because threads never change it.

use core::ptr::addr_of;

unsafe extern "C" {
    // Bounds and alignment of the initial values, from the linker script. The
    // initial values end at `_data_end`, and zeros follow up to `_end`.
    static __fluxos_tls_start: u8;
    static __fluxos_tls_data_end: u8;
    static __fluxos_tls_end: u8;
    static __fluxos_tls_align: u8;
    /// The end of a block for code that no thread runs.
    static __fluxos_boot_tls_end: u8;
}

/// Alignment of the FS base. The linker script allows no variable more than this.
const MAX_ALIGN: usize = 128;

/// Bytes of a block that lie below the FS base.
fn variables_size() -> usize {
    let size = addr_of!(__fluxos_tls_end) as usize - addr_of!(__fluxos_tls_start) as usize;
    // The address of this symbol is the number itself.
    size.next_multiple_of((addr_of!(__fluxos_tls_align) as usize).max(1))
}

/// The most that a block takes from the stack it is on.
pub(crate) fn max_block_size() -> usize {
    variables_size() + size_of::<usize>() + MAX_ALIGN
}

/// Writes a new block that ends at or below `top`. Returns the FS base to use with
/// it and where the stack can start.
///
/// # Safety
/// `max_block_size()` bytes below `top` are writable and unused.
pub(crate) unsafe fn init_block(top: *mut u8) -> (usize, *mut u8) {
    let base = (top as usize - size_of::<usize>()) & !(MAX_ALIGN - 1);
    let variables = top.wrapping_sub(top as usize - base + variables_size());
    let initial = addr_of!(__fluxos_tls_start);
    let initialized = addr_of!(__fluxos_tls_data_end) as usize - initial as usize;
    unsafe {
        initial.copy_to_nonoverlapping(variables, initialized);
        variables
            .add(initialized)
            .write_bytes(0, variables_size() - initialized);
        variables.add(variables_size()).cast::<usize>().write(base);
    }
    let stack_top = variables.wrapping_sub(variables as usize % 16);
    (base, stack_top)
}

/// Sets up the block for code that no thread runs, on the first vCPU.
///
/// FluxOS itself has no thread-local variables. But a panic in it is reported by
/// the standard library, which has some.
///
/// # Safety
/// The memory after the data is zeroed, and no vCPU uses the block yet.
pub(crate) unsafe fn init_boot_block() {
    let end = addr_of!(__fluxos_boot_tls_end).cast_mut();
    unsafe { init_block(end) };
    use_boot_block();
}

/// Uses that block until this vCPU runs its first thread.
pub(crate) fn use_boot_block() {
    let end = addr_of!(__fluxos_boot_tls_end) as usize;
    unsafe { set_base((end - size_of::<usize>()) & !(MAX_ALIGN - 1)) };
}

/// Makes the thread-local variables those of the block with this FS base.
///
/// # Safety
/// `base` comes from `init_block`, and that block is still there.
#[inline]
pub(crate) unsafe fn set_base(base: usize) {
    unsafe {
        core::arch::asm!("wrfsbase {}", in(reg) base, options(nostack, preserves_flags));
    }
}
