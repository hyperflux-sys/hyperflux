//! Every function that `std` calls in FluxOS.
//!
//! `hyperflux-fluxos/src/std_support.rs` defines them. The two files are not
//! checked against each other by the compiler: change them together.
//!
//! A function that can fail returns 0 or a positive result, or one of the
//! `ERROR_*` codes negated.

use crate::ffi::c_void;

pub const ERROR_OUT_OF_MEMORY: i32 = 1;

/// Bytes that stay valid and unchanged for as long as the VM runs. `data` is
/// null when there are none.
#[repr(C)]
#[derive(Clone, Copy)]
pub struct StaticBytes {
    pub data: *const u8,
    pub len: usize,
}

impl StaticBytes {
    pub fn get(self) -> Option<&'static [u8]> {
        // SAFETY: FluxOS returns null or `len` bytes that never change.
        (!self.data.is_null()).then(|| unsafe { crate::slice::from_raw_parts(self.data, self.len) })
    }
}

unsafe extern "C" {
    /// Stops the VM and reports a crash.
    pub safe fn fluxos_abort() -> !;
    /// Ends the program. The host sees any status but 0 as a crash.
    pub safe fn fluxos_exit(status: i32) -> !;

    /// Returns null when there is no memory.
    pub fn fluxos_alloc(size: usize, align: usize) -> *mut u8;
    pub fn fluxos_dealloc(block: *mut u8, size: usize, align: usize);

    /// Runs `entry(argument)` in a new thread and stores its handle, which
    /// `fluxos_thread_join` or `fluxos_thread_detach` must consume.
    pub fn fluxos_thread_spawn(
        entry: extern "C" fn(*mut c_void),
        argument: *mut c_void,
        handle: *mut *mut c_void,
    ) -> i32;
    pub fn fluxos_thread_join(handle: *mut c_void);
    pub fn fluxos_thread_detach(handle: *mut c_void);
    pub safe fn fluxos_thread_yield();
    pub safe fn fluxos_thread_sleep(nanoseconds: u64);
    /// Usable stack bytes of every thread.
    pub safe fn fluxos_thread_stack_size() -> usize;
    pub safe fn fluxos_available_parallelism() -> usize;

    /// Sleeps while `*futex == expected`. Returns false if `timeout`
    /// nanoseconds passed; `u64::MAX` never does.
    pub fn fluxos_futex_wait(futex: *const u32, expected: u32, timeout: u64) -> bool;
    /// Wakes up to `count` threads and returns how many.
    pub safe fn fluxos_futex_wake(futex: *const u32, count: u32) -> u32;

    /// Nanoseconds since some point before the program started.
    pub safe fn fluxos_monotonic_time() -> u64;
    /// Nanoseconds since 1970-01-01 00:00 UTC.
    pub safe fn fluxos_system_time() -> u64;

    pub fn fluxos_random(data: *mut u8, len: usize);

    pub safe fn fluxos_argument(index: usize) -> StaticBytes;
    /// Returns the name and stores the value.
    pub fn fluxos_environment(index: usize, value: *mut StaticBytes) -> StaticBytes;

    pub fn fluxos_console_write(data: *const u8, len: usize);
}
