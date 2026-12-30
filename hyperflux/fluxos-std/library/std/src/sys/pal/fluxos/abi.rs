//! Every function that `std` calls in FluxOS.
//!
//! `hyperflux-fluxos/src/std_support.rs` defines them. The two files are not
//! checked against each other by the compiler: change them together.
//!
//! A function that can fail returns 0 or a positive result, or one of the
//! `ERROR_*` codes negated.

use crate::ffi::c_void;

pub const ERROR_OUT_OF_MEMORY: i32 = 1;
pub const ERROR_NOT_FOUND: i32 = 2;
pub const ERROR_PERMISSION_DENIED: i32 = 3;
pub const ERROR_NOT_A_DIRECTORY: i32 = 4;
pub const ERROR_IS_A_DIRECTORY: i32 = 5;
pub const ERROR_INVALID_INPUT: i32 = 6;
pub const ERROR_READ_ONLY: i32 = 7;
pub const ERROR_IO: i32 = 8;
pub const ERROR_TOO_MANY_OPEN_FILES: i32 = 9;
pub const ERROR_NAME_TOO_LONG: i32 = 10;
pub const ERROR_TOO_MANY_SYMLINKS: i32 = 11;
pub const ERROR_OUTSIDE_DIRECTORY: i32 = 12;

pub const KIND_FILE: u8 = 1;
pub const KIND_DIRECTORY: u8 = 2;
pub const KIND_SYMLINK: u8 = 3;

/// A buffer of this size holds any path that FluxOS returns.
pub const MAX_PATH_LEN: usize = 2000;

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

#[repr(C)]
#[derive(Clone, Copy)]
pub struct Metadata {
    /// Size of a file in bytes.
    pub size: u64,
    /// Time of the last change in nanoseconds since 1970.
    pub modified: u64,
    /// One of `KIND_*`, or another number for anything else.
    pub kind: u8,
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

    // Files are read-only. Paths have any bytes and need no NUL at the end; one that
    // does not start with a slash is relative to the root. Buffers can be
    // uninitialized.

    /// Returns a handle for the regular file. `fluxos_close` must consume it.
    pub fn fluxos_file_open(path: *const u8, len: usize) -> i32;
    /// Returns the number of bytes read, 0 at the end of the file.
    pub fn fluxos_file_read(file: u32, buffer: *mut u8, len: usize, offset: u64) -> i32;
    pub fn fluxos_file_metadata(file: u32, metadata: *mut Metadata) -> i32;

    /// Returns a handle for the directory. `fluxos_close` must consume it.
    pub fn fluxos_dir_open(path: *const u8, len: usize) -> i32;
    /// Fills the buffer, of at least 280 bytes, with the next entries. Returns how many
    /// bytes they have, 0 at the end. An entry has one of `KIND_*` (1 byte), the length
    /// of the name (2 bytes, little-endian), and the name.
    pub fn fluxos_dir_read(directory: u32, buffer: *mut u8, len: usize) -> i32;

    pub safe fn fluxos_close(handle: u32);

    pub fn fluxos_path_metadata(
        path: *const u8,
        len: usize,
        follow_symlink: bool,
        metadata: *mut Metadata,
    ) -> i32;
    /// Stores the path without symlinks, `.` and `..`, and returns its length.
    pub fn fluxos_path_canonicalize(
        path: *const u8,
        len: usize,
        buffer: *mut u8,
        buffer_len: usize,
    ) -> i32;
}
