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
pub const ERROR_CONNECTION_REFUSED: i32 = 13;
pub const ERROR_ADDRESS_IN_USE: i32 = 14;
pub const ERROR_TIMED_OUT: i32 = 15;
pub const ERROR_NO_NETWORK: i32 = 16;
pub const ERROR_CONNECTION_RESET: i32 = 17;
pub const ERROR_HOST_UNREACHABLE: i32 = 18;
pub const ERROR_BROKEN_PIPE: i32 = 19;
pub const ERROR_WOULD_BLOCK: i32 = 20;
pub const ERROR_ALREADY_EXISTS: i32 = 21;

pub const KIND_FILE: u8 = 1;
pub const KIND_DIRECTORY: u8 = 2;
pub const KIND_SYMLINK: u8 = 3;

/// Stands for no directory.
pub const NO_DIRECTORY: u32 = u32::MAX;

/// A buffer of this size holds any path that FluxOS returns.
pub const MAX_PATH_LEN: usize = 2000;

/// As a time limit in nanoseconds, it never ends.
pub const NO_TIMEOUT: u64 = u64::MAX;

/// What a poller reports. Only the first two can be asked for.
pub const POLL_READABLE: u8 = 1 << 0;
pub const POLL_WRITABLE: u8 = 1 << 1;
pub const POLL_READ_CLOSED: u8 = 1 << 2;
pub const POLL_WRITE_CLOSED: u8 = 1 << 3;
pub const POLL_ERROR: u8 = 1 << 4;

/// The TTL of every IP packet that FluxOS sends.
pub const IP_TTL: u32 = 64;

/// The IPv4 address 10.0.0.1 is 0x0a00_0001.
#[repr(C)]
#[derive(Clone, Copy)]
pub struct SocketAddress {
    pub ip: u32,
    pub port: u16,
}

#[repr(C)]
#[derive(Clone, Copy, Default)]
pub struct PollEvent {
    pub token: usize,
    /// `POLL_*`.
    pub flags: u8,
}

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
    /// Ends the program and its VM, after the functions that are registered to run then.
    /// The host gets the lowest eight bits of the status.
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

    /// Stores a handle for the regular file, which `fluxos_file_close` must consume. Several
    /// threads can use it at once.
    pub fn fluxos_file_open(path: *const u8, len: usize, file: *mut *mut c_void) -> i32;
    /// Returns the number of bytes read. That is 0 only at the end of the file, and can be
    /// less than `len` before.
    pub fn fluxos_file_read(file: *mut c_void, buffer: *mut u8, len: usize, offset: u64) -> i32;
    pub fn fluxos_file_metadata(file: *mut c_void, metadata: *mut Metadata) -> i32;
    pub fn fluxos_file_close(file: *mut c_void);

    /// Fills the buffer, which is on the heap and has at least 280 bytes, with entries of the
    /// directory. Returns how many bytes they have. An entry has one of `KIND_*` (1 byte),
    /// the length of the name (2 bytes, little-endian), and the name.
    ///
    /// Stores a handle for the other entries, which `fluxos_dir_close` must consume. If there
    /// are none, it stores `NO_DIRECTORY`, and nothing is left to close.
    pub fn fluxos_dir_open(
        path: *const u8,
        path_len: usize,
        buffer: *mut u8,
        len: usize,
        directory: *mut u32,
    ) -> i32;
    /// Like `fluxos_dir_open`, with the entries after those. Changes the handle to
    /// `NO_DIRECTORY` at the end.
    pub fn fluxos_dir_read(directory: *mut u32, buffer: *mut u8, len: usize) -> i32;
    pub safe fn fluxos_dir_close(directory: u32);

    pub fn fluxos_path_metadata(
        path: *const u8,
        len: usize,
        follow_symlink: bool,
        metadata: *mut Metadata,
    ) -> i32;
    /// Stores the path without symlinks, `.` and `..`, and returns its length. The buffer is on
    /// the heap.
    pub fn fluxos_path_canonicalize(
        path: *const u8,
        len: usize,
        buffer: *mut u8,
        buffer_len: usize,
    ) -> i32;

    // Network. Several threads can use a handle at once. Calls that wait take a time
    // limit in nanoseconds: 0 does not wait, and `NO_TIMEOUT` waits for as long as it
    // takes. Unless noted, they fail with `ERROR_WOULD_BLOCK` when the time is up.

    /// Returns the address of the VM, or 0 if it has no network.
    pub safe fn fluxos_ipv4_address() -> u32;

    /// Stores a handle, which `fluxos_tcp_close` must consume. Fails with
    /// `ERROR_TIMED_OUT` when the time is up.
    pub fn fluxos_tcp_connect(
        address: SocketAddress,
        timeout: u64,
        stream: *mut *mut c_void,
    ) -> i32;
    /// Returns the number of bytes received, 0 at the end of the data. With `peek`, they
    /// stay for the next call. The buffer can be uninitialized.
    pub fn fluxos_tcp_receive(
        stream: *mut c_void,
        buffer: *mut u8,
        len: usize,
        timeout: u64,
        peek: bool,
    ) -> i32;
    /// Returns the number of bytes sent. That is less than `len` if the time was up or the
    /// connection ended after a part of them.
    pub fn fluxos_tcp_send(stream: *mut c_void, data: *const u8, len: usize, timeout: u64) -> i32;
    pub fn fluxos_tcp_shutdown(stream: *mut c_void, receiving: bool, sending: bool);
    /// Stores the address of this end and that of the other one.
    pub fn fluxos_tcp_addresses(stream: *mut c_void, addresses: *mut [SocketAddress; 2]) -> i32;
    /// Returns 0, or fails with the error that ended the connection.
    pub fn fluxos_tcp_error(stream: *mut c_void) -> i32;
    pub fn fluxos_tcp_close(stream: *mut c_void);

    /// Port 0 means any free one. Stores a handle, which `fluxos_tcp_listener_close` must
    /// consume.
    pub fn fluxos_tcp_listen(port: u16, listener: *mut *mut c_void) -> i32;
    pub fn fluxos_tcp_listener_port(listener: *mut c_void) -> i32;
    /// Stores the same kind of handle as `fluxos_tcp_connect`.
    pub fn fluxos_tcp_accept(listener: *mut c_void, timeout: u64, stream: *mut *mut c_void) -> i32;
    pub fn fluxos_tcp_listener_close(listener: *mut c_void);

    /// Like `fluxos_tcp_connect`, but returns before the other end answers. Until then,
    /// sending and receiving have to wait.
    pub fn fluxos_tcp_start_connect(address: SocketAddress, stream: *mut *mut c_void) -> i32;
    /// Whether the other end has not answered yet.
    pub fn fluxos_tcp_is_connecting(stream: *mut c_void) -> bool;

    // A poller waits for many connections and listeners at once. It reports what has
    // become ready since the last time, and after registering what is ready already.

    /// Returns a handle, which `fluxos_poller_close` must consume.
    pub safe fn fluxos_poller_new() -> *mut c_void;
    /// Returns how many events it has stored, 0 when the time is up.
    pub fn fluxos_poller_wait(
        poller: *mut c_void,
        events: *mut PollEvent,
        len: usize,
        timeout: u64,
    ) -> usize;
    /// What is still registered stays usable, and can be registered elsewhere.
    pub fn fluxos_poller_close(poller: *mut c_void);

    /// Returns a handle, which `fluxos_waker_close` must consume.
    pub fn fluxos_waker_new(poller: *mut c_void, token: usize) -> *mut c_void;
    /// The poller reports `POLL_READABLE`, also if nobody waits at the moment.
    pub fn fluxos_waker_wake(waker: *mut c_void);
    pub fn fluxos_waker_close(waker: *mut c_void);

    // These fail with `ERROR_ALREADY_EXISTS` if there is a registration, and with
    // `ERROR_NOT_FOUND` if there is none with this poller. Closing the connection or the
    // listener ends its registration.

    pub fn fluxos_tcp_register(
        stream: *mut c_void,
        poller: *mut c_void,
        token: usize,
        interest: u8,
    ) -> i32;
    pub fn fluxos_tcp_reregister(
        stream: *mut c_void,
        poller: *mut c_void,
        token: usize,
        interest: u8,
    ) -> i32;
    pub fn fluxos_tcp_deregister(stream: *mut c_void, poller: *mut c_void) -> i32;
    pub fn fluxos_tcp_listener_register(
        listener: *mut c_void,
        poller: *mut c_void,
        token: usize,
        interest: u8,
    ) -> i32;
    pub fn fluxos_tcp_listener_reregister(
        listener: *mut c_void,
        poller: *mut c_void,
        token: usize,
        interest: u8,
    ) -> i32;
    pub fn fluxos_tcp_listener_deregister(listener: *mut c_void, poller: *mut c_void) -> i32;
}
