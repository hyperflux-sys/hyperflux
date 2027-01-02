//! What the Rust standard library calls in FluxOS, and how a program that uses it
//! starts and ends.
//!
//! `fluxos-std/library/std/src/sys/pal/fluxos/abi.rs` declares these functions and
//! says what each one does. The compiler does not compare the two files: change
//! them together.

use alloc::boxed::Box;
use core::alloc::{GlobalAlloc, Layout};
use core::ffi::{c_char, c_int, c_void};
use core::mem::MaybeUninit;
use core::num::NonZeroI32;
use core::ptr::addr_of;
use core::sync::atomic::{AtomicU8, AtomicU32, AtomicUsize, Ordering};
use core::time::Duration;

use hyperflux_common::{NetError, PAGE_SIZE, SHUTDOWN_CODE_PANIC};

use crate::ending;
use crate::fluxos::runtime;
use crate::fs;
use crate::global_heap::HEAP_ALLOCATOR;
use crate::net::{
    self, PollError, PollEvent, PollWaker, Poller, SocketAddrV4, TcpListener, TcpStream,
};
use crate::thread::JoinHandle;
use crate::time::Instant;

/// The number is from `abi.rs`.
const ERROR_OUT_OF_MEMORY: i32 = 1;

/// Declares that the program works although FluxOS does not have some operations
/// of the standard library.
///
/// The linker rejects a program that can reach such an operation, and names it.
/// Accept that name only after checking what the program does without the
/// operation: it then fails with `ErrorKind::Unsupported` when it runs.
///
/// ```rust,ignore
/// hyperflux_fluxos::accept_unsupported!(fluxos_unsupported_process_spawn);
/// ```
#[macro_export]
macro_rules! accept_unsupported {
    ($($name:ident),+ $(,)?) => {
        $(
            #[unsafe(no_mangle)]
            extern "C" fn $name() {}
        )+
    };
}

/// Where every vCPU starts. The stack pointer is the end of its boot stack, and a
/// function that uses SSE registers must be called, not jumped to, to find its
/// stack aligned.
#[unsafe(no_mangle)]
#[unsafe(naked)]
extern "C" fn _start() -> ! {
    core::arch::naked_asm!("call {start}", "ud2", start = sym start)
}

extern "C" fn start() -> ! {
    crate::__fluxos_entry(run_program)
}

/// Runs in the first thread, so the program's functions can use all of `std`.
fn run_program() {
    unsafe extern "C" {
        /// In the standard library. Calls the program's `main`.
        fn fluxos_std_main() -> !;
    }
    unsafe {
        run_functions_before_main();
        fluxos_std_main()
    }
}

/// A function that runs before `main`, with what Linux gives it: the number of
/// arguments, the arguments and the environment.
type BeforeMain = unsafe extern "C" fn(c_int, *const *const c_char, *const *const c_char);

/// Calls the functions that the program and its libraries registered, for example in
/// C with `__attribute__((constructor))`.
///
/// # Safety
/// Must be called once, before `main`.
unsafe fn run_functions_before_main() {
    unsafe extern "C" {
        // From the linker script. The list may be empty.
        static __fluxos_init_array_start: [BeforeMain; 0];
        static __fluxos_init_array_end: [BeforeMain; 0];
    }
    /// The null pointer at the end of an empty list. A function may keep its address.
    static NOTHING: usize = 0;

    let nothing = addr_of!(NOTHING).cast();
    let mut next = addr_of!(__fluxos_init_array_start).cast::<BeforeMain>();
    while next < addr_of!(__fluxos_init_array_end).cast() {
        unsafe {
            (*next)(0, nothing, nothing);
            next = next.add(1);
        }
    }
}

/// Calls the functions that are registered to run when the program ends, for example in
/// C with `__attribute__((destructor))`. Only for the thread that ends the program.
fn run_functions_after_main() {
    type AfterMain = unsafe extern "C" fn();
    unsafe extern "C" {
        // From the linker script. The list may be empty.
        static __fluxos_fini_array_start: [AfterMain; 0];
        static __fluxos_fini_array_end: [AfterMain; 0];
    }
    /// How many functions it has called. One of them may end the program again, and then
    /// the ones after it are still to run.
    static CALLED: AtomicUsize = AtomicUsize::new(0);

    let start = addr_of!(__fluxos_fini_array_start).cast::<AfterMain>();
    let end = addr_of!(__fluxos_fini_array_end).cast::<AfterMain>();
    let count = (end as usize - start as usize) / size_of::<AfterMain>();
    while CALLED.load(Ordering::Relaxed) < count {
        let called = CALLED.fetch_add(1, Ordering::Relaxed);
        // SAFETY: the linker script put `count` functions there, and each runs once.
        unsafe { (*start.add(count - 1 - called))() };
    }
}

#[unsafe(no_mangle)]
extern "C" fn fluxos_abort() -> ! {
    ending::ignore_crash_if_program_is_over();
    // The caller has printed why. A preemption would set this thread aside and
    // leave the VM running.
    crate::interrupts::local_irq_disable();
    crate::signal_shutdown(SHUTDOWN_CODE_PANIC, 0);
    crate::__fluxos_halt_forever()
}

#[unsafe(no_mangle)]
extern "C" fn fluxos_exit(status: i32) -> ! {
    ending::begin();
    run_functions_after_main();
    // As on Linux, the lowest eight bits count.
    ending::finish(status as u8)
}

#[unsafe(no_mangle)]
unsafe extern "C" fn fluxos_alloc(size: usize, align: usize) -> *mut u8 {
    unsafe { HEAP_ALLOCATOR.alloc(Layout::from_size_align_unchecked(size, align)) }
}

#[unsafe(no_mangle)]
unsafe extern "C" fn fluxos_dealloc(block: *mut u8, size: usize, align: usize) {
    unsafe { HEAP_ALLOCATOR.dealloc(block, Layout::from_size_align_unchecked(size, align)) }
}

#[unsafe(no_mangle)]
unsafe extern "C" fn fluxos_thread_spawn(
    entry: extern "C" fn(*mut c_void),
    argument: *mut c_void,
    handle: *mut *mut c_void,
) -> i32 {
    match crate::spawn_closure(Box::new(move || entry(argument))) {
        Ok(thread) => {
            unsafe { handle.write(thread.into_raw().cast()) };
            0
        }
        Err(_) => -ERROR_OUT_OF_MEMORY,
    }
}

#[unsafe(no_mangle)]
unsafe extern "C" fn fluxos_thread_join(handle: *mut c_void) {
    JoinHandle::new(handle.cast()).join();
}

#[unsafe(no_mangle)]
unsafe extern "C" fn fluxos_thread_detach(handle: *mut c_void) {
    JoinHandle::new(handle.cast()).detach();
}

#[unsafe(no_mangle)]
extern "C" fn fluxos_thread_yield() {
    crate::yield_now();
}

#[unsafe(no_mangle)]
extern "C" fn fluxos_thread_sleep(nanoseconds: u64) {
    crate::time::sleep(Duration::from_nanos(nanoseconds));
}

#[unsafe(no_mangle)]
extern "C" fn fluxos_thread_stack_size() -> usize {
    crate::thread::THREAD_STACK_SIZE - PAGE_SIZE - crate::tls::max_block_size()
}

#[unsafe(no_mangle)]
extern "C" fn fluxos_available_parallelism() -> usize {
    crate::available_parallelism()
}

#[unsafe(no_mangle)]
unsafe extern "C" fn fluxos_futex_wait(futex: *const u32, expected: u32, timeout: u64) -> bool {
    let futex = unsafe { AtomicU32::from_ptr(futex.cast_mut()) };
    let timeout = (timeout != u64::MAX).then(|| Duration::from_nanos(timeout));
    crate::futex::wait(futex, expected, timeout)
}

#[unsafe(no_mangle)]
extern "C" fn fluxos_futex_wake(futex: *const u32, count: u32) -> u32 {
    crate::futex::wake(futex as usize, count)
}

#[unsafe(no_mangle)]
extern "C" fn fluxos_monotonic_time() -> u64 {
    Instant::now().since_zero().as_nanos() as u64
}

#[unsafe(no_mangle)]
extern "C" fn fluxos_system_time() -> u64 {
    crate::time::unix_time().as_nanos() as u64
}

#[unsafe(no_mangle)]
unsafe extern "C" fn fluxos_random(data: *mut u8, len: usize) {
    // `getrandom` passes memory that nothing has written yet.
    let data = unsafe { core::slice::from_raw_parts_mut(data.cast::<MaybeUninit<u8>>(), len) };
    for chunk in data.chunks_mut(size_of::<u64>()) {
        chunk.write_copy_of_slice(&random_u64().to_ne_bytes()[..chunk.len()]);
    }
}

/// What the package `getrandom` calls, from version 0.3 on, on a system that it does
/// not know. `rustc-wrapper.sh` tells it to.
///
/// It declares the result as `Result<(), getrandom::Error>`. That type cannot be named
/// here, and is not the same type in 0.3 and 0.4, which both call this function. In
/// both it is a struct with a `NonZeroI32` as its only field, so the compiler returns
/// it in the same way as the type below.
#[unsafe(no_mangle)]
unsafe fn __getrandom_v03_custom(data: *mut u8, len: usize) -> Result<(), NonZeroI32> {
    unsafe { fluxos_random(data, len) };
    Ok(())
}

/// The same for `getrandom` 0.2 with its feature `custom`. 0 means success.
#[unsafe(no_mangle)]
unsafe fn __getrandom_custom(data: *mut u8, len: usize) -> u32 {
    unsafe { fluxos_random(data, len) };
    0
}

/// A number from the CPU's random number generator.
fn random_u64() -> u64 {
    const UNKNOWN: u8 = 0;
    const MISSING: u8 = 1;
    const PRESENT: u8 = 2;
    // CPUID leaves the VM, so ask once.
    static RDRAND: AtomicU8 = AtomicU8::new(UNKNOWN);
    if RDRAND.load(Ordering::Relaxed) == UNKNOWN {
        let present = core::arch::x86_64::__cpuid(1).ecx & (1 << 30) != 0;
        RDRAND.store(if present { PRESENT } else { MISSING }, Ordering::Relaxed);
    }
    assert!(
        RDRAND.load(Ordering::Relaxed) == PRESENT,
        "no source of random numbers: the CPU does not have the RDRAND instruction"
    );

    // It can have none ready for a moment. Intel advises to try 10 times.
    for _ in 0..10 {
        let (value, valid): (u64, u8);
        unsafe {
            core::arch::asm!(
                "rdrand {}",
                "setc {}",
                out(reg) value,
                out(reg_byte) valid,
                options(nomem, nostack),
            );
        }
        if valid != 0 {
            return value;
        }
    }
    panic!("the random number generator of the CPU does not answer");
}

/// The value of `result`, or the negated number of its error.
fn value_or_error(result: Result<usize, fs::Error>) -> i32 {
    match result {
        // Guest memory is smaller than 2 GB, and so is what a call returns.
        Ok(value) => value as i32,
        Err(error) => -(error as i32),
    }
}

#[unsafe(no_mangle)]
unsafe extern "C" fn fluxos_file_open(
    path: *const u8,
    len: usize,
    file: *mut *mut fs::File,
) -> i32 {
    let path = unsafe { core::slice::from_raw_parts(path, len) };
    value_or_error(fs::open(path).map(|opened| {
        unsafe { file.write(Box::into_raw(Box::new(opened))) };
        0
    }))
}

#[unsafe(no_mangle)]
unsafe extern "C" fn fluxos_file_read(
    file: *const fs::File,
    buffer: *mut MaybeUninit<u8>,
    len: usize,
    offset: u64,
) -> i32 {
    let buffer = unsafe { core::slice::from_raw_parts_mut(buffer, len) };
    value_or_error(fs::read_at(unsafe { &*file }, buffer, offset))
}

#[unsafe(no_mangle)]
unsafe extern "C" fn fluxos_file_metadata(
    file: *const fs::File,
    metadata: *mut fs::Metadata,
) -> i32 {
    value_or_error(fs::file_metadata(unsafe { &*file }).map(|result| {
        unsafe { metadata.write(result) };
        0
    }))
}

#[unsafe(no_mangle)]
unsafe extern "C" fn fluxos_file_close(file: *mut fs::File) {
    drop(unsafe { Box::from_raw(file) });
}

#[unsafe(no_mangle)]
unsafe extern "C" fn fluxos_dir_open(
    path: *const u8,
    path_len: usize,
    buffer: *mut MaybeUninit<u8>,
    len: usize,
    directory: *mut fs::Directory,
) -> i32 {
    let path = unsafe { core::slice::from_raw_parts(path, path_len) };
    let buffer = unsafe { core::slice::from_raw_parts_mut(buffer, len) };
    value_or_error(fs::open_dir(path, buffer).map(|entries| {
        unsafe { directory.write(entries.directory) };
        entries.len
    }))
}

#[unsafe(no_mangle)]
unsafe extern "C" fn fluxos_dir_read(
    directory: *mut fs::Directory,
    buffer: *mut MaybeUninit<u8>,
    len: usize,
) -> i32 {
    let buffer = unsafe { core::slice::from_raw_parts_mut(buffer, len) };
    value_or_error(
        fs::read_dir(unsafe { directory.read() }, buffer).map(|entries| {
            unsafe { directory.write(entries.directory) };
            entries.len
        }),
    )
}

#[unsafe(no_mangle)]
extern "C" fn fluxos_dir_close(directory: fs::Directory) {
    fs::close_dir(directory);
}

#[unsafe(no_mangle)]
unsafe extern "C" fn fluxos_path_metadata(
    path: *const u8,
    len: usize,
    follow_symlink: bool,
    metadata: *mut fs::Metadata,
) -> i32 {
    let path = unsafe { core::slice::from_raw_parts(path, len) };
    value_or_error(fs::metadata(path, follow_symlink).map(|result| {
        unsafe { metadata.write(result) };
        0
    }))
}

#[unsafe(no_mangle)]
unsafe extern "C" fn fluxos_path_canonicalize(
    path: *const u8,
    len: usize,
    buffer: *mut MaybeUninit<u8>,
    buffer_len: usize,
) -> i32 {
    let path = unsafe { core::slice::from_raw_parts(path, len) };
    let buffer = unsafe { core::slice::from_raw_parts_mut(buffer, buffer_len) };
    value_or_error(fs::canonicalize(path, buffer))
}

/// The numbers are from `abi.rs`.
const ERROR_WOULD_BLOCK: i32 = 20;

fn net_error(error: NetError) -> i32 {
    match error {
        NetError::TooManyConns => ERROR_OUT_OF_MEMORY,
        NetError::InvalidArg => 6,
        NetError::Success | NetError::BadConnId | NetError::Internal => 8,
        NetError::ConnectionRefused => 13,
        NetError::AddrInUse => 14,
        NetError::TimedOut => 15,
        NetError::NetworkUnreachable => 16,
        NetError::ConnectionReset => 17,
        NetError::HostUnreachable => 18,
        NetError::BrokenPipe => 19,
    }
}

/// Like `value_or_error`. `None` means that the time was up.
fn value_or_net_error(result: Result<Option<usize>, NetError>) -> i32 {
    match result {
        Ok(Some(value)) => value as i32,
        Ok(None) => -ERROR_WOULD_BLOCK,
        Err(error) => -net_error(error),
    }
}

/// Stores a handle for what a call returned. It is a pointer, from `Box::into_raw`.
unsafe fn store_handle<T>(result: Result<Option<T>, NetError>, handle: *mut *mut T) -> i32 {
    value_or_net_error(result.map(|value| {
        value.map(|value| {
            unsafe { handle.write(Box::into_raw(Box::new(value))) };
            0
        })
    }))
}

fn time_limit(nanoseconds: u64) -> Option<Duration> {
    (nanoseconds != u64::MAX).then(|| Duration::from_nanos(nanoseconds))
}

#[repr(C)]
struct SocketAddress {
    ip: u32,
    port: u16,
}

impl From<SocketAddrV4> for SocketAddress {
    fn from(address: SocketAddrV4) -> Self {
        Self {
            ip: address.ip().into_u32(),
            port: address.port(),
        }
    }
}

#[unsafe(no_mangle)]
extern "C" fn fluxos_ipv4_address() -> u32 {
    net::local_ip().map_or(0, |ip| ip.into_u32())
}

#[unsafe(no_mangle)]
unsafe extern "C" fn fluxos_tcp_connect(
    address: SocketAddress,
    timeout: u64,
    stream: *mut *mut TcpStream,
) -> i32 {
    let address = (address.ip, address.port);
    let result = match time_limit(timeout) {
        None => TcpStream::connect(address),
        Some(timeout) => TcpStream::connect_timeout(address, timeout),
    };
    unsafe { store_handle(result.map(Some), stream) }
}

#[unsafe(no_mangle)]
unsafe extern "C" fn fluxos_tcp_receive(
    stream: &TcpStream,
    buffer: *mut u8,
    len: usize,
    timeout: u64,
    peek: bool,
) -> i32 {
    // It can be uninitialized, and `recv_within` only writes to it.
    let buffer = unsafe { core::slice::from_raw_parts_mut(buffer, len) };
    value_or_net_error(stream.recv_within(buffer, peek, time_limit(timeout)))
}

#[unsafe(no_mangle)]
unsafe extern "C" fn fluxos_tcp_send(
    stream: &TcpStream,
    data: *const u8,
    len: usize,
    timeout: u64,
) -> i32 {
    // The result has to fit. A caller sends the rest with another call.
    let len = len.min(i32::MAX as usize);
    let data = unsafe { core::slice::from_raw_parts(data, len) };
    value_or_net_error(stream.send_within(data, time_limit(timeout)))
}

#[unsafe(no_mangle)]
extern "C" fn fluxos_tcp_shutdown(stream: &TcpStream, receiving: bool, sending: bool) {
    if receiving {
        stream.shutdown_recv();
    }
    if sending {
        stream.shutdown_send();
    }
}

#[unsafe(no_mangle)]
extern "C" fn fluxos_tcp_addresses(
    stream: &TcpStream,
    addresses: &mut [MaybeUninit<SocketAddress>; 2],
) -> i32 {
    let result = stream.local_addr().and_then(|local| {
        addresses[0].write(local.into());
        addresses[1].write(stream.peer_addr()?.into());
        Ok(Some(0))
    });
    value_or_net_error(result)
}

#[unsafe(no_mangle)]
extern "C" fn fluxos_tcp_error(stream: &TcpStream) -> i32 {
    stream.error().map_or(0, |error| -net_error(error))
}

#[unsafe(no_mangle)]
unsafe extern "C" fn fluxos_tcp_close(stream: *mut TcpStream) {
    drop(unsafe { Box::from_raw(stream) });
}

#[unsafe(no_mangle)]
unsafe extern "C" fn fluxos_tcp_listen(port: u16, listener: *mut *mut TcpListener) -> i32 {
    // `std` has no parameter for it. This is what `net.core.somaxconn` is on Linux, and
    // memory is needed only for connections that are there.
    const BACKLOG: u32 = 4096;
    unsafe { store_handle(TcpListener::bind(port, BACKLOG).map(Some), listener) }
}

#[unsafe(no_mangle)]
extern "C" fn fluxos_tcp_listener_port(listener: &TcpListener) -> i32 {
    value_or_net_error(listener.port().map(|port| Some(port.into())))
}

#[unsafe(no_mangle)]
unsafe extern "C" fn fluxos_tcp_accept(
    listener: &TcpListener,
    timeout: u64,
    stream: *mut *mut TcpStream,
) -> i32 {
    let result = match time_limit(timeout) {
        None => listener.accept().map(Some),
        Some(Duration::ZERO) => listener.try_accept(),
        Some(timeout) => listener.accept_timeout(timeout),
    };
    unsafe { store_handle(result, stream) }
}

#[unsafe(no_mangle)]
unsafe extern "C" fn fluxos_tcp_listener_close(listener: *mut TcpListener) {
    drop(unsafe { Box::from_raw(listener) });
}

#[unsafe(no_mangle)]
unsafe extern "C" fn fluxos_tcp_start_connect(
    address: SocketAddress,
    stream: *mut *mut TcpStream,
) -> i32 {
    let result = TcpStream::start_connect((address.ip, address.port));
    unsafe { store_handle(result.map(Some), stream) }
}

#[unsafe(no_mangle)]
extern "C" fn fluxos_tcp_is_connecting(stream: &TcpStream) -> bool {
    stream.is_connecting()
}

#[unsafe(no_mangle)]
extern "C" fn fluxos_poller_new() -> *mut Poller {
    Box::into_raw(Box::new(Poller::new()))
}

#[unsafe(no_mangle)]
unsafe extern "C" fn fluxos_poller_wait(
    poller: &Poller,
    events: *mut PollEvent,
    len: usize,
    timeout: u64,
) -> usize {
    let events = unsafe { core::slice::from_raw_parts_mut(events, len) };
    poller.wait(events, time_limit(timeout))
}

#[unsafe(no_mangle)]
unsafe extern "C" fn fluxos_poller_close(poller: *mut Poller) {
    drop(unsafe { Box::from_raw(poller) });
}

#[unsafe(no_mangle)]
extern "C" fn fluxos_waker_new(poller: &Poller, token: usize) -> *mut PollWaker {
    Box::into_raw(Box::new(poller.waker(token)))
}

#[unsafe(no_mangle)]
extern "C" fn fluxos_waker_wake(waker: &PollWaker) {
    waker.wake();
}

#[unsafe(no_mangle)]
unsafe extern "C" fn fluxos_waker_close(waker: *mut PollWaker) {
    drop(unsafe { Box::from_raw(waker) });
}

/// The numbers are from `abi.rs`.
fn value_or_poll_error(result: Result<(), PollError>) -> i32 {
    match result {
        Ok(()) => 0,
        Err(PollError::NotRegistered) => -2,
        Err(PollError::AlreadyRegistered) => -21,
    }
}

#[unsafe(no_mangle)]
extern "C" fn fluxos_tcp_register(
    stream: &TcpStream,
    poller: &Poller,
    token: usize,
    interest: u8,
) -> i32 {
    value_or_poll_error(stream.register(poller, token, interest))
}

#[unsafe(no_mangle)]
extern "C" fn fluxos_tcp_reregister(
    stream: &TcpStream,
    poller: &Poller,
    token: usize,
    interest: u8,
) -> i32 {
    value_or_poll_error(stream.reregister(poller, token, interest))
}

#[unsafe(no_mangle)]
extern "C" fn fluxos_tcp_deregister(stream: &TcpStream, poller: &Poller) -> i32 {
    value_or_poll_error(stream.deregister(poller))
}

#[unsafe(no_mangle)]
extern "C" fn fluxos_tcp_listener_register(
    listener: &TcpListener,
    poller: &Poller,
    token: usize,
    interest: u8,
) -> i32 {
    value_or_poll_error(listener.register(poller, token, interest))
}

#[unsafe(no_mangle)]
extern "C" fn fluxos_tcp_listener_reregister(
    listener: &TcpListener,
    poller: &Poller,
    token: usize,
    interest: u8,
) -> i32 {
    value_or_poll_error(listener.reregister(poller, token, interest))
}

#[unsafe(no_mangle)]
extern "C" fn fluxos_tcp_listener_deregister(listener: &TcpListener, poller: &Poller) -> i32 {
    value_or_poll_error(listener.deregister(poller))
}

/// Bytes that never change, or null.
#[repr(C)]
struct StaticBytes {
    data: *const u8,
    len: usize,
}

impl From<Option<&'static str>> for StaticBytes {
    fn from(text: Option<&'static str>) -> Self {
        Self {
            data: text.map_or(core::ptr::null(), str::as_ptr),
            len: text.map_or(0, str::len),
        }
    }
}

#[unsafe(no_mangle)]
extern "C" fn fluxos_argument(index: usize) -> StaticBytes {
    runtime::args().nth(index).into()
}

#[unsafe(no_mangle)]
unsafe extern "C" fn fluxos_environment(index: usize, value: *mut StaticBytes) -> StaticBytes {
    let variable = runtime::env().nth(index);
    unsafe { value.write(variable.map(|(_, value)| value).into()) };
    variable.map(|(name, _)| name).into()
}

#[unsafe(no_mangle)]
unsafe extern "C" fn fluxos_console_write(data: *const u8, len: usize) {
    for &byte in unsafe { core::slice::from_raw_parts(data, len) } {
        crate::serial::serial_write_byte(byte);
    }
}
