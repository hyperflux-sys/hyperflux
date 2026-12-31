//! What the Rust standard library calls in FluxOS, and how a program that uses it
//! starts and ends.
//!
//! `fluxos-std/library/std/src/sys/pal/fluxos/abi.rs` declares these functions and
//! says what each one does. The compiler does not compare the two files: change
//! them together.

use alloc::boxed::Box;
use core::alloc::{GlobalAlloc, Layout};
use core::ffi::c_void;
use core::mem::MaybeUninit;
use core::num::NonZeroI32;
use core::sync::atomic::{AtomicU8, AtomicU32, Ordering};
use core::time::Duration;

use hyperflux_common::{PAGE_SIZE, SHUTDOWN_CODE_OK, SHUTDOWN_CODE_PANIC};

use crate::fluxos::runtime;
use crate::fs;
use crate::global_heap::HEAP_ALLOCATOR;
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

fn run_program() {
    unsafe extern "C" {
        /// In the standard library. Calls the program's `main`.
        fn fluxos_std_main() -> !;
    }
    unsafe { fluxos_std_main() }
}

#[unsafe(no_mangle)]
extern "C" fn fluxos_abort() -> ! {
    // The caller has printed why. A preemption would set this thread aside and
    // leave the VM running.
    crate::interrupts::local_irq_disable();
    crate::signal_shutdown(SHUTDOWN_CODE_PANIC);
    crate::__fluxos_halt_forever()
}

#[unsafe(no_mangle)]
extern "C" fn fluxos_exit(status: i32) -> ! {
    if status != 0 {
        crate::serial_println!("PANIC: the program ended with status {status}");
        fluxos_abort();
    }
    crate::signal_shutdown(SHUTDOWN_CODE_OK);
    // Fluxion keeps the VM until it is destroyed. It must be able to take the core.
    loop {
        crate::thread::park();
    }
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
    // A late wake from something the thread waited for before can end a sleep
    // early.
    let start = Instant::now();
    let duration = Duration::from_nanos(nanoseconds);
    loop {
        let remaining = duration.saturating_sub(start.elapsed());
        if remaining.is_zero() {
            return;
        }
        crate::time::sleep(remaining);
    }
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
unsafe extern "C" fn fluxos_file_open(path: *const u8, len: usize) -> i32 {
    let path = unsafe { core::slice::from_raw_parts(path, len) };
    value_or_error(fs::open(path).map(|handle| handle as usize))
}

#[unsafe(no_mangle)]
unsafe extern "C" fn fluxos_file_read(
    file: u32,
    buffer: *mut MaybeUninit<u8>,
    len: usize,
    offset: u64,
) -> i32 {
    let buffer = unsafe { core::slice::from_raw_parts_mut(buffer, len) };
    value_or_error(fs::read_at(file, buffer, offset))
}

#[unsafe(no_mangle)]
unsafe extern "C" fn fluxos_file_metadata(file: u32, metadata: *mut fs::Metadata) -> i32 {
    value_or_error(fs::file_metadata(file).map(|result| {
        unsafe { metadata.write(result) };
        0
    }))
}

#[unsafe(no_mangle)]
unsafe extern "C" fn fluxos_dir_open(path: *const u8, len: usize) -> i32 {
    let path = unsafe { core::slice::from_raw_parts(path, len) };
    value_or_error(fs::open_dir(path).map(|handle| handle as usize))
}

#[unsafe(no_mangle)]
unsafe extern "C" fn fluxos_dir_read(
    directory: u32,
    buffer: *mut MaybeUninit<u8>,
    len: usize,
) -> i32 {
    let buffer = unsafe { core::slice::from_raw_parts_mut(buffer, len) };
    value_or_error(fs::read_dir(directory, buffer))
}

#[unsafe(no_mangle)]
extern "C" fn fluxos_close(handle: u32) {
    fs::close(handle);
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
    buffer: *mut u8,
    buffer_len: usize,
) -> i32 {
    let path = unsafe { core::slice::from_raw_parts(path, len) };
    let buffer = unsafe { core::slice::from_raw_parts_mut(buffer, buffer_len) };
    value_or_error(fs::canonicalize(path, buffer))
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
