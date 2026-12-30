//! Bindings to FluxOS, the HyperFlux guest runtime.

#![deny(unsafe_op_in_unsafe_fn)]

use crate::io;

pub mod abi;

// SAFETY: must be called only once during runtime initialization.
pub unsafe fn init(_argc: isize, _argv: *const *const u8, _sigpipe: u8) {}

// SAFETY: must be called only once during runtime cleanup.
pub unsafe fn cleanup() {}

/// The error of an operation that FluxOS does not have.
///
/// It also calls a function of the given name, which nothing defines. A program
/// that can reach the operation therefore does not link, and the linker names it.
/// A program for which the error is good enough defines the function itself.
pub(crate) macro unsupported_operation($name:ident) {{
    unsafe extern "C" {
        safe fn $name();
    }
    $name();
    crate::sys::pal::unsupported_err()
}}

pub fn unsupported<T>() -> io::Result<T> {
    Err(unsupported_err())
}

pub fn unsupported_err() -> io::Error {
    io::Error::UNSUPPORTED_PLATFORM
}

pub fn abort_internal() -> ! {
    abi::fluxos_abort()
}

/// Turns a negative result into the error that it stands for.
pub fn cvt(result: i32) -> io::Result<u32> {
    u32::try_from(result).map_err(|_| io::Error::from_raw_os_error(-result))
}

/// Runs the program. FluxOS calls it in the first thread.
#[cfg(not(test))]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn fluxos_std_main() -> ! {
    unsafe extern "C" {
        // The compiler generates it. It calls the `main` of the program.
        fn main(argc: isize, argv: *const *const u8) -> i32;
    }

    // SAFETY: `init` ignores the arguments.
    let status = unsafe { main(0, crate::ptr::null()) };
    // SAFETY: this is the end of the thread.
    unsafe { crate::sys::thread_local::destructors::run() };
    crate::rt::thread_cleanup();
    abi::fluxos_exit(status)
}
