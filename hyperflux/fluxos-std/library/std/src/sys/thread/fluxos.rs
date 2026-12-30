use crate::ffi::c_void;
use crate::num::NonZero;
use crate::sys::pal::{abi, cvt};
use crate::thread::ThreadInit;
use crate::time::Duration;
use crate::{io, mem, ptr};

pub struct Thread {
    handle: *mut c_void,
}

// SAFETY: a handle can be used by any one thread, and nothing can be done with a
// reference to one.
unsafe impl Send for Thread {}
unsafe impl Sync for Thread {}

/// Threads all have stacks of one size, so there is no reason to ask for more.
pub const DEFAULT_MIN_STACK_SIZE: usize = 0;

impl Thread {
    // unsafe: see thread::Builder::spawn_unchecked for safety requirements
    pub unsafe fn new(stack_size: usize, init: Box<ThreadInit>) -> io::Result<Thread> {
        if stack_size > abi::fluxos_thread_stack_size() {
            return Err(io::const_error!(
                io::ErrorKind::InvalidInput,
                "FluxOS threads have a fixed stack, which is smaller than requested; \
                 FLUXOS_THREAD_STACK_KB sets its size when the program is built",
            ));
        }

        let init = Box::into_raw(init);
        let mut handle = ptr::null_mut();
        // SAFETY: `handle` can be written, and `thread_start` takes `init` over.
        let result =
            cvt(unsafe { abi::fluxos_thread_spawn(thread_start, init.cast(), &mut handle) });
        match result {
            Ok(_) => Ok(Thread { handle }),
            Err(error) => {
                // SAFETY: there is no thread that could have taken it.
                drop(unsafe { Box::from_raw(init) });
                Err(error)
            }
        }
    }

    pub fn join(self) {
        // SAFETY: the handle is not used again.
        unsafe { abi::fluxos_thread_join(self.handle) };
        mem::forget(self);
    }
}

impl Drop for Thread {
    fn drop(&mut self) {
        // SAFETY: the handle is not used again.
        unsafe { abi::fluxos_thread_detach(self.handle) }
    }
}

extern "C" fn thread_start(init: *mut c_void) {
    // SAFETY: `Thread::new` passes a box that it gives up.
    let init = unsafe { Box::from_raw(init.cast::<ThreadInit>()) };
    let rust_start = init.init();
    rust_start();

    // SAFETY: this is the end of the thread.
    unsafe { crate::sys::thread_local::destructors::run() };
    crate::rt::thread_cleanup();
}

pub fn available_parallelism() -> io::Result<NonZero<usize>> {
    NonZero::new(abi::fluxos_available_parallelism()).ok_or(io::Error::UNKNOWN_THREAD_COUNT)
}

pub fn yield_now() {
    abi::fluxos_thread_yield()
}

pub fn sleep(duration: Duration) {
    abi::fluxos_thread_sleep(duration.as_nanos().try_into().unwrap_or(u64::MAX))
}
