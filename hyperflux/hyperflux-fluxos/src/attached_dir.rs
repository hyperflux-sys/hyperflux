//! FluxOS guest-side client for the `attached_dir` subsystem.
//!
//! ## Usage
//!
//! ```ignore
//! use hyperflux_fluxos::{open_attached_dir, AttachedDirExt};
//!
//! let dir = open_attached_dir("data").unwrap();
//! let mut file = dir.open("/file.bin").unwrap();
//! let mut buf = alloc::vec![0u8; file.size() as usize];
//! file.read(&mut buf).unwrap();
//! ```

use core::marker::PhantomData;
use core::mem::MaybeUninit;
use core::sync::atomic::{AtomicU64, Ordering};
use core::time::Duration;

use hyperflux_common::MAX_SUPPORTED_MEMORY;
use hyperflux_common::attached_dir::{
    ATTACHED_DIR_PORT, AttachedDirCall, AttachedDirResponse, CallList, CallState,
    FINISHED_CALLS_ADDR, MAX_CHUNK_SIZE, OP_CLOSE, OP_OPEN, OP_OPEN_DIR, OP_READ,
};

use crate::thread::Thread;
use crate::wait_list::ThreadRef;

// Re-export the shared types from hyperflux_common so callers need only one
// import path. DO NOT redeclare these types here.
pub use hyperflux_common::attached_dir::AttachedDir;
pub use hyperflux_common::attached_dir::AttachedDirError;

// ── Transport ────────────────────────────────────────────────────────────────

/// What a thread asks the host for. The path and the buffer, which must be on the heap, stay
/// borrowed until the host has answered.
pub(crate) struct Call<'a> {
    call: AttachedDirCall,
    _borrowed: PhantomData<&'a mut [u8]>,
}

impl<'a> Call<'a> {
    pub(crate) fn new(op_kind: u8) -> Self {
        Self {
            call: AttachedDirCall::new(op_kind),
            _borrowed: PhantomData,
        }
    }

    // Guest memory is identity-mapped, so addresses here are also physical addresses.

    pub(crate) fn path(mut self, dir_handle: u8, path: &'a [u8]) -> Result<Self, AttachedDirError> {
        let request = &mut self.call.request;
        request.dir_handle = dir_handle;
        request.path = path.as_ptr() as u64;
        request.path_len = u16::try_from(path.len()).map_err(|_| AttachedDirError::PathTooLong)?;
        Ok(self)
    }

    pub(crate) fn file(mut self, handle: u32) -> Self {
        self.call.request.file_handle = handle;
        self
    }

    pub(crate) fn offset(mut self, offset: u64) -> Self {
        self.call.request.offset = offset;
        self
    }

    /// Uses at most `MAX_CHUNK_SIZE` bytes of `buffer`.
    pub(crate) fn buffer(mut self, buffer: &'a mut [MaybeUninit<u8>]) -> Self {
        self.call.request.buffer = buffer.as_mut_ptr() as u64;
        self.call.request.len = buffer.len().min(MAX_CHUNK_SIZE) as u32;
        self
    }

    /// Has the host carry out the call.
    ///
    /// If the host has to wait, for example for a disk, only this thread waits: the vCPU runs
    /// others or gives up its core.
    ///
    /// Every call is on the stack of its thread, so threads need no lock, and one can move
    /// to another vCPU between any two instructions.
    pub(crate) fn make(mut self) -> Result<AttachedDirResponse, AttachedDirError> {
        loop {
            ring(&mut self.call);
            match CallState::from_u8(self.call.response.state) {
                CallState::Done => break,
                CallState::Pending => {
                    wait_until_finished(&self.call.guest_data);
                    break;
                }
                // That many calls are under way that one will be over soon.
                CallState::Busy => wait_a_moment(),
            }
        }
        // SAFETY: the host has written it, maybe after the compiler could see a write last.
        let response = unsafe { (&raw const self.call.response).read_volatile() };
        match AttachedDirError::from_u32(response.error) {
            AttachedDirError::Ok => Ok(response),
            error => Err(error),
        }
    }
}

/// Lets the host handle `call`.
fn ring(call: &mut AttachedDirCall) {
    const _: () = assert!(MAX_SUPPORTED_MEMORY <= 1 << 32);
    let address = &raw mut *call as usize as u32;
    // SAFETY: the host reads and writes only `call`, reads the path in it, and writes only to
    // the buffer in it.
    unsafe {
        core::arch::asm!(
            "out dx, eax",
            in("dx") ATTACHED_DIR_PORT,
            in("eax") address,
            options(nostack, preserves_flags),
        );
    }
}

fn wait_a_moment() {
    const MOMENT: Duration = Duration::from_micros(100);
    if can_sleep() {
        crate::time::sleep(MOMENT);
    } else {
        core::hint::spin_loop();
    }
}

fn can_sleep() -> bool {
    crate::sched::current_thread_can_park() && !crate::percpu::preempt_is_disabled()
}

// The field `guest_data` of a call is 0, or the thread that waits for the call, with a
// reference, or this.
const FINISHED: u64 = 1;

/// Waits until [`wake_finished_calls`] has found the call with this field.
fn wait_until_finished(state: &AtomicU64) {
    if can_sleep() {
        // SAFETY: the current thread exists.
        let thread = unsafe { ThreadRef::new(crate::sched::current_thread_ptr()) }.into_raw();
        let registered =
            state.compare_exchange(0, thread as u64, Ordering::AcqRel, Ordering::Acquire);
        if registered.is_err() {
            // The host was faster.
            // SAFETY: it comes from `into_raw` above, and nobody else has seen it.
            drop(unsafe { ThreadRef::from_raw(thread) });
        }
    }
    loop {
        match state.load(Ordering::Acquire) {
            FINISHED => return,
            0 => {
                // This thread cannot sleep, and maybe no scheduler runs yet.
                crate::host_events::wake_waiting_threads();
                core::hint::spin_loop();
            }
            _ => {
                // This can also end for another reason.
                let _ = crate::sched::park_current_external_io(None);
            }
        }
    }
}

/// Wakes the threads whose calls the host has finished.
pub(crate) fn wake_finished_calls() {
    // SAFETY: both sides use the list only through atomics, and nothing else is there.
    let finished = unsafe { &*(FINISHED_CALLS_ADDR as *const CallList) };
    let mut next = finished.take();
    while next != 0 {
        // SAFETY: a call stays where it is until it is marked as finished, which happens only
        // here. Only what follows uses it before.
        let call = unsafe { &*(next as *const AttachedDirCall) };
        next = call.next.load(Ordering::Relaxed);
        // From here on, the thread can go on, and then the call is gone.
        let thread = call.guest_data.swap(FINISHED, Ordering::AcqRel);
        if thread != 0 {
            // SAFETY: it comes from `into_raw` in `wait_until_finished`, and the swap took it
            // out. The thread can exit from here on, so the reference has to last until after
            // the wake.
            let thread = unsafe { ThreadRef::from_raw(thread as *mut Thread) };
            crate::sched::unpark_thread(thread.as_ptr());
        }
    }
}

pub(crate) fn close(handle: u32) {
    // It fails only for a handle that is not open.
    let _ = Call::new(OP_CLOSE).file(handle).make();
}

// ── Entry point ──────────────────────────────────────────────────────────────

/// Resolve `label` to an immortal [`AttachedDir`] handle (`OP_OPEN_DIR`).
///
/// The same label always maps to the same handle for the VM's entire lifetime
/// — calling this multiple times with the same label is idempotent.
///
/// # Errors
/// - [`AttachedDirError::LabelNotFound`] — label is not in the VM's attachment
///   table.
/// - [`AttachedDirError::InvalidLabel`] — label exceeds 32 bytes or contains
///   forbidden characters.
/// - [`AttachedDirError::NotConfigured`] — no directories are attached.
/// - [`AttachedDirError::InvalidArgument`] — ABI version mismatch.
pub fn open_attached_dir(label: &str) -> Result<AttachedDir, AttachedDirError> {
    let call = Call::new(OP_OPEN_DIR).path(0, label.as_bytes())?;
    let response = call.make().map_err(|error| match error {
        // No label is that long or empty.
        AttachedDirError::PathTooLong | AttachedDirError::InvalidPath => {
            AttachedDirError::InvalidLabel
        }
        error => error,
    })?;
    Ok(AttachedDir {
        idx: response.value as u8,
    })
}

// ── AttachedDirExt trait ─────────────────────────────────────────────────────

/// Extension trait that adds guest-side file operations to [`AttachedDir`].
///
/// [`AttachedDir`] is defined in `hyperflux_common` so inherent methods cannot
/// live in this crate (Rust orphan rules). Import this trait to call `.open()`
/// on a directory handle.
///
/// The trait is re-exported at the `hyperflux_fluxos` crate root so a single
/// `use hyperflux_fluxos::AttachedDirExt;` is enough.
pub trait AttachedDirExt {
    /// Open `path` within this directory (`OP_OPEN`).
    ///
    /// Returns an [`AttachedFile`] positioned at byte offset 0, with the file
    /// size recorded at open time in [`AttachedFile::size`]. Errors are
    /// [`AttachedDirError`] values reported by the host.
    fn open(&self, path: &str) -> Result<AttachedFile, AttachedDirError>;
}

impl AttachedDirExt for AttachedDir {
    fn open(&self, path: &str) -> Result<AttachedFile, AttachedDirError> {
        let response = Call::new(OP_OPEN).path(self.idx, path.as_bytes())?.make()?;
        Ok(AttachedFile {
            handle: response.value as u32,
            pos: 0,
            size: response.file_size,
            _marker: PhantomData,
        })
    }
}

// ── AttachedFile ─────────────────────────────────────────────────────────────

/// An open file within an attached directory.
///
/// - **`!Copy`**: owns the host-side file handle.
/// - **`!Send + !Sync`**: enforced via `PhantomData<*const ()>`.
///   Exactly one uThread may own a file at a time; cross-uThread transfer
///   needs its own synchronization, which this API does not provide.
/// - **`Drop`**: fires `OP_CLOSE` to release the host-side file descriptor.
pub struct AttachedFile {
    handle: u32,
    pos: u64,
    size: u64,
    /// Makes `AttachedFile` `!Send` and `!Sync`.
    _marker: PhantomData<*const ()>,
}

impl AttachedFile {
    /// Read bytes from the file into `buf`, which must be on the heap, starting at
    /// the current position.
    ///
    /// Returns less than the size of `buf` only at the end of the file. `self.pos` is
    /// advanced by the number of bytes read.
    pub fn read(&mut self, buf: &mut [u8]) -> Result<usize, AttachedDirError> {
        // SAFETY: the layout is the same, and the host only writes bytes to it.
        let buf = unsafe { &mut *(&raw mut *buf as *mut [MaybeUninit<u8>]) };
        let mut total = 0;
        while total < buf.len() {
            let call = Call::new(OP_READ).file(self.handle).offset(self.pos);
            let got = call.buffer(&mut buf[total..]).make()?.value as usize;
            if got == 0 {
                break;
            }
            total += got;
            self.pos += got as u64;
        }
        Ok(total)
    }

    /// Seek to byte offset `pos` (guest-local; no host round-trip).
    #[inline]
    pub fn seek(&mut self, pos: u64) {
        self.pos = pos;
    }

    /// Current read position in bytes (guest-local).
    #[inline]
    pub fn pos(&self) -> u64 {
        self.pos
    }

    /// File size as recorded at open time (guest-local).
    #[inline]
    pub fn size(&self) -> u64 {
        self.size
    }
}

impl Drop for AttachedFile {
    /// Release the host-side file handle via `OP_CLOSE`.
    fn drop(&mut self) {
        close(self.handle);
    }
}
