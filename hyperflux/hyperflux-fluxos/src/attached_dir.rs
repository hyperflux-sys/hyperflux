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

use hyperflux_common::MAX_SUPPORTED_MEMORY;
use hyperflux_common::attached_dir::{
    ATTACHED_DIR_PORT, AttachedDirCall, MAX_CHUNK_SIZE, OP_CLOSE, OP_OPEN, OP_OPEN_DIR, OP_READ,
};

// Re-export the shared types from hyperflux_common so callers need only one
// import path. DO NOT redeclare these types here.
pub use hyperflux_common::attached_dir::AttachedDir;
pub use hyperflux_common::attached_dir::AttachedDirError;

// ── Transport ────────────────────────────────────────────────────────────────

/// Has the host carry out `call`. An operation that returns data writes it to
/// `buffer`, which must be on the heap; the others take an empty one.
///
/// Every call is on the stack of its thread, so threads need no lock, and one can move
/// to another vCPU between any two instructions.
pub(crate) fn call_host(
    call: &mut AttachedDirCall,
    buffer: &mut [MaybeUninit<u8>],
) -> Result<(), AttachedDirError> {
    // Guest memory is identity-mapped, so these are also the physical addresses.
    call.request.guest_dst_gpa = buffer.as_mut_ptr() as u64;
    call.request.len = buffer.len() as u64;
    const _: () = assert!(MAX_SUPPORTED_MEMORY <= 1 << 32);
    let address = &raw mut *call as usize as u32;
    // SAFETY: the host reads and writes only `call`, and writes only to `buffer`.
    unsafe {
        core::arch::asm!(
            "out dx, eax",
            in("dx") ATTACHED_DIR_PORT,
            in("eax") address,
            options(nostack, preserves_flags),
        );
    }
    match AttachedDirError::from_u32(call.response.error) {
        AttachedDirError::Ok => Ok(()),
        error => Err(error),
    }
}

pub(crate) fn close(handle: u32) {
    let mut call = AttachedDirCall::new(OP_CLOSE);
    call.request.file_handle = handle;
    // It fails only for a handle that is not open.
    let _ = call_host(&mut call, &mut []);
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
    let mut call = AttachedDirCall::new(OP_OPEN_DIR);
    call.request
        .set_path(label.as_bytes())
        .map_err(|_| AttachedDirError::InvalidLabel)?;
    call_host(&mut call, &mut [])?;
    Ok(AttachedDir {
        idx: call.response.value as u8,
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
        let mut call = AttachedDirCall::new(OP_OPEN);
        call.request.dir_handle = self.idx;
        call.request.set_path(path.as_bytes())?;
        call_host(&mut call, &mut [])?;
        Ok(AttachedFile {
            handle: call.response.value as u32,
            pos: 0,
            size: call.response.file_size,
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
    /// Reads larger than `MAX_CHUNK_SIZE` (16 MiB) are split into sequential
    /// `OP_READ` round-trips. `self.pos` is advanced by the
    /// number of bytes actually read. Returns `Ok(0)` on EOF.
    pub fn read(&mut self, buf: &mut [u8]) -> Result<usize, AttachedDirError> {
        // SAFETY: the layout is the same, and the host only writes bytes to it.
        let buf = unsafe { &mut *(&raw mut *buf as *mut [MaybeUninit<u8>]) };
        let mut total = 0;
        for chunk in buf.chunks_mut(MAX_CHUNK_SIZE) {
            let mut call = AttachedDirCall::new(OP_READ);
            call.request.file_handle = self.handle;
            call.request.offset = self.pos;
            call_host(&mut call, chunk)?;
            let got = call.response.value as usize;
            total += got;
            self.pos += got as u64;
            if got < chunk.len() {
                // EOF or short read — stop iterating.
                break;
            }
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
