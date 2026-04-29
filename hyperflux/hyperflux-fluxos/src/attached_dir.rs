//! FluxOS guest-side client for the `attached_dir` subsystem.
//!
//! Implements the guest-facing API of the host's `attached_dir` service.
//!
//! **`no_std`:** only `core` is used. No `std` imports anywhere in this
//! module.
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
use core::mem;
use core::ptr;

use hyperflux_common::attached_dir::{
    ATTACHED_DIR_ABI_VERSION, ATTACHED_DIR_BLOCK_BASE, ATTACHED_DIR_PORT,
    ATTACHED_DIR_REQUEST_OFFSET, ATTACHED_DIR_RESPONSE_OFFSET, MAX_CHUNK_SIZE, OP_CLOSE, OP_OPEN,
    OP_OPEN_DIR, OP_READ,
};
use hyperflux_common::attached_dir::{AttachedDirRequest, AttachedDirResponse};

// Re-export the shared types from hyperflux_common so callers need only one
// import path. DO NOT redeclare these types here.
pub use hyperflux_common::attached_dir::AttachedDir;
pub use hyperflux_common::attached_dir::AttachedDirError;

use crate::sync::Mutex;

// ── Global lock ──────────────────────────────────────────────────────────────

/// Guest-side serializer for the attached_dir transport.
///
/// Must be held for the **entire** "write request → doorbell → read response"
/// sequence. Never held across unrelated guest code paths or across blocking
/// operations.
static ATTACHED_DIR_LOCK: Mutex<()> = Mutex::new(());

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

// ── Transport helpers ────────────────────────────────────────────────────────

/// Pointer to the request region at GPA `0x000E_0000`.
#[inline]
fn request_ptr() -> *mut AttachedDirRequest {
    (ATTACHED_DIR_BLOCK_BASE as usize + ATTACHED_DIR_REQUEST_OFFSET) as *mut AttachedDirRequest
}

/// Pointer to the response region at GPA `0x000E_0800`.
#[inline]
fn response_ptr() -> *const AttachedDirResponse {
    (ATTACHED_DIR_BLOCK_BASE as usize + ATTACHED_DIR_RESPONSE_OFFSET) as *const AttachedDirResponse
}

/// Zero the request block then fill the fields used by `op_kind`.
///
/// Zeroing first guarantees all `_pad*` / `_reserved` bytes are zero.
/// Field writes use `ptr::write_unaligned` + `addr_of_mut!` to handle the
/// `repr(C, packed)` layout without UB.
///
/// # Safety
/// Caller **must** hold `ATTACHED_DIR_LOCK` before calling this function,
/// and must call [`doorbell`] immediately after.
unsafe fn write_request_block(
    op_kind: u8,
    dir_handle: u8,
    file_handle: u32,
    offset: u64,
    len: u64,
    guest_dst_gpa: u64,
    path: &[u8],
) {
    let base = request_ptr() as *mut u8;
    unsafe {
        // Zero all 2048 bytes — covers _pad1, _pad2, _pad3, and _reserved.
        ptr::write_bytes(base, 0, mem::size_of::<AttachedDirRequest>());

        let req = request_ptr();
        ptr::write_unaligned(
            core::ptr::addr_of_mut!((*req).abi_version),
            ATTACHED_DIR_ABI_VERSION,
        );
        ptr::write_unaligned(core::ptr::addr_of_mut!((*req).op_kind), op_kind);
        ptr::write_unaligned(core::ptr::addr_of_mut!((*req).dir_handle), dir_handle);
        ptr::write_unaligned(core::ptr::addr_of_mut!((*req).file_handle), file_handle);
        ptr::write_unaligned(core::ptr::addr_of_mut!((*req).offset), offset);
        ptr::write_unaligned(core::ptr::addr_of_mut!((*req).len), len);
        ptr::write_unaligned(core::ptr::addr_of_mut!((*req).guest_dst_gpa), guest_dst_gpa);
        if !path.is_empty() {
            ptr::write_unaligned(core::ptr::addr_of_mut!((*req).path_len), path.len() as u16);
            ptr::copy_nonoverlapping(
                path.as_ptr(),
                core::ptr::addr_of_mut!((*req).path_bytes) as *mut u8,
                path.len(),
            );
        }
    }
}

/// Read `(error, bytes_read_or_handle, file_size)` from the response block.
///
/// Uses `addr_of!` + `read_unaligned` — the struct is `repr(C, packed)` so
/// creating a reference to a field is undefined behaviour. Field offsets:
/// `error` at byte 4, `bytes_read_or_handle` at byte 8, `file_size` at byte 16.
///
/// # Safety
/// Caller must have fired the doorbell and resumed from the VMEXIT.
unsafe fn read_response_block() -> (u32, u64, u64) {
    let resp = response_ptr();
    unsafe {
        let error: u32 = ptr::read_unaligned(core::ptr::addr_of!((*resp).error));
        let val: u64 = ptr::read_unaligned(core::ptr::addr_of!((*resp).bytes_read_or_handle));
        let file_size: u64 = ptr::read_unaligned(core::ptr::addr_of!((*resp).file_size));
        (error, val, file_size)
    }
}

/// Ring the attached_dir PIO doorbell.
///
/// Writes byte `0` to `ATTACHED_DIR_PORT = 0x540`. The value is ignored by
/// the host; the I/O write itself is what triggers the `VmExit::IoOut`.
///
/// # Safety
/// `write_request_block` must be called and fenced before this.
#[inline]
unsafe fn doorbell() {
    unsafe {
        core::arch::asm!(
            "out dx, al",
            in("dx") ATTACHED_DIR_PORT,
            in("al") 0u8,
            options(nomem, nostack),
        );
    }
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
    let bytes = label.as_bytes();
    // Quick local check before the round-trip: label must fit in path_bytes.
    if bytes.len() > 256 {
        return Err(AttachedDirError::InvalidLabel);
    }

    let _guard = ATTACHED_DIR_LOCK.lock();
    unsafe {
        write_request_block(OP_OPEN_DIR, 0, 0, 0, 0, 0, bytes);
        doorbell();
        let (error, val, _file_size) = read_response_block();
        if error != 0 {
            return Err(AttachedDirError::from_u32(error));
        }
        Ok(AttachedDir { idx: val as u8 })
    }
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
        let bytes = path.as_bytes();
        if bytes.len() > 256 {
            return Err(AttachedDirError::PathTooLong);
        }

        let _guard = ATTACHED_DIR_LOCK.lock();
        unsafe {
            write_request_block(OP_OPEN, self.idx, 0, 0, 0, 0, bytes);
            doorbell();
            let (error, handle_val, file_size) = read_response_block();
            if error != 0 {
                return Err(AttachedDirError::from_u32(error));
            }
            Ok(AttachedFile {
                handle: handle_val as u32,
                pos: 0,
                size: file_size,
                _marker: PhantomData,
            })
        }
    }
}

// ── AttachedFile impl ────────────────────────────────────────────────────────

impl AttachedFile {
    /// Read bytes from the file into `buf` starting at the current position.
    ///
    /// Reads larger than `MAX_CHUNK_SIZE` (16 MiB) are split into sequential
    /// `OP_READ` round-trips. `self.pos` is advanced by the
    /// number of bytes actually read. Returns `Ok(0)` on EOF.
    pub fn read(&mut self, buf: &mut [u8]) -> Result<usize, AttachedDirError> {
        let mut total = 0;
        while total < buf.len() {
            let chunk_len = core::cmp::min(buf.len() - total, MAX_CHUNK_SIZE);
            let got = self.read_single_chunk(&mut buf[total..total + chunk_len])?;
            total += got;
            self.pos += got as u64;
            if got < chunk_len {
                // EOF or short read — stop iterating.
                break;
            }
        }
        Ok(total)
    }

    /// Issue a single `OP_READ` hypercall for at most `MAX_CHUNK_SIZE` bytes.
    ///
    /// # GPA invariant
    /// `buf.as_mut_ptr()` is cast directly to a guest-physical address.
    /// This is valid **only** because FluxOS runs under an identity-mapped
    /// physical/virtual address space — every heap virtual address equals
    /// its guest-physical address.
    fn read_single_chunk(&mut self, buf: &mut [u8]) -> Result<usize, AttachedDirError> {
        // Identity-mapped heap: virtual address == guest-physical address.
        let gpa = buf.as_mut_ptr() as u64;
        let _guard = ATTACHED_DIR_LOCK.lock();
        unsafe {
            write_request_block(
                OP_READ,
                0,
                self.handle,
                self.pos,
                buf.len() as u64,
                gpa,
                &[],
            );
            doorbell();
            let (error, bytes_read, _file_size) = read_response_block();
            if error != 0 {
                return Err(AttachedDirError::from_u32(error));
            }
            Ok(bytes_read as usize)
        }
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
    ///
    /// Errors are swallowed — the handle is being released regardless and
    /// `Drop` cannot propagate errors.
    fn drop(&mut self) {
        let _guard = ATTACHED_DIR_LOCK.lock();
        unsafe {
            write_request_block(OP_CLOSE, 0, self.handle, 0, 0, 0, &[]);
            doorbell();
            // Intentionally discard the response.
            let _ = read_response_block();
        }
    }
}
