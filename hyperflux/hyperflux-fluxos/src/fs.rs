//! Files, for the Rust standard library. They are read-only.
//!
//! A path is `/LABEL/...`, where `LABEL` names a directory that is attached to the
//! VM. The directory `/` holds all of these. It is also the current directory, so a
//! path without a slash at the start means the same as with one.
//!
//! Everything about where files come from is in this module, so that another
//! filesystem can take the place of attached directories.

use alloc::boxed::Box;
use core::mem::MaybeUninit;
use core::ops::Range;

use hyperflux_common::attached_dir::{
    ANY_DIR, AttachedDirCall, AttachedDirError, AttachedDirResponse, MAX_CHUNK_SIZE, OP_FSTAT,
    OP_LIST, OP_LSTAT, OP_OPEN, OP_OPEN_LIST, OP_READ, OP_RESOLVE, OP_STAT,
};

use crate::attached_dir::{self, call_host};
use crate::page_pool::PAGE_ALLOCATOR;

/// The numbers are those in `abi.rs` of the standard library.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(i32)]
pub enum Error {
    NotFound = 2,
    PermissionDenied = 3,
    NotADirectory = 4,
    IsADirectory = 5,
    InvalidInput = 6,
    Io = 8,
    TooManyOpenFiles = 9,
    NameTooLong = 10,
    TooManySymlinks = 11,
    OutsideDirectory = 12,
}

impl From<AttachedDirError> for Error {
    fn from(error: AttachedDirError) -> Self {
        use AttachedDirError as E;
        match error {
            E::NotFound | E::LabelNotFound | E::NotConfigured => Self::NotFound,
            E::PermissionDenied => Self::PermissionDenied,
            E::NotDirectory => Self::NotADirectory,
            E::IsDirectory => Self::IsADirectory,
            E::HandleTableFull | E::HostOutOfFds => Self::TooManyOpenFiles,
            E::PathTooLong => Self::NameTooLong,
            E::SymlinkRejected => Self::TooManySymlinks,
            E::OutsideDirectory => Self::OutsideDirectory,
            E::InvalidPath
            | E::InvalidLabel
            | E::InvalidArgument
            | E::InvalidHandle
            | E::BufferTooSmall
            | E::InvalidGpa => Self::InvalidInput,
            E::Ok | E::HostIoError | E::InvalidOpKind => Self::Io,
        }
    }
}

type Result<T> = core::result::Result<T, Error>;

/// The layout is that in `abi.rs` of the standard library.
#[repr(C)]
pub struct Metadata {
    /// Size of a file in bytes.
    size: u64,
    /// Time of the last change in nanoseconds since 1970.
    modified: u64,
    /// The number of a `FileKind`.
    kind: u8,
}

impl From<&AttachedDirResponse> for Metadata {
    fn from(response: &AttachedDirResponse) -> Self {
        Self {
            size: response.file_size,
            modified: response.modified_ns,
            kind: response.kind,
        }
    }
}

/// An open file or directory. The caller closes it.
pub type Handle = u32;

pub fn open(path: &[u8]) -> Result<Handle> {
    Ok(call_with_path(OP_OPEN, path)?.response.value as Handle)
}

/// Opens a directory for `read_dir`.
pub fn open_dir(path: &[u8]) -> Result<Handle> {
    Ok(call_with_path(OP_OPEN_LIST, path)?.response.value as Handle)
}

pub fn close(handle: Handle) {
    attached_dir::close(handle);
}

/// Returns 0 at the end of the file. Can read less than there is.
pub fn read_at(handle: Handle, buffer: &mut [MaybeUninit<u8>], offset: u64) -> Result<usize> {
    call_for_data(OP_READ, handle, buffer, offset)
}

/// Fills `buffer` with the next entries, in the format of `OP_LIST`. Returns 0 at the
/// end.
pub fn read_dir(handle: Handle, buffer: &mut [MaybeUninit<u8>]) -> Result<usize> {
    call_for_data(OP_LIST, handle, buffer, 0)
}

pub fn metadata(path: &[u8], follow_symlink: bool) -> Result<Metadata> {
    let op_kind = if follow_symlink { OP_STAT } else { OP_LSTAT };
    Ok(Metadata::from(&call_with_path(op_kind, path)?.response))
}

pub fn file_metadata(handle: Handle) -> Result<Metadata> {
    let mut call = AttachedDirCall::new(OP_FSTAT);
    call.request.file_handle = handle;
    call_host(&mut call, &mut [])?;
    Ok(Metadata::from(&call.response))
}

/// Writes the path without symlinks, `.` and `..` to `buffer`. Returns its length.
pub fn canonicalize(path: &[u8], buffer: &mut [u8]) -> Result<usize> {
    let call = call_with_path(OP_RESOLVE, path)?;
    let path = call.response.path()?;
    buffer
        .get_mut(..path.len())
        .ok_or(Error::NameTooLong)?
        .copy_from_slice(path);
    Ok(path.len())
}

fn call_with_path(op_kind: u8, path: &[u8]) -> Result<AttachedDirCall> {
    if path.is_empty() {
        return Err(Error::NotFound);
    }
    let mut call = AttachedDirCall::new(op_kind);
    call.request.dir_handle = ANY_DIR;
    let start = usize::from(path[0] != b'/');
    call.request.path_bytes[0] = b'/';
    call.request
        .path_bytes
        .get_mut(start..start + path.len())
        .ok_or(Error::NameTooLong)?
        .copy_from_slice(path);
    call.request.path_len = (start + path.len()) as u16;
    call_host(&mut call, &mut [])?;
    Ok(call)
}

fn call_for_data(
    op_kind: u8,
    handle: Handle,
    buffer: &mut [MaybeUninit<u8>],
    offset: u64,
) -> Result<usize> {
    /// Enough for what programs have on a stack.
    const COPY_SIZE: usize = 64 * 1024;

    if buffer.is_empty() {
        return Ok(0);
    }
    if !is_on_heap(buffer.as_ptr_range()) {
        // The host writes only to the heap.
        let mut copy = Box::new_uninit_slice(buffer.len().min(COPY_SIZE));
        let len = call_for_data(op_kind, handle, &mut copy, offset)?;
        buffer[..len].copy_from_slice(&copy[..len]);
        return Ok(len);
    }

    let mut call = AttachedDirCall::new(op_kind);
    call.request.file_handle = handle;
    call.request.offset = offset;
    let len = buffer.len().min(MAX_CHUNK_SIZE);
    call_host(&mut call, &mut buffer[..len])?;
    Ok(call.response.value as usize)
}

fn is_on_heap(range: Range<*const MaybeUninit<u8>>) -> bool {
    PAGE_ALLOCATOR.heap_base() <= range.start as usize
        && range.end as usize <= PAGE_ALLOCATOR.heap_pool_end()
}
