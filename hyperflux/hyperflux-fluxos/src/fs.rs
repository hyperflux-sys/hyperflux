//! Files, for the Rust standard library. They are read-only.
//!
//! A path is `/LABEL/...`, where `LABEL` names a directory that is attached to the
//! VM. The directory `/` holds all of these. It is also the current directory, so a
//! path without a slash at the start means the same as with one.
//!
//! Everything about where files come from is in this module, so that another
//! filesystem can take the place of attached directories.

use core::mem::MaybeUninit;

use hyperflux_common::attached_dir::{
    ANY_DIR, AttachedDirError, AttachedDirResponse, OP_LIST, OP_LSTAT, OP_OPEN_LIST, OP_RESOLVE,
    OP_STAT,
};

use crate::attached_dir::Call;
pub(crate) use crate::file::File;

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

impl From<AttachedDirResponse> for Metadata {
    fn from(response: AttachedDirResponse) -> Self {
        Self {
            size: response.file_size,
            modified: response.modified_ns,
            kind: response.kind,
        }
    }
}

pub fn open(path: &[u8]) -> Result<File> {
    Ok(File::open(ANY_DIR, not_empty(path)?)?)
}

/// Returns 0 only at the end of the file. Can read less than there is.
pub fn read_at(file: &File, buffer: &mut [MaybeUninit<u8>], offset: u64) -> Result<usize> {
    Ok(file.read_at(buffer, offset)?)
}

pub fn file_metadata(file: &File) -> Result<Metadata> {
    Ok(file.metadata()?.into())
}

/// An open directory. The caller closes it.
pub type Directory = u32;

/// Entries of a directory.
pub struct Entries {
    /// How many bytes they have.
    pub len: usize,
    /// For the entries after these. `NO_HANDLE` if there are none.
    pub directory: Directory,
}

impl From<AttachedDirResponse> for Entries {
    fn from(response: AttachedDirResponse) -> Self {
        Self {
            len: response.len as usize,
            directory: response.handle,
        }
    }
}

/// Opens a directory and fills `buffer`, which must be on the heap, with the first entries, in
/// the format of `OP_OPEN_LIST`.
pub fn open_dir(path: &[u8], buffer: &mut [MaybeUninit<u8>]) -> Result<Entries> {
    Ok(call_with_path(OP_OPEN_LIST, path)?
        .buffer(buffer)
        .make()?
        .into())
}

/// Like `open_dir`, for the next entries.
pub fn read_dir(directory: Directory, buffer: &mut [MaybeUninit<u8>]) -> Result<Entries> {
    Ok(Call::new(OP_LIST)
        .file(directory)
        .buffer(buffer)
        .make()?
        .into())
}

pub fn close_dir(directory: Directory) {
    crate::file::close(directory);
}

pub fn metadata(path: &[u8], follow_symlink: bool) -> Result<Metadata> {
    let op_kind = if follow_symlink { OP_STAT } else { OP_LSTAT };
    Ok(call_with_path(op_kind, path)?.make()?.into())
}

/// Writes the path without symlinks, `.` and `..` to `buffer`, which must be on the heap.
/// Returns its length.
pub fn canonicalize(path: &[u8], buffer: &mut [MaybeUninit<u8>]) -> Result<usize> {
    let response = call_with_path(OP_RESOLVE, path)?.buffer(buffer).make()?;
    Ok(response.len as usize)
}

fn call_with_path(op_kind: u8, path: &[u8]) -> Result<Call<'_>> {
    Ok(Call::new(op_kind).path(ANY_DIR, not_empty(path)?)?)
}

fn not_empty(path: &[u8]) -> Result<&[u8]> {
    if path.is_empty() {
        return Err(Error::NotFound);
    }
    Ok(path)
}
