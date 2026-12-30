//! ABI of the `attached_dir` subsystem: how a guest reads host directories.
//!
//! The guest fills the request of an [`AttachedDirCall`] anywhere in its memory
//! and writes the 32-bit physical address of the call to [`ATTACHED_DIR_PORT`].
//! The host carries out the operation in the vCPU thread that left the VM, and
//! writes the response before the vCPU goes on. Every thread brings its own
//! call, so operations of different vCPUs run at the same time.
//!
//! Directories are read-only. A path never leads out of an attached directory,
//! not through `..` and not through a symlink.
//!
//! **ABI stability.** Changing an offset, a number, or what an operation does
//! requires a new [`ATTACHED_DIR_ABI_VERSION`].

// ── Constants ──────────────────────────────────────────────────────────

/// PIO port for the attached_dir doorbell (guest → host).
pub const ATTACHED_DIR_PORT: u16 = 0x540;

/// Shared ABI version for the `attached_dir` wire format.
///
/// The host rejects requests whose `abi_version` field differs from this value
/// with `AttachedDirError::InvalidArgument`. Orthogonal to `CONTROL_PLANE_ABI_VERSION`.
pub const ATTACHED_DIR_ABI_VERSION: u32 = 2;

/// Where guests built for ABI version 1 have their only call. They ring with one
/// byte instead of an address. The host answers them with an error; without an
/// answer they would take the zeros at this address for success.
pub const ATTACHED_DIR_V1_CALL_ADDR: u64 = 0x000E_0000;

// ── Capacity limits ────────────────────────────────────────────

/// Maximum number of attached directories per VM (0–4).
pub const MAX_ATTACHED_DIRS: usize = 4;

/// Maximum number of files and directories that a VM has open at a time.
pub const MAX_FILE_HANDLES_PER_VM: usize = 256;

/// Maximum attached-directory label length in bytes (1–32, ASCII `[a-zA-Z0-9_-]`).
pub const MAX_LABEL_LEN: usize = 32;

/// Maximum path length in bytes.
pub const MAX_PATH_LEN: usize = 2000;

/// Maximum bytes per single `OP_READ` or `OP_LIST` (16 MiB).
///
/// Reads larger than this are split by the guest-side library. Keeps the
/// VMEXIT handler duration at ~1–2 ms on typical host RAM bandwidth.
pub const MAX_CHUNK_SIZE: usize = 16 * 1024 * 1024;

/// The smallest buffer for `OP_LIST`: what the kernel of the host needs for an entry
/// whose name has 255 bytes, rounded up to a multiple of 8. A longer name, which only
/// few filesystems have, fails with `InvalidArgument` if the buffer is too small.
pub const MIN_LIST_LEN: usize = 280;

// ── Operation codes ────────────────────────────────────────────────────
//
// `path` stands for the first `path_len` bytes of `path_bytes`. It may have any
// byte except NUL. An operation with a path takes it in one of two forms:
//
// - `dir_handle` from `OP_OPEN_DIR`: `/PATH` in that directory
// - `dir_handle` = `ANY_DIR`: `/LABEL/PATH`. The directory `/` holds the attached
//   directories under their labels.

/// A `dir_handle` that leaves it to the path to name the attached directory.
pub const ANY_DIR: u8 = u8::MAX;

/// Finds an attached directory. `path` is its label.
///
/// `value` is its `dir_handle`, which stays the same as long as the VM lives.
pub const OP_OPEN_DIR: u8 = 1;

/// Opens the regular file `path`.
///
/// `value` is its `file_handle`; `kind`, `file_size` and `modified_ns` are set.
pub const OP_OPEN: u8 = 2;

/// Reads up to `len` (≤ `MAX_CHUNK_SIZE`) bytes at `offset` from `file_handle` to
/// `guest_dst_gpa`, which must be in the guest's heap.
///
/// `value` is the number of bytes read, 0 at the end of the file.
pub const OP_READ: u8 = 3;

/// Closes `file_handle`, which is a file or a directory.
pub const OP_CLOSE: u8 = 4;

/// Describes `path`, following symlinks: `kind`, `file_size`, `modified_ns`.
pub const OP_STAT: u8 = 5;

/// Like `OP_STAT`, but describes a symlink at the end of the path itself.
pub const OP_LSTAT: u8 = 6;

/// Like `OP_STAT`, for the open file `file_handle`.
pub const OP_FSTAT: u8 = 7;

/// Opens the directory `path` for `OP_LIST`. `value` is its `file_handle`.
pub const OP_OPEN_LIST: u8 = 8;

/// Writes the next entries of the directory `file_handle` to `guest_dst_gpa`, at
/// most `len` (≥ `MIN_LIST_LEN`) bytes.
///
/// `value` is the number of bytes written, 0 at the end of the directory. An entry
/// has the [`FileKind`] (1 byte), the length of the name (2 bytes, little-endian),
/// and the name. `.` and `..` are left out.
pub const OP_LIST: u8 = 9;

/// Resolves all symlinks, `.` and `..` of `path`, which must exist.
///
/// The response has the result as `/LABEL/PATH`.
pub const OP_RESOLVE: u8 = 10;

// ── File kinds ─────────────────────────────────────────────────

/// What a path or an entry of a directory is.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(u8)]
pub enum FileKind {
    File = 1,
    Directory = 2,
    Symlink = 3,
    /// A device, a named pipe or a socket. It cannot be opened.
    Other = 4,
}

impl FileKind {
    #[inline]
    pub fn from_u8(value: u8) -> Self {
        match value {
            1 => Self::File,
            2 => Self::Directory,
            3 => Self::Symlink,
            _ => Self::Other,
        }
    }
}

// ── Error enum ─────────────────────────────────────────────────

/// Error discriminants for the `attached_dir` subsystem.
///
/// Encoded as a `u32` in `AttachedDirResponse::error`. `Ok = 0` indicates
/// success; every other value is a typed failure. Discriminant values are
/// **stable ABI** — changing one is a version bump.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(u32)]
pub enum AttachedDirError {
    /// No error; the operation succeeded.
    Ok = 0,
    /// The requested path does not exist on the host.
    NotFound = 1,
    /// The host OS denied access, or the path is neither a file nor a directory.
    PermissionDenied = 2,
    /// An unclassified host I/O error occurred (catch-all).
    HostIoError = 3,
    /// The path has too many symlinks, for example a loop.
    SymlinkRejected = 4,
    /// The host has exhausted its file-descriptor budget (`EMFILE`/`ENFILE`).
    HostOutOfFds = 5,
    /// An argument (ABI version, op kind, length, etc.) was invalid.
    InvalidArgument = 6,
    /// The path is empty, has a NUL, or does not start with `/`.
    InvalidPath = 7,
    /// The path exceeds `MAX_PATH_LEN`, or a name in it what the host allows.
    PathTooLong = 8,
    /// The label was not found in the VM's attachment table.
    LabelNotFound = 9,
    /// The guest-supplied label failed grammar validation.
    InvalidLabel = 10,
    /// The handle of the file or directory is not open.
    InvalidHandle = 11,
    /// All `MAX_FILE_HANDLES_PER_VM` slots are occupied.
    HandleTableFull = 12,
    /// The guest-supplied buffer is too small for the requested operation.
    BufferTooSmall = 13,
    /// `guest_dst_gpa` is outside the valid heap region, or `gpa + len` overflows.
    InvalidGpa = 14,
    /// No directories are attached to this VM (`attached_dirs` is empty).
    NotConfigured = 15,
    /// `op_kind` carries an unrecognised value.
    InvalidOpKind = 16,
    /// The operation needs a file, and this is a directory.
    IsDirectory = 17,
    /// The operation needs a directory, or the path goes on after a file.
    NotDirectory = 18,
    /// The path or a symlink on it leads out of the attached directory.
    OutsideDirectory = 19,
}

impl AttachedDirError {
    /// Convert a raw `u32` wire value into `AttachedDirError`.
    ///
    /// Returns `HostIoError` for any unrecognised discriminant, so that a
    /// guest built against an older ABI degrades safely when it receives a
    /// future error code it doesn't know.
    #[inline]
    pub fn from_u32(v: u32) -> Self {
        match v {
            0 => Self::Ok,
            1 => Self::NotFound,
            2 => Self::PermissionDenied,
            3 => Self::HostIoError,
            4 => Self::SymlinkRejected,
            5 => Self::HostOutOfFds,
            6 => Self::InvalidArgument,
            7 => Self::InvalidPath,
            8 => Self::PathTooLong,
            9 => Self::LabelNotFound,
            10 => Self::InvalidLabel,
            11 => Self::InvalidHandle,
            12 => Self::HandleTableFull,
            13 => Self::BufferTooSmall,
            14 => Self::InvalidGpa,
            15 => Self::NotConfigured,
            16 => Self::InvalidOpKind,
            17 => Self::IsDirectory,
            18 => Self::NotDirectory,
            19 => Self::OutsideDirectory,
            _ => Self::HostIoError,
        }
    }
}

// ── Guest handle type ──────────────────────────────────────────────────

/// An immortal handle to an attached directory.
///
/// Obtained in the guest via `open_attached_dir("label")`. `Copy` because it
/// is a single `u8` index — there is no resource to drop. The same label always
/// resolves to the same `AttachedDir` for the VM's entire lifetime.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct AttachedDir {
    /// Label-table index; immortal for the VM lifetime.
    pub idx: u8,
}

// ── Calls ──────────────────────────────────────────────────────────────

/// What the guest asks for. Fields that the operation does not use are zero.
#[derive(Clone)]
#[repr(C)]
pub struct AttachedDirRequest {
    /// Must equal `ATTACHED_DIR_ABI_VERSION`.
    pub abi_version: u32,
    /// An `OP_*`.
    pub op_kind: u8,
    pub dir_handle: u8,
    /// Number of valid bytes in `path_bytes`.
    pub path_len: u16,
    pub file_handle: u32,
    pub _reserved: u32,
    pub offset: u64,
    pub len: u64,
    pub guest_dst_gpa: u64,
    pub _reserved2: u64,
    pub path_bytes: [u8; MAX_PATH_LEN],
}

impl AttachedDirRequest {
    #[inline]
    pub const fn new(op_kind: u8) -> Self {
        Self {
            abi_version: ATTACHED_DIR_ABI_VERSION,
            op_kind,
            dir_handle: 0,
            path_len: 0,
            file_handle: 0,
            _reserved: 0,
            offset: 0,
            len: 0,
            guest_dst_gpa: 0,
            _reserved2: 0,
            path_bytes: [0; MAX_PATH_LEN],
        }
    }

    pub fn set_path(&mut self, path: &[u8]) -> Result<(), AttachedDirError> {
        self.path_len = store_path(path, &mut self.path_bytes)?;
        Ok(())
    }

    /// Fails if `path_len` is more than there can be.
    pub fn path(&self) -> Result<&[u8], AttachedDirError> {
        stored_path(&self.path_bytes, self.path_len)
    }
}

fn store_path(path: &[u8], bytes: &mut [u8; MAX_PATH_LEN]) -> Result<u16, AttachedDirError> {
    bytes
        .get_mut(..path.len())
        .ok_or(AttachedDirError::PathTooLong)?
        .copy_from_slice(path);
    Ok(path.len() as u16)
}

fn stored_path(bytes: &[u8; MAX_PATH_LEN], len: u16) -> Result<&[u8], AttachedDirError> {
    bytes
        .get(..len as usize)
        .ok_or(AttachedDirError::PathTooLong)
}

/// What the host answers. Fields that the operation does not set are zero.
#[derive(Clone)]
#[repr(C)]
pub struct AttachedDirResponse {
    /// Always the host's `ATTACHED_DIR_ABI_VERSION`.
    pub abi_version: u32,
    /// Error code; 0 = success. Cast via `AttachedDirError::from_u32`.
    pub error: u32,
    /// A handle or a number of bytes; see the operation.
    pub value: u64,
    /// Size of a regular file in bytes.
    pub file_size: u64,
    /// Time of the last change in nanoseconds since 1970, 0 if it was earlier.
    pub modified_ns: u64,
    /// A [`FileKind`].
    pub kind: u8,
    pub _reserved: u8,
    /// Number of valid bytes in `path_bytes`.
    pub path_len: u16,
    pub _reserved2: [u32; 3],
    pub path_bytes: [u8; MAX_PATH_LEN],
}

impl AttachedDirResponse {
    #[inline]
    pub const fn new(error: AttachedDirError, value: u64) -> Self {
        Self {
            abi_version: ATTACHED_DIR_ABI_VERSION,
            error: error as u32,
            value,
            file_size: 0,
            modified_ns: 0,
            kind: 0,
            _reserved: 0,
            path_len: 0,
            _reserved2: [0; 3],
            path_bytes: [0; MAX_PATH_LEN],
        }
    }

    pub fn set_path(&mut self, path: &[u8]) -> Result<(), AttachedDirError> {
        self.path_len = store_path(path, &mut self.path_bytes)?;
        Ok(())
    }

    /// Fails if `path_len` is more than there can be.
    pub fn path(&self) -> Result<&[u8], AttachedDirError> {
        stored_path(&self.path_bytes, self.path_len)
    }
}

/// One operation. The guest rings with the address of this.
#[repr(C)]
pub struct AttachedDirCall {
    pub request: AttachedDirRequest,
    pub response: AttachedDirResponse,
}

impl AttachedDirCall {
    /// A call whose response is an error until the host answers.
    #[inline]
    pub const fn new(op_kind: u8) -> Self {
        Self {
            request: AttachedDirRequest::new(op_kind),
            response: AttachedDirResponse::new(AttachedDirError::HostIoError, 0),
        }
    }
}

// ── Compile-time layout guards ───────────────────────────────────────────────

const _: () = {
    use core::mem::{offset_of, size_of};

    assert!(size_of::<AttachedDirRequest>() == 2048);
    assert!(offset_of!(AttachedDirRequest, abi_version) == 0);
    assert!(offset_of!(AttachedDirRequest, op_kind) == 4);
    assert!(offset_of!(AttachedDirRequest, dir_handle) == 5);
    assert!(offset_of!(AttachedDirRequest, path_len) == 6);
    assert!(offset_of!(AttachedDirRequest, file_handle) == 8);
    assert!(offset_of!(AttachedDirRequest, offset) == 16);
    assert!(offset_of!(AttachedDirRequest, len) == 24);
    assert!(offset_of!(AttachedDirRequest, guest_dst_gpa) == 32);
    assert!(offset_of!(AttachedDirRequest, path_bytes) == 48);

    assert!(size_of::<AttachedDirResponse>() == 2048);
    assert!(offset_of!(AttachedDirResponse, abi_version) == 0);
    assert!(offset_of!(AttachedDirResponse, error) == 4);
    assert!(offset_of!(AttachedDirResponse, value) == 8);
    assert!(offset_of!(AttachedDirResponse, file_size) == 16);
    assert!(offset_of!(AttachedDirResponse, modified_ns) == 24);
    assert!(offset_of!(AttachedDirResponse, kind) == 32);
    assert!(offset_of!(AttachedDirResponse, path_len) == 34);
    assert!(offset_of!(AttachedDirResponse, path_bytes) == 48);

    // Guests of ABI version 1 also have their response 2048 bytes after the
    // request, and the error at the same place in it.
    assert!(size_of::<AttachedDirCall>() == 4096);
    assert!(offset_of!(AttachedDirCall, response) == 2048);
};

// ── Tests ────────────────────────────────────────────────────────────────────

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_error_from_u32_roundtrips_all_known_values() {
        for discriminant in 0u32..=19 {
            let e = AttachedDirError::from_u32(discriminant);
            assert_eq!(
                e as u32, discriminant,
                "from_u32({discriminant}) did not round-trip"
            );
        }
    }

    #[test]
    fn test_error_from_u32_unknown_degrades_to_host_io_error() {
        for unknown in [20, 255, u32::MAX] {
            assert_eq!(
                AttachedDirError::from_u32(unknown),
                AttachedDirError::HostIoError
            );
        }
    }

    #[test]
    fn test_path_that_does_not_fit_is_an_error() {
        let mut request = AttachedDirRequest::new(OP_STAT);
        assert!(request.set_path(&[b'a'; MAX_PATH_LEN]).is_ok());
        assert_eq!(request.path().unwrap().len(), MAX_PATH_LEN);
        assert_eq!(
            request.set_path(&[b'a'; MAX_PATH_LEN + 1]),
            Err(AttachedDirError::PathTooLong)
        );
        // A guest can claim any length.
        request.path_len = MAX_PATH_LEN as u16 + 1;
        assert_eq!(request.path(), Err(AttachedDirError::PathTooLong));
    }
}
