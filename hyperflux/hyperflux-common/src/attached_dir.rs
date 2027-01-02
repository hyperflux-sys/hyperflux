//! ABI of the `attached_dir` subsystem: how a guest reads host directories.
//!
//! The guest fills the request of an [`AttachedDirCall`] anywhere in its memory
//! and writes the 32-bit physical address of the call to [`ATTACHED_DIR_PORT`].
//! Every thread brings its own call, so operations of different threads run at the
//! same time.
//!
//! The vCPU never waits for a disk. If the host has everything in memory, the
//! response is there when the vCPU goes on ([`CallState::Done`]). Otherwise the
//! answer is [`CallState::Pending`], and the vCPU can run other threads. When the
//! host has finished the call, it puts it on the [`CallList`] at
//! [`FINISHED_CALLS_ADDR`] and raises [`FILES_EVENT`] in [`crate::host_events`]. Until
//! then, the call, its path and its buffer have to stay where they are.
//!
//! If a guest expects that a call has to wait anyway, its vCPU can go on sooner. The guest puts
//! the call on the list at [`NEW_CALLS_ADDR`], and if that was empty, it writes anything to
//! [`NEW_CALLS_PORT`]. Then it waits like above. The host tells in
//! [`AttachedDirResponse::takes_new_calls`] when this is possible.
//!
//! Ringing costs a guest more than the work for a small file. So an answer also has what the
//! guest will probably ask next: the content of a small file comes with its handle, the
//! entries of a directory come at once, and the host says when they end.
//!
//! Directories are read-only. A path never leads out of an attached directory,
//! not through `..` and not through a symlink.
//!
//! **ABI stability.** Changing an offset, a number, or what an operation does
//! requires a new [`ATTACHED_DIR_ABI_VERSION`].

use core::sync::atomic::{AtomicU64, Ordering};

use crate::host_events::HOST_EVENTS_BASE;

// ── Constants ──────────────────────────────────────────────────────────

/// PIO port for the attached_dir doorbell (guest → host).
pub const ATTACHED_DIR_PORT: u16 = 0x540;

/// PIO port that tells the host to look at the list at [`NEW_CALLS_ADDR`].
pub const NEW_CALLS_PORT: u16 = 0x550;

/// Shared ABI version for the `attached_dir` wire format.
///
/// The host rejects requests whose `abi_version` field differs from this value
/// with `AttachedDirError::InvalidArgument`. Orthogonal to `CONTROL_PLANE_ABI_VERSION`.
pub const ATTACHED_DIR_ABI_VERSION: u32 = 5;

/// Where guests built for ABI version 1 have their only call. They ring with one
/// byte instead of an address. The host answers them with an error; without an
/// answer they would take the zeros at this address for success.
pub const ATTACHED_DIR_V1_CALL_ADDR: u64 = 0x000E_0000;

/// Where guests built for ABI versions 1 to 3 look for the error, counted from the
/// address of their call.
pub const ATTACHED_DIR_OLD_ERROR_OFFSET: u64 = 2048 + 4;

/// Where the host puts the calls that it has finished after the vCPU went on, as a
/// [`CallList`].
pub const FINISHED_CALLS_ADDR: u64 = HOST_EVENTS_BASE + 64;

/// Where the guest puts calls that the host has not seen yet, as a [`CallList`].
pub const NEW_CALLS_ADDR: u64 = FINISHED_CALLS_ADDR + 64;

/// The number of the event in [`crate::host_events`] that announces finished calls.
pub const FILES_EVENT: usize = 0;

// ── Capacity limits ────────────────────────────────────────────

/// Maximum number of attached directories per VM (0–4).
pub const MAX_ATTACHED_DIRS: usize = 4;

/// Maximum number of files and directories that a VM has open at a time.
pub const MAX_FILE_HANDLES_PER_VM: usize = 1024;

/// How many files a guest can close with a call.
pub const MAX_CLOSES_PER_CALL: usize = 4;

/// Maximum attached-directory label length in bytes (1–32, ASCII `[a-zA-Z0-9_-]`).
pub const MAX_LABEL_LEN: usize = 32;

/// Maximum path length in bytes.
pub const MAX_PATH_LEN: usize = 2000;

/// Maximum size of a buffer (16 MiB).
///
/// Reads larger than this are split by the guest-side library. Keeps the
/// VMEXIT handler duration at ~1–2 ms on typical host RAM bandwidth.
pub const MAX_CHUNK_SIZE: usize = 16 * 1024 * 1024;

/// Maximum number of calls of a VM that are [`CallState::Pending`] at a time.
pub const MAX_PENDING_CALLS: usize = 256;

/// The smallest buffer for the entries of a directory: what the kernel of the host needs for an entry
/// whose name has 255 bytes, rounded up to a multiple of 8. A longer name, which only
/// few filesystems have, fails with `InvalidArgument` if the buffer is too small.
pub const MIN_LIST_LEN: usize = 280;

// ── Operation codes ────────────────────────────────────────────────────
//
// `path` stands for the `path_len` bytes at this address. They may be anything except
// NUL. An operation with a path takes it in one of two forms:
//
// - `dir_handle` from `OP_OPEN_DIR`: `/PATH` in that directory
// - `dir_handle` = `ANY_DIR`: `/LABEL/PATH`, or the same without the first slash. The
//   directory `/` holds the attached directories under their labels.
//
// An operation that returns data writes it to the `len` bytes at `buffer`, which must be
// in the guest's heap. `len` of the response is the number of bytes that it has written.
//
// Every operation first closes the handles in `close`, also if it then fails or is
// `CallState::Busy`.

/// A `dir_handle` that leaves it to the path to name the attached directory.
pub const ANY_DIR: u8 = u8::MAX;

/// Stands for no file or directory.
pub const NO_HANDLE: u32 = u32::MAX;

/// Finds an attached directory. `path` is its label.
///
/// `handle` is its `dir_handle`, which stays the same as long as the VM lives.
pub const OP_OPEN_DIR: u8 = 1;

/// Opens the regular file `path`.
///
/// `handle` is its `file_handle`; `kind`, `file_size` and `modified_ns` are set. If a file of
/// this size fits into `buffer`, the operation also does what `OP_READ` at offset 0 does.
/// Otherwise, or if the host cannot read it, `len` is 0 and `at_end` is not set.
pub const OP_OPEN: u8 = 2;

/// Reads up to `len` (≤ `MAX_CHUNK_SIZE`) bytes at `offset` from `file_handle` to `buffer`.
///
/// `len` can be smaller than asked for before the end of the file, but only at the end it is
/// 0. `at_end` is set if the host knows that the file ends after these bytes.
pub const OP_READ: u8 = 3;

/// Does nothing but close the handles in `close`.
pub const OP_CLOSE: u8 = 4;

/// Describes `path`, following symlinks: `kind`, `file_size`, `modified_ns`.
pub const OP_STAT: u8 = 5;

/// Like `OP_STAT`, but describes a symlink at the end of the path itself.
pub const OP_LSTAT: u8 = 6;

/// Like `OP_STAT`, for the open file `file_handle`.
pub const OP_FSTAT: u8 = 7;

/// Opens the directory `path` and writes its first entries to `buffer`, which has at least
/// `MIN_LIST_LEN` bytes.
///
/// `at_end` is set if these are all. Otherwise `handle` is the `file_handle` for `OP_LIST`.
///
/// An entry has the [`FileKind`] (1 byte), the length of the name (2 bytes, little-endian),
/// and the name. `.` and `..` are left out.
pub const OP_OPEN_LIST: u8 = 8;

/// Writes the next entries of the directory `file_handle` to `buffer`, like `OP_OPEN_LIST`.
///
/// `at_end` is set if these are the last ones. There can be none. The host has then closed the
/// directory.
pub const OP_LIST: u8 = 9;

/// Resolves all symlinks, `.` and `..` of `path`, which must exist, and writes the result to
/// `buffer` as `/LABEL/PATH`.
pub const OP_RESOLVE: u8 = 10;

// ── Call states ────────────────────────────────────────────────

/// How far the host is with a call when the vCPU goes on after ringing. It does not change
/// when the host finishes the call later.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(u8)]
pub enum CallState {
    /// The response is complete.
    Done = 0,
    /// The host waits for something. It will finish the call later and then put it on the
    /// list of finished calls.
    Pending = 1,
    /// The host would have to wait, but `MAX_PENDING_CALLS` calls of the VM already do. It
    /// has not begun with this one. The guest can ring again later.
    Busy = 2,
}

impl CallState {
    #[inline]
    pub fn from_u8(value: u8) -> Self {
        match value {
            1 => Self::Pending,
            2 => Self::Busy,
            _ => Self::Done,
        }
    }
}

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
    /// The path is empty, has a NUL, or has to start with `/` and does not.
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
    /// The buffer is not in the heap, or the path not in the memory of the guest.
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

/// What the guest asks for. Fields that the operation does not use have the value from
/// [`AttachedDirRequest::new`].
#[derive(Debug, Clone)]
#[repr(C)]
pub struct AttachedDirRequest {
    /// Must equal `ATTACHED_DIR_ABI_VERSION`.
    pub abi_version: u32,
    /// An `OP_*`.
    pub op_kind: u8,
    pub dir_handle: u8,
    pub path_len: u16,
    /// Address of the path.
    pub path: u64,
    pub file_handle: u32,
    /// Size of the buffer.
    pub len: u32,
    /// Address of the buffer.
    pub buffer: u64,
    pub offset: u64,
    /// Files and directories that the guest does not need any more, or [`NO_HANDLE`].
    pub close: [u32; MAX_CLOSES_PER_CALL],
    pub _reserved: u64,
}

impl AttachedDirRequest {
    #[inline]
    pub const fn new(op_kind: u8) -> Self {
        Self {
            abi_version: ATTACHED_DIR_ABI_VERSION,
            op_kind,
            dir_handle: 0,
            path_len: 0,
            path: 0,
            file_handle: 0,
            len: 0,
            buffer: 0,
            offset: 0,
            close: [NO_HANDLE; MAX_CLOSES_PER_CALL],
            _reserved: 0,
        }
    }
}

/// What the host answers. Fields that the operation does not set have the value from
/// [`AttachedDirResponse::new`].
#[derive(Debug, Clone)]
#[repr(C)]
pub struct AttachedDirResponse {
    /// Error code; 0 = success. Cast via `AttachedDirError::from_u32`.
    pub error: u32,
    /// A [`CallState`].
    pub state: u8,
    /// A [`FileKind`].
    pub kind: u8,
    /// Whether nothing comes after the data: 1 or 0.
    pub at_end: u8,
    /// Whether the guest can use the list at [`NEW_CALLS_ADDR`] from now on: 1 or 0. Only in
    /// answers that the guest had to wait for.
    pub takes_new_calls: u8,
    pub handle: u32,
    /// The number of bytes that the host has written to the buffer.
    pub len: u32,
    /// Size of a regular file in bytes.
    pub file_size: u64,
    /// Time of the last change in nanoseconds since 1970, 0 if it was earlier.
    pub modified_ns: u64,
}

impl AttachedDirResponse {
    #[inline]
    pub const fn new(error: AttachedDirError) -> Self {
        Self {
            error: error as u32,
            state: CallState::Done as u8,
            kind: 0,
            at_end: 0,
            takes_new_calls: 0,
            handle: NO_HANDLE,
            len: 0,
            file_size: 0,
            modified_ns: 0,
        }
    }
}

/// One operation. The guest rings with the address of this.
#[repr(C, align(64))]
pub struct AttachedDirCall {
    pub request: AttachedDirRequest,
    pub response: AttachedDirResponse,
    /// The next call on a [`CallList`].
    pub next: AtomicU64,
    /// For the guest. The host never touches it.
    pub guest_data: AtomicU64,
}

impl AttachedDirCall {
    /// A call whose response is an error until the host answers.
    #[inline]
    pub const fn new(op_kind: u8) -> Self {
        Self {
            request: AttachedDirRequest::new(op_kind),
            response: AttachedDirResponse::new(AttachedDirError::HostIoError),
            next: AtomicU64::new(0),
            guest_data: AtomicU64::new(0),
        }
    }
}

// ── Lists of calls ─────────────────────────────────────────────────────

/// Calls that one side hands to the other. Anybody can add one at any time, and the other
/// side takes all at once, so nobody waits for anybody.
///
/// It is the address of the call that came last, and each call has the address of the one
/// before it in `next`. 0 ends the list.
#[repr(transparent)]
pub struct CallList(AtomicU64);

impl CallList {
    pub const fn new() -> Self {
        Self(AtomicU64::new(0))
    }

    /// Adds the call at `address`, whose field `next` is `next`. Tells whether the list was
    /// empty, so that the other side may not know of it yet.
    ///
    /// Returns nothing if the list has changed again and again meanwhile. Those who only add
    /// and take calls cannot do that, but a guest can, to keep the host busy.
    pub fn push(&self, address: u64, next: &AtomicU64) -> Option<bool> {
        const ATTEMPTS: usize = 1000;
        let mut last = self.0.load(Ordering::Relaxed);
        for _ in 0..ATTEMPTS {
            next.store(last, Ordering::Relaxed);
            // Whoever takes the list also sees everything written to the call before.
            match self
                .0
                .compare_exchange_weak(last, address, Ordering::Release, Ordering::Relaxed)
            {
                Ok(_) => return Some(last == 0),
                Err(now) => last = now,
            }
        }
        None
    }

    /// Whether the other side has taken all calls.
    pub fn is_empty(&self) -> bool {
        self.0.load(Ordering::Relaxed) == 0
    }

    /// Takes all calls: the address of the last one, or 0. Cheap if there are none.
    pub fn take(&self) -> u64 {
        if self.is_empty() {
            return 0;
        }
        self.0.swap(0, Ordering::Acquire)
    }
}

impl Default for CallList {
    fn default() -> Self {
        Self::new()
    }
}

// ── Compile-time layout guards ───────────────────────────────────────────────

const _: () = {
    use core::mem::{offset_of, size_of};

    assert!(size_of::<AttachedDirRequest>() == 64);
    assert!(offset_of!(AttachedDirRequest, abi_version) == 0);
    assert!(offset_of!(AttachedDirRequest, op_kind) == 4);
    assert!(offset_of!(AttachedDirRequest, dir_handle) == 5);
    assert!(offset_of!(AttachedDirRequest, path_len) == 6);
    assert!(offset_of!(AttachedDirRequest, path) == 8);
    assert!(offset_of!(AttachedDirRequest, file_handle) == 16);
    assert!(offset_of!(AttachedDirRequest, len) == 20);
    assert!(offset_of!(AttachedDirRequest, buffer) == 24);
    assert!(offset_of!(AttachedDirRequest, offset) == 32);
    assert!(offset_of!(AttachedDirRequest, close) == 40);

    assert!(size_of::<AttachedDirResponse>() == 32);
    assert!(offset_of!(AttachedDirResponse, error) == 0);
    assert!(offset_of!(AttachedDirResponse, state) == 4);
    assert!(offset_of!(AttachedDirResponse, kind) == 5);
    assert!(offset_of!(AttachedDirResponse, at_end) == 6);
    assert!(offset_of!(AttachedDirResponse, takes_new_calls) == 7);
    assert!(offset_of!(AttachedDirResponse, handle) == 8);
    assert!(offset_of!(AttachedDirResponse, len) == 12);
    assert!(offset_of!(AttachedDirResponse, file_size) == 16);
    assert!(offset_of!(AttachedDirResponse, modified_ns) == 24);

    // The guest writes one cache line and the host the other.
    assert!(size_of::<AttachedDirCall>() == 128);
    assert!(offset_of!(AttachedDirCall, response) == 64);
    assert!(offset_of!(AttachedDirCall, next) == 96);
    assert!(offset_of!(AttachedDirCall, guest_data) == 104);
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
    fn a_list_gives_all_calls_to_whoever_takes_it() {
        let list = CallList::new();
        assert_eq!(list.take(), 0);
        let links: [AtomicU64; 3] = [const { AtomicU64::new(7) }; 3];
        let was_empty: [_; 3] =
            core::array::from_fn(|i| list.push(0x1000 * (i as u64 + 1), &links[i]));
        assert_eq!(was_empty, [Some(true), Some(false), Some(false)]);
        assert_eq!(list.take(), 0x3000);
        let links = links.map(|next| next.into_inner());
        assert_eq!(links, [0, 0x1000, 0x2000]);
        assert_eq!(list.take(), 0);
        assert_eq!(list.push(0x1000, &AtomicU64::new(0)), Some(true));
    }
}
