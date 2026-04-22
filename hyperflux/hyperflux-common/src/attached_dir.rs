//! ABI types and constants for the `attached_dir` subsystem.
//!
//! This module defines the shared wire-format used between the host VMM
//! (`hyperflux-vmm`) and the FluxOS guest (`hyperflux-fluxos`):
//!
//! - PIO port and block-GPA constants
//! - Operation codes `OP_OPEN_DIR`, `OP_OPEN`, `OP_READ`, `OP_CLOSE`
//! - `AttachedDirError` enum with stable `u32` discriminants
//! - `AttachedDir` immortal directory-handle type
//! - `AttachedDirRequest` packed request struct, 2048 bytes
//! - `AttachedDirResponse` packed response struct, 2048 bytes
//!
//! **`no_std` compatible.** Only `core` is used; no `std` imports anywhere.
//!
//! **ABI stability.** Discriminants and byte offsets are locked. Any repurposing
//! of `_pad*` / `_reserved` bytes, any offset change, or any new `OP_*` value
//! that doesn't fit existing semantics requires bumping `ATTACHED_DIR_ABI_VERSION`.

// ── Constants ──────────────────────────────────────────────────────────

/// Base guest physical address of the 4 KB shared request/response block.
///
/// Sits in the PD[0] infrastructure zone between
/// `RUNTIME_CAPACITY_BASE = 0x000D_0000` and `CONTROL_PLANE_BASE = 0x000F_0000`.
pub const ATTACHED_DIR_BLOCK_BASE: u64 = 0x000E_0000;

/// Total size of the shared block in bytes (one page-aligned 4 KB page).
pub const ATTACHED_DIR_BLOCK_SIZE: usize = 4096;

/// Byte offset of `AttachedDirRequest` within the shared block.
pub const ATTACHED_DIR_REQUEST_OFFSET: usize = 0;

/// Size of the request-struct region in bytes.
pub const ATTACHED_DIR_REQUEST_SIZE: usize = 2048;

/// Byte offset of `AttachedDirResponse` within the shared block.
pub const ATTACHED_DIR_RESPONSE_OFFSET: usize = 2048;

/// Size of the response-struct region in bytes.
pub const ATTACHED_DIR_RESPONSE_SIZE: usize = 2048;

/// PIO port for the attached_dir doorbell (guest → host).
///
/// Sequence: 0x510 `CONTROL_PORT`, 0x520 `SHUTDOWN_PORT`,
/// 0x521 `NET_CTRL_PORT`, 0x530 `NET_DOORBELL_PORT`, **0x540 here**.
pub const ATTACHED_DIR_PORT: u16 = 0x540;

/// Shared ABI version for the `attached_dir` wire format.
///
/// The host rejects requests whose `abi_version` field differs from this value
/// with `AttachedDirError::InvalidArgument`. Orthogonal to `CONTROL_PLANE_ABI_VERSION`.
pub const ATTACHED_DIR_ABI_VERSION: u32 = 1;

// ── Capacity limits ────────────────────────────────────────────

/// Maximum number of attached directories per VM (0–4).
pub const MAX_ATTACHED_DIRS: usize = 4;

/// Maximum number of concurrently open file handles per VM.
pub const MAX_FILE_HANDLES_PER_VM: usize = 16;

/// Maximum attached-directory label length in bytes (1–32, ASCII `[a-zA-Z0-9_-]`).
pub const MAX_LABEL_LEN: usize = 32;

/// Maximum guest path length in bytes (must start with `/`, ≤ 255).
pub const MAX_PATH_LEN: usize = 255;

/// Maximum bytes per single `OP_READ` hypercall chunk (16 MiB).
///
/// Reads larger than this are split by the guest-side library. Keeps the
/// VMEXIT handler duration at ~1–2 ms on typical host RAM bandwidth.
pub const MAX_CHUNK_SIZE: usize = 16 * 1024 * 1024;

// ── Operation codes ────────────────────────────────────────────────────

/// `OP_OPEN_DIR` — resolve a label string to an immortal directory-handle index.
///
/// Request fields: `path_bytes[..path_len]` (the label).
/// Response: `bytes_read_or_handle` = `dir_handle as u64`; `file_size` = 0.
pub const OP_OPEN_DIR: u8 = 1;

/// `OP_OPEN` — open a path within an attached directory.
///
/// Request fields: `dir_handle`, `path_bytes[..path_len]` (the path).
/// Response: `bytes_read_or_handle` = `file_handle as u64`; `file_size` = file size at open time.
pub const OP_OPEN: u8 = 2;

/// `OP_READ` — read bytes from an open file into guest memory at `guest_dst_gpa`.
///
/// Request fields: `file_handle`, `offset`, `len` (≤ `MAX_CHUNK_SIZE`), `guest_dst_gpa`.
/// Response: `bytes_read_or_handle` = bytes actually read (0 on EOF); `file_size` = 0.
pub const OP_READ: u8 = 3;

/// `OP_CLOSE` — release an open file handle.
///
/// Request fields: `file_handle`.
/// Response: `bytes_read_or_handle` = 0; `file_size` = 0.
pub const OP_CLOSE: u8 = 4;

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
    /// The requested path or label does not exist on the host.
    NotFound = 1,
    /// The host OS denied access to the path.
    PermissionDenied = 2,
    /// An unclassified host I/O error occurred (catch-all).
    HostIoError = 3,
    /// A symlink was encountered; symlink following is disabled (`O_NOFOLLOW`).
    SymlinkRejected = 4,
    /// The host has exhausted its file-descriptor budget (`EMFILE`/`ENFILE`).
    HostOutOfFds = 5,
    /// An argument (ABI version, op kind, length, etc.) was invalid.
    InvalidArgument = 6,
    /// The guest-supplied path failed the grammar check.
    InvalidPath = 7,
    /// The guest-supplied path exceeds `MAX_PATH_LEN` (255 bytes).
    PathTooLong = 8,
    /// The label was not found in the VM's attachment table.
    LabelNotFound = 9,
    /// The guest-supplied label failed grammar validation.
    InvalidLabel = 10,
    /// The file handle is out of bounds or refers to a never-allocated slot.
    InvalidHandle = 11,
    /// All `MAX_FILE_HANDLES_PER_VM` (16) slots are occupied.
    HandleTableFull = 12,
    /// The guest-supplied buffer is too small for the requested operation.
    BufferTooSmall = 13,
    /// `guest_dst_gpa` is outside the valid heap region, or `gpa + len` overflows.
    InvalidGpa = 14,
    /// No directories are attached to this VM (`attached_dirs` is empty).
    NotConfigured = 15,
    /// `op_kind` carries an unrecognised value (valid range: 1–4).
    InvalidOpKind = 16,
    /// The resolved path names a directory rather than a regular file.
    IsDirectory = 17,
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

// ── Request struct ─────────────────────────────────────────────────────

/// Guest-to-host request block.
///
/// Mapped at `ATTACHED_DIR_BLOCK_BASE + ATTACHED_DIR_REQUEST_OFFSET` (GPA `0x000E_0000`).
/// Total size: **2048 bytes**, `#[repr(C, packed)]` — every field is at its
/// declared byte offset with no compiler-inserted padding.
///
/// The guest zeroes the entire struct, fills the relevant fields for the chosen
/// `op_kind`, then fires the doorbell by writing any byte to `ATTACHED_DIR_PORT`.
/// The host reads the struct from the same GPA after the VMEXIT.
///
/// ## Byte layout
///
/// | Offset  | Size | Field            | Used by              |
/// |---------|------|------------------|----------------------|
/// | 0       | 4    | `abi_version`    | all ops              |
/// | 4       | 1    | `op_kind`        | all ops              |
/// | 5–7     | 3    | `_pad1`          | (zeroed)             |
/// | 8       | 1    | `dir_handle`     | `OP_OPEN`            |
/// | 9–11    | 3    | `_pad2`          | (zeroed)             |
/// | 12      | 4    | `file_handle`    | `OP_READ`, `OP_CLOSE`|
/// | 16      | 8    | `offset`         | `OP_READ`            |
/// | 24      | 8    | `len`            | `OP_READ`            |
/// | 32      | 8    | `guest_dst_gpa`  | `OP_READ`            |
/// | 40      | 2    | `path_len`       | `OP_OPEN_DIR`, `OP_OPEN` |
/// | 42–47   | 6    | `_pad3`          | (zeroed)             |
/// | 48–303  | 256  | `path_bytes`     | `OP_OPEN_DIR`, `OP_OPEN` |
/// | 304–2047| 1744 | `_reserved`      | (zeroed)             |
#[repr(C, packed)]
pub struct AttachedDirRequest {
    /// ABI version; must equal `ATTACHED_DIR_ABI_VERSION` (= 1).
    pub abi_version: u32,       // offset 0
    /// Operation: `OP_OPEN_DIR` (1), `OP_OPEN` (2), `OP_READ` (3), `OP_CLOSE` (4).
    pub op_kind: u8,            // offset 4
    /// Alignment padding — must be zeroed.
    pub _pad1: [u8; 3],         // offset 5–7
    /// Directory handle index (output of `OP_OPEN_DIR`; input to `OP_OPEN`).
    pub dir_handle: u8,         // offset 8
    /// Alignment padding — must be zeroed.
    pub _pad2: [u8; 3],         // offset 9–11
    /// File handle (output of `OP_OPEN`; input to `OP_READ` and `OP_CLOSE`).
    pub file_handle: u32,       // offset 12
    /// Byte offset within the file (`OP_READ` only).
    pub offset: u64,            // offset 16
    /// Number of bytes to read (`OP_READ`; must be ≤ `MAX_CHUNK_SIZE`).
    pub len: u64,               // offset 24
    /// Guest-physical address of the destination buffer (`OP_READ` only).
    pub guest_dst_gpa: u64,     // offset 32
    /// Number of valid bytes in `path_bytes` (`OP_OPEN_DIR`, `OP_OPEN`).
    pub path_len: u16,          // offset 40
    /// Alignment padding — must be zeroed.
    pub _pad3: [u8; 6],         // offset 42–47
    /// Label (`OP_OPEN_DIR`) or path (`OP_OPEN`); only `path_bytes[..path_len]` is valid.
    pub path_bytes: [u8; 256],  // offset 48–303
    /// Reserved for future opcodes. Must be zeroed by the writer; ignored by the reader.
    pub _reserved: [u8; 1744],  // offset 304–2047
}

// ── Response struct ────────────────────────────────────────────────────

/// Host-to-guest response block.
///
/// Mapped at `ATTACHED_DIR_BLOCK_BASE + ATTACHED_DIR_RESPONSE_OFFSET` (GPA `0x000E_0800`).
/// Total size: **2048 bytes**, `#[repr(C, packed)]`.
///
/// The host writes this struct after servicing the request and before returning
/// from the VMEXIT handler (VMRESUME). The guest reads it after the `out`
/// doorbell instruction retires.
///
/// ## Byte layout
///
/// | Offset  | Size | Field                   | Meaning                        |
/// |---------|------|-------------------------|--------------------------------|
/// | 0       | 4    | `abi_version`           | echoed back; always 1          |
/// | 4       | 4    | `error`                 | 0 = success, else `AttachedDirError` discriminant |
/// | 8       | 8    | `bytes_read_or_handle`  | bytes read (`OP_READ`) or handle index (open ops) |
/// | 16      | 8    | `file_size`             | file size at open (`OP_OPEN`); 0 otherwise |
/// | 24–2047 | 2024 | `_reserved`             | zeroed by host; ignored by guest |
#[repr(C, packed)]
pub struct AttachedDirResponse {
    /// ABI version echoed by the host; always `ATTACHED_DIR_ABI_VERSION`.
    pub abi_version: u32,          // offset 0
    /// Error code; 0 = success. Cast via `AttachedDirError::from_u32`.
    pub error: u32,                // offset 4
    /// For `OP_READ`: bytes actually read (0 on EOF).
    /// For `OP_OPEN_DIR` / `OP_OPEN`: the allocated handle index.
    pub bytes_read_or_handle: u64, // offset 8
    /// For `OP_OPEN`: file size at open time. 0 for all other ops.
    pub file_size: u64,            // offset 16
    /// Reserved for future response extensions. Zeroed by the host; ignored by the guest.
    pub _reserved: [u8; 2024],     // offset 24–2047
}

// ── Compile-time size guards ─────────────────────────────────────────────────

const _: () = assert!(
    core::mem::size_of::<AttachedDirRequest>() == ATTACHED_DIR_REQUEST_SIZE,
    "AttachedDirRequest must be exactly 2048 bytes",
);

const _: () = assert!(
    core::mem::size_of::<AttachedDirResponse>() == ATTACHED_DIR_RESPONSE_SIZE,
    "AttachedDirResponse must be exactly 2048 bytes",
);

// ── Tests ────────────────────────────────────────────────────────────────────

#[cfg(test)]
mod tests {
    use super::*;

    // ── Size assertions (load-bearing for host and guest) ─────────────────────────

    #[test]
    fn test_request_struct_size() {
        assert_eq!(core::mem::size_of::<AttachedDirRequest>(), 2048);
    }

    #[test]
    fn test_response_struct_size() {
        assert_eq!(core::mem::size_of::<AttachedDirResponse>(), 2048);
    }

    // ── Field-offset assertions (load-bearing for host and guest) ─────────────────

    #[test]
    fn test_request_field_offsets() {
        assert_eq!(core::mem::offset_of!(AttachedDirRequest, abi_version), 0);
        assert_eq!(core::mem::offset_of!(AttachedDirRequest, op_kind), 4);
        assert_eq!(core::mem::offset_of!(AttachedDirRequest, _pad1), 5);
        assert_eq!(core::mem::offset_of!(AttachedDirRequest, dir_handle), 8);
        assert_eq!(core::mem::offset_of!(AttachedDirRequest, _pad2), 9);
        assert_eq!(core::mem::offset_of!(AttachedDirRequest, file_handle), 12);
        assert_eq!(core::mem::offset_of!(AttachedDirRequest, offset), 16);
        assert_eq!(core::mem::offset_of!(AttachedDirRequest, len), 24);
        assert_eq!(core::mem::offset_of!(AttachedDirRequest, guest_dst_gpa), 32);
        assert_eq!(core::mem::offset_of!(AttachedDirRequest, path_len), 40);
        assert_eq!(core::mem::offset_of!(AttachedDirRequest, _pad3), 42);
        assert_eq!(core::mem::offset_of!(AttachedDirRequest, path_bytes), 48);
        assert_eq!(core::mem::offset_of!(AttachedDirRequest, _reserved), 304);
    }

    #[test]
    fn test_response_field_offsets() {
        assert_eq!(core::mem::offset_of!(AttachedDirResponse, abi_version), 0);
        assert_eq!(core::mem::offset_of!(AttachedDirResponse, error), 4);
        assert_eq!(
            core::mem::offset_of!(AttachedDirResponse, bytes_read_or_handle),
            8
        );
        assert_eq!(core::mem::offset_of!(AttachedDirResponse, file_size), 16);
        assert_eq!(core::mem::offset_of!(AttachedDirResponse, _reserved), 24);
    }

    // ── Error-enum discriminants ─────────────────────────────────────────────

    #[test]
    fn test_error_discriminants_are_stable() {
        assert_eq!(AttachedDirError::Ok as u32, 0);
        assert_eq!(AttachedDirError::NotFound as u32, 1);
        assert_eq!(AttachedDirError::PermissionDenied as u32, 2);
        assert_eq!(AttachedDirError::HostIoError as u32, 3);
        assert_eq!(AttachedDirError::SymlinkRejected as u32, 4);
        assert_eq!(AttachedDirError::HostOutOfFds as u32, 5);
        assert_eq!(AttachedDirError::InvalidArgument as u32, 6);
        assert_eq!(AttachedDirError::InvalidPath as u32, 7);
        assert_eq!(AttachedDirError::PathTooLong as u32, 8);
        assert_eq!(AttachedDirError::LabelNotFound as u32, 9);
        assert_eq!(AttachedDirError::InvalidLabel as u32, 10);
        assert_eq!(AttachedDirError::InvalidHandle as u32, 11);
        assert_eq!(AttachedDirError::HandleTableFull as u32, 12);
        assert_eq!(AttachedDirError::BufferTooSmall as u32, 13);
        assert_eq!(AttachedDirError::InvalidGpa as u32, 14);
        assert_eq!(AttachedDirError::NotConfigured as u32, 15);
        assert_eq!(AttachedDirError::InvalidOpKind as u32, 16);
        assert_eq!(AttachedDirError::IsDirectory as u32, 17);
    }

    #[test]
    fn test_error_from_u32_roundtrips_all_known_values() {
        for discriminant in 0u32..=17 {
            let e = AttachedDirError::from_u32(discriminant);
            assert_eq!(
                e as u32, discriminant,
                "from_u32({discriminant}) did not round-trip"
            );
        }
    }

    #[test]
    fn test_error_from_u32_unknown_degrades_to_host_io_error() {
        assert_eq!(
            AttachedDirError::from_u32(18),
            AttachedDirError::HostIoError
        );
        assert_eq!(
            AttachedDirError::from_u32(255),
            AttachedDirError::HostIoError
        );
        assert_eq!(
            AttachedDirError::from_u32(u32::MAX),
            AttachedDirError::HostIoError
        );
    }

    // ── AttachedDir ──────────────────────────────────────────────────────────

    #[test]
    fn test_attached_dir_is_copy() {
        let d = AttachedDir { idx: 3 };
        let d2 = d; // Copy — not a move
        assert_eq!(d.idx, d2.idx);
    }

    #[test]
    fn test_attached_dir_eq() {
        assert_eq!(AttachedDir { idx: 0 }, AttachedDir { idx: 0 });
        assert_ne!(AttachedDir { idx: 0 }, AttachedDir { idx: 1 });
    }

    // ── Constants ────────────────────────────────────────────────────────────

    #[test]
    fn test_block_layout_constants_are_consistent() {
        assert_eq!(
            ATTACHED_DIR_BLOCK_SIZE,
            ATTACHED_DIR_REQUEST_SIZE + ATTACHED_DIR_RESPONSE_SIZE
        );
        assert_eq!(ATTACHED_DIR_REQUEST_OFFSET, 0);
        assert_eq!(ATTACHED_DIR_RESPONSE_OFFSET, ATTACHED_DIR_REQUEST_SIZE);
        assert_eq!(ATTACHED_DIR_RESPONSE_OFFSET, 2048);
    }

    #[test]
    fn test_op_constants_are_distinct_and_in_valid_range() {
        let ops = [OP_OPEN_DIR, OP_OPEN, OP_READ, OP_CLOSE];
        for &op in &ops {
            assert!(op >= 1 && op <= 4, "op {op} out of valid range 1..=4");
        }
        // All four must be distinct
        for i in 0..ops.len() {
            for j in (i + 1)..ops.len() {
                assert_ne!(ops[i], ops[j], "duplicate op code at indices {i} and {j}");
            }
        }
    }

    #[test]
    fn test_abi_version_constant() {
        assert_eq!(ATTACHED_DIR_ABI_VERSION, 1);
    }

    #[test]
    fn test_capacity_constants() {
        assert_eq!(MAX_ATTACHED_DIRS, 4);
        assert_eq!(MAX_FILE_HANDLES_PER_VM, 16);
        assert_eq!(MAX_LABEL_LEN, 32);
        assert_eq!(MAX_PATH_LEN, 255);
        assert_eq!(MAX_CHUNK_SIZE, 16 * 1024 * 1024);
    }

    #[test]
    fn test_port_constant() {
        assert_eq!(ATTACHED_DIR_PORT, 0x540);
    }

    #[test]
    fn test_block_base_gpa() {
        assert_eq!(ATTACHED_DIR_BLOCK_BASE, 0x000E_0000);
    }
}
