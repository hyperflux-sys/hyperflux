//! Host-side `attached_dir` subsystem.
//!
//! Services the guest's PIO-doorbell hypercall at `ATTACHED_DIR_PORT` against
//! a bounded set of operator-attached host directories.
//!
//! The host never exposes host paths to the guest, never opens a file outside
//! the attached directory, not even through a symlink, and enforces a strict path
//! grammar + GPA-range check before any syscall runs.
//! The wire types (`AttachedDirRequest`, `AttachedDirResponse`, `AttachedDirError`,
//! op codes, size constants) are defined in `hyperflux_common::attached_dir` —
//! this module does NOT redeclare them.
//!
//! ## Concurrency invariants
//!
//! - `attachments` is immutable after `AttachedDirState::new` returns; shared
//!   via `Arc` across vCPU threads without a lock.
//! - The `file_handles` `Mutex` is held **only** during slot manipulation.
//!   Opening, reading and closing run with the lock released. A read holds a
//!   reference to the file, so a close at the same time cannot give the file
//!   descriptor to another file before the read ends.
//! - The doorbell handler runs in the vCPU thread that took the VMEXIT, after
//!   `VcpuRunResult::IoOut`. Different vCPUs may service hypercalls concurrently;
//!   the handle-table mutex is the only cross-vCPU serialization point.

use std::ffi::{CStr, CString};
use std::fs::{File, Metadata};
use std::io;
use std::os::unix::ffi::OsStrExt;
use std::os::unix::fs::OpenOptionsExt;
use std::os::unix::io::{AsRawFd, FromRawFd, OwnedFd, RawFd};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};

use hyperflux_common::attached_dir::{
    ATTACHED_DIR_ABI_VERSION, ATTACHED_DIR_BLOCK_BASE, ATTACHED_DIR_REQUEST_OFFSET,
    ATTACHED_DIR_RESPONSE_OFFSET, AttachedDirError, AttachedDirRequest, AttachedDirResponse,
    MAX_ATTACHED_DIRS, MAX_CHUNK_SIZE, MAX_FILE_HANDLES_PER_VM, MAX_LABEL_LEN, MAX_PATH_LEN,
    OP_CLOSE, OP_OPEN, OP_OPEN_DIR, OP_READ,
};
use hyperflux_common::layout::{net_region_base, stack_pd_boundary};

/// Labels an attachment may not use; `VmConfig` rejects them.
pub const RESERVED_LABELS: &[&str] = &["host", "system", "boot", "self", "root"];

// ── Configuration types (public API for VmConfig builders) ──────────────────

/// Operator-supplied attachment specification: a label plus a host-side
/// directory path. The label is what the guest will request via
/// `open_attached_dir(label)`; what the guest opens is always inside `host_path`.
///
/// Implements `Serialize`/`Deserialize` so the spec can travel over the
/// Fluxion control-plane JSON wire as part of `ApiCommand::Boot`.
/// PathBuf serializes as the host path string; callers
/// are responsible for using paths the daemon process can resolve.
#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub struct AttachedDirSpec {
    pub label: String,
    pub host_path: PathBuf,
}

/// Errors rejected at VM-construction time. A VM whose `attached_dirs` fails
/// validation NEVER starts — the operator sees the error at the CLI layer.
#[derive(Debug, thiserror::Error, PartialEq, Eq)]
pub enum AttachedDirConfigError {
    #[error("too many attached directories: {count} > max {max}")]
    TooMany { count: usize, max: usize },
    #[error("label '{0}' is invalid (must be 1..=32 bytes of [a-zA-Z0-9_-])")]
    InvalidLabel(String),
    #[error("label '{0}' is reserved")]
    ReservedLabel(String),
    #[error("duplicate label '{0}'")]
    DuplicateLabel(String),
}

/// Validate a single label against the grammar.
pub fn validate_label(label: &str) -> Result<(), AttachedDirConfigError> {
    if label.is_empty() || label.len() > MAX_LABEL_LEN {
        return Err(AttachedDirConfigError::InvalidLabel(label.to_string()));
    }
    for b in label.bytes() {
        match b {
            b'a'..=b'z' | b'A'..=b'Z' | b'0'..=b'9' | b'_' | b'-' => {}
            _ => return Err(AttachedDirConfigError::InvalidLabel(label.to_string())),
        }
    }
    if RESERVED_LABELS.contains(&label) {
        return Err(AttachedDirConfigError::ReservedLabel(label.to_string()));
    }
    Ok(())
}

/// Validate the full attachment set: count bound, per-label grammar + reserved
/// word check, and cross-label uniqueness.
pub fn validate_attached_dirs(specs: &[AttachedDirSpec]) -> Result<(), AttachedDirConfigError> {
    if specs.len() > MAX_ATTACHED_DIRS {
        return Err(AttachedDirConfigError::TooMany {
            count: specs.len(),
            max: MAX_ATTACHED_DIRS,
        });
    }
    for spec in specs {
        validate_label(&spec.label)?;
    }
    for i in 0..specs.len() {
        for j in (i + 1)..specs.len() {
            if specs[i].label == specs[j].label {
                return Err(AttachedDirConfigError::DuplicateLabel(
                    specs[i].label.clone(),
                ));
            }
        }
    }
    Ok(())
}

// ── Internal host-side state ────────────────────────────────────────────────

struct AttachmentEntry {
    label: String,
    dirfd: OwnedFd, // O_PATH | O_DIRECTORY | O_CLOEXEC
}

/// Per-VM runtime state for the `attached_dir` subsystem.
///
/// Held inside `Vm` as an `Arc` so the IoOut dispatch arm can service
/// hypercalls without borrowing `&mut self` on the VM. The raw pointer
/// `guest_mem_base` is the `MemoryRegion::host_addr` snapshot taken at
/// `AttachedDirState::new` — valid for the lifetime of the owning `Vm`
/// because `MemoryRegion` does not reallocate (only `reset_region`
/// MADV_DONTNEED's pages).
pub struct AttachedDirState {
    attachments: Vec<AttachmentEntry>,
    file_handles: Mutex<Vec<Option<Arc<File>>>>,
    guest_mem_base: *mut u8,
    guest_mem_size: u64,
    guest_heap_end: u64,
}

// SAFETY: `guest_mem_base` points into memory owned by the parent `Vm` for the
// entire lifetime of the `AttachedDirState`. All writes through this pointer
// go to distinct per-VM memory; no cross-VM aliasing is possible because each
// `Vm` owns its own `AttachedDirState`.
unsafe impl Send for AttachedDirState {}
unsafe impl Sync for AttachedDirState {}

impl AttachedDirState {
    /// Open a dirfd for each spec and install the immutable attachment table.
    ///
    /// Callers must ensure `specs` has already passed `validate_attached_dirs`;
    /// this constructor performs only the I/O (dirfd open) step.
    pub fn new(
        specs: &[AttachedDirSpec],
        guest_mem_base: *mut u8,
        guest_mem_size: u64,
    ) -> io::Result<Arc<Self>> {
        Self::new_with_heap_end(
            specs,
            guest_mem_base,
            guest_mem_size,
            net_region_base(guest_mem_size),
        )
    }

    pub fn new_with_heap_end(
        specs: &[AttachedDirSpec],
        guest_mem_base: *mut u8,
        guest_mem_size: u64,
        guest_heap_end: u64,
    ) -> io::Result<Arc<Self>> {
        if guest_heap_end > guest_mem_size {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "attached_dir heap end exceeds guest memory size",
            ));
        }
        let mut attachments = Vec::with_capacity(specs.len());
        for spec in specs {
            let dirfd = open_dirfd(&spec.host_path)?;
            attachments.push(AttachmentEntry {
                label: spec.label.clone(),
                dirfd,
            });
        }
        let mut slots = Vec::with_capacity(MAX_FILE_HANDLES_PER_VM);
        for _ in 0..MAX_FILE_HANDLES_PER_VM {
            slots.push(None);
        }
        Ok(Arc::new(Self {
            attachments,
            file_handles: Mutex::new(slots),
            guest_mem_base,
            guest_mem_size,
            guest_heap_end,
        }))
    }

    /// Service one doorbell VMEXIT: read the request block at the shared GPA,
    /// dispatch to the matching op handler, write back the response.
    ///
    /// This is the single entry point invoked from the IoOut dispatch arm at
    /// `Vm::run_vcpu` / `Vm::run`.
    pub fn handle_doorbell(&self) {
        let req = unsafe { self.read_request() };
        let response = self.dispatch(&req);
        unsafe { self.write_response(&response) };
    }

    // ── Request/response I/O (direct-GPA access into the shared block) ─────

    /// SAFETY: caller must hold the per-VM guest-side mutex (enforced by the
    /// guest transport). `guest_mem_base + ATTACHED_DIR_BLOCK_BASE` is mapped
    /// for the lifetime of the VM. The returned value is a by-value copy.
    unsafe fn read_request(&self) -> AttachedDirRequest {
        unsafe {
            let req_addr = self
                .guest_mem_base
                .add(ATTACHED_DIR_BLOCK_BASE as usize + ATTACHED_DIR_REQUEST_OFFSET)
                as *const AttachedDirRequest;
            core::ptr::read_unaligned(req_addr)
        }
    }

    /// SAFETY: as per `read_request`. Overwrites the entire 2048-byte response
    /// region including `_reserved` (zeroed by `make_response`).
    unsafe fn write_response(&self, resp: &AttachedDirResponse) {
        unsafe {
            let resp_addr = self
                .guest_mem_base
                .add(ATTACHED_DIR_BLOCK_BASE as usize + ATTACHED_DIR_RESPONSE_OFFSET)
                as *mut AttachedDirResponse;
            core::ptr::write_unaligned(resp_addr, copy_response(resp));
        }
    }

    // ── Dispatch ────────────────────────────────────────────────────────────

    fn dispatch(&self, req: &AttachedDirRequest) -> AttachedDirResponse {
        // Step 2: ABI-version check — BEFORE op-kind dispatch.
        let abi_version =
            unsafe { core::ptr::read_unaligned(core::ptr::addr_of!(req.abi_version)) };
        if abi_version != ATTACHED_DIR_ABI_VERSION {
            return make_response(AttachedDirError::InvalidArgument, 0, 0);
        }

        // Step 3: op-kind range check.
        let op_kind = req.op_kind;
        if !matches!(op_kind, OP_OPEN_DIR | OP_OPEN | OP_READ | OP_CLOSE) {
            return make_response(AttachedDirError::InvalidOpKind, 0, 0);
        }

        // If no attachments were configured, any OP_OPEN_DIR is meaningless.
        // (Other ops can still reach InvalidHandle / LabelNotFound naturally.)
        if self.attachments.is_empty() && op_kind == OP_OPEN_DIR {
            return make_response(AttachedDirError::NotConfigured, 0, 0);
        }

        match op_kind {
            OP_OPEN_DIR => self.op_open_dir(req),
            OP_OPEN => self.op_open(req),
            OP_READ => self.op_read(req),
            OP_CLOSE => self.op_close(req),
            _ => make_response(AttachedDirError::InvalidOpKind, 0, 0),
        }
    }

    // ── Op handlers ─────────────────────────────────────────────────────────

    fn op_open_dir(&self, req: &AttachedDirRequest) -> AttachedDirResponse {
        let label_bytes = match request_path_slice(req) {
            Ok(b) => b,
            Err(e) => return make_response(e, 0, 0),
        };
        let label = match validate_label_bytes(label_bytes) {
            Ok(s) => s,
            Err(e) => return make_response(e, 0, 0),
        };
        match self.attachments.iter().position(|a| a.label == label) {
            Some(idx) if idx <= u8::MAX as usize => {
                make_response(AttachedDirError::Ok, idx as u64, 0)
            }
            Some(_) => make_response(AttachedDirError::InvalidArgument, 0, 0),
            None => make_response(AttachedDirError::LabelNotFound, 0, 0),
        }
    }

    fn op_open(&self, req: &AttachedDirRequest) -> AttachedDirResponse {
        let dir_handle = req.dir_handle as usize;
        let dir = match self.attachments.get(dir_handle) {
            Some(d) => d,
            None => return make_response(AttachedDirError::InvalidHandle, 0, 0),
        };
        let path_bytes = match request_path_slice(req) {
            Ok(b) => b,
            Err(e) => return make_response(e, 0, 0),
        };
        let path = match validate_path_bytes(path_bytes) {
            Ok(s) => s,
            Err(e) => return make_response(e, 0, 0),
        };

        // openat needs the path relative to the dirfd; strip the leading '/'.
        // The path grammar guarantees it is there.
        debug_assert!(path.starts_with('/'));
        let relpath = &path[1..];
        let cpath = match CString::new(relpath) {
            Ok(c) => c,
            Err(_) => return make_response(AttachedDirError::InvalidPath, 0, 0),
        };

        let (file, metadata) = match open_file_beneath(&dir.dirfd, &cpath) {
            Ok(opened) => opened,
            Err(e) => return make_response(e, 0, 0),
        };
        let file_size = metadata.len();

        match self.allocate_handle(file) {
            Ok(handle) => make_response(AttachedDirError::Ok, handle as u64, file_size),
            Err(e) => make_response(e, 0, 0),
        }
    }

    fn op_read(&self, req: &AttachedDirRequest) -> AttachedDirResponse {
        let file_handle = req.file_handle;
        let offset = req.offset;
        let len = req.len;
        let gpa = req.guest_dst_gpa;

        if len > MAX_CHUNK_SIZE as u64 {
            return make_response(AttachedDirError::InvalidArgument, 0, 0);
        }
        if let Err(e) = validate_gpa(gpa, len, self.guest_mem_size, self.guest_heap_end) {
            return make_response(e, 0, 0);
        }

        let open_file = {
            let guard = self.file_handles.lock().unwrap();
            guard.get(file_handle as usize).cloned().flatten()
        };
        let Some(file) = open_file else {
            return make_response(AttachedDirError::InvalidHandle, 0, 0);
        };

        // SAFETY: `gpa..gpa+len` is inside the guest heap (verified above), and
        // `guest_heap_end <= guest_mem_size`; therefore `guest_mem_base.add(gpa)`
        // is a valid mutable pointer into the per-VM mapping.
        let read = repeat(|| unsafe {
            libc::pread(
                file.as_raw_fd(),
                self.guest_mem_base.add(gpa as usize) as *mut libc::c_void,
                len as libc::size_t,
                offset as libc::off_t,
            ) as libc::c_long
        });
        match read {
            Ok(read) => make_response(AttachedDirError::Ok, read as u64, 0),
            Err(e) => make_response(map_io_error(e), 0, 0),
        }
    }

    fn op_close(&self, req: &AttachedDirRequest) -> AttachedDirResponse {
        let file_handle = req.file_handle;
        // Take the file out under the lock, release, then drop. `close(2)` runs
        // inside File::Drop with the lock already released.
        let taken = {
            let mut guard = self.file_handles.lock().unwrap();
            match guard.get_mut(file_handle as usize) {
                Some(slot) => slot.take(),
                None => return make_response(AttachedDirError::InvalidHandle, 0, 0),
            }
        };
        match taken {
            Some(file) => {
                drop(file);
                make_response(AttachedDirError::Ok, 0, 0)
            }
            None => make_response(AttachedDirError::InvalidHandle, 0, 0),
        }
    }

    // ── Handle-table primitives ─────────────────────────────────────

    fn allocate_handle(&self, file: File) -> Result<u32, AttachedDirError> {
        let mut guard = self.file_handles.lock().unwrap();
        let idx = guard
            .iter()
            .position(|slot| slot.is_none())
            .ok_or(AttachedDirError::HandleTableFull)?;
        guard[idx] = Some(Arc::new(file));
        Ok(idx as u32)
    }

    // ── Inspection helpers (for tests / debug) ─────────────────────────────

    /// Number of attached directories. Used by smoke tests.
    pub fn attachment_count(&self) -> usize {
        self.attachments.len()
    }

    /// Labels in attachment order. Returned by-value because `OwnedFd` is
    /// expensive to clone; callers only want the labels.
    pub fn attachment_labels(&self) -> Vec<String> {
        self.attachments.iter().map(|a| a.label.clone()).collect()
    }
}

// ── Helpers ─────────────────────────────────────────────────────────────────

fn open_dirfd(path: &Path) -> io::Result<OwnedFd> {
    let cpath = CString::new(path.as_os_str().as_bytes())
        .map_err(|_| io::Error::new(io::ErrorKind::InvalidInput, "path contains NUL byte"))?;
    // SAFETY: `cpath.as_ptr()` is a valid C string for the duration of the call.
    let fd = unsafe {
        libc::open(
            cpath.as_ptr(),
            libc::O_PATH | libc::O_DIRECTORY | libc::O_CLOEXEC,
        )
    };
    if fd < 0 {
        return Err(io::Error::last_os_error());
    }
    // SAFETY: fd was just returned successfully; ownership transfers to OwnedFd.
    Ok(unsafe { OwnedFd::from_raw_fd(fd as RawFd) })
}

/// Repeats a system call that a signal interrupted, or that the kernel asks to repeat.
fn repeat(mut call: impl FnMut() -> libc::c_long) -> io::Result<usize> {
    const ATTEMPTS: usize = 32;
    let mut attempt = 0;
    loop {
        attempt += 1;
        if let Ok(result) = usize::try_from(call()) {
            return Ok(result);
        }
        let error = io::Error::last_os_error();
        let again = matches!(error.raw_os_error(), Some(libc::EAGAIN | libc::EINTR));
        if !again || attempt == ATTEMPTS {
            return Err(error);
        }
    }
}

/// Opens `path` in `dir`. Neither the path nor a symlink on it may lead out of
/// `dir`.
fn open_beneath(dir: &impl AsRawFd, path: &CStr, flags: libc::c_int) -> io::Result<OwnedFd> {
    // SAFETY: zero is valid for every field.
    let mut how: libc::open_how = unsafe { core::mem::zeroed() };
    how.flags = (flags | libc::O_CLOEXEC) as u64;
    how.resolve = libc::RESOLVE_BENEATH | libc::RESOLVE_NO_MAGICLINKS;

    // The kernel gives up with EAGAIN when it follows `..` while something in the
    // same filesystem is renamed.
    // SAFETY: `path` and `how` are valid for the call.
    let fd = repeat(|| unsafe {
        libc::syscall(
            libc::SYS_openat2,
            dir.as_raw_fd(),
            path.as_ptr(),
            &how as *const libc::open_how,
            core::mem::size_of::<libc::open_how>(),
        )
    })?;
    // SAFETY: the kernel just returned it, and nothing else owns it.
    let file = unsafe { OwnedFd::from_raw_fd(fd as RawFd) };

    // `/proc` can be mounted in `dir`, and `/proc/self/mem` is the memory of this
    // process, with that of all VMs.
    // SAFETY: zero is valid for every field, and the call only writes to `filesystem`.
    let filesystem = unsafe {
        let mut filesystem: libc::statfs = core::mem::zeroed();
        repeat(|| libc::fstatfs(file.as_raw_fd(), &raw mut filesystem).into())?;
        filesystem
    };
    if filesystem.f_type == libc::PROC_SUPER_MAGIC {
        return Err(io::Error::from_raw_os_error(libc::EACCES));
    }
    Ok(file)
}

/// Opens the file `path` in `dir` for reading.
fn open_file_beneath(dir: &OwnedFd, path: &CStr) -> Result<(File, Metadata), AttachedDirError> {
    // Opening a named pipe or a device already affects other programs or the hardware.
    // With O_PATH, the kernel only looks the path up.
    let found = File::from(open_beneath(dir, path, libc::O_PATH).map_err(map_io_error)?);
    let metadata = found.metadata().map_err(map_io_error)?;
    if metadata.is_dir() {
        return Err(AttachedDirError::IsDirectory);
    }
    if !metadata.is_file() {
        return Err(AttachedDirError::PermissionDenied);
    }
    // This is the same file, whatever is at `path` by now. O_NONBLOCK is for files that
    // another program has a lease on.
    let file = File::options()
        .read(true)
        .custom_flags(libc::O_NONBLOCK)
        .open(format!("/proc/self/fd/{}", found.as_raw_fd()))
        .map_err(map_io_error)?;
    Ok((file, metadata))
}

fn make_response(
    error: AttachedDirError,
    bytes_read_or_handle: u64,
    file_size: u64,
) -> AttachedDirResponse {
    AttachedDirResponse {
        abi_version: ATTACHED_DIR_ABI_VERSION,
        error: error as u32,
        bytes_read_or_handle,
        file_size,
        _reserved: [0u8; 2024],
    }
}

/// Byte-copy a response struct. `AttachedDirResponse` is `#[repr(C, packed)]`
/// and contains a 2024-byte array, so implicit `Copy` is not available.
fn copy_response(src: &AttachedDirResponse) -> AttachedDirResponse {
    AttachedDirResponse {
        abi_version: src.abi_version,
        error: src.error,
        bytes_read_or_handle: src.bytes_read_or_handle,
        file_size: src.file_size,
        _reserved: [0u8; 2024],
    }
}

/// Extract the `path_bytes[..path_len]` slice from a request, with bound checks.
fn request_path_slice(req: &AttachedDirRequest) -> Result<&[u8], AttachedDirError> {
    let path_len = unsafe { core::ptr::read_unaligned(core::ptr::addr_of!(req.path_len)) } as usize;
    if path_len == 0 {
        return Err(AttachedDirError::InvalidPath);
    }
    if path_len > req.path_bytes.len() {
        return Err(AttachedDirError::PathTooLong);
    }
    if path_len > MAX_PATH_LEN {
        return Err(AttachedDirError::PathTooLong);
    }
    Ok(&req.path_bytes[..path_len])
}

/// Validate the label grammar at request time (per-request form).
fn validate_label_bytes(bytes: &[u8]) -> Result<&str, AttachedDirError> {
    if bytes.is_empty() || bytes.len() > MAX_LABEL_LEN {
        return Err(AttachedDirError::InvalidLabel);
    }
    for &b in bytes {
        match b {
            b'a'..=b'z' | b'A'..=b'Z' | b'0'..=b'9' | b'_' | b'-' => {}
            _ => return Err(AttachedDirError::InvalidLabel),
        }
    }
    std::str::from_utf8(bytes).map_err(|_| AttachedDirError::InvalidLabel)
}

/// Validate the chroot-relative path grammar.
fn validate_path_bytes(bytes: &[u8]) -> Result<&str, AttachedDirError> {
    if bytes.is_empty() {
        return Err(AttachedDirError::InvalidPath);
    }
    if bytes.len() > MAX_PATH_LEN {
        return Err(AttachedDirError::PathTooLong);
    }
    if bytes[0] != b'/' {
        return Err(AttachedDirError::InvalidPath);
    }
    if bytes.len() == 1 {
        // Just "/" is the root — not a regular file, not addressable.
        return Err(AttachedDirError::InvalidPath);
    }
    if bytes[bytes.len() - 1] == b'/' {
        return Err(AttachedDirError::InvalidPath);
    }
    for &b in bytes {
        match b {
            b'a'..=b'z' | b'A'..=b'Z' | b'0'..=b'9' | b'.' | b'-' | b'_' | b'/' => {}
            _ => return Err(AttachedDirError::InvalidPath),
        }
    }
    // Split at '/': first segment is empty (leading '/'); reject empty
    // segments in the tail (catches "//"), and reject "." / "..".
    let mut iter = bytes.split(|&b| b == b'/');
    let _leading_empty = iter.next(); // empty, from leading '/'
    for seg in iter {
        if seg.is_empty() {
            return Err(AttachedDirError::InvalidPath);
        }
        if seg == b"." || seg == b".." {
            return Err(AttachedDirError::InvalidPath);
        }
    }
    std::str::from_utf8(bytes).map_err(|_| AttachedDirError::InvalidPath)
}

/// GPA bounds check for OP_READ. Guest destination must lie entirely
/// inside the heap region `[stack_pd_boundary, guest_heap_end)`.
fn validate_gpa(
    gpa: u64,
    len: u64,
    memory_size: u64,
    guest_heap_end: u64,
) -> Result<(), AttachedDirError> {
    let heap_start = stack_pd_boundary(memory_size);
    let heap_end = guest_heap_end;
    if heap_end > memory_size || heap_end < heap_start {
        return Err(AttachedDirError::InvalidGpa);
    }
    if gpa < heap_start || gpa >= heap_end {
        return Err(AttachedDirError::InvalidGpa);
    }
    let end = gpa.checked_add(len).ok_or(AttachedDirError::InvalidGpa)?;
    if end > heap_end {
        return Err(AttachedDirError::InvalidGpa);
    }
    Ok(())
}

/// Map `std::io::Error` → `AttachedDirError`.
///
/// `EMFILE` and `ENFILE` both map to `HostOutOfFds`, which covers the
/// per-process and the system-wide limit.
fn map_io_error(err: io::Error) -> AttachedDirError {
    use io::ErrorKind::*;
    match err.kind() {
        NotFound => AttachedDirError::NotFound,
        PermissionDenied => AttachedDirError::PermissionDenied,
        _ => match err.raw_os_error() {
            Some(libc::ENOTDIR) => AttachedDirError::NotFound,
            Some(libc::ELOOP | libc::EXDEV) => AttachedDirError::SymlinkRejected,
            Some(libc::EMFILE) | Some(libc::ENFILE) => AttachedDirError::HostOutOfFds,
            Some(libc::EISDIR) => AttachedDirError::IsDirectory,
            Some(libc::EIO) => AttachedDirError::HostIoError,
            Some(libc::EINVAL) => AttachedDirError::InvalidArgument,
            _ => AttachedDirError::HostIoError,
        },
    }
}

// ── Tests ────────────────────────────────────────────────────────────────────

#[cfg(test)]
mod tests {
    use super::*;

    // ── Label / config validation (no I/O, no VM) ─────────────────────────

    #[test]
    fn valid_labels_pass() {
        for good in ["data", "trace", "abc-123", "A_b9", "x"] {
            assert!(validate_label(good).is_ok(), "label '{good}' should pass");
        }
    }

    #[test]
    fn reserved_labels_rejected() {
        for bad in RESERVED_LABELS {
            assert!(matches!(
                validate_label(bad),
                Err(AttachedDirConfigError::ReservedLabel(_))
            ));
        }
    }

    #[test]
    fn invalid_label_grammar_rejected() {
        for bad in ["", "a/b", "a.b", " space", "a b", &"a".repeat(33)] {
            assert!(matches!(
                validate_label(bad),
                Err(AttachedDirConfigError::InvalidLabel(_))
            ));
        }
    }

    #[test]
    fn duplicate_labels_rejected() {
        let specs = vec![
            AttachedDirSpec {
                label: "data".into(),
                host_path: PathBuf::from("/a"),
            },
            AttachedDirSpec {
                label: "data".into(),
                host_path: PathBuf::from("/b"),
            },
        ];
        assert!(matches!(
            validate_attached_dirs(&specs),
            Err(AttachedDirConfigError::DuplicateLabel(_))
        ));
    }

    #[test]
    fn too_many_attached_dirs_rejected() {
        let specs: Vec<_> = (0..MAX_ATTACHED_DIRS + 1)
            .map(|i| AttachedDirSpec {
                label: format!("d{i}"),
                host_path: PathBuf::from("/tmp"),
            })
            .collect();
        assert!(matches!(
            validate_attached_dirs(&specs),
            Err(AttachedDirConfigError::TooMany { .. })
        ));
    }

    #[test]
    fn empty_attachment_set_is_ok() {
        assert!(validate_attached_dirs(&[]).is_ok());
    }

    // ── Path grammar ───────────────────────────────────────────────

    #[test]
    fn valid_paths_pass() {
        for good in ["/a", "/a/b", "/file.bin", "/a-1/b_2/c.d", "/x/y/z.txt"] {
            assert!(
                validate_path_bytes(good.as_bytes()).is_ok(),
                "path '{good}' should pass"
            );
        }
    }

    #[test]
    fn rejected_paths() {
        let cases: &[(&[u8], &str)] = &[
            (b"", "empty"),
            (b"/", "just root"),
            (b"a/b", "no leading slash"),
            (b"/a/", "trailing slash"),
            (b"/a//b", "double slash"),
            (b"/../etc", "dotdot component"),
            (b"/a/./b", "dot component"),
            (b"/a\0b", "null byte"),
            (b"/a b", "space"),
            (b"/a\nb", "newline"),
        ];
        for (bytes, why) in cases {
            assert!(
                validate_path_bytes(bytes).is_err(),
                "should reject: {}",
                why
            );
        }
    }

    #[test]
    fn path_too_long_rejected() {
        let mut buf = vec![b'a'; MAX_PATH_LEN + 1];
        buf[0] = b'/';
        assert!(matches!(
            validate_path_bytes(&buf),
            Err(AttachedDirError::PathTooLong)
        ));
    }

    // ── GPA validation ─────────────────────────────────────────────

    #[test]
    fn gpa_inside_heap_ok() {
        let mem = 0x4000000;
        let heap_start = stack_pd_boundary(mem);
        let heap_end = net_region_base(mem);
        assert!(validate_gpa(heap_start, 64, mem, heap_end).is_ok());
        assert!(validate_gpa(heap_end - 64, 64, mem, heap_end).is_ok());
    }

    #[test]
    fn gpa_below_heap_rejected() {
        let mem = 0x4000000;
        let heap_start = stack_pd_boundary(mem);
        let heap_end = net_region_base(mem);
        assert_eq!(
            validate_gpa(heap_start - 1, 64, mem, heap_end),
            Err(AttachedDirError::InvalidGpa)
        );
    }

    #[test]
    fn gpa_past_heap_end_rejected() {
        let mem = 0x4000000;
        let heap_end = net_region_base(mem);
        assert_eq!(
            validate_gpa(heap_end - 32, 64, mem, heap_end),
            Err(AttachedDirError::InvalidGpa)
        );
    }

    #[test]
    fn gpa_dynamic_heap_end_rejects_jumbo_net_tail_overlap() {
        let mem = 0x2000_0000;
        let legacy_heap_end = net_region_base(mem);
        let jumbo_buf_size = hyperflux_common::packet_buf_size_for_mtu(9000);
        let jumbo_net_size =
            hyperflux_common::net_region_size_for_lanes_and_buf_size(32, jumbo_buf_size);
        let dynamic_heap_end = mem - jumbo_net_size;

        assert!(
            dynamic_heap_end < legacy_heap_end,
            "jumbo net tail should start before the legacy normal-MTU tail"
        );
        assert!(validate_gpa(dynamic_heap_end - 64, 64, mem, dynamic_heap_end).is_ok());
        assert_eq!(
            validate_gpa(dynamic_heap_end, 64, mem, dynamic_heap_end),
            Err(AttachedDirError::InvalidGpa)
        );
    }

    #[test]
    fn gpa_overflow_rejected() {
        let mem = 0x4000000;
        let heap_end = net_region_base(mem);
        assert_eq!(
            validate_gpa(u64::MAX - 10, 100, mem, heap_end),
            Err(AttachedDirError::InvalidGpa)
        );
    }

    // ── Errno map ─────────────────────────────────────────────────────────

    #[test]
    fn errno_mapping_covers_table() {
        assert_eq!(
            map_io_error(io::Error::from_raw_os_error(libc::ELOOP)),
            AttachedDirError::SymlinkRejected
        );
        assert_eq!(
            map_io_error(io::Error::from_raw_os_error(libc::EXDEV)),
            AttachedDirError::SymlinkRejected
        );
        assert_eq!(
            map_io_error(io::Error::from_raw_os_error(libc::EMFILE)),
            AttachedDirError::HostOutOfFds
        );
        assert_eq!(
            map_io_error(io::Error::from_raw_os_error(libc::ENFILE)),
            AttachedDirError::HostOutOfFds
        );
        assert_eq!(
            map_io_error(io::Error::from_raw_os_error(libc::EISDIR)),
            AttachedDirError::IsDirectory
        );
        assert_eq!(
            map_io_error(io::Error::from_raw_os_error(libc::ENOTDIR)),
            AttachedDirError::NotFound
        );
        assert_eq!(
            map_io_error(io::Error::from_raw_os_error(libc::EIO)),
            AttachedDirError::HostIoError
        );
        assert_eq!(
            map_io_error(io::Error::from(io::ErrorKind::NotFound)),
            AttachedDirError::NotFound
        );
        assert_eq!(
            map_io_error(io::Error::from(io::ErrorKind::PermissionDenied)),
            AttachedDirError::PermissionDenied
        );
    }

    // ── Smoke: AttachedDirState construction ───

    #[test]
    fn state_new_empty_ok() {
        // Empty attachment list is a valid configuration.
        let mut scratch = vec![0u8; 0x2000000];
        let state = AttachedDirState::new(&[], scratch.as_mut_ptr(), scratch.len() as u64)
            .expect("empty state should succeed");
        assert_eq!(state.attachment_count(), 0);
        assert!(state.attachment_labels().is_empty());
    }
}
