//! Host-side `attached_dir` subsystem.
//!
//! Services the guest's PIO-doorbell hypercall at `ATTACHED_DIR_PORT` against
//! a bounded set of operator-attached host directories.
//!
//! The host never exposes host paths to the guest and never opens a file outside
//! the attached directory, not even through a symlink. It checks every guest
//! address before it uses it. The wire types and what each operation does are
//! defined in `hyperflux_common::attached_dir`.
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
//! - The vCPU can lose its core during a call, so every system call that can sleep goes
//!   through [`HostCall::wait`], without the lock. Copies to the guest do not: they need
//!   a core of the VM.

use std::ffi::{CStr, CString};
use std::fs::{File, Metadata};
use std::io;
use std::os::unix::ffi::OsStrExt;
use std::os::unix::fs::{MetadataExt, OpenOptionsExt};
use std::os::unix::io::{AsRawFd, FromRawFd, OwnedFd, RawFd};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};

use hyperflux_common::attached_dir::{
    ANY_DIR, ATTACHED_DIR_ABI_VERSION, ATTACHED_DIR_V1_CALL_ADDR, AttachedDirCall,
    AttachedDirError, AttachedDirRequest, AttachedDirResponse, FileKind, MAX_ATTACHED_DIRS,
    MAX_CHUNK_SIZE, MAX_FILE_HANDLES_PER_VM, MAX_LABEL_LEN, MIN_LIST_LEN, OP_CLOSE, OP_FSTAT,
    OP_LIST, OP_LSTAT, OP_OPEN, OP_OPEN_DIR, OP_OPEN_LIST, OP_READ, OP_RESOLVE, OP_STAT,
};
use hyperflux_common::layout::{net_region_base, stack_pd_boundary};

use crate::host_call::{HostCall, OnFixedCore, wait_for};

/// How much a read copies before it checks whether the host wants the core back.
const READ_STEP: usize = 128 * 1024;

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
    if !is_valid_label(label.as_bytes()) {
        return Err(AttachedDirConfigError::InvalidLabel(label.to_string()));
    }
    if RESERVED_LABELS.contains(&label) {
        return Err(AttachedDirConfigError::ReservedLabel(label.to_string()));
    }
    Ok(())
}

/// The grammar of labels, for the configuration and for what a guest asks for.
fn is_valid_label(label: &[u8]) -> bool {
    (1..=MAX_LABEL_LEN).contains(&label.len())
        && label
            .iter()
            .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'_' | b'-'))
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

/// What a file handle of the guest stands for.
enum OpenFile {
    File(File),
    Directory(File),
    /// The directory that holds the attached directories.
    Root {
        /// Whether the guest has read the entries, which it does at once.
        listed: AtomicBool,
    },
}

/// Where a path of the guest starts.
enum Place<'a> {
    /// The directory that holds the attached directories.
    Root,
    /// `path` is relative and not empty. It can still lead out of `dir`.
    Inside {
        dir: &'a AttachmentEntry,
        path: CString,
    },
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
    file_handles: Mutex<Vec<Option<Arc<OpenFile>>>>,
    /// Not in use now, so empty. At most one per vCPU.
    loaded_data: Mutex<Vec<LoadedData>>,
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
        Ok(Arc::new(Self {
            attachments,
            file_handles: Mutex::new(Vec::new()),
            loaded_data: Mutex::new(Vec::new()),
            guest_mem_base,
            guest_mem_size,
            guest_heap_end,
        }))
    }

    /// Service one doorbell VMEXIT: read the request that the doorbell points to,
    /// dispatch to the matching op handler, write back the response.
    ///
    /// This is the single entry point invoked from the IoOut dispatch arms. A guest
    /// that rings with an address outside its memory gets no response.
    pub fn handle_doorbell(&self, doorbell: &[u8], call: &mut dyn HostCall) {
        let addr = match <[u8; 4]>::try_from(doorbell) {
            Ok(addr) => u64::from(u32::from_le_bytes(addr)),
            Err(_) => ATTACHED_DIR_V1_CALL_ADDR,
        };
        if addr + size_of::<AttachedDirCall>() as u64 > self.guest_mem_size {
            return;
        }
        // SAFETY: the call is inside guest memory, which is mapped as long as the VM
        // lives. The guest can change it at any time, so the request is copied once
        // and only the copy is used.
        let message = unsafe { self.guest_mem_base.add(addr as usize) } as *mut AttachedDirCall;
        let request = unsafe { (&raw const (*message).request).read_unaligned() };
        let response = self
            .dispatch(&request, call)
            .unwrap_or_else(|error| AttachedDirResponse::new(error, 0));
        unsafe { (&raw mut (*message).response).write_unaligned(response) };
    }

    // ── Dispatch ────────────────────────────────────────────────────────────

    fn dispatch(&self, req: &AttachedDirRequest, call: &mut dyn HostCall) -> OpResult {
        if req.abi_version != ATTACHED_DIR_ABI_VERSION {
            return Err(AttachedDirError::InvalidArgument);
        }
        match req.op_kind {
            OP_OPEN_DIR => self.op_open_dir(req),
            OP_OPEN => self.op_open(req, call),
            OP_READ => self.op_read(req, call),
            OP_CLOSE => self.op_close(req, call),
            OP_STAT => self.op_stat(req, 0, call),
            OP_LSTAT => self.op_stat(req, libc::O_NOFOLLOW, call),
            OP_FSTAT => self.op_fstat(req, call),
            OP_OPEN_LIST => self.op_open_list(req, call),
            OP_LIST => self.op_list(req, call),
            OP_RESOLVE => self.op_resolve(req, call),
            _ => Err(AttachedDirError::InvalidOpKind),
        }
    }

    // ── Op handlers ─────────────────────────────────────────────────────────

    fn op_open_dir(&self, req: &AttachedDirRequest) -> OpResult {
        if self.attachments.is_empty() {
            return Err(AttachedDirError::NotConfigured);
        }
        let label = req.path()?;
        if !is_valid_label(label) {
            return Err(AttachedDirError::InvalidLabel);
        }
        let index = self
            .index_of(label)
            .ok_or(AttachedDirError::LabelNotFound)?;
        Ok(success(index as u64))
    }

    fn op_open(&self, req: &AttachedDirRequest, call: &mut dyn HostCall) -> OpResult {
        let Place::Inside { dir, path } = self.place(req)? else {
            return Err(AttachedDirError::IsDirectory);
        };
        let (file, metadata) = open_file_beneath(&dir.dirfd, &path, call)?;
        let mut response = describe(&metadata);
        response.value = self.allocate_handle(OpenFile::File(file))?;
        Ok(response)
    }

    fn op_read(&self, req: &AttachedDirRequest, call: &mut dyn HostCall) -> OpResult {
        self.check_destination(req)?;
        let OpenFile::File(file) = &*self.file_of(req)? else {
            return Err(AttachedDirError::IsDirectory);
        };
        // SAFETY: the destination is inside the guest heap (verified above), and
        // `guest_heap_end <= guest_mem_size`; therefore this is a valid pointer into
        // the per-VM mapping, for `req.len` bytes. Only the kernel writes to it.
        let destination = unsafe { self.guest_mem_base.add(req.guest_dst_gpa as usize) };
        let len = req.len as usize;
        let mut done = 0;
        // Less than what the guest asked for means that the file ends there.
        loop {
            // SAFETY: `done <= len`.
            let rest =
                std::ptr::slice_from_raw_parts_mut(unsafe { destination.add(done) }, len - done);
            let offset = req.offset.saturating_add(done as u64);
            // SAFETY: as above.
            let read = unsafe { self.read_part(file, offset, rest, call) }.map_err(map_io_error)?;
            done += read;
            if read == 0 || done == len {
                return Ok(success(done as u64));
            }
            call.step().map_err(map_io_error)?;
        }
    }

    /// Reads from `file` at `offset` into `destination`: at most [`READ_STEP`] bytes, and
    /// none at the end of the file.
    ///
    /// # Safety
    ///
    /// `destination` must be memory that the kernel may write to.
    unsafe fn read_part(
        &self,
        file: &File,
        offset: u64,
        destination: *mut [u8],
        call: &mut dyn HostCall,
    ) -> io::Result<usize> {
        let (address, len) = (destination.cast(), destination.len().min(READ_STEP));
        let offset = offset as libc::off_t;
        let read = |flags| {
            let part = libc::iovec {
                iov_base: address,
                iov_len: len,
            };
            // SAFETY: the caller guarantees it.
            unsafe { libc::preadv2(file.as_raw_fd(), &part, 1, offset, flags) as libc::c_long }
        };
        // This fails if it had to wait for the disk, and on some filesystems always.
        if let Ok(read) = usize::try_from(read(libc::RWF_NOWAIT)) {
            return Ok(read);
        }

        let unused = self.loaded_data.lock().unwrap().pop();
        let data = unused.map_or_else(LoadedData::new, Ok)?;
        let loaded = repeat(call, || {
            let (file, pipe) = (file.as_raw_fd(), data.input.as_raw_fd());
            let mut start = offset;
            // SAFETY: the kernel writes only to `start`.
            unsafe {
                libc::splice(file, &mut start, pipe, std::ptr::null_mut(), len, 0) as libc::c_long
            }
        });
        let loaded = match loaded {
            // Not all filesystems can do this.
            Err(error) if error.raw_os_error() == Some(libc::EINVAL) => {
                return repeat(&mut OnFixedCore, || read(0));
            }
            loaded => loaded?,
        };
        let mut copied = 0;
        while copied < loaded {
            copied += repeat(&mut OnFixedCore, || {
                let pipe = data.output.as_raw_fd();
                // SAFETY: the caller guarantees it, and `loaded <= len`.
                unsafe {
                    libc::read(pipe, address.byte_add(copied), loaded - copied) as libc::c_long
                }
            })?;
        }
        // After an error, the pipe can have a rest in it and is not used again.
        self.loaded_data.lock().unwrap().push(data);
        Ok(loaded)
    }

    fn op_close(&self, req: &AttachedDirRequest, call: &mut dyn HostCall) -> OpResult {
        // Take the file out under the lock and release it. `close(2)` runs when the
        // last reference to the file goes.
        let file = self
            .file_handles
            .lock()
            .unwrap()
            .get_mut(req.file_handle as usize)
            .and_then(Option::take);
        let mut file = Some(file.ok_or(AttachedDirError::InvalidHandle)?);
        call.wait(&mut || drop(file.take())).map_err(map_io_error)?;
        Ok(success(0))
    }

    fn op_stat(
        &self,
        req: &AttachedDirRequest,
        flags: libc::c_int,
        call: &mut dyn HostCall,
    ) -> OpResult {
        match self.place(req)? {
            Place::Root => Ok(describe_root()),
            Place::Inside { dir, path } => {
                let file = open_beneath(&dir.dirfd, &path, libc::O_PATH | flags, call);
                let metadata = file.and_then(|file| metadata_of(&File::from(file), call));
                Ok(describe(&metadata.map_err(map_io_error)?))
            }
        }
    }

    fn op_fstat(&self, req: &AttachedDirRequest, call: &mut dyn HostCall) -> OpResult {
        match &*self.file_of(req)? {
            OpenFile::Root { .. } => Ok(describe_root()),
            OpenFile::File(file) | OpenFile::Directory(file) => {
                Ok(describe(&metadata_of(file, call).map_err(map_io_error)?))
            }
        }
    }

    fn op_open_list(&self, req: &AttachedDirRequest, call: &mut dyn HostCall) -> OpResult {
        let directory = match self.place(req)? {
            Place::Root => OpenFile::Root {
                listed: AtomicBool::new(false),
            },
            Place::Inside { dir, path } => {
                let flags = libc::O_RDONLY | libc::O_DIRECTORY;
                let directory =
                    open_beneath(&dir.dirfd, &path, flags, call).map_err(map_io_error)?;
                OpenFile::Directory(File::from(directory))
            }
        };
        let handle = self.allocate_handle(directory)?;
        Ok(success(handle))
    }

    fn op_list(&self, req: &AttachedDirRequest, call: &mut dyn HostCall) -> OpResult {
        self.check_destination(req)?;
        let len = req.len as usize;
        if len < MIN_LIST_LEN {
            return Err(AttachedDirError::BufferTooSmall);
        }
        let entries = match &*self.file_of(req)? {
            OpenFile::File(_) => return Err(AttachedDirError::NotDirectory),
            OpenFile::Directory(directory) => {
                read_entries(directory, len, call).map_err(map_io_error)?
            }
            OpenFile::Root { listed } if listed.swap(true, Ordering::Relaxed) => Vec::new(),
            OpenFile::Root { .. } => {
                // Even the smallest buffer has room for all of them.
                const _: () = assert!(MAX_ATTACHED_DIRS * (3 + MAX_LABEL_LEN) <= MIN_LIST_LEN);
                let labels = self.attachments.iter().map(|dir| dir.label.as_bytes());
                labels
                    .flat_map(|label| entry(FileKind::Directory, label))
                    .collect()
            }
        };
        debug_assert!(entries.len() <= len);
        // SAFETY: as in `op_read`. The guest can use this memory at the same time, so
        // no reference to it is made.
        unsafe {
            self.guest_mem_base
                .add(req.guest_dst_gpa as usize)
                .copy_from_nonoverlapping(entries.as_ptr(), entries.len());
        }
        Ok(success(entries.len() as u64))
    }

    fn op_resolve(&self, req: &AttachedDirRequest, call: &mut dyn HostCall) -> OpResult {
        let mut resolved = b"/".to_vec();
        if let Place::Inside { dir, path } = self.place(req)? {
            let file = open_beneath(&dir.dirfd, &path, libc::O_PATH, call).map_err(map_io_error)?;
            let inside = path_beneath(&dir.dirfd, &file, call)?;
            resolved.extend(dir.label.as_bytes());
            if !inside.as_os_str().is_empty() {
                resolved.push(b'/');
                resolved.extend(inside.as_os_str().as_bytes());
            }
        }
        let mut response = success(0);
        response.set_path(&resolved)?;
        Ok(response)
    }

    // ── What a request refers to ────────────────────────────────────────────

    fn index_of(&self, label: &[u8]) -> Option<usize> {
        self.attachments
            .iter()
            .position(|dir| dir.label.as_bytes() == label)
    }

    fn place(&self, req: &AttachedDirRequest) -> Result<Place<'_>, AttachedDirError> {
        fn inside<'a>(
            dir: &'a AttachmentEntry,
            path: &[u8],
        ) -> Result<Place<'a>, AttachedDirError> {
            let path = match trim_slashes(path) {
                b"" => b".",
                path => path,
            };
            let path = CString::new(path).map_err(|_| AttachedDirError::InvalidPath)?;
            Ok(Place::Inside { dir, path })
        }

        let path = req.path()?;
        if !path.starts_with(b"/") {
            return Err(AttachedDirError::InvalidPath);
        }
        if req.dir_handle != ANY_DIR {
            let dir = self
                .attachments
                .get(req.dir_handle as usize)
                .ok_or(AttachedDirError::InvalidHandle)?;
            return inside(dir, path);
        }

        let mut rest = path;
        loop {
            rest = trim_slashes(rest);
            let end = rest.iter().position(|&b| b == b'/').unwrap_or(rest.len());
            let (name, after) = rest.split_at(end);
            match name {
                b"" => return Ok(Place::Root),
                // As in Unix, the parent of the root is the root.
                b"." | b".." => rest = after,
                label => {
                    let index = self.index_of(label).ok_or(AttachedDirError::NotFound)?;
                    return inside(&self.attachments[index], after);
                }
            }
        }
    }

    fn check_destination(&self, req: &AttachedDirRequest) -> Result<(), AttachedDirError> {
        if req.len > MAX_CHUNK_SIZE as u64 {
            return Err(AttachedDirError::InvalidArgument);
        }
        validate_gpa(
            req.guest_dst_gpa,
            req.len,
            self.guest_mem_size,
            self.guest_heap_end,
        )
    }

    // ── Handle-table primitives ─────────────────────────────────────

    fn file_of(&self, req: &AttachedDirRequest) -> Result<Arc<OpenFile>, AttachedDirError> {
        let files = self.file_handles.lock().unwrap();
        let slot = files.get(req.file_handle as usize);
        slot.cloned()
            .flatten()
            .ok_or(AttachedDirError::InvalidHandle)
    }

    fn allocate_handle(&self, file: OpenFile) -> Result<u64, AttachedDirError> {
        let file = Some(Arc::new(file));
        let mut files = self.file_handles.lock().unwrap();
        let index = match files.iter().position(Option::is_none) {
            Some(index) => {
                files[index] = file;
                index
            }
            None if files.len() < MAX_FILE_HANDLES_PER_VM => {
                files.push(file);
                files.len() - 1
            }
            None => return Err(AttachedDirError::HandleTableFull),
        };
        Ok(index as u64)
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

type OpResult = Result<AttachedDirResponse, AttachedDirError>;

fn success(value: u64) -> AttachedDirResponse {
    AttachedDirResponse::new(AttachedDirError::Ok, value)
}

/// Makes a system call that can sleep. Repeats it if a signal interrupted it, or if the
/// kernel asks for that.
fn repeat(
    call: &mut dyn HostCall,
    mut system_call: impl FnMut() -> libc::c_long,
) -> io::Result<usize> {
    const ATTEMPTS: usize = 32;
    let mut attempt = 0;
    loop {
        attempt += 1;
        let result = wait_for(call, || {
            usize::try_from(system_call()).map_err(|_| io::Error::last_os_error())
        });
        let Err(error) = result else {
            return result;
        };
        let again = matches!(error.raw_os_error(), Some(libc::EAGAIN | libc::EINTR));
        if !again || attempt == ATTEMPTS {
            return Err(error);
        }
    }
}

/// Opens `path` in `dir`. Neither the path nor a symlink on it may lead out of
/// `dir`.
fn open_beneath(
    dir: &impl AsRawFd,
    path: &CStr,
    flags: libc::c_int,
    call: &mut dyn HostCall,
) -> io::Result<OwnedFd> {
    // SAFETY: zero is valid for every field.
    let mut how: libc::open_how = unsafe { core::mem::zeroed() };
    how.flags = (flags | libc::O_CLOEXEC) as u64;
    how.resolve = libc::RESOLVE_BENEATH | libc::RESOLVE_NO_MAGICLINKS;

    // The kernel gives up with EAGAIN when it follows `..` while something in the
    // same filesystem is renamed.
    // SAFETY: `path` and `how` are valid for the call.
    let fd = repeat(call, || unsafe {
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
        repeat(call, || {
            libc::fstatfs(file.as_raw_fd(), &raw mut filesystem).into()
        })?;
        filesystem
    };
    if filesystem.f_type == libc::PROC_SUPER_MAGIC {
        return Err(io::Error::from_raw_os_error(libc::EACCES));
    }
    Ok(file)
}

/// Opens the file `path` in `dir` for reading.
fn open_file_beneath(
    dir: &OwnedFd,
    path: &CStr,
    call: &mut dyn HostCall,
) -> Result<(File, Metadata), AttachedDirError> {
    // Opening a named pipe or a device already affects other programs or the hardware.
    // With O_PATH, the kernel only looks the path up.
    let found = File::from(open_beneath(dir, path, libc::O_PATH, call).map_err(map_io_error)?);
    let metadata = metadata_of(&found, call).map_err(map_io_error)?;
    if metadata.is_dir() {
        return Err(AttachedDirError::IsDirectory);
    }
    if !metadata.is_file() {
        return Err(AttachedDirError::PermissionDenied);
    }
    // This is the same file, whatever is at `path` by now. O_NONBLOCK is for files that
    // another program has a lease on.
    let same_file = format!("/proc/self/fd/{}", found.as_raw_fd());
    let mut options = File::options();
    options.read(true).custom_flags(libc::O_NONBLOCK);
    let file = wait_for(call, || options.open(&same_file)).map_err(map_io_error)?;
    Ok((file, metadata))
}

fn metadata_of(file: &File, call: &mut dyn HostCall) -> io::Result<Metadata> {
    wait_for(call, || file.metadata())
}

/// Data of a file that is in the memory of the host, on its way to a guest.
///
/// `splice` waits until the data is there and puts references to its pages into a pipe. So
/// the wait includes no copy, and the kernel reads ahead in the file as in a normal read.
struct LoadedData {
    output: io::PipeReader,
    input: io::PipeWriter,
}

impl LoadedData {
    fn new() -> io::Result<Self> {
        let (output, input) = io::pipe()?;
        // This can fail if the user has many pipes. Then a read takes more steps.
        // SAFETY: the call uses no memory.
        unsafe { libc::fcntl(input.as_raw_fd(), libc::F_SETPIPE_SZ, READ_STEP) };
        Ok(Self { output, input })
    }
}

fn kind_of(metadata: &Metadata) -> FileKind {
    let file_type = metadata.file_type();
    if file_type.is_file() {
        FileKind::File
    } else if file_type.is_dir() {
        FileKind::Directory
    } else if file_type.is_symlink() {
        FileKind::Symlink
    } else {
        FileKind::Other
    }
}

fn describe(metadata: &Metadata) -> AttachedDirResponse {
    let modified_ns =
        i128::from(metadata.mtime()) * 1_000_000_000 + i128::from(metadata.mtime_nsec());

    let mut response = success(0);
    response.kind = kind_of(metadata) as u8;
    if metadata.is_file() {
        response.file_size = metadata.len();
    }
    response.modified_ns = u64::try_from(modified_ns).unwrap_or(0);
    response
}

fn describe_root() -> AttachedDirResponse {
    let mut response = success(0);
    response.kind = FileKind::Directory as u8;
    response
}

/// An entry in the format of `OP_LIST`. No filesystem has names of 64 KB.
fn entry(kind: FileKind, name: &[u8]) -> Vec<u8> {
    let mut entry = vec![kind as u8];
    entry.extend((name.len() as u16).to_le_bytes());
    entry.extend(name);
    entry
}

/// Reads the next entries of `directory`, at most `capacity` bytes of them.
fn read_entries(directory: &File, capacity: usize, call: &mut dyn HostCall) -> io::Result<Vec<u8>> {
    // Offsets in `struct linux_dirent64`.
    const RECORD_LEN: usize = 16;
    const TYPE: usize = 18;
    const NAME: usize = 19;

    // Our format needs fewer bytes for an entry than the kernel's. So everything that
    // the kernel returns for a buffer of this size fits.
    let mut records = vec![0u8; capacity.min(32 * 1024)];
    let mut entries = Vec::new();
    // The kernel can return only `.` and `..`, which is not the end.
    while entries.is_empty() {
        // SAFETY: the kernel writes at most `records.len()` bytes.
        let len = repeat(call, || unsafe {
            libc::syscall(
                libc::SYS_getdents64,
                directory.as_raw_fd(),
                records.as_mut_ptr(),
                records.len(),
            )
        })?;
        if len == 0 {
            break;
        }
        let mut rest = &records[..len];
        while !rest.is_empty() {
            let record_len = u16::from_ne_bytes([rest[RECORD_LEN], rest[RECORD_LEN + 1]]);
            let (record, after) = rest.split_at(record_len as usize);
            rest = after;
            let name = CStr::from_bytes_until_nul(&record[NAME..]).map_err(io::Error::other)?;
            if name == c"." || name == c".." {
                continue;
            }
            let kind = match record[TYPE] {
                libc::DT_REG => FileKind::File,
                libc::DT_DIR => FileKind::Directory,
                libc::DT_LNK => FileKind::Symlink,
                // Some filesystems leave it to the caller to find out.
                libc::DT_UNKNOWN => {
                    let flags = libc::O_PATH | libc::O_NOFOLLOW;
                    let file = open_beneath(directory, name, flags, call);
                    match file.and_then(|file| metadata_of(&File::from(file), call)) {
                        Ok(metadata) => kind_of(&metadata),
                        // It was deleted in the meantime.
                        Err(error) if error.kind() == io::ErrorKind::NotFound => continue,
                        // The guest cannot open it either.
                        Err(_) => FileKind::Other,
                    }
                }
                _ => FileKind::Other,
            };
            entries.extend(entry(kind, name.to_bytes()));
        }
    }
    Ok(entries)
}

/// Where `file` is in `dir`, without symlinks.
fn path_beneath(
    dir: &OwnedFd,
    file: &OwnedFd,
    call: &mut dyn HostCall,
) -> Result<PathBuf, AttachedDirError> {
    let dir_path = path_of(dir).map_err(map_io_error)?;
    let file_path = path_of(file).map_err(map_io_error)?;
    // Not the case if someone deleted or moved the directory.
    let inside = file_path
        .strip_prefix(&dir_path)
        .map_err(|_| AttachedDirError::NotFound)?;
    // The kernel adds this if someone has just deleted the file. Else it is part of the
    // name, and the path leads to the file.
    let inside_bytes = inside.as_os_str().as_bytes();
    if inside_bytes.ends_with(b" (deleted)") {
        let path = CString::new(inside_bytes).expect("a path from the kernel");
        open_beneath(dir, &path, libc::O_PATH, call).map_err(map_io_error)?;
    }
    Ok(inside.to_owned())
}

/// The absolute path of an open file on the host.
fn path_of(file: &impl AsRawFd) -> io::Result<PathBuf> {
    std::fs::read_link(format!("/proc/self/fd/{}", file.as_raw_fd()))
}

/// Removes the slashes at the start of a path.
fn trim_slashes(path: &[u8]) -> &[u8] {
    let slashes = path.iter().take_while(|&&b| b == b'/').count();
    &path[slashes..]
}

/// GPA bounds check for OP_READ and OP_LIST. Guest destination must lie entirely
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

/// `EMFILE` and `ENFILE` both map to `HostOutOfFds`, which covers the
/// per-process and the system-wide limit.
fn map_io_error(err: io::Error) -> AttachedDirError {
    match err.raw_os_error() {
        Some(libc::ENOENT) => AttachedDirError::NotFound,
        Some(libc::EACCES | libc::EPERM) => AttachedDirError::PermissionDenied,
        Some(libc::ENOTDIR) => AttachedDirError::NotDirectory,
        Some(libc::EISDIR) => AttachedDirError::IsDirectory,
        Some(libc::ELOOP) => AttachedDirError::SymlinkRejected,
        Some(libc::EXDEV) => AttachedDirError::OutsideDirectory,
        Some(libc::ENAMETOOLONG) => AttachedDirError::PathTooLong,
        Some(libc::EMFILE | libc::ENFILE) => AttachedDirError::HostOutOfFds,
        Some(libc::EINVAL) => AttachedDirError::InvalidArgument,
        _ => AttachedDirError::HostIoError,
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
        for (errno, error) in [
            (libc::ENOENT, AttachedDirError::NotFound),
            (libc::EACCES, AttachedDirError::PermissionDenied),
            (libc::EPERM, AttachedDirError::PermissionDenied),
            (libc::ENOTDIR, AttachedDirError::NotDirectory),
            (libc::EISDIR, AttachedDirError::IsDirectory),
            (libc::ELOOP, AttachedDirError::SymlinkRejected),
            (libc::EXDEV, AttachedDirError::OutsideDirectory),
            (libc::ENAMETOOLONG, AttachedDirError::PathTooLong),
            (libc::EMFILE, AttachedDirError::HostOutOfFds),
            (libc::ENFILE, AttachedDirError::HostOutOfFds),
            (libc::EINVAL, AttachedDirError::InvalidArgument),
            (libc::EIO, AttachedDirError::HostIoError),
        ] {
            assert_eq!(map_io_error(io::Error::from_raw_os_error(errno)), error);
        }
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
