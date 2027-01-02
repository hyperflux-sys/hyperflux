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
//! ## No vCPU thread waits
//!
//! The doorbell handler runs in the vCPU thread that took the exit, so it may not sleep. It
//! makes system calls only in a form that fails instead of waiting ([`Wait::Never`]). If one
//! fails for that reason, the call becomes a job for [`file_io`], which goes on where the vCPU
//! thread stopped. The guest gets [`CallState::Pending`] meanwhile.
//!
//! At the end, the job writes the response to the guest's memory and raises [`FILES_EVENT`].
//! It wakes no vCPU: who gets a core is for the scheduler to decide.
//!
//! A guest that knows that a call has to wait can leave it to the driver from the start: see
//! [`NewCalls`].
//!
//! ## Concurrency invariants
//!
//! - `attachments` is immutable after `AttachedDirState::new` returns; shared
//!   via `Arc` across threads without a lock.
//! - The `open_files` mutex is held **only** to change or look up a slot, never during a
//!   system call. It is per VM.
//!   A read holds a reference to the file, so a close at the same time cannot give the file
//!   descriptor to another file before the read ends.
//! - A call that waits can outlive the VM, and keeps the memory of the guest alive. That
//!   memory may not be used for another VM before; [`AttachedDirState::close`] tells.

use std::ffi::{CStr, CString};
use std::fs::{File, Metadata};
use std::io;
use std::mem::ManuallyDrop;
use std::ops::ControlFlow;
use std::os::unix::ffi::OsStrExt;
use std::os::unix::fs::{MetadataExt, OpenOptionsExt};
use std::os::unix::io::{AsRawFd, FromRawFd, OwnedFd, RawFd};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU32, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, OnceLock, Weak};

use hyperflux_common::attached_dir::{
    ANY_DIR, ATTACHED_DIR_ABI_VERSION, ATTACHED_DIR_OLD_ERROR_OFFSET, ATTACHED_DIR_V1_CALL_ADDR,
    AttachedDirCall, AttachedDirError, AttachedDirRequest, AttachedDirResponse, CallList,
    CallState, FILES_EVENT, FINISHED_CALLS_ADDR, FileKind, MAX_ATTACHED_DIRS, MAX_CHUNK_SIZE,
    MAX_FILE_HANDLES_PER_VM, MAX_LABEL_LEN, MAX_PATH_LEN, MAX_PENDING_CALLS, MIN_LIST_LEN,
    NEW_CALLS_ADDR, NEW_CALLS_PORT, NO_HANDLE, OP_CLOSE, OP_FSTAT, OP_LIST, OP_LSTAT, OP_OPEN,
    OP_OPEN_DIR, OP_OPEN_LIST, OP_READ, OP_RESOLVE, OP_STAT,
};
use hyperflux_common::host_events::{HOST_EVENTS_BASE, HostEvents};
use hyperflux_common::layout::{net_region_base, stack_pd_boundary};

use io_uring::types::OpenHow;
use kvm_ioctls::{IoEventAddress, NoDatamatch, VmFd};
use slab::Slab;
use vmm_sys_util::eventfd::EventFd;

use crate::file_io::{self, Job, JobSource, NextJob, Read, Work};
use crate::host_call::{HostCall, OnFixedCore};
use crate::host_tsc::host_tsc_now;
use crate::memory::GuestMemory;
use crate::waiting_threads;

/// How much a read copies before something else gets its turn: on the core of a vCPU another
/// vCPU, and elsewhere the next call.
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
    /// See [`is_local`].
    local: bool,
}

/// What a file handle of the guest stands for.
enum OpenFile {
    File(FoundFile),
    /// The kernel keeps track of the entries that the guest has not got yet.
    Directory(FoundFile),
}

struct FoundFile {
    file: File,
    /// See [`is_local`].
    local: bool,
}

/// Whether the current thread may sleep.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Wait {
    Never,
    Allowed,
}

/// Why there is no response.
enum Failure {
    /// The thread would have to sleep for it and may not.
    WouldWait,
    Error(AttachedDirError),
}

impl From<AttachedDirError> for Failure {
    fn from(error: AttachedDirError) -> Self {
        Self::Error(error)
    }
}

impl From<io::Error> for Failure {
    fn from(error: io::Error) -> Self {
        Self::Error(map_io_error(error))
    }
}

/// An operation that the guest asks for, as far as it is not done yet.
struct Operation {
    op_kind: u8,
    /// For the data that the guest gets.
    buffer: Buffer,
    /// What the steps before have found out.
    response: AttachedDirResponse,
    next: Step,
}

/// Each step can wait, and comes after all that have been done. So another thread can go on
/// where one may not.
enum Step {
    /// Finds `path` in the attached directory with the index `dir`. The rest depends on the
    /// operation, and waits only if that filesystem is not local.
    LookUp {
        dir: usize,
        path: CString,
        flags: libc::c_int,
    },
    Describe(Arc<OpenFile>),
    /// The file is not a directory.
    Read {
        file: Arc<OpenFile>,
        /// Where in the file the buffer starts.
        offset: u64,
        /// This many bytes are in the buffer.
        done: usize,
    },
    List {
        directory: Arc<OpenFile>,
        /// `NO_HANDLE` if the guest does not know the directory yet.
        handle: u32,
    },
}

/// A part of the guest's heap.
#[derive(Clone, Copy)]
struct Buffer {
    address: u64,
    len: usize,
}

/// A call that the host finishes after the vCPU has gone on.
struct PendingCall {
    operation: Operation,
    answer: Answer,
}

/// The answer to a call for which the guest waits. Until then this keeps the memory of the
/// guest.
///
/// The guest gets an answer in any case, also if nobody does the rest of the work.
struct Answer {
    /// `drop` takes it.
    state: ManuallyDrop<Arc<AttachedDirState>>,
    address: u64,
    response: AttachedDirResponse,
}

/// The calls that the guest leaves to the driver, see [`NEW_CALLS_ADDR`].
///
/// When the guest writes to [`NEW_CALLS_PORT`], the kernel writes to an eventfd and lets the
/// vCPU go on at once. So its thread does not run for a call that it could not answer.
struct NewCalls {
    state: Weak<AttachedDirState>,
    /// The next one of those that the driver has taken off the list, or 0.
    next: u64,
    /// How many can follow at most, if no call is there twice.
    left: u64,
}

/// The eventfd to which the kernel writes when the guest writes to [`NEW_CALLS_PORT`].
struct Doorbell {
    vm: Weak<VmFd>,
    eventfd: EventFd,
}

const NEW_CALLS: IoEventAddress = IoEventAddress::Pio(NEW_CALLS_PORT as u64);

/// After this many answers for which the guest had to wait, it gets a [`Doorbell`]. Most VMs
/// never need one, and it takes longer to make than all of these calls.
const WAITS_BEFORE_DOORBELL: u32 = 16;

/// Where a path of the guest starts.
enum Place {
    /// The directory that holds the attached directories.
    Root,
    /// `path` is relative and not empty. It can still lead out of the attached directory with
    /// the index `dir`.
    Inside { dir: usize, path: CString },
}

/// Per-VM runtime state for the `attached_dir` subsystem.
///
/// Held inside `Vm` as an `Arc` so the IoOut dispatch arm can service
/// hypercalls without borrowing `&mut self` on the VM.
pub struct AttachedDirState {
    attachments: Vec<AttachmentEntry>,
    /// The files and directories that the guest has open, by their handles.
    open_files: Mutex<Slab<Arc<OpenFile>>>,
    /// How often a vCPU has left the guest for a call.
    calls: AtomicU64,
    /// How many calls the guest has left to the driver.
    new_calls: AtomicU64,
    /// The number of [`Answer`]s that the guest waits for, and [`CLOSED`].
    pending: AtomicUsize,
    /// How many answers the guest has waited for.
    waits: AtomicU32,
    doorbell: OnceLock<Doorbell>,
    vm: Weak<VmFd>,
    memory: Arc<GuestMemory>,
    guest_mem_size: u64,
    guest_heap_end: u64,
}

/// Set in `AttachedDirState::pending` if there may be no more of them.
const CLOSED: usize = 1 << (usize::BITS - 1);

impl AttachedDirState {
    /// Open a dirfd for each spec and install the immutable attachment table.
    ///
    /// Callers must ensure `specs` has already passed `validate_attached_dirs`;
    /// this constructor performs only the I/O (dirfd open) step.
    pub fn new(
        specs: &[AttachedDirSpec],
        memory: Arc<GuestMemory>,
        guest_mem_size: u64,
    ) -> io::Result<Arc<Self>> {
        let heap_end = net_region_base(guest_mem_size);
        Self::for_vm(Weak::new(), specs, memory, guest_mem_size, heap_end)
    }

    pub(crate) fn for_vm(
        vm: Weak<VmFd>,
        specs: &[AttachedDirSpec],
        memory: Arc<GuestMemory>,
        guest_mem_size: u64,
        guest_heap_end: u64,
    ) -> io::Result<Arc<Self>> {
        if guest_mem_size > memory.size() || guest_heap_end > guest_mem_size {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "attached_dir heap end exceeds guest memory size",
            ));
        }
        let mut attachments = Vec::with_capacity(specs.len());
        for spec in specs {
            let dirfd = open_dirfd(&spec.host_path)?;
            let local = is_local(&filesystem_of(&dirfd)?);
            attachments.push(AttachmentEntry {
                label: spec.label.clone(),
                dirfd,
                local,
            });
        }
        Ok(Arc::new(Self {
            attachments,
            open_files: Mutex::new(Slab::new()),
            calls: AtomicU64::new(0),
            new_calls: AtomicU64::new(0),
            pending: AtomicUsize::new(0),
            waits: AtomicU32::new(0),
            doorbell: OnceLock::new(),
            vm,
            memory,
            guest_mem_size,
            guest_heap_end,
        }))
    }

    /// For the end of the VM, when no vCPU runs any more. Tells whether the memory of the guest
    /// can be used for another VM: not if a call still waits, for example for a disk, because
    /// the host will write its data and the response there.
    #[must_use]
    pub fn close(&self) -> bool {
        self.pending.fetch_or(CLOSED, Ordering::AcqRel) & !CLOSED == 0
    }

    fn end_pending(&self) {
        self.pending.fetch_sub(1, Ordering::AcqRel);
    }

    pub(crate) fn is_closed(&self) -> bool {
        self.pending.load(Ordering::Relaxed) & CLOSED != 0
    }

    /// Service one doorbell VMEXIT: read the request that the doorbell points to,
    /// carry it out as far as that is possible without waiting, write the response.
    ///
    /// This is the single entry point invoked from the IoOut dispatch arms. A guest
    /// that rings with the address of something that cannot be a call gets no response.
    pub fn handle_doorbell(self: &Arc<Self>, doorbell: &[u8], host_call: &mut dyn HostCall) {
        self.calls.fetch_add(1, Ordering::Relaxed);
        let address = match <[u8; 4]>::try_from(doorbell) {
            Ok(address) => u64::from(u32::from_le_bytes(address)),
            Err(_) => ATTACHED_DIR_V1_CALL_ADDR,
        };
        let Some(call) = self.guest_bytes(address, size_of::<AttachedDirCall>()) else {
            return;
        };
        // SAFETY: the guest can change the request at any time, so it is copied once and only
        // the copy is used.
        let request = unsafe { call.cast::<AttachedDirRequest>().read_unaligned() };
        if (1..=3).contains(&request.abi_version) {
            // Without an error, it would take what is there for success.
            if let Some(error) = self.guest_bytes(address + ATTACHED_DIR_OLD_ERROR_OFFSET, 4) {
                let invalid = AttachedDirError::InvalidArgument as u32;
                // SAFETY: these 4 bytes are the guest's.
                unsafe { error.cast::<u32>().write_unaligned(invalid) };
            }
            return;
        }
        if !address.is_multiple_of(align_of::<AttachedDirCall>() as u64) {
            return;
        }

        let mut operation = match self.start(&request) {
            Ok(ControlFlow::Continue(operation)) => operation,
            Ok(ControlFlow::Break(response)) => return self.answer(address, response),
            Err(error) => return self.answer(address, failed(error)),
        };
        match self.go_on(&mut operation, Wait::Never, host_call) {
            Ok(response) => self.answer(address, response),
            Err(Failure::Error(error)) => self.answer(address, failed(error)),
            Err(Failure::WouldWait) => self.wait_elsewhere(address, operation),
        }
    }

    /// Does what every call wants. Returns the response if nothing is left to do.
    fn start(
        &self,
        request: &AttachedDirRequest,
    ) -> Result<ControlFlow<AttachedDirResponse, Operation>, AttachedDirError> {
        if request.abi_version != ATTACHED_DIR_ABI_VERSION {
            return Err(AttachedDirError::InvalidArgument);
        }
        self.close_files(request);
        self.operation(request)
    }

    /// Writes the response to the call at `address`, which has been checked.
    fn answer(&self, address: u64, response: AttachedDirResponse) {
        let call = self.memory.at(address).cast::<AttachedDirCall>();
        // SAFETY: the call is inside the memory, and the guest leaves it alone until the host
        // has answered. Otherwise it only harms itself.
        unsafe { (&raw mut (*call).response).write(response) };
    }

    /// Has other threads finish the call at `address`.
    fn wait_elsewhere(self: &Arc<Self>, address: u64, operation: Operation) {
        // Here and in `close`, each side changes the same value, so one of them sees the other.
        if self.pending.fetch_add(1, Ordering::AcqRel) >= MAX_PENDING_CALLS {
            self.pending.fetch_sub(1, Ordering::AcqRel);
            let response = match operation.op_kind {
                // The file is open already. The guest can read it later.
                OP_OPEN if operation.response.handle != NO_HANDLE => operation.response,
                _ => in_state(CallState::Busy),
            };
            return self.answer(address, response);
        }
        // From here on, the call belongs to whoever has this.
        self.answer(address, in_state(CallState::Pending));
        file_io::run(Box::new(PendingCall {
            operation,
            answer: Answer::new(self.clone(), address),
        }));
    }

    /// Lets the guest leave calls to the driver. The kernel waits for all vCPUs to do that.
    fn make_doorbell(self: &Arc<Self>) -> io::Result<()> {
        let Some(vm) = self.vm.upgrade().filter(|_| !self.is_closed()) else {
            return Ok(());
        };
        let eventfd = EventFd::new(libc::EFD_CLOEXEC)?;
        let for_driver = eventfd.try_clone()?;
        vm.register_ioevent(&eventfd, &NEW_CALLS, NoDatamatch)?;
        let vm = self.vm.clone();
        let doorbell = Doorbell { vm, eventfd };
        file_io::watch(Box::new(NewCalls::of(self)), for_driver)?;
        // From here on, the guest hears of it.
        let _ = self.doorbell.set(doorbell);
        Ok(())
    }

    // ── What the guest asks for ─────────────────────────────────────────────

    /// Checks a request and finds out how to carry it out. What needs neither the disk nor
    /// time is done here.
    fn operation(
        &self,
        req: &AttachedDirRequest,
    ) -> Result<ControlFlow<AttachedDirResponse, Operation>, AttachedDirError> {
        let buffer = match req.op_kind {
            OP_READ | OP_LIST | OP_OPEN_LIST | OP_RESOLVE => self.buffer(req)?,
            OP_OPEN if req.len > 0 => self.buffer(req)?,
            _ => Buffer { address: 0, len: 0 },
        };
        if matches!(req.op_kind, OP_LIST | OP_OPEN_LIST) && buffer.len < MIN_LIST_LEN {
            return Err(AttachedDirError::BufferTooSmall);
        }
        let next = match req.op_kind {
            OP_OPEN_DIR => return self.find_label(req).map(ControlFlow::Break),
            OP_CLOSE => return Ok(ControlFlow::Break(success())),
            OP_OPEN | OP_STAT | OP_LSTAT | OP_OPEN_LIST | OP_RESOLVE => {
                let path = self.path(req)?;
                match self.place(req, &path)? {
                    Place::Root => {
                        return self.at_root(req.op_kind, buffer).map(ControlFlow::Break);
                    }
                    Place::Inside { dir, path } => {
                        let flags = match req.op_kind {
                            OP_LSTAT => libc::O_PATH | libc::O_NOFOLLOW,
                            OP_OPEN_LIST => libc::O_RDONLY | libc::O_DIRECTORY,
                            // Opening a named pipe or a device already affects other programs or
                            // the hardware. With O_PATH, the kernel only looks the path up.
                            _ => libc::O_PATH,
                        };
                        Step::LookUp { dir, path, flags }
                    }
                }
            }
            OP_FSTAT => Step::Describe(self.file_of(req)?),
            OP_READ => {
                let file = self.file_of(req)?;
                if let OpenFile::Directory(_) = &*file {
                    return Err(AttachedDirError::IsDirectory);
                }
                // The kernel takes signed offsets, and no file is that large.
                let after_every_file = req.offset > i64::MAX as u64 - MAX_CHUNK_SIZE as u64;
                if after_every_file || buffer.len == 0 {
                    let mut response = success();
                    response.at_end = after_every_file.into();
                    return Ok(ControlFlow::Break(response));
                }
                Step::Read {
                    file,
                    offset: req.offset,
                    done: 0,
                }
            }
            OP_LIST => Step::List {
                directory: self.file_of(req)?,
                handle: req.file_handle,
            },
            _ => return Err(AttachedDirError::InvalidOpKind),
        };
        Ok(ControlFlow::Continue(Operation {
            op_kind: req.op_kind,
            buffer,
            response: success(),
            next,
        }))
    }

    /// Does what is left of `operation`. If it fails with [`Failure::WouldWait`], another
    /// thread can go on with it.
    fn go_on(
        &self,
        operation: &mut Operation,
        wait: Wait,
        host_call: &mut dyn HostCall,
    ) -> OpResult {
        if wait == Wait::Never && waiting_threads::test_disk_is_slow() {
            return Err(Failure::WouldWait);
        }
        if let Step::LookUp { dir, path, flags } = &operation.next {
            let dir = &self.attachments[*dir];
            let found = open_beneath(dir, path, *flags, wait)?;
            if let ControlFlow::Break(response) = self.found(operation, dir, found, wait)? {
                return Ok(response);
            }
        }
        match &operation.next {
            Step::LookUp { .. } => unreachable!("the path has been looked up"),
            Step::Describe(file) => file.describe(wait),
            Step::List { directory, handle } => {
                self.list(directory, *handle, operation.buffer, wait)
            }
            Step::Read { .. } => loop {
                let part = operation.next_read(&self.memory);
                // SAFETY: the part is in the memory of the guest.
                let read = unsafe { read_at(part.expect("it reads"), wait) };
                if wait == Wait::Never && read.is_err() {
                    // The data is not in memory. On some filesystems, this always fails.
                    return Err(Failure::WouldWait);
                }
                if let Some(result) = operation.has_read(read) {
                    return result;
                }
                host_call.step()?;
            },
        }
    }

    /// Goes on with an operation with a path, when the path has led to `found`: returns the
    /// response, or sets the next step.
    fn found(
        &self,
        operation: &mut Operation,
        dir: &AttachmentEntry,
        found: FoundFile,
        wait: Wait,
    ) -> Result<ControlFlow<AttachedDirResponse>, Failure> {
        match operation.op_kind {
            OP_OPEN => {
                let (file, metadata) = open_regular(&found)?;
                let local = found.local;
                let file = Arc::new(OpenFile::File(FoundFile { file, local }));
                let mut response = describe(&metadata);
                response.handle = self.add_file(file.clone())?;
                let capacity = operation.buffer.len;
                if capacity == 0 || metadata.len() > capacity as u64 {
                    return Ok(ControlFlow::Break(response));
                }
                operation.response = response;
                operation.next = Step::Read {
                    file,
                    offset: 0,
                    done: 0,
                };
            }
            OP_OPEN_LIST => {
                operation.next = Step::List {
                    directory: Arc::new(OpenFile::Directory(found)),
                    handle: NO_HANDLE,
                };
            }
            OP_RESOLVE => {
                let inside = path_beneath(dir, &found.file, wait)?;
                let mut resolved = [b"/", dir.label.as_bytes()].concat();
                if !inside.as_os_str().is_empty() {
                    resolved.push(b'/');
                    resolved.extend(inside.as_os_str().as_bytes());
                }
                let response = self.copy_to_guest(operation.buffer, &resolved)?;
                return Ok(ControlFlow::Break(response));
            }
            _ => return Ok(ControlFlow::Break(describe(&found.file.metadata()?))),
        }
        Ok(ControlFlow::Continue(()))
    }

    /// Carries out an operation whose path leads to the directory of all attached ones.
    fn at_root(
        &self,
        op_kind: u8,
        buffer: Buffer,
    ) -> Result<AttachedDirResponse, AttachedDirError> {
        match op_kind {
            OP_OPEN => Err(AttachedDirError::IsDirectory),
            OP_OPEN_LIST => {
                // Even the smallest buffer has room for all of them.
                const _: () = assert!(MAX_ATTACHED_DIRS * (3 + MAX_LABEL_LEN) <= MIN_LIST_LEN);
                let labels = self.attachments.iter().map(|dir| dir.label.as_bytes());
                let entries: Vec<u8> = labels
                    .flat_map(|label| entry(FileKind::Directory, label))
                    .collect();
                let mut response = self.copy_to_guest(buffer, &entries)?;
                response.at_end = 1;
                Ok(response)
            }
            OP_RESOLVE => self.copy_to_guest(buffer, b"/"),
            _ => Ok(describe_root()),
        }
    }

    /// Writes the next entries of the directory to the buffer. Only at the end of them, the
    /// guest has no handle afterwards.
    fn list(&self, open_file: &Arc<OpenFile>, handle: u32, buffer: Buffer, wait: Wait) -> OpResult {
        let OpenFile::Directory(found) = &**open_file else {
            return Err(AttachedDirError::NotDirectory.into());
        };
        // No system call reads a directory only if that needs no wait.
        if wait == Wait::Never {
            return Err(Failure::WouldWait);
        }
        let (entries, at_end) = read_entries(&found.file, buffer.len.min(MAX_LIST_LEN))?;
        let mut response = self.copy_to_guest(buffer, &entries)?;
        response.at_end = at_end.into();
        match handle {
            _ if at_end => self.close_file(handle),
            NO_HANDLE => response.handle = self.add_file(open_file.clone())?,
            _ => response.handle = handle,
        }
        Ok(response)
    }

    fn find_label(
        &self,
        req: &AttachedDirRequest,
    ) -> Result<AttachedDirResponse, AttachedDirError> {
        if self.attachments.is_empty() {
            return Err(AttachedDirError::NotConfigured);
        }
        let label = self.path(req)?;
        if !is_valid_label(&label) {
            return Err(AttachedDirError::InvalidLabel);
        }
        let index = self.index_of(&label);
        let mut response = success();
        response.handle = index.ok_or(AttachedDirError::LabelNotFound)? as u32;
        Ok(response)
    }

    /// Closes a file or a directory of the guest, if it has one with this handle.
    /// Closes those that the guest has sent along.
    fn close_files(&self, request: &AttachedDirRequest) {
        for handle in request.close {
            self.close_file(handle);
        }
    }

    fn close_file(&self, handle: u32) {
        if handle == NO_HANDLE {
            return;
        }
        let file = self.open_files.lock().unwrap().try_remove(handle as usize);
        // `close(2)` runs when the last reference to the file goes. The guest need not wait for
        // that.
        if let Some(file) = file
            && file.is_slow_to_close()
        {
            let _ = waiting_threads::run(move || drop(file));
        }
    }

    fn add_file(&self, file: Arc<OpenFile>) -> Result<u32, AttachedDirError> {
        let mut files = self.open_files.lock().unwrap();
        if files.len() == MAX_FILE_HANDLES_PER_VM {
            return Err(AttachedDirError::HandleTableFull);
        }
        Ok(files.insert(file) as u32)
    }

    fn file_of(&self, req: &AttachedDirRequest) -> Result<Arc<OpenFile>, AttachedDirError> {
        let files = self.open_files.lock().unwrap();
        let file = files.get(req.file_handle as usize).cloned();
        file.ok_or(AttachedDirError::InvalidHandle)
    }

    // ── What a request refers to ────────────────────────────────────────────

    fn index_of(&self, label: &[u8]) -> Option<usize> {
        self.attachments
            .iter()
            .position(|dir| dir.label.as_bytes() == label)
    }

    fn place(&self, req: &AttachedDirRequest, path: &[u8]) -> Result<Place, AttachedDirError> {
        fn inside(dir: usize, path: &[u8]) -> Result<Place, AttachedDirError> {
            let path = match trim_slashes(path) {
                b"" => b".",
                path => path,
            };
            let path = CString::new(path).map_err(|_| AttachedDirError::InvalidPath)?;
            Ok(Place::Inside { dir, path })
        }

        if req.dir_handle != ANY_DIR {
            if !path.starts_with(b"/") {
                return Err(AttachedDirError::InvalidPath);
            }
            let dir = req.dir_handle as usize;
            if dir >= self.attachments.len() {
                return Err(AttachedDirError::InvalidHandle);
            }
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
                    let dir = self.index_of(label).ok_or(AttachedDirError::NotFound)?;
                    return inside(dir, after);
                }
            }
        }
    }

    /// Where `len` bytes of the guest's memory are on the host, if the guest has them.
    fn guest_bytes(&self, address: u64, len: usize) -> Option<*mut u8> {
        let end = address.checked_add(len as u64)?;
        (end <= self.guest_mem_size).then(|| self.memory.at(address))
    }

    /// The path of a request. The guest can change it at any time, so this copies it.
    fn path(&self, req: &AttachedDirRequest) -> Result<Vec<u8>, AttachedDirError> {
        let len = req.path_len as usize;
        if len == 0 {
            return Err(AttachedDirError::InvalidPath);
        }
        if len > MAX_PATH_LEN {
            return Err(AttachedDirError::PathTooLong);
        }
        let source = self
            .guest_bytes(req.path, len)
            .ok_or(AttachedDirError::InvalidGpa)?;
        let mut path = Vec::with_capacity(len);
        // SAFETY: both have `len` bytes, and no reference to the memory of the guest is made.
        unsafe {
            source.copy_to_nonoverlapping(path.as_mut_ptr(), len);
            path.set_len(len);
        }
        Ok(path)
    }

    /// Where the data of a call goes. Fails if that is not in the guest's heap.
    fn buffer(&self, req: &AttachedDirRequest) -> Result<Buffer, AttachedDirError> {
        if req.len as usize > MAX_CHUNK_SIZE {
            return Err(AttachedDirError::InvalidArgument);
        }
        validate_gpa(
            req.buffer,
            req.len.into(),
            self.guest_mem_size,
            self.guest_heap_end,
        )?;
        Ok(Buffer {
            address: req.buffer,
            len: req.len as usize,
        })
    }

    fn copy_to_guest(
        &self,
        buffer: Buffer,
        bytes: &[u8],
    ) -> Result<AttachedDirResponse, AttachedDirError> {
        if bytes.len() > buffer.len {
            return Err(AttachedDirError::BufferTooSmall);
        }
        let destination = self.memory.at(buffer.address);
        // SAFETY: the buffer is in the memory of the guest. The guest can use it at the same
        // time, so no reference to it is made.
        unsafe { destination.copy_from_nonoverlapping(bytes.as_ptr(), bytes.len()) };
        let mut response = success();
        response.len = bytes.len() as u32;
        Ok(response)
    }

    // ── Inspection helpers (for tests / debug) ─────────────────────────────

    /// Number of attached directories. Used by smoke tests.
    pub fn attachment_count(&self) -> usize {
        self.attachments.len()
    }

    /// How many calls the guest has made.
    pub fn calls(&self) -> u64 {
        self.calls.load(Ordering::Relaxed)
    }

    /// How many calls the guest has left to the driver, for which no vCPU had to wait.
    pub fn new_calls(&self) -> u64 {
        self.new_calls.load(Ordering::Relaxed)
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

type OpResult = Result<AttachedDirResponse, Failure>;

fn success() -> AttachedDirResponse {
    failed(AttachedDirError::Ok)
}

fn failed(error: AttachedDirError) -> AttachedDirResponse {
    AttachedDirResponse::new(error)
}

fn in_state(state: CallState) -> AttachedDirResponse {
    let mut response = success();
    response.state = state as u8;
    response
}

/// Makes a system call again until no signal interrupts it. If the thread may wait, it also
/// does so if the kernel asks for that.
fn repeat(wait: Wait, mut system_call: impl FnMut() -> libc::c_long) -> io::Result<usize> {
    const ATTEMPTS: usize = 32;
    let mut attempt = 0;
    loop {
        attempt += 1;
        if let Ok(result) = usize::try_from(system_call()) {
            return Ok(result);
        }
        let error = io::Error::last_os_error();
        let again = match error.raw_os_error() {
            Some(libc::EINTR) => true,
            Some(libc::EAGAIN) => wait == Wait::Allowed,
            _ => false,
        };
        if !again || attempt == ATTEMPTS {
            return Err(error);
        }
    }
}

impl Operation {
    /// The next part of the file to read, if that is what comes next.
    fn next_read(&self, memory: &GuestMemory) -> Option<Read> {
        let Step::Read { file, offset, done } = &self.next else {
            return None;
        };
        let start = memory.at(self.buffer.address + *done as u64);
        let len = (self.buffer.len - done).min(READ_STEP);
        Some(Read {
            file: file.found().file.as_raw_fd(),
            offset: offset + *done as u64,
            buffer: std::ptr::slice_from_raw_parts_mut(start, len),
        })
    }

    /// Takes the result of `next_read`: how many bytes it has read. Returns the response if that
    /// was the last one.
    fn has_read(&mut self, result: io::Result<usize>) -> Option<OpResult> {
        let Step::Read { file, offset, done } = &mut self.next else {
            unreachable!("there was something to read");
        };
        let at_end = match result {
            Ok(0) => true,
            Ok(read) => {
                *done += read;
                let found = file.found();
                // This never waits, and unlike one more read it does not make the kernel fetch
                // what comes next.
                let size = found.local.then(|| found.file.metadata());
                let position = *offset + *done as u64;
                let at_end = matches!(size, Some(Ok(metadata)) if metadata.len() <= position);
                if !at_end && *done < self.buffer.len {
                    return None;
                }
                at_end
            }
            // The guest gets what is there, and the error when it reads on.
            Err(_) if *done > 0 || self.op_kind == OP_OPEN => false,
            Err(error) => return Some(Err(error.into())),
        };
        self.response.len = *done as u32;
        self.response.at_end = at_end.into();
        Some(Ok(self.response.clone()))
    }
}

/// Opens `path` in `dir`. Neither the path nor a symlink on it may lead out of
/// `dir`.
fn open_beneath(
    dir: &AttachmentEntry,
    path: &CStr,
    flags: libc::c_int,
    wait: Wait,
) -> Result<FoundFile, Failure> {
    if wait == Wait::Allowed {
        return Ok(open_beneath_waiting(&dir.dirfd, path, flags)?);
    }
    if !dir.local {
        return Err(Failure::WouldWait);
    }
    let resolve = libc::RESOLVE_CACHED | ON_SAME_MOUNT;
    match openat2(&dir.dirfd, path, flags, resolve, wait) {
        Ok(file) => Ok(FoundFile { file, local: true }),
        Err(error) => match error.raw_os_error() {
            // A name is not in memory, the path goes to another filesystem, or the kernel
            // is older than these flags.
            Some(libc::EAGAIN | libc::EXDEV | libc::EINVAL) => Err(Failure::WouldWait),
            _ => Err(error.into()),
        },
    }
}

/// What is on the same mount as an attached directory that is local needs no check whether it is
/// local too, or even `/proc`.
const ON_SAME_MOUNT: u64 = libc::RESOLVE_NO_XDEV;

fn open_beneath_waiting(
    dir: &impl AsRawFd,
    path: &CStr,
    flags: libc::c_int,
) -> io::Result<FoundFile> {
    let file = openat2(dir, path, flags, 0, Wait::Allowed)?;
    let filesystem = filesystem_of(&file)?;
    // `/proc` can be mounted in `dir`, and `/proc/self/mem` is the memory of this
    // process, with that of all VMs.
    if filesystem.f_type == libc::PROC_SUPER_MAGIC {
        return Err(io::Error::from_raw_os_error(libc::EACCES));
    }
    Ok(FoundFile {
        file,
        local: is_local(&filesystem),
    })
}

fn openat2(
    dir: &impl AsRawFd,
    path: &CStr,
    flags: libc::c_int,
    resolve: u64,
    wait: Wait,
) -> io::Result<File> {
    let how = open_how(flags, resolve);
    // The kernel gives up with EAGAIN when it follows `..` while something in the
    // same filesystem is renamed.
    // SAFETY: `path` and `how` are valid for the call.
    let fd = repeat(wait, || unsafe {
        libc::syscall(
            libc::SYS_openat2,
            dir.as_raw_fd(),
            path.as_ptr(),
            &raw const how,
            size_of_val(&how),
        )
    })?;
    // SAFETY: the kernel just returned it, and nothing else owns it.
    Ok(unsafe { File::from_raw_fd(fd as RawFd) })
}

/// How to open something that may not be outside of an attached directory.
fn open_how(flags: libc::c_int, resolve: u64) -> OpenHow {
    OpenHow::new()
        .flags((flags | libc::O_CLOEXEC) as u64)
        .resolve(libc::RESOLVE_BENEATH | libc::RESOLVE_NO_MAGICLINKS | resolve)
}

fn filesystem_of(file: &impl AsRawFd) -> io::Result<libc::statfs> {
    // SAFETY: zero is valid for every field, and the call only writes to `filesystem`.
    unsafe {
        let mut filesystem: libc::statfs = core::mem::zeroed();
        repeat(Wait::Allowed, || {
            libc::fstatfs(file.as_raw_fd(), &raw mut filesystem).into()
        })?;
        Ok(filesystem)
    }
}

/// Whether the kernel itself has everything about a file that is open or whose name is in
/// memory, so that to open it and to ask for its size need no wait.
///
/// A server or another program answers for the files of other filesystems, for example NFS
/// and FUSE, and it can take any time. Files of overlayfs can be on such a filesystem too.
fn is_local(filesystem: &libc::statfs) -> bool {
    const F2FS: i64 = 0xf2f5_2010;
    const SQUASHFS: i64 = 0x7371_7368;
    const ZFS: i64 = 0x2fc1_2fc1;
    [
        libc::EXT4_SUPER_MAGIC,
        libc::XFS_SUPER_MAGIC,
        libc::BTRFS_SUPER_MAGIC,
        libc::TMPFS_MAGIC,
        F2FS,
        SQUASHFS,
        ZFS,
    ]
    .contains(&filesystem.f_type)
}

impl OpenFile {
    fn found(&self) -> &FoundFile {
        let (Self::File(found) | Self::Directory(found)) = self;
        found
    }

    fn is_local(&self) -> bool {
        self.found().local
    }

    fn is_slow_to_close(&self) -> bool {
        let found = self.found();
        // If a file was deleted while it was open, the kernel frees its space on the disk when
        // nobody has it open any more.
        let is_deleted = || found.file.metadata().is_ok_and(|file| file.nlink() == 0);
        !found.local || is_deleted()
    }

    fn describe(&self, wait: Wait) -> OpResult {
        let found = self.found();
        if wait == Wait::Never && !found.local {
            return Err(Failure::WouldWait);
        }
        Ok(describe(&found.file.metadata()?))
    }
}

// SAFETY: the call has the path, the files, and the memory of the guest.
unsafe impl Job for PendingCall {
    fn vm(&self) -> usize {
        Arc::as_ptr(&self.answer.state).addr()
    }

    /// Only what is on a local filesystem goes through io_uring. On others, already finding out
    /// how large a file is can wait.
    fn next(&self) -> Option<Work> {
        match &self.operation.next {
            Step::LookUp { dir, path, flags } => {
                let dir = &self.answer.state.attachments[*dir];
                dir.local.then(|| Work::Open {
                    directory: dir.dirfd.as_raw_fd(),
                    path: path.as_ptr(),
                    how: open_how(*flags, ON_SAME_MOUNT),
                })
            }
            Step::Read { file, .. } if file.is_local() => {
                let memory = &self.answer.state.memory;
                self.operation.next_read(memory).map(Work::Read)
            }
            // io_uring has no operation for it.
            Step::Read { .. } | Step::Describe(_) | Step::List { .. } => None,
        }
    }

    fn go_on(mut self: Box<Self>, result: io::Result<usize>) -> Option<Box<dyn Job>> {
        let result = match (&self.operation.next, result) {
            (Step::LookUp { dir, .. }, Ok(fd)) => {
                // SAFETY: the kernel just returned it, and nothing else owns it.
                let file = unsafe { File::from_raw_fd(fd as RawFd) };
                let found = FoundFile { file, local: true };
                let dir = &self.answer.state.attachments[*dir];
                let (state, operation) = (&self.answer.state, &mut self.operation);
                match state.found(operation, dir, found, Wait::Never) {
                    Ok(ControlFlow::Continue(())) => None,
                    Ok(ControlFlow::Break(response)) => Some(Ok(response)),
                    Err(failure) => Some(Err(failure)),
                }
            }
            (Step::LookUp { .. }, Err(error)) if error.kind() == io::ErrorKind::NotFound => {
                Some(Err(error.into()))
            }
            (Step::Read { .. }, Ok(read)) => self.operation.has_read(Ok(read)),
            // For example, the path leads to another mount. A thread tries it again and finds
            // the reason.
            (_, Err(_)) => Some(Err(Failure::WouldWait)),
            (Step::Describe(_) | Step::List { .. }, Ok(_)) => unreachable!("not for io_uring"),
        };
        match result {
            None => Some(self),
            Some(Err(Failure::WouldWait)) => {
                file_io::run_in_thread(self);
                None
            }
            Some(result) => {
                self.answer.give(result);
                None
            }
        }
    }

    fn finish_in_thread(mut self: Box<Self>) {
        let (state, operation) = (&self.answer.state, &mut self.operation);
        let result = state.go_on(operation, Wait::Allowed, &mut OnFixedCore);
        self.answer.give(result);
    }

    fn is_over(&self) -> bool {
        self.answer.state.is_closed()
    }
}

impl Answer {
    /// `address` has been checked, and the call counts as pending.
    fn new(state: Arc<AttachedDirState>, address: u64) -> Self {
        Self {
            state: ManuallyDrop::new(state),
            address,
            response: failed(AttachedDirError::HostIoError),
        }
    }

    fn give(mut self, result: OpResult) {
        self.response = match result {
            Ok(response) => response,
            Err(Failure::Error(error)) => failed(error),
            Err(Failure::WouldWait) => unreachable!("somebody has to wait"),
        };
    }
}

impl Drop for Answer {
    fn drop(&mut self) {
        // SAFETY: nothing uses it afterwards.
        let state = unsafe { ManuallyDrop::take(&mut self.state) };
        let mut response = self.response.clone();
        if response.state != CallState::Busy as u8 {
            // The guest may look only now whether the call was answered at once.
            response.state = CallState::Pending as u8;
        }
        response.takes_new_calls = state.doorbell.get().is_some().into();
        state.answer(self.address, response);
        let call = state.memory.at(self.address).cast::<AttachedDirCall>();
        // SAFETY: all three are inside the memory of the guest and aligned, and both sides use
        // them only through atomics.
        unsafe {
            let finished = &*state.memory.at(FINISHED_CALLS_ADDR).cast::<CallList>();
            // If others are there already, whoever put the first one there raises the event, or
            // has done so and the guest has not looked yet.
            match finished.push(self.address, &(*call).next) {
                Some(true) => {
                    let events = &*state.memory.at(HOST_EVENTS_BASE).cast::<HostEvents>();
                    events.raise(FILES_EVENT, host_tsc_now());
                }
                Some(false) => {}
                // The guest does this on purpose, and gets no more files.
                None => {
                    let _ = state.close();
                }
            }
        }
        if state.waits.fetch_add(1, Ordering::Relaxed) + 1 == WAITS_BEFORE_DOORBELL {
            let state = state.clone();
            let _ = waiting_threads::run(move || {
                if let Err(error) = state.make_doorbell() {
                    tracing::debug!(%error, "the guest cannot leave file calls to the driver");
                }
                release(state);
            });
        }
        state.end_pending();
        release(state);
    }
}

/// Drops a reference. If the VM is gone and this was the last one, freeing its memory takes
/// long, and others may wait for the current thread.
fn release(state: Arc<AttachedDirState>) {
    if let Some(state) = Arc::into_inner(state) {
        let _ = waiting_threads::run(move || drop(state));
    }
}

impl NewCalls {
    fn of(state: &Arc<AttachedDirState>) -> Self {
        Self {
            state: Arc::downgrade(state),
            next: 0,
            left: 0,
        }
    }

    /// Takes the address of the next call, which has been checked. The guest can have written
    /// anything there.
    fn take(&mut self, state: &AttachedDirState) -> Option<u64> {
        let memory = &state.memory;
        if self.next == 0 || self.left == 0 {
            // SAFETY: the list is inside the memory of the guest and aligned, and both sides
            // use it only through atomics.
            self.next = unsafe { &*memory.at(NEW_CALLS_ADDR).cast::<CallList>() }.take();
            self.left = memory.size() / size_of::<AttachedDirCall>() as u64;
        }
        let address = std::mem::take(&mut self.next);
        let aligned = address.is_multiple_of(align_of::<AttachedDirCall>() as u64);
        if address == 0 || !aligned {
            return None;
        }
        let call = state.guest_bytes(address, size_of::<AttachedDirCall>())?;
        // SAFETY: as above.
        self.next = unsafe { &(*call.cast::<AttachedDirCall>()).next }.load(Ordering::Relaxed);
        self.left -= 1;
        Some(address)
    }
}

impl JobSource for NewCalls {
    fn vm(&self) -> usize {
        self.state.as_ptr().addr()
    }

    fn next(&mut self) -> NextJob {
        let Some(state) = self.state.upgrade() else {
            return NextJob::None;
        };
        // After `close`, the memory can belong to another VM. So this looks at it only while the
        // call counts as pending.
        let before = state.pending.fetch_add(1, Ordering::AcqRel);
        let address = match before & CLOSED {
            0 => self.take(&state),
            _ => None,
        };
        let Some(address) = address else {
            state.end_pending();
            release(state);
            return NextJob::None;
        };
        state.new_calls.fetch_add(1, Ordering::Relaxed);
        let call = state.memory.at(address).cast::<AttachedDirRequest>();
        // SAFETY: the guest can change the request at any time, so it is copied once and only
        // the copy is used.
        let request = unsafe { call.read_volatile() };
        let answer = Answer::new(state, address);
        if before >= MAX_PENDING_CALLS {
            answer.state.close_files(&request);
            answer.give(Ok(in_state(CallState::Busy)));
            return NextJob::Done;
        }
        let result = match answer.state.start(&request) {
            Ok(ControlFlow::Continue(operation)) => {
                return NextJob::Job(Box::new(PendingCall { operation, answer }));
            }
            Ok(ControlFlow::Break(response)) => Ok(response),
            Err(error) => Err(error.into()),
        };
        answer.give(result);
        NextJob::Done
    }

    fn has_ended(&self) -> bool {
        self.state.strong_count() == 0
    }
}

impl Drop for Doorbell {
    fn drop(&mut self) {
        // Another run of the same VM can need one too.
        if let Some(vm) = self.vm.upgrade() {
            let _ = vm.unregister_ioevent(&self.eventfd, &NEW_CALLS, NoDatamatch);
        }
        // The driver stops listening to it.
        let _ = self.eventfd.write(1);
    }
}

/// Opens a file for reading that was found with `O_PATH`.
fn open_regular(found: &FoundFile) -> Result<(File, Metadata), Failure> {
    let metadata = found.file.metadata()?;
    if metadata.is_dir() {
        return Err(AttachedDirError::IsDirectory.into());
    }
    if !metadata.is_file() {
        return Err(AttachedDirError::PermissionDenied.into());
    }
    // This is the same file, whatever is at its path by now. O_NONBLOCK is for files that
    // another program has a lease on.
    let same_file = format!("/proc/self/fd/{}", found.file.as_raw_fd());
    let mut options = File::options();
    options.read(true).custom_flags(libc::O_NONBLOCK);
    Ok((options.open(&same_file)?, metadata))
}

/// Returns how many bytes it has read. This is 0 only at the end of the file.
///
/// # Safety
///
/// The file must be open, and the kernel may write to the buffer.
unsafe fn read_at(part: Read, wait: Wait) -> io::Result<usize> {
    let flags = match wait {
        Wait::Never => libc::RWF_NOWAIT,
        Wait::Allowed => 0,
    };
    let buffer = libc::iovec {
        iov_base: part.buffer.cast(),
        iov_len: part.buffer.len(),
    };
    repeat(wait, || {
        // SAFETY: the caller guarantees it.
        unsafe { libc::preadv2(part.file, &buffer, 1, part.offset as i64, flags) as libc::c_long }
    })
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

    let mut response = success();
    response.kind = kind_of(metadata) as u8;
    if metadata.is_file() {
        response.file_size = metadata.len();
    }
    response.modified_ns = u64::try_from(modified_ns).unwrap_or(0);
    response
}

fn describe_root() -> AttachedDirResponse {
    let mut response = success();
    response.kind = FileKind::Directory as u8;
    response
}

/// An entry in the format of `OP_OPEN_LIST`. No filesystem has names of 64 KB.
fn entry(kind: FileKind, name: &[u8]) -> Vec<u8> {
    let mut entry = vec![kind as u8];
    entry.extend((name.len() as u16).to_le_bytes());
    entry.extend(name);
    entry
}

/// The most entries of a directory that one call returns, in bytes. The host needs memory of its
/// own for them, and a guest can have many calls at a time.
const MAX_LIST_LEN: usize = 256 * 1024;

/// Reads the next entries of `directory`, at most `capacity` bytes of them, and tells whether
/// these are the last ones. This can wait.
fn read_entries(directory: &File, capacity: usize) -> io::Result<(Vec<u8>, bool)> {
    // Offsets in `struct linux_dirent64`.
    const RECORD_LEN: usize = 16;
    const TYPE: usize = 18;
    const NAME: usize = 19;

    // Our format needs fewer bytes for an entry than the kernel's. So everything that
    // the kernel returns for a buffer of this size fits.
    let mut records = vec![0u8; capacity.min(32 * 1024)];
    let mut entries = Vec::new();
    // Usually the first round gets everything and the second finds the end.
    while capacity - entries.len() >= MIN_LIST_LEN {
        let room = records.len().min(capacity - entries.len());
        // SAFETY: the kernel writes at most `room` bytes, which `records` has.
        let read = repeat(Wait::Allowed, || unsafe {
            libc::syscall(
                libc::SYS_getdents64,
                directory.as_raw_fd(),
                records.as_mut_ptr(),
                room,
            )
        });
        let len = match read {
            Ok(0) => return Ok((entries, true)),
            Ok(len) => len,
            // The next call fails again, or has room for a very long name.
            Err(_) if !entries.is_empty() => break,
            Err(error) => return Err(error),
        };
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
                    let found = open_beneath_waiting(directory, name, flags);
                    match found.and_then(|found| found.file.metadata()) {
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
    Ok((entries, false))
}

/// Where `file` is in `dir`, without symlinks.
fn path_beneath(dir: &AttachmentEntry, file: &File, wait: Wait) -> Result<PathBuf, Failure> {
    let dir_path = path_of(&dir.dirfd)?;
    let file_path = path_of(file)?;
    // Not the case if someone deleted or moved the directory.
    let inside = file_path
        .strip_prefix(&dir_path)
        .map_err(|_| AttachedDirError::NotFound)?;
    // The kernel adds this if someone has just deleted the file. Else it is part of the
    // name, and the path leads to the file.
    let inside_bytes = inside.as_os_str().as_bytes();
    if inside_bytes.ends_with(b" (deleted)") {
        let path = CString::new(inside_bytes).expect("a path from the kernel");
        open_beneath(dir, &path, libc::O_PATH, wait)?;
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

/// GPA bounds check for the buffer of a request. It must lie entirely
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
    use crate::memory::MemoryRegion;
    use std::time::{Duration, Instant};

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
        let size = 0x200_0000;
        let memory = MemoryRegion::new(0, size, 0).unwrap();
        let state =
            AttachedDirState::new(&[], memory.shared(), size).expect("empty state should succeed");
        assert_eq!(state.attachment_count(), 0);
        assert!(state.attachment_labels().is_empty());
    }

    // ── Calls that wait ───────────────────────────────────────────────────

    /// A guest whose calls have numbers from 0.
    struct Guest {
        memory: Arc<GuestMemory>,
        state: Arc<AttachedDirState>,
    }

    impl Guest {
        /// It has the directory of this crate under the label `data`.
        fn new() -> Self {
            Self::with_dirs(&[("data", env!("CARGO_MANIFEST_DIR").as_ref())])
        }

        fn with_dirs(dirs: &[(&str, &Path)]) -> Self {
            let size = 0x400_0000;
            let memory = MemoryRegion::new(0, size, 0).unwrap().shared();
            let specs: Vec<_> = dirs
                .iter()
                .map(|&(label, host_path)| AttachedDirSpec {
                    label: label.into(),
                    host_path: host_path.into(),
                })
                .collect();
            let state = AttachedDirState::new(&specs, memory.clone(), size).unwrap();
            Self { memory, state }
        }

        fn address(number: usize) -> u64 {
            (0x10_0000 + number * size_of::<AttachedDirCall>()) as u64
        }

        fn stat(&self, number: usize) -> CallState {
            self.ring(number, self.with_path(OP_STAT, "/data/Cargo.toml"))
        }

        /// There is room for one path at a time.
        fn with_path(&self, op_kind: u8, path: &str) -> AttachedDirRequest {
            const PATH_ADDRESS: u64 = 0xF_0000;
            let mut request = AttachedDirRequest::new(op_kind);
            request.dir_handle = ANY_DIR;
            request.path = PATH_ADDRESS;
            request.path_len = path.len() as u16;
            let place = self.memory.at(PATH_ADDRESS);
            // SAFETY: the address is inside the memory.
            unsafe { place.copy_from_nonoverlapping(path.as_ptr(), path.len()) };
            request
        }

        fn ring(&self, number: usize, request: AttachedDirRequest) -> CallState {
            let mut call = AttachedDirCall::new(request.op_kind);
            call.request = request;
            let address = Self::address(number);
            let place = self.memory.at(address).cast::<AttachedDirCall>();
            // SAFETY: the address is inside the memory.
            unsafe { place.write(call) };
            let doorbell = (address as u32).to_le_bytes();
            self.state.handle_doorbell(&doorbell, &mut OnFixedCore);
            CallState::from_u8(self.response(number).state)
        }

        /// Makes call 0 one that the vCPU thread has given up on.
        fn pending(&self, operation: Operation) -> Box<PendingCall> {
            self.state.pending.fetch_add(1, Ordering::AcqRel);
            Box::new(PendingCall {
                operation,
                answer: Answer::new(self.state.clone(), Self::address(0)),
            })
        }

        /// Puts a call on the list for the driver. Tells whether the list was empty.
        fn leave(&self, number: usize, request: AttachedDirRequest) -> bool {
            let mut call = AttachedDirCall::new(request.op_kind);
            call.request = request;
            let address = Self::address(number);
            let place = self.memory.at(address).cast::<AttachedDirCall>();
            // SAFETY: both addresses are inside the memory.
            unsafe {
                place.write(call);
                self.new_calls().push(address, &(*place).next).unwrap()
            }
        }

        fn new_calls(&self) -> &CallList {
            // SAFETY: the address is inside the memory, and both sides use only atomics.
            unsafe { &*self.memory.at(NEW_CALLS_ADDR).cast() }
        }

        /// Has the driver look at the list when somebody writes to the eventfd.
        fn watch_new_calls(&self) -> Option<EventFd> {
            let eventfd = EventFd::new(0).unwrap();
            let source = Box::new(NewCalls::of(&self.state));
            match file_io::watch(source, eventfd.try_clone().unwrap()) {
                Ok(()) => Some(eventfd),
                Err(error) => {
                    eprintln!("SKIP: this host has no io_uring: {error}");
                    None
                }
            }
        }

        fn response(&self, number: usize) -> AttachedDirResponse {
            let call = self.memory.at(Self::address(number));
            // SAFETY: the address is inside the memory.
            unsafe { (*call.cast::<AttachedDirCall>()).response.clone() }
        }

        /// The numbers of the calls that the host has finished since the last time. Empty if
        /// it raised no event.
        fn finished(&self) -> Vec<usize> {
            let (events, list) = (HOST_EVENTS_BASE, FINISHED_CALLS_ADDR);
            // SAFETY: the addresses are inside the memory, and so are those on the list.
            unsafe {
                if (*self.memory.at(events).cast::<HostEvents>()).take() == 0 {
                    return Vec::new();
                }
                let mut numbers = Vec::new();
                let mut next = (*self.memory.at(list).cast::<CallList>()).take();
                while next != 0 {
                    numbers.push((next - Self::address(0)) as usize / size_of::<AttachedDirCall>());
                    let call = self.memory.at(next).cast::<AttachedDirCall>();
                    next = (*call).next.load(Ordering::Relaxed);
                }
                numbers
            }
        }

        /// Waits until this many calls are finished.
        fn wait_for(&self, count: usize) -> Vec<usize> {
            let started = Instant::now();
            let mut finished = Vec::new();
            while finished.len() < count {
                finished.extend(self.finished());
                assert!(started.elapsed() < SOON, "{finished:?}");
                std::thread::yield_now();
            }
            finished.sort_unstable();
            finished
        }
    }

    const SOON: Duration = Duration::from_secs(10);

    #[test]
    fn calls_wait_side_by_side_until_there_are_too_many() {
        let guest = Guest::new();
        let disk = waiting_threads::SlowDisk::new();
        for number in 0..MAX_PENDING_CALLS {
            assert_eq!(guest.stat(number), CallState::Pending);
        }
        assert!(disk.wait_for_calls(MAX_PENDING_CALLS, SOON));
        assert_eq!(guest.stat(MAX_PENDING_CALLS), CallState::Busy);
        assert_eq!(guest.finished(), []);

        drop(disk);
        let finished = guest.wait_for(MAX_PENDING_CALLS);
        assert!(finished.into_iter().eq(0..MAX_PENDING_CALLS));
        for number in 0..MAX_PENDING_CALLS {
            let response = guest.response(number);
            assert_eq!(response.error, AttachedDirError::Ok as u32);
            assert_eq!(CallState::from_u8(response.state), CallState::Pending);
            assert_eq!(FileKind::from_u8(response.kind), FileKind::File);
        }
        assert_ne!(guest.stat(0), CallState::Busy, "there is room again");
    }

    #[test]
    fn memory_is_not_used_again_while_a_call_waits() {
        let disk = waiting_threads::SlowDisk::new();
        let guest = Guest::new();
        assert_eq!(guest.stat(0), CallState::Pending);
        assert!(!guest.state.close());
        assert_eq!(guest.stat(1), CallState::Busy, "nobody starts anything now");

        // The thread has the last reference to the memory when the VM is gone.
        let memory = Arc::downgrade(&guest.memory);
        drop(guest);
        assert!(memory.upgrade().is_some());
        drop(disk);
        let started = Instant::now();
        while memory.strong_count() > 0 {
            assert!(started.elapsed() < SOON, "the memory is still there");
            std::thread::yield_now();
        }
    }

    /// The kernel then also frees the space of the file.
    #[test]
    fn the_last_one_to_close_a_deleted_file_may_have_to_wait() {
        let path = std::env::temp_dir().join(format!("deleted-{}", std::process::id()));
        let file = File::create(&path).unwrap();
        let open_file = OpenFile::File(FoundFile { file, local: true });
        assert!(!open_file.is_slow_to_close());
        std::fs::remove_file(&path).unwrap();
        assert!(open_file.is_slow_to_close());
    }

    #[derive(Clone, Copy, Debug)]
    enum Who {
        Vcpu,
        Driver,
        Thread,
    }

    /// Has somebody do all of the work on a call. Returns the response and the buffer.
    fn result_of(
        guest: &Guest,
        request: &AttachedDirRequest,
        who: Who,
    ) -> (AttachedDirResponse, Vec<u8>) {
        let len = request.len as usize;
        let buffer = guest.memory.at(request.buffer);
        // SAFETY: the buffer is inside the memory, and nobody else uses it.
        unsafe { buffer.write_bytes(0xEE, len) };
        let waits = if let Who::Vcpu = who {
            // It may find that something is not in memory.
            guest.ring(0, request.clone()) == CallState::Pending
        } else {
            let Ok(ControlFlow::Continue(operation)) = guest.state.operation(request) else {
                panic!("there is nothing to do");
            };
            let pending = guest.pending(operation);
            if let Who::Driver = who {
                let local = match &pending.operation.next {
                    Step::LookUp { dir, .. } => guest.state.attachments[*dir].local,
                    Step::Read { file, .. } => file.is_local(),
                    Step::Describe(_) | Step::List { .. } => false,
                };
                assert_eq!(pending.next().is_some(), local);
                file_io::run(pending);
            } else {
                file_io::run_in_thread(pending);
            }
            true
        };
        if waits {
            assert_eq!(guest.wait_for(1), [0]);
        }
        let mut response = guest.response(0);
        response.state = 0;
        // SAFETY: as above.
        let data = unsafe { std::slice::from_raw_parts(buffer, len) };
        (response, data.to_vec())
    }

    #[test]
    fn a_call_has_the_same_result_whoever_finishes_it() {
        let dir = std::env::temp_dir().join(format!("hf-whoever-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(dir.join("directory")).unwrap();
        let content: Vec<u8> = (0..300_000_u32).map(|i| (i / 7) as u8).collect();
        std::fs::write(dir.join("small"), &content[..1000]).unwrap();
        std::fs::write(dir.join("large"), &content).unwrap();
        std::fs::write(dir.join("empty"), b"").unwrap();
        std::os::unix::fs::symlink("small", dir.join("link")).unwrap();
        std::os::unix::fs::symlink("/etc/passwd", dir.join("outside")).unwrap();
        let guest = Guest::with_dirs(&[("data", &dir), ("root", "/".as_ref())]);

        let check = |mut request: AttachedDirRequest, len: u32, error, expected: &[u8]| {
            request.buffer = stack_pd_boundary(guest.memory.size());
            request.len = len;
            let what = (request.op_kind, request.offset, len);
            let results = [Who::Vcpu, Who::Driver, Who::Thread].map(|who| {
                let (mut response, data) = result_of(&guest, &request, who);
                assert_eq!(response.error, error as u32, "{who:?} {what:?}");
                let (read, rest) = data.split_at(response.len as usize);
                assert!(read.starts_with(expected), "{who:?} {what:?}");
                assert!(rest.iter().all(|&byte| byte == 0xEE), "{who:?} {what:?}");
                if response.handle != NO_HANDLE {
                    response.handle = 0;
                }
                (format!("{response:?}"), data)
            });
            assert_eq!(results[0], results[1], "{what:?}");
            assert_eq!(results[0], results[2], "{what:?}");
        };
        let with_path = |op_kind, path| guest.with_path(op_kind, path);

        use AttachedDirError::{
            IsDirectory, NotDirectory, NotFound, Ok, OutsideDirectory, PermissionDenied,
        };
        for path in ["/data/small", "/data/link", "/data/directory"] {
            check(with_path(OP_STAT, path), 0, Ok, b"");
        }
        check(with_path(OP_LSTAT, "/data/outside"), 0, Ok, b"");
        check(with_path(OP_STAT, "/data/missing"), 0, NotFound, b"");
        check(with_path(OP_STAT, "/data/small/x"), 0, NotDirectory, b"");
        check(
            with_path(OP_STAT, "/data/outside"),
            0,
            OutsideDirectory,
            b"",
        );
        // These are on other mounts.
        check(with_path(OP_STAT, "/root/dev"), 0, Ok, b"");
        check(
            with_path(OP_STAT, "/root/proc/version"),
            0,
            PermissionDenied,
            b"",
        );
        check(
            with_path(OP_OPEN, "/root/dev/null"),
            0,
            PermissionDenied,
            b"",
        );

        check(with_path(OP_OPEN, "/data/directory"), 0, IsDirectory, b"");
        check(with_path(OP_OPEN, "/data/small"), 0, Ok, b"");
        check(with_path(OP_OPEN, "/data/empty"), 4096, Ok, b"");
        check(
            with_path(OP_OPEN, "/data/small"),
            4096,
            Ok,
            &content[..1000],
        );
        check(with_path(OP_OPEN, "/data/large"), 4096, Ok, b"");
        check(with_path(OP_OPEN, "/data/large"), 400_000, Ok, &content);
        check(
            with_path(OP_RESOLVE, "/data/link"),
            4096,
            Ok,
            b"/data/small",
        );
        check(with_path(OP_OPEN_LIST, "/data"), 4096, Ok, b"");

        guest.ring(0, with_path(OP_OPEN, "/data/large"));
        if guest.response(0).handle == NO_HANDLE {
            guest.wait_for(1);
        }
        let mut read = AttachedDirRequest::new(OP_READ);
        read.file_handle = guest.response(0).handle;
        for (offset, len) in [(0, 1), (0, 200_000), (0, 300_000), (250_000, 200_000)] {
            read.offset = offset as u64;
            let end = content.len().min(offset + len);
            check(read.clone(), len as u32, Ok, &content[offset..end]);
        }
        read.offset = content.len() as u64;
        check(read, 4096, Ok, b"");
        std::fs::remove_dir_all(&dir).unwrap();
    }

    #[test]
    fn the_driver_answers_all_calls_on_the_list() {
        let guest = Guest::new();
        let Some(bell) = guest.watch_new_calls() else {
            return;
        };
        // The driver looks at the list while others come, and has to leave some for later.
        const CALLS: usize = 1000;
        for number in 0..CALLS {
            let request = match number % 3 {
                0 => guest.with_path(OP_STAT, "/data/Cargo.toml"),
                1 => AttachedDirRequest::new(OP_CLOSE),
                _ => AttachedDirRequest::new(u8::MAX),
            };
            if guest.leave(number, request) {
                bell.write(1).unwrap();
            }
        }
        assert!(guest.wait_for(CALLS).into_iter().eq(0..CALLS));
        for number in 0..CALLS {
            let expected = match number % 3 {
                2 => AttachedDirError::InvalidOpKind,
                _ => AttachedDirError::Ok,
            };
            assert_eq!(guest.response(number).error, expected as u32, "{number}");
        }
        assert_eq!(guest.state.new_calls(), CALLS as u64);
    }

    #[test]
    fn there_can_be_too_many_calls_on_the_list() {
        let guest = Guest::new();
        let Some(bell) = guest.watch_new_calls() else {
            return;
        };
        if guest.ring(0, guest.with_path(OP_OPEN, "/data/Cargo.toml")) == CallState::Pending {
            guest.wait_for(1);
        }
        let file = guest.response(0).handle;
        let open_files = || guest.state.open_files.lock().unwrap().len();
        assert_eq!(open_files(), 1);

        let disk = waiting_threads::SlowDisk::new();
        let calls = MAX_PENDING_CALLS + 10;
        for number in 0..calls {
            let mut request = guest.with_path(OP_STAT, "/data/Cargo.toml");
            if number == 0 {
                request.close[0] = file;
            }
            guest.leave(number, request);
        }
        bell.write(1).unwrap();
        // The last ones come first.
        assert!(guest.wait_for(10).into_iter().eq(0..10));
        // The guest does not ask again to close it.
        assert_eq!(open_files(), 0);
        drop(disk);
        assert!(guest.wait_for(MAX_PENDING_CALLS).into_iter().eq(10..calls));
        for number in 0..calls {
            let expected = match number {
                0..10 => CallState::Busy,
                _ => CallState::Pending,
            };
            let state = CallState::from_u8(guest.response(number).state);
            assert_eq!(state, expected, "{number}");
        }
    }

    /// The memory belongs to the guest, so the list can have anything on it.
    #[test]
    fn a_broken_list_harms_only_its_guest() {
        let [broken, good] = [Guest::new(), Guest::new()];
        let (Some(bell), Some(good_bell)) = (broken.watch_new_calls(), good.watch_new_calls())
        else {
            return;
        };
        for address in [
            1,
            0x1008,
            broken.memory.size() - 64,
            1 << 40,
            u64::MAX - 127,
        ] {
            broken
                .new_calls()
                .push(address, &AtomicU64::new(0))
                .unwrap();
            bell.write(1).unwrap();
        }
        // This one comes after itself.
        broken.leave(0, AttachedDirRequest::new(OP_CLOSE));
        let call = broken
            .memory
            .at(Guest::address(0))
            .cast::<AttachedDirCall>();
        // SAFETY: the address is inside the memory, and both sides use only atomics.
        unsafe { (*call).next.store(Guest::address(0), Ordering::Relaxed) };
        bell.write(1).unwrap();

        for number in 0..100 {
            good.leave(number, AttachedDirRequest::new(OP_CLOSE));
            good_bell.write(1).unwrap();
            assert_eq!(good.wait_for(1), [number]);
        }
    }

    #[test]
    fn the_driver_does_not_keep_a_vm_that_has_ended() {
        let guest = Guest::new();
        let Some(bell) = guest.watch_new_calls() else {
            return;
        };
        assert!(guest.state.close());
        // This could already be a call of the next VM with this memory.
        guest.leave(0, AttachedDirRequest::new(OP_CLOSE));
        bell.write(1).unwrap();
        let source = NewCalls::of(&guest.state);
        let memory = Arc::downgrade(&guest.memory);
        std::thread::sleep(Duration::from_millis(50));
        assert_eq!(guest.new_calls().take(), Guest::address(0));
        drop(guest);
        bell.write(1).unwrap();
        let started = Instant::now();
        while memory.strong_count() > 0 {
            assert!(started.elapsed() < SOON, "the memory is still there");
            std::thread::yield_now();
        }
        assert!(source.has_ended());
    }

    /// Otherwise a thread of the guest would wait forever.
    #[test]
    fn a_call_is_answered_even_if_the_work_on_it_panics() {
        let guest = Guest::new();
        let pending = guest.pending(Operation {
            op_kind: OP_STAT,
            buffer: Buffer { address: 0, len: 0 },
            response: success(),
            next: Step::LookUp {
                dir: 0,
                path: c".".into(),
                flags: libc::O_PATH,
            },
        });
        let panicked = std::thread::spawn(move || {
            let _pending = pending;
            panic!("a test");
        });
        assert!(panicked.join().is_err());
        assert_eq!(guest.finished(), [0]);
        assert_eq!(
            guest.response(0).error,
            AttachedDirError::HostIoError as u32
        );
        assert!(guest.state.close());
    }
}
