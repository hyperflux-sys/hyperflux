//! kFlux userspace bindings
//!
//! Provides a safe Rust interface to the kFlux kernel module's shared memory
//! and IOCTL interface. This allows the Fluxion VMM to communicate with kFlux
//! for microsecond-scale core scheduling without syscall overhead.
//!
//! The userspace integration is generation-counter driven:
//! - Shared memory is mmap'd from /dev/kflux
//! - Commands are written to shared memory with generation counter bumps
//! - Results are read back from shared memory (no syscall needed for status)
//! - IOCTLs are used only for initial setup and parking

use std::collections::HashSet;
use std::fs::{File, OpenOptions};
use std::os::unix::io::AsRawFd;
use std::ptr;
use std::sync::atomic::{AtomicI32, AtomicU32, Ordering};
use std::sync::{Mutex, OnceLock};

use crate::{Error, Result};

/// Path to the kFlux character device
const KFLUX_DEVICE: &str = "/dev/kflux";

/// IOCTL magic number (must match kflux.h)
const KFLUX_MAGIC: u32 = 0xF1;

/// Expected API version of the loaded kFlux module.
pub const KFLUX_API_VERSION: i32 = 7;

/// Maximum cores supported (must match KFLUX_MAX_CORES in kflux.h)
const KFLUX_MAX_CORES: usize = 256;

/// Size of each shared memory entry (must match sizeof(struct kflux_shm_core))
const KFLUX_SHM_CORE_SIZE: usize = 64;

// Action constants (must match kflux.h)
#[allow(dead_code)]
const KFLUX_ACT_IDLE: u32 = 0;
const KFLUX_ACT_ACTIVATE: u32 = 1;
const KFLUX_ACT_DEACTIVATE: u32 = 2;
const KFLUX_ACT_CANCEL: u32 = 3;

// Status constants (must match kflux.h)
/// Operation completed successfully
pub const KFLUX_STATUS_OK: u32 = 0;
/// Core is currently processing a command
pub const KFLUX_STATUS_BUSY: u32 = 1;
/// Thread ID not found
pub const KFLUX_STATUS_ERR_TID: u32 = 2;
/// Invalid core ID
pub const KFLUX_STATUS_ERR_CORE: u32 = 3;
/// Permission denied
pub const KFLUX_STATUS_ERR_PERM: u32 = 4;
/// Command accepted, but the target vCPU has not entered kFlux park yet
pub const KFLUX_STATUS_PENDING_WAITER: u32 = 5;
/// Pending grant was cancelled or superseded
pub const KFLUX_STATUS_CANCELLED: u32 = 6;

// IOCTL command numbers (using _IO encoding: type << 8 | nr)
const KFLUX_IOC_START: libc::c_ulong = ((KFLUX_MAGIC as libc::c_ulong) << 8) | 1;
const KFLUX_IOC_PARK: libc::c_ulong = ((KFLUX_MAGIC as libc::c_ulong) << 8) | 2;
const KFLUX_IOC_INTR: libc::c_ulong =
    (1 << 30) | (16 << 16) | ((KFLUX_MAGIC as libc::c_ulong) << 8) | 3;
const KFLUX_IOC_GET_API_VER: libc::c_ulong = ((KFLUX_MAGIC as libc::c_ulong) << 8) | 4;
#[allow(dead_code)]
const KFLUX_IOC_GETTID: libc::c_ulong = ((KFLUX_MAGIC as libc::c_ulong) << 8) | 5;
const KFLUX_IOC_ABORT_PARK: libc::c_ulong = ((KFLUX_MAGIC as libc::c_ulong) << 8) | 6;
const KFLUX_IOC_IS_PARKED: libc::c_ulong = ((KFLUX_MAGIC as libc::c_ulong) << 8) | 7;
const KFLUX_IOC_SIGNAL_CORE: libc::c_ulong = (1 << 30)
    | (std::mem::size_of::<KfluxCoreSignalReq>() as libc::c_ulong) << 16
    | (KFLUX_MAGIC as libc::c_ulong) << 8
    | 8;

/// Shared memory entry for a single core slot.
/// Must match struct kflux_shm_core in kflux.h exactly.
///
/// All fields use atomic types to make the `Sync` impl sound without
/// relying on external single-writer invariants. The atomic operations
/// use `Relaxed` ordering for the command fields (ordering is provided
/// by the generation counter's `Release`/`Acquire` pair).
#[repr(C, align(64))]
pub struct KfluxShmCore {
    // Written by userspace (Fluxion), read by kernel
    pub generation: AtomicU32,
    pub vcpu_tid: AtomicI32,
    pub action: AtomicU32,
    pub mwait_hint: AtomicU32,

    // Written by kernel (kFlux), read by userspace
    pub last_gen: AtomicU32,
    pub busy: AtomicU32,
    pub status: AtomicU32,
    pub complete_gen: AtomicU32,
    pub pending_tid: AtomicI32,
    // Global parked-waiter hash bucket, not ownership of this CPU slot.
    pub parked_tid: AtomicI32,
    pub parked_epoch: AtomicU32,

    // Core-addressed signal request. Written by userspace, cleared by the
    // kernel's KFLUX_IOC_INTR handler on the target core. `sig` holds the
    // command generation the request was stamped with, or 0 when no request
    // is armed. With these two fields the slot is still exactly one 64-byte
    // cache line.
    pub sig: AtomicU32,
    pub signum: AtomicU32,

    // Reserved (4 bytes implicit padding + 1 × u64 = 12 bytes → 64 total)
    pub _rsv: [u64; 1],
}

/// Read-only snapshot of a kFlux core slot for tests and diagnostics.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct KfluxCoreSnapshot {
    pub generation: u32,
    pub last_gen: u32,
    pub complete_gen: u32,
    pub busy: u32,
    pub status: u32,
    pub pending_tid: i32,
    pub parked_tid: i32,
    pub parked_epoch: u32,
    /// Armed core-addressed signal request, or 0 when none is pending.
    pub sig: u32,
}

/// Generation-tagged command written into a core slot.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct KfluxCommand {
    pub core_id: usize,
    pub generation: u32,
}

/// Immutable identity of the task that owned a managed core when sampled.
///
/// Capture this before publishing a command that can replace the owner.
/// kFlux validates both the processed generation and TID on the target CPU,
/// so an interrupt cannot be redirected to a subsequently installed task.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct KfluxCoreOwner {
    core_id: usize,
    processed_generation: u32,
    expected_tid: i32,
}

/// Full activation-grant state for an accepted kFlux command.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum KfluxGrantState {
    Pending,
    Complete,
    Cancelled,
    Failed(u32),
}

/// Result of waiting inside `KFLUX_IOC_START` or `KFLUX_IOC_PARK`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum KfluxParkResult {
    CoreGranted(i32),
    ShutdownAbort,
    InterruptedNoGrant,
}

#[repr(C)]
struct KfluxIntrReq {
    len: u64,
    mask: *const libc::c_void,
}

#[repr(C)]
struct KfluxCoreSignalReq {
    core_id: u32,
    processed_generation: u32,
    signal_number: u32,
    expected_tid: i32,
}

/// Handle to the kFlux kernel module.
///
/// Provides a safe interface for:
/// - Writing activation/deactivation commands via shared memory
/// - Polling for command completion
/// - Parking vCPU threads
pub struct KfluxHandle {
    /// File descriptor to /dev/kflux
    dev_file: File,
    /// Pointer to mmap'd shared memory
    shm_ptr: *mut KfluxShmCore,
    /// Size of the mmap'd region
    shm_size: usize,
    /// TIDs that were explicitly aborted via `KFLUX_IOC_ABORT_PARK`.
    pending_abort_tids: Mutex<HashSet<i32>>,
}

// SAFETY: The shared memory region is designed for concurrent access
// with generation-counter synchronization. All mutable fields in
// KfluxShmCore use atomic types, making concurrent access well-defined.
unsafe impl Send for KfluxHandle {}
unsafe impl Sync for KfluxHandle {}

extern "C" fn noop_sigusr1_handler(_: libc::c_int) {}

/// Install a no-op SIGUSR1 handler so SIGUSR1 interrupts `KVM_RUN` without
/// terminating the process.
pub fn install_sigusr1_handler() -> Result<()> {
    static INSTALL_RESULT: OnceLock<std::result::Result<(), String>> = OnceLock::new();

    match INSTALL_RESULT.get_or_init(|| unsafe {
        let mut action: libc::sigaction = std::mem::zeroed();
        action.sa_sigaction = noop_sigusr1_handler as *const () as usize;
        action.sa_flags = 0;
        libc::sigemptyset(&mut action.sa_mask);
        if libc::sigaction(libc::SIGUSR1, &action, std::ptr::null_mut()) != 0 {
            Err(format!(
                "failed to install SIGUSR1 handler: {}",
                std::io::Error::last_os_error()
            ))
        } else {
            Ok(())
        }
    }) {
        Ok(()) => Ok(()),
        Err(error) => Err(Error::InvalidConfig(error.clone())),
    }
}

impl KfluxHandle {
    /// Open the kFlux device and mmap shared memory.
    ///
    /// Also installs a no-op SIGUSR1 handler, since kFlux uses SIGUSR1
    /// to trigger VMExits during deactivation. Without this, the default
    /// signal action would terminate vCPU threads.
    ///
    /// Returns an error if the kernel module is not loaded.
    pub fn open() -> Result<Self> {
        // Install a no-op SIGUSR1 handler before any kFlux operations.
        // kFlux's deactivation path sends SIGUSR1 to vCPU threads to force
        // VMExit from KVM_RUN. The VMM must handle this transparently.
        install_sigusr1_handler()?;

        let dev_file = OpenOptions::new()
            .read(true)
            .write(true)
            .open(KFLUX_DEVICE)
            .map_err(|e| {
                Error::InvalidConfig(format!(
                    "Failed to open {}: {}. Is the kflux module loaded?",
                    KFLUX_DEVICE, e
                ))
            })?;

        let api_version = unsafe { libc::ioctl(dev_file.as_raw_fd(), KFLUX_IOC_GET_API_VER) };
        if api_version < 0 {
            return Err(Error::InvalidConfig(format!(
                "KFLUX_IOC_GET_API_VER failed: {}",
                std::io::Error::last_os_error()
            )));
        }
        if api_version as i32 != KFLUX_API_VERSION {
            return Err(Error::InvalidConfig(format!(
                "kFlux API version mismatch: expected {}, loaded {}. Rebuild and reload kflux.ko.",
                KFLUX_API_VERSION, api_version
            )));
        }

        let shm_size = KFLUX_MAX_CORES * KFLUX_SHM_CORE_SIZE;

        let shm_ptr = unsafe {
            libc::mmap(
                ptr::null_mut(),
                shm_size,
                libc::PROT_READ | libc::PROT_WRITE,
                libc::MAP_SHARED,
                dev_file.as_raw_fd(),
                0,
            )
        };

        if shm_ptr == libc::MAP_FAILED {
            return Err(Error::InvalidConfig(format!(
                "Failed to mmap kflux shared memory: {}",
                std::io::Error::last_os_error()
            )));
        }

        Ok(Self {
            dev_file,
            shm_ptr: shm_ptr as *mut KfluxShmCore,
            shm_size,
            pending_abort_tids: Mutex::new(HashSet::new()),
        })
    }

    /// Get a reference to a core's shared memory slot.
    fn core_shm(&self, core_id: usize) -> &KfluxShmCore {
        assert!(core_id < KFLUX_MAX_CORES, "core_id out of range");
        unsafe { &*self.shm_ptr.add(core_id) }
    }

    /// Activate a vCPU thread on a specific core.
    ///
    /// Writes the command to shared memory and bumps the generation
    /// counter. The kernel's cpuidle handler on the target core detects
    /// the gen change via MWAIT and dispatches immediately — no ioctl needed.
    ///
    /// This is the **fast path** — no syscall is needed for the command itself.
    pub fn stage_activate(&self, vcpu_tid: i32, core_id: usize) -> Result<KfluxCommand> {
        if core_id >= KFLUX_MAX_CORES {
            return Err(Error::InvalidConfig(format!(
                "core_id {} exceeds maximum {}",
                core_id,
                KFLUX_MAX_CORES - 1
            )));
        }

        let shm = self.core_shm(core_id);

        // Write command fields using atomic stores with Relaxed ordering.
        // Ordering is established by the generation counter's Release below.
        shm.vcpu_tid.store(vcpu_tid, Ordering::Relaxed);
        shm.action.store(KFLUX_ACT_ACTIVATE, Ordering::Relaxed);
        shm.status.store(KFLUX_STATUS_BUSY, Ordering::Relaxed);
        shm.pending_tid.store(vcpu_tid, Ordering::Relaxed);

        // Bump generation counter with release semantics (atomic fetch_add)
        let generation = shm.generation.fetch_add(1, Ordering::Release) + 1;

        Ok(KfluxCommand {
            core_id,
            generation,
        })
    }

    /// Tell kFlux that the vCPU thread it last put on `core_id` has left.
    ///
    /// A thread that parks on its core does this itself. One that was moved to
    /// another core does not, and until the next command its old core counts as busy.
    pub fn stage_vacate(&self, core_id: usize) -> Result<KfluxCommand> {
        // An activation drops the previous thread first, and thread 0 is nobody.
        self.stage_activate(0, core_id)
    }

    pub fn activate(&self, vcpu_tid: i32, core_id: usize) -> Result<()> {
        self.stage_activate(vcpu_tid, core_id).map(|_| ())
    }

    /// Stage a deactivation for `vcpu_tid` on `core_id`.
    ///
    /// Like [`Self::stage_activate`], this writes to shared memory without a
    /// syscall and returns the staged command so callers can await its
    /// completion via [`Self::grant_state`].
    ///
    /// kFlux unpins the target unconditionally. It sends the SIGUSR1 VMExit
    /// nudge only when the target is *not* already parked in the kFlux waiter:
    /// a parked thread is not inside `KVM_RUN`, so there is no guest entry to
    /// break out of.
    pub fn stage_deactivate(&self, vcpu_tid: i32, core_id: usize) -> Result<KfluxCommand> {
        if core_id >= KFLUX_MAX_CORES {
            return Err(Error::InvalidConfig(format!(
                "core_id {} exceeds maximum {}",
                core_id,
                KFLUX_MAX_CORES - 1
            )));
        }

        let shm = self.core_shm(core_id);

        shm.vcpu_tid.store(vcpu_tid, Ordering::Relaxed);
        shm.action.store(KFLUX_ACT_DEACTIVATE, Ordering::Relaxed);
        shm.status.store(KFLUX_STATUS_BUSY, Ordering::Relaxed);

        let generation = shm.generation.fetch_add(1, Ordering::Release) + 1;

        Ok(KfluxCommand {
            core_id,
            generation,
        })
    }

    /// Deactivate a vCPU thread (unpin from its core).
    ///
    /// Like activate, writes to shared memory without syscalls.
    pub fn deactivate(&self, vcpu_tid: i32, core_id: usize) -> Result<()> {
        self.stage_deactivate(vcpu_tid, core_id).map(|_| ())
    }

    /// Cancel any pending activation grant for `vcpu_tid` on `core_id`.
    pub fn cancel_pending_activate(&self, vcpu_tid: i32, core_id: usize) -> Result<KfluxCommand> {
        if core_id >= KFLUX_MAX_CORES {
            return Err(Error::InvalidConfig(format!(
                "core_id {} exceeds maximum {}",
                core_id,
                KFLUX_MAX_CORES - 1
            )));
        }

        let shm = self.core_shm(core_id);
        shm.vcpu_tid.store(vcpu_tid, Ordering::Relaxed);
        shm.action.store(KFLUX_ACT_CANCEL, Ordering::Relaxed);
        shm.status.store(KFLUX_STATUS_BUSY, Ordering::Relaxed);

        let generation = shm.generation.fetch_add(1, Ordering::Release) + 1;
        Ok(KfluxCommand {
            core_id,
            generation,
        })
    }

    /// Stage a signal request against whichever thread currently occupies
    /// `core_id`, to be delivered by the next [`Self::interrupt_cores`] IPI.
    ///
    /// This is the core-addressed alternative to sending `tgkill` at a
    /// remembered tid. The request is stamped with the core's last processed
    /// owner generation, and kFlux delivers it from `core_id` itself, so both
    /// "is this core still on that dispatch" and "does it still have an
    /// occupant" are evaluated against local kernel state rather than a sample
    /// taken on another CPU. This remains correct when userspace has already
    /// published a replacement activation: if ownership changes before the
    /// IPI arrives, the generation mismatch drops the stale signal.
    ///
    /// A newer dispatch therefore cancels an older request, and a core whose
    /// occupant has already parked receives nothing. The request is consumed
    /// by the next IPI to that core whether or not it was delivered, so a
    /// stale request cannot fire later; re-stage if the interrupt is still
    /// wanted.
    ///
    /// Staging alone sends nothing. Follow with [`Self::interrupt_cores`], or
    /// use [`Self::interrupt_core_occupant`] for the single-core case.
    pub fn stage_core_interrupt(&self, core_id: usize, signum: u32) -> Result<()> {
        if core_id >= KFLUX_MAX_CORES {
            return Err(Error::InvalidConfig(format!(
                "core_id {} exceeds maximum {}",
                core_id,
                KFLUX_MAX_CORES - 1
            )));
        }

        let shm = self.core_shm(core_id);
        shm.signum.store(signum, Ordering::Relaxed);
        // Release-store `sig` last so the kernel cannot observe an armed
        // request paired with a stale `signum`.
        let generation = shm.last_gen.load(Ordering::Acquire);
        if generation == 0 {
            return Err(Error::InvalidConfig(format!(
                "core {core_id} has no processed kFlux owner generation"
            )));
        }
        shm.sig.store(generation, Ordering::Release);
        Ok(())
    }

    /// Capture the exact processed occupant of `core_id`.
    ///
    /// The scheduler-provided TID and processed generation form an immutable
    /// owner token. Capture it before publishing a successor command.
    pub fn capture_core_owner(&self, core_id: usize, expected_tid: i32) -> Result<KfluxCoreOwner> {
        if core_id >= KFLUX_MAX_CORES {
            return Err(Error::InvalidConfig(format!(
                "core_id {} exceeds maximum {}",
                core_id,
                KFLUX_MAX_CORES - 1
            )));
        }
        if expected_tid <= 0 {
            return Err(Error::InvalidConfig(format!(
                "core {core_id} owner capture requires a positive expected TID"
            )));
        }
        let processed_generation = self.core_shm(core_id).last_gen.load(Ordering::Acquire);
        if processed_generation == 0 {
            return Err(Error::InvalidConfig(format!(
                "core {core_id} has no processed kFlux owner generation"
            )));
        }
        Ok(KfluxCoreOwner {
            core_id,
            processed_generation,
            expected_tid,
        })
    }

    /// Interrupt the owner named by an immutable core-owner token.
    ///
    /// This signal-only ioctl is distinct from the generic batched IPI and its
    /// staged request. If the core changed owners after capture,
    /// kFlux returns `ESTALE` without signalling the new owner.
    pub fn interrupt_core_owner(&self, owner: KfluxCoreOwner) -> Result<()> {
        let request = KfluxCoreSignalReq {
            core_id: owner.core_id as u32,
            processed_generation: owner.processed_generation,
            signal_number: libc::SIGUSR1 as u32,
            expected_tid: owner.expected_tid,
        };
        let ret = unsafe {
            libc::ioctl(
                self.dev_file.as_raw_fd(),
                KFLUX_IOC_SIGNAL_CORE,
                (&request as *const KfluxCoreSignalReq) as libc::c_ulong,
            )
        };
        if ret < 0 {
            return Err(Error::Io(std::io::Error::last_os_error()));
        }
        Ok(())
    }

    /// Capture and immediately interrupt the current owner of `core_id`.
    ///
    /// Use `capture_core_owner()` followed by `interrupt_core_owner()` when
    /// an owner-changing command can be published between those operations.
    pub fn interrupt_core_occupant(&self, core_id: usize, expected_tid: i32) -> Result<()> {
        let owner = self.capture_core_owner(core_id, expected_tid)?;
        self.interrupt_core_owner(owner)
    }

    /// Interrupt managed cores so the kFlux idle handler rechecks shared memory.
    ///
    /// Normal activation is still generation-counter driven. Batched IPIs are
    /// an escape hatch for the rare case where userspace has published a
    /// command but the target core has not consumed the generation yet.
    pub fn interrupt_cores(&self, cores: &[usize]) -> Result<()> {
        let Some(max_core) = cores.iter().copied().max() else {
            return Ok(());
        };
        if max_core >= KFLUX_MAX_CORES {
            return Err(Error::InvalidConfig(format!(
                "core_id {} exceeds maximum {}",
                max_core,
                KFLUX_MAX_CORES - 1
            )));
        }

        let len = ((max_core / 8) + 1).next_multiple_of(std::mem::size_of::<u64>());
        let mut mask = vec![0u8; len];
        for &core in cores {
            mask[core / 8] |= 1u8 << (core % 8);
        }

        let req = KfluxIntrReq {
            len: len as u64,
            mask: mask.as_ptr().cast(),
        };
        let ret = unsafe {
            libc::ioctl(
                self.dev_file.as_raw_fd(),
                KFLUX_IOC_INTR,
                (&req as *const KfluxIntrReq) as libc::c_ulong,
            )
        };
        if ret < 0 {
            return Err(Error::InvalidConfig(format!(
                "KFLUX_IOC_INTR failed: {}",
                std::io::Error::last_os_error()
            )));
        }
        Ok(())
    }

    /// Check if a command on a core has been processed by the kernel.
    ///
    /// Compares the kernel's last_gen with the userspace gen.
    /// Returns true if the kernel has caught up (command processed).
    pub fn is_complete(&self, core_id: usize) -> bool {
        let shm = self.core_shm(core_id);
        let cur_gen = shm.generation.load(Ordering::Relaxed);
        let complete_gen = shm.complete_gen.load(Ordering::Acquire);
        cur_gen == complete_gen
    }

    pub fn is_command_accepted(&self, command: KfluxCommand) -> bool {
        let shm = self.core_shm(command.core_id);
        shm.last_gen.load(Ordering::Acquire) == command.generation
    }

    pub fn grant_state(&self, command: KfluxCommand) -> KfluxGrantState {
        let shm = self.core_shm(command.core_id);
        let status = shm.status.load(Ordering::Acquire);
        let complete_gen = shm.complete_gen.load(Ordering::Acquire);
        if complete_gen == command.generation {
            return match status {
                KFLUX_STATUS_OK => KfluxGrantState::Complete,
                KFLUX_STATUS_CANCELLED => KfluxGrantState::Cancelled,
                KFLUX_STATUS_BUSY | KFLUX_STATUS_PENDING_WAITER => KfluxGrantState::Pending,
                other => KfluxGrantState::Failed(other),
            };
        }
        if complete_gen > command.generation {
            return KfluxGrantState::Cancelled;
        }

        if status == KFLUX_STATUS_CANCELLED {
            return KfluxGrantState::Cancelled;
        }
        if self.is_command_accepted(command) && status == KFLUX_STATUS_PENDING_WAITER {
            return KfluxGrantState::Pending;
        }
        if self.is_command_accepted(command)
            && matches!(
                status,
                KFLUX_STATUS_ERR_TID | KFLUX_STATUS_ERR_CORE | KFLUX_STATUS_ERR_PERM
            )
        {
            return KfluxGrantState::Failed(status);
        }
        KfluxGrantState::Pending
    }

    /// Get the status of the last operation on a core.
    pub fn status(&self, core_id: usize) -> u32 {
        let shm = self.core_shm(core_id);
        shm.status.load(Ordering::Acquire)
    }

    /// Capture a read-only snapshot of a core's shared-memory slot.
    pub fn snapshot(&self, core_id: usize) -> KfluxCoreSnapshot {
        let shm = self.core_shm(core_id);
        KfluxCoreSnapshot {
            generation: shm.generation.load(Ordering::Acquire),
            last_gen: shm.last_gen.load(Ordering::Acquire),
            complete_gen: shm.complete_gen.load(Ordering::Acquire),
            busy: shm.busy.load(Ordering::Acquire),
            status: shm.status.load(Ordering::Acquire),
            pending_tid: shm.pending_tid.load(Ordering::Acquire),
            parked_tid: shm.parked_tid.load(Ordering::Acquire),
            parked_epoch: shm.parked_epoch.load(Ordering::Acquire),
            sig: shm.sig.load(Ordering::Acquire),
        }
    }

    /// Shared-memory parked-waiter check.
    ///
    /// This is the fast path; the `KFLUX_IOC_IS_PARKED` ioctl is only for
    /// diagnostics. kFlux publishes `parked_tid` only after
    /// the target thread has crossed the kernel `mark_task_parked()` boundary.
    /// kFlux stores this in a TID-keyed waiter table spread across the core
    /// slots because several vCPU threads can enter park/start on the same
    /// Linux CPU before sleeping.
    pub fn tid_waiter_ready(&self, tid: i32) -> bool {
        if tid <= 0 {
            return false;
        }
        (0..KFLUX_MAX_CORES)
            .any(|core_id| self.core_shm(core_id).parked_tid.load(Ordering::Acquire) == tid)
    }

    /// Wait for a command to complete on a core, with spin-polling.
    ///
    /// This is the tightest possible wait loop: just checking shared memory
    /// with no syscalls.
    pub fn spin_wait_complete(&self, core_id: usize, timeout: std::time::Duration) -> bool {
        let deadline = std::time::Instant::now() + timeout;

        loop {
            if self.is_complete(core_id) {
                return true;
            }
            if std::time::Instant::now() >= deadline {
                return false;
            }
            std::hint::spin_loop();
        }
    }

    fn wait_for_grant(
        &self,
        ioctl: libc::c_ulong,
        ioctl_name: &'static str,
    ) -> Result<KfluxParkResult> {
        let ret = unsafe { libc::ioctl(self.dev_file.as_raw_fd(), ioctl) };
        if ret < 0 {
            let err = std::io::Error::last_os_error();
            if err.raw_os_error() == Some(libc::EINTR) {
                if self.take_pending_abort_for_current_tid() {
                    return Ok(KfluxParkResult::ShutdownAbort);
                }
                return Ok(KfluxParkResult::InterruptedNoGrant);
            }
            return Err(Error::InvalidConfig(format!(
                "{ioctl_name} failed: {}",
                err
            )));
        }

        Ok(KfluxParkResult::CoreGranted(ret as i32))
    }

    /// Attach the calling thread to kFlux and block until a core is granted.
    ///
    /// Cold vCPU threads call this before their first `KVM_RUN`. The host may
    /// issue the first grant before the thread reaches this ioctl; kFlux records
    /// that as `PENDING_WAITER` in shared memory and completes it when the
    /// waiter arrives.
    pub fn start(&self) -> Result<KfluxParkResult> {
        self.wait_for_grant(KFLUX_IOC_START, "KFLUX_IOC_START")
    }

    /// Park the calling thread via kFlux.
    ///
    /// The thread will sleep in the kernel until woken by a
    /// `kflux_do_activate()` call. This is the steady-state waiter path used
    /// after guest-driven `Yield` / `ParkAck` transitions. Before sleeping,
    /// the kernel self-dispatches any pending command for this core.
    ///
    /// Returns the granted CPU id on a normal wake, `ShutdownAbort` when
    /// userspace intentionally aborts the parked wait during teardown,
    /// `InterruptedNoGrant` when a signal was already pending before the
    /// kernel published waiter readiness, or an error for unrelated failures.
    /// Signals delivered after waiter publication are absorbed by kFlux until
    /// an exact grant or explicit shutdown abort terminates the wait.
    pub fn park(&self) -> Result<KfluxParkResult> {
        self.wait_for_grant(KFLUX_IOC_PARK, "KFLUX_IOC_PARK")
    }

    /// Abort a parked wait without granting the target thread a core.
    ///
    /// Returns `Ok(true)` when a parked waiter was found and woken, or
    /// `Ok(false)` when the target thread was not currently parked.
    pub fn abort_park(&self, vcpu_tid: i32) -> Result<bool> {
        self.pending_abort_tids
            .lock()
            .expect("pending_abort_tids mutex poisoned")
            .insert(vcpu_tid);

        let ret = unsafe {
            libc::ioctl(
                self.dev_file.as_raw_fd(),
                KFLUX_IOC_ABORT_PARK,
                vcpu_tid as libc::c_ulong,
            )
        };

        if ret < 0 {
            let err = std::io::Error::last_os_error();
            match err.raw_os_error() {
                Some(libc::EALREADY) | Some(libc::ESRCH) => {
                    self.clear_pending_abort_tid(vcpu_tid);
                    Ok(false)
                }
                _ => {
                    self.clear_pending_abort_tid(vcpu_tid);
                    Err(Error::InvalidConfig(format!(
                        "KFLUX_IOC_ABORT_PARK failed for tid {}: {}",
                        vcpu_tid, err
                    )))
                }
            }
        } else {
            Ok(true)
        }
    }

    /// Query whether a given thread currently owns the kernel parked marker. A thread
    /// that has exited does not.
    pub fn is_parked_tid(&self, vcpu_tid: i32) -> Result<bool> {
        let ret = unsafe {
            libc::ioctl(
                self.dev_file.as_raw_fd(),
                KFLUX_IOC_IS_PARKED,
                vcpu_tid as libc::c_ulong,
            )
        };

        if ret < 0 {
            let error = std::io::Error::last_os_error();
            if error.raw_os_error() == Some(libc::ESRCH) {
                return Ok(false);
            }
            return Err(Error::InvalidConfig(format!(
                "KFLUX_IOC_IS_PARKED failed for tid {vcpu_tid}: {error}"
            )));
        }

        Ok(ret != 0)
    }

    /// Get the API version of the loaded kFlux module.
    pub fn api_version(&self) -> Result<i32> {
        let ret = unsafe { libc::ioctl(self.dev_file.as_raw_fd(), KFLUX_IOC_GET_API_VER) };
        if ret < 0 {
            return Err(Error::InvalidConfig(format!(
                "KFLUX_IOC_GET_API_VER failed: {}",
                std::io::Error::last_os_error()
            )));
        }
        Ok(ret as i32)
    }

    /// Check if the kFlux kernel module is available.
    pub fn is_available() -> bool {
        std::path::Path::new(KFLUX_DEVICE).exists()
    }

    /// Set the MWAIT idle hint for a core.
    ///
    /// Controls the power state the core enters when idle in the
    /// cpuidle handler. Higher hints allow deeper sleep states.
    /// Updates the idle-state hint consumed by the kernel cpuidle handler.
    pub fn set_idle_hint(&self, core_id: usize, hint: u32) {
        assert!(core_id < KFLUX_MAX_CORES, "core_id out of range");
        let shm = self.core_shm(core_id);
        shm.mwait_hint.store(hint, Ordering::Relaxed);
    }

    fn take_pending_abort_for_current_tid(&self) -> bool {
        let current_tid = current_tid();
        self.pending_abort_tids
            .lock()
            .expect("pending_abort_tids mutex poisoned")
            .remove(&current_tid)
    }

    fn clear_pending_abort_tid(&self, vcpu_tid: i32) {
        self.pending_abort_tids
            .lock()
            .expect("pending_abort_tids mutex poisoned")
            .remove(&vcpu_tid);
    }
}

impl Drop for KfluxHandle {
    fn drop(&mut self) {
        unsafe {
            libc::munmap(self.shm_ptr as *mut libc::c_void, self.shm_size);
        }
    }
}

fn current_tid() -> i32 {
    unsafe { libc::syscall(libc::SYS_gettid) as i32 }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn test_handle_with_mmap() -> KfluxHandle {
        let shm_size = KFLUX_MAX_CORES * KFLUX_SHM_CORE_SIZE;
        let shm_ptr = unsafe {
            libc::mmap(
                ptr::null_mut(),
                shm_size,
                libc::PROT_READ | libc::PROT_WRITE,
                libc::MAP_PRIVATE | libc::MAP_ANONYMOUS,
                -1,
                0,
            )
        };
        assert_ne!(shm_ptr, libc::MAP_FAILED, "anonymous mmap failed");

        KfluxHandle {
            dev_file: File::open("/dev/null").expect("open /dev/null"),
            shm_ptr: shm_ptr as *mut KfluxShmCore,
            shm_size,
            pending_abort_tids: Mutex::new(HashSet::new()),
        }
    }

    #[test]
    fn test_shm_core_size_matches() {
        assert_eq!(
            std::mem::size_of::<KfluxShmCore>(),
            KFLUX_SHM_CORE_SIZE,
            "KfluxShmCore size must match KFLUX_SHM_CORE_SIZE"
        );
    }

    #[test]
    fn test_shm_core_alignment() {
        assert_eq!(
            std::mem::align_of::<KfluxShmCore>(),
            64,
            "KfluxShmCore must be cache-line aligned"
        );
    }

    #[test]
    fn test_is_available_returns_bool() {
        // This test verifies the availability check works
        // (may return true or false depending on whether module is loaded)
        let _available = KfluxHandle::is_available();
    }

    #[test]
    fn test_ioctl_constants() {
        // Verify IOCTL constants are computed correctly
        assert_eq!(KFLUX_IOC_START, (0xF1 << 8) | 1);
        assert_eq!(KFLUX_IOC_PARK, (0xF1 << 8) | 2);
        assert_eq!(KFLUX_IOC_GET_API_VER, (0xF1 << 8) | 4);
        assert_eq!(KFLUX_IOC_ABORT_PARK, (0xF1 << 8) | 6);
        assert_eq!(KFLUX_IOC_IS_PARKED, (0xF1 << 8) | 7);
        assert_eq!(KFLUX_IOC_SIGNAL_CORE, 0x4010_f108);
    }

    #[test]
    fn test_shm_core_signal_fields_occupy_reserved_tail() {
        // The kernel header lays these out at fixed offsets. If either
        // side moves, the slot silently
        // misinterprets the other's writes, so pin the offsets here.
        assert_eq!(std::mem::offset_of!(KfluxShmCore, sig), 44);
        assert_eq!(std::mem::offset_of!(KfluxShmCore, signum), 48);
        assert_eq!(std::mem::offset_of!(KfluxShmCore, _rsv), 56);
    }

    #[test]
    fn test_stage_core_interrupt_stamps_processed_owner_generation() {
        let handle = test_handle_with_mmap();
        let core_id = 3;

        // No command has been staged yet, so the slot advertises no request.
        assert_eq!(handle.core_shm(core_id).sig.load(Ordering::Acquire), 0);

        let command = handle
            .stage_activate(41, core_id)
            .expect("stage activate on the test slot");
        let shm = handle.core_shm(core_id);
        shm.last_gen.store(command.generation, Ordering::Release);
        let pending = handle
            .stage_activate(42, core_id)
            .expect("prepublish a replacement owner");
        handle
            .stage_core_interrupt(core_id, libc::SIGUSR1 as u32)
            .expect("stage a core interrupt");

        assert_eq!(
            shm.sig.load(Ordering::Acquire),
            command.generation,
            "the request must carry the generation of the processed owner"
        );
        assert_eq!(shm.signum.load(Ordering::Acquire), libc::SIGUSR1 as u32);
        assert_ne!(shm.sig.load(Ordering::Acquire), pending.generation);
    }

    #[test]
    fn test_stage_core_interrupt_rejects_core_without_processed_owner() {
        let handle = test_handle_with_mmap();
        assert!(
            handle
                .stage_core_interrupt(3, libc::SIGUSR1 as u32)
                .is_err()
        );
    }

    #[test]
    fn test_stage_core_interrupt_rejects_out_of_range_core() {
        let handle = test_handle_with_mmap();
        assert!(
            handle
                .stage_core_interrupt(KFLUX_MAX_CORES, libc::SIGUSR1 as u32)
                .is_err()
        );
    }

    #[test]
    fn test_core_owner_capture_precedes_successor_publication() {
        let handle = test_handle_with_mmap();
        let core_id = 3;
        let donor_tid = 41;

        let donor = handle
            .stage_activate(donor_tid, core_id)
            .expect("stage donor");
        handle
            .core_shm(core_id)
            .last_gen
            .store(donor.generation, Ordering::Release);
        let owner = handle
            .capture_core_owner(core_id, donor_tid)
            .expect("capture donor owner");
        let recipient = handle
            .stage_activate(42, core_id)
            .expect("prepublish recipient");

        assert_eq!(owner.core_id, core_id);
        assert_eq!(owner.expected_tid, donor_tid);
        assert_eq!(owner.processed_generation, donor.generation);
        assert_ne!(owner.processed_generation, recipient.generation);
    }

    #[test]
    fn test_core_owner_capture_rejects_invalid_identity() {
        let handle = test_handle_with_mmap();
        assert!(handle.capture_core_owner(3, 0).is_err());
        assert!(handle.capture_core_owner(3, 41).is_err());
        assert!(handle.capture_core_owner(KFLUX_MAX_CORES, 41).is_err());
    }

    #[test]
    fn test_api_version_constant() {
        assert_eq!(KFLUX_API_VERSION, 7);
    }

    #[test]
    fn test_snapshot_reads_slot_state() {
        let shm = KfluxShmCore {
            generation: AtomicU32::new(7),
            vcpu_tid: AtomicI32::new(11),
            action: AtomicU32::new(KFLUX_ACT_ACTIVATE),
            mwait_hint: AtomicU32::new(3),
            last_gen: AtomicU32::new(7),
            busy: AtomicU32::new(0),
            status: AtomicU32::new(KFLUX_STATUS_OK),
            complete_gen: AtomicU32::new(7),
            pending_tid: AtomicI32::new(0),
            parked_tid: AtomicI32::new(4321),
            parked_epoch: AtomicU32::new(9),
            sig: AtomicU32::new(0),
            signum: AtomicU32::new(0),
            _rsv: [0; 1],
        };

        let snapshot = KfluxCoreSnapshot {
            generation: shm.generation.load(Ordering::Acquire),
            last_gen: shm.last_gen.load(Ordering::Acquire),
            complete_gen: shm.complete_gen.load(Ordering::Acquire),
            busy: shm.busy.load(Ordering::Acquire),
            status: shm.status.load(Ordering::Acquire),
            pending_tid: shm.pending_tid.load(Ordering::Acquire),
            parked_tid: shm.parked_tid.load(Ordering::Acquire),
            parked_epoch: shm.parked_epoch.load(Ordering::Acquire),
            sig: shm.sig.load(Ordering::Acquire),
        };

        assert_eq!(
            snapshot,
            KfluxCoreSnapshot {
                generation: 7,
                last_gen: 7,
                complete_gen: 7,
                busy: 0,
                status: KFLUX_STATUS_OK,
                pending_tid: 0,
                parked_tid: 4321,
                parked_epoch: 9,
                sig: 0,
            }
        );
    }

    #[test]
    fn test_tid_waiter_ready_scans_shared_parked_waiter_table() {
        let handle = test_handle_with_mmap();
        assert!(!handle.tid_waiter_ready(77));
        handle.core_shm(4).parked_tid.store(77, Ordering::Release);
        handle.core_shm(5).parked_tid.store(78, Ordering::Release);
        assert!(handle.tid_waiter_ready(77));
        assert!(handle.tid_waiter_ready(78));
        assert!(!handle.tid_waiter_ready(79));
    }

    #[test]
    fn test_stage_activate_reports_pending_until_complete_generation_advances() {
        let handle = test_handle_with_mmap();
        let command = handle.stage_activate(1234, 3).expect("stage activate");
        let shm = handle.core_shm(3);

        assert_eq!(
            command,
            KfluxCommand {
                core_id: 3,
                generation: 1
            }
        );
        assert_eq!(shm.vcpu_tid.load(Ordering::Acquire), 1234);
        assert_eq!(shm.action.load(Ordering::Acquire), KFLUX_ACT_ACTIVATE);
        assert_eq!(shm.status.load(Ordering::Acquire), KFLUX_STATUS_BUSY);
        assert_eq!(shm.pending_tid.load(Ordering::Acquire), 1234);
        assert_eq!(handle.grant_state(command), KfluxGrantState::Pending);
        assert!(!handle.is_complete(3));

        shm.last_gen.store(command.generation, Ordering::Release);
        shm.status
            .store(KFLUX_STATUS_PENDING_WAITER, Ordering::Release);
        assert!(handle.is_command_accepted(command));
        assert_eq!(handle.grant_state(command), KfluxGrantState::Pending);
        assert!(!handle.is_complete(3));

        shm.pending_tid.store(0, Ordering::Release);
        shm.status.store(KFLUX_STATUS_OK, Ordering::Release);
        shm.complete_gen
            .store(command.generation, Ordering::Release);
        assert_eq!(handle.grant_state(command), KfluxGrantState::Complete);
        assert!(handle.is_complete(3));
    }

    #[test]
    fn test_cancelled_status_marks_original_pending_grant_cancelled() {
        let handle = test_handle_with_mmap();
        let original = handle.stage_activate(1234, 3).expect("stage activate");
        let shm = handle.core_shm(3);
        shm.last_gen.store(original.generation, Ordering::Release);
        shm.status
            .store(KFLUX_STATUS_PENDING_WAITER, Ordering::Release);

        let cancel = handle
            .cancel_pending_activate(1234, 3)
            .expect("cancel pending activate");
        assert_eq!(cancel.core_id, 3);
        assert_eq!(cancel.generation, original.generation + 1);
        assert_eq!(shm.action.load(Ordering::Acquire), KFLUX_ACT_CANCEL);

        shm.last_gen.store(cancel.generation, Ordering::Release);
        shm.pending_tid.store(0, Ordering::Release);
        shm.status.store(KFLUX_STATUS_CANCELLED, Ordering::Release);
        shm.complete_gen.store(cancel.generation, Ordering::Release);

        assert_eq!(handle.grant_state(original), KfluxGrantState::Cancelled);
        assert_eq!(handle.grant_state(cancel), KfluxGrantState::Cancelled);
        assert!(handle.is_complete(3));
    }

    #[test]
    fn test_later_complete_generation_terminalizes_superseded_command() {
        let handle = test_handle_with_mmap();
        let original = handle.stage_activate(1234, 3).expect("stage activate");
        let later = handle
            .stage_activate(5678, 3)
            .expect("stage later activate");
        let shm = handle.core_shm(3);

        shm.last_gen.store(later.generation, Ordering::Release);
        shm.status.store(KFLUX_STATUS_OK, Ordering::Release);
        shm.complete_gen.store(later.generation, Ordering::Release);

        assert_eq!(handle.grant_state(original), KfluxGrantState::Cancelled);
        assert_eq!(handle.grant_state(later), KfluxGrantState::Complete);
    }

    #[test]
    fn test_grant_state_waits_for_kernel_acceptance_before_reporting_failure() {
        let handle = test_handle_with_mmap();
        let command = handle.stage_activate(1234, 3).expect("stage activate");
        let shm = handle.core_shm(3);

        shm.status.store(KFLUX_STATUS_ERR_TID, Ordering::Release);
        assert_eq!(handle.grant_state(command), KfluxGrantState::Pending);

        shm.last_gen.store(command.generation, Ordering::Release);
        assert_eq!(
            handle.grant_state(command),
            KfluxGrantState::Failed(KFLUX_STATUS_ERR_TID)
        );
    }

    #[test]
    fn test_take_pending_abort_for_current_tid_consumes_marker() {
        let handle = KfluxHandle {
            dev_file: File::open("/dev/null").expect("open /dev/null"),
            shm_ptr: std::ptr::null_mut(),
            shm_size: 0,
            pending_abort_tids: Mutex::new(HashSet::from([current_tid()])),
        };

        assert!(handle.take_pending_abort_for_current_tid());
        assert!(!handle.take_pending_abort_for_current_tid());
    }

    #[test]
    fn test_clear_pending_abort_tid_removes_marker() {
        let tid = current_tid();
        let handle = KfluxHandle {
            dev_file: File::open("/dev/null").expect("open /dev/null"),
            shm_ptr: std::ptr::null_mut(),
            shm_size: 0,
            pending_abort_tids: Mutex::new(HashSet::from([tid])),
        };

        handle.clear_pending_abort_tid(tid);
        assert!(
            !handle
                .pending_abort_tids
                .lock()
                .expect("pending_abort_tids mutex poisoned")
                .contains(&tid)
        );
    }
}
