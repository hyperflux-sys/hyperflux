//! Warm VM pool with watermark-based allocation.
//!
//! Pre-creates KVM VM structures and reuses them across VM lifecycle
//! operations to avoid the multi-millisecond KVM first-entry overhead.
//!
//! Works with both guest-memory allocation strategies. In `lazy-mem` mode the
//! shell reset path uses `MADV_DONTNEED`; in eager mode it falls back to an
//! explicit zero-fill before rebuilding deterministic guest state.

use std::os::unix::thread::JoinHandleExt;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Barrier, Condvar, Mutex, OnceLock, mpsc};
use std::thread::JoinHandle;
use std::time::{Duration, Instant};

use hyperflux_common::{GUEST_CODE_START, MAX_SUPPORTED_MEMORY, MAX_SUPPORTED_VCPUS};
use hyperflux_vmm::control::ControlPlane;
use hyperflux_vmm::kflux::{KfluxHandle, KfluxParkResult};
use hyperflux_vmm::net_backend::NetBackendHandle;
use hyperflux_vmm::vcpu::{VcpuResetState, VcpuRunResult};
use hyperflux_vmm::vm::{Vm, VmConfig};
use hyperflux_vmm::{AttachedDirState, ForcedPreemption, HostTscKHz, HostTscSource};
use tracing::{debug, info, warn};

use crate::managed_vm::{
    ExplicitWakeTrace, ManagedVm, PacketSameCoreResumeEvent, VmEnding, VmStatus,
};
use crate::topology::set_thread_affinity_to_cores;

const PERSISTENT_THREAD_WAKE_RETRY_SLICE: Duration = Duration::from_micros(25);
const PERSISTENT_THREAD_WAKE_TIMEOUT: Duration = Duration::from_secs(10);
/// Pre-warm waiters sleep between checks: they share a CPU with the thread
/// that does the work.
const PREWARM_POLL_INTERVAL: Duration = Duration::from_micros(200);

fn retry_until_generation_changes<Nudge>(
    generation: &AtomicU64,
    previous_generation: u64,
    retry_slice: Duration,
    timeout: Duration,
    context: &str,
    mut nudge: Nudge,
) -> hyperflux_vmm::Result<()>
where
    Nudge: FnMut() -> hyperflux_vmm::Result<()>,
{
    let deadline = Instant::now() + timeout;

    loop {
        nudge()?;
        if generation.load(Ordering::Acquire) != previous_generation {
            return Ok(());
        }

        let now = Instant::now();
        if now >= deadline {
            return Err(hyperflux_vmm::Error::InvalidConfig(format!(
                "{context} timed out waiting for persistent vCPU thread wake acknowledgement"
            )));
        }

        let slice_deadline = (now + retry_slice).min(deadline);
        let mut spins = 0u32;
        while generation.load(Ordering::Acquire) == previous_generation {
            if Instant::now() >= slice_deadline {
                break;
            }

            if spins < 128 {
                std::hint::spin_loop();
            } else {
                std::thread::yield_now();
            }
            spins = spins.saturating_add(1);
        }

        if generation.load(Ordering::Acquire) != previous_generation {
            return Ok(());
        }

        if Instant::now() >= deadline {
            return Err(hyperflux_vmm::Error::InvalidConfig(format!(
                "{context} timed out waiting for persistent vCPU thread wake acknowledgement"
            )));
        }
    }
}

/// Shared mutable state that `boot_warm` populates before waking persistent
/// threads. Each field is `None` until the first boot cycle.
pub struct SharedVcpuState {
    pub vm_id: usize,
    pub shutdown: Arc<AtomicBool>,
    pub ending: Arc<OnceLock<VmEnding>>,
    pub control: Arc<ControlPlane>,
    pub serial_output: Arc<Mutex<Vec<u8>>>,
    pub net: NetBackendHandle,
    pub attached_dir: Arc<AttachedDirState>,
    pub kflux: Option<Arc<KfluxHandle>>,
    pub forced_preemption: Arc<ForcedPreemption>,
    pub ready_tx: std::sync::mpsc::Sender<usize>,
    /// Golden register state to apply before entering KVM_RUN.
    pub reset_state: VcpuResetState,
    /// Guest entry point address.
    pub entry_point: u64,
    /// Per-vCPU stack top address.
    pub vcpu_stack_top: u64,
    /// Test-only trace of explicit wake outcomes.
    pub explicit_wake_trace: ExplicitWakeTrace,
    /// Shared Packet same-core resume counters for this boot cycle.
    pub packet_same_core_resume_attempts: Arc<AtomicU64>,
    pub packet_same_core_resume_taken: Arc<AtomicU64>,
    pub packet_same_core_resume_missed: Arc<AtomicU64>,
    pub packet_same_core_resume_enabled: bool,
    pub packet_same_core_resume_tx: Option<std::sync::mpsc::Sender<PacketSameCoreResumeEvent>>,
    /// Host-side proof that this vCPU's owner thread is in the kFlux waiter.
    pub kflux_waiter_ready: Arc<AtomicBool>,
}

/// Thread-safe holder for per-boot shared state. `boot_warm` replaces the
/// inner `Option` before waking threads; threads read it after wake.
pub type SharedStateHolder = Arc<Mutex<Option<SharedVcpuState>>>;

/// Per-vCPU persistent thread that parks between VM invocations.
///
/// Instead of spawning/joining threads per boot/destroy cycle (~1-5ms),
/// threads are created once and park on a condvar between uses (~10µs wake).
pub struct PersistentVcpuThread {
    pub tid: i32,
    pub kflux: Option<Arc<KfluxHandle>>,
    /// Per-thread wake request for the condvar fallback path.
    pub wake_flag: Arc<AtomicBool>,
    /// Thread-owned quiescent marker. True after the guest run loop has
    /// exited and the thread has entered the next park cycle.
    pub parked: Arc<AtomicBool>,
    /// Thread-owned wake acknowledgement counter. Incremented only after the
    /// thread actually leaves its parked wait.
    pub wake_generation: Arc<AtomicU64>,
    /// True only while this host thread is inside the kFlux waiter path.
    pub kflux_waiter_ready: Arc<AtomicBool>,
    /// Per-thread condvar for selective wake (not a shared barrier).
    pub wake_condvar: Arc<(Mutex<()>, Condvar)>,
    /// Shutdown signal — set by pool Drop to exit thread entirely.
    pub shutdown: Arc<AtomicBool>,
    /// Thread handle (joined only at pool destruction, not per VM destroy).
    pub handle: Option<JoinHandle<()>>,
    /// Per-boot shared state populated by boot_warm before wake.
    pub shared_state: SharedStateHolder,
    /// Register reset state for EPT re-warming. When the pool re-warms a
    /// shell during release, the persistent thread needs to reset vCPU
    /// registers before running the warmup guest. Set by warm_kvm_entry,
    /// consumed by persistent_vcpu_loop. While set, a wake without a core
    /// grant runs the warmup guest.
    pub warmup_reset: Arc<Mutex<Option<(VcpuResetState, u64, u64)>>>,
}

impl PersistentVcpuThread {
    /// Create a new persistent thread struct (thread not yet spawned).
    pub fn new() -> Self {
        Self {
            tid: 0,
            kflux: None,
            wake_flag: Arc::new(AtomicBool::new(false)),
            parked: Arc::new(AtomicBool::new(false)),
            wake_generation: Arc::new(AtomicU64::new(0)),
            kflux_waiter_ready: Arc::new(AtomicBool::new(false)),
            wake_condvar: Arc::new((Mutex::new(()), Condvar::new())),
            shutdown: Arc::new(AtomicBool::new(false)),
            handle: None,
            shared_state: Arc::new(Mutex::new(None)),
            warmup_reset: Arc::new(Mutex::new(None)),
        }
    }

    /// Wake this thread from its parked state and wait for the thread
    /// itself to acknowledge that it left the parked wait.
    pub fn wake(&self, core: Option<usize>, context: &str) -> hyperflux_vmm::Result<()> {
        let previous_generation = self.wake_generation.load(Ordering::Acquire);

        retry_until_generation_changes(
            self.wake_generation.as_ref(),
            previous_generation,
            PERSISTENT_THREAD_WAKE_RETRY_SLICE,
            PERSISTENT_THREAD_WAKE_TIMEOUT,
            context,
            || {
                if let (Some(kflux), Some(core)) = (&self.kflux, core) {
                    kflux.activate(self.tid, core)
                } else {
                    self.notify_wake();
                    Ok(())
                }
            },
        )
    }

    /// Wake this thread to run the warmup guest, without giving it a VM core.
    ///
    /// A kFlux activation needs a core, and every core kFlux manages may
    /// belong to a running VM. Ending the wait without a grant does not touch
    /// any core's command slot; the thread then runs on `housekeeping_core`.
    fn wake_for_warmup(&self, context: &str) -> hyperflux_vmm::Result<()> {
        let previous_generation = self.wake_generation.load(Ordering::Acquire);
        retry_until_generation_changes(
            self.wake_generation.as_ref(),
            previous_generation,
            PERSISTENT_THREAD_WAKE_RETRY_SLICE,
            PERSISTENT_THREAD_WAKE_TIMEOUT,
            context,
            || {
                if let Some(kflux) = &self.kflux {
                    // False means it is not waiting yet; the caller retries.
                    kflux.abort_park(self.tid).map(|_| ())
                } else {
                    self.notify_wake();
                    Ok(())
                }
            },
        )?;
        // A nudge sent as the thread woke would wake it again later.
        self.wake_flag.store(false, Ordering::Release);
        Ok(())
    }

    fn notify_wake(&self) {
        self.wake_flag.store(true, Ordering::Release);
        let (lock, cvar) = &*self.wake_condvar;
        let _guard = lock.lock().unwrap();
        cvar.notify_one();
    }

    /// Signal this thread to exit its loop entirely (pool shutdown).
    pub fn request_shutdown(&self) {
        self.shutdown.store(true, Ordering::Release);
        if let Some(kflux) = &self.kflux {
            let _ = kflux.abort_park(self.tid);
        } else {
            self.notify_wake();
        }
    }

    /// Wait until the thread has reached a state where a subsequent wake is
    /// guaranteed to be actionable. In kFlux mode this requires both the
    /// userspace quiescent marker and the kernel parked marker. Setting `stop`
    /// ends the wait early with an error.
    fn wait_until_ready_to_wake(
        &self,
        context: &str,
        stop: &AtomicBool,
    ) -> hyperflux_vmm::Result<()> {
        let deadline = Instant::now() + PERSISTENT_THREAD_WAKE_TIMEOUT;

        loop {
            let ready = if let Some(kflux) = &self.kflux {
                self.is_parked() && self.is_kflux_waiter_ready() && kflux.tid_waiter_ready(self.tid)
            } else {
                self.is_parked()
            };

            if ready {
                return Ok(());
            }

            if Instant::now() >= deadline {
                return Err(hyperflux_vmm::Error::InvalidConfig(format!(
                    "{context} timed out waiting for persistent vCPU thread to become wakeable"
                )));
            }
            if stop.load(Ordering::Acquire) {
                return Err(hyperflux_vmm::Error::InvalidConfig(format!(
                    "{context} stopped because the warm pool is shutting down"
                )));
            }

            std::thread::sleep(PREWARM_POLL_INTERVAL);
        }
    }

    /// Check if the thread has exited guest execution and entered the next
    /// park cycle. In kFlux mode this is a quiescent-state marker, not proof
    /// that `PF_KFLUX_PARKED` is already visible in the kernel.
    pub fn is_parked(&self) -> bool {
        self.parked.load(Ordering::Acquire)
    }

    pub fn is_kflux_waiter_ready(&self) -> bool {
        self.kflux_waiter_ready.load(Ordering::Acquire)
    }
}

impl Default for PersistentVcpuThread {
    fn default() -> Self {
        Self::new()
    }
}

impl Drop for PersistentVcpuThread {
    fn drop(&mut self) {
        self.request_shutdown();
        if let Some(handle) = self.handle.take() {
            // A warmup vCPU can still be in KVM_RUN. Retry the nudge so a
            // signal just before KVM entry cannot leave teardown waiting.
            while !handle.is_finished() {
                self.request_shutdown();
                unsafe {
                    libc::pthread_kill(handle.as_pthread_t(), libc::SIGUSR1);
                }
                std::thread::sleep(Duration::from_millis(1));
            }
            let _ = handle.join();
        }
    }
}

/// Main loop for a persistent vCPU thread.
///
/// Parks on condvar between VM invocations. On each wake cycle:
/// 1. Reads shared state populated by `boot_warm`
/// 2. Resets vCPU registers to golden state
/// 3. Reports TID via channel
/// 4. Calls `vcpu_thread_main` (runs KVM_RUN until the VM shuts down)
/// 5. Clears wake_flag and loops back to park
#[allow(clippy::too_many_arguments)]
fn persistent_vcpu_loop(
    mut vcpu: hyperflux_vmm::vcpu::VCpu,
    kflux: Option<Arc<KfluxHandle>>,
    wake_flag: Arc<AtomicBool>,
    parked: Arc<AtomicBool>,
    wake_generation: Arc<AtomicU64>,
    kflux_waiter_ready: Arc<AtomicBool>,
    wake_condvar: Arc<(Mutex<()>, Condvar)>,
    thread_shutdown: Arc<AtomicBool>,
    shared_state: SharedStateHolder,
    warmup_reset: Arc<Mutex<Option<(VcpuResetState, u64, u64)>>>,
    tid_tx: std::sync::mpsc::Sender<i32>,
    initial_barrier: Arc<Barrier>,
) {
    let tid = unsafe { libc::syscall(libc::SYS_gettid) } as i32;
    let _ = tid_tx.send(tid);
    drop(tid_tx);

    initial_barrier.wait();

    loop {
        parked.store(true, Ordering::Release);

        let mut core_granted = true;
        if let Some(ref kflux) = kflux {
            let _ready = KfluxWaiterReadyGuard::new(&kflux_waiter_ready);
            match kflux.park() {
                Ok(KfluxParkResult::CoreGranted(_)) => {}
                Ok(KfluxParkResult::ShutdownAbort) | Ok(KfluxParkResult::InterruptedNoGrant) => {
                    if thread_shutdown.load(Ordering::Acquire) {
                        break;
                    }
                    core_granted = false;
                }
                Err(error) => {
                    warn!(tid, error = %error, "persistent kFlux park failed; exiting warm-pool thread");
                    thread_shutdown.store(true, Ordering::Release);
                    break;
                }
            }
        } else {
            let (lock, cvar) = &*wake_condvar;
            let mut guard = lock.lock().unwrap();
            while !wake_flag.load(Ordering::Acquire) && !thread_shutdown.load(Ordering::Acquire) {
                guard = cvar.wait(guard).unwrap();
            }
            if thread_shutdown.load(Ordering::Acquire) {
                break;
            }
            wake_flag.store(false, Ordering::Release);
        }

        let warmup = warmup_reset.lock().unwrap().take();
        if !core_granted && warmup.is_none() {
            // Spurious EINTR (e.g., SIGUSR1 from ManagedVm::nudge_shutdown
            // during normal VM shutdown). Not a pool-level shutdown — retry park
            // immediately. Do NOT report a wake, which would run stale
            // vcpu_thread_main.
            continue;
        }

        parked.store(false, Ordering::Release);
        wake_generation.fetch_add(1, Ordering::AcqRel);

        if thread_shutdown.load(Ordering::Acquire) {
            break;
        }

        // Warmup mode: simple KVM_RUN until HLT.
        // The warmup guest reads one byte per 4KB page (triggering EPT
        // population by KVM) then HLTs. No ControlPlane interaction.
        if let Some((reset_state, entry_point, stack_top)) = warmup {
            if let Err(e) = reset_state.apply(&vcpu, entry_point, stack_top) {
                tracing::warn!(vcpu_id = vcpu.id(), error = %e, "warmup register reset failed");
                continue;
            }

            while !thread_shutdown.load(Ordering::Acquire) {
                match vcpu.run() {
                    Ok(VcpuRunResult::Halt) => break,
                    Ok(_) => continue,
                    Err(e) => {
                        tracing::error!(vcpu_id = vcpu.id(), error = %e, "warmup KVM_RUN error");
                        break;
                    }
                }
            }
            continue;
        }

        // Read shared state populated by boot_warm.
        let state = {
            let guard = shared_state.lock().unwrap();
            guard.as_ref().map(|s| SharedVcpuState {
                shutdown: s.shutdown.clone(),
                ending: s.ending.clone(),
                vm_id: s.vm_id,
                control: s.control.clone(),
                serial_output: s.serial_output.clone(),
                net: s.net.clone(),
                attached_dir: s.attached_dir.clone(),
                kflux: s.kflux.clone(),
                forced_preemption: s.forced_preemption.clone(),
                ready_tx: s.ready_tx.clone(),
                reset_state: s.reset_state.clone(),
                entry_point: s.entry_point,
                vcpu_stack_top: s.vcpu_stack_top,
                explicit_wake_trace: s.explicit_wake_trace.clone(),
                packet_same_core_resume_attempts: s.packet_same_core_resume_attempts.clone(),
                packet_same_core_resume_taken: s.packet_same_core_resume_taken.clone(),
                packet_same_core_resume_missed: s.packet_same_core_resume_missed.clone(),
                packet_same_core_resume_enabled: s.packet_same_core_resume_enabled,
                packet_same_core_resume_tx: s.packet_same_core_resume_tx.clone(),
                kflux_waiter_ready: s.kflux_waiter_ready.clone(),
            })
        };

        match state {
            Some(state) => {
                // Reset vCPU registers to golden state for this boot cycle.
                if let Err(e) =
                    state
                        .reset_state
                        .apply(&vcpu, state.entry_point, state.vcpu_stack_top)
                {
                    warn!(vcpu_id = vcpu.id(), error = %e, "failed to reset vCPU registers");
                    continue;
                }

                let _ = state.ready_tx.send(vcpu.id());

                // RUN: enter KVM_RUN loop. Returns when the VM shuts down.
                ManagedVm::vcpu_thread_main(
                    state.vm_id,
                    &mut vcpu,
                    state.shutdown,
                    state.ending,
                    state.control,
                    state.serial_output,
                    state.net,
                    state.attached_dir,
                    state.kflux,
                    state.forced_preemption,
                    state.explicit_wake_trace,
                    state.packet_same_core_resume_attempts,
                    state.packet_same_core_resume_taken,
                    state.packet_same_core_resume_missed,
                    state.packet_same_core_resume_enabled,
                    state.packet_same_core_resume_tx,
                    state.kflux_waiter_ready,
                );
            }
            None => {
                warn!(
                    vcpu_id = vcpu.id(),
                    "persistent vCPU thread woken with nothing to run"
                );
            }
        }
    }
}

struct KfluxWaiterReadyGuard<'a> {
    ready: &'a AtomicBool,
}

impl<'a> KfluxWaiterReadyGuard<'a> {
    fn new(ready: &'a AtomicBool) -> Self {
        ready.store(true, Ordering::Release);
        Self { ready }
    }
}

impl Drop for KfluxWaiterReadyGuard<'_> {
    fn drop(&mut self) {
        self.ready.store(false, Ordering::Release);
    }
}

/// Build minimal x86_64 machine code that touches one byte per 4KB page
/// from address 0 to `warm_size`, then halts in an infinite loop.
///
/// Each page touch triggers an EPT violation, causing KVM to populate the
/// Extended Page Table entry for that page. After all pages are touched,
/// the guest HLTs in a tight loop (safe for KVM re-entry).
fn build_warmup_guest(warm_size: u64) -> Vec<u8> {
    let num_pages = warm_size / 4096;
    let mut code = Vec::with_capacity(32);

    // xor edi, edi              ; rdi = 0 (start address, zero-extends)
    code.extend_from_slice(&[0x31, 0xFF]);
    // mov rcx, imm64            ; rcx = num_pages
    code.push(0x48); // REX.W
    code.push(0xB9); // MOV r64, imm64 (rcx = B8+1)
    code.extend_from_slice(&num_pages.to_le_bytes());
    // .loop:                     ; offset 12
    //   mov al, [rdi]           ; READ page → EPT fault → KVM maps it
    code.extend_from_slice(&[0x8A, 0x07]);
    //   mov [rdi], al           ; WRITE same byte back → forces real writable page
    //   (after MADV_DONTNEED all bytes are 0; writeback is a no-op for data
    //    but forces the kernel to allocate a real writable page instead of
    //    mapping the shared zero-page read-only, which would cause COW faults
    //    on the next VM boot and destroy the warm-EPT benefit)
    code.extend_from_slice(&[0x88, 0x07]);
    //   add rdi, 0x1000         ; next page
    code.extend_from_slice(&[0x48, 0x81, 0xC7, 0x00, 0x10, 0x00, 0x00]);
    //   dec rcx
    code.extend_from_slice(&[0x48, 0xFF, 0xC9]);
    //   jnz .loop               ; rel8 = -16 (0xF0): target=12, next_ip=28
    code.extend_from_slice(&[0x75, 0xF0]);
    // .halt_loop:                ; offset 28
    //   hlt
    code.push(0xF4);
    //   jmp .halt_loop           ; rel8 = -3 (0xFD): target=28, next_ip=31
    code.extend_from_slice(&[0xEB, 0xFD]);

    code
}

/// A pre-warmed KVM VM shell ready for reuse.
///
/// Contains a live KVM VM with pre-created vCPUs and persistent threads.
/// The VM is never destroyed while in the pool — only reset between uses.
pub struct WarmVmShell {
    /// Persistent vCPU threads, one per vCPU slot (parked when not in use).
    /// Declared before `vm` so that they stop before its guest memory is
    /// unmapped: a dropped shell may still be running its warmup guest.
    pub persistent_threads: Vec<PersistentVcpuThread>,
    /// The KVM VM (alive, never destroyed while in pool).
    pub vm: Vm,
    /// Golden vCPU register state template.
    pub reset_state: VcpuResetState,
    /// Highest memory_size this shell has served (EPT populated up to here).
    pub warm_watermark: u64,
    /// Maximum vCPUs this shell supports (all pre-created).
    pub max_vcpus: usize,
}

impl WarmVmShell {
    /// Populate EPT entries by running a minimal warmup guest on vCPU 0.
    ///
    /// The warmup guest linearly touches one byte per 4KB page up to
    /// `warm_size`, triggering EPT violations that cause KVM to map each
    /// page. After completion, subsequent VM boots on this shell get warm
    /// EPT (~100µs VMRESUME) instead of cold EPT faults.
    ///
    /// The guest runs on `housekeeping_core`, never on a VM core: a VM may own
    /// any of those. Drop the shell on error, because the warmup guest may
    /// still be running in it.
    fn warm_kvm_entry(
        &mut self,
        warm_size: u64,
        housekeeping_core: Option<usize>,
        stop: &AtomicBool,
    ) -> hyperflux_vmm::Result<()> {
        if self.persistent_threads.is_empty() {
            return Err(hyperflux_vmm::Error::InvalidConfig(
                "warm_kvm_entry requires persistent threads".into(),
            ));
        }

        // Write warmup guest code into guest memory at GUEST_CODE_START.
        let warmup_code = build_warmup_guest(warm_size);
        self.vm.load_code(&warmup_code)?;

        let thread = &self.persistent_threads[0];

        // Let it finish parking first. Until then a signal can end its wait,
        // and it would start the warmup on the core its last VM ran on.
        thread.wait_until_ready_to_wake("EPT warmup", stop)?;
        if let Some(core) = housekeeping_core {
            // The next activation pins the thread to its granted core again.
            set_thread_affinity_to_cores(thread.tid, &[core]).map_err(|error| {
                hyperflux_vmm::Error::InvalidConfig(format!(
                    "failed to move the EPT warmup to core {core}: {error}"
                ))
            })?;
        }

        *thread.shared_state.lock().unwrap() = None;

        *thread.warmup_reset.lock().unwrap() = Some((
            self.reset_state.clone(),
            hyperflux_common::GUEST_CODE_START,
            hyperflux_common::STACK_TOP,
        ));

        // Returns once the thread itself acknowledges the wake.
        thread.wake_for_warmup("warm pool EPT pre-warm")?;

        // Do not return the shell to the pool until the thread is actually
        // wakeable again. In kFlux mode that means the kernel parked marker
        // is visible, not just that userspace has re-entered the park loop.
        thread.wait_until_ready_to_wake("EPT warmup", stop)?;

        self.warm_watermark = warm_size;

        debug!(
            warm_size = %format!("{:#x}", warm_size),
            pages = warm_size / 4096,
            "EPT pre-warming complete"
        );

        Ok(())
    }
}

/// Configuration for the warm pool.
pub struct WarmPoolConfig {
    /// Pre-warm specifications: (count, warm_memory_size).
    /// Each entry creates `count` shells warmed to `warm_memory_size`.
    pub pre_warm_specs: Vec<(usize, u64)>,
    /// Max vCPUs per shell. Derived at runtime from the current FluxOS cap.
    pub max_vcpus_per_shell: usize,
    /// Maximum total shells in pool.
    pub max_shells: usize,
}

impl WarmPoolConfig {
    /// Create a default config deriving max_vcpus from available cores and FluxOS support.
    pub fn default_with_cores(num_vm_cores: usize) -> Self {
        let max_vcpus_per_shell = num_vm_cores.min(MAX_SUPPORTED_VCPUS);

        Self {
            pre_warm_specs: vec![
                (2, 32 * 1024 * 1024), // 2 shells warmed to 32MB
                (1, 64 * 1024 * 1024), // 1 shell warmed to 64MB
            ],
            max_vcpus_per_shell,
            max_shells: 8,
        }
    }

    /// Disable warm-pool reuse while leaving the active memory allocation
    /// strategy unchanged.
    pub fn disabled_with_cores(num_vm_cores: usize) -> Self {
        let max_vcpus_per_shell = num_vm_cores.min(MAX_SUPPORTED_VCPUS);

        Self {
            pre_warm_specs: Vec::new(),
            max_vcpus_per_shell,
            max_shells: 0,
        }
    }
}

/// How often to look whether the last system call of a destroyed VM is over.
const SYSTEM_CALL_POLL_INTERVAL: Duration = Duration::from_millis(10);

/// Work for the recycler thread.
enum RecycleJob {
    /// Take the shell out of a stopped VM, free the rest, recycle the shell.
    Retire(OwnedVm),
    /// Clean and re-warm a shell, then hand it back.
    Recycle(OwnedShell),
    /// Free a shell the pool has no room for.
    Discard(OwnedShell),
    /// Block the recycler until the other end is dropped.
    #[cfg(any(test, feature = "testing"))]
    Hold(mpsc::Receiver<()>),
}

/// A shell on its way to or from the recycler thread.
struct OwnedShell(WarmVmShell);

// SAFETY: `WarmVmShell` is not `Send` only because of raw pointers into its own
// guest memory mapping. The shell owns that mapping, no VM uses the shell while
// it is recycled, and its vCPU threads are parked. Moving it through a channel
// moves all access to the receiving thread.
unsafe impl Send for OwnedShell {}

/// A stopped VM on its way to the recycler thread.
struct OwnedVm(Box<ManagedVm>);

// SAFETY: as for `OwnedShell`. `WarmPool::retire` takes only stopped VMs. A vCPU thread
// that is left can run at the same time, as it does while the dataplane has the VM.
unsafe impl Send for OwnedVm {}

/// Thread that cleans up after destroyed VMs.
///
/// Scrubbing and re-warming guest memory takes time that grows with its size,
/// and freeing a KVM VM takes tens of milliseconds. The dataplane thread
/// schedules every VM and forwards their packets, so it only hands stopped VMs
/// over and takes finished shells back.
///
/// A vCPU thread of such a VM can still be in a system call, for example because a disk
/// does not answer. No other thread can end that call. The VM stays here until the call
/// is over, while the recycler goes on with other work.
struct Recycler {
    jobs: Option<mpsc::Sender<RecycleJob>>,
    /// One result per `Retire` or `Recycle` job; `None` if no shell is left.
    done: mpsc::Receiver<Option<OwnedShell>>,
    stop: Arc<AtomicBool>,
    thread: Option<JoinHandle<()>>,
}

impl Recycler {
    fn spawn(host_tsc_khz: HostTscKHz, housekeeping_core: Option<usize>) -> Self {
        let (jobs, job_rx) = mpsc::channel();
        let (done_tx, done) = mpsc::channel();
        let stop = Arc::new(AtomicBool::new(false));
        let thread_stop = stop.clone();
        let thread = std::thread::Builder::new()
            .name("warm-recycler".into())
            .spawn(move || {
                // The creating thread may be pinned to the dataplane core.
                if let Some(core) = housekeeping_core
                    && let Err(error) = set_thread_affinity_to_cores(0, &[core])
                {
                    warn!(%error, core, "cannot place warm pool recycler");
                }
                let retire = |mut vm: Box<ManagedVm>| {
                    let shell = vm.take_warm_shell().map(|(mut shell, served_size)| {
                        shell.warm_watermark = served_size;
                        shell
                    });
                    drop(vm);
                    let shell = shell.and_then(|shell| {
                        recycle_shell(shell, host_tsc_khz, housekeeping_core, &thread_stop)
                    });
                    let _ = done_tx.send(shell.map(OwnedShell));
                };
                let mut in_system_call: Vec<Box<ManagedVm>> = Vec::new();
                loop {
                    let job = if in_system_call.is_empty() {
                        job_rx.recv().map_err(mpsc::RecvTimeoutError::from)
                    } else {
                        job_rx.recv_timeout(SYSTEM_CALL_POLL_INTERVAL)
                    };
                    for mut vm in std::mem::take(&mut in_system_call) {
                        if vm.try_reap_vcpu_threads() {
                            info!(
                                vm_id = vm.id,
                                "the last system call of a destroyed VM is over"
                            );
                            retire(vm);
                        } else {
                            vm.nudge_shutdown();
                            in_system_call.push(vm);
                        }
                    }
                    let job = match job {
                        Ok(job) => job,
                        Err(mpsc::RecvTimeoutError::Timeout) => continue,
                        Err(mpsc::RecvTimeoutError::Disconnected) => break,
                    };
                    match job {
                        RecycleJob::Retire(OwnedVm(mut vm)) => {
                            if vm.try_reap_vcpu_threads() {
                                retire(vm);
                            } else {
                                warn!(
                                    vm_id = vm.id,
                                    "a destroyed VM is still in a system call; its memory stays in \
                                     use until that is over"
                                );
                                in_system_call.push(vm);
                            }
                        }
                        RecycleJob::Recycle(OwnedShell(shell)) => {
                            let shell =
                                recycle_shell(shell, host_tsc_khz, housekeeping_core, &thread_stop);
                            let _ = done_tx.send(shell.map(OwnedShell));
                        }
                        RecycleJob::Discard(shell) => drop(shell),
                        #[cfg(any(test, feature = "testing"))]
                        RecycleJob::Hold(release) => {
                            let _ = release.recv();
                        }
                    }
                }
                // Fluxion ends and does not wait for these. In a process that lives on, their
                // memory is free when the calls are over.
                if !in_system_call.is_empty() {
                    let left: Vec<_> = in_system_call.into_iter().map(OwnedVm).collect();
                    std::thread::spawn(move || drop(left));
                }
            })
            .expect("failed to spawn warm pool recycler thread");
        Self {
            jobs: Some(jobs),
            done,
            stop,
            thread: Some(thread),
        }
    }

    fn send(&self, job: RecycleJob) -> bool {
        self.jobs
            .as_ref()
            .is_some_and(|jobs| jobs.send(job).is_ok())
    }
}

impl Drop for Recycler {
    fn drop(&mut self) {
        // Shells still queued are freed without being cleaned.
        self.stop.store(true, Ordering::Release);
        self.jobs.take();
        if let Some(thread) = self.thread.take() {
            let _ = thread.join();
        }
    }
}

/// Make a used shell safe and fast to reuse. Returns `None` if it was dropped.
fn recycle_shell(
    mut shell: WarmVmShell,
    host_tsc_khz: HostTscKHz,
    housekeeping_core: Option<usize>,
    stop: &AtomicBool,
) -> Option<WarmVmShell> {
    if stop.load(Ordering::Acquire) {
        return None;
    }

    let reset_config = VmConfig {
        num_vcpus: shell.max_vcpus,
        memory_size: shell
            .vm
            .memory()
            .memory_size
            .min(hyperflux_common::MAX_SUPPORTED_MEMORY),
        host_tsc: HostTscSource::Fixed(host_tsc_khz),
        ..VmConfig::default()
    };
    // Full reset is the scrub point for warm reuse. A successful reset is
    // also what lets the next real ELF boot consume the VMM's one-time
    // clean-stack-pool assertion; failure drops the shell instead of
    // returning uncertain guest memory to the pool.
    if let Err(e) = shell.vm.reset(reset_config) {
        warn!(error = %e, "warm pool: failed to reset shell, dropping");
        return None;
    }
    if !shell.persistent_threads.is_empty()
        && let Err(e) = shell.warm_kvm_entry(shell.warm_watermark, housekeeping_core, stop)
    {
        if !stop.load(Ordering::Acquire) {
            warn!(error = %e, "warm pool: EPT re-warm failed, dropping shell");
        }
        return None;
    }
    Some(shell)
}

/// Pool of pre-warmed VM shells with watermark-based allocation.
///
/// Shells are sorted by `warm_watermark` ascending for best-fit allocation.
/// The three-tier cascade minimizes EPT faults on reuse.
pub struct WarmPool {
    /// Shells sorted by warm_watermark ascending.
    shells: Vec<WarmVmShell>,
    /// Maximum shells this pool will hold.
    max_shells: usize,
    /// Maximum vCPUs per shell (all shells have the same capacity).
    max_vcpus_per_shell: usize,
    /// Host TSC frequency for VmConfig creation.
    host_tsc_khz: HostTscKHz,
    kflux: Option<Arc<KfluxHandle>>,
    /// Core for pre-warming and cleaning shells. Never a VM core.
    housekeeping_core: Option<usize>,
    /// Destroyed VMs and shells the recycler has not finished with.
    recycling: usize,
    recycler: Recycler,
}

impl WarmPool {
    /// Create a new warm pool and pre-warm shells per config.
    pub fn new(config: WarmPoolConfig, host_tsc_khz: HostTscKHz) -> Self {
        Self::new_with_kflux(config, host_tsc_khz, None, None)
    }

    pub fn new_with_kflux(
        config: WarmPoolConfig,
        host_tsc_khz: HostTscKHz,
        kflux: Option<Arc<KfluxHandle>>,
        housekeeping_core: Option<usize>,
    ) -> Self {
        let mut pool = Self {
            shells: Vec::with_capacity(config.max_shells),
            max_shells: config.max_shells,
            max_vcpus_per_shell: config.max_vcpus_per_shell,
            host_tsc_khz,
            kflux,
            housekeeping_core,
            recycling: 0,
            recycler: Recycler::spawn(host_tsc_khz, housekeeping_core),
        };

        // Pre-warm shells
        for (count, warm_memory_size) in &config.pre_warm_specs {
            for i in 0..*count {
                match pool.create_shell(*warm_memory_size) {
                    Ok(shell) => {
                        info!(
                            watermark = %format!("{:#x}", warm_memory_size),
                            max_vcpus = config.max_vcpus_per_shell,
                            shell_idx = i,
                            "Pre-warmed VM shell"
                        );
                        pool.insert_sorted(shell);
                    }
                    Err(e) => {
                        warn!(
                            error = %e,
                            watermark = %format!("{:#x}", warm_memory_size),
                            "Failed to pre-warm shell, continuing with fewer"
                        );
                    }
                }
            }
        }

        info!(
            pool_size = pool.shells.len(),
            max_shells = pool.max_shells,
            max_vcpus_per_shell = pool.max_vcpus_per_shell,
            "Warm pool initialized"
        );

        pool
    }

    /// Create a single warm VM shell with max memory virtual mapping.
    fn create_shell(&self, warm_memory_size: u64) -> hyperflux_vmm::Result<WarmVmShell> {
        // Create VM with MAX_SUPPORTED_MEMORY (1GB) virtual mapping.
        // Physical pages are lazily committed via mmap.
        let config = VmConfig {
            num_vcpus: self.max_vcpus_per_shell,
            memory_size: MAX_SUPPORTED_MEMORY,
            host_tsc: HostTscSource::Fixed(self.host_tsc_khz),
            ..VmConfig::default()
        };

        let mut vm = Vm::new(config)?;

        // Set up long mode on vCPU 0 so we can capture the correct sregs
        // (CR0, CR3, CR4, EFER, segment regs). Without this, the vCPU
        // remains in real mode and the golden state would be wrong.
        vm.setup_vcpus(GUEST_CODE_START)?;

        // Capture golden register state from vCPU 0 after long mode setup.
        // All vCPUs share the same sregs (CR0, CR3, CR4, EFER, segment regs).
        let reset_state =
            VcpuResetState::capture(vm.vcpu(0).expect("VM must have at least 1 vCPU"))?;

        // Create persistent thread structs and spawn OS threads.
        // VCpus are moved into thread closures permanently — they survive
        // across VM boot/destroy cycles.
        let mut persistent_threads: Vec<PersistentVcpuThread> = (0..self.max_vcpus_per_shell)
            .map(|_| PersistentVcpuThread::new())
            .collect();

        let initial_barrier: Arc<Barrier> = Arc::new(Barrier::new(self.max_vcpus_per_shell + 1));
        let vcpus = std::mem::take(&mut vm.vcpus);
        let mut tid_receivers = Vec::with_capacity(self.max_vcpus_per_shell);
        for (i, vcpu) in vcpus.into_iter().enumerate() {
            let thread = &persistent_threads[i];
            let wake_flag = thread.wake_flag.clone();
            let parked = thread.parked.clone();
            let wake_generation = thread.wake_generation.clone();
            let kflux_waiter_ready = thread.kflux_waiter_ready.clone();
            let wake_condvar = thread.wake_condvar.clone();
            let thread_shutdown = thread.shutdown.clone();
            let shared_state = thread.shared_state.clone();
            let warmup_reset = thread.warmup_reset.clone();
            let kflux = self.kflux.clone();
            let (tid_tx, tid_rx) = std::sync::mpsc::channel::<i32>();
            let initial_barrier = initial_barrier.clone();
            tid_receivers.push(tid_rx);

            let handle = std::thread::Builder::new()
                .name(format!("warm-vcpu-{i}"))
                .spawn(move || {
                    persistent_vcpu_loop(
                        vcpu,
                        kflux,
                        wake_flag,
                        parked,
                        wake_generation,
                        kflux_waiter_ready,
                        wake_condvar,
                        thread_shutdown,
                        shared_state,
                        warmup_reset,
                        tid_tx,
                        initial_barrier,
                    );
                })
                .expect("failed to spawn persistent vCPU thread");

            persistent_threads[i].handle = Some(handle);
        }

        for (i, tid_rx) in tid_receivers.into_iter().enumerate() {
            persistent_threads[i].tid = tid_rx.recv().map_err(|e| {
                hyperflux_vmm::Error::InvalidConfig(format!(
                    "failed to collect persistent vCPU thread tid for slot {i}: {e}"
                ))
            })?;
        }
        initial_barrier.wait();

        for thread in &mut persistent_threads {
            thread.kflux = self.kflux.clone();
        }

        let mut shell = WarmVmShell {
            vm,
            reset_state,
            warm_watermark: 0, // updated by warm_kvm_entry
            persistent_threads,
            max_vcpus: self.max_vcpus_per_shell,
        };

        // Populate EPT entries by running a minimal guest that touches
        // every page up to warm_memory_size. This converts cold EPT faults
        // (~6.4ms) into warm VMRESUME (~100µs) for the first real boot.
        shell.warm_kvm_entry(
            warm_memory_size,
            self.housekeeping_core,
            &AtomicBool::new(false),
        )?;

        Ok(shell)
    }

    /// Acquire a warm shell using the three-tier cascade.
    ///
    /// - **Tier 1**: Smallest watermark >= requested_size (zero additional EPT faults)
    /// - **Tier 2**: Largest watermark < requested_size (partial EPT coverage)
    /// - **Tier 3**: Returns None — caller must create a cold VM
    ///
    /// A shell that is still being recycled is not available, and this does not
    /// wait for it.
    pub fn acquire(&mut self, requested_size: u64, requested_vcpus: usize) -> Option<WarmVmShell> {
        self.collect_recycled();
        if self.shells.is_empty() {
            return None;
        }

        // Tier 1: smallest watermark >= requested_size (best-fit)
        // Shells are sorted ascending by watermark, so find the first >= requested.
        if let Some(idx) = self.shells.iter().position(|s| {
            s.warm_watermark >= requested_size
                && requested_size <= s.vm.memory().memory_size
                && requested_vcpus <= s.max_vcpus
        }) {
            debug!(
                tier = 1,
                watermark = %format!("{:#x}", self.shells[idx].warm_watermark),
                requested = %format!("{:#x}", requested_size),
                requested_vcpus,
                shell_max_vcpus = self.shells[idx].max_vcpus,
                "Warm pool hit: exact or over-provisioned shell"
            );
            return Some(self.shells.remove(idx));
        }

        // Tier 2: largest watermark < requested_size
        // All shells have watermark < requested (otherwise Tier 1 would have matched).
        // Take the last one (highest watermark) for maximum EPT coverage.
        if let Some(idx) = self.shells.iter().rposition(|s| {
            requested_size <= s.vm.memory().memory_size && requested_vcpus <= s.max_vcpus
        }) {
            debug!(
                tier = 2,
                watermark = %format!("{:#x}", self.shells[idx].warm_watermark),
                requested = %format!("{:#x}", requested_size),
                requested_vcpus,
                shell_max_vcpus = self.shells[idx].max_vcpus,
                "Warm pool partial hit: largest available shell"
            );
            return Some(self.shells.remove(idx));
        }

        // Tier 3: pool empty
        None
    }

    /// Clean up a VM that has stopped and needs no core any more.
    ///
    /// The recycler thread frees the VM, once no vCPU thread is left in a system call. If
    /// the VM came from the pool, its shell becomes available again once it is scrubbed and
    /// re-warmed.
    pub fn retire(&mut self, vm: ManagedVm) {
        assert_eq!(vm.status, VmStatus::Stopped, "only a stopped VM can retire");
        if self
            .recycler
            .send(RecycleJob::Retire(OwnedVm(Box::new(vm))))
        {
            self.recycling += 1;
        } else {
            warn!("warm pool recycler is gone, freed the VM in place");
        }
    }

    /// Return a shell to the pool.
    ///
    /// Updates the watermark and hands the shell to the recycler thread, which
    /// scrubs and re-warms it. It becomes available again only after that.
    pub fn release(&mut self, mut shell: WarmVmShell, served_size: u64) {
        // Watermark monotonically increases
        shell.warm_watermark = shell.warm_watermark.max(served_size);
        if self.recycler.send(RecycleJob::Recycle(OwnedShell(shell))) {
            self.recycling += 1;
        } else {
            warn!("warm pool recycler is gone, dropped a shell");
        }
    }

    /// Take back the shells the recycler has finished, without waiting.
    pub fn collect_recycled(&mut self) {
        while let Ok(result) = self.recycler.done.try_recv() {
            self.finish_recycle(result);
        }
    }

    /// Wait until the recycler has finished with everything handed to it.
    ///
    /// This can take seconds. Never call it on a running dataplane.
    pub fn wait_for_recycling(&mut self) {
        while self.recycling > 0 {
            let Ok(result) = self.recycler.done.recv() else {
                warn!("warm pool recycler is gone, lost the shells it held");
                self.recycling = 0;
                return;
            };
            self.finish_recycle(result);
        }
    }

    /// Keep the recycler from starting on new work until the returned sender
    /// is dropped.
    #[cfg(any(test, feature = "testing"))]
    #[doc(hidden)]
    pub fn test_hold_recycler(&self) -> mpsc::Sender<()> {
        let (release, held) = mpsc::channel();
        assert!(self.recycler.send(RecycleJob::Hold(held)));
        release
    }

    fn finish_recycle(&mut self, result: Option<OwnedShell>) {
        self.recycling -= 1;
        if let Some(OwnedShell(shell)) = result {
            self.insert_or_evict(shell);
        }
    }

    /// Insert a clean shell sorted. If the pool is full, evict the
    /// lowest-watermark shell (high-watermark shells serve a wider range).
    fn insert_or_evict(&mut self, shell: WarmVmShell) {
        // Evict lowest-watermark shell if at capacity
        if self.shells.len() >= self.max_shells
            && let Some(min_idx) = self
                .shells
                .iter()
                .enumerate()
                .min_by_key(|(_, s)| s.warm_watermark)
                .map(|(i, _)| i)
        {
            // Only evict if the returning shell has a higher watermark
            if shell.warm_watermark > self.shells[min_idx].warm_watermark {
                debug!(
                    evicted_watermark = %format!("{:#x}", self.shells[min_idx].warm_watermark),
                    new_watermark = %format!("{:#x}", shell.warm_watermark),
                    "Evicting lowest-watermark shell to make room"
                );
                let evicted = self.shells.remove(min_idx);
                self.recycler.send(RecycleJob::Discard(OwnedShell(evicted)));
            } else {
                // Returning shell has lower watermark than everything in pool; drop it
                debug!(
                    dropped_watermark = %format!("{:#x}", shell.warm_watermark),
                    "Dropping returned shell (pool full, lower watermark)"
                );
                self.recycler.send(RecycleJob::Discard(OwnedShell(shell)));
                return;
            }
        }

        self.insert_sorted(shell);
    }

    /// Insert a shell into the pool maintaining watermark-ascending sort order.
    fn insert_sorted(&mut self, shell: WarmVmShell) {
        let pos = self
            .shells
            .binary_search_by_key(&shell.warm_watermark, |s| s.warm_watermark)
            .unwrap_or_else(|pos| pos);
        self.shells.insert(pos, shell);
    }

    /// Number of destroyed VMs and shells still being cleaned up.
    pub fn recycling(&self) -> usize {
        self.recycling
    }

    /// Number of shells currently in the pool.
    pub fn len(&self) -> usize {
        self.shells.len()
    }

    /// Whether the pool has no shells.
    pub fn is_empty(&self) -> bool {
        self.shells.is_empty()
    }

    /// Whether warm-pool reuse is enabled for this process.
    pub fn is_enabled(&self) -> bool {
        self.max_shells > 0
    }

    /// Maximum vCPUs per shell.
    pub fn max_vcpus_per_shell(&self) -> usize {
        self.max_vcpus_per_shell
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Test Tier 1: smallest sufficient watermark selected.
    #[test]
    fn test_tier1_smallest_sufficient_watermark() {
        let mut pool = mock_pool_with_watermarks(&[32 * MB, 64 * MB, 128 * MB]);
        let shell = pool.acquire(32 * MB, 1).expect("should get Tier 1 hit");
        assert_eq!(shell.warm_watermark, 32 * MB);
        // 64MB and 128MB shells preserved for larger requests
        assert_eq!(pool.len(), 2);
    }

    /// Test Tier 1 picks smallest >= requested, not exact match.
    #[test]
    fn test_tier1_picks_smallest_over_provisioned() {
        let mut pool = mock_pool_with_watermarks(&[64 * MB, 128 * MB]);
        let shell = pool.acquire(50 * MB, 1).expect("should get Tier 1 hit");
        assert_eq!(shell.warm_watermark, 64 * MB);
    }

    /// Test Tier 2: largest watermark fallback when no sufficient match.
    #[test]
    fn test_tier2_largest_watermark_fallback() {
        let mut pool = mock_pool_with_watermarks(&[32 * MB, 64 * MB]);
        let shell = pool.acquire(128 * MB, 1).expect("should get Tier 2 hit");
        assert_eq!(shell.warm_watermark, 64 * MB);
    }

    /// Test Tier 3: empty pool returns None.
    #[test]
    fn test_tier3_cold_fallback() {
        let mut pool = mock_pool_with_watermarks(&[]);
        assert!(pool.acquire(32 * MB, 1).is_none());
    }

    #[test]
    fn test_acquire_rejects_shell_with_insufficient_vcpu_capacity() {
        let mut pool = mock_pool_with_watermarks(&[64 * MB]);
        assert!(pool.acquire(32 * MB, 2).is_none());
        assert_eq!(pool.len(), 1, "undersized shell must remain available");
    }

    /// Watermark monotonically increases on release.
    #[test]
    fn test_watermark_monotonically_increases() {
        let mut pool = mock_pool_with_watermarks(&[]);
        let shell = mock_shell(32 * MB);
        pool.release(shell, 64 * MB);
        pool.wait_for_recycling();
        assert_eq!(pool.shells[0].warm_watermark, 64 * MB);

        let shell = pool.acquire(32 * MB, 1).unwrap();
        assert_eq!(shell.warm_watermark, 64 * MB);
        // Release with smaller served_size — watermark stays at 64MB
        pool.release(shell, 32 * MB);
        pool.wait_for_recycling();
        assert_eq!(pool.shells[0].warm_watermark, 64 * MB);
    }

    /// Full pool evicts lowest watermark shell.
    #[test]
    fn test_overflow_evicts_lowest_watermark() {
        let mut pool = mock_pool_with_watermarks(&[32 * MB, 64 * MB]);
        pool.max_shells = 2;
        let shell = mock_shell(128 * MB);
        pool.release(shell, 128 * MB);
        pool.wait_for_recycling();
        // Should have evicted 32MB, kept 64MB and 128MB
        assert_eq!(pool.len(), 2);
        assert_eq!(pool.shells[0].warm_watermark, 64 * MB);
        assert_eq!(pool.shells[1].warm_watermark, 128 * MB);
    }

    /// Pool stays sorted after multiple releases.
    #[test]
    fn test_pool_sorted_after_releases() {
        let mut pool = mock_pool_with_watermarks(&[]);
        pool.release(mock_shell(64 * MB), 64 * MB);
        pool.release(mock_shell(32 * MB), 32 * MB);
        pool.release(mock_shell(128 * MB), 128 * MB);
        pool.wait_for_recycling();
        let watermarks: Vec<u64> = pool.shells.iter().map(|s| s.warm_watermark).collect();
        assert_eq!(watermarks, vec![32 * MB, 64 * MB, 128 * MB]);
    }

    // ── Test helpers ──

    const MB: u64 = 1024 * 1024;
    const TEST_TSC_KHZ: u64 = 1_000_000; // deterministic fixture frequency

    fn mock_shell(watermark: u64) -> WarmVmShell {
        // Create a minimal real VM for testing
        let config = VmConfig {
            num_vcpus: 1,
            memory_size: 256 * MB,
            host_tsc: HostTscSource::Fixed(HostTscKHz::new(TEST_TSC_KHZ).unwrap()),
            ..VmConfig::default()
        };
        let vm = Vm::new(config).expect("failed to create test VM");
        let reset_state =
            VcpuResetState::capture(vm.vcpu(0).unwrap()).expect("failed to capture reset state");

        WarmVmShell {
            vm,
            reset_state,
            warm_watermark: watermark,
            persistent_threads: Vec::new(),
            max_vcpus: 1,
        }
    }

    fn mock_pool_with_watermarks(watermarks: &[u64]) -> WarmPool {
        let mut pool = WarmPool {
            shells: Vec::new(),
            max_shells: 8,
            max_vcpus_per_shell: 1,
            host_tsc_khz: HostTscKHz::new(TEST_TSC_KHZ).unwrap(),
            kflux: None,
            housekeeping_core: None,
            recycling: 0,
            recycler: Recycler::spawn(HostTscKHz::new(TEST_TSC_KHZ).unwrap(), None),
        };
        for &wm in watermarks {
            pool.insert_sorted(mock_shell(wm));
        }
        pool
    }

    #[test]
    fn test_retry_until_generation_changes_retries_until_nudge_advances() {
        let generation = AtomicU64::new(0);
        let attempts = std::sync::atomic::AtomicUsize::new(0);

        retry_until_generation_changes(
            &generation,
            0,
            Duration::ZERO,
            Duration::from_millis(1),
            "test wake retry",
            || {
                let attempt = attempts.fetch_add(1, Ordering::AcqRel) + 1;
                if attempt == 3 {
                    generation.store(1, Ordering::Release);
                }
                Ok(())
            },
        )
        .expect("generation should advance after a bounded number of nudges");

        assert_eq!(
            attempts.load(Ordering::Acquire),
            3,
            "helper should stop nudging once the thread-owned generation advances"
        );
    }

    #[test]
    fn test_retry_until_generation_changes_times_out_if_generation_stays_stale() {
        let generation = AtomicU64::new(0);
        let attempts = std::sync::atomic::AtomicUsize::new(0);

        let error = retry_until_generation_changes(
            &generation,
            0,
            Duration::ZERO,
            Duration::ZERO,
            "test timeout",
            || {
                attempts.fetch_add(1, Ordering::AcqRel);
                Ok(())
            },
        )
        .expect_err("helper should fail closed if the thread never acknowledges wake");

        assert!(
            matches!(error, hyperflux_vmm::Error::InvalidConfig(_)),
            "timeout should surface as InvalidConfig, got {error:?}"
        );
        assert_eq!(
            attempts.load(Ordering::Acquire),
            1,
            "helper should at least issue the first wake attempt before timing out"
        );
    }

    #[test]
    fn test_warmup_guest_code_structure() {
        let num_pages: u64 = 8192; // 32MB / 4KB
        let code = build_warmup_guest(num_pages * 4096);

        // Expected structure:
        // [0..2]   xor edi, edi          → 31 FF
        // [2..12]  mov rcx, imm64        → 48 B9 <8 bytes le>
        // [12..14] mov al, [rdi]         → 8A 07       (READ page)
        // [14..16] mov [rdi], al         → 88 07       (WRITE back)
        // [16..23] add rdi, 0x1000       → 48 81 C7 00 10 00 00
        // [23..26] dec rcx               → 48 FF C9
        // [26..28] jnz .loop (offset 12) → 75 F0       (rel8 = -16)
        // [28]     hlt                   → F4
        // [29..31] jmp .halt_loop        → EB FD       (rel8 = -3)

        assert_eq!(code.len(), 31, "warmup guest should be 31 bytes");

        // xor edi, edi
        assert_eq!(&code[0..2], &[0x31, 0xFF], "xor edi, edi");

        // mov rcx, imm64
        assert_eq!(&code[2..4], &[0x48, 0xB9], "REX.W + MOV rcx opcode");
        let loaded_pages = u64::from_le_bytes(code[4..12].try_into().unwrap());
        assert_eq!(loaded_pages, num_pages, "num_pages immediate");

        // mov al, [rdi] (read)
        assert_eq!(&code[12..14], &[0x8A, 0x07], "mov al, [rdi]");

        // mov [rdi], al (writeback)
        assert_eq!(&code[14..16], &[0x88, 0x07], "mov [rdi], al");

        // add rdi, 0x1000
        assert_eq!(
            &code[16..23],
            &[0x48, 0x81, 0xC7, 0x00, 0x10, 0x00, 0x00],
            "add rdi, 0x1000"
        );

        // dec rcx
        assert_eq!(&code[23..26], &[0x48, 0xFF, 0xC9], "dec rcx");

        // jnz .loop (rel8 back to offset 12; from offset 28, rel8 = 12-28 = -16 = 0xF0)
        assert_eq!(&code[26..28], &[0x75, 0xF0], "jnz .loop");

        // hlt
        assert_eq!(code[28], 0xF4, "hlt");

        // jmp .halt_loop (rel8 = -3)
        assert_eq!(&code[29..31], &[0xEB, 0xFD], "jmp .halt_loop");
    }

    #[test]
    fn test_warmup_guest_various_sizes() {
        // 4KB = 1 page
        let code_4k = build_warmup_guest(4096);
        let pages_4k = u64::from_le_bytes(code_4k[4..12].try_into().unwrap());
        assert_eq!(pages_4k, 1);

        // 1MB = 256 pages
        let code_1m = build_warmup_guest(1024 * 1024);
        let pages_1m = u64::from_le_bytes(code_1m[4..12].try_into().unwrap());
        assert_eq!(pages_1m, 256);

        // 1GB = 262144 pages
        let code_1g = build_warmup_guest(1024 * 1024 * 1024);
        let pages_1g = u64::from_le_bytes(code_1g[4..12].try_into().unwrap());
        assert_eq!(pages_1g, 262144);

        // All should produce the same length code (only immediate differs).
        assert_eq!(code_4k.len(), code_1m.len());
        assert_eq!(code_1m.len(), code_1g.len());
    }
}
