//! Managed VM wrapper.
//!
//! Wraps a `Vm` instance with the additional state the dataplane needs for
//! orchestration: vCPU thread IDs, priority class, and lifecycle tracking.

use std::fs;
use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::thread::JoinHandle;

use hyperflux_vmm::control::ControlPlane;
use hyperflux_vmm::kflux::KfluxHandle;
use hyperflux_vmm::orchestrator::VmPriorityClass;
use hyperflux_vmm::vcpu::VcpuRunResult;
use hyperflux_vmm::vm::{Vm, VmConfig};
use tracing::{debug, error, info};

use hyperflux_common::{CONTROL_PLANE_BASE, CONTROL_PORT};

/// Serial port for output.
const SERIAL_PORT: u16 = 0x3F8;

/// Unique identifier for a managed VM.
pub type VmId = usize;

/// Status of a managed VM.
#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize)]
#[serde(rename_all = "snake_case")]
pub enum VmStatus {
    /// VM is created but not yet booted.
    Created,
    /// VM is running (vCPU threads active).
    Running,
    /// VM hit a host-detected fault and has been quarantined.
    Faulted,
    /// VM has stopped.
    Stopped,
}

/// Host-detected fault details for API responses and operator debugging.
#[derive(Debug, Clone, serde::Serialize)]
pub struct VmFaultInfo {
    pub kind: &'static str,
    pub message: String,
    pub vcpu_id: usize,
    pub preferred_core: usize,
    pub retry_count: u32,
}

/// Runtime info about a managed VM, serializable for API responses.
#[derive(Debug, Clone, serde::Serialize)]
pub struct VmInfo {
    pub id: VmId,
    pub status: VmStatus,
    pub priority: VmPriorityClass,
    pub num_vcpus: usize,
    pub memory_mb: usize,
    pub elf_path: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub fault: Option<VmFaultInfo>,
}

/// A VM managed by the Fluxion dataplane.
///
/// # Safety invariant (field ordering)
///
/// `control` holds a `ControlPlane` whose internal `control_region` pointer
/// points into `vm.memory`. Rust drops fields in declaration order, so `vm`
/// (and its `MemoryRegion`) must be declared **before** `control` to ensure
/// it outlives it. **Do not reorder these fields.**
pub struct ManagedVm {
    pub id: VmId,
    pub vm: Vm,
    /// Lock-free control plane. All methods take `&self` — no Mutex needed.
    pub control: Arc<ControlPlane>,
    pub config: VmConfig,
    pub status: VmStatus,
    pub elf_path: Option<String>,
    /// TIDs of vCPU host threads (populated after boot).
    pub vcpu_tids: Vec<i32>,
    /// Static host-side priority class for orchestrator decisions.
    pub priority: VmPriorityClass,
    pub fault: Option<VmFaultInfo>,
    /// Shared shutdown flag for vCPU threads.
    shutdown: Arc<AtomicBool>,
    /// Handles to vCPU threads (populated after boot).
    vcpu_handles: Vec<JoinHandle<()>>,
    /// Serial output collected from the VM.
    pub serial_output: Arc<std::sync::Mutex<Vec<u8>>>,
    /// kFlux handle for vCPU parking (None if kernel module not loaded).
    kflux: Option<Arc<KfluxHandle>>,
}

impl ManagedVm {
    /// Create a new managed VM (not yet booted).
    pub fn new(id: VmId, config: VmConfig) -> hyperflux_vmm::Result<Self> {
        Self::new_with_priority(id, config, VmPriorityClass::BestEffort)
    }

    /// Create a new managed VM (not yet booted) with an explicit priority class.
    pub fn new_with_priority(
        id: VmId,
        config: VmConfig,
        priority: VmPriorityClass,
    ) -> hyperflux_vmm::Result<Self> {
        let vm = Vm::new(config.clone())?;
        let control = Arc::new(ControlPlane::empty());

        Ok(Self {
            id,
            vm,
            control,
            config,
            status: VmStatus::Created,
            elf_path: None,
            vcpu_tids: Vec::new(),
            priority,
            fault: None,
            shutdown: Arc::new(AtomicBool::new(false)),
            vcpu_handles: Vec::new(),
            serial_output: Arc::new(std::sync::Mutex::new(Vec::new())),
            kflux: None,
        })
    }

    /// Load an ELF binary and boot the VM.
    ///
    /// This spawns vCPU threads and records their TIDs. The threads run
    /// independently; the dataplane polls their metrics via shared memory.
    pub fn boot(
        &mut self,
        elf_path: &Path,
        kflux: Option<Arc<KfluxHandle>>,
    ) -> hyperflux_vmm::Result<()> {
        self.boot_with_initial_active_vcpus(elf_path, kflux, &[])
    }

    fn boot_with_initial_active_vcpus(
        &mut self,
        elf_path: &Path,
        kflux: Option<Arc<KfluxHandle>>,
        active_vcpus: &[(usize, usize)],
    ) -> hyperflux_vmm::Result<()> {
        // Read the ELF file
        let elf_bytes = fs::read(elf_path).map_err(|e| {
            hyperflux_vmm::Error::InvalidConfig(format!(
                "Failed to read ELF at {}: {e}",
                elf_path.display()
            ))
        })?;

        // Load ELF into VM memory
        let loaded = self.vm.load_elf(&elf_bytes)?;
        self.elf_path = Some(elf_path.to_string_lossy().into_owned());

        // Setup vCPUs with the entry point
        self.vm.setup_vcpus(loaded.entry_point)?;

        // Extract control plane for shared access.
        //
        // SAFETY: The ControlPlane's `control_region` pointer points into
        // `self.vm.memory`. This is safe because `self.vm` (and its
        // MemoryRegion) lives for the lifetime of this ManagedVm, and
        // field drop order ensures `vm` outlives `control` (see struct doc).
        let vm_control = std::mem::replace(&mut self.vm.control, ControlPlane::empty());
        self.control = Arc::new(vm_control);
        self.kflux = kflux;
        for &(vcpu_id, core_id) in active_vcpus {
            self.control.activate_on_core(vcpu_id, core_id);
        }

        // Spawn vCPU threads
        self.spawn_vcpu_threads()?;

        self.status = VmStatus::Running;
        info!(vm_id = self.id, "VM booted successfully");

        Ok(())
    }

    #[cfg(test)]
    pub(crate) fn boot_with_active_vcpus(
        &mut self,
        elf_path: &Path,
        kflux: Option<Arc<KfluxHandle>>,
        active_vcpus: &[(usize, usize)],
    ) -> hyperflux_vmm::Result<()> {
        self.boot_with_initial_active_vcpus(elf_path, kflux, active_vcpus)
    }

    /// Spawn a thread per vCPU, mirroring the existing `Vm::run()` pattern
    /// but without blocking — threads run detached and report via shared state.
    fn spawn_vcpu_threads(&mut self) -> hyperflux_vmm::Result<()> {
        let mut vcpus = std::mem::take(&mut self.vm.vcpus);
        let num_vcpus = vcpus.len();

        // Shared state across all vCPU threads
        let shutdown = self.shutdown.clone();
        let control = self.control.clone();
        let serial_output = self.serial_output.clone();
        let kflux = self.kflux.clone();

        // Collect TIDs via a channel
        let (tid_tx, tid_rx) = std::sync::mpsc::channel();

        for vcpu in vcpus.drain(..) {
            let shutdown = shutdown.clone();
            let control = control.clone();
            let serial_output = serial_output.clone();
            let kflux = kflux.clone();
            let tid_tx = tid_tx.clone();

            let handle = std::thread::Builder::new()
                .name(format!("vcpu-{}-{}", self.id, vcpu.id()))
                .spawn(move || {
                    // Record this thread's TID
                    let tid = unsafe { libc::syscall(libc::SYS_gettid) } as i32;
                    let _ = tid_tx.send((vcpu.id(), tid));

                    Self::vcpu_thread_main(vcpu, shutdown, control, serial_output, kflux);
                })
                .map_err(|e| {
                    hyperflux_vmm::Error::InvalidConfig(format!("Failed to spawn vCPU thread: {e}"))
                })?;

            self.vcpu_handles.push(handle);
        }

        // Collect all TIDs
        drop(tid_tx);
        self.vcpu_tids = vec![0i32; num_vcpus];
        for _ in 0..num_vcpus {
            let (vcpu_id, tid) = tid_rx.recv().map_err(|e| {
                hyperflux_vmm::Error::InvalidConfig(format!(
                    "Failed to collect vCPU thread id during boot: {e}"
                ))
            })?;
            if vcpu_id < self.vcpu_tids.len() {
                self.vcpu_tids[vcpu_id] = tid;
            }
        }

        debug!(
            vm_id = self.id,
            tids = ?self.vcpu_tids,
            "vCPU threads spawned"
        );

        Ok(())
    }

    /// Main loop for a single vCPU thread.
    ///
    /// This is essentially `Vm::run()`'s inner loop extracted into a function
    /// that can run independently within the Fluxion process.
    ///
    /// The `control` parameter is `Arc<ControlPlane>` — all methods are `&self`,
    /// so no Mutex is needed for vCPU threads to report status changes.
    fn vcpu_thread_main(
        mut vcpu: hyperflux_vmm::vcpu::VCpu,
        shutdown: Arc<AtomicBool>,
        control: Arc<ControlPlane>,
        serial_output: Arc<std::sync::Mutex<Vec<u8>>>,
        kflux: Option<Arc<KfluxHandle>>,
    ) {
        let vcpu_id = vcpu.id();
        loop {
            if shutdown.load(Ordering::Acquire) {
                break;
            }

            match vcpu.run() {
                Ok(VcpuRunResult::Halt) => {
                    if let Some(observed_seq) = control
                        .should_wait_for_wake(vcpu_id)
                        .then(|| control.wake_completion_seq(vcpu_id))
                    {
                        // FluxOS writes status (IO VMExit) then HLTs (Halt VMExit)
                        // in separate operations. Carry the wait boundary across
                        // both exits so staged wakes cannot release the vCPU
                        // before the host publishes completion.
                        if Self::wait_for_explicit_wake(
                            vcpu_id,
                            observed_seq,
                            &shutdown,
                            &control,
                            kflux.as_ref(),
                        ) {
                            continue;
                        }
                    }

                    if shutdown.load(Ordering::Acquire) {
                        break;
                    }

                    // Managed VMs are long-lived FluxOS guests. A plain HLT on
                    // any vCPU, including the BSP, is typically an idle / yield
                    // boundary rather than a VM-lifetime exit signal, so re-enter
                    // KVM unless shutdown has been requested.
                }
                Ok(VcpuRunResult::IoOut { port, data }) => {
                    if port == SERIAL_PORT {
                        let mut output = serial_output.lock().unwrap();
                        output.extend_from_slice(&data);
                    } else if port == CONTROL_PORT && data.len() >= 2 {
                        let value = u16::from_le_bytes([data[0], data[1]]);
                        let guest_vcpu_id = (value >> 8) as usize;
                        let status = (value & 0xFF) as u8;
                        let observed_seq = control.wake_completion_seq(guest_vcpu_id);
                        let guest_status = hyperflux_common::ControlStatus::from(status);
                        debug!(vcpu_id, guest_vcpu_id, status, "Control port IO");
                        // Lock-free: handle_io_status takes &self
                        control.handle_io_status(guest_vcpu_id, status);

                        // Park bridge: if this vCPU just signaled Yield/ParkAck,
                        // wait for the host to complete an explicit wake path
                        // before allowing guest progress to resume.
                        if guest_vcpu_id == vcpu_id
                            && control.should_wait_for_wake(vcpu_id)
                            && matches!(
                                guest_status,
                                hyperflux_common::ControlStatus::Yield
                                    | hyperflux_common::ControlStatus::ParkAck
                                    | hyperflux_common::ControlStatus::Parked
                            )
                        {
                            let _ = Self::wait_for_explicit_wake(
                                vcpu_id,
                                observed_seq,
                                &shutdown,
                                &control,
                                kflux.as_ref(),
                            );
                        }
                    }
                }
                Ok(VcpuRunResult::MmioWrite { addr, data }) => {
                    if addr >= CONTROL_PLANE_BASE {
                        // Lock-free: handle_mmio_write takes &self
                        control.handle_mmio_write(addr, &data);
                    }
                }
                Ok(VcpuRunResult::MmioRead { addr }) => {
                    if addr >= CONTROL_PLANE_BASE {
                        let _ = control.handle_mmio_read(addr);
                    }
                }
                Ok(VcpuRunResult::Shutdown) => {
                    shutdown.store(true, Ordering::Release);
                    break;
                }
                Ok(
                    VcpuRunResult::Interrupted
                    | VcpuRunResult::Retry
                    | VcpuRunResult::IoIn { .. }
                    | VcpuRunResult::Unknown(_),
                ) => {}
                Err(e) => {
                    error!(vcpu_id, error = %e, "vCPU error");
                    shutdown.store(true, Ordering::Release);
                    break;
                }
            }
        }
    }

    fn wait_for_explicit_wake(
        vcpu_id: usize,
        observed_seq: u64,
        shutdown: &Arc<AtomicBool>,
        control: &Arc<ControlPlane>,
        kflux: Option<&Arc<KfluxHandle>>,
    ) -> bool {
        if let Some(kflux) = kflux {
            loop {
                match kflux.park() {
                    Ok(_) => return true,
                    Err(_) => {
                        if shutdown.load(Ordering::Acquire) {
                            return false;
                        }
                    }
                }
            }
        }

        control.wait_for_wake_completion(vcpu_id, observed_seq, || shutdown.load(Ordering::Acquire))
    }

    /// Check if the VM is still running.
    pub fn is_running(&self) -> bool {
        self.status == VmStatus::Running && !self.shutdown.load(Ordering::Acquire)
    }

    pub fn retains_assigned_cores(&self) -> bool {
        self.status == VmStatus::Running
            || (self.status == VmStatus::Faulted && !self.vcpu_handles.is_empty())
    }

    fn signal_vcpu_threads(&self) {
        for &tid in &self.vcpu_tids {
            if tid > 0 {
                unsafe {
                    libc::syscall(libc::SYS_tgkill, libc::getpid(), tid, libc::SIGUSR1);
                }
            }
        }
    }

    /// Request shutdown of all vCPU threads.
    pub fn request_shutdown(&mut self) {
        self.shutdown.store(true, Ordering::Release);
    }

    fn join_vcpu_threads(&mut self) {
        for handle in self.vcpu_handles.drain(..) {
            let _ = handle.join();
        }
    }

    pub fn try_reap_vcpu_threads(&mut self) -> bool {
        if self
            .vcpu_handles
            .iter()
            .all(std::thread::JoinHandle::is_finished)
        {
            self.join_vcpu_threads();
            return true;
        }
        false
    }

    /// Start fault shutdown without blocking the dataplane thread on joins.
    pub fn quarantine(&mut self) {
        self.request_shutdown();
        self.signal_vcpu_threads();
        info!(vm_id = self.id, "VM entered fault shutdown");
    }

    pub fn mark_faulted(&mut self, fault: VmFaultInfo) {
        self.fault = Some(fault);
        self.status = VmStatus::Faulted;
    }

    /// Wait for all vCPU threads to exit and clean up.
    pub fn wait_shutdown(&mut self) {
        self.request_shutdown();
        // Send SIGUSR1 to each vCPU thread to force a VMExit from KVM_RUN.
        // Without this, threads blocked in KVM_RUN won't see the shutdown
        // flag until the next naturally occurring VMExit (which may never
        // happen if the guest is in a HLT loop on a non-BSP vCPU).
        //
        // SIGUSR1 triggers EINTR on the KVM_RUN ioctl, which our vCPU
        // loop handles as VcpuRunResult::Interrupted and re-checks shutdown.
        self.signal_vcpu_threads();
        self.join_vcpu_threads();
        self.status = VmStatus::Stopped;
        info!(vm_id = self.id, "VM stopped");
    }

    /// Get a snapshot of VM info for API responses.
    pub fn info(&self) -> VmInfo {
        VmInfo {
            id: self.id,
            status: if self.status == VmStatus::Faulted {
                VmStatus::Faulted
            } else if self.is_running() {
                VmStatus::Running
            } else if self.status == VmStatus::Created {
                VmStatus::Created
            } else {
                VmStatus::Stopped
            },
            priority: self.priority,
            num_vcpus: self.config.num_vcpus,
            memory_mb: (self.config.memory_size / (1024 * 1024)) as usize,
            elf_path: self.elf_path.clone(),
            fault: self.fault.clone(),
        }
    }

    #[cfg(test)]
    pub(crate) fn test_push_vcpu_handle(&mut self, handle: JoinHandle<()>) {
        self.vcpu_handles.push(handle);
    }
}

impl Drop for ManagedVm {
    fn drop(&mut self) {
        if matches!(self.status, VmStatus::Running | VmStatus::Faulted) {
            self.wait_shutdown();
        }
    }
}
