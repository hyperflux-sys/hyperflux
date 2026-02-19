//! Dataplane: the Caladan-style orchestrator polling loop.
//!
//! Runs on a dedicated core, busy-polling VM metrics from shared memory
//! and actuating core reallocation decisions via kFlux or sched_setaffinity.
//!
//! Architecture mirrors Caladan's `iokernel/main.c:dataplane_loop()` +
//! `iokernel/sched.c:sched_poll()`.

use std::sync::mpsc;

use hyperflux_vmm::KfluxHandle;
use hyperflux_vmm::orchestrator::{Orchestrator, OrchestratorConfig, VmMetrics};
use tracing::{debug, error, info, warn};

use crate::control::{ApiCommand, ApiResponse, InternalCommand};
use crate::managed_vm::{ManagedVm, VmId, VmStatus};

/// Configuration for the dataplane.
pub struct DataplaneConfig {
    /// Orchestrator configuration.
    pub orchestrator_config: OrchestratorConfig,
    /// Cores available for VM vCPUs.
    pub vm_cores: Vec<usize>,
}

/// The dataplane: metrics polling + orchestration + actuation.
pub struct Dataplane {
    /// The orchestrator engine (policy, metrics, decisions).
    orchestrator: Orchestrator,
    /// kFlux handle (None if kernel module not loaded).
    kflux: Option<KfluxHandle>,
    /// Managed VMs, indexed by VM ID.
    vms: Vec<ManagedVm>,
    /// Next VM ID to assign.
    next_vm_id: VmId,
    /// Cores available for VM vCPUs.
    vm_cores: Vec<usize>,
    /// Channel to receive commands from the control thread.
    cmd_rx: mpsc::Receiver<InternalCommand>,
    /// Dataplane core ID (for info reporting).
    dp_core: usize,
    /// Control core ID (for info reporting).
    ctrl_core: usize,
}

impl Dataplane {
    /// Create a new dataplane.
    pub fn new(
        config: DataplaneConfig,
        cmd_rx: mpsc::Receiver<InternalCommand>,
        dp_core: usize,
        ctrl_core: usize,
    ) -> Self {
        // Try to open kFlux; fall back gracefully if not available
        let kflux = match KfluxHandle::open() {
            Ok(handle) => {
                info!("kFlux kernel module loaded — using kernel-accelerated actuation");
                Some(handle)
            }
            Err(e) => {
                info!(
                    error = %e,
                    "kFlux not available — falling back to sched_setaffinity"
                );
                None
            }
        };

        Self {
            orchestrator: Orchestrator::new(config.orchestrator_config),
            kflux,
            vms: Vec::new(),
            next_vm_id: 0,
            vm_cores: config.vm_cores,
            cmd_rx,
            dp_core,
            ctrl_core,
        }
    }

    /// The main polling loop. Runs forever on the dataplane core.
    ///
    /// Mirrors Caladan's `dataplane_loop()`:
    /// 1. Process control commands (non-blocking)
    /// 2. Read metrics from all VMs (volatile reads from shm)
    /// 3. Run orchestrator policy
    /// 4. Actuate decisions
    pub fn run(&mut self) -> ! {
        info!(
            dp_core = self.dp_core,
            ctrl_core = self.ctrl_core,
            kflux = self.kflux.is_some(),
            num_vm_cores = self.vm_cores.len(),
            "Dataplane loop started"
        );

        loop {
            // 1. Process control commands (non-blocking drain)
            self.process_control_commands();

            // 2. Clean up stopped VMs
            self.cleanup_stopped_vms();

            // 3. Read metrics from all running VMs
            let metrics = self.collect_metrics();

            // 4. Run orchestrator policy (if we have running VMs)
            if !metrics.is_empty() {
                let decisions = self.orchestrator.plan_reallocations(&metrics);

                // 5. Actuate decisions
                for decision in &decisions {
                    self.actuate(decision);
                }
            }

            // Yield to avoid consuming 100% CPU when there are no VMs
            // In production, this should be removed for true busy-polling
            if self.vms.is_empty() {
                std::thread::sleep(std::time::Duration::from_millis(1));
            }
        }
    }

    /// Process pending control commands without blocking.
    fn process_control_commands(&mut self) {
        while let Ok(cmd) = self.cmd_rx.try_recv() {
            let response = self.handle_command(cmd.api_cmd);
            // Send response back to control thread (ignore error if receiver dropped)
            let _ = cmd.response_tx.send(response);
        }
    }

    /// Handle a single API command.
    fn handle_command(&mut self, cmd: ApiCommand) -> ApiResponse {
        match cmd {
            ApiCommand::Create { vcpus, memory_mb } => self.cmd_create(vcpus, memory_mb),
            ApiCommand::Boot { vm_id, elf_path } => self.cmd_boot(vm_id, &elf_path),
            ApiCommand::Destroy { vm_id } => self.cmd_destroy(vm_id),
            ApiCommand::List => self.cmd_list(),
            ApiCommand::Metrics { vm_id } => self.cmd_metrics(vm_id),
            ApiCommand::Info => self.cmd_info(),
            ApiCommand::Park { vm_id, vcpu_id } => self.cmd_park(vm_id, vcpu_id),
        }
    }

    fn cmd_create(&mut self, vcpus: usize, memory_mb: usize) -> ApiResponse {
        let config = hyperflux_vmm::vm::VmConfig {
            num_vcpus: vcpus,
            memory_size: (memory_mb as u64) * 1024 * 1024,
        };

        let vm_id = self.next_vm_id;

        match ManagedVm::new(vm_id, config) {
            Ok(vm) => {
                self.vms.push(vm);
                self.next_vm_id += 1;
                info!(vm_id, vcpus, memory_mb, "VM created");
                ApiResponse::ok_with_data(
                    format!("VM {vm_id} created"),
                    serde_json::json!({ "vm_id": vm_id }),
                )
            }
            Err(e) => {
                error!(error = %e, "Failed to create VM");
                ApiResponse::error(format!("Failed to create VM: {e}"))
            }
        }
    }

    fn cmd_boot(&mut self, vm_id: VmId, elf_path: &str) -> ApiResponse {
        let vm = match self.vms.iter_mut().find(|vm| vm.id == vm_id) {
            Some(vm) => vm,
            None => return ApiResponse::error(format!("VM {vm_id} not found")),
        };

        if vm.status != VmStatus::Created {
            return ApiResponse::error(format!(
                "VM {vm_id} is already {:?}, cannot boot",
                vm.status
            ));
        }

        // Warn if the VM has more vCPUs than available cores
        if vm.config.num_vcpus > self.vm_cores.len() {
            warn!(
                vm_id,
                vcpus = vm.config.num_vcpus,
                available_cores = self.vm_cores.len(),
                "VM has more vCPUs than available VM cores — scheduling may not be optimal"
            );
        }

        let path = std::path::Path::new(elf_path);
        if !path.exists() {
            return ApiResponse::error(format!("ELF file not found: {}", path.display()));
        }

        match vm.boot(path) {
            Ok(()) => ApiResponse::ok(format!("VM {vm_id} booted")),
            Err(e) => {
                error!(vm_id, error = %e, "Failed to boot VM");
                ApiResponse::error(format!("Failed to boot VM {vm_id}: {e}"))
            }
        }
    }

    fn cmd_destroy(&mut self, vm_id: VmId) -> ApiResponse {
        let pos = match self.vms.iter().position(|vm| vm.id == vm_id) {
            Some(pos) => pos,
            None => return ApiResponse::error(format!("VM {vm_id} not found")),
        };

        let mut vm = self.vms.remove(pos);
        vm.wait_shutdown();
        info!(vm_id, "VM destroyed");
        ApiResponse::ok(format!("VM {vm_id} destroyed"))
    }

    fn cmd_list(&self) -> ApiResponse {
        let vms: Vec<_> = self.vms.iter().map(|vm| vm.info()).collect();
        ApiResponse::ok_with_data(
            format!("{} VM(s)", vms.len()),
            serde_json::to_value(&vms).unwrap_or_default(),
        )
    }

    fn cmd_metrics(&self, vm_id: Option<VmId>) -> ApiResponse {
        let target_vms: Vec<&ManagedVm> = if let Some(id) = vm_id {
            match self.vms.iter().find(|vm| vm.id == id) {
                Some(vm) => vec![vm],
                None => return ApiResponse::error(format!("VM {id} not found")),
            }
        } else {
            self.vms.iter().collect()
        };

        let mut all_metrics = Vec::new();
        for vm in target_vms {
            if vm.status == VmStatus::Running {
                let control = vm.control.lock().unwrap();
                let metrics = self.orchestrator.read_vm_metrics(vm.id, &control);
                all_metrics.push(metrics);
            }
        }

        ApiResponse::ok_with_data(
            format!("{} VM(s) with metrics", all_metrics.len()),
            serde_json::to_value(&all_metrics).unwrap_or_default(),
        )
    }

    fn cmd_info(&self) -> ApiResponse {
        ApiResponse::ok_with_data(
            "Fluxion status",
            serde_json::json!({
                "dataplane_core": self.dp_core,
                "control_core": self.ctrl_core,
                "kflux_available": self.kflux.is_some(),
                "num_vm_cores": self.vm_cores.len(),
                "vm_cores": self.vm_cores,
                "num_vms": self.vms.len(),
                "running_vms": self.vms.iter().filter(|vm| vm.is_running()).count(),
            }),
        )
    }

    fn cmd_park(&mut self, vm_id: VmId, vcpu_id: usize) -> ApiResponse {
        let vm = match self.vms.iter_mut().find(|vm| vm.id == vm_id) {
            Some(vm) => vm,
            None => return ApiResponse::error(format!("VM {vm_id} not found")),
        };

        if !vm.is_running() {
            return ApiResponse::error(format!("VM {vm_id} is not running"));
        }

        // Bounds check
        if vcpu_id >= vm.config.num_vcpus {
            return ApiResponse::error(format!(
                "vCPU {vcpu_id} does not exist (VM has {} vCPUs)",
                vm.config.num_vcpus
            ));
        }

        // IMPORTANT: We must use the shared ControlPlane (vm.control), not
        // vm.vm.control — the latter was replaced with an empty placeholder
        // during boot when we extracted it for shared access.
        vm.control.lock().unwrap().request_park(vcpu_id);
        ApiResponse::ok(format!("Park requested for VM {vm_id} vCPU {vcpu_id}"))
    }

    /// Collect metrics from all running VMs.
    fn collect_metrics(&self) -> Vec<VmMetrics> {
        let mut metrics = Vec::new();
        for vm in &self.vms {
            if vm.is_running() {
                let control = vm.control.lock().unwrap();
                metrics.push(self.orchestrator.read_vm_metrics(vm.id, &control));
            }
        }
        metrics
    }

    /// Clean up VMs whose vCPU threads have exited.
    fn cleanup_stopped_vms(&mut self) {
        for vm in &mut self.vms {
            if vm.status == VmStatus::Running && !vm.is_running() {
                vm.status = VmStatus::Stopped;
                debug!(vm_id = vm.id, "VM detected as stopped");
            }
        }
    }

    /// Actuate a reallocation decision.
    ///
    /// Uses kFlux (fast path) if available, otherwise falls back to
    /// sched_setaffinity (slower but kernel-module-free).
    ///
    /// After successful actuation, records the allocation for hysteresis
    /// tracking and updates the ControlPlane state.
    fn actuate(&mut self, decision: &hyperflux_vmm::orchestrator::ReallocationDecision) {
        debug!(
            donor_vm = decision.donor_vm,
            recipient_vm = decision.recipient_vm,
            core_id = decision.core_id,
            "Actuating reallocation"
        );

        if self.kflux.is_some() {
            self.actuate_via_kflux(decision);
        } else {
            self.actuate_via_affinity(decision);
        }

        // Record allocation for hysteresis tracking.
        // Without this, the min_hold_time protection never activates.
        self.orchestrator.record_allocation(
            decision.recipient_vm,
            decision.recipient_vcpu,
            decision.core_id,
        );

        // Update ControlPlane state so the orchestrator sees correct state.
        // Without this, the ControlPlane still thinks the donor vCPU is Active
        // and the recipient is Dormant after kFlux/affinity actuation.
        if let Some(donor) = self.vms.iter().find(|vm| vm.id == decision.donor_vm) {
            donor
                .control
                .lock()
                .unwrap()
                .request_park(decision.donor_vcpu);
        }
        if let Some(recipient) = self.vms.iter().find(|vm| vm.id == decision.recipient_vm) {
            recipient
                .control
                .lock()
                .unwrap()
                .activate_on_core(decision.recipient_vcpu, decision.core_id);
        }
    }

    /// Fast path: actuate via kFlux shared memory.
    fn actuate_via_kflux(&self, decision: &hyperflux_vmm::orchestrator::ReallocationDecision) {
        let kflux = self.kflux.as_ref().unwrap();

        // Deactivate the donor vCPU from its core
        if let Some(donor) = self.vms.iter().find(|vm| vm.id == decision.donor_vm) {
            if let Some(&tid) = donor.vcpu_tids.get(decision.donor_vcpu) {
                if let Err(e) = kflux.deactivate(tid, decision.core_id) {
                    warn!(core = decision.core_id, error = %e, "kFlux deactivate failed");
                }
            }
        }

        // Activate the recipient vCPU on the freed core
        if let Some(recipient) = self.vms.iter().find(|vm| vm.id == decision.recipient_vm) {
            if let Some(&tid) = recipient.vcpu_tids.get(decision.recipient_vcpu) {
                if let Err(e) = kflux.activate(tid, decision.core_id) {
                    warn!(core = decision.core_id, error = %e, "kFlux activate failed");
                }
            }
        }

        // Flush pending commands to kernel
        if let Err(e) = kflux.flush() {
            error!(error = %e, "kFlux flush failed");
        }
    }

    /// Fallback: actuate via sched_setaffinity.
    fn actuate_via_affinity(&self, decision: &hyperflux_vmm::orchestrator::ReallocationDecision) {
        debug!(
            donor_vm = decision.donor_vm,
            recipient_vm = decision.recipient_vm,
            core_id = decision.core_id,
            "sched_setaffinity actuation (fallback)"
        );

        // Unpin the donor vCPU first (reset to all online CPUs)
        if let Some(donor) = self.vms.iter().find(|vm| vm.id == decision.donor_vm) {
            if let Some(&tid) = donor.vcpu_tids.get(decision.donor_vcpu) {
                if tid > 0 {
                    unsafe {
                        let mut cpuset: libc::cpu_set_t = std::mem::zeroed();
                        // Set ALL online CPUs to unpin the donor
                        for core in &self.vm_cores {
                            libc::CPU_SET(*core, &mut cpuset);
                        }
                        let ret = libc::sched_setaffinity(
                            tid as libc::pid_t,
                            std::mem::size_of::<libc::cpu_set_t>(),
                            &cpuset,
                        );
                        if ret != 0 {
                            warn!(
                                tid,
                                error = %std::io::Error::last_os_error(),
                                "sched_setaffinity (unpin donor) failed"
                            );
                        }
                    }
                }
            }
        }

        // Pin the recipient vCPU's thread to the target core
        if let Some(recipient) = self.vms.iter().find(|vm| vm.id == decision.recipient_vm) {
            if let Some(&tid) = recipient.vcpu_tids.get(decision.recipient_vcpu) {
                if tid > 0 {
                    unsafe {
                        let mut cpuset: libc::cpu_set_t = std::mem::zeroed();
                        libc::CPU_ZERO(&mut cpuset);
                        libc::CPU_SET(decision.core_id, &mut cpuset);
                        let ret = libc::sched_setaffinity(
                            tid as libc::pid_t,
                            std::mem::size_of::<libc::cpu_set_t>(),
                            &cpuset,
                        );
                        if ret != 0 {
                            warn!(
                                tid,
                                core = decision.core_id,
                                error = %std::io::Error::last_os_error(),
                                "sched_setaffinity failed"
                            );
                        }
                    }
                }
            }
        }
    }
}
