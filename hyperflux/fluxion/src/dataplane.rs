//! Dataplane: the Caladan-style orchestrator polling loop.
//!
//! Runs on a dedicated core, busy-polling VM metrics from shared memory
//! and actuating core reallocation decisions via kFlux or sched_setaffinity.
//!
//! Architecture mirrors Caladan's `iokernel/main.c:dataplane_loop()` +
//! `iokernel/sched.c:sched_poll()`.

use std::sync::Arc;
use std::sync::mpsc;

use std::collections::HashSet;
use std::time::{Duration, Instant};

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
    kflux: Option<Arc<KfluxHandle>>,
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
                Some(Arc::new(handle))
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
                // Priority 1: Wake stranded 0-core VMs (fast-path).
                // Mirrors Caladan's sched_detect_io_for_idle_runtime().
                // Must run BEFORE plan_reallocations so newly woken VMs
                // aren't immediately donated away.
                self.wake_stranded_vms(&metrics);

                // Priority 2: Normal reallocation policy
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
            ApiCommand::Wake {
                vm_id,
                vcpu_id,
                core_id,
            } => self.cmd_wake(vm_id, vcpu_id, core_id),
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

        match vm.boot(path, self.kflux.clone()) {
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
                let metrics = self.orchestrator.read_vm_metrics(vm.id, &vm.control);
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
        vm.control.request_park(vcpu_id);
        ApiResponse::ok(format!("Park requested for VM {vm_id} vCPU {vcpu_id}"))
    }

    /// Collect metrics from all running VMs.
    fn collect_metrics(&self) -> Vec<VmMetrics> {
        let mut metrics = Vec::new();
        for vm in &self.vms {
            if vm.is_running() {
                metrics.push(self.orchestrator.read_vm_metrics(vm.id, &vm.control));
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
    /// Protocol: park → ACK → deactivate → activate (S3: ACK-before-deactivate).
    ///
    /// Fully lock-free — all ControlPlane methods use per-vCPU AtomicU64.
    ///
    /// On timeout, cancels the park request and skips this decision.
    fn actuate(&mut self, decision: &hyperflux_vmm::orchestrator::ReallocationDecision) {
        debug!(
            donor_vm = decision.donor_vm,
            recipient_vm = decision.recipient_vm,
            core_id = decision.core_id,
            "Actuating reallocation"
        );

        // Look up donor and recipient once to avoid redundant Vec scans on the hot path.
        let donor_idx = match self.vms.iter().position(|vm| vm.id == decision.donor_vm) {
            Some(i) => i,
            None => return,
        };
        let recipient_idx = match self
            .vms
            .iter()
            .position(|vm| vm.id == decision.recipient_vm)
        {
            Some(i) => i,
            None => return,
        };

        if self.kflux.is_some() {
            // ── kFlux path: direct handoff (Caladan ksched_park pattern) ──
            //
            // Pre-stage the ACTIVATE command in kflux_shm BEFORE requesting
            // the donor to park. When the donor enters kflux_park(), it finds
            // gen != last_gen → dispatches ACTIVATE → pins + wakes recipient
            // → then sleeps. One schedule() call, no cpuidle roundtrip.

            // 1. Set recipient ControlPlane to Active before kflux wakes it.
            //    The vCPU thread checks check_yielded()/check_parked() on wakeup.
            self.vms[recipient_idx]
                .control
                .activate_on_core(decision.recipient_vcpu, decision.core_id);

            // 2. Pre-stage ACTIVATE in kflux_shm (writes to shm, bumps gen).
            //    No side effect until dispatched by kflux_park() or kflux_idle().
            self.actuate_via_kflux(decision);

            // 3. Request the donor to park. Guest will ACK → park bridge fires
            //    → kflux_park() → self-dispatches the pre-staged ACTIVATE.
            self.vms[donor_idx]
                .control
                .request_park(decision.donor_vcpu);

            // 4. Spin-wait for guest ACK (timeout: 500µs).
            let deadline = Instant::now() + Duration::from_micros(500);
            let park_acked = loop {
                if self.vms[donor_idx]
                    .control
                    .poll_park_status(decision.donor_vcpu)
                {
                    break true;
                }
                if Instant::now() >= deadline {
                    break false;
                }
                std::thread::yield_now();
            };

            if !park_acked {
                self.vms[donor_idx].control.cancel_park(decision.donor_vcpu);
                warn!(
                    donor_vm = decision.donor_vm,
                    donor_vcpu = decision.donor_vcpu,
                    "Park ACK timeout, skipping reallocation"
                );
                // Pre-staged ACTIVATE remains in kflux_shm — harmless.
                // kflux_idle will eventually dispatch it, or the next
                // kflux_park call on this core will pick it up.
                return;
            }

            // 5. Confirm park + record allocation (bookkeeping).
            self.vms[donor_idx]
                .control
                .confirm_park(decision.donor_vcpu);
        } else {
            // ── Affinity fallback: no shm to pre-stage ──
            //
            // Original ordering: request park → wait ACK → activate.

            self.vms[donor_idx]
                .control
                .request_park(decision.donor_vcpu);

            let deadline = Instant::now() + Duration::from_micros(500);
            let park_acked = loop {
                if self.vms[donor_idx]
                    .control
                    .poll_park_status(decision.donor_vcpu)
                {
                    break true;
                }
                if Instant::now() >= deadline {
                    break false;
                }
                std::thread::yield_now();
            };

            if !park_acked {
                self.vms[donor_idx].control.cancel_park(decision.donor_vcpu);
                warn!(
                    donor_vm = decision.donor_vm,
                    donor_vcpu = decision.donor_vcpu,
                    "Park ACK timeout, skipping reallocation"
                );
                return;
            }

            self.vms[donor_idx]
                .control
                .confirm_park(decision.donor_vcpu);

            self.vms[recipient_idx]
                .control
                .activate_on_core(decision.recipient_vcpu, decision.core_id);

            self.actuate_via_affinity(decision);
        }

        // Record allocation for hysteresis tracking.
        self.orchestrator.record_allocation(
            decision.recipient_vm,
            decision.recipient_vcpu,
            decision.core_id,
        );
    }

    /// Detect 0-core VMs with stranded work and auto-wake a dormant vCPU.
    ///
    /// Mirrors Caladan's `sched_detect_io_for_idle_runtime()`: the host
    /// detects when a parked kthread/VM has pending runqueue work and
    /// re-wakes it. This is necessary because `needs_cores()` returns
    /// false for 0-core VMs (avg_queue_delay_ns == 0 when no active cores).
    fn wake_stranded_vms(&mut self, metrics: &[VmMetrics]) {
        for vm_metrics in metrics {
            // Only care about VMs at 0 active cores with pending work
            if vm_metrics.active_core_count > 0 || vm_metrics.total_runqueue_depth == 0 {
                continue;
            }

            // Find a dormant vCPU to activate
            let dormant_vcpu = match vm_metrics.pick_dormant_vcpu() {
                Some(v) => v,
                None => continue,
            };

            // Find a free core from the VM core pool
            let core = match self.find_free_core() {
                Some(c) => c,
                None => continue, // No free core — orchestrator will preempt next cycle
            };

            // Directly activate without going through plan_reallocations
            if let Some(vm) = self.vms.iter().find(|vm| vm.id == vm_metrics.vm_id) {
                vm.control.activate_on_core(dormant_vcpu, core);

                // Record for hysteresis so plan_reallocations doesn't immediately
                // preempt the newly woken core on this same cycle.
                self.orchestrator
                    .record_allocation(vm_metrics.vm_id, dormant_vcpu, core);

                info!(
                    vm_id = vm_metrics.vm_id,
                    vcpu = dormant_vcpu,
                    core,
                    "Auto-woke stranded 0-core VM"
                );
            }
        }
    }

    /// Find an unassigned core from the VM core pool.
    ///
    /// A core is "free" if no VM currently has an Active or Parking vCPU
    /// assigned to it.
    fn find_free_core(&self) -> Option<usize> {
        let assigned: HashSet<usize> = self
            .vms
            .iter()
            .filter(|vm| vm.is_running())
            .flat_map(|vm| {
                (0..vm.control.num_vcpus())
                    .filter_map(|i| vm.control.core_assignment(i))
                    .collect::<Vec<_>>()
            })
            .collect();

        self.vm_cores
            .iter()
            .find(|c| !assigned.contains(c))
            .copied()
    }

    /// Handle Wake command: activate a dormant vCPU on a specific core.
    fn cmd_wake(&mut self, vm_id: VmId, vcpu_id: usize, core_id: usize) -> ApiResponse {
        let vm = match self.vms.iter().find(|vm| vm.id == vm_id) {
            Some(vm) => vm,
            None => return ApiResponse::error(format!("VM {vm_id} not found")),
        };

        if !vm.is_running() {
            return ApiResponse::error(format!("VM {vm_id} is not running"));
        }

        if vcpu_id >= vm.config.num_vcpus {
            return ApiResponse::error(format!(
                "vCPU {vcpu_id} does not exist (VM has {} vCPUs)",
                vm.config.num_vcpus
            ));
        }

        if !self.vm_cores.contains(&core_id) {
            return ApiResponse::error(format!("Core {core_id} is not in the VM core pool"));
        }

        // Validate the vCPU is actually dormant or parked before waking
        {
            let state = vm.control.vcpu_state(vcpu_id);
            if !matches!(
                state,
                hyperflux_vmm::control::VcpuState::Dormant
                    | hyperflux_vmm::control::VcpuState::Parked
            ) {
                return ApiResponse::error(format!(
                    "vCPU {vcpu_id} is {state:?}, must be Dormant or Parked to wake"
                ));
            }
        }

        vm.control.activate_on_core(vcpu_id, core_id);
        ApiResponse::ok(format!("Woke VM {vm_id} vCPU {vcpu_id} on core {core_id}"))
    }

    /// Fast path: actuate via kFlux shared memory.
    ///
    /// Writes ACTIVATE to the target core's shm slot. The kernel's cpuidle
    /// handler detects the gen change via MWAIT and dispatches immediately.
    /// Matches Caladan's `ksched_run(core, new_tid)` pattern.
    fn actuate_via_kflux(&self, decision: &hyperflux_vmm::orchestrator::ReallocationDecision) {
        let kflux = self.kflux.as_ref().unwrap();

        // Activate the recipient vCPU on the target core.
        // The kernel's kflux_do_activate calls kflux_cleanup_core to release
        // the old task reference — no separate deactivate command needed.
        if let Some(recipient) = self.vms.iter().find(|vm| vm.id == decision.recipient_vm) {
            if let Some(&tid) = recipient.vcpu_tids.get(decision.recipient_vcpu) {
                if let Err(e) = kflux.activate(tid, decision.core_id) {
                    warn!(core = decision.core_id, error = %e, "kFlux activate failed");
                }
            }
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
                        libc::CPU_ZERO(&mut cpuset);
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
