use kvm_bindings::{
    KVM_MP_STATE_RUNNABLE, Msrs, kvm_debugregs, kvm_interrupt, kvm_mp_state, kvm_msr_entry,
    kvm_regs, kvm_sregs, kvm_vcpu_events, kvm_xcrs, kvm_xsave,
};
use kvm_ioctls::{VcpuExit, VcpuFd, VmFd};
use std::os::fd::AsRawFd;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::{SystemTime, UNIX_EPOCH};

use crate::regs::setup_long_mode_sregs;
use crate::{Error, Result};
use hyperflux_common::{CLOCK_PORT, FORCED_PREEMPT_VECTOR, GDT_ADDR};

/// Maximum number of cores we support for affinity operations.
const MAX_CPUS: usize = 1024;
const KVM_INTERRUPT_IOCTL: libc::c_ulong = 0x4004ae86;

pub struct ForcedPreemption {
    pending: Vec<AtomicBool>,
    stop: Vec<AtomicBool>,
    counters: Vec<ForcedPreemptionCounters>,
}

#[derive(Debug, Clone, Copy, Default, serde::Serialize)]
pub struct ForcedPreemptionStats {
    pub vcpu_id: usize,
    pub requests: u64,
    pub new_requests: u64,
    pub coalesced_requests: u64,
    pub pending_observations: u64,
    pub interrupt_window_requests: u64,
    pub injected_interrupts: u64,
    pub injection_failures: u64,
    pub clears: u64,
}

struct ForcedPreemptionCounters {
    requests: AtomicU64,
    new_requests: AtomicU64,
    coalesced_requests: AtomicU64,
    pending_observations: AtomicU64,
    interrupt_window_requests: AtomicU64,
    injected_interrupts: AtomicU64,
    injection_failures: AtomicU64,
    clears: AtomicU64,
}

impl ForcedPreemptionCounters {
    fn new() -> Self {
        Self {
            requests: AtomicU64::new(0),
            new_requests: AtomicU64::new(0),
            coalesced_requests: AtomicU64::new(0),
            pending_observations: AtomicU64::new(0),
            interrupt_window_requests: AtomicU64::new(0),
            injected_interrupts: AtomicU64::new(0),
            injection_failures: AtomicU64::new(0),
            clears: AtomicU64::new(0),
        }
    }

    fn snapshot(&self, vcpu_id: usize) -> ForcedPreemptionStats {
        ForcedPreemptionStats {
            vcpu_id,
            requests: self.requests.load(Ordering::Relaxed),
            new_requests: self.new_requests.load(Ordering::Relaxed),
            coalesced_requests: self.coalesced_requests.load(Ordering::Relaxed),
            pending_observations: self.pending_observations.load(Ordering::Relaxed),
            interrupt_window_requests: self.interrupt_window_requests.load(Ordering::Relaxed),
            injected_interrupts: self.injected_interrupts.load(Ordering::Relaxed),
            injection_failures: self.injection_failures.load(Ordering::Relaxed),
            clears: self.clears.load(Ordering::Relaxed),
        }
    }
}

impl ForcedPreemption {
    pub fn new(num_vcpus: usize) -> Self {
        Self {
            pending: (0..num_vcpus).map(|_| AtomicBool::new(false)).collect(),
            stop: (0..num_vcpus).map(|_| AtomicBool::new(false)).collect(),
            counters: (0..num_vcpus)
                .map(|_| ForcedPreemptionCounters::new())
                .collect(),
        }
    }

    pub fn request(&self, vcpu_id: usize) {
        if let Some(slot) = self.pending.get(vcpu_id) {
            let already_pending = slot.swap(true, Ordering::AcqRel);
            if let Some(counters) = self.counters.get(vcpu_id) {
                counters.requests.fetch_add(1, Ordering::Relaxed);
                if already_pending {
                    counters.coalesced_requests.fetch_add(1, Ordering::Relaxed);
                } else {
                    counters.new_requests.fetch_add(1, Ordering::Relaxed);
                }
            }
        }
    }

    pub fn is_pending(&self, vcpu_id: usize) -> bool {
        self.pending
            .get(vcpu_id)
            .is_some_and(|slot| slot.load(Ordering::Acquire))
    }

    pub fn clear(&self, vcpu_id: usize) {
        if let Some(slot) = self.pending.get(vcpu_id) {
            slot.store(false, Ordering::Release);
            if let Some(counters) = self.counters.get(vcpu_id) {
                counters.clears.fetch_add(1, Ordering::Relaxed);
            }
        }
    }

    /// Ask the vCPU's thread to stop running the guest. The thread sees this
    /// the next time it leaves `KVM_RUN`, so follow it with an interrupt.
    pub fn request_stop(&self, vcpu_id: usize) {
        self.stop[vcpu_id].store(true, Ordering::Release);
    }

    pub fn clear_stop(&self, vcpu_id: usize) {
        self.stop[vcpu_id].store(false, Ordering::Release);
    }

    pub fn take_stop(&self, vcpu_id: usize) -> bool {
        let stop = &self.stop[vcpu_id];
        stop.load(Ordering::Relaxed) && stop.swap(false, Ordering::AcqRel)
    }

    pub fn record_pending_observation(&self, vcpu_id: usize) {
        if let Some(counters) = self.counters.get(vcpu_id) {
            counters
                .pending_observations
                .fetch_add(1, Ordering::Relaxed);
        }
    }

    pub fn record_interrupt_window_request(&self, vcpu_id: usize) {
        if let Some(counters) = self.counters.get(vcpu_id) {
            counters
                .interrupt_window_requests
                .fetch_add(1, Ordering::Relaxed);
        }
    }

    pub fn record_injected_interrupt(&self, vcpu_id: usize) {
        if let Some(counters) = self.counters.get(vcpu_id) {
            counters.injected_interrupts.fetch_add(1, Ordering::Relaxed);
        }
    }

    pub fn record_injection_failure(&self, vcpu_id: usize) {
        if let Some(counters) = self.counters.get(vcpu_id) {
            counters.injection_failures.fetch_add(1, Ordering::Relaxed);
        }
    }

    pub fn stats(&self) -> Vec<ForcedPreemptionStats> {
        self.counters
            .iter()
            .enumerate()
            .map(|(vcpu_id, counters)| counters.snapshot(vcpu_id))
            .collect()
    }
}

pub struct VCpu {
    id: usize,
    vcpu_fd: VcpuFd,
}

impl VCpu {
    pub fn new(vm_fd: &VmFd, id: usize) -> Result<Self> {
        let vcpu_fd = vm_fd.create_vcpu(id as u64)?;
        Ok(Self { id, vcpu_fd })
    }

    pub fn id(&self) -> usize {
        self.id
    }

    pub fn vcpu_fd(&self) -> &VcpuFd {
        &self.vcpu_fd
    }

    pub fn setup_long_mode(&self, pml4_addr: u64, entry_point: u64, stack_top: u64) -> Result<()> {
        let mut sregs = self.vcpu_fd.get_sregs()?;
        setup_long_mode_sregs(&mut sregs, pml4_addr, GDT_ADDR);
        self.vcpu_fd.set_sregs(&sregs)?;

        let regs = kvm_regs {
            rip: entry_point,
            rsp: stack_top,
            rbp: stack_top,
            rflags: 0x202,
            ..Default::default()
        };
        self.vcpu_fd.set_regs(&regs)?;

        Ok(())
    }

    /// Runs the guest until it needs the host. Reads of the wall clock are
    /// already answered then.
    pub fn run(&mut self) -> Result<VcpuRunResult> {
        match self.vcpu_fd.run() {
            Ok(VcpuExit::Hlt) => Ok(VcpuRunResult::Halt),
            Ok(VcpuExit::IrqWindowOpen) => Ok(VcpuRunResult::IrqWindowOpen),
            Ok(VcpuExit::IoOut(port, data)) => Ok(VcpuRunResult::IoOut {
                port,
                data: data.to_vec(),
            }),
            Ok(VcpuExit::IoIn(port, data)) => {
                if port == CLOCK_PORT {
                    read_clock(data);
                }
                Ok(VcpuRunResult::IoIn { port })
            }
            Ok(VcpuExit::MmioRead(addr, _)) => Ok(VcpuRunResult::MmioRead { addr }),
            Ok(VcpuExit::MmioWrite(addr, data)) => Ok(VcpuRunResult::MmioWrite {
                addr,
                data: data.to_vec(),
            }),
            Ok(VcpuExit::Shutdown) => Ok(VcpuRunResult::Shutdown),
            Ok(other) => Ok(VcpuRunResult::Unknown(format!("{:?}", other))),
            Err(e) if e.errno() == libc::EINTR => Ok(VcpuRunResult::Interrupted),
            Err(e) if e.errno() == libc::EAGAIN => Ok(VcpuRunResult::Retry),
            Err(e) => Err(Error::RunVcpu(e.to_string())),
        }
    }

    pub fn inject_nmi(&self) -> Result<()> {
        self.vcpu_fd.nmi().map_err(Error::from)
    }

    pub fn inject_interrupt(&self, vector: u8) -> Result<()> {
        let irq = kvm_interrupt {
            irq: u32::from(vector),
        };
        let ret = unsafe { libc::ioctl(self.vcpu_fd.as_raw_fd(), KVM_INTERRUPT_IOCTL, &irq) };
        if ret == 0 {
            Ok(())
        } else {
            Err(Error::RunVcpu(format!(
                "KVM_INTERRUPT(vector={vector}) failed: {}",
                std::io::Error::last_os_error()
            )))
        }
    }

    pub fn inject_forced_preempt_interrupt(&self) -> Result<()> {
        self.inject_interrupt(FORCED_PREEMPT_VECTOR)
    }

    pub fn request_interrupt_window(&mut self, requested: bool) {
        self.vcpu_fd.get_kvm_run().request_interrupt_window = u8::from(requested);
    }

    pub fn interrupt_window_ready(&mut self) -> bool {
        self.vcpu_fd.get_kvm_run().ready_for_interrupt_injection != 0
    }

    pub fn get_regs(&self) -> Result<kvm_regs> {
        self.vcpu_fd.get_regs().map_err(Error::from)
    }

    pub fn get_sregs(&self) -> Result<kvm_sregs> {
        self.vcpu_fd.get_sregs().map_err(Error::from)
    }

    pub fn set_sregs(&self, sregs: &kvm_sregs) -> Result<()> {
        self.vcpu_fd.set_sregs(sregs).map_err(Error::from)
    }

    pub fn set_regs(&self, regs: &kvm_regs) -> Result<()> {
        self.vcpu_fd.set_regs(regs).map_err(Error::from)
    }

    pub fn set_mp_state(&self, state: u32) -> Result<()> {
        let mp = kvm_mp_state { mp_state: state };
        self.vcpu_fd.set_mp_state(mp).map_err(Error::from)
    }

    /// Pin this vCPU's host thread to a specific physical core.
    ///
    /// Uses `sched_setaffinity` to restrict this thread to run only on `core_id`.
    /// This is the fundamental actuation for kFlux core assignment.
    ///
    /// # Errors
    /// Returns error if the core_id is invalid or the affinity call fails.
    pub fn pin_to_core(core_id: usize) -> Result<()> {
        if core_id >= MAX_CPUS {
            return Err(Error::InvalidConfig(format!(
                "core_id {} exceeds maximum {}",
                core_id,
                MAX_CPUS - 1
            )));
        }

        let mut set = unsafe { std::mem::zeroed::<libc::cpu_set_t>() };
        unsafe {
            libc::CPU_ZERO(&mut set);
            libc::CPU_SET(core_id, &mut set);
        }

        let ret = unsafe {
            libc::sched_setaffinity(
                0, // 0 = current thread
                std::mem::size_of::<libc::cpu_set_t>(),
                &set,
            )
        };

        if ret != 0 {
            return Err(Error::InvalidConfig(format!(
                "sched_setaffinity failed for core {}: errno {}",
                core_id,
                std::io::Error::last_os_error()
            )));
        }

        Ok(())
    }

    /// Unpin this vCPU's host thread, allowing it to run on any core.
    ///
    /// Resets the CPU affinity mask to include all available cores.
    pub fn unpin() -> Result<()> {
        let mut set = unsafe { std::mem::zeroed::<libc::cpu_set_t>() };

        // Get available CPUs from the system
        let num_cpus = unsafe { libc::sysconf(libc::_SC_NPROCESSORS_ONLN) };
        if num_cpus < 1 {
            return Err(Error::InvalidConfig(
                "failed to determine number of CPUs".into(),
            ));
        }

        unsafe {
            libc::CPU_ZERO(&mut set);
            for i in 0..num_cpus as usize {
                libc::CPU_SET(i, &mut set);
            }
        }

        let ret =
            unsafe { libc::sched_setaffinity(0, std::mem::size_of::<libc::cpu_set_t>(), &set) };

        if ret != 0 {
            return Err(Error::InvalidConfig(format!(
                "sched_setaffinity (unpin) failed: errno {}",
                std::io::Error::last_os_error()
            )));
        }

        Ok(())
    }

    /// Get the current CPU affinity mask for this thread.
    ///
    /// Returns a vector of core IDs that this thread is allowed to run on.
    pub fn get_current_affinity() -> Result<Vec<usize>> {
        let mut set = unsafe { std::mem::zeroed::<libc::cpu_set_t>() };
        unsafe { libc::CPU_ZERO(&mut set) };

        let ret =
            unsafe { libc::sched_getaffinity(0, std::mem::size_of::<libc::cpu_set_t>(), &mut set) };

        if ret != 0 {
            return Err(Error::InvalidConfig(format!(
                "sched_getaffinity failed: errno {}",
                std::io::Error::last_os_error()
            )));
        }

        let num_cpus = unsafe { libc::sysconf(libc::_SC_NPROCESSORS_ONLN) };
        let mut cores = Vec::new();
        for i in 0..num_cpus as usize {
            if unsafe { libc::CPU_ISSET(i, &set) } {
                cores.push(i);
            }
        }

        Ok(cores)
    }

    /// Get the number of online CPUs on the system.
    pub fn online_cpus() -> usize {
        let n = unsafe { libc::sysconf(libc::_SC_NPROCESSORS_ONLN) };
        if n < 1 { 1 } else { n as usize }
    }
}

/// Golden vCPU state template for warm pool reset.
/// Captures special registers (sregs) after setup_long_mode so they can be
/// re-applied without re-running the full setup sequence, and everything else that a
/// guest can change, which would otherwise stay as the previous guest left it. That
/// is no MSR except one, because guests cannot access them (see
/// `KvmContext::create_vm`).
#[derive(Clone)]
pub struct VcpuResetState {
    sregs: kvm_sregs,
    /// x87, SSE and AVX registers.
    xsave: Arc<kvm_xsave>,
    /// Which of these the guest has turned on.
    xcrs: kvm_xcrs,
    /// Hardware breakpoints.
    debug_regs: kvm_debugregs,
    /// Interrupts and exceptions that wait for the guest to run.
    events: kvm_vcpu_events,
    /// The instruction `swapgs` changes this MSR.
    kernel_gs_base: Msrs,
}

impl VcpuResetState {
    /// Capture the current register state from a vCPU. Call this after
    /// setup_long_mode() and before the vCPU runs a guest, to snapshot the
    /// golden state.
    pub fn capture(vcpu: &VCpu) -> Result<Self> {
        // Where XSAVE data lists the register groups it has values for.
        const XSTATE_BV: usize = 512 / size_of::<u32>();
        const X87_AND_SSE: u32 = 0b11;
        const IA32_KERNEL_GS_BASE: u32 = 0xc000_0102;

        let mut xsave = vcpu.vcpu_fd.get_xsave()?;
        // An unused group is not listed. It then becomes unused again, but KVM
        // keeps its old bytes, and some CPUs load MXCSR from them.
        xsave.region[XSTATE_BV] |= X87_AND_SSE;
        let mut kernel_gs_base = Msrs::from_entries(&[kvm_msr_entry {
            index: IA32_KERNEL_GS_BASE,
            ..Default::default()
        }])
        .expect("one MSR is not too many");
        vcpu.vcpu_fd.get_msrs(&mut kernel_gs_base)?;
        Ok(Self {
            sregs: vcpu.get_sregs()?,
            xsave: Arc::new(xsave),
            xcrs: vcpu.vcpu_fd.get_xcrs()?,
            debug_regs: vcpu.vcpu_fd.get_debug_regs()?,
            events: vcpu.vcpu_fd.get_vcpu_events()?,
            kernel_gs_base,
        })
    }

    /// Apply the golden state and set fresh general-purpose registers
    /// with the given entry point and stack top.
    pub fn apply(&self, vcpu: &VCpu, entry_point: u64, stack_top: u64) -> Result<()> {
        // Reset MP state to RUNNABLE. A vCPU that previously executed HLT
        // remains in KVM_MP_STATE_HALTED — setting registers alone does not
        // clear this, and the next KVM_RUN would immediately exit with HLT
        // without executing any guest code.
        vcpu.set_mp_state(KVM_MP_STATE_RUNNABLE)?;
        vcpu.set_sregs(&self.sregs)?;
        vcpu.vcpu_fd.set_xcrs(&self.xcrs)?;
        vcpu.vcpu_fd.set_xsave(&self.xsave)?;
        vcpu.vcpu_fd.set_debug_regs(&self.debug_regs)?;
        vcpu.vcpu_fd.set_vcpu_events(&self.events)?;
        vcpu.vcpu_fd.set_msrs(&self.kernel_gs_base)?;
        vcpu.set_regs(&kvm_regs {
            rip: entry_point,
            rsp: stack_top,
            rbp: stack_top,
            rflags: 0x202,
            ..Default::default()
        })?;

        Ok(())
    }
}

/// Answers a guest that reads the wall clock: nanoseconds since 1970.
fn read_clock(data: &mut [u8]) {
    let now = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default();
    let nanoseconds = (now.as_nanos() as u64).to_le_bytes();
    let len = data.len().min(nanoseconds.len());
    data[..len].copy_from_slice(&nanoseconds[..len]);
}

#[derive(Debug)]
pub enum VcpuRunResult {
    Halt,
    IrqWindowOpen,
    IoOut { port: u16, data: Vec<u8> },
    IoIn { port: u16 },
    MmioRead { addr: u64 },
    MmioWrite { addr: u64, data: Vec<u8> },
    Shutdown,
    Interrupted,
    Retry,
    Unknown(String),
}

#[cfg(test)]
mod tests {
    use super::{ForcedPreemption, VCpu, VcpuResetState, VcpuRunResult};
    use crate::kvm::KvmContext;
    use crate::{Vm, VmConfig};
    use hyperflux_common::{GUEST_CODE_START, PML4_ADDR, STACK_TOP};

    #[test]
    fn reset_removes_what_a_guest_left_in_registers() {
        let vm = Vm::new(VmConfig::default()).expect("create the VM");
        vm.setup_vcpus(GUEST_CODE_START).expect("set up vCPUs");
        let vcpu = vm.vcpu(0).expect("a VM has a vCPU");
        let fd = vcpu.vcpu_fd();
        let golden = VcpuResetState::capture(vcpu).expect("capture registers");
        let clean = (fd.get_fpu().unwrap(), fd.get_debug_regs().unwrap());
        let clean_xcrs = fd.get_xcrs().unwrap();
        let clean_events = fd.get_vcpu_events().unwrap();
        let clean_kernel_gs_base = golden.kernel_gs_base.as_slice()[0];
        assert_eq!(clean_kernel_gs_base.data, 0);

        let (mut fpu, mut debug_regs) = clean;
        fpu.fpr[0] = [0x5a; 16];
        fpu.fcw = 0x7f;
        fpu.xmm[15] = [0xa5; 16];
        fpu.mxcsr = 0x9fc0;
        fd.set_fpu(&fpu).unwrap();
        debug_regs.db[0] = GUEST_CODE_START;
        debug_regs.dr7 |= 1;
        fd.set_debug_regs(&debug_regs).unwrap();
        // Turns AVX on.
        let mut xcrs = clean_xcrs;
        xcrs.xcrs[0].value = 0b111;
        fd.set_xcrs(&xcrs).unwrap();
        vcpu.inject_forced_preempt_interrupt().unwrap();
        let mut kernel_gs_base = golden.kernel_gs_base.clone();
        kernel_gs_base.as_mut_slice()[0].data = GUEST_CODE_START;
        assert_eq!(fd.set_msrs(&kernel_gs_base).unwrap(), 1);
        assert_ne!(fd.get_fpu().unwrap(), clean.0);
        assert_ne!(fd.get_debug_regs().unwrap(), clean.1);
        assert_ne!(fd.get_xcrs().unwrap(), clean_xcrs);
        assert_ne!(fd.get_vcpu_events().unwrap(), clean_events);

        golden
            .apply(vcpu, GUEST_CODE_START, 0x20_0000)
            .expect("reset registers");
        assert_eq!(fd.get_fpu().unwrap(), clean.0);
        assert_eq!(fd.get_debug_regs().unwrap(), clean.1);
        assert_eq!(fd.get_xcrs().unwrap(), clean_xcrs);
        assert_eq!(fd.get_vcpu_events().unwrap(), clean_events);
        fd.get_msrs(&mut kernel_gs_base).unwrap();
        assert_eq!(kernel_gs_base.as_slice()[0].data, 0);
    }

    #[test]
    fn guests_cannot_access_msrs() {
        let kvm = KvmContext::new().expect("open KVM");
        let cpuid = kvm.supported_cpuid().expect("get the CPUID");
        let run = |instruction: [u8; 2]| {
            // mov ecx, IA32_LSTAR; xor eax, eax; xor edx, edx; INSTRUCTION; hlt
            let mut code = vec![0xb9, 0x82, 0x00, 0x00, 0xc0, 0x31, 0xc0, 0x31, 0xd2];
            code.extend(instruction);
            code.push(0xf4);
            let mut vm = Vm::new(VmConfig::default()).expect("create the VM");
            vm.load_code(&code).expect("load the code");
            // One that the test can run itself.
            let mut vcpu = VCpu::new(vm.vm_fd(), 1).expect("create a vCPU");
            vcpu.vcpu_fd().set_cpuid2(cpuid).expect("set the CPUID");
            vcpu.setup_long_mode(PML4_ADDR, GUEST_CODE_START, STACK_TOP)
                .expect("set up the vCPU");
            vcpu.run().expect("run the vCPU")
        };
        assert!(matches!(run([0x90, 0x90]), VcpuRunResult::Halt));
        // Nothing handles the fault, so the vCPU shuts down.
        for (name, instruction) in [("rdmsr", [0x0f, 0x32]), ("wrmsr", [0x0f, 0x30])] {
            let result = run(instruction);
            assert!(
                matches!(result, VcpuRunResult::Shutdown),
                "{name}: {result:?}"
            );
        }
    }

    #[test]
    fn forced_preemption_stats_separate_new_and_coalesced_requests() {
        let forced = ForcedPreemption::new(1);

        forced.request(0);
        forced.request(0);
        forced.record_pending_observation(0);
        forced.record_interrupt_window_request(0);
        forced.record_injected_interrupt(0);
        forced.clear(0);

        let stats = forced.stats();
        assert_eq!(stats.len(), 1);
        assert_eq!(stats[0].requests, 2);
        assert_eq!(stats[0].new_requests, 1);
        assert_eq!(stats[0].coalesced_requests, 1);
        assert_eq!(stats[0].pending_observations, 1);
        assert_eq!(stats[0].interrupt_window_requests, 1);
        assert_eq!(stats[0].injected_interrupts, 1);
        assert_eq!(stats[0].clears, 1);
    }
}
