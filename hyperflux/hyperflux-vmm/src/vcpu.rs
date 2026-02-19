use kvm_bindings::kvm_regs;
use kvm_ioctls::{VcpuExit, VcpuFd, VmFd};

use crate::regs::setup_long_mode_sregs;
use crate::{Error, Result};

/// Maximum number of cores we support for affinity operations.
const MAX_CPUS: usize = 1024;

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

    pub fn setup_long_mode(&self, pml4_addr: u64, entry_point: u64, stack_top: u64) -> Result<()> {
        let mut sregs = self.vcpu_fd.get_sregs()?;
        setup_long_mode_sregs(&mut sregs, pml4_addr);
        self.vcpu_fd.set_sregs(&sregs)?;

        let mut regs = kvm_regs::default();
        regs.rip = entry_point;
        regs.rsp = stack_top;
        regs.rbp = stack_top;
        regs.rflags = 0x2;
        self.vcpu_fd.set_regs(&regs)?;

        Ok(())
    }

    pub fn run(&mut self) -> Result<VcpuRunResult> {
        match self.vcpu_fd.run() {
            Ok(VcpuExit::Hlt) => Ok(VcpuRunResult::Halt),
            Ok(VcpuExit::IoOut(port, data)) => Ok(VcpuRunResult::IoOut {
                port,
                data: data.to_vec(),
            }),
            Ok(VcpuExit::IoIn(port, _)) => Ok(VcpuRunResult::IoIn { port }),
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

    pub fn get_regs(&self) -> Result<kvm_regs> {
        self.vcpu_fd.get_regs().map_err(Error::from)
    }

    pub fn vcpu_fd(&self) -> &VcpuFd {
        &self.vcpu_fd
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

#[derive(Debug)]
pub enum VcpuRunResult {
    Halt,
    IoOut { port: u16, data: Vec<u8> },
    IoIn { port: u16 },
    MmioRead { addr: u64 },
    MmioWrite { addr: u64, data: Vec<u8> },
    Shutdown,
    Interrupted,
    Retry,
    Unknown(String),
}
