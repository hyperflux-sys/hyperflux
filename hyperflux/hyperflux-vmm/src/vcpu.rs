use kvm_bindings::kvm_regs;
use kvm_ioctls::{VcpuExit, VcpuFd, VmFd};

use crate::regs::setup_long_mode_sregs;
use crate::{Error, Result};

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
            Ok(VcpuExit::IoOut(port, data)) => Ok(VcpuRunResult::IoOut { port, data: data.to_vec() }),
            Ok(VcpuExit::IoIn(port, _)) => Ok(VcpuRunResult::IoIn { port }),
            Ok(VcpuExit::MmioRead(addr, _)) => Ok(VcpuRunResult::MmioRead { addr }),
            Ok(VcpuExit::MmioWrite(addr, data)) => Ok(VcpuRunResult::MmioWrite { addr, data: data.to_vec() }),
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
