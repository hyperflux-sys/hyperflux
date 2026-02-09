use kvm_ioctls::VmFd;
use tracing::debug;

use crate::control::{ControlPlane, VcpuState};
use crate::kvm::{KvmContext, map_memory_region};
use crate::loader::{ElfLoader, LoadedElf};
use crate::memory::{MemoryRegion, setup_identity_page_tables};
use crate::vcpu::{VCpu, VcpuRunResult};
use crate::{Error, Result};
use hyperflux_common::{
    CONTROL_PLANE_BASE, CONTROL_PORT, GUEST_CODE_START, PML4_ADDR, STACK_TOP, VCPU_STACK_SIZE,
};

pub struct VmConfig {
    pub num_vcpus: usize,
    pub memory_size: u64,
}

impl Default for VmConfig {
    fn default() -> Self {
        Self {
            num_vcpus: 1,
            memory_size: 0x800000,
        }
    }
}

#[derive(Debug)]
pub enum VmExit {
    Halt {
        vcpu_id: usize,
    },
    IoOut {
        vcpu_id: usize,
        port: u16,
        data: Vec<u8>,
    },
    MmioRead {
        vcpu_id: usize,
        addr: u64,
    },
    MmioWrite {
        vcpu_id: usize,
        addr: u64,
        data: Vec<u8>,
    },
    Shutdown {
        vcpu_id: usize,
    },
    Error {
        vcpu_id: usize,
        message: String,
    },
}

pub struct Vm {
    _kvm_ctx: KvmContext,
    _vm_fd: VmFd,
    vcpus: Vec<VCpu>,
    memory: MemoryRegion,
    config: VmConfig,
    control: ControlPlane,
}

impl Vm {
    pub fn new(config: VmConfig) -> Result<Self> {
        if config.num_vcpus == 0 {
            return Err(Error::InvalidConfig("num_vcpus must be at least 1".into()));
        }

        let kvm_ctx = KvmContext::new()?;

        if config.num_vcpus > kvm_ctx.max_vcpus() {
            return Err(Error::InvalidConfig(format!(
                "requested {} vCPUs but max is {}",
                config.num_vcpus,
                kvm_ctx.max_vcpus()
            )));
        }

        let vm_fd = kvm_ctx.create_vm()?;

        let mut memory = MemoryRegion::new(0, config.memory_size, 0)?;
        setup_identity_page_tables(&mut memory, config.memory_size)?;

        map_memory_region(
            &vm_fd,
            memory.slot(),
            memory.guest_phys_addr,
            memory.memory_size,
            memory.host_addr as u64,
        )?;

        let mut vcpus = Vec::with_capacity(config.num_vcpus);
        for i in 0..config.num_vcpus {
            let vcpu = VCpu::new(&vm_fd, i)?;
            vcpus.push(vcpu);
        }

        let control = ControlPlane::new(config.num_vcpus, memory.host_addr);

        Ok(Self {
            _kvm_ctx: kvm_ctx,
            _vm_fd: vm_fd,
            vcpus,
            memory,
            config,
            control,
        })
    }

    pub fn load_code(&mut self, code: &[u8]) -> Result<()> {
        let offset = GUEST_CODE_START;
        self.memory.write_at(offset, code)
    }

    pub fn load_elf(&mut self, elf_bytes: &[u8]) -> Result<LoadedElf> {
        Ok(ElfLoader::load(
            elf_bytes,
            self.memory.as_mut_slice(),
            GUEST_CODE_START as usize,
        )?)
    }

    pub fn setup_vcpus(&self, entry_point: u64) -> Result<()> {
        for (i, vcpu) in self.vcpus.iter().enumerate() {
            let stack_offset = (i as u64) * VCPU_STACK_SIZE;
            let vcpu_stack_top = STACK_TOP - stack_offset;
            // tracing::debug!(
            //     vcpu_id = i,
            //     stack_top = %format!("{:#x}", STACK_TOP),
            //     stack_offset = %format!("{:#x}", stack_offset),
            //     vcpu_stack_top = %format!("{:#x}", vcpu_stack_top),
            //     vcpu_stack_size = %format!("{:#x}", VCPU_STACK_SIZE),
            //     "Setting up vCPU"
            // );
            vcpu.setup_long_mode(PML4_ADDR, entry_point, vcpu_stack_top)?;
        }
        Ok(())
    }

    pub fn run_vcpu(&mut self, vcpu_id: usize) -> Result<VmExit> {
        if vcpu_id >= self.vcpus.len() {
            return Err(Error::InvalidConfig(format!(
                "vCPU {} does not exist (max: {})",
                vcpu_id,
                self.vcpus.len() - 1
            )));
        }

        match self.vcpus[vcpu_id].run()? {
            VcpuRunResult::Halt => Ok(VmExit::Halt { vcpu_id }),
            VcpuRunResult::IoOut { port, data } => {
                if port == CONTROL_PORT && data.len() >= 2 {
                    let value = u16::from_le_bytes([data[0], data[1]]);
                    let guest_vcpu_id = (value >> 8) as usize;
                    let status = (value & 0xFF) as u8;
                    debug!(
                        "Received from CTRL_PORT: guest_vcpu_id={}, status={}",
                        guest_vcpu_id, status
                    );
                    self.control.handle_io_status(guest_vcpu_id, status);
                }
                Ok(VmExit::IoOut {
                    vcpu_id,
                    port,
                    data,
                })
            }
            VcpuRunResult::MmioRead { addr } => {
                if addr >= CONTROL_PLANE_BASE {
                    let _data = self.control.handle_mmio_read(addr);
                    debug!(
                        "handle_mmio_read: guest_vcpu_id={}, data={:?}",
                        vcpu_id, _data
                    );
                }
                Ok(VmExit::MmioRead { vcpu_id, addr })
            }
            VcpuRunResult::MmioWrite { addr, data } => {
                if addr >= CONTROL_PLANE_BASE {
                    self.control.handle_mmio_write(addr, &data);
                    debug!(
                        "handle_mmio_write: guest_vcpu_id={}, data={:?}",
                        vcpu_id, &data
                    );
                }
                Ok(VmExit::MmioWrite {
                    vcpu_id,
                    addr,
                    data,
                })
            }
            VcpuRunResult::Shutdown => Ok(VmExit::Shutdown { vcpu_id }),
            result => Ok(VmExit::Error {
                vcpu_id,
                message: format!("{:?}", result),
            }),
        }
    }

    pub fn num_vcpus(&self) -> usize {
        self.config.num_vcpus
    }

    pub fn vcpu(&self, id: usize) -> Option<&VCpu> {
        self.vcpus.get(id)
    }

    pub fn memory(&self) -> &MemoryRegion {
        &self.memory
    }

    pub fn memory_mut(&mut self) -> &mut MemoryRegion {
        &mut self.memory
    }

    pub fn request_park(&mut self, vcpu_id: usize) {
        self.control.request_park(vcpu_id);
    }

    pub fn check_parked(&self, vcpu_id: usize) -> bool {
        self.control.check_parked(vcpu_id)
    }

    pub fn check_yielded(&self, vcpu_id: usize) -> bool {
        self.control.check_yielded(vcpu_id)
    }

    pub fn activate(&mut self, vcpu_id: usize) {
        self.control.activate(vcpu_id);
    }

    pub fn vcpu_state(&self, vcpu_id: usize) -> VcpuState {
        self.control.state(vcpu_id)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn guest_code_hlt_loop() -> Vec<u8> {
        vec![0xf4, 0xeb, 0xfd]
    }

    #[test]
    fn test_create_vm_single_vcpu() {
        let config = VmConfig {
            num_vcpus: 1,
            memory_size: 0x800000,
        };
        let result = Vm::new(config);
        assert!(result.is_ok(), "Failed to create VM: {:?}", result.err());
        let vm = result.unwrap();
        assert_eq!(vm.num_vcpus(), 1);
    }

    #[test]
    fn test_create_vm_multiple_vcpus() {
        let config = VmConfig {
            num_vcpus: 2,
            memory_size: 0x800000,
        };
        let result = Vm::new(config);
        assert!(result.is_ok(), "Failed to create VM: {:?}", result.err());
        let vm = result.unwrap();
        assert_eq!(vm.num_vcpus(), 2);
    }

    #[test]
    fn test_run_halt_guest() {
        let config = VmConfig {
            num_vcpus: 1,
            memory_size: 0x800000,
        };

        let mut vm = Vm::new(config).expect("Failed to create VM");
        vm.load_code(&guest_code_hlt_loop())
            .expect("Failed to load code");
        vm.setup_vcpus(GUEST_CODE_START)
            .expect("Failed to setup vCPUs");

        let exit = vm.run_vcpu(0).expect("Failed to run vCPU");
        match exit {
            VmExit::Halt { vcpu_id } => assert_eq!(vcpu_id, 0),
            other => panic!("Expected Halt, got {:?}", other),
        }
    }

    #[test]
    fn test_run_multi_vcpu_halt() {
        let config = VmConfig {
            num_vcpus: 2,
            memory_size: 0x800000,
        };

        let mut vm = Vm::new(config).expect("Failed to create VM");
        vm.load_code(&guest_code_hlt_loop())
            .expect("Failed to load code");
        vm.setup_vcpus(GUEST_CODE_START)
            .expect("Failed to setup vCPUs");

        for vcpu_id in 0..2 {
            let exit = vm.run_vcpu(vcpu_id).expect("Failed to run vCPU");
            match exit {
                VmExit::Halt { vcpu_id: id } => assert_eq!(id, vcpu_id),
                other => panic!("Expected Halt for vCPU {}, got {:?}", vcpu_id, other),
            }
        }
    }

    #[test]
    fn test_guest_io_output() {
        let config = VmConfig {
            num_vcpus: 1,
            memory_size: 0x800000,
        };

        let mut vm = Vm::new(config).expect("Failed to create VM");

        // Assembly code to output "OK" to port 0x3F8:
        // mov edx, 0x3f8  -> BA F8 03 00 00
        // mov al, 'O'     -> B0 4F
        // out dx, al      -> EE
        // mov al, 'K'     -> B0 4B
        // out dx, al      -> EE
        // hlt             -> F4
        let code = vec![
            0xba, 0xf8, 0x03, 0x00, 0x00, 0xb0, 0x4f, 0xee, 0xb0, 0x4b, 0xee, 0xf4,
        ];

        vm.load_code(&code).expect("Failed to load code");
        vm.setup_vcpus(GUEST_CODE_START)
            .expect("Failed to setup vCPUs");

        let mut output = String::new();

        loop {
            match vm.run_vcpu(0).expect("Failed to run vCPU") {
                VmExit::IoOut { port, data, .. } => {
                    if port == 0x3f8 {
                        output.push(data[0] as char);
                    }
                }
                VmExit::Halt { .. } => break,
                _ => continue,
            }
        }

        assert_eq!(output, "OK");
    }
}
