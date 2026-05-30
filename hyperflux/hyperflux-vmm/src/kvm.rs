use std::sync::OnceLock;

use kvm_bindings::{CpuId, KVM_MAX_CPUID_ENTRIES, kvm_userspace_memory_region};
use kvm_ioctls::{Kvm, VmFd};

use crate::{Error, Result};

static SUPPORTED_CPUID: OnceLock<CpuId> = OnceLock::new();

pub struct KvmContext {
    kvm: Kvm,
}

impl KvmContext {
    pub fn new() -> Result<Self> {
        let kvm = Kvm::new()?;

        let api_version = kvm.get_api_version();
        if api_version != 12 {
            return Err(Error::CreateVm(format!(
                "KVM API version {} is not supported, expected 12",
                api_version
            )));
        }

        if !kvm.check_extension(kvm_ioctls::Cap::UserMemory) {
            return Err(Error::CreateVm("KVM_CAP_USER_MEMORY not supported".into()));
        }

        Ok(Self { kvm })
    }

    pub fn create_vm(&self) -> Result<VmFd> {
        self.kvm.create_vm().map_err(Error::from)
    }

    pub fn max_vcpus(&self) -> usize {
        self.kvm.get_max_vcpus()
    }

    pub fn supported_cpuid(&self) -> Result<&'static CpuId> {
        if let Some(cpuid) = SUPPORTED_CPUID.get() {
            return Ok(cpuid);
        }

        let cpuid = self.kvm.get_supported_cpuid(KVM_MAX_CPUID_ENTRIES)?;
        let _ = SUPPORTED_CPUID.set(cpuid);
        SUPPORTED_CPUID
            .get()
            .ok_or_else(|| Error::CreateVm("KVM supported CPUID cache failed to initialize".into()))
    }

    pub fn kvm(&self) -> &Kvm {
        &self.kvm
    }
}

pub fn map_memory_region(
    vm_fd: &VmFd,
    slot: u32,
    guest_phys_addr: u64,
    memory_size: u64,
    host_addr: u64,
) -> Result<()> {
    let region = kvm_userspace_memory_region {
        slot,
        guest_phys_addr,
        memory_size,
        userspace_addr: host_addr,
        flags: 0,
    };

    // SAFETY: The memory region is valid and properly aligned.
    // The caller must ensure the host memory remains valid for the VM's lifetime.
    unsafe {
        vm_fd.set_user_memory_region(region)?;
    }

    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn supported_cpuid_is_cached_process_wide() -> Result<()> {
        let first = KvmContext::new()?;
        let first_cpuid = first.supported_cpuid()?;
        assert!(!first_cpuid.as_slice().is_empty());

        let second = KvmContext::new()?;
        let second_cpuid = second.supported_cpuid()?;
        assert!(std::ptr::eq(first_cpuid, second_cpuid));

        Ok(())
    }
}
