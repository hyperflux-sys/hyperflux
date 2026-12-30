use std::os::fd::AsRawFd;
use std::sync::OnceLock;

use kvm_bindings::{
    CpuId, KVM_MAX_CPUID_ENTRIES, KVM_MSR_FILTER_DEFAULT_DENY, KVM_MSR_FILTER_READ,
    KVM_MSR_FILTER_WRITE, kvm_msr_filter, kvm_msr_filter_range, kvm_userspace_memory_region,
};
use kvm_ioctls::{Kvm, VmFd};

use crate::{Error, Result};

/// `kvm_ioctls` does not wrap it.
const KVM_X86_SET_MSR_FILTER: libc::c_ulong = libc::_IOW::<kvm_msr_filter>(0xae, 0xc6);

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

    /// Creates a VM whose guest cannot access model-specific registers (MSRs). FluxOS
    /// needs none. A VM that is recycled would keep what a guest writes to them, and
    /// with some of them a guest asks KVM to keep writing to an address in its memory.
    pub fn create_vm(&self) -> Result<VmFd> {
        let vm = self.kvm.create_vm()?;
        refuse_msr_access(&vm)?;
        Ok(vm)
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

/// From now on, the instructions `rdmsr` and `wrmsr` are a fault in the guest. The host
/// can still access all MSRs.
fn refuse_msr_access(vm: &VmFd) -> Result<()> {
    // KVM wants at least one range, with a bit for each MSR that is allowed.
    let mut allowed = 0_u64;
    let mut filter = kvm_msr_filter {
        flags: KVM_MSR_FILTER_DEFAULT_DENY,
        ..Default::default()
    };
    filter.ranges[0] = kvm_msr_filter_range {
        flags: KVM_MSR_FILTER_READ | KVM_MSR_FILTER_WRITE,
        nmsrs: 1,
        base: 0,
        bitmap: (&raw mut allowed).cast(),
    };
    // SAFETY: KVM only reads `filter` and `allowed`, which it takes in units of 8 bytes.
    let result = unsafe { libc::ioctl(vm.as_raw_fd(), KVM_X86_SET_MSR_FILTER, &filter) };
    if result == 0 {
        Ok(())
    } else {
        Err(Error::CreateVm(format!(
            "KVM cannot keep guests from accessing model-specific registers, which needs \
             Linux 5.10 or newer: {}",
            std::io::Error::last_os_error()
        )))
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
