//! What Fluxion remembers of a VM that has stopped by itself, until someone destroys it.

use hyperflux_common::net::{NetDeviceProfile, NetDeviceStatus};
use hyperflux_common::{METRICS_BLOCK_SIZE, metrics_block_addr};
use hyperflux_vmm::VmNetConfig;
use hyperflux_vmm::metrics::StartupHostTimestamps;
use hyperflux_vmm::net_backend::NetBackend;

use crate::managed_vm::{ManagedVm, VmInfo};

/// The VM itself is gone, with its memory.
pub struct StoppedVm {
    pub info: VmInfo,
    pub serial_output: Vec<u8>,
    pub(crate) bench_data: BenchData,
    pub(crate) net: VmNetConfig,
    /// `None` if the VM had no network.
    pub(crate) network_counters: Option<NetworkCounters>,
}

impl StoppedVm {
    /// Takes the output out of the VM. None of its vCPU threads may be left.
    pub(crate) fn new(vm: &ManagedVm, effective_max_cores: usize) -> Self {
        Self {
            info: VmInfo {
                effective_max_cores,
                ..vm.info()
            },
            serial_output: std::mem::take(&mut vm.serial_output.lock().unwrap()),
            bench_data: BenchData::new(vm),
            net: vm.config.net.clone(),
            network_counters: NetworkCounters::read(&vm.net_backend().lock().unwrap()),
        }
    }
}

/// What the `bench-metrics` command evaluates.
pub(crate) struct BenchData {
    pub startup: StartupHostTimestamps,
    pub vcpu_tids: Vec<i32>,
    /// The metrics block of each vCPU, as the guest wrote it.
    pub blocks: Vec<Vec<u8>>,
}

impl BenchData {
    pub fn new(vm: &ManagedVm) -> Self {
        let memory = vm.vm.memory().as_slice();
        let block = |vcpu_id| {
            let start = metrics_block_addr(vcpu_id as u32) as usize;
            memory.get(start..start + METRICS_BLOCK_SIZE)
        };
        Self {
            startup: *vm.startup_timestamps(),
            vcpu_tids: vm.vcpu_tids.clone(),
            blocks: (0..vm.vm.num_vcpus())
                .map_while(block)
                .map(<[u8]>::to_vec)
                .collect(),
        }
    }
}

/// What the guest and the host counted in the VM's network device.
pub(crate) struct NetworkCounters {
    pub packet_buf_size: usize,
    pub status: NetDeviceStatus,
    pub profile: Option<NetDeviceProfile>,
}

impl NetworkCounters {
    /// `None` if the VM has no network.
    pub fn read(backend: &NetBackend) -> Option<Self> {
        Some(Self {
            packet_buf_size: backend.packet_buf_size(),
            status: backend.device_status_snapshot()?,
            profile: backend.device_profile_snapshot(),
        })
    }
}
